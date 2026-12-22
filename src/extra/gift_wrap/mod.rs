mod checkpoints;
mod history;
mod inbox;
mod processing;
mod types;
pub use types::*;

use parking_lot::Mutex;
use std::{collections::HashMap, sync::Arc};
use tokio::sync::{OnceCell, Semaphore, watch};

use crate::{
  Event, Filter,
  common::helpers::is_gift_wrap_unlocked,
  extra::messages::{
    MessageAuthRequest, MessageAuthentication, MessageAuthenticationResult, MessageError,
    MessageLifecycle, MessagePool, ReceiverControl, observe,
  },
  helpers::{CachedEvent, is_hex_key},
  relay::protocol::RelayAuthOptions,
  rx::{self, ObservableExt, Observer, Rx, Subject, Subscription, Termination},
  signers::Signer,
  store::{EventStore, RumorStore},
};
use checkpoints::{FailureReason, Progress};
use inbox::Candidates;
use processing::{Layers, Work};

const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;

struct Inbox {
  options: GiftWrapReceiverOptions,
  destination: EventStore,
  owned: bool,
  auth: MessageAuthentication,
  auth_options: RelayAuthOptions,
  control: ReceiverControl,
  errors: Subject<GiftWrapReceiverError>,
  results: Subject<GiftWrapReadResult>,
  relays: Rx<Vec<String>>,
  read_relays: Rx<Vec<String>>,
  activity: watch::Sender<()>,
  restored: OnceCell<()>,
  progress: Mutex<Progress>,
  candidates: Mutex<Option<Candidates>>,
  processing: Mutex<HashMap<String, Arc<Work>>>,
  layers: Layers,
  permits: Arc<Semaphore>,
}

impl Inbox {
  fn changed(&self) {
    self.activity.send_replace(());
  }
  fn report(&self, operation: GiftWrapOperation, error: MessageError, event_id: Option<&str>) {
    let _ = self.errors.clone().on_next(GiftWrapReceiverError {
      operation,
      error,
      event_id: event_id.map(str::to_owned),
      failure: None,
    });
  }
  fn loaded(&self) -> Vec<Event> {
    self
      .options
      .event_store
      .get_by_filters(std::slice::from_ref(&self.options.filter))
  }
  fn envelope(&self, id: &str) -> Option<Event> {
    self
      .options
      .event_store
      .get_event(id)
      .filter(|event| self.options.filter.matches(event))
  }
  fn validate(&self, event: &Event) -> Result<(), MessageError> {
    let mut recipients = event
      .tags
      .iter()
      .filter(|tag| tag.first().is_some_and(|key| key == "p"));
    if event.kind != 1059
      || recipients.next().and_then(|tag| tag.get(1)) != Some(&self.options.pubkey)
      || recipients.next().is_some()
    {
      return Err(MessageError::InvalidGiftWrap(
        "expected one recipient matching this account",
      ));
    }
    Ok(())
  }
  fn ingest(&self, event: Event) -> Result<Event, MessageError> {
    self.validate(&event)?;
    self
      .options
      .event_store
      .add(event)
      .ok_or(MessageError::InvalidGiftWrap(
        "event store rejected envelope",
      ))
  }
  async fn rumor(&self, id: &str) -> Result<Option<Event>, MessageError> {
    match &self.options.async_rumor_store {
      Some(store) => store.get_event(id).await,
      None => self.destination.try_get_event(id),
    }
    .map_err(|_| MessageError::Storage)
  }
  async fn store(&self, rumor: CachedEvent) -> Result<(), MessageError> {
    match &self.options.async_rumor_store {
      Some(store) => store.add_cached(rumor).await,
      None => self.destination.try_add_cached(rumor),
    }
    .map_err(|_| MessageError::Storage)?
    .ok_or(MessageError::Storage)?;
    Ok(())
  }
  fn state(&self, events: Vec<Event>) -> GiftWrapDecryptionState {
    let mut state = GiftWrapDecryptionState {
      total: events.len(),
      ..Default::default()
    };
    for event in events {
      if self
        .options
        .event_store
        .get_cached_event(&event.id)
        .as_ref()
        .is_some_and(is_gift_wrap_unlocked)
      {
        state.unlocked += 1;
      }
      if self
        .processing
        .lock()
        .get(&event.id)
        .is_some_and(|work| work.active())
      {
        state.pending += 1;
      }
      if let Some(failure) = self.progress.lock().failure(&event.id) {
        state.errors.insert(event.id, failure);
      }
    }
    state.locked = state.total - state.unlocked;
    state
  }
}

struct Owner {
  core: Arc<Inbox>,
  background: Mutex<Option<Subscription>>,
}

impl Owner {
  fn stop(&self) {
    self.core.auth.clear();
    self.core.control.stop(&self.background);
    self.core.progress.lock().stop();
    // A caller can keep a cancelled future parked indefinitely. It must not
    // occupy a reader slot in a later generation.
    self.core.processing.lock().retain(|_, work| work.active());
    self.core.changed();
  }

  fn dispose(&self) {
    let core = &self.core;
    if core.control.destroyed.is_cancelled() {
      return;
    }
    core.auth.clear();
    core.control.dispose(&self.background);
    core.candidates.lock().take();
    core.processing.lock().clear();
    if core.owned {
      core.destination.dispose();
    }
    core.errors.clone().on_termination(Termination::Completed);
    core.results.clone().on_termination(Termination::Completed);
  }
}

impl Drop for Owner {
  fn drop(&mut self) {
    self.dispose();
  }
}

#[derive(Clone)]
pub struct GiftWrapReceiver {
  owner: Arc<Owner>,
  receive: Rx<GiftWrapReadResult, MessageError>,
  watch: Rx<GiftWrapReadResult, MessageError>,
}

impl GiftWrapReceiver {
  pub fn new(mut options: GiftWrapReceiverOptions) -> Result<Self, MessageError> {
    if !is_hex_key(&options.pubkey) {
      return Err(MessageError::InvalidPubkey);
    }
    if [
      options.max_queued,
      options.decryption_concurrency,
      options.processing_concurrency.unwrap_or(1),
    ]
    .into_iter()
    .any(|count| !(1..=Semaphore::MAX_PERMITS).contains(&count) || count as u64 > MAX_SAFE_INTEGER)
    {
      return Err(MessageError::InvalidConfiguration(
        "invalid gift wrap processing capacity",
      ));
    }
    if !(1..=MAX_SAFE_INTEGER).contains(&options.retry_policy.max_attempts) {
      return Err(MessageError::InvalidConfiguration(
        "invalid retry attempt limit",
      ));
    }
    let owned = options.rumor_store.is_none() && options.async_rumor_store.is_none();
    let destination: EventStore = match (&options.rumor_store, &options.async_rumor_store) {
      (Some(_), Some(_)) => {
        return Err(MessageError::InvalidConfiguration(
          "provide one rumor store",
        ));
      }
      (Some(store), None) => (**store).clone(),
      (None, Some(store)) => (***store).clone(),
      (None, None) => (*RumorStore::new()).clone(),
    };
    if destination.ptr_eq(&options.event_store) {
      return Err(MessageError::InvalidConfiguration(
        "rumors require a separate store",
      ));
    }
    let filter = &mut options.filter;
    filter.kinds = Some(vec![1059]);
    filter
      .tags
      .insert("#p".into(), vec![options.pubkey.clone()]);
    filter.since = None;
    filter.until = None;
    filter.search = None;
    filter.limit = None;
    let errors = Subject::shared();
    let (auth, auth_options) = history::authentication(&options, &errors);
    let (relays, read_relays) = history::routes(&options);
    let core = Arc::new(Inbox {
      control: ReceiverControl::new(options.auto_unlock),
      permits: Arc::new(Semaphore::new(options.decryption_concurrency)),
      options,
      destination,
      owned,
      auth,
      auth_options,
      errors,
      results: Subject::shared(),
      relays,
      read_relays,
      activity: watch::channel(()).0,
      restored: OnceCell::new(),
      progress: Mutex::default(),
      candidates: Mutex::default(),
      processing: Mutex::default(),
      layers: Layers::default(),
    });
    let receive = core.receive();
    let watch = core.watch(receive.clone());
    Ok(Self {
      owner: Arc::new(Owner {
        core,
        background: Mutex::default(),
      }),
      receive,
      watch,
    })
  }

  fn core(&self) -> &Arc<Inbox> {
    &self.owner.core
  }
  pub fn pubkey(&self) -> &str {
    &self.core().options.pubkey
  }
  pub fn event_store(&self) -> &EventStore {
    &self.core().options.event_store
  }
  pub fn pool(&self) -> Arc<dyn MessagePool> {
    self.core().options.pool.clone()
  }
  pub fn signer(&self) -> Option<Arc<dyn Signer>> {
    self.core().options.signer.clone()
  }
  pub fn rumor_store(&self) -> &EventStore {
    &self.core().destination
  }
  pub async fn get_rumor(&self, id: &str) -> Result<Option<Event>, MessageError> {
    self.core().rumor(id).await
  }
  pub async fn get_rumors(&self, filters: &[Filter]) -> Result<Vec<Event>, MessageError> {
    match &self.core().options.async_rumor_store {
      Some(store) => store.get_timeline(filters).await,
      None => self.rumor_store().try_get_timeline(filters),
    }
    .map_err(|_| MessageError::Storage)
  }
  pub fn relays(&self) -> Rx<Vec<String>> {
    self.core().relays.clone()
  }
  pub fn read_relays(&self) -> Rx<Vec<String>> {
    self.core().read_relays.clone()
  }
  pub fn gift_wraps(&self) -> Rx<Vec<Event>> {
    rx::observable::watch_events_updates(
      self
        .event_store()
        .timeline(std::slice::from_ref(&self.core().options.filter)),
      self.event_store(),
    )
  }
  pub fn rumors(&self) -> Rx<Vec<Event>> {
    self.rumor_store().timeline(&[Filter::default()])
  }
  pub fn decryption_state(&self) -> Rx<GiftWrapDecryptionState> {
    let core = self.core().clone();
    self
      .gift_wraps()
      .combine_latest(observe(&core.activity))
      .map(move |(events, ())| core.state(events))
      .into_cloneable_boxed()
  }
  pub fn errors(&self) -> Rx<GiftWrapReceiverError> {
    self.core().errors.clone().into_cloneable_boxed()
  }
  pub fn receive(&self) -> Rx<GiftWrapReadResult, MessageError> {
    self.receive.clone()
  }
  pub fn watch(&self) -> Rx<GiftWrapReadResult, MessageError> {
    self.watch.clone()
  }
  pub fn lifecycle(&self) -> Rx<MessageLifecycle> {
    self.core().control.lifecycle()
  }
  pub fn auto_unlock(&self) -> Rx<bool> {
    self.core().control.auto_unlock()
  }
  pub fn auto_unlock_enabled(&self) -> bool {
    *self.core().control.auto.borrow()
  }
  pub fn set_auto_unlock(&self, enabled: bool) -> Result<(), MessageError> {
    self.core().control.set_auto_unlock(enabled)
  }
  pub fn is_disposed(&self) -> bool {
    self.core().control.destroyed.is_cancelled()
  }
  pub async fn ready(&self) -> Result<(), MessageError> {
    self.core().ready().await
  }
  pub async fn ingest(&self, event: Event) -> Result<Event, MessageError> {
    self.core().control.context()?;
    self.core().ingest(event)
  }
  pub async fn start(&self) -> Result<(), MessageError> {
    let owner = Arc::downgrade(&self.owner);
    let source = self
      .watch()
      .do_before_termination(move |end| {
        if let Termination::Error(error) = end
          && let Some(owner) = owner.upgrade()
        {
          owner
            .core
            .report(GiftWrapOperation::Read, error.clone(), None);
          owner.stop();
        }
      })
      .into_cloneable_boxed();
    self.core().control.start(&self.owner.background, source)
  }
  pub fn stop(&self) {
    self.owner.stop();
  }
  pub fn dispose(&self) {
    self.owner.dispose()
  }
  pub fn auth_options(&self) -> RelayAuthOptions {
    self.core().auth_options.clone()
  }
  pub(crate) fn authentication(&self) -> MessageAuthentication {
    self.core().auth.clone()
  }
  pub fn auth_requests(&self) -> Rx<Vec<MessageAuthRequest>> {
    self.authentication().requests()
  }
  pub fn current_auth_requests(&self) -> Vec<MessageAuthRequest> {
    self.core().auth.current_requests()
  }
  pub fn has_auth_request(&self, url: &str) -> bool {
    self.core().auth.has_request(url)
  }
  pub async fn authenticate(&self, url: &str) -> Result<(), MessageError> {
    self.core().control.context()?;
    self.core().auth.authenticate(url).await
  }
  pub async fn authenticate_all(&self) -> Result<Vec<MessageAuthenticationResult>, MessageError> {
    self.core().control.context()?;
    self.core().auth.authenticate_all().await
  }
}
#[cfg(test)]
mod tests;
