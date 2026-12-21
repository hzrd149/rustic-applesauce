use super::super::{
  MessageAuthRequest, MessageAuthentication, MessageAuthenticationResult, MessageError,
  MessageLifecycle, MessageOperationOptions, MessagePool, ReceiverControl, as_loader_error,
  bounded_work, cache_events, observe, until_cancelled,
};
use super::mailboxes::{Mailbox, history_filters, mailboxes, reconcile};
use super::{
  LegacyDecryptionState, LegacyMessageDecryptor, LegacyMessageDecryptorOptions,
  LegacyMessageHistoryOptions, LegacyMessagesSyncStatus, LegacyReadResult, LegacyReceiverError,
  LegacyReceiverOperation,
};
use crate::common::helpers::get_legacy_message_correspondent;
use crate::helpers::{EncryptedContentCache, is_hex_key, merge_relay_sets, unix_now};
use crate::loaders::{
  CacheRequest, Input, TimelineFilterMap, TimelineLoader, TimelineLoaderOptions, TimelineStatus,
  TimelineWindow, create_filter_map_timeline_loader,
};
use crate::relay::protocol::RelayAuthOptions;
use crate::rx::{self, ObservableExt, Observer, Rx, Subject, Subscription, Termination};
use crate::signers::Signer;
use crate::store::EventStore;
use crate::streams::BoxStream;
use crate::{Event, Filter};
use parking_lot::Mutex;
use std::ops::Deref;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub struct LegacyInboxReceiverOptions {
  pub pubkey: String,
  pub event_store: EventStore,
  pub pool: Arc<dyn MessagePool>,
  pub signer: Option<Arc<dyn Signer>>,
  pub decryptor: Option<LegacyMessageDecryptor>,
  pub cache_request: Option<CacheRequest>,
  pub decryption_cache: Option<Arc<dyn EncryptedContentCache>>,
  pub fallback_relays: Vec<String>,
  pub fallback_stream: Option<Rx<Vec<String>>>,
  pub auto_unlock: bool,
  pub auto_auth: bool,
  pub auth_options: RelayAuthOptions,
  pub timeout: Duration,
  pub decryption_timeout: Option<Duration>,
  pub history_span: u64,
}

impl LegacyInboxReceiverOptions {
  pub fn new(pubkey: String, event_store: EventStore, pool: Arc<dyn MessagePool>) -> Self {
    Self {
      pubkey,
      event_store,
      pool,
      signer: None,
      decryptor: None,
      cache_request: None,
      decryption_cache: None,
      fallback_relays: vec![],
      fallback_stream: None,
      auto_unlock: false,
      auto_auth: false,
      auth_options: RelayAuthOptions::default(),
      timeout: Duration::from_secs(4),
      decryption_timeout: None,
      history_span: 30 * 86400,
    }
  }
  pub(super) fn fallback(&self) -> Rx<Vec<String>> {
    self
      .fallback_stream
      .clone()
      .unwrap_or_else(|| rx::of(self.fallback_relays.clone()))
  }
}

struct Inbox {
  options: LegacyInboxReceiverOptions,
  correspondent: Option<String>,
  mailboxes: [Mailbox; 2],
  control: ReceiverControl,
  auth: MessageAuthentication,
  auth_options: RelayAuthOptions,
  decryptor: LegacyMessageDecryptor,
  errors: Subject<LegacyReceiverError>,
  cache_error: watch::Sender<Option<MessageError>>,
}

impl Inbox {
  fn filters(&self) -> Vec<Filter> {
    self
      .mailboxes
      .iter()
      .map(|mailbox| mailbox.filter.clone())
      .collect()
  }
  fn loaded(&self) -> Vec<Event> {
    self.options.event_store.get_by_filters(&self.filters())
  }
  fn belongs(&self, event: &Event) -> bool {
    self.correspondent.as_deref().is_none_or(|peer| {
      get_legacy_message_correspondent(event, &self.options.pubkey) == Some(peer)
    })
  }
  fn loaded_event(&self, id: &str) -> Option<Event> {
    self
      .options
      .event_store
      .get_event(id)
      .filter(|event| self.decryptor.is_own_message(event) && self.belongs(event))
  }
  fn report(&self, error: LegacyReceiverError) {
    let _ = self.errors.clone().on_next(error);
  }

  fn hydrate<T: Send + 'static>(
    self: &Arc<Self>,
    filters: Vec<Filter>,
    generation: CancellationToken,
    signal: CancellationToken,
  ) -> Rx<T> {
    let Some(cache) = &self.options.cache_request else {
      return rx::empty();
    };
    let this = self.clone();
    let errors = self.clone();
    let events = cache_events(cache, filters, self.options.timeout)
      .do_before_termination(move |end| {
        if matches!(end, Termination::Completed) {
          this.cache_error.send_replace(None);
        }
      })
      .into_cloneable_boxed();
    let store = self.options.event_store.clone();
    until_cancelled(until_cancelled(events, generation), signal)
      .map(move |event| {
        store.add(event);
      })
      .catch(move |error| {
        errors.cache_error.send_replace(Some(error.clone()));
        errors.report(LegacyReceiverError {
          operation: LegacyReceiverOperation::Cache,
          error,
          event_id: None,
          mailbox: None,
          relays: vec![],
          failure: None,
        });
        rx::empty()
      })
      .filter_map(|_| None)
      .into_cloneable_boxed()
  }

  fn process(self: &Arc<Self>) -> Rx<LegacyReadResult> {
    let this = self.clone();
    self.decryptor.process(
      self.options.event_store.filters(&self.filters(), false),
      self.control.auto_unlock(),
      Some(Arc::new(move |error| this.report(error))),
    )
  }

  fn live(self: &Arc<Self>, generation: CancellationToken) -> Rx<LegacyReadResult> {
    let since = unix_now().saturating_sub(self.options.history_span);
    let streams = self.mailboxes.iter().map(|mailbox| {
      let this = self.clone();
      let name = mailbox.name.clone();
      let generation = generation.clone();
      let filter = Filter {
        since: Some(since),
        ..mailbox.filter.clone()
      };
      rx::switch_map(mailbox.relays.clone(), move |relays| {
        if relays.is_empty() {
          return rx::empty();
        }
        let source = this.options.pool.read_with_auth(
          relays.clone(),
          vec![filter.clone()],
          true,
          this.auth_options.clone(),
        );
        let this = this.clone();
        let name = name.clone();
        let store = this.options.event_store.clone();
        until_cancelled(source, generation.clone())
          .map(move |event| {
            store.add(event);
          })
          .catch(move |error| {
            this.report(LegacyReceiverError {
              operation: LegacyReceiverOperation::Read,
              error,
              event_id: None,
              mailbox: Some(name.clone()),
              relays: relays.clone(),
              failure: None,
            });
            rx::empty()
          })
          .filter_map(|_| None)
          .into_cloneable_boxed()
      })
    });
    rx::merge(streams)
  }

  fn receive(self: &Arc<Self>) -> Rx<LegacyReadResult, MessageError> {
    let this = self.clone();
    rx::defer(move || {
      let signal = match this.control.context() {
        Ok(token) => token,
        Err(error) => return rx::throw_error(error),
      };
      until_cancelled(
        this.process().with_error_type().into_cloneable_boxed(),
        signal,
      )
    })
    .share()
    .into_cloneable_boxed()
  }
  fn watch(
    self: &Arc<Self>,
    receive: Rx<LegacyReadResult, MessageError>,
  ) -> Rx<LegacyReadResult, MessageError> {
    let this = self.clone();
    rx::defer(move || {
      let signal = match this.control.context() {
        Ok(token) => token,
        Err(error) => return rx::throw_error(error),
      };
      let live = this.live(signal.clone()).with_error_type();
      let processing = receive.clone().merge(live).into_cloneable_boxed();
      let source = if this.correspondent.is_none() {
        this
          .hydrate(
            this.filters(),
            signal.clone(),
            this.control.destroyed.clone(),
          )
          .with_error_type()
          .concat(processing)
          .into_cloneable_boxed()
      } else {
        processing
      };
      until_cancelled(source, signal)
    })
    .share()
    .into_cloneable_boxed()
  }
}

#[derive(Clone)]
pub struct LegacyInboxReceiver {
  core: Arc<Inbox>,
  // The subscribed sources reference only the inbox. Dropping the last handle
  // releases the subscriptions even when no explicit stop was requested.
  background: Arc<Mutex<Option<Subscription>>>,
  receive: Rx<LegacyReadResult, MessageError>,
  watch: Rx<LegacyReadResult, MessageError>,
}

impl LegacyInboxReceiver {
  pub fn new(options: LegacyInboxReceiverOptions) -> Result<Self, MessageError> {
    Self::build(options, None)
  }
  fn build(
    options: LegacyInboxReceiverOptions,
    correspondent: Option<String>,
  ) -> Result<Self, MessageError> {
    if !is_hex_key(&options.pubkey)
      || correspondent
        .as_deref()
        .is_some_and(|peer| !is_hex_key(peer))
    {
      return Err(MessageError::InvalidPubkey);
    }
    let errors = Subject::shared();
    let cache_errors = errors.clone();
    let decryptor = options.decryptor.clone().unwrap_or_else(|| {
      LegacyMessageDecryptor::new(LegacyMessageDecryptorOptions {
        pubkey: options.pubkey.clone(),
        signer: options.signer.clone(),
        event_store: Some(options.event_store.clone()),
        decryption_cache: options.decryption_cache.clone(),
        decryption_timeout: options.decryption_timeout,
        on_cache_error: Some(Arc::new(move |error| {
          let _ = cache_errors.clone().on_next(error);
        })),
      })
    });
    if decryptor.pubkey() != options.pubkey {
      return Err(MessageError::SignerMismatch);
    }
    let auth = MessageAuthentication::new(
      options.pool.clone(),
      options.pubkey.clone(),
      options.signer.clone(),
      false,
    );
    let mut auth_options = options.auth_options.clone();
    if correspondent.is_none() {
      if options.auto_auth {
        let tracker = auth.clone();
        let events = errors.clone();
        let original = auth_options.on_auth_required.take();
        auth_options.on_auth_required = Some(Arc::new(move |ctx| {
          let tracker = tracker.clone();
          let mut events = events.clone();
          let original = original.clone();
          Box::pin(async move {
            if let Some(handler) = original {
              handler(ctx.clone()).await?;
            }
            if let Err(error) = tracker.authenticate(&ctx.url).await {
              let _ = events.on_next(LegacyReceiverError {
                operation: LegacyReceiverOperation::Read,
                error,
                event_id: None,
                mailbox: None,
                relays: vec![ctx.url],
                failure: None,
              });
            }
            Ok(())
          })
        }));
      }
      auth_options = auth.configure(auth_options);
    }
    let mailboxes = mailboxes(
      &options.event_store,
      &options.pubkey,
      correspondent.as_deref(),
      options.fallback(),
    );
    let control = ReceiverControl::new(options.auto_unlock);
    let core = Arc::new(Inbox {
      options,
      correspondent,
      mailboxes,
      control,
      auth,
      auth_options,
      decryptor,
      errors,
      cache_error: watch::channel(None).0,
    });
    let receive = core.receive();
    let watch = core.watch(receive.clone());
    Ok(Self {
      core,
      background: Arc::default(),
      receive,
      watch,
    })
  }

  pub fn pubkey(&self) -> &str {
    &self.core.options.pubkey
  }
  pub fn pool(&self) -> Arc<dyn MessagePool> {
    self.core.options.pool.clone()
  }
  pub fn signer(&self) -> Option<Arc<dyn Signer>> {
    self.core.options.signer.clone()
  }
  pub fn event_store(&self) -> &EventStore {
    &self.core.options.event_store
  }
  pub fn decryptor(&self) -> &LegacyMessageDecryptor {
    &self.core.decryptor
  }
  pub fn filters(&self) -> Vec<Filter> {
    self.core.filters()
  }
  pub fn relays(&self) -> Rx<Vec<String>> {
    rx::combine_latest(
      self
        .core
        .mailboxes
        .iter()
        .map(|mailbox| mailbox.relays.clone()),
    )
    .map(|lists| merge_relay_sets(lists.into_iter().flatten()))
    .distinct_until_changed()
    .into_cloneable_boxed()
  }
  pub fn messages(&self) -> Rx<Vec<Event>> {
    rx::observable::watch_events_updates(
      self.event_store().timeline(&self.filters()),
      self.event_store(),
    )
  }
  pub fn decryption_state(&self) -> Rx<LegacyDecryptionState> {
    self.decryptor().observe_state(self.messages())
  }
  pub fn errors(&self) -> Rx<LegacyReceiverError> {
    self.core.errors.clone().into_cloneable_boxed()
  }
  pub fn cache_error(&self) -> Rx<Option<MessageError>> {
    observe(&self.core.cache_error)
  }
  pub fn receive(&self) -> Rx<LegacyReadResult, MessageError> {
    self.receive.clone()
  }
  pub fn watch(&self) -> Rx<LegacyReadResult, MessageError> {
    self.watch.clone()
  }
  pub fn auto_unlock(&self) -> Rx<bool> {
    self.core.control.auto_unlock()
  }
  pub fn auto_unlock_enabled(&self) -> bool {
    *self.core.control.auto.borrow()
  }
  pub fn set_auto_unlock(&self, enabled: bool) -> Result<(), MessageError> {
    self.core.control.set_auto_unlock(enabled)
  }
  pub(super) fn apply_auto_unlock(&self, enabled: bool) {
    self.core.control.apply_auto_unlock(enabled);
  }
  pub fn lifecycle(&self) -> Rx<MessageLifecycle> {
    self.core.control.lifecycle()
  }
  pub fn is_disposed(&self) -> bool {
    self.core.control.destroyed.is_cancelled()
  }
  pub fn start(&self) -> Result<(), MessageError> {
    self.core.control.start(&self.background, self.watch())
  }
  pub fn stop(&self) {
    self.core.auth.clear();
    self.core.control.stop(&self.background);
  }
  pub fn dispose(&self) {
    self.core.auth.clear();
    self.core.control.dispose(&self.background);
    self
      .core
      .errors
      .clone()
      .on_termination(Termination::Completed);
  }
  pub fn auth_options(&self) -> RelayAuthOptions {
    self.core.auth_options.clone()
  }
  pub(super) fn authentication(&self) -> MessageAuthentication {
    self.core.auth.clone()
  }
  pub fn auth_requests(&self) -> Rx<Vec<MessageAuthRequest>> {
    self.core.auth.requests()
  }
  pub fn current_auth_requests(&self) -> Vec<MessageAuthRequest> {
    self.core.auth.current_requests()
  }
  pub fn has_auth_request(&self, url: &str) -> bool {
    self.core.auth.has_request(url)
  }
  pub async fn authenticate(&self, url: &str) -> Result<(), MessageError> {
    self.core.control.context()?;
    self.core.auth.authenticate(url).await
  }
  pub async fn authenticate_all(&self) -> Result<Vec<MessageAuthenticationResult>, MessageError> {
    self.core.control.context()?;
    self.core.auth.authenticate_all().await
  }
  pub async fn unlock(&self, event: Option<&Event>) -> Result<(), MessageError> {
    self.unlock_with_options(event, Default::default()).await
  }
  pub async fn unlock_with_options(
    &self,
    event: Option<&Event>,
    options: MessageOperationOptions,
  ) -> Result<(), MessageError> {
    let signal = self.core.control.context()?;
    bounded_work(&signal, &options.signal, None, async {
      if let Some(event) = event {
        if !self.core.belongs(event) {
          return Err(MessageError::InvalidMessage);
        }
        self.decryptor().unlock(event, &signal).await.map(|_| ())
      } else {
        self
          .decryptor()
          .unlock_all(&self.core.loaded(), &signal)
          .await
      }
    })
    .await
  }

  pub async fn read_next(
    &self,
    options: MessageOperationOptions,
  ) -> Result<Option<LegacyReadResult>, MessageError> {
    let signal = self.core.control.context()?;
    bounded_work(
      &signal,
      &options.signal,
      None,
      self.decryptor().read_next(&self.core.loaded(), &signal),
    )
    .await
  }
  pub fn read_inbox(
    &self,
    options: MessageOperationOptions,
  ) -> BoxStream<Result<LegacyReadResult, MessageError>> {
    let this = self.clone();
    Box::pin(async_stream::try_stream! {
      while let Some(result) = this.read_next(options.clone()).await? {
        yield result;
      }
    })
  }
  pub async fn retry(
    &self,
    id: &str,
    options: MessageOperationOptions,
  ) -> Result<LegacyReadResult, MessageError> {
    let signal = self.core.control.context()?;
    bounded_work(&signal, &options.signal, None, async {
      let event = self.core.loaded_event(id).ok_or(MessageError::NotLoaded)?;
      self.decryptor().clear_failure(id);
      self.decryptor().read_result(&event, &signal).await
    })
    .await
  }
  pub fn retry_failed(
    &self,
    options: MessageOperationOptions,
  ) -> BoxStream<Result<LegacyReadResult, MessageError>> {
    let this = self.clone();
    Box::pin(async_stream::try_stream! {
      this.core.control.context()?;
      for id in this.decryptor().failed_event_ids() {
        if this.decryptor().failure(&id).is_some() && this.core.loaded_event(&id).is_some() {
          yield this.retry(&id, options.clone()).await?;
        }
      }
    })
  }

  pub fn sync(
    &self,
    options: LegacyMessageHistoryOptions,
  ) -> Rx<LegacyMessagesSyncStatus, MessageError> {
    let this = self.core.clone();
    rx::defer(move || {
      let signal = match this.control.context() {
        Ok(token) => token,
        Err(error) => return rx::throw_error(error),
      };
      if options.signal.is_cancelled() {
        return rx::throw_error(MessageError::Cancelled);
      }
      let filters = history_filters(&this.mailboxes, &options);
      let hydration = this
        .hydrate(filters.clone(), signal.clone(), options.signal.clone())
        .with_error_type();
      let sync = reconcile(
        &this.mailboxes,
        filters,
        options.follow_relays.unwrap_or(true),
        &this.options.event_store,
        this.options.pool.clone(),
        &this.auth_options,
        this.options.timeout,
      );
      let source = until_cancelled(hydration.concat(sync).into_cloneable_boxed(), signal);
      until_cancelled(source, options.signal.clone())
    })
  }
  pub async fn load_history(
    &self,
    mut options: LegacyMessageHistoryOptions,
  ) -> Result<LegacyMessagesSyncStatus, MessageError> {
    options.follow_relays = Some(false);
    rx::last_value_from(self.sync(options))
      .await
      .map_err(MessageError::from)
  }
}

#[derive(Clone)]
pub struct LegacyConversationReceiverOptions {
  pub correspondent: String,
  pub inbox: LegacyInboxReceiverOptions,
}

impl LegacyConversationReceiverOptions {
  pub fn new(correspondent: String, receiver: &LegacyInboxReceiver) -> Self {
    let mut inbox = receiver.core.options.clone();
    inbox.decryptor = Some(receiver.decryptor().clone());
    inbox.auth_options = receiver.auth_options();
    inbox.auto_unlock = receiver.auto_unlock_enabled();
    Self {
      correspondent,
      inbox,
    }
  }
}

#[derive(Clone)]
pub struct LegacyConversationReceiver {
  pub correspondent: String,
  receiver: LegacyInboxReceiver,
}

impl Deref for LegacyConversationReceiver {
  type Target = LegacyInboxReceiver;
  fn deref(&self) -> &Self::Target {
    &self.receiver
  }
}

impl LegacyConversationReceiver {
  pub fn new(options: LegacyConversationReceiverOptions) -> Result<Self, MessageError> {
    let correspondent = options.correspondent;
    let receiver = LegacyInboxReceiver::build(options.inbox, Some(correspondent.clone()))?;
    Ok(Self {
      correspondent,
      receiver,
    })
  }
  pub fn read_messages(
    &self,
    options: MessageOperationOptions,
  ) -> BoxStream<Result<LegacyReadResult, MessageError>> {
    self.read_inbox(options)
  }
  pub fn last_message(&self) -> Rx<Option<Event>> {
    let this = self.core.clone();
    let latest = self
      .messages()
      .map(|timeline| timeline.into_iter().next())
      .into_cloneable_boxed();
    let mut filters = self.filters();
    for filter in &mut filters {
      filter.limit = Some(1);
    }
    let hydration = this.hydrate(
      filters,
      this.control.destroyed.clone(),
      this.control.destroyed.clone(),
    );
    let restoration = rx::switch_map(
      latest
        .clone()
        .distinct_until_changed()
        .into_cloneable_boxed(),
      move |event| {
        let Some(event) = event else {
          return rx::empty();
        };
        if this.options.decryption_cache.is_none() {
          return rx::empty();
        }
        let this = this.clone();
        rx::cold(move || {
          let this = this.clone();
          let event = event.clone();
          futures_util::stream::once(async move {
            if tokio::time::timeout(this.options.timeout, this.decryptor.restore(&event))
              .await
              .is_err()
            {
              this.report(LegacyReceiverError {
                operation: LegacyReceiverOperation::Cache,
                error: MessageError::Timeout,
                event_id: Some(event.id),
                mailbox: None,
                relays: vec![],
                failure: None,
              });
            }
          })
        })
        .filter_map(|_| None)
        .into_cloneable_boxed()
      },
    );
    let updates = rx::merge([latest, restoration, hydration]);
    rx::share_replay(
      until_cancelled(updates, self.core.control.destroyed.clone()),
      1,
      true,
    )
  }

  pub fn create_timeline_loader(
    &self,
    mut options: TimelineLoaderOptions,
  ) -> Result<MessageTimelineLoader, MessageError> {
    self.core.control.context()?;
    let mailboxes = self.core.mailboxes.clone();
    let routes = rx::combine_latest(mailboxes.iter().map(|m| m.relays.clone()))
      .map(move |lists| {
        let mut map = TimelineFilterMap::new();
        for (urls, mailbox) in lists.into_iter().zip(&mailboxes) {
          for url in urls {
            map.entry(url).or_default().push(mailbox.filter.clone());
          }
        }
        map
      })
      .into_cloneable_boxed();
    options.event_store = Some(self.event_store().clone());
    options.cache = self.core.options.cache_request.clone();
    options.cache_filters = Some(self.filters().into());
    let pool = self.pool();
    let auth = self.auth_options();
    let read = move |urls, filters| {
      pool
        .read_with_auth(urls, filters, false, auth.clone())
        .map_err(as_loader_error)
        .into_cloneable_boxed()
    };
    let loader = create_filter_map_timeline_loader(read, routes, options)?;
    Ok(MessageTimelineLoader {
      loader,
      owner: self.core.clone(),
    })
  }
}

#[derive(Clone)]
pub struct MessageTimelineLoader {
  loader: TimelineLoader,
  owner: Arc<Inbox>,
}
impl MessageTimelineLoader {
  pub fn status(&self) -> Rx<Vec<TimelineStatus>> {
    self.loader.status()
  }
  pub fn load(&self, windows: impl Into<Input<TimelineWindow>>) -> Rx<Event, MessageError> {
    let source = self
      .loader
      .load(windows)
      .map_err(MessageError::from)
      .into_cloneable_boxed();
    let owner = self.owner.clone();
    rx::defer(move || match owner.control.context() {
      Ok(signal) => until_cancelled(source.clone(), signal),
      Err(error) => rx::throw_error(error),
    })
    .share()
    .into_cloneable_boxed()
  }
}

#[cfg(test)]
mod tests;
