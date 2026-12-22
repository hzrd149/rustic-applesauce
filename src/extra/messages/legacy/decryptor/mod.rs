use super::super::MessageError;
use crate::Event;
use crate::common::helpers::{is_valid_legacy_message, unlock_legacy_message};
use crate::helpers::{
  CachedEvent, EncryptedContentCache, get_encrypted_content, is_encrypted_content_from_cache,
  is_encrypted_content_unlocked, is_nip04_encrypted, is_p_tag, restore_encrypted_content,
  save_encrypted_content,
};
use crate::rx::{self, BehaviorSubject, ObservableExt, Observer, Rx};
use crate::signers::Signer;
use crate::store::EventStore;
use crate::streams::Capacity;
use futures_util::{
  FutureExt, StreamExt,
  future::{BoxFuture, Shared},
};
use indexmap::IndexMap;
use lru::LruCache;
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex as Queue, oneshot};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LegacyMessageFailureCode {
  InvalidMessage,
  SignerUnavailable,
  DecryptionFailed,
  Timeout,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LegacyRetry {
  Never,
  Manual,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LegacyMessageFailure {
  pub event_id: String,
  pub code: LegacyMessageFailureCode,
  pub cause: MessageError,
  pub attempts: usize,
  pub retry: LegacyRetry,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LegacyReadResult {
  Success(Event),
  Failed {
    event: Event,
    failure: LegacyMessageFailure,
  },
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LegacyDecryptionState {
  pub total: usize,
  pub unlocked: usize,
  pub locked: usize,
  pub pending: usize,
  pub errors: BTreeMap<String, MessageError>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LegacyMailbox {
  Incoming,
  Outgoing,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LegacyReceiverOperation {
  Read,
  Cache,
  Decrypt,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LegacyReceiverError {
  pub operation: LegacyReceiverOperation,
  pub error: MessageError,
  pub event_id: Option<String>,
  pub mailbox: Option<LegacyMailbox>,
  pub relays: Vec<String>,
  pub failure: Option<LegacyMessageFailure>,
}

pub type LegacyReceiverErrorHandler = Arc<dyn Fn(LegacyReceiverError) + Send + Sync>;

#[derive(Clone, Default)]
pub struct LegacyMessageDecryptorOptions {
  pub pubkey: String,
  pub signer: Option<Arc<dyn Signer>>,
  pub event_store: Option<EventStore>,
  pub decryption_cache: Option<Arc<dyn EncryptedContentCache>>,
  pub decryption_timeout: Option<Duration>,
  pub on_cache_error: Option<LegacyReceiverErrorHandler>,
}

#[derive(Default)]
struct Activity {
  attempts: usize,
  readers: usize,
  failure: Option<LegacyMessageFailure>,
}

type ReadFuture = Shared<BoxFuture<'static, Result<Option<Event>, MessageError>>>;

#[derive(Default)]
struct State {
  activity: IndexMap<String, Activity>,
  pending: HashMap<String, ReadFuture>,
}

struct Inner {
  options: LegacyMessageDecryptorOptions,
  activity_changed: BehaviorSubject<()>,
  signer_queue: Queue<()>,
  // Events outside a store still need a bounded place to retain sidecar data.
  local: Mutex<LruCache<String, CachedEvent>>,
  state: Mutex<State>,
}

#[derive(Clone)]
pub struct LegacyMessageDecryptor(Arc<Inner>);

struct Reader {
  owner: LegacyMessageDecryptor,
  id: String,
}

impl Drop for Reader {
  fn drop(&mut self) {
    self.owner.update(&self.id, |a| a.readers -= 1);
  }
}

impl LegacyMessageDecryptor {
  pub fn new(options: LegacyMessageDecryptorOptions) -> Self {
    Self(Arc::new(Inner {
      options,
      activity_changed: BehaviorSubject::shared(()),
      signer_queue: Queue::default(),
      local: Mutex::new(LruCache::new(
        NonZeroUsize::new(512).expect("positive event capacity"),
      )),
      state: Mutex::default(),
    }))
  }
  pub fn pubkey(&self) -> &str {
    &self.0.options.pubkey
  }
  fn timeout(&self) -> Duration {
    self
      .0
      .options
      .decryption_timeout
      .unwrap_or(Duration::from_secs(60))
  }
  pub fn is_own_message(&self, event: &Event) -> bool {
    is_valid_legacy_message(event)
      && (event.pubkey == self.pubkey()
        || event
          .tags
          .iter()
          .any(|tag| is_p_tag(tag) && tag[1] == self.pubkey()))
  }

  fn cached(&self, id: &str) -> Option<CachedEvent> {
    self
      .0
      .options
      .event_store
      .as_ref()
      .and_then(|store| store.get_cached_event(id))
      .or_else(|| self.0.local.lock().get(id).cloned())
  }
  pub fn plaintext(&self, id: &str) -> Option<String> {
    self
      .cached(id)
      .and_then(|event| get_encrypted_content(&event).map(str::to_owned))
  }
  pub(super) fn current(&self, event: &Event) -> CachedEvent {
    self
      .cached(&event.id)
      .filter(|known| known.as_ref() == event)
      .unwrap_or_else(|| event.clone().into())
  }
  fn notify(&self) {
    // Deliver after releasing the state lock so an observer can synchronously
    // read the updated failure or clear it before the operation returns.
    let _ = self.0.activity_changed.clone().on_next(());
  }
  pub(super) fn remember(&self, message: CachedEvent) {
    self.clear_failure(&message.id);
    if !self
      .0
      .options
      .event_store
      .as_ref()
      .is_some_and(|store| store.has_event(&message.id))
    {
      self.0.local.lock().put(message.id.clone(), message);
    }
    self.notify();
  }

  fn cache_error(&self, event: &Event, error: MessageError) {
    if let Some(handler) = &self.0.options.on_cache_error {
      handler(LegacyReceiverError {
        operation: LegacyReceiverOperation::Cache,
        error,
        event_id: Some(event.id.clone()),
        mailbox: None,
        relays: vec![],
        failure: None,
      });
    }
  }

  pub async fn restore(&self, event: &Event) {
    let Some(cache) = &self.0.options.decryption_cache else {
      return;
    };
    let mut cached = self.current(event);
    if !is_encrypted_content_unlocked(&cached) {
      match restore_encrypted_content(&mut cached, cache.as_ref()).await {
        Ok(Some(_)) => self.remember(cached),
        Ok(None) => {}
        Err(error) => self.cache_error(event, error.into()),
      }
    }
  }

  async fn decrypt(&self, event: &Event) -> Result<Option<Event>, MessageError> {
    self.restore(event).await;
    if !self.has_readers(&event.id) {
      return Ok(None);
    }
    if !is_encrypted_content_unlocked(&self.current(event)) {
      if !is_nip04_encrypted(&event.content) {
        return Err(MessageError::InvalidMessage);
      }
      let _prompt = self.0.signer_queue.lock().await;
      if !self.has_readers(&event.id) {
        return Ok(None);
      }
      let mut current = self.current(event);
      if !is_encrypted_content_unlocked(&current) {
        let signer = self
          .0
          .options
          .signer
          .as_ref()
          .ok_or(MessageError::SignerUnavailable)?;
        unlock_legacy_message(&mut current, self.pubkey(), signer.as_ref()).await?;
        self.remember(current);
      }
    }
    let current = self.current(event);
    if let Some(cache) = &self.0.options.decryption_cache
      && !is_encrypted_content_from_cache(&current)
      && let Err(error) = save_encrypted_content(&current, cache.as_ref()).await
    {
      self.cache_error(event, error.into());
    }
    Ok(Some(event.clone()))
  }

  fn update(&self, id: &str, change: impl FnOnce(&mut Activity)) {
    let mut state = self.0.state.lock();
    let activity = state.activity.entry(id.to_owned()).or_default();
    change(activity);
    if activity.readers == 0 && activity.failure.is_none() {
      state.activity.shift_remove(id);
    }
    drop(state);
    self.notify();
  }

  fn has_readers(&self, id: &str) -> bool {
    self
      .0
      .state
      .lock()
      .activity
      .get(id)
      .is_some_and(|a| a.readers != 0)
  }

  fn enter(&self, event: &Event) -> Result<(Reader, ReadFuture), MessageError> {
    let id = event.id.clone();
    let mut state = self.0.state.lock();
    let (future, started) = if let Some(current) = state.pending.get(&id) {
      (current.clone(), false)
    } else {
      if state.pending.len() >= 512 {
        return Err(MessageError::Busy);
      }
      let (reply, receiver) = oneshot::channel();
      let future = async move { receiver.await.unwrap_or(Err(MessageError::Cancelled)) }
        .boxed()
        .shared();
      state.pending.insert(id.clone(), future.clone());
      let this = self.clone();
      let event = event.clone();
      // The timeout is per reader. A signer prompt may outlive every reader,
      // and a later subscriber should be able to join it until it settles.
      tokio::spawn(async move {
        let result = this.decrypt(&event).await;
        this.0.state.lock().pending.remove(&event.id);
        let _ = reply.send(result);
      });
      (future, true)
    };
    let activity = state.activity.entry(id.clone()).or_default();
    activity.readers += 1;
    activity.attempts += usize::from(started);
    drop(state);
    self.notify();
    Ok((
      Reader {
        owner: self.clone(),
        id,
      },
      future,
    ))
  }

  fn record(&self, event: &Event, cause: MessageError) -> LegacyMessageFailure {
    let code = if cause == MessageError::Timeout {
      LegacyMessageFailureCode::Timeout
    } else if !is_nip04_encrypted(&event.content) {
      LegacyMessageFailureCode::InvalidMessage
    } else if cause == MessageError::SignerUnavailable {
      LegacyMessageFailureCode::SignerUnavailable
    } else {
      LegacyMessageFailureCode::DecryptionFailed
    };
    let retry = if code == LegacyMessageFailureCode::InvalidMessage {
      LegacyRetry::Never
    } else {
      LegacyRetry::Manual
    };
    let mut failure = LegacyMessageFailure {
      event_id: event.id.clone(),
      code,
      cause,
      attempts: 0,
      retry,
    };
    self.update(&event.id, |activity| {
      failure.attempts = activity.attempts.max(1);
      activity.failure = Some(failure.clone());
    });
    failure
  }

  pub async fn unlock(
    &self,
    event: &Event,
    signal: &CancellationToken,
  ) -> Result<Option<Event>, MessageError> {
    if signal.is_cancelled() {
      return Err(MessageError::Cancelled);
    }
    if !self.is_own_message(event) {
      return Ok(None);
    }
    let (_reader, pending) = self.enter(event)?;
    let result = tokio::select! {
      biased;
      _ = signal.cancelled() => return Err(MessageError::Cancelled),
      result = tokio::time::timeout(self.timeout(), pending) => result.unwrap_or(Err(MessageError::Timeout))
    };
    match &result {
      Err(cause) => {
        self.record(event, cause.clone());
      }
      Ok(_) => self.clear_failure(&event.id),
    }
    result
  }

  pub fn read(&self, event: Event) -> Rx<Event, MessageError> {
    let this = self.clone();
    rx::try_cold(move || {
      let this = this.clone();
      let event = event.clone();
      async_stream::stream! {
        match this.unlock(&event, &CancellationToken::new()).await {
          Ok(Some(event)) => yield Ok(event),
          Ok(None) => {},
          Err(error) => yield Err(error),
        }
      }
    })
  }

  pub async fn unlock_all(
    &self,
    events: &[Event],
    signal: &CancellationToken,
  ) -> Result<(), MessageError> {
    for event in events {
      if signal.is_cancelled() {
        return Err(MessageError::Cancelled);
      }
      if self.should_unlock(event)
        && self.unlock(event, signal).await.is_err()
        && signal.is_cancelled()
      {
        return Err(MessageError::Cancelled);
      }
    }
    Ok(())
  }

  pub async fn read_result(
    &self,
    event: &Event,
    signal: &CancellationToken,
  ) -> Result<LegacyReadResult, MessageError> {
    let cause = match self.unlock(event, signal).await {
      Ok(Some(event)) => return Ok(LegacyReadResult::Success(event)),
      Ok(None) => MessageError::InvalidMessage,
      Err(MessageError::Cancelled) => return Err(MessageError::Cancelled),
      Err(error) => error,
    };
    let failure = self
      .failure(&event.id)
      .unwrap_or_else(|| self.record(event, cause));
    Ok(LegacyReadResult::Failed {
      event: event.clone(),
      failure,
    })
  }

  pub async fn read_next(
    &self,
    events: &[Event],
    signal: &CancellationToken,
  ) -> Result<Option<LegacyReadResult>, MessageError> {
    for event in events {
      if signal.is_cancelled() {
        return Err(MessageError::Cancelled);
      }
      if self.should_unlock(event) && !self.has_readers(&event.id) {
        return self.read_result(event, signal).await.map(Some);
      }
    }
    Ok(None)
  }

  pub fn clear_failure(&self, id: &str) {
    if self.failure(id).is_some() {
      self.update(id, |a| a.failure = None);
    }
  }
  pub fn failure(&self, id: &str) -> Option<LegacyMessageFailure> {
    self
      .0
      .state
      .lock()
      .activity
      .get(id)
      .and_then(|a| a.failure.clone())
  }
  pub fn failed_event_ids(&self) -> Vec<String> {
    self
      .0
      .state
      .lock()
      .activity
      .iter()
      .filter(|(_, a)| a.failure.is_some())
      .map(|(id, _)| id.clone())
      .collect()
  }
  pub fn should_unlock(&self, event: &Event) -> bool {
    !is_encrypted_content_unlocked(&self.current(event)) && self.failure(&event.id).is_none()
  }
  pub fn state(&self, events: &[Event]) -> LegacyDecryptionState {
    let mut counts = LegacyDecryptionState {
      total: events.len(),
      ..Default::default()
    };
    for event in events {
      if is_encrypted_content_unlocked(&self.current(event)) {
        counts.unlocked += 1;
        continue;
      }
      let state = self.0.state.lock();
      if let Some(activity) = state.activity.get(&event.id) {
        counts.pending += usize::from(activity.readers > 0);
        if let Some(failure) = &activity.failure {
          counts
            .errors
            .insert(event.id.clone(), failure.cause.clone());
        }
      }
    }
    counts.locked = counts.total - counts.unlocked;
    counts
  }
  pub fn observe_state(&self, events: Rx<Vec<Event>>) -> Rx<LegacyDecryptionState> {
    let this = self.clone();
    events
      .combine_latest(self.0.activity_changed.clone())
      .map(move |(events, _)| this.state(&events))
      .into_cloneable_boxed()
  }

  pub fn process(
    &self,
    events: Rx<Event>,
    auto_unlock: Rx<bool>,
    on_error: Option<LegacyReceiverErrorHandler>,
  ) -> Rx<LegacyReadResult> {
    let this = self.clone();
    let enabled = auto_unlock.distinct_until_changed().into_cloneable_boxed();
    rx::switch_map(enabled, move |enabled| {
      let events = events.clone();
      let this = this.clone();
      let on_error = on_error.clone();
      rx::cold(move || {
        let capacity = Capacity::new(512).expect("positive inbox capacity");
        let mut input = rx::primed(rx::bounded(events.clone(), capacity));
        let this = this.clone();
        let on_error = on_error.clone();
        async_stream::stream! {
          let report = |operation, error, event_id, failure| {
            if let Some(handler) = &on_error {
              handler(LegacyReceiverError {
                operation, error, event_id, failure, mailbox: None, relays: vec![],
              });
            }
          };
          while let Some(item) = input.next().await {
            let event = match item {
              Ok(event) => event,
              Err(crate::StreamError::Lagged { missed }) => {
                report(LegacyReceiverOperation::Read, MessageError::Lagged(missed), None, None);
                continue;
              }
            };
            if enabled && this.should_unlock(&event) {
              if let Ok(result) = this.read_result(&event, &CancellationToken::new()).await {
                if let LegacyReadResult::Failed { failure, .. } = &result {
                  report(
                    LegacyReceiverOperation::Decrypt,
                    failure.cause.clone(),
                    Some(event.id),
                    Some(failure.clone()),
                  );
                }
                yield result;
              }
            } else if is_encrypted_content_unlocked(&this.current(&event)) {
              yield LegacyReadResult::Success(event);
            } else if this.0.options.decryption_cache.is_some() {
              let restored = tokio::time::timeout(this.timeout(), this.restore(&event)).await;
              if restored.is_err() {
                report(LegacyReceiverOperation::Cache, MessageError::Timeout, Some(event.id), None);
              } else if is_encrypted_content_unlocked(&this.current(&event)) {
                yield LegacyReadResult::Success(event);
              }
            }
          }
        }
      })
    })
    .into_cloneable_boxed()
  }
}

#[cfg(test)]
mod tests;
