use crate::{
  Event, Filter,
  extra::messages::{MessageError, MessagePool},
  factory::UnsignedEvent,
  helpers::{get_event_hash, merge_relay_sets},
  rx::{self, ObservableExt, Observer, ReplaySubject, Rx, Subscription, Termination},
  signers::{Signer, verify_event},
  store::{EventStore, EventVerifier},
};
use indexmap::IndexMap;
use lru::LruCache;
use parking_lot::Mutex;
use std::{num::NonZeroUsize, sync::Arc, time::Duration};
use tokio::{sync::oneshot, time::Instant};
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub struct NdrTransportContext {
  pub event_store: EventStore,
  pub pool: Arc<dyn MessagePool>,
  pub timeout: Option<Duration>,
}

#[derive(Clone)]
pub struct NdrTransportOptions {
  pub owner_pubkey: String,
  pub signer: Option<Arc<dyn Signer>>,
  pub relays: Vec<String>,
  pub fetch_timeout: Option<Duration>,
  pub action_timeout: Option<Duration>,
  pub on_subscription_error: Arc<dyn Fn(MessageError) + Send + Sync>,
  pub verify_event: Option<EventVerifier>,
}

impl NdrTransportOptions {
  pub fn new(
    owner_pubkey: String,
    relays: Vec<String>,
    on_subscription_error: impl Fn(MessageError) + Send + Sync + 'static,
  ) -> Self {
    Self {
      owner_pubkey,
      signer: None,
      relays,
      fetch_timeout: None,
      action_timeout: None,
      on_subscription_error: Arc::new(on_subscription_error),
      verify_event: None,
    }
  }
}

pub enum NdrPublication {
  Signed(Event),
  Unsigned(UnsignedEvent),
}

impl From<UnsignedEvent> for NdrPublication {
  fn from(event: UnsignedEvent) -> Self {
    Self::Unsigned(event)
  }
}

impl From<Event> for NdrPublication {
  fn from(event: Event) -> Self {
    // A malformed device envelope must never turn into an owner-signing request.
    Self::Signed(event)
  }
}

struct Verification {
  check: EventVerifier,
  recent: Mutex<LruCache<String, Event>>,
}

impl Verification {
  fn accepts(&self, event: &Event) -> bool {
    if event.sig.is_empty() {
      return false;
    }
    // Rust stores return owned copies. Compare every field before reusing a
    // successful check, since a different envelope can claim the same ID.
    if self.recent.lock().get(&event.id) == Some(event) {
      return true;
    }
    if !(self.check)(event) {
      return false;
    }
    self.recent.lock().put(event.id.clone(), event.clone());
    true
  }
}

struct Transport {
  owner: String,
  signer: Option<Arc<dyn Signer>>,
  store: EventStore,
  pool: Arc<dyn MessagePool>,
  relays: Vec<String>,
  fetch_timeout: Duration,
  action_timeout: Duration,
  on_error: Arc<dyn Fn(MessageError) + Send + Sync>,
  verification: Arc<Verification>,
  cancelled: CancellationToken,
  stop: ReplaySubject<(), MessageError>,
}

impl Transport {
  fn stop(&self) {
    if !self.cancelled.is_cancelled() {
      self.cancelled.cancel();
      let _ = self.stop.clone().on_next(());
      self.stop.clone().on_termination(Termination::Completed);
    }
  }
}

impl Drop for Transport {
  fn drop(&mut self) {
    self.stop();
  }
}

#[derive(Clone)]
pub struct NdrTransport(Arc<Transport>);

#[must_use = "dropping the subscription stops this listener"]
pub struct NdrSubscription(Subscription);

impl NdrSubscription {
  pub fn unsubscribe(self) {
    drop(self.0);
  }
}

pub fn create_ndr_transport(
  context: NdrTransportContext,
  options: NdrTransportOptions,
) -> Result<NdrTransport, MessageError> {
  let relays = merge_relay_sets(options.relays);
  if relays.is_empty() {
    return Err(MessageError::NoRelays);
  }
  let fetch_timeout = options
    .fetch_timeout
    .or(context.timeout)
    .unwrap_or(Duration::from_secs(4));
  let action_timeout = options.action_timeout.unwrap_or(Duration::from_secs(60));
  for timeout in [fetch_timeout, action_timeout] {
    if timeout.is_zero() || Instant::now().checked_add(timeout).is_none() {
      return Err(MessageError::InvalidDeadline);
    }
  }
  Ok(NdrTransport(Arc::new(Transport {
    owner: options.owner_pubkey,
    signer: options.signer,
    store: context.event_store,
    pool: context.pool,
    relays,
    fetch_timeout,
    action_timeout,
    on_error: options.on_subscription_error,
    verification: Arc::new(Verification {
      check: options
        .verify_event
        .unwrap_or_else(|| Arc::new(verify_event)),
      recent: Mutex::new(LruCache::new(
        NonZeroUsize::new(512).expect("positive cache capacity"),
      )),
    }),
    cancelled: CancellationToken::new(),
    stop: ReplaySubject::shared(Some(1)),
  })))
}

impl NdrTransport {
  fn active(&self) -> Result<(), MessageError> {
    if self.0.cancelled.is_cancelled() {
      return Err(MessageError::Disposed);
    }
    Ok(())
  }

  async fn bounded(
    &self,
    work: impl Future<Output = Result<Event, MessageError>>,
  ) -> Result<Event, MessageError> {
    self.active()?;
    tokio::select! {
      biased;
      _ = self.0.cancelled.cancelled() => Err(MessageError::Disposed),
      _ = tokio::time::sleep(self.0.action_timeout) => Err(MessageError::Timeout),
      // Verification and store observers may dispose synchronously during this poll.
      result = work => self.active().and(result),
    }
  }

  async fn sign(&self, mut unsigned: UnsignedEvent) -> Result<Event, MessageError> {
    let signer = self
      .0
      .signer
      .as_ref()
      .ok_or(MessageError::SignerUnavailable)?;
    if !unsigned.pubkey.is_empty() && unsigned.pubkey != self.0.owner
      || signer.get_public_key().await? != self.0.owner
    {
      return Err(MessageError::SignerMismatch);
    }
    self.active()?;
    unsigned.pubkey.clone_from(&self.0.owner);
    let expected = get_event_hash(&unsigned);
    let signed = signer.sign_event(unsigned.template).await?;
    self.active()?;
    if !self.0.verification.accepts(&signed)
      || signed.pubkey != self.0.owner
      || signed.id != expected
    {
      return Err(MessageError::SignerChangedEvent);
    }
    Ok(signed)
  }

  pub async fn nostr_sign(&self, event: UnsignedEvent) -> Result<Event, MessageError> {
    self.bounded(self.sign(event)).await
  }

  async fn publish(&self, event: NdrPublication) -> Result<Event, MessageError> {
    let signed = match event {
      NdrPublication::Unsigned(event) => self.sign(event).await?,
      NdrPublication::Signed(event) => event,
    };
    if !self.0.verification.accepts(&signed) {
      return Err(MessageError::InvalidMessage);
    }
    self.active()?;
    self
      .0
      .pool
      .publish(self.0.relays.clone(), signed.clone())
      .await?;
    self.active()?;
    self
      .0
      .store
      .try_add(signed.clone())
      .map_err(|_| MessageError::Storage)?;
    Ok(signed)
  }

  pub async fn nostr_publish(
    &self,
    event: impl Into<NdrPublication>,
  ) -> Result<Event, MessageError> {
    self.bounded(self.publish(event.into())).await
  }

  fn incoming(&self, source: Rx<Event, MessageError>) -> Rx<Event, MessageError> {
    let verify = self.0.verification.clone();
    let store = self.0.store.clone();
    let cancelled = self.0.cancelled.clone();
    source
      .filter(move |event| verify.accepts(event) && !cancelled.is_cancelled())
      .flat_map(move |event| match store.try_add(event.clone()) {
        Ok(_) => rx::of(event).with_error_type().into_cloneable_boxed(),
        Err(_) => rx::throw_error(MessageError::Storage),
      })
      .into_cloneable_boxed()
  }

  pub fn nostr_subscribe(
    &self,
    filter: Filter,
    on_event: impl Fn(Event) + Send + Sync + 'static,
  ) -> Result<NdrSubscription, MessageError> {
    self.active()?;
    let cached = self
      .0
      .store
      .filters(std::slice::from_ref(&filter), false)
      .with_error_type::<MessageError>();
    let pool = self.0.pool.clone();
    let relays = self.0.relays.clone();
    let incoming = rx::defer(move || pool.subscription(relays.clone(), vec![filter.clone()]));
    let verify = self.0.verification.clone();
    let report = self.0.on_error.clone();
    let subscription = cached
      .filter(move |event| verify.accepts(event))
      .merge(self.incoming(incoming))
      .distinct_with_key_selector(|event| event.id.clone())
      .take_until(self.0.stop.clone())
      .into_cloneable_boxed()
      .subscribe_with_callback(on_event, move |end| {
        if let Termination::Error(error) = end {
          report(error);
        }
      });
    Ok(NdrSubscription(subscription))
  }

  pub async fn nostr_fetch(&self, filter: Filter) -> Result<Vec<Event>, MessageError> {
    self.active()?;
    let deadline = Instant::now() + self.0.fetch_timeout;
    let mut cached = IndexMap::new();
    for event in self
      .0
      .store
      .try_get_by_filters(std::slice::from_ref(&filter))
      .map_err(|_| MessageError::Storage)?
    {
      if self.0.verification.accepts(&event) {
        cached.insert(event.id.clone(), event);
      }
    }
    // Fold directly into the requested result so synchronous bursts cannot
    // overflow an intermediate channel. The total deadline never resets.
    let events = Arc::new(Mutex::new(cached));
    let received = events.clone();
    let (done, ended) = oneshot::channel();
    let pool = self.0.pool.clone();
    let relays = self.0.relays.clone();
    let request = rx::defer(move || pool.request_all(relays.clone(), vec![filter.clone()]))
      .take_while(move |_| Instant::now() < deadline)
      .into_cloneable_boxed();
    let subscription = self
      .incoming(request)
      .take_until(self.0.stop.clone())
      .subscribe_with_callback(
        move |event| {
          received.lock().entry(event.id.clone()).or_insert(event);
        },
        move |end| {
          let _ = done.send(end);
        },
      );
    let termination = tokio::select! {
      biased;
      _ = self.0.cancelled.cancelled() => Termination::Completed,
      _ = tokio::time::sleep_until(deadline) => Termination::Completed,
      end = ended => end.unwrap_or(Termination::Completed),
    };
    drop(subscription);
    self.active()?;
    if let Termination::Error(error) = termination {
      return Err(error);
    }
    Ok(std::mem::take(&mut *events.lock()).into_values().collect())
  }

  pub fn dispose(&self) {
    self.0.stop();
  }
}

#[cfg(test)]
mod tests;
