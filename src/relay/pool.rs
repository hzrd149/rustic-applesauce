//! Demand-driven ownership of homogeneous relay and driver pairs.

use crate::event::Filter;
use crate::relay::identity::{RelayIdentity, RelayIdentityError};
use crate::relay::protocol::{
  Nip01Codec, Relay, RelayConfig, RelayOperationError, SubscriptionEvent, TypedRelaySocket,
};
use crate::streams::{BoxStream, Driver, DriverError, OperationSpec};
use crate::transport::{ConnectionConfig, ConnectionConfigError, ManagedSocket, managed_socket};
use async_stream::stream;
use futures_util::StreamExt;
use futures_util::future::Future;
use futures_util::stream::{FuturesUnordered, Stream};
use std::collections::HashMap;
use std::fmt;
use std::pin::Pin;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use tokio::sync::Notify;

/// Immutable defaults used to construct each relay admitted to a pool.
#[derive(Clone, Debug)]
pub struct PoolConfig {
  connection: ConnectionConfig,
  relay: RelayConfig,
  operation_capacity: usize,
  retry_attempts: usize,
}

/// A validation failure detected before a pool allocates an entry or starts I/O.
#[derive(Clone, Debug)]
pub enum PoolConfigError {
  /// A nested managed-connection configuration is invalid.
  Connection(ConnectionConfigError),
  /// A finite request deadline is zero.
  ZeroRequestTimeout,
  /// A publish-acknowledgement deadline is zero.
  ZeroPublishTimeout,
  /// The bounded operation-delivery default is zero.
  ZeroOperationCapacity,
}

impl fmt::Display for PoolConfigError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Connection(error) => write!(f, "invalid pool connection configuration: {error}"),
      Self::ZeroRequestTimeout => f.write_str("pool request timeout must be non-zero"),
      Self::ZeroPublishTimeout => f.write_str("pool publish timeout must be non-zero"),
      Self::ZeroOperationCapacity => f.write_str("pool operation capacity must be non-zero"),
    }
  }
}

impl std::error::Error for PoolConfigError {}

impl Default for PoolConfig {
  fn default() -> Self {
    Self {
      connection: ConnectionConfig::default(),
      relay: RelayConfig::default(),
      operation_capacity: 256,
      retry_attempts: 0,
    }
  }
}

impl PoolConfig {
  /// Builds and validates a configuration before pool construction.
  pub fn try_new(
    connection: ConnectionConfig,
    relay: RelayConfig,
    operation_capacity: usize,
    retry_attempts: usize,
  ) -> Result<Self, PoolConfigError> {
    let config = Self {
      connection,
      relay,
      operation_capacity,
      retry_attempts,
    };
    config.validate()?;
    Ok(config)
  }

  /// Returns a derived config with different physical connection defaults.
  pub fn with_connection_config(mut self, connection: ConnectionConfig) -> Self {
    self.connection = connection;
    self
  }

  /// Returns a derived config with different typed-relay defaults.
  pub fn with_relay_config(mut self, relay: RelayConfig) -> Self {
    self.relay = relay;
    self
  }

  /// Returns a derived config with a different bounded delivery default.
  pub fn with_operation_capacity(mut self, operation_capacity: usize) -> Self {
    self.operation_capacity = operation_capacity;
    self
  }

  /// Returns a derived config with a different opt-in retry count.
  pub fn with_retry_attempts(mut self, retry_attempts: usize) -> Self {
    self.retry_attempts = retry_attempts;
    self
  }

  /// Validates nested and pool-owned settings without allocating resources.
  pub fn validate(&self) -> Result<(), PoolConfigError> {
    self
      .connection
      .validate()
      .map_err(PoolConfigError::Connection)?;
    if self.relay.request_timeout.is_zero() {
      return Err(PoolConfigError::ZeroRequestTimeout);
    }
    if self.relay.publish_timeout.is_zero() {
      return Err(PoolConfigError::ZeroPublishTimeout);
    }
    if self.operation_capacity == 0 {
      return Err(PoolConfigError::ZeroOperationCapacity);
    }
    Ok(())
  }

  /// Returns the immutable managed-connection defaults.
  pub fn connection_config(&self) -> &ConnectionConfig {
    &self.connection
  }

  /// Returns the immutable typed-relay defaults.
  pub fn relay_config(&self) -> RelayConfig {
    self.relay
  }

  /// Returns the bounded delivery default, which is 256 by default.
  pub fn operation_capacity(&self) -> usize {
    self.operation_capacity
  }

  /// Returns the number of extra retry attempts requested by the caller.
  pub fn retry_attempts(&self) -> usize {
    self.retry_attempts
  }
}

/// Constructs inert, matched relay and driver pairs for one homogeneous pool.
///
/// Implementations must not re-enter the same pool from [`create`](Self::create).
/// The pool holds its linearization lock while calling this synchronous method so
/// one canonical identity can never create two pairs.
pub trait RelayFactory: Send + Sync + 'static {
  /// The typed relay socket carried by this homogeneous pool.
  type Socket: TypedRelaySocket;
  /// Factory setup error returned without installing an entry.
  type Error: std::error::Error + Send + Sync + 'static;

  /// Creates one inert relay plus the one explicit driver that owns it.
  fn create(
    &self,
    identity: &RelayIdentity,
    config: &PoolConfig,
  ) -> Result<(Relay<Self::Socket>, Driver), Self::Error>;
}

/// Why a pool lookup could not return a reusable pooled relay.
#[derive(Debug)]
pub enum RelayPoolError<E> {
  /// Caller input was not a valid relay identity.
  Identity(RelayIdentityError),
  /// The factory could not construct an inert matched pair.
  Factory(E),
  /// The pool was permanently shut down.
  Shutdown,
}

impl<E: fmt::Display> fmt::Display for RelayPoolError<E> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Identity(error) => write!(f, "invalid relay identity: {error}"),
      Self::Factory(error) => write!(f, "relay factory failed: {error}"),
      Self::Shutdown => f.write_str("relay pool has been shut down"),
    }
  }
}

impl<E: std::error::Error + 'static> std::error::Error for RelayPoolError<E> {}

/// A terminal reason selected by a pooled operation at activation or while live.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PoolTermination {
  /// The relay identity was explicitly removed from the pool.
  Removed,
  /// The entire pool was permanently shut down.
  PoolShutdown,
  /// The explicitly owned child driver stopped before the operation completed.
  DriverStopped,
}

#[derive(Clone)]
struct EntryTermination {
  state: Arc<AtomicU8>,
  changed: Arc<Notify>,
}

impl EntryTermination {
  fn new() -> Self {
    Self {
      state: Arc::new(AtomicU8::new(0)),
      changed: Arc::new(Notify::new()),
    }
  }

  fn status(&self) -> Option<PoolTermination> {
    match self.state.load(Ordering::Acquire) {
      0 => None,
      1 => Some(PoolTermination::Removed),
      2 => Some(PoolTermination::PoolShutdown),
      _ => Some(PoolTermination::DriverStopped),
    }
  }

  fn terminate(&self, reason: PoolTermination) {
    let encoded = match reason {
      PoolTermination::Removed => 1,
      PoolTermination::PoolShutdown => 2,
      PoolTermination::DriverStopped => 3,
    };
    if self
      .state
      .compare_exchange(0, encoded, Ordering::AcqRel, Ordering::Acquire)
      .is_ok()
    {
      self.changed.notify_waiters();
    }
  }

  async fn cancelled(&self) -> PoolTermination {
    loop {
      if let Some(reason) = self.status() {
        return reason;
      }
      let changed = self.changed.notified();
      if let Some(reason) = self.status() {
        return reason;
      }
      changed.await;
    }
  }
}

struct Entry<S: TypedRelaySocket> {
  generation: u64,
  relay: Relay<S>,
  termination: EntryTermination,
}

struct RegisteredDriver<S: TypedRelaySocket> {
  entry: Arc<Entry<S>>,
  driver: Option<Driver>,
}

struct PoolState<S: TypedRelaySocket> {
  entries: HashMap<RelayIdentity, Arc<Entry<S>>>,
  drivers: HashMap<u64, RegisteredDriver<S>>,
  shutdown: bool,
  next_generation: u64,
  changed: Arc<Notify>,
}

/// Cloneable lookup handle for a homogeneous set of canonical relays.
pub struct RelayPool<F: RelayFactory> {
  factory: Arc<F>,
  config: PoolConfig,
  state: Arc<Mutex<PoolState<F::Socket>>>,
}

impl<F: RelayFactory> Clone for RelayPool<F> {
  fn clone(&self) -> Self {
    Self {
      factory: Arc::clone(&self.factory),
      config: self.config.clone(),
      state: Arc::clone(&self.state),
    }
  }
}

impl<F: RelayFactory> RelayPool<F> {
  /// Creates an inert pool and its one aggregate driver.
  pub fn new(
    factory: F,
    config: PoolConfig,
  ) -> Result<(Self, PoolDriver<F::Socket>), PoolConfigError> {
    config.validate()?;
    let state = Arc::new(Mutex::new(PoolState {
      entries: HashMap::new(),
      drivers: HashMap::new(),
      shutdown: false,
      next_generation: 1,
      changed: Arc::new(Notify::new()),
    }));
    Ok((
      Self {
        factory: Arc::new(factory),
        config,
        state: Arc::clone(&state),
      },
      PoolDriver::new(state),
    ))
  }

  /// Returns the immutable defaults shared by newly admitted entries.
  pub fn config(&self) -> &PoolConfig {
    &self.config
  }

  /// Looks up a raw URL after validating and canonicalizing it.
  pub fn relay(
    &self,
    input: impl AsRef<str>,
  ) -> Result<PooledRelay<F::Socket>, RelayPoolError<F::Error>> {
    let identity = RelayIdentity::try_new(input).map_err(RelayPoolError::Identity)?;
    self.relay_identity(identity)
  }

  /// Looks up one already validated canonical identity.
  pub fn relay_identity(
    &self,
    identity: RelayIdentity,
  ) -> Result<PooledRelay<F::Socket>, RelayPoolError<F::Error>> {
    let mut state = self.state.lock().unwrap();
    if state.shutdown {
      return Err(RelayPoolError::Shutdown);
    }
    if let Some(entry) = state.entries.get(&identity) {
      return Ok(PooledRelay {
        identity,
        entry: Arc::clone(entry),
      });
    }

    // Factory construction is synchronous and contractually non-reentrant, so
    // the same critical section owns both entry and driver admission.
    let (relay, driver) = self
      .factory
      .create(&identity, &self.config)
      .map_err(RelayPoolError::Factory)?;
    let generation = state.next_generation;
    state.next_generation += 1;
    let entry = Arc::new(Entry {
      generation,
      relay,
      termination: EntryTermination::new(),
    });
    state.entries.insert(identity.clone(), Arc::clone(&entry));
    state.drivers.insert(
      generation,
      RegisteredDriver {
        entry: Arc::clone(&entry),
        driver: Some(driver),
      },
    );
    drop(state);
    self.state.lock().unwrap().changed.notify_waiters();
    Ok(PooledRelay { identity, entry })
  }
}

/// An activation-safe handle to one concrete relay generation in a pool.
#[derive(Clone)]
pub struct PooledRelay<S: TypedRelaySocket> {
  identity: RelayIdentity,
  entry: Arc<Entry<S>>,
}

/// A pooled operation error preserving child failures and explicit lifecycle causes.
#[derive(Clone, Debug)]
pub enum PooledRelayError<E> {
  /// The identity was removed before or during this activation.
  Removed,
  /// The pool was permanently shut down before or during this activation.
  PoolShutdown,
  /// The entry's aggregate-owned child driver stopped unexpectedly.
  DriverStopped,
  /// The underlying typed relay operation failed.
  Relay(E),
}

impl<E: fmt::Display> fmt::Display for PooledRelayError<E> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Removed => f.write_str("pooled relay was removed"),
      Self::PoolShutdown => f.write_str("relay pool was shut down"),
      Self::DriverStopped => f.write_str("pooled relay driver stopped"),
      Self::Relay(error) => write!(f, "relay operation failed: {error}"),
    }
  }
}

impl<E: std::error::Error + 'static> std::error::Error for PooledRelayError<E> {}

impl<S: TypedRelaySocket> PooledRelay<S> {
  /// Returns the immutable canonical identity of this pool entry.
  pub fn identity(&self) -> &RelayIdentity {
    &self.identity
  }

  /// Returns this entry's unique generation, useful for lifecycle diagnostics.
  pub fn generation(&self) -> u64 {
    self.entry.generation
  }

  /// Creates a live-subscription operation that rejects stale activation.
  pub fn subscribe(
    &self,
    filters: Vec<Filter>,
  ) -> OperationSpec<SubscriptionEvent, PooledRelayError<RelayOperationError<S::ParentEvent>>, ()>
  {
    let entry = Arc::clone(&self.entry);
    OperationSpec::new(move || {
      if let Some(reason) = entry.termination.status() {
        return Err(PooledRelayError::from_termination(reason));
      }
      let mut child = Box::pin(entry.relay.subscribe(filters.clone()).activate());
      let termination = entry.termination.clone();
      let values: BoxStream<
        Result<SubscriptionEvent, PooledRelayError<RelayOperationError<S::ParentEvent>>>,
      > = Box::pin(stream! {
        loop {
          if let Some(reason) = termination.status() {
            yield Err(PooledRelayError::from_termination(reason));
            return;
          }
          let cancelled = termination.cancelled();
          tokio::pin!(cancelled);
          tokio::select! {
            reason = &mut cancelled => {
              yield Err(PooledRelayError::from_termination(reason));
              return;
            }
            value = child.next() => match value {
              Some(Ok(value)) => yield Ok(value),
              Some(Err(error)) => {
                yield Err(PooledRelayError::Relay(error));
                return;
              }
              None => return,
            },
          }
        }
      });
      Ok(((), values))
    })
  }
}

impl<E> PooledRelayError<E> {
  fn from_termination(termination: PoolTermination) -> Self {
    match termination {
      PoolTermination::Removed => Self::Removed,
      PoolTermination::PoolShutdown => Self::PoolShutdown,
      PoolTermination::DriverStopped => Self::DriverStopped,
    }
  }
}

type TaggedDriver<S> =
  Pin<Box<dyn Future<Output = (u64, Arc<Entry<S>>, Result<(), DriverError>)> + Send>>;

/// Error reported after the aggregate driver drains all admitted children.
#[derive(Clone, Debug)]
pub enum PoolDriverError {
  /// A child driver returned an unexpected fatal error.
  ChildDriver { generation: u64, error: DriverError },
}

impl fmt::Display for PoolDriverError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::ChildDriver { generation, error } => {
        write!(f, "pool child driver {generation} failed: {error}")
      }
    }
  }
}

impl std::error::Error for PoolDriverError {}

/// Explicit aggregate owner for every driver admitted to a [`RelayPool`].
#[must_use = "the pool does not run child drivers until PoolDriver is spawned or awaited"]
pub struct PoolDriver<S: TypedRelaySocket> {
  state: Arc<Mutex<PoolState<S>>>,
  children: FuturesUnordered<TaggedDriver<S>>,
  first_error: Option<PoolDriverError>,
}

impl<S: TypedRelaySocket> PoolDriver<S> {
  fn new(state: Arc<Mutex<PoolState<S>>>) -> Self {
    Self {
      state,
      children: FuturesUnordered::new(),
      first_error: None,
    }
  }

  fn take_pending(&mut self) {
    let pending = {
      let mut state = self.state.lock().unwrap();
      state
        .drivers
        .iter_mut()
        .filter_map(|(&generation, registered)| {
          registered
            .driver
            .take()
            .map(|driver| (generation, Arc::clone(&registered.entry), driver))
        })
        .collect::<Vec<_>>()
    };
    for (generation, entry, driver) in pending {
      self.children.push(Box::pin(async move {
        let result = driver.await;
        (generation, entry, result)
      }));
    }
  }

  fn is_drained_after_shutdown(&self) -> bool {
    let state = self.state.lock().unwrap();
    state.shutdown && state.drivers.is_empty() && self.children.is_empty()
  }
}

impl<S: TypedRelaySocket> Future for PoolDriver<S> {
  type Output = Result<(), PoolDriverError>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    loop {
      self.take_pending();
      match Pin::new(&mut self.children).poll_next(cx) {
        Poll::Ready(Some((generation, entry, result))) => {
          let mut state = self.state.lock().unwrap();
          state.drivers.remove(&generation);
          if !state.shutdown {
            entry.termination.terminate(PoolTermination::DriverStopped);
          }
          state.changed.notify_waiters();
          drop(state);
          if let Err(error) = result {
            self
              .first_error
              .get_or_insert(PoolDriverError::ChildDriver { generation, error });
          }
        }
        Poll::Ready(None) | Poll::Pending => {
          if self.is_drained_after_shutdown() {
            return Poll::Ready(match self.first_error.take() {
              Some(error) => Err(error),
              None => Ok(()),
            });
          }
          // Register the waiter before checking drivers again so a newly
          // admitted pair cannot race between observation and sleeping.
          let changed = Arc::clone(&self.state.lock().unwrap().changed);
          let notified = changed.notified();
          tokio::pin!(notified);
          self.take_pending();
          if !self.children.is_empty() {
            continue;
          }
          return match notified.poll(cx) {
            Poll::Ready(()) => continue,
            Poll::Pending => Poll::Pending,
          };
        }
      }
    }
  }
}

/// Setup failure from the built-in WebSocket relay factory.
#[derive(Debug)]
pub enum WebSocketRelayFactoryError {
  /// The managed socket rejected the validated pool configuration or URL.
  Setup(crate::transport::ManagedSocketSetupError),
}

impl fmt::Display for WebSocketRelayFactoryError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Setup(error) => write!(f, "WebSocket relay setup failed: {error}"),
    }
  }
}

impl std::error::Error for WebSocketRelayFactoryError {}

/// The built-in factory for demand-driven NIP-01 WebSocket relays.
#[derive(Clone, Copy, Debug, Default)]
pub struct WebSocketRelayFactory;

impl RelayFactory for WebSocketRelayFactory {
  type Socket = Nip01Codec<ManagedSocket>;
  type Error = WebSocketRelayFactoryError;

  fn create(
    &self,
    identity: &RelayIdentity,
    config: &PoolConfig,
  ) -> Result<(Relay<Self::Socket>, Driver), Self::Error> {
    let (socket, driver) = managed_socket(
      Arc::<str>::from(identity.as_str()),
      config.connection.clone(),
    )
    .map_err(WebSocketRelayFactoryError::Setup)?;
    let relay = Relay::with_config(Nip01Codec::new(socket), config.relay);
    let driver: Driver = Box::pin(async move { driver.await.map_err(DriverError::from) });
    Ok((relay, driver))
  }
}

/// The standard homogeneous pool of demand-driven WebSocket relays.
pub type WebSocketPool = RelayPool<WebSocketRelayFactory>;

#[cfg(test)]
mod tests {
  use super::{PoolConfig, RelayFactory, RelayPool};
  use crate::event::{Event, Filter};
  use crate::relay::identity::RelayIdentity;
  use crate::relay::protocol::{
    ParentSignal, Relay, RelayCapabilities, RelayEvent, ReqAdmissionError, ReqMode,
    TypedRelaySocket,
  };
  use crate::streams::{BoxStream, Driver, SendError};
  use futures_util::future::BoxFuture;
  use std::convert::Infallible;
  use std::sync::Arc;
  use std::sync::atomic::{AtomicUsize, Ordering};
  use tokio::sync::Barrier;

  #[derive(Clone)]
  struct FakeSocket;

  #[derive(Clone)]
  struct FakeParent;

  impl ParentSignal for FakeParent {}

  impl TypedRelaySocket for FakeSocket {
    type ParentEvent = FakeParent;

    fn relay_events(&self) -> BoxStream<RelayEvent<Self::ParentEvent>> {
      Box::pin(futures_util::stream::empty())
    }

    fn send_req(
      &self,
      _id: String,
      _filters: Vec<Filter>,
      _mode: ReqMode,
    ) -> BoxFuture<'static, Result<(), ReqAdmissionError>> {
      Box::pin(async { Ok(()) })
    }

    fn close_req(&self, _id: String) -> Result<(), SendError> {
      Ok(())
    }

    fn send_event(&self, _event: Event) -> BoxFuture<'static, Result<(), SendError>> {
      Box::pin(async { Ok(()) })
    }

    fn capabilities(&self) -> RelayCapabilities {
      RelayCapabilities::WIRE
    }

    fn shutdown(&self) {}
  }

  #[derive(Clone)]
  struct FakeFactory {
    calls: Arc<AtomicUsize>,
    drivers: Arc<AtomicUsize>,
  }

  impl RelayFactory for FakeFactory {
    type Socket = FakeSocket;
    type Error = Infallible;

    fn create(
      &self,
      _identity: &RelayIdentity,
      _config: &PoolConfig,
    ) -> Result<(Relay<Self::Socket>, Driver), Self::Error> {
      self.calls.fetch_add(1, Ordering::SeqCst);
      self.drivers.fetch_add(1, Ordering::SeqCst);
      Ok((Relay::new(FakeSocket), Box::pin(std::future::pending())))
    }
  }

  #[tokio::test]
  async fn concurrent_equivalent_lookups_share_one_pair() {
    let calls = Arc::new(AtomicUsize::new(0));
    let drivers = Arc::new(AtomicUsize::new(0));
    let factory = FakeFactory {
      calls: Arc::clone(&calls),
      drivers: Arc::clone(&drivers),
    };
    let (pool, _driver) = RelayPool::new(factory, PoolConfig::default()).unwrap();
    let barrier = Arc::new(Barrier::new(2));
    let first_pool = pool.clone();
    let first_barrier = Arc::clone(&barrier);
    let first = tokio::spawn(async move {
      first_barrier.wait().await;
      first_pool.relay("WSS://RELAY.EXAMPLE:443/").unwrap()
    });
    let second_pool = pool.clone();
    let second_barrier = Arc::clone(&barrier);
    let second = tokio::spawn(async move {
      second_barrier.wait().await;
      second_pool.relay("wss://relay.example").unwrap()
    });
    let first = first.await.unwrap();
    let second = second.await.unwrap();
    assert_eq!(first.identity(), second.identity());
    assert_eq!(first.generation(), second.generation());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(drivers.load(Ordering::SeqCst), 1);
  }
}
