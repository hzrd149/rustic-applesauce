//! Demand-driven ownership of homogeneous relay and driver pairs.

use crate::event::Filter;
use crate::relay::identity::{RelayIdentity, RelayIdentityError};
use crate::relay::protocol::{
  Nip01Codec, PublishAck, PublishError, Relay, RelayConfig, RelayInformationCache,
  RelayOperationError, RelayOptions, RequestEvent, SubscriptionEvent, TypedRelaySocket,
};
use crate::relay::support::PoolLivenessAttachment;
use crate::streams::{
  BoxStream, Capacity, CapacityError, Driver, DriverError, OperationSpec, ResetPolicy, ShareConfig,
  ShareError, Shared,
};
use crate::transport::{ConnectionConfig, ConnectionConfigError, ManagedSocket, managed_socket};
use async_stream::stream;
use futures_util::StreamExt;
use futures_util::future::Future;
use futures_util::stream::{FuturesUnordered, Stream};
use futures_util::task::AtomicWaker;
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::pin::Pin;
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll};
use tokio::sync::{broadcast, watch};
use tokio_stream::wrappers::{BroadcastStream, WatchStream, errors::BroadcastStreamRecvError};
use tokio_util::sync::CancellationToken;

mod client;
mod liveness;
pub use client::{PooledOperation, PooledSync};
pub use liveness::PoolTracker;
mod status;
pub use status::RelayStatuses;
pub(super) use status::observe_status;

/// Immutable defaults used to construct each relay admitted to a pool.
#[derive(Clone, Debug)]
pub struct PoolConfig {
  connection: ConnectionConfig,
  relay: RelayConfig,
  options: Option<RelayOptions>,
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
  InvalidCapacity(CapacityError),
}

impl fmt::Display for PoolConfigError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Connection(error) => write!(f, "invalid pool connection configuration: {error}"),
      Self::ZeroRequestTimeout => f.write_str("pool request timeout must be non-zero"),
      Self::ZeroPublishTimeout => f.write_str("pool publish timeout must be non-zero"),
      Self::InvalidCapacity(error) => error.fmt(f),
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
      options: None,
      operation_capacity: 256,
      retry_attempts: 0,
    }
  }
}

impl PoolConfig {
  fn has_same_physical_settings(&self, other: &Self) -> bool {
    let left = &self.connection;
    let right = &other.connection;
    left.idle_timeout == right.idle_timeout
      && left.connect_timeout == right.connect_timeout
      && left.command_capacity == right.command_capacity
      && left.event_capacity == right.event_capacity
      && left.backoff.initial_delay == right.backoff.initial_delay
      && left.backoff.multiplier.to_bits() == right.backoff.multiplier.to_bits()
      && left.backoff.max_delay == right.backoff.max_delay
      && left.websocket.max_message_size == right.websocket.max_message_size
      && left.websocket.max_frame_size == right.websocket.max_frame_size
      && left.websocket.write_buffer_size == right.websocket.write_buffer_size
      && left.websocket.max_write_buffer_size == right.websocket.max_write_buffer_size
      && left.websocket.close_timeout == right.websocket.close_timeout
      && left.stable_interval == right.stable_interval
      && self.relay == other.relay
      && self.options == other.options
  }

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
      options: None,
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

  /// Supplies high-level client defaults to every newly admitted relay.
  pub fn with_relay_options(mut self, options: RelayOptions) -> Self {
    self.connection.idle_timeout = options.keep_alive;
    self.options = Some(options);
    self
  }

  /// A missing override preserves options supplied by the relay factory.
  pub fn relay_options(&self) -> Option<&RelayOptions> {
    self.options.as_ref()
  }

  /// Returns a derived config with a different broadcast delivery default.
  /// Routed finite requests use the connection's event capacity directly.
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
    Capacity::new(self.operation_capacity).map_err(|error| {
      if error == CapacityError::Zero {
        PoolConfigError::ZeroOperationCapacity
      } else {
        PoolConfigError::InvalidCapacity(error)
      }
    })?;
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
  /// A per-relay configuration was invalid before allocation.
  Config(PoolConfigError),
  /// A live identity cannot be rebuilt with different physical settings.
  ConfigurationConflict {
    /// The existing canonical relay identity.
    identity: RelayIdentity,
  },
  /// The pool was permanently shut down.
  Shutdown,
}

impl<E: fmt::Display> fmt::Display for RelayPoolError<E> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Identity(error) => write!(f, "invalid relay identity: {error}"),
      Self::Factory(error) => write!(f, "relay factory failed: {error}"),
      Self::Config(error) => write!(f, "invalid relay pool configuration: {error}"),
      Self::ConfigurationConflict { identity } => {
        write!(
          f,
          "relay {identity} already has incompatible physical settings"
        )
      }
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

/// Result of asking a pool to remove one canonical relay identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PoolRemoval {
  /// A live identity binding was removed and its relay was signalled to stop.
  Removed,
  /// The identity was not currently bound to an entry.
  NotPresent,
}

#[derive(Clone)]
struct EntryTermination(watch::Sender<Option<PoolTermination>>);

impl EntryTermination {
  fn new() -> Self {
    Self(watch::channel(None).0)
  }

  fn status(&self) -> Option<PoolTermination> {
    *self.0.borrow()
  }

  fn terminate(&self, reason: PoolTermination) -> bool {
    self.0.send_if_modified(|state| {
      if state.is_some() {
        return false;
      }
      *state = Some(reason);
      true
    })
  }

  async fn cancelled(&self) -> PoolTermination {
    // wait_for includes the current value, closing the activation/stop race.
    self
      .0
      .subscribe()
      .wait_for(Option::is_some)
      .await
      .expect("the sender belongs to this cancellation token")
      .expect("wait_for selected a terminal reason")
  }
}

// Native relay handles can be adapted to a client more than once. Keep the
// group entry discoverable by those adapters without retaining its owner.
#[derive(Clone)]
pub(super) struct GroupEntry<S>(Arc<parking_lot::Mutex<Weak<Entry<S>>>>);

impl<S> Default for GroupEntry<S> {
  fn default() -> Self {
    Self(Arc::default())
  }
}

struct Entry<S> {
  generation: u64,
  raw_namespace: u64,
  relay: Relay<S>,
  config: PoolConfig,
  termination: EntryTermination,
  detached: CancellationToken,
}

struct RegisteredDriver<S: TypedRelaySocket> {
  entry: Arc<Entry<S>>,
  driver: Option<Driver>,
}

struct PoolState<S: TypedRelaySocket> {
  attachments: Vec<Weak<PoolLivenessAttachment>>,
  entries: watch::Sender<BTreeMap<RelayIdentity, PooledRelay<S>>>,
  added: broadcast::Sender<PooledRelay<S>>,
  removed: broadcast::Sender<PooledRelay<S>>,
  drivers: HashMap<u64, RegisteredDriver<S>>,
  shutdown: bool,
  next_generation: u64,
  driver_waker: Arc<AtomicWaker>,
}

/// Cloneable lookup handle for a homogeneous set of canonical relays.
pub struct RelayPool<F: RelayFactory> {
  factory: Arc<F>,
  config: PoolConfig,
  state: Arc<Mutex<PoolState<F::Socket>>>,
  liveness: liveness::Trackers<F::Socket>,
  attachments: Arc<[Arc<PoolLivenessAttachment>]>,
  information_cache: Option<Arc<dyn RelayInformationCache>>,
}

impl<F: RelayFactory> Clone for RelayPool<F> {
  fn clone(&self) -> Self {
    Self {
      factory: Arc::clone(&self.factory),
      config: self.config.clone(),
      state: Arc::clone(&self.state),
      liveness: self.liveness.clone(),
      attachments: self.attachments.clone(),
      information_cache: self.information_cache.clone(),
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
      attachments: Vec::new(),
      entries: watch::channel(BTreeMap::new()).0,
      added: broadcast::channel(config.operation_capacity).0,
      removed: broadcast::channel(config.operation_capacity).0,
      drivers: HashMap::new(),
      shutdown: false,
      next_generation: 1,
      driver_waker: Arc::new(AtomicWaker::new()),
    }));
    Ok((
      Self {
        factory: Arc::new(factory),
        config,
        state: Arc::clone(&state),
        liveness: Arc::from([]),
        attachments: Arc::from([]),
        information_cache: None,
      },
      PoolDriver::new(state),
    ))
  }

  /// Returns the immutable defaults shared by newly admitted entries.
  pub fn config(&self) -> &PoolConfig {
    &self.config
  }

  pub fn with_information_cache(mut self, cache: Arc<dyn RelayInformationCache>) -> Self {
    self.information_cache = Some(cache);
    self
  }

  pub fn options(&self) -> Option<&RelayOptions> {
    self.config.relay_options()
  }

  /// Identity shared by cloned handles during the pool's lifetime.
  pub fn pool_id(&self) -> usize {
    Arc::as_ptr(&self.state) as usize
  }

  /// A snapshot of canonical relay handles. Reading it never opens a connection.
  pub fn relays(&self) -> BTreeMap<RelayIdentity, PooledRelay<F::Socket>> {
    self.state.lock().unwrap().entries.borrow().clone()
  }

  pub(in crate::relay) fn current_relay(
    &self,
    key: &RelayIdentity,
  ) -> Option<PooledRelay<F::Socket>> {
    self
      .state
      .lock()
      .unwrap()
      .entries
      .borrow()
      .get(key)
      .cloned()
  }

  /// Replays the current membership and follows subsequent snapshots.
  pub fn relay_stream(&self) -> WatchStream<BTreeMap<RelayIdentity, PooledRelay<F::Socket>>> {
    WatchStream::new(self.state.lock().unwrap().entries.subscribe())
  }

  /// Observable membership snapshots for this pool.
  pub fn relays_observable(
    &self,
  ) -> crate::rx::Rx<BTreeMap<RelayIdentity, PooledRelay<F::Socket>>> {
    let pool = self.clone();
    crate::rx::cold(move || pool.relay_stream())
  }

  /// Emits newly admitted handles or an explicit lag error for a slow observer.
  pub fn added(&self) -> crate::rx::Rx<PooledRelay<F::Socket>, crate::StreamError> {
    Self::changes(self.state.lock().unwrap().added.clone())
  }

  /// Emits detached handles or an explicit lag error for a slow observer.
  pub fn removed(&self) -> crate::rx::Rx<PooledRelay<F::Socket>, crate::StreamError> {
    Self::changes(self.state.lock().unwrap().removed.clone())
  }

  fn changes(
    sender: broadcast::Sender<PooledRelay<F::Socket>>,
  ) -> crate::rx::Rx<PooledRelay<F::Socket>, crate::StreamError> {
    crate::rx::try_cold(move || {
      BroadcastStream::new(sender.subscribe()).map(|change| {
        change
          .map_err(|BroadcastStreamRecvError::Lagged(missed)| crate::StreamError::Lagged { missed })
      })
    })
  }

  /// Looks up a raw URL after validating and canonicalizing it.
  pub fn relay(
    &self,
    input: impl AsRef<str>,
  ) -> Result<PooledRelay<F::Socket>, RelayPoolError<F::Error>> {
    self.relay_with_config(input, self.config.clone())
  }

  /// Looks up a relay using a derived per-relay configuration.
  ///
  /// The pool itself remains immutable. If the identity already exists, its
  /// physical connection and typed-relay settings must match the first
  /// construction; retry and delivery defaults remain handle-local.
  pub fn relay_with_config(
    &self,
    input: impl AsRef<str>,
    config: PoolConfig,
  ) -> Result<PooledRelay<F::Socket>, RelayPoolError<F::Error>> {
    config.validate().map_err(RelayPoolError::Config)?;
    let identity = RelayIdentity::try_new(input).map_err(RelayPoolError::Identity)?;
    self.relay_identity_with_config(identity, config)
  }

  /// Looks up one already validated canonical identity.
  pub fn relay_identity(
    &self,
    identity: RelayIdentity,
  ) -> Result<PooledRelay<F::Socket>, RelayPoolError<F::Error>> {
    self.relay_identity_with_config(identity, self.config.clone())
  }

  /// Looks up a validated identity using a derived per-relay configuration.
  pub fn relay_identity_with_config(
    &self,
    identity: RelayIdentity,
    config: PoolConfig,
  ) -> Result<PooledRelay<F::Socket>, RelayPoolError<F::Error>> {
    config.validate().map_err(RelayPoolError::Config)?;
    let mut state = self.state.lock().unwrap();
    if state.shutdown {
      return Err(RelayPoolError::Shutdown);
    }
    if let Some(pooled) = state.entries.borrow().get(&identity) {
      if !pooled.entry.config.has_same_physical_settings(&config) {
        return Err(RelayPoolError::ConfigurationConflict { identity });
      }
      return Ok(PooledRelay {
        identity,
        entry: Arc::clone(&pooled.entry),
        operation_capacity: config.operation_capacity,
        retry_attempts: config.retry_attempts,
      });
    }

    // Factory construction is synchronous and contractually non-reentrant, so
    // the same critical section owns both entry and driver admission.
    let (relay, driver) = self
      .factory
      .create(&identity, &config)
      .map_err(RelayPoolError::Factory)?;
    let generation = state.next_generation;
    state.next_generation += 1;
    let relay = match &config.options {
      Some(options) => relay.with_runtime_options(options.clone()),
      None => relay,
    };
    let relay = match &self.information_cache {
      Some(cache) => relay.with_information_cache(Arc::clone(cache)),
      None => relay,
    };
    let relay = relay.with_url(identity.as_str());
    let pooled = PooledRelay::new_entry(identity, relay, config, generation);
    *pooled.as_relay().group_entry.0.lock() = Arc::downgrade(&pooled.entry);
    // Monitoring shares the child driver's lifetime. The status taps are
    // passive, so tracking a pool never creates socket demand on its own.
    let driver: Driver = if self.liveness.is_empty() {
      driver
    } else {
      let trackers = self.liveness.clone();
      let monitored = pooled.clone();
      Box::pin(async move {
        // User-provided observer code runs when polled, outside the admission lock.
        let mut driver = driver;
        {
          let detached = monitored.entry.detached.cancelled();
          let monitors = futures_util::future::join_all(
            trackers
              .iter()
              .map(|tracker| tracker.monitor(monitored.identity.as_str(), &monitored.entry.relay)),
          );
          tokio::select! {
            biased;
            _ = detached => {},
            _ = monitors => {},
            result = &mut driver => return result,
          }
        }
        // A detached relay may still be in use through an existing handle.
        driver.await
      })
    };
    state.drivers.insert(
      generation,
      RegisteredDriver {
        entry: Arc::clone(&pooled.entry),
        driver: Some(driver),
      },
    );
    state.entries.send_modify(|entries| {
      entries.insert(pooled.identity.clone(), pooled.clone());
    });
    let _ = state.added.send(pooled.clone());
    let waker = Arc::clone(&state.driver_waker);
    drop(state);
    waker.wake();
    Ok(pooled)
  }

  /// Removes one identity and synchronously signals its relay to terminate.
  pub fn remove(&self, input: impl AsRef<str>) -> Result<PoolRemoval, RelayIdentityError> {
    self.remove_with_options(input, true)
  }

  pub fn remove_with_options(
    &self,
    input: impl AsRef<str>,
    close: bool,
  ) -> Result<PoolRemoval, RelayIdentityError> {
    let identity = RelayIdentity::try_new(input)?;
    Ok(self.remove_entry(&identity, None, close))
  }

  /// Removes one validated identity and returns whether an entry was present.
  pub fn remove_identity(&self, identity: &RelayIdentity) -> PoolRemoval {
    self.remove_entry(identity, None, true)
  }

  /// Removes exactly this generation. With `close = false` its existing
  /// handles remain usable, and the pool driver still owns its final shutdown.
  pub fn remove_relay(&self, relay: &PooledRelay<F::Socket>, close: bool) -> PoolRemoval {
    self.remove_entry(relay.identity(), Some(&relay.entry), close)
  }

  fn remove_entry(
    &self,
    identity: &RelayIdentity,
    expected: Option<&Arc<Entry<F::Socket>>>,
    close: bool,
  ) -> PoolRemoval {
    let state = self.state.lock().unwrap();
    let mut removed = None;
    state.entries.send_if_modified(|entries| {
      if let Some(current) = entries.get(identity)
        && expected.is_none_or(|entry| Arc::ptr_eq(entry, &current.entry))
      {
        if close {
          current
            .entry
            .termination
            .terminate(PoolTermination::Removed);
        }
        removed = entries.remove(identity);
        return true;
      }
      false
    });
    let Some(removed) = removed else {
      return PoolRemoval::NotPresent;
    };
    let _ = state.removed.send(removed.clone());
    drop(state);
    removed.entry.detached.cancel();
    if close {
      removed.entry.relay.shutdown();
    }
    PoolRemoval::Removed
  }

  /// Closes all current relays while allowing future lookups on this pool.
  pub fn close(&self) {
    for relay in self.relays().into_values() {
      self.remove_relay(&relay, true);
    }
  }

  /// Permanently closes the pool and every currently admitted relay.
  ///
  /// Returns true only for the call that performed the permanent transition.
  pub fn shutdown(&self) -> bool {
    let (entries, attachments, waker) = {
      let mut state = self.state.lock().unwrap();
      if state.shutdown {
        return false;
      }
      state.shutdown = true;
      let active = state
        .drivers
        .values()
        .filter(|registered| {
          registered
            .entry
            .termination
            .terminate(PoolTermination::PoolShutdown)
        })
        .map(|registered| Arc::clone(&registered.entry))
        .collect::<Vec<_>>();
      for relay in state.entries.send_replace(BTreeMap::new()).into_values() {
        let _ = state.removed.send(relay);
      }
      (
        active,
        std::mem::take(&mut state.attachments),
        Arc::clone(&state.driver_waker),
      )
    };
    for attachment in attachments.into_iter().filter_map(|weak| weak.upgrade()) {
      attachment.disconnect();
    }
    for entry in entries {
      entry.relay.shutdown();
    }
    waker.wake();
    true
  }
}

/// An activation-safe handle to one concrete relay generation in a pool.
#[derive(Clone)]
pub struct PooledRelay<S: TypedRelaySocket> {
  identity: RelayIdentity,
  entry: Arc<Entry<S>>,
  operation_capacity: usize,
  retry_attempts: usize,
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
  /// This bounded operation view fell behind its child producer.
  Lagged {
    /// Number of values overwritten before this consumer observed them.
    missed: u64,
  },
  /// The underlying typed relay operation failed.
  Relay(E),
}

impl<E: fmt::Display> fmt::Display for PooledRelayError<E> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Removed => f.write_str("pooled relay was removed"),
      Self::PoolShutdown => f.write_str("relay pool was shut down"),
      Self::DriverStopped => f.write_str("pooled relay driver stopped"),
      Self::Lagged { missed } => write!(f, "pooled operation lagged and missed {missed} values"),
      Self::Relay(error) => write!(f, "relay operation failed: {error}"),
    }
  }
}

impl<E: std::error::Error + 'static> std::error::Error for PooledRelayError<E> {
  fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
    match self {
      Self::Relay(error) => Some(error),
      _ => None,
    }
  }
}

impl<S: TypedRelaySocket> PooledRelay<S> {
  fn new_entry(
    identity: RelayIdentity,
    relay: Relay<S>,
    config: PoolConfig,
    generation: u64,
  ) -> Self {
    Self {
      identity,
      operation_capacity: config.operation_capacity,
      retry_attempts: config.retry_attempts,
      entry: Arc::new(Entry {
        generation,
        raw_namespace: rand::random(),
        relay,
        config,
        termination: EntryTermination::new(),
        detached: CancellationToken::new(),
      }),
    }
  }

  pub(super) fn for_group(relay: &Relay<S>) -> Result<Self, RelayIdentityError> {
    let identity = RelayIdentity::try_new(relay.url())?;
    let mut slot = relay.group_entry.0.lock();
    if let Some(entry) = slot.upgrade() {
      return Ok(Self {
        identity,
        operation_capacity: entry.config.operation_capacity,
        retry_attempts: entry.config.retry_attempts,
        entry,
      });
    }
    // Generation zero is reserved for a member with an independent driver.
    // No pool owns it or has the right to stop it on shutdown.
    let pooled = Self::new_entry(identity, relay.clone(), PoolConfig::default(), 0);
    *slot = Arc::downgrade(&pooled.entry);
    Ok(pooled)
  }

  /// Access passive state and diagnostics on the underlying relay.
  pub fn as_relay(&self) -> &Relay<S> {
    &self.entry.relay
  }

  /// Returns the immutable canonical identity of this pool entry.
  pub fn identity(&self) -> &RelayIdentity {
    &self.identity
  }

  pub fn same_instance(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.entry, &other.entry)
  }

  // The key stays private and is used only while a clone owns this entry.
  pub(super) fn instance_key(&self) -> usize {
    Arc::as_ptr(&self.entry) as usize
  }

  // Keep the per-relay identity of a raw group subscription across refcount
  // resets without retaining removed members. Generations are pool-local.
  pub(super) fn raw_subscription_id(&self, operation: &str) -> String {
    format!("{operation}:{:016x}", self.entry.raw_namespace)
  }

  /// Returns this entry's unique generation, useful for lifecycle diagnostics.
  pub fn generation(&self) -> u64 {
    self.entry.generation
  }

  /// Returns the additional retry attempts applied to this derived handle.
  pub fn retry_attempts(&self) -> usize {
    self.retry_attempts
  }

  /// Returns the bounded delivery capacity captured by this handle.
  pub fn operation_capacity(&self) -> usize {
    self.operation_capacity
  }

  /// Derives a handle with an operation-local bounded delivery override.
  pub fn with_operation_capacity(
    mut self,
    operation_capacity: usize,
  ) -> Result<Self, CapacityError> {
    self.operation_capacity = Capacity::new(operation_capacity)?.get();
    Ok(self)
  }

  /// Derives a handle with an operation-local retry override.
  pub fn with_retry_attempts(mut self, retry_attempts: usize) -> Self {
    self.retry_attempts = retry_attempts;
    self
  }

  /// Creates a live-subscription operation that rejects stale activation.
  pub fn subscribe(
    &self,
    filters: Vec<Filter>,
  ) -> OperationSpec<SubscriptionEvent, PooledRelayError<RelayOperationError<S::ParentEvent>>, ()>
  {
    let operation = self.guard(self.entry.relay.subscribe(filters));
    self.with_configured_retry(operation)
  }

  /// Creates a finite request using this handle's immutable relay defaults.
  pub fn request(
    &self,
    filters: Vec<Filter>,
  ) -> OperationSpec<RequestEvent, PooledRelayError<RelayOperationError<S::ParentEvent>>, ()> {
    let operation = self.guard_finite(self.entry.relay.request(filters));
    self.with_configured_retry(operation)
  }

  /// Creates a finite request with an activation-local deadline override.
  pub fn request_with_timeout(
    &self,
    filters: Vec<Filter>,
    timeout: std::time::Duration,
  ) -> OperationSpec<RequestEvent, PooledRelayError<RelayOperationError<S::ParentEvent>>, ()> {
    let operation = self.guard_finite(self.entry.relay.request_with_timeout(filters, timeout));
    self.with_configured_retry(operation)
  }

  /// Creates a publish operation using this handle's immutable relay defaults.
  ///
  /// Retrying publication is opt-in because a post-admission retry can emit a
  /// duplicate EVENT when the previous attempt's outcome was indeterminate.
  pub fn publish(
    &self,
    event: crate::event::Event,
  ) -> OperationSpec<PublishAck, PooledRelayError<PublishError<S::ParentEvent>>, ()> {
    let operation = self.guard(self.entry.relay.publish(event));
    self.with_configured_retry(operation)
  }

  /// Creates a publish operation with an activation-local deadline override.
  pub fn publish_with_timeout(
    &self,
    event: crate::event::Event,
    timeout: std::time::Duration,
  ) -> OperationSpec<PublishAck, PooledRelayError<PublishError<S::ParentEvent>>, ()> {
    let operation = self.guard(self.entry.relay.publish_with_timeout(event, timeout));
    self.with_configured_retry(operation)
  }

  fn with_configured_retry<T, E>(
    &self,
    operation: OperationSpec<T, PooledRelayError<E>, ()>,
  ) -> OperationSpec<T, PooledRelayError<E>, ()>
  where
    T: Clone + Send + 'static,
    E: Clone + Send + 'static,
  {
    if self.retry_attempts == 0 {
      operation
    } else {
      operation.retry(self.retry_attempts, |error| {
        matches!(error, PooledRelayError::Relay(_))
      })
    }
  }

  fn guard<T, E, L>(
    &self,
    operation: OperationSpec<T, E, L>,
  ) -> OperationSpec<T, PooledRelayError<E>, ()>
  where
    T: Clone + Send + 'static,
    E: Clone + Send + 'static,
    L: Send + 'static,
  {
    self.guard_delivery(operation, false)
  }

  fn guard_finite<T, E, L>(
    &self,
    operation: OperationSpec<T, E, L>,
  ) -> OperationSpec<T, PooledRelayError<E>, ()>
  where
    T: Clone + Send + 'static,
    E: Clone + Send + 'static,
    L: Send + 'static,
  {
    self.guard_delivery(
      operation,
      self.entry.relay.socket().request_router().is_some(),
    )
  }

  fn guard_delivery<T, E, L>(
    &self,
    operation: OperationSpec<T, E, L>,
    routed: bool,
  ) -> OperationSpec<T, PooledRelayError<E>, ()>
  where
    T: Clone + Send + 'static,
    E: Clone + Send + 'static,
    L: Send + 'static,
  {
    let entry = Arc::clone(&self.entry);
    let operation_capacity = self.operation_capacity;
    OperationSpec::new(move || {
      if let Some(reason) = entry.termination.status() {
        return Err(PooledRelayError::from_termination(reason));
      }
      let mut child = Box::pin(operation.activate());
      let termination = entry.termination.clone();
      let guarded: BoxStream<Result<T, PooledRelayError<E>>> = Box::pin(stream! {
        loop {
          let cancelled = termination.cancelled();
          tokio::pin!(cancelled);
          tokio::select! {
            biased;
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
      // Routed finite operations are already bounded at the socket. Poll
      // them directly so a second broadcast ring cannot overwrite a reply.
      if routed {
        return Ok(((), guarded));
      }
      let config = ShareConfig::new(operation_capacity)
        .with_error_reset(ResetPolicy::Immediate)
        .with_complete_reset(ResetPolicy::Immediate)
        .with_ref_count_reset(ResetPolicy::Immediate);
      let guarded = Arc::new(Mutex::new(Some(guarded)));
      let source = Arc::clone(&guarded);
      let shared = Shared::new(
        move || {
          source
            .lock()
            .expect("pooled operation source poisoned")
            .take()
            .expect("pooled operation source activates once")
        },
        config,
      )
      .expect("pooled operation capacity is validated non-zero");
      let values = shared.events().map(|item| match item {
        Ok(value) => Ok(value),
        Err(ShareError::Source(error)) => Err(error),
        Err(ShareError::Lagged { missed }) => Err(PooledRelayError::Lagged { missed }),
      });
      Ok(((), Box::pin(values) as BoxStream<_>))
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
      // Register before examining either map. Admission and shutdown wake
      // this task after releasing the pool lock.
      self.state.lock().unwrap().driver_waker.register(cx.waker());
      self.take_pending();
      match Pin::new(&mut self.children).poll_next(cx) {
        Poll::Ready(Some((generation, entry, result))) => {
          let mut state = self.state.lock().unwrap();
          state.drivers.remove(&generation);
          if !state.shutdown {
            entry.termination.terminate(PoolTermination::DriverStopped);
          }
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
          return Poll::Pending;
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
mod tests;
