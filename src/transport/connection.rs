//! Demand-driven, protocol-neutral connection primitives.
//!
//! [`managed_socket`] creates a cheap, cloneable [`ManagedSocket`] and an
//! explicit [`SocketDriver`]. The driver owns the full-duplex transport but
//! does not run until the caller spawns or awaits it.

mod driver;

use crate::streams::{
  BoxStream, Capacity, DriverError, Duplex, Latest, Multicast, SendError, Sender, Source,
};
use crate::transport::websocket::{ColdWebSocket, WebSocketConfig, WebSocketError, bounded_close};
use driver::DriverRunner;
use futures_util::future::BoxFuture;
use futures_util::{Future, Sink, SinkExt, Stream, StreamExt};
use std::fmt;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::time::{Instant, timeout};

pub use crate::streams::StreamError;

/// Application data carried by the WebSocket.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SocketFrame {
  Text(String),
  Binary(Vec<u8>),
}

/// A recoverable transport or connection failure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConnectionError {
  Connect(String),
  ConnectTimeout,
  Read(String),
  Write(String),
  RemoteClosed(Option<String>),
  /// Peer close retaining the received RFC 6455 code and reason.
  RemoteClose {
    code: u16,
    reason: String,
  },
}

impl fmt::Display for ConnectionError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Connect(error) => write!(f, "connection failed: {error}"),
      Self::ConnectTimeout => f.write_str("connection attempt timed out"),
      Self::Read(error) => write!(f, "socket read failed: {error}"),
      Self::Write(error) => write!(f, "socket write failed: {error}"),
      Self::RemoteClosed(Some(reason)) => write!(f, "remote closed the socket: {reason}"),
      Self::RemoteClosed(None) => f.write_str("remote closed the socket"),
      Self::RemoteClose { code, reason } => {
        write!(f, "remote closed the socket ({code}): {reason}")
      }
    }
  }
}

impl std::error::Error for ConnectionError {}

/// Invalid user-supplied connection configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConnectionConfigError {
  ZeroCommandCapacity,
  ZeroEventCapacity,
  CapacityTooLarge,
  ZeroConnectTimeout,
  DeadlineOutOfRange,
  InvalidBackoffMultiplier,
  MaxBackoffBelowInitial,
  /// Invalid native WebSocket resource or teardown configuration.
  InvalidWebSocketConfig(WebSocketError),
}

impl fmt::Display for ConnectionConfigError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::ZeroCommandCapacity => f.write_str("command capacity must be non-zero"),
      Self::ZeroEventCapacity => f.write_str("event capacity must be non-zero"),
      Self::CapacityTooLarge => f.write_str("channel capacity exceeds the supported limit"),
      Self::ZeroConnectTimeout => f.write_str("connect timeout must be non-zero"),
      Self::DeadlineOutOfRange => f.write_str("idle or backoff deadline is out of range"),
      Self::InvalidBackoffMultiplier => {
        f.write_str("backoff multiplier must be finite and at least 1.0")
      }
      Self::MaxBackoffBelowInitial => {
        f.write_str("maximum backoff must not be below initial backoff")
      }
      Self::InvalidWebSocketConfig(error) => write!(f, "invalid WebSocket configuration: {error}"),
    }
  }
}

impl std::error::Error for ConnectionConfigError {
  fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
    match self {
      Self::InvalidWebSocketConfig(error) => Some(error),
      _ => None,
    }
  }
}

/// Failure to construct a managed socket from public setup input.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ManagedSocketSetupError {
  InvalidUrl(String),
  InvalidConfig(ConnectionConfigError),
}

impl fmt::Display for ManagedSocketSetupError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::InvalidUrl(error) => write!(f, "invalid WebSocket URL: {error}"),
      Self::InvalidConfig(error) => error.fmt(f),
    }
  }
}

impl std::error::Error for ManagedSocketSetupError {
  fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
    match self {
      Self::InvalidConfig(error) => Some(error),
      Self::InvalidUrl(_) => None,
    }
  }
}

/// Latest lifecycle state. This is delivered through a `watch` channel.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConnectionState {
  Dormant,
  Connecting {
    attempt: u32,
  },
  Open,
  KeepingAlive {
    until: Instant,
  },
  BackingOff {
    attempt: u32,
    retry_at: Instant,
    error: Arc<ConnectionError>,
  },
  ShuttingDown,
  Stopped,
}

/// Focused socket construction cooldown state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BackoffState {
  /// A requested construction may proceed immediately.
  Ready,
  /// Requested construction waits until this bounded deadline.
  CoolingDown {
    /// Number of consecutive classified failures.
    failed_attempts: u32,
    /// Earliest time another requested construction may start.
    retry_at: Instant,
    /// Failure responsible for the current cooldown.
    cause: Arc<ConnectionError>,
  },
}

impl ConnectionState {
  /// Returns whether application frames may currently be sent.
  pub fn is_open(&self) -> bool {
    matches!(self, Self::Open | Self::KeepingAlive { .. })
  }
}

/// Loss-detecting event stream emitted by the driver.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConnectionEvent {
  Opened,
  Frame {
    frame: Arc<SocketFrame>,
  },
  Disconnected {
    cause: Arc<ConnectionError>,
    will_retry: bool,
  },
  /// Driver shutdown cancelled observation while the receiver was live.
  Cancelled,
}

/// Values exposed by the generic stream view of a managed connection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ManagedSocketEvent {
  /// A lifecycle transition or received frame from the connection driver.
  Connection(ConnectionEvent),
  /// Bounded fan-out loss observed by this subscriber.
  Delivery(StreamError),
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// Failure to send through a managed connection lease.
pub enum LeaseSendError {
  NotOpen,
  Saturated,
  DriverStopped,
  Write(ConnectionError),
}

impl fmt::Display for LeaseSendError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::NotOpen => f.write_str("socket is not open"),
      Self::Saturated => f.write_str("connection command queue is saturated"),
      Self::DriverStopped => f.write_str("connection driver stopped"),
      Self::Write(error) => error.fmt(f),
    }
  }
}

impl std::error::Error for LeaseSendError {}

impl From<LeaseSendError> for SendError {
  fn from(error: LeaseSendError) -> Self {
    match error {
      LeaseSendError::NotOpen => Self::NotOpen,
      LeaseSendError::Saturated => Self::Failed("connection command queue is saturated".into()),
      LeaseSendError::DriverStopped => Self::Stopped,
      LeaseSendError::Write(error) => Self::Failed(error.to_string()),
    }
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// Fatal invariant failure returned by the connection driver.
pub enum ConnectionDriverError {
  Internal(String),
}

impl fmt::Display for ConnectionDriverError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Internal(error) => write!(f, "connection driver failed: {error}"),
    }
  }
}

impl std::error::Error for ConnectionDriverError {}

impl From<ConnectionDriverError> for DriverError {
  fn from(error: ConnectionDriverError) -> Self {
    Self(error.to_string())
  }
}

/// Exponential retry settings. Attempts are unlimited while demand exists.
#[derive(Clone, Debug)]
pub struct BackoffConfig {
  /// Delay before the first retry.
  pub initial_delay: Duration,
  /// Multiplier applied after each failed attempt.
  pub multiplier: f64,
  /// Upper bound for a retry delay.
  pub max_delay: Duration,
}

impl Default for BackoffConfig {
  fn default() -> Self {
    Self {
      initial_delay: Duration::from_secs(1),
      multiplier: 1.5,
      max_delay: Duration::from_secs(5 * 60),
    }
  }
}

impl BackoffConfig {
  fn delay(&self, failed_attempt: u32) -> Duration {
    if self.initial_delay.is_zero() {
      return Duration::ZERO;
    }
    let exponent = f64::from(failed_attempt.saturating_sub(1));
    let seconds = self.initial_delay.as_secs_f64() * self.multiplier.powf(exponent);
    Duration::try_from_secs_f64(seconds)
      .unwrap_or(self.max_delay)
      .min(self.max_delay)
  }
}

/// A terminal outcome that contributes to socket-construction backoff.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnectionFailure {
  /// Validation, DNS, TCP, TLS, or WebSocket setup failed.
  Setup,
  /// An established transport failed while reading or writing.
  Transport,
  /// The peer ended the session without a clean WebSocket close.
  AbnormalClose,
}

#[derive(Debug)]
struct BackoffMemory {
  failed_attempts: u32,
  cooldown: Option<(Instant, Duration)>,
  opened_at: Option<Instant>,
}

/// Passive, cloneable gate that delays requested construction after failures.
///
/// The gate owns no renew loop: [`ConstructionBackoff::wait`] only waits
/// while its caller remains alive, and dropping that future cancels the timer.
#[derive(Clone, Debug)]
pub struct ConstructionBackoff {
  config: BackoffConfig,
  stable_interval: Duration,
  memory: Arc<Mutex<BackoffMemory>>,
}

impl ConstructionBackoff {
  /// Creates an inert gate with no accumulated failure history.
  pub fn new(config: BackoffConfig, stable_interval: Duration) -> Self {
    Self {
      config,
      stable_interval,
      memory: Arc::new(Mutex::new(BackoffMemory {
        failed_attempts: 0,
        cooldown: None,
        opened_at: None,
      })),
    }
  }

  fn lock_memory(&self) -> MutexGuard<'_, BackoffMemory> {
    self
      .memory
      .lock()
      .expect("connection backoff state poisoned")
  }

  /// Waits until construction is allowed, rechecking authoritative state.
  pub async fn wait(&self) {
    loop {
      let remaining = self.remaining_cooldown();
      if remaining.is_zero() {
        return;
      }
      tokio::time::sleep(remaining).await;
    }
  }

  /// Records a classified failure and advances the deterministic bounded delay.
  pub fn record_failure(&self, _failure: ConnectionFailure) {
    let mut memory = self.lock_memory();
    memory.failed_attempts = memory.failed_attempts.saturating_add(1);
    // Keep the relative delay even when it exceeds the range of Instant.
    memory.cooldown = Some((Instant::now(), self.config.delay(memory.failed_attempts)));
    memory.opened_at = None;
  }

  /// Starts stability accounting without erasing prior failure history.
  pub fn record_open(&self) {
    self.lock_memory().opened_at = Some(Instant::now());
  }

  /// Applies the stable-session reset if the same open interval survived.
  pub fn refresh_stability(&self) {
    let mut memory = self.lock_memory();
    if memory
      .opened_at
      .is_some_and(|opened| Instant::now().duration_since(opened) >= self.stable_interval)
    {
      memory.failed_attempts = 0;
      memory.cooldown = None;
    }
  }

  /// Returns the accumulated classified failure count.
  pub fn failed_attempts(&self) -> u32 {
    self.lock_memory().failed_attempts
  }

  /// Returns the time remaining before requested construction may proceed.
  pub fn remaining_cooldown(&self) -> Duration {
    self
      .lock_memory()
      .cooldown
      .map(|(started, delay)| delay.saturating_sub(started.elapsed()))
      .unwrap_or_default()
  }
}

#[derive(Clone, Debug)]
/// Demand, buffering, timeout, and retry settings for a managed connection.
pub struct ConnectionConfig {
  /// Time the last released demand keeps an open connection alive.
  pub idle_timeout: Duration,
  /// Maximum duration of one connector attempt.
  pub connect_timeout: Duration,
  /// Number of outbound commands buffered by the driver.
  pub command_capacity: usize,
  /// Number of multicast events retained for slow subscribers.
  pub event_capacity: usize,
  /// Retry schedule applied while connection demand remains.
  pub backoff: BackoffConfig,
  /// Bounds and close-handshake deadline for the native WebSocket adapter.
  pub websocket: WebSocketConfig,
  /// Healthy duration required before construction-failure history resets.
  pub stable_interval: Duration,
}

impl Default for ConnectionConfig {
  fn default() -> Self {
    Self {
      idle_timeout: Duration::from_secs(60),
      connect_timeout: Duration::from_secs(10),
      command_capacity: 64,
      event_capacity: 256,
      backoff: BackoffConfig::default(),
      websocket: WebSocketConfig::default(),
      stable_interval: Duration::from_secs(60),
    }
  }
}

impl ConnectionConfig {
  /// Constructs and validates all public connection settings.
  pub fn try_new(
    idle_timeout: Duration,
    connect_timeout: Duration,
    command_capacity: usize,
    event_capacity: usize,
    backoff: BackoffConfig,
  ) -> Result<Self, ConnectionConfigError> {
    let config = Self {
      idle_timeout,
      connect_timeout,
      command_capacity,
      event_capacity,
      backoff,
      websocket: WebSocketConfig::default(),
      stable_interval: Duration::from_secs(60),
    };
    config.validate()?;
    Ok(config)
  }

  /// Validates configuration before allocating channels or starting I/O.
  pub fn validate(&self) -> Result<(), ConnectionConfigError> {
    if self.command_capacity == 0 {
      return Err(ConnectionConfigError::ZeroCommandCapacity);
    }
    if self.event_capacity == 0 {
      return Err(ConnectionConfigError::ZeroEventCapacity);
    }
    if Capacity::new(self.command_capacity).is_err()
      || Capacity::new(self.event_capacity).is_err()
      || self.event_capacity > isize::MAX as usize / size_of::<ConnectionEvent>()
    {
      return Err(ConnectionConfigError::CapacityTooLarge);
    }
    if self.connect_timeout.is_zero() {
      return Err(ConnectionConfigError::ZeroConnectTimeout);
    }
    if Instant::now()
      .checked_add(self.idle_timeout.max(self.backoff.max_delay))
      .is_none()
    {
      return Err(ConnectionConfigError::DeadlineOutOfRange);
    }
    if !self.backoff.multiplier.is_finite() || self.backoff.multiplier < 1.0 {
      return Err(ConnectionConfigError::InvalidBackoffMultiplier);
    }
    if self.backoff.max_delay < self.backoff.initial_delay {
      return Err(ConnectionConfigError::MaxBackoffBelowInitial);
    }
    self
      .websocket
      .validate()
      .map_err(ConnectionConfigError::InvalidWebSocketConfig)?;
    Ok(())
  }
}

/// A boxed full-duplex data transport used by the connection driver.
pub trait FrameTransport:
  Stream<Item = Result<SocketFrame, ConnectionError>>
  + Sink<SocketFrame, Error = ConnectionError>
  + Send
  + Unpin
{
}

impl<T> FrameTransport for T where
  T: Stream<Item = Result<SocketFrame, ConnectionError>>
    + Sink<SocketFrame, Error = ConnectionError>
    + Send
    + Unpin
{
}

/// Type-erased full-duplex transport returned by a connector.
pub type BoxTransport = Pin<Box<dyn FrameTransport>>;

/// Creates a fresh transport for every connection attempt.
pub trait TransportConnector: Send + Sync + 'static {
  /// Opens one fresh transport for the supplied endpoint.
  fn connect(&self, url: Arc<str>) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>>;

  /// Opens a transport with the validated native WebSocket resource bounds.
  fn connect_with_config(
    &self,
    url: Arc<str>,
    _config: WebSocketConfig,
  ) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>> {
    self.connect(url)
  }

  /// Returns the HTTP client settings used for relay information (NIP-11).
  ///
  /// The default client connects directly. A connector that hides or changes
  /// the network route must override this, or the information request bypasses
  /// that route. An error skips the request instead of sending it directly.
  fn http_client(&self) -> Result<reqwest::ClientBuilder, ConnectionError> {
    Ok(reqwest::Client::builder())
  }
}

/// Native Tokio connector backed by `tokio-tungstenite` and rustls.
#[derive(Clone, Copy, Debug, Default)]
pub struct TokioWebSocketConnector;

impl TransportConnector for TokioWebSocketConnector {
  fn connect(&self, url: Arc<str>) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>> {
    self.connect_with_config(url, WebSocketConfig::default())
  }

  fn connect_with_config(
    &self,
    url: Arc<str>,
    config: WebSocketConfig,
  ) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>> {
    Box::pin(async move {
      let spec = ColdWebSocket::with_config(url, config)
        .map_err(|error| ConnectionError::Connect(error.to_string()))?;
      spec
        .connect()
        .await
        .map_err(|error| ConnectionError::Connect(error.to_string()))
    })
  }
}

struct Command {
  frame: SocketFrame,
  result: oneshot::Sender<Result<(), LeaseSendError>>,
}

type SessionGate = Latest<Option<Result<mpsc::Sender<Command>, LeaseSendError>>>;

struct Session {
  gate: Arc<SessionGate>,
  events: Multicast<ConnectionEvent>,
  demand: usize,
}

impl Session {
  fn new(event_capacity: usize) -> Self {
    Self {
      gate: Arc::new(Latest::new(None)),
      events: Multicast::new(event_capacity),
      demand: 0,
    }
  }
}

struct ManagerState {
  url: Arc<str>,
  idle_timeout: Duration,
  event_capacity: usize,
  session: Mutex<Session>,
  passive: OnceLock<Multicast<ConnectionEvent>>,
  state: Latest<ConnectionState>,
  backoff: Latest<BackoffState>,
  handles: AtomicUsize,
  shutdown: AtomicBool,
  changed: Notify,
}

impl ManagerState {
  fn lock_session(&self) -> MutexGuard<'_, Session> {
    // A panic during a transition can leave demand and the session gate out of sync.
    self.session.lock().expect("connection session poisoned")
  }

  fn has_demand(&self) -> bool {
    self.lock_session().demand != 0
  }

  fn should_stop(&self) -> bool {
    self.shutdown.load(Ordering::Acquire)
      || (self.handles.load(Ordering::Acquire) == 0 && !self.has_demand())
  }

  fn emit(&self, active: &Multicast<ConnectionEvent>, event: ConnectionEvent) {
    if let Some(passive) = self.passive.get() {
      passive.send(event.clone());
    }
    active.send(event);
  }

  fn retire(&self, session: &mut Session, cause: LeaseSendError) {
    session.gate.set(Some(Err(cause)));
    *session = Session::new(self.event_capacity);
    self.state.set(ConnectionState::Dormant);
  }

  fn disconnect(&self, session: &mut Session, cause: Arc<ConnectionError>) {
    self.emit(
      &session.events,
      ConnectionEvent::Disconnected {
        cause: cause.clone(),
        will_retry: false,
      },
    );
    self.retire(session, LeaseSendError::Write((*cause).clone()));
  }

  fn finish_clean(&self, session: &mut Session) {
    // Active streams complete at EOF. The passive stream spans sessions,
    // so it needs an explicit normal end to clear relay state on idle too.
    if let Some(passive) = self.passive.get() {
      passive.send(ConnectionEvent::Disconnected {
        cause: Arc::new(ConnectionError::RemoteClose {
          code: 1000,
          reason: String::new(),
        }),
        will_retry: false,
      });
    }
    self.retire(session, LeaseSendError::NotOpen);
  }

  fn retire_if_idle(&self) -> bool {
    // Demand may have returned or started a new keep-alive period while
    // the driver was waking up for the previous deadline.
    let mut session = self.lock_session();
    if session.demand == 0
      && matches!(self.state.get(), ConnectionState::KeepingAlive { until } if until <= Instant::now())
    {
      self.finish_clean(&mut session);
      return true;
    }
    false
  }

  fn set_demand_state(&self, session: &Session) {
    self.state.set(if session.demand == 0 {
      ConnectionState::KeepingAlive {
        until: Instant::now() + self.idle_timeout,
      }
    } else {
      ConnectionState::Open
    });
  }

  fn begin_shutdown(&self) {
    let session = self.lock_session();
    if self.state.get() != ConnectionState::ShuttingDown {
      self.state.set(ConnectionState::ShuttingDown);
      session.gate.set(Some(Err(LeaseSendError::DriverStopped)));
    }
  }

  fn acquire(self: &Arc<Self>, session: &mut Session) -> ConnectionLease {
    session.demand += 1;
    if session.demand == 1 && self.state.get().is_open() {
      self.set_demand_state(session);
    }
    self.changed.notify_one();
    ConnectionLease {
      shared: self.clone(),
      gate: session.gate.clone(),
      commands: OnceLock::new(),
    }
  }
}

/// Cloneable command and observation handle. Cloning never opens a socket.
pub struct ManagedSocket {
  shared: Arc<ManagerState>,
}

impl Clone for ManagedSocket {
  fn clone(&self) -> Self {
    self.shared.handles.fetch_add(1, Ordering::AcqRel);
    Self {
      shared: self.shared.clone(),
    }
  }
}

impl Drop for ManagedSocket {
  fn drop(&mut self) {
    self.shared.handles.fetch_sub(1, Ordering::AcqRel);
    self.shared.changed.notify_one();
  }
}

impl ManagedSocket {
  /// The validated endpoint supplied when this socket was constructed.
  pub fn url(&self) -> &str {
    &self.shared.url
  }

  /// Observes frames and lifecycle events across sessions without holding demand.
  pub fn observe(&self) -> BoxStream<Result<ConnectionEvent, StreamError>> {
    self
      .shared
      .passive
      .get_or_init(|| Multicast::new(self.shared.event_capacity))
      .subscribe()
  }

  /// Acquires connection demand without subscribing to incoming events.
  pub fn lease(&self) -> ConnectionLease {
    let mut session = self.shared.lock_session();
    self.shared.acquire(&mut session)
  }

  /// Subscribes to one finite session and holds demand until the stream drops.
  pub fn subscribe(&self) -> SocketEvents {
    let mut session = self.shared.lock_session();
    SocketEvents {
      inner: session.events.subscribe(),
      lease: self.shared.acquire(&mut session),
    }
  }

  /// Watches only the latest lifecycle state and does not create demand.
  pub fn state(&self) -> BoxStream<ConnectionState> {
    self.shared.state.subscribe()
  }

  /// Watches socket-construction cooldown without creating connection demand.
  pub fn backoff_state(&self) -> BoxStream<BackoffState> {
    self.shared.backoff.subscribe()
  }

  /// Returns the latest lifecycle state without creating connection demand.
  pub fn current_state(&self) -> ConnectionState {
    self.shared.state.get()
  }

  /// Enqueues a frame for the currently open transport without waiting for its
  /// write acknowledgement. This is intended for best-effort cleanup from a
  /// stream's `Drop` implementation.
  pub fn try_send(&self, frame: SocketFrame) -> Result<(), LeaseSendError> {
    let gate = self.shared.lock_session().gate.clone();
    let commands = gate.get().ok_or(LeaseSendError::NotOpen)??;
    let (result, _response) = oneshot::channel();
    commands
      .try_send(Command { frame, result })
      .map_err(|error| match error {
        mpsc::error::TrySendError::Full(_) => LeaseSendError::Saturated,
        mpsc::error::TrySendError::Closed(_) => terminal_error(&gate),
      })
  }

  /// Ends the open session. Only fresh demand may start a replacement.
  pub fn reconnect(&self) {
    let mut session = self.shared.lock_session();
    if self.shared.state.get().is_open() {
      self.shared.disconnect(
        &mut session,
        Arc::new(ConnectionError::Read("reconnect requested".into())),
      );
    }
  }

  /// Permanently stops this driver. A stopped socket cannot be restarted.
  pub fn shutdown(&self) {
    self.shared.shutdown.store(true, Ordering::Release);
    self.shared.changed.notify_one();
  }
}

impl Source for ManagedSocket {
  type Event = ManagedSocketEvent;

  fn events(&self) -> BoxStream<Self::Event> {
    let socket = self.clone();
    Box::pin(async_stream::stream! {
      let mut events = socket.subscribe();
      while let Some(event) = events.next().await {
        yield match event {
          Ok(event) => ManagedSocketEvent::Connection(event),
          Err(error) => ManagedSocketEvent::Delivery(error),
        };
      }
    })
  }
}

impl Sender for ManagedSocket {
  type Outbound = SocketFrame;

  fn send(&self, frame: Self::Outbound) -> BoxFuture<'static, Result<(), SendError>> {
    let socket = self.clone();
    Box::pin(async move {
      let lease = socket.lease();
      lease.wait_open().await.map_err(SendError::from)?;
      lease.send(frame).await.map_err(SendError::from)
    })
  }

  fn try_send(&self, frame: Self::Outbound) -> Result<(), SendError> {
    ManagedSocket::try_send(self, frame).map_err(SendError::from)
  }
}

impl Duplex for ManagedSocket {
  fn shutdown(&self) {
    ManagedSocket::shutdown(self);
  }
}

fn terminal_error(gate: &SessionGate) -> LeaseSendError {
  gate
    .get()
    .and_then(Result::err)
    .unwrap_or(LeaseSendError::DriverStopped)
}

/// RAII demand token used by higher-level operations.
pub struct ConnectionLease {
  shared: Arc<ManagerState>,
  gate: Arc<SessionGate>,
  commands: OnceLock<mpsc::Sender<Command>>,
}

impl ConnectionLease {
  /// Waits until this lease's session opens or terminates.
  pub async fn wait_open(&self) -> Result<(), LeaseSendError> {
    let commands = self
      .gate
      .wait_for(Option::is_some)
      .await
      .expect("gate resolved")?;
    // A lease belongs to one session. Concurrent waiters see the same sender,
    // but every wait must still check the gate for a terminal error.
    self.commands.get_or_init(|| commands);
    Ok(())
  }

  /// Writes through this lease's finite connection tree.
  pub async fn send(&self, frame: SocketFrame) -> Result<(), LeaseSendError> {
    if let Some(Err(error)) = self.gate.get() {
      return Err(error);
    }
    let commands = self.commands.get().ok_or(LeaseSendError::NotOpen)?;
    let (result, response) = oneshot::channel();
    commands
      .send(Command { frame, result })
      .await
      .map_err(|_| terminal_error(&self.gate))?;
    response.await.map_err(|_| terminal_error(&self.gate))?
  }
}

impl Drop for ConnectionLease {
  fn drop(&mut self) {
    let mut session = self.shared.lock_session();
    // A previous session may still have receivers draining its final events.
    if Arc::ptr_eq(&session.gate, &self.gate) {
      session.demand -= 1;
      if session.demand == 0 && self.shared.state.get().is_open() {
        self.shared.set_demand_state(&session);
      }
      self.shared.changed.notify_one();
    }
  }
}

/// A multicast event receiver which also owns a connection lease.
pub struct SocketEvents {
  inner: BoxStream<Result<ConnectionEvent, StreamError>>,
  lease: ConnectionLease,
}

impl SocketEvents {
  /// Waits until the shared transport opens.
  pub async fn wait_open(&self) -> Result<(), LeaseSendError> {
    self.lease.wait_open().await
  }

  /// Sends a frame through this finite event tree.
  pub async fn send(&self, frame: SocketFrame) -> Result<(), LeaseSendError> {
    self.lease.send(frame).await
  }
}

impl Stream for SocketEvents {
  type Item = Result<ConnectionEvent, StreamError>;

  fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
    self.inner.as_mut().poll_next(cx)
  }
}

/// Explicit future which owns the socket and all lifecycle transitions.
#[must_use = "the connection does nothing until SocketDriver is spawned or awaited"]
pub struct SocketDriver {
  future: Pin<Box<dyn Future<Output = Result<(), ConnectionDriverError>> + Send>>,
}

impl Future for SocketDriver {
  type Output = Result<(), ConnectionDriverError>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    self.future.as_mut().poll(cx)
  }
}

/// Creates a demand-driven WebSocket using the native Tokio connector.
pub fn managed_socket(
  url: impl Into<Arc<str>>,
  config: ConnectionConfig,
) -> Result<(ManagedSocket, SocketDriver), ManagedSocketSetupError> {
  managed_socket_with_connector(url, config, Arc::new(TokioWebSocketConnector))
}

/// Creates a demand-driven socket using a caller-supplied transport connector.
pub fn managed_socket_with_connector(
  url: impl Into<Arc<str>>,
  config: ConnectionConfig,
  connector: Arc<dyn TransportConnector>,
) -> Result<(ManagedSocket, SocketDriver), ManagedSocketSetupError> {
  config
    .validate()
    .map_err(ManagedSocketSetupError::InvalidConfig)?;
  let url = url.into();
  ColdWebSocket::with_config(url.clone(), config.websocket.clone())
    .map_err(|error| ManagedSocketSetupError::InvalidUrl(error.to_string()))?;

  // The capacities have already been checked before any channel allocation.
  let shared = Arc::new(ManagerState {
    url,
    idle_timeout: config.idle_timeout,
    event_capacity: config.event_capacity,
    session: Mutex::new(Session::new(config.event_capacity)),
    passive: OnceLock::new(),
    state: Latest::new(ConnectionState::Dormant),
    backoff: Latest::new(BackoffState::Ready),
    handles: AtomicUsize::new(1),
    shutdown: AtomicBool::new(false),
    changed: Notify::new(),
  });
  let socket = ManagedSocket {
    shared: shared.clone(),
  };
  let runner = DriverRunner {
    shared,
    connector,
    backoff: ConstructionBackoff::new(config.backoff.clone(), config.stable_interval),
    config,
  };
  Ok((
    socket,
    SocketDriver {
      future: Box::pin(runner.run()),
    },
  ))
}

#[cfg(test)]
mod tests {
  use super::*;
  use futures_util::FutureExt;
  use std::collections::VecDeque;
  use std::error::Error;
  use std::sync::Mutex;
  use std::sync::atomic::AtomicUsize;

  struct FakeTransport {
    incoming: mpsc::UnboundedReceiver<Result<SocketFrame, ConnectionError>>,
    outgoing: mpsc::UnboundedSender<SocketFrame>,
    closed: Arc<AtomicBool>,
  }

  impl Stream for FakeTransport {
    type Item = Result<SocketFrame, ConnectionError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
      self.incoming.poll_recv(cx)
    }
  }

  impl Sink<SocketFrame> for FakeTransport {
    type Error = ConnectionError;

    fn poll_ready(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
      Poll::Ready(Ok(()))
    }

    fn start_send(self: Pin<&mut Self>, item: SocketFrame) -> Result<(), Self::Error> {
      self
        .outgoing
        .send(item)
        .map_err(|_| ConnectionError::Write("fake peer dropped".into()))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
      Poll::Ready(Ok(()))
    }

    fn poll_close(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
      self.closed.store(true, Ordering::Release);
      Poll::Ready(Ok(()))
    }
  }

  struct FakePeer {
    incoming: mpsc::UnboundedSender<Result<SocketFrame, ConnectionError>>,
    outgoing: mpsc::UnboundedReceiver<SocketFrame>,
    closed: Arc<AtomicBool>,
  }

  fn fake_transport() -> (BoxTransport, FakePeer) {
    let (incoming_tx, incoming_rx) = mpsc::unbounded_channel();
    let (outgoing_tx, outgoing_rx) = mpsc::unbounded_channel();
    let closed = Arc::new(AtomicBool::new(false));
    (
      Box::pin(FakeTransport {
        incoming: incoming_rx,
        outgoing: outgoing_tx,
        closed: closed.clone(),
      }),
      FakePeer {
        incoming: incoming_tx,
        outgoing: outgoing_rx,
        closed,
      },
    )
  }

  struct FakeConnector {
    attempts: AtomicUsize,
    transports: Mutex<VecDeque<Result<BoxTransport, ConnectionError>>>,
  }

  impl FakeConnector {
    fn new(transports: Vec<Result<BoxTransport, ConnectionError>>) -> Arc<Self> {
      Arc::new(Self {
        attempts: AtomicUsize::new(0),
        transports: Mutex::new(transports.into()),
      })
    }
  }

  impl TransportConnector for FakeConnector {
    fn connect(&self, _url: Arc<str>) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>> {
      self.attempts.fetch_add(1, Ordering::SeqCst);
      let result = self
        .transports
        .lock()
        .unwrap()
        .pop_front()
        .unwrap_or_else(|| Err(ConnectionError::Connect("no scripted transport".into())));
      Box::pin(async move { result })
    }
  }

  struct PendingConnector {
    attempts: AtomicUsize,
  }

  impl TransportConnector for PendingConnector {
    fn connect(&self, _url: Arc<str>) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>> {
      self.attempts.fetch_add(1, Ordering::SeqCst);
      Box::pin(std::future::pending())
    }
  }

  fn config() -> ConnectionConfig {
    ConnectionConfig {
      idle_timeout: Duration::from_secs(5),
      connect_timeout: Duration::from_secs(2),
      command_capacity: 8,
      event_capacity: 8,
      backoff: BackoffConfig {
        initial_delay: Duration::from_secs(1),
        multiplier: 1.5,
        max_delay: Duration::from_secs(10),
      },
      websocket: WebSocketConfig::default(),
      stable_interval: Duration::from_secs(60),
    }
  }

  #[test]
  fn transport_diagnostics_preserve_sources_and_send_outcomes() {
    for (error, message) in [
      (
        ConnectionError::Connect("dns".into()),
        "connection failed: dns",
      ),
      (
        ConnectionError::ConnectTimeout,
        "connection attempt timed out",
      ),
      (
        ConnectionError::Read("closed".into()),
        "socket read failed: closed",
      ),
      (
        ConnectionError::Write("broken".into()),
        "socket write failed: broken",
      ),
      (
        ConnectionError::RemoteClosed(Some("gone".into())),
        "remote closed the socket: gone",
      ),
      (
        ConnectionError::RemoteClosed(None),
        "remote closed the socket",
      ),
      (
        ConnectionError::RemoteClose {
          code: 1008,
          reason: "policy".into(),
        },
        "remote closed the socket (1008): policy",
      ),
    ] {
      assert_eq!(error.to_string(), message);
    }
    for (error, message, converted) in [
      (
        LeaseSendError::NotOpen,
        "socket is not open",
        SendError::NotOpen,
      ),
      (
        LeaseSendError::Saturated,
        "connection command queue is saturated",
        SendError::Failed("connection command queue is saturated".into()),
      ),
      (
        LeaseSendError::DriverStopped,
        "connection driver stopped",
        SendError::Stopped,
      ),
      (
        LeaseSendError::Write(ConnectionError::Write("io".into())),
        "socket write failed: io",
        SendError::Failed("socket write failed: io".into()),
      ),
    ] {
      assert_eq!(error.to_string(), message);
      assert_eq!(SendError::from(error), converted);
    }
    let driver = ConnectionDriverError::Internal("invariant".into());
    assert_eq!(
      DriverError::from(driver).to_string(),
      "connection driver failed: invariant"
    );
    let setup = ManagedSocketSetupError::InvalidUrl("missing host".into());
    assert_eq!(setup.to_string(), "invalid WebSocket URL: missing host");
    assert!(setup.source().is_none());
    for (error, name) in [
      (
        ConnectionConfigError::ZeroCommandCapacity,
        "command capacity",
      ),
      (ConnectionConfigError::ZeroEventCapacity, "event capacity"),
      (ConnectionConfigError::CapacityTooLarge, "channel capacity"),
      (ConnectionConfigError::ZeroConnectTimeout, "connect timeout"),
      (ConnectionConfigError::DeadlineOutOfRange, "deadline"),
      (
        ConnectionConfigError::MaxBackoffBelowInitial,
        "maximum backoff",
      ),
      (
        ConnectionConfigError::InvalidBackoffMultiplier,
        "backoff multiplier",
      ),
    ] {
      assert!(error.to_string().contains(name));
      assert!(error.source().is_none());
    }
    let invalid = ConnectionConfigError::InvalidWebSocketConfig(WebSocketError::ZeroCloseTimeout);
    let wrapped = ManagedSocketSetupError::InvalidConfig(invalid.clone());
    assert_eq!(
      wrapped
        .source()
        .unwrap()
        .downcast_ref::<ConnectionConfigError>(),
      Some(&invalid)
    );
    assert_eq!(
      invalid.source().unwrap().downcast_ref::<WebSocketError>(),
      Some(&WebSocketError::ZeroCloseTimeout)
    );
    assert_eq!(
      wrapped.to_string(),
      "invalid WebSocket configuration: WebSocket close timeout must be non-zero"
    );
    assert_eq!(
      ConnectionConfig::try_new(
        Duration::ZERO,
        Duration::ZERO,
        1,
        1,
        BackoffConfig::default()
      )
      .unwrap_err(),
      ConnectionConfigError::ZeroConnectTimeout
    );
  }

  #[tokio::test]
  async fn native_connector_round_trips_frames_and_rejects_bad_handshakes() {
    use tokio::net::TcpListener;
    use tokio_tungstenite::{accept_async, tungstenite::Message};

    let connector = TokioWebSocketConnector;
    assert!(connector.http_client().unwrap().build().is_ok());
    let invalid = connector
      .connect(Arc::from("invalid url"))
      .await
      .err()
      .unwrap();
    assert!(invalid.to_string().contains("invalid WebSocket endpoint"));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url: Arc<str> = format!("ws://{}", listener.local_addr().unwrap()).into();
    let server = tokio::spawn(async move {
      let (io, _) = listener.accept().await.unwrap();
      let mut server = accept_async(io).await.unwrap();
      assert_eq!(
        server.next().await.unwrap().unwrap(),
        Message::Text("request".into())
      );
      server.send(Message::Text("reply".into())).await.unwrap();
      drop(listener.accept().await.unwrap());
    });
    let mut client = connector.connect(url.clone()).await.unwrap();
    client
      .send(SocketFrame::Text("request".into()))
      .await
      .unwrap();
    assert_eq!(
      client.next().await,
      Some(Ok(SocketFrame::Text("reply".into())))
    );
    let failure = connector.connect(url).await.err().unwrap();
    assert!(failure.to_string().contains("WebSocket connection failed"));
    server.await.unwrap();
  }

  #[tokio::test(start_paused = true)]
  async fn passive_observers_follow_retries_without_keeping_previous_sessions_alive() {
    let (first, first_peer) = fake_transport();
    let (second, second_peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(first), Ok(second)]);
    let (socket, driver) =
      managed_socket_with_connector("ws://example.test/a?b=c", config(), connector.clone())
        .unwrap();
    let task = tokio::spawn(driver);
    assert_eq!(socket.url(), "ws://example.test/a?b=c");
    let mut passive = socket.observe();
    let mut source = socket.events();
    yield_driver().await;
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 0);
    assert_eq!(
      source.next().await,
      Some(ManagedSocketEvent::Connection(ConnectionEvent::Opened))
    );
    assert_eq!(passive.next().await, Some(Ok(ConnectionEvent::Opened)));
    let error = ConnectionError::Read("peer reset".into());
    first_peer.incoming.send(Err(error.clone())).unwrap();
    let ended = ConnectionEvent::Disconnected {
      cause: Arc::new(error),
      will_retry: false,
    };
    assert_eq!(passive.next().await, Some(Ok(ended.clone())));
    assert_eq!(
      source.next().await,
      Some(ManagedSocketEvent::Connection(ended))
    );
    let lease = socket.lease();
    lease.wait_open().await.unwrap();
    assert_eq!(passive.next().await, Some(Ok(ConnectionEvent::Opened)));
    assert_eq!(source.next().await, None);
    assert_eq!(
      socket.backoff_state().next().await,
      Some(BackoffState::Ready)
    );
    drop(lease);
    tokio::time::advance(config().idle_timeout).await;
    yield_driver().await;
    assert!(second_peer.closed.load(Ordering::SeqCst));
    assert_eq!(socket.current_state(), ConnectionState::Dormant);
    assert_eq!(passive.next().await, Some(Ok(normal_disconnect())));
    Duplex::shutdown(&socket);
    task.await.unwrap().unwrap();
    assert_eq!(passive.next().await, Some(Ok(ConnectionEvent::Cancelled)));
  }

  #[tokio::test(start_paused = true)]
  async fn duplex_views_observe_lag_and_bounded_admission_without_blocking() {
    let (transport, mut peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(transport)]);
    let cfg = ConnectionConfig {
      command_capacity: 1,
      event_capacity: 1,
      ..config()
    };
    let (socket, driver) =
      managed_socket_with_connector("ws://example.test", cfg, connector).unwrap();
    let task = tokio::spawn(driver);
    let frame = SocketFrame::Text("request".into());
    assert_eq!(
      Sender::try_send(&socket, frame.clone()),
      Err(SendError::NotOpen)
    );
    let mut source = socket.events();
    assert_eq!(
      source.next().await,
      Some(ManagedSocketEvent::Connection(ConnectionEvent::Opened))
    );
    let unattached = socket.lease();
    assert_eq!(
      unattached.send(frame.clone()).await,
      Err(LeaseSendError::NotOpen)
    );
    assert_eq!(Sender::try_send(&socket, frame.clone()), Ok(()));
    assert_eq!(
      socket.try_send(frame.clone()),
      Err(LeaseSendError::Saturated)
    );
    assert_eq!(peer.outgoing.recv().await, Some(frame.clone()));
    assert_eq!(socket.send(frame.clone()).await, Ok(()));
    assert_eq!(peer.outgoing.recv().await, Some(frame.clone()));
    let mut observer = socket.observe();
    for number in 0..3 {
      let incoming = SocketFrame::Binary(vec![number]);
      peer.incoming.send(Ok(incoming.clone())).unwrap();
      assert_eq!(
        observer.next().await,
        Some(Ok(ConnectionEvent::Frame {
          frame: Arc::new(incoming)
        }))
      );
    }
    assert_eq!(
      source.next().await,
      Some(ManagedSocketEvent::Delivery(StreamError::Lagged {
        missed: 2
      }))
    );
    assert_eq!(
      source.next().await,
      Some(ManagedSocketEvent::Connection(ConnectionEvent::Frame {
        frame: Arc::new(SocketFrame::Binary(vec![2]))
      }))
    );
    socket.shutdown();
    task.await.unwrap().unwrap();
    assert_eq!(socket.send(frame.clone()).await, Err(SendError::Stopped));
    assert_eq!(Sender::try_send(&socket, frame), Err(SendError::Stopped));
  }

  #[tokio::test(start_paused = true)]
  async fn a_closed_command_queue_drains_pending_frames_and_rejects_late_writes() {
    let (transport, mut peer) = fake_transport();
    let (mut writer, _reader) = transport.split();
    let (commands, mut receiver) = mpsc::channel(1);
    let (result, response) = oneshot::channel();
    let frame = SocketFrame::Text("last frame".into());
    commands
      .try_send(Command {
        frame: frame.clone(),
        result,
      })
      .unwrap();
    drop(commands);
    assert_eq!(
      driver::write_commands(&mut writer, &mut receiver).await,
      ConnectionError::Write("connection command channel closed".into())
    );
    assert_eq!(response.await.unwrap(), Ok(()));
    assert_eq!(peer.outgoing.recv().await, Some(frame.clone()));

    // Model the receiver disappearing between lookup and queue admission.
    let (socket, _driver) = managed_socket("ws://localhost", config()).unwrap();
    let (commands, receiver) = mpsc::channel(1);
    let gate = socket.shared.lock_session().gate.clone();
    gate.set(Some(Ok(commands)));
    drop(receiver);
    let lease = socket.lease();
    lease.wait_open().await.unwrap();
    assert_eq!(
      socket.try_send(frame.clone()),
      Err(LeaseSendError::DriverStopped)
    );
    assert_eq!(lease.send(frame).await, Err(LeaseSendError::DriverStopped));
  }

  #[tokio::test(start_paused = true)]
  async fn write_failure_reports_the_same_cause_to_lease_and_subscriber() {
    let (transport, peer) = fake_transport();
    let (socket, driver) = managed_socket_with_connector(
      "ws://example.test",
      config(),
      FakeConnector::new(vec![Ok(transport)]),
    )
    .unwrap();
    let task = tokio::spawn(driver);
    let mut events = socket.subscribe();
    events.wait_open().await.unwrap();
    assert_eq!(events.next().await, Some(Ok(ConnectionEvent::Opened)));
    drop(peer.outgoing);
    let error = ConnectionError::Write("fake peer dropped".into());
    let frame = SocketFrame::Text("send".into());
    assert_eq!(
      events.send(frame.clone()).await,
      Err(LeaseSendError::Write(error.clone()))
    );
    assert_eq!(
      events.next().await,
      Some(Ok(ConnectionEvent::Disconnected {
        cause: Arc::new(error.clone()),
        will_retry: false
      }))
    );
    assert_eq!(events.next().await, None);
    assert_eq!(events.send(frame).await, Err(LeaseSendError::Write(error)));
    socket.shutdown();
    task.await.unwrap().unwrap();
  }

  #[tokio::test(start_paused = true)]
  async fn handshake_timeout_is_terminal_and_a_stable_retry_resets_failure_history() {
    let pending = Arc::new(PendingConnector {
      attempts: AtomicUsize::new(0),
    });
    let (socket, driver) =
      managed_socket_with_connector("ws://example.test", config(), pending.clone()).unwrap();
    let task = tokio::spawn(driver);
    let lease = socket.lease();
    assert_eq!(
      lease.wait_open().await,
      Err(LeaseSendError::Write(ConnectionError::ConnectTimeout))
    );
    assert_eq!(pending.attempts.load(Ordering::SeqCst), 1);
    socket.shutdown();
    task.await.unwrap().unwrap();

    let (transport, peer) = fake_transport();
    let connector = FakeConnector::new(vec![Err(ConnectionError::ConnectTimeout), Ok(transport)]);
    let (socket, driver) =
      managed_socket_with_connector("ws://example.test", config(), connector).unwrap();
    let task = tokio::spawn(driver);
    assert_eq!(
      socket.lease().wait_open().await,
      Err(LeaseSendError::Write(ConnectionError::ConnectTimeout))
    );
    let lease = socket.lease();
    lease.wait_open().await.unwrap();
    tokio::time::advance(config().stable_interval).await;
    yield_driver().await;
    let error = ConnectionError::Read("new problem".into());
    peer.incoming.send(Err(error.clone())).unwrap();
    wait_for_state(&socket, |state| *state == ConnectionState::Dormant).await;
    assert_eq!(
      socket.backoff_state().next().await,
      Some(BackoffState::CoolingDown {
        failed_attempts: 1,
        retry_at: Instant::now() + config().backoff.initial_delay,
        cause: Arc::new(error),
      })
    );
    socket.shutdown();
    task.await.unwrap().unwrap();
  }

  #[tokio::test(start_paused = true)]
  async fn a_blocked_flush_does_not_prevent_reads_or_bounded_shutdown() {
    use tokio_tungstenite::{
      WebSocketStream,
      tungstenite::{Message, protocol::Role},
    };
    let (client, server) = tokio::io::duplex(16);
    let client = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
    let mut server = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
    let transport = crate::transport::websocket::adapt_stream(client);
    let (socket, driver) = managed_socket_with_connector(
      "ws://example.test",
      config(),
      FakeConnector::new(vec![Ok(transport)]),
    )
    .unwrap();
    let task = tokio::spawn(driver);
    let mut events = socket.subscribe();
    let lease = socket.lease();
    lease.wait_open().await.unwrap();
    assert_eq!(events.next().await, Some(Ok(ConnectionEvent::Opened)));
    let send = lease.send(SocketFrame::Binary(vec![4; 1024]));
    tokio::pin!(send);
    assert!(send.as_mut().now_or_never().is_none());
    yield_driver().await;
    server.send(Message::Text("hello".into())).await.unwrap();
    assert_eq!(
      timeout(Duration::from_secs(1), events.next())
        .await
        .unwrap(),
      Some(Ok(ConnectionEvent::Frame {
        frame: Arc::new(SocketFrame::Text("hello".into())),
      }))
    );
    let queued = lease.send(SocketFrame::Text("queued".into()));
    tokio::pin!(queued);
    assert!(queued.as_mut().now_or_never().is_none());
    socket.shutdown();
    timeout(
      config().websocket.close_timeout + Duration::from_secs(1),
      task,
    )
    .await
    .unwrap()
    .unwrap()
    .unwrap();
    assert_eq!(send.await, Err(LeaseSendError::DriverStopped));
    assert_eq!(queued.await, Err(LeaseSendError::DriverStopped));
    assert_eq!(socket.current_state(), ConnectionState::Stopped);
  }

  #[tokio::test]
  async fn dropped_drivers_resolve_pending_and_future_leases() {
    let (socket, driver) = managed_socket("ws://localhost", config()).unwrap();
    let lease = socket.lease();
    drop(driver);
    assert_eq!(lease.wait_open().await, Err(LeaseSendError::DriverStopped));
    assert_eq!(
      socket.lease().wait_open().await,
      Err(LeaseSendError::DriverStopped)
    );
    assert_eq!(socket.current_state(), ConnectionState::Stopped);
  }

  #[tokio::test(start_paused = true)]
  async fn a_liveness_reset_discards_queued_writes_and_requires_fresh_demand() {
    let (first, mut old_peer) = fake_transport();
    let (second, mut new_peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(first), Ok(second)]);
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
    let driver = tokio::spawn(driver);
    socket.reconnect();
    let mut passive = socket.observe();
    let mut old = socket.subscribe();
    old.wait_open().await.unwrap();
    assert_eq!(old.next().await, Some(Ok(ConnectionEvent::Opened)));
    assert_eq!(passive.next().await, Some(Ok(ConnectionEvent::Opened)));
    let cause = ConnectionError::Read("reconnect requested".into());
    let stale = SocketFrame::Text("before reset".into());
    {
      let queued = old.send(stale.clone());
      tokio::pin!(queued);
      assert!(queued.as_mut().now_or_never().is_none());
      socket.reconnect();
      socket.reconnect();
      assert_eq!(socket.current_state(), ConnectionState::Dormant);
      assert_eq!(queued.await, Err(LeaseSendError::Write(cause.clone())));
    }
    let ended = ConnectionEvent::Disconnected {
      cause: Arc::new(cause.clone()),
      will_retry: false,
    };
    assert_eq!(passive.next().await, Some(Ok(ended.clone())));
    assert_eq!(old.next().await, Some(Ok(ended)));
    assert_eq!(old.next().await, None);
    assert_eq!(old.send(stale).await, Err(LeaseSendError::Write(cause)));
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
    assert!(old_peer.closed.load(Ordering::SeqCst));
    assert!(old_peer.outgoing.try_recv().is_err());
    let fresh = socket.lease();
    fresh.wait_open().await.unwrap();
    assert_eq!(passive.next().await, Some(Ok(ConnectionEvent::Opened)));
    let fresh_frame = SocketFrame::Text("fresh".into());
    fresh.send(fresh_frame.clone()).await.unwrap();
    assert_eq!(new_peer.outgoing.recv().await, Some(fresh_frame));
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 2);
    socket.shutdown();
    driver.await.unwrap().unwrap();
  }

  #[tokio::test(start_paused = true)]
  async fn an_immediate_resubscription_never_inherits_a_ready_reply_or_error() {
    for late in [
      Ok(SocketFrame::Text("old reply".into())),
      Err(ConnectionError::Read("old error".into())),
    ] {
      let (first, old_peer) = fake_transport();
      let (second, new_peer) = fake_transport();
      let connector = FakeConnector::new(vec![Ok(first), Ok(second)]);
      let (socket, driver) =
        managed_socket_with_connector("ws://example.test", config(), connector).unwrap();
      let task = tokio::spawn(driver);
      let mut passive = socket.observe();
      let mut old = socket.subscribe();
      assert_eq!(old.next().await, Some(Ok(ConnectionEvent::Opened)));
      assert_eq!(passive.next().await, Some(Ok(ConnectionEvent::Opened)));
      // The old pipe and the reconnect notification both become ready
      // before the driver can run again on this single-threaded executor.
      old_peer.incoming.send(late).unwrap();
      socket.reconnect();
      let mut fresh = socket.subscribe();
      let reply = SocketFrame::Text("new reply".into());
      new_peer.incoming.send(Ok(reply.clone())).unwrap();
      let terminal = ConnectionEvent::Disconnected {
        cause: Arc::new(ConnectionError::Read("reconnect requested".into())),
        will_retry: false,
      };
      assert_eq!(old.next().await, Some(Ok(terminal.clone())));
      assert_eq!(passive.next().await, Some(Ok(terminal)));
      assert_eq!(old.next().await, None);
      for expected in [
        ConnectionEvent::Opened,
        ConnectionEvent::Frame {
          frame: Arc::new(reply),
        },
      ] {
        assert_eq!(fresh.next().await, Some(Ok(expected.clone())));
        assert_eq!(passive.next().await, Some(Ok(expected)));
      }
      assert_eq!(
        socket.backoff_state().next().await,
        Some(BackoffState::Ready)
      );
      socket.shutdown();
      task.await.unwrap().unwrap();
    }
  }

  #[tokio::test(start_paused = true)]
  async fn dying_session_command_cannot_cross_into_replacement() {
    let (first, first_peer) = fake_transport();
    let (second, mut second_peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(first), Ok(second)]);
    let mut config = ConnectionConfig::default();
    config.backoff.initial_delay = Duration::ZERO;
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config, connector).unwrap();
    let driver = tokio::spawn(driver);
    let old = socket.lease();
    old.wait_open().await.unwrap();

    first_peer
      .incoming
      .send(Err(ConnectionError::Read("terminal".into())))
      .unwrap();
    wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
    let fresh = socket.lease();
    fresh.wait_open().await.unwrap();

    assert!(matches!(
      old.send(SocketFrame::Text("stale".into())).await,
      Err(LeaseSendError::Write(ConnectionError::Read(error))) if error == "terminal"
    ));
    assert!(second_peer.outgoing.try_recv().is_err());
    fresh.send(SocketFrame::Text("fresh".into())).await.unwrap();
    assert_eq!(
      second_peer.outgoing.recv().await,
      Some(SocketFrame::Text("fresh".into()))
    );

    socket.shutdown();
    driver.await.unwrap().unwrap();
  }

  #[tokio::test]
  async fn managed_peer_drop_without_close_is_abnormal() {
    use tokio_tungstenite::tungstenite::{Error, error::ProtocolError, protocol::Role};

    let (client_io, server_io) = tokio::io::duplex(1024);
    let client =
      tokio_tungstenite::WebSocketStream::from_raw_socket(client_io, Role::Client, None).await;
    let server =
      tokio_tungstenite::WebSocketStream::from_raw_socket(server_io, Role::Server, None).await;
    let connector = FakeConnector::new(vec![Ok(crate::transport::websocket::adapt_stream(client))]);
    let mut config = ConnectionConfig::default();
    config.backoff.initial_delay = Duration::from_millis(1);
    let (socket, driver) =
      managed_socket_with_connector("ws://example.test", config, connector).unwrap();
    let driver = tokio::spawn(driver);
    let mut events = socket.subscribe();
    events.wait_open().await.unwrap();
    drop(server);

    assert_eq!(events.next().await, Some(Ok(ConnectionEvent::Opened)));
    let reset = Error::Protocol(ProtocolError::ResetWithoutClosingHandshake);
    let cause = Arc::new(ConnectionError::Read(reset.to_string()));
    assert_eq!(
      events.next().await,
      Some(Ok(ConnectionEvent::Disconnected {
        cause: cause.clone(),
        will_retry: false,
      }))
    );
    assert!(
      matches!(socket.backoff_state().next().await, Some(BackoffState::CoolingDown { failed_attempts: 1, cause: observed, .. }) if observed == cause)
    );

    socket.shutdown();
    driver.await.unwrap().unwrap();
  }

  #[test]
  fn websocket_validation_preserves_causal_error() {
    type InvalidCase = (fn(&mut WebSocketConfig), WebSocketError);
    let cases: [InvalidCase; 5] = [
      (
        |config: &mut WebSocketConfig| config.max_message_size = 0,
        WebSocketError::ZeroMaxMessageSize,
      ),
      (
        |config: &mut WebSocketConfig| config.max_frame_size = 0,
        WebSocketError::ZeroMaxFrameSize,
      ),
      (
        |config: &mut WebSocketConfig| config.write_buffer_size = 0,
        WebSocketError::ZeroWriteBufferSize,
      ),
      (
        |config: &mut WebSocketConfig| config.max_write_buffer_size = 1,
        WebSocketError::MaxWriteBufferBelowWriteBuffer,
      ),
      (
        |config: &mut WebSocketConfig| config.close_timeout = Duration::ZERO,
        WebSocketError::ZeroCloseTimeout,
      ),
    ];

    for (invalidate, expected) in cases {
      let mut config = ConnectionConfig::default();
      invalidate(&mut config.websocket);
      assert_eq!(
        config.validate(),
        Err(ConnectionConfigError::InvalidWebSocketConfig(
          expected.clone()
        ))
      );
      let connector = FakeConnector::new(Vec::new());
      assert!(matches!(
        managed_socket_with_connector("wss://example.test", config, connector.clone()),
        Err(ManagedSocketSetupError::InvalidConfig(
          ConnectionConfigError::InvalidWebSocketConfig(actual)
        )) if actual == expected
      ));
      assert_eq!(connector.attempts.load(Ordering::SeqCst), 0);
    }
  }

  #[tokio::test(start_paused = true)]
  async fn cooldown_wait_is_cancelled_when_all_demand_drops() {
    let gate = ConstructionBackoff::new(BackoffConfig::default(), Duration::from_secs(60));
    gate.record_failure(ConnectionFailure::Setup);
    let calls = Arc::new(AtomicUsize::new(0));
    let wait = || {
      let gate = gate.clone();
      let calls = calls.clone();
      tokio::spawn(async move {
        gate.wait().await;
        calls.fetch_add(1, Ordering::SeqCst);
      })
    };
    let waiter = wait();
    tokio::task::yield_now().await;
    waiter.abort();
    assert!(waiter.await.unwrap_err().is_cancelled());
    tokio::time::advance(Duration::from_secs(10)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(gate.failed_attempts(), 1);
    wait().await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
  }

  #[tokio::test(start_paused = true)]
  async fn stable_session_resets_bounded_backoff() {
    let gate = ConstructionBackoff::new(
      BackoffConfig {
        initial_delay: Duration::from_secs(1),
        multiplier: 2.0,
        max_delay: Duration::from_secs(3),
      },
      Duration::from_secs(60),
    );
    gate.record_failure(ConnectionFailure::Transport);
    gate.record_failure(ConnectionFailure::AbnormalClose);
    assert_eq!(gate.remaining_cooldown(), Duration::from_secs(2));
    gate.record_open();
    tokio::time::advance(Duration::from_secs(59)).await;
    gate.refresh_stability();
    assert_eq!(gate.failed_attempts(), 2);
    tokio::time::advance(Duration::from_secs(1)).await;
    gate.refresh_stability();
    assert_eq!(gate.failed_attempts(), 0);
  }

  #[tokio::test(start_paused = true)]
  async fn state_observation_is_passive_during_idle_and_cooldown() {
    let connector = Arc::new(PendingConnector {
      attempts: AtomicUsize::new(0),
    });
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
    let task = tokio::spawn(driver);
    let mut first = socket.state();
    let mut second = socket.state();
    assert_eq!(first.next().await, Some(ConnectionState::Dormant));
    assert_eq!(second.next().await, Some(ConnectionState::Dormant));
    tokio::time::advance(Duration::from_secs(30)).await;
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 0);
    socket.shutdown();
    task.await.unwrap().unwrap();
  }

  #[tokio::test]
  async fn pending_handshake_shutdown_releases_resources_without_late_effects() {
    let connector = Arc::new(PendingConnector {
      attempts: AtomicUsize::new(0),
    });
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
    let task = tokio::spawn(driver);
    let lease = socket.lease();
    wait_for_state(&socket, |state| {
      matches!(state, ConnectionState::Connecting { .. })
    })
    .await;
    let mut backoff = socket.backoff_state();
    assert_eq!(backoff.next().await, Some(BackoffState::Ready));
    socket.shutdown();
    task.await.unwrap().unwrap();
    drop(lease);
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
    assert_eq!(socket.current_state(), ConnectionState::Stopped);
  }

  #[test]
  fn impossible_channel_sizes_and_deadlines_are_rejected_before_construction() {
    let mut invalid = config();
    invalid.command_capacity = usize::MAX;
    assert_eq!(
      invalid.validate(),
      Err(ConnectionConfigError::CapacityTooLarge)
    );
    let mut invalid = config();
    invalid.event_capacity = usize::MAX;
    assert_eq!(
      invalid.validate(),
      Err(ConnectionConfigError::CapacityTooLarge)
    );
    invalid.event_capacity = tokio::sync::Semaphore::MAX_PERMITS;
    assert_eq!(
      invalid.validate(),
      Err(ConnectionConfigError::CapacityTooLarge)
    );
    let mut invalid = config();
    invalid.idle_timeout = Duration::MAX;
    assert_eq!(
      invalid.validate(),
      Err(ConnectionConfigError::DeadlineOutOfRange)
    );
    let mut invalid = config();
    invalid.backoff.max_delay = Duration::MAX;
    assert_eq!(
      invalid.validate(),
      Err(ConnectionConfigError::DeadlineOutOfRange)
    );
  }

  #[tokio::test(start_paused = true)]
  async fn backoff_saturates_for_overflowing_attempts_and_extreme_durations() {
    let mut retry = BackoffConfig::default();
    assert_eq!(retry.delay(u32::MAX), retry.max_delay);
    retry.initial_delay = Duration::ZERO;
    assert_eq!(retry.delay(u32::MAX), Duration::ZERO);
    retry.initial_delay = Duration::MAX;
    retry.max_delay = Duration::MAX;
    let backoff = ConstructionBackoff::new(retry, Duration::ZERO);
    backoff.record_failure(ConnectionFailure::Transport);
    assert_eq!(backoff.remaining_cooldown(), Duration::MAX);
    assert!(backoff.wait().now_or_never().is_none());
    tokio::time::advance(Duration::from_secs(3)).await;
    assert_eq!(
      backoff.remaining_cooldown(),
      Duration::MAX - Duration::from_secs(3)
    );
  }

  #[test]
  fn connection_config_rejects_each_invalid_field() {
    let mut invalid = config();
    invalid.command_capacity = 0;
    assert_eq!(
      invalid.validate(),
      Err(ConnectionConfigError::ZeroCommandCapacity)
    );

    let mut invalid = config();
    invalid.event_capacity = 0;
    assert_eq!(
      invalid.validate(),
      Err(ConnectionConfigError::ZeroEventCapacity)
    );

    let mut invalid = config();
    invalid.connect_timeout = Duration::ZERO;
    assert_eq!(
      invalid.validate(),
      Err(ConnectionConfigError::ZeroConnectTimeout)
    );

    for multiplier in [0.0, 0.5, f64::NAN, f64::INFINITY] {
      let mut invalid = config();
      invalid.backoff.multiplier = multiplier;
      assert_eq!(
        invalid.validate(),
        Err(ConnectionConfigError::InvalidBackoffMultiplier)
      );
    }

    let mut invalid = config();
    invalid.backoff.max_delay = invalid.backoff.initial_delay - Duration::from_millis(1);
    assert_eq!(
      invalid.validate(),
      Err(ConnectionConfigError::MaxBackoffBelowInitial)
    );
  }

  #[test]
  fn public_constructor_inventory_is_fallible() {
    assert!(crate::streams::Multicast::<u8>::try_new(0).is_err());
    assert!(crate::streams::Replay::<u8>::try_new(0, 1).is_err());
    assert!(
      ConnectionConfig::try_new(
        Duration::ZERO,
        Duration::from_secs(1),
        1,
        1,
        BackoffConfig::default(),
      )
      .is_ok()
    );
    assert!(managed_socket("not a websocket url", config()).is_err());
    assert!(
      managed_socket_with_connector(
        "not a websocket url",
        config(),
        FakeConnector::new(Vec::new()),
      )
      .is_err()
    );
  }

  async fn yield_driver() {
    for _ in 0..4 {
      tokio::task::yield_now().await;
    }
  }

  #[tokio::test(start_paused = true)]
  async fn a_lease_waits_for_the_explicit_driver_before_opening_a_transport() {
    let (transport, _peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(transport)]);
    let (socket, driver) =
      managed_socket_with_connector("ws://example.test", config(), connector.clone()).unwrap();
    let lease = socket.lease();
    yield_driver().await;
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 0);
    let task = tokio::spawn(driver);
    lease.wait_open().await.unwrap();
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
    socket.shutdown();
    task.await.unwrap().unwrap();
  }

  #[tokio::test(start_paused = true)]
  async fn failed_handshakes_complete_all_waiters_without_a_replacement_lease() {
    let connector = FakeConnector::new(Vec::new());
    let (socket, driver) =
      managed_socket_with_connector("ws://example.test", config(), connector.clone()).unwrap();
    let first = socket.lease();
    let second = socket.lease();
    let task = tokio::spawn(driver);
    let expected = LeaseSendError::Write(ConnectionError::Connect("no scripted transport".into()));
    for lease in [first, second] {
      assert_eq!(
        timeout(Duration::from_secs(3), lease.wait_open())
          .await
          .unwrap(),
        Err(expected.clone())
      );
    }
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
    socket.shutdown();
    task.await.unwrap().unwrap();
  }

  #[tokio::test(start_paused = true)]
  async fn exported_managed_shared_factory_owns_finite_session() {
    let (transport, _peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(transport)]);
    let (socket, driver) = managed_socket_with_connector(
      "wss://example.test",
      ConnectionConfig::default(),
      connector.clone(),
    )
    .unwrap();
    let task = tokio::spawn(driver);

    yield_driver().await;
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 0);
    let demand = socket.lease();
    demand.wait_open().await.unwrap();
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
    drop(demand);
    let until = Instant::now() + Duration::from_secs(60);
    assert_eq!(
      socket.current_state(),
      ConnectionState::KeepingAlive { until }
    );
    tokio::time::advance(Duration::from_secs(59)).await;
    assert!(socket.current_state().is_open());
    tokio::time::advance(Duration::from_secs(1)).await;
    yield_driver().await;
    assert_eq!(socket.current_state(), ConnectionState::Dormant);

    socket.shutdown();
    task.await.unwrap().unwrap();

    let rejected = FakeConnector::new(Vec::new());
    assert!(
      managed_socket_with_connector("https://example.test", config(), rejected.clone()).is_err()
    );
    assert_eq!(rejected.attempts.load(Ordering::SeqCst), 0);
  }

  #[tokio::test]
  async fn wait_open_captures_sender_from_same_live_session() {
    let (transport, mut peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(transport)]);
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector).unwrap();
    let driver = tokio::spawn(driver);
    let first = socket.lease();
    let waits = futures_util::future::join(first.wait_open(), first.wait_open()).await;
    assert_eq!(waits, (Ok(()), Ok(())));
    let frame = SocketFrame::Text("same session".into());
    first.send(frame.clone()).await.unwrap();
    assert_eq!(peer.outgoing.recv().await, Some(frame));

    let failure = ConnectionError::Read("terminal race".into());
    peer.incoming.send(Err(failure.clone())).unwrap();
    wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
    assert_eq!(first.wait_open().await, Err(LeaseSendError::Write(failure)));
    let waiting = {
      let socket = socket.clone();
      tokio::spawn(async move {
        let lease = socket.lease();
        lease.wait_open().await
      })
    };
    tokio::task::yield_now().await;
    socket.shutdown();
    assert_eq!(waiting.await.unwrap(), Err(LeaseSendError::DriverStopped));
    driver.await.unwrap().unwrap();
  }

  #[tokio::test(start_paused = true)]
  async fn finite_session_schedule_backstop_never_reaches_replacement() {
    enum Schedule {
      TerminalBeforeSend,
      SendBeforeTerminal,
      ShutdownDuringSend,
      DemandDropDuringConnect,
      RenewedDemandAfterTerminal,
    }

    for schedule in [
      Schedule::TerminalBeforeSend,
      Schedule::SendBeforeTerminal,
      Schedule::ShutdownDuringSend,
      Schedule::DemandDropDuringConnect,
      Schedule::RenewedDemandAfterTerminal,
    ] {
      if matches!(schedule, Schedule::DemandDropDuringConnect) {
        let connector = Arc::new(PendingConnector {
          attempts: AtomicUsize::new(0),
        });
        let (socket, driver) =
          managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
        let driver = tokio::spawn(driver);
        let demand = socket.lease();
        wait_for_state(&socket, |state| {
          matches!(state, ConnectionState::Connecting { .. })
        })
        .await;
        drop(demand);
        wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
        assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
        socket.shutdown();
        driver.await.unwrap().unwrap();
        continue;
      }

      let (first, first_peer) = fake_transport();
      let (second, mut second_peer) = fake_transport();
      let connector = FakeConnector::new(vec![Ok(first), Ok(second)]);
      let mut cfg = config();
      cfg.backoff.initial_delay = Duration::ZERO;
      let (socket, driver) =
        managed_socket_with_connector("wss://example.test", cfg, connector.clone()).unwrap();
      let driver = tokio::spawn(driver);
      let old = socket.lease();
      old.wait_open().await.unwrap();

      if matches!(
        schedule,
        Schedule::SendBeforeTerminal | Schedule::ShutdownDuringSend
      ) {
        old
          .send(SocketFrame::Text("old-before-terminal".into()))
          .await
          .unwrap();
      }
      if matches!(schedule, Schedule::ShutdownDuringSend) {
        socket.shutdown();
        driver.await.unwrap().unwrap();
        assert_eq!(
          old
            .send(SocketFrame::Text("old-after-shutdown".into()))
            .await,
          Err(LeaseSendError::DriverStopped)
        );
        assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
        continue;
      }

      first_peer
        .incoming
        .send(Err(ConnectionError::Read("old terminal".into())))
        .unwrap();
      wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
      let fresh = socket.lease();
      fresh.wait_open().await.unwrap();
      assert!(matches!(
        old.send(SocketFrame::Text("stale".into())).await,
        Err(LeaseSendError::Write(ConnectionError::Read(reason))) if reason == "old terminal"
      ));
      assert!(second_peer.outgoing.try_recv().is_err());
      fresh.send(SocketFrame::Text("fresh".into())).await.unwrap();
      assert_eq!(
        second_peer.outgoing.recv().await,
        Some(SocketFrame::Text("fresh".into()))
      );
      assert_eq!(connector.attempts.load(Ordering::SeqCst), 2);
      drop((old, fresh));
      socket.shutdown();
      driver.await.unwrap().unwrap();
    }
  }

  #[tokio::test(start_paused = true)]
  async fn terminal_session_requires_retry_resubscription() {
    let (first, first_peer) = fake_transport();
    let (second, _second_peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(first), Ok(second)]);
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
    let task = tokio::spawn(driver);
    let demand = socket.lease();
    demand.wait_open().await.unwrap();
    first_peer
      .incoming
      .send(Err(ConnectionError::Read("reset".into())))
      .unwrap();
    wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
    tokio::time::advance(Duration::from_secs(20)).await;
    yield_driver().await;
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);

    let retry = socket.lease();
    tokio::time::advance(Duration::from_secs(1)).await;
    retry.wait_open().await.unwrap();
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 2);
    drop((retry, demand));
    socket.shutdown();
    task.await.unwrap().unwrap();
  }

  #[tokio::test(start_paused = true)]
  async fn cancelled_cooldown_never_constructs() {
    let connector = FakeConnector::new(vec![
      Err(ConnectionError::Connect("offline".into())),
      Err(ConnectionError::Connect("must not run".into())),
    ]);
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
    let task = tokio::spawn(driver);
    let initial = socket.lease();
    assert_eq!(
      initial.wait_open().await,
      Err(LeaseSendError::Write(ConnectionError::Connect(
        "offline".into()
      )))
    );
    let retry = socket.lease();
    assert!(socket.shared.has_demand());
    yield_driver().await;
    drop(retry);
    assert!(!socket.shared.has_demand());
    tokio::time::advance(Duration::from_secs(20)).await;
    yield_driver().await;
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
    drop(initial);
    socket.shutdown();
    task.await.unwrap().unwrap();
  }

  async fn wait_for_state(
    socket: &ManagedSocket,
    predicate: impl Fn(&ConnectionState) -> bool,
  ) -> ConnectionState {
    socket.shared.state.wait_for(predicate).await
  }

  #[tokio::test]
  async fn typed_outcome_categories_are_distinct() {
    #[derive(Debug)]
    enum ScopedOutcome {
      Lifecycle(ConnectionState),
      Protocol(crate::relay::protocol::Nip01DecodeError),
      Timeout(ConnectionError),
      Cancellation(ConnectionEvent),
      Lag(StreamError),
      Saturation(LeaseSendError),
    }

    let outcomes = [
      ScopedOutcome::Lifecycle(ConnectionState::Dormant),
      ScopedOutcome::Protocol(
        crate::relay::protocol::decode_relay_message("not-json").unwrap_err(),
      ),
      ScopedOutcome::Timeout(ConnectionError::ConnectTimeout),
      ScopedOutcome::Cancellation(ConnectionEvent::Cancelled),
      ScopedOutcome::Lag(StreamError::Lagged { missed: 1 }),
      ScopedOutcome::Saturation(LeaseSendError::Saturated),
    ];
    let discriminants: std::collections::HashSet<_> =
      outcomes.iter().map(std::mem::discriminant).collect();
    assert_eq!(discriminants.len(), outcomes.len());
    for outcome in outcomes {
      match outcome {
        ScopedOutcome::Lifecycle(value) => assert_eq!(value, ConnectionState::Dormant),
        ScopedOutcome::Protocol(error) => assert_eq!(error.raw, "not-json"),
        ScopedOutcome::Timeout(error) => assert_eq!(error, ConnectionError::ConnectTimeout),
        ScopedOutcome::Cancellation(value) => assert_eq!(value, ConnectionEvent::Cancelled),
        ScopedOutcome::Lag(value) => assert_eq!(value, StreamError::Lagged { missed: 1 }),
        ScopedOutcome::Saturation(value) => assert_eq!(value, LeaseSendError::Saturated),
      }
    }

    let connector = Arc::new(PendingConnector {
      attempts: AtomicUsize::new(0),
    });
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector).unwrap();
    let mut events = socket.subscribe();
    let task = tokio::spawn(driver);
    wait_for_state(&socket, |state| {
      matches!(state, ConnectionState::Connecting { .. })
    })
    .await;
    socket.shutdown();
    assert_eq!(events.next().await, Some(Ok(ConnectionEvent::Cancelled)));
    assert!(
      tokio::time::timeout(Duration::from_millis(10), events.next())
        .await
        .is_err(),
      "cancellation is emitted exactly once"
    );
    task.await.unwrap().unwrap();
  }

  #[tokio::test]
  async fn remains_dormant_until_demand_exists() {
    let (transport, _peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(transport)]);
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
    let task = tokio::spawn(driver);

    yield_driver().await;
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 0);
    assert_eq!(socket.current_state(), ConnectionState::Dormant);

    let _lease = socket.lease();
    wait_for_state(&socket, ConnectionState::is_open).await;
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);

    socket.shutdown();
    task.await.unwrap().unwrap();
  }

  #[tokio::test]
  async fn subscribers_share_transport_and_send_receive_in_parallel() {
    let (transport, mut peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(transport)]);
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
    let task = tokio::spawn(driver);
    let mut first = socket.subscribe();
    let mut second = socket.subscribe();
    first.wait_open().await.unwrap();

    first
      .send(SocketFrame::Text("outbound".into()))
      .await
      .unwrap();
    assert_eq!(
      peer.outgoing.recv().await,
      Some(SocketFrame::Text("outbound".into()))
    );

    peer
      .incoming
      .send(Ok(SocketFrame::Text("inbound".into())))
      .unwrap();
    let matches_frame = |event: &ConnectionEvent| matches!(event, ConnectionEvent::Frame { frame, .. } if **frame == SocketFrame::Text("inbound".into()));
    while !matches_frame(&first.next().await.unwrap().unwrap()) {}
    while !matches_frame(&second.next().await.unwrap().unwrap()) {}
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);

    socket.shutdown();
    task.await.unwrap().unwrap();
  }

  #[tokio::test]
  async fn reports_lag_only_to_the_slow_subscriber() {
    let (transport, peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(transport)]);
    let mut cfg = config();
    cfg.event_capacity = 2;
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", cfg, connector).unwrap();
    let task = tokio::spawn(driver);
    let mut slow = socket.subscribe();
    slow.wait_open().await.unwrap();

    for number in 0..6 {
      peer
        .incoming
        .send(Ok(SocketFrame::Text(number.to_string())))
        .unwrap();
    }
    yield_driver().await;
    assert!(matches!(
      slow.next().await,
      Some(Err(StreamError::Lagged { missed })) if missed >= 4
    ));

    socket.shutdown();
    task.await.unwrap().unwrap();
  }

  #[tokio::test(start_paused = true)]
  async fn last_demand_starts_keepalive_and_new_demand_cancels_it() {
    let (transport, _peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(transport)]);
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector).unwrap();
    let task = tokio::spawn(driver);
    let lease = socket.lease();
    lease.wait_open().await.unwrap();
    drop(lease);
    let until = Instant::now() + Duration::from_secs(5);
    assert_eq!(
      socket.current_state(),
      ConnectionState::KeepingAlive { until }
    );

    tokio::time::advance(Duration::from_secs(4)).await;
    let replacement = socket.lease();
    replacement.wait_open().await.unwrap();
    assert_eq!(socket.current_state(), ConnectionState::Open);
    assert!(!socket.shared.retire_if_idle());

    drop(replacement);
    let until = Instant::now() + Duration::from_secs(5);
    assert_eq!(
      socket.current_state(),
      ConnectionState::KeepingAlive { until }
    );
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(!socket.shared.retire_if_idle());
    tokio::time::advance(Duration::from_secs(4)).await;
    yield_driver().await;
    assert_eq!(socket.current_state(), ConnectionState::Dormant);

    socket.shutdown();
    task.await.unwrap().unwrap();
  }

  #[tokio::test(start_paused = true)]
  async fn dropping_demand_cancels_backoff() {
    let connector = FakeConnector::new(vec![Err(ConnectionError::Connect("offline".into()))]);
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
    let task = tokio::spawn(driver);
    let lease = socket.lease();
    while connector.attempts.load(Ordering::SeqCst) == 0 {
      tokio::task::yield_now().await;
    }
    wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
    drop(lease);
    wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
    tokio::time::advance(Duration::from_secs(20)).await;
    yield_driver().await;
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);

    socket.shutdown();
    task.await.unwrap().unwrap();
  }

  #[tokio::test]
  async fn dropping_demand_cancels_an_in_progress_connect() {
    let connector = Arc::new(PendingConnector {
      attempts: AtomicUsize::new(0),
    });
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
    let task = tokio::spawn(driver);
    let lease = socket.lease();
    wait_for_state(&socket, |state| {
      matches!(state, ConnectionState::Connecting { .. })
    })
    .await;
    let attempts_before_drop = connector.attempts.load(Ordering::SeqCst);
    drop(lease);
    wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
    yield_driver().await;
    assert_eq!(
      connector.attempts.load(Ordering::SeqCst),
      attempts_before_drop
    );

    socket.shutdown();
    task.await.unwrap().unwrap();
  }

  #[tokio::test]
  async fn shutdown_closes_transport_and_stops_driver() {
    let (transport, peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(transport)]);
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector).unwrap();
    let task = tokio::spawn(driver);
    let lease = socket.lease();
    lease.wait_open().await.unwrap();

    socket.shutdown();
    task.await.unwrap().unwrap();
    assert!(peer.closed.load(Ordering::Acquire));
    assert_eq!(socket.current_state(), ConnectionState::Stopped);
    assert_eq!(lease.wait_open().await, Err(LeaseSendError::DriverStopped));
  }

  #[tokio::test]
  async fn dropping_all_handles_and_demand_stops_driver() {
    let (transport, peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(transport)]);
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector).unwrap();
    let task = tokio::spawn(driver);
    let lease = socket.lease();
    lease.wait_open().await.unwrap();

    drop(lease);
    drop(socket);
    task.await.unwrap().unwrap();
    assert!(peer.closed.load(Ordering::Acquire));
  }

  #[tokio::test]
  async fn clean_remote_close_requires_fresh_demand() {
    let (first_transport, first_peer) = fake_transport();
    let (second_transport, _second_peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(first_transport), Ok(second_transport)]);
    let mut cfg = config();
    cfg.backoff.initial_delay = Duration::ZERO;
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", cfg, connector.clone()).unwrap();
    let task = tokio::spawn(driver);
    let mut passive = socket.observe();
    let mut active = socket.subscribe();
    active.wait_open().await.unwrap();
    assert_eq!(active.next().await, Some(Ok(ConnectionEvent::Opened)));
    assert_eq!(passive.next().await, Some(Ok(ConnectionEvent::Opened)));
    drop(first_peer.incoming);
    assert_eq!(active.next().await, None);
    assert_eq!(passive.next().await, Some(Ok(normal_disconnect())));
    wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
    yield_driver().await;
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
    let retry = socket.lease();
    wait_for_state(&socket, |state| matches!(state, ConnectionState::Open)).await;
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 2);

    drop(retry);
    socket.shutdown();
    task.await.unwrap().unwrap();
  }

  fn normal_disconnect() -> ConnectionEvent {
    ConnectionEvent::Disconnected {
      cause: Arc::new(ConnectionError::RemoteClose {
        code: 1000,
        reason: String::new(),
      }),
      will_retry: false,
    }
  }
}

#[cfg(test)]
mod epoch_free_tests {
  use super::*;
  use futures_util::StreamExt;

  #[test]
  fn public_state_and_send_contract_is_identifier_free() {
    fn observe(socket: &ManagedSocket) {
      let _: BoxStream<ConnectionState> = socket.state();
      let _: BoxStream<BackoffState> = socket.backoff_state();
      let _: Result<(), LeaseSendError> = socket.try_send(SocketFrame::Text(String::new()));
    }
    let (socket, _driver) = managed_socket("ws://localhost", ConnectionConfig::default()).unwrap();
    observe(&socket);
    assert!(ConnectionState::Open.is_open());
    assert!(
      ConnectionState::KeepingAlive {
        until: Instant::now()
      }
      .is_open()
    );
  }

  #[tokio::test]
  async fn passive_observation_does_not_create_demand() {
    let (socket, _driver) =
      managed_socket("wss://example.test", ConnectionConfig::default()).unwrap();
    let mut states = socket.state();
    assert_eq!(states.next().await, Some(ConnectionState::Dormant));
    assert!(!socket.shared.has_demand());
  }
}
