//! Demand-driven, protocol-neutral connection primitives.
//!
//! [`managed_socket`] creates a cheap, cloneable [`ManagedSocket`] and an
//! explicit [`SocketDriver`]. The driver owns the full-duplex transport but
//! does not run until the caller spawns or awaits it.

use crate::streams::{
  BoxStream, DriverError, Duplex, Latest, Multicast, SendError, Sender, Source,
};
use crate::transport::websocket::{ColdWebSocket, WebSocketConfig, bounded_close};
use futures_util::future::BoxFuture;
use futures_util::{Future, Sink, SinkExt, Stream, StreamExt};
use std::collections::HashSet;
use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::time::{Instant, timeout};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async_with_config};

pub use crate::streams::StreamError;

/// Identifies one successfully opened transport instance.
pub type SessionId = u64;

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
  ZeroConnectTimeout,
  InvalidBackoffMultiplier,
  MaxBackoffBelowInitial,
}

impl fmt::Display for ConnectionConfigError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(match self {
      Self::ZeroCommandCapacity => "command capacity must be non-zero",
      Self::ZeroEventCapacity => "event capacity must be non-zero",
      Self::ZeroConnectTimeout => "connect timeout must be non-zero",
      Self::InvalidBackoffMultiplier => "backoff multiplier must be finite and at least 1.0",
      Self::MaxBackoffBelowInitial => "maximum backoff must not be below initial backoff",
    })
  }
}

impl std::error::Error for ConnectionConfigError {}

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

impl std::error::Error for ManagedSocketSetupError {}

/// Latest lifecycle state. This is delivered through a `watch` channel.
#[derive(Clone, Debug)]
pub enum ConnectionState {
  Dormant,
  Connecting {
    attempt: u32,
  },
  Open {
    session_id: SessionId,
  },
  KeepingAlive {
    session_id: SessionId,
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

/// Focused, session_id-free socket construction cooldown state.
#[derive(Clone, Debug)]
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
  /// Returns the active transport session_id for open and keep-alive states.
  pub fn session_id(&self) -> Option<SessionId> {
    match self {
      Self::Open { session_id } | Self::KeepingAlive { session_id, .. } => Some(*session_id),
      _ => None,
    }
  }

  /// Returns whether application frames may currently be sent.
  pub fn is_open(&self) -> bool {
    self.session_id().is_some()
  }
}

/// Loss-detecting event stream emitted by the driver.
#[derive(Clone, Debug)]
pub enum ConnectionEvent {
  Opened {
    session_id: SessionId,
  },
  Frame {
    session_id: SessionId,
    frame: Arc<SocketFrame>,
  },
  Disconnected {
    session_id: Option<SessionId>,
    cause: Arc<ConnectionError>,
    will_retry: bool,
  },
  /// Driver shutdown cancelled observation while the receiver was live.
  Cancelled,
}

/// Values exposed by the generic stream view of a managed connection.
#[derive(Clone, Debug)]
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
  StaleSession {
    expected: SessionId,
    actual: Option<SessionId>,
  },
  DriverStopped,
  Write(ConnectionError),
}

impl fmt::Display for LeaseSendError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::NotOpen => f.write_str("socket is not open"),
      Self::Saturated => f.write_str("connection command queue is saturated"),
      Self::StaleSession { expected, actual } => {
        write!(
          f,
          "connection session_id {expected} is stale (current: {actual:?})"
        )
      }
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
      LeaseSendError::StaleSession { .. } => Self::Stale,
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
    let exponent = failed_attempt.saturating_sub(1) as i32;
    let seconds = self.initial_delay.as_secs_f64() * self.multiplier.powi(exponent);
    Duration::from_secs_f64(seconds.min(self.max_delay.as_secs_f64()))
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
  retry_at: Option<Instant>,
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
        retry_at: None,
        opened_at: None,
      })),
    }
  }

  /// Waits until construction is allowed, rechecking authoritative state.
  pub async fn wait(&self) {
    loop {
      let deadline = self.memory.lock().unwrap().retry_at;
      match deadline {
        Some(deadline) if deadline > Instant::now() => tokio::time::sleep_until(deadline).await,
        _ => return,
      }
    }
  }

  /// Records a classified failure and advances the deterministic bounded delay.
  pub fn record_failure(&self, _failure: ConnectionFailure) {
    let mut memory = self.memory.lock().unwrap();
    memory.failed_attempts = memory.failed_attempts.saturating_add(1);
    memory.retry_at = Some(Instant::now() + self.config.delay(memory.failed_attempts));
    memory.opened_at = None;
  }

  /// Starts stability accounting without erasing prior failure history.
  pub fn record_open(&self) {
    self.memory.lock().unwrap().opened_at = Some(Instant::now());
  }

  /// Applies the stable-session reset if the same open interval survived.
  pub fn refresh_stability(&self) {
    let mut memory = self.memory.lock().unwrap();
    if memory
      .opened_at
      .is_some_and(|opened| Instant::now().duration_since(opened) >= self.stable_interval)
    {
      memory.failed_attempts = 0;
      memory.retry_at = None;
    }
  }

  /// Returns the accumulated classified failure count.
  pub fn failed_attempts(&self) -> u32 {
    self.memory.lock().unwrap().failed_attempts
  }

  /// Returns the time remaining before requested construction may proceed.
  pub fn remaining_cooldown(&self) -> Duration {
    self
      .memory
      .lock()
      .unwrap()
      .retry_at
      .map(|deadline| deadline.saturating_duration_since(Instant::now()))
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
    if self.connect_timeout.is_zero() {
      return Err(ConnectionConfigError::ZeroConnectTimeout);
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
      .map_err(|_| ConnectionConfigError::ZeroEventCapacity)?;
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
      let request = url
        .as_ref()
        .into_client_request()
        .map_err(|error| ConnectionError::Connect(error.to_string()))?;
      let (socket, _) = connect_async_with_config(request, Some(config.tungstenite()), false)
        .await
        .map_err(|error| ConnectionError::Connect(error.to_string()))?;
      Ok(Box::pin(TokioTransport { socket }) as BoxTransport)
    })
  }
}

struct TokioTransport {
  socket: WebSocketStream<MaybeTlsStream<TcpStream>>,
}

impl Stream for TokioTransport {
  type Item = Result<SocketFrame, ConnectionError>;

  fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
    loop {
      match Pin::new(&mut self.socket).poll_next(cx) {
        Poll::Ready(Some(Ok(Message::Text(text)))) => {
          return Poll::Ready(Some(Ok(SocketFrame::Text(text.to_string()))));
        }
        Poll::Ready(Some(Ok(Message::Binary(bytes)))) => {
          return Poll::Ready(Some(Ok(SocketFrame::Binary(bytes.to_vec()))));
        }
        Poll::Ready(Some(Ok(Message::Close(frame)))) => {
          return match frame {
            Some(frame) if u16::from(frame.code) == 1000 => Poll::Ready(None),
            Some(frame) => Poll::Ready(Some(Err(ConnectionError::RemoteClose {
              code: u16::from(frame.code),
              reason: frame.reason.to_string(),
            }))),
            None => Poll::Ready(Some(Err(ConnectionError::RemoteClosed(None)))),
          };
        }
        Poll::Ready(Some(Ok(Message::Ping(_)))) | Poll::Ready(Some(Ok(Message::Pong(_)))) => {
          let _ = Pin::new(&mut self.socket).poll_flush(cx);
        }
        Poll::Ready(Some(Ok(Message::Frame(_)))) => {}
        Poll::Ready(Some(Err(error))) => {
          return Poll::Ready(Some(Err(ConnectionError::Read(error.to_string()))));
        }
        Poll::Ready(None) => return Poll::Ready(None),
        Poll::Pending => return Poll::Pending,
      }
    }
  }
}

impl Sink<SocketFrame> for TokioTransport {
  type Error = ConnectionError;

  fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
    Pin::new(&mut self.socket)
      .poll_ready(cx)
      .map_err(|error| ConnectionError::Write(error.to_string()))
  }

  fn start_send(mut self: Pin<&mut Self>, item: SocketFrame) -> Result<(), Self::Error> {
    let message = match item {
      SocketFrame::Text(text) => Message::Text(text.into()),
      SocketFrame::Binary(bytes) => Message::Binary(bytes.into()),
    };
    Pin::new(&mut self.socket)
      .start_send(message)
      .map_err(|error| ConnectionError::Write(error.to_string()))
  }

  fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
    Pin::new(&mut self.socket)
      .poll_flush(cx)
      .map_err(|error| ConnectionError::Write(error.to_string()))
  }

  fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
    Pin::new(&mut self.socket)
      .poll_close(cx)
      .map_err(|error| ConnectionError::Write(error.to_string()))
  }
}

enum Command {
  Send {
    session_id: SessionId,
    frame: SocketFrame,
    result: oneshot::Sender<Result<(), LeaseSendError>>,
  },
}

struct Shared {
  commands: mpsc::Sender<Command>,
  events: Multicast<ConnectionEvent>,
  state: Latest<ConnectionState>,
  backoff: Latest<BackoffState>,
  demand: AtomicUsize,
  demand_epoch: AtomicU64,
  active_demands: Mutex<HashSet<u64>>,
  handles: AtomicUsize,
  shutdown: AtomicBool,
  changed: Notify,
}

impl Shared {
  fn has_demand(&self) -> bool {
    self.demand.load(Ordering::Acquire) > 0
  }

  fn has_demand_after(&self, id: u64) -> bool {
    self
      .active_demands
      .lock()
      .unwrap()
      .iter()
      .any(|active| *active > id)
  }

  fn should_stop(&self) -> bool {
    self.shutdown.load(Ordering::Acquire)
      || (self.handles.load(Ordering::Acquire) == 0 && !self.has_demand())
  }

  fn set_state(&self, state: ConnectionState) {
    match &state {
      ConnectionState::BackingOff {
        attempt,
        retry_at,
        error,
      } => {
        self.backoff.set(BackoffState::CoolingDown {
          failed_attempts: *attempt,
          retry_at: *retry_at,
          cause: error.clone(),
        });
      }
      ConnectionState::Dormant | ConnectionState::Open { .. } | ConnectionState::Stopped => {
        self.backoff.set(BackoffState::Ready);
      }
      _ => {}
    }
    self.state.set(state);
  }
}

/// Cloneable command and observation handle. Cloning never opens a socket.
pub struct ManagedSocket {
  shared: Arc<Shared>,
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
  /// Acquires connection demand without subscribing to incoming events.
  pub fn lease(&self) -> ConnectionLease {
    ConnectionLease::new(self.shared.clone())
  }

  /// Subscribes to connection events and holds demand until the stream drops.
  pub fn subscribe(&self) -> SocketEvents {
    SocketEvents {
      inner: self.shared.events.subscribe(),
      lease: self.lease(),
    }
  }

  /// Subscribes before sampling the latest lifecycle state, closing the gap
  /// between observing an open session_id and registering for later transitions.
  pub(crate) fn subscribe_with_state(&self) -> (SocketEvents, ConnectionState) {
    let events = self.subscribe();
    let state = self.current_state();
    (events, state)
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

  /// Enqueues a frame for the currently open session_id without waiting for its
  /// write acknowledgement. This is intended for best-effort cleanup from a
  /// stream's `Drop` implementation.
  pub fn try_send(&self, frame: SocketFrame) -> Result<(), LeaseSendError> {
    let session_id = self
      .shared
      .state
      .get()
      .session_id()
      .ok_or(LeaseSendError::NotOpen)?;
    let (result, _response) = oneshot::channel();
    self
      .shared
      .commands
      .try_send(Command::Send {
        session_id,
        frame,
        result,
      })
      .map_err(|error| match error {
        mpsc::error::TrySendError::Full(_) => LeaseSendError::Saturated,
        mpsc::error::TrySendError::Closed(_) => LeaseSendError::DriverStopped,
      })
  }

  /// Sends a frame only if `expected_session_id` is still the active transport.
  pub(crate) fn send_at_session_id(
    &self,
    expected_session_id: SessionId,
    frame: SocketFrame,
  ) -> BoxFuture<'static, Result<(), SendError>> {
    let socket = self.clone();
    Box::pin(async move {
      socket
        .lease()
        .send(expected_session_id, frame)
        .await
        .map_err(map_send_error)
    })
  }

  /// Permanently stops this driver. A stopped socket cannot be restarted.
  pub fn shutdown(&self) {
    self.shared.shutdown.store(true, Ordering::Release);
    self.shared.changed.notify_waiters();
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
      let session_id = lease.wait_open().await.map_err(map_send_error)?;
      lease.send(session_id, frame).await.map_err(map_send_error)
    })
  }

  fn try_send(&self, frame: Self::Outbound) -> Result<(), SendError> {
    ManagedSocket::try_send(self, frame).map_err(map_send_error)
  }
}

impl Duplex for ManagedSocket {
  fn shutdown(&self) {
    ManagedSocket::shutdown(self);
  }
}

fn map_send_error(error: LeaseSendError) -> SendError {
  match error {
    LeaseSendError::NotOpen => SendError::NotOpen,
    LeaseSendError::Saturated => SendError::Failed("connection command queue is saturated".into()),
    LeaseSendError::StaleSession { .. } => SendError::Stale,
    LeaseSendError::DriverStopped => SendError::Stopped,
    LeaseSendError::Write(error) => SendError::Failed(error.to_string()),
  }
}

/// RAII demand token used by higher-level operations.
pub struct ConnectionLease {
  shared: Arc<Shared>,
  id: u64,
}

impl ConnectionLease {
  fn new(shared: Arc<Shared>) -> Self {
    let id = shared.demand_epoch.fetch_add(1, Ordering::AcqRel) + 1;
    shared.active_demands.lock().unwrap().insert(id);
    shared.demand.fetch_add(1, Ordering::AcqRel);
    shared.changed.notify_one();
    Self { shared, id }
  }

  /// Waits until the driver has an open transport and returns its session_id.
  pub async fn wait_open(&self) -> Result<SessionId, LeaseSendError> {
    let settled = self
      .shared
      .state
      .wait_for(|state| state.session_id().is_some() || matches!(state, ConnectionState::Stopped))
      .await;
    settled.session_id().ok_or(LeaseSendError::DriverStopped)
  }

  /// Writes only if `session_id` is still the active transport session_id.
  /// Sends a frame only if the supplied session_id is still current.
  /// Sends a frame only if the supplied session_id is still current.
  pub async fn send(
    &self,
    session_id: SessionId,
    frame: SocketFrame,
  ) -> Result<(), LeaseSendError> {
    let actual = self.shared.state.get().session_id();
    match actual {
      Some(actual) if actual == session_id => {}
      Some(actual) => {
        return Err(LeaseSendError::StaleSession {
          expected: session_id,
          actual: Some(actual),
        });
      }
      None => return Err(LeaseSendError::NotOpen),
    }

    let (result, response) = oneshot::channel();
    self
      .shared
      .commands
      .send(Command::Send {
        session_id,
        frame,
        result,
      })
      .await
      .map_err(|_| LeaseSendError::DriverStopped)?;
    response.await.map_err(|_| LeaseSendError::DriverStopped)?
  }
}

impl Drop for ConnectionLease {
  fn drop(&mut self) {
    self.shared.active_demands.lock().unwrap().remove(&self.id);
    self.shared.demand.fetch_sub(1, Ordering::AcqRel);
    self.shared.changed.notify_one();
  }
}

/// A multicast event receiver which also owns a connection lease.
pub struct SocketEvents {
  inner: BoxStream<Result<ConnectionEvent, StreamError>>,
  lease: ConnectionLease,
}

impl SocketEvents {
  /// Waits until the shared transport opens and returns its current session_id.
  pub async fn wait_open(&self) -> Result<SessionId, LeaseSendError> {
    self.lease.wait_open().await
  }

  /// Sends a frame only if the supplied session_id is still current.
  pub async fn send(
    &self,
    session_id: SessionId,
    frame: SocketFrame,
  ) -> Result<(), LeaseSendError> {
    self.lease.send(session_id, frame).await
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

  let (command_tx, command_rx) = mpsc::channel(config.command_capacity);
  let event_tx = Multicast::try_new(config.event_capacity).map_err(|_| {
    ManagedSocketSetupError::InvalidConfig(ConnectionConfigError::ZeroEventCapacity)
  })?;
  let state_tx = Latest::new(ConnectionState::Dormant);
  let backoff_tx = Latest::new(BackoffState::Ready);
  let shared = Arc::new(Shared {
    commands: command_tx,
    events: event_tx,
    state: state_tx,
    backoff: backoff_tx,
    demand: AtomicUsize::new(0),
    demand_epoch: AtomicU64::new(0),
    active_demands: Mutex::new(HashSet::new()),
    handles: AtomicUsize::new(1),
    shutdown: AtomicBool::new(false),
    changed: Notify::new(),
  });
  let socket = ManagedSocket {
    shared: shared.clone(),
  };
  let construction_backoff =
    ConstructionBackoff::new(config.backoff.clone(), config.stable_interval);
  let runner = DriverRunner {
    url,
    config,
    connector,
    shared,
    commands: command_rx,
    session_id: 0,
    backoff: construction_backoff,
  };
  let driver = SocketDriver {
    future: Box::pin(runner.run()),
  };
  Ok((socket, driver))
}

struct DriverRunner {
  url: Arc<str>,
  config: ConnectionConfig,
  connector: Arc<dyn TransportConnector>,
  shared: Arc<Shared>,
  commands: mpsc::Receiver<Command>,
  session_id: SessionId,
  backoff: ConstructionBackoff,
}

enum OpenExit {
  Idle,
  Completed,
  Disconnected(ConnectionError),
  Stop,
}

impl DriverRunner {
  async fn run(mut self) -> Result<(), ConnectionDriverError> {
    let mut attempt = 0u32;
    let mut retry_after = None;
    loop {
      if self.shared.should_stop() {
        break;
      }
      if !self.shared.has_demand() {
        self.shared.set_state(ConnectionState::Dormant);
        let changed = self.shared.changed.notified();
        tokio::pin!(changed);
        if self.shared.should_stop() || self.shared.has_demand() {
          continue;
        }
        tokio::select! {
          _ = &mut changed => continue,
          command = self.commands.recv() => Self::reject_command(command, LeaseSendError::NotOpen),
        }
        continue;
      }

      if let Some(failed_epoch) = retry_after {
        while !self.shared.should_stop() && !self.shared.has_demand_after(failed_epoch) {
          self.shared.changed.notified().await;
        }
        if self.shared.should_stop() {
          break;
        }
        loop {
          tokio::select! {
            _ = self.backoff.wait() => {
              if self.shared.has_demand_after(failed_epoch) {
                retry_after = None;
                break;
              }
            }
            _ = self.shared.changed.notified() => {
              if self.shared.should_stop() { break; }
            }
          }
          if self.shared.should_stop() {
            break;
          }
        }
        if self.shared.should_stop() {
          break;
        }
      }

      attempt += 1;
      self
        .shared
        .set_state(ConnectionState::Connecting { attempt });
      let connection = timeout(
        self.config.connect_timeout,
        self
          .connector
          .connect_with_config(self.url.clone(), self.config.websocket.clone()),
      );
      tokio::pin!(connection);
      let connected = loop {
        let changed = self.shared.changed.notified();
        tokio::pin!(changed);
        if self.shared.should_stop() || !self.shared.has_demand() {
          break None;
        }
        tokio::select! {
          _ = &mut changed => {
            if self.shared.should_stop() || !self.shared.has_demand() {
              break None;
            }
          }
          command = self.commands.recv() => {
            Self::reject_command(command, LeaseSendError::NotOpen);
          }
          result = &mut connection => {
            break Some(match result {
              Ok(result) => result,
              Err(_) => Err(ConnectionError::ConnectTimeout),
            });
          }
        }
      };
      let Some(connected) = connected else {
        continue;
      };

      match connected {
        Ok(transport) => {
          self.backoff.record_open();
          self.session_id = self.session_id.wrapping_add(1).max(1);
          attempt = 0;
          let session_id = self.session_id;
          self.shared.set_state(ConnectionState::Open { session_id });
          self
            .shared
            .events
            .send(ConnectionEvent::Opened { session_id });
          match self.run_open(transport, session_id).await {
            OpenExit::Idle => continue,
            OpenExit::Completed => {
              retry_after = Some(self.shared.demand_epoch.load(Ordering::Acquire));
              self.shared.set_state(ConnectionState::Dormant);
              continue;
            }
            OpenExit::Stop => break,
            OpenExit::Disconnected(error) => {
              self.backoff.record_failure(ConnectionFailure::Transport);
              let failed_epoch = self.shared.demand_epoch.load(Ordering::Acquire);
              let will_retry = false;
              let error = Arc::new(error);
              self.shared.events.send(ConnectionEvent::Disconnected {
                session_id: Some(session_id),
                cause: error.clone(),
                will_retry,
              });
              self.shared.set_state(ConnectionState::Dormant);
              retry_after = Some(failed_epoch);
              attempt = 0;
              continue;
            }
          }
        }
        Err(error) => {
          self.backoff.record_failure(ConnectionFailure::Setup);
          let failed_epoch = self.shared.demand_epoch.load(Ordering::Acquire);
          let will_retry = false;
          let error = Arc::new(error);
          self.shared.events.send(ConnectionEvent::Disconnected {
            session_id: None,
            cause: error.clone(),
            will_retry,
          });
          self.shared.set_state(ConnectionState::Dormant);
          retry_after = Some(failed_epoch);
          attempt = 0;
          continue;
        }
      }
    }

    self.shared.set_state(ConnectionState::ShuttingDown);
    while let Ok(command) = self.commands.try_recv() {
      Self::reject_command(Some(command), LeaseSendError::DriverStopped);
    }
    self.shared.events.send(ConnectionEvent::Cancelled);
    self.shared.set_state(ConnectionState::Stopped);
    Ok(())
  }

  async fn run_open(&mut self, mut transport: BoxTransport, session_id: SessionId) -> OpenExit {
    let mut idle_until = None;
    let stable_at = Instant::now() + self.config.stable_interval;
    let mut stability_recorded = false;
    loop {
      let changed = self.shared.changed.notified();
      tokio::pin!(changed);
      if self.shared.should_stop() {
        let _ = bounded_close(self.config.websocket.close_timeout, transport.close()).await;
        return OpenExit::Stop;
      }
      let has_demand = self.shared.has_demand();
      match (has_demand, idle_until) {
        (true, Some(_)) => {
          idle_until = None;
          self.shared.set_state(ConnectionState::Open { session_id });
        }
        (false, None) => {
          let until = Instant::now() + self.config.idle_timeout;
          idle_until = Some(until);
          self
            .shared
            .set_state(ConnectionState::KeepingAlive { session_id, until });
        }
        _ => {}
      }

      tokio::select! {
        incoming = transport.next() => {
          match incoming {
            Some(Ok(frame)) => {
              self.shared.events.send(ConnectionEvent::Frame {
                session_id,
                frame: Arc::new(frame),
              });
            }
            Some(Err(error)) => return OpenExit::Disconnected(error),
            None => return OpenExit::Completed,
          }
        }
        command = self.commands.recv() => {
          let Some(command) = command else {
            let _ = bounded_close(self.config.websocket.close_timeout, transport.close()).await;
            return OpenExit::Stop;
          };
          match command {
            Command::Send { session_id: requested, frame, result } => {
              if requested != session_id {
                let _ = result.send(Err(LeaseSendError::StaleSession {
                  expected: requested,
                  actual: Some(session_id),
                }));
                continue;
              }
              match transport.send(frame).await {
                Ok(()) => { let _ = result.send(Ok(())); }
                Err(error) => {
                  let _ = result.send(Err(LeaseSendError::Write(error.clone())));
                  return OpenExit::Disconnected(error);
                }
              }
            }
          }
        }
        _ = &mut changed => {}
        _ = wait_for_idle(idle_until) => {
          let _ = bounded_close(self.config.websocket.close_timeout, transport.close()).await;
          return OpenExit::Idle;
        }
        _ = tokio::time::sleep_until(stable_at), if !stability_recorded => {
          self.backoff.refresh_stability();
          stability_recorded = true;
        }
      }
    }
  }

  fn reject_command(command: Option<Command>, error: LeaseSendError) {
    if let Some(Command::Send { result, .. }) = command {
      let _ = result.send(Err(error));
    }
  }
}

async fn wait_for_idle(deadline: Option<Instant>) {
  match deadline {
    Some(deadline) => tokio::time::sleep_until(deadline).await,
    None => std::future::pending().await,
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use std::collections::VecDeque;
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

  #[tokio::test(start_paused = true)]
  async fn cooldown_wait_is_cancelled_when_all_demand_drops() {
    let gate = ConstructionBackoff::new(BackoffConfig::default(), Duration::from_secs(60));
    gate.record_failure(ConnectionFailure::Setup);
    let calls = Arc::new(AtomicUsize::new(0));
    let waiter = {
      let gate = gate.clone();
      let calls = calls.clone();
      tokio::spawn(async move {
        gate.wait().await;
        calls.fetch_add(1, Ordering::SeqCst);
      })
    };
    tokio::task::yield_now().await;
    waiter.abort();
    tokio::time::advance(Duration::from_secs(10)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(gate.failed_attempts(), 1);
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
    assert!(matches!(first.next().await, Some(ConnectionState::Dormant)));
    assert!(matches!(
      second.next().await,
      Some(ConnectionState::Dormant)
    ));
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
    assert!(matches!(backoff.next().await, Some(BackoffState::Ready)));
    socket.shutdown();
    task.await.unwrap().unwrap();
    drop(lease);
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
    assert!(matches!(socket.current_state(), ConnectionState::Stopped));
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
  async fn public_managed_path_uses_validated_bounded_cold_share() {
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
    wait_for_state(&socket, |state| {
      matches!(state, ConnectionState::KeepingAlive { .. })
    })
    .await;
    tokio::time::advance(Duration::from_secs(59)).await;
    assert!(
      socket.current_state().is_open()
        || matches!(socket.current_state(), ConnectionState::KeepingAlive { .. })
    );
    tokio::time::advance(Duration::from_secs(1)).await;
    yield_driver().await;
    assert!(matches!(socket.current_state(), ConnectionState::Dormant));

    socket.shutdown();
    task.await.unwrap().unwrap();

    let rejected = FakeConnector::new(Vec::new());
    assert!(
      managed_socket_with_connector("https://example.test", config(), rejected.clone()).is_err()
    );
    assert_eq!(rejected.attempts.load(Ordering::SeqCst), 0);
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
    wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
    let retry = socket.lease();
    assert!(socket.shared.has_demand_after(1));
    yield_driver().await;
    drop(retry);
    assert!(!socket.shared.has_demand_after(1));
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
    assert!(matches!(
      &outcomes[0],
      ScopedOutcome::Lifecycle(ConnectionState::Dormant)
    ));
    assert!(matches!(
      &outcomes[1],
      ScopedOutcome::Protocol(error) if error.raw == "not-json"
    ));
    assert!(matches!(
      &outcomes[2],
      ScopedOutcome::Timeout(ConnectionError::ConnectTimeout)
    ));
    assert!(matches!(
      &outcomes[3],
      ScopedOutcome::Cancellation(ConnectionEvent::Cancelled)
    ));
    assert!(matches!(
      &outcomes[4],
      ScopedOutcome::Lag(StreamError::Lagged { missed: 1 })
    ));
    assert!(matches!(
      &outcomes[5],
      ScopedOutcome::Saturation(LeaseSendError::Saturated)
    ));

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
    assert!(matches!(
      events.next().await,
      Some(Ok(ConnectionEvent::Cancelled))
    ));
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
    assert!(matches!(socket.current_state(), ConnectionState::Dormant));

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
    let session_id = first.wait_open().await.unwrap();

    first
      .send(session_id, SocketFrame::Text("outbound".into()))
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
    let session_id = lease.wait_open().await.unwrap();
    drop(lease);
    wait_for_state(&socket, |state| {
      matches!(state, ConnectionState::KeepingAlive { session_id: current, .. } if *current == session_id)
    })
    .await;

    tokio::time::advance(Duration::from_secs(4)).await;
    let replacement = socket.lease();
    assert_eq!(replacement.wait_open().await.unwrap(), session_id);
    assert!(matches!(
      wait_for_state(&socket, |state| matches!(state, ConnectionState::Open { .. })).await,
      ConnectionState::Open { session_id: current } if current == session_id
    ));

    drop(replacement);
    wait_for_state(&socket, |state| {
      matches!(state, ConnectionState::KeepingAlive { session_id: current, .. } if *current == session_id)
    })
    .await;
    tokio::time::advance(Duration::from_secs(5)).await;
    yield_driver().await;
    assert!(matches!(socket.current_state(), ConnectionState::Dormant));

    socket.shutdown();
    task.await.unwrap().unwrap();
  }

  #[tokio::test(start_paused = true)]
  async fn renews_with_new_session_id_and_rejects_stale_send() {
    let (first_transport, first_peer) = fake_transport();
    let (second_transport, _second_peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(first_transport), Ok(second_transport)]);
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
    let task = tokio::spawn(driver);
    let lease = socket.lease();
    let first_session_id = lease.wait_open().await.unwrap();

    first_peer
      .incoming
      .send(Err(ConnectionError::Read("reset".into())))
      .unwrap();
    wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
    let retry = socket.lease();
    tokio::time::advance(Duration::from_secs(1)).await;
    let second_session_id = wait_for_state(
      &socket,
      |state| matches!(state, ConnectionState::Open { session_id } if *session_id > first_session_id),
    )
    .await
    .session_id()
    .unwrap();

    assert!(matches!(
      lease
        .send(first_session_id, SocketFrame::Text("do not replay".into()))
        .await,
      Err(LeaseSendError::StaleSession { actual: Some(actual), .. }) if actual == second_session_id
    ));
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 2);

    drop(retry);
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
    assert!(matches!(socket.current_state(), ConnectionState::Stopped));
    assert!(matches!(
      lease.wait_open().await,
      Err(LeaseSendError::DriverStopped)
    ));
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
    let lease = socket.lease();
    let first_session_id = lease.wait_open().await.unwrap();
    drop(first_peer.incoming);
    wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
    yield_driver().await;
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
    let retry = socket.lease();
    wait_for_state(
      &socket,
      |state| matches!(state, ConnectionState::Open { session_id } if *session_id > first_session_id),
    )
    .await;
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 2);

    drop(retry);
    socket.shutdown();
    task.await.unwrap().unwrap();
  }
}
