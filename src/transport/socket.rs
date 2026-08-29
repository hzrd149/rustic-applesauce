//! Statically composed client socket layers.

use crate::connection::{
  BoxTransport, ConnectionConfig, ConnectionError, ConnectionEvent, ConnectionState, DriverError,
  ManagedSocket, SendError, SocketDriver, SocketEvents, SocketFrame, StreamError,
  TransportConnector, managed_socket, managed_socket_with_connector,
};
use futures_util::future::BoxFuture;
use futures_util::{Future, Sink, Stream, StreamExt};
use std::fmt;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::net::UnixStream;
use tokio_util::codec::{Framed, LinesCodec};

/// Heap-allocated, sendable stream used to erase a layer's concrete stream type.
pub type BoxEventStream<T> = Pin<Box<dyn Stream<Item = T> + Send + 'static>>;

/// Common contract for a cloneable, full-duplex, multi-subscriber socket.
pub trait Socket: Clone + Send + Sync + 'static {
  /// Values accepted by the outbound side of this socket.
  type Outbound: Clone + Send + 'static;
  /// Frames and lifecycle values emitted by the inbound side.
  type Event: Clone + Send + 'static;

  /// Opens an independent view of the socket's inbound values.
  fn events(&self) -> BoxEventStream<Self::Event>;
  /// Queues a value, waiting for capacity or connection readiness as needed.
  fn send(&self, value: Self::Outbound) -> BoxFuture<'static, Result<(), SocketSendError>>;
  /// Attempts to queue a value immediately.
  fn try_send(&self, value: Self::Outbound) -> Result<(), SocketSendError>;
  /// Permanently stops this socket and its driver.
  fn shutdown(&self);
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// Failure to enqueue or deliver a socket value.
pub enum SocketSendError {
  NotOpen,
  Stale,
  Stopped,
  Failed(String),
}

impl fmt::Display for SocketSendError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::NotOpen => f.write_str("socket is not open"),
      Self::Stale => f.write_str("socket connection changed before the write"),
      Self::Stopped => f.write_str("socket driver stopped"),
      Self::Failed(error) => f.write_str(error),
    }
  }
}

impl std::error::Error for SocketSendError {}

impl From<SendError> for SocketSendError {
  fn from(error: SendError) -> Self {
    match error {
      SendError::NotOpen => Self::NotOpen,
      SendError::StaleEpoch { .. } => Self::Stale,
      SendError::DriverStopped => Self::Stopped,
      SendError::Write(error) => Self::Failed(error.to_string()),
    }
  }
}

/// A frame-bearing backend event can be consumed by a codec while retaining
/// its non-frame parent values.
pub trait RawRelaySocket: Socket<Outbound = SocketFrame> {
  /// Backend-specific event retained when an event is not an application frame.
  type ParentEvent: Clone + Send + ParentSignal + 'static;

  /// Separates an application frame from a transport-specific parent value.
  fn split_event(event: Self::Event) -> Result<SocketFrame, Self::ParentEvent>;
}

/// Introspection needed by operation layers without erasing the concrete
/// parent event type.
pub trait ParentSignal {
  /// Returns the newly opened connection epoch, when this value represents one.
  fn open_epoch(&self) -> Option<u64> {
    None
  }

  /// Returns whether this value means the transport is no longer connected.
  fn disconnected(&self) -> bool {
    false
  }

  /// Returns whether this value terminates the named backend operation.
  fn operation_finished(&self, _operation: &str) -> bool {
    false
  }
}

#[derive(Clone, Debug)]
/// Raw WebSocket frames interleaved with managed-connection state.
pub enum WebSocketEvent {
  Frame(SocketFrame),
  State(ConnectionState),
  Error(ConnectionError),
  Lagged { missed: u64 },
}

#[derive(Clone, Debug)]
/// WebSocket lifecycle values that survive successful frame decoding.
pub enum WebSocketParentEvent {
  State(ConnectionState),
  Error(ConnectionError),
  Lagged { missed: u64 },
}

impl ParentSignal for WebSocketParentEvent {
  fn open_epoch(&self) -> Option<u64> {
    match self {
      Self::State(state) => state.epoch(),
      _ => None,
    }
  }

  fn disconnected(&self) -> bool {
    matches!(self, Self::Error(_))
  }
}

#[derive(Clone)]
/// Raw relay socket backed by the demand-driven managed WebSocket transport.
pub struct WebSocketSocket {
  inner: ManagedSocket,
}

/// Builds a WebSocket socket handle and the explicit future that drives it.
pub fn websocket_socket(
  url: impl Into<Arc<str>>,
  config: ConnectionConfig,
) -> (WebSocketSocket, SocketDriver) {
  let (inner, driver) = managed_socket(url, config);
  (WebSocketSocket { inner }, driver)
}

impl WebSocketSocket {
  /// Wraps an already constructed managed socket.
  pub fn from_managed(inner: ManagedSocket) -> Self {
    Self { inner }
  }
}

fn connection_events(
  states: impl Stream<Item = ConnectionState> + Send + 'static,
  events: SocketEvents,
) -> BoxEventStream<WebSocketEvent> {
  let states = states.map(WebSocketEvent::State);
  let events = events.filter_map(|event| async move {
    match event {
      Ok(ConnectionEvent::Frame { frame, .. }) => Some(WebSocketEvent::Frame((*frame).clone())),
      Ok(ConnectionEvent::Disconnected { cause, .. }) => {
        Some(WebSocketEvent::Error((*cause).clone()))
      }
      Ok(ConnectionEvent::Opened { .. }) => None,
      Err(StreamError::Lagged { missed }) => Some(WebSocketEvent::Lagged { missed }),
    }
  });
  Box::pin(futures_util::stream::select(states, events))
}

impl Socket for WebSocketSocket {
  type Outbound = SocketFrame;
  type Event = WebSocketEvent;

  fn events(&self) -> BoxEventStream<Self::Event> {
    connection_events(self.inner.state(), self.inner.subscribe())
  }

  fn send(&self, value: Self::Outbound) -> BoxFuture<'static, Result<(), SocketSendError>> {
    let lease = self.inner.lease();
    Box::pin(async move {
      let epoch = lease.wait_open().await.map_err(SocketSendError::from)?;
      lease
        .send(epoch, value)
        .await
        .map_err(SocketSendError::from)
    })
  }

  fn try_send(&self, value: Self::Outbound) -> Result<(), SocketSendError> {
    self.inner.try_send(value).map_err(SocketSendError::from)
  }

  fn shutdown(&self) {
    self.inner.shutdown();
  }
}

impl RawRelaySocket for WebSocketSocket {
  type ParentEvent = WebSocketParentEvent;

  fn split_event(event: Self::Event) -> Result<SocketFrame, Self::ParentEvent> {
    match event {
      WebSocketEvent::Frame(frame) => Ok(frame),
      WebSocketEvent::State(state) => Err(WebSocketParentEvent::State(state)),
      WebSocketEvent::Error(error) => Err(WebSocketParentEvent::Error(error)),
      WebSocketEvent::Lagged { missed } => Err(WebSocketParentEvent::Lagged { missed }),
    }
  }
}

struct UnixConnector {
  path: PathBuf,
}

impl TransportConnector for UnixConnector {
  fn connect(
    &self,
    _endpoint: Arc<str>,
  ) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>> {
    let path = self.path.clone();
    Box::pin(async move {
      let stream = UnixStream::connect(&path)
        .await
        .map_err(|error| ConnectionError::Connect(error.to_string()))?;
      Ok(Box::pin(UnixTransport {
        framed: Framed::new(stream, LinesCodec::new()),
      }) as BoxTransport)
    })
  }
}

struct UnixTransport {
  framed: Framed<UnixStream, LinesCodec>,
}

impl Stream for UnixTransport {
  type Item = Result<SocketFrame, ConnectionError>;

  fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
    Pin::new(&mut self.framed)
      .poll_next(cx)
      .map(|item| item.map(|result| result.map(SocketFrame::Text).map_err(unix_read_error)))
  }
}

fn unix_read_error(error: tokio_util::codec::LinesCodecError) -> ConnectionError {
  ConnectionError::Read(error.to_string())
}

impl Sink<SocketFrame> for UnixTransport {
  type Error = ConnectionError;

  fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
    <Framed<UnixStream, LinesCodec> as Sink<String>>::poll_ready(Pin::new(&mut self.framed), cx)
      .map_err(|error| ConnectionError::Write(error.to_string()))
  }

  fn start_send(mut self: Pin<&mut Self>, item: SocketFrame) -> Result<(), Self::Error> {
    let line = match item {
      SocketFrame::Text(line) => line,
      SocketFrame::Binary(_) => {
        return Err(ConnectionError::Write(
          "Unix newline sockets accept text frames only".into(),
        ));
      }
    };
    Pin::new(&mut self.framed)
      .start_send(line)
      .map_err(|error| ConnectionError::Write(error.to_string()))
  }

  fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
    <Framed<UnixStream, LinesCodec> as Sink<String>>::poll_flush(Pin::new(&mut self.framed), cx)
      .map_err(|error| ConnectionError::Write(error.to_string()))
  }

  fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
    <Framed<UnixStream, LinesCodec> as Sink<String>>::poll_close(Pin::new(&mut self.framed), cx)
      .map_err(|error| ConnectionError::Write(error.to_string()))
  }
}

#[derive(Clone, Debug)]
/// Newline-framed Unix socket data interleaved with connection state.
pub enum UnixSocketEvent {
  Frame(SocketFrame),
  State(ConnectionState),
  Error(ConnectionError),
  Lagged { missed: u64 },
}

#[derive(Clone, Debug)]
/// Unix socket lifecycle values retained after frame decoding.
pub enum UnixSocketParentEvent {
  State(ConnectionState),
  Error(ConnectionError),
  Lagged { missed: u64 },
}

impl ParentSignal for UnixSocketParentEvent {
  fn open_epoch(&self) -> Option<u64> {
    match self {
      Self::State(state) => state.epoch(),
      _ => None,
    }
  }

  fn disconnected(&self) -> bool {
    matches!(self, Self::Error(_))
  }
}

#[derive(Clone)]
/// Reconnecting newline-framed socket for a Unix-domain endpoint.
pub struct UnixSocket {
  inner: ManagedSocket,
}

/// Builds a Unix-domain socket handle and the explicit future that drives it.
pub fn unix_socket(path: impl AsRef<Path>, config: ConnectionConfig) -> (UnixSocket, SocketDriver) {
  let path = path.as_ref().to_path_buf();
  let display = Arc::<str>::from(path.to_string_lossy().into_owned());
  let connector = Arc::new(UnixConnector { path });
  let (inner, driver) = managed_socket_with_connector(display, config, connector);
  (UnixSocket { inner }, driver)
}

impl Socket for UnixSocket {
  type Outbound = SocketFrame;
  type Event = UnixSocketEvent;

  fn events(&self) -> BoxEventStream<Self::Event> {
    let stream =
      connection_events(self.inner.state(), self.inner.subscribe()).map(|event| match event {
        WebSocketEvent::Frame(frame) => UnixSocketEvent::Frame(frame),
        WebSocketEvent::State(state) => UnixSocketEvent::State(state),
        WebSocketEvent::Error(error) => UnixSocketEvent::Error(error),
        WebSocketEvent::Lagged { missed } => UnixSocketEvent::Lagged { missed },
      });
    Box::pin(stream)
  }

  fn send(&self, value: Self::Outbound) -> BoxFuture<'static, Result<(), SocketSendError>> {
    let lease = self.inner.lease();
    Box::pin(async move {
      let epoch = lease.wait_open().await.map_err(SocketSendError::from)?;
      lease
        .send(epoch, value)
        .await
        .map_err(SocketSendError::from)
    })
  }

  fn try_send(&self, value: Self::Outbound) -> Result<(), SocketSendError> {
    self.inner.try_send(value).map_err(SocketSendError::from)
  }

  fn shutdown(&self) {
    self.inner.shutdown();
  }
}

impl RawRelaySocket for UnixSocket {
  type ParentEvent = UnixSocketParentEvent;

  fn split_event(event: Self::Event) -> Result<SocketFrame, Self::ParentEvent> {
    match event {
      UnixSocketEvent::Frame(frame) => Ok(frame),
      UnixSocketEvent::State(state) => Err(UnixSocketParentEvent::State(state)),
      UnixSocketEvent::Error(error) => Err(UnixSocketParentEvent::Error(error)),
      UnixSocketEvent::Lagged { missed } => Err(UnixSocketParentEvent::Lagged { missed }),
    }
  }
}

/// Type-preserving fan-out layer. Backends provide the bounded fan-out; this
/// wrapper makes that layer explicit and composes its parent event type.
#[derive(Clone)]
pub struct MultiplexSocket<S> {
  inner: S,
}

impl<S> MultiplexSocket<S> {
  /// Makes fan-out an explicit type-preserving layer.
  pub fn new(inner: S) -> Self {
    Self { inner }
  }

  /// Returns the socket wrapped by this layer.
  pub fn inner(&self) -> &S {
    &self.inner
  }
}

#[derive(Clone, Debug)]
/// Event union introduced by [`MultiplexSocket`].
pub enum MultiplexEvent<E> {
  Parent(E),
}

#[derive(Clone, Debug)]
/// Parent-value union introduced by [`MultiplexSocket`].
pub enum MultiplexParent<P> {
  Source(P),
}

impl<P: ParentSignal> ParentSignal for MultiplexParent<P> {
  fn open_epoch(&self) -> Option<u64> {
    match self {
      Self::Source(parent) => parent.open_epoch(),
    }
  }

  fn disconnected(&self) -> bool {
    match self {
      Self::Source(parent) => parent.disconnected(),
    }
  }

  fn operation_finished(&self, operation: &str) -> bool {
    match self {
      Self::Source(parent) => parent.operation_finished(operation),
    }
  }
}

impl<S: Socket> Socket for MultiplexSocket<S> {
  type Outbound = S::Outbound;
  type Event = MultiplexEvent<S::Event>;

  fn events(&self) -> BoxEventStream<Self::Event> {
    Box::pin(self.inner.events().map(MultiplexEvent::Parent))
  }

  fn send(&self, value: Self::Outbound) -> BoxFuture<'static, Result<(), SocketSendError>> {
    self.inner.send(value)
  }

  fn try_send(&self, value: Self::Outbound) -> Result<(), SocketSendError> {
    self.inner.try_send(value)
  }

  fn shutdown(&self) {
    self.inner.shutdown();
  }
}

impl<S: RawRelaySocket> RawRelaySocket for MultiplexSocket<S> {
  type ParentEvent = MultiplexParent<S::ParentEvent>;

  fn split_event(event: Self::Event) -> Result<SocketFrame, Self::ParentEvent> {
    match event {
      MultiplexEvent::Parent(event) => S::split_event(event).map_err(MultiplexParent::Source),
    }
  }
}

/// A boxed explicit driver used when differently-shaped layers are composed.
/// Type-erased future for a composed layer driver.
pub type LayerDriver = Pin<Box<dyn Future<Output = Result<(), LayerDriverError>> + Send>>;

#[derive(Clone, Debug, PartialEq, Eq)]
/// Fatal error returned by a type-erased layer driver.
pub struct LayerDriverError(pub String);

impl fmt::Display for LayerDriverError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.0)
  }
}

impl std::error::Error for LayerDriverError {}

impl From<DriverError> for LayerDriverError {
  fn from(error: DriverError) -> Self {
    Self(error.to_string())
  }
}
