//! Accepted WebSocket transports for relay servers.

use crate::connection::SocketFrame;
use crate::layered::{BoxEventStream, ParentSignal, RawRelaySocket, Socket, SocketSendError};
use futures_util::future::BoxFuture;
use futures_util::{Future, SinkExt, Stream, StreamExt};
use std::fmt;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use tokio::net::{TcpListener, TcpStream, ToSocketAddrs};
use tokio::sync::{broadcast, mpsc};
use tokio_stream::wrappers::BroadcastStream;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::{Message, protocol::WebSocketConfig as TungsteniteConfig};

#[derive(Clone, Debug)]
/// Buffer sizing and Tungstenite protocol settings for accepted connections.
pub struct WebSocketServerConfig {
  /// Number of connection events retained for each broadcast subscriber.
  pub event_capacity: usize,
  /// Number of outbound frames queued per connection.
  pub command_capacity: usize,
  /// Low-level WebSocket limits and protocol settings.
  pub websocket: TungsteniteConfig,
}

impl Default for WebSocketServerConfig {
  fn default() -> Self {
    Self {
      event_capacity: 256,
      command_capacity: 64,
      websocket: TungsteniteConfig::default(),
    }
  }
}

/// Single-consumer stream of successfully handshaken WebSocket connections.
///
/// Polling this stream drives TCP acceptance and concurrent HTTP upgrades.
pub struct WebSocketServer {
  incoming: Pin<Box<dyn Stream<Item = WebSocketAcceptEvent> + Send>>,
  local_addr: SocketAddr,
}

impl WebSocketServer {
  /// Returns the actual bound address, including an OS-assigned port.
  pub fn local_addr(&self) -> SocketAddr {
    self.local_addr
  }
}

impl Stream for WebSocketServer {
  type Item = WebSocketAcceptEvent;

  fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
    self.incoming.as_mut().poll_next(cx)
  }
}

/// One result from accepting and upgrading an incoming connection.
pub enum WebSocketAcceptEvent {
  Accepted(AcceptedWebSocket),
  AcceptError(String),
  HandshakeError {
    peer_addr: SocketAddr,
    error: String,
  },
}

/// A handshaken socket together with the driver that owns its I/O.
pub struct AcceptedWebSocket {
  /// Process-local monotonically increasing connection identifier.
  pub connection_id: u64,
  /// Remote TCP peer address.
  pub peer_addr: SocketAddr,
  /// Cloneable command and event handle used by higher layers.
  pub socket: ServerWebSocket,
  /// Explicit future that must be polled or spawned to drive this connection.
  pub driver: ServerWebSocketDriver,
}

/// Binds a plain WebSocket listener and returns its lazy accept stream.
pub async fn websocket_server(
  bind: impl ToSocketAddrs,
  config: WebSocketServerConfig,
) -> std::io::Result<WebSocketServer> {
  assert!(config.event_capacity > 0, "event capacity must be non-zero");
  assert!(
    config.command_capacity > 0,
    "command capacity must be non-zero"
  );
  let listener = TcpListener::bind(bind).await?;
  let local_addr = listener.local_addr()?;
  let incoming = async_stream::stream! {
    let mut next_connection_id = 1u64;
    let mut handshakes = futures_util::stream::FuturesUnordered::new();
    loop {
      tokio::select! {
        accepted = listener.accept() => match accepted {
          Ok((stream, peer_addr)) => {
            let websocket_config = config.websocket;
            handshakes.push(async move {
              tokio_tungstenite::accept_async_with_config(stream, Some(websocket_config))
                .await
                .map(|websocket| (peer_addr, websocket))
                .map_err(|error| (peer_addr, error.to_string()))
            });
          }
          Err(error) => yield WebSocketAcceptEvent::AcceptError(error.to_string()),
        },
        completed = handshakes.next(), if !handshakes.is_empty() => match completed {
          Some(Ok((peer_addr, websocket))) => {
            let connection_id = next_connection_id;
            next_connection_id = next_connection_id.wrapping_add(1);
            let (socket, driver) = accepted_socket(
              connection_id,
              peer_addr,
              websocket,
              &config,
            );
            yield WebSocketAcceptEvent::Accepted(AcceptedWebSocket {
              connection_id,
              peer_addr,
              socket,
              driver,
            });
          }
          Some(Err((peer_addr, error))) => yield WebSocketAcceptEvent::HandshakeError {
            peer_addr,
            error,
          },
          None => {}
        }
      }
    }
  };
  Ok(WebSocketServer {
    incoming: Box::pin(incoming),
    local_addr,
  })
}

#[derive(Clone, Debug)]
/// Raw frames and lifecycle values emitted by an accepted connection.
pub enum ServerWebSocketEvent {
  Frame(SocketFrame),
  Opened {
    connection_id: u64,
    peer_addr: SocketAddr,
  },
  Closed,
  Error(String),
  Lagged {
    missed: u64,
  },
  Stopped,
}

#[derive(Clone, Debug)]
/// Non-frame accepted-connection values retained by protocol codecs.
pub enum ServerWebSocketParentEvent {
  Opened {
    connection_id: u64,
    peer_addr: SocketAddr,
  },
  Closed,
  Error(String),
  Lagged {
    missed: u64,
  },
  Stopped,
}

impl ParentSignal for ServerWebSocketParentEvent {
  fn disconnected(&self) -> bool {
    matches!(self, Self::Closed | Self::Error(_) | Self::Stopped)
  }
}

enum ServerCommand {
  Frame(SocketFrame),
  Shutdown,
}

#[derive(Clone)]
/// Cloneable full-duplex handle for one accepted WebSocket connection.
pub struct ServerWebSocket {
  connection_id: u64,
  peer_addr: SocketAddr,
  commands: mpsc::Sender<ServerCommand>,
  events: broadcast::Sender<ServerWebSocketEvent>,
  stopped: Arc<AtomicBool>,
}

impl ServerWebSocket {
  /// Returns this process-local connection identifier.
  pub fn connection_id(&self) -> u64 {
    self.connection_id
  }

  /// Returns the remote TCP peer address.
  pub fn peer_addr(&self) -> SocketAddr {
    self.peer_addr
  }
}

impl Socket for ServerWebSocket {
  type Outbound = SocketFrame;
  type Event = ServerWebSocketEvent;

  fn events(&self) -> BoxEventStream<Self::Event> {
    let opened = ServerWebSocketEvent::Opened {
      connection_id: self.connection_id,
      peer_addr: self.peer_addr,
    };
    let initial = futures_util::stream::once(async move { opened });
    let live = BroadcastStream::new(self.events.subscribe()).map(|event| match event {
      Ok(event) => event,
      Err(tokio_stream::wrappers::errors::BroadcastStreamRecvError::Lagged(missed)) => {
        ServerWebSocketEvent::Lagged { missed }
      }
    });
    Box::pin(initial.chain(live))
  }

  fn send(&self, value: Self::Outbound) -> BoxFuture<'static, Result<(), SocketSendError>> {
    let commands = self.commands.clone();
    Box::pin(async move {
      commands
        .send(ServerCommand::Frame(value))
        .await
        .map_err(|_| SocketSendError::Stopped)
    })
  }

  fn try_send(&self, value: Self::Outbound) -> Result<(), SocketSendError> {
    self
      .commands
      .try_send(ServerCommand::Frame(value))
      .map_err(|error| match error {
        mpsc::error::TrySendError::Full(_) => {
          SocketSendError::Failed("server WebSocket command queue is full".into())
        }
        mpsc::error::TrySendError::Closed(_) => SocketSendError::Stopped,
      })
  }

  fn shutdown(&self) {
    self.stopped.store(true, Ordering::Release);
    let _ = self.commands.try_send(ServerCommand::Shutdown);
  }
}

impl RawRelaySocket for ServerWebSocket {
  type ParentEvent = ServerWebSocketParentEvent;

  fn split_event(event: Self::Event) -> Result<SocketFrame, Self::ParentEvent> {
    match event {
      ServerWebSocketEvent::Frame(frame) => Ok(frame),
      ServerWebSocketEvent::Opened {
        connection_id,
        peer_addr,
      } => Err(ServerWebSocketParentEvent::Opened {
        connection_id,
        peer_addr,
      }),
      ServerWebSocketEvent::Closed => Err(ServerWebSocketParentEvent::Closed),
      ServerWebSocketEvent::Error(error) => Err(ServerWebSocketParentEvent::Error(error)),
      ServerWebSocketEvent::Lagged { missed } => Err(ServerWebSocketParentEvent::Lagged { missed }),
      ServerWebSocketEvent::Stopped => Err(ServerWebSocketParentEvent::Stopped),
    }
  }
}

/// Future that owns and drives one accepted WebSocket's read/write loop.
pub struct ServerWebSocketDriver {
  future: Pin<Box<dyn Future<Output = Result<(), ServerWebSocketDriverError>> + Send>>,
}

impl Future for ServerWebSocketDriver {
  type Output = Result<(), ServerWebSocketDriverError>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    self.future.as_mut().poll(cx)
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// Fatal error returned by an accepted connection driver.
pub struct ServerWebSocketDriverError(pub String);

impl fmt::Display for ServerWebSocketDriverError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.0)
  }
}

impl std::error::Error for ServerWebSocketDriverError {}

fn accepted_socket(
  connection_id: u64,
  peer_addr: SocketAddr,
  websocket: WebSocketStream<TcpStream>,
  config: &WebSocketServerConfig,
) -> (ServerWebSocket, ServerWebSocketDriver) {
  let (commands_tx, commands_rx) = mpsc::channel(config.command_capacity);
  let (events_tx, _) = broadcast::channel(config.event_capacity);
  let stopped = Arc::new(AtomicBool::new(false));
  let socket = ServerWebSocket {
    connection_id,
    peer_addr,
    commands: commands_tx,
    events: events_tx.clone(),
    stopped: stopped.clone(),
  };
  let driver = ServerWebSocketDriver {
    future: Box::pin(run_connection(websocket, commands_rx, events_tx, stopped)),
  };
  (socket, driver)
}

async fn run_connection(
  websocket: WebSocketStream<TcpStream>,
  mut commands: mpsc::Receiver<ServerCommand>,
  events: broadcast::Sender<ServerWebSocketEvent>,
  stopped: Arc<AtomicBool>,
) -> Result<(), ServerWebSocketDriverError> {
  let (mut writer, mut reader) = websocket.split();
  let mut failure = None;
  loop {
    tokio::select! {
      command = commands.recv() => match command {
        Some(ServerCommand::Frame(frame)) => {
          if let Err(error) = writer.send(frame_to_message(frame)).await {
            let error = error.to_string();
            let _ = events.send(ServerWebSocketEvent::Error(error.clone()));
            failure = Some(ServerWebSocketDriverError(error));
            break;
          }
        }
        Some(ServerCommand::Shutdown) | None => break,
      },
      incoming = reader.next() => match incoming {
        Some(Ok(Message::Text(text))) => {
          let _ = events.send(ServerWebSocketEvent::Frame(SocketFrame::Text(text.to_string())));
        }
        Some(Ok(Message::Binary(bytes))) => {
          let _ = events.send(ServerWebSocketEvent::Frame(SocketFrame::Binary(bytes.to_vec())));
        }
        Some(Ok(Message::Ping(bytes))) => {
          if let Err(error) = writer.send(Message::Pong(bytes)).await {
            let error = error.to_string();
            let _ = events.send(ServerWebSocketEvent::Error(error.clone()));
            failure = Some(ServerWebSocketDriverError(error));
            break;
          }
        }
        Some(Ok(Message::Close(_))) | None => {
          let _ = events.send(ServerWebSocketEvent::Closed);
          break;
        }
        Some(Ok(_)) => {}
        Some(Err(error)) => {
          let _ = events.send(ServerWebSocketEvent::Error(error.to_string()));
          break;
        }
      }
    }
    if stopped.load(Ordering::Acquire) {
      break;
    }
  }
  let _ = writer.close().await;
  stopped.store(true, Ordering::Release);
  let _ = events.send(ServerWebSocketEvent::Stopped);
  match failure {
    Some(error) => Err(error),
    None => Ok(()),
  }
}

fn frame_to_message(frame: SocketFrame) -> Message {
  match frame {
    SocketFrame::Text(text) => Message::Text(text.into()),
    SocketFrame::Binary(bytes) => Message::Binary(bytes.into()),
  }
}
