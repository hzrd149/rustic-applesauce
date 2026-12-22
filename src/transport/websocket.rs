//! Cold, finite WebSocket session specifications.

use crate::streams::BoxStream;
use crate::transport::connection::{BoxTransport, ConnectionError, SocketFrame};
use futures_util::{Sink, SinkExt, Stream, StreamExt};
use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig as TungsteniteConfig;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};
use tokio_tungstenite::{client_async_tls_with_config, connect_async_with_config};

/// Application data emitted by one cold WebSocket session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WebSocketFrame {
  /// UTF-8 text data.
  Text(String),
  /// Binary data.
  Binary(Vec<u8>),
}

/// Validation, handshake, or I/O failure from one WebSocket session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WebSocketError {
  /// The complete-message bound is zero.
  ZeroMaxMessageSize,
  /// The individual-frame bound is zero.
  ZeroMaxFrameSize,
  /// The write buffer is zero.
  ZeroWriteBufferSize,
  /// The maximum write buffer does not exceed the flush threshold.
  MaxWriteBufferBelowWriteBuffer,
  /// The bounded local close deadline is zero.
  ZeroCloseTimeout,
  /// The endpoint is malformed or does not use `ws`/`wss`.
  InvalidEndpoint(String),
  /// The WebSocket handshake failed.
  Connect(String),
  /// The established session failed.
  Transport(String),
  /// The peer ended the session without a normal close handshake.
  RemoteClose {
    /// Received RFC 6455 close code, when the peer supplied one.
    code: Option<u16>,
    /// Peer reason or a factual description of the missing close frame.
    reason: String,
  },
}

impl fmt::Display for WebSocketError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::ZeroMaxMessageSize => f.write_str("maximum WebSocket message size must be non-zero"),
      Self::ZeroMaxFrameSize => f.write_str("maximum WebSocket frame size must be non-zero"),
      Self::ZeroWriteBufferSize => f.write_str("WebSocket write buffer size must be non-zero"),
      Self::MaxWriteBufferBelowWriteBuffer => {
        f.write_str("maximum WebSocket write buffer must exceed the write buffer")
      }
      Self::ZeroCloseTimeout => f.write_str("WebSocket close timeout must be non-zero"),
      Self::InvalidEndpoint(error) => write!(f, "invalid WebSocket endpoint: {error}"),
      Self::Connect(error) => write!(f, "WebSocket connection failed: {error}"),
      Self::Transport(error) => write!(f, "WebSocket transport failed: {error}"),
      Self::RemoteClose { code, reason } => {
        write!(f, "WebSocket closed abnormally ({code:?}): {reason}")
      }
    }
  }
}

impl std::error::Error for WebSocketError {}

/// Validated resource and shutdown bounds for a WebSocket session.
#[derive(Clone, Debug)]
pub struct WebSocketConfig {
  /// Maximum complete application message size.
  pub max_message_size: usize,
  /// Maximum individual frame size.
  pub max_frame_size: usize,
  /// Bytes buffered before tungstenite starts writing.
  pub write_buffer_size: usize,
  /// Maximum queued write bytes.
  pub max_write_buffer_size: usize,
  /// Maximum time allowed for a peer close response during local teardown.
  pub close_timeout: Duration,
}

impl Default for WebSocketConfig {
  fn default() -> Self {
    Self {
      max_message_size: 16 * 1024 * 1024,
      max_frame_size: 4 * 1024 * 1024,
      write_buffer_size: 128 * 1024,
      max_write_buffer_size: 1024 * 1024,
      close_timeout: Duration::from_secs(5),
    }
  }
}

impl WebSocketConfig {
  /// Rejects zero and internally inconsistent resource limits.
  pub fn validate(&self) -> Result<(), WebSocketError> {
    if self.max_message_size == 0 {
      return Err(WebSocketError::ZeroMaxMessageSize);
    }
    if self.max_frame_size == 0 {
      return Err(WebSocketError::ZeroMaxFrameSize);
    }
    if self.write_buffer_size == 0 {
      return Err(WebSocketError::ZeroWriteBufferSize);
    }
    if self.max_write_buffer_size <= self.write_buffer_size {
      return Err(WebSocketError::MaxWriteBufferBelowWriteBuffer);
    }
    if self.close_timeout.is_zero() {
      return Err(WebSocketError::ZeroCloseTimeout);
    }
    Ok(())
  }

  /// Validates these settings and converts the frame, message and write
  /// bounds for a caller-owned Tokio Tungstenite handshake.
  ///
  /// Pass the result to the handshake before calling [`adapt_stream`].
  /// The managed driver enforces `close_timeout` separately.
  pub fn try_tungstenite(&self) -> Result<TungsteniteConfig, WebSocketError> {
    self.validate()?;
    Ok(self.tungstenite())
  }

  pub(crate) fn tungstenite(&self) -> TungsteniteConfig {
    TungsteniteConfig::default()
      .max_message_size(Some(self.max_message_size))
      .max_frame_size(Some(self.max_frame_size))
      .write_buffer_size(self.write_buffer_size)
      .max_write_buffer_size(self.max_write_buffer_size)
  }
}

/// Normal terminal outcome from a remote WebSocket close frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WebSocketClose {
  /// RFC 6455 normal closure (1000).
  Normal,
}

fn classify_close(close: Option<(u16, &str)>) -> Result<WebSocketClose, ConnectionError> {
  match close {
    Some((1000, _)) => Ok(WebSocketClose::Normal),
    Some((code, reason)) => Err(ConnectionError::RemoteClose {
      code,
      reason: reason.to_owned(),
    }),
    None => Err(missing_close()),
  }
}

fn missing_close() -> ConnectionError {
  ConnectionError::RemoteClosed(Some("transport ended before a normal close frame".into()))
}

fn session_error(error: ConnectionError) -> WebSocketError {
  match error {
    ConnectionError::RemoteClose { code, reason } => WebSocketError::RemoteClose {
      code: Some(code),
      reason,
    },
    ConnectionError::RemoteClosed(reason) => WebSocketError::RemoteClose {
      code: None,
      reason: reason.unwrap_or_else(|| "peer omitted close details".into()),
    },
    error => WebSocketError::Transport(error.to_string()),
  }
}

fn write_error(error: tokio_tungstenite::tungstenite::Error) -> ConnectionError {
  ConnectionError::Write(error.to_string())
}

/// Drives a local close future until the peer completes it or the configured
/// deadline forces the transport to be released.
pub(crate) async fn bounded_close<F, T>(close_timeout: Duration, close: F) -> bool
where
  F: Future<Output = T>,
{
  tokio::time::timeout(close_timeout, close).await.is_ok()
}

/// Adapts the native tungstenite socket at the sole frame/control/terminal
/// boundary used by both cold and managed construction.
pub(crate) fn adapt_native(socket: WebSocketStream<MaybeTlsStream<TcpStream>>) -> BoxTransport {
  adapt_stream(socket)
}

/// Wraps an established Tokio Tungstenite stream for a
/// [`TransportConnector`](crate::transport::TransportConnector).
///
/// The caller controls the handshake and TLS configuration. Use
/// [`WebSocketConfig::try_tungstenite`] to apply the driver's limits before
/// the handshake. The returned transport uses the same data frames, control
/// flushing and close handling as [`ColdWebSocket`].
pub fn adapt_stream<S>(socket: WebSocketStream<S>) -> BoxTransport
where
  S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
  Box::pin(NativeTransport {
    socket,
    finished: false,
    flush_control: false,
  })
}

struct NativeTransport<S> {
  socket: WebSocketStream<S>,
  finished: bool,
  flush_control: bool,
}

impl<S> Stream for NativeTransport<S>
where
  S: AsyncRead + AsyncWrite + Unpin,
{
  type Item = Result<SocketFrame, ConnectionError>;

  fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
    if self.finished {
      return Poll::Ready(None);
    }
    loop {
      if self.flush_control {
        // Tungstenite queues a pong on read. Finish the flush before polling
        // another read, even when the write initially hit backpressure.
        if let Err(error) = std::task::ready!(self.as_mut().poll_flush(cx)) {
          self.finished = true;
          return Poll::Ready(Some(Err(error)));
        }
        self.flush_control = false;
      }
      let frame = match std::task::ready!(Pin::new(&mut self.socket).poll_next(cx)) {
        Some(Ok(Message::Text(text))) => Ok(SocketFrame::Text(text.to_string())),
        Some(Ok(Message::Binary(bytes))) => Ok(SocketFrame::Binary(bytes.to_vec())),
        Some(Ok(Message::Close(frame))) => {
          self.finished = true;
          let close = frame
            .as_ref()
            .map(|frame| (u16::from(frame.code), frame.reason.as_ref()));
          return Poll::Ready(classify_close(close).err().map(Err));
        }
        Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_))) => {
          self.flush_control = true;
          continue;
        }
        Some(Err(error)) => Err(ConnectionError::Read(error.to_string())),
        None => Err(missing_close()),
      };
      self.finished = frame.is_err();
      return Poll::Ready(Some(frame));
    }
  }
}

impl<S> Sink<SocketFrame> for NativeTransport<S>
where
  S: AsyncRead + AsyncWrite + Unpin,
{
  type Error = ConnectionError;

  fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
    Pin::new(&mut self.socket)
      .poll_ready(cx)
      .map_err(write_error)
  }

  fn start_send(mut self: Pin<&mut Self>, item: SocketFrame) -> Result<(), Self::Error> {
    let message = match item {
      SocketFrame::Text(text) => Message::Text(text.into()),
      SocketFrame::Binary(bytes) => Message::Binary(bytes.into()),
    };
    Pin::new(&mut self.socket)
      .start_send(message)
      .map_err(write_error)
  }

  fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
    Pin::new(&mut self.socket)
      .poll_flush(cx)
      .map_err(write_error)
  }

  fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
    Pin::new(&mut self.socket)
      .poll_close(cx)
      .map_err(write_error)
  }
}

/// An inert, validated specification for one finite physical WebSocket.
#[derive(Clone)]
pub struct ColdWebSocket {
  endpoint: Arc<str>,
  config: WebSocketConfig,
}

impl ColdWebSocket {
  /// Validates a WebSocket endpoint without opening a connection.
  pub fn new(endpoint: impl Into<Arc<str>>) -> Result<Self, WebSocketError> {
    Self::with_config(endpoint, WebSocketConfig::default())
  }

  /// Builds an inert session specification with validated protocol bounds.
  pub fn with_config(
    endpoint: impl Into<Arc<str>>,
    config: WebSocketConfig,
  ) -> Result<Self, WebSocketError> {
    config.validate()?;
    let endpoint = endpoint.into();
    let request = endpoint
      .as_ref()
      .into_client_request()
      .map_err(|error| WebSocketError::InvalidEndpoint(error.to_string()))?;
    match request.uri().scheme_str() {
      Some("ws" | "wss") => Ok(Self { endpoint, config }),
      _ => Err(WebSocketError::InvalidEndpoint(
        "endpoint scheme must be ws or wss".into(),
      )),
    }
  }

  pub(crate) async fn connect(&self) -> Result<BoxTransport, WebSocketError> {
    let (socket, _) = connect_async_with_config(
      self.endpoint.as_ref(),
      Some(self.config.tungstenite()),
      false,
    )
    .await
    .map_err(|error| WebSocketError::Connect(error.to_string()))?;
    Ok(adapt_native(socket))
  }

  pub async fn connect_to(&self, addresses: &[SocketAddr]) -> Result<BoxTransport, WebSocketError> {
    // Dial only the caller's checked addresses. The original authority remains
    // the HTTP Host and TLS server name throughout the handshake.
    let tcp = TcpStream::connect(addresses)
      .await
      .map_err(|error| WebSocketError::Connect(error.to_string()))?;
    let (socket, _) = client_async_tls_with_config(
      self.endpoint.as_ref(),
      tcp,
      Some(self.config.tungstenite()),
      None,
    )
    .await
    .map_err(|error| WebSocketError::Connect(error.to_string()))?;
    Ok(adapt_native(socket))
  }

  /// Creates a cold session stream; the handshake starts on first poll.
  pub fn session(&self) -> BoxStream<Result<WebSocketFrame, WebSocketError>> {
    let spec = self.clone();
    Box::pin(async_stream::try_stream! {
      let mut transport = spec.connect().await?;
      let terminal = loop {
        match transport.next().await {
          Some(Ok(SocketFrame::Text(text))) => yield WebSocketFrame::Text(text),
          Some(Ok(SocketFrame::Binary(bytes))) => yield WebSocketFrame::Binary(bytes),
          Some(Err(error)) => break Err(session_error(error)),
          None => break Ok(()),
        }
      };
      // Flush the peer's close reply before letting the stream terminate.
      let _ = bounded_close(spec.config.close_timeout, transport.close()).await;
      terminal?;
    })
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use futures_util::FutureExt;
  use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
  use tokio::net::TcpListener;
  use tokio::time::timeout;
  use tokio_tungstenite::accept_async;
  use tokio_tungstenite::tungstenite::protocol::{CloseFrame, Role, frame::coding::CloseCode};

  #[tokio::test]
  async fn pinned_connection_preserves_endpoint_authority_without_a_second_lookup() {
    let spec = ColdWebSocket::new("ws://checked.invalid:8818/inbox?kind=1").unwrap();
    let empty = spec.connect_to(&[]).await.err().unwrap();
    assert!(
      empty
        .to_string()
        .starts_with("WebSocket connection failed: ")
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addresses = [listener.local_addr().unwrap()];
    let inspect = async {
      let (tcp, _) = listener.accept().await.unwrap();
      let mut lines = BufReader::new(tcp).lines();
      assert_eq!(
        lines.next_line().await.unwrap().unwrap(),
        "GET /inbox?kind=1 HTTP/1.1"
      );
      let mut headers = Vec::new();
      loop {
        let header = lines.next_line().await.unwrap().expect("handshake header");
        if header.is_empty() {
          break;
        }
        headers.push(header.to_ascii_lowercase());
      }
      assert!(headers.contains(&"host: checked.invalid:8818".to_owned()));
      lines
        .get_mut()
        .get_mut()
        .write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n")
        .await
        .unwrap();
    };
    let ((), refused) = tokio::join!(inspect, spec.connect_to(&addresses));
    let error = refused.err().unwrap().to_string();
    assert!(error.starts_with("WebSocket connection failed: "));
    assert!(error.contains("403"));
    let peer = async {
      let (tcp, _) = listener.accept().await.unwrap();
      let mut server = accept_async(tcp).await.unwrap();
      server.send(Message::Text("ready".into())).await.unwrap();
    };
    let ((), client) = tokio::join!(peer, spec.connect_to(&addresses));
    assert_eq!(
      client.unwrap().next().await,
      Some(Ok(SocketFrame::Text("ready".into())))
    );
  }

  #[test]
  fn invalid_endpoints_fail_before_connector_or_transport_allocation() {
    for endpoint in ["not a url", "http://example.test", "ftp://example.test"] {
      let error = ColdWebSocket::new(endpoint).err().unwrap();
      assert!(
        error
          .to_string()
          .starts_with("invalid WebSocket endpoint: ")
      );
    }
  }

  #[test]
  fn websocket_limits_and_close_timeout_are_validated() {
    let config = WebSocketConfig::default();
    let native = config.tungstenite();
    assert_eq!(native.max_message_size, Some(config.max_message_size));
    assert_eq!(native.max_frame_size, Some(config.max_frame_size));
    assert_eq!(native.write_buffer_size, config.write_buffer_size);
    assert_eq!(native.max_write_buffer_size, config.max_write_buffer_size);
    assert_eq!(config.validate(), Ok(()));
    let errors = [
      WebSocketError::ZeroMaxMessageSize,
      WebSocketError::ZeroMaxFrameSize,
      WebSocketError::ZeroWriteBufferSize,
      WebSocketError::MaxWriteBufferBelowWriteBuffer,
      WebSocketError::ZeroCloseTimeout,
    ];
    for (error, field) in errors.into_iter().zip([
      "message size",
      "frame size",
      "write buffer size",
      "maximum WebSocket write buffer",
      "close timeout",
    ]) {
      assert!(error.to_string().contains(field));
    }
  }

  #[test]
  fn maximum_write_buffer_must_have_room_beyond_the_flush_threshold() {
    let mut config = WebSocketConfig::default();
    config.max_write_buffer_size = config.write_buffer_size;
    assert_eq!(
      ColdWebSocket::with_config("ws://localhost", config.clone()).err(),
      Some(WebSocketError::MaxWriteBufferBelowWriteBuffer)
    );
    config.max_write_buffer_size += 1;
    assert!(ColdWebSocket::with_config("ws://localhost", config).is_ok());
  }

  #[test]
  fn only_normal_close_completes_without_error() {
    assert_eq!(
      classify_close(Some((1000, "done"))),
      Ok(WebSocketClose::Normal)
    );
    for code in [1001, 1002, 1003, 1007, 1008, 1009, 1011, 1006] {
      let cause = classify_close(Some((code, "peer reason"))).unwrap_err();
      assert_eq!(
        cause,
        ConnectionError::RemoteClose {
          code,
          reason: "peer reason".into()
        }
      );
      let error = session_error(cause);
      assert!(error.to_string().contains(&code.to_string()));
      assert!(error.to_string().contains("peer reason"));
    }
    assert_eq!(classify_close(None), Err(missing_close()));
    assert_eq!(
      session_error(ConnectionError::RemoteClosed(None)),
      WebSocketError::RemoteClose {
        code: None,
        reason: "peer omitted close details".into()
      }
    );
  }

  fn close(code: CloseCode, reason: &'static str) -> Message {
    Message::Close(Some(CloseFrame {
      code,
      reason: reason.into(),
    }))
  }

  async fn peer() -> (String, TcpListener) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    (format!("ws://{}", listener.local_addr().unwrap()), listener)
  }

  #[tokio::test]
  async fn cold_sessions_connect_only_on_poll_and_close_independently() {
    let (url, listener) = peer().await;
    let spec = ColdWebSocket::new(url).unwrap();
    let first = spec.session();
    let second = spec.session();
    assert!(listener.accept().now_or_never().is_none());
    let server = tokio::spawn(async move {
      for number in [1, 2] {
        let mut socket = accept_async(listener.accept().await.unwrap().0)
          .await
          .unwrap();
        socket
          .send(Message::Text(format!("hello {number}").into()))
          .await
          .unwrap();
        socket
          .send(Message::Binary(vec![number].into()))
          .await
          .unwrap();
        let done = close(CloseCode::Normal, "done");
        socket.send(done.clone()).await.unwrap();
        assert_eq!(socket.next().await.unwrap().unwrap(), done);
      }
    });
    for (mut session, number) in [(first, 1), (second, 2)] {
      assert_eq!(
        session.next().await,
        Some(Ok(WebSocketFrame::Text(format!("hello {number}"))))
      );
      assert_eq!(
        session.next().await,
        Some(Ok(WebSocketFrame::Binary(vec![number])))
      );
      assert_eq!(session.next().await, None);
      assert_eq!(session.next().await, None);
    }
    timeout(Duration::from_secs(5), server)
      .await
      .unwrap()
      .unwrap();
  }

  #[tokio::test]
  async fn cold_sessions_preserve_peer_errors_and_handshake_failures() {
    let (url, listener) = peer().await;
    let server = tokio::spawn(async move {
      let (mut socket, _) = listener.accept().await.unwrap();
      socket
        .write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n")
        .await
        .unwrap();
      drop(socket);
      for message in [
        close(CloseCode::Policy, "no access"),
        Message::Close(None),
        Message::Text("too big".into()),
      ] {
        let mut socket = accept_async(listener.accept().await.unwrap().0)
          .await
          .unwrap();
        socket.send(message).await.unwrap();
      }
    });
    let spec = ColdWebSocket::with_config(
      url,
      WebSocketConfig {
        max_message_size: 4,
        ..Default::default()
      },
    )
    .unwrap();
    let error = spec.session().next().await.unwrap().unwrap_err();
    assert!(
      error
        .to_string()
        .starts_with("WebSocket connection failed: ")
    );
    for expected in [
      WebSocketError::RemoteClose {
        code: Some(1008),
        reason: "no access".into(),
      },
      session_error(missing_close()),
    ] {
      let mut session = spec.session();
      assert_eq!(session.next().await, Some(Err(expected)));
      assert_eq!(session.next().await, None);
    }
    let mut session = spec.session();
    let error = session.next().await.unwrap().unwrap_err();
    assert!(
      error
        .to_string()
        .starts_with("WebSocket transport failed: socket read failed: ")
    );
    assert_eq!(session.next().await, None);
    server.await.unwrap();
  }

  async fn sockets() -> (BoxTransport, WebSocketStream<tokio::io::DuplexStream>) {
    let (client, server) = tokio::io::duplex(1024);
    let client = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
    let server = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
    (adapt_stream(client), server)
  }

  #[tokio::test(start_paused = true)]
  async fn managed_peer_control_and_close_handshake() {
    let (mut client, mut server) = sockets().await;
    for (frame, expected) in [
      (
        SocketFrame::Text("hello".into()),
        Message::Text("hello".into()),
      ),
      (
        SocketFrame::Binary(vec![5]),
        Message::Binary(vec![5].into()),
      ),
    ] {
      client.send(frame.clone()).await.unwrap();
      assert_eq!(server.next().await.unwrap().unwrap(), expected);
      server.send(expected).await.unwrap();
      assert_eq!(client.next().await, Some(Ok(frame)));
    }
    server.send(Message::Ping(vec![1, 2].into())).await.unwrap();
    server.send(Message::Pong(vec![3].into())).await.unwrap();
    server.send(Message::Text("response".into())).await.unwrap();
    assert_eq!(
      client.next().await,
      Some(Ok(SocketFrame::Text("response".into())))
    );
    assert_eq!(
      server.next().await.unwrap().unwrap(),
      Message::Pong(vec![1, 2].into())
    );
    let done = close(CloseCode::Normal, "done");
    server.send(done.clone()).await.unwrap();
    assert_eq!(client.next().await, None);
    assert_eq!(client.next().await, None);
    assert!(bounded_close(Duration::from_secs(1), client.close()).await);
    assert_eq!(server.next().await.unwrap().unwrap(), done);
  }

  #[tokio::test]
  async fn a_partially_flushed_pong_is_resumed_before_reading_data() {
    // A masked pong is four bytes larger than the unmasked ping. This pipe
    // lets the ping fit while forcing a pending write for its reply.
    let (client, server) = tokio::io::duplex(8);
    let mut client =
      adapt_stream(WebSocketStream::from_raw_socket(client, Role::Client, None).await);
    let mut server = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
    let nonce = vec![1, 2, 3, 4, 5];
    server
      .send(Message::Ping(nonce.clone().into()))
      .await
      .unwrap();
    assert!(client.next().now_or_never().is_none());
    let read = async {
      assert_eq!(
        server.next().await.unwrap().unwrap(),
        Message::Pong(nonce.into())
      );
      server.send(Message::Text("next".into())).await.unwrap();
    };
    let ((), item) = tokio::join!(read, client.next());
    assert_eq!(item, Some(Ok(SocketFrame::Text("next".into()))));
  }

  #[tokio::test]
  async fn a_disappearing_peer_reports_one_error_and_rejects_writes() {
    let (mut client, mut server) = sockets().await;
    server.send(Message::Ping(vec![2].into())).await.unwrap();
    drop(server);
    let error = client.next().await.unwrap().unwrap_err();
    assert!(error.to_string().starts_with("socket write failed: "));
    assert_eq!(client.next().await, None);
    let (mut client, server) = sockets().await;
    drop(server);
    assert!(
      client
        .send(SocketFrame::Text("hello".into()))
        .await
        .is_err()
    );
    assert!(client.close().await.is_err());
  }

  #[tokio::test]
  async fn already_exhausted_transport_cannot_claim_a_clean_close() {
    let (client, server) = tokio::io::duplex(1024);
    let mut raw = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
    drop(server);
    assert!(raw.next().await.unwrap().is_err());
    let mut client = adapt_stream(raw);
    assert_eq!(client.next().await, Some(Err(missing_close())));
    assert_eq!(client.next().await, None);
  }

  #[tokio::test(start_paused = true)]
  async fn silent_peer_is_released_at_close_timeout() {
    let close = tokio::spawn(bounded_close(
      Duration::from_secs(5),
      std::future::pending::<()>(),
    ));
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(4)).await;
    assert!(!close.is_finished());
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(!close.await.unwrap());
  }
}
