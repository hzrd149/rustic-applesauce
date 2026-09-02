//! Cold, finite WebSocket session specifications.

use crate::streams::BoxStream;
use futures_util::SinkExt;
use futures_util::StreamExt;
use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tokio_tungstenite::connect_async_with_config;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig as TungsteniteConfig;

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
    if self.max_message_size == 0
      || self.max_frame_size == 0
      || self.write_buffer_size == 0
      || self.max_write_buffer_size < self.write_buffer_size
      || self.close_timeout.is_zero()
    {
      return Err(WebSocketError::InvalidEndpoint(
        "WebSocket sizes and close timeout must be non-zero and write bounds ordered".into(),
      ));
    }
    Ok(())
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

fn classify_close(close: Option<(u16, &str)>) -> Result<WebSocketClose, WebSocketError> {
  match close {
    Some((1000, _)) => Ok(WebSocketClose::Normal),
    Some((code, reason)) => Err(WebSocketError::RemoteClose {
      code: Some(code),
      reason: reason.to_owned(),
    }),
    None => Err(WebSocketError::RemoteClose {
      code: None,
      reason: "transport ended before a normal close frame".into(),
    }),
  }
}

/// Drives a local close future until the peer completes it or the configured
/// deadline forces the transport to be released.
pub(crate) async fn bounded_close<F, T>(close_timeout: Duration, close: F) -> bool
where
  F: Future<Output = T>,
{
  tokio::time::timeout(close_timeout, close).await.is_ok()
}

#[derive(Clone)]
enum Connector {
  Native,
  #[cfg(test)]
  Counter(Arc<std::sync::atomic::AtomicUsize>),
}

/// An inert, validated specification for one finite physical WebSocket.
#[derive(Clone)]
pub struct ColdWebSocket {
  endpoint: Arc<str>,
  connector: Connector,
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
    Self::build(endpoint.into(), Connector::Native, config)
  }

  fn build(
    endpoint: Arc<str>,
    connector: Connector,
    config: WebSocketConfig,
  ) -> Result<Self, WebSocketError> {
    let request = endpoint
      .as_ref()
      .into_client_request()
      .map_err(|error| WebSocketError::InvalidEndpoint(error.to_string()))?;
    match request.uri().scheme_str() {
      Some("ws" | "wss") => Ok(Self {
        endpoint,
        connector,
        config,
      }),
      _ => Err(WebSocketError::InvalidEndpoint(
        "endpoint scheme must be ws or wss".into(),
      )),
    }
  }

  /// Creates a cold session stream; the handshake starts on first poll.
  pub fn session(&self) -> BoxStream<Result<WebSocketFrame, WebSocketError>> {
    let endpoint = Arc::clone(&self.endpoint);
    let connector = self.connector.clone();
    let config = self.config.clone();
    Box::pin(async_stream::stream! {
      #[cfg(test)]
      if let Connector::Counter(calls) = &connector {
        use std::sync::atomic::Ordering;
        calls.fetch_add(1, Ordering::SeqCst);
        std::future::pending::<()>().await;
      }
      if matches!(connector, Connector::Native) {
        let request = endpoint.as_ref().into_client_request().expect("endpoint was validated");
        let (mut socket, _) = match connect_async_with_config(request, Some(config.tungstenite()), false).await {
          Ok(value) => value,
          Err(error) => {
            yield Err(WebSocketError::Connect(error.to_string()));
            return;
          }
        };
        while let Some(message) = socket.next().await {
          match message {
            Ok(Message::Text(text)) => yield Ok(WebSocketFrame::Text(text.to_string())),
            Ok(Message::Binary(bytes)) => yield Ok(WebSocketFrame::Binary(bytes.to_vec())),
            Ok(Message::Close(frame)) => {
              let result = classify_close(frame.as_ref().map(|frame| (u16::from(frame.code), frame.reason.as_ref())));
              if let Err(error) = result { yield Err(error); }
              return;
            }
            Ok(Message::Ping(_) | Message::Pong(_)) => {
              if let Err(error) = socket.flush().await {
                yield Err(WebSocketError::Transport(error.to_string()));
                return;
              }
            }
            Ok(Message::Frame(_)) => {}
            Err(error) => {
              yield Err(WebSocketError::Transport(error.to_string()));
              return;
            }
          }
        }
        yield Err(classify_close(None).unwrap_err());
      }
    })
  }

  #[cfg(test)]
  fn new_for_test(
    endpoint: impl Into<Arc<str>>,
    calls: Arc<std::sync::atomic::AtomicUsize>,
  ) -> Result<Self, WebSocketError> {
    Self::build(
      endpoint.into(),
      Connector::Counter(calls),
      WebSocketConfig::default(),
    )
  }
}

#[cfg(test)]
mod tests {
  use super::{
    ColdWebSocket, WebSocketClose, WebSocketConfig, WebSocketError, bounded_close, classify_close,
  };
  use std::sync::Arc;
  use std::sync::atomic::{AtomicUsize, Ordering};
  use std::time::Duration;

  #[test]
  fn invalid_endpoints_fail_before_connector_or_transport_allocation() {
    let calls = Arc::new(AtomicUsize::new(0));
    for endpoint in ["not a url", "http://example.test", "ftp://example.test"] {
      assert!(matches!(
        ColdWebSocket::new_for_test(endpoint, Arc::clone(&calls)),
        Err(WebSocketError::InvalidEndpoint(_))
      ));
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0);
  }

  #[test]
  fn websocket_limits_and_close_timeout_are_validated() {
    let config = WebSocketConfig::default();
    assert!(config.max_message_size > 0);
    assert!(config.max_frame_size > 0);
    assert!(config.write_buffer_size > 0);
    assert!(!config.close_timeout.is_zero());

    let mut invalid = config;
    invalid.max_message_size = 0;
    assert!(invalid.validate().is_err());
  }

  #[test]
  fn only_normal_close_completes_without_error() {
    assert_eq!(
      classify_close(Some((1000, "done"))),
      Ok(WebSocketClose::Normal)
    );
    for code in [1001, 1002, 1003, 1007, 1008, 1009, 1011, 1006] {
      assert!(matches!(
        classify_close(Some((code, "peer reason"))),
        Err(WebSocketError::RemoteClose { code: Some(actual), reason })
          if actual == code && reason == "peer reason"
      ));
    }
    assert!(matches!(
      classify_close(None),
      Err(WebSocketError::RemoteClose { code: None, .. })
    ));
  }

  #[tokio::test(start_paused = true)]
  async fn managed_peer_control_and_close_handshake() {
    assert_eq!(
      classify_close(Some((1000, "done"))),
      Ok(WebSocketClose::Normal)
    );
    assert!(matches!(
      classify_close(Some((1008, "policy"))),
      Err(WebSocketError::RemoteClose { code: Some(1008), reason }) if reason == "policy"
    ));
    assert!(bounded_close(Duration::from_secs(5), async { true }).await);
  }

  #[tokio::test(start_paused = true)]
  async fn silent_peer_is_released_at_close_timeout() {
    let close = tokio::spawn(bounded_close(
      Duration::from_secs(5),
      std::future::pending::<()>(),
    ));
    tokio::time::advance(Duration::from_secs(4)).await;
    assert!(!close.is_finished());
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(!close.await.unwrap());
  }
}
