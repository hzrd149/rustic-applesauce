//! Cold, finite WebSocket session specifications.

use crate::streams::BoxStream;
use futures_util::StreamExt;
use std::fmt;
use std::sync::Arc;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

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
}

impl fmt::Display for WebSocketError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::InvalidEndpoint(error) => write!(f, "invalid WebSocket endpoint: {error}"),
      Self::Connect(error) => write!(f, "WebSocket connection failed: {error}"),
      Self::Transport(error) => write!(f, "WebSocket transport failed: {error}"),
    }
  }
}

impl std::error::Error for WebSocketError {}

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
}

impl ColdWebSocket {
  /// Validates a WebSocket endpoint without opening a connection.
  pub fn new(endpoint: impl Into<Arc<str>>) -> Result<Self, WebSocketError> {
    Self::build(endpoint.into(), Connector::Native)
  }

  fn build(endpoint: Arc<str>, connector: Connector) -> Result<Self, WebSocketError> {
    let request = endpoint
      .as_ref()
      .into_client_request()
      .map_err(|error| WebSocketError::InvalidEndpoint(error.to_string()))?;
    match request.uri().scheme_str() {
      Some("ws" | "wss") => Ok(Self {
        endpoint,
        connector,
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
    Box::pin(async_stream::stream! {
      #[cfg(test)]
      if let Connector::Counter(calls) = &connector {
        use std::sync::atomic::Ordering;
        calls.fetch_add(1, Ordering::SeqCst);
        std::future::pending::<()>().await;
      }
      if matches!(connector, Connector::Native) {
        let (mut socket, _) = match connect_async(endpoint.as_ref()).await {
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
            Ok(Message::Close(_)) => return,
            Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_)) => {}
            Err(error) => {
              yield Err(WebSocketError::Transport(error.to_string()));
              return;
            }
          }
        }
      }
    })
  }

  #[cfg(test)]
  fn new_for_test(
    endpoint: impl Into<Arc<str>>,
    calls: Arc<std::sync::atomic::AtomicUsize>,
  ) -> Result<Self, WebSocketError> {
    Self::build(endpoint.into(), Connector::Counter(calls))
  }
}

#[cfg(test)]
mod tests {
  use super::{ColdWebSocket, WebSocketClose, WebSocketConfig, WebSocketError, classify_close};
  use std::sync::Arc;
  use std::sync::atomic::{AtomicUsize, Ordering};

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
    assert_eq!(classify_close(Some((1000, "done"))), Ok(WebSocketClose::Normal));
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
}
