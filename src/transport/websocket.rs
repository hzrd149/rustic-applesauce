//! Cold, finite WebSocket session specifications.

#[cfg(test)]
mod tests {
  use super::{ColdWebSocket, WebSocketError};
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
}
