//! Write-half and duplex stream primitives.

use super::Source;
use futures_util::future::BoxFuture;
use std::fmt;

/// The write half of a shared sink: accepts values from any number of holders.
///
/// Implementors are cheap, cloneable *handles*. Sending does not itself perform
/// the work — it hands the value to whatever driver owns the far end.
pub trait Sender: Clone + Send + Sync + 'static {
  /// Values accepted by this sink.
  type Outbound: Clone + Send + 'static;

  /// Queues a value, waiting for capacity or readiness as needed.
  fn send(&self, value: Self::Outbound) -> BoxFuture<'static, Result<(), SendError>>;

  /// Attempts to queue a value immediately, failing rather than waiting.
  fn try_send(&self, value: Self::Outbound) -> Result<(), SendError>;
}

/// Both halves of one shared, bidirectional feed, plus the ability to stop it.
///
/// A `Duplex` is a handle, not the work itself: it is inert until some explicit
/// [`Driver`](super::Driver) future is polled by the application. The two halves
/// are independent — [`Source::events`] can be used without ever sending, and
/// [`Sender::send`] without ever subscribing.
pub trait Duplex: Source + Sender {
  /// Permanently stops this feed and its driver.
  fn shutdown(&self);
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// Failure to enqueue or deliver a socket value.
pub enum SendError {
  NotOpen,
  Stale,
  Stopped,
  Failed(String),
}

impl fmt::Display for SendError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::NotOpen => f.write_str("socket is not open"),
      Self::Stale => f.write_str("socket connection changed before the write"),
      Self::Stopped => f.write_str("socket driver stopped"),
      Self::Failed(error) => f.write_str(error),
    }
  }
}

impl std::error::Error for SendError {}

#[cfg(test)]
mod tests {
  use super::SendError;

  #[test]
  fn send_errors_identify_the_failure_and_preserve_backend_details() {
    assert_eq!(SendError::NotOpen.to_string(), "socket is not open");
    assert_eq!(
      SendError::Stale.to_string(),
      "socket connection changed before the write"
    );
    assert_eq!(SendError::Stopped.to_string(), "socket driver stopped");
    assert_eq!(
      SendError::Failed("peer reset".into()).to_string(),
      "peer reset"
    );
  }
}
