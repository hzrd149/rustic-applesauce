//! Read-only stream primitives.

use futures_util::Stream;
use std::fmt;
use std::pin::Pin;

/// Heap-allocated, sendable stream used to erase a source's concrete type.
///
/// The rxjs `Observable<T>` this crate maps onto: a value you can subscribe to
/// exactly once, that yields `T` until it completes.
pub type BoxStream<T> = Pin<Box<dyn Stream<Item = T> + Send + 'static>>;

#[derive(Clone, Debug, PartialEq, Eq)]
/// Reports that a bounded event subscriber missed values.
///
/// Read-only views of a hot source are bounded: a slow consumer loses values
/// rather than stalling the producer or its other consumers. The loss is
/// reported in-band so a consumer can recover instead of silently diverging.
pub enum StreamError {
  Lagged { missed: u64 },
}

/// The read half of a shared source: hands out independent views of one feed.
///
/// Implementors are cheap, cloneable *handles*. Calling [`events`](Self::events)
/// does not start anything and does not consume the source — each call returns
/// a fresh view, and any number of them may be open at once.
pub trait Source: Clone + Send + Sync + 'static {
  /// Values emitted by this source.
  type Event: Clone + Send + 'static;

  /// Opens an independent view of this source's values.
  fn events(&self) -> BoxStream<Self::Event>;
}

impl fmt::Display for StreamError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Lagged { missed } => write!(f, "subscriber lagged and missed {missed} values"),
    }
  }
}

impl std::error::Error for StreamError {}

#[cfg(test)]
mod tests {
  use super::{AdmissionError, Capacity, CapacityError, StreamError, strict_on_lag};
  use futures_util::{StreamExt, stream};

  #[test]
  fn zero_capacity_is_rejected_without_panicking() {
    assert_eq!(Capacity::new(0), Err(CapacityError::Zero));
    assert_eq!(Capacity::new(1).map(Capacity::get), Ok(1));
  }

  #[test]
  fn producer_saturation_is_distinct_from_delivery_loss() {
    assert_eq!(AdmissionError::Saturated, AdmissionError::Saturated);
    assert_ne!(
      AdmissionError::Saturated.to_string(),
      StreamError::Lagged { missed: 1 }.to_string()
    );
  }

  #[tokio::test]
  async fn strict_adapter_yields_first_lag_then_fuses() {
    let input = stream::iter([
      Ok(1),
      Err(StreamError::Lagged { missed: 2 }),
      Ok(4),
    ]);
    let mut strict = strict_on_lag(input);

    assert_eq!(strict.next().await, Some(Ok(1)));
    assert_eq!(
      strict.next().await,
      Some(Err(StreamError::Lagged { missed: 2 }))
    );
    assert_eq!(strict.next().await, None);
    assert_eq!(strict.next().await, None);
  }
}
