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
