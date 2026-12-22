use std::collections::VecDeque;
use std::convert::Infallible;
use std::sync::Arc;

use futures_util::{FutureExt, Stream, StreamExt};
use rx_rust::observable::boxed_observable::SendCloneableBoxedObservable;
use rx_rust::observable::stream::{Latest, StreamBuffer};
use rx_rust::operators::creating::{
  defer::Defer, from_stream::FromStream, from_try_stream::FromTryStream,
};
use rx_rust::thread_mode::Shared;

use crate::streams::{BoxStream, Capacity, OperationSpec, Source, StreamError};

pub use rx_rust;
pub mod observable;
pub use rx_rust::observable::ObservableExt;
pub use rx_rust::observer::{Flow, Observer, Termination};
pub use rx_rust::scheduler::runtime::tokio::TokioScheduler;

pub type Rx<T, E = Infallible> =
  SendCloneableBoxedObservable<'static, 'static, 'static, T, E, Shared>;
pub type Observable<T, E = Infallible> = Rx<T, E>;
pub type Subject<T, E = Infallible> =
  rx_rust::subject::publish_subject::PublishSubject<'static, T, E, Shared>;
pub type BehaviorSubject<T, E = Infallible> =
  rx_rust::subject::behavior_subject::BehaviorSubject<'static, T, E, Shared>;
pub type ReplaySubject<T, E = Infallible> =
  rx_rust::subject::replay_subject::ReplaySubject<'static, T, E, Shared>;

pub fn cold<T, F, S>(factory: F) -> Rx<T>
where
  T: Send + 'static,
  S: Stream<Item = T> + Send + 'static,
  F: Fn() -> S + Send + Sync + 'static,
{
  let factory = Arc::new(factory);
  Defer::new(move || FromStream::new(factory(), TokioScheduler::current())).into_cloneable_boxed()
}

pub fn try_cold<T, E, F, S>(factory: F) -> Rx<T, E>
where
  T: Send + 'static,
  E: Send + 'static,
  S: Stream<Item = Result<T, E>> + Send + 'static,
  F: Fn() -> S + Send + Sync + 'static,
{
  let factory = Arc::new(factory);
  Defer::new(move || FromTryStream::new(factory(), TokioScheduler::current()))
    .into_cloneable_boxed()
}

pub fn from_operation<T, E, L>(spec: OperationSpec<T, E, L>) -> Rx<T, E>
where
  T: Send + 'static,
  E: Send + 'static,
  L: Send + 'static,
{
  try_cold(move || primed(spec.activate()))
}

pub fn from_source<S: Source>(source: S) -> Rx<S::Event> {
  cold(move || primed(source.events()))
}

// Attach to hot inputs before subscribe returns. Peek stores a ready first
// item, while a pending stream registers the consumer's waker on its next poll.
pub(crate) fn primed<T: Send + 'static>(
  source: impl Stream<Item = T> + Send + 'static,
) -> BoxStream<T> {
  let mut input = Box::pin(source.peekable());
  let _ = input.as_mut().peek().now_or_never();
  input
}

pub fn share_replay<T, E>(source: Rx<T, E>, buffer_size: usize, ref_count: bool) -> Rx<T, E>
where
  T: Clone + Send + 'static,
  E: Clone + Send + 'static,
{
  // RxJS keeps a completed cache, retries after errors, and only disconnects a
  // still-running source at zero subscribers when explicitly reference counted.
  source
    .replay(Some(buffer_size.max(1)))
    .reset_on_complete(false)
    .ref_count()
    .reset_on_ref_count_zero(ref_count)
    .into_cloneable_boxed()
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DeliveryError<E> {
  #[error("subscriber lagged and missed {missed} values")]
  Lagged { missed: u64 },
  #[error("{0}")]
  Source(E),
}

struct LagBuffer<T> {
  items: VecDeque<T>,
  capacity: Capacity,
  missed: u64,
}

impl<T> LagBuffer<T> {
  fn new(capacity: Capacity) -> Self {
    Self {
      items: VecDeque::new(),
      capacity,
      missed: 0,
    }
  }
}

impl<T> StreamBuffer<T> for LagBuffer<T> {
  type Item = Result<T, StreamError>;

  fn push(&mut self, item: T) -> Option<T> {
    let evicted = if self.items.len() == self.capacity.get() {
      self.missed = self.missed.saturating_add(1);
      self.items.pop_front()
    } else {
      None
    };
    self.items.push_back(item);
    // rx-rust drops evicted values outside the stream's lock.
    evicted
  }

  fn pop(&mut self) -> Option<Self::Item> {
    if self.missed != 0 {
      Some(Err(StreamError::Lagged {
        missed: std::mem::take(&mut self.missed),
      }))
    } else {
      self.items.pop_front().map(Ok)
    }
  }
}

pub fn bounded<T: Send + 'static>(
  source: Rx<T>,
  capacity: Capacity,
) -> BoxStream<Result<T, StreamError>> {
  Box::pin(source.into_stream_with_buffer(LagBuffer::new(capacity)))
}

pub fn try_bounded<T: Send + 'static, E: Send + 'static>(
  source: Rx<T, E>,
  capacity: Capacity,
) -> BoxStream<Result<T, DeliveryError<E>>> {
  Box::pin(
    source
      .into_try_stream_with_buffer(LagBuffer::new(capacity))
      .map(|item| match item {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(StreamError::Lagged { missed })) => Err(DeliveryError::Lagged { missed }),
        Err(error) => Err(DeliveryError::Source(error)),
      }),
  )
}

pub fn latest<T: Send + 'static>(source: Rx<T>) -> BoxStream<T> {
  Box::pin(source.into_stream_with_buffer(Latest::new()))
}

mod events;
pub use events::*;

mod operators;
pub use operators::*;

pub type Subscription = rx_rust::disposable::dispose_on_drop::DisposeOnDrop<
  rx_rust::disposable::boxed_disposal::SendBoxedDisposal<'static>,
>;

#[cfg(test)]
mod tests;

mod branches;
pub use branches::*;

mod router;
pub use router::*;
