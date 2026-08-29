//! Minimal observable store traits and sync-to-async adapters.

mod adapter;
mod backend;
mod change;
mod sync;

use crate::{Event, Filter};
use futures_util::{Future, Stream, StreamExt};
use std::sync::Arc;

pub use adapter::{AsyncStore, AsyncStoreError};
pub use backend::EventStoreBackend;
pub use change::{StoreChange, StoreInsertOutcome, evictions, inserts};
pub use sync::SyncStore;

/// Synchronous access to existing store state and its future changes.
pub trait SyncEventStore {
  type Error;
  type StreamError;
  type Changes: Stream<Item = Result<StoreChange, Self::StreamError>> + Send + 'static;

  fn get(&mut self, id: &str) -> Result<Option<Arc<Event>>, Self::Error>;
  fn query(&mut self, filters: &[Filter]) -> Result<Vec<Arc<Event>>, Self::Error>;
  fn len(&self) -> Result<usize, Self::Error>;
  /// Registers a listener before returning, so callers can subscribe then read.
  fn subscribe(&self) -> Self::Changes;

  fn is_empty(&self) -> Result<bool, Self::Error> {
    self.len().map(|len| len == 0)
  }
}

/// Synchronous mutation capability for an observable event store.
pub trait SyncEventStoreWrite: SyncEventStore {
  fn insert(&mut self, event: Arc<Event>) -> Result<StoreInsertOutcome, Self::Error>;
  fn remove(&mut self, id: &str) -> Result<Option<Arc<Event>>, Self::Error>;
}

/// Asynchronous access to existing store state and its future changes.
pub trait AsyncEventStore: Clone + Send + Sync + 'static {
  type Error;
  type StreamError;
  type Changes: Stream<Item = Result<StoreChange, Self::StreamError>> + Send + 'static;

  fn get(&self, id: &str) -> impl Future<Output = Result<Option<Arc<Event>>, Self::Error>> + Send;

  fn query(
    &self,
    filters: &[Filter],
  ) -> impl Future<Output = Result<Vec<Arc<Event>>, Self::Error>> + Send;

  fn len(&self) -> impl Future<Output = Result<usize, Self::Error>> + Send;

  /// Resolves after observation is established, so callers can subscribe then read.
  fn subscribe(&self) -> impl Future<Output = Result<Self::Changes, Self::Error>> + Send;

  fn is_empty(&self) -> impl Future<Output = Result<bool, Self::Error>> + Send {
    async move { self.len().await.map(|len| len == 0) }
  }
}

/// Asynchronous mutation capability for an observable event store.
pub trait AsyncEventStoreWrite: AsyncEventStore {
  fn insert(
    &self,
    event: Arc<Event>,
  ) -> impl Future<Output = Result<StoreInsertOutcome, Self::Error>> + Send;

  fn remove(
    &self,
    id: &str,
  ) -> impl Future<Output = Result<Option<Arc<Event>>, Self::Error>> + Send;
}

/// Inserts every event from a stream and resolves after the source completes.
pub async fn ingest<S, I>(store: S, events: I) -> Result<u64, S::Error>
where
  S: AsyncEventStoreWrite,
  I: Stream<Item = Event>,
{
  futures_util::pin_mut!(events);
  let mut count = 0;
  while let Some(event) = events.next().await {
    store.insert(Arc::new(event)).await?;
    count += 1;
  }
  Ok(count)
}
