use super::{
  EventStoreBackend, StoreChange, StoreInsertOutcome, SyncEventStore, SyncEventStoreWrite,
};
use crate::{Event, Filter};
use std::sync::Arc;
use tokio::sync::broadcast;
use tokio_stream::wrappers::BroadcastStream;

/// Adds ordered insert and eviction streams to a synchronous storage backend.
pub struct SyncStore<B> {
  backend: B,
  changes: broadcast::Sender<StoreChange>,
}

impl<B> SyncStore<B> {
  pub fn new(backend: B, change_capacity: usize) -> Self {
    assert!(change_capacity > 0, "change capacity must be non-zero");
    let (changes, _) = broadcast::channel(change_capacity);
    Self { backend, changes }
  }

  pub fn backend(&self) -> &B {
    &self.backend
  }

  pub fn into_backend(self) -> B {
    self.backend
  }
}

impl<B> SyncEventStore for SyncStore<B>
where
  B: EventStoreBackend,
{
  type Error = B::Error;
  type StreamError = tokio_stream::wrappers::errors::BroadcastStreamRecvError;
  type Changes = BroadcastStream<StoreChange>;

  fn get(&mut self, id: &str) -> Result<Option<Arc<Event>>, Self::Error> {
    self.backend.get(id)
  }

  fn query(&mut self, filters: &[Filter]) -> Result<Vec<Arc<Event>>, Self::Error> {
    self.backend.query(filters)
  }

  fn len(&self) -> Result<usize, Self::Error> {
    self.backend.len()
  }

  fn subscribe(&self) -> Self::Changes {
    BroadcastStream::new(self.changes.subscribe())
  }
}

impl<B> SyncEventStoreWrite for SyncStore<B>
where
  B: EventStoreBackend,
{
  fn insert(&mut self, event: Arc<Event>) -> Result<StoreInsertOutcome, Self::Error> {
    let outcome = self.backend.insert(event)?;
    if let StoreInsertOutcome::Inserted { event, evicted } = &outcome {
      let _ = self.changes.send(StoreChange::Inserted(event.clone()));
      for event in evicted {
        let _ = self.changes.send(StoreChange::Evicted(event.clone()));
      }
    }
    Ok(outcome)
  }

  fn remove(&mut self, id: &str) -> Result<Option<Arc<Event>>, Self::Error> {
    let removed = self.backend.remove(id)?;
    if let Some(event) = &removed {
      let _ = self.changes.send(StoreChange::Evicted(event.clone()));
    }
    Ok(removed)
  }
}

#[cfg(test)]
mod tests {
  use super::SyncStore;
  use crate::{
    Event, EventMemory, StoreChange, StoreInsertOutcome, SyncEventStore, SyncEventStoreWrite,
  };
  use futures_util::StreamExt;
  use std::num::NonZeroUsize;
  use std::sync::Arc;

  fn event(id: &str, created_at: u64) -> Arc<Event> {
    Arc::new(Event {
      id: id.into(),
      pubkey: "author".into(),
      created_at,
      kind: 1,
      tags: Vec::new(),
      content: String::new(),
      sig: String::new(),
    })
  }

  #[tokio::test]
  async fn publishes_insert_before_capacity_eviction() {
    let memory = EventMemory::new(NonZeroUsize::new(1).unwrap(), NonZeroUsize::new(1).unwrap());
    let mut store = SyncStore::new(memory, 8);
    let mut changes = store.subscribe();

    store.insert(event("old", 1)).unwrap();
    let StoreInsertOutcome::Inserted { evicted, .. } = store.insert(event("new", 2)).unwrap()
    else {
      panic!("expected insertion");
    };
    assert_eq!(evicted[0].id, "old");

    assert!(matches!(
      changes.next().await,
      Some(Ok(StoreChange::Inserted(event))) if event.id == "old"
    ));
    assert!(matches!(
      changes.next().await,
      Some(Ok(StoreChange::Inserted(event))) if event.id == "new"
    ));
    assert!(matches!(
      changes.next().await,
      Some(Ok(StoreChange::Evicted(event))) if event.id == "old"
    ));
  }

  #[tokio::test]
  async fn duplicate_insert_does_not_publish_a_change() {
    let memory = EventMemory::new(NonZeroUsize::new(2).unwrap(), NonZeroUsize::new(1).unwrap());
    let mut store = SyncStore::new(memory, 8);
    store.insert(event("same", 1)).unwrap();
    let mut changes = store.subscribe();

    assert!(matches!(
      store.insert(event("same", 2)).unwrap(),
      StoreInsertOutcome::Existing(event) if event.created_at == 1
    ));
    assert!(
      tokio::time::timeout(std::time::Duration::from_millis(10), changes.next())
        .await
        .is_err()
    );
  }
}
