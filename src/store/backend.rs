use super::StoreInsertOutcome;
use crate::memory::{AddOutcome, EventMemory, EventRouter, RoutedAddOutcome, RoutedEventMemory};
use crate::{Event, Filter};
use std::convert::Infallible;
use std::hash::Hash;
use std::sync::Arc;

/// Synchronous storage used by [`super::SyncStore`].
///
/// Backends contain state and query policy but do not publish changes. Wrapping
/// one in `SyncStore` turns it into the observable store primitive.
pub trait EventStoreBackend {
  type Error;

  fn get(&mut self, id: &str) -> Result<Option<Arc<Event>>, Self::Error>;
  fn query(&mut self, filters: &[Filter]) -> Result<Vec<Arc<Event>>, Self::Error>;
  fn insert(&mut self, event: Arc<Event>) -> Result<StoreInsertOutcome, Self::Error>;
  fn remove(&mut self, id: &str) -> Result<Option<Arc<Event>>, Self::Error>;
  fn len(&self) -> Result<usize, Self::Error>;

  fn is_empty(&self) -> Result<bool, Self::Error> {
    self.len().map(|len| len == 0)
  }
}

impl EventStoreBackend for EventMemory {
  type Error = Infallible;

  fn get(&mut self, id: &str) -> Result<Option<Arc<Event>>, Self::Error> {
    Ok(EventMemory::get(self, id))
  }

  fn query(&mut self, filters: &[Filter]) -> Result<Vec<Arc<Event>>, Self::Error> {
    Ok(EventMemory::query(self, filters))
  }

  fn insert(&mut self, event: Arc<Event>) -> Result<StoreInsertOutcome, Self::Error> {
    Ok(match self.add(event) {
      AddOutcome::Existing(event) => StoreInsertOutcome::Existing(event),
      AddOutcome::Inserted { event, evicted } => StoreInsertOutcome::Inserted {
        event,
        evicted: evicted.into_iter().collect(),
      },
    })
  }

  fn remove(&mut self, id: &str) -> Result<Option<Arc<Event>>, Self::Error> {
    Ok(EventMemory::remove(self, id))
  }

  fn len(&self) -> Result<usize, Self::Error> {
    Ok(EventMemory::len(self))
  }
}

impl<R, F> EventStoreBackend for RoutedEventMemory<R, F>
where
  R: EventRouter,
  R::BucketKey: Clone + Eq + Hash,
  F: FnMut(&R::BucketKey) -> EventMemory,
{
  type Error = Infallible;

  fn get(&mut self, id: &str) -> Result<Option<Arc<Event>>, Self::Error> {
    Ok(RoutedEventMemory::get(self, id))
  }

  fn query(&mut self, filters: &[Filter]) -> Result<Vec<Arc<Event>>, Self::Error> {
    Ok(RoutedEventMemory::query(self, filters))
  }

  fn insert(&mut self, event: Arc<Event>) -> Result<StoreInsertOutcome, Self::Error> {
    Ok(match self.add(event) {
      RoutedAddOutcome::Existing(event) => StoreInsertOutcome::Existing(event),
      RoutedAddOutcome::Inserted { event, evicted, .. } => {
        StoreInsertOutcome::Inserted { event, evicted }
      }
    })
  }

  fn remove(&mut self, id: &str) -> Result<Option<Arc<Event>>, Self::Error> {
    Ok(RoutedEventMemory::remove(self, id))
  }

  fn len(&self) -> Result<usize, Self::Error> {
    Ok(RoutedEventMemory::len(self))
  }
}
