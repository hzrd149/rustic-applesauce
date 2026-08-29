use crate::Event;
use futures_util::{Stream, StreamExt, future::ready};
use std::sync::Arc;

/// A state transition published by an observable event store.
#[derive(Clone, Debug)]
pub enum StoreChange {
  /// An event entered the store.
  Inserted(Arc<Event>),
  /// An event left the store through capacity pressure or explicit removal.
  Evicted(Arc<Event>),
}

impl StoreChange {
  pub fn event(&self) -> &Arc<Event> {
    match self {
      Self::Inserted(event) | Self::Evicted(event) => event,
    }
  }
}

/// The normalized result of inserting into any event-store backend.
#[derive(Debug)]
pub enum StoreInsertOutcome {
  /// The event ID already existed and its canonical event is returned.
  Existing(Arc<Event>),
  /// A new event was retained, potentially evicting existing events.
  Inserted {
    event: Arc<Event>,
    evicted: Vec<Arc<Event>>,
  },
}

/// Selects inserted events from an ordered store change stream.
pub fn inserts<S, E>(changes: S) -> impl Stream<Item = Result<Arc<Event>, E>>
where
  S: Stream<Item = Result<StoreChange, E>>,
{
  changes.filter_map(|change| {
    ready(match change {
      Ok(StoreChange::Inserted(event)) => Some(Ok(event)),
      Ok(StoreChange::Evicted(_)) => None,
      Err(error) => Some(Err(error)),
    })
  })
}

/// Selects evicted events from an ordered store change stream.
pub fn evictions<S, E>(changes: S) -> impl Stream<Item = Result<Arc<Event>, E>>
where
  S: Stream<Item = Result<StoreChange, E>>,
{
  changes.filter_map(|change| {
    ready(match change {
      Ok(StoreChange::Evicted(event)) => Some(Ok(event)),
      Ok(StoreChange::Inserted(_)) => None,
      Err(error) => Some(Err(error)),
    })
  })
}
