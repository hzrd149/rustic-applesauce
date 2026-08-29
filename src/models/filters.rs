use super::{ModelError, ModelResult};
use crate::{AsyncEventStore, Event, Filter, StoreChange};
use async_stream::stream;
use futures_util::{Stream, StreamExt, pin_mut};
use std::collections::HashSet;
use std::sync::Arc;

/// Streams a matching snapshot followed by future matching insertions.
pub fn matching_events<S>(
  store: S,
  filters: Vec<Filter>,
  only_new: bool,
) -> impl Stream<Item = ModelResult<Arc<Event>, S>>
where
  S: AsyncEventStore,
{
  stream! {
    let changes = match store.subscribe().await {
      Ok(changes) => changes,
      Err(error) => {
        yield Err(ModelError::Store(error));
        return;
      }
    };
    pin_mut!(changes);
    let mut seen = HashSet::new();

    if !only_new {
      let existing = match store.query(&filters).await {
        Ok(events) => events,
        Err(error) => {
          yield Err(ModelError::Store(error));
          return;
        }
      };
      for event in existing {
        if seen.insert(event.id.clone()) {
          yield Ok(event);
        }
      }
    }

    while let Some(change) = changes.next().await {
      match change {
        Ok(StoreChange::Inserted(event))
          if filters.iter().any(|filter| filter.matches(&event)) =>
        {
          if seen.insert(event.id.clone()) {
            yield Ok(event);
          }
        }
        Ok(StoreChange::Evicted(event)) => {
          seen.remove(&event.id);
        }
        Ok(_) => {}
        Err(error) => {
          yield Err(ModelError::Changes(error));
          return;
        }
      }
    }
  }
}
