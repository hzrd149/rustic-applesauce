use super::{ModelError, ModelResult};
use crate::{AsyncEventStore, Event, StoreChange};
use async_stream::stream;
use futures_util::{Stream, StreamExt, pin_mut};
use std::sync::Arc;

/// Streams the current event for an ID and every later insertion or eviction.
pub fn event<S>(
  store: S,
  id: impl Into<String>,
) -> impl Stream<Item = ModelResult<Option<Arc<Event>>, S>>
where
  S: AsyncEventStore,
{
  let id = id.into();
  stream! {
    let changes = match store.subscribe().await {
      Ok(changes) => changes,
      Err(error) => {
        yield Err(ModelError::Store(error));
        return;
      }
    };
    pin_mut!(changes);

    let mut current = match store.get(&id).await {
      Ok(event) => event,
      Err(error) => {
        yield Err(ModelError::Store(error));
        return;
      }
    };
    yield Ok(current.clone());

    while let Some(change) = changes.next().await {
      match change {
        Ok(StoreChange::Inserted(inserted)) if inserted.id == id => {
          if current.as_ref().is_none_or(|event| event.id != inserted.id) {
            current = Some(inserted);
            yield Ok(current.clone());
          }
        }
        Ok(StoreChange::Evicted(evicted))
          if current.as_ref().is_some_and(|event| event.id == evicted.id) =>
        {
          current = None;
          yield Ok(None);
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
