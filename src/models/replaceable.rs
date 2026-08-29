use super::{ModelError, ModelResult};
use crate::{AsyncEventStore, Event, Filter, ReplaceKey, StoreChange, candidate_wins};
use async_stream::stream;
use futures_util::{Stream, StreamExt, pin_mut};
use std::sync::Arc;

/// Streams the current NIP-01 winner for one replaceable event address.
pub fn replaceable<S>(
  store: S,
  key: ReplaceKey,
) -> impl Stream<Item = ModelResult<Option<Arc<Event>>, S>>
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

    let filter = Filter {
      authors: Some(vec![key.1.clone()]),
      kinds: Some(vec![key.0]),
      ..Filter::default()
    };
    let mut current = match store.query(std::slice::from_ref(&filter)).await {
      Ok(events) => winner(events, &key),
      Err(error) => {
        yield Err(ModelError::Store(error));
        return;
      }
    };
    yield Ok(current.clone());

    while let Some(change) = changes.next().await {
      match change {
        Ok(StoreChange::Inserted(event)) if event.replace_key().as_ref() == Some(&key) => {
          if current.as_ref().is_none_or(|existing| candidate_wins(&event, existing)) {
            current = Some(event);
            yield Ok(current.clone());
          }
        }
        Ok(StoreChange::Evicted(event))
          if current.as_ref().is_some_and(|existing| existing.id == event.id) =>
        {
          current = match store.query(std::slice::from_ref(&filter)).await {
            Ok(events) => winner(events, &key),
            Err(error) => {
              yield Err(ModelError::Store(error));
              return;
            }
          };
          yield Ok(current.clone());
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

fn winner(events: Vec<Arc<Event>>, key: &ReplaceKey) -> Option<Arc<Event>> {
  events
    .into_iter()
    .filter(|event| event.replace_key().as_ref() == Some(key))
    .reduce(|current, candidate| {
      if candidate_wins(&candidate, &current) {
        candidate
      } else {
        current
      }
    })
}
