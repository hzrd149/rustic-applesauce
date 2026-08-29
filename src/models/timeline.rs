use super::{ModelError, ModelResult};
use crate::{
  AsyncEventStore, Event, Filter, ReplaceKey, StoreChange, candidate_wins,
  compare_events_newest_first,
};
use async_stream::stream;
use futures_util::{Stream, StreamExt, pin_mut};
use std::collections::HashMap;
use std::sync::Arc;

/// Controls how a maintained timeline treats replaceable event history.
#[derive(Clone, Copy, Debug, Default)]
pub struct TimelineOptions {
  /// Include every retained replaceable version instead of only each winner.
  pub include_old_versions: bool,
}

/// Streams a complete sorted timeline maintained from inserts and evictions.
pub fn timeline<S>(
  store: S,
  filters: Vec<Filter>,
  options: TimelineOptions,
) -> impl Stream<Item = ModelResult<Vec<Arc<Event>>, S>>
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

    let snapshot = match store.query(&filters).await {
      Ok(events) => events,
      Err(error) => {
        yield Err(ModelError::Store(error));
        return;
      }
    };
    let mut retained: HashMap<String, Arc<Event>> = snapshot
      .into_iter()
      .map(|event| (event.id.clone(), event))
      .collect();
    let mut visible = visible_events(&retained, options);
    yield Ok(visible.clone());

    while let Some(change) = changes.next().await {
      let changed = match change {
        Ok(StoreChange::Inserted(event))
          if filters.iter().any(|filter| filter.matches(&event)) =>
        {
          retained.insert(event.id.clone(), event).is_none()
        }
        Ok(StoreChange::Evicted(event)) => retained.remove(&event.id).is_some(),
        Ok(_) => false,
        Err(error) => {
          yield Err(ModelError::Changes(error));
          return;
        }
      };

      if changed {
        let next = visible_events(&retained, options);
        if ids(&next) != ids(&visible) {
          visible = next;
          yield Ok(visible.clone());
        }
      }
    }
  }
}

fn visible_events(
  retained: &HashMap<String, Arc<Event>>,
  options: TimelineOptions,
) -> Vec<Arc<Event>> {
  let mut visible = if options.include_old_versions {
    retained.values().cloned().collect()
  } else {
    let mut regular = Vec::new();
    let mut replaceable: HashMap<ReplaceKey, Arc<Event>> = HashMap::new();
    for event in retained.values() {
      let Some(key) = event.replace_key() else {
        regular.push(event.clone());
        continue;
      };
      match replaceable.get_mut(&key) {
        Some(current) if candidate_wins(event, current) => *current = event.clone(),
        None => {
          replaceable.insert(key, event.clone());
        }
        _ => {}
      }
    }
    regular.extend(replaceable.into_values());
    regular
  };
  visible.sort_unstable_by(|a, b| compare_events_newest_first(a, b));
  visible
}

fn ids(events: &[Arc<Event>]) -> Vec<&str> {
  events.iter().map(|event| event.id.as_str()).collect()
}
