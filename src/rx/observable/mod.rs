use std::collections::HashSet;
use std::convert::Infallible;
use std::hash::Hash;
use std::sync::Arc;

use parking_lot::Mutex;
use rx_rust::operators::creating::{defer::Defer, from_result::FromResult};
use serde_json::Value;

use super::operators::Projection;
pub use super::{
  AsyncEventSink, BehaviorSubject, Branches, ChainableObservable, DeliveryError, EventItem,
  EventMessage, KeyedRouter, KeyedRouters, Observable, ObservableExt, ReplaySubject, Rx, Subject,
  TimeoutError, ValueError, catch_error_inline, chainable, claim_events, claim_latest,
  combine_latest, combine_latest_by, combine_latest_by_index, combine_latest_by_key,
  combine_latest_by_value, defined, filter_duplicate_events, filter_duplicate_events_async,
  first_value_from, get_keyed_router, get_observable_value, last_value_from, map_events_to_store,
  map_events_to_store_async, map_events_to_timeline, merge, simple_timeout, switch_map, take_until,
  timeout_with_ignore, timeout_with_ignore_or, with_immediate_value_or_default,
};
use crate::{
  Event,
  casts::{Cast, cast_event},
  helpers::{
    CachedEvent, EncryptedContentCache, ProfilePointer, SelectOptimalRelaysOptions,
    add_relay_hints_to_pointer, can_have_encrypted_content, get_inboxes, get_outboxes,
    is_encrypted_content_unlocked, js_string, remove_blacklisted_relays, restore_encrypted_content,
    select_optimal_relays, set_fallback_relays,
  },
  store::{AsyncEventStore, EventStore},
  streams::{Capacity, CapacityError},
};

impl AsyncEventSink for AsyncEventStore {
  async fn add_async(&self, event: Event) -> Option<Event> {
    self.add(event).await.ok().flatten()
  }

  fn async_removals(&self) -> Option<Rx<Event>> {
    crate::rx::EventSink::removals(&**self)
  }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum InlineError {
  #[error("{0}")]
  Message(String),
  #[error("Cannot read properties of null (reading 'message')")]
  NullReceiver,
}

pub fn catch_error_inline_json<T: Send + 'static>(
  source: Rx<T, Value>,
) -> Rx<Result<T, InlineError>, InlineError> {
  // JS permits throwing arbitrary values. Applesauce reads their message
  // property, so a thrown null itself causes a terminal property access error.
  catch_error_inline(source)
    .with_error_type()
    .flat_map(|result| {
      FromResult::new(match result {
        Ok(item) => Ok(Ok(item)),
        Err(Value::Null) => Err(InlineError::NullReceiver),
        Err(value) => Ok(Err(InlineError::Message(
          value.get("message").map(js_string).unwrap_or_default(),
        ))),
      })
    })
    .into_cloneable_boxed()
}

pub fn cast_event_stream<C: Cast>(source: Rx<Option<Event>>, store: &EventStore) -> Rx<Option<C>> {
  let store = store.clone();
  source
    .map(move |next| next.and_then(|event| cast_event(event, &store).ok()))
    .into_cloneable_boxed()
}

pub fn cast_timeline_stream<C: Cast>(source: Rx<Vec<Event>>, store: &EventStore) -> Rx<Vec<C>> {
  let store = store.clone();
  source
    .map(move |events| {
      events
        .into_iter()
        .filter_map(|event| cast_event(event, &store).ok())
        .collect()
    })
    .into_cloneable_boxed()
}

pub fn watch_event_updates(source: Rx<Option<Event>>, store: &EventStore) -> Rx<Option<Event>> {
  let updates = store.updates();
  Defer::new(move || {
    let latest = Arc::new(Mutex::new(None));
    let current = latest.clone();
    source
      .do_before_next(move |event| *current.lock() = event.as_ref().map(|e| e.id.clone()))
      .merge(updates.filter_map(move |event| {
        (latest.lock().as_ref() == Some(&event.id)).then_some(Some(event))
      }))
  })
  .into_cloneable_boxed()
}

fn watch_members<T, K>(source: Rx<Vec<T>>, updates: Rx<T>, key: fn(&T) -> K) -> Rx<Vec<T>>
where
  T: Clone + Send + 'static,
  K: Hash + Eq + Send + 'static,
{
  Defer::new(move || {
    let latest = Arc::new(Mutex::new((Vec::new(), HashSet::new())));
    let current = latest.clone();
    source
      .do_before_next(move |items| {
        let members = items.iter().map(key).collect();
        *current.lock() = (items.clone(), members);
      })
      .merge(updates.filter_map(move |item| {
        let (items, members) = &*latest.lock();
        members.contains(&key(&item)).then(|| items.clone())
      }))
  })
  .into_cloneable_boxed()
}

pub fn watch_events_updates(source: Rx<Vec<Event>>, store: &EventStore) -> Rx<Vec<Event>> {
  // The store returns owned copies of canonical events, keyed by id.
  watch_members(source, store.updates(), |event| event.id.clone())
}

pub use watch_events_updates as watch_timeline_updates;

pub fn watch_events_by_identity(
  source: Rx<Vec<Arc<Event>>>,
  updates: Rx<Arc<Event>>,
) -> Rx<Vec<Arc<Event>>> {
  // The current snapshot keeps every allocation in the index alive.
  watch_members(source, updates, |event| Arc::as_ptr(event) as usize)
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum MailboxKind {
  Inbox,
  #[default]
  Outbox,
}

pub fn include_mailboxes(
  source: Rx<Vec<ProfilePointer>>,
  store: &EventStore,
  kind: MailboxKind,
) -> Rx<Vec<ProfilePointer>> {
  let store = store.clone();
  include_mailboxes_with(source, kind, move |pubkey| {
    store.replaceable(10002, &pubkey, None)
  })
}

pub fn include_mailboxes_with<E: Clone + Send + 'static>(
  source: Rx<Vec<ProfilePointer>, E>,
  kind: MailboxKind,
  lookup: impl Fn(String) -> Rx<Option<Event>, E> + Send + Sync + 'static,
) -> Rx<Vec<ProfilePointer>, E> {
  let contacts = source
    .map(|users| {
      let keys = users.iter().map(|user| user.pubkey.clone()).collect();
      (users, keys)
    })
    .into_cloneable_boxed();
  super::branches::by_value_with_context(contacts, lookup)
    .map(move |(users, lists)| {
      users
        .into_iter()
        .map(|user| {
          let Some(Some(event)) = lists.get(&user.pubkey) else {
            return user;
          };
          let relays = match kind {
            MailboxKind::Inbox => get_inboxes(event),
            MailboxKind::Outbox => get_outboxes(event),
          };
          add_relay_hints_to_pointer(&user, &relays)
        })
        .collect()
    })
    .into_cloneable_boxed()
}

#[derive(Clone)]
pub enum Reactive<T, E = Infallible> {
  Fixed(T),
  Live(Rx<T, E>),
}

impl<T, E> From<T> for Reactive<T, E> {
  fn from(value: T) -> Self {
    Self::Fixed(value)
  }
}

impl<T, E> From<Rx<T, E>> for Reactive<T, E> {
  fn from(source: Rx<T, E>) -> Self {
    Self::Live(source)
  }
}

impl<T: Clone + Send + Sync + 'static, E: Send + 'static> Reactive<T, E> {
  pub fn into_observable(self) -> Rx<T, E> {
    match self {
      Self::Fixed(value) => super::of(value).with_error_type().into_cloneable_boxed(),
      Self::Live(source) => source,
    }
  }
}

pub fn ignore_blacklisted_relays<E: Send + 'static>(
  source: Rx<Vec<ProfilePointer>, E>,
  blacklist: impl Into<Reactive<Vec<String>, E>>,
) -> Rx<Vec<ProfilePointer>, E> {
  (source, blacklist.into().into_observable())
    .combine()
    .map(|(users, relays)| remove_blacklisted_relays(&users, &relays))
    .into_cloneable_boxed()
}

pub fn include_fallback_relays<E: Send + 'static>(
  source: Rx<Vec<ProfilePointer>, E>,
  fallbacks: impl Into<Reactive<Vec<String>, E>>,
) -> Rx<Vec<ProfilePointer>, E> {
  (source, fallbacks.into().into_observable())
    .combine()
    .map(|(users, relays)| set_fallback_relays(&users, &relays))
    .into_cloneable_boxed()
}

pub fn filter_optimal_relays<E: Send + 'static>(
  source: Rx<Vec<ProfilePointer>, E>,
  max_connections: impl Into<Reactive<usize, E>>,
  max_relays_per_user: impl Into<Reactive<usize, E>>,
) -> Rx<Vec<ProfilePointer>, E> {
  let users = (source, max_connections.into().into_observable()).combine();
  (users, max_relays_per_user.into().into_observable())
    .combine()
    .map(|((users, connections), per_user)| {
      select_optimal_relays(
        &users,
        &SelectOptimalRelaysOptions {
          max_connections: connections,
          max_relays_per_user: Some(per_user),
          score: None,
        },
      )
    })
    .into_cloneable_boxed()
}

pub fn restore_encrypted_content_from_cache<E: Send + 'static>(
  source: Rx<CachedEvent, E>,
  storage: Arc<dyn EncryptedContentCache>,
  concurrency: impl Into<Option<usize>>,
) -> Result<Rx<CachedEvent, DeliveryError<E>>, CapacityError> {
  let concurrency = Capacity::new(concurrency.into().unwrap_or(8))?;
  let queue = Capacity::new(concurrency.get().max(256))
    .expect("both the validated concurrency and the minimum queue size fit in a channel");
  Ok(restore_encrypted_content_with_limits(
    source,
    storage,
    concurrency,
    queue,
  ))
}

pub fn restore_encrypted_content_with_limits<E: Send + 'static>(
  source: Rx<CachedEvent, E>,
  storage: Arc<dyn EncryptedContentCache>,
  concurrency: Capacity,
  queue: Capacity,
) -> Rx<CachedEvent, DeliveryError<E>> {
  super::operators::project_async(source, concurrency, queue, move |mut event| {
    if !can_have_encrypted_content(event.kind) || is_encrypted_content_unlocked(&event) {
      return Projection::Immediate(event);
    }
    let storage = storage.clone();
    Projection::Pending(async move {
      // A cache miss or read failure must still forward the original event.
      let _ = restore_encrypted_content(&mut event, storage.as_ref()).await;
      event
    })
  })
}

#[cfg(test)]
mod tests;
