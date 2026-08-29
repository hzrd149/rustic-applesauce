use super::{ModelError, TimelineOptions, event, matching_events, replaceable, timeline};
use crate::memory::{BucketSelection, EventRouter, RoutedEventMemory};
use crate::{
  AsyncEventStore, AsyncEventStoreWrite, AsyncStore, Event, EventMemory, Filter, SyncStore,
};
use futures_util::StreamExt;
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::Arc;
use tokio::sync::Notify;

type Store = AsyncStore<SyncStore<EventMemory>>;

fn store(max_events: usize, change_capacity: usize) -> Store {
  let memory = EventMemory::new(
    NonZeroUsize::new(max_events).unwrap(),
    NonZeroUsize::new(8).unwrap(),
  );
  AsyncStore::new(SyncStore::new(memory, change_capacity))
}

fn note(id: &str, created_at: u64) -> Arc<Event> {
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

fn replaceable_event(id: &str, created_at: u64) -> Arc<Event> {
  Arc::new(Event {
    id: id.into(),
    pubkey: "author".into(),
    created_at,
    kind: 10_000,
    tags: Vec::new(),
    content: String::new(),
    sig: String::new(),
  })
}

fn ids(events: &[Arc<Event>]) -> Vec<&str> {
  events.iter().map(|event| event.id.as_str()).collect()
}

struct KindRouter;

impl EventRouter for KindRouter {
  type BucketKey = u64;

  fn route_event(&self, event: &Event) -> Self::BucketKey {
    event.kind
  }

  fn route_filter(&self, filter: &Filter) -> BucketSelection<Self::BucketKey> {
    filter
      .kinds
      .clone()
      .map_or(BucketSelection::All, BucketSelection::Keys)
  }
}

fn bucket(_: &u64) -> EventMemory {
  EventMemory::new(NonZeroUsize::new(4).unwrap(), NonZeroUsize::new(2).unwrap())
}

#[derive(Clone)]
struct DelayedStore {
  inner: Store,
  query_gate: Arc<Notify>,
}

impl AsyncEventStore for DelayedStore {
  type Error = <Store as AsyncEventStore>::Error;
  type StreamError = <Store as AsyncEventStore>::StreamError;
  type Changes = <Store as AsyncEventStore>::Changes;

  fn get(&self, id: &str) -> impl Future<Output = Result<Option<Arc<Event>>, Self::Error>> + Send {
    self.inner.get(id)
  }

  fn query(
    &self,
    filters: &[Filter],
  ) -> impl Future<Output = Result<Vec<Arc<Event>>, Self::Error>> + Send {
    let filters = filters.to_vec();
    async move {
      self.query_gate.notified().await;
      self.inner.query(&filters).await
    }
  }

  fn len(&self) -> impl Future<Output = Result<usize, Self::Error>> + Send {
    self.inner.len()
  }

  fn subscribe(&self) -> impl Future<Output = Result<Self::Changes, Self::Error>> + Send {
    self.inner.subscribe()
  }
}

#[tokio::test]
async fn event_stream_handles_repeated_insert_and_remove_cycles() {
  let store = store(4, 8);
  let model = event(store.clone(), "event");
  futures_util::pin_mut!(model);

  assert!(matches!(model.next().await, Some(Ok(None))));
  store.insert(note("event", 1)).await.unwrap();
  assert!(matches!(
    model.next().await,
    Some(Ok(Some(event))) if event.id == "event"
  ));
  store.remove("event").await.unwrap();
  assert!(matches!(model.next().await, Some(Ok(None))));
  store.insert(note("event", 1)).await.unwrap();
  assert!(matches!(model.next().await, Some(Ok(Some(_)))));
  store.remove("event").await.unwrap();
  assert!(matches!(model.next().await, Some(Ok(None))));
}

#[tokio::test]
async fn replaceable_uses_id_tie_break_and_falls_back_after_eviction() {
  let store = store(4, 8);
  store.insert(replaceable_event("z", 10)).await.unwrap();
  store.insert(replaceable_event("a", 10)).await.unwrap();
  let model = replaceable(store.clone(), (10_000, "author".into(), String::new()));
  futures_util::pin_mut!(model);

  assert!(matches!(
    model.next().await,
    Some(Ok(Some(event))) if event.id == "a"
  ));
  store.remove("a").await.unwrap();
  assert!(matches!(
    model.next().await,
    Some(Ok(Some(event))) if event.id == "z"
  ));
}

#[tokio::test]
async fn matching_events_combines_snapshot_and_new_insertions() {
  let store = store(4, 8);
  store.insert(note("old", 1)).await.unwrap();
  let model = matching_events(
    store.clone(),
    vec![Filter {
      kinds: Some(vec![1]),
      ..Filter::default()
    }],
    false,
  );
  futures_util::pin_mut!(model);

  assert!(matches!(
    model.next().await,
    Some(Ok(event)) if event.id == "old"
  ));
  store.insert(note("new", 2)).await.unwrap();
  assert!(matches!(
    model.next().await,
    Some(Ok(event)) if event.id == "new"
  ));
}

#[tokio::test]
async fn timeline_sorts_and_restores_an_older_replaceable_winner() {
  let store = store(8, 16);
  store.insert(note("note", 20)).await.unwrap();
  store.insert(replaceable_event("old", 10)).await.unwrap();
  store.insert(replaceable_event("new", 30)).await.unwrap();
  let model = timeline(
    store.clone(),
    vec![Filter::default()],
    TimelineOptions::default(),
  );
  futures_util::pin_mut!(model);

  let initial = model.next().await.unwrap().unwrap();
  assert_eq!(ids(&initial), ["new", "note"]);

  store.remove("new").await.unwrap();
  let fallback = model.next().await.unwrap().unwrap();
  assert_eq!(ids(&fallback), ["note", "old"]);
}

#[tokio::test]
async fn timeline_surfaces_broadcast_lag() {
  let store = store(8, 1);
  let model = timeline(
    store.clone(),
    vec![Filter::default()],
    TimelineOptions::default(),
  );
  futures_util::pin_mut!(model);
  assert!(matches!(model.next().await, Some(Ok(events)) if events.is_empty()));

  store.insert(note("one", 1)).await.unwrap();
  store.insert(note("two", 2)).await.unwrap();
  store.insert(note("three", 3)).await.unwrap();

  assert!(matches!(
    model.next().await,
    Some(Err(ModelError::Changes(_)))
  ));
}

#[tokio::test]
async fn timeline_observes_routed_whole_bucket_evictions() {
  let routed = RoutedEventMemory::new(
    NonZeroUsize::new(1).unwrap(),
    KindRouter,
    bucket as fn(&u64) -> EventMemory,
  );
  let store = AsyncStore::new(SyncStore::new(routed, 8));
  let model = timeline(
    store.clone(),
    vec![Filter::default()],
    TimelineOptions::default(),
  );
  futures_util::pin_mut!(model);
  assert!(matches!(model.next().await, Some(Ok(events)) if events.is_empty()));

  store.insert(note("one", 1)).await.unwrap();
  assert_eq!(ids(&model.next().await.unwrap().unwrap()), ["one"]);

  let mut different_kind = (*note("two", 2)).clone();
  different_kind.kind = 2;
  store.insert(Arc::new(different_kind)).await.unwrap();
  assert_eq!(ids(&model.next().await.unwrap().unwrap()), ["two", "one"]);
  assert_eq!(ids(&model.next().await.unwrap().unwrap()), ["two"]);
}

#[tokio::test]
async fn timeline_reconciles_insert_buffered_during_async_snapshot() {
  let inner = store(8, 8);
  let delayed = DelayedStore {
    inner: inner.clone(),
    query_gate: Arc::new(Notify::new()),
  };
  let model = timeline(
    delayed.clone(),
    vec![Filter::default()],
    TimelineOptions::default(),
  );
  futures_util::pin_mut!(model);
  let first = model.next();
  futures_util::pin_mut!(first);

  tokio::select! {
    result = &mut first => panic!("snapshot unexpectedly completed: {result:?}"),
    _ = tokio::time::sleep(std::time::Duration::from_millis(10)) => {}
  }
  inner.insert(note("during", 1)).await.unwrap();
  delayed.query_gate.notify_one();
  assert_eq!(ids(&first.await.unwrap().unwrap()), ["during"]);

  inner.insert(note("after", 2)).await.unwrap();
  assert_eq!(
    ids(&model.next().await.unwrap().unwrap()),
    ["after", "during"]
  );
}
