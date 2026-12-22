use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use indexmap::IndexMap;
use rx_rust::operators::creating::defer::Defer;

use super::{ObservableExt, Rx, operators::Projection};
use crate::Event;

pub trait EventClaims: Clone + Send + Sync + 'static {
  fn claim(&self, event: &Event);
  fn remove_claim(&self, event: &Event);
}

pub trait EventSink: Clone + Send + Sync + 'static {
  fn add(&self, event: Event) -> Option<Event>;

  fn removals(&self) -> Option<Rx<Event>> {
    None
  }
}

pub trait AsyncEventSink: Send + Sync + 'static {
  fn add_async(&self, event: Event) -> impl Future<Output = Option<Event>> + Send;

  fn async_removals(&self) -> Option<Rx<Event>> {
    None
  }
}

impl<F, Fut> AsyncEventSink for F
where
  F: Fn(Event) -> Fut + Send + Sync + 'static,
  Fut: Future<Output = Option<Event>> + Send + 'static,
{
  fn add_async(&self, event: Event) -> impl Future<Output = Option<Event>> + Send {
    self(event)
  }
}

pub trait ClaimInput {
  fn events(&self) -> &[Event];
}

impl ClaimInput for Event {
  fn events(&self) -> &[Event] {
    std::slice::from_ref(self)
  }
}

impl ClaimInput for Option<Event> {
  fn events(&self) -> &[Event] {
    self.as_slice()
  }
}

impl ClaimInput for Vec<Event> {
  fn events(&self) -> &[Event] {
    self
  }
}

// The guard belongs to a single observer. Completion, error and cancellation
// all drop that observer, including early exits such as take(1).
struct Claims<C: EventClaims> {
  owner: C,
  seen: IndexMap<String, Event>,
}

impl<C: EventClaims> Drop for Claims<C> {
  fn drop(&mut self) {
    for event in self.seen.values() {
      self.owner.remove_claim(event);
    }
  }
}

pub fn claim_events<T, E>(source: Rx<T, E>, claims: impl EventClaims) -> Rx<T, E>
where
  T: ClaimInput + Send + 'static,
  E: Send + 'static,
{
  Defer::new(move || {
    let mut guard = Claims {
      owner: claims,
      seen: IndexMap::new(),
    };
    source.do_before_next(move |value| {
      for event in value.events() {
        guard.seen.entry(event.id.clone()).or_insert_with(|| {
          guard.owner.claim(event);
          event.clone()
        });
      }
    })
  })
  .into_cloneable_boxed()
}

pub fn claim_latest<T, E>(source: Rx<T, E>, claims: impl EventClaims) -> Rx<T, E>
where
  T: Into<Option<Event>> + Clone + Send + 'static,
  E: Send + 'static,
{
  Defer::new(move || {
    let mut guard = Claims {
      owner: claims,
      seen: IndexMap::new(),
    };
    source.do_before_next(move |value| {
      let next = value.clone().into();
      if next
        .as_ref()
        .is_some_and(|event| guard.seen.contains_key(&event.id))
      {
        return;
      }
      for (_, event) in guard.seen.drain(..) {
        guard.owner.remove_claim(&event);
      }
      if let Some(event) = next {
        guard.owner.claim(&event);
        guard.seen.insert(event.id.clone(), event);
      }
    })
  })
  .into_cloneable_boxed()
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EventMessage {
  Event(Event),
  Marker(String),
}

pub trait EventItem: Send + 'static {
  fn event(&self) -> Option<&Event>;
  fn map_event(self, add: impl FnOnce(Event) -> Option<Event>) -> Option<Self>
  where
    Self: Sized;
}

impl EventItem for Event {
  fn event(&self) -> Option<&Event> {
    Some(self)
  }

  fn map_event(self, add: impl FnOnce(Event) -> Option<Event>) -> Option<Self> {
    add(self)
  }
}

impl EventItem for EventMessage {
  fn event(&self) -> Option<&Event> {
    match self {
      Self::Event(event) => Some(event),
      Self::Marker(_) => None,
    }
  }

  fn map_event(self, add: impl FnOnce(Event) -> Option<Event>) -> Option<Self> {
    match self {
      Self::Event(event) => add(event).map(Self::Event),
      marker => Some(marker),
    }
  }
}

pub(crate) struct EventSeen {
  ids: Arc<Mutex<HashSet<String>>>,
  _eviction: Option<super::Subscription>,
}

impl EventSeen {
  pub(crate) fn new(removals: Option<Rx<Event>>) -> Self {
    let ids = Arc::new(Mutex::new(HashSet::new()));
    // A reinserted event has a fresh canonical identity, just as a WeakSet
    // releases the JavaScript store's canonical object after eviction.
    let eviction = removals.map(|removals| {
      let ids = ids.clone();
      removals.subscribe_with_callback(
        move |event| {
          ids.lock().expect("event set poisoned").remove(&event.id);
        },
        drop,
      )
    });
    Self {
      ids,
      _eviction: eviction,
    }
  }

  pub(crate) fn admit(&self, event: &Event) -> bool {
    self
      .ids
      .lock()
      .expect("event set poisoned")
      .insert(event.id.clone())
  }
}

pub fn map_events_to_store<T: EventItem, E: Send + 'static>(
  source: Rx<T, E>,
  store: impl EventSink,
  remove_duplicates: bool,
) -> Rx<T, E> {
  Defer::new(move || {
    let seen = remove_duplicates.then(|| EventSeen::new(store.removals()));
    source.filter_map(move |message| {
      message.map_event(|event| {
        store
          .add(event)
          .filter(|canonical| seen.as_ref().is_none_or(|s| s.admit(canonical)))
      })
    })
  })
  .into_cloneable_boxed()
}

pub fn filter_duplicate_events<T: EventItem, E: Send + 'static>(
  source: Rx<T, E>,
  store: impl EventSink,
) -> Rx<T, E> {
  map_events_to_store(source, store, true)
}

pub fn filter_duplicate_events_async<T: EventItem, E: Send + 'static>(
  source: Rx<T, E>,
  store: impl AsyncEventSink,
  capacity: crate::streams::Capacity,
) -> Rx<T, super::DeliveryError<E>> {
  map_events_to_store_async(source, store, true, capacity)
}

pub fn map_events_to_store_async<T, E>(
  source: Rx<T, E>,
  store: impl AsyncEventSink,
  remove_duplicates: bool,
  capacity: crate::streams::Capacity,
) -> Rx<T, super::DeliveryError<E>>
where
  T: EventItem,
  E: Send + 'static,
{
  let store = Arc::new(store);
  let writer = store.clone();
  let mapped = super::operators::project_async(source, capacity, capacity, move |item| {
    let Some(event) = item.event().cloned() else {
      return Projection::Immediate(Some(item));
    };
    let writer = writer.clone();
    Projection::Pending(async move {
      let canonical = writer.add_async(event).await;
      item.map_event(|_| canonical)
    })
  });
  Defer::new(move || {
    let seen = remove_duplicates.then(|| EventSeen::new(store.async_removals()));
    mapped.filter_map(move |result| {
      result.filter(|item| {
        seen
          .as_ref()
          .is_none_or(|s| item.event().is_none_or(|event| s.admit(event)))
      })
    })
  })
  .into_cloneable_boxed()
}

pub fn map_events_to_timeline<T: EventItem, E: Send + 'static>(
  source: Rx<T, E>,
) -> Rx<Vec<Event>, E> {
  let timeline = source.scan(Vec::<Event>::new(), |mut timeline, message| {
    if let Some(event) = message.event() {
      // Match nostr-tools' midpoint and equal-date insertion order. Unlike
      // store queries, a new ID at the same timestamp goes before its peers.
      let (mut lo, mut hi) = (0, timeline.len());
      while lo < hi {
        let mid = lo + (hi - lo - 1) / 2;
        if timeline[mid].id == event.id {
          return timeline;
        }
        if timeline[mid].created_at > event.created_at {
          lo = mid + 1;
        } else {
          hi = mid;
        }
      }
      timeline.insert(lo, event.clone());
    }
    timeline
  });
  super::with_immediate_value_or_default(timeline.into_cloneable_boxed(), Vec::new())
}

#[cfg(test)]
mod tests {
  use std::collections::BTreeMap;

  use futures_util::{FutureExt, StreamExt};

  use super::*;
  use crate::rx::{
    DeliveryError, Observer, Subject, Termination, from_iter, of,
    tests::{capacity, collect, note},
    throw_error, try_bounded,
  };

  #[derive(Clone, Default)]
  struct Counter(Arc<Mutex<BTreeMap<String, usize>>>);

  impl EventClaims for Counter {
    fn claim(&self, event: &Event) {
      *self.0.lock().unwrap().entry(event.id.clone()).or_default() += 1;
    }

    fn remove_claim(&self, event: &Event) {
      let mut counts = self.0.lock().unwrap();
      let left = counts.get_mut(&event.id).unwrap();
      *left -= 1;
      if *left == 0 {
        counts.remove(&event.id);
      }
    }
  }

  impl Counter {
    fn check(&self, expected: &[(&str, usize)]) {
      let counts = expected
        .iter()
        .map(|(id, n)| (id.to_string(), *n))
        .collect();
      assert_eq!(*self.0.lock().unwrap(), counts);
    }
  }

  #[test]
  fn claims_deduplicate_across_batches_and_release_each_subscriber_independently() {
    let first = note("a", 1);
    let second = note("b", 2);
    let counts = Counter::default();
    let mut changes = Subject::<Vec<Event>>::shared();
    let view = claim_events(changes.clone().into_cloneable_boxed(), counts.clone());
    let (one, values, _) = collect(view.clone());
    let _ = changes.on_next(vec![]);
    let _ = changes.on_next(vec![first.clone(), first.clone()]);
    counts.check(&[("a", 1)]);
    let (two, _, end) = collect(view);
    let _ = changes.on_next(vec![first, second.clone(), second]);
    counts.check(&[("a", 2), ("b", 2)]);
    assert_eq!(values.lock().unwrap().len(), 3);
    drop(one);
    counts.check(&[("a", 1), ("b", 1)]);
    changes.on_termination(Termination::Completed);
    counts.check(&[]);
    assert_eq!(*end.lock().unwrap(), Some(Termination::Completed));
    drop(two);
  }

  #[test]
  fn claims_pass_absence_through_and_release_on_terminal_error_or_early_stop() {
    let counts = Counter::default();
    let mut input = Subject::<Option<Event>, &str>::shared();
    let (_sub, values, end) = collect(claim_events(
      input.clone().into_cloneable_boxed(),
      counts.clone(),
    ));
    let _ = input.on_next(None);
    let _ = input.on_next(Some(note("a", 1)));
    let _ = input.on_next(None);
    counts.check(&[("a", 1)]);
    input.on_termination(Termination::Error("stopped"));
    assert_eq!(*values.lock().unwrap(), [None, Some(note("a", 1)), None]);
    assert!(matches!(
      *end.lock().unwrap(),
      Some(Termination::Error("stopped"))
    ));
    counts.check(&[]);

    let mut singles = Subject::<Event>::shared();
    let source = claim_events(singles.clone().into_cloneable_boxed(), counts.clone());
    let (_sub, values, _) = collect(source.take(2).into_cloneable_boxed());
    let _ = singles.on_next(note("one", 1));
    counts.check(&[("one", 1)]);
    let _ = singles.on_next(note("two", 2));
    counts.check(&[]);
    assert_eq!(values.lock().unwrap().len(), 2);
  }

  #[test]
  fn latest_claim_replaces_its_owner_and_releases_on_absence_error_and_cancel() {
    let counts = Counter::default();
    let mut input = Subject::<Option<Event>, &str>::shared();
    let view = claim_latest(input.clone().into_cloneable_boxed(), counts.clone());
    let (one, values, _) = collect(view.clone());
    let (two, _, _) = collect(view);
    for next in [None, Some(note("a", 1)), Some(note("a", 1))] {
      let _ = input.on_next(next);
    }
    counts.check(&[("a", 2)]);
    drop(two);
    counts.check(&[("a", 1)]);
    let _ = input.on_next(Some(note("b", 2)));
    counts.check(&[("b", 1)]);
    let _ = input.on_next(None);
    counts.check(&[]);
    let _ = input.on_next(Some(note("a", 1)));
    counts.check(&[("a", 1)]);
    input.on_termination(Termination::Error("end"));
    counts.check(&[]);
    assert_eq!(values.lock().unwrap().len(), 6);
    drop(one);
    let (_sub, values, _) = collect(claim_latest(of(note("one", 1)), counts.clone()));
    assert_eq!(*values.lock().unwrap(), [note("one", 1)]);
    counts.check(&[]);
  }

  #[test]
  fn repeated_notes_hold_one_claim_each_and_the_latest_view_releases_every_replaced_note() {
    let counts = Counter::default();
    let mut notes = Subject::<Event>::shared();
    let source = notes.clone().into_cloneable_boxed();
    let (all, _, _) = collect(claim_events(source.clone(), counts.clone()));
    let (last, _, _) = collect(claim_latest(source, counts.clone()));
    for i in 1..=100 {
      let item = note(&i.to_string(), i);
      for _ in 0..3 {
        let _ = notes.on_next(item.clone());
      }
      let snapshot = counts.0.lock().unwrap();
      assert_eq!(snapshot[&item.id], 2);
      assert_eq!(snapshot.values().sum::<usize>(), i as usize + 1);
    }
    drop(all);
    counts.check(&[("100", 1)]);
    drop(last);
    counts.check(&[]);
  }

  #[derive(Clone)]
  struct Canonical;

  impl EventSink for Canonical {
    fn add(&self, mut event: Event) -> Option<Event> {
      event.content = "canonical".into();
      (event.id != "invalid").then_some(event)
    }
  }

  #[test]
  fn store_mapping_uses_canonical_values_skips_rejections_and_preserves_markers() {
    use EventMessage::{Event, Marker};
    let item = note("a", 1);
    let canonical = Canonical.add(item.clone()).unwrap();
    let input = from_iter([
      Marker("start".into()),
      Event(note("invalid", 2)),
      Event(item.clone()),
      Event(item.clone()),
      Marker("end".into()),
    ]);
    let view = filter_duplicate_events(input, Canonical);
    for _ in 0..2 {
      let (_sub, values, end) = collect(view.clone());
      assert_eq!(
        *values.lock().unwrap(),
        [
          Marker("start".into()),
          Event(canonical.clone()),
          Marker("end".into())
        ]
      );
      assert_eq!(*end.lock().unwrap(), Some(Termination::Completed));
    }
    let (_, values, _) = collect(map_events_to_store(
      from_iter([item.clone(), item]),
      Canonical,
      false,
    ));
    assert_eq!(*values.lock().unwrap(), [canonical.clone(), canonical]);
    let (_, _, end) = collect(map_events_to_store(
      throw_error::<crate::Event, _>("bad source"),
      Canonical,
      true,
    ));
    assert!(matches!(
      *end.lock().unwrap(),
      Some(Termination::Error("bad source"))
    ));
  }

  async fn accept(event: crate::Event) -> Option<crate::Event> {
    Some(event)
  }

  #[tokio::test]
  async fn async_store_forwards_immediate_markers_before_a_synchronous_source_error() {
    use EventMessage::{Event, Marker};
    let input = from_iter([
      Event(note("a", 1)),
      Marker("EOSE".into()),
      Marker("CLOSED".into()),
    ])
    .with_error_type()
    .concat(throw_error("disconnected"))
    .into_cloneable_boxed();
    let view = map_events_to_store_async(input, accept, true, capacity(3));
    assert_eq!(
      try_bounded(view, capacity(3)).collect::<Vec<_>>().await,
      [
        Ok(Marker("EOSE".into())),
        Ok(Marker("CLOSED".into())),
        Err(DeliveryError::Source(DeliveryError::Source("disconnected"))),
      ]
    );
  }

  #[tokio::test(start_paused = true)]
  async fn a_never_source_does_not_complete_an_async_store_mapping() {
    let never = rx_rust::operators::creating::never::Never
      .with_item_type::<crate::Event>()
      .into_shared()
      .into_cloneable_boxed();
    let view = map_events_to_store_async(never, accept, false, capacity(1));
    let mut output = try_bounded(view, capacity(1));
    assert!(
      tokio::time::timeout(std::time::Duration::from_secs(1), output.next())
        .await
        .is_err()
    );
  }

  #[tokio::test]
  async fn async_store_waits_for_pending_work_and_deduplicates_canonical_values() {
    use EventMessage::{Event, Marker};
    let first = note("a", 1);
    let second = note("b", 2);
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let permits = gate.clone();
    let input = from_iter([
      Event(first.clone()),
      Event(note("invalid", 0)),
      Event(second.clone()),
      Event(second.clone()),
      Marker("EOSE".into()),
    ]);
    let view = map_events_to_store_async(
      input,
      move |event: crate::Event| {
        let gate = permits.clone();
        async move {
          if event.id == "a" {
            gate.acquire().await.unwrap().forget();
          }
          Canonical.add(event)
        }
      },
      true,
      capacity(5),
    );
    let mut output = try_bounded(view, capacity(5));
    assert_eq!(output.next().await, Some(Ok(Marker("EOSE".into()))));
    assert_eq!(
      output.next().await,
      Some(Ok(Event(Canonical.add(second).unwrap())))
    );
    gate.add_permits(1);
    assert_eq!(
      output.next().await,
      Some(Ok(Event(Canonical.add(first).unwrap())))
    );
    assert_eq!(output.next().await, None);

    for ending in [Termination::Completed, Termination::Error("upstream")] {
      let mut source = Subject::<EventMessage, &str>::shared();
      let view = map_events_to_store_async(
        source.clone().into_cloneable_boxed(),
        accept,
        false,
        capacity(2),
      );
      let mut output = try_bounded(view, capacity(2));
      assert!(output.next().now_or_never().is_none());
      tokio::task::yield_now().await;
      let item = Event(note("repeat", 3));
      for _ in 0..2 {
        let _ = source.on_next(item.clone());
        let _ = source.on_next(Marker("live".into()));
        assert_eq!(output.next().await, Some(Ok(Marker("live".into()))));
        assert_eq!(output.next().await, Some(Ok(item.clone())));
      }
      source.on_termination(ending.clone());
      if let Termination::Error(error) = ending {
        assert_eq!(
          output.next().await,
          Some(Err(DeliveryError::Source(DeliveryError::Source(error))))
        );
      }
      assert_eq!(output.next().await, None);
    }
  }

  #[test]
  fn timeline_starts_empty_on_silence_and_inserts_newer_equal_time_events_first() {
    use EventMessage::{Event, Marker};
    let mut input = Subject::<EventMessage>::shared();
    let (_sub, snapshots, _) =
      collect(map_events_to_timeline(input.clone().into_cloneable_boxed()));
    assert_eq!(*snapshots.lock().unwrap(), [vec![]]);
    let (a, b, c) = (note("a", 3), note("b", 2), note("c", 2));
    for message in [
      Event(a.clone()),
      Event(b.clone()),
      Event(c.clone()),
      Event(c.clone()),
      Marker("EOSE".into()),
    ] {
      let _ = input.on_next(message);
    }
    let snapshot = vec![a.clone(), c, b.clone()];
    assert_eq!(
      *snapshots.lock().unwrap(),
      [
        vec![],
        vec![a.clone()],
        vec![a, b],
        snapshot.clone(),
        snapshot.clone(),
        snapshot,
      ]
    );
    let (_, snapshots, _) = collect(map_events_to_timeline(of(note("sync", 1))));
    assert_eq!(*snapshots.lock().unwrap(), [vec![note("sync", 1)]]);
  }
}
