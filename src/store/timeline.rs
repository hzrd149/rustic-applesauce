use std::{
  cmp::Reverse,
  collections::{BTreeMap, HashMap},
  sync::{Arc, Weak},
  time::Duration,
};

use parking_lot::Mutex;
use rx_rust::{
  disposable::{DisposableExt, dispose_on_drop::DisposeOnDrop},
  observable::Observable,
  operators::creating::create::Create,
};
use tokio::{
  runtime::Handle,
  task::AbortHandle,
  time::{Instant, sleep_until},
};

use super::{EventStore, Subscription, models::Change};
use crate::{
  Event, Filter, candidate_wins,
  helpers::{FilterMatcher, compile_filters},
  rx::{self, DeliveryError, EventClaims, Flow, ObservableExt, Observer, Rx, Subject, Termination},
  streams::Capacity,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimelineOptions {
  pub include_old_version: bool,
  pub batch_window: Option<Duration>,
}

impl Default for TimelineOptions {
  fn default() -> Self {
    Self {
      include_old_version: false,
      batch_window: Some(Duration::from_millis(16)),
    }
  }
}

impl From<bool> for TimelineOptions {
  fn from(include_old_version: bool) -> Self {
    Self {
      include_old_version,
      ..Default::default()
    }
  }
}

const MAX_WINDOW_MS: u64 = i32::MAX as u64;

#[derive(Debug, Clone, Copy, thiserror::Error, PartialEq, Eq)]
#[error("batchWindow must be between 0 and 2147483647 milliseconds")]
pub struct TimelineConfigError;

impl TimelineOptions {
  pub fn validate(self) -> Result<Self, TimelineConfigError> {
    if self
      .batch_window
      .is_some_and(|window| window > Duration::from_millis(MAX_WINDOW_MS))
    {
      return Err(TimelineConfigError);
    }
    Ok(self)
  }
}

impl TryFrom<f64> for TimelineOptions {
  type Error = TimelineConfigError;

  fn try_from(milliseconds: f64) -> Result<Self, Self::Error> {
    if !(0.0..=MAX_WINDOW_MS as f64).contains(&milliseconds) {
      return Err(TimelineConfigError);
    }
    Ok(Self {
      batch_window: Some(Duration::from_nanos(
        (milliseconds * 1_000_000.0).round() as u64
      )),
      ..Self::default()
    })
  }
}

#[derive(Clone)]
pub struct TimelineSources<E> {
  pub snapshot: Rx<Vec<Event>, E>,
  pub inserts: Rx<Event, E>,
  pub removals: Rx<Event, E>,
}

enum Input {
  Snapshot(Vec<Event>),
  Change(Change),
}

pub fn timeline_from_sources<C, E>(
  sources: TimelineSources<E>,
  claims: C,
  filters: &[Filter],
  options: impl Into<TimelineOptions>,
  capacity: Capacity,
) -> Result<Rx<Vec<Event>, DeliveryError<E>>, TimelineConfigError>
where
  C: EventClaims,
  E: Clone + Send + 'static,
{
  let options = options.into().validate()?;
  Ok(observe_sources(
    sources,
    claims,
    filters.to_vec(),
    options,
    capacity,
  ))
}

fn observe_sources<C, E>(
  sources: TimelineSources<E>,
  claims: C,
  filters: Vec<Filter>,
  options: TimelineOptions,
  capacity: Capacity,
) -> Rx<Vec<Event>, DeliveryError<E>>
where
  C: EventClaims,
  E: Clone + Send + 'static,
{
  // Enrollment is synchronous and ordered. A snapshot provider can itself
  // cause writes, and those changes have to be replayed over its result.
  let inputs = rx::merge([
    sources
      .inserts
      .map(|e| Input::Change(Change::Insert(e)))
      .into_cloneable_boxed(),
    sources
      .removals
      .map(|e| Input::Change(Change::Remove(e)))
      .into_cloneable_boxed(),
    sources
      .snapshot
      .take(1)
      .default_if_empty(Vec::new())
      .map(Input::Snapshot)
      .into_cloneable_boxed(),
  ]);
  Create::shared_boxed(move |observer| {
    let output = Subject::shared();
    let downstream = output.clone().subscribe(observer);
    let mut live = Live::new(claims, options, filters, output);
    let end = live.clone();
    let mut pending = Some(Vec::new());
    let upstream = inputs.subscribe_with_callback(
      move |input| {
        match input {
          Input::Snapshot(events) => live.initialize(events, pending.take().unwrap_or_default()),
          Input::Change(change) if live.matches(&change) => {
            if let Some(changes) = &mut pending {
              if changes.len() == capacity.get() {
                live
                  .output
                  .clone()
                  .on_termination(Termination::Error(DeliveryError::Lagged { missed: 1 }));
                return Flow::Break(());
              }
              if let Change::Insert(event) = &change {
                live.state.lock().reserve(event);
              }
              changes.push(change);
            } else {
              live.update(change);
            }
          }
          _ => {}
        }
        Flow::Continue(())
      },
      move |termination| match termination {
        Termination::Completed => end.finish(),
        Termination::Error(error) => {
          end
            .output
            .on_termination(Termination::Error(DeliveryError::Source(error)));
        }
      },
    );
    DisposeOnDrop::new((downstream, upstream))
  })
  .into_cloneable_boxed()
}

pub(super) fn observe_timeline(
  store: &EventStore,
  output: Subject<Vec<Event>>,
  snapshot: Vec<Event>,
  filters: Vec<Filter>,
  options: TimelineOptions,
) -> Subscription {
  // EventStore::observe holds the writer gate across the read and enrollment.
  // This path needs no journal and retains synchronous initial delivery.
  let mut initial = Live::new(store.clone(), options, filters, output);
  let mut live = initial.clone();
  let end = initial.clone();
  let updates = store.model_changes().subscribe_with_callback(
    move |change| {
      if live.matches(&change) {
        live.update(change);
      }
    },
    move |_| end.finish(),
  );
  initial.initialize(snapshot, Vec::new());
  updates.map_inner(DisposableExt::into_send_boxed)
}

#[derive(Clone)]
struct Live<C: EventClaims, E> {
  state: Arc<Mutex<Timeline<C>>>,
  matches: Arc<dyn FilterMatcher>,
  output: Subject<Vec<Event>, E>,
}

impl<C: EventClaims, E: Clone + Send + 'static> Live<C, E> {
  fn new(
    store: C,
    options: TimelineOptions,
    filters: Vec<Filter>,
    output: Subject<Vec<Event>, E>,
  ) -> Self {
    Self {
      state: Arc::new(Mutex::new(Timeline::new(store, options))),
      matches: Arc::new(compile_filters(&filters)),
      output,
    }
  }

  fn matches(&self, change: &Change) -> bool {
    (self.matches)(change.event())
  }

  fn initialize(&mut self, snapshot: Vec<Event>, changes: Vec<Change>) {
    let initial = self.state.lock().initialize(snapshot, changes);
    let _ = self.output.on_next(initial);
  }

  fn update(&mut self, change: Change) {
    let mut timeline = self.state.lock();
    timeline.apply(change);
    if !timeline.dirty() {
      timeline.cancel();
      return;
    }
    if timeline.timer.is_some() {
      return;
    }
    if let Some(window) = timeline.options.batch_window
      && let Ok(runtime) = Handle::try_current()
    {
      let state = Arc::downgrade(&self.state);
      let until = Instant::now() + window;
      let task = runtime.spawn(Self::flush_at(state, self.output.clone(), until));
      timeline.timer = Some(task.abort_handle());
    } else {
      let snapshot = timeline.snapshot();
      drop(timeline);
      let _ = self.output.on_next(snapshot);
    }
  }

  async fn flush_at(
    state: Weak<Mutex<Timeline<C>>>,
    mut output: Subject<Vec<Event>, E>,
    until: Instant,
  ) {
    sleep_until(until).await;
    let next = state.upgrade().and_then(|state| {
      let mut timeline = state.lock();
      // An aborted task may already be waiting for this lock. It must
      // never publish a later batch after its own changes were undone.
      let current = timeline
        .timer
        .as_ref()
        .is_some_and(|timer| timer.id() == tokio::task::id());
      current.then(|| timeline.snapshot())
    });
    if let Some(events) = next {
      let _ = output.on_next(events);
    }
  }

  fn finish(mut self) {
    let snapshot = {
      let mut state = self.state.lock();
      state.dirty().then(|| state.snapshot())
    };
    if let Some(snapshot) = snapshot {
      let _ = self.output.on_next(snapshot);
    }
    self.output.on_termination(Termination::Completed);
  }
}

type Position = Reverse<(u64, u64)>;

struct Timeline<C: EventClaims> {
  store: C,
  options: TimelineOptions,
  slots: HashMap<String, Position>,
  members: BTreeMap<Position, Event>,
  reserved: HashMap<String, Event>,
  sequence: u64,
  published_before: u64,
  published_count: usize,
  removed_published: bool,
  timer: Option<AbortHandle>,
}

impl<C: EventClaims> Timeline<C> {
  fn new(store: C, options: TimelineOptions) -> Self {
    Self {
      store,
      options,
      slots: HashMap::new(),
      members: BTreeMap::new(),
      reserved: HashMap::new(),
      sequence: 0,
      published_before: 0,
      published_count: 0,
      removed_published: false,
      timer: None,
    }
  }

  fn uid(&self, event: &Event) -> String {
    if self.options.include_old_version {
      event.id.clone()
    } else {
      crate::helpers::get_event_uid(event)
    }
  }

  fn reserve(&mut self, event: &Event) {
    self.reserved.entry(event.id.clone()).or_insert_with(|| {
      self.store.claim(event);
      event.clone()
    });
  }

  fn initialize(&mut self, snapshot: Vec<Event>, changes: Vec<Change>) -> Vec<Event> {
    // Preloaded ties keep the store's ordering. New arrivals precede existing
    // events in the same second. Only the winning versions acquire claims.
    for event in snapshot.into_iter().rev() {
      self.insert(event, false);
    }
    for event in self.members.values() {
      if self.reserved.remove(&event.id).is_none() {
        self.store.claim(event);
      }
    }
    for change in changes {
      self.apply(change);
    }
    for event in self.reserved.drain().map(|(_, event)| event) {
      self.store.remove_claim(&event);
    }
    self.snapshot()
  }

  fn apply(&mut self, change: Change) {
    match change {
      Change::Insert(event) => self.insert(event, true),
      Change::Remove(event) => {
        let uid = self.uid(&event);
        if let Some(&position) = self.slots.get(&uid)
          && self.members[&position].id == event.id
        {
          self.slots.remove(&uid);
          self.remove(position, true);
        }
      }
    }
  }

  fn remove(&mut self, position: Position, live: bool) {
    let member = self.members.remove(&position).expect("indexed position");
    if live {
      let Reverse((_, sequence)) = position;
      self.removed_published |= sequence < self.published_before;
      self.store.remove_claim(&member);
    }
  }

  fn insert(&mut self, event: Event, live: bool) {
    let uid = self.uid(&event);
    if let Some(&position) = self.slots.get(&uid) {
      let current = &self.members[&position];
      if current.id == event.id || !candidate_wins(&event, current) {
        return;
      }
      self.remove(position, live);
    }
    let position = Reverse((event.created_at, self.sequence));
    self.sequence += 1;
    if live && self.reserved.remove(&event.id).is_none() {
      self.store.claim(&event);
    }
    self.slots.insert(uid, position);
    self.members.insert(position, event);
  }

  fn dirty(&self) -> bool {
    self.removed_published || self.members.len() != self.published_count
  }

  fn cancel(&mut self) {
    if let Some(timer) = self.timer.take() {
      timer.abort();
    }
  }

  fn snapshot(&mut self) -> Vec<Event> {
    self.cancel();
    self.published_before = self.sequence;
    self.published_count = self.members.len();
    self.removed_published = false;
    self.members.values().cloned().collect()
  }
}

impl<C: EventClaims> Drop for Timeline<C> {
  fn drop(&mut self) {
    self.cancel();
    for event in self.members.values().chain(self.reserved.values()) {
      self.store.remove_claim(event);
    }
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use std::{convert::Infallible, sync::mpsc::sync_channel};

  #[tokio::test(start_paused = true)]
  async fn a_wakeup_from_a_previous_timer_cannot_flush_a_newer_window() {
    let output = Subject::<Vec<Event>, Infallible>::shared();
    let (tx, values) = sync_channel(2);
    let _subscriber = output
      .clone()
      .subscribe_with_callback(move |value| tx.try_send(value).unwrap(), drop);
    let store = EventStore::unverified();
    let mut live = Live::new(
      store,
      TimelineOptions::default(),
      vec![Filter::default()],
      output.clone(),
    );
    let event = Event {
      id: "first".into(),
      pubkey: "author".into(),
      kind: 1,
      created_at: 1,
      tags: vec![],
      content: String::new(),
      sig: String::new(),
    };
    live.update(Change::Insert(event.clone()));
    let stale = tokio::spawn(Live::flush_at(
      Arc::downgrade(&live.state),
      output,
      Instant::now(),
    ));
    stale.await.unwrap();
    assert!(values.try_recv().is_err());
    tokio::time::advance(Duration::from_millis(16)).await;
    tokio::task::yield_now().await;
    assert_eq!(values.try_recv().unwrap(), [event]);
  }
}
