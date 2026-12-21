use std::{
  cmp::Reverse,
  collections::HashMap,
  sync::atomic::{AtomicU64, AtomicUsize, Ordering},
};

use parking_lot::Mutex;
use rx_rust::disposable::DisposableExt;

use super::*;
use crate::{
  helpers::get_event_hash,
  rx::{DeliveryError, EventClaims, Subject, Subscription, Termination, TokioScheduler},
  store::{ExpirationManager, RumorStore},
  streams::Capacity,
};

type Error = &'static str;
type Source = Rx<Vec<Event>, DeliveryError<Error>>;
type End = Termination<DeliveryError<Error>>;

#[derive(Clone, Default)]
struct Owners {
  current: Arc<Mutex<HashMap<String, usize>>>,
  acquired: Arc<AtomicUsize>,
}

impl EventClaims for Owners {
  fn claim(&self, event: &Event) {
    self.acquired.fetch_add(1, Ordering::SeqCst);
    *self.current.lock().entry(event.id.clone()).or_default() += 1;
  }

  fn remove_claim(&self, event: &Event) {
    let mut owners = self.current.lock();
    let count = owners.get_mut(&event.id).expect("unbalanced release");
    *count -= 1;
    if *count == 0 {
      owners.remove(&event.id);
    }
  }
}

struct Inputs {
  snapshot: Subject<Vec<Event>, Error>,
  inserts: Subject<Event, Error>,
  removals: Subject<Event, Error>,
  owners: Owners,
}

impl Inputs {
  fn new() -> Self {
    Self {
      snapshot: Subject::shared(),
      inserts: Subject::shared(),
      removals: Subject::shared(),
      owners: Owners::default(),
    }
  }

  fn sources(&self) -> TimelineSources<Error> {
    TimelineSources {
      snapshot: self.snapshot.clone().into_cloneable_boxed(),
      inserts: self.inserts.clone().into_cloneable_boxed(),
      removals: self.removals.clone().into_cloneable_boxed(),
    }
  }

  fn model(&self, options: impl Into<TimelineOptions>) -> Source {
    timeline_from_sources(
      self.sources(),
      self.owners.clone(),
      &[Filter::default()],
      options,
      Capacity::new(32).unwrap(),
    )
    .unwrap()
  }

  fn init(&self, events: Vec<Event>) {
    let _ = self.snapshot.clone().on_next(events);
  }

  fn insert(&self, event: Event) {
    let _ = self.inserts.clone().on_next(event);
  }

  fn remove(&self, event: Event) {
    let _ = self.removals.clone().on_next(event);
  }

  fn finish(&self) {
    self.inserts.clone().on_termination(Termination::Completed);
    self.removals.clone().on_termination(Termination::Completed);
  }

  fn owns(&self, events: &[Event]) {
    let mut expected = HashMap::new();
    for event in events {
      *expected.entry(event.id.clone()).or_insert(0) += 1;
    }
    assert_eq!(*self.owners.current.lock(), expected);
  }
}

struct Trace {
  values: Receiver<Vec<Event>>,
  done: Receiver<End>,
  _subscription: Subscription,
}

fn trace(source: Source) -> Trace {
  let (tx, values) = sync_channel(128);
  let (end, done) = sync_channel(1);
  let subscription = source.subscribe_with_callback(
    move |events| tx.try_send(events).unwrap(),
    move |termination| end.try_send(termination).unwrap(),
  );
  Trace {
    values,
    done,
    _subscription: subscription.map_inner(DisposableExt::into_send_boxed),
  }
}

async fn tick(ms: u64) {
  tokio::time::advance(Duration::from_millis(ms)).await;
  tokio::task::yield_now().await;
}

fn note(index: u64) -> Event {
  event(1, index)
}

fn at(mut event: Event, created_at: u64) -> Event {
  event.created_at = created_at;
  event
}

fn immediate() -> TimelineOptions {
  TimelineOptions {
    batch_window: None,
    ..Default::default()
  }
}

#[test]
fn timeline_rejects_out_of_range_windows_but_accepts_fractional_and_zero_delays() {
  for ms in [-1.0, f64::INFINITY, f64::NAN, 2_147_483_648.0] {
    assert_eq!(TimelineOptions::try_from(ms), Err(TimelineConfigError));
  }
  for ms in [0.0, 0.125, 16.0, 2_147_483_647.0] {
    let options = TimelineOptions::try_from(ms).unwrap().validate().unwrap();
    assert_eq!(options.batch_window.unwrap().as_secs_f64(), ms / 1e3);
  }
  let invalid = TimelineOptions {
    batch_window: Some(Duration::from_millis(2_147_483_648)),
    ..Default::default()
  };
  assert!(store().try_timeline_with_options(&[], invalid).is_err());
  let inputs = Inputs::new();
  assert!(
    timeline_from_sources(
      inputs.sources(),
      inputs.owners,
      &[],
      invalid,
      Capacity::new(1).unwrap()
    )
    .is_err()
  );
  assert!(TimelineConfigError.to_string().contains("batchWindow"));
}

#[test]
fn delayed_snapshots_replay_each_change_without_resurrecting_removals_or_double_claiming() {
  let inputs = Inputs::new();
  let active = trace(inputs.model(false));
  let winner = event(0, 9);
  let discarded = event(0, 5);
  inputs.remove(note(1));
  inputs.insert(note(2));
  inputs.insert(note(2));
  inputs.insert(discarded.clone());
  inputs.insert(winner.clone());
  inputs.owns(&[note(2), discarded, winner.clone()]);
  assert!(active.values.try_recv().is_err());
  inputs.init(vec![winner.clone(), note(2), note(1)]);
  assert_eq!(active.values.try_recv().unwrap(), [winner.clone(), note(2)]);
  inputs.owns(&[winner, note(2)]);
  inputs.init(vec![note(3)]);
  assert!(active.values.try_recv().is_err());
  drop(active);
  inputs.owns(&[]);
}

#[test]
fn changes_emitted_inside_snapshot_lookup_are_observed_before_first_delivery() {
  let inputs = Inputs::new();
  let mut sources = inputs.sources();
  let writer = inputs.inserts.clone();
  sources.snapshot = rx::defer(move || {
    let _ = writer.clone().on_next(note(2));
    rx::of(vec![note(1)])
      .with_error_type()
      .into_cloneable_boxed()
  });
  let active = trace(
    timeline_from_sources(
      sources,
      inputs.owners.clone(),
      &[Filter::default()],
      false,
      Capacity::new(2).unwrap(),
    )
    .unwrap(),
  );
  assert_eq!(active.values.try_recv().unwrap(), [note(2), note(1)]);
  inputs.owns(&[note(2), note(1)]);
  inputs.finish();
  assert_eq!(active.done.try_recv(), Ok(End::Completed));
  inputs.owns(&[]);
}

#[test]
fn cancelled_failed_and_overflowing_initial_reads_release_all_buffered_claims() {
  for cause in ["cancel", "rejection", "overflow"] {
    let inputs = Inputs::new();
    let source = timeline_from_sources(
      inputs.sources(),
      inputs.owners.clone(),
      &[Filter::default()],
      false,
      Capacity::new(1).unwrap(),
    )
    .unwrap();
    let active = trace(source);
    inputs.insert(note(1));
    inputs.owns(&[note(1)]);
    match cause {
      "cancel" => drop(active),
      "rejection" => {
        inputs
          .snapshot
          .clone()
          .on_termination(Termination::Error("unavailable"));
        assert_eq!(
          active.done.try_recv(),
          Ok(End::Error(DeliveryError::Source("unavailable")))
        );
        inputs.owns(&[]);
        assert!(active.values.try_recv().is_err());
      }
      _ => {
        inputs.remove(note(1));
        assert_eq!(
          active.done.try_recv(),
          Ok(End::Error(DeliveryError::Lagged { missed: 1 }))
        );
        inputs.owns(&[]);
        assert!(active.values.try_recv().is_err());
      }
    }
    inputs.init(vec![note(1)]);
    inputs.owns(&[]);
  }
}

#[test]
fn completed_change_streams_wait_for_the_snapshot_even_when_it_is_empty() {
  for empty in [true, false] {
    let inputs = Inputs::new();
    let active = trace(inputs.model(false));
    inputs.insert(note(1));
    inputs.finish();
    assert!(active.done.try_recv().is_err());
    if empty {
      inputs
        .snapshot
        .clone()
        .on_termination(Termination::Completed);
      assert_eq!(active.values.try_recv().unwrap(), [note(1)]);
    } else {
      inputs.init(vec![note(2)]);
      assert_eq!(active.values.try_recv().unwrap(), [note(2), note(1)]);
    }
    assert_eq!(active.done.try_recv(), Ok(End::Completed));
    inputs.owns(&[]);
  }
}

#[tokio::test(start_paused = true)]
async fn completion_flushes_the_last_batch_while_failure_and_cancellation_discard_it() {
  for fail in [true, false] {
    let inputs = Inputs::new();
    let active = trace(inputs.model(false));
    inputs.init(vec![note(1)]);
    assert_eq!(active.values.try_recv().unwrap(), [note(1)]);
    inputs.insert(note(2));
    inputs.owns(&[note(1), note(2)]);
    if fail {
      inputs
        .inserts
        .clone()
        .on_termination(Termination::Error("closed"));
      assert_eq!(
        active.done.try_recv(),
        Ok(End::Error(DeliveryError::Source("closed")))
      );
    } else {
      inputs.finish();
      assert_eq!(active.values.try_recv().unwrap(), [note(2), note(1)]);
      assert_eq!(active.done.try_recv(), Ok(End::Completed));
    }
    inputs.owns(&[]);
    tick(16).await;
    assert!(active.values.try_recv().is_err());
  }
  let inputs = Inputs::new();
  let active = trace(inputs.model(false));
  inputs.init(vec![]);
  inputs.insert(note(1));
  inputs.owns(&[note(1)]);
  drop(active);
  inputs.owns(&[]);
  tick(16).await;
  inputs.owns(&[]);
}

#[test]
fn direct_subscriptions_own_independent_claims_and_ignore_stale_or_filtered_changes() {
  let inputs = Inputs::new();
  let filtered = timeline_from_sources(
    inputs.sources(),
    inputs.owners.clone(),
    &[Filter {
      kinds: Some(vec![0]),
      ..Default::default()
    }],
    immediate(),
    Capacity::new(1).unwrap(),
  )
  .unwrap();
  let first = trace(filtered.clone());
  let second = trace(filtered.clone());
  let winner = at(event(0, 1), 2);
  let loser = event(0, 2);
  let older = at(event(0, 3), 1);
  inputs.init(vec![loser.clone(), winner.clone(), older.clone()]);
  assert_eq!(
    first.values.try_recv().unwrap(),
    std::slice::from_ref(&winner)
  );
  assert_eq!(
    second.values.try_recv().unwrap(),
    std::slice::from_ref(&winner)
  );
  inputs.owns(&[winner.clone(), winner.clone()]);
  inputs.insert(older);
  inputs.remove(loser);
  inputs.insert(winner.clone());
  inputs.insert(note(2));
  assert!(first.values.try_recv().is_err());
  assert_eq!(inputs.owners.acquired.load(Ordering::SeqCst), 2);
  drop(first);
  inputs.owns(std::slice::from_ref(&winner));
  let newer = event(0, 4);
  inputs.insert(newer.clone());
  inputs.owns(std::slice::from_ref(&newer));
  assert_eq!(
    second.values.try_recv().unwrap(),
    std::slice::from_ref(&newer)
  );
  inputs.remove(newer);
  assert_eq!(second.values.try_recv().unwrap(), Vec::<Event>::new());
  inputs.owns(&[]);
  drop(second);
  let again = trace(filtered);
  inputs.init(vec![winner.clone()]);
  assert_eq!(again.values.try_recv().unwrap(), [winner]);
  drop(again);
  inputs.owns(&[]);
}

#[tokio::test(start_paused = true)]
async fn history_preserves_each_version_and_winners_release_without_waiting_for_flush() {
  for keep_old_versions in [false, true] {
    let store = EventStore::with_options(EventStoreOptions {
      keep_old_versions,
      model_keep_warm: Duration::ZERO,
      verify_event: None,
      ..Default::default()
    });
    let filters = [Filter::default()];
    let (active, updates) = observe(timeline_model(&store, &filters, false));
    let first = event(0, 1);
    let second = event(0, 2);
    store.add(first.clone());
    tick(16).await;
    assert!(store.is_claimed(&first));
    store.add(second.clone());
    assert!(!store.is_claimed(&first));
    assert!(store.is_claimed(&second));
    tick(16).await;
    assert_eq!(
      updates.try_iter().collect::<Vec<_>>(),
      [vec![], vec![first.clone()], vec![second.clone()]]
    );
    if keep_old_versions {
      let (history, versions) = observe(store.timeline_with_options(&filters, true));
      let before = versions.try_recv().unwrap();
      assert_eq!(before, [second.clone(), first.clone()]);
      store.remove(&first.id);
      tick(16).await;
      assert_eq!(versions.try_recv().unwrap(), std::slice::from_ref(&second));
      assert_eq!(before, [second.clone(), first]);
      drop(history);
    }
    drop(active);
    assert!(!store.is_claimed(&second));
    store.dispose();
  }
}

#[tokio::test(start_paused = true)]
async fn batched_and_immediate_snapshots_agree_for_ascending_descending_and_equal_timestamps() {
  for order in ["ascending", "descending", "equal"] {
    let inputs = Inputs::new();
    let batched = trace(inputs.model(false));
    let instant = trace(inputs.model(immediate()));
    inputs.init(vec![]);
    for i in 1..=100 {
      let stamp = match order {
        "ascending" => i,
        "descending" => 101 - i,
        _ => 1,
      };
      inputs.insert(at(note(i), stamp));
    }
    assert_eq!(
      batched.values.try_iter().collect::<Vec<_>>(),
      [Vec::<Event>::new()]
    );
    let all: Vec<_> = instant.values.try_iter().collect();
    assert_eq!(all.len(), 101);
    tick(16).await;
    let snapshot = batched.values.try_recv().unwrap();
    assert_eq!(&snapshot, all.last().unwrap());
    inputs.remove(snapshot[0].clone());
    tick(16).await;
    assert_eq!(batched.values.try_recv().unwrap(), snapshot[1..]);
    assert_eq!(instant.values.try_recv().unwrap(), snapshot[1..]);
    assert_eq!(snapshot.len(), 100);
    drop((batched, instant));
    inputs.owns(&[]);
  }
}

#[tokio::test(start_paused = true)]
async fn batched_timeline_matches_an_independent_order_and_ownership_oracle() {
  let candidates: Vec<_> = (0..100)
    .map(|i| at(event(if i % 3 == 0 { 0 } else { 1 }, i + 1), i % 17))
    .collect();
  for history in [false, true] {
    let inputs = Inputs::new();
    let active = trace(inputs.model(history));
    inputs.init(vec![]);
    let mut latest = active.values.try_recv().unwrap();
    let mut seed = 12_345_u32;
    let mut random = || {
      seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
      seed
    };
    let mut sequence = 0;
    let mut expected = HashMap::<&str, (&Event, usize)>::new();
    for _ in 0..30 {
      for _ in 0..50 {
        let member = &candidates[random() as usize % 100];
        let key = if !history && member.kind == 0 {
          "profile"
        } else {
          member.id.as_str()
        };
        if random().is_multiple_of(3) {
          inputs.remove(member.clone());
          if expected
            .get(key)
            .is_some_and(|(previous, _)| previous.id == member.id)
          {
            expected.remove(key);
          }
        } else {
          inputs.insert(member.clone());
          if expected.get(key).is_none_or(|(previous, _)| {
            previous.id != member.id
              && (previous.created_at < member.created_at
                || (previous.created_at == member.created_at && previous.id > member.id))
          }) {
            expected.insert(key, (member, sequence));
            sequence += 1;
          }
        }
      }
      tick(16).await;
      if let Ok(snapshot) = active.values.try_recv() {
        latest = snapshot;
      }
      assert!(active.values.try_recv().is_err());
      let mut reference: Vec<_> = expected.values().collect();
      reference.sort_by_key(|(member, seq)| Reverse((member.created_at, *seq)));
      assert_eq!(
        latest,
        reference
          .into_iter()
          .map(|(member, _)| (*member).clone())
          .collect::<Vec<_>>()
      );
      inputs.owns(&latest);
    }
    drop(active);
    inputs.owns(&[]);
  }
}

#[tokio::test(start_paused = true)]
async fn temporary_changes_cancel_the_window_and_equal_time_reinsertions_lead_retained_events() {
  let inputs = Inputs::new();
  let active = trace(inputs.model(false));
  let first = note(1);
  let second = at(note(2), 1);
  inputs.init(vec![first.clone(), second.clone()]);
  let initial = active.values.try_recv().unwrap();
  inputs.insert(note(4));
  tick(10).await;
  inputs.remove(note(4));
  inputs.owns(&initial);
  inputs.remove(second.clone());
  inputs.insert(second.clone());
  let third = at(note(3), 1);
  inputs.insert(third.clone());
  tick(6).await;
  assert!(active.values.try_recv().is_err());
  tick(10).await;
  assert_eq!(
    active.values.try_recv().unwrap(),
    [third, second.clone(), first.clone()]
  );
  assert_eq!(initial, [first, second]);
}

#[tokio::test(start_paused = true)]
async fn large_bursts_sparse_updates_and_mass_removals_only_publish_at_window_boundaries() {
  let inputs = Inputs::new();
  let active = trace(inputs.model(false));
  let initial: Vec<_> = (1..=100).rev().map(note).collect();
  inputs.init(initial.clone());
  assert_eq!(active.values.try_recv().unwrap(), initial);
  let tie = at(note(101), 100);
  inputs.insert(tie.clone());
  tick(16).await;
  let sparse = active.values.try_recv().unwrap();
  assert_eq!(sparse[0], tie);
  assert_eq!(&sparse[1..], initial);
  for id in 102..=5101 {
    inputs.insert(note(id));
  }
  assert!(active.values.try_recv().is_err());
  tick(16).await;
  let burst = active.values.try_recv().unwrap();
  assert_eq!(burst.len(), 5101);
  assert_eq!(burst[0], note(5101));
  assert_eq!(burst[5000..], sparse);
  for member in burst.iter().filter(|e| e.created_at != 100) {
    inputs.remove(member.clone());
  }
  let latest = at(note(5200), 100);
  inputs.insert(latest.clone());
  tick(16).await;
  let remainder = active.values.try_recv().unwrap();
  assert_eq!(remainder, [latest, tie, note(100)]);
  inputs.owns(&remainder);
  assert!(active.values.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn zero_is_scheduled_and_a_reentrant_change_starts_a_fresh_batch() {
  let inputs = Inputs::new();
  let active = trace(inputs.model(TimelineOptions::try_from(0.0).unwrap()));
  inputs.init(vec![]);
  inputs.insert(note(1));
  assert_eq!(
    active.values.try_iter().collect::<Vec<_>>(),
    [Vec::<Event>::new()]
  );
  tick(1).await;
  assert_eq!(active.values.try_recv().unwrap(), [note(1)]);
  drop(active);

  let store = store();
  let view = store.clone();
  let (tx, values) = sync_channel(3);
  let _sub = store
    .timeline(&[Filter::default()])
    .subscribe_with_callback(
      move |snapshot| {
        if snapshot.len() == 1 {
          view.add(note(2));
        }
        tx.try_send(snapshot).unwrap();
      },
      drop,
    );
  store.add(note(1));
  tick(16).await;
  assert_eq!(
    values.try_iter().collect::<Vec<_>>(),
    [vec![], vec![note(1)]]
  );
  tick(16).await;
  assert_eq!(values.try_recv().unwrap(), [note(2), note(1)]);
  store.dispose();
}

#[tokio::test(start_paused = true)]
async fn throttling_downstream_cannot_avoid_immediate_snapshot_construction() {
  let inputs = Inputs::new();
  let count = Arc::new(AtomicUsize::new(0));
  let observed = count.clone();
  let active = trace(
    inputs
      .model(immediate())
      .do_before_next(move |_| {
        observed.fetch_add(1, Ordering::Relaxed);
      })
      .throttle_latest(Duration::from_millis(16), TokioScheduler::current())
      .into_cloneable_boxed(),
  );
  inputs.init(Vec::new());
  for i in 1..=100 {
    inputs.insert(note(i));
  }
  assert_eq!(count.load(Ordering::Relaxed), 101);
  assert_eq!(
    active.values.try_iter().collect::<Vec<_>>(),
    [Vec::<Event>::new()]
  );
}

#[tokio::test(start_paused = true)]
async fn cached_timelines_share_options_expire_pending_batches_and_start_fresh_after_idle() {
  let store = EventStore::with_options(EventStoreOptions {
    verify_event: None,
    model_keep_warm: Duration::from_millis(100),
    ..Default::default()
  });
  let filter = [Filter {
    kinds: Some(vec![1]),
    ..Default::default()
  }];
  store.add(note(1));
  let normal = store.timeline(&filter);
  let explicit = store.timeline_with_options(&filter, TimelineOptions::default());
  let history = store.timeline_with_options(&filter, true);
  let also_history = store.timeline_with_options(
    &filter,
    TimelineOptions {
      include_old_version: true,
      ..Default::default()
    },
  );
  let instant = store.timeline_with_options(&filter, immediate());
  assert_eq!(store.models().len(), 3);
  drop((history, also_history, instant));
  assert_eq!(store.models().len(), 1);
  let guards = (observe(normal.clone()), observe(explicit));
  assert!(store.is_claimed(&note(1)));
  drop(guards);
  tick(99).await;
  assert!(store.is_claimed(&note(1)));
  let (resume, values) = observe(normal.clone());
  assert_eq!(values.try_recv().unwrap(), [note(1)]);
  drop(resume);
  tick(98).await;
  store.add(note(2));
  assert!(store.is_claimed(&note(2)));
  tick(2).await;
  assert!(!store.is_claimed(&note(1)));
  assert!(!store.is_claimed(&note(2)));
  tick(16).await;
  let (_guard, values) = observe(normal);
  assert_eq!(values.try_recv().unwrap(), [note(2), note(1)]);
  assert!(store.is_claimed(&note(1)));
  store.dispose();
  assert!(!store.is_claimed(&note(1)));
  assert_eq!(
    values.try_recv(),
    Err(std::sync::mpsc::TryRecvError::Disconnected)
  );
}

#[tokio::test(start_paused = true)]
async fn expiry_removes_a_live_member_and_unsigned_rumors_keep_their_identity() {
  let now = Arc::new(AtomicU64::new(10));
  let clock = now.clone();
  let manager = ExpirationManager::with_clock(move || clock.load(Ordering::SeqCst));
  let store = EventStore::with_options(EventStoreOptions {
    verify_event: None,
    expiration_manager: Some(manager),
    ..Default::default()
  });
  let filters = [Filter::default()];
  let (_sub, values) = observe(store.timeline(&filters));
  let mut expiring = note(1);
  expiring
    .tags
    .push(vec!["expiration".to_owned(), "12".to_owned()]);
  store.add(expiring.clone());
  tick(16).await;
  assert!(store.is_claimed(&expiring));
  now.store(12, Ordering::SeqCst);
  tick(2000).await;
  assert!(!store.is_claimed(&expiring));
  tick(16).await;
  assert_eq!(
    values.try_iter().collect::<Vec<_>>(),
    [vec![], vec![expiring], vec![]]
  );
  store.dispose();

  let rumors = RumorStore::new();
  let mut unsigned = note(2);
  unsigned.id = get_event_hash(&unsigned);
  let (_sub, values) = observe(rumors.timeline(&filters));
  rumors.add(unsigned.clone());
  tick(16).await;
  assert_eq!(
    values.try_iter().collect::<Vec<_>>(),
    [vec![], vec![unsigned]]
  );
  rumors.dispose();
}

#[test]
fn an_immediate_replacement_with_an_old_version_removal_emits_once() {
  let store = store();
  let filters = [Filter::default()];
  let first = event(0, 1);
  let replacement = event(0, 2);
  store.add(first.clone());
  let (_watch, snapshots) = observe(timeline_model(&store, &filters, immediate()));
  store.add(replacement.clone());
  assert_eq!(
    snapshots.try_iter().collect::<Vec<_>>(),
    [vec![first], vec![replacement]]
  );
}
