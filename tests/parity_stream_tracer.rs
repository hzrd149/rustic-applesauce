use std::fmt::Display;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{StreamExt, stream};
use indexmap::IndexMap;
use rustic_applesauce::Event;
use rustic_applesauce::rx::{
  self, BehaviorSubject, ObservableExt, Observer, Rx, Subject, Subscription, Termination,
};
use rustic_applesauce::streams::{Capacity, OperationSpec, StreamError};
use serde::Serialize;
use serde_json::{Value, json};

fn traces() -> Value {
  serde_json::from_str(include_str!("parity/streams.json")).unwrap()
}

struct Trace {
  subscription: Subscription,
  notifications: Arc<Mutex<Vec<Value>>>,
}

impl Trace {
  fn finish(self) -> Vec<Value> {
    drop(self.subscription);
    self.notifications.lock().unwrap().clone()
  }
}

fn observe<T: Serialize + Send + 'static, E: Display + Send + 'static>(source: Rx<T, E>) -> Trace {
  let notifications = Arc::new(Mutex::new(Vec::new()));
  let next = notifications.clone();
  let end = notifications.clone();
  let subscription = source.subscribe_with_callback(
    move |value| next.lock().unwrap().push(json!(value)),
    move |termination| {
      end.lock().unwrap().push(match termination {
        Termination::Completed => json!("complete"),
        Termination::Error(error) => json!({"error": error.to_string()}),
      })
    },
  );
  Trace {
    subscription,
    notifications,
  }
}

#[tokio::test]
async fn repeated_operation_and_early_completion_match_rxjs_defer_and_take() {
  struct Lease(Arc<AtomicUsize>);
  impl Drop for Lease {
    fn drop(&mut self) {
      self.0.fetch_add(1, Ordering::SeqCst);
    }
  }

  let started = Arc::new(AtomicUsize::new(0));
  let released = Arc::new(AtomicUsize::new(0));
  let specification = OperationSpec::<u8, &'static str, _>::new({
    let started = started.clone();
    let released = released.clone();
    move || {
      started.fetch_add(1, Ordering::SeqCst);
      Ok((
        Lease(released.clone()),
        Box::pin(stream::iter([Ok(1), Ok(2), Ok(3)])),
      ))
    }
  });
  let execution = rx::from_operation(specification)
    .filter(|value| value % 2 != 0)
    .map(|value| value * 10)
    .into_cloneable_boxed();
  let before = started.load(Ordering::SeqCst);
  let mut runs = Vec::new();
  for source in [
    execution.clone(),
    execution.clone(),
    execution.take(1).into_cloneable_boxed(),
  ] {
    let mut values = Vec::new();
    let mut stream = rx::try_bounded(source, Capacity::new(3).unwrap());
    while let Some(value) = stream.next().await {
      values.push(json!(value.unwrap()));
    }
    values.push(json!("complete"));
    runs.push(values);
  }
  assert_eq!(
    json!({
      "started":started.load(Ordering::SeqCst), "released":released.load(Ordering::SeqCst),
      "before":before, "runs":runs,
    }),
    traces()["cold"]
  );
}

#[test]
fn shared_and_replayed_subscriptions_match_rxjs_reference_counting() {
  let mut bus = Subject::<u8>::shared();
  let started = Arc::new(AtomicUsize::new(0));
  let released = Arc::new(AtomicUsize::new(0));
  let source = rx::defer({
    let bus = bus.clone();
    let started = started.clone();
    let released = released.clone();
    move || {
      started.fetch_add(1, Ordering::SeqCst);
      let released = released.clone();
      bus
        .clone()
        .do_finally(move || {
          released.fetch_add(1, Ordering::SeqCst);
        })
        .into_cloneable_boxed()
    }
  });
  let shared = rx::share_replay(source, 1, true);
  let first = observe(shared.clone());
  let _ = bus.on_next(1);
  let second = observe(shared.clone());
  let _ = bus.on_next(2);
  let first = first.finish();
  let _ = bus.on_next(3);
  let second = second.finish();
  let _ = bus.on_next(4);
  let resumed = observe(shared.clone());
  let _ = bus.on_next(5);
  bus.on_termination(Termination::Completed);
  let late = observe(shared);
  assert_eq!(
    json!({
      "started":started.load(Ordering::SeqCst), "released":released.load(Ordering::SeqCst),
      "runs":[first,second,resumed.finish(),late.finish()],
    }),
    traces()["hot"]
  );
}

#[test]
fn terminal_errors_inline_errors_and_nullable_defaults_match_applesauce() {
  let failed = rx::of(7)
    .with_error_type()
    .concat(rx::throw_error("relay closed"))
    .into_cloneable_boxed();
  let expected = traces();
  assert_eq!(json!(observe(failed.clone()).finish()), expected["errors"]);
  let inline = rx::catch_error_inline(failed)
    .map(|value| match value {
      Ok(value) => json!(value),
      Err(error) => json!({"error":error}),
    })
    .into_cloneable_boxed();
  assert_eq!(json!(observe(inline).finish()), expected["inline"]);
  for case in expected["inlineThrown"].as_array().unwrap() {
    let source = rx::throw_error::<u8, _>(case["value"].clone());
    let inline = rx::observable::catch_error_inline_json(source)
      .map(|value| json!({"error": value.unwrap_err().to_string()}))
      .into_cloneable_boxed();
    assert_eq!(json!(observe(inline).finish()), case["notifications"]);
  }

  let mut subject = Subject::<Option<u8>>::shared();
  let immediate = observe(rx::defined(rx::with_immediate_value_or_default(
    subject.clone().into_cloneable_boxed(),
    Some(0),
  )));
  let _ = subject.on_next(None);
  let _ = subject.on_next(Some(1));
  subject.on_termination(Termination::Completed);
  assert_eq!(json!(immediate.finish()), expected["immediate"]);
  let timed = rx::simple_timeout(rx::of("ok"), Duration::from_millis(10), None);
  assert_eq!(json!(observe(timed).finish()), expected["immediateTimeout"]);
}

#[test]
fn switching_drops_the_old_branch_and_waits_for_the_active_branch() {
  let mut input = Subject::<bool>::shared();
  let mut left = BehaviorSubject::<i32>::shared(0);
  let mut right = BehaviorSubject::<i32>::shared(10);
  let switched = observe(rx::switch_map(input.clone().into_cloneable_boxed(), {
    let left = left.clone().into_cloneable_boxed();
    let right = right.clone().into_cloneable_boxed();
    move |is_left| if is_left { left.clone() } else { right.clone() }
  }));
  let _ = input.on_next(true);
  let _ = left.on_next(1);
  let _ = input.on_next(false);
  let _ = left.on_next(2);
  input.on_termination(Termination::Completed);
  let _ = right.on_next(11);
  right.on_termination(Termination::Completed);
  assert_eq!(json!(switched.finish()), traces()["switchMap"]);

  let order = Arc::new(Mutex::new(Vec::new()));
  let switched = rx::switch_map(rx::from_iter([1, 2]), {
    let order = order.clone();
    move |value| {
      order.lock().unwrap().push(format!("open {value}"));
      let cleanup = order.clone();
      rx::never::<i32>()
        .do_after_disposal(move || cleanup.lock().unwrap().push(format!("close {value}")))
        .into_cloneable_boxed()
    }
  });
  let live = observe(switched);
  assert_eq!(*order.lock().unwrap(), ["open 1", "close 1", "open 2"]);
  assert!(live.finish().is_empty());
  assert_eq!(json!(*order.lock().unwrap()), traces()["switchOrder"]);
}

#[test]
fn take_until_treats_silent_completion_differently_from_a_notification_or_error() {
  let source = rx::from_iter([1, 2]);
  let silent = rx::take_until(source.clone(), rx::empty::<bool>());
  let early = rx::take_until(source.clone(), rx::of(true));
  let failure = rx::take_until(
    source.with_error_type().into_cloneable_boxed(),
    rx::throw_error::<bool, _>("failed"),
  );
  assert_eq!(
    json!({
      "silent": observe(silent).finish(),
      "emitted": observe(early).finish(),
      "error": observe(failure).finish(),
    }),
    traces()["until"]
  );
}

#[test]
fn synchronous_combinations_match_applesauce_array_and_record_operators() {
  let shared = rx::combine_latest_by(rx::from_iter([1, 2]), |source| {
    vec![source.clone(), source.map(|n| n * 2).into_cloneable_boxed()]
  });
  let fields = rx::combine_latest_by(rx::from_iter([1, 2]), |source| {
    (
      source.clone(),
      source.clone().map(|n| n % 2 == 0).into_cloneable_boxed(),
      source.map(|n| n.to_string()).into_cloneable_boxed(),
    )
  })
  .map(|(latest, even, text)| json!({"latest": latest, "isEven": even, "str": text}))
  .into_cloneable_boxed();
  let indices = rx::combine_latest_by_index(
    rx::from_iter([vec![1, 1], vec![3, 4], vec![5], vec![]]),
    |source, i| source.map(move |n| n * (i + 1)).into_cloneable_boxed(),
  );
  let keys = rx::combine_latest_by_key(
    rx::from_iter([
      IndexMap::from([("a", 1), ("bb", 2)]),
      IndexMap::from([("bb", 3)]),
      IndexMap::new(),
    ]),
    |source, key| source.map(move |n| n + key.len()).into_cloneable_boxed(),
  );
  let values = rx::combine_latest_by_value(
    rx::from_iter([vec![1, 2, 1], vec![2, 1], vec![1], vec![]]),
    |n| rx::of(n * 2),
  )
  .map(|items| items.into_iter().collect::<Vec<_>>())
  .into_cloneable_boxed();
  assert_eq!(
    json!({
      "static":observe(shared).finish(),
      "fields":observe(fields).finish(),
      "indices":observe(indices).finish(),
      "keys":observe(keys).finish(),
      "values":observe(values).finish(),
    }),
    traces()["branches"]
  );
}

#[test]
fn mapped_events_keep_markers_and_skip_rejected_or_duplicate_events() {
  #[derive(Clone)]
  struct Store;
  impl rx::EventSink for Store {
    fn add(&self, event: Event) -> Option<Event> {
      (event.id != "bad").then_some(event)
    }
  }
  fn event(id: &str) -> rx::EventMessage {
    rx::EventMessage::Event(Event {
      id: id.into(),
      kind: 1,
      pubkey: String::new(),
      tags: vec![],
      content: String::new(),
      sig: String::new(),
      created_at: 0,
    })
  }
  let source = rx::from_iter([
    event("a"),
    event("a"),
    rx::EventMessage::Marker("EOSE".into()),
    event("bad"),
    event("b"),
    rx::EventMessage::Marker("CLOSED".into()),
  ]);
  let mapped = rx::map_events_to_store(source, Store, true)
    .map(|message| match message {
      rx::EventMessage::Event(event) => event.id,
      rx::EventMessage::Marker(s) => s,
    })
    .into_cloneable_boxed();
  assert_eq!(json!(observe(mapped).finish()), traces()["mapped"]);
}

#[tokio::test]
async fn async_store_markers_precede_promise_results_and_completion_waits_for_inserts() {
  use rx::EventMessage::{Event, Marker};
  let source = rx::from_iter([
    Event(note("a", 1)),
    Event(note("a", 1)),
    Marker("EOSE".into()),
    Event(note("bad", 1)),
    Event(note("b", 2)),
    Marker("CLOSED".into()),
  ]);
  let view = rx::map_events_to_store_async(
    source,
    |event: rustic_applesauce::Event| async move { (event.id != "bad").then_some(event) },
    true,
    Capacity::new(6).unwrap(),
  );
  let mut output = rx::try_bounded(view, Capacity::new(6).unwrap());
  let mut values = Vec::new();
  while let Some(value) = output.next().await {
    values.push(match value.unwrap() {
      Event(event) => event.id,
      Marker(marker) => marker,
    });
  }
  values.push("complete".to_owned());
  assert_eq!(json!(values), traces()["asyncMapped"]);
}

fn note(id: &str, created_at: u64) -> Event {
  Event {
    id: id.into(),
    created_at,
    kind: 1,
    pubkey: String::new(),
    tags: vec![],
    content: String::new(),
    sig: String::new(),
  }
}

#[test]
fn equal_dates_and_batch_and_latest_claim_lifetimes_match_applesauce() {
  #[derive(Clone, Default)]
  struct Owner(Arc<Mutex<Vec<String>>>);

  impl rx::EventClaims for Owner {
    fn claim(&self, event: &Event) {
      self.0.lock().unwrap().push(format!("+{}", event.id));
    }
    fn remove_claim(&self, event: &Event) {
      self.0.lock().unwrap().push(format!("-{}", event.id));
    }
  }

  let a = note("a", 1);
  let b = note("b", 2);
  let c = note("c", 2);
  let mut items = [a.clone(), b.clone(), c.clone(), b.clone()]
    .map(rx::EventMessage::Event)
    .to_vec();
  items.push(rx::EventMessage::Marker("EOSE".into()));
  let timeline = rx::map_events_to_timeline(rx::from_iter(items))
    .map(|events| events.into_iter().map(|event| event.id).collect::<Vec<_>>())
    .into_cloneable_boxed();
  assert_eq!(json!(observe(timeline).finish()), traces()["timeline"]);

  let batch = Owner::default();
  let latest = Owner::default();
  let groups = rx::from_iter([
    vec![a.clone(), a.clone(), b.clone()],
    vec![b.clone(), c.clone()],
  ]);
  let updates = rx::from_iter([Some(a.clone()), Some(a), Some(b), None, Some(c)]);
  observe(rx::claim_events(groups, batch.clone())).finish();
  observe(rx::claim_latest(updates, latest.clone())).finish();
  assert_eq!(
    json!({"batch": *batch.0.lock().unwrap(), "latest": *latest.0.lock().unwrap()}),
    traces()["claims"]
  );
}

#[test]
fn keyed_routing_and_shared_object_membership_match_applesauce() {
  let a = Arc::new(note("a", 1));
  let b = Arc::new(note("b", 2));
  let source = rx::from_iter([(*a).clone(), (*b).clone(), note("a", 3)]);
  let router = rx::KeyedRouter::new(source, |event| event.id.clone());
  let route = router
    .route("a")
    .map(|event| event.created_at)
    .into_cloneable_boxed();
  assert_eq!(json!(observe(route).finish()), traces()["routed"]);

  let mut arrays = Subject::shared();
  let mut updates = Subject::shared();
  let source = rx::observable::watch_events_by_identity(
    arrays.clone().into_cloneable_boxed(),
    updates.clone().into_cloneable_boxed(),
  )
  .map(|events| {
    events
      .into_iter()
      .map(|event| event.id.clone())
      .collect::<Vec<_>>()
  })
  .into_cloneable_boxed();
  let trace = observe(source);
  let _ = arrays.on_next(vec![a.clone()]);
  let _ = updates.on_next(Arc::new((*a).clone()));
  let _ = updates.on_next(a.clone());
  let _ = arrays.on_next(vec![b.clone()]);
  let _ = updates.on_next(a);
  let _ = updates.on_next(b);
  arrays.on_termination(Termination::Completed);
  updates.on_termination(Termination::Completed);
  assert_eq!(json!(trace.finish()), traces()["watched"]);
}

#[tokio::test(start_paused = true)]
async fn timeout_with_ignored_values_matches_the_rxjs_virtual_clock() {
  let mut source = Subject::<&str>::shared();
  let ms = Duration::from_millis(1);
  let output = rx::timeout_with_ignore_or(
    source.clone().into_cloneable_boxed(),
    Some(5 * ms),
    Some(5 * ms),
    |v| *v == "i",
    || rx::of("t"),
  );
  let start = tokio::time::Instant::now();
  let seen = Arc::new(Mutex::new(Vec::new()));
  let next = seen.clone();
  let done = seen.clone();
  let _subscription = output.subscribe_with_callback(
    move |v| next.lock().unwrap().push((start.elapsed().as_millis(), v)),
    move |_| {
      done
        .lock()
        .unwrap()
        .push((start.elapsed().as_millis(), "complete"))
    },
  );
  for (elapsed, value) in [(2, "n"), (5, "i"), (7, ""), (8, "i"), (13, "n")] {
    tokio::task::yield_now().await;
    tokio::time::advance(ms * elapsed - start.elapsed()).await;
    tokio::task::yield_now().await;
    if !value.is_empty() {
      let _ = source.on_next(value);
    }
  }
  assert_eq!(json!(*seen.lock().unwrap()), traces()["ignored"]);
}

#[tokio::test]
async fn stream_bridge_makes_slow_reader_loss_explicit() {
  let expected = &traces()["bounded"];
  let input: Vec<u8> = serde_json::from_value(expected["input"].clone()).unwrap();
  let capacity = Capacity::new(expected["capacity"].as_u64().unwrap() as usize).unwrap();
  let mut stream = rx::bounded(rx::from_iter(input), capacity);
  assert_eq!(
    stream.next().await,
    Some(Err(StreamError::Lagged {
      missed: expected["missed"].as_u64().unwrap()
    }))
  );
  let retained = stream.map(Result::unwrap).collect::<Vec<_>>().await;
  assert_eq!(json!(retained), expected["retained"]);
}
