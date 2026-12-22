use super::*;
use crate::rx::{self, BehaviorSubject, Termination};
use std::convert::Infallible;
use std::sync::atomic::{AtomicUsize, Ordering};

fn event() -> Event {
  Event {
    id: "1".into(),
    pubkey: "p".into(),
    created_at: 1,
    kind: 1,
    tags: vec![],
    content: "note".into(),
    sig: "sig".into(),
  }
}

#[derive(Clone, Default)]
struct Store(Arc<Mutex<Vec<Event>>>);

impl EventSink for Store {
  fn add(&self, event: Event) -> Option<Event> {
    self.0.lock().push(event.clone());
    Some(event)
  }
}

#[test]
fn relay_operators_preserve_duplicates_and_observe_eose_boundaries() {
  let store = Store::default();
  let incoming = rx::from_iter([
    SubscriptionEvent::Event(event()),
    SubscriptionEvent::Eose,
    SubscriptionEvent::Event(event()),
    SubscriptionEvent::Closed {
      message: "end".into(),
    },
  ]);
  let filtered = only_events(store_events(incoming.clone(), store.clone()));
  let values = Arc::new(Mutex::new(Vec::new()));
  let out = values.clone();
  let _sub = filtered.subscribe_with_callback(
    move |value| out.lock().push(value),
    |t| assert_eq!(t, Termination::Completed),
  );
  assert_eq!(*values.lock(), [event(), event()]);
  assert_eq!(*store.0.lock(), [event(), event()]);
  for (inclusive, expected) in [(true, vec!["EVENT", "EOSE"]), (false, vec!["EVENT"])] {
    let events = Arc::new(Mutex::new(Vec::new()));
    let out = events.clone();
    let _sub = complete_on_eose(incoming.clone(), inclusive).subscribe_with_callback(
      move |value| {
        out
          .lock()
          .push(if matches!(value, SubscriptionEvent::Eose) {
            "EOSE"
          } else {
            "EVENT"
          })
      },
      |t| assert_eq!(t, Termination::Completed),
    );
    assert_eq!(*events.lock(), expected);
  }
  let mut source = Subject::<SubscriptionEvent>::shared();
  let done = Arc::new(Mutex::new(false));
  let seen = done.clone();
  let _sub = complete_on_eose(source.clone().into_cloneable_boxed(), true)
    .subscribe_with_callback(|_| {}, move |_| *seen.lock() = true);
  let _ = source.on_next(SubscriptionEvent::Eose);
  assert!(*done.lock());
}

fn gather<T: Send + 'static, E: Send + 'static>(
  input: Rx<T, E>,
) -> (Vec<T>, Option<Termination<E>>) {
  let values = Arc::new(Mutex::new(Vec::new()));
  let done = Arc::new(Mutex::new(None));
  let (out, terminal) = (values.clone(), done.clone());
  let sub = input.subscribe_with_callback(
    move |value| out.lock().push(value),
    move |t| *terminal.lock() = Some(t),
  );
  drop(sub);
  let results = std::mem::take(&mut *values.lock());
  let end = done.lock().take();
  (results, end)
}

#[test]
fn complete_when_tests_the_trigger_before_forwarding_and_shares_one_subscription() {
  let count = Arc::new(AtomicUsize::new(0));
  let activations = count.clone();
  let input = rx::defer(move || {
    activations.fetch_add(1, Ordering::SeqCst);
    rx::from_iter([1, 2, 3, 4, 5])
  });
  assert_eq!(
    gather(complete_when(input.clone(), |source| source
      .map(|v| v == 3)
      .into_cloneable_boxed())),
    (vec![1, 2], Some(Termination::Completed))
  );
  assert_eq!(count.load(Ordering::SeqCst), 1);
  assert_eq!(
    gather(complete_when_checked(
      input.clone(),
      |stream| stream,
      |v| *v > 10
    ))
    .0,
    [1, 2, 3, 4, 5]
  );
  assert_eq!(
    gather(complete_when(input, |_| rx::empty())).0,
    [1, 2, 3, 4, 5]
  );
}

#[test]
fn complete_when_propagates_both_terminal_paths_to_the_condition() {
  for result in [Termination::Completed, Termination::Error("rejected")] {
    let seen = Arc::new(Mutex::new(None));
    let out = seen.clone();
    let source = if result == Termination::Completed {
      rx::from_iter([1, 2])
        .with_error_type::<&str>()
        .into_cloneable_boxed()
    } else {
      rx::throw_error("rejected")
    };
    let (values, end) = gather(complete_when(source, move |s| {
      let out = out.clone();
      s.do_before_termination(move |value| *out.lock() = Some(value.clone()))
        .map(|_| false)
        .into_cloneable_boxed()
    }));
    assert_eq!(
      values,
      if result == Termination::Completed {
        vec![1, 2]
      } else {
        vec![]
      }
    );
    assert_eq!(end.as_ref(), Some(&result));
    assert_eq!(seen.lock().as_ref(), Some(&result));
  }
}

#[test]
fn reverse_switch_installs_the_new_subscription_before_disposing_the_old() {
  let changes = Arc::new(Mutex::new(vec![]));
  let log = changes.clone();
  let mut source = Subject::<i32>::shared();
  let mut inner = Subject::<()>::shared();
  let events = inner.clone();
  let output = reverse_switch_map(source.clone().into_cloneable_boxed(), move |v, i| {
    let opening = log.clone();
    let closing = log.clone();
    events
      .clone()
      .do_before_subscription(move || opening.lock().push(v))
      .do_after_disposal(move || closing.lock().push(-v))
      .map(move |_| (v, i))
      .into_cloneable_boxed()
  });
  let values = Arc::new(Mutex::new(vec![]));
  let out = values.clone();
  let complete = Arc::new(Mutex::new(false));
  let done = complete.clone();
  let sub = output.subscribe_with_callback(
    move |value| out.lock().push(value),
    move |_| *done.lock() = true,
  );
  for x in 1..=4 {
    let _ = source.on_next(x);
  }
  assert_eq!(*changes.lock(), [1, 2, -1, 3, -2, 4, -3]);
  source.on_termination(Termination::Completed);
  assert!(!*complete.lock());
  let _ = inner.on_next(());
  assert_eq!(*values.lock(), [(4, 3)]);
  inner.on_termination(Termination::Completed);
  assert!(*complete.lock());
  drop(sub);
  assert_eq!(*changes.lock(), [1, 2, -1, 3, -2, 4, -3, -4]);
}

#[test]
fn reverse_switch_forwards_previous_values_emitted_during_new_subscription() {
  let mut outer = Subject::<bool>::shared();
  let mut first = Subject::<u32>::shared();
  let inner = first.clone();
  let output = reverse_switch_map(outer.clone().into_cloneable_boxed(), move |next, _| {
    let inner = inner.clone();
    if next {
      rx::defer(move || {
        let _ = inner.clone().on_next(2);
        rx::of(3)
      })
    } else {
      inner.into_cloneable_boxed()
    }
  });
  let values = Arc::new(Mutex::new(Vec::new()));
  let out = values.clone();
  let _subscription = output.subscribe_with_callback(move |value| out.lock().push(value), |_| {});
  let _ = outer.on_next(false);
  let _ = first.on_next(1);
  let _ = outer.on_next(true);
  let _ = first.on_next(4);
  assert_eq!(*values.lock(), [1, 2, 3]);
}

#[test]
fn reverse_switch_preserves_synchronous_empty_and_error_cases() {
  assert_eq!(
    gather(reverse_switch_map(rx::from_iter([1, 2, 3]), |v, _| {
      rx::from_iter([v * 10, v * 100])
    })),
    (
      vec![10, 100, 20, 200, 30, 300],
      Some(Termination::Completed)
    )
  );
  assert_eq!(
    gather(reverse_switch_map(rx::empty::<i32>(), |v, _| rx::of(v))),
    (vec![], Some(Termination::Completed))
  );
  assert_eq!(
    gather(reverse_switch_map(rx::of(1), |_, _| rx::empty::<u32>())),
    (vec![], Some(Termination::Completed))
  );
  let input = rx::from_iter([1, 2, 3])
    .with_error_type::<&str>()
    .into_cloneable_boxed();
  assert_eq!(
    gather(try_reverse_switch_map(input.clone(), |v, index| {
      if index == 1 {
        Err("project failed")
      } else {
        Ok(rx::of(v).with_error_type().into_cloneable_boxed())
      }
    })),
    (vec![1], Some(Termination::Error("project failed")))
  );
  assert_eq!(
    gather(reverse_switch_map(input, |v, _| if v == 2 {
      rx::throw_error("inner")
    } else {
      rx::of(v).with_error_type().into_cloneable_boxed()
    })),
    (vec![1], Some(Termination::Error("inner")))
  );
}

#[tokio::test(start_paused = true)]
async fn reverse_switch_keeps_inline_values_then_waits_for_the_last_delayed_value() {
  use crate::streams::Capacity;
  use futures_util::StreamExt;
  use std::time::Duration;

  let output = reverse_switch_map(rx::from_iter([1, 2]), |v, _| {
    if v == 1 {
      rx::of(v)
    } else {
      rx::cold(move || {
        futures_util::stream::once(async move {
          tokio::time::sleep(Duration::from_millis(10)).await;
          v
        })
      })
    }
  });
  let mut stream = rx::bounded(output, Capacity::new(4).unwrap());
  for expected in [1, 2] {
    assert_eq!(stream.next().await.unwrap().unwrap(), expected);
  }
  assert!(stream.next().await.is_none());
}

#[derive(Clone)]
struct Tracker {
  denied: BehaviorSubject<Vec<String>>,
  seen: Arc<Mutex<HashSet<String>>>,
}
impl RelayLivenessSource for Tracker {
  fn unhealthy_observable(&self) -> Rx<Vec<String>> {
    self.denied.clone().into_cloneable_boxed()
  }
  fn note_seen(&self, url: &str) {
    self.seen.lock().insert(url.to_owned());
  }
}
impl RelayPointerHints for Option<Vec<String>> {
  fn relays_mut(&mut self) -> Option<&mut Vec<String>> {
    self.as_mut()
  }
}
type Boxes = (Option<Vec<String>>, Option<Vec<String>>);
impl MailboxHints for Boxes {
  fn inboxes_mut(&mut self) -> Option<&mut Vec<String>> {
    self.0.as_mut()
  }
  fn outboxes_mut(&mut self) -> Option<&mut Vec<String>> {
    self.1.as_mut()
  }
}

#[test]
fn empty_relay_hints_wait_for_liveness_completion() {
  let mut tracker = Tracker {
    denied: BehaviorSubject::shared(Vec::new()),
    seen: Arc::default(),
  };
  let completed = Arc::new(Mutex::new(false));
  let finished = completed.clone();
  let observed = Arc::new(Mutex::new(Vec::new()));
  let values = observed.clone();
  let _subscription = ignore_unhealthy_relays(rx::empty(), tracker.clone())
    .subscribe_with_callback(
      move |value| values.lock().push(value),
      move |termination| *finished.lock() = matches!(termination, Termination::Completed),
    );
  assert!(!*completed.lock());
  let _ = tracker.denied.on_next(vec!["wss://dead.example".into()]);
  assert!(!*completed.lock());
  tracker.denied.on_termination(Termination::Completed);
  assert!(*completed.lock());
  assert!(observed.lock().is_empty());
}

#[test]
fn liveness_operators_cache_per_subscription_and_reapply_current_hints() {
  let mut tracker = Tracker {
    denied: BehaviorSubject::shared(vec!["WSS://DEAD.example:443/".into(), "not a url".into()]),
    seen: Arc::default(),
  };
  let hints = vec![
    "wss://live.example".to_owned(),
    "wss://dead.example/".to_owned(),
    "not a url".to_owned(),
    "wss://live.example".to_owned(),
  ];
  let allowed = vec![hints[0].clone(), hints[3].clone()];
  let values = Arc::new(Mutex::new(vec![]));
  let out = values.clone();
  let input = rx::of(vec![None, Some(hints.clone()), Some(hints.clone())]);
  let a = ignore_unhealthy_relays_on_pointers(input, tracker.clone()).subscribe_with_callback(
    move |value| out.lock().push(value),
    |_: Termination<Infallible>| {},
  );
  assert_eq!(
    values.lock()[0],
    vec![None, Some(allowed.clone()), Some(allowed.clone())]
  );
  assert_eq!(*tracker.seen.lock(), hints.iter().cloned().collect());
  let (mailboxes, _) = gather(ignore_unhealthy_mailboxes(
    rx::from_iter([
      (Some(hints.clone()), Some(hints.clone())),
      (None, Some(vec![])),
    ]),
    tracker.clone(),
  ));
  // A synchronous completed source contributes its latest item to combineLatest.
  assert_eq!(mailboxes, [(None, Some(vec![]))]);
  let (mailboxes, _) = gather(ignore_unhealthy_mailboxes(
    rx::of((Some(hints.clone()), Some(hints.clone()))),
    tracker.clone(),
  ));
  assert_eq!(mailboxes, [(Some(allowed.clone()), Some(allowed.clone()))]);
  let _ = tracker.denied.on_next(vec![]);
  assert_eq!(
    values.lock()[1],
    vec![None, Some(hints.clone()), Some(hints.clone())]
  );
  drop(a);
  let _ = tracker.denied.on_next(vec![hints[0].clone()]);
  assert_eq!(values.lock().len(), 2);
  assert_eq!(
    gather(ignore_unhealthy_relays(
      rx::of(hints.clone()),
      tracker.clone()
    ))
    .0,
    [hints[1..3].to_vec()]
  );
  let cache = Exclusions::new(vec![hints[0].clone()]);
  let long = "x".repeat(4097);
  assert!(cache.allows(&long));
  assert_eq!(cache.eligibility.lock().len(), 0);
  for n in 0..1100 {
    assert!(cache.allows(&format!("wss://live-{n}.example/")));
  }
  assert_eq!(cache.eligibility.lock().len(), 1024);
  assert!(!cache.allows(&hints[0]));
}

#[test]
fn filters_native_event_address_and_profile_pointers_without_changing_targets() {
  use crate::helpers::{AddressPointer, EventPointer, ProfilePointer};
  let tracker = Tracker {
    denied: BehaviorSubject::shared(vec!["wss://dead.example/".into()]),
    seen: Arc::default(),
  };
  let relays = vec![
    "wss://live.example/".to_owned(),
    "wss://dead.example".to_owned(),
  ];
  let profile = ProfilePointer {
    pubkey: "pk".into(),
    relays: relays.clone(),
  };
  let event = EventPointer {
    id: "ev".into(),
    relays: relays.clone(),
    ..Default::default()
  };
  let address = AddressPointer {
    identifier: "id".into(),
    relays: relays.clone(),
    ..Default::default()
  };
  let (profiles, _) = gather(ignore_unhealthy_relays_on_pointers(
    rx::of(vec![profile]),
    tracker.clone(),
  ));
  let (events, _) = gather(ignore_unhealthy_relays_on_pointers(
    rx::of(vec![event]),
    tracker.clone(),
  ));
  let (addresses, _) = gather(ignore_unhealthy_relays_on_pointers(
    rx::of(vec![address]),
    tracker,
  ));
  assert_eq!(profiles[0][0].pubkey, "pk");
  assert_eq!(events[0][0].id, "ev");
  assert_eq!(addresses[0][0].identifier, "id");
  for filtered in [
    &profiles[0][0].relays,
    &events[0][0].relays,
    &addresses[0][0].relays,
  ] {
    assert_eq!(filtered, &relays[..1]);
  }
}

#[test]
fn filters_optional_mailbox_model_snapshots_and_preserves_absence() {
  use crate::models::Mailboxes;
  let tracker = Tracker {
    denied: BehaviorSubject::shared(vec!["wss://unhealthy.example/".into()]),
    seen: Arc::default(),
  };
  let boxes = Mailboxes {
    inboxes: vec!["wss://unhealthy.example".into()],
    outboxes: vec!["wss://healthy.example".into()],
  };
  let (results, _) = gather(ignore_unhealthy_mailboxes(
    rx::of(Some(boxes)),
    tracker.clone(),
  ));
  let value = results[0].as_ref().unwrap();
  assert!(value.inboxes.is_empty());
  assert_eq!(value.outboxes, ["wss://healthy.example"]);
  let (empty, _) = gather(ignore_unhealthy_mailboxes(
    rx::of(None::<Mailboxes>),
    tracker,
  ));
  assert_eq!(empty, [None]);
}
