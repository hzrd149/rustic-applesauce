use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{FutureExt, StreamExt, stream};
use tokio::time::{advance, timeout};

use super::*;
use crate::Event;

pub(super) fn capacity(value: usize) -> Capacity {
  Capacity::new(value).unwrap()
}

pub(super) fn note(id: &str, created_at: u64) -> Event {
  Event {
    id: id.into(),
    pubkey: "alice".into(),
    created_at,
    kind: 1,
    tags: vec![],
    content: id.into(),
    sig: String::new(),
  }
}

type Recording<T, E> = (
  Subscription,
  Arc<Mutex<Vec<T>>>,
  Arc<Mutex<Option<Termination<E>>>>,
);

pub(super) fn collect<T: Send + 'static, E: Send + 'static>(source: Rx<T, E>) -> Recording<T, E> {
  let values = Arc::new(Mutex::new(Vec::new()));
  let end = Arc::new(Mutex::new(None));
  let captured = values.clone();
  let finished = end.clone();
  let sub = source.subscribe_with_callback(
    move |value| captured.lock().unwrap().push(value),
    move |termination| *finished.lock().unwrap() = Some(termination),
  );
  (sub, values, end)
}

#[derive(Clone)]
struct TestSource(Arc<AtomicUsize>);

impl Source for TestSource {
  type Event = usize;

  fn events(&self) -> BoxStream<usize> {
    Box::pin(stream::iter([self.0.fetch_add(1, Ordering::SeqCst)]))
  }
}

#[tokio::test]
async fn priming_preserves_the_first_item_and_does_not_poll_past_completion() {
  let polls = Arc::new(AtomicUsize::new(0));
  let count = polls.clone();
  let mut items = primed(async_stream::stream! {
    count.fetch_add(1, Ordering::Relaxed);
    yield Ok(1);
    count.fetch_add(1, Ordering::Relaxed);
    yield Err("failed");
  });
  assert_eq!(polls.load(Ordering::Relaxed), 1);
  assert_eq!(items.next().await, Some(Ok(1)));
  assert_eq!(polls.load(Ordering::Relaxed), 1);
  assert_eq!(items.next().await, Some(Err("failed")));
  assert_eq!(items.next().await, None);
  assert_eq!(items.next().await, None);
  let mut finished = primed(stream::poll_fn({
    let mut complete = false;
    move |_| {
      assert!(!std::mem::replace(&mut complete, true));
      std::task::Poll::Ready(None::<u8>)
    }
  }));
  assert_eq!(finished.next().await, None);
}

#[tokio::test(start_paused = true)]
async fn priming_attaches_hot_inputs_synchronously_and_preserves_later_wakeups() {
  let mut source = Subject::<u8>::shared();
  let mut items = primed(bounded(source.clone().into_cloneable_boxed(), capacity(2)));
  let _ = source.on_next(1);
  assert_eq!(items.next().now_or_never(), Some(Some(Ok(1))));
  let producer = tokio::spawn(async move {
    let _ = source.on_next(2);
    source.on_termination(Termination::Completed);
  });
  assert_eq!(
    timeout(Duration::from_secs(1), items.next()).await.unwrap(),
    Some(Ok(2))
  );
  producer.await.unwrap();
  assert_eq!(items.next().await, None);
}

#[test]
fn never_keeps_observer_resources_alive_until_unsubscribed() {
  use tokio::sync::oneshot::{self, error::TryRecvError};
  let (sender, mut receiver) = oneshot::channel();
  let live = never::<u8>()
    .do_finally(move || sender.send(()).unwrap())
    .subscribe_with_callback(drop, drop);
  assert_eq!(receiver.try_recv(), Err(TryRecvError::Empty));
  drop(live);
  assert_eq!(receiver.try_recv(), Ok(()));
}

#[test]
fn dropping_a_primed_input_before_handoff_detaches_the_observer() {
  let source = Subject::<u8>::shared();
  let disposals = Arc::new(AtomicUsize::new(0));
  let released = disposals.clone();
  let input = source
    .clone()
    .do_after_disposal(move || {
      released.fetch_add(1, Ordering::SeqCst);
    })
    .into_cloneable_boxed();
  let stream = primed(bounded(input, capacity(1)));
  assert_eq!(disposals.load(Ordering::SeqCst), 0);
  drop(stream);
  assert_eq!(disposals.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn source_views_are_recreated_only_when_subscribed() {
  let views = Arc::new(AtomicUsize::new(0));
  let source = from_source(TestSource(views.clone()));
  drop(bounded(source.clone(), capacity(1)));
  assert_eq!(views.load(Ordering::SeqCst), 0);
  assert_eq!(first_value_from(source.clone()).await, Ok(0));
  assert_eq!(get_observable_value(source).await, Ok(1));
  let mut subject = BehaviorSubject::<usize>::shared(2);
  assert_eq!(get_observable_value(&subject), 2);
  let _ = subject.on_next(3);
  assert_eq!(get_observable_value(subject), 3);
}

#[tokio::test]
async fn source_views_attach_before_the_first_same_turn_notification() {
  #[derive(Clone)]
  struct HotSource(Subject<u8>);

  impl Source for HotSource {
    type Event = u8;

    fn events(&self) -> BoxStream<u8> {
      latest(self.0.clone().into_cloneable_boxed())
    }
  }

  let mut input = Subject::shared();
  let mut output = bounded(from_source(HotSource(input.clone())), capacity(1));
  assert!(output.next().now_or_never().is_none());
  let _ = input.on_next(7);
  input.on_termination(Termination::Completed);
  assert_eq!(output.collect::<Vec<_>>().await, [Ok(7)]);
}

#[tokio::test(start_paused = true)]
async fn ready_jobs_keep_input_order_while_blocked_work_drains_on_completion_or_cancels_on_error() {
  for ending in [Termination::Completed, Termination::Error("failure")] {
    let mut source = Subject::<u8, &str>::shared();
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let release = gate.clone();
    let view = operators::project_async(
      source.clone().into_cloneable_boxed(),
      capacity(3),
      capacity(4),
      move |item| {
        if item == 0 {
          return operators::Projection::Immediate(item);
        }
        let gate = gate.clone();
        operators::Projection::Pending(async move {
          if item == 1 {
            gate.acquire().await.unwrap().forget();
          }
          item
        })
      },
    );
    let mut output = try_bounded(view, capacity(4));
    assert!(output.next().now_or_never().is_none());
    tokio::task::yield_now().await;
    for item in [1, 2, 0, 3] {
      let _ = source.on_next(item);
    }
    timeout(Duration::from_secs(2), async {
      for expected in [0, 2, 3] {
        assert_eq!(output.next().await, Some(Ok(expected)));
      }
      source.on_termination(ending.clone());
      tokio::task::yield_now().await;
      match ending {
        Termination::Completed => {
          assert!(output.next().now_or_never().is_none());
          release.add_permits(1);
          assert_eq!(output.next().await, Some(Ok(1)));
        }
        Termination::Error(error) => {
          assert_eq!(
            output.next().await,
            Some(Err(DeliveryError::Source(DeliveryError::Source(error))))
          );
        }
      }
      assert_eq!(output.next().await, None);
    })
    .await
    .unwrap();
  }
}

#[tokio::test]
async fn last_observer_releases_the_single_shared_operation_lease() {
  struct Lease(tokio::sync::oneshot::Sender<()>);
  let (acquired, mut receipts) = tokio::sync::mpsc::channel(2);
  let spec = OperationSpec::<u8, &'static str, _>::new(move || {
    let (release, released) = tokio::sync::oneshot::channel();
    acquired.try_send(released).unwrap();
    let lease = Lease(release);
    assert!(!lease.0.is_closed());
    Ok((lease, Box::pin(stream::pending())))
  });
  let shared = share_replay(from_operation(spec), 1, true);
  let mut first = try_bounded(shared.clone(), capacity(1));
  assert!(receipts.try_recv().is_err());
  assert!(first.next().now_or_never().is_none());
  let mut released = receipts.try_recv().unwrap();
  let mut second = try_bounded(shared.clone(), capacity(1));
  assert!(second.next().now_or_never().is_none());
  drop(first);
  tokio::task::yield_now().await;
  assert!(receipts.try_recv().is_err());
  assert!(
    released
      .try_recv()
      .is_err_and(|e| e == tokio::sync::oneshot::error::TryRecvError::Empty)
  );
  drop(second);
  assert!(
    timeout(Duration::from_secs(2), released)
      .await
      .unwrap()
      .is_err()
  );
  let mut third = try_bounded(shared, capacity(1));
  assert!(third.next().now_or_never().is_none());
  let released = receipts.recv().await.unwrap();
  drop(third);
  assert!(
    timeout(Duration::from_secs(2), released)
      .await
      .unwrap()
      .is_err()
  );
}

#[tokio::test]
async fn operation_failures_and_later_values_follow_rx_termination_rules() {
  let spec = OperationSpec::<u8, &'static str, ()>::new(|| Err("activation failed"));
  assert_eq!(
    first_value_from(from_operation(spec)).await,
    Err(ValueError::Source("activation failed"))
  );
  let source = try_cold(|| stream::iter([Ok(1), Err("failure"), Ok(2)]));
  assert_eq!(
    try_bounded(source.clone(), capacity(5))
      .collect::<Vec<_>>()
      .await,
    vec![Ok(1), Err(DeliveryError::Source("failure"))]
  );
  assert_eq!(
    last_value_from(source.clone()).await,
    Err(ValueError::Source("failure"))
  );
  let result = bounded(catch_error_inline(source), capacity(5))
    .collect::<Vec<_>>()
    .await;
  assert_eq!(result, vec![Ok(Ok(1)), Ok(Err("failure"))]);
}

#[tokio::test]
async fn first_and_last_distinguish_empty_source_error_and_none() {
  assert_eq!(
    first_value_from(empty::<i32>()).await,
    Err(ValueError::Empty)
  );
  assert_eq!(
    last_value_from(empty::<i32>()).await,
    Err(ValueError::Empty)
  );
  assert_eq!(first_value_from(of(None::<i32>)).await, Ok(None));
  assert_eq!(last_value_from(from_iter([1, 2])).await, Ok(2));
  assert_eq!(
    first_value_from(throw_error::<i32, _>("bad")).await,
    Err(ValueError::Source("bad"))
  );
}

#[test]
fn inline_errors_preserve_typed_failures_and_complete_instead_of_terminating_with_error() {
  let (_, values, end) = collect(catch_error_inline(from_iter([1, 2, 3])));
  assert_eq!(*values.lock().unwrap(), [Ok(1), Ok(2), Ok(3)]);
  assert_eq!(*end.lock().unwrap(), Some(Termination::Completed));
  let failure = Arc::new(std::io::Error::other("boom"));
  let input = throw_error::<usize, _>(failure.clone());
  let (_, values, end) = collect(catch_error_inline(input));
  let held = values.lock().unwrap();
  assert!(Arc::ptr_eq(held[0].as_ref().unwrap_err(), &failure));
  assert_eq!(*end.lock().unwrap(), Some(Termination::Completed));
}

#[tokio::test]
async fn bounded_lag_is_per_view_resumable_and_precedes_retained_items() {
  let mut input = Subject::<u8>::shared();
  let mut fast = bounded(input.clone().into_cloneable_boxed(), capacity(1));
  let mut slow = bounded(input.clone().into_cloneable_boxed(), capacity(2));
  assert!(fast.next().now_or_never().is_none());
  assert!(slow.next().now_or_never().is_none());
  for i in 1..=4 {
    assert!(input.on_next(i).is_continue());
    assert_eq!(fast.next().await, Some(Ok(i)));
  }
  assert_eq!(
    slow.next().await,
    Some(Err(StreamError::Lagged { missed: 2 }))
  );
  assert_eq!(slow.next().await, Some(Ok(3)));
  let _ = input.on_next(5);
  let _ = input.on_next(6);
  input.on_termination(Termination::Completed);
  assert_eq!(
    slow.collect::<Vec<_>>().await,
    vec![Err(StreamError::Lagged { missed: 1 }), Ok(5), Ok(6)]
  );
}

#[tokio::test]
async fn try_bounded_retains_error_and_final_item_after_lag() {
  let mut input = Subject::<u8, &'static str>::shared();
  let mut view = try_bounded(input.clone().into_cloneable_boxed(), capacity(1));
  assert!(view.next().now_or_never().is_none());
  let _ = input.on_next(1);
  let _ = input.on_next(2);
  input.on_termination(Termination::Error("end"));
  assert_eq!(
    view.collect::<Vec<_>>().await,
    vec![
      Err(DeliveryError::Lagged { missed: 1 }),
      Ok(2),
      Err(DeliveryError::Source("end"))
    ]
  );
}

#[tokio::test]
async fn snapshots_coalesce_and_replay_stays_bounded() {
  let mut input = BehaviorSubject::<u8>::shared(0);
  let mut view = latest(input.clone().into_cloneable_boxed());
  assert_eq!(view.next().await, Some(0));
  let _ = input.on_next(1);
  let _ = input.on_next(2);
  assert_eq!(view.next().await, Some(2));
  input.on_termination(Termination::Completed);
  assert_eq!(view.next().await, None);

  let mut replay = ReplaySubject::<i32>::shared(Some(2));
  for n in 1..=3 {
    let _ = replay.on_next(n);
  }
  replay.clone().on_termination(Termination::Completed);
  assert_eq!(
    bounded(replay.into_cloneable_boxed(), capacity(2))
      .collect::<Vec<_>>()
      .await,
    vec![Ok(2), Ok(3)]
  );
}

#[tokio::test]
async fn cached_completion_survives_late_subscriptions_and_error_restarts() {
  let calls = Arc::new(AtomicUsize::new(0));
  let source = defer({
    let calls = calls.clone();
    move || {
      if calls.fetch_add(1, Ordering::SeqCst) == 0 {
        throw_error("try again")
      } else {
        from_iter([1, 2, 3])
          .with_error_type()
          .into_cloneable_boxed()
      }
    }
  });
  let replay = share_replay(source, 0, true);
  assert_eq!(
    first_value_from(replay.clone()).await,
    Err(ValueError::Source("try again"))
  );
  assert_eq!(last_value_from(replay.clone()).await, Ok(3));
  assert_eq!(first_value_from(replay).await, Ok(3));
  assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[test]
fn disabling_reference_counting_keeps_live_subscription_with_no_observers() {
  let mut source = Subject::<usize>::shared();
  let replay = share_replay(source.clone().into_cloneable_boxed(), 2, false);
  let (sub, values, _) = collect(replay.clone());
  let _ = source.on_next(1);
  drop(sub);
  let _ = source.on_next(2);
  assert_eq!(*values.lock().unwrap(), [1]);
  let (_sub, values, done) = collect(replay);
  assert_eq!(*values.lock().unwrap(), [1, 2]);
  source.on_termination(Termination::Completed);
  assert_eq!(*done.lock().unwrap(), Some(Termination::Completed));
}

#[test]
fn combine_latest_waits_for_every_source_even_after_empty_completion() {
  let mut right = Subject::<usize>::shared();
  let (_sub, values, done) = collect(combine_latest([
    empty(),
    right.clone().into_cloneable_boxed(),
  ]));
  assert!(done.lock().unwrap().is_none());
  let _ = right.on_next(1);
  right.on_termination(Termination::Completed);
  assert!(values.lock().unwrap().is_empty());
  assert_eq!(*done.lock().unwrap(), Some(Termination::Completed));
  let (_sub, values, _) = collect(combine_latest([from_iter([1, 2]), from_iter([3, 4])]));
  assert_eq!(*values.lock().unwrap(), [vec![2, 3], vec![2, 4]]);
  let (_sub, values, _) = collect(merge([from_iter([1, 2]), from_iter([3, 4])]));
  assert_eq!(*values.lock().unwrap(), [1, 2, 3, 4]);
}

#[test]
fn fallback_is_only_emitted_before_a_still_open_silent_source() {
  for (source, expected) in [
    (of(1), vec![1]),
    (never(), vec![0]),
    (empty(), vec![]),
    (share_replay(of(4), 1, true), vec![4]),
  ] {
    let (_s, values, _) = collect(with_immediate_value_or_default(source, 0));
    assert_eq!(*values.lock().unwrap(), expected);
  }
  let mut source = Subject::<i32>::shared();
  let (_s, values, _) = collect(with_immediate_value_or_default(
    source.clone().into_cloneable_boxed(),
    0,
  ));
  let _ = source.on_next(1);
  assert_eq!(*values.lock().unwrap(), [0, 1]);
  let source = combine_latest([of(1), of(2)]);
  let (_, combined, _) = collect(with_immediate_value_or_default(source, vec![0]));
  assert_eq!(*combined.lock().unwrap(), [vec![1, 2]]);
}

const SECOND: Duration = Duration::from_secs(1);

async fn tick(duration: Duration) {
  tokio::task::yield_now().await;
  advance(duration).await;
  tokio::task::yield_now().await;
}

#[tokio::test(start_paused = true)]
async fn timeout_ignores_emissions_without_resetting_first_or_each_deadline() {
  for (first, initial) in [(Some(3 * SECOND), false), (None, true)] {
    let mut source = Subject::<u8>::shared();
    let timed = timeout_with_ignore(
      source.clone().into_cloneable_boxed(),
      first,
      Some(3 * SECOND),
      |v| *v == 0,
    );
    let (_sub, values, done) = collect(timed);
    if initial {
      let _ = source.on_next(4);
    }
    tick(2 * SECOND).await;
    let _ = source.on_next(0);
    assert_eq!(*done.lock().unwrap(), None);
    tick(SECOND).await;
    assert_eq!(
      *done.lock().unwrap(),
      Some(Termination::Error(TimeoutError::Elapsed("Timeout".into())))
    );
    let _ = source.on_next(5);
    assert_eq!(
      *values.lock().unwrap(),
      if initial { vec![4, 0] } else { vec![0] }
    );
  }
}

#[tokio::test(start_paused = true)]
async fn timeout_fallback_replaces_only_the_expired_source_and_preserves_ordinary_failures() {
  let mut source = Subject::<&str>::shared();
  let view = timeout_with_ignore_or(
    source.clone().into_cloneable_boxed(),
    Some(4 * SECOND),
    Some(4 * SECOND),
    |_| false,
    || of("timeout"),
  );
  let (_sub, values, end) = collect(view);
  tick(2 * SECOND).await;
  let _ = source.on_next("a");
  tick(3 * SECOND).await;
  let _ = source.on_next("b");
  tick(3 * SECOND).await;
  assert_eq!(*values.lock().unwrap(), ["a", "b"]);
  tick(SECOND).await;
  let _ = source.on_next("ignored after timeout");
  assert_eq!(*values.lock().unwrap(), ["a", "b", "timeout"]);
  assert_eq!(*end.lock().unwrap(), Some(Termination::Completed));

  for (input, expected) in [
    (
      throw_error::<u8, _>("bad input"),
      Err(ValueError::Source("bad input")),
    ),
    (never().with_error_type().into_cloneable_boxed(), Ok(0)),
  ] {
    let view = timeout_with_ignore_or(
      input,
      Some(SECOND),
      None,
      |_| false,
      || of(0).with_error_type().into_cloneable_boxed(),
    );
    assert_eq!(first_value_from(view).await, expected);
  }
}

#[tokio::test(start_paused = true)]
async fn simple_timeout_disarms_after_first_and_preserves_source_errors() {
  let mut source = Subject::<i32>::shared();
  let timed = simple_timeout(source.clone().into_cloneable_boxed(), SECOND, None);
  let (_sub, values, done) = collect(timed);
  let _ = source.on_next(1);
  tick(5 * SECOND).await;
  let _ = source.on_next(2);
  source.on_termination(Termination::Completed);
  assert_eq!(*values.lock().unwrap(), [1, 2]);
  assert_eq!(*done.lock().unwrap(), Some(Termination::Completed));
  assert_eq!(
    first_value_from(simple_timeout(throw_error::<i32, _>("bad"), SECOND, None)).await,
    Err(ValueError::Source(TimeoutError::Source("bad")))
  );
  assert_eq!(
    first_value_from(simple_timeout(never::<i32>(), SECOND, Some("late".into()))).await,
    Err(ValueError::Source(TimeoutError::Elapsed("late".into())))
  );
  assert_eq!(
    first_value_from(simple_timeout(never::<i32>(), SECOND, None)).await,
    Err(ValueError::Source(TimeoutError::Elapsed("Timeout".into())))
  );
}

#[tokio::test(start_paused = true)]
async fn typed_property_chains_preserve_absences_and_switch_the_active_branch() {
  let values = chainable(from_iter([None, Some(1), Some(2)]))
    .property(|n| n * 2)
    .optional_property(|n| (n > 0).then_some(n));
  assert_eq!(values.clone().first().await, Ok(2));
  let (_, mapped, _) = collect(
    values
      .clone()
      .map(Option::unwrap_or_default)
      .into_cloneable_boxed(),
  );
  assert_eq!(*mapped.lock().unwrap(), [0, 2, 4]);
  assert_eq!(values.last().await, Ok(4));
  let mut root = Subject::<Option<bool>>::shared();
  let mut a = BehaviorSubject::<Option<i32>>::shared(Some(1));
  let b = BehaviorSubject::<Option<i32>>::shared(Some(9));
  let nested = chainable(root.clone().into_cloneable_boxed()).switch_property({
    let a = a.clone();
    move |left| {
      if left {
        a.clone().into_cloneable_boxed()
      } else {
        b.clone().into_cloneable_boxed()
      }
    }
  });
  let (_sub, values, _) = collect(nested.observable);
  let _ = root.on_next(Some(true));
  let _ = a.on_next(Some(2));
  let _ = root.on_next(Some(false));
  let _ = a.on_next(Some(3));
  let _ = root.on_next(None);
  assert_eq!(*values.lock().unwrap(), [Some(1), Some(2), Some(9), None]);
  assert_eq!(
    chainable(never::<Option<i32>>())
      .first_with(SECOND, Some(42))
      .await,
    Ok(42)
  );
  assert_eq!(
    chainable(never::<Option<i32>>())
      .last_with(SECOND, Some(43))
      .await,
    Ok(43)
  );
  assert_eq!(
    chainable(of(None::<i32>)).last_with(SECOND, Some(42)).await,
    Err(ValueError::Empty)
  );
}
