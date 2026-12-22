use super::*;
use crate::react::hooks::use_observable_state;
use crate::rx::{BehaviorSubject, of};
use futures_util::{FutureExt, StreamExt};
use parking_lot::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

#[tokio::test]
async fn forced_updates_share_a_stable_invalidator_and_coalesce_missed_revisions() {
  let (force, mut updates) = use_force_update();
  let same = force.clone();
  assert!(Arc::ptr_eq(&force, &same));
  assert!(updates.next().now_or_never().is_none());
  force();
  assert_eq!(updates.next().await, Some(1));
  same();
  same();
  assert_eq!(updates.next().await, Some(3));
  drop((force, same));
  assert_eq!(updates.next().await, None);
}

#[test]
fn observable_callbacks_select_arguments_once_and_preserve_a_hot_shared_output() {
  let (push, plain) = use_observable_callback::<u8>();
  push(2);
  let first = use_observable_state(plain.clone());
  assert_eq!(first.snapshot(), Ok(None));
  let second = use_observable_state(plain);
  push(3);
  assert_eq!(first.snapshot(), Ok(Some(3)));
  assert_eq!(second.snapshot(), Ok(Some(3)));
  drop(first);
  push(4);
  assert_eq!(second.snapshot(), Ok(Some(4)));

  let mut initialized = 0;
  let (push, output) = use_observable_callback_with(
    |(a, b): (i32, i32)| a + b,
    |source| {
      initialized += 1;
      source.map(|n| n * 2).into_cloneable_boxed()
    },
  );
  let values = use_observable_state(output);
  push((1, 2));
  assert_eq!(values.snapshot(), Ok(Some(6)));
  push((2, 3));
  assert_eq!(values.snapshot(), Ok(Some(10)));
  assert_eq!(initialized, 1);
}

#[test]
fn subscription_hook_replaces_callbacks_without_resubscribing_and_discards_stale_sources() {
  let mut input = Subject::<u8, &str>::shared();
  let mut next = Subject::<u8, &str>::shared();
  let mut failed = Subject::<u8, &str>::shared();
  let releases = Arc::new(AtomicUsize::new(0));
  let log = Arc::new(Mutex::new(Vec::new()));
  let ends = Arc::new(Mutex::new(Vec::new()));
  let count = releases.clone();
  let source = input
    .clone()
    .do_finally(move || {
      count.fetch_add(1, Ordering::SeqCst);
    })
    .into_cloneable_boxed();
  let track_values = |tag| {
    let log = log.clone();
    move |n| log.lock().push((tag, n))
  };
  let track_end = || {
    let ends = ends.clone();
    move |term| ends.lock().push(term)
  };
  let mut hook = use_subscription(source, track_values(1), track_end());
  let _ = input.on_next(1);
  hook.update(track_values(2), track_end());
  assert_eq!(releases.load(Ordering::SeqCst), 0);
  let _ = input.on_next(2);
  hook.replace(next.clone().into_cloneable_boxed());
  assert_eq!(releases.load(Ordering::SeqCst), 1);
  let _ = input.on_next(0);
  input.on_termination(Termination::Error("stale"));
  let _ = next.on_next(3);
  next.on_termination(Termination::Completed);
  hook.replace(failed.clone().into_cloneable_boxed());
  let _ = failed.on_next(4);
  failed.on_termination(Termination::Error("active"));
  let mut last = Subject::<u8, &str>::shared();
  hook.replace(last.clone().into_cloneable_boxed());
  hook.unsubscribe();
  let _ = last.on_next(5);
  drop(hook);
  assert_eq!(*log.lock(), [(1, 1), (2, 2), (2, 3), (2, 4)]);
  assert_eq!(
    *ends.lock(),
    [Termination::Completed, Termination::Error("active")]
  );
}

#[tokio::test]
async fn get_and_pick_hooks_apply_nested_selectors_and_ignore_unselected_fields() {
  let mut input = Subject::<((&str, u8), u8, u8)>::shared();
  let mut nested = use_observable_get_state(
    input.clone().into_cloneable_boxed(),
    Some("none"),
    |((name, _), _, _)| name,
  );
  let mut selected = use_observable_pick_state(
    input.clone().into_cloneable_boxed(),
    None,
    |((_, a), b, _)| (a, b),
  );
  assert_eq!(nested.snapshot(), Ok(Some("none")));
  assert_eq!(selected.snapshot(), Ok(None));
  let _ = input.on_next((("one", 2), 3, 4));
  assert_eq!(nested.changed().await, Some(Ok(Some("one"))));
  assert_eq!(selected.changed().await, Some(Ok(Some((2, 3)))));
  let _ = input.on_next((("one", 2), 3, 5));
  assert!(nested.changed().now_or_never().is_none());
  assert!(selected.changed().now_or_never().is_none());
  let _ = input.on_next((("two", 2), 3, 5));
  assert_eq!(nested.changed().await, Some(Ok(Some("two"))));
  assert!(selected.changed().now_or_never().is_none());
  let _ = input.on_next((("two", 2), 7, 5));
  assert_eq!(selected.changed().await, Some(Ok(Some((2, 7)))));
  assert_eq!(
    use_observable_get_state(of(7), Some(1), std::convert::identity).snapshot(),
    Ok(Some(7))
  );
}

#[tokio::test]
async fn suspense_waits_reenters_pending_and_preserves_a_successful_value_across_reload() {
  let mut input = Subject::<u8, &str>::shared();
  let mut resource =
    ObservableResource::with_predicate(input.clone().into_cloneable_boxed(), |n| *n != 0);
  let mut hook = use_observable_suspense(&resource);
  assert!(!resource.is_destroyed());
  assert_eq!(hook.snapshot(), Ok(None));
  let mut ready = Box::pin(hook.ready());
  assert!(ready.as_mut().now_or_never().is_none());
  let _ = input.on_next(1);
  assert_eq!(ready.await, Ok(1));
  let _ = input.on_next(1);
  assert!(hook.changed().now_or_never().is_none());
  let _ = input.on_next(0);
  assert_eq!(hook.changed().await, Some(Ok(None)));
  let _ = input.on_next(1);
  assert_eq!(hook.ready().await, Ok(1));
  let mut next = Subject::<u8, &str>::shared();
  resource
    .reload(Some(next.clone().into_cloneable_boxed()))
    .unwrap();
  let _ = input.on_next(8);
  assert_eq!(hook.snapshot(), Ok(Some(1)));
  let _ = next.on_next(2);
  assert_eq!(hook.changed().await, Some(Ok(Some(2))));
  next.on_termination(Termination::Completed);
  resource.destroy();
  assert!(resource.is_destroyed());
  assert_eq!(hook.ready().await, Ok(2));
  assert_eq!(hook.changed().await, None);
  assert_eq!(resource.reload(None), Err(SuspenseError::ReloadDestroyed));
}

#[tokio::test]
async fn suspense_forwards_failures_and_resolves_waiters_on_empty_completion_or_destroy() {
  let input = Subject::<u8, &str>::shared();
  let mut resource = ObservableResource::new(input.clone().into_cloneable_boxed());
  let mut hook = use_observable_suspense(&resource);
  input.on_termination(Termination::Error("bad"));
  assert_eq!(hook.ready().await, Err(SuspenseError::Source("bad")));
  let next = Subject::<u8, &str>::shared();
  resource
    .reload(Some(next.clone().into_cloneable_boxed()))
    .unwrap();
  assert_eq!(hook.snapshot(), Ok(None));
  resource.reload(None).unwrap();
  next.on_termination(Termination::Completed);
  assert_eq!(hook.ready().await, Err(SuspenseError::Ended));
  let waiting = Subject::<u8, &str>::shared();
  resource
    .reload(Some(waiting.into_cloneable_boxed()))
    .unwrap();
  resource.destroy();
  resource.destroy();
  assert_eq!(hook.ready().await, Err(SuspenseError::Destroyed));

  let ready = BehaviorSubject::<u8, &str>::shared(9);
  let mut resource = ObservableResource::new(ready.into_cloneable_boxed());
  let mut hook = use_observable_suspense(&resource);
  assert_eq!(hook.ready().await, Ok(9));
  resource.destroy();
  assert_eq!(hook.snapshot(), Ok(Some(9)));

  let pending = Subject::<u8, &str>::shared();
  let resource = ObservableResource::new(pending.into_cloneable_boxed());
  let mut hook = use_observable_suspense(&resource);
  drop(resource);
  assert_eq!(hook.ready().await, Err(SuspenseError::Destroyed));
}
