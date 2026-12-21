use std::sync::atomic::{AtomicUsize, Ordering};

use futures_util::FutureExt;
use tokio::time::advance;

use super::*;
use crate::rx::{BehaviorSubject, Observer, Subject, defer, of, throw_error};
use crate::store::EventStore;

struct Tracked {
  values: BehaviorSubject<&'static str>,
  teardowns: Arc<Mutex<Vec<usize>>>,
}

impl Tracked {
  fn new(value: &'static str) -> Self {
    Self {
      values: BehaviorSubject::shared(value),
      teardowns: Arc::default(),
    }
  }

  fn observable(&self) -> Rx<&'static str> {
    let source = self.values.clone();
    let entries = self.teardowns.clone();
    defer(move || {
      let teardowns = entries.clone();
      let index = {
        let mut entries = entries.lock();
        let index = entries.len();
        entries.push(0);
        index
      };
      source
        .clone()
        .do_finally(move || teardowns.lock()[index] += 1)
        .into_cloneable_boxed()
    })
  }
}

#[tokio::test]
async fn observable_hook_reads_now_then_tracks_async_changes_without_repeating_values() {
  let mut sync = BehaviorSubject::<&str>::shared("sync");
  let mut hook = use_observable(sync.clone().into_cloneable_boxed());
  assert_eq!(hook.snapshot(), Ok(Some("sync")));
  let _ = sync.on_next("sync");
  assert!(hook.changed().now_or_never().is_none());
  let mut later = Subject::<&str>::shared();
  hook.replace(later.clone().into_cloneable_boxed());
  assert_eq!(hook.snapshot(), Ok(None));
  let _ = later.on_next("async");
  assert_eq!(hook.changed().await, Some(Ok(Some("async"))));
  let _ = later.on_next("async");
  assert!(hook.changed().now_or_never().is_none());
  let _ = later.on_next("intermediate");
  let _ = later.on_next("latest");
  assert_eq!(hook.changed().await, Some(Ok(Some("latest"))));
  later.on_termination(Termination::Completed);
  assert_eq!(hook.changed().await, None);
  assert_eq!(hook.snapshot(), Ok(Some("latest")));
  assert_eq!(
    use_observable::<&str, Infallible>(None).snapshot(),
    Ok(None)
  );
}

#[test]
fn replacement_hook_discards_the_prior_snapshot_before_a_sibling_emits_in_the_same_commit() {
  let mut old = Tracked::new("old");
  let mut replacement = Subject::<&str>::shared();
  let mut hook = use_observable_state(old.observable());
  assert_eq!(hook.snapshot(), Ok(Some("old")));
  hook.replace(replacement.clone().into_cloneable_boxed());
  assert_eq!(hook.snapshot(), Ok(None));
  assert_eq!(*old.teardowns.lock(), [1]);
  let _ = old.values.on_next("stale");
  assert_eq!(hook.snapshot(), Ok(None));
  let _ = replacement.on_next("fresh");
  assert_eq!(hook.snapshot(), Ok(Some("fresh")));
}

#[test]
fn replacing_a_hook_connects_before_sibling_emissions_and_tears_down_each_source_once() {
  let mut first = Tracked::new("first");
  let mut next = Tracked::new("second");
  let mut hook = use_observable_state(first.observable());
  assert_eq!(hook.snapshot(), Ok(Some("first")));
  hook.replace(next.observable());
  assert_eq!(*first.teardowns.lock(), [1]);
  assert_eq!(*next.teardowns.lock(), [0]);
  let _ = first.values.on_next("stale");
  assert_eq!(hook.snapshot(), Ok(Some("second")));
  let _ = next.values.on_next("fresh");
  assert_eq!(hook.snapshot(), Ok(Some("fresh")));
  drop(hook);
  assert_eq!(*first.teardowns.lock(), [1]);
  assert_eq!(*next.teardowns.lock(), [1]);
}

#[tokio::test]
async fn hook_errors_propagate_during_subscribe_and_updates_but_ignore_stale_generations() {
  let mut hook = use_observable_state(throw_error::<&str, _>("early"));
  assert_eq!(hook.snapshot(), Err("early"));
  let old = Subject::<&str, &str>::shared();
  let mut active = Subject::<&str, &str>::shared();
  hook.replace(old.clone().into_cloneable_boxed());
  hook.replace(active.clone().into_cloneable_boxed());
  old.on_termination(Termination::Error("stale"));
  assert_eq!(hook.snapshot(), Ok(None));
  let _ = active.on_next("ready");
  assert_eq!(hook.changed().await, Some(Ok(Some("ready"))));
  let _ = active.on_next("ready");
  assert!(hook.changed().now_or_never().is_none());
  active.on_termination(Termination::Error("late"));
  assert_eq!(hook.changed().await, Some(Err("late")));
  assert_eq!(hook.snapshot(), Err("late"));
  assert_eq!(hook.changed().await, None);
  let completed = Subject::<&str, &str>::shared();
  hook.replace(completed.clone().into_cloneable_boxed());
  completed.on_termination(Termination::Completed);
  assert_eq!(hook.changed().await, None);
  assert_eq!(hook.snapshot(), Ok(None));
}

#[test]
fn hook_accepts_function_values_from_initial_async_and_replacement_sources_without_invoking_them() {
  type Callback = Arc<dyn Fn() + Send + Sync>;
  let calls = Arc::new(AtomicUsize::new(0));
  let callback = || -> Callback {
    let calls = calls.clone();
    Arc::new(move || {
      calls.fetch_add(1, Ordering::SeqCst);
    })
  };
  let first = callback();
  let second = callback();
  let third = callback();
  let mut input = BehaviorSubject::<Callback>::shared(first.clone());
  let mut hook = use_observable_state_by(input.clone().into_cloneable_boxed(), Arc::ptr_eq);
  assert!(Arc::ptr_eq(&hook.snapshot().unwrap().unwrap(), &first));
  let _ = input.on_next(second.clone());
  assert!(Arc::ptr_eq(&hook.snapshot().unwrap().unwrap(), &second));
  let mut later = Subject::<Callback>::shared();
  hook.replace(later.clone().into_cloneable_boxed());
  assert!(hook.snapshot().unwrap().is_none());
  let _ = later.on_next(first.clone());
  assert!(Arc::ptr_eq(&hook.snapshot().unwrap().unwrap(), &first));
  hook.replace(of(third.clone()));
  assert!(Arc::ptr_eq(&hook.snapshot().unwrap().unwrap(), &third));
  assert_eq!(calls.load(Ordering::SeqCst), 0);
  hook.snapshot().unwrap().unwrap()();
  assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn memoized_observables_create_and_release_only_on_dependency_changes() {
  let mut memo = ObservableMemo::default();
  let first = Tracked::new("first");
  let second = Tracked::new("second");
  let mut built = Vec::new();
  for (choice, expected) in [
    (1, Some("first")),
    (1, Some("first")),
    (2, Some("second")),
    (3, None),
  ] {
    let value = use_observable_memo(&mut memo, choice, || {
      built.push(choice);
      match choice {
        1 => Some(first.observable()),
        2 => Some(second.observable()),
        _ => None,
      }
    });
    assert_eq!(value, Ok(expected));
    if choice == 2 {
      assert_eq!(*first.teardowns.lock(), [1]);
      assert_eq!(*second.teardowns.lock(), [0]);
    }
  }
  assert_eq!(built, [1, 2, 3]);
  assert_eq!(*second.teardowns.lock(), [1]);
  assert_eq!(memo.state_mut().unwrap().snapshot(), Ok(None));
}

#[test]
fn eager_memo_distinguishes_an_omitted_source_from_a_missing_synchronous_value_or_error() {
  let mut memo = ObservableMemo::default();
  let ready = BehaviorSubject::<u8, &str>::shared(1);
  let later = Subject::<u8, &str>::shared();
  for (key, expected) in [
    (2, Err(EagerError::NoSynchronousValue)),
    (3, Err(EagerError::Source("failed"))),
    (1, Ok(Some(1))),
    (1, Ok(Some(1))),
    (2, Ok(Some(1))),
    (3, Err(EagerError::Source("failed"))),
    (4, Ok(None)),
  ] {
    let actual = use_observable_eager_memo(&mut memo, key, || match key {
      1 => Some(ready.clone().into_cloneable_boxed()),
      2 => Some(later.clone().into_cloneable_boxed()),
      3 => Some(throw_error("failed")),
      _ => None,
    });
    assert_eq!(actual, expected);
  }
}

#[test]
fn eager_state_probes_at_render_rechecks_at_commit_and_releases_both_subscriptions() {
  let source = Tracked::new("ready");
  let hook = use_observable_eager_state(source.observable()).unwrap();
  assert_eq!(hook.snapshot(), Ok(Some("ready")));
  assert_eq!(*source.teardowns.lock(), [1, 0]);
  drop(hook);
  assert_eq!(*source.teardowns.lock(), [1, 1]);
  let calls = Arc::new(AtomicUsize::new(0));
  let next = calls.clone();
  let hook =
    use_observable_eager_state(defer(move || of(next.fetch_add(1, Ordering::SeqCst)))).unwrap();
  assert_eq!(hook.snapshot(), Ok(Some(1)));
  assert_eq!(calls.load(Ordering::SeqCst), 2);

  let probe = Arc::new(AtomicUsize::new(0));
  let source = defer(move || {
    if probe.fetch_add(1, Ordering::SeqCst) == 0 {
      BehaviorSubject::<u8, &str>::shared(1).into_cloneable_boxed()
    } else {
      throw_error("commit failed")
    }
  });
  assert_eq!(
    use_observable_eager_state(source).err(),
    Some(EagerError::Source("commit failed"))
  );
}

fn scope(capacity: usize) -> RenderScope {
  RenderScope::new(Capacity::new(capacity).unwrap())
}

async fn advance_ms(ms: u64) {
  advance(Duration::from_millis(ms)).await;
  tokio::task::yield_now().await;
}

#[test]
fn server_snapshot_subscribes_and_releases_immediately_without_a_timer_or_runtime() {
  let source = Tracked::new("server");
  assert_eq!(get_server_snapshot(source.observable()), Ok(Some("server")));
  assert_eq!(
    scope(1).prepare(source.observable()).err(),
    Some(RenderError::NoRuntime)
  );
  assert_eq!(*source.teardowns.lock(), [1]);
}

#[tokio::test(start_paused = true)]
async fn five_hundred_mounts_share_one_sweep_and_strict_rerenders_release_every_subscription_once()
{
  for strict in [false, true] {
    let scope = scope(1000);
    let source = Tracked::new("ready");
    let mut abandoned = Vec::new();
    let mut mounted = Vec::new();
    let mut timer = None;
    for _ in 0..500 {
      if strict {
        abandoned.push(scope.prepare(source.observable()).unwrap());
      }
      let view = scope.prepare(source.observable()).unwrap();
      assert_eq!(view.snapshot(), Ok(Some("ready")));
      mounted.push(view.commit());
      let id = scope.queue.lock().timer.as_ref().unwrap().id();
      assert_eq!(*timer.get_or_insert(id), id);
    }
    advance_ms(2000).await;
    assert!(scope.queue.lock().timer.is_none());
    assert_eq!(
      source.teardowns.lock().iter().filter(|n| **n == 0).count(),
      500
    );
    drop((mounted, abandoned));
    assert_eq!(
      *source.teardowns.lock(),
      vec![1; if strict { 1000 } else { 500 }]
    );
  }
}

#[tokio::test(start_paused = true)]
async fn sequential_commits_reuse_the_timer_until_it_expires_and_reject_overload_before_connect() {
  let scope = scope(1);
  let source = Tracked::new("ready");
  let mut timer = None;
  for _ in 0..50 {
    let render = scope.prepare(source.observable()).unwrap();
    let id = scope.queue.lock().timer.as_ref().unwrap().id();
    assert_eq!(*timer.get_or_insert(id), id);
    assert_eq!(
      scope.prepare(source.observable()).err(),
      Some(RenderError::Saturated)
    );
    drop(render.commit());
  }
  assert_eq!(*source.teardowns.lock(), vec![1; 50]);
  advance_ms(1000).await;
  assert!(scope.queue.lock().timer.is_none());
  let next = scope.prepare(source.observable()).unwrap();
  assert_ne!(
    scope.queue.lock().timer.as_ref().unwrap().id(),
    timer.unwrap()
  );
  drop(next);
  assert_eq!(*source.teardowns.lock(), vec![1; 51]);
}

#[tokio::test(start_paused = true)]
async fn abandoned_renders_get_a_full_interval_and_suspended_commits_reconnect_with_fresh_values() {
  let scope = scope(3);
  let first = Tracked::new("first");
  let mut later = Tracked::new("later");
  let suspended = scope.prepare(first.observable()).unwrap();
  advance_ms(999).await;
  let next = scope.prepare(later.observable()).unwrap();
  let expiring = scope.prepare(first.observable()).unwrap();
  advance_ms(1000).await;
  assert_eq!(*first.teardowns.lock(), [0, 0]);
  assert_eq!(*later.teardowns.lock(), [0]);
  let mounted = expiring.commit();
  advance_ms(1).await;
  assert_eq!(*first.teardowns.lock(), [1, 0]);
  assert_eq!(*later.teardowns.lock(), [1]);
  assert!(scope.queue.lock().timer.is_none());
  drop((suspended, mounted));
  assert_eq!(*first.teardowns.lock(), [1, 1]);
  let _ = later.values.on_next("resumed");
  let resumed = next.commit();
  assert_eq!(resumed.snapshot(), Ok(Some("resumed")));
  let _ = later.values.on_next("fresh");
  assert_eq!(resumed.snapshot(), Ok(Some("fresh")));
  drop(resumed);
  assert_eq!(*later.teardowns.lock(), [1, 1]);
}

#[tokio::test(start_paused = true)]
async fn commit_preserves_the_model_subscription_and_only_unmount_starts_its_keep_warm_period() {
  let scope = scope(1);
  let store = EventStore::new();
  let source = Tracked::new("ready");
  let model = store.model("keep-warm", |_| source.observable());
  let releases = Arc::new(AtomicUsize::new(0));
  let ended = releases.clone();
  let view = scope
    .prepare(
      model
        .do_finally(move || {
          ended.fetch_add(1, Ordering::SeqCst);
        })
        .into_cloneable_boxed(),
    )
    .unwrap();
  assert_eq!(view.snapshot(), Ok(Some("ready")));
  let mounted = view.commit();
  advance_ms(2000).await;
  assert_eq!(mounted.snapshot(), Ok(Some("ready")));
  assert_eq!(releases.load(Ordering::SeqCst), 0);
  assert_eq!(*source.teardowns.lock(), [0]);
  drop(mounted);
  assert_eq!(releases.load(Ordering::SeqCst), 1);
  advance_ms(59_999).await;
  assert_eq!(*source.teardowns.lock(), [0]);
  advance_ms(1).await;
  assert_eq!(*source.teardowns.lock(), [1]);
}
