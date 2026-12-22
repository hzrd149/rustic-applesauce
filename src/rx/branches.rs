use std::hash::Hash;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use indexmap::IndexMap;
use rx_rust::observable::Observable as _;
use rx_rust::operators::creating::{defer::Defer, empty::Empty, just::Just};
use rx_rust::subject::Subject as _;

use super::{
  ObservableExt, Observer, ReplaySubject, Rx, Subject, Subscription, Termination, combine_latest,
};

pub trait Branches<E> {
  type Output;
  fn combine(self) -> Rx<Self::Output, E>;
}

impl<T, E> Branches<E> for Vec<Rx<T, E>>
where
  T: Clone + Send + 'static,
  E: Send + 'static,
{
  type Output = Vec<T>;

  fn combine(self) -> Rx<Self::Output, E> {
    combine_latest(self)
  }
}

impl<K, T, E> Branches<E> for IndexMap<K, Rx<T, E>>
where
  K: Clone + Eq + Hash + Send + Sync + 'static,
  T: Clone + Send + 'static,
  E: Send + 'static,
{
  type Output = IndexMap<K, T>;

  fn combine(self) -> Rx<Self::Output, E> {
    let (keys, values): (Vec<_>, Vec<_>) = self.into_iter().unzip();
    combine_latest(values)
      .map(move |results| keys.iter().cloned().zip(results).collect())
      .into_cloneable_boxed()
  }
}

impl<A, B, E> Branches<E> for (Rx<A, E>, Rx<B, E>)
where
  A: Clone + Send + 'static,
  B: Clone + Send + 'static,
  E: Send + 'static,
{
  type Output = (A, B);

  fn combine(self) -> Rx<Self::Output, E> {
    Defer::new(move || {
      self
        .0
        .map(Some)
        .default_if_empty(None)
        .combine_latest(self.1.map(Some).default_if_empty(None))
        .filter_map(|(left, right)| left.zip(right))
    })
    .into_cloneable_boxed()
  }
}

impl<A, B, C, E> Branches<E> for (Rx<A, E>, Rx<B, E>, Rx<C, E>)
where
  A: Clone + Send + 'static,
  B: Clone + Send + 'static,
  C: Clone + Send + 'static,
  E: Send + 'static,
{
  type Output = (A, B, C);

  fn combine(self) -> Rx<Self::Output, E> {
    ((self.0, self.1).combine(), self.2)
      .combine()
      .map(|((first, second), third)| (first, second, third))
      .into_cloneable_boxed()
  }
}

pub fn combine_latest_by<T, E, B>(
  source: Rx<T, E>,
  project: impl Fn(Rx<T, E>) -> B + Send + Sync + 'static,
) -> Rx<B::Output, E>
where
  T: Clone + Send + 'static,
  E: Clone + Send + 'static,
  B: Branches<E>,
  B::Output: Send + 'static,
{
  let project = Arc::new(project);
  Defer::new(move || {
    // All branches subscribe before the first source value, even for an
    // entirely synchronous source. Early branch completion stops the feed.
    let mut input = Subject::<T, E>::shared();
    let end = input.clone();
    let input_for_branches = input.clone().into_cloneable_boxed();
    let mut stop = ReplaySubject::<(), E>::shared(Some(1));
    let forward = source
      .take_until(stop.clone())
      .filter_map(move |value| {
        let _ = input.on_next(value);
        None
      })
      .do_before_termination(move |termination| end.on_termination(termination.clone()))
      .catch(|_| Empty.with_item_type())
      .with_error_type();
    let output = project(input_for_branches)
      .combine()
      .do_before_termination(move |_| {
        let _ = stop.on_next(());
      });
    output.merge(forward)
  })
  .into_cloneable_boxed()
}

struct Slot<T: Clone, R, E: Clone> {
  input: Subject<T, E>,
  output: ReplaySubject<R, E>,
  subscription: Option<Subscription>,
}

impl<T: Clone, R, E: Clone> Drop for Slot<T, R, E> {
  fn drop(&mut self) {
    self.subscription.take();
    self.input.clone().on_termination(Termination::Completed);
  }
}

type Batch<M, K, T> = (M, IndexMap<K, T>);

fn dynamic<M, K, T, R, E>(
  source: Rx<Batch<M, K, T>, E>,
  emit_on_membership: bool,
  project: impl Fn(Rx<T, E>, K) -> Rx<R, E> + Send + Sync + 'static,
) -> Rx<Batch<M, K, R>, E>
where
  M: Clone + Send + 'static,
  K: Clone + Hash + Eq + Send + 'static,
  T: Clone + Send + 'static,
  R: Clone + Send + 'static,
  E: Clone + Send + 'static,
{
  let project = Arc::new(project);
  Defer::new(move || {
    let active = Arc::new(Mutex::new(IndexMap::<K, Slot<T, R, E>>::new()));
    let final_slots = active.clone();
    let changed = Arc::new(AtomicBool::new(false));
    source
      .do_before_termination(move |termination| {
        if let Termination::Completed = termination {
          let inputs = final_slots
            .lock()
            .expect("branch table poisoned")
            .values()
            .map(|slot| slot.input.clone())
            .collect::<Vec<_>>();
          for input in inputs {
            input.on_termination(Termination::Completed);
          }
        }
      })
      .switch_map(move |(context, entries)| {
        let active = active.clone();
        let changed = changed.clone();
        let project = project.clone();
        // Defer until switch_map has disconnected the previous combination.
        // Keep every retained branch subscribed while updating its input, then
        // replay exactly one snapshot of all synchronous changes as a batch.
        Defer::new(move || {
          let mut previous = std::mem::take(&mut *active.lock().expect("branch table poisoned"));
          // Release removed resources before a replacement projector runs.
          previous.retain(|key, _| entries.contains_key(key));
          let mut slots = IndexMap::with_capacity(entries.len());
          changed.store(emit_on_membership || entries.is_empty(), Ordering::Release);
          for key in entries.keys() {
            let slot = previous.swap_remove(key).unwrap_or_else(|| {
              let input = Subject::shared();
              let output = ReplaySubject::shared(Some(1));
              let updated = changed.clone();
              let subscription = project(input.clone().into_cloneable_boxed(), key.clone())
                .do_before_next(move |_| updated.store(true, Ordering::Release))
                .subscribe(output.clone());
              Slot {
                input,
                output,
                subscription: Some(subscription),
              }
            });
            slots.insert(key.clone(), slot);
          }
          // Never run projection, cleanup, subscriber code, or notification
          // callbacks while holding the table lock.
          drop(previous);
          for (slot, value) in slots.values_mut().zip(entries.into_values()) {
            let _ = slot.input.on_next(value);
            if matches!(slot.output.termination(), Some(Termination::Error(_))) {
              break;
            }
          }
          let keys = slots.keys().cloned().collect::<Vec<_>>();
          let current = if slots.is_empty() {
            Defer::new(|| Just::new(Vec::new()).with_error_type().into_shared())
              .into_cloneable_boxed()
          } else {
            combine_latest(
              slots
                .values()
                .map(|slot| slot.output.clone().into_cloneable_boxed()),
            )
          };
          *active.lock().expect("branch table poisoned") = slots;
          current
            .filter(move |_| changed.load(Ordering::Acquire))
            .map(move |values| (context.clone(), keys.iter().cloned().zip(values).collect()))
            .hold(active)
        })
      })
  })
  .into_cloneable_boxed()
}

pub fn combine_latest_by_key<K, T, R, E>(
  source: Rx<IndexMap<K, T>, E>,
  project: impl Fn(Rx<T, E>, K) -> Rx<R, E> + Send + Sync + 'static,
) -> Rx<IndexMap<K, R>, E>
where
  K: Clone + Hash + Eq + Send + 'static,
  T: Clone + Send + 'static,
  R: Clone + Send + 'static,
  E: Clone + Send + 'static,
{
  dynamic(
    source.map(|items| ((), items)).into_cloneable_boxed(),
    false,
    project,
  )
  .map(|(_, values)| values)
  .into_cloneable_boxed()
}

pub fn combine_latest_by_index<T, R, E>(
  source: Rx<Vec<T>, E>,
  project: impl Fn(Rx<T, E>, usize) -> Rx<R, E> + Send + Sync + 'static,
) -> Rx<Vec<R>, E>
where
  T: Clone + Send + 'static,
  R: Clone + Send + 'static,
  E: Clone + Send + 'static,
{
  let indexed = source
    .map(|items| items.into_iter().enumerate().collect())
    .into_cloneable_boxed();
  combine_latest_by_key(indexed, project)
    .map(|items| items.into_values().collect())
    .into_cloneable_boxed()
}

pub(super) fn by_value_with_context<M, K, R, E>(
  source: Rx<(M, Vec<K>), E>,
  project: impl Fn(K) -> Rx<R, E> + Send + Sync + 'static,
) -> Rx<Batch<M, K, R>, E>
where
  M: Clone + Send + 'static,
  K: Clone + Hash + Eq + Send + 'static,
  R: Clone + Send + 'static,
  E: Clone + Send + 'static,
{
  let keyed = source
    .map(|(context, values)| (context, values.into_iter().map(|key| (key, ())).collect()))
    .into_cloneable_boxed();
  dynamic(keyed, true, move |_, key| project(key))
}

pub fn combine_latest_by_value<T, R, E>(
  source: Rx<Vec<T>, E>,
  project: impl Fn(T) -> Rx<R, E> + Send + Sync + 'static,
) -> Rx<IndexMap<T, R>, E>
where
  T: Clone + Hash + Eq + Send + 'static,
  R: Clone + Send + 'static,
  E: Clone + Send + 'static,
{
  by_value_with_context(
    source.map(|values| ((), values)).into_cloneable_boxed(),
    project,
  )
  .map(|(_, values)| values)
  .into_cloneable_boxed()
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::rx::tests::collect;
  use crate::rx::{BehaviorSubject, from_iter, of, throw_error};
  use std::sync::atomic::AtomicUsize;

  #[test]
  fn static_projection_connects_synchronous_input_once_and_tracks_each_branch() {
    let calls = Arc::new(AtomicUsize::new(0));
    let source = from_iter([1, 2, 3])
      .do_before_subscription({
        let calls = calls.clone();
        move || {
          calls.fetch_add(1, Ordering::SeqCst);
        }
      })
      .into_cloneable_boxed();
    let projected = combine_latest_by(source, |input| {
      vec![input.clone(), input.map(|v| v * 2).into_cloneable_boxed()]
    });
    let (_s, seen, end) = collect(projected);
    assert_eq!(
      *seen.lock().unwrap(),
      [vec![1, 2], vec![2, 2], vec![2, 4], vec![3, 4], vec![3, 6]]
    );
    assert_eq!(*end.lock().unwrap(), Some(Termination::Completed));
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let named = combine_latest_by(from_iter([1, 2, 3]), |input| {
      IndexMap::from([
        ("latest", input.clone()),
        (
          "even",
          input.filter(|value| value % 2 == 0).into_cloneable_boxed(),
        ),
      ])
    });
    let (_s, seen, _) = collect(named);
    assert_eq!(
      *seen.lock().unwrap(),
      [
        IndexMap::from([("latest", 2), ("even", 2)]),
        IndexMap::from([("latest", 3), ("even", 2)]),
      ]
    );
    let typed = combine_latest_by(of(1), |input| {
      (
        input.clone(),
        input.map(|value| value.to_string()).into_cloneable_boxed(),
      )
    });
    let (_s, seen, _) = collect(typed);
    assert_eq!(*seen.lock().unwrap(), [(1, "1".to_string())]);
  }

  #[test]
  fn heterogeneous_branches_preserve_field_types_and_update_in_registration_order() {
    #[derive(Debug, PartialEq)]
    struct Fields {
      latest: u8,
      is_even: bool,
      text: String,
    }

    let projected: Rx<Fields> = combine_latest_by(from_iter([1u8, 2]), |input| {
      (
        input.clone(),
        input
          .clone()
          .map(|value| value % 2 == 0)
          .into_cloneable_boxed(),
        input.map(|value| value.to_string()).into_cloneable_boxed(),
      )
    })
    .map(|(latest, is_even, text)| Fields {
      latest,
      is_even,
      text,
    })
    .into_cloneable_boxed();
    let (_subscription, seen, end) = collect(projected);
    let fields = |latest, is_even, text: &str| Fields {
      latest,
      is_even,
      text: text.into(),
    };
    assert_eq!(
      *seen.lock().unwrap(),
      [
        fields(1, false, "1"),
        fields(2, false, "1"),
        fields(2, true, "1"),
        fields(2, true, "2"),
      ]
    );
    assert_eq!(*end.lock().unwrap(), Some(Termination::Completed));
  }

  #[test]
  fn static_projection_forwards_terminal_errors_and_stops_early() {
    let source = throw_error::<i32, _>("bad");
    let (_s, _, end) = collect(combine_latest_by(source, |input| vec![input]));
    assert_eq!(*end.lock().unwrap(), Some(Termination::Error("bad")));
    let mut source = Subject::<i32>::shared();
    let running = Arc::new(AtomicBool::new(true));
    let input = source
      .clone()
      .do_finally({
        let running = running.clone();
        move || running.store(false, Ordering::SeqCst)
      })
      .into_cloneable_boxed();
    let (_s, seen, end) = collect(combine_latest_by(input, |input| {
      vec![input.take(1).into_cloneable_boxed()]
    }));
    let _ = source.on_next(1);
    let _ = source.on_next(2);
    assert_eq!(*seen.lock().unwrap(), [vec![1]]);
    assert_eq!(*end.lock().unwrap(), Some(Termination::Completed));
    assert!(!running.load(Ordering::SeqCst));
  }

  #[test]
  fn index_branches_reuse_state_batch_changes_and_release_removed_slots() {
    let mut source = Subject::<Vec<i32>>::shared();
    let created = Arc::new(AtomicUsize::new(0));
    let closed = Arc::new(AtomicUsize::new(0));
    let projected = combine_latest_by_index(source.clone().into_cloneable_boxed(), {
      let created = created.clone();
      let closed = closed.clone();
      move |input, i| {
        created.fetch_add(1, Ordering::SeqCst);
        let closed = closed.clone();
        input
          .map(move |v| v * (i as i32 + 1))
          .do_finally(move || {
            closed.fetch_add(1, Ordering::SeqCst);
          })
          .into_cloneable_boxed()
      }
    });
    let (sub, values, _) = collect(projected);
    let _ = source.on_next(vec![1, 1]);
    let _ = source.on_next(vec![3, 4]);
    assert_eq!(created.load(Ordering::SeqCst), 2);
    assert_eq!(closed.load(Ordering::SeqCst), 0);
    let _ = source.on_next(vec![5]);
    assert_eq!(closed.load(Ordering::SeqCst), 1);
    let _ = source.on_next(vec![6, 7, 8]);
    assert_eq!(created.load(Ordering::SeqCst), 4);
    assert_eq!(
      *values.lock().unwrap(),
      [vec![1, 2], vec![3, 8], vec![5], vec![6, 14, 24]]
    );
    drop(sub);
    assert_eq!(closed.load(Ordering::SeqCst), 4);
  }

  #[test]
  fn index_branches_wait_for_each_slot_and_do_not_repeat_silent_batches() {
    let source = from_iter([vec![1, 2], vec![10, 20], vec![0, 0], vec![]]);
    let projected = combine_latest_by_index(source, |input, i| {
      input
        .filter(move |v| *v > 0 && (i == 0 || *v >= 10))
        .into_cloneable_boxed()
    });
    let (_s, values, done) = collect(projected);
    assert_eq!(*values.lock().unwrap(), [vec![10, 20], vec![]]);
    assert_eq!(*done.lock().unwrap(), Some(Termination::Completed));
  }

  #[test]
  fn an_index_failure_cancels_the_batch_before_later_slots_receive_the_update() {
    for ending in [None, Some("source"), Some("branch")] {
      let mut source = Subject::<Vec<u8>, &str>::shared();
      let delivered = Arc::new(Mutex::new(Vec::new()));
      let calls = delivered.clone();
      let projection = combine_latest_by_index(
        source.clone().into_cloneable_boxed(),
        move |input, index| {
          let calls = calls.clone();
          input
            .switch_map(move |value| {
              calls.lock().unwrap().push((index, value));
              if value == 0 {
                throw_error("branch")
              } else {
                of(value).with_error_type().into_cloneable_boxed()
              }
            })
            .into_cloneable_boxed()
        },
      );
      let (_sub, values, done) = collect(projection);
      let _ = source.on_next(vec![]);
      let _ = source.on_next(vec![1, 2]);
      match ending {
        Some("branch") => {
          let _ = source.on_next(vec![0, 3]);
          assert_eq!(*delivered.lock().unwrap(), [(0, 1), (1, 2), (0, 0)]);
        }
        Some(error) => source.on_termination(Termination::Error(error)),
        None => source.on_termination(Termination::Completed),
      }
      assert_eq!(*values.lock().unwrap(), [vec![], vec![1, 2]]);
      assert_eq!(
        *done.lock().unwrap(),
        Some(ending.map_or(Termination::Completed, Termination::Error))
      );
    }
  }

  #[test]
  fn keyed_projection_preserves_insertion_order_and_terminates_on_branch_error() {
    let created = Arc::new(AtomicUsize::new(0));
    let a = IndexMap::from([("a", 1), ("bb", 2)]);
    let b = IndexMap::from([("bb", 3)]);
    let c = IndexMap::from([("bb", 4), ("a", 5)]);
    let projected = combine_latest_by_key(from_iter([a, b, c]), {
      let created = created.clone();
      move |input, key| {
        created.fetch_add(1, Ordering::SeqCst);
        input
          .map(move |value| value + key.len())
          .into_cloneable_boxed()
      }
    });
    let (_s, values, end) = collect(projected);
    assert_eq!(created.load(Ordering::SeqCst), 3);
    assert_eq!(
      *values.lock().unwrap(),
      [
        IndexMap::from([("a", 2), ("bb", 4)]),
        IndexMap::from([("bb", 5)]),
        IndexMap::from([("bb", 6), ("a", 6)]),
      ]
    );
    assert_eq!(
      values.lock().unwrap().last().unwrap().first().unwrap().0,
      &"bb"
    );
    assert_eq!(*end.lock().unwrap(), Some(Termination::Completed));

    let mut source = Subject::<IndexMap<&str, i32>, &'static str>::shared();
    let projected = combine_latest_by_key(source.clone().into_cloneable_boxed(), |input, key| {
      input
        .switch_map(move |v| {
          if key == "a" && v == 2 {
            throw_error("boom")
          } else {
            of(v).with_error_type().into_cloneable_boxed()
          }
        })
        .into_cloneable_boxed()
    });
    let (_s, values, end) = collect(projected);
    let _ = source.on_next(IndexMap::from([("a", 1), ("b", 1)]));
    let _ = source.on_next(IndexMap::from([("a", 2), ("b", 2)]));
    let _ = source.on_next(IndexMap::from([("a", 3), ("b", 3)]));
    assert_eq!(
      *values.lock().unwrap(),
      [IndexMap::from([("a", 1), ("b", 1)])]
    );
    assert_eq!(*end.lock().unwrap(), Some(Termination::Error("boom")));
  }

  #[test]
  fn value_projection_deduplicates_and_recreates_only_removed_keys() {
    let mut source = Subject::<Vec<u8>>::shared();
    let created = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicUsize::new(0));
    let projected = combine_latest_by_value(source.clone().into_cloneable_boxed(), {
      let created = created.clone();
      let dropped = dropped.clone();
      move |v| {
        created.fetch_add(1, Ordering::SeqCst);
        let dropped = dropped.clone();
        BehaviorSubject::<u8>::shared(v * 2)
          .do_finally(move || {
            dropped.fetch_add(1, Ordering::SeqCst);
          })
          .into_cloneable_boxed()
      }
    });
    let (sub, values, _) = collect(projected);
    for input in [vec![1, 2, 1], vec![2, 1], vec![1], vec![2, 1]] {
      let _ = source.on_next(input);
    }
    assert_eq!(created.load(Ordering::SeqCst), 3);
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
    let order = values
      .lock()
      .unwrap()
      .iter()
      .map(|map| map.keys().copied().collect::<Vec<_>>())
      .collect::<Vec<_>>();
    assert_eq!(order, [vec![1, 2], vec![2, 1], vec![1], vec![2, 1]]);
    drop(sub);
    assert_eq!(dropped.load(Ordering::SeqCst), 3);
  }

  #[test]
  fn a_replacement_releases_removed_resources_before_opening_new_branches() {
    let mut source = Subject::<Vec<&str>>::shared();
    let actions = Arc::new(Mutex::new(Vec::new()));
    let log = actions.clone();
    let view = combine_latest_by_value(source.clone().into_cloneable_boxed(), move |name| {
      log.lock().unwrap().push(format!("open {name}"));
      let cleanup = log.clone();
      BehaviorSubject::<&str>::shared(name)
        .do_finally(move || cleanup.lock().unwrap().push(format!("close {name}")))
        .into_cloneable_boxed()
    });
    let (subscription, _, _) = collect(view);
    let _ = source.on_next(vec!["first"]);
    let _ = source.on_next(vec!["next"]);
    drop(subscription);
    assert_eq!(
      *actions.lock().unwrap(),
      ["open first", "close first", "open next", "close next"]
    );
  }

  #[test]
  fn value_projection_forwards_reentrant_updates_and_waits_for_child_completion() {
    let branch = BehaviorSubject::<u8>::shared(0);
    let values = Arc::new(Mutex::new(Vec::new()));
    let done = Arc::new(AtomicBool::new(false));
    let output = combine_latest_by_value(of(vec![1]), {
      let branch = branch.clone();
      move |_| branch.clone().into_cloneable_boxed()
    });
    let _sub = output.subscribe_with_callback(
      {
        let mut branch = branch.clone();
        let values = values.clone();
        move |items| {
          let v = items[&1];
          values.lock().unwrap().push(v);
          if v == 0 {
            let _ = branch.on_next(1);
          }
        }
      },
      {
        let done = done.clone();
        move |_| done.store(true, Ordering::SeqCst)
      },
    );
    assert_eq!(*values.lock().unwrap(), [0, 1]);
    assert!(!done.load(Ordering::SeqCst));
    branch.on_termination(Termination::Completed);
    assert!(done.load(Ordering::SeqCst));
  }

  #[test]
  fn pending_value_branches_release_on_source_failure_and_propagate_inner_failures() {
    let mut source = Subject::<Vec<i32>, &str>::shared();
    let mut pending = Subject::<i32, &str>::shared();
    let output = combine_latest_by_value(source.clone().into_cloneable_boxed(), {
      let pending = pending.clone();
      move |key| {
        if key == 2 {
          pending.clone().into_cloneable_boxed()
        } else {
          of(key).with_error_type().into_cloneable_boxed()
        }
      }
    });
    let (_s, values, end) = collect(output);
    let _ = source.on_next(vec![1, 2]);
    assert!(values.lock().unwrap().is_empty());
    let _ = pending.on_next(5);
    assert_eq!(*values.lock().unwrap(), [IndexMap::from([(1, 1), (2, 5)])]);
    source.on_termination(Termination::Error("outer"));
    let _ = pending.on_next(9);
    assert_eq!(values.lock().unwrap().len(), 1);
    assert_eq!(*end.lock().unwrap(), Some(Termination::Error("outer")));

    let source = of(vec![1]).with_error_type().into_cloneable_boxed();
    let (_s, _, end) = collect(combine_latest_by_value(source, |_| {
      throw_error::<i32, _>("inner")
    }));
    assert_eq!(*end.lock().unwrap(), Some(Termination::Error("inner")));
  }
}
