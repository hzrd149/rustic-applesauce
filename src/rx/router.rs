use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::{Arc, Mutex};

use rx_rust::observable::Observable as _;
use rx_rust::operators::creating::create::Create;

use super::{Flow, ObservableExt, Observer, Rx, Subject, Subscription, Termination};

struct Route<T, E> {
  subject: Subject<T, E>,
  observers: usize,
}

struct Routes<T, E> {
  entries: HashMap<String, Route<T, E>>,
  subscription: Option<Subscription>,
  generation: u64,
}

struct Router<T, E> {
  source: Rx<T, E>,
  key: Box<dyn Fn(&T) -> String + Send + Sync>,
  state: Mutex<Routes<T, E>>,
}

pub struct KeyedRouter<T, E = Infallible>(Arc<Router<T, E>>);

impl<T, E> Clone for KeyedRouter<T, E> {
  fn clone(&self) -> Self {
    Self(self.0.clone())
  }
}

impl<T: Clone + Send + 'static, E: Clone + Send + 'static> KeyedRouter<T, E> {
  pub fn new(source: Rx<T, E>, key: impl Fn(&T) -> String + Send + Sync + 'static) -> Self {
    Self(Arc::new(Router {
      source,
      key: Box::new(key),
      state: Mutex::new(Routes {
        entries: HashMap::new(),
        subscription: None,
        generation: 0,
      }),
    }))
  }

  pub fn route(&self, key: impl Into<String>) -> Rx<T, E> {
    let key = key.into();
    let router = self.clone();
    Create::shared_boxed(move |observer| {
      let (subscription, first, generation) = {
        let mut state = router.0.state.lock().expect("route table poisoned");
        let first = state.entries.is_empty();
        let generation = state.generation;
        let route = state.entries.entry(key.clone()).or_insert_with(|| Route {
          subject: Subject::shared(),
          observers: 0,
        });
        route.observers += 1;
        let owner = router.clone();
        // Registration is synchronous and side-effect free. Only live,
        // non-replaying subjects are ever present in the routing table.
        let subscription = route
          .subject
          .clone()
          .stop_on_disposal()
          .do_finally(move || owner.release(generation, &key))
          .subscribe(observer);
        (subscription, first, generation)
      };
      if first {
        router.connect(generation);
      }
      subscription
    })
    .into_cloneable_boxed()
  }

  fn release(&self, generation: u64, key: &str) {
    let mut state = self.0.state.lock().expect("route table poisoned");
    if state.generation != generation {
      return;
    }
    let entry = state
      .entries
      .get_mut(key)
      .expect("a live route has an entry");
    entry.observers -= 1;
    if entry.observers == 0 {
      state.entries.remove(key);
    }
    if state.entries.is_empty() {
      state.generation = state.generation.wrapping_add(1);
      let subscription = state.subscription.take();
      drop(state);
      drop(subscription);
    }
  }

  fn connect(&self, generation: u64) {
    let dispatch = self.clone();
    let finish = self.clone();
    let subscription = self.0.source.clone().subscribe_with_callback(
      move |value| {
        let key = (dispatch.0.key)(&value);
        let subject = {
          let state = dispatch.0.state.lock().expect("route table poisoned");
          if state.generation != generation {
            return Flow::Break(());
          }
          state.entries.get(&key).map(|route| route.subject.clone())
        };
        if let Some(mut subject) = subject {
          let _ = subject.on_next(value);
        }
        // A synchronous take(1) may remove the final observer before
        // subscribe returns the handle needed for explicit disposal.
        if dispatch
          .0
          .state
          .lock()
          .expect("route table poisoned")
          .generation
          == generation
        {
          Flow::Continue(())
        } else {
          Flow::Break(())
        }
      },
      move |termination| finish.terminate(generation, termination),
    );
    let mut state = self.0.state.lock().expect("route table poisoned");
    if state.generation == generation {
      state.subscription = Some(subscription);
    }
  }

  fn terminate(&self, generation: u64, termination: Termination<E>) {
    let mut state = self.0.state.lock().expect("route table poisoned");
    if state.generation != generation {
      return;
    }
    state.generation = state.generation.wrapping_add(1);
    let entries = std::mem::take(&mut state.entries);
    let subscription = state.subscription.take();
    drop(state);
    drop(subscription);
    for route in entries.into_values() {
      route.subject.on_termination(termination.clone());
    }
  }
}

// Rust has no per-object WeakMap metadata. A source owns its named directory
// explicitly. Dropping the directory leaves only live route handles.
pub struct KeyedRouters<T, E = Infallible> {
  source: Rx<T, E>,
  named: HashMap<String, KeyedRouter<T, E>>,
}

impl<T, E> KeyedRouters<T, E> {
  pub fn new(source: Rx<T, E>) -> Self {
    Self {
      source,
      named: HashMap::new(),
    }
  }
}

pub fn get_keyed_router<T: Clone + Send + 'static, E: Clone + Send + 'static>(
  routers: &mut KeyedRouters<T, E>,
  name: impl Into<String>,
  key: impl Fn(&T) -> String + Send + Sync + 'static,
) -> KeyedRouter<T, E> {
  routers
    .named
    .entry(name.into())
    .or_insert_with(|| KeyedRouter::new(routers.source.clone(), key))
    .clone()
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::rx::tests::collect;
  use crate::rx::{defer, from_iter};
  use rx_rust::disposable::dispose_on_drop::DisposeOnDrop;
  use std::sync::atomic::{AtomicUsize, Ordering};

  #[test]
  fn named_routers_share_one_input_until_the_final_route_closes() {
    let mut source = Subject::<(String, u8)>::shared();
    let calls = Arc::new(AtomicUsize::new(0));
    let live = Arc::new(AtomicUsize::new(0));
    let feed = defer({
      let source = source.clone();
      let calls = calls.clone();
      let live = live.clone();
      move || {
        calls.fetch_add(1, Ordering::SeqCst);
        live.fetch_add(1, Ordering::SeqCst);
        let live = live.clone();
        source
          .clone()
          .do_finally(move || {
            live.fetch_sub(1, Ordering::SeqCst);
          })
          .into_cloneable_boxed()
      }
    });
    let mut routers = KeyedRouters::new(feed);
    let primary = get_keyed_router(&mut routers, "primary", |msg| msg.0.clone());
    let by_number = |msg: &(String, u8)| msg.1.to_string();
    let same = get_keyed_router(&mut routers, "primary", by_number);
    let other = get_keyed_router(&mut routers, "other", by_number);
    assert!(Arc::ptr_eq(&primary.0, &same.0));
    assert!(!Arc::ptr_eq(&primary.0, &other.0));
    let (a, seen_a, _) = collect(primary.route("a"));
    let (b, seen_b, _) = collect(same.route("b"));
    let (n, seen_n, _) = collect(other.route("1"));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let _ = source.on_next(("a".into(), 1));
    let _ = source.on_next(("c".into(), 2));
    assert_eq!(*seen_a.lock().unwrap(), [("a".to_string(), 1)]);
    assert!(seen_b.lock().unwrap().is_empty());
    assert_eq!(*seen_n.lock().unwrap(), [("a".to_string(), 1)]);
    drop(a);
    assert_eq!(live.load(Ordering::SeqCst), 2);
    drop((b, n));
    assert_eq!(live.load(Ordering::SeqCst), 0);
    let (_s, _, _) = collect(primary.route("a"));
    assert_eq!(calls.load(Ordering::SeqCst), 3);
  }

  #[test]
  fn notification_snapshot_excludes_new_or_removed_routes() {
    let mut input = Subject::<u8>::shared();
    let router = KeyedRouter::new(input.clone().into_cloneable_boxed(), |_| "k".into());
    let remove = Arc::new(Mutex::new(None));
    let late = Arc::new(Mutex::new(None));
    let first = router.route("k").take(1).subscribe_with_callback(
      {
        let router = router.clone();
        let remove = remove.clone();
        let late = late.clone();
        move |_| {
          drop(remove.lock().unwrap().take());
          *late.lock().unwrap() = Some(collect(router.route("k")));
        }
      },
      |_| {},
    );
    let (second, skipped, _) = collect(router.route("k"));
    *remove.lock().unwrap() = Some(second);
    let _ = input.on_next(1);
    let _ = input.on_next(2);
    assert!(skipped.lock().unwrap().is_empty());
    assert_eq!(
      *late.lock().unwrap().as_ref().unwrap().1.lock().unwrap(),
      [2]
    );
    drop(first);
  }

  #[test]
  fn terminated_routes_reset_before_synchronous_resubscription() {
    let mut input = Subject::<u8, &'static str>::shared();
    let hits = Arc::new(AtomicUsize::new(0));
    let feed = input
      .clone()
      .do_before_subscription({
        let hits = hits.clone();
        move || {
          hits.fetch_add(1, Ordering::SeqCst);
        }
      })
      .into_cloneable_boxed();
    let router = KeyedRouter::new(feed, |value| value.to_string());
    let (_a, _, end_a) = collect(router.route("1"));
    let (_b, _, end_b) = collect(router.route("2"));
    let _ = input.on_next(1);
    input.on_termination(Termination::Error("failed"));
    for end in [end_a, end_b] {
      assert_eq!(*end.lock().unwrap(), Some(Termination::Error("failed")));
    }
    for _ in 0..2 {
      let (_sub, _, end) = collect(router.route("1"));
      assert_eq!(*end.lock().unwrap(), Some(Termination::Error("failed")));
    }
    assert_eq!(hits.load(Ordering::SeqCst), 3);

    let one = KeyedRouter::new(from_iter([1u8, 2]), |_| "all".into());
    let (_s, values, done) = collect(one.route("all"));
    assert_eq!(*values.lock().unwrap(), [1, 2]);
    assert_eq!(*done.lock().unwrap(), Some(Termination::Completed));
    let (_s, values, done) = collect(one.route("all").take(1).into_cloneable_boxed());
    assert_eq!(*values.lock().unwrap(), [1]);
    assert_eq!(*done.lock().unwrap(), Some(Termination::Completed));
  }

  #[test]
  fn detached_notifications_cannot_reach_a_reopened_route() {
    let observers = Arc::new(Mutex::new(Vec::new()));
    let source: Rx<u8> = Create::shared_boxed({
      let observers = observers.clone();
      move |observer| {
        observers.lock().unwrap().push(observer);
        DisposeOnDrop::default()
      }
    })
    .into_cloneable_boxed();
    let router = KeyedRouter::new(source, u8::to_string);
    drop(collect(router.route("3")));
    drop(collect(router.route("3")));
    let (_sub, values, end) = collect(router.route("3"));
    let mut pending = std::mem::take(&mut *observers.lock().unwrap()).into_iter();
    assert!(pending.next().unwrap().on_next(1).is_break());
    pending
      .next()
      .unwrap()
      .on_termination(Termination::Completed);
    assert!(end.lock().unwrap().is_none());
    let mut current = pending.next().unwrap();
    assert!(current.on_next(2).is_continue());
    assert!(current.on_next(3).is_continue());
    current.on_termination(Termination::Completed);
    assert_eq!(*values.lock().unwrap(), [3]);
    assert_eq!(*end.lock().unwrap(), Some(Termination::Completed));
  }
}
