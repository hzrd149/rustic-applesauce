use tokio::{task::yield_now, time::advance};

use super::*;

fn entry(store: &EventStore) -> Arc<CachedModel<u32>> {
  store
    .extension::<Registry>()
    .entries
    .lock()
    .get(&(TypeId::of::<u32>(), "test".into(), None))
    .unwrap()
    .upgrade()
    .unwrap()
    .downcast::<CachedModel<u32>>()
    .unwrap()
}

// A task can already be running when abort() is called. Retain the old timer
// separately so a paused clock exercises that ordering deterministically.
fn retain_timer(model: &CachedModel<u32>) -> Warm {
  model.active.lock().as_mut().unwrap().expiry.take().unwrap()
}

#[tokio::test(start_paused = true)]
async fn an_old_timeout_cannot_remove_a_renewed_model_or_defer_its_own_expiry() {
  let store = EventStore::unverified();
  let mut subject = Subject::<u32>::shared();
  let source = store.model("test", |_| subject.clone().into_cloneable_boxed());
  let cached = entry(&store);
  let listener = source.clone().subscribe_with_callback(|_| {}, |_| {});
  let _ = subject.on_next(1);
  drop(listener);
  let previous = retain_timer(&cached);
  advance(cached.keep_warm / 2).await;
  let listener = source.clone().subscribe_with_callback(|_| {}, |_| {});
  drop(listener);
  let _ = subject.on_next(2);
  advance(cached.keep_warm / 2).await;
  yield_now().await;
  assert!(previous.0.is_finished());
  assert_eq!(store.models(), ["test"]);
  assert!(Arc::ptr_eq(&cached, &entry(&store)));
  let mut values = rx::latest(source);
  assert_eq!(values.next().await, Some(2));
  drop(values);
  advance(cached.keep_warm).await;
  yield_now().await;
  assert!(store.models().is_empty());
  assert!(cached.active.lock().is_none());
}

#[tokio::test(start_paused = true)]
async fn completion_timer_does_not_keep_an_abandoned_replay_alive() {
  let store = EventStore::unverified();
  let source = store.model("test", |_| rx::of(5u32));
  let cached = entry(&store);
  let keep_warm = cached.keep_warm;
  let released = Arc::downgrade(&cached);
  assert_eq!(rx::last_value_from(source).await.unwrap(), 5);
  let timer = retain_timer(&cached);
  drop(cached);
  assert!(released.upgrade().is_none());
  advance(keep_warm).await;
  yield_now().await;
  assert!(timer.0.is_finished());
  assert!(store.models().is_empty());
}
