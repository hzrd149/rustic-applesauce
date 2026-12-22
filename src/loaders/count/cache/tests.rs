use super::*;
use crate::loaders::{CountSchedulerOptions, create_count_scheduler};
use std::sync::atomic::{AtomicUsize, Ordering};

fn valid() -> Value {
  json!({
    "version":1,"policy":"current","freshUntil":null,"retainUntil":10,
    "state":{"value":0,"observedAt":1,"origin":{"relay":"r"},"approximate":false}
  })
}

#[test]
fn count_record_validation_checks_shape_time_retention_and_policy() {
  let parsed = CountCacheRecord::parse(valid(), "current", 2).unwrap();
  assert_eq!(parsed.state.value, Some(0));
  assert_eq!(parsed.state.approximate, Some(false));
  assert!(CountCacheRecord::parse(valid(), "old", 2).is_none());
  assert!(CountCacheRecord::parse(valid(), "current", 0).is_none());
  assert!(CountCacheRecord::parse(valid(), "current", 10).is_none());
  for key in ["state", "freshUntil", "retainUntil", "policy"] {
    let mut invalid = valid();
    invalid.as_object_mut().unwrap().remove(key);
    assert!(CountCacheRecord::parse(invalid, "current", 2).is_none());
  }
  for (key, value) in [
    ("failure", json!(null)),
    ("approximate", json!(1)),
    ("value", json!(null)),
    ("value", json!(MAX_SAFE_INTEGER + 1)),
    ("observedAt", json!(null)),
    ("origin", json!(null)),
    ("origin", json!({"relay":7})),
  ] {
    let mut invalid = valid();
    invalid["state"][key] = value;
    assert!(CountCacheRecord::parse(invalid, "current", 2).is_none());
  }
}

#[derive(Default)]
struct Cache {
  reads: AtomicUsize,
  fail_on: AtomicUsize,
  writes: AtomicUsize,
}

#[async_trait]
impl CountCache for Cache {
  async fn get(&self, key: &str) -> Result<Option<Value>, LoaderError> {
    let read = self.reads.fetch_add(1, Ordering::SeqCst) + 1;
    if self.fail_on.load(Ordering::SeqCst) == read {
      return Err(LoaderError::Timeout);
    }
    if key.ends_with("bad-epoch") {
      Ok(Some(json!(false)))
    } else {
      Ok(None)
    }
  }
  async fn set(&self, _: &str, _: Value, _: Duration) -> Result<(), LoaderError> {
    self.writes.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

#[tokio::test(start_paused = true)]
async fn persistent_count_reads_surface_each_cache_error_and_bad_target_epochs() {
  let cache = Arc::new(Cache::default());
  let clock = create_count_scheduler(Default::default()).unwrap();
  let persistent = Persistent::new(cache.clone(), clock, Duration::from_secs(1));
  for attempt in 1..=3 {
    cache.fail_on.store(attempt, Ordering::SeqCst);
    cache.reads.store(0, Ordering::SeqCst);
    assert!(matches!(
      persistent
        .read("id".into(), "m".into(), "current".into())
        .await,
      Err(LoaderError::Timeout)
    ));
    assert_eq!(cache.reads.load(Ordering::SeqCst), attempt);
  }
  assert!(matches!(
    persistent
      .read("bad-epoch".into(), "m".into(), "current".into())
      .await,
    Err(LoaderError::Invalid(_))
  ));
}

#[tokio::test(start_paused = true)]
async fn persistent_count_writes_bound_admission_and_expire_before_execution() {
  let cache = Arc::new(Cache::default());
  let clock = create_count_scheduler(CountSchedulerOptions {
    epoch_ms: Some(0),
    ..Default::default()
  })
  .unwrap();
  let mut persistent = Persistent::new(cache.clone(), clock, Duration::from_millis(100));
  persistent.writes = Arc::new(Semaphore::new(1));
  let errors = Arc::new(AtomicUsize::new(0));
  let write = |until| {
    let mut record = CountCacheRecord::parse(valid(), "current", 2).unwrap();
    record.retain_until = until;
    let errors = errors.clone();
    persistent.write("key".into(), record, move || {
      errors.fetch_add(1, Ordering::SeqCst);
    });
  };
  write(None);
  write(Some(1));
  assert_eq!(errors.load(Ordering::SeqCst), 1);
  tokio::task::yield_now().await;
  assert_eq!(cache.writes.load(Ordering::SeqCst), 1);
  write(Some(0));
  tokio::task::yield_now().await;
  assert_eq!(cache.writes.load(Ordering::SeqCst), 1);
  write(Some(10));
  tokio::task::yield_now().await;
  assert_eq!(cache.writes.load(Ordering::SeqCst), 2);
  let too_late = persistent.invalidate(None);
  tokio::time::advance(Duration::from_secs(1)).await;
  assert_eq!(too_late.await, Err(LoaderError::Timeout));
  assert_eq!(cache.writes.load(Ordering::SeqCst), 2);
}
