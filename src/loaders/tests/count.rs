use std::collections::HashMap;
use std::sync::atomic::AtomicBool;

use super::*;
use crate::{
  relay::{RelayCountOptions, RelayCountResponse},
  rx::Rx,
};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

const A: &str = "wss://a.test/";
const B: &str = "wss://b.test/";

fn answer(count: u64) -> RelayCountResponse {
  RelayCountResponse {
    count,
    approximate: Some(true),
    hll: None,
    extra: Default::default(),
  }
}

fn clock(concurrency: usize) -> CountScheduler {
  create_count_scheduler(CountSchedulerOptions {
    epoch_ms: Some(0),
    concurrency,
    random: Arc::new(|| 0.5),
    ..Default::default()
  })
  .unwrap()
}

fn watching<T: Send + 'static>(source: Rx<T>) -> (Arc<Mutex<Vec<T>>>, rx::Subscription) {
  let observed = Arc::new(Mutex::new(Vec::new()));
  let items = observed.clone();
  let subscription = source.subscribe_with_callback(move |value| items.lock().push(value), |_| ());
  (observed, subscription)
}

fn urls() -> Vec<String> {
  vec![A.into(), B.into()]
}

#[tokio::test(start_paused = true)]
async fn count_scheduler_reserves_alternatives_atomically_and_releases_abandoned_demand() {
  let scheduler = clock(1);
  let mut lease = scheduler
    .retain(&[A.into(), "wss://a.test".into(), B.into()])
    .unwrap();
  let calls = Arc::new(Mutex::new(Vec::new()));
  let called = calls.clone();
  let transport = move |url: String, _, opts: RelayCountOptions| {
    assert_eq!(opts.timeout, None);
    assert_eq!(opts.auth.auth_timeout, Some(Duration::from_secs(5)));
    assert_eq!(opts.retries.retries, 0);
    called.lock().push(url);
    never()
  };
  let reports = Arc::new(Mutex::new(Vec::new()));
  let observed = reports.clone();
  let options = CountScheduleOptions {
    diagnostic: Some(Arc::new(move |kind, latency| {
      observed.lock().push((kind, latency))
    })),
    ..Default::default()
  };
  let request = |urls: &[String]| {
    scheduler.count(
      transport.clone(),
      urls,
      vec![Filter::default()],
      options.clone(),
    )
  };
  let a = open(request(&[A.into()]));
  settle().await;
  let waiting = open(request(&[A.into()]));
  let free = open(request(&urls()));
  settle().await;
  assert_eq!(*calls.lock(), [A, B]);
  let status = scheduler.snapshot();
  assert_eq!(
    (status.requests, status.active, status.relays.len()),
    (3, 2, 2)
  );
  drop(waiting);
  drop(a);
  drop(free);
  settle().await;
  assert_eq!(scheduler.snapshot().requests, 0);
  assert_eq!(
    reports
      .lock()
      .iter()
      .filter(|(k, _)| *k == "cancelled")
      .count(),
    2
  );
  lease.release();
  lease.release();
  assert!(scheduler.snapshot().relays.is_empty());
  scheduler.stop();
  scheduler.stop();
  let _noop = scheduler.retain(&urls()).unwrap();
  assert!(collect(request(&urls())).await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn count_scheduler_waits_for_retained_relays_and_coalesces_burst_failures() {
  let scheduler = clock(20);
  let calls = Arc::new(Mutex::new(
    Vec::<Subject<RelayCountResponse, LoaderError>>::new(),
  ));
  let observed = calls.clone();
  let request = scheduler.count(
    move |_, _, _: RelayCountOptions| {
      let reply = Subject::shared();
      observed.lock().push(reply.clone());
      reply.into_cloneable_boxed()
    },
    &[A.into()],
    vec![],
    Default::default(),
  );
  let first = open(request.clone());
  let second = open(request.clone());
  settle().await;
  assert!(calls.lock().is_empty());
  let _lease = scheduler.retain(&urls()).unwrap();
  settle().await;
  calls.lock()[0]
    .clone()
    .on_termination(Termination::Error(LoaderError::Count(
      CountFailure::RateLimit,
    )));
  settle().await;
  let _ = calls.lock()[1].clone().on_next(answer(1));
  settle().await;
  let status = &scheduler.snapshot().relays[0];
  assert_eq!(
    (status.limit, status.cooldown_until, status.failure),
    (4, 1000, Some(CountFailure::RateLimit))
  );
  let probe = open(request);
  advance(Duration::from_millis(999)).await;
  settle().await;
  assert_eq!(calls.lock().len(), 2);
  advance(Duration::from_millis(1)).await;
  settle().await;
  assert_eq!(calls.lock().len(), 4);
  scheduler.stop();
  let (a, b, c) = tokio::join!(
    first.try_collect::<Vec<_>>(),
    second.try_collect::<Vec<_>>(),
    probe.try_collect::<Vec<_>>()
  );
  assert_eq!(a.unwrap().len() + b.unwrap().len() + c.unwrap().len(), 1);
  assert_eq!(scheduler.snapshot(), CountSchedulerStatus::default());
}

#[tokio::test(start_paused = true)]
async fn count_scheduler_advances_after_malformed_empty_and_timeout_and_accepts_zero() {
  let scheduler = clock(10);
  let relays: Vec<_> = (0..4).map(|i| format!("wss://{i}.test/")).collect();
  let _lease = scheduler.retain(&relays).unwrap();
  let count = scheduler.count(
    |url: String, _, opts: RelayCountOptions| {
      let sent = opts.on_sent.unwrap();
      match url.as_str() {
        "wss://0.test/" => values(vec![]),
        "wss://1.test/" => values(vec![answer(u64::MAX)]),
        "wss://2.test/" => never(),
        _ => rx::try_cold(move || {
          let sent = sent.clone();
          async_stream::try_stream! {
            tokio::time::sleep(Duration::from_millis(900)).await;
            sent();
            tokio::time::sleep(Duration::from_millis(20)).await;
            yield answer(0);
            yield answer(10);
          }
        }),
      }
    },
    &relays,
    vec![],
    Default::default(),
  );
  let results = collect(count).await;
  assert_eq!(results.len(), 1);
  assert_eq!(results[0].response.count, 0);
  let reports = scheduler.snapshot().relays;
  assert_eq!(reports[0].failure, Some(CountFailure::Malformed));
  assert_eq!(reports[1].failure, Some(CountFailure::Malformed));
  assert_eq!(reports[2].failure, Some(CountFailure::Timeout));
  assert_eq!(reports[2].latency, Some(5000.0));
  assert_eq!(reports[2].cooldown_until, 0);
  assert_eq!(reports[3].latency, Some(20.0));
  assert_eq!(reports[3].samples, 1);
}

#[tokio::test(start_paused = true)]
async fn count_scheduler_bounds_pending_and_cancelled_dispatch_and_retries_until_recovery() {
  assert!(validate_count_timeout("attemptTimeout", Duration::ZERO).is_err());
  assert!(
    create_count_scheduler(CountSchedulerOptions {
      concurrency: 0,
      ..Default::default()
    })
    .is_err()
  );
  let scheduler = create_count_scheduler(CountSchedulerOptions {
    max_pending: 1,
    random: Arc::new(|| 0.731),
    ..Default::default()
  })
  .unwrap();
  assert!(scheduler.retain(&["not a url".into()]).is_err());
  let bad = scheduler.count(
    |_, _, _| never(),
    &["not a url".into()],
    vec![],
    Default::default(),
  );
  assert_eq!(
    read(bad).next().await,
    Some(Err(LoaderError::Invalid("COUNT relay URL")))
  );
  let request = scheduler.count(
    |_, _, _| never(),
    &urls(),
    vec![],
    CountScheduleOptions {
      attempt_timeout: Duration::MAX,
      ..Default::default()
    },
  );
  assert!(matches!(
    read(request).next().await,
    Some(Err(LoaderError::InvalidTimeout(_)))
  ));
  let active = open(scheduler.count(|_, _, _| never(), &urls(), vec![], Default::default()));
  settle().await;
  let other = scheduler.count(|_, _, _| never(), &urls(), vec![], Default::default());
  assert_eq!(read(other).next().await, Some(Err(LoaderError::Saturated)));
  drop(active);
  settle().await;
  let _owner = scheduler.retain(&urls()).unwrap();
  let attempts = Arc::new(AtomicUsize::new(0));
  let seen = attempts.clone();
  let request = scheduler.count(
    move |_, _, _| match seen.fetch_add(1, Ordering::SeqCst) {
      0 => fail(LoaderError::Count(CountFailure::InvalidQuery)),
      1 => fail(LoaderError::Request("offline".into())),
      _ => values(vec![answer(4)]),
    },
    &[A.into()],
    vec![],
    Default::default(),
  );
  let started = Instant::now();
  assert_eq!(collect(request).await[0].response.count, 4);
  assert_eq!(started.elapsed(), Duration::from_millis(2093));
  let stopping = scheduler.clone();
  let diagnostic = Arc::new(move |kind: &'static str, _: Option<u64>| {
    if kind == "dispatched" {
      stopping.stop()
    }
  });
  let stop = scheduler.count(
    |_, _, _| panic!("cancelled"),
    &urls(),
    vec![],
    CountScheduleOptions {
      diagnostic: Some(diagnostic),
      ..Default::default()
    },
  );
  assert!(collect(stop).await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn count_scheduler_serves_a_thousand_requests_without_exceeding_relay_limits() {
  let scheduler = clock(10);
  let _lease = scheduler.retain(&urls()).unwrap();
  let count = scheduler.count(
    |_, _, opts: RelayCountOptions| {
      opts.on_sent.unwrap()();
      rx::try_cold(|| {
        async_stream::try_stream! {
          tokio::time::sleep(Duration::from_millis(1)).await;
          yield answer(8);
        }
      })
    },
    &urls(),
    vec![],
    Default::default(),
  );
  let accepted = Arc::new(AtomicUsize::new(0));
  let maximum = accepted.clone();
  let _monitor = scheduler.status().subscribe_with_callback(
    move |status| {
      maximum.fetch_max(status.requests, Ordering::SeqCst);
      assert!(
        status
          .relays
          .iter()
          .all(|s| s.active <= s.limit && s.limit <= 10)
      );
    },
    |_| (),
  );
  let all = futures_util::future::join_all((0..1000).map(|_| collect(count.clone()))).await;
  assert_eq!(accepted.load(Ordering::SeqCst), 1000);
  assert_eq!(
    all.iter().flatten().map(|r| r.response.count).sum::<u64>(),
    8000
  );
  assert_eq!(scheduler.snapshot().requests, 0);
}

fn target(id: &str) -> CountTarget {
  CountTarget::from(&event(id, 0))
}
fn query(id: &str) -> CountQuery {
  CountQuery {
    target: target(id),
    metric: REACTION_COUNT_METRIC.clone(),
  }
}
fn options() -> CountServiceOptions {
  CountServiceOptions::new(vec![A.to_owned()])
}

#[tokio::test(start_paused = true)]
async fn count_handles_share_lazy_zeroes_provenance_and_versioned_filters() {
  let calls = Arc::new(Mutex::new(Vec::new()));
  let requests = calls.clone();
  let diagnostics = Arc::new(Mutex::new(Vec::new()));
  let log = diagnostics.clone();
  let service = create_count_service(
    move |_: String, filters: Vec<Filter>, _| {
      requests.lock().push(filters);
      values(vec![answer(0)])
    },
    CountServiceOptions {
      diagnostic: Some(Arc::new(move |event| log.lock().push(event))),
      ..options()
    },
  )
  .unwrap();
  let handle = service.event(target("a"));
  assert!(calls.lock().is_empty());
  let (numbers, a) = watching(handle.reactions_observable);
  let (states, b) = watching(service.event(target("a")).reactions.observable);
  settle().await;
  assert_eq!(*numbers.lock(), [None, Some(0)]);
  assert_eq!(calls.lock().len(), 1);
  let state = states.lock().last().unwrap().clone().unwrap();
  assert!(state.fresh && !state.refreshing);
  assert_eq!(state.approximate, Some(true));
  assert_eq!(state.origin, Some(CountOrigin { relay: A.into() }));
  let next = service.event(target("a"));
  let (comments, c) = watching(next.comments_observable.clone());
  settle().await;
  let custom = CountMetric::new("quotes:v1", |target| {
    Some(vec![Filter {
      tags: [("#q".into(), vec![target.id.clone()])]
        .into_iter()
        .collect(),
      ..Default::default()
    }])
  });
  let (_, d) = watching(next.metric(custom).observable);
  settle().await;
  let (_, e) = watching(
    next
      .metric(LEGACY_REFERENCE_COUNT_METRIC.clone())
      .observable,
  );
  settle().await;
  assert_eq!(*comments.lock(), [None, Some(0)]);
  for (i, (kind, tag)) in [
    (Some(7), "#e"),
    (Some(1111), "#E"),
    (None, "#q"),
    (Some(1), "#e"),
  ]
  .into_iter()
  .enumerate()
  {
    let calls = calls.lock();
    assert_eq!(calls[i][0].kinds, kind.map(|n| vec![n]));
    assert_eq!(calls[i][0].tags[tag], ["a"]);
  }
  assert!(
    diagnostics
      .lock()
      .iter()
      .any(|d| d.kind == "first-value" && d.latency == Some(0))
  );
  drop((a, b, c, d, e));
  settle().await;
  assert!(
    diagnostics
      .lock()
      .iter()
      .any(|d| d.kind == "released" && d.active_metrics == 0)
  );
  service.stop();
  service.stop();
  assert!(
    rx::latest(service.states(query("a")))
      .next()
      .await
      .is_none()
  );
}

#[tokio::test(start_paused = true)]
async fn count_refreshes_only_observed_metrics_and_synchronously_replays_stale_memory() {
  let calls = Arc::new(AtomicUsize::new(0));
  let observed = calls.clone();
  let service = create_count_service(
    move |_, _, _| values(vec![answer(observed.fetch_add(1, Ordering::SeqCst) as u64)]),
    CountServiceOptions {
      ttl: Some(Arc::new(|_| Some(Duration::from_secs(1)))),
      ..options()
    },
  )
  .unwrap();
  let handle = service.event(target("a"));
  let (numbers, watch) = watching(handle.reactions_observable.clone());
  settle().await;
  advance(Duration::from_secs(1)).await;
  settle().await;
  assert_eq!(*numbers.lock(), [None, Some(0), Some(1)]);
  drop(watch);
  advance(Duration::from_secs(5)).await;
  settle().await;
  assert_eq!(calls.load(Ordering::SeqCst), 2);
  let (replayed, _sub) = watching(handle.reactions.observable);
  let first = replayed.lock()[0].clone().unwrap();
  assert_eq!(first.value, Some(1));
  assert!(first.refreshing && !first.fresh);
  settle().await;
  assert_eq!(calls.load(Ordering::SeqCst), 3);
  service.stop();
}

#[tokio::test(start_paused = true)]
async fn count_service_supports_trusted_live_sets_and_shared_scheduler_lifetimes() {
  let mut routes = Subject::<Vec<String>, LoaderError>::shared();
  let scheduler = clock(1);
  let calls = Arc::new(Mutex::new(Vec::new()));
  let requests = calls.clone();
  let signal = CancellationToken::new();
  let service = create_count_service(
    move |url: String, _, _| {
      requests.lock().push(url.clone());
      if url == A {
        never()
      } else {
        values(vec![answer(2)])
      }
    },
    CountServiceOptions {
      count_scheduler: Some(scheduler.clone()),
      signal: Some(signal.clone()),
      ..CountServiceOptions::new(routes.clone().into_cloneable_boxed())
    },
  )
  .unwrap();
  let (states, _watch) = watching(service.states(query("a")));
  advance(Duration::from_secs(120)).await;
  settle().await;
  assert!(calls.lock().is_empty());
  assert!(states.lock()[0].refreshing);
  let _ = routes.on_next(vec![A.into()]);
  settle().await;
  let _ = routes.on_next(vec!["wss://a.test".into(), A.into()]);
  settle().await;
  assert_eq!(*calls.lock(), [A]);
  let _ = routes.on_next(vec![B.into()]);
  settle().await;
  assert_eq!(*calls.lock(), [A, B]);
  assert_eq!(states.lock().last().unwrap().value, Some(2));
  assert_eq!(scheduler.snapshot().relays.len(), 1);
  routes.on_termination(Termination::Error(LoaderError::Request(
    "lost relay set".into(),
  )));
  settle().await;
  assert!(states.lock().last().unwrap().refreshing);
  assert!(scheduler.snapshot().relays.is_empty());
  signal.cancel();
  settle().await;
  assert_eq!(scheduler.snapshot().requests, 0);
  let second = create_count_service(
    |_, _, _| values(vec![answer(9)]),
    CountServiceOptions {
      count_scheduler: Some(scheduler.clone()),
      ..options()
    },
  )
  .unwrap();
  let (values, _watch) = watching(second.event(target("a")).reactions_observable);
  settle().await;
  assert_eq!(*values.lock(), [None, Some(9)]);
  second.stop();
  scheduler.stop();
}

#[tokio::test(start_paused = true)]
async fn counts_invalidate_by_identity_and_bound_inactive_metrics_without_evicting_active_ones() {
  let calls = Arc::new(AtomicUsize::new(0));
  let observed = calls.clone();
  let service = create_count_service(
    move |_, _, _| values(vec![answer(observed.fetch_add(1, Ordering::SeqCst) as u64)]),
    CountServiceOptions {
      cache_capacity: 1,
      ttl: Some(Arc::new(|_| None)),
      ..options()
    },
  )
  .unwrap();
  let (a, _a) = watching(service.states(query("a")));
  let (b, b_watch) = watching(service.states(query("b")));
  settle().await;
  advance(Duration::from_secs(86400)).await;
  settle().await;
  assert_eq!(calls.load(Ordering::SeqCst), 2);
  service.invalidate(Some(&target("a"))).await.unwrap();
  settle().await;
  assert_eq!(a.lock().len(), 4);
  assert_eq!(b.lock().len(), 2);
  drop(b_watch);
  let (_, c_watch) = watching(service.states(query("c")));
  settle().await;
  drop(c_watch);
  let (_b, _b_watch) = watching(service.states(query("b")));
  settle().await;
  assert_eq!(calls.load(Ordering::SeqCst), 5);
  service.invalidate(None).await.unwrap();
  settle().await;
  assert_eq!(calls.load(Ordering::SeqCst), 7);
  service.stop();
}

#[tokio::test(start_paused = true)]
async fn count_service_rejects_bad_options_and_unsupported_metrics_without_polling_forever() {
  for settings in [
    CountServiceOptions {
      concurrency: Some(0),
      ..options()
    },
    CountServiceOptions {
      minimum_refresh: Duration::ZERO,
      ..options()
    },
    CountServiceOptions {
      attempt_timeout: Duration::MAX,
      ..options()
    },
    CountServiceOptions {
      cache_timeout: Duration::ZERO,
      ..options()
    },
    CountServiceOptions {
      count_scheduler: Some(clock(1)),
      concurrency: Some(2),
      ..options()
    },
  ] {
    assert!(create_count_service(|_, _, _| never(), settings).is_err());
  }
  let signal = CancellationToken::new();
  signal.cancel();
  let stopped = create_count_service(
    |_, _, _| never(),
    CountServiceOptions {
      signal: Some(signal),
      ..options()
    },
  )
  .unwrap();
  assert!(
    rx::latest(stopped.states(query("a")))
      .next()
      .await
      .is_none()
  );
  let service = create_count_service(
    |_, filters: Vec<Filter>, _| {
      assert_eq!(filters[0].tags["#A"], ["30000:alice:test"]);
      values(vec![answer(1)])
    },
    options(),
  )
  .unwrap();
  let address = CountTarget {
    address: Some("30000:alice:test".into()),
    ..target("a")
  };
  assert!((LEGACY_REFERENCE_COUNT_METRIC.filters)(&address).is_none());
  let handle = service.event(address);
  let (states, _watch) = watching(handle.reactions.observable);
  let (comments, _observed) = watching(handle.comments.observable);
  settle().await;
  assert!(matches!(
    states.lock().last().unwrap().as_ref().unwrap().failure,
    Some(LoaderError::Invalid(_))
  ));
  assert_eq!(
    comments.lock().last().unwrap().as_ref().unwrap().value,
    Some(1)
  );
  service.stop();
}

#[tokio::test(start_paused = true)]
async fn count_metrics_settle_on_capacity_and_shutdown_without_changing_shared_ownership() {
  let scheduler = create_count_scheduler(CountSchedulerOptions {
    max_pending: 1,
    ..Default::default()
  })
  .unwrap();
  let service = create_count_service(
    |_, _, _| never(),
    CountServiceOptions {
      count_scheduler: Some(scheduler.clone()),
      signal: Some(CancellationToken::new()),
      relays: values(vec![vec![A.to_owned()]]).into(),
      ..Default::default()
    },
  )
  .unwrap();
  let (first, _a) = watching(service.states(query("first")));
  settle().await;
  assert_eq!(scheduler.snapshot().requests, 1);
  let (second, _b) = watching(service.states(query("second")));
  settle().await;
  assert_eq!(
    second.lock().last().unwrap().failure,
    Some(LoaderError::Saturated)
  );
  scheduler.stop();
  settle().await;
  assert_eq!(
    first.lock().last().unwrap().failure,
    Some(LoaderError::Invalid(
      "count scheduler ended without a response"
    ))
  );
  service.stop();
  settle().await;
}

#[tokio::test(start_paused = true)]
async fn count_cooldown_is_cancelled_as_soon_as_its_last_observer_leaves() {
  let scheduler = clock(1);
  let _lease = scheduler.retain(&[A.to_owned()]).unwrap();
  let request = scheduler.count(
    |_, _, _| fail(LoaderError::Count(CountFailure::RateLimit)),
    &[A.to_owned()],
    vec![],
    Default::default(),
  );
  let waiting = open(request);
  settle().await;
  assert_eq!(scheduler.snapshot().requests, 1);
  assert_eq!(scheduler.snapshot().active, 0);
  drop(waiting);
  settle().await;
  assert_eq!(scheduler.snapshot().requests, 0);
  assert_eq!(scheduler.snapshot().relays[0].cooldown_until, 1000);
}

#[derive(Default)]
struct FakeCache {
  data: Mutex<HashMap<String, Value>>,
  writes: Mutex<Vec<(String, Duration)>>,
  reads: AtomicUsize,
  slow: AtomicBool,
  reject_read: AtomicBool,
  reject_write: AtomicBool,
}

#[async_trait::async_trait]
impl CountCache for FakeCache {
  async fn get(&self, key: &str) -> Result<Option<Value>, LoaderError> {
    self.reads.fetch_add(1, Ordering::SeqCst);
    if self.slow.load(Ordering::SeqCst) {
      std::future::pending::<()>().await;
    }
    if self.reject_read.load(Ordering::SeqCst) {
      return Err(LoaderError::Timeout);
    }
    Ok(self.data.lock().get(key).cloned())
  }
  async fn set(&self, key: &str, value: Value, ttl: Duration) -> Result<(), LoaderError> {
    if self.reject_write.load(Ordering::SeqCst) {
      return Err(LoaderError::Timeout);
    }
    self.writes.lock().push((key.into(), ttl));
    self.data.lock().insert(key.into(), value);
    Ok(())
  }
}

fn persistent(
  clock: &CountScheduler,
  cache: &Arc<FakeCache>,
  calls: &Arc<AtomicUsize>,
) -> CountService {
  let calls = calls.clone();
  create_count_service(
    move |_, _, _| values(vec![answer(calls.fetch_add(1, Ordering::SeqCst) as u64)]),
    CountServiceOptions {
      cache: Some(cache.clone()),
      count_scheduler: Some(clock.clone()),
      ttl: Some(Arc::new(|_| Some(Duration::from_secs(5)))),
      ..options()
    },
  )
  .unwrap()
}

#[tokio::test(start_paused = true)]
async fn persistent_counts_keep_zero_and_original_freshness_and_retain_versioned_keys() {
  let scheduler = clock(2);
  let cache = Arc::new(FakeCache::default());
  let calls = Arc::new(AtomicUsize::new(0));
  let first = persistent(&scheduler, &cache, &calls);
  let (_a, watch) = watching(first.states(query("a")));
  settle().await;
  assert_eq!(calls.load(Ordering::SeqCst), 1);
  let key = cache.writes.lock()[0].0.clone();
  assert_eq!(cache.writes.lock()[0].1, Duration::from_secs(86400));
  assert_eq!(
    key,
    format!(
      "applesauce:counts:v1:{}",
      json!(["", "", "e:a", "reactions:v1", json!([A]).to_string()])
    )
  );
  let record = cache.data.lock()[&key].clone();
  assert_eq!(record["freshUntil"], 5000);
  assert_eq!(record["state"]["value"], 0);
  drop(watch);
  let (hit, _watch) = watching(first.states(query("a")));
  assert_eq!(hit.lock()[0].value, Some(0));
  assert_eq!(cache.reads.load(Ordering::SeqCst), 3);
  first.stop();
  advance(Duration::from_secs(3)).await;
  let second = persistent(&scheduler, &cache, &calls);
  let (loaded, _watch) = watching(second.states(query("a")));
  settle().await;
  assert_eq!(loaded.lock().len(), 1);
  assert_eq!(loaded.lock()[0].value, Some(0));
  assert_eq!(cache.writes.lock().len(), 1);
  assert_eq!(calls.load(Ordering::SeqCst), 1);
  second.stop();
  advance(Duration::from_millis(2001)).await;
  let third = persistent(&scheduler, &cache, &calls);
  let (hydrated, _watch) = watching(third.states(query("a")));
  settle().await;
  assert!(hydrated.lock()[0].refreshing);
  assert_eq!(hydrated.lock()[0].value, Some(0));
  assert_eq!(hydrated.lock().last().unwrap().value, Some(1));
  third.invalidate(Some(&target("a"))).await.unwrap();
  settle().await;
  assert_eq!(calls.load(Ordering::SeqCst), 3);
  third.invalidate(None).await.unwrap();
  settle().await;
  assert_eq!(calls.load(Ordering::SeqCst), 4);
  assert!(
    cache
      .data
      .lock()
      .contains_key("applesauce:counts:v1:target:e:a")
  );
  assert!(cache.data.lock().contains_key("applesauce:counts:v1:epoch"));
  assert!(cache.data.lock().contains_key(&key));
  third.stop();
}

#[tokio::test(start_paused = true)]
async fn count_hydration_times_out_or_rejects_invalid_epochs_without_resurrecting_stale_data() {
  let cache = Arc::new(FakeCache::default());
  let scheduler = clock(1);
  let calls = Arc::new(AtomicUsize::new(0));
  cache.slow.store(true, Ordering::SeqCst);
  let service = persistent(&scheduler, &cache, &calls);
  let (_wait, abandoned) = watching(service.states(query("x")));
  settle().await;
  drop(abandoned);
  let (states, _watch) = watching(service.states(query("a")));
  settle().await;
  advance(Duration::from_secs(1)).await;
  settle().await;
  assert_eq!(states.lock().last().unwrap().value, Some(0));
  assert_eq!(calls.load(Ordering::SeqCst), 1);
  assert!(cache.writes.lock().is_empty());
  service.stop();
  cache.slow.store(false, Ordering::SeqCst);
  cache
    .data
    .lock()
    .insert("applesauce:counts:v1:epoch".into(), json!({}));
  let service = persistent(&scheduler, &cache, &calls);
  let (_states, _watch) = watching(service.states(query("a")));
  settle().await;
  assert_eq!(calls.load(Ordering::SeqCst), 2);
  service.stop();
  cache.data.lock().clear();
  cache.reject_write.store(true, Ordering::SeqCst);
  let service = persistent(&scheduler, &cache, &calls);
  let (states, _watch) = watching(service.states(query("a")));
  settle().await;
  assert_eq!(states.lock().last().unwrap().value, Some(2));
  assert_eq!(service.invalidate(None).await, Err(LoaderError::Timeout));
  service.stop();
}

#[tokio::test(start_paused = true)]
async fn count_hydration_retries_after_read_failure_without_overwriting_fresher_memory() {
  let cache = Arc::new(FakeCache::default());
  let scheduler = clock(1);
  let calls = Arc::new(AtomicUsize::new(0));
  let service = persistent(&scheduler, &cache, &calls);
  cache.reject_read.store(true, Ordering::SeqCst);
  let (initial, first) = watching(service.states(query("a")));
  settle().await;
  assert_eq!(initial.lock().last().unwrap().value, Some(0));
  assert!(cache.writes.lock().is_empty());
  drop(first);
  cache.reject_read.store(false, Ordering::SeqCst);
  let (recovered, _second) = watching(service.states(query("a")));
  settle().await;
  assert_eq!(recovered.lock().last().unwrap().value, Some(0));
  assert_eq!(calls.load(Ordering::SeqCst), 1);
  assert_eq!(cache.reads.load(Ordering::SeqCst), 4);
  advance(Duration::from_secs(5)).await;
  settle().await;
  assert_eq!(recovered.lock().last().unwrap().value, Some(1));
  assert_eq!(cache.writes.lock().len(), 1);
  service.stop();
}

#[tokio::test]
async fn count_service_adapts_pooled_wire_responses_and_cleans_up_its_operation() {
  use crate::relay::{PoolConfig, RelayPool, WebSocketRelayFactory};
  use futures_util::SinkExt;
  use tokio::net::TcpListener;
  use tokio_tungstenite::{accept_async, tungstenite::Message};

  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let url = format!("ws://{}/", listener.local_addr().unwrap());
  let socket = tokio::spawn(async move {
    let mut websocket = accept_async(listener.accept().await.unwrap().0)
      .await
      .unwrap();
    let frame = websocket.next().await.unwrap().unwrap();
    let request: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
    assert_eq!(request[0], "COUNT");
    assert_eq!(request[2]["#e"], json!(["wire"]));
    let reply = json!(["COUNT",request[1],{"count":17,"approximate":true}]);
    websocket
      .send(Message::Text(reply.to_string().into()))
      .await
      .unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(3), websocket.next()).await;
  });
  let (pool, driver) = RelayPool::new(WebSocketRelayFactory, PoolConfig::default()).unwrap();
  let active = tokio::spawn(driver);
  let service =
    create_count_service(pool.clone(), CountServiceOptions::new(vec![url.clone()])).unwrap();
  let mut states = rx::latest(service.states(query("wire")));
  let result = tokio::time::timeout(Duration::from_secs(4), async {
    loop {
      let state = states.next().await.unwrap();
      if state.value.is_some() {
        break state;
      }
    }
  })
  .await
  .unwrap();
  assert_eq!(result.value, Some(17));
  assert_eq!(result.origin.unwrap().relay, url);
  assert_eq!(result.approximate, Some(true));
  service.stop();
  assert!(states.next().await.is_none());
  pool.shutdown();
  active.await.unwrap().unwrap();
  socket.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn counts_follow_age_brackets_and_keep_infinite_persistent_retention() {
  for (age, seconds) in [
    (0, 60),
    (21600, 300),
    (86400, 1800),
    (604800, 7200),
    (2592000, 21600),
  ] {
    let scheduler = create_count_scheduler(CountSchedulerOptions {
      epoch_ms: Some(age * 1000),
      ..Default::default()
    })
    .unwrap();
    let service = create_count_service(
      |_, _, _| values(vec![answer(4)]),
      CountServiceOptions {
        count_scheduler: Some(scheduler),
        ..options()
      },
    )
    .unwrap();
    let (observed, _watch) = watching(service.states(query("a")));
    settle().await;
    advance(Duration::from_millis(seconds * 1000 - 1)).await;
    settle().await;
    assert_eq!(observed.lock().len(), 2);
    advance(Duration::from_millis(1)).await;
    settle().await;
    assert_eq!(observed.lock().len(), 4);
    service.stop();
  }
  let cache = Arc::new(FakeCache::default());
  let service = create_count_service(
    |_, _, _| values(vec![answer(7)]),
    CountServiceOptions {
      cache: Some(cache.clone()),
      cache_retention: None,
      count_scheduler: Some(clock(1)),
      ttl: Some(Arc::new(|context| {
        assert_eq!(context.age, 0.0);
        assert_eq!(context.query.target.id, "forever");
        None
      })),
      ..options()
    },
  )
  .unwrap();
  let (_values, _observer) = watching(service.states(query("forever")));
  settle().await;
  let (key, ttl) = cache.writes.lock()[0].clone();
  assert_eq!(ttl, Duration::ZERO);
  assert!(cache.data.lock()[&key]["retainUntil"].is_null());
  service.stop();
}

#[tokio::test(start_paused = true)]
async fn count_logging_reports_per_relay_attempts_cache_state_and_release() {
  let log = crate::logger::Debugger::new();
  log.enable_namespaces("*");
  let messages = Arc::new(Mutex::new(Vec::new()));
  let observed = messages.clone();
  log.set_sink(Arc::new(move |_, record| {
    observed.lock().push(record.clone())
  }));
  let service = create_count_service(
    |_, _, _| values(vec![answer(8)]),
    CountServiceOptions {
      logger: Some(Arc::new(log)),
      ..options()
    },
  )
  .unwrap();
  let (observed, handle) = watching(service.states(query("logged")));
  settle().await;
  assert_eq!(observed.lock().last().unwrap().value, Some(8));
  drop(handle);
  service.stop();
  let records = messages.lock();
  assert!(
    records
      .iter()
      .any(|r| r.namespace.ends_with(":count-service:relay") && r.message.contains("COUNT"))
  );
  for text in [
    "Metric activated",
    "Cache miss",
    "Resolution succeeded",
    "Metric released",
    "Stopped",
  ] {
    assert!(
      records
        .iter()
        .any(|r| r.namespace.ends_with(":count-service") && r.message.contains(text))
    );
  }
}
#[tokio::test(start_paused = true)]
async fn count_waiters_share_a_dormant_deadline_and_removed_demands_release_all_slots() {
  let scheduler = clock(1);
  let mut lease = scheduler.retain(&urls()).unwrap();
  let starts = Arc::<AtomicUsize>::default();
  let calls = starts.clone();
  let request = move |_: String, _, _| {
    calls.fetch_add(1, Ordering::SeqCst);
    rx::never().with_error_type().into_cloneable_boxed()
  };
  let a = scheduler.count(request.clone(), &[A.into()], vec![], Default::default());
  let held: Vec<_> = (0..1000).map(|_| open(a.clone())).collect();
  settle_until(|| starts.load(Ordering::SeqCst) == 1).await;
  let state = scheduler.snapshot();
  assert_eq!((state.active, state.requests), (1, 1000));
  assert_eq!(starts.load(Ordering::SeqCst), 1);
  let b = open(scheduler.count(request, &[B.into()], vec![], Default::default()));
  settle_until(|| starts.load(Ordering::SeqCst) == 2).await;
  assert_eq!(scheduler.snapshot().active, 2);
  assert_eq!(starts.load(Ordering::SeqCst), 2);
  lease.release();
  scheduler.stop();
  assert_eq!(scheduler.snapshot(), CountSchedulerStatus::default());
  for stream in held.into_iter().chain([b]) {
    assert!(stream.collect::<Vec<_>>().await.is_empty());
  }

  let scheduler = clock(1);
  let _lease = scheduler.retain(&urls()).unwrap();
  let attempts = Arc::<AtomicUsize>::default();
  let count = attempts.clone();
  let retry = scheduler.count(
    move |_, _, _| {
      if count.fetch_add(1, Ordering::SeqCst) == 0 {
        rx::throw_error(LoaderError::Request("".into()))
      } else {
        values(vec![answer(3)])
      }
    },
    &[A.into()],
    vec![],
    Default::default(),
  );
  let waiting = open(retry.clone());
  settle().await;
  assert_eq!(scheduler.snapshot().relays[0].cooldown_until, 1000);
  advance(Duration::from_millis(700)).await;
  let others: Vec<_> = (0..1000).map(|_| open(retry.clone())).collect();
  drop(others);
  settle_until(|| scheduler.snapshot().requests == 1).await;
  assert_eq!(attempts.load(Ordering::SeqCst), 1);
  assert_eq!(scheduler.snapshot().requests, 1);
  assert_eq!(
    waiting.try_collect::<Vec<_>>().await.unwrap()[0]
      .response
      .count,
    3
  );
  assert_eq!(scheduler.now_ms(), 1000);
  assert_eq!(attempts.load(Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn count_transports_are_released_before_a_reentrant_observer_reuses_the_slot() {
  for mode in ["success", "malformed", "empty", "error", "live"] {
    let scheduler = clock(1);
    let _lease = scheduler.retain(&urls()).unwrap();
    let mut hot = Subject::<RelayCountResponse, LoaderError>::shared();
    let source = hot.clone();
    let calls = Arc::<AtomicUsize>::default();
    let count = calls.clone();
    let active = Arc::<AtomicUsize>::default();
    let current = active.clone();
    let request = scheduler.count(
      move |url: String, _, _| {
        let first = count.fetch_add(1, Ordering::SeqCst) == 0;
        assert_eq!(current.fetch_add(1, Ordering::SeqCst), 0);
        let closed = current.clone();
        let reply = match (first, mode) {
          (true, "live") => source.clone().into_cloneable_boxed(),
          (true, "malformed") => values(vec![answer(u64::MAX)]),
          (true, "empty") => values(vec![]),
          (true, "error") => rx::throw_error(LoaderError::Request(String::new())),
          _ => {
            if !first && mode != "success" && mode != "live" {
              assert_eq!(url, B);
            }
            values(vec![answer(3)])
          }
        };
        reply
          .do_finally(move || {
            closed.fetch_sub(1, Ordering::SeqCst);
          })
          .into_cloneable_boxed()
      },
      &urls(),
      vec![],
      Default::default(),
    );
    let nested = Arc::<Mutex<Option<rx::Subscription>>>::default();
    let keep = nested.clone();
    let again = request.clone();
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let _first = request.subscribe_with_callback(
      move |value| {
        assert_eq!(value.response.count, 3);
        if mode == "error" {
          assert_eq!(value.relay, B);
        }
        let tx = tx.clone();
        *keep.lock() = Some(again.clone().subscribe_with_callback(
          move |answer| tx.try_send(answer.response.count).unwrap(),
          |end| assert_eq!(end, Termination::Completed),
        ));
      },
      |end| assert_eq!(end, Termination::Completed),
    );
    if mode == "live" {
      settle().await;
      let _ = hot.on_next(answer(3));
    }
    assert_eq!(rx.recv().await, Some(3));
    assert_eq!(
      calls.load(Ordering::SeqCst),
      if mode == "success" || mode == "live" {
        2
      } else {
        3
      }
    );
    assert_eq!(active.load(Ordering::SeqCst), 0);
    assert_eq!(scheduler.snapshot().requests, 0);
  }
}

#[tokio::test(start_paused = true)]
async fn count_scheduler_measures_only_wire_time_and_keeps_admission_through_rising_latency() {
  for initial in [20, 200] {
    let scheduler = clock(16);
    let _lease = scheduler.retain(&[A.into()]).unwrap();
    let delay = Arc::new(AtomicUsize::new(initial));
    let latency = delay.clone();
    let request = scheduler.count(
      move |_, _, opts: RelayCountOptions| {
        let sent = opts.on_sent.unwrap();
        let elapsed = latency.load(Ordering::SeqCst);
        rx::try_cold(move || {
          let sent = sent.clone();
          stream::once(async move {
            tokio::time::sleep(Duration::from_millis(800)).await;
            sent();
            tokio::time::sleep(Duration::from_millis(elapsed as u64)).await;
            Ok(answer(3))
          })
        })
      },
      &[A.into()],
      vec![],
      Default::default(),
    );
    for _ in 0..6 {
      assert_eq!(collect(request.clone()).await[0].response.count, 3);
    }
    let record = scheduler.snapshot().relays.remove(0);
    assert_eq!(record.limit, 8);
    assert_eq!(record.latency, Some(initial as f64));
    assert_eq!(record.baseline, Some(initial as f64));
    assert_eq!(record.samples, 6);
    delay.store(200, Ordering::SeqCst);
    let _ = tokio::join!(collect(request.clone()), collect(request.clone()));
    let record = scheduler.snapshot().relays.remove(0);
    assert_eq!((record.limit, record.cooldown_until), (8, 0));
    advance(Duration::from_secs(31)).await;
    assert_eq!(collect(request).await.len(), 1);
    let record = scheduler.snapshot().relays.remove(0);
    assert_eq!(
      (record.latency, record.baseline),
      (Some(200.0), Some(200.0))
    );
  }
}

#[tokio::test(start_paused = true)]
async fn sustained_count_demand_grows_to_the_ceiling_without_oversubscribing() {
  let scheduler = clock(64);
  let _lease = scheduler.retain(&[A.into()]).unwrap();
  let changes = scheduler.clone();
  let request = scheduler.count(
    move |_, _, opts: RelayCountOptions| {
      let record = changes.snapshot().relays.remove(0);
      assert!(record.active <= record.limit && record.limit <= record.maximum);
      opts.on_sent.unwrap()();
      rx::try_cold(|| {
        stream::once(async {
          tokio::time::sleep(Duration::from_millis(20)).await;
          Ok(answer(1))
        })
      })
    },
    &[A.into()],
    vec![],
    Default::default(),
  );
  let output = futures_util::future::join_all((0..500).map(|_| collect(request.clone()))).await;
  assert_eq!(output.iter().flatten().count(), 500);
  let snapshot = scheduler.snapshot();
  assert_eq!(
    (snapshot.active, snapshot.requests, snapshot.relays[0].limit),
    (0, 0, 64)
  );
  assert!(scheduler.now_ms() <= 2000);
}
#[tokio::test(start_paused = true)]
async fn stale_counts_survive_jittered_transport_errors_and_recover_without_a_blank_value() {
  for jitter in [0.0, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.731, 0.8, 0.9, 1.0] {
    let calls = Arc::<AtomicUsize>::default();
    let attempts = calls.clone();
    let service = create_count_service(
      move |_, _, _| match attempts.fetch_add(1, Ordering::SeqCst) {
        0 => values(vec![answer(5)]),
        1 => rx::throw_error(LoaderError::Request("network".into())),
        _ => values(vec![answer(9)]),
      },
      CountServiceOptions {
        random: Some(Arc::new(move || jitter)),
        ttl: Some(Arc::new(|_| Some(Duration::from_secs(1)))),
        ..options()
      },
    )
    .unwrap();
    let (observed, _a) = watching(service.event(target("a")).reactions_observable);
    let (states, _b) = watching(service.states(query("a")));
    settle().await;
    advance(Duration::from_secs(1)).await;
    settle().await;
    assert_eq!(*observed.lock(), [None, Some(5)]);
    let stale = states.lock().last().unwrap().clone();
    assert_eq!(stale.value, Some(5));
    assert!(!stale.fresh && stale.refreshing && stale.failure.is_none());
    advance(Duration::from_secs(60)).await;
    settle().await;
    assert_eq!(*observed.lock(), [None, Some(5), Some(9)]);
    let refreshed = states.lock().last().unwrap().clone();
    assert!(refreshed.fresh && !refreshed.refreshing);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    service.stop();
  }
}

#[tokio::test(start_paused = true)]
async fn count_service_backs_off_immediate_failures_and_stops_before_another_attempt() {
  let calls = Arc::<AtomicUsize>::default();
  let attempts = calls.clone();
  let service = create_count_service(
    move |_, _, _| {
      attempts.fetch_add(1, Ordering::SeqCst);
      rx::throw_error(LoaderError::Request("network".into()))
    },
    CountServiceOptions {
      random: Some(Arc::new(|| 0.5)),
      ..options()
    },
  )
  .unwrap();
  let (observed, _watch) = watching(service.event(target("a")).reactions_observable);
  settle().await;
  for seconds in [1, 2] {
    advance(Duration::from_secs(seconds)).await;
    settle().await;
  }
  assert_eq!(calls.load(Ordering::SeqCst), 3);
  assert_eq!(*observed.lock(), [None]);
  service.stop();
  advance(Duration::from_secs(60)).await;
  settle().await;
  assert_eq!(calls.load(Ordering::SeqCst), 3);
}

#[tokio::test(start_paused = true)]
async fn reentrant_count_observers_reuse_one_metric_through_invalidation_and_infinite_freshness() {
  let scheduler = clock(1);
  let calls = Arc::<AtomicUsize>::default();
  let attempts = calls.clone();
  let service = create_count_service(
    move |_, _, _| {
      attempts.fetch_add(1, Ordering::SeqCst);
      values(vec![answer(5)])
    },
    CountServiceOptions {
      count_scheduler: Some(scheduler.clone()),
      ttl: Some(Arc::new(|_| None)),
      ..options()
    },
  )
  .unwrap();
  let keep = Arc::<Mutex<Option<rx::Subscription>>>::default();
  let nested = keep.clone();
  let later = service.clone();
  let _first = service
    .event(target("a"))
    .reactions_observable
    .subscribe_with_callback(
      move |value| {
        if value.is_none() && nested.lock().is_none() {
          *nested.lock() = Some(
            later
              .event(target("a"))
              .reactions_observable
              .subscribe_with_callback(|_| (), |_| ()),
          );
        }
      },
      |_| (),
    );
  settle().await;
  assert!(keep.lock().is_some());
  assert_eq!(calls.load(Ordering::SeqCst), 1);
  advance(Duration::from_secs(86400)).await;
  settle().await;
  assert_eq!(calls.load(Ordering::SeqCst), 1);
  service.invalidate(Some(&target("a"))).await.unwrap();
  settle().await;
  assert_eq!(calls.load(Ordering::SeqCst), 2);
  service.stop();
  assert_eq!(scheduler.snapshot().requests, 0);
}

#[tokio::test(start_paused = true)]
async fn count_refresh_recomputes_age_brackets_when_the_observed_event_crosses_six_hours() {
  let scheduler = create_count_scheduler(CountSchedulerOptions {
    epoch_ms: Some(21_599_000),
    ..Default::default()
  })
  .unwrap();
  let calls = Arc::<AtomicUsize>::default();
  let attempts = calls.clone();
  let service = create_count_service(
    move |_, _, _| {
      attempts.fetch_add(1, Ordering::SeqCst);
      values(vec![answer(4)])
    },
    CountServiceOptions {
      count_scheduler: Some(scheduler),
      ..options()
    },
  )
  .unwrap();
  let (_, watch) = watching(service.states(query("a")));
  settle().await;
  for (millis, count) in [(60_000, 2), (299_999, 2), (1, 3)] {
    advance(Duration::from_millis(millis)).await;
    settle().await;
    assert_eq!(calls.load(Ordering::SeqCst), count);
  }
  drop(watch);
  service.stop();
}

#[tokio::test(start_paused = true)]
async fn maximum_count_attempt_deadline_keeps_running_and_waiting_observers_alive() {
  let mut replies = Subject::<RelayCountResponse, LoaderError>::shared();
  let source = replies.clone();
  let calls = Arc::<AtomicUsize>::default();
  let attempts = calls.clone();
  let service = create_count_service(
    move |_, _, _| {
      attempts.fetch_add(1, Ordering::SeqCst);
      source.clone().into_cloneable_boxed()
    },
    CountServiceOptions {
      concurrency: Some(1),
      attempt_timeout: Duration::from_millis(i32::MAX as u64),
      ..options()
    },
  )
  .unwrap();
  let (first, _a) = watching(service.event(target("first")).reactions_observable);
  settle().await;
  let (second, _b) = watching(service.event(target("second")).reactions_observable);
  advance(Duration::from_millis(100)).await;
  settle().await;
  assert_eq!(calls.load(Ordering::SeqCst), 1);
  let _ = replies.on_next(answer(7));
  settle().await;
  assert_eq!(*first.lock(), [None, Some(7)]);
  assert_eq!(calls.load(Ordering::SeqCst), 2);
  let _ = replies.on_next(answer(9));
  settle().await;
  assert_eq!(*second.lock(), [None, Some(9)]);
  service.stop();
}

#[tokio::test(start_paused = true)]
async fn one_thousand_active_metrics_share_counts_for_value_and_refreshing_observers() {
  let calls = Arc::<AtomicUsize>::default();
  let attempts = calls.clone();
  let maximum = Arc::<AtomicUsize>::default();
  let diagnostics = maximum.clone();
  let service = create_count_service(
    move |_, _, _| {
      attempts.fetch_add(1, Ordering::SeqCst);
      rx::try_cold(|| {
        stream::once(async {
          tokio::time::sleep(Duration::from_millis(1)).await;
          Ok(answer(7))
        })
      })
    },
    CountServiceOptions {
      concurrency: Some(2),
      ttl: Some(Arc::new(|_| None)),
      diagnostic: Some(Arc::new(move |d| {
        diagnostics.fetch_max(d.requests, Ordering::SeqCst);
      })),
      ..options()
    },
  )
  .unwrap();
  let mut subscriptions = Vec::new();
  let (tx, mut rx) = tokio::sync::mpsc::channel(1000);
  for n in 0..1000 {
    let handle = service.event(target(&n.to_string()));
    let tx = tx.clone();
    subscriptions.push(handle.reactions_observable.subscribe_with_callback(
      move |value| {
        if let Some(value) = value {
          tx.try_send(value).unwrap();
        }
      },
      |_| (),
    ));
    subscriptions.push(
      handle
        .reactions
        .property(|s| s.refreshing)
        .observable
        .subscribe_with_callback(|_| (), |_| ()),
    );
  }
  drop(tx);
  tokio::time::timeout(Duration::from_secs(2), async {
    for _ in 0..1000 {
      assert_eq!(rx.recv().await, Some(7));
    }
  })
  .await
  .unwrap();
  assert_eq!(calls.load(Ordering::SeqCst), 1000);
  assert_eq!(maximum.load(Ordering::SeqCst), 1000);
  drop(subscriptions);
  service.stop();
}

#[derive(Default)]
struct ControlledCache {
  storage: FakeCache,
  stall_read: AtomicBool,
  stall_write: AtomicBool,
  ready: CancellationToken,
  started: CancellationToken,
}

#[async_trait::async_trait]
impl CountCache for ControlledCache {
  async fn get(&self, key: &str) -> Result<Option<Value>, LoaderError> {
    if self.stall_read.load(Ordering::SeqCst) && key.contains("e:slow") {
      self.started.cancel();
      self.ready.cancelled().await;
    }
    self.storage.get(key).await
  }
  async fn set(&self, key: &str, value: Value, ttl: Duration) -> Result<(), LoaderError> {
    if self.stall_write.load(Ordering::SeqCst) && value.is_object() {
      self.started.cancel();
      self.ready.cancelled().await;
    }
    self.storage.set(key, value, ttl).await
  }
}

fn configured_cache(
  cache: Arc<dyn CountCache>,
  scheduler: &CountScheduler,
  ttl: u64,
  retain: u64,
  calls: &Arc<AtomicUsize>,
  url: &str,
) -> CountService {
  let calls = calls.clone();
  create_count_service(
    move |_, _, _| values(vec![answer(calls.fetch_add(1, Ordering::SeqCst) as u64)]),
    CountServiceOptions {
      relays: vec![url.into()].into(),
      cache: Some(cache),
      count_scheduler: Some(scheduler.clone()),
      ttl: Some(Arc::new(move |_| Some(Duration::from_secs(ttl)))),
      cache_retention: Some(Duration::from_secs(retain)),
      ..Default::default()
    },
  )
  .unwrap()
}

#[tokio::test(start_paused = true)]
async fn stored_count_policy_retention_and_original_ttl_bound_hydration_across_services() {
  for mode in ["policy", "retention", "ttl"] {
    let cache = Arc::<FakeCache>::default();
    let scheduler = clock(1);
    let calls = Arc::<AtomicUsize>::default();
    let first = configured_cache(
      cache.clone(),
      &scheduler,
      5,
      if mode == "retention" { 1 } else { 20 },
      &calls,
      A,
    );
    let (_, a) = watching(first.states(query("a")));
    settle().await;
    assert_eq!(cache.writes.lock().len(), 1);
    first.stop();
    drop(a);
    advance(Duration::from_secs(3)).await;
    let second = configured_cache(
      cache.clone(),
      &scheduler,
      60,
      20,
      &calls,
      if mode == "policy" { B } else { A },
    );
    let (states, _b) = watching(second.states(query("a")));
    settle().await;
    if mode == "ttl" {
      assert_eq!(calls.load(Ordering::SeqCst), 1);
      assert_eq!(states.lock()[0].value, Some(0));
      advance(Duration::from_secs(2)).await;
      settle().await;
    }
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(states.lock().last().unwrap().value, Some(1));
    second.stop();
  }
}

#[tokio::test(start_paused = true)]
async fn delayed_count_writes_cannot_resurrect_invalidated_values_or_delete_other_feature_keys() {
  let scheduler = clock(2);
  let cache = Arc::<ControlledCache>::default();
  cache.stall_write.store(true, Ordering::SeqCst);
  cache
    .storage
    .data
    .lock()
    .insert("other-feature".into(), json!(42));
  let calls = Arc::<AtomicUsize>::default();
  let first = configured_cache(cache.clone(), &scheduler, 5, 20, &calls, A);
  let (_, watch) = watching(first.states(query("a")));
  cache.started.cancelled().await;
  drop(watch);
  let release = cache.ready.clone();
  tokio::spawn(async move {
    tokio::task::yield_now().await;
    release.cancel();
  });
  first.invalidate(Some(&target("a"))).await.unwrap();
  first.stop();
  let second = configured_cache(cache.clone(), &scheduler, 5, 20, &calls, A);
  let (states, _b) = watching(second.states(query("a")));
  settle().await;
  assert_eq!(calls.load(Ordering::SeqCst), 2);
  assert_eq!(states.lock().last().unwrap().value, Some(1));
  second.invalidate(None).await.unwrap();
  assert_eq!(cache.storage.data.lock()["other-feature"], json!(42));
  second.stop();
}

#[tokio::test(start_paused = true)]
async fn stalled_count_reads_are_independent_and_abandoned_or_failed_resolutions_never_write() {
  let cache = Arc::<ControlledCache>::default();
  cache.stall_read.store(true, Ordering::SeqCst);
  let scheduler = clock(2);
  let calls = Arc::<AtomicUsize>::default();
  let service = configured_cache(cache.clone(), &scheduler, 5, 20, &calls, A);
  let (_, slow) = watching(service.states(query("slow")));
  cache.started.cancelled().await;
  let (fast, _watch) = watching(service.states(query("fast")));
  settle().await;
  assert_eq!(fast.lock().last().unwrap().value, Some(0));
  assert_eq!(calls.load(Ordering::SeqCst), 1);
  drop(slow);
  cache.ready.cancel();
  settle().await;
  assert_eq!(calls.load(Ordering::SeqCst), 1);
  assert_eq!(cache.storage.writes.lock().len(), 1);
  service.stop();
  let service = create_count_service(
    |_, _, _| rx::throw_error(LoaderError::Request("network".into())),
    CountServiceOptions {
      cache: Some(cache.clone()),
      ..options()
    },
  )
  .unwrap();
  let (_, watch) = watching(service.states(query("failed")));
  settle().await;
  assert_eq!(cache.storage.writes.lock().len(), 1);
  drop(watch);
  service.stop();
}

#[tokio::test(start_paused = true)]
async fn cache_queue_time_counts_toward_the_read_deadline_when_a_write_never_finishes() {
  let cache = Arc::<ControlledCache>::default();
  cache.stall_write.store(true, Ordering::SeqCst);
  let scheduler = clock(2);
  let calls = Arc::<AtomicUsize>::default();
  let service = configured_cache(cache.clone(), &scheduler, 5, 20, &calls, A);
  let (_, first) = watching(service.states(query("a")));
  let (_, second) = watching(service.states(query("b")));
  cache.started.cancelled().await;
  settle().await;
  assert_eq!(calls.load(Ordering::SeqCst), 2);
  let (observed, third) = watching(service.states(query("c")));
  settle().await;
  assert_eq!(calls.load(Ordering::SeqCst), 2);
  advance(Duration::from_millis(1001)).await;
  settle().await;
  assert_eq!(calls.load(Ordering::SeqCst), 3);
  assert_eq!(observed.lock().last().unwrap().value, Some(2));
  drop((first, second, third));
  service.stop();
}
