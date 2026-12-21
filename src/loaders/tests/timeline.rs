use super::*;
use crate::{
  helpers::{OutboxMap, ProfilePointer, unix_now},
  relay::RelayLiveness,
  store::EventStore,
};
use std::collections::{HashMap, HashSet};

fn window(since: u64, until: u64) -> TimelineWindow {
  TimelineWindow::new(since, until)
}
fn visible() -> TimelineLoaderOptions {
  TimelineLoaderOptions {
    prefetch: Some(0),
    ..Default::default()
  }
}

fn filters(author: &str) -> Filter {
  Filter {
    authors: Some(vec![author.into()]),
    ..Default::default()
  }
}

fn routes(url: &str, users: &[&str]) -> OutboxMap {
  [(
    url.into(),
    users
      .iter()
      .map(|author| ProfilePointer {
        pubkey: (*author).to_owned(),
        relays: vec![],
      })
      .collect(),
  )]
  .into_iter()
  .collect()
}

fn note(author: &str, t: u64) -> Event {
  let mut e = event(&format!("{author}-{t}"), t);
  e.pubkey = author.into();
  e
}

type Calls = Arc<Mutex<Vec<(String, Vec<Filter>)>>>;

fn relay(data: HashMap<&'static str, Vec<Event>>, cap: usize, calls: Calls) -> NostrRequest {
  Arc::new(move |relays: Vec<String>, queries: Vec<Filter>| {
    assert_eq!(relays.len(), 1);
    let name = &relays[0];
    calls.lock().push((name.clone(), queries.clone()));
    let mut replies = vec![];
    for query in queries {
      let mut matches: Vec<_> = data
        .get(name.as_str())
        .into_iter()
        .flatten()
        .filter(|e| query.matches(e))
        .cloned()
        .collect();
      matches.sort_by_key(|e| std::cmp::Reverse(e.created_at));
      replies.extend(matches.into_iter().take(cap.min(query.limit.unwrap())));
    }
    values(replies)
  })
}

async fn latest(loader: &TimelineLoader) -> Vec<TimelineStatus> {
  rx::latest(loader.status()).next().await.unwrap()
}

#[test]
fn timeline_coverage_requires_both_edges_and_all_active_sources() {
  let requested = window(0, 200);
  let covered = TimelineStatus {
    source: "relay".into(),
    filter: Filter::default(),
    window: requested,
    buffer: requested,
    state: TimelineState::Covered,
    reason: None,
    error: None,
  };
  let mut second = covered.clone();
  assert!(!is_timeline_window_covered(requested, &[]));
  for state in [
    TimelineState::Loading,
    TimelineState::Incomplete,
    TimelineState::Removed,
  ] {
    second.state = state;
    assert!(!is_timeline_window_covered(requested, &[second.clone()]));
  }
  assert!(is_timeline_window_covered(
    requested,
    &[second, covered.clone()]
  ));
  for target in [window(0, 199), window(1, 200)] {
    let second = TimelineStatus {
      window: target,
      ..covered.clone()
    };
    assert!(!is_timeline_window_covered(
      requested,
      &[covered.clone(), second]
    ));
  }
  assert!(is_timeline_window_covered(
    window(50, 100),
    &[TimelineStatus {
      state: TimelineState::Prefetching,
      ..covered
    }]
  ));
}

#[tokio::test]
async fn timeline_drains_finite_short_pages_independently_and_reports_blocked_seconds() {
  let calls = Calls::default();
  let dense: Vec<_> = (100..130).map(|t| note("x", t)).collect();
  let sparse = vec![dense[0].clone(), dense[29].clone()];
  let crowded = (0..10).map(|n| note(&n.to_string(), 115)).collect();
  let pool = relay(
    HashMap::from([("a", dense), ("b", sparse), ("c", crowded)]),
    3,
    calls.clone(),
  );
  let store = EventStore::unverified();
  let loader = create_timeline_loader(
    pool,
    vec!["a".into(), "b".into(), "c".into()],
    Filter::default(),
    TimelineLoaderOptions {
      event_store: Some(store.clone()),
      ..visible()
    },
  )
  .unwrap();
  assert!(latest(&loader).await.is_empty());
  let result = collect(loader.load(window(100, 129))).await;
  assert_eq!(result.len(), 33);
  for t in 100..130 {
    assert!(store.has_event(&note("x", t).id));
  }
  let statuses = latest(&loader).await;
  assert_eq!(statuses.len(), 3);
  assert!(!is_timeline_window_covered(window(100, 129), &statuses));
  for status in statuses {
    if status.source == "c" {
      assert_eq!(status.state, TimelineState::Incomplete);
      assert_eq!(status.reason, Some(TimelineReason::Boundary));
      assert_eq!(status.error, Some(LoaderError::Boundary));
    } else {
      assert_eq!(status.state, TimelineState::Covered);
    }
  }
  let calls = calls.lock();
  let count = |url: &str| calls.iter().filter(|(r, _)| r == url).count();
  assert!(count("a") > count("b") && count("c") < 5);
  assert!(
    calls
      .iter()
      .all(|(_, f)| f[0].limit == Some(100) && f[0].since.is_none() && f[0].until.unwrap() <= 129)
  );
}

#[tokio::test]
async fn timeline_batches_matching_ranges_and_keeps_each_filters_progress() {
  let calls = Calls::default();
  let mut notes: Vec<_> = (100..120).map(|t| note("alice", t)).collect();
  notes.push(note("bob", 110));
  let filters = vec![filters("alice"), filters("bob")];
  let pool = relay(HashMap::from([("r", notes)]), 4, calls.clone());
  let loader = create_timeline_loader(pool, vec!["r".into()], filters, visible()).unwrap();
  let events = collect(loader.load(window(100, 120))).await;
  assert_eq!(events.len(), 21);
  assert_eq!(calls.lock()[0].1.len(), 2);
  assert_eq!(latest(&loader).await.len(), 2);
  assert_eq!(events.iter().filter(|e| e.pubkey == "bob").count(), 1);
}

#[tokio::test(start_paused = true)]
async fn timeline_anchors_forward_prefetch_until_half_the_buffer_is_consumed() {
  let calls = Calls::default();
  let mut windows = Subject::<TimelineWindow, LoaderError>::shared();
  let loader = create_timeline_loader(
    relay(HashMap::new(), 100, calls.clone()),
    vec!["r".into()],
    Filter::default(),
    Default::default(),
  )
  .unwrap();
  let mut stream = open(loader.load(windows.clone().into_cloneable_boxed()));
  settle().await;
  for range in [window(1000, 1100), window(1005, 1105), window(995, 1095)] {
    let _ = windows.on_next(range);
    settle().await;
  }
  assert_eq!(calls.lock().len(), 2);
  assert_eq!(
    calls.lock()[1].1[0],
    Filter {
      since: Some(1101),
      until: Some(1200),
      limit: Some(100),
      ..Default::default()
    }
  );
  let _ = windows.on_next(window(1060, 1160));
  windows.on_termination(Termination::Completed);
  assert!(stream.next().await.is_none());
  assert_eq!(calls.lock()[2].1[0].since, Some(1201));
  assert_eq!(latest(&loader).await[0].buffer.until, 1300);
}

#[tokio::test]
async fn timeline_prefetches_a_number_of_events_and_clips_future_windows() {
  let notes: Vec<_> = (0..50).map(|i| note("alice", 1000 + i * 100)).collect();
  let calls = Calls::default();
  let source = relay(HashMap::from([("r", notes)]), 5, calls.clone());
  let loader = create_timeline_loader(
    source,
    vec!["r".into()],
    Filter::default(),
    TimelineLoaderOptions {
      prefetch: Some(10),
      ..Default::default()
    },
  )
  .unwrap();
  let loaded = collect(loader.load(window(4000, 4100))).await;
  assert!(
    (3000..4000)
      .step_by(100)
      .all(|t| loaded.contains(&note("alice", t)))
  );
  assert!(loaded.iter().map(|e| e.created_at).min().unwrap() > 2000);
  let status = latest(&loader).await.pop().unwrap();
  assert_eq!(status.window, window(4000, 4100));
  assert_eq!(status.buffer.since, 3000);
  assert!(status.buffer.until > 4100);
  let count = calls.lock().len();
  let now = unix_now();
  assert!(
    collect(loader.load(window(now + 120, now + 600)))
      .await
      .is_empty()
  );
  assert_eq!(calls.lock().len(), count);
  let _ = collect(loader.load(window(now, now + 3600))).await;
  assert!(latest(&loader).await[0].window.until <= unix_now());
}

#[derive(Default)]
struct Tracker {
  failures: AtomicUsize,
  successes: AtomicUsize,
}
impl TimelineLivenessTracker for Tracker {
  fn record_success(&self, _: &str) {
    self.successes.fetch_add(1, Ordering::SeqCst);
  }
  fn record_failure(&self, _: &str) {
    self.failures.fetch_add(1, Ordering::SeqCst);
  }
}

#[tokio::test(start_paused = true)]
async fn timeline_backoff_doubles_for_failed_ranges_and_never_retries_finite_windows() {
  let count = Arc::new(AtomicUsize::new(0));
  let observed = count.clone();
  let tracker = Arc::new(Tracker::default());
  let mut windows = Subject::<TimelineWindow, LoaderError>::shared();
  let loader = create_timeline_loader(
    move |_, _| {
      if observed.fetch_add(1, Ordering::SeqCst) < 2 {
        fail(LoaderError::Request("offline".into()))
      } else {
        values(vec![])
      }
    },
    vec!["a".into()],
    Filter::default(),
    TimelineLoaderOptions {
      retry_delay: Duration::from_secs(2),
      liveness: Some(tracker.clone()),
      ..visible()
    },
  )
  .unwrap();
  let mut stream = open(loader.load(windows.clone().into_cloneable_boxed()));
  settle().await;
  let _ = windows.on_next(window(0, 100));
  settle().await;
  let initial = latest(&loader).await;
  assert_eq!(initial[0].state, TimelineState::Incomplete);
  assert_eq!(initial[0].reason, Some(TimelineReason::Request));
  assert_eq!(tracker.failures.load(Ordering::SeqCst), 1);
  advance(Duration::from_secs(2)).await;
  settle().await;
  advance(Duration::from_secs(3)).await;
  settle().await;
  assert_eq!(count.load(Ordering::SeqCst), 2);
  advance(Duration::from_secs(1)).await;
  settle().await;
  assert_eq!(count.load(Ordering::SeqCst), 3);
  assert_eq!(tracker.successes.load(Ordering::SeqCst), 1);
  assert!(is_timeline_window_covered(
    window(0, 100),
    &latest(&loader).await
  ));
  windows.on_termination(Termination::Completed);
  assert!(stream.next().await.is_none());
  count.store(0, Ordering::SeqCst);
  assert!(collect(loader.load(window(0, 100))).await.is_empty());
  assert_eq!(count.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn timeline_reuses_the_original_silence_deadline_after_cancelling_stale_windows() {
  let mut windows = Subject::<TimelineWindow, LoaderError>::shared();
  let reports = Arc::new(Mutex::new(Vec::new()));
  let observed = reports.clone();
  let tracker = Arc::new(RelayLiveness::default());
  let loader = create_timeline_loader(
    |relays: Vec<String>, _| {
      if relays[0] == "slow" {
        never()
      } else {
        values(vec![])
      }
    },
    vec!["slow".into(), "fast".into()],
    Filter::default(),
    TimelineLoaderOptions {
      on_status: Some(Arc::new(move |s| observed.lock().push(s))),
      liveness: Some(tracker.clone()),
      response_timeout: Duration::from_secs(5),
      ..visible()
    },
  )
  .unwrap();
  let mut stream = open(loader.load(windows.clone().into_cloneable_boxed()));
  settle().await;
  let _ = windows.on_next(window(0, 100));
  settle().await;
  assert!(
    reports
      .lock()
      .iter()
      .any(|s| s.source == "fast" && s.state == TimelineState::Covered)
  );
  advance(Duration::from_secs(3)).await;
  let _ = windows.on_next(window(120, 180));
  settle().await;
  advance(Duration::from_secs(2)).await;
  settle().await;
  let failed = latest(&loader)
    .await
    .into_iter()
    .find(|s| s.source == "slow")
    .unwrap();
  assert_eq!(failed.error, Some(LoaderError::Timeout));
  assert_eq!(tracker.get_state("slow").unwrap().failure_count, 1);
  TimelineLivenessTracker::record_failure(tracker.as_ref(), "fail");
  TimelineLivenessTracker::record_request_failure(
    tracker.as_ref(),
    "connection",
    &LoaderError::Request("test".into()),
    0,
  );
  TimelineLivenessTracker::record_request_failure(
    tracker.as_ref(),
    "auth",
    &LoaderError::Authentication("required".into()),
    0,
  );
  assert!(tracker.get_state("auth").is_none());
  windows.on_termination(Termination::Completed);
  assert!(stream.next().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn timeline_coalesces_shared_windows_and_preserves_unaffected_outbox_authors() {
  let mut boxes = Subject::<OutboxMap, LoaderError>::shared();
  let mut windows = Subject::<TimelineWindow, LoaderError>::shared();
  let calls = Calls::default();
  let pool = relay(
    HashMap::from([("r", vec![note("a", 150), note("b", 160)])]),
    100,
    calls.clone(),
  );
  let removed = Arc::new(Mutex::new(Vec::new()));
  let reports = removed.clone();
  let loader = create_outbox_timeline_loader(
    pool,
    boxes.clone().into_cloneable_boxed(),
    Filter::default(),
    TimelineLoaderOptions {
      on_status: Some(Arc::new(move |s| {
        if s.state == TimelineState::Removed {
          reports.lock().push(s)
        }
      })),
      ..visible()
    },
  )
  .unwrap();
  let source = loader.load(windows.clone().into_cloneable_boxed());
  let mut first = open(source.clone());
  let mut second = open(source);
  settle().await;
  let _ = windows.on_next(window(100, 200));
  let _ = boxes.on_next(routes("r", &["a"]));
  assert_eq!(first.next().await, Some(Ok(note("a", 150))));
  assert_eq!(second.next().await, Some(Ok(note("a", 150))));
  settle().await;
  let before = calls.lock().len();
  let _ = boxes.on_next(routes("r", &["a", "b"]));
  assert_eq!(first.next().await, Some(Ok(note("b", 160))));
  settle().await;
  assert!(
    calls.lock()[before..]
      .iter()
      .all(|(_, filters)| filters[0].authors == Some(vec!["b".into()]))
  );
  let statuses = latest(&loader).await;
  assert_eq!(statuses.len(), 1);
  assert_eq!(
    statuses[0].filter.authors,
    Some(vec!["a".into(), "b".into()])
  );
  let _ = boxes.on_next(OutboxMap::new());
  settle().await;
  assert!(latest(&loader).await.is_empty());
  assert!(!removed.lock().is_empty());
  let _ = boxes.on_next(routes("r", &["b"]));
  settle().await;
  windows.on_termination(Termination::Completed);
  assert!(first.next().await.is_none());
  assert!(calls.lock().len() > before + 2);
}

#[tokio::test(start_paused = true)]
async fn changing_authors_discards_in_flight_events_for_removed_users_without_restarting() {
  let mut boxes = Subject::<OutboxMap, LoaderError>::shared();
  let mut pending = Subject::<Event, LoaderError>::shared();
  let relay = pending.clone();
  let count = Arc::new(AtomicUsize::new(0));
  let calls = count.clone();
  let loader = create_outbox_timeline_loader(
    move |_, filters: Vec<Filter>| {
      if calls.fetch_add(1, Ordering::SeqCst) == 0 {
        relay.clone().into_cloneable_boxed()
      } else {
        assert_eq!(filters[0].authors, Some(vec!["a".into()]));
        values(vec![])
      }
    },
    boxes.clone().into_cloneable_boxed(),
    Filter::default(),
    visible(),
  )
  .unwrap();
  let mut windows = Subject::<TimelineWindow, LoaderError>::shared();
  let stream = open(loader.load(windows.clone().into_cloneable_boxed()));
  settle().await;
  let _ = windows.on_next(window(100, 200));
  let _ = boxes.on_next(routes("r", &["a", "b"]));
  settle().await;
  let _ = boxes.on_next(routes("r", &["a"]));
  settle().await;
  assert_eq!(count.load(Ordering::SeqCst), 1);
  let _ = pending.on_next(note("b", 160));
  let _ = pending.on_next(note("a", 150));
  pending.on_termination(Termination::Completed);
  windows.on_termination(Termination::Completed);
  assert_eq!(
    stream.try_collect::<Vec<_>>().await.unwrap(),
    vec![note("a", 150)]
  );
  assert_eq!(latest(&loader).await[0].state, TimelineState::Covered);
}

#[tokio::test(start_paused = true)]
async fn filter_maps_wait_for_routes_and_drain_cache_and_new_relays_independently() {
  let mut map = Subject::<TimelineFilterMap, LoaderError>::shared();
  let calls = Calls::default();
  let relay = relay(
    HashMap::from([("r", vec![note("a", 30)])]),
    100,
    calls.clone(),
  );
  let cache: CacheRequest = Arc::new(|queries| {
    assert_eq!(queries[0].authors, Some(vec!["b".into()]));
    values(vec![
      CacheEmission::Release,
      CacheEmission::Event(note("b", 20)),
    ])
  });
  assert!(
    create_filter_map_timeline_loader(
      relay.clone(),
      TimelineFilterMap::new(),
      TimelineLoaderOptions {
        cache: Some(cache.clone()),
        ..visible()
      }
    )
    .is_err()
  );
  let loader = create_filter_map_timeline_loader(
    relay,
    map.clone().into_cloneable_boxed(),
    TimelineLoaderOptions {
      cache: Some(cache),
      cache_filters: Some(filters("b").into()),
      ..visible()
    },
  )
  .unwrap();
  let mut stream = open(loader.load(window(0, 100)));
  assert_eq!(stream.next().await, Some(Ok(note("b", 20))));
  settle().await;
  assert!(calls.lock().is_empty());
  let _ = map.on_next([("r".into(), vec![filters("a")])].into_iter().collect());
  assert_eq!(stream.next().await, Some(Ok(note("a", 30))));
  assert!(stream.next().await.is_none());
  assert_eq!(latest(&loader).await.len(), 2);
  assert!(calls.lock().iter().all(|(relay, _)| relay == "r"));
}

#[tokio::test]
async fn timeline_block_operators_load_cache_relays_and_custom_outbox_chunks() {
  let calls = Calls::default();
  let pool = relay(HashMap::new(), 5, calls.clone());
  let user = filters("a");
  let boxes = routes("r", &["a", "b"]);
  let map = crate::helpers::FilterMap::from([("r".into(), user.clone())]);
  let chunks =
    |users: &[ProfilePointer]| users.iter().map(|p| filters(&p.pubkey)).collect::<Vec<_>>();
  let cache_calls = Arc::new(Mutex::new(Vec::new()));
  let cache_seen = cache_calls.clone();
  let cache: CacheRequest = Arc::new(move |filters| {
    cache_seen.lock().push(filters);
    values(vec![CacheEmission::Release])
  });
  let operators = [
    load_blocks_from_cache(cache.clone(), user.clone(), visible()).unwrap(),
    load_blocks_from_relay(pool.clone(), "r", user.clone(), visible()).unwrap(),
    load_blocks_from_relays(
      pool.clone(),
      vec!["r".into(), "s".into()],
      vec![user.clone()],
      visible(),
    )
    .unwrap(),
    load_blocks_from_filter_map(pool.clone(), map.clone(), visible()).unwrap(),
    load_blocks_from_filter_map(pool.clone(), values(vec![map]), visible()).unwrap(),
    load_blocks_from_outbox_map(pool.clone(), boxes.clone(), chunks, visible()).unwrap(),
    load_blocks_from_outbox_map_cache(cache.clone(), boxes.clone(), Filter::default(), visible())
      .unwrap(),
    load_blocks_from_outbox_map_cache(cache, boxes, chunks, visible()).unwrap(),
  ];
  for operator in operators {
    assert!(collect(operator(window(0, 100).into())).await.is_empty());
  }
  assert_eq!(calls.lock().len(), 6);
  assert_eq!(calls.lock()[5].1.len(), 2);
  assert_eq!(
    cache_calls.lock()[1][0].authors,
    Some(vec!["a".into(), "b".into()])
  );
  assert_eq!(cache_calls.lock()[2].len(), 2);
}

#[tokio::test]
async fn timeline_rejects_bad_options_and_propagates_window_errors_and_empty_routes() {
  for settings in [
    TimelineLoaderOptions {
      limit: 0,
      ..visible()
    },
    TimelineLoaderOptions {
      prefetch: Some(usize::MAX),
      ..visible()
    },
    TimelineLoaderOptions {
      response_timeout: Duration::ZERO,
      ..visible()
    },
  ] {
    assert!(
      create_timeline_loader(
        |_, _| never(),
        vec!["x".into()],
        Filter::default(),
        settings
      )
      .is_err()
    );
  }
  let loader = create_timeline_loader(
    |_, _| never(),
    vec![],
    values(vec![Filter::default()]),
    visible(),
  )
  .unwrap();
  for invalid in [window(1, 0), window(0, u64::MAX)] {
    assert!(matches!(
      read(loader.load(invalid)).next().await,
      Some(Err(LoaderError::Invalid(_)))
    ));
  }
  assert_eq!(
    read(loader.load(fail(LoaderError::Timeout))).next().await,
    Some(Err(LoaderError::Timeout))
  );
  assert!(collect(loader.load(values(vec![]))).await.is_empty());
  assert!(collect(loader.load(window(0, 100))).await.is_empty());
  assert!(!is_timeline_window_covered(
    window(0, 100),
    &latest(&loader).await
  ));
}

#[tokio::test(start_paused = true)]
async fn timeline_uses_one_cold_window_for_live_filters_cache_and_late_relays() {
  let calls = Calls::default();
  let requests = calls.clone();
  let mut lists = Subject::<Vec<String>, LoaderError>::shared();
  let mut inputs = Subject::<Vec<Filter>, LoaderError>::shared();
  let cache: CacheRequest = Arc::new(move |filters| {
    requests.lock().push(("cache".to_owned(), filters));
    values(vec![])
  });
  let opts = TimelineLoaderOptions {
    cache: Some(cache),
    ..visible()
  };
  let loader = create_timeline_loader(
    relay(HashMap::new(), 5, calls.clone()),
    lists.clone().into_cloneable_boxed(),
    inputs.clone().into_cloneable_boxed(),
    opts,
  )
  .unwrap();
  let subscriptions = Arc::new(AtomicUsize::new(0));
  let observed = subscriptions.clone();
  let windows = rx::cold(move || {
    observed.fetch_add(1, Ordering::SeqCst);
    stream::iter([window(0, 100)]).chain(stream::pending())
  });
  let _stream = open(loader.load(windows));
  settle().await;
  let _ = inputs.on_next(vec![filters("a")]);
  settle().await;
  assert_eq!(calls.lock().len(), 1);
  let _ = lists.on_next(vec!["a".into(), "b".into()]);
  settle().await;
  let _ = lists.on_next(vec!["b".into(), "c".into()]);
  settle().await;
  assert_eq!(calls.lock().len(), 4);
  let _ = inputs.on_next(vec![Filter::default()]);
  settle().await;
  assert_eq!(subscriptions.load(Ordering::SeqCst), 1);
  let names: HashSet<_> = latest(&loader)
    .await
    .into_iter()
    .map(|s| s.source)
    .collect();
  assert_eq!(
    names,
    HashSet::from(["cache".into(), "b".into(), "c".into()])
  );
  assert_eq!(calls.lock().len(), 7);
}

#[tokio::test]
async fn block_operators_and_mixed_filter_maps_preserve_out_of_order_pages() {
  use crate::helpers::{FilterMap as GenericMap, FilterSet};
  let first = note("a", 100);
  let second = note("a", 150);
  let last = note("b", 200);
  let data = [first.clone(), second.clone(), last.clone()];
  let pool = move |_urls, queries: Vec<Filter>| {
    values(
      data
        .iter()
        .filter(|e| queries.iter().any(|q| q.matches(e)))
        .cloned()
        .collect(),
    )
  };
  let map = GenericMap::<FilterSet>::from([
    ("r".to_owned(), filters("a").into()),
    ("s".to_owned(), vec![filters("b")].into()),
  ]);
  let loaders = [
    create_filter_map_timeline_loader(pool.clone(), map.clone(), visible()).unwrap(),
    create_filter_map_timeline_loader(pool.clone(), values(vec![map]), visible()).unwrap(),
  ];
  for loader in loaders {
    let events = collect(loader.load(window(100, 200))).await;
    assert_eq!(events.len(), 3);
    assert!(events.contains(&first) && events.contains(&second) && events.contains(&last));
  }
  let raw = load_blocks_from_relay(pool, "r", filters("a"), visible()).unwrap();
  let events = collect(raw(window(100, 200).into())).await;
  assert_eq!(events[..2], [first, second]);
}

#[tokio::test(start_paused = true)]
async fn outboxes_cancel_replaced_authors_and_release_empty_cache_routes() {
  let mut boxes = Subject::<OutboxMap, LoaderError>::shared();
  let mut windows = Subject::<TimelineWindow, LoaderError>::shared();
  let calls = Calls::default();
  let observed = calls.clone();
  let loader = create_outbox_timeline_loader(
    move |relays: Vec<String>, queries: Vec<Filter>| {
      observed.lock().push((relays[0].clone(), queries));
      never()
    },
    boxes.clone().into_cloneable_boxed(),
    Filter::default(),
    TimelineLoaderOptions {
      cache: Some(cache_request(|_| Vec::<Event>::new())),
      ..visible()
    },
  )
  .unwrap();
  let mut stream = open(loader.load(windows.clone().into_cloneable_boxed()));
  settle().await;
  for authors in [&["a"][..], &["a", "b"][..]] {
    let _ = boxes.on_next(routes("relay", authors));
    settle().await;
  }
  let _ = windows.on_next(window(100, 200));
  settle().await;
  assert_eq!(calls.lock()[0].1[0].authors.as_ref().unwrap(), &["a", "b"]);
  let _ = boxes.on_next(routes("relay", &["a", "b"]));
  settle().await;
  assert_eq!(calls.lock().len(), 1);
  let _ = boxes.on_next(routes("relay", &["c"]));
  settle().await;
  assert_eq!(calls.lock()[1].1[0].authors.as_ref().unwrap(), &["c"]);
  assert_eq!(latest(&loader).await.len(), 2);
  let _ = boxes.on_next(OutboxMap::new());
  settle().await;
  assert!(latest(&loader).await.is_empty());
  windows.on_termination(Termination::Completed);
  assert_eq!(stream.next().await, None);
}

#[tokio::test(start_paused = true)]
async fn timeline_preempts_speculation_but_keeps_visible_work_and_stable_author_chunks() {
  let mut windows = Subject::<TimelineWindow, LoaderError>::shared();
  let calls = Calls::default();
  let observed = calls.clone();
  let loader = create_timeline_loader(
    move |urls: Vec<String>, queries: Vec<Filter>| {
      let mut log = observed.lock();
      log.push((urls[0].clone(), queries));
      match log.len() {
        1 => values(vec![note("a", 950)]),
        2 => never(),
        _ => values(vec![]),
      }
    },
    vec!["relay".into()],
    Filter::default(),
    TimelineLoaderOptions::default(),
  )
  .unwrap();
  let mut stream = open(loader.load(windows.clone().into_cloneable_boxed()));
  settle().await;
  let _ = windows.on_next(window(1000, 1100));
  assert_eq!(stream.next().await, Some(Ok(note("a", 950))));
  settle().await;
  assert_eq!(calls.lock().len(), 2);
  let _ = windows.on_next(window(1001, 1099));
  settle().await;
  assert_eq!(calls.lock().len(), 2);
  let _ = windows.on_next(window(1040, 1140));
  settle().await;
  let third = calls.lock()[2].1[0].clone();
  assert_eq!((third.since, third.until), (Some(1101), Some(1140)));
  windows.on_termination(Termination::Completed);
  assert_eq!(stream.next().await, None);
}

#[tokio::test(start_paused = true)]
async fn filter_changes_keep_only_relevant_pages_and_report_failures_by_group() {
  let mut maps = Subject::<TimelineFilterMap, LoaderError>::shared();
  let mut windows = Subject::<TimelineWindow, LoaderError>::shared();
  let mut pending = Subject::<Event, LoaderError>::shared();
  let reply = pending.clone();
  let seen = Calls::default();
  let calls = seen.clone();
  let loader = create_filter_map_timeline_loader(
    move |urls: Vec<String>, queries: Vec<Filter>| {
      let mut log = calls.lock();
      log.push((urls[0].clone(), queries));
      if log.len() == 1 {
        reply.clone().into_cloneable_boxed()
      } else {
        values(vec![])
      }
    },
    maps.clone().into_cloneable_boxed(),
    visible(),
  )
  .unwrap();
  let mut stream = open(loader.load(windows.clone().into_cloneable_boxed()));
  settle().await;
  let _ = windows.on_next(window(10, 40));
  let _ = maps.on_next(TimelineFilterMap::from([(
    "r".into(),
    vec![Filter::default(), filters("a"), filters("b")],
  )]));
  settle().await;
  let changed = Filter {
    authors: Some(vec!["b".into(), "c".into()]),
    ..Default::default()
  };
  let _ = maps.on_next(TimelineFilterMap::from([("r".into(), vec![changed])]));
  settle().await;
  assert_eq!(seen.lock().len(), 1);
  let _ = pending.on_next(note("a", 15));
  let _ = pending.on_next(note("b", 20));
  pending.on_termination(Termination::Completed);
  assert_eq!(stream.next().await, Some(Ok(note("b", 20))));
  settle().await;
  let _ = maps.on_next(TimelineFilterMap::from([("r".into(), vec![])]));
  settle().await;
  assert!(latest(&loader).await.is_empty());
  windows.on_termination(Termination::Completed);
  assert_eq!(stream.next().await, None);
}

#[tokio::test]
async fn timeless_filters_strip_old_bounds_and_share_a_request_for_matching_windows() {
  use serde_json::json;
  let one: TimelessFilter =
    serde_json::from_value(json!({"kinds":[1],"#p":["user"],"since":20,"until":30})).unwrap();
  assert_eq!(
    serde_json::to_value(&one).unwrap(),
    json!({"kinds":[1],"#p":["user"]})
  );
  let calls = Arc::new(Mutex::new(Vec::new()));
  let log = calls.clone();
  let pool = move |_, filters: Vec<Filter>| {
    log.lock().push(filters);
    values(vec![])
  };
  let two = TimelessFilter {
    kinds: Some(vec![2]),
    ..Default::default()
  };
  for input in [
    Input::<Vec<Filter>>::from(one.clone()),
    values(vec![one.clone()]).into(),
    vec![one.clone(), two].into(),
  ] {
    let loader =
      create_timeline_loader(pool.clone(), vec!["relay".to_owned()], input, visible()).unwrap();
    assert!(collect(loader.load(window(100, 200))).await.is_empty());
  }
  let TimelineOutboxFilter::Filter(outbox) = one.into() else {
    panic!("expected a filter")
  };
  assert!(outbox.since.is_none() && outbox.until.is_none());
  let calls = calls.lock();
  assert_eq!(calls.len(), 3);
  assert_eq!(calls[2].len(), 2);
  assert_eq!(calls[2][1].kinds, Some(vec![2]));
  for query in calls.iter().flatten() {
    assert_eq!(query.until, Some(200));
    assert!(query.since.is_none());
  }
}
#[tokio::test(start_paused = true)]
async fn immediate_hot_routes_and_windows_wait_for_the_first_successful_empty_reply() {
  let mut relays = Subject::<Vec<String>, LoaderError>::shared();
  let mut filters = Subject::<Vec<Filter>, LoaderError>::shared();
  let mut windows = Subject::<TimelineWindow, LoaderError>::shared();
  let pending = Subject::<Event, LoaderError>::shared();
  let replies = pending.clone();
  let loader = create_timeline_loader(
    move |urls: Vec<String>, _| {
      assert_eq!(urls, ["relay"]);
      replies.clone().into_cloneable_boxed()
    },
    relays.clone().into_cloneable_boxed(),
    filters.clone().into_cloneable_boxed(),
    visible(),
  )
  .unwrap();
  let stream = open(loader.load(windows.clone().into_cloneable_boxed()));
  let target = window(0, 200);
  let _ = relays.on_next(vec!["relay".into()]);
  let _ = filters.on_next(vec![Filter::default()]);
  let _ = windows.on_next(target);
  settle().await;
  let status = latest(&loader).await;
  assert_eq!(status[0].state, TimelineState::Loading);
  assert!(!is_timeline_window_covered(target, &status));
  pending.on_termination(Termination::Completed);
  settle().await;
  assert!(is_timeline_window_covered(target, &latest(&loader).await));
  windows.on_termination(Termination::Completed);
  assert!(stream.collect::<Vec<_>>().await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn partial_failure_keeps_healthy_timeline_coverage_and_retries_only_the_failed_range() {
  #[derive(Default)]
  struct Recorder(AtomicUsize, AtomicUsize);
  impl TimelineLivenessTracker for Recorder {
    fn record_success(&self, _: &str) {
      self.0.fetch_add(1, Ordering::SeqCst);
    }
    fn record_failure(&self, _: &str) {
      panic!("expected request-aware callback")
    }
    fn now_ms(&self) -> u64 {
      1_000_000
    }
    fn record_request_failure(&self, relay: &str, error: &LoaderError, started_at: u64) {
      assert_eq!(relay, "failed");
      assert_eq!(error, &LoaderError::Request("offline".into()));
      assert_eq!(started_at, 1_000_000);
      self.1.fetch_add(1, Ordering::SeqCst);
    }
  }
  let tracker = Arc::<Recorder>::default();
  let calls = Arc::<Mutex<HashMap<String, usize>>>::default();
  let log = calls.clone();
  let loader = create_timeline_loader(
    move |urls: Vec<String>, _| {
      let mut calls = log.lock();
      let count = calls.entry(urls[0].clone()).or_default();
      *count += 1;
      if urls[0] == "failed" && *count == 1 {
        rx::throw_error(LoaderError::Request("offline".into()))
      } else {
        values(vec![])
      }
    },
    vec!["failed".into(), "healthy".into()],
    Filter::default(),
    TimelineLoaderOptions {
      liveness: Some(tracker.clone()),
      ..visible()
    },
  )
  .unwrap();
  let mut windows = Subject::<TimelineWindow, LoaderError>::shared();
  let stream = open(loader.load(windows.clone().into_cloneable_boxed()));
  let target = window(100, 200);
  let _ = windows.on_next(target);
  settle().await;
  let status = latest(&loader).await;
  assert!(
    status
      .iter()
      .any(|s| s.source == "healthy" && s.state == TimelineState::Covered)
  );
  assert!(
    status
      .iter()
      .any(|s| s.source == "failed" && s.state == TimelineState::Incomplete)
  );
  assert!(!is_timeline_window_covered(target, &status));
  let _ = windows.on_next(target);
  settle().await;
  assert_eq!(calls.lock()["failed"], 1);
  advance(Duration::from_secs(5)).await;
  settle().await;
  assert_eq!(calls.lock()["failed"], 2);
  assert_eq!(calls.lock()["healthy"], 1);
  assert_eq!(tracker.0.load(Ordering::SeqCst), 2);
  assert_eq!(tracker.1.load(Ordering::SeqCst), 1);
  assert!(is_timeline_window_covered(target, &latest(&loader).await));
  drop(stream);
}

#[tokio::test(start_paused = true)]
async fn timeline_fills_forward_gaps_across_short_pages_and_recognizes_exhausted_boundaries() {
  let data: Vec<_> = (100..130).map(|t| note("alice", t)).collect();
  let pool = relay(HashMap::from([("a", data.clone())]), 4, Arc::default());
  let loader =
    create_timeline_loader(pool, vec!["a".into()], Filter::default(), visible()).unwrap();
  let mut windows = Subject::<TimelineWindow, LoaderError>::shared();
  let replies = open(loader.load(windows.clone().into_cloneable_boxed()));
  let _ = windows.on_next(window(100, 105));
  settle().await;
  let _ = windows.on_next(window(110, 129));
  windows.on_termination(Termination::Completed);
  let received: HashSet<_> = replies
    .try_collect::<Vec<_>>()
    .await
    .unwrap()
    .into_iter()
    .map(|e| e.created_at)
    .collect();
  assert!(
    data
      .iter()
      .filter(|e| e.created_at <= 105 || e.created_at >= 110)
      .all(|e| received.contains(&e.created_at))
  );

  let data = (1000..1150).map(|t| note("alice", t)).collect();
  let pool = relay(HashMap::from([("a", data)]), 100, Arc::default());
  let loader =
    create_timeline_loader(pool, vec!["a".into()], Filter::default(), visible()).unwrap();
  assert_eq!(collect(loader.load(window(1000, 1200))).await.len(), 150);
  assert_eq!(latest(&loader).await[0].state, TimelineState::Covered);
}

#[tokio::test(start_paused = true)]
async fn jumps_reuse_previous_coverage_and_clipped_intervals_do_not_reanchor_near_now() {
  for near in [false, true] {
    let calls = Calls::default();
    let pool = relay(HashMap::new(), 100, calls.clone());
    let options = if near {
      TimelineLoaderOptions::default()
    } else {
      visible()
    };
    let loader =
      create_timeline_loader(pool, vec!["a".into()], Filter::default(), options).unwrap();
    let mut windows = Subject::<TimelineWindow, LoaderError>::shared();
    let stream = open(loader.load(windows.clone().into_cloneable_boxed()));
    let now = unix_now();
    let initial = if near {
      window(now - 100, now)
    } else {
      window(100, 200)
    };
    let _ = windows.on_next(initial);
    settle().await;
    let count = calls.lock().len();
    let _ = windows.on_next(if near {
      window(now - 95, now + 5)
    } else {
      window(10_000, 10_100)
    });
    settle().await;
    let _ = windows.on_next(initial);
    settle().await;
    if near {
      assert_eq!(calls.lock().len(), count);
    } else {
      let ranges: Vec<_> = calls
        .lock()
        .iter()
        .map(|(_, f)| (f[0].since, f[0].until))
        .collect();
      assert_eq!(ranges, [(None, Some(200)), (Some(201), Some(10100))]);
    }
    drop(stream);
  }
}

#[tokio::test(start_paused = true)]
async fn overlapping_windows_keep_one_page_and_abandoned_routes_do_not_record_coverage() {
  for abandon in [false, true] {
    let mut page = Subject::<Event, LoaderError>::shared();
    let replies = page.clone();
    let stopped = Arc::<AtomicUsize>::default();
    let released = stopped.clone();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let log = calls.clone();
    let loader = create_timeline_loader(
      move |_, filters: Vec<Filter>| {
        let mut ranges = log.lock();
        ranges.push((filters[0].since, filters[0].until));
        let done = released.clone();
        match ranges.len() {
          1 => replies
            .clone()
            .do_finally(move || {
              done.fetch_add(1, Ordering::SeqCst);
            })
            .into_cloneable_boxed(),
          2 if abandon => never(),
          _ => values(vec![]),
        }
      },
      vec!["a".into()],
      Filter::default(),
      visible(),
    )
    .unwrap();
    let mut windows = Subject::<TimelineWindow, LoaderError>::shared();
    let stream = open(loader.load(windows.clone().into_cloneable_boxed()));
    let _ = windows.on_next(window(100, 200));
    settle().await;
    if abandon {
      let _ = page.on_next(note("alice", 150));
      settle().await;
      let _ = windows.on_next(window(1000, 1100));
      settle().await;
      assert_eq!(stopped.load(Ordering::SeqCst), 1);
      let _ = windows.on_next(window(100, 200));
      settle().await;
      assert_eq!(
        calls.lock().iter().map(|r| r.1).collect::<Vec<_>>(),
        [Some(200), Some(1100), Some(200)]
      );
    } else {
      let _ = windows.on_next(window(90, 190));
      let _ = windows.on_next(window(80, 180));
      let _ = page.on_next(note("alice", 150));
      page.on_termination(Termination::Completed);
      settle().await;
      assert_eq!(
        calls.lock().as_slice(),
        [(None, Some(200)), (None, Some(150))]
      );
    }
    drop(stream);
  }
}
fn track<T: Send + 'static>(source: Load<T>, closed: &Arc<AtomicUsize>) -> Load<T> {
  let closed = closed.clone();
  source
    .do_finally(move || {
      closed.fetch_add(1, Ordering::SeqCst);
    })
    .into_cloneable_boxed()
}

#[tokio::test(start_paused = true)]
async fn outboxes_release_removed_relay_demand_and_cancel_every_active_branch_on_drop() {
  for use_cache in [false, true] {
    let calls = Arc::<AtomicUsize>::default();
    let closed = Arc::<AtomicUsize>::default();
    let changes = Arc::<AtomicUsize>::default();
    let mut boxes = Subject::<OutboxMap, LoaderError>::shared();
    let mut windows = Subject::<TimelineWindow, LoaderError>::shared();
    let arrivals = calls.clone();
    let released = closed.clone();
    let cache_close = closed.clone();
    let loader = create_outbox_timeline_loader(
      move |_, _| {
        arrivals.fetch_add(1, Ordering::SeqCst);
        track(never(), &released)
      },
      track(boxes.clone().into_cloneable_boxed(), &changes),
      Filter::default(),
      TimelineLoaderOptions {
        cache: use_cache.then(|| cache_request(move |_| track(never::<Event>(), &cache_close))),
        ..visible()
      },
    )
    .unwrap();
    let stream = open(loader.load(track(windows.clone().into_cloneable_boxed(), &changes)));
    let _ = windows.on_next(window(100, 200));
    settle().await;
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let mut first = routes("a", &["alice"]);
    let _ = boxes.on_next(first.clone());
    settle().await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let _ = boxes.on_next(OutboxMap::new());
    settle().await;
    assert_eq!(closed.load(Ordering::SeqCst), 1 + usize::from(use_cache));
    first.extend(routes("b", &["bob"]));
    let _ = boxes.on_next(first);
    settle().await;
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    drop(stream);
    settle().await;
    assert_eq!(changes.load(Ordering::SeqCst), 2);
    assert_eq!(
      closed.load(Ordering::SeqCst),
      3 + 2 * usize::from(use_cache)
    );
  }
}

#[tokio::test(start_paused = true)]
async fn finite_windows_wait_for_late_routes_then_freeze_them_and_drain_cache_and_relay() {
  let mut outboxes = Subject::<OutboxMap, LoaderError>::shared();
  let stopped = Arc::<AtomicUsize>::default();
  let pending = Subject::<Event, LoaderError>::shared();
  let replies = pending.clone();
  let calls = Arc::<AtomicUsize>::default();
  let count = calls.clone();
  let cached = Arc::<AtomicUsize>::default();
  let saves = cached.clone();
  let loader = create_outbox_timeline_loader(
    move |urls: Vec<String>, _| {
      assert_eq!(urls, ["a"]);
      count.fetch_add(1, Ordering::SeqCst);
      replies.clone().into_cloneable_boxed()
    },
    track(outboxes.clone().into_cloneable_boxed(), &stopped),
    Filter::default(),
    TimelineLoaderOptions {
      cache: Some(cache_request(move |_| {
        saves.fetch_add(1, Ordering::SeqCst);
        Vec::<Event>::new()
      })),
      ..visible()
    },
  )
  .unwrap();
  let stream = open(loader.load(window(100, 200)));
  settle().await;
  assert_eq!(calls.load(Ordering::SeqCst), 0);
  let _ = outboxes.on_next(routes("a", &["alice"]));
  settle().await;
  assert_eq!(stopped.load(Ordering::SeqCst), 1);
  let _ = outboxes.on_next(routes("b", &["bob"]));
  settle().await;
  assert_eq!(calls.load(Ordering::SeqCst), 1);
  assert_eq!(cached.load(Ordering::SeqCst), 1);
  pending.on_termination(Termination::Completed);
  assert!(stream.collect::<Vec<_>>().await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn live_filter_and_relay_updates_preserve_other_routes_and_recompute_the_cache() {
  let mut relays = Subject::<Vec<String>, LoaderError>::shared();
  let mut filter = Subject::<Vec<Filter>, LoaderError>::shared();
  let mut windows = Subject::<TimelineWindow, LoaderError>::shared();
  let calls = Calls::default();
  let network = relay(
    HashMap::from([
      ("a", vec![note("a", 150), note("b", 160)]),
      ("b", vec![note("a", 155)]),
    ]),
    100,
    calls.clone(),
  );
  let loader = create_timeline_loader(
    network,
    relays.clone().into_cloneable_boxed(),
    filter.clone().into_cloneable_boxed(),
    TimelineLoaderOptions {
      cache: Some(cache_request(move |queries| {
        let mut data = vec![CacheEmission::Release];
        data.extend(
          [note("a", 140), note("b", 141)]
            .into_iter()
            .filter(|e| queries[0].matches(e))
            .map(CacheEmission::Event),
        );
        values(data)
      })),
      ..visible()
    },
  )
  .unwrap();
  let stream = open(loader.load(windows.clone().into_cloneable_boxed()));
  let _ = windows.on_next(window(100, 200));
  let _ = relays.on_next(vec![]);
  let _ = filter.on_next(vec![filters("a")]);
  settle().await;
  assert!(calls.lock().is_empty());
  let _ = relays.on_next(vec!["a".into()]);
  settle().await;
  let previous = calls.lock().len();
  assert!(previous > 0);
  let _ = relays.on_next(vec!["a".into(), "b".into()]);
  settle().await;
  assert_eq!(
    calls.lock().iter().filter(|(r, _)| r == "a").count(),
    previous
  );
  assert_eq!(latest(&loader).await.len(), 3);
  let _ = relays.on_next(vec!["a".into()]);
  settle().await;
  let sources: HashSet<_> = latest(&loader)
    .await
    .into_iter()
    .map(|status| status.source)
    .collect();
  assert_eq!(sources, HashSet::from(["cache".into(), "a".into()]));
  let _ = filter.on_next(vec![filters("b")]);
  settle().await;
  windows.on_termination(Termination::Completed);
  let mut times: Vec<_> = stream
    .try_collect::<Vec<_>>()
    .await
    .unwrap()
    .into_iter()
    .map(|e| e.created_at)
    .collect();
  times.sort_unstable();
  assert_eq!(times, [140, 141, 150, 155, 160]);
}

#[tokio::test(start_paused = true)]
async fn prefetch_runs_full_backward_pages_before_a_forward_buffer_and_ignores_small_jitter() {
  let calls = Calls::default();
  let data = (900..=1100).map(|t| note("alice", t)).collect();
  let pool = relay(HashMap::from([("a", data)]), 100, calls.clone());
  let loader = create_timeline_loader(
    pool,
    vec!["a".into()],
    Filter::default(),
    Default::default(),
  )
  .unwrap();
  let received = collect(loader.load(window(1000, 1100))).await;
  assert_eq!(received.len(), 201);
  let ranges: Vec<_> = calls
    .lock()
    .iter()
    .map(|(_, f)| (f[0].since, f[0].until, f[0].limit))
    .collect();
  assert_eq!(
    ranges,
    [
      (None, Some(1100), Some(100)),
      (None, Some(1001), Some(100)),
      (None, Some(902), Some(100)),
      (None, Some(900), Some(100)),
      (Some(1101), Some(1199), Some(100)),
    ]
  );

  let calls = Calls::default();
  let pool = relay(HashMap::new(), 100, calls.clone());
  let loader = create_timeline_loader(
    pool,
    vec!["a".into(), "b".into()],
    Filter::default(),
    Default::default(),
  )
  .unwrap();
  let mut windows = Subject::<TimelineWindow, LoaderError>::shared();
  let stream = open(loader.load(windows.clone().into_cloneable_boxed()));
  for i in 0..=20 {
    let _ = windows.on_next(window(1000 + i, 2000));
    settle().await;
    assert_eq!(calls.lock().len(), 4);
  }
  drop(stream);
}

#[tokio::test(start_paused = true)]
async fn failed_prefetch_ranges_do_not_erase_visible_coverage_or_cycle_forever() {
  for mode in ["one", "all", "visible"] {
    let calls = Calls::default();
    let log = calls.clone();
    let loader = create_timeline_loader(
      move |relays: Vec<String>, filters: Vec<Filter>| {
        let mut calls = log.lock();
        calls.push((relays[0].clone(), filters));
        match (calls.len(), mode) {
          (1, "one" | "all") => values(vec![note("alice", 950)]),
          (3, "one") => values(vec![]),
          _ => rx::throw_error(LoaderError::Request("offline".into())),
        }
      },
      vec!["a".into()],
      Filter::default(),
      Default::default(),
    )
    .unwrap();
    let received = collect(loader.load(window(1000, 1100))).await;
    let status = latest(&loader).await;
    if mode == "visible" {
      assert_eq!(calls.lock().len(), 1);
      assert_eq!(status[0].state, TimelineState::Incomplete);
      assert!(received.is_empty());
    } else {
      assert_eq!(calls.lock().len(), 3);
      assert_eq!(status[0].state, TimelineState::Covered);
      assert_eq!(received, [note("alice", 950)]);
      assert!(calls.lock().iter().any(|(_, f)| f[0].until == Some(950)));
    }
  }
}

#[tokio::test(start_paused = true)]
async fn useful_speculative_pages_survive_scrolling_and_stalled_requests_end_with_the_subscription()
{
  let calls = Arc::<AtomicUsize>::default();
  let closed = Arc::<AtomicUsize>::default();
  let count = calls.clone();
  let released = closed.clone();
  let loader = create_timeline_loader(
    move |_, _| {
      if count.fetch_add(1, Ordering::SeqCst) == 0 {
        values(vec![note("alice", 950)])
      } else {
        track(never(), &released)
      }
    },
    vec!["a".into()],
    Filter::default(),
    Default::default(),
  )
  .unwrap();
  let mut windows = Subject::<TimelineWindow, LoaderError>::shared();
  let stream = open(loader.load(windows.clone().into_cloneable_boxed()));
  for target in [window(1000, 1100), window(945, 1045)] {
    let _ = windows.on_next(target);
    settle().await;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(closed.load(Ordering::SeqCst), 0);
  }
  drop(stream);
  settle().await;
  assert_eq!(closed.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn outbox_filter_chunks_reuse_coverage_for_each_unchanged_author() {
  let mut outboxes = Subject::<OutboxMap, LoaderError>::shared();
  let mut windows = Subject::<TimelineWindow, LoaderError>::shared();
  let calls = Calls::default();
  let pool = relay(
    HashMap::from([("r", vec![note("a", 150), note("b", 160), note("c", 170)])]),
    100,
    calls.clone(),
  );
  let loader = create_outbox_timeline_loader(
    pool,
    outboxes.clone().into_cloneable_boxed(),
    |users: &[ProfilePointer]| users.iter().map(|u| filters(&u.pubkey)).collect::<Vec<_>>(),
    visible(),
  )
  .unwrap();
  let stream = open(loader.load(windows.clone().into_cloneable_boxed()));
  let _ = windows.on_next(window(100, 200));
  let _ = outboxes.on_next(routes("r", &["a", "b"]));
  settle().await;
  let before = calls.lock().len();
  let _ = outboxes.on_next(routes("r", &["a", "b", "c"]));
  settle().await;
  windows.on_termination(Termination::Completed);
  assert_eq!(stream.try_collect::<Vec<_>>().await.unwrap().len(), 3);
  let calls = calls.lock();
  assert!(calls.len() > before);
  for (_, queries) in &calls[before..] {
    assert!(
      queries
        .iter()
        .all(|q| q.authors.as_ref().unwrap() == &["c"])
    );
  }
}
