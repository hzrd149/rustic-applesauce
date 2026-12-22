use super::pointers::Ledger;
use super::*;
use crate::store::EventStore;
use std::collections::HashMap;
use tokio_util::sync::CancellationToken;

const RELAY: &str = "wss://relay.test/";
const OTHER: &str = "wss://second.test/";

fn single() -> TagValueLoaderOptions {
  TagValueLoaderOptions {
    batch: one_at_a_time(),
    extra_relays: vec![RELAY.into()].into(),
    ..Default::default()
  }
}

fn target(value: &str, rels: &[&str]) -> TagValuePointer {
  TagValuePointer {
    value: value.into(),
    relays: rels.iter().map(|r| r.to_string()).collect(),
    force: false,
  }
}

fn tagged(id: usize) -> Event {
  Event {
    id: id.to_string(),
    ..relation(7, "e", "a")
  }
}

#[derive(Default)]
struct Activity {
  active: AtomicUsize,
  peak: AtomicUsize,
  calls: AtomicUsize,
  targets: AtomicUsize,
  errors: AtomicUsize,
}

impl Activity {
  fn pool(self: &Arc<Self>) -> NostrRequest {
    let calls = self.clone();
    wrap_upstream_pool(move |relays: Vec<String>, queries: Vec<Filter>| {
      assert_eq!(relays.len(), 1);
      calls.calls.fetch_add(1, Ordering::SeqCst);
      calls
        .targets
        .fetch_add(queries[0].tags["#e"].len(), Ordering::SeqCst);
      let active = calls.active.fetch_add(1, Ordering::SeqCst) + 1;
      calls.peak.fetch_max(active, Ordering::SeqCst);
      let closed = calls.clone();
      rx::never()
        .with_error_type()
        .do_finally(move || {
          closed.active.fetch_sub(1, Ordering::SeqCst);
        })
        .into_cloneable_boxed()
    })
  }
  fn handler(self: &Arc<Self>) -> TagValueErrorHandler {
    let errors = self.clone();
    Arc::new(move |err, kind| {
      assert_eq!(err, LoaderError::Timeout);
      assert!(matches!(kind, TagValueLoaderErrorSource::Relay(_)));
      errors.errors.fetch_add(1, Ordering::SeqCst);
    })
  }
}

#[tokio::test(start_paused = true)]
async fn tag_batches_route_one_thousand_targets_across_ten_relays_then_release_all_transports() {
  let activity = Arc::<Activity>::default();
  let options = TagValueLoaderOptions {
    batch: BatchLoaderOptions {
      buffer_size: 200,
      max_concurrent_batches: usize::MAX,
      ..Default::default()
    },
    relay_concurrency: usize::MAX,
    ..Default::default()
  };
  let loader = create_tag_value_loader(activity.pool(), "e", options).unwrap();
  let streams: Vec<_> = (0..1000)
    .map(|i| {
      open(loader.load(target(
        &i.to_string(),
        &[&format!("wss://relay-{}.test/", i % 10)],
      )))
    })
    .collect();
  settle_until(|| activity.calls.load(Ordering::SeqCst) == 50).await;
  assert_eq!(activity.calls.load(Ordering::SeqCst), 50);
  assert_eq!(activity.targets.load(Ordering::SeqCst), 1000);
  assert_eq!(activity.peak.load(Ordering::SeqCst), 50);
  loader.stop();
  for stream in streams {
    assert!(stream.collect::<Vec<_>>().await.is_empty());
  }
  settle().await;
  assert_eq!(activity.active.load(Ordering::SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn tag_loader_advances_waiters_on_timeout_without_exceeding_either_concurrency_limit() {
  let activity = Arc::<Activity>::default();
  let options = TagValueLoaderOptions {
    batch: BatchLoaderOptions {
      buffer_size: 1,
      max_concurrent_batches: 2,
      ..Default::default()
    },
    relay_concurrency: 3,
    request_timeout: Some(Duration::from_millis(100)),
    on_error: Some(activity.handler()),
    ..Default::default()
  };
  let loader = create_tag_value_loader(activity.pool(), "e", options).unwrap();
  let streams: Vec<_> = (0..20)
    .map(|n| {
      open(loader.load(TagValuePointer {
        value: n.to_string(),
        relays: (0..10).map(|i| format!("wss://relay-{i}.test/")).collect(),
        force: false,
      }))
    })
    .collect();
  settle().await;
  let start = Instant::now();
  assert_eq!(activity.calls.load(Ordering::SeqCst), 6);
  for stream in streams {
    assert!(stream.collect::<Vec<_>>().await.is_empty());
  }
  assert_eq!(start.elapsed(), Duration::from_secs(4));
  assert_eq!(activity.calls.load(Ordering::SeqCst), 200);
  assert_eq!(activity.peak.load(Ordering::SeqCst), 6);
  assert_eq!(activity.errors.load(Ordering::SeqCst), 200);
  assert_eq!(activity.active.load(Ordering::SeqCst), 0);
  loader.stop();
}

#[tokio::test(start_paused = true)]
async fn stopped_or_abandoned_tag_batches_do_not_start_queued_work_or_keep_deadlines() {
  for cancel in [false, true] {
    let activity = Arc::<Activity>::default();
    let options = TagValueLoaderOptions {
      batch: BatchLoaderOptions {
        buffer_size: 1,
        max_concurrent_batches: 1,
        max_pending_batches: 1000,
        result_capacity: 8,
        ..Default::default()
      },
      on_error: Some(activity.handler()),
      ..single()
    };
    let loader = create_tag_value_loader(activity.pool(), "e", options).unwrap();
    let initial = open(loader.load("initial"));
    settle().await;
    let mut pending = Vec::new();
    for index in 0..if cancel { 1000 } else { 99 } {
      let stream = open(loader.load(index.to_string().as_str()));
      if !cancel {
        pending.push(stream);
      }
    }
    settle().await;
    assert_eq!(activity.calls.load(Ordering::SeqCst), 1);
    if cancel {
      assert!(initial.collect::<Vec<_>>().await.is_empty());
      assert_eq!(activity.errors.load(Ordering::SeqCst), 1);
    } else {
      loader.stop();
      assert!(initial.collect::<Vec<_>>().await.is_empty());
      for stream in pending {
        assert!(stream.collect::<Vec<_>>().await.is_empty());
      }
      advance(Duration::from_secs(20)).await;
      assert_eq!(activity.errors.load(Ordering::SeqCst), 0);
    }
    settle().await;
    assert_eq!(activity.calls.load(Ordering::SeqCst), 1);
    assert_eq!(activity.active.load(Ordering::SeqCst), 0);
    loader.stop();
  }
}

#[tokio::test(start_paused = true)]
async fn a_thousand_tag_subscribers_share_one_request_and_each_replay_two_thousand_unique_events() {
  let mut hot = Subject::<Event, LoaderError>::shared();
  let source = hot.clone();
  let calls = Arc::<AtomicUsize>::default();
  let log = calls.clone();
  let loader = create_tag_value_loader(
    move |_, _| {
      log.fetch_add(1, Ordering::SeqCst);
      source.clone().into_cloneable_boxed()
    },
    "e",
    single(),
  )
  .unwrap();
  let mut first = open(loader.load("a"));
  settle().await;
  for i in 0..2000 {
    let value = tagged(i);
    let _ = hot.on_next(value.clone());
    let _ = hot.on_next(value);
  }
  for i in 0..2000 {
    assert_eq!(first.next().await, Some(Ok(tagged(i))));
  }
  let (tx, mut rx) = tokio::sync::mpsc::channel(999);
  let mut subscriptions = Vec::new();
  for _ in 1..1000 {
    let tx = tx.clone();
    let mut expected = 0;
    subscriptions.push(loader.load("a").subscribe_with_callback(
      move |event| {
        assert_eq!(event.id, expected.to_string());
        expected += 1;
        if expected == 2000 {
          tx.try_send(()).unwrap();
        }
      },
      |end| assert_eq!(end, Termination::Completed),
    ));
  }
  drop(tx);
  for _ in 1..1000 {
    assert_eq!(rx.recv().await, Some(()));
  }
  assert_eq!(calls.load(Ordering::SeqCst), 1);
  hot.on_termination(Termination::Completed);
  assert!(first.next().await.is_none());
  settle().await;
  loader.stop();
  drop(subscriptions);
}

#[tokio::test(start_paused = true)]
async fn one_batch_routes_twenty_relationships_per_arrival_to_two_hundred_distinct_subscribers() {
  let request = |_: Vec<String>, queries: Vec<Filter>| {
    assert_eq!(queries[0].tags["#e"].len(), 200);
    values(
      (0..1000)
        .map(|i| Event {
          tags: (0..20)
            .map(|j| vec!["e".into(), ((i + j) % 200).to_string()])
            .collect(),
          ..tagged(i)
        })
        .collect(),
    )
  };
  let loader = create_tag_value_loader(
    request,
    "e",
    TagValueLoaderOptions {
      batch: BatchLoaderOptions {
        buffer_size: 200,
        ..Default::default()
      },
      share_inflight: false,
      ..single()
    },
  )
  .unwrap();
  let streams: Vec<_> = (0..200)
    .map(|index| open(loader.load(index.to_string().as_str())))
    .collect();
  let mut delivered = 0;
  for (index, stream) in streams.into_iter().enumerate() {
    let events = stream.try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(events.len(), 100);
    assert!(
      events
        .iter()
        .all(|e| e.tags.iter().any(|tag| tag[1] == index.to_string()))
    );
    delivered += events.len();
  }
  assert_eq!(delivered, 20_000);
}

#[tokio::test(start_paused = true)]
async fn tag_cache_values_arrive_before_the_slow_relay_and_later_explicit_loads_refresh() {
  let relay = Subject::<Event, LoaderError>::shared();
  let mut cache = Subject::<Event, LoaderError>::shared();
  let cached = cache.clone();
  let source = relay.clone();
  let calls = Arc::<AtomicUsize>::default();
  let starts = calls.clone();
  let loader = create_tag_value_loader(
    move |_, _| {
      if starts.fetch_add(1, Ordering::SeqCst) == 0 {
        source.clone().into_cloneable_boxed()
      } else {
        values(vec![tagged(1)])
      }
    },
    "e",
    TagValueLoaderOptions {
      batch: BatchLoaderOptions {
        buffer_time: Duration::from_millis(10),
        ..Default::default()
      },
      cache_request: Some(cache_request(move |_| {
        cached.clone().into_cloneable_boxed()
      })),
      ..single()
    },
  )
  .unwrap();
  let mut stream = open(loader.load("a"));
  settle().await;
  let start = Instant::now();
  advance(Duration::from_millis(9)).await;
  settle().await;
  assert_eq!(calls.load(Ordering::SeqCst), 0);
  advance(Duration::from_millis(1)).await;
  settle().await;
  assert_eq!(calls.load(Ordering::SeqCst), 1);
  advance(Duration::from_millis(5)).await;
  let _ = cache.on_next(tagged(1));
  cache.on_termination(Termination::Completed);
  assert_eq!(stream.next().await, Some(Ok(tagged(1))));
  assert_eq!(start.elapsed(), Duration::from_millis(15));
  assert!(futures_util::FutureExt::now_or_never(stream.next()).is_none());
  advance(Duration::from_millis(100)).await;
  relay.on_termination(Termination::Completed);
  assert!(stream.next().await.is_none());
  assert_eq!(collect(loader.load("a")).await, [tagged(1)]);
  assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn tag_flushes_observe_abort_and_an_active_request_without_consumers_still_populates_the_store()
 {
  let activity = Arc::<Activity>::default();
  let signal = CancellationToken::new();
  let loader = create_tag_value_loader(
    activity.pool(),
    "e",
    TagValueLoaderOptions {
      batch: BatchLoaderOptions {
        buffer_time: Duration::from_millis(10),
        signal: signal.clone(),
        ..Default::default()
      },
      ..single()
    },
  )
  .unwrap();
  let stream = open(loader.load("a"));
  settle().await;
  advance(Duration::from_millis(10)).await;
  settle().await;
  assert_eq!(activity.active.load(Ordering::SeqCst), 1);
  signal.cancel();
  assert!(stream.collect::<Vec<_>>().await.is_empty());
  settle().await;
  assert_eq!(activity.active.load(Ordering::SeqCst), 0);

  let store = EventStore::unverified();
  let mut hot = Subject::<Event, LoaderError>::shared();
  let reply = hot.clone();
  let loader = create_tag_value_loader(
    move |_, _| reply.clone().into_cloneable_boxed(),
    "e",
    TagValueLoaderOptions {
      event_store: Some(store.clone()),
      ..single()
    },
  )
  .unwrap();
  let first = open(loader.load("a"));
  settle().await;
  drop(first);
  settle().await;
  let _ = hot.on_next(tagged(1));
  hot.on_termination(Termination::Completed);
  settle().await;
  assert!(store.has_event("1"));
}

#[tokio::test]
async fn immediate_and_delayed_cache_and_relay_errors_remain_scoped_to_the_failing_source() {
  for delayed in [false, true] {
    for all in [false, true] {
      let failures = Arc::new(Mutex::new(Vec::new()));
      let observed = failures.clone();
      let error = move |origin: &str| {
        let error = LoaderError::Request(origin.into());
        if delayed {
          fail(error)
        } else {
          rx::throw_error(error)
        }
      };
      let request = move |urls: Vec<String>, _| {
        if urls[0] == RELAY || all {
          error(&urls[0])
        } else {
          values(vec![tagged(1)])
        }
      };
      let loader = create_tag_value_loader(
        request,
        "e",
        TagValueLoaderOptions {
          extra_relays: vec![RELAY.into(), OTHER.into()].into(),
          on_error: Some(Arc::new(move |err, kind| observed.lock().push((err, kind)))),
          cache_request: Some(Arc::new(move |_| {
            let error = LoaderError::Request("cache".into());
            if delayed {
              fail(error)
            } else {
              rx::throw_error(error)
            }
          })),
          ..single()
        },
      )
      .unwrap();
      assert_eq!(
        collect(loader.load("a")).await,
        if all { vec![] } else { vec![tagged(1)] }
      );
      let failures = failures.lock();
      assert_eq!(failures.len(), 2 + usize::from(all));
      assert!(failures.contains(&(
        LoaderError::Request("cache".into()),
        TagValueLoaderErrorSource::Cache
      )));
      for url in if all {
        &[RELAY, OTHER][..]
      } else {
        &[RELAY][..]
      } {
        assert!(failures.contains(&(
          LoaderError::Request((*url).into()),
          TagValueLoaderErrorSource::Relay((*url).into())
        )));
      }
    }
  }
}

#[tokio::test(start_paused = true)]
async fn tag_deadlines_bound_total_lifetime_retain_partial_results_and_allow_disabling_timers() {
  for mode in ["relay", "cache", "disabled"] {
    let mut hot = Subject::<Event, LoaderError>::shared();
    let relay = hot.clone();
    let failures = Arc::new(Mutex::new(Vec::new()));
    let log = failures.clone();
    let loader = create_tag_value_loader(
      move |_, _| {
        if mode == "cache" {
          values(vec![tagged(0)])
        } else {
          relay.clone().into_cloneable_boxed()
        }
      },
      "e",
      TagValueLoaderOptions {
        cache_request: (mode == "cache").then(|| cache_request(|_| never::<Event>())),
        request_timeout: (mode != "disabled").then_some(Duration::from_millis(100)),
        on_error: Some(Arc::new(move |err, source| log.lock().push((err, source)))),
        ..single()
      },
    )
    .unwrap();
    let mut stream = open(loader.load("a"));
    settle().await;
    let start = Instant::now();
    if mode == "disabled" {
      advance(Duration::from_secs(60)).await;
      let _ = hot.on_next(tagged(0));
      assert_eq!(stream.next().await, Some(Ok(tagged(0))));
      loader.stop();
      assert!(stream.next().await.is_none());
      assert!(failures.lock().is_empty());
      continue;
    }
    let kind = if mode == "cache" {
      assert_eq!(stream.next().await, Some(Ok(tagged(0))));
      TagValueLoaderErrorSource::Cache
    } else {
      for n in 0..4 {
        advance(Duration::from_millis(20)).await;
        let _ = hot.on_next(tagged(n));
        assert_eq!(stream.next().await, Some(Ok(tagged(n))));
      }
      TagValueLoaderErrorSource::Relay(RELAY.into())
    };
    assert!(futures_util::FutureExt::now_or_never(stream.next()).is_none());
    assert!(stream.next().await.is_none());
    assert_eq!(start.elapsed(), Duration::from_millis(100));
    assert_eq!(*failures.lock(), [(LoaderError::Timeout, kind)]);
  }
}

#[tokio::test]
async fn tag_discovery_completion_or_error_keeps_all_explicit_hints() {
  for extra in [
    values(vec![]),
    rx::throw_error(LoaderError::Request("routing".into())),
  ] {
    let loader = create_tag_value_loader(
      |urls: Vec<String>, filters: Vec<Filter>| {
        assert_eq!(urls, [RELAY]);
        assert_eq!(filters[0].tags["#e"], ["a"]);
        values(vec![tagged(1)])
      },
      "e",
      TagValueLoaderOptions {
        extra_relays: Input::Live(extra),
        ..single()
      },
    )
    .unwrap();
    assert_eq!(
      collect(loader.load(target("a", &[RELAY]))).await,
      [tagged(1)]
    );
  }
}

#[tokio::test]
async fn asynchronous_tag_store_canonicalization_does_not_hide_relay_provenance_from_forced_requests()
 {
  let ledger = Ledger::default();
  let store = ledger.open().await;
  let loader = create_tag_value_loader(
    |_, _| values(vec![tagged(1)]),
    "e",
    TagValueLoaderOptions {
      batch: BatchLoaderOptions {
        buffer_size: 2,
        ..Default::default()
      },
      cache_request: Some(cache_request(|_| tagged(1))),
      event_store: Some(store.into()),
      ..single()
    },
  )
  .unwrap();
  let a = open(loader.load("a"));
  let b = open(loader.load(TagValuePointer {
    force: true,
    ..TagValuePointer::from("a")
  }));
  assert_eq!(a.collect::<Vec<_>>().await, [Ok(tagged(1))]);
  assert_eq!(b.collect::<Vec<_>>().await, [Ok(tagged(1))]);
  assert_eq!(*ledger.0.lock(), [tagged(1)]);
}

#[tokio::test(start_paused = true)]
async fn tag_sharing_keys_preserve_punctuation_unicode_nul_and_force_modes() {
  let names = [
    "",
    "0",
    "1",
    "00",
    "01",
    ",",
    r#"a",true]"#,
    "[false,]",
    "\0",
    "💜",
    "�",
  ];
  let calls = Arc::new(Mutex::new(HashMap::<String, usize>::new()));
  let observed = calls.clone();
  let loader = create_tag_value_loader(
    move |_, filters: Vec<Filter>| {
      let values = &filters[0].tags["#e"];
      assert_eq!(values.len(), 1);
      *observed.lock().entry(values[0].clone()).or_default() += 1;
      never()
    },
    "e",
    TagValueLoaderOptions {
      batch: BatchLoaderOptions {
        max_concurrent_batches: usize::MAX,
        ..one_at_a_time()
      },
      ..single()
    },
  )
  .unwrap();
  let mut subscriptions = Vec::new();
  for value in names {
    for force in [false, false, true, true] {
      subscriptions.push(open(loader.load(TagValuePointer {
        force,
        ..TagValuePointer::from(value)
      })));
    }
  }
  settle().await;
  assert_eq!(calls.lock().len(), names.len());
  assert!(calls.lock().values().all(|n| *n == 2));
  loader.stop();
  drop(subscriptions);
}

#[tokio::test(start_paused = true)]
async fn tag_loads_share_while_queued_and_replay_covered_hints_until_completion() {
  let blocker = Subject::<Event, LoaderError>::shared();
  let mut page = Subject::<Event, LoaderError>::shared();
  let stalled = blocker.clone();
  let values = page.clone();
  let calls = Arc::<AtomicUsize>::default();
  let observed = calls.clone();
  let loader = create_tag_value_loader(
    move |_, filters: Vec<Filter>| {
      observed.fetch_add(1, Ordering::SeqCst);
      if filters[0].tags["#e"] == ["blocking"] {
        stalled.clone().into_cloneable_boxed()
      } else {
        values.clone().into_cloneable_boxed()
      }
    },
    "e",
    TagValueLoaderOptions {
      batch: BatchLoaderOptions {
        max_concurrent_batches: 1,
        ..one_at_a_time()
      },
      ..single()
    },
  )
  .unwrap();
  let first = open(loader.load("blocking"));
  let mut a = open(loader.load(target("a", &[OTHER])));
  let mut b = open(loader.load("a"));
  settle().await;
  assert_eq!(calls.load(Ordering::SeqCst), 1);
  blocker.on_termination(Termination::Completed);
  assert!(first.collect::<Vec<_>>().await.is_empty());
  settle().await;
  assert_eq!(calls.load(Ordering::SeqCst), 3);
  let _ = page.on_next(tagged(1));
  assert_eq!(a.next().await, Some(Ok(tagged(1))));
  assert_eq!(b.next().await, Some(Ok(tagged(1))));
  let mut late = open(loader.load("a"));
  assert_eq!(late.next().await, Some(Ok(tagged(1))));
  assert_eq!(calls.load(Ordering::SeqCst), 3);
  page.on_termination(Termination::Completed);
  for mut stream in [a, b, late] {
    assert!(stream.next().await.is_none());
  }
  assert!(collect(loader.load("a")).await.is_empty());
  assert_eq!(calls.load(Ordering::SeqCst), 4);
}

#[tokio::test]
async fn dynamic_or_unshared_tag_targets_start_separate_requests_and_clamped_batches_do_not_retry()
{
  for dynamic in [true, false] {
    let activity = Arc::<Activity>::default();
    let mut options = single();
    if dynamic {
      options.extra_relays = Input::Live(values(vec![vec![RELAY.into()]]));
    } else {
      options.share_inflight = false;
    }
    let loader = create_tag_value_loader(activity.pool(), "e", options).unwrap();
    let a = open(loader.load("a"));
    let b = open(loader.load("a"));
    settle().await;
    assert_eq!(activity.calls.load(Ordering::SeqCst), 2);
    loader.stop();
    drop((a, b));
  }
  let calls = Arc::<AtomicUsize>::default();
  let log = calls.clone();
  let loader = create_tag_value_loader(
    move |_, _| {
      log.fetch_add(1, Ordering::SeqCst);
      values(vec![relation(7, "e", "popular")])
    },
    "e",
    TagValueLoaderOptions {
      batch: BatchLoaderOptions {
        buffer_size: 2,
        ..Default::default()
      },
      ..single()
    },
  )
  .unwrap();
  let a = open(loader.load("popular"));
  let b = open(loader.load("missing"));
  assert_eq!(
    a.collect::<Vec<_>>().await,
    [Ok(relation(7, "e", "popular"))]
  );
  assert!(b.collect::<Vec<_>>().await.is_empty());
  assert_eq!(calls.load(Ordering::SeqCst), 1);
}
