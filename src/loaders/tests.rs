use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::{StreamExt, TryStreamExt, future::BoxFuture, stream};
use parking_lot::Mutex;
use tokio::time::{Instant, advance};

use crate::rx::{ObservableExt, Observer, Subject, Termination};

use super::{helpers::*, operators::*, *};

fn event(id: &str, timestamp: u64) -> Event {
  Event {
    id: id.into(),
    created_at: timestamp,
    pubkey: "alice".into(),
    content: String::new(),
    tags: vec![],
    kind: 1,
    sig: String::new(),
  }
}

async fn collect<T: Send + 'static>(source: Load<T>) -> Vec<T> {
  read(source).try_collect().await.unwrap()
}

fn fail<T: Send + 'static>(error: LoaderError) -> Load<T> {
  rx::try_cold(move || stream::iter([Err(error.clone())]))
}

fn never<T: Send + 'static>() -> Load<T> {
  rx::try_cold(stream::pending)
}

fn open<T: Send + 'static>(source: Load<T>) -> LoadStream<T> {
  let mut stream = read(source);
  assert!(futures_util::FutureExt::now_or_never(stream.next()).is_none());
  stream
}

async fn settle() {
  for _ in 0..10 {
    tokio::task::yield_now().await;
  }
}

async fn settle_until(mut ready: impl FnMut() -> bool) {
  for _ in 0..1000 {
    if ready() {
      return;
    }
    tokio::task::yield_now().await;
  }
  assert!(ready(), "active tasks did not reach the expected state");
}

#[tokio::test(start_paused = true)]
async fn batching_is_lazy_cold_per_run_time_and_size_bounded() {
  let calls = Arc::new(Mutex::new(Vec::new()));
  let observed = calls.clone();
  let options = BatchLoaderOptions {
    buffer_size: 3,
    ..Default::default()
  };
  let loader = batch_loader(
    options,
    move |items: Vec<u8>| {
      observed.lock().push(items.clone());
      values(items)
    },
    u8::eq,
    None,
  );
  let first = loader.load(1);
  settle().await;
  assert!(calls.lock().is_empty());
  let start = Instant::now();
  let a = open(first.clone());
  let b = open(loader.load(2));
  let c = open(loader.load(3));
  assert_eq!(a.collect::<Vec<_>>().await, [Ok(1)]);
  assert_eq!(b.collect::<Vec<_>>().await, [Ok(2)]);
  assert_eq!(c.collect::<Vec<_>>().await, [Ok(3)]);
  assert_eq!(start.elapsed(), Duration::ZERO);
  assert_eq!(collect(first).await, [1]);
  assert!(start.elapsed() >= Duration::from_millis(200));
  assert_eq!(calls.lock().as_slice(), [vec![1, 2, 3], vec![1]]);
  let abandoned = open(loader.load(5));
  settle().await;
  drop(abandoned);
  settle().await;
  advance(Duration::from_secs(1)).await;
  assert_eq!(calls.lock().len(), 2);
}

#[tokio::test]
async fn queued_and_running_inputs_join_with_replay_and_share_one_slot() {
  let calls = Arc::new(Mutex::new(Vec::new()));
  let observed = calls.clone();
  let options = BatchLoaderOptions {
    buffer_size: 1,
    max_concurrent_batches: 1,
    max_pending_batches: 2,
    ..Default::default()
  };
  let mut subject = Subject::<u8, LoaderError>::shared();
  let source = subject.clone().into_cloneable_boxed();
  let loader = batch_loader(
    options,
    move |items: Vec<u8>| {
      observed.lock().push(items.clone());
      if items == [1] {
        source.clone()
      } else {
        values(items)
      }
    },
    u8::eq,
    Some(InflightOptions::new(u8::to_string, u8::eq)),
  );
  let mut first = open(loader.load(1));
  settle().await;
  let _ = subject.on_next(1);
  assert_eq!(first.next().await, Some(Ok(1)));
  let _ = subject.on_next(9);
  settle().await;
  let mut joined = open(loader.load(1));
  assert_eq!(joined.next().await, Some(Ok(1)));
  let a = open(loader.load(2));
  let b = open(loader.load(2));
  let c = open(loader.load(3));
  settle().await;
  assert_eq!(calls.lock().len(), 1);
  assert_eq!(
    read(loader.load(4)).next().await,
    Some(Err(LoaderError::Saturated))
  );
  drop(c);
  settle().await;
  let _ = subject.on_next(1);
  subject.on_termination(Termination::Completed);
  assert_eq!(joined.collect::<Vec<_>>().await, [Ok(1)]);
  assert_eq!(first.collect::<Vec<_>>().await, [Ok(1)]);
  assert_eq!(a.collect::<Vec<_>>().await, [Ok(2)]);
  assert_eq!(b.collect::<Vec<_>>().await, [Ok(2)]);
  assert_eq!(calls.lock().as_slice(), [vec![1], vec![2]]);
}

#[tokio::test]
async fn stopped_and_failed_batches_terminate_and_report_delivery_loss() {
  let loader = batch_loader(
    BatchLoaderOptions {
      buffer_size: 1,
      ..Default::default()
    },
    |_: Vec<u8>| never::<u8>(),
    u8::eq,
    None,
  );
  let mut pending = open(loader.load(4));
  settle().await;
  loader.stop();
  loader.stop();
  assert_eq!(pending.next().await, None);
  assert!(collect(loader.load(5)).await.is_empty());

  let loader = batch_loader(
    BatchLoaderOptions {
      buffer_size: 1,
      ..Default::default()
    },
    |_: Vec<u8>| fail::<u8>(LoaderError::Timeout),
    u8::eq,
    None,
  );
  assert_eq!(
    read(loader.load(4)).next().await,
    Some(Err(LoaderError::Timeout))
  );
  let mut burst = Subject::<u8, LoaderError>::shared();
  let emissions = burst.clone().into_cloneable_boxed();
  let loader = batch_loader(
    BatchLoaderOptions {
      buffer_size: 1,
      result_capacity: 1,
      ..Default::default()
    },
    move |_: Vec<u8>| emissions.clone(),
    u8::eq,
    Some(InflightOptions::new(u8::to_string, u8::eq)),
  );
  let mut lagging = open(loader.load(1));
  settle().await;
  for _ in 0..3 {
    let _ = burst.on_next(1);
  }
  assert_eq!(
    lagging.next().await,
    Some(Err(LoaderError::Lagged { missed: 2 }))
  );
  let mut subject = Subject::<u8, LoaderError>::shared();
  let mut results = open(subject.clone().into_cloneable_boxed());
  for _ in 0..4097 {
    let _ = subject.on_next(1);
  }
  assert_eq!(
    results.next().await,
    Some(Err(LoaderError::Lagged { missed: 1 }))
  );
}

#[tokio::test(start_paused = true)]
async fn async_map_shares_one_deadline_for_all_keys_and_preserves_partial_results() {
  let empty: Vec<(usize, std::future::Ready<Result<usize, ()>>)> = vec![];
  assert!(load_async_map(empty, Duration::ZERO).await.is_empty());
  let start = Instant::now();
  let fast = load_async_map(
    (0..10_000).map(|key| {
      (key, async move {
        tokio::time::sleep(Duration::from_millis(5)).await;
        Ok::<_, ()>(key)
      })
    }),
    Duration::from_secs(5),
  )
  .await;
  assert_eq!(fast.len(), 10_000);
  assert!(fast.iter().all(|(key, value)| Some(key) == value.as_ref()));
  assert_eq!(start.elapsed(), Duration::from_millis(5));

  let start = Instant::now();
  let slow = load_async_map(
    (0..3).map(|key| {
      (key, async move {
        tokio::time::sleep(Duration::from_millis(5 + key * 10)).await;
        Ok::<_, ()>(key)
      })
    }),
    Duration::from_millis(10),
  )
  .await;
  assert_eq!(slow[&0], Some(0));
  assert_eq!(slow[&1], None);
  assert_eq!(slow[&2], None);
  assert_eq!(start.elapsed(), Duration::from_millis(10));
}

#[tokio::test(start_paused = true)]
async fn helper_deadlines_and_retries_are_per_subscription() {
  type Entry = (&'static str, BoxFuture<'static, Result<i32, ()>>);
  let completed: Vec<Entry> = vec![("number", Box::pin(async { Ok(12) }))];
  assert_eq!(
    load_async_map(completed, Duration::ZERO).await["number"],
    Some(12)
  );
  assert!(
    load_async_map(Vec::<Entry>::new(), Duration::ZERO)
      .await
      .is_empty()
  );
  let map: Vec<(_, BoxFuture<'static, Result<i32, ()>>)> = vec![
    ("ok", Box::pin(async { Ok(5) })),
    ("bad", Box::pin(async { Err(()) })),
    ("slow", Box::pin(std::future::pending())),
  ];
  let out = load_async_map(map, Duration::from_secs(1)).await;
  assert_eq!(out["ok"], Some(5));
  assert_eq!((out["bad"], out["slow"]), (None, None));
  let source = unwrap(Input::from(values(vec![3u8, 4])), |n: u8| values(vec![n]));
  assert_eq!(collect(source).await, [3]);
  assert!(
    collect(unwrap(Input::Live(values(vec![])), |n: u8| values(vec![n])))
      .await
      .is_empty()
  );
  let timed_out = with_stage_timeout(Arc::new(|_: Vec<u8>| never::<u8>()), Duration::from_secs(1));
  assert!(collect(timed_out(vec![1])).await.is_empty());
  let no_timeout = with_stage_timeout(Arc::new(values::<u8>), Duration::ZERO);
  assert_eq!(collect(no_timeout(vec![9])).await, [9]);

  let source = load_until_settled(
    vec![1, 2, 3],
    |targets| {
      values(match targets.len() {
        3 => vec![1, 1],
        2 => vec![1, 2],
        _ => vec![0],
      })
    },
    |n| *n,
    |n| (*n != 0).then_some(*n),
    5,
  );
  for _ in 0..2 {
    assert_eq!(collect(source.clone()).await, [1, 1, 2, 0]);
  }
  assert_eq!(
    collect(load_until_settled(
      vec![1, 2],
      |v| values(vec![v[0]]),
      |n| *n,
      |n| Some(*n),
      1
    ))
    .await,
    [1]
  );
}

#[tokio::test(start_paused = true)]
async fn cache_requests_preserve_release_and_fallback_lifetimes() {
  let first = event("a", 1);
  let second = event("b", 2);
  assert!(!is_cache_event(&CacheEmission::Release));
  let calls = Arc::new(AtomicUsize::new(0));
  let observed = calls.clone();
  let cached = first.clone();
  let cache: CacheRequest = Arc::new(move |_| {
    observed.fetch_add(1, Ordering::SeqCst);
    values(vec![
      CacheEmission::Event(cached.clone()),
      CacheEmission::Release,
    ])
  });
  let source = stream_cache_request(cache.clone(), vec![]);
  assert_eq!(calls.load(Ordering::SeqCst), 0);
  assert!(is_cache_event(&collect(source).await[0]));
  assert_eq!(
    collect(make_cache_request(cache.clone(), vec![])).await,
    std::slice::from_ref(&first)
  );
  let mut supplemental = Subject::<CacheEmission, LoaderError>::shared();
  let emissions = supplemental.clone().into_cloneable_boxed();
  let next = second.clone();
  let stage: Stage<String, Event> = Arc::new(move |remaining| {
    assert_eq!(remaining, ["b".to_owned(), "c".to_owned()]);
    values(vec![next.clone()])
  });
  let load = cache_loading_sequence(
    Some(Arc::new(move |_| emissions.clone())),
    stage.clone(),
    |id, e| id == &e.id,
  );
  let mut source = open(load(vec!["a".into(), "b".into(), "c".into()]));
  settle().await;
  let _ = supplemental.on_next(CacheEmission::Event(first.clone()));
  assert_eq!(source.next().await, Some(Ok(first)));
  for _ in 0..2 {
    let _ = supplemental.on_next(CacheEmission::Release);
  }
  assert_eq!(source.next().await, Some(Ok(second.clone())));
  settle().await;
  let _ = supplemental.on_next(CacheEmission::Event(event("c", 3)));
  assert_eq!(source.next().await, Some(Ok(event("c", 3))));
  assert_eq!(source.next().await, None);

  for cache in [
    None,
    Some(Arc::new(|_: Vec<String>| fail(LoaderError::Timeout)) as Stage<_, _>),
  ] {
    let load = cache_loading_sequence(cache, stage.clone(), |id, e| id == &e.id);
    assert_eq!(
      collect(load(vec!["b".into(), "c".into()])).await,
      std::slice::from_ref(&second)
    );
  }
  let refresh: Stage<String, Event> = Arc::new(|missing| {
    assert!(missing.is_empty());
    values(vec![event("fresh", 2)])
  });
  let load = cache_loading_sequence(
    Some(Arc::new(move |_| {
      stream_cache_request(cache.clone(), vec![])
    })),
    refresh,
    |id, e| id == &e.id,
  );
  assert_eq!(
    collect(load(vec!["a".into()])).await,
    [event("a", 1), event("fresh", 2)]
  );
  let failure = cache_loading_sequence(
    Some(Arc::new(|_| fail(LoaderError::Saturated))),
    stage,
    |id, e| id == &e.id,
  );
  assert_eq!(
    read(failure(vec![])).next().await,
    Some(Err(LoaderError::Saturated))
  );
  let bad: CacheRequest = Arc::new(|_| fail(LoaderError::Timeout));
  assert_eq!(
    read(unwrap_cache_request(bad, vec![])).next().await,
    Some(Err(LoaderError::Timeout))
  );
}

#[tokio::test]
async fn cache_release_runs_inline_primary_before_the_final_supplement_and_resets_each_time() {
  let calls = Arc::new(AtomicUsize::new(0));
  let cached = calls.clone();
  let load = cache_loading_sequence(
    Some(Arc::new(move |_: Vec<String>| {
      cached.fetch_add(1, Ordering::SeqCst);
      values(vec![
        CacheEmission::Release,
        CacheEmission::Event(event("b", 2)),
      ])
    })),
    Arc::new(|missing| {
      assert_eq!(missing, ["a", "b"]);
      values(vec![event("a", 1)])
    }),
    |key, item| key == &item.id,
  );
  let response = load(vec!["a".into(), "b".into()]);
  assert_eq!(calls.load(Ordering::SeqCst), 0);
  for run in 1..=2 {
    assert_eq!(
      collect(response.clone()).await,
      [event("a", 1), event("b", 2)]
    );
    assert_eq!(calls.load(Ordering::SeqCst), run);
  }
}

#[tokio::test]
async fn cache_adapters_defer_each_format_and_preserve_wire_order_and_errors() {
  let requests = [
    cache_request(|_| event("cached", 1)),
    cache_request(|_| vec![event("cached", 1)]),
    cache_request(|_| values(vec![event("cached", 1)])),
    cache_request(|_| {
      values(vec![
        CacheEmission::Release,
        CacheEmission::Event(event("cached", 1)),
      ])
    }),
    async_cache_request(|_| async { Ok(event("cached", 1)) }),
    async_cache_request(|_| async { Ok(vec![event("cached", 1)]) }),
  ];
  for request in requests {
    let response = make_cache_request(request, vec![]);
    for _ in 0..2 {
      assert_eq!(collect(response.clone()).await, [event("cached", 1)]);
    }
  }
  let calls = Arc::new(AtomicUsize::new(0));
  let used = calls.clone();
  let request = async_cache_request(move |filters| {
    assert_eq!(filters, [Filter::default()]);
    used.fetch_add(1, Ordering::SeqCst);
    async { Err::<Event, _>(LoaderError::Timeout) }
  });
  let source = request(vec![Filter::default()]);
  assert_eq!(calls.load(Ordering::SeqCst), 0);
  assert_eq!(read(source).next().await, Some(Err(LoaderError::Timeout)));
  assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn distinct_filters_omit_only_recent_relay_pairs_and_expire_on_boundary() {
  let msg = |relays: Option<Vec<&str>>| MessageWithRelay {
    value: 1u8,
    relays: relays.map(|v| v.into_iter().map(String::from).collect()),
    force: false,
  };
  let default = msg(None);
  let both = msg(Some(vec!["a", "b"]));
  let added = msg(Some(vec!["a", "c"]));
  let forced = MessageWithRelay {
    force: true,
    ..both.clone()
  };
  let input = vec![
    default.clone(),
    default.clone(),
    both.clone(),
    added,
    both.clone(),
    forced.clone(),
  ];
  let expected = vec![default, both, msg(Some(vec!["c"])), forced];
  let ttl = Duration::from_secs(1);
  assert_eq!(
    collect(distinct_relays(values(input.clone()), u8::to_string, ttl)).await,
    expected
  );
  assert_eq!(
    collect(distinct_relays_batch(
      values(vec![input]),
      u8::to_string,
      ttl
    ))
    .await,
    [expected]
  );
  let source = distinct_timeout(values(vec![1, 1, 2]), u8::to_string, ttl);
  assert_eq!(collect(source.clone()).await, [1, 2]);
  assert!(collect(source.clone()).await.is_empty());
  advance(ttl).await;
  assert_eq!(collect(source).await, [1, 2]);
  assert_eq!(
    collect(complete_on_eose(values(vec![Some(1u8), None, Some(2)]))).await,
    [1]
  );
}

#[tokio::test]
async fn generator_carries_forward_results_switches_and_stops_cleanly() {
  let identity = |n: u8| values(vec![n]);
  let sequence = wrap_generator_function(|base: u8| {
    let mut step = 0;
    move |previous: Vec<u8>| {
      step += 1;
      std::future::ready(Ok(match step {
        1 => Some(values(vec![base, base + 1])),
        2 => Some(values(vec![previous.iter().sum()])),
        _ => None,
      }))
    }
  });
  assert_eq!(
    collect(concat_generator_map(values(vec![1, 3]), sequence.clone())).await,
    [1, 2, 3, 3, 4, 7]
  );
  assert_eq!(
    collect(generator(values(vec![2]), sequence.clone(), true)).await,
    [2, 3, 5]
  );
  assert_eq!(
    collect(switch_generator_map(values(vec![1, 3]), move |input| {
      if input == 1 { never() } else { sequence(input) }
    }))
    .await,
    [3, 4, 7]
  );
  assert_eq!(
    read(generator(fail::<u8>(LoaderError::Timeout), identity, true))
      .next()
      .await,
    Some(Err(LoaderError::Timeout))
  );
  let mut forever = read(generator(values(vec![1u8]), identity, false));
  assert_eq!(forever.next().await, Some(Ok(1)));
  assert!(futures_util::FutureExt::now_or_never(forever.next()).is_none());
}

#[tokio::test]
async fn generator_operators_register_hot_inputs_and_cancel_stalled_inners_on_outer_error() {
  for limit in [1, 32] {
    let mut source = Subject::<usize, LoaderError>::shared();
    let mut stage = Subject::<usize, LoaderError>::shared();
    let input = source.clone().into_cloneable_boxed();
    let active = Arc::new(AtomicUsize::new(0));
    let running = active.clone();
    let hot = stage.clone();
    let project = move |_| {
      running.fetch_add(1, Ordering::SeqCst);
      let counter = running.clone();
      hot
        .clone()
        .do_finally(move || {
          counter.fetch_sub(1, Ordering::SeqCst);
        })
        .into_cloneable_boxed()
    };
    let result = if limit == 1 {
      concat_generator_map(input, project)
    } else {
      generator(input, project, false)
    };
    let output = open(result);
    for i in 0..=limit {
      let _ = source.on_next(i);
    }
    assert_eq!(active.load(Ordering::SeqCst), limit);
    let _ = stage.on_next(5);
    source.on_termination(Termination::Error(LoaderError::Timeout));
    assert_eq!(active.load(Ordering::SeqCst), 0);
    let mut expected = vec![Ok(5); limit];
    expected.push(Err(LoaderError::Timeout));
    assert_eq!(output.collect::<Vec<_>>().await, expected);
  }
}

#[tokio::test]
async fn concat_generator_bounds_pending_work_and_releases_slots_between_subscriptions() {
  for (size, expected) in [(0, None), (4098, Some(Err(LoaderError::Saturated)))] {
    let result = concat_generator_map(values(vec![(); size]), |_| never::<()>());
    for _ in 0..2 {
      assert_eq!(read(result.clone()).next().await, expected);
    }
  }
  let mut hot = Subject::<u8, LoaderError>::shared();
  let stage = hot.clone();
  let output = open(from_generator(move || {
    let mut first = Some(stage.clone().into_cloneable_boxed());
    move |_| std::future::ready(Ok(first.take()))
  }));
  let _ = hot.on_next(8);
  hot.on_termination(Termination::Completed);
  assert_eq!(output.collect::<Vec<_>>().await, [Ok(8)]);
}

#[tokio::test]
async fn unwrap_and_cache_helpers_receive_hot_values_emitted_immediately_after_subscribe() {
  let mut input = Subject::<u8, LoaderError>::shared();
  let mut output = Subject::<u8, LoaderError>::shared();
  let inner = output.clone();
  let stream = open(unwrap(
    Input::Live(input.clone().into_cloneable_boxed()),
    move |n| {
      assert_eq!(n, 1);
      inner.clone().into_cloneable_boxed()
    },
  ));
  let _ = input.on_next(1);
  let _ = input.on_next(2);
  input.on_termination(Termination::Error(LoaderError::Timeout));
  let _ = output.on_next(3);
  output.on_termination(Termination::Completed);
  assert_eq!(stream.collect::<Vec<_>>().await, [Ok(3)]);
  assert_eq!(
    collect(unwrap(Input::Static(42), |n| values(vec![n]))).await,
    [42]
  );

  let mut hot = Subject::<Event, LoaderError>::shared();
  let cached = hot.clone();
  let stream = open(make_cache_request(
    cache_request(move |_| cached.clone().into_cloneable_boxed()),
    vec![],
  ));
  let _ = hot.on_next(event("cached", 42));
  hot.on_termination(Termination::Completed);
  assert_eq!(stream.collect::<Vec<_>>().await, [Ok(event("cached", 42))]);
}

#[tokio::test]
async fn generator_cancels_pending_stages_when_the_last_observer_leaves() {
  use tokio_util::sync::CancellationToken;

  for asynchronous in [false, true] {
    let active = CancellationToken::new();
    let finished = CancellationToken::new();
    let ready = active.clone();
    let done = finished.clone();
    let source = from_generator(move || {
      let mut first = true;
      let ready = ready.clone();
      let done = done.clone();
      move |previous: Vec<u8>| {
        assert!(previous.is_empty());
        let empty = std::mem::take(&mut first);
        let ready = ready.clone();
        let done = done.clone();
        async move {
          if asynchronous {
            tokio::task::yield_now().await;
          }
          Ok(Some(if empty {
            values(vec![])
          } else {
            rx::try_cold(move || {
              let guard = done.clone().drop_guard();
              ready.cancel();
              stream::once(async move {
                let _guard = guard;
                std::future::pending::<Result<u8, LoaderError>>().await
              })
            })
          }))
        }
      }
    });
    let first = open(source.clone());
    let second = open(source);
    active.cancelled().await;
    drop(first);
    settle().await;
    assert!(!finished.is_cancelled());
    drop(second);
    finished.cancelled().await;
  }
}

#[tokio::test]
async fn generator_drops_unfinished_steps_and_limits_retained_values() {
  let starts = Arc::new(AtomicUsize::new(0));
  let started = starts.clone();
  let source = from_generator(move || {
    let started = started.clone();
    move |_: Vec<u8>| {
      let started = started.clone();
      async move {
        tokio::task::yield_now().await;
        started.fetch_add(1, Ordering::SeqCst);
        Ok(Some(never()))
      }
    }
  });
  drop(open(source));
  settle().await;
  assert_eq!(starts.load(Ordering::SeqCst), 0);

  let source = from_generator(|| {
    |_: Vec<u16>| {
      let stage = rx::try_cold(|| {
        stream::iter(0..=4096).then(|n| async move {
          if n % 32 == 0 {
            tokio::task::yield_now().await;
          }
          Ok(n)
        })
      });
      std::future::ready(Ok(Some(stage)))
    }
  });
  let mut result = read(source);
  for n in 0..4096 {
    assert_eq!(result.next().await, Some(Ok(n)));
  }
  assert_eq!(result.next().await, Some(Err(LoaderError::Saturated)));
  assert_eq!(result.next().await, None);
}

fn address(kind: u64, author: &str, id: Option<&str>) -> LoadableAddressPointer {
  LoadableAddressPointer {
    kind,
    pubkey: author.into(),
    identifier: id.map(String::from),
    ..Default::default()
  }
}

fn addressed(p: &LoadableAddressPointer, name: &str, time: u64) -> Event {
  Event {
    kind: p.kind,
    pubkey: p.pubkey.clone(),
    tags: p
      .identifier
      .iter()
      .map(|value| vec!["d".into(), value.clone()])
      .collect(),
    ..event(name, time)
  }
}

#[test]
fn exact_address_groups_prevent_author_identifier_cross_products() {
  let base = [
    address(0, "a", None),
    address(3, "a", None),
    address(0, "b", None),
  ];
  assert_eq!(unique([3, 3, 2, 1, 3]), [3, 2, 1]);
  assert_eq!(group_address_pointers_by_kind(&base)[&0].len(), 2);
  assert_eq!(group_address_pointers_by_pubkey(&base)["a"].len(), 2);
  assert_eq!(
    group_address_pointers_by_pubkey_or_kind(&base[..2]).len(),
    1
  );
  assert_eq!(
    create_filter_from_address_pointers(&base).authors.unwrap(),
    ["a", "b"]
  );
  assert!(
    create_filter_from_address_pointers(&[address(30000, "b", Some("x"))])
      .tags
      .contains_key("#d")
  );
  let pairs = [("a", "x"), ("a", "y"), ("b", "y"), ("c", "z")];
  let mut pointers = base.to_vec();
  pointers.extend(pairs.map(|(key, id)| address(30000, key, Some(id))));
  pointers.push(address(30001, "a", Some("y")));
  let invalid = address(30000, "a", None);
  assert!(!is_loadable_address_pointer(&invalid));
  pointers.push(invalid);
  let filters = create_filters_from_address_pointers(&pointers);
  for author in ["a", "b", "c"] {
    for identifier in ["x", "y", "z"] {
      let target = addressed(&address(30000, author, Some(identifier)), "", 1);
      assert_eq!(
        filters.iter().any(|f| f.matches(&target)),
        pairs.contains(&(author, identifier))
      );
    }
  }
  let inverse =
    [("a", "x"), ("a", "y"), ("b", "x"), ("c", "y")].map(|(a, d)| address(30000, a, Some(d)));
  assert_eq!(create_filters_from_address_pointers(&inverse).len(), 2);
  assert_eq!(create_filters_from_address_pointers(&base).len(), 2);
}

#[test]
fn merging_pointers_unions_normalized_relays_and_honors_any_bypass() {
  let mut a = LoadableEventPointer::from("a");
  a.relays.push("wss://a.test".into());
  let mut b = a.clone();
  b.cache = Some(false);
  assert!(!is_pointer_covered(&a, &b));
  b.relays.push("wss://b.test/".into());
  assert!(is_pointer_covered(&b, &a));
  let merged = consolidate_event_pointers(&[a.clone(), b.clone()]);
  assert_eq!(merged[0].relays, ["wss://a.test/", "wss://b.test/"]);
  assert!(merged[0].bypasses_cache());
  let grouped = group_by_relay(&[a.clone(), b.clone()], &["wss://c.test".into()]);
  assert_eq!(grouped["wss://c.test/"].len(), 2);
  assert_eq!(grouped["wss://b.test/"].len(), 1);
  let untried = group_by_untried_relays(
    &[a.clone(), b.clone()],
    &merged[0].relays,
    Some(&|p| p.relays.clone()),
  );
  assert_eq!(untried.into_values().next().unwrap(), [a.clone()]);
  assert_eq!(
    group_by_untried_relays(&[a.clone(), b.clone()], &merged[0].relays, None).len(),
    1
  );
  let mut p = address(0, "x", None);
  p.relays = a.relays;
  let mut q = p.clone();
  q.relays = b.relays;
  q.cache = Some(false);
  let reverse = consolidate_address_pointers(&[q.clone(), p.clone()]);
  let out = consolidate_address_pointers(&[p.clone(), q, p.clone()]);
  assert_eq!(reverse, out);
  assert_eq!(out.len(), 1);
  assert!(out[0].bypasses_cache());
  assert_eq!(p.relays, ["wss://a.test"]);
  assert_eq!(out[0].relays, merged[0].relays);
  let blank = LoadableEventPointer::from("blank");
  assert_eq!(
    consolidate_event_pointers(&[blank.clone(), blank.clone()]),
    [blank]
  );
  let blank = address(0, "alice", None);
  assert_eq!(
    consolidate_address_pointers(&[blank.clone(), blank.clone()]),
    [blank]
  );
}

#[tokio::test(start_paused = true)]
async fn address_loader_skips_hints_uses_dynamic_lookup_and_retains_each_distinct_version() {
  let mut pointer = address(0, "alice", None);
  pointer.relays.push("wss://hint.test/".into());
  let profile = pointer.clone();
  let pool = move |urls: Vec<String>, filters: Vec<Filter>| {
    assert_eq!(urls, ["wss://lookup.test/"]);
    assert_eq!(filters[0].authors.as_ref().unwrap(), &["alice"]);
    let first = addressed(&profile, "old", 1);
    let next = addressed(&profile, "new", 2);
    values(vec![first.clone(), first, next])
  };
  let loader = create_address_loader(
    pool.clone(),
    AddressLoaderOptions {
      follow_relay_hints: false,
      lookup_relays: values(vec![vec!["wss://lookup.test/".into()]]).into(),
      ..Default::default()
    },
  );
  let expected = [addressed(&pointer, "old", 1), addressed(&pointer, "new", 2)];
  let a = open(loader.load(pointer.clone()));
  let b = open(loader.load(pointer.clone()));
  for stream in [a, b] {
    assert_eq!(stream.try_collect::<Vec<_>>().await.unwrap(), expected);
  }
  let disabled = create_address_loader(
    pool,
    AddressLoaderOptions {
      follow_relay_hints: false,
      ..Default::default()
    },
  );
  assert!(collect(disabled.load(pointer)).await.is_empty());
}

#[tokio::test]
async fn store_loader_reports_saturation_without_terminating_the_missing_event_model() {
  let store = crate::store::EventStore::unverified();
  let mut replies = Subject::<Event, LoaderError>::shared();
  let active = replies.clone();
  let errors = Arc::new(Mutex::new(Vec::new()));
  let recorded = errors.clone();
  let loader = create_event_loader_for_store(
    &store,
    move |_, _| active.clone().into_cloneable_boxed(),
    EventPointerLoaderOptions {
      extra_relays: vec!["wss://relay.test/".into()].into(),
      batch: BatchLoaderOptions {
        buffer_size: 1,
        max_concurrent_batches: 1,
        max_pending_batches: 0,
        ..Default::default()
      },
      on_error: Some(Arc::new(move |error| recorded.lock().push(error))),
      ..Default::default()
    },
  );
  let mut first = rx::latest(store.event("one"));
  assert_eq!(first.next().await, Some(None));
  settle().await;
  let mut second = rx::latest(store.event("two"));
  assert_eq!(second.next().await, Some(None));
  settle().await;
  assert_eq!(*errors.lock(), [LoaderError::Saturated]);
  store.add(event("two", 1));
  assert_eq!(second.next().await, Some(Some(event("two", 1))));
  let _ = replies.on_next(event("one", 2));
  replies.on_termination(Termination::Completed);
  assert_eq!(first.next().await, Some(Some(event("one", 2))));
  assert_eq!(*errors.lock(), [LoaderError::Saturated]);
  loader.stop();
}

#[tokio::test]
async fn capped_relays_retry_only_missing_ids_and_stop_at_five_rounds() {
  let pool = wrap_upstream_pool(|urls: Vec<String>, filters: Vec<Filter>| {
    assert_eq!(urls, ["wss://relay.test/"]);
    let id = &filters[0].ids.as_ref().unwrap()[0];
    values(vec![event(id, 1)])
  });
  let first = collect(make_upstream_request(
    &pool,
    vec!["wss://relay.test/".into()],
    vec![Filter {
      ids: Some(vec!["a".into()]),
      ..Default::default()
    }],
  ))
  .await;
  assert_eq!(first, [event("a", 1)]);
  let pointers: Vec<_> = (0..10)
    .map(|id| LoadableEventPointer::from(id.to_string().as_str()))
    .collect();
  let stage = relay_events_loader(pool.clone(), "wss://relay.test/");
  let outputs = collect(stage(pointers.clone())).await;
  assert_eq!(
    outputs.iter().map(|e| e.id.as_str()).collect::<Vec<_>>(),
    ["0", "1", "2", "3", "4"]
  );
  let stage = relays_events_loader(
    pool.clone(),
    values(vec![vec!["wss://relay.test/".into()]]),
    None,
  );
  assert_eq!(collect(stage(pointers[..2].to_vec())).await.len(), 2);
  let mut hinted = pointers[0].clone();
  hinted.relays = vec!["wss://relay.test".into()];
  assert_eq!(
    collect(relay_hints_events_loader(pool)(vec![hinted])).await,
    [event("0", 1)]
  );
  let stage = event_loading_sequence(vec![
    Arc::new(|_| fail(LoaderError::Timeout)),
    Arc::new(|_| values(vec![event("0", 1)])),
  ]);
  assert_eq!(collect(stage(pointers)).await, [event("0", 1)]);
}

#[tokio::test(start_paused = true)]
async fn event_cache_release_and_hint_failures_only_retry_missing_targets() {
  let store = crate::store::EventStore::unverified();
  let cache: CacheRequest = Arc::new(|filters| {
    assert_eq!(filters[0].ids.as_ref().unwrap(), &["cached", "remote"]);
    values(vec![
      CacheEmission::Event(event("cached", 1)),
      CacheEmission::Release,
    ])
  });
  let mut pointer = LoadableEventPointer::from("remote");
  pointer.relays = vec!["wss://dead.test".into(), "wss://bad.test".into()];
  assert_eq!(
    collect(cache_events_loader(cache.clone())(vec![
      "cached".into(),
      pointer.clone()
    ]))
    .await,
    [event("cached", 1)]
  );
  let pool = |urls: Vec<String>, filters: Vec<Filter>| {
    assert_eq!(filters[0].ids.as_ref().unwrap(), &["remote"]);
    match urls[0].as_str() {
      "wss://dead.test/" => never(),
      "wss://bad.test/" => fail(LoaderError::Request("closed".into())),
      "wss://extra.test/" => values(vec![event("remote", 2), event("remote", 2)]),
      url => panic!("unexpected relay {url}"),
    }
  };
  let loader = create_event_loader(
    pool,
    EventPointerLoaderOptions {
      cache_request: Some(cache),
      event_store: Some(store.clone()),
      extra_relays: vec!["wss://dead.test/".into(), "wss://extra.test/".into()].into(),
      stage_timeout: Duration::from_secs(2),
      ..Default::default()
    },
  );
  let cached = open(loader.load("cached"));
  let remote = open(loader.load(pointer));
  let start = Instant::now();
  assert_eq!(cached.collect::<Vec<_>>().await, [Ok(event("cached", 1))]);
  assert_eq!(remote.collect::<Vec<_>>().await, [Ok(event("remote", 2))]);
  assert!(start.elapsed() >= Duration::from_secs(2));
  assert!(crate::helpers::is_from_cache(
    &store.get_cached_event("cached").unwrap()
  ));
  assert!(store.has_event("remote"));
  assert!(!crate::helpers::is_from_cache(
    &store.get_cached_event("remote").unwrap()
  ));
}

#[tokio::test(start_paused = true)]
async fn address_stages_preserve_versions_and_skip_hints_and_extras_during_lookup() {
  let mut p = address(30000, "a", Some("ID"));
  p.relays = vec!["wss://a.test/".into()];
  let e = addressed(&p, "v1", 1);
  let cached = e.clone();
  let cache: CacheRequest = Arc::new(move |filters| {
    assert!(filters[0].matches(&cached));
    values(vec![CacheEmission::Event(cached.clone())])
  });
  let mut bypass = p.clone();
  bypass.cache = Some(false);
  let fetch = cache_address_pointers_loader(cache);
  assert_eq!(
    collect(fetch(vec![p.clone(), bypass.clone()])).await,
    std::slice::from_ref(&e)
  );
  assert!(collect(fetch(vec![bypass])).await.is_empty());

  let matched = e.clone();
  let pool = wrap_upstream_pool(move |urls: Vec<String>, filters: Vec<Filter>| {
    assert!(filters[0].matches(&matched));
    assert_eq!(urls.len(), 1);
    match urls[0].as_str() {
      "wss://a.test/" => fail(LoaderError::Timeout),
      "wss://b.test/" => values(vec![event("irrelevant", 1)]),
      "wss://c.test/" => values(vec![matched.clone(), matched.clone()]),
      _ => unreachable!(),
    }
  });
  let hints = relay_hints_address_pointers_loader(pool.clone());
  assert!(collect(hints(vec![p.clone()])).await.is_empty());
  let fetch = relays_address_pointers_loader(
    pool.clone(),
    values(vec![vec!["wss://c.test/".to_owned()]]),
    Some(Arc::new(|p| p.relays.clone())),
  );
  let seq = address_pointer_loading_sequence(vec![
    hints,
    fetch,
    Arc::new(|_| panic!("address satisfied")),
  ]);
  assert_eq!(collect(seq(vec![p.clone()])).await, [e.clone(), e.clone()]);
  let loader = create_address_loader(
    pool,
    AddressLoaderOptions {
      extra_relays: vec!["wss://a.test/".into(), "wss://b.test/".into()].into(),
      lookup_relays: vec![
        "wss://b.test/".into(),
        "wss://a.test/".into(),
        "wss://c.test/".into(),
      ]
      .into(),
      deduplicate: false,
      ..Default::default()
    },
  );
  assert_eq!(collect(loader.load(p)).await, [e.clone(), e]);
  assert!(
    collect(loader.load(address(30000, "a", None)))
      .await
      .is_empty()
  );
}

#[tokio::test(start_paused = true)]
async fn unified_loader_bypasses_cache_and_store_loader_populates_the_missing_model() {
  let cache: CacheRequest = Arc::new(|_| panic!("all duplicate pointers bypass the cache"));
  let p = address(0, "alice", None);
  let profile = addressed(&p, "profile", 1);
  let pool = |_: Vec<String>, filters: Vec<Filter>| {
    let events = [
      event("note", 1),
      addressed(&address(0, "alice", None), "profile", 1),
    ];
    values(
      events
        .into_iter()
        .filter(|e| filters[0].matches(e))
        .collect(),
    )
  };
  let loader = create_unified_event_loader(
    pool,
    UnifiedEventLoaderOptions {
      extra_relays: vec!["wss://relay.test/".into()].into(),
      cache_request: Some(cache),
      ..Default::default()
    },
  );
  let mut request = LoadableEventPointer::from("note");
  let a = open(loader.load(request.clone()));
  request.cache = Some(false);
  let b = open(loader.load(request));
  let mut target = p.clone();
  target.cache = Some(false);
  let c = open(loader.load(target));
  assert_eq!(a.collect::<Vec<_>>().await, [Ok(event("note", 1))]);
  assert_eq!(b.collect::<Vec<_>>().await, [Ok(event("note", 1))]);
  assert_eq!(c.collect::<Vec<_>>().await, [Ok(profile.clone())]);
  loader.stop();
  assert!(collect(loader.load(p)).await.is_empty());

  let store = crate::store::EventStore::unverified();
  let installed = create_event_loader_for_store(
    &store,
    pool,
    EventPointerLoaderOptions {
      extra_relays: vec!["wss://relay.test/".into()].into(),
      ..Default::default()
    },
  );
  let mut missing = rx::latest(store.event("note"));
  assert_eq!(missing.next().await, Some(None));
  assert_eq!(missing.next().await, Some(Some(event("note", 1))));
  let mut missing = rx::latest(store.replaceable(0, "alice", None));
  assert_eq!(missing.next().await, Some(None));
  assert_eq!(missing.next().await, Some(Some(profile)));
  assert!(store.has_event("note"));
  installed.stop();
}

fn relation(kind: u64, tag: &str, value: &str) -> Event {
  Event {
    kind,
    tags: vec![vec![tag.into(), value.into()]],
    ..event(&format!("{kind}-{value}"), 1)
  }
}

fn one_at_a_time() -> BatchLoaderOptions {
  BatchLoaderOptions {
    buffer_size: 1,
    ..Default::default()
  }
}

#[tokio::test(start_paused = true)]
async fn tag_value_routes_per_relay_and_skips_duplicate_or_forced_cache_values() {
  let a = TagValuePointer {
    value: "a".into(),
    relays: vec!["wss://a.test/".into()],
    force: false,
  };
  let b = TagValuePointer {
    value: "b".into(),
    relays: vec!["wss://b.test/".into()],
    force: true,
  };
  let both = TagValuePointer {
    relays: vec!["wss://a.test".into(), "wss://b.test/".into()],
    ..a.clone()
  };
  let options = TagValueLoaderOptions {
    kinds: Some(vec![7]),
    authors: Some(vec!["alice".into()]),
    since: Some(0),
    ..Default::default()
  };
  let cache: CacheRequest = Arc::new(|filters| {
    assert_eq!(filters[0].tags["#e"], ["a"]);
    assert_eq!(filters[0].since, Some(0));
    values(vec![
      CacheEmission::Release,
      CacheEmission::Event(relation(7, "e", "a")),
    ])
  });
  let stage = cache_tag_value_loader(cache, "e", options.clone()).unwrap();
  assert!(collect(stage(vec![b.clone()])).await.is_empty());
  assert_eq!(
    collect(stage(vec![a.clone(), a.clone(), b.clone()])).await,
    [relation(7, "e", "a")]
  );
  let calls = Arc::new(Mutex::new(Vec::new()));
  let observed = calls.clone();
  let network = wrap_upstream_pool(move |urls: Vec<String>, filters: Vec<Filter>| {
    assert_eq!(filters[0].since, Some(0));
    assert_eq!(filters[0].authors.as_ref().unwrap(), &["alice"]);
    assert_eq!(filters[0].kinds, Some(vec![7]));
    observed
      .lock()
      .push((urls[0].clone(), filters[0].tags["#e"].clone()));
    values(vec![])
  });
  let stage = relays_tag_value_loader(network, "e", options).unwrap();
  assert!(collect(stage(vec![a, both, b])).await.is_empty());
  assert_eq!(
    calls.lock().as_slice(),
    [
      ("wss://a.test/".into(), vec!["a".into()]),
      ("wss://b.test/".into(), vec!["a".into(), "b".into()]),
    ]
  );
}

#[tokio::test]
async fn forced_and_normal_consumers_share_work_without_losing_relay_provenance() {
  for distinct in [true, false] {
    let store = crate::store::EventStore::unverified();
    let options = TagValueLoaderOptions {
      batch: BatchLoaderOptions {
        buffer_size: 2,
        ..Default::default()
      },
      cache_request: Some(Arc::new(|_| {
        values(vec![
          CacheEmission::Release,
          CacheEmission::Event(relation(7, "e", "a")),
        ])
      })),
      extra_relays: vec!["wss://a.test".into()].into(),
      event_store: Some(store.clone()),
      deduplicate: distinct,
      ..Default::default()
    };
    let loader = create_tag_value_loader(
      |_, _| {
        values(vec![
          relation(7, "e", "a"),
          relation(7, "e", "a"),
          relation(7, "p", "b"),
        ])
      },
      "e",
      options,
    )
    .unwrap();
    let ordinary = open(loader.load("a"));
    let forced = open(loader.load(TagValuePointer {
      value: "a".into(),
      force: true,
      ..Default::default()
    }));
    let ordinary = ordinary.try_collect::<Vec<_>>().await.unwrap();
    let forced = forced.try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(ordinary.len(), if distinct { 1 } else { 3 });
    assert_eq!(forced.len(), if distinct { 1 } else { 2 });
    assert_eq!(ordinary[0], forced[0]);
    assert!(store.has_event("7-a"));
    loader.stop();
  }
}

#[tokio::test(start_paused = true)]
async fn discovery_and_hints_share_slots_without_double_queries_or_hidden_failures() {
  let errors = Arc::new(Mutex::new(Vec::new()));
  let calls = Arc::new(Mutex::new(Vec::new()));
  let observed = calls.clone();
  let log = errors.clone();
  let options = TagValueLoaderOptions {
    batch: BatchLoaderOptions {
      buffer_size: 2,
      ..Default::default()
    },
    extra_relays: Input::Live(values(vec![vec![
      "wss://a.test".into(),
      "wss://b.test".into(),
    ]])),
    relay_concurrency: 1,
    cache_request: Some(Arc::new(|_| fail(LoaderError::Request("cache".into())))),
    request_timeout: Some(Duration::from_secs(2)),
    on_error: Some(Arc::new(move |e, source| log.lock().push((e, source)))),
    ..Default::default()
  };
  let loader = create_tag_value_loader(
    move |urls: Vec<String>, filters: Vec<Filter>| {
      let target = filters[0].tags["#e"][0].clone();
      observed.lock().push((urls[0].clone(), target.clone()));
      if target == "a" {
        never()
      } else {
        values(vec![relation(7, "e", "b")])
      }
    },
    "e",
    options,
  )
  .unwrap();
  let start = Instant::now();
  let a = open(loader.load(TagValuePointer {
    value: "a".into(),
    relays: vec!["wss://a.test".into()],
    ..Default::default()
  }));
  let b = open(loader.load(TagValuePointer {
    value: "b".into(),
    relays: vec!["wss://b.test".into()],
    ..Default::default()
  }));
  assert!(a.collect::<Vec<_>>().await.is_empty());
  assert_eq!(b.collect::<Vec<_>>().await, [Ok(relation(7, "e", "b"))]);
  assert_eq!(
    calls.lock().as_slice(),
    [
      ("wss://a.test/".into(), "a".into()),
      ("wss://b.test/".into(), "b".into()),
      ("wss://b.test/".into(), "a".into()),
      ("wss://a.test/".into(), "b".into()),
    ]
  );
  assert!(start.elapsed() >= Duration::from_secs(4));
  assert_eq!(errors.lock().len(), 3);
  assert!(
    errors
      .lock()
      .iter()
      .any(|(_, s)| *s == TagValueLoaderErrorSource::Cache)
  );
  let log = errors.clone();
  let opts = TagValueLoaderOptions {
    extra_relays: Input::Live(never()),
    on_error: Some(Arc::new(move |e, s| log.lock().push((e, s)))),
    ..Default::default()
  };
  let loader = create_tag_value_loader(|_, _| values(vec![]), "e", opts).unwrap();
  assert!(collect(loader.load("a")).await.is_empty());
  assert_eq!(
    errors.lock().last().unwrap(),
    &(LoaderError::Timeout, TagValueLoaderErrorSource::Routing)
  );
}

#[tokio::test(start_paused = true)]
async fn tag_values_validate_budgets_and_surface_overflow() {
  let pool = wrap_upstream_pool(|_, _| values(vec![]));
  let cache = cache_request(|_| Vec::<Event>::new());
  for opts in [
    TagValueLoaderOptions {
      relay_concurrency: 0,
      ..Default::default()
    },
    TagValueLoaderOptions {
      batch: BatchLoaderOptions {
        max_concurrent_batches: 0,
        ..Default::default()
      },
      ..Default::default()
    },
    TagValueLoaderOptions {
      request_timeout: Some(Duration::ZERO),
      ..Default::default()
    },
    TagValueLoaderOptions {
      request_timeout: Some(Duration::from_secs(3_000_000)),
      ..Default::default()
    },
  ] {
    assert!(create_tag_value_loader(pool.clone(), "e", opts.clone()).is_err());
    assert!(cache_tag_value_loader(cache.clone(), "e", opts.clone()).is_err());
    assert!(relays_tag_value_loader(pool.clone(), "e", opts.clone()).is_err());
    assert!(create_reactions_loader(pool.clone(), opts).is_err());
  }
  let valid = create_tag_value_loader(pool, "e", Default::default()).unwrap();
  assert!(collect(valid.load("e")).await.is_empty());
  let overflow = create_tag_value_loader(
    |_, _| values(vec![]),
    "e",
    TagValueLoaderOptions {
      extra_relays: Input::Live(fail(LoaderError::Saturated)),
      ..Default::default()
    },
  )
  .unwrap();
  assert_eq!(
    read(overflow.load("a")).next().await,
    Some(Err(LoaderError::Saturated))
  );
  let disabled = create_tag_value_loader(
    |_, _| values(vec![]),
    "e",
    TagValueLoaderOptions {
      share_inflight: false,
      request_timeout: None,
      extra_relays: vec!["wss://a.test".into()].into(),
      ..Default::default()
    },
  )
  .unwrap();
  assert!(collect(disabled.load("a")).await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn inflight_tag_joins_respect_extra_relays_cache_bypass_and_request_identity() {
  let calls = Arc::new(Mutex::new(Vec::new()));
  let observed = calls.clone();
  let mut incoming = Subject::<Event, LoaderError>::shared();
  let reply = incoming.clone();
  let loader = create_tag_value_loader(
    move |urls: Vec<String>, filters: Vec<Filter>| {
      observed
        .lock()
        .push((urls[0].clone(), filters[0].tags["#e"].clone()));
      reply.clone().into_cloneable_boxed()
    },
    "e",
    TagValueLoaderOptions {
      batch: BatchLoaderOptions {
        buffer_size: 1,
        ..Default::default()
      },
      extra_relays: vec!["wss://extra.test/".into()].into(),
      ..Default::default()
    },
  )
  .unwrap();
  let mut pointer = TagValuePointer::from("target");
  let first = open(loader.load(pointer.clone()));
  settle().await;
  pointer.relays = vec!["wss://extra.test".into()];
  let late = open(loader.load(pointer.clone()));
  settle().await;
  assert_eq!(calls.lock().len(), 1);
  pointer.relays = vec!["wss://new.test".into()];
  let expanded = open(loader.load(pointer.clone()));
  settle().await;
  assert_eq!(calls.lock().len(), 3);
  pointer.relays.clear();
  pointer.force = true;
  let forced = open(loader.load(pointer.clone()));
  let also_forced = open(loader.load(pointer));
  settle().await;
  assert_eq!(calls.lock().len(), 4);
  let expected = relation(7, "e", "target");
  let _ = incoming.on_next(expected.clone());
  incoming.on_termination(Termination::Completed);
  for mut stream in [first, late, expanded, forced, also_forced] {
    assert_eq!(stream.next().await, Some(Ok(expected.clone())));
    assert_eq!(stream.next().await, None);
  }
}

#[tokio::test(start_paused = true)]
async fn repeated_tag_calls_compact_into_five_batches_of_ten_distinct_targets() {
  let calls = Arc::new(AtomicUsize::new(0));
  let observed = calls.clone();
  let options = TagValueLoaderOptions {
    share_inflight: false,
    extra_relays: vec!["wss://relay.test/".into()].into(),
    ..Default::default()
  };
  let loader = create_tag_value_loader(
    move |_: Vec<String>, filters: Vec<Filter>| {
      observed.fetch_add(1, Ordering::SeqCst);
      assert_eq!(filters[0].tags["#e"].len(), 10);
      values(
        filters[0].tags["#e"]
          .iter()
          .flat_map(|id| vec![relation(7, "e", id); 2])
          .collect(),
      )
    },
    "e",
    options,
  )
  .unwrap();
  let deliveries: Vec<_> = (0..1000)
    .map(|i| open(loader.load((i % 10).to_string().as_str())))
    .collect();
  for (i, output) in deliveries.into_iter().enumerate() {
    assert_eq!(
      output.collect::<Vec<_>>().await,
      [Ok(relation(7, "e", &(i % 10).to_string()))]
    );
  }
  assert_eq!(calls.load(Ordering::SeqCst), 5);
}

#[tokio::test(start_paused = true)]
async fn reaction_and_zap_loaders_route_seen_relays_by_id_or_address() {
  let store = crate::store::EventStore::unverified();
  let note = event("note", 1);
  store.add_from(note.clone(), "wss://seen.test");
  let mut article =
    crate::helpers::CachedEvent::from(addressed(&address(30023, "alice", Some("article")), "A", 1));
  crate::helpers::add_seen_relay(&mut article, "wss://seen.test/");
  let pool = |urls: Vec<String>, filters: Vec<Filter>| {
    assert_eq!(urls, ["wss://seen.test/"]);
    let kind = filters[0].kinds.as_ref().unwrap()[0];
    let (tag, targets) = filters[0].tags.iter().next().unwrap();
    values(vec![relation(kind, &tag[1..], &targets[0])])
  };
  let opts = TagValueLoaderOptions {
    event_store: Some(store.clone()),
    batch: one_at_a_time(),
    ..Default::default()
  };
  let invalid = TagValueLoaderOptions {
    relay_concurrency: 0,
    ..opts.clone()
  };
  assert_eq!(
    create_reactions_loader(pool, invalid.clone()).err(),
    Some(LoaderError::Invalid("relay_concurrency"))
  );
  assert_eq!(
    create_zaps_loader(pool, invalid).err(),
    Some(LoaderError::Invalid("relay_concurrency"))
  );
  for (kind, loader) in [
    (7, create_reactions_loader(pool, opts.clone()).unwrap()),
    (9735, create_zaps_loader(pool, opts).unwrap()),
  ] {
    assert_eq!(
      collect(loader.load(&note, vec![])).await,
      [relation(kind, "e", "note")]
    );
    assert_eq!(
      collect(loader.load_cached(&article, vec![])).await,
      [relation(kind, "a", "30023:alice:article")]
    );
    loader.stop();
  }
  let loader = create_reactions_loader(
    pool,
    TagValueLoaderOptions {
      event_store: Some(store),
      use_seen_relays: false,
      batch: one_at_a_time(),
      ..Default::default()
    },
  )
  .unwrap();
  assert!(
    collect(loader.load_cached(&article, vec![]))
      .await
      .is_empty()
  );
  let quiet = create_tag_value_loader(
    |_, _| fail(LoaderError::Timeout),
    "e",
    TagValueLoaderOptions {
      extra_relays: vec!["wss://failing.test/".into()].into(),
      ..Default::default()
    },
  )
  .unwrap();
  assert!(collect(quiet.load("target")).await.is_empty());
}

#[derive(Default)]
struct IdentityCache {
  loaded: Mutex<Option<Identity>>,
  saved: Mutex<std::collections::HashMap<String, Identity>>,
}

#[async_trait::async_trait]
impl AsyncIdentityCache for IdentityCache {
  async fn load(&self, _: &str) -> Option<Identity> {
    self.loaded.lock().clone()
  }
  async fn save(&self, values: std::collections::HashMap<String, Identity>) {
    *self.saved.lock() = values;
  }
}

fn document() -> DomainIdentityJson {
  DomainIdentityJson {
    names: [
      ("ALICE".into(), "pub".into()),
      ("Bob".into(), "second".into()),
    ]
    .into(),
    relays: [("PUB".into(), vec!["wss://read.test".into()])].into(),
    nip46: Some([("pub".into(), vec!["wss://bunker.test".into()])].into()),
  }
}

#[tokio::test]
async fn identity_json_normalizes_and_coalesces_fetches_while_preserving_expiry() {
  let records = normalize_identity_json(document());
  let all = get_identities_from_json("example.com", &records, 100);
  let alice = &all["alice@example.com"];
  assert_eq!(alice.status, IdentityStatus::Found);
  assert_eq!(alice.pubkey.as_deref(), Some("pub"));
  assert_eq!(alice.relays.as_ref().unwrap(), &["wss://read.test"]);
  assert_eq!(alice.has_nip46, Some(true));
  assert_eq!(alice.nip46_relays.as_ref().unwrap(), &["wss://bunker.test"]);
  assert_eq!(
    get_identity_from_json("eve", "example.com", &records, 100).status,
    IdentityStatus::Missing
  );

  let mut loader = DnsIdentityLoader::new();
  assert_eq!(loader.expiration, 604800);
  assert_eq!(loader.error_expiration, 300);
  let cache = Arc::new(IdentityCache::default());
  loader.cache = Some(cache.clone());
  let starts = Arc::new(AtomicUsize::new(0));
  let seen = starts.clone();
  loader.fetch = Arc::new(move |url| {
    seen.fetch_add(1, Ordering::SeqCst);
    assert_eq!(
      url.as_str(),
      "https://example.com/.well-known/nostr.json?name=alice"
    );
    Box::pin(async {
      tokio::task::yield_now().await;
      Ok(document())
    })
  });
  let (a, b) = tokio::join!(
    loader.request_identity("alice", "example.com"),
    loader.request_identity("alice", "example.com")
  );
  assert_eq!(a, b);
  assert_eq!(a.status, IdentityStatus::Found);
  assert_eq!(cache.saved.lock().len(), 2);
  assert_eq!(loader.identities.lock().len(), 2);
  assert_eq!(loader.get_identity("alice", "example.com"), Some(a.clone()));
  assert_eq!(loader.request_identity("alice", "example.com").await, a);
  assert_eq!(starts.load(Ordering::SeqCst), 1);
  loader.expiration = -1;
  assert_eq!(
    loader.request_identity("alice", "example.com").await.status,
    IdentityStatus::Found
  );
  assert_eq!(starts.load(Ordering::SeqCst), 2);
  loader.expiration = 604800;
  *cache.loaded.lock() = Some(a.clone());
  assert_eq!(loader.load_identity("alice", "example.com").await, a);
  assert_eq!(starts.load(Ordering::SeqCst), 2);
  *cache.loaded.lock() = Some(alice.clone());
  assert_eq!(
    loader.load_identity("alice", "example.com").await.status,
    IdentityStatus::Found
  );
  assert_eq!(starts.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn dns_manual_redirect_policy_and_failures_are_distinct_from_missing_names() {
  let mut loader = DnsIdentityLoader::new();
  let starts = Arc::new(AtomicUsize::new(0));
  let seen = starts.clone();
  loader.fetch = Arc::new(move |url| {
    let count = seen.fetch_add(1, Ordering::SeqCst);
    assert_eq!(
      url.as_str(),
      "https://example.com/.well-known/nostr.json?name=alice%26evil%3Dtrue"
    );
    Box::pin(async move {
      if count == 0 {
        Err("offline".to_owned())
      } else {
        Ok(DomainIdentityJson::default())
      }
    })
  });
  for _ in 0..2 {
    let res = loader
      .request_identity("alice&evil=true", "example.com")
      .await;
    assert_eq!(res.status, IdentityStatus::Error);
    assert_eq!(res.error.as_deref(), Some("offline"));
  }
  assert_eq!(starts.load(Ordering::SeqCst), 1);
  loader.error_expiration = -1;
  for _ in 0..2 {
    assert_eq!(
      loader
        .request_identity("alice&evil=true", "example.com")
        .await
        .status,
      IdentityStatus::Missing
    );
  }
  assert_eq!(starts.load(Ordering::SeqCst), 2);
  for invalid in ["", "ex.com/a", "a@b", "two words", "a:999999"] {
    assert_eq!(
      loader.fetch_identity("_", invalid).await.status,
      IdentityStatus::Error
    );
  }
}

#[tokio::test]
async fn dns_default_transport_checks_http_status_json_and_byte_cap_on_loopback() {
  let url = url::Url::parse("http://127.0.0.1/").unwrap();
  let invalid = reqwest::Client::builder().user_agent("not\na header");
  assert!(super::dns::fetch_json(invalid, url).await.is_err());
  use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
  };
  let loader = DnsIdentityLoader::new();
  for (status, body, extra, expected) in [
    (
      "200 OK",
      r#"{"names":{"alice":"q"}}"#.to_owned(),
      0,
      Some("q"),
    ),
    ("302 Found", "redirect".to_owned(), 0, None),
    ("200 OK", "{".to_owned(), 0, None),
    ("200 OK", "z".repeat(1024 * 1024 + 1), 0, None),
    ("200 OK", "abc".to_owned(), 50, None),
  ] {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = server.local_addr().unwrap();
    let task = tokio::spawn(async move {
      let (mut stream, _) = server.accept().await.unwrap();
      let mut headers = [0; 1024];
      let _ = stream.read(&mut headers).await.unwrap();
      let response = format!(
        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len() + extra
      );
      let _ = stream.write_all(response.as_bytes()).await;
    });
    let result = (loader.fetch)(format!("http://{endpoint}/").parse().unwrap()).await;
    task.await.unwrap();
    if let Some(key) = expected {
      assert_eq!(result.unwrap().names["alice"], key);
    } else {
      assert!(result.is_err());
    }
    assert!(
      (loader.fetch)(format!("http://{endpoint}/").parse().unwrap())
        .await
        .is_err()
    );
  }
}

mod sync_loader;

mod social;
mod tag_values;

mod timeline;

mod count;

mod batching;
mod cache;
mod pointers;

#[tokio::test(start_paused = true)]
async fn loader_facades_expose_composable_helpers_loaders_and_operators() {
  use crate::loaders::{self, helpers, operators};
  let pool =
    helpers::wrap_upstream_pool(|_, _| loaders::values(vec![event("id", 1), event("id", 1)]));
  let loader = loaders::create_event_loader(
    pool,
    loaders::EventPointerLoaderOptions {
      extra_relays: vec!["wss://relay.test/".to_owned()].into(),
      deduplicate: false,
      ..Default::default()
    },
  );
  let input = loader.load("id");
  assert_eq!(collect(input.clone()).await.len(), 2);
  let distinct =
    operators::distinct_timeout(input, |item| item.id.clone(), Duration::from_secs(10));
  assert_eq!(collect(distinct).await, [event("id", 1)]);
}

mod watchdog;
mod wire;

#[tokio::test]
async fn immediate_cache_stage_and_retry_notifications_are_observed_before_the_first_task_poll() {
  let mut hot = Subject::<u8, LoaderError>::shared();
  let active = hot.clone();
  let settled = load_until_settled(
    vec![7],
    move |_| active.clone().into_cloneable_boxed(),
    |n| *n,
    |n| Some(*n),
    5,
  );
  let stream = open(settled);
  let _ = hot.on_next(7);
  hot.on_termination(Termination::Completed);
  assert_eq!(stream.collect::<Vec<_>>().await, [Ok(7)]);
  let mut cache = Subject::<CacheEmission, LoaderError>::shared();
  let active = cache.clone();
  let stage = cache_loading_sequence(
    Some(Arc::new(move |_| active.clone().into_cloneable_boxed())),
    Arc::new(|pending: Vec<&str>| {
      assert!(pending.is_empty());
      values(vec![])
    }),
    |id, event| *id == event.id,
  );
  let stream = open(stage(vec!["stored"]));
  let _ = cache.on_next(CacheEmission::Event(event("stored", 1)));
  cache.on_termination(Termination::Completed);
  assert_eq!(stream.collect::<Vec<_>>().await, [Ok(event("stored", 1))]);

  let mut hot = Subject::<u8, LoaderError>::shared();
  let active = hot.clone();
  let stage = with_stage_timeout(
    Arc::new(move |_: Vec<u8>| active.clone().into_cloneable_boxed()),
    Duration::from_secs(5),
  );
  let stream = open(stage(vec![7]));
  let _ = hot.on_next(7);
  hot.on_termination(Termination::Completed);
  assert_eq!(stream.collect::<Vec<_>>().await, [Ok(7)]);
}

#[tokio::test]
async fn standalone_sync_strategies_observe_immediate_protocol_replies_on_subscribe() {
  let mut hot = Subject::<Event, LoaderError>::shared();
  let active = hot.clone();
  let source = paginated_sync_loader(
    Arc::new(move |_, _, _| active.clone().into_cloneable_boxed()),
    "a",
    Filter::default(),
    Default::default(),
  );
  let stream = open(source);
  let _ = hot.on_next(event("page", 1));
  hot.on_termination(Termination::Completed);
  assert_eq!(stream.collect::<Vec<_>>().await, [Ok(event("page", 1))]);
  let mut hot = Subject::<SyncResult, LoaderError>::shared();
  let active = hot.clone();
  let source = negentropy_loader(
    Arc::new(move |_, _, _| active.clone().into_cloneable_boxed()),
    "a",
    Filter::default(),
    Default::default(),
  );
  let stream = open(source);
  let _ = hot.on_next(event("neg", 1).into());
  hot.on_termination(Termination::Completed);
  assert_eq!(stream.collect::<Vec<_>>().await, [Ok(event("neg", 1))]);
}

#[tokio::test]
async fn public_pointer_and_tag_stages_attach_to_hot_relays_and_caches_on_subscribe() {
  let relay = "wss://hot.test/";
  let mut hot = Subject::<Event, LoaderError>::shared();
  let network = hot.clone();
  let pool = wrap_upstream_pool(move |urls: Vec<String>, _| {
    assert_eq!(urls, [relay]);
    network.clone().into_cloneable_boxed()
  });
  let mut hint = LoadableEventPointer::from("first");
  hint.relays.push(relay.into());
  let hints = relay_hints_events_loader(pool.clone());
  let single = relay_events_loader(pool.clone(), relay);
  let sequence = event_loading_sequence(vec![hints.clone()]);
  let by_tag = relays_tag_value_loader(
    pool,
    "e",
    TagValueLoaderOptions {
      extra_relays: vec![relay.into()].into(),
      ..Default::default()
    },
  )
  .unwrap();

  let cache_source = hot.clone();
  let cache = async_cache_request(move |_| {
    std::future::ready(Ok(cache_source.clone().into_cloneable_boxed()))
  });
  let cached = cache_tag_value_loader(cache, "e", Default::default()).unwrap();
  let target = TagValuePointer::from("target");
  let routes = [
    open(hints(vec![hint.clone()])),
    open(single(vec![LoadableEventPointer::from("first")])),
    open(sequence(vec![hint])),
    open(by_tag(vec![target.clone()])),
    open(cached(vec![target])),
  ];
  let received = Event {
    id: "first".into(),
    ..relation(7, "e", "target")
  };
  let _ = hot.on_next(received.clone());
  hot.on_termination(Termination::Completed);
  for route in routes {
    assert_eq!(route.collect::<Vec<_>>().await, [Ok(received.clone())]);
  }
}
