use super::*;

#[tokio::test(start_paused = true)]
async fn async_map_keeps_explicit_nulls_typed_values_and_absent_results_distinct() {
  use serde_json::{Value, json};
  let timeout = Duration::from_millis(10);
  let entries = [
    ("missing", None),
    ("null", Some(Value::Null)),
    ("nested", Some(json!({"nested":{"value":123}}))),
    ("list", Some(json!([1, 2, 3]))),
    ("text", Some(json!("text"))),
    ("number", Some(json!(42))),
    ("boolean", Some(json!(true))),
  ];
  let output: std::collections::HashMap<&str, Option<Option<Value>>> = load_async_map(
    entries.map(|(key, value)| (key, std::future::ready(Ok::<_, ()>(value)))),
    timeout,
  )
  .await;
  assert_eq!(output["missing"], Some(None));
  let value = |key| output[key].as_ref().unwrap().as_ref().unwrap();
  assert!(value("null").is_null());
  assert_eq!(value("nested")["nested"]["value"], 123);
  assert_eq!(value("list"), &json!([1, 2, 3]));
  assert_eq!(value("text").as_str(), Some("text"));
  assert_eq!(value("number").as_i64(), Some(42));
  assert_eq!(value("boolean").as_bool(), Some(true));
}

#[tokio::test(start_paused = true)]
async fn async_map_keeps_every_key_through_rejection_timeout_and_exact_deadlines() {
  let timeout = Duration::from_millis(10);
  let run = |entries: Vec<(&'static str, u64, Result<i32, ()>)>| {
    load_async_map(
      entries.into_iter().map(|(key, delay, result)| {
        (key, async move {
          tokio::time::sleep(Duration::from_millis(delay)).await;
          result
        })
      }),
      timeout,
    )
  };
  for results in [
    run(vec![("a", 20, Ok(1)), ("b", 20, Ok(2))]).await,
    run(vec![("a", 1, Err(())), ("b", 1, Err(()))]).await,
  ] {
    assert_eq!(results.len(), 2);
    assert_eq!(results["a"], None);
    assert_eq!(results["b"], None);
  }
  let results = run(vec![
    ("fast", 1, Ok(1)),
    ("boundary", 10, Ok(2)),
    ("late", 20, Err(())),
  ])
  .await;
  assert_eq!(results["fast"], Some(1));
  assert!(matches!(results["boundary"], None | Some(2)));
  assert_eq!(results["late"], None);
}

#[tokio::test(start_paused = true)]
async fn cancellation_before_or_during_buffering_completes_waiters_without_dispatch() {
  for cancelled_early in [true, false] {
    let options = BatchLoaderOptions::default();
    let signal = options.signal.clone();
    if cancelled_early {
      signal.cancel();
    }
    let loader = batch_loader::<u8, u8>(
      options,
      |_: Vec<u8>| panic!("dispatched a cancelled batch"),
      u8::eq,
      None,
    );
    let mut pending = open(loader.load(1));
    settle().await;
    signal.cancel();
    assert_eq!(pending.next().await, None);
    assert!(collect(loader.load(2)).await.is_empty());
    advance(Duration::from_secs(2)).await;
    settle().await;
  }
}

#[tokio::test]
async fn batch_pressure_preserves_fifo_for_thousands_of_waiters_then_stops_the_queue() {
  let (sender, mut started) = tokio::sync::mpsc::channel(1);
  let loader = batch_loader(
    BatchLoaderOptions {
      buffer_size: 1,
      max_concurrent_batches: 1,
      max_pending_batches: 2200,
      result_capacity: 1,
      ..Default::default()
    },
    move |inputs: Vec<usize>| {
      let subject = Subject::<usize, LoaderError>::shared();
      sender.try_send((inputs, subject.clone())).unwrap();
      subject.into_cloneable_boxed()
    },
    usize::eq,
    None,
  );
  let consumers: Vec<_> = (0usize..2201).map(|id| open(loader.load(id))).collect();
  for id in 0..1101 {
    let (inputs, subject) = started.recv().await.unwrap();
    assert_eq!(inputs, [id]);
    assert!(started.is_empty());
    if id < 1100 {
      subject.on_termination(Termination::Completed);
    } else {
      loader.stop();
    }
  }
  for mut stream in consumers {
    assert_eq!(stream.next().await, None);
  }
  assert!(started.is_empty());
}

#[tokio::test]
async fn batch_output_still_populates_the_store_after_the_last_subscriber_leaves() {
  let mut subject = Subject::<u8, LoaderError>::shared();
  let stored = Arc::new(Mutex::new(Vec::new()));
  let observe = stored.clone();
  let source = subject.clone().into_cloneable_boxed();
  let loader = batch_loader_with_output(
    BatchLoaderOptions {
      buffer_size: 1,
      ..Default::default()
    },
    move |_| source.clone(),
    u8::eq,
    move |input| {
      let observe = observe.clone();
      input
        .map(move |value| {
          observe.lock().push(value);
          value
        })
        .into_cloneable_boxed()
    },
    None,
  );
  let pending = open(loader.load(10));
  settle().await;
  drop(pending);
  settle().await;
  let _ = subject.on_next(10);
  subject.on_termination(Termination::Completed);
  settle().await;
  assert_eq!(stored.lock().as_slice(), [10]);
}

#[tokio::test]
async fn batch_output_branches_see_the_first_synchronous_result_from_one_subscription() {
  let subscriptions = Arc::new(AtomicUsize::new(0));
  let count = subscriptions.clone();
  let loader = crate::loaders::helpers::batch_loader_with_output(
    BatchLoaderOptions {
      buffer_size: 1,
      ..Default::default()
    },
    move |inputs: Vec<u8>| {
      let count = count.clone();
      rx::defer(move || {
        count.fetch_add(1, Ordering::SeqCst);
        values(vec![inputs[0], inputs[0] + 1])
      })
    },
    |_, _| true,
    |input| {
      let other = input.clone().map(|value| value + 10).into_cloneable_boxed();
      rx::merge(vec![input, other])
    },
    None,
  );
  assert_eq!(collect(loader.load(1)).await, [1, 11, 2, 12]);
  assert_eq!(subscriptions.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn upstream_and_output_failures_terminate_only_their_own_batch() {
  let operators = AtomicUsize::new(0);
  let loader = batch_loader_with_output(
    BatchLoaderOptions {
      buffer_size: 1,
      max_concurrent_batches: 1,
      ..Default::default()
    },
    |inputs: Vec<u8>| {
      if inputs == [1] {
        fail(LoaderError::Timeout)
      } else {
        values(inputs)
      }
    },
    u8::eq,
    move |source| {
      if operators.fetch_add(1, Ordering::SeqCst) == 1 {
        fail(LoaderError::Invalid("output"))
      } else {
        source
      }
    },
    None,
  );
  for (input, error) in [
    (1, LoaderError::Timeout),
    (2, LoaderError::Invalid("output")),
  ] {
    let mut load = open(loader.load(input));
    assert_eq!(load.next().await, Some(Err(error)));
    assert_eq!(load.next().await, None);
  }
  assert_eq!(collect(loader.load(3)).await, [3]);
}

#[tokio::test]
async fn a_short_batch_output_keeps_the_warm_request_and_its_slot_until_completion() {
  let (sender, mut started) = tokio::sync::mpsc::channel(2);
  let loader = batch_loader_with_output(
    BatchLoaderOptions {
      buffer_size: 1,
      max_concurrent_batches: 1,
      ..Default::default()
    },
    move |inputs: Vec<u8>| {
      let subject = Subject::<u8, LoaderError>::shared();
      sender.try_send((inputs, subject.clone())).unwrap();
      subject.into_cloneable_boxed()
    },
    u8::eq,
    |source| source.take(1).into_cloneable_boxed(),
    None,
  );
  let mut first = open(loader.load(1));
  let mut next = open(loader.load(2));
  let (inputs, mut active) = started.recv().await.unwrap();
  assert_eq!(inputs, [1]);
  let _ = active.on_next(1);
  assert_eq!(first.next().await, Some(Ok(1)));
  assert_eq!(first.next().await, None);
  settle().await;
  assert!(started.is_empty());
  active.on_termination(Termination::Completed);
  assert_eq!(started.recv().await.unwrap().0, [2]);
  loader.stop();
  assert_eq!(next.next().await, None);
}

#[tokio::test]
async fn late_batch_outputs_release_upstream_slots_but_still_count_toward_capacity() {
  let done = Subject::<u8, LoaderError>::shared();
  let pending = done.clone();
  let loader = batch_loader_with_output(
    BatchLoaderOptions {
      buffer_size: 1,
      max_concurrent_batches: 1,
      max_pending_batches: 1,
      ..Default::default()
    },
    values,
    u8::eq,
    move |source| source.concat(pending.clone()).into_cloneable_boxed(),
    None,
  );
  let mut first = open(loader.load(1));
  assert_eq!(first.next().await, Some(Ok(1)));
  let mut second = open(loader.load(2));
  assert_eq!(second.next().await, Some(Ok(2)));
  assert_eq!(
    read(loader.load(3)).next().await,
    Some(Err(LoaderError::Saturated))
  );
  done.on_termination(Termination::Completed);
  assert_eq!(first.next().await, None);
  assert_eq!(second.next().await, None);
  assert_eq!(collect(loader.load(3)).await, [3]);
}
