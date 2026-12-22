use super::*;
use crate::{
  rx,
  streams::{BoxStream, Capacity, StreamError},
};
use futures_util::StreamExt;
use parking_lot::Mutex;
use std::{sync::Arc, time::Duration};

#[derive(Clone)]
struct BatchSource(Vec<Result<CachedEvent, StreamError>>);
impl CacheEventSource for BatchSource {
  fn cache_events(&self) -> BoxStream<Result<CachedEvent, StreamError>> {
    Box::pin(futures_util::stream::iter(self.0.clone()))
  }
}

#[tokio::test]
async fn cache_batches_skip_restored_events_report_lag_and_resume_after_write_errors() {
  let mut restored = CachedEvent::new(event(7));
  mark_from_cache(&mut restored);
  let lag = StreamError::Lagged { missed: 4 };
  let events = BatchSource(vec![
    Ok(event(1).into()),
    Ok(restored),
    Err(lag.clone()),
    Ok(event(2).into()),
    Ok(event(3).into()),
  ]);
  let batches = Arc::new(Mutex::new(Vec::new()));
  let writes = batches.clone();
  let options = CacheBatchOptions {
    max_batch_size: Capacity::new(2).unwrap(),
    ..Default::default()
  };
  let writer = persist_events_to_cache(
    events,
    move |batch| {
      let writes = writes.clone();
      async move {
        let kinds = batch.into_iter().map(|e| e.kind).collect::<Vec<_>>();
        writes.lock().push(kinds);
        if writes.lock().len() == 1 {
          Err("offline")
        } else {
          Ok(())
        }
      }
    },
    options,
  );
  assert!(batches.lock().is_empty());
  let delivered = rx::bounded(writer, Capacity::new(8).unwrap())
    .collect::<Vec<_>>()
    .await;
  assert_eq!(
    delivered,
    [
      Ok(Err(CacheWriteError::Source(lag))),
      Ok(Err(CacheWriteError::Write("offline"))),
      Ok(Ok(1))
    ]
  );
  assert_eq!(*batches.lock(), [vec![1, 2], vec![3]]);
}

#[derive(Clone)]
struct TimedSource;
impl CacheEventSource for TimedSource {
  fn cache_events(&self) -> BoxStream<Result<CachedEvent, StreamError>> {
    Box::pin(async_stream::stream! {
      yield Ok(event(1).into());
      tokio::time::sleep(Duration::from_secs(11)).await;
      yield Ok(event(2).into());
      tokio::time::sleep(Duration::from_secs(6)).await;
    })
  }
}

#[tokio::test(start_paused = true)]
async fn timed_cache_flushes_nonempty_batches_before_completion_and_after_idle_periods() {
  let options = CacheBatchOptions::default();
  assert_eq!(options.batch_time, Duration::from_secs(5));
  assert_eq!(options.max_batch_size.get(), 100);
  let writer = presist_events_to_cache(
    TimedSource,
    |events| async move {
      assert_eq!(events.len(), 1);
      Ok::<(), ()>(())
    },
    options,
  );
  let mut output = rx::bounded(writer, Capacity::new(8).unwrap());
  let start = tokio::time::Instant::now();
  assert_eq!(output.next().await, Some(Ok(Ok(1))));
  assert!(start.elapsed() >= Duration::from_secs(5));
  assert_eq!(output.next().await, Some(Ok(Ok(1))));
  assert_eq!(start.elapsed(), Duration::from_secs(15));
  assert_eq!(output.next().await, None);
}

#[tokio::test(start_paused = true)]
async fn zero_cache_window_flushes_without_spinning_on_an_idle_source() {
  let writer = persist_events_to_cache(
    TimedSource,
    |batch| async move {
      assert_eq!(batch.len(), 1);
      Ok::<(), ()>(())
    },
    CacheBatchOptions {
      batch_time: Duration::ZERO,
      ..Default::default()
    },
  );
  let mut output = rx::bounded(writer, Capacity::new(8).unwrap());
  let start = tokio::time::Instant::now();
  assert_eq!(output.next().await, Some(Ok(Ok(1))));
  assert!(start.elapsed() < Duration::from_secs(1));
  assert_eq!(output.next().await, Some(Ok(Ok(1))));
  assert!((Duration::from_secs(11)..Duration::from_secs(12)).contains(&start.elapsed()));
  assert_eq!(output.next().await, None);
}

#[tokio::test(start_paused = true)]
async fn dropping_a_cache_subscription_stops_the_source_and_discards_an_unflushed_batch() {
  use futures_util::FutureExt;
  use tokio::sync::Notify;
  use tokio_util::sync::CancellationToken;

  #[derive(Clone)]
  struct PendingSource {
    waiting: Arc<Notify>,
    closed: CancellationToken,
  }
  impl CacheEventSource for PendingSource {
    fn cache_events(&self) -> BoxStream<Result<CachedEvent, StreamError>> {
      let waiting = self.waiting.clone();
      let closed = self.closed.clone().drop_guard();
      Box::pin(async_stream::stream! {
        let _guard = closed;
        yield Ok(event(1).into());
        waiting.notify_one();
        std::future::pending::<()>().await;
      })
    }
  }
  let source = PendingSource {
    waiting: Arc::new(Notify::new()),
    closed: CancellationToken::new(),
  };
  let writes = Arc::new(Mutex::new(Vec::new()));
  let observed = writes.clone();
  let writer = persist_events_to_cache(
    source.clone(),
    move |batch| {
      let observed = observed.clone();
      async move {
        observed.lock().push(batch);
        Ok::<(), ()>(())
      }
    },
    CacheBatchOptions::default(),
  );
  let mut output = rx::bounded(writer, Capacity::new(8).unwrap());
  assert!(output.next().now_or_never().is_none());
  tokio::time::timeout(Duration::from_secs(1), source.waiting.notified())
    .await
    .unwrap();
  drop(output);
  tokio::time::timeout(Duration::from_secs(1), source.closed.cancelled())
    .await
    .unwrap();
  tokio::time::advance(Duration::from_secs(20)).await;
  assert!(writes.lock().is_empty());
}

#[tokio::test(start_paused = true)]
async fn cache_writer_captures_hot_inserts_before_its_first_scheduled_poll() {
  use crate::rx::{ObservableExt, Observer, Subject, Termination};
  use futures_util::FutureExt;

  #[derive(Clone)]
  struct Inserts(Subject<CachedEvent>);
  impl CacheEventSource for Inserts {
    fn cache_events(&self) -> BoxStream<Result<CachedEvent, StreamError>> {
      rx::bounded(
        self.0.clone().into_cloneable_boxed(),
        Capacity::new(2).unwrap(),
      )
    }
  }

  let mut source = Subject::<CachedEvent>::shared();
  let writer = persist_events_to_cache(
    Inserts(source.clone()),
    |batch| async move {
      assert_eq!(batch, [event(1), event(2)]);
      Ok::<(), ()>(())
    },
    CacheBatchOptions::default(),
  );
  let mut output = rx::bounded(writer, Capacity::new(1).unwrap());
  let _ = source.on_next(event(0).into());
  let start = tokio::time::Instant::now();
  assert!(output.next().now_or_never().is_none());
  // Do not yield between subscribing and the two hot insert notifications.
  let _ = source.on_next(event(1).into());
  let _ = source.on_next(event(2).into());
  // The writer's first poll occurs four seconds into the initial window.
  tokio::time::advance(Duration::from_secs(4)).await;
  assert_eq!(
    tokio::time::timeout(Duration::from_secs(2), output.next())
      .await
      .unwrap(),
    Some(Ok(Ok(2)))
  );
  assert_eq!(start.elapsed(), Duration::from_secs(5));
  source.on_termination(Termination::Completed);
  assert_eq!(output.next().await, None);
}
