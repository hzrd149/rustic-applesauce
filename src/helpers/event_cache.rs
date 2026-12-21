use super::{CachedEvent, is_from_cache};
use crate::{
  Event,
  rx::{self, Rx},
  streams::{BoxStream, Capacity, StreamError},
};
use futures_util::StreamExt;
use std::{sync::Arc, time::Duration};
use tokio::time::{Instant, sleep};

pub trait CacheEventSource: Clone + Send + Sync + 'static {
  fn cache_events(&self) -> BoxStream<Result<CachedEvent, StreamError>>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CacheBatchOptions {
  pub batch_time: Duration,
  pub max_batch_size: Capacity,
}

impl Default for CacheBatchOptions {
  fn default() -> Self {
    Self {
      batch_time: Duration::from_secs(5),
      max_batch_size: Capacity::new(100).expect("positive batch size"),
    }
  }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum CacheWriteError<E> {
  #[error(transparent)]
  Source(#[from] StreamError),
  #[error("event cache write failed: {0}")]
  Write(E),
}

// RxJS bufferTime keeps the same window boundaries through empty intervals.
// Align a newly nonempty batch without waking the runtime on every idle tick.
fn remaining_window(period: Duration, overdue: Duration) -> Duration {
  if period.is_zero() {
    return period;
  }
  let nanos = overdue.as_nanos() % period.as_nanos();
  period
    - Duration::new(
      (nanos / 1_000_000_000) as u64,
      (nanos % 1_000_000_000) as u32,
    )
}

// Writes are serialized. An overloaded writer observes bounded source lag
// explicitly, while a failed batch leaves the subscription able to resume.
pub fn persist_events_to_cache<S, W, F, E>(
  source: S,
  write: W,
  options: CacheBatchOptions,
) -> Rx<Result<usize, CacheWriteError<E>>>
where
  S: CacheEventSource,
  W: Fn(Vec<Event>) -> F + Send + Sync + 'static,
  F: Future<Output = Result<(), E>> + Send + 'static,
  E: Send + 'static,
{
  let write = Arc::new(write);
  rx::cold(move || {
    // Hot inserts can arrive as soon as subscribe returns. Attach and start
    // the first window now, before Tokio gets to poll the writer task.
    let mut input = rx::primed(source.cache_events());
    let timer = sleep(options.batch_time);
    let write = write.clone();
    async_stream::stream! {
      let mut batch = Vec::new();
      tokio::pin!(timer);
      loop {
        let next = tokio::select! {
          biased;
          _ = &mut timer, if !batch.is_empty() => None,
          next = input.next() => Some(next),
        };
        let complete = matches!(next, Some(None));
        match next {
          Some(Some(Ok(event))) => {
            if is_from_cache(&event) {
              continue;
            }
            let now = Instant::now();
            if batch.is_empty() && timer.deadline() <= now {
              let remaining = remaining_window(options.batch_time, now - timer.deadline());
              timer.set(sleep(remaining));
            }
            batch.push(event.into_event());
            if batch.len() < options.max_batch_size.get() {
              continue;
            }
          }
          Some(Some(Err(error))) => {
            yield Err(CacheWriteError::Source(error));
            continue;
          }
          _ => {}
        }
        let count = batch.len();
        if count > 0 {
          timer.set(sleep(options.batch_time));
          let result = write(std::mem::take(&mut batch)).await;
          yield result.map(|()| count).map_err(CacheWriteError::Write);
        }
        if complete {
          break;
        }
      }
    }
  })
}

pub use persist_events_to_cache as presist_events_to_cache;
