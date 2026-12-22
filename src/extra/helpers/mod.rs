use crate::rx::{self, ObservableExt, Rx};
use parking_lot::Mutex;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum IdleTimeoutError<E> {
  #[error("idle timeout must not exceed 2147483647 milliseconds")]
  InvalidDuration,
  #[error("stream idle timeout")]
  Timeout,
  #[error("{0}")]
  Source(E),
}

pub fn idle_timeout<T: Send + 'static, E: Send + 'static>(
  source: Rx<T, E>,
  delay: Duration,
) -> Rx<T, IdleTimeoutError<E>> {
  if delay > Duration::from_millis(i32::MAX as u64) {
    return rx::try_cold(|| futures_util::stream::iter([Err(IdleTimeoutError::InvalidDuration)]));
  }
  rx::defer(move || {
    let deadline = Arc::new(Mutex::new(Instant::now() + delay));
    let active = deadline.clone();
    let values = source
      .clone()
      .do_before_next(move |_| *active.lock() = Instant::now() + delay)
      .map_err(IdleTimeoutError::Source)
      .into_cloneable_boxed();
    // Synchronous cache batches flow directly to their observer. Reuse one
    // timer and only reset it when a wake discovers intervening activity.
    let expired = rx::try_cold(move || {
      let deadline = deadline.clone();
      futures_util::stream::once(async move {
        let timer = tokio::time::sleep_until(*deadline.lock());
        tokio::pin!(timer);
        loop {
          (&mut timer).await;
          let next = *deadline.lock();
          if Instant::now() >= next {
            return Err::<(), _>(IdleTimeoutError::Timeout);
          }
          timer.as_mut().reset(next);
        }
      })
    });
    rx::take_until(values, expired)
  })
}

#[cfg(test)]
mod tests;
