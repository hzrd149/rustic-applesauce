use super::*;
use crate::rx::{DeliveryError, Observer};
use crate::streams::Capacity;
use futures_util::StreamExt;

#[tokio::test(start_paused = true)]
async fn idle_timeout_resets_only_after_activity_and_forwards_terminal_events() {
  let mut subject = rx::Subject::<u64, &str>::shared();
  let output = idle_timeout(
    subject.clone().into_cloneable_boxed(),
    Duration::from_secs(2),
  );
  let mut values = rx::try_bounded(output, Capacity::new(3).unwrap());
  let (value, _) = tokio::join!(biased;values.next(),async{
    tokio::time::sleep(Duration::from_secs(1)).await;
    let _=subject.on_next(1);
  });
  assert_eq!(value, Some(Ok(1)));
  let start = Instant::now();
  assert_eq!(
    values.next().await,
    Some(Err(DeliveryError::Source(IdleTimeoutError::Timeout)))
  );
  assert!(start.elapsed() >= Duration::from_secs(2));
  let source = rx::try_cold(|| futures_util::stream::iter([Err::<u64, _>("declined")]));
  let failed = idle_timeout(source, Duration::from_secs(5));
  assert_eq!(
    rx::try_bounded(failed, Capacity::new(1).unwrap())
      .next()
      .await,
    Some(Err(DeliveryError::Source(IdleTimeoutError::Source(
      "declined"
    ))))
  );
  let invalid = idle_timeout(rx::of(1), Duration::MAX);
  assert_eq!(
    rx::try_bounded(invalid, Capacity::new(1).unwrap())
      .next()
      .await,
    Some(Err(DeliveryError::Source(
      IdleTimeoutError::InvalidDuration
    )))
  );
  let mut complete = rx::try_bounded(
    idle_timeout(rx::of(5), Duration::from_secs(1)),
    Capacity::new(1).unwrap(),
  );
  assert_eq!(complete.next().await, Some(Ok(5)));
  assert!(complete.next().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn idle_timeout_preserves_large_synchronous_batches_and_supports_immediate_cancellation() {
  let source = idle_timeout(rx::from_iter(0..10_000), Duration::from_millis(100));
  let mut all = rx::try_bounded(source.clone(), Capacity::new(10_000).unwrap());
  for i in 0..10_000 {
    assert_eq!(all.next().await, Some(Ok(i)));
  }
  assert!(all.next().await.is_none());
  let mut first = rx::try_bounded(
    source.take(1).into_cloneable_boxed(),
    Capacity::new(1).unwrap(),
  );
  assert_eq!(first.next().await, Some(Ok(0)));
  assert!(first.next().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn idle_deadlines_are_per_subscriber_and_rearm_after_each_wake() {
  let mut subject = rx::Subject::<u64>::shared();
  let timed = idle_timeout(
    subject.clone().into_cloneable_boxed(),
    Duration::from_millis(100),
  );
  let mut first = rx::try_bounded(timed.clone(), Capacity::new(1).unwrap());
  assert!(futures_util::poll!(first.next()).is_pending());
  tokio::time::sleep(Duration::from_millis(50)).await;
  let mut second = rx::try_bounded(timed.clone(), Capacity::new(1).unwrap());
  assert!(futures_util::poll!(second.next()).is_pending());
  assert_eq!(
    first.next().await,
    Some(Err(DeliveryError::Source(IdleTimeoutError::Timeout)))
  );
  assert!(futures_util::poll!(second.next()).is_pending());
  assert_eq!(
    second.next().await,
    Some(Err(DeliveryError::Source(IdleTimeoutError::Timeout)))
  );
  let mut active = rx::try_bounded(timed, Capacity::new(1).unwrap());
  for i in 0..5 {
    assert!(futures_util::poll!(active.next()).is_pending());
    tokio::time::sleep(Duration::from_millis(80)).await;
    let _ = subject.on_next(i);
    assert_eq!(active.next().await, Some(Ok(i)));
  }
  let now = Instant::now();
  assert_eq!(
    active.next().await,
    Some(Err(DeliveryError::Source(IdleTimeoutError::Timeout)))
  );
  assert!(now.elapsed() >= Duration::from_millis(100));
}
