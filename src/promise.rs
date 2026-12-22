use std::future::{Future, ready};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use futures_util::future::{BoxFuture, FutureExt, Shared};
use parking_lot::Mutex;
use tokio::sync::oneshot;

type Outcome<T, E> = BoxFuture<'static, Result<T, E>>;
type Resolver<T, E> = Arc<Mutex<Option<oneshot::Sender<Outcome<T, E>>>>>;

#[derive(Clone)]
pub struct Deferred<T: Clone, E: Clone = String> {
  sender: Resolver<T, E>,
  result: Shared<Outcome<T, E>>,
}

pub fn create_defer<T, E>() -> Deferred<T, E>
where
  T: Clone + Send + Sync + 'static,
  E: Clone + Send + Sync + 'static,
{
  let (sender, receiver) = oneshot::channel::<Outcome<T, E>>();
  Deferred {
    sender: Arc::new(Mutex::new(Some(sender))),
    result: async move {
      // Every polled handle owns the sender until the first settlement.
      receiver
        .await
        .expect("a pending deferred always has a resolver")
        .await
    }
    .boxed()
    .shared(),
  }
}

impl<T, E> Deferred<T, E>
where
  T: Clone + Send + Sync + 'static,
  E: Clone + Send + Sync + 'static,
{
  pub fn resolve(&self, value: T) -> bool {
    self.resolve_with(ready(Ok(value)))
  }

  pub fn reject(&self, error: E) -> bool {
    self.resolve_with(ready(Err(error)))
  }

  pub fn resolve_with(&self, future: impl Future<Output = Result<T, E>> + Send + 'static) -> bool {
    let sender = self.sender.lock().take();
    sender.is_some_and(|sender| sender.send(future.boxed()).is_ok())
  }
}

impl<T: Clone, E: Clone> Future for Deferred<T, E> {
  type Output = Result<T, E>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    Pin::new(&mut self.result).poll(cx)
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use futures_util::TryFutureExt;

  #[tokio::test]
  async fn deferred_locks_in_the_first_settlement_and_replays_to_each_waiter() {
    let deferred = create_defer::<_, &str>();
    let waiter = deferred.clone().map_ok(|value: &str| value.to_uppercase());
    assert!(deferred.resolve("first"));
    assert!(!deferred.reject("late"));
    assert!(!deferred.resolve("second"));
    assert_eq!(waiter.await, Ok("FIRST".to_owned()));
    assert_eq!(deferred.await, Ok("first"));
    let rejected = create_defer::<(), _>();
    assert!(rejected.reject("failed"));
    assert!(!rejected.reject("too late"));
    assert!(!rejected.resolve(()));
    assert_eq!(rejected.await, Err("failed"));
    let unit: Deferred<()> = create_defer();
    assert!(unit.resolve(()));
    assert_eq!(unit.await, Ok(()));
  }

  #[tokio::test]
  async fn adopted_future_reserves_the_result_before_it_resolves() {
    let d = create_defer::<u8, &str>();
    let pending = tokio::spawn(d.clone());
    tokio::task::yield_now().await;
    assert!(!pending.is_finished());
    let nested = create_defer();
    assert!(d.resolve_with(nested.clone()));
    assert!(!d.resolve(2));
    assert!(nested.resolve(3));
    assert_eq!(pending.await.unwrap(), Ok(3));
    assert_eq!(d.await, Ok(3));
  }
}
