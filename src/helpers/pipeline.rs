use super::{CachedEvent, PRESERVE_EVENT_SYMBOLS, Tags};
use futures_util::future::BoxFuture;
use std::sync::Arc;

pub fn identity<T>(value: T) -> T {
  value
}
pub fn skip<T>() -> fn(T) -> T {
  identity
}

pub type AsyncOperation<T, E> = Arc<dyn Fn(T) -> BoxFuture<'static, Result<T, E>> + Send + Sync>;

pub fn operation<T, E>(
  step: impl Fn(T) -> BoxFuture<'static, Result<T, E>> + Send + Sync + 'static,
) -> AsyncOperation<T, E> {
  Arc::new(step)
}

pub async fn pipe<T, E>(mut input: T, steps: &[AsyncOperation<T, E>]) -> Result<T, E> {
  for step in steps {
    input = step(input).await?;
  }
  Ok(input)
}

pub fn pipe_from_async_array<E: Send + 'static>(
  steps: Vec<AsyncOperation<CachedEvent, E>>,
  preserve: &[&'static str],
) -> AsyncOperation<CachedEvent, E> {
  let steps = Arc::new(steps);
  let preserve = Arc::new(preserve.to_vec());
  operation(move |mut event: CachedEvent| {
    let steps = steps.clone();
    let preserve = preserve.clone();
    Box::pin(async move {
      for step in steps.iter() {
        let kind = event.kind;
        let cache = event.cache().clone();
        event = step(event).await?;
        // A kind-changing operation creates a distinct envelope. Copying an
        // old rumor's memo into its seal would conflate two different events.
        if event.kind == kind {
          event.cache_mut().copy_missing(&cache, &preserve);
        }
      }
      Ok(event)
    })
  })
}

pub fn event_pipe<E: Send + 'static>(
  steps: Vec<Option<AsyncOperation<CachedEvent, E>>>,
) -> AsyncOperation<CachedEvent, E> {
  pipe_from_async_array(
    steps.into_iter().flatten().collect(),
    PRESERVE_EVENT_SYMBOLS,
  )
}

pub fn tag_pipe<E: Send + 'static>(
  steps: Vec<Option<AsyncOperation<Tags, E>>>,
) -> AsyncOperation<Tags, E> {
  let steps = Arc::new(steps.into_iter().flatten().collect::<Vec<_>>());
  operation(move |tags| {
    let steps = steps.clone();
    Box::pin(async move { pipe(tags, &steps).await })
  })
}
