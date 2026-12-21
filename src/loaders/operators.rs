use std::{future::Future, num::NonZeroUsize, sync::Arc, time::Duration};

use futures_util::StreamExt;
use lru::LruCache;
use parking_lot::Mutex;
use tokio::sync::Semaphore;
use tokio::time::Instant;

use super::{Load, LoaderError, read};
use crate::rx::rx_rust::{observer::Event, operators::creating::defer::Defer};
use crate::rx::{self, ObservableExt, Termination};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MessageWithRelay<T> {
  pub value: T,
  pub relays: Option<Vec<String>>,
  pub force: bool,
}

pub type RelayHistory = LruCache<(String, Option<String>), Instant>;

fn history() -> Arc<Mutex<RelayHistory>> {
  Arc::new(Mutex::new(RelayHistory::new(
    NonZeroUsize::new(16_384).expect("positive capacity"),
  )))
}

fn admit(cache: &mut RelayHistory, key: (String, Option<String>), timeout: Duration) -> bool {
  let now = Instant::now();
  if cache
    .get(&key)
    .is_some_and(|last| now.duration_since(*last) < timeout)
  {
    return false;
  }
  cache.put(key, now);
  true
}

pub fn remove_previously_used_relays<T>(
  mut message: MessageWithRelay<T>,
  key: String,
  cache: &mut RelayHistory,
  timeout: Duration,
) -> Option<MessageWithRelay<T>> {
  if message.force {
    return Some(message);
  }
  let keep = match &mut message.relays {
    Some(relays) => {
      relays.retain(|url| admit(cache, (key.clone(), Some(url.clone())), timeout));
      !relays.is_empty()
    }
    None => admit(cache, (key, None), timeout),
  };
  keep.then_some(message)
}

pub fn distinct_relays<T: Send + 'static>(
  source: Load<MessageWithRelay<T>>,
  key: impl Fn(&T) -> String + Send + Sync + 'static,
  timeout: Duration,
) -> Load<MessageWithRelay<T>> {
  let cache = history();
  let key = Arc::new(key);
  source
    .filter_map(move |message| {
      let k = key(&message.value);
      remove_previously_used_relays(message, k, &mut cache.lock(), timeout)
    })
    .into_cloneable_boxed()
}

pub fn distinct_relays_batch<T: Send + 'static>(
  source: Load<Vec<MessageWithRelay<T>>>,
  key: impl Fn(&T) -> String + Send + Sync + 'static,
  timeout: Duration,
) -> Load<Vec<MessageWithRelay<T>>> {
  let cache = history();
  let key = Arc::new(key);
  source
    .map(move |batch| {
      batch
        .into_iter()
        .filter_map(|message| {
          let k = key(&message.value);
          remove_previously_used_relays(message, k, &mut cache.lock(), timeout)
        })
        .collect()
    })
    .into_cloneable_boxed()
}

pub fn distinct_timeout<T: Send + 'static>(
  source: Load<T>,
  key: impl Fn(&T) -> String + Send + Sync + 'static,
  timeout: Duration,
) -> Load<T> {
  let cache = history();
  let key = Arc::new(key);
  source
    .filter(move |event| {
      let k = key(event);
      admit(&mut cache.lock(), (k, None), timeout)
    })
    .into_cloneable_boxed()
}

pub fn complete_on_eose<T: Send + 'static>(source: Load<Option<T>>) -> Load<T> {
  source
    .take_while(Option::is_some)
    .filter_map(std::convert::identity)
    .into_cloneable_boxed()
}

// The next step receives exactly the previous step's emissions. Creating the
// state afresh on subscription gives Rust generators deterministic teardown.
pub fn from_generator<T, G, F>(start: impl Fn() -> G + Send + Sync + 'static) -> Load<T>
where
  T: Clone + Send + Sync + 'static,
  G: FnMut(Vec<T>) -> F + Send + 'static,
  F: Future<Output = Result<Option<Load<T>>, LoaderError>> + Send + 'static,
{
  rx::try_cold(move || {
    let mut next = start();
    rx::primed(async_stream::try_stream! {
      let mut previous = Vec::new();
      while let Some(stage) = next(std::mem::take(&mut previous)).await? {
        let mut stage = read(stage);
        while let Some(item) = stage.next().await {
          let value = item?;
          if previous.len() >= 4096 {
            Err(LoaderError::Saturated)?;
          }
          previous.push(value.clone());
          yield value;
        }
      }
    })
  })
  .share()
  .into_cloneable_boxed()
}

pub fn wrap_generator_function<I, T, G, F>(
  create: impl Fn(I) -> G + Send + Sync + 'static,
) -> impl Fn(I) -> Load<T> + Clone + Send + Sync
where
  I: Clone + Send + Sync + 'static,
  T: Clone + Send + Sync + 'static,
  G: FnMut(Vec<T>) -> F + Send + 'static,
  F: Future<Output = Result<Option<Load<T>>, LoaderError>> + Send + 'static,
{
  let create = Arc::new(create);
  move |input: I| {
    let create = create.clone();
    from_generator(move || create(input.clone()))
  }
}

pub fn concat_generator_map<I: Send + 'static, O: Send + 'static>(
  source: Load<I>,
  create: impl Fn(I) -> Load<O> + Send + Sync + 'static,
) -> Load<O> {
  flatten(source, create, 1, true)
}

pub fn switch_generator_map<I: Send + 'static, O: Send + 'static>(
  source: Load<I>,
  create: impl Fn(I) -> Load<O> + Send + Sync + 'static,
) -> Load<O> {
  rx::switch_map(source, create)
}

pub fn generator<I: Send + 'static, O: Send + 'static>(
  source: Load<I>,
  create: impl Fn(I) -> Load<O> + Send + Sync + 'static,
  should_complete: bool,
) -> Load<O> {
  flatten(source, create, 32, should_complete)
}

fn flatten<I: Send + 'static, O: Send + 'static>(
  source: Load<I>,
  create: impl Fn(I) -> Load<O> + Send + Sync + 'static,
  concurrency: usize,
  should_complete: bool,
) -> Load<O> {
  let create = Arc::new(create);
  let concurrency = NonZeroUsize::new(concurrency).expect("positive generator concurrency");
  rx::defer(move || {
    let create = create.clone();
    let slots = Arc::new(Semaphore::new(4096));
    // Admission bounds flat_map's pending queue. Keep errors on the outer
    // observable so a stalled inner cannot block termination or cleanup.
    let outputs = source
      .clone()
      .materialize()
      .map(move |event| match event {
        Event::Next(input) => match slots.clone().try_acquire_owned() {
          Ok(slot) => Event::Next((input, slot)),
          Err(_) => Event::Termination(Termination::Error(LoaderError::Saturated)),
        },
        Event::Termination(reason) => Event::Termination(reason),
      })
      .dematerialize()
      .flat_map(move |(input, slot)| {
        let create = create.clone();
        Defer::new(move || {
          drop(slot);
          create(input)
        })
      })
      .max_concurrency(concurrency);
    if should_complete {
      outputs.into_cloneable_boxed()
    } else {
      outputs
        .concat(rx::never().with_error_type())
        .into_cloneable_boxed()
    }
  })
}
