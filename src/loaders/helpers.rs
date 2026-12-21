use std::{
  collections::{HashMap, HashSet},
  future::Future,
  hash::Hash,
  sync::Arc,
  time::Duration,
};

use futures_util::{
  StreamExt, TryStreamExt,
  stream::{self, FuturesUnordered},
};
use indexmap::IndexSet;

use super::{
  CacheEmission, CacheRequest, Input, Load, LoadStream, LoaderError, NostrRequest, Stage,
  UpstreamPool, read, timed,
};
use crate::rx::ObservableExt;
use crate::{Event, Filter, rx};

pub use super::batch::{
  BatchLoaderOptions, Covers, InflightOptions, Loader, batch_loader, batch_loader_with_output,
};

pub fn unique<T: Eq + Hash>(items: impl IntoIterator<Item = T>) -> Vec<T> {
  items
    .into_iter()
    .collect::<IndexSet<_>>()
    .into_iter()
    .collect()
}

pub async fn load_async_map<K, T, E, F>(
  entries: impl IntoIterator<Item = (K, F)>,
  timeout: Duration,
) -> HashMap<K, Option<T>>
where
  K: Hash + Eq,
  F: Future<Output = Result<T, E>>,
{
  let mut results = Vec::new();
  let mut pending = FuturesUnordered::new();
  for (key, value) in entries {
    let index = results.len();
    results.push((key, None));
    pending.push(async move { (index, value.await.ok()) });
  }
  if pending.is_empty() {
    return HashMap::new();
  }
  // One deadline for the whole map. Keep each key even if its future never
  // resolves, and drop unfinished futures as soon as the deadline expires.
  let timer = tokio::time::sleep(timeout);
  tokio::pin!(timer);
  loop {
    tokio::select! {
      biased;
      item = pending.next() => match item {
        Some((index, value)) => results[index].1 = value,
        None => break,
      },
      () = &mut timer => break,
    }
  }
  results.into_iter().collect()
}

pub fn make_upstream_request(
  pool: &dyn UpstreamPool,
  relays: Vec<String>,
  filters: Vec<Filter>,
) -> Load<Event> {
  pool.request(relays, filters)
}

pub fn wrap_upstream_pool(pool: impl UpstreamPool) -> NostrRequest {
  Arc::new(pool)
}

pub fn is_cache_event(emission: &CacheEmission) -> bool {
  matches!(emission, CacheEmission::Event(_))
}

pub trait IntoCacheStream {
  fn into_cache_stream(self) -> LoadStream<CacheEmission>;
}

impl IntoCacheStream for Event {
  fn into_cache_stream(self) -> LoadStream<CacheEmission> {
    Box::pin(stream::iter([Ok(CacheEmission::Event(self))]))
  }
}

impl IntoCacheStream for Vec<Event> {
  fn into_cache_stream(self) -> LoadStream<CacheEmission> {
    Box::pin(stream::iter(
      self.into_iter().map(CacheEmission::Event).map(Ok),
    ))
  }
}

impl IntoCacheStream for Load<Event> {
  fn into_cache_stream(self) -> LoadStream<CacheEmission> {
    Box::pin(read(self).map_ok(CacheEmission::Event))
  }
}

impl IntoCacheStream for Load<CacheEmission> {
  fn into_cache_stream(self) -> LoadStream<CacheEmission> {
    read(self)
  }
}

pub fn cache_request<T: IntoCacheStream + 'static>(
  request: impl Fn(Vec<Filter>) -> T + Send + Sync + 'static,
) -> CacheRequest {
  let request = Arc::new(request);
  Arc::new(move |filters| {
    let request = request.clone();
    rx::try_cold(move || rx::primed(request(filters.clone()).into_cache_stream()))
  })
}

pub fn async_cache_request<T, F>(
  request: impl Fn(Vec<Filter>) -> F + Send + Sync + 'static,
) -> CacheRequest
where
  F: Future<Output = Result<T, LoaderError>> + Send + 'static,
  T: IntoCacheStream + Send + 'static,
{
  let request = Arc::new(request);
  Arc::new(move |filters| {
    let request = request.clone();
    rx::try_cold(move || {
      rx::primed(
        stream::once(request(filters.clone()))
          .map_ok(IntoCacheStream::into_cache_stream)
          .try_flatten(),
      )
    })
  })
}

pub fn stream_cache_request(request: CacheRequest, filters: Vec<Filter>) -> Load<CacheEmission> {
  rx::defer(move || request(filters.clone()))
}

pub fn unwrap_cache_request(request: CacheRequest, filters: Vec<Filter>) -> Load<Event> {
  stream_cache_request(request, filters)
    .filter_map(|emission| match emission {
      CacheEmission::Event(event) => Some(event),
      CacheEmission::Release => None,
    })
    .into_cloneable_boxed()
}

pub use unwrap_cache_request as make_cache_request;

pub fn unwrap<T: Clone + Send + Sync + 'static, O: Send + 'static>(
  input: Input<T>,
  next: impl Fn(T) -> Load<O> + Send + Sync + 'static,
) -> Load<O> {
  match input {
    Input::Static(value) => next(value),
    Input::Live(source) => rx::switch_map(source.take(1).into_cloneable_boxed(), next),
  }
}

pub fn with_stage_timeout<I: Clone + Send + Sync + 'static, O: Send + 'static>(
  stage: Stage<I, O>,
  timeout: Duration,
) -> Stage<I, O> {
  if timeout.is_zero() {
    return stage;
  }
  Arc::new(move |inputs| {
    let stage = stage.clone();
    rx::try_cold(move || {
      let source = rx::primed(read(stage(inputs.clone())));
      source.take_until(tokio::time::sleep(timeout))
    })
  })
}

pub fn load_until_settled<I, O, K>(
  targets: Vec<I>,
  load: impl Fn(Vec<I>) -> Load<O> + Send + Sync + 'static,
  target_key: impl Fn(&I) -> K + Send + Sync + 'static,
  output_key: impl Fn(&O) -> Option<K> + Send + Sync + 'static,
  max_rounds: usize,
) -> Load<O>
where
  I: Clone + Send + Sync + 'static,
  O: Send + 'static,
  K: Send + Sync + Hash + Eq + 'static,
{
  let stages = Arc::new((load, target_key, output_key));
  rx::try_cold(move || {
    let mut remaining = targets.clone();
    let stages = stages.clone();
    rx::primed(async_stream::try_stream! {
      let (load, target_key, output_key) = &*stages;
      let mut earlier = HashSet::new();
      for _ in 0..max_rounds.max(1) {
        let count = remaining.len();
        let mut source = read(load(remaining.clone()));
        let mut resolved = HashSet::new();
        while let Some(item) = source.next().await {
          let output = item?;
          if let Some(key) = output_key(&output) {
            if earlier.contains(&key) {
              continue;
            }
            resolved.insert(key);
          }
          yield output;
        }
        earlier.extend(resolved);
        remaining.retain(|target| !earlier.contains(&target_key(target)));
        if remaining.is_empty() || remaining.len() == count {
          break;
        }
      }
    })
  })
}

#[derive(Clone)]
pub(super) struct Arrival {
  pub event: Event,
  pub cache: bool,
}

impl Arrival {
  pub fn relay(event: Event) -> Self {
    Self {
      event,
      cache: false,
    }
  }
  pub fn cache(event: Event) -> Self {
    Self { event, cache: true }
  }
  pub async fn stored(self, store: Option<&crate::store::AsyncEventStore>) -> Option<Self> {
    let Some(store) = store else {
      return Some(self);
    };
    let mut event = crate::helpers::CachedEvent::from(self.event);
    if self.cache {
      crate::helpers::mark_from_cache(&mut event);
    }
    store
      .add_cached(event)
      .await
      .ok()
      .flatten()
      .map(|event| Self {
        event,
        cache: self.cache,
      })
  }
}

pub fn cache_loading_sequence<I: Clone + Send + Sync + 'static>(
  cache: Option<Stage<I, CacheEmission>>,
  primary: Stage<I, Event>,
  matches: impl Fn(&I, &Event) -> bool + Send + Sync + 'static,
) -> Stage<I, Event> {
  let load = load_arrivals(cache, primary, matches);
  Arc::new(move |inputs| {
    load(inputs)
      .map(|arrival| arrival.event)
      .into_cloneable_boxed()
  })
}

pub(super) fn load_arrivals<I: Clone + Send + Sync + 'static>(
  cache: Option<Stage<I, CacheEmission>>,
  primary: Stage<I, Event>,
  matches: impl Fn(&I, &Event) -> bool + Send + Sync + 'static,
) -> Stage<I, Arrival> {
  let Some(cache) = cache else {
    return Arc::new(move |inputs| primary(inputs).map(Arrival::relay).into_cloneable_boxed());
  };
  let matches = Arc::new(matches);
  Arc::new(move |inputs| {
    let cache = cache.clone();
    let primary = primary.clone();
    let matches = matches.clone();
    rx::try_cold(move || {
      let mut pending = inputs.clone();
      let mut cached = read(cache(pending.clone()));
      let matches = matches.clone();
      let primary = primary.clone();
      rx::primed(async_stream::try_stream! {
        let mut released = false;
        let mut ended = false;
        let mut relays: Option<LoadStream<Event>> = None;
        loop {
          // A release starts only the unresolved relay requests. Late cache
          // hits still contribute while those requests own their lifetime.
          if released && relays.is_none() && (ended || pending.is_empty()) {
            break;
          }
          let event = tokio::select! {
            // A synchronous primary subscription runs during release,
            // before the cache can deliver its next supplemental event.
            biased;
            item = async {
              relays.as_mut().expect("active relay stream").next().await
            }, if relays.is_some() => {
              if item.is_none() {
                relays = None;
              }
              item.map(|output| output.map(Arrival::relay))
            }
            item = cached.next(), if !ended => match item {
              Some(Ok(CacheEmission::Event(event))) => Some(Ok(Arrival::cache(event))),
              Some(Err(error @ (LoaderError::Lagged { .. } | LoaderError::Saturated))) => {
                Some(Err(error))
              }
              other => {
                ended = !matches!(other, Some(Ok(CacheEmission::Release)));
                if !released {
                  released = true;
                  relays = Some(read(primary(pending.clone())));
                }
                None
              }
            },
          };
          if let Some(result) = event {
            let value = result?;
            pending.retain(|target| !matches(target, &value.event));
            yield value;
          }
        }
      })
    })
  })
}

pub(super) fn isolated<T: Send + 'static>(
  source: Load<T>,
  timeout: Option<Duration>,
  report: impl Fn(LoaderError) + Send + 'static,
) -> LoadStream<T> {
  Box::pin(async_stream::stream! {
    let mut source = timed(read(source), timeout);
    while let Some(item) = source.next().await {
      match item {
        Ok(value) => yield Ok(value),
        Err(error @ (LoaderError::Lagged { .. } | LoaderError::Saturated)) => {
          yield Err(error);
          break;
        }
        Err(error) => {
          report(error);
          break;
        }
      }
    }
  })
}

pub use super::operators::{MessageWithRelay, RelayHistory, remove_previously_used_relays};

pub use super::pointers::{
  AddressGroup, RelayHints, Tried, consolidate_event_pointers, create_filter_from_address_pointers,
  create_filters_from_address_pointers, group_address_pointers_by_kind,
  group_address_pointers_by_pubkey, group_address_pointers_by_pubkey_or_kind, group_by_relay,
  group_by_untried_relays, is_loadable_address_pointer, is_pointer_covered,
};

pub use super::dns::{
  BaseIdentity, CheckedIdentity, DomainIdentityJson, ErrorIdentity, Identity, IdentityStatus,
  InvalidIdentity, KnownIdentity, MissingIdentity, get_identities_from_json,
  get_identity_from_json, normalize_identity_json,
};
