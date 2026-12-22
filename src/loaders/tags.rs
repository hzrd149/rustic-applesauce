use std::{
  collections::{HashSet, VecDeque},
  sync::Arc,
  time::Duration,
};

use futures_util::{
  StreamExt,
  stream::{self, FuturesUnordered},
};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

use super::{
  BatchLoaderOptions, CacheRequest, Input, Load, LoadStream, Loader, LoaderError, NostrRequest,
  RelayHints, Stage, UpstreamPool, batch_loader,
  helpers::{
    Arrival, InflightOptions, is_pointer_covered, isolated, make_cache_request, unique,
    wrap_upstream_pool,
  },
  read, recent, values,
};
use crate::{
  Event, Filter,
  helpers::{CachedEvent, get_replaceable_address, get_seen_relays, merge_relay_sets},
  rx::{self, ObservableExt},
  store::EventStore,
};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TagValuePointer {
  pub value: String,
  #[serde(default)]
  pub relays: Vec<String>,
  #[serde(default)]
  pub force: bool,
}

impl From<&str> for TagValuePointer {
  fn from(value: &str) -> Self {
    Self {
      value: value.to_owned(),
      ..Default::default()
    }
  }
}

impl RelayHints for TagValuePointer {
  fn relays(&self) -> &[String] {
    &self.relays
  }
  fn bypasses_cache(&self) -> bool {
    self.force
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TagValueLoaderErrorSource {
  Cache,
  Routing,
  Relay(String),
}

pub type TagValueErrorHandler = Arc<dyn Fn(LoaderError, TagValueLoaderErrorSource) + Send + Sync>;

#[derive(Clone)]
pub struct TagValueLoaderOptions {
  pub batch: BatchLoaderOptions,
  pub share_inflight: bool,
  pub relay_concurrency: usize,
  pub request_timeout: Option<Duration>,
  pub kinds: Option<Vec<u64>>,
  pub authors: Option<Vec<String>>,
  pub since: Option<u64>,
  pub cache_request: Option<CacheRequest>,
  pub on_error: Option<TagValueErrorHandler>,
  pub extra_relays: Input<Vec<String>>,
  pub event_store: Option<EventStore>,
  pub deduplicate: bool,
  pub use_seen_relays: bool,
}

impl Default for TagValueLoaderOptions {
  fn default() -> Self {
    Self {
      batch: BatchLoaderOptions::default(),
      share_inflight: true,
      relay_concurrency: 8,
      request_timeout: Some(Duration::from_secs(10)),
      kinds: None,
      authors: None,
      since: None,
      cache_request: None,
      on_error: None,
      extra_relays: Input::default(),
      event_store: None,
      deduplicate: true,
      use_seen_relays: true,
    }
  }
}

impl TagValueLoaderOptions {
  fn validate(&self) -> Result<(), LoaderError> {
    if self.batch.max_concurrent_batches == 0 {
      return Err(LoaderError::Invalid("max_concurrent_batches"));
    }
    if self.relay_concurrency == 0 {
      return Err(LoaderError::Invalid("relay_concurrency"));
    }
    if self
      .request_timeout
      .is_some_and(|d| d.is_zero() || d > Duration::from_millis(i32::MAX as u64))
    {
      return Err(LoaderError::Invalid("request_timeout"));
    }
    Ok(())
  }

  fn filter(&self, name: &str, values: Vec<String>) -> Filter {
    Filter {
      kinds: self.kinds.clone(),
      authors: self.authors.clone(),
      since: self.since,
      tags: [(format!("#{name}"), values)].into(),
      ..Default::default()
    }
  }

  fn isolate<T: Send + 'static>(
    &self,
    source: Load<T>,
    origin: TagValueLoaderErrorSource,
  ) -> LoadStream<T> {
    let report = self.on_error.clone();
    isolated(source, self.request_timeout, move |error| {
      if let Some(report) = &report {
        report(error, origin.clone());
      }
    })
  }
}

pub type TagValueLoader = Loader<TagValuePointer, Event>;
pub type TagValueStage = Stage<TagValuePointer, Event>;

pub fn cache_tag_value_loader(
  request: CacheRequest,
  tag: impl Into<String>,
  options: TagValueLoaderOptions,
) -> Result<TagValueStage, LoaderError> {
  options.validate()?;
  Ok(cache_stage(request, tag.into(), options))
}

fn cache_stage(
  request: CacheRequest,
  tag: String,
  options: TagValueLoaderOptions,
) -> TagValueStage {
  Arc::new(move |pointers| {
    let targets = unique(pointers.into_iter().filter(|p| !p.force).map(|p| p.value));
    if targets.is_empty() {
      return values(vec![]);
    }
    let source = make_cache_request(request.clone(), vec![options.filter(&tag, targets)]);
    let options = options.clone();
    rx::try_cold(move || {
      rx::primed(options.isolate(source.clone(), TagValueLoaderErrorSource::Cache))
    })
  })
}

#[derive(Default)]
struct Requests {
  covered: HashSet<(String, String)>,
  pending: VecDeque<(String, Vec<String>)>,
}

impl Requests {
  fn enqueue(&mut self, pointers: &[TagValuePointer], extras: &[String], hints: bool) {
    let mut groups = IndexMap::<String, Vec<String>>::new();
    for p in pointers {
      let relays = if hints { p.relays() } else { &[] };
      for url in merge_relay_sets(relays.iter().chain(extras)) {
        if self.covered.insert((url.clone(), p.value.clone())) {
          groups.entry(url).or_default().push(p.value.clone());
        }
      }
    }
    self.pending.extend(groups);
  }
}

pub fn relays_tag_value_loader(
  pool: NostrRequest,
  tag: impl Into<String>,
  options: TagValueLoaderOptions,
) -> Result<TagValueStage, LoaderError> {
  options.validate()?;
  Ok(relay_stage(pool, tag.into(), options))
}

fn relay_stage(pool: NostrRequest, tag: String, options: TagValueLoaderOptions) -> TagValueStage {
  Arc::new(move |pointers| {
    let pool = pool.clone();
    let tag = tag.clone();
    let options = options.clone();
    rx::try_cold(move || {
      let pool = pool.clone();
      let tag = tag.clone();
      let pointers = pointers.clone();
      let options = options.clone();
      rx::primed(async_stream::try_stream! {
        let mut requests = Requests::default();
        let mut discovery = match &options.extra_relays {
          Input::Static(urls) => {
            requests.enqueue(&pointers, urls, true);
            None
          }
          Input::Live(source) => {
            requests.enqueue(&pointers, &[], true);
            Some(options.isolate(source.clone(), TagValueLoaderErrorSource::Routing))
          }
        };
        // Discovery and relay streams run concurrently, but all relay requests
        // (including late discoveries) acquire the same finite set of slots.
        let mut active = FuturesUnordered::new();
        loop {
          while active.len() < options.relay_concurrency {
            let Some((url, targets)) = requests.pending.pop_front() else {
              break;
            };
            let source = pool.request(vec![url.clone()], vec![options.filter(&tag, targets)]);
            active.push(
              options
                .isolate(source, TagValueLoaderErrorSource::Relay(url))
                .into_future(),
            );
          }
          if active.is_empty() && discovery.is_none() {
            break;
          }
          let result = tokio::select! {
            item = async {
              discovery.as_mut().expect("pending discovery").next().await
            }, if discovery.is_some() => {
              discovery = None;
              match item {
                Some(Ok(extras)) => {
                  requests.enqueue(&pointers, &extras, false);
                  None
                }
                Some(Err(error)) => Some(Err(error)),
                None => None,
              }
            }
            Some((item, rest)) = active.next(), if !active.is_empty() => {
              if item.is_some() {
                active.push(rest.into_future());
              }
              item
            }
          };
          if let Some(item) = result {
            yield item?;
          }
        }
      })
    })
  })
}

struct Related {
  arrival: Arrival,
  tags: HashSet<String>,
}

fn coverage(options: &TagValueLoaderOptions) -> Option<InflightOptions<TagValuePointer>> {
  let Input::Static(extra) = &options.extra_relays else {
    return None;
  };
  if !options.share_inflight {
    return None;
  }
  let extra = extra.clone();
  Some(InflightOptions::new(
    |pointer: &TagValuePointer| format!("{}{}", u8::from(pointer.force), pointer.value),
    move |running, pointer| {
      let mut covered = running.clone();
      covered.relays.extend_from_slice(&extra);
      is_pointer_covered(&covered, pointer)
    },
  ))
}

pub fn create_tag_value_loader(
  pool: impl UpstreamPool,
  tag: impl Into<String>,
  options: TagValueLoaderOptions,
) -> Result<TagValueLoader, LoaderError> {
  options.validate()?;
  Ok(build_tag_loader(
    wrap_upstream_pool(pool),
    tag.into(),
    options,
  ))
}

fn build_tag_loader(
  pool: NostrRequest,
  tag: String,
  options: TagValueLoaderOptions,
) -> TagValueLoader {
  let primary = relay_stage(pool, tag.clone(), options.clone());
  let cache = options
    .cache_request
    .clone()
    .map(|request| cache_stage(request, tag.clone(), options.clone()));
  let inflight = coverage(&options);
  let distinct = options.deduplicate;
  let merge_sources = distinct && cache.is_some();
  let loader = batch_loader(
    options.batch,
    move |inputs: Vec<TagValuePointer>| {
      let cached = cache.as_ref().map(|load| load(inputs.clone()));
      let relays = primary(inputs);
      let store = options
        .event_store
        .clone()
        .map(crate::store::AsyncEventStore::from);
      let tag = tag.clone();
      rx::try_cold(move || {
        let mut seen = recent();
        let cached =
          read(cached.clone().unwrap_or_else(|| values(Vec::new()))).map(|v| v.map(Arrival::cache));
        let network = read(relays.clone()).map(|v| v.map(Arrival::relay));
        let mut stream = stream::select(cached, network);
        let store = store.clone();
        let tag = tag.clone();
        async_stream::try_stream! {
          while let Some(item) = stream.next().await {
            let Some(arrival) = item?.stored(store.as_ref()).await else {
              continue;
            };
            // Deduplicate each source independently until the per-subscriber
            // force flag has excluded cache-only results.
            if distinct
              && seen
                .put((arrival.cache, arrival.event.id.clone()), ())
                .is_some()
            {
              continue;
            }
            let tags = arrival
              .event
              .tags
              .iter()
              .filter(|t| t.first() == Some(&tag))
              .filter_map(|t| t.get(1).cloned())
              .collect();
            yield Arc::new(Related { arrival, tags });
          }
        }
      })
    },
    |pointer, item: &Arc<Related>| {
      (!pointer.force || !item.arrival.cache) && item.tags.contains(&pointer.value)
    },
    inflight,
  );
  let lookup = loader.clone();
  Loader::new(
    move |pointer: TagValuePointer| {
      // The batch already deduplicates each source. Only subscribers that
      // can receive both cache and relay events need a separate ID history.
      let merge = merge_sources && !pointer.force;
      let source = lookup.load(pointer);
      rx::defer(move || {
        let mut seen = merge.then(recent);
        source
          .clone()
          .filter_map(move |item| {
            let event = &item.arrival.event;
            if seen
              .as_mut()
              .is_some_and(|ids| ids.put(event.id.clone(), ()).is_some())
            {
              return None;
            }
            Some(event.clone())
          })
          .into_cloneable_boxed()
      })
    },
    move || loader.stop(),
  )
}

#[derive(Clone)]
pub struct ReferenceLoader {
  by_event: TagValueLoader,
  by_address: TagValueLoader,
  store: Option<EventStore>,
  use_seen: bool,
}

impl ReferenceLoader {
  pub fn load(&self, event: &Event, mut relays: Vec<String>) -> Load<Event> {
    if self.use_seen
      && let Some(store) = &self.store
    {
      relays.extend(store.get_seen_relays(&event.id));
    }
    let (loader, value) = match get_replaceable_address(event) {
      Some(address) => (&self.by_address, address),
      None => (&self.by_event, event.id.clone()),
    };
    loader.load(TagValuePointer {
      value,
      relays,
      force: false,
    })
  }

  pub fn load_cached(&self, event: &CachedEvent, mut relays: Vec<String>) -> Load<Event> {
    if self.use_seen {
      relays.extend(get_seen_relays(event).into_iter().flatten().cloned());
    }
    self.load(event, relays)
  }

  pub fn stop(&self) {
    self.by_event.stop();
    self.by_address.stop();
  }
}

fn references(
  pool: impl UpstreamPool,
  mut options: TagValueLoaderOptions,
  kind: u64,
) -> Result<ReferenceLoader, LoaderError> {
  let pool = wrap_upstream_pool(pool);
  options.kinds = Some(vec![kind]);
  options.validate()?;
  Ok(ReferenceLoader {
    store: options.event_store.clone(),
    use_seen: options.use_seen_relays,
    by_event: build_tag_loader(pool.clone(), "e".into(), options.clone()),
    by_address: build_tag_loader(pool, "a".into(), options),
  })
}

pub type ReactionsLoader = ReferenceLoader;
pub type ZapsLoader = ReferenceLoader;
pub type ReactionsLoaderOptions = TagValueLoaderOptions;
pub type ZapsLoaderOptions = TagValueLoaderOptions;

pub fn create_reactions_loader(
  pool: impl UpstreamPool,
  options: ReactionsLoaderOptions,
) -> Result<ReactionsLoader, LoaderError> {
  references(pool, options, 7)
}

pub fn create_zaps_loader(
  pool: impl UpstreamPool,
  options: ZapsLoaderOptions,
) -> Result<ZapsLoader, LoaderError> {
  references(pool, options, 9735)
}
