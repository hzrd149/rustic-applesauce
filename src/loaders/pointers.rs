use std::{
  collections::{BTreeSet, HashSet},
  hash::Hash,
  sync::Arc,
  time::Duration,
};

use futures_util::{StreamExt, stream};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

use super::{
  BatchLoaderOptions, CacheRequest, Input, Load, Loader, LoaderError, NostrRequest, Stage,
  UpstreamPool, batch_loader,
  helpers::{
    isolated, load_until_settled, make_cache_request, stream_cache_request, unique, unwrap,
    with_stage_timeout, wrap_upstream_pool,
  },
  read, values,
};
use crate::{
  Event, Filter,
  helpers::{
    AddressPointer, EventPointer, create_replaceable_address, get_replaceable_address,
    get_replaceable_identifier, is_addressable_kind, is_replaceable_kind, merge_relay_sets,
    normalize_url,
  },
  rx,
};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LoadableAddressPointer {
  pub kind: u64,
  pub pubkey: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub identifier: Option<String>,
  #[serde(default, skip_serializing_if = "Vec::is_empty")]
  pub relays: Vec<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub cache: Option<bool>,
}

impl From<AddressPointer> for LoadableAddressPointer {
  fn from(pointer: AddressPointer) -> Self {
    Self {
      kind: pointer.kind,
      pubkey: pointer.pubkey,
      identifier: is_addressable_kind(pointer.kind).then_some(pointer.identifier),
      relays: pointer.relays,
      cache: None,
    }
  }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LoadableEventPointer {
  pub id: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub author: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub kind: Option<u64>,
  #[serde(default, skip_serializing_if = "Vec::is_empty")]
  pub relays: Vec<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub cache: Option<bool>,
}

impl From<EventPointer> for LoadableEventPointer {
  fn from(pointer: EventPointer) -> Self {
    Self {
      id: pointer.id,
      author: pointer.author,
      kind: pointer.kind,
      relays: pointer.relays,
      cache: None,
    }
  }
}

impl From<&str> for LoadableEventPointer {
  fn from(id: &str) -> Self {
    Self {
      id: id.into(),
      ..Self::default()
    }
  }
}

pub trait RelayHints: Clone {
  fn relays(&self) -> &[String];
  fn bypasses_cache(&self) -> bool;
}

impl RelayHints for LoadableEventPointer {
  fn relays(&self) -> &[String] {
    &self.relays
  }
  fn bypasses_cache(&self) -> bool {
    self.cache == Some(false)
  }
}

impl RelayHints for LoadableAddressPointer {
  fn relays(&self) -> &[String] {
    &self.relays
  }
  fn bypasses_cache(&self) -> bool {
    self.cache == Some(false)
  }
}

pub fn group_by_relay<T: RelayHints>(
  pointers: &[T],
  extra_relays: &[String],
) -> IndexMap<String, Vec<T>> {
  let mut groups = IndexMap::<String, Vec<T>>::new();
  for p in pointers {
    for relay in merge_relay_sets(p.relays().iter().chain(extra_relays)) {
      groups.entry(relay).or_default().push(p.clone());
    }
  }
  groups
}

pub type Tried<'a, T> = &'a dyn Fn(&T) -> Vec<String>;
pub type TriedRelays<T> = Arc<dyn Fn(&T) -> Vec<String> + Send + Sync>;

pub fn group_by_untried_relays<T: Clone>(
  pointers: &[T],
  relays: &[String],
  tried: Option<Tried<'_, T>>,
) -> IndexMap<Vec<String>, Vec<T>> {
  let mut groups = IndexMap::<Vec<String>, Vec<T>>::new();
  for p in pointers {
    let prior = tried.map(|get| get(p)).unwrap_or_default();
    let seen: HashSet<_> = prior.iter().filter_map(|s| normalize_url(s).ok()).collect();
    let remaining: Vec<_> = relays
      .iter()
      .filter(|s| !normalize_url(s).is_ok_and(|url| seen.contains(&url)))
      .cloned()
      .collect();
    if !remaining.is_empty() {
      groups.entry(remaining).or_default().push(p.clone());
    }
  }
  groups
}

pub fn is_pointer_covered<T: RelayHints>(running: &T, requested: &T) -> bool {
  if requested.bypasses_cache() && !running.bypasses_cache() {
    return false;
  }
  let covered = merge_relay_sets(running.relays());
  merge_relay_sets(requested.relays())
    .iter()
    .all(|url| covered.contains(url))
}

pub fn create_filter_from_address_pointers(pointers: &[LoadableAddressPointer]) -> Filter {
  let mut filter = Filter {
    kinds: Some(unique(pointers.iter().map(|p| p.kind))),
    authors: Some(unique(pointers.iter().map(|p| p.pubkey.clone()))),
    ..Filter::default()
  };
  let ids = unique(pointers.iter().filter_map(|p| p.identifier.clone()));
  if !ids.is_empty() {
    filter.tags.insert("#d".into(), ids);
  }
  filter
}

pub fn is_loadable_address_pointer(p: &LoadableAddressPointer) -> bool {
  is_replaceable_kind(p.kind) || (is_addressable_kind(p.kind) && p.identifier.is_some())
}

fn group_by_key<T: Clone, K: Eq + Hash>(items: &[T], key: impl Fn(&T) -> K) -> IndexMap<K, Vec<T>> {
  let mut groups = IndexMap::<K, Vec<T>>::new();
  for p in items {
    groups.entry(key(p)).or_default().push(p.clone());
  }
  groups
}

pub fn group_address_pointers_by_kind(
  pointers: &[LoadableAddressPointer],
) -> IndexMap<u64, Vec<LoadableAddressPointer>> {
  group_by_key(pointers, |p| p.kind)
}

pub fn group_address_pointers_by_pubkey(
  pointers: &[LoadableAddressPointer],
) -> IndexMap<String, Vec<LoadableAddressPointer>> {
  group_by_key(pointers, |p| p.pubkey.clone())
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum AddressGroup {
  Kind(u64),
  Pubkey(String),
}

pub fn group_address_pointers_by_pubkey_or_kind(
  pointers: &[LoadableAddressPointer],
) -> IndexMap<AddressGroup, Vec<LoadableAddressPointer>> {
  let kinds = group_address_pointers_by_kind(pointers);
  let authors = group_address_pointers_by_pubkey(pointers);
  if authors.len() < kinds.len() {
    authors
      .into_iter()
      .map(|(author, set)| (AddressGroup::Pubkey(author), set))
      .collect()
  } else {
    kinds
      .into_iter()
      .map(|(kind, set)| (AddressGroup::Kind(kind), set))
      .collect()
  }
}

fn shared_values(pairs: IndexMap<String, BTreeSet<String>>) -> IndexMap<Vec<String>, Vec<String>> {
  // Identifiers may be empty or contain commas. Keep each sorted set as a
  // structural key so ["x,y"] and ["x", "y"] remain distinct.
  let mut grouped = IndexMap::<Vec<_>, Vec<_>>::new();
  for (key, values) in pairs {
    grouped
      .entry(values.into_iter().collect())
      .or_default()
      .push(key);
  }
  grouped
}

pub fn create_filters_from_address_pointers(pointers: &[LoadableAddressPointer]) -> Vec<Filter> {
  let valid = pointers
    .iter()
    .filter(|p| is_loadable_address_pointer(p))
    .cloned();
  let (regular, addresses): (Vec<_>, Vec<_>) = valid.partition(|p| is_replaceable_kind(p.kind));
  let mut filters: Vec<_> = group_address_pointers_by_pubkey_or_kind(&regular)
    .values()
    .map(|set| create_filter_from_address_pointers(set))
    .collect();

  // A single multi-author filter admits the Cartesian product of its authors
  // and identifiers. Group only equal sets, picking the smaller orientation.
  for (kind, group) in group_address_pointers_by_kind(&addresses) {
    let mut by_author = IndexMap::<String, BTreeSet<_>>::new();
    let mut by_id = IndexMap::<String, BTreeSet<_>>::new();
    for p in group {
      let id = p.identifier.expect("loadable addressable pointer");
      by_author
        .entry(p.pubkey.clone())
        .or_default()
        .insert(id.clone());
      by_id.entry(id).or_default().insert(p.pubkey);
    }
    let authors = shared_values(by_author);
    let identifiers = shared_values(by_id);
    let transpose = identifiers.len() < authors.len();
    let groups = if transpose { identifiers } else { authors };
    for (keys, values) in groups {
      let (authors, ids) = if transpose {
        (keys, values)
      } else {
        (values, keys)
      };
      filters.push(Filter {
        kinds: Some(vec![kind]),
        authors: Some(authors),
        tags: [("#d".to_owned(), ids)].into(),
        ..Filter::default()
      });
    }
  }
  filters
}

trait Pointer: RelayHints + Send + Sync + 'static {
  fn key(&self) -> String;
  fn event_key(event: &Event) -> Option<String>;
  fn merge(&mut self, other: &Self);
  fn valid(&self) -> bool;
  fn matches(&self, event: &Event) -> bool;
  fn filters(pointers: &[Self]) -> Vec<Filter>;
}

impl Pointer for LoadableEventPointer {
  fn key(&self) -> String {
    self.id.clone()
  }
  fn event_key(event: &Event) -> Option<String> {
    Some(event.id.clone())
  }
  fn merge(&mut self, other: &Self) {
    if !other.relays.is_empty() {
      self.relays = merge_relay_sets(self.relays.iter().chain(&other.relays));
    }
    if other.bypasses_cache() {
      self.cache = Some(false);
    }
  }
  fn valid(&self) -> bool {
    true
  }
  fn matches(&self, event: &Event) -> bool {
    self.id == event.id
  }
  fn filters(pointers: &[Self]) -> Vec<Filter> {
    vec![Filter {
      ids: Some(pointers.iter().map(Self::key).collect()),
      ..Default::default()
    }]
  }
}

impl Pointer for LoadableAddressPointer {
  fn key(&self) -> String {
    create_replaceable_address(self.kind, &self.pubkey, self.identifier.as_deref())
  }
  fn event_key(event: &Event) -> Option<String> {
    get_replaceable_address(event)
  }
  fn merge(&mut self, other: &Self) {
    if !other.relays.is_empty() {
      self.relays = merge_relay_sets(self.relays.iter().chain(&other.relays));
    }
    if other.bypasses_cache() {
      self.cache = Some(false);
    }
  }
  fn valid(&self) -> bool {
    is_loadable_address_pointer(self)
  }
  fn matches(&self, event: &Event) -> bool {
    self.kind == event.kind
      && self.pubkey == event.pubkey
      && self
        .identifier
        .as_ref()
        .is_none_or(|id| id == get_replaceable_identifier(event))
  }
  fn filters(pointers: &[Self]) -> Vec<Filter> {
    create_filters_from_address_pointers(pointers)
  }
}

fn consolidate<T: Pointer>(pointers: &[T]) -> Vec<T> {
  let mut unique = IndexMap::<String, T>::new();
  for p in pointers {
    unique
      .entry(p.key())
      .and_modify(|prior| prior.merge(p))
      .or_insert_with(|| p.clone());
  }
  unique.into_values().collect()
}

pub fn consolidate_event_pointers(pointers: &[LoadableEventPointer]) -> Vec<LoadableEventPointer> {
  consolidate(pointers)
}

pub fn consolidate_address_pointers(
  pointers: &[LoadableAddressPointer],
) -> Vec<LoadableAddressPointer> {
  consolidate(pointers)
}

pub type EventPointersLoader = Stage<LoadableEventPointer, Event>;
pub type AddressPointersLoader = Stage<LoadableAddressPointer, Event>;
pub type EventPointerLoader = Loader<LoadableEventPointer, Event>;
pub type AddressPointerLoader = Loader<LoadableAddressPointer, Event>;

fn cached<T: Pointer, O: Clone + Send + Sync + 'static>(
  request: CacheRequest,
  make: fn(CacheRequest, Vec<Filter>) -> Load<O>,
) -> Stage<T, O> {
  Arc::new(move |mut pointers| {
    pointers.retain(|p| !p.bypasses_cache());
    if pointers.is_empty() {
      values(vec![])
    } else {
      make(request.clone(), T::filters(&pointers))
    }
  })
}

pub fn cache_events_loader(request: CacheRequest) -> EventPointersLoader {
  cached(request, make_cache_request)
}

pub fn cache_address_pointers_loader(request: CacheRequest) -> AddressPointersLoader {
  cached(request, make_cache_request)
}

fn request_group<T: Pointer>(
  pool: NostrRequest,
  relays: Vec<String>,
  targets: Vec<T>,
) -> Load<Event> {
  load_until_settled(
    targets,
    move |pending| pool.request(relays.clone(), T::filters(&pending)),
    T::key,
    T::event_key,
    5,
  )
}

fn hints<T: Pointer>(pool: NostrRequest) -> Stage<T, Event> {
  Arc::new(move |targets| {
    let pool = pool.clone();
    rx::try_cold(move || {
      let pool = pool.clone();
      rx::primed(
        stream::iter(group_by_relay(&targets, &[]))
          .map(move |(url, group)| {
            isolated(request_group(pool.clone(), vec![url], group), None, |_| {})
          })
          .flatten_unordered(8),
      )
    })
  })
}

pub fn relay_hints_events_loader(request: NostrRequest) -> EventPointersLoader {
  hints(request)
}

pub fn relay_hints_address_pointers_loader(request: NostrRequest) -> AddressPointersLoader {
  hints(request)
}

fn from_relays<T: Pointer>(
  pool: NostrRequest,
  relays: Input<Vec<String>>,
  tried: Option<TriedRelays<T>>,
  skip_extras: Input<Vec<String>>,
) -> Stage<T, Event> {
  Arc::new(move |targets| {
    let pool = pool.clone();
    let relays = relays.clone();
    let tried = tried.clone();
    unwrap(skip_extras.clone(), move |extras| {
      let pool = pool.clone();
      let targets = targets.clone();
      let tried = tried.clone();
      unwrap(relays.clone(), move |list| {
        let prior = |p: &T| {
          let mut previous = extras.clone();
          if let Some(tried) = &tried {
            previous.extend(tried(p));
          }
          previous
        };
        let groups = group_by_untried_relays(&targets, &list, Some(&prior));
        let pool = pool.clone();
        rx::try_cold(move || {
          let pool = pool.clone();
          rx::primed(
            stream::iter(groups.clone())
              .map(move |(urls, group)| read(request_group(pool.clone(), urls, group)))
              .flatten_unordered(8),
          )
        })
      })
    })
  })
}

pub fn relays_events_loader(
  request: NostrRequest,
  relays: impl Into<Input<Vec<String>>>,
  tried: Option<TriedRelays<LoadableEventPointer>>,
) -> EventPointersLoader {
  from_relays(request, relays.into(), tried, Input::default())
}

pub fn relay_events_loader(request: NostrRequest, relay: impl Into<String>) -> EventPointersLoader {
  relays_events_loader(request, vec![relay.into()], None)
}

pub fn relays_address_pointers_loader(
  request: NostrRequest,
  relays: impl Into<Input<Vec<String>>>,
  tried: Option<TriedRelays<LoadableAddressPointer>>,
) -> AddressPointersLoader {
  from_relays(request, relays.into(), tried, Input::default())
}

fn sequence<T: Pointer>(stages: Vec<Stage<T, Event>>) -> Stage<T, Event> {
  Arc::new(move |mut targets| {
    targets.retain(T::valid);
    let targets = consolidate(&targets);
    let stages = stages.clone();
    rx::try_cold(move || {
      let mut remaining = targets.clone();
      let stages = stages.clone();
      rx::primed(async_stream::try_stream! {
        for stage in stages {
          if remaining.is_empty() {
            break;
          }
          let mut source = isolated(stage(remaining.clone()), None, |_| {});
          let mut resolved = HashSet::new();
          while let Some(item) = source.next().await {
            let event = item?;
            if let Some(key) = T::event_key(&event) {
              resolved.insert(key);
            }
            yield event;
          }
          remaining.retain(|p| !resolved.contains(&p.key()));
        }
      })
    })
  })
}

pub fn event_loading_sequence(stages: Vec<EventPointersLoader>) -> EventPointersLoader {
  sequence(stages)
}

pub fn address_pointer_loading_sequence(
  stages: Vec<AddressPointersLoader>,
) -> AddressPointersLoader {
  sequence(stages)
}

#[derive(Clone)]
pub struct EventPointerLoaderOptions {
  pub batch: BatchLoaderOptions,
  pub cache_request: Option<CacheRequest>,
  pub follow_relay_hints: bool,
  pub extra_relays: Input<Vec<String>>,
  pub lookup_relays: Input<Vec<String>>,
  pub stage_timeout: Duration,
  pub event_store: Option<crate::store::EventStore>,
  pub deduplicate: bool,
  pub on_error: Option<Arc<dyn Fn(LoaderError) + Send + Sync>>,
}

impl Default for EventPointerLoaderOptions {
  fn default() -> Self {
    Self {
      batch: BatchLoaderOptions::default(),
      cache_request: None,
      follow_relay_hints: true,
      extra_relays: Input::default(),
      lookup_relays: Input::default(),
      stage_timeout: Duration::from_secs(10),
      event_store: None,
      deduplicate: true,
      on_error: None,
    }
  }
}

pub type AddressLoaderOptions = EventPointerLoaderOptions;
pub type UnifiedEventLoaderOptions = EventPointerLoaderOptions;

fn create_pointer_loader<T: Pointer>(
  pool: NostrRequest,
  options: EventPointerLoaderOptions,
  allow_lookup: bool,
) -> Loader<T, Event> {
  let timeout = options.stage_timeout;
  let mut tried: Option<TriedRelays<T>> = None;
  let mut stages = Vec::new();
  if options.follow_relay_hints {
    stages.push(with_stage_timeout(hints(pool.clone()), timeout));
    tried = Some(Arc::new(|p: &T| p.relays().to_vec()));
  }
  if !matches!(&options.extra_relays, Input::Static(urls) if urls.is_empty()) {
    stages.push(with_stage_timeout(
      from_relays(
        pool.clone(),
        options.extra_relays.clone(),
        tried.clone(),
        Input::default(),
      ),
      timeout,
    ));
  }
  if allow_lookup && !matches!(&options.lookup_relays, Input::Static(urls) if urls.is_empty()) {
    stages.push(with_stage_timeout(
      from_relays(pool, options.lookup_relays, tried, options.extra_relays),
      timeout,
    ));
  }
  let cache = options
    .cache_request
    .map(|request| with_stage_timeout(cached(request, stream_cache_request), timeout));
  let load = super::helpers::load_arrivals(cache, sequence(stages), T::matches);
  batch_loader(
    options.batch,
    move |mut pointers: Vec<T>| {
      pointers.retain(T::valid);
      let source = load(consolidate(&pointers));
      let store = options
        .event_store
        .clone()
        .map(crate::store::AsyncEventStore::from);
      rx::try_cold(move || {
        let mut seen = super::recent();
        let mut stream = read(source.clone());
        let store = store.clone();
        async_stream::try_stream! {
          while let Some(item) = stream.next().await {
            let Some(arrival) = item?.stored(store.as_ref()).await else {
              continue;
            };
            if !options.deduplicate || seen.put(arrival.event.id.clone(), ()).is_none() {
              yield arrival.event;
            }
          }
        }
      })
    },
    T::matches,
    Some(super::InflightOptions::new(T::key, is_pointer_covered)),
  )
}

pub fn create_event_loader(
  pool: impl UpstreamPool,
  options: EventPointerLoaderOptions,
) -> EventPointerLoader {
  create_pointer_loader(wrap_upstream_pool(pool), options, false)
}

pub fn create_address_loader(
  pool: impl UpstreamPool,
  options: AddressLoaderOptions,
) -> AddressPointerLoader {
  create_pointer_loader(wrap_upstream_pool(pool), options, true)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LoadablePointer {
  Event(LoadableEventPointer),
  Address(LoadableAddressPointer),
}

impl From<LoadableAddressPointer> for LoadablePointer {
  fn from(p: LoadableAddressPointer) -> Self {
    Self::Address(p)
  }
}

impl From<LoadableEventPointer> for LoadablePointer {
  fn from(p: LoadableEventPointer) -> Self {
    Self::Event(p)
  }
}

impl From<crate::store::EventLookup> for LoadablePointer {
  fn from(p: crate::store::EventLookup) -> Self {
    match p {
      crate::store::EventLookup::Event(p) => Self::Event(p.into()),
      crate::store::EventLookup::Address(p) => Self::Address(p.into()),
    }
  }
}

pub type UnifiedEventLoader = Loader<LoadablePointer, Event>;

pub fn create_unified_event_loader(
  pool: impl UpstreamPool,
  options: UnifiedEventLoaderOptions,
) -> UnifiedEventLoader {
  let request = wrap_upstream_pool(pool);
  let events: EventPointerLoader = create_pointer_loader(request.clone(), options.clone(), false);
  let addresses: AddressPointerLoader = create_pointer_loader(request, options, true);
  let pair = (events.clone(), addresses.clone());
  Loader::new(
    move |pointer| match pointer {
      LoadablePointer::Event(p) => events.load(p),
      LoadablePointer::Address(p) => addresses.load(p),
    },
    move || {
      pair.0.stop();
      pair.1.stop();
    },
  )
}

pub fn create_event_loader_for_store(
  store: &crate::store::EventStore,
  pool: impl UpstreamPool,
  mut options: UnifiedEventLoaderOptions,
) -> UnifiedEventLoader {
  // The missing-event subscription saves the accepted value. Avoid retaining
  // a strong reference to its owner in a loader installed on that same store.
  options.event_store = None;
  let report = options.on_error.clone();
  let loader = create_unified_event_loader(pool, options);
  let missing = loader.clone();
  store.set_event_loader(move |pointer| {
    let source = missing.load(pointer);
    let report = report.clone();
    rx::cold(move || {
      let report = report.clone();
      read(source.clone()).filter_map(move |item| {
        if let (Err(error), Some(callback)) = (&item, &report) {
          callback(error.clone());
        }
        std::future::ready(item.ok())
      })
    })
  });
  loader
}
