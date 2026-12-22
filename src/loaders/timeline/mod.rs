use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use indexmap::IndexMap;

use super::{CacheRequest, Input, Load, LoaderError, NostrRequest, UpstreamPool};
use crate::helpers::{OutboxMap, ProfilePointer, merge_filters};
use crate::relay::{LivenessFailure, RelayLiveness};
use crate::rx::{self, BehaviorSubject, ObservableExt, Rx};
use crate::store::EventStore;
use crate::{Event, Filter};

mod ranges;
mod session;

const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;

pub type TimelineFilterMap = IndexMap<String, Vec<Filter>>;
pub type FilterMap = TimelineFilterMap;
pub type TimelineBlocks = Arc<dyn Fn(Input<TimelineWindow>) -> Load<Event> + Send + Sync>;
pub type TimelineStatusHandler = Arc<dyn Fn(TimelineStatus) + Send + Sync>;
pub type OutboxFilterBuilder = Arc<dyn Fn(&[ProfilePointer]) -> Vec<Filter> + Send + Sync>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct TimelineWindow {
  pub since: u64,
  pub until: u64,
}

impl TimelineWindow {
  pub fn new(since: u64, until: u64) -> Self {
    Self { since, until }
  }

  fn normalize(self, now: u64) -> Result<Self, LoaderError> {
    if self.since > self.until || self.until > MAX_SAFE_INTEGER {
      return Err(LoaderError::Invalid(
        "timeline bounds require finite integer since <= until",
      ));
    }
    Ok(Self {
      since: self.since,
      until: self.until.min(now),
    })
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimelineState {
  Loading,
  Covered,
  Prefetching,
  Incomplete,
  Removed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimelineReason {
  Request,
  Boundary,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimelineStatus {
  pub source: String,
  pub filter: Filter,
  pub window: TimelineWindow,
  pub buffer: TimelineWindow,
  pub state: TimelineState,
  pub reason: Option<TimelineReason>,
  pub error: Option<LoaderError>,
}

pub fn is_timeline_window_covered(window: TimelineWindow, statuses: &[TimelineStatus]) -> bool {
  let mut active = statuses
    .iter()
    .filter(|s| s.state != TimelineState::Removed)
    .peekable();
  active.peek().is_some()
    && active.all(|status| {
      status.window.since <= window.since
        && status.window.until >= window.until
        && matches!(
          status.state,
          TimelineState::Covered | TimelineState::Prefetching
        )
    })
}

pub trait TimelineLivenessTracker: Send + Sync + 'static {
  fn record_success(&self, relay: &str);
  fn record_failure(&self, relay: &str);
  fn record_request_failure(&self, relay: &str, _error: &LoaderError, _started_at: u64) {
    self.record_failure(relay)
  }
  fn now_ms(&self) -> u64 {
    SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .unwrap_or_default()
      .as_millis() as u64
  }
}

impl TimelineLivenessTracker for RelayLiveness {
  fn record_success(&self, relay: &str) {
    self.record_success(relay)
  }
  fn record_failure(&self, relay: &str) {
    self.record_failure(relay)
  }
  fn record_request_failure(&self, relay: &str, error: &LoaderError, started_at: u64) {
    let reason = match error {
      LoaderError::Timeout => LivenessFailure::FirstResponseTimeout,
      LoaderError::Request(_) => LivenessFailure::Connection,
      _ => LivenessFailure::Other,
    };
    self.record_request_failure(relay, reason, Some(started_at))
  }
  fn now_ms(&self) -> u64 {
    self.now_ms()
  }
}

#[derive(Clone)]
pub struct TimelineLoaderOptions {
  pub logger: Option<super::LoaderLog>,
  pub limit: usize,
  pub prefetch: Option<usize>,
  pub retry_delay: Duration,
  pub response_timeout: Duration,
  pub liveness: Option<Arc<dyn TimelineLivenessTracker>>,
  pub on_status: Option<TimelineStatusHandler>,
  pub cache: Option<CacheRequest>,
  pub event_store: Option<EventStore>,
  pub cache_filters: Option<Input<Vec<Filter>>>,
}

pub type CommonTimelineLoaderOptions = TimelineLoaderOptions;
pub type FilterMapTimelineLoaderOptions = TimelineLoaderOptions;

impl Default for TimelineLoaderOptions {
  fn default() -> Self {
    Self {
      limit: 100,
      prefetch: None,
      retry_delay: Duration::from_secs(5),
      response_timeout: Duration::from_secs(10),
      liveness: None,
      logger: None,
      on_status: None,
      cache: None,
      event_store: None,
      cache_filters: None,
    }
  }
}

impl TimelineLoaderOptions {
  fn validate(&self) -> Result<(), LoaderError> {
    if self.limit == 0 || self.limit as u64 > MAX_SAFE_INTEGER {
      return Err(LoaderError::Invalid(
        "timeline limit must be a positive safe integer",
      ));
    }
    if self.prefetch.is_some_and(|n| n as u64 > MAX_SAFE_INTEGER) {
      return Err(LoaderError::Invalid(
        "timeline prefetch must be a safe integer",
      ));
    }
    if self.retry_delay.is_zero() || self.response_timeout.is_zero() {
      return Err(LoaderError::Invalid(
        "timeline retry delay and response timeout must be positive",
      ));
    }
    Ok(())
  }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(from = "Filter")]
pub struct TimelessFilter {
  #[serde(skip_serializing_if = "Option::is_none")]
  pub ids: Option<Vec<String>>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub authors: Option<Vec<String>>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub kinds: Option<Vec<u64>>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub limit: Option<usize>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub search: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub order: Option<String>,
  #[serde(flatten)]
  pub tags: std::collections::HashMap<String, Vec<String>>,
}

impl From<Filter> for TimelessFilter {
  fn from(filter: Filter) -> Self {
    let Filter {
      ids,
      authors,
      kinds,
      limit,
      search,
      order,
      tags,
      ..
    } = filter;
    Self {
      ids,
      authors,
      kinds,
      limit,
      search,
      order,
      tags,
    }
  }
}

impl From<TimelessFilter> for Filter {
  fn from(filter: TimelessFilter) -> Self {
    let TimelessFilter {
      ids,
      authors,
      kinds,
      limit,
      search,
      order,
      tags,
    } = filter;
    Self {
      ids,
      authors,
      kinds,
      limit,
      search,
      order,
      tags,
      ..Default::default()
    }
  }
}

impl From<TimelessFilter> for Input<Vec<Filter>> {
  fn from(filter: TimelessFilter) -> Self {
    Filter::from(filter).into()
  }
}

impl From<Vec<TimelessFilter>> for Input<Vec<Filter>> {
  fn from(filters: Vec<TimelessFilter>) -> Self {
    Self::Static(filters.into_iter().map(Filter::from).collect())
  }
}

impl From<Load<TimelessFilter>> for Input<Vec<Filter>> {
  fn from(source: Load<TimelessFilter>) -> Self {
    Self::Live(
      source
        .map(|filter| vec![Filter::from(filter)])
        .into_cloneable_boxed(),
    )
  }
}

impl From<TimelessFilter> for TimelineOutboxFilter {
  fn from(filter: TimelessFilter) -> Self {
    Filter::from(filter).into()
  }
}

impl From<Filter> for Input<Vec<Filter>> {
  fn from(filter: Filter) -> Self {
    Self::Static(vec![filter])
  }
}

impl From<Load<Filter>> for Input<Vec<Filter>> {
  fn from(source: Load<Filter>) -> Self {
    Self::Live(source.map(|filter| vec![filter]).into_cloneable_boxed())
  }
}

fn one_per_relay(map: crate::helpers::FilterMap) -> TimelineFilterMap {
  map
    .into_iter()
    .map(|(relay, filter)| (relay, vec![filter]))
    .collect()
}

impl From<crate::helpers::FilterMap> for Input<TimelineFilterMap> {
  fn from(map: crate::helpers::FilterMap) -> Self {
    Self::Static(one_per_relay(map))
  }
}

impl From<Load<crate::helpers::FilterMap>> for Input<TimelineFilterMap> {
  fn from(source: Load<crate::helpers::FilterMap>) -> Self {
    Self::Live(source.map(one_per_relay).into_cloneable_boxed())
  }
}

fn mixed_per_relay(map: crate::helpers::FilterMap<crate::helpers::FilterSet>) -> TimelineFilterMap {
  map
    .into_iter()
    .map(|(url, filters)| (url, filters.into()))
    .collect()
}

impl From<crate::helpers::FilterMap<crate::helpers::FilterSet>> for Input<TimelineFilterMap> {
  fn from(map: crate::helpers::FilterMap<crate::helpers::FilterSet>) -> Self {
    Self::Static(mixed_per_relay(map))
  }
}

impl From<Load<crate::helpers::FilterMap<crate::helpers::FilterSet>>> for Input<TimelineFilterMap> {
  fn from(source: Load<crate::helpers::FilterMap<crate::helpers::FilterSet>>) -> Self {
    Self::Live(source.map(mixed_per_relay).into_cloneable_boxed())
  }
}

#[derive(Clone)]
pub enum TimelineOutboxFilter {
  Filter(Box<Filter>),
  Custom(OutboxFilterBuilder),
}

impl From<Filter> for TimelineOutboxFilter {
  fn from(filter: Filter) -> Self {
    Self::Filter(Box::new(filter))
  }
}

impl<F> From<F> for TimelineOutboxFilter
where
  F: Fn(&[ProfilePointer]) -> Vec<Filter> + Send + Sync + 'static,
{
  fn from(builder: F) -> Self {
    Self::Custom(Arc::new(builder))
  }
}

impl TimelineOutboxFilter {
  fn for_users(&self, users: &[ProfilePointer], cache: bool) -> Vec<Filter> {
    match self {
      Self::Custom(make) => make(users),
      Self::Filter(base) => {
        let mut filter = Filter {
          authors: Some(users.iter().map(|p| p.pubkey.clone()).collect()),
          ..Default::default()
        };
        if cache {
          filter = merge_filters(&[(**base).clone(), filter]);
        } else {
          filter = Filter {
            authors: filter.authors,
            ..(**base).clone()
          };
        }
        vec![filter]
      }
    }
  }
}

#[derive(Clone)]
enum Routing {
  Common(Input<Vec<String>>, Input<Vec<Filter>>),
  Map(Input<TimelineFilterMap>),
  Outbox(Input<OutboxMap>, TimelineOutboxFilter),
  Cache(Input<Vec<Filter>>),
}

#[derive(Clone)]
pub struct TimelineLoader {
  pool: Option<NostrRequest>,
  routing: Routing,
  options: TimelineLoaderOptions,
  status: BehaviorSubject<Vec<TimelineStatus>>,
}

impl TimelineLoader {
  fn new(
    pool: Option<NostrRequest>,
    routing: Routing,
    mut options: TimelineLoaderOptions,
  ) -> Result<Self, LoaderError> {
    options.validate()?;
    if options.logger.is_none() {
      let name = if matches!(routing, Routing::Outbox(..)) {
        "outbox-timeline"
      } else {
        "timeline"
      };
      options.logger = Some(super::logging::base(None, name));
    }
    if matches!(routing, Routing::Map(_))
      && options.cache.is_some()
      && options.cache_filters.is_none()
    {
      return Err(LoaderError::Invalid(
        "cache filters are required with a cache",
      ));
    }
    Ok(Self {
      pool,
      routing,
      options,
      status: BehaviorSubject::shared(Vec::new()),
    })
  }

  pub fn status(&self) -> Rx<Vec<TimelineStatus>> {
    self.status.clone().into_cloneable_boxed()
  }

  pub fn load(&self, windows: impl Into<Input<TimelineWindow>>) -> Load<Event> {
    let windows = windows.into();
    let loader = self.clone();
    rx::try_cold(move || session::run(loader.clone(), windows.clone(), true))
      .share()
      .into_cloneable_boxed()
  }

  fn blocks(self) -> TimelineBlocks {
    Arc::new(move |windows| {
      let loader = self.clone();
      rx::try_cold(move || session::run(loader.clone(), windows.clone(), false))
    })
  }
}

pub fn create_timeline_loader(
  pool: impl UpstreamPool,
  relays: impl Into<Input<Vec<String>>>,
  filters: impl Into<Input<Vec<Filter>>>,
  options: TimelineLoaderOptions,
) -> Result<TimelineLoader, LoaderError> {
  TimelineLoader::new(
    Some(Arc::new(pool)),
    Routing::Common(relays.into(), filters.into()),
    options,
  )
}

pub fn create_filter_map_timeline_loader(
  pool: impl UpstreamPool,
  map: impl Into<Input<TimelineFilterMap>>,
  options: TimelineLoaderOptions,
) -> Result<TimelineLoader, LoaderError> {
  TimelineLoader::new(Some(Arc::new(pool)), Routing::Map(map.into()), options)
}

pub fn create_outbox_timeline_loader(
  pool: impl UpstreamPool,
  outboxes: impl Into<Input<OutboxMap>>,
  filter: impl Into<TimelineOutboxFilter>,
  options: TimelineLoaderOptions,
) -> Result<TimelineLoader, LoaderError> {
  TimelineLoader::new(
    Some(Arc::new(pool)),
    Routing::Outbox(outboxes.into(), filter.into()),
    options,
  )
}

pub fn load_blocks_from_cache(
  request: CacheRequest,
  filters: impl Into<Input<Vec<Filter>>>,
  mut options: CommonTimelineLoaderOptions,
) -> Result<TimelineBlocks, LoaderError> {
  options.cache = Some(request);
  TimelineLoader::new(None, Routing::Cache(filters.into()), options).map(TimelineLoader::blocks)
}

pub fn load_blocks_from_relay(
  pool: impl UpstreamPool,
  relay: impl Into<String>,
  filters: impl Into<Input<Vec<Filter>>>,
  options: CommonTimelineLoaderOptions,
) -> Result<TimelineBlocks, LoaderError> {
  load_blocks_from_relays(pool, vec![relay.into()], filters, options)
}

pub fn load_blocks_from_relays(
  pool: impl UpstreamPool,
  relays: Vec<String>,
  filters: impl Into<Input<Vec<Filter>>>,
  mut options: CommonTimelineLoaderOptions,
) -> Result<TimelineBlocks, LoaderError> {
  options.cache = None;
  create_timeline_loader(pool, relays, filters, options).map(TimelineLoader::blocks)
}

pub fn load_blocks_from_filter_map(
  pool: impl UpstreamPool,
  map: impl Into<Input<TimelineFilterMap>>,
  mut options: CommonTimelineLoaderOptions,
) -> Result<TimelineBlocks, LoaderError> {
  options.cache = None;
  create_filter_map_timeline_loader(pool, map, options).map(TimelineLoader::blocks)
}

pub fn load_blocks_from_outbox_map(
  pool: impl UpstreamPool,
  outboxes: impl Into<Input<OutboxMap>>,
  filter: impl Into<TimelineOutboxFilter>,
  mut options: CommonTimelineLoaderOptions,
) -> Result<TimelineBlocks, LoaderError> {
  options.cache = None;
  create_outbox_timeline_loader(pool, outboxes, filter, options).map(TimelineLoader::blocks)
}

pub fn load_blocks_from_outbox_map_cache(
  cache: CacheRequest,
  outboxes: impl Into<Input<OutboxMap>>,
  filter: impl Into<TimelineOutboxFilter>,
  mut options: CommonTimelineLoaderOptions,
) -> Result<TimelineBlocks, LoaderError> {
  options.cache = Some(cache);
  TimelineLoader::new(
    None,
    Routing::Outbox(outboxes.into(), filter.into()),
    options,
  )
  .map(TimelineLoader::blocks)
}
