use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Weak};
use std::time::Duration;

use futures_util::StreamExt;
use indexmap::IndexMap;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use super::{
  CountCache, CountCacheRecord, CountRandom, CountRelayPool, CountRelayStatus, CountRetention,
  CountScheduleOptions, CountScheduler, CountSchedulerOptions, CountSchedulerStatus,
  cache::{Persistent, Stored},
  create_count_scheduler, validate_count_timeout,
};
use crate::helpers::{get_replaceable_address, merge_relay_sets};
use crate::loaders::{Input, LoaderError, LoaderLog, deadline, logging, read};
use crate::logger::LogValue;
use crate::rx::{
  self, BehaviorSubject, ChainableObservable, ObservableExt, Observer, ReplaySubject, Rx, Subject,
  Subscription, Termination, rx_rust::operators::creating::defer::Defer,
};
use crate::streams::BoxStream;
use crate::{Event, Filter};

pub type CountList<T> = Input<Vec<T>>;
pub type CountFilters = Arc<dyn Fn(&CountTarget) -> Option<Vec<Filter>> + Send + Sync>;
pub type CountLifetime = Arc<dyn Fn(&CountFreshnessContext) -> Option<Duration> + Send + Sync>;
pub type CountObserver = Arc<dyn Fn(CountDiagnostic) + Send + Sync>;

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct CountTarget {
  pub id: String,
  pub created_at: u64,
  pub kind: u64,
  pub address: Option<String>,
}

impl CountTarget {
  fn identity(&self) -> String {
    match self.address.as_deref().filter(|a| !a.is_empty()) {
      Some(address) => format!("a:{address}"),
      None => format!("e:{}", self.id),
    }
  }
}

impl From<&Event> for CountTarget {
  fn from(event: &Event) -> Self {
    Self {
      id: event.id.clone(),
      created_at: event.created_at,
      kind: event.kind,
      address: get_replaceable_address(event),
    }
  }
}

#[derive(Clone)]
pub struct CountMetric {
  pub id: String,
  pub filters: CountFilters,
}

impl CountMetric {
  pub fn new(
    id: impl Into<String>,
    filters: impl Fn(&CountTarget) -> Option<Vec<Filter>> + Send + Sync + 'static,
  ) -> Self {
    Self {
      id: id.into(),
      filters: Arc::new(filters),
    }
  }
}

fn references(kind: u64, tag: &str, value: &str) -> Vec<Filter> {
  vec![Filter {
    kinds: Some(vec![kind]),
    tags: [(tag.to_owned(), vec![value.to_owned()])]
      .into_iter()
      .collect(),
    ..Default::default()
  }]
}

pub static REACTION_COUNT_METRIC: LazyLock<CountMetric> = LazyLock::new(|| {
  CountMetric::new("reactions:v1", |target| {
    target
      .address
      .as_deref()
      .is_none_or(str::is_empty)
      .then(|| references(7, "#e", &target.id))
  })
});

pub static LEGACY_REFERENCE_COUNT_METRIC: LazyLock<CountMetric> = LazyLock::new(|| {
  CountMetric::new("legacy-references:v1", |target| {
    target
      .address
      .as_deref()
      .is_none_or(str::is_empty)
      .then(|| references(1, "#e", &target.id))
  })
});

pub static ROOT_COMMENT_COUNT_METRIC: LazyLock<CountMetric> = LazyLock::new(|| {
  CountMetric::new("root-comments:v1", |target| {
    Some(match target.address.as_deref().filter(|a| !a.is_empty()) {
      Some(address) => references(1111, "#A", address),
      None => references(1111, "#E", &target.id),
    })
  })
});

#[derive(Clone)]
pub struct CountQuery {
  pub target: CountTarget,
  pub metric: CountMetric,
}

type Key = (String, String);

impl CountQuery {
  fn key(&self) -> Key {
    (self.target.identity(), self.metric.id.clone())
  }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct CountOrigin {
  pub relay: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CountState {
  pub value: Option<u64>,
  #[serde(default)]
  pub fresh: bool,
  #[serde(default)]
  pub refreshing: bool,
  pub origin: Option<CountOrigin>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub approximate: Option<bool>,
  pub observed_at: Option<u64>,
  #[serde(skip)]
  pub failure: Option<LoaderError>,
}

#[derive(Clone, Debug)]
pub struct CountDiagnostic {
  pub kind: &'static str,
  pub active: usize,
  pub requests: usize,
  pub cache_entries: usize,
  pub active_metrics: usize,
  pub latency: Option<u64>,
  pub relays: Option<Vec<CountRelayStatus>>,
}

#[derive(Clone)]
pub struct CountFreshnessContext {
  pub age: f64,
  pub query: CountQuery,
}

#[derive(Clone)]
pub struct CountServiceOptions {
  pub logger: Option<LoaderLog>,
  pub count_scheduler: Option<CountScheduler>,
  pub cache: Option<Arc<dyn CountCache>>,
  pub cache_retention: Option<Duration>,
  pub cache_timeout: Duration,
  pub concurrency: Option<usize>,
  pub relays: CountList<String>,
  pub ttl: Option<CountLifetime>,
  pub cache_capacity: usize,
  pub attempt_timeout: Duration,
  pub minimum_refresh: Duration,
  pub random: Option<CountRandom>,
  pub signal: Option<CancellationToken>,
  pub diagnostic: Option<CountObserver>,
}

impl Default for CountServiceOptions {
  fn default() -> Self {
    Self {
      count_scheduler: None,
      cache: None,
      cache_retention: Some(Duration::from_secs(86400)),
      cache_timeout: Duration::from_secs(1),
      concurrency: None,
      relays: Input::default(),
      ttl: None,
      cache_capacity: 1000,
      attempt_timeout: Duration::from_secs(5),
      minimum_refresh: Duration::from_secs(1),
      random: None,
      signal: None,
      diagnostic: None,
      logger: None,
    }
  }
}

impl CountServiceOptions {
  pub fn new(relays: impl Into<CountList<String>>) -> Self {
    Self {
      relays: relays.into(),
      ..Default::default()
    }
  }
}

fn default_ttl(age: f64) -> Duration {
  let seconds = if age < 6.0 * 3600.0 {
    60
  } else if age < 86400.0 {
    300
  } else if age < 7.0 * 86400.0 {
    1800
  } else if age < 30.0 * 86400.0 {
    7200
  } else {
    21600
  };
  Duration::from_secs(seconds)
}

#[derive(Clone)]
struct Routes {
  relays: Vec<String>,
  policy: String,
}

impl Routes {
  fn new(relays: Vec<String>) -> Self {
    let mut relays = merge_relay_sets(relays);
    relays.sort();
    let policy = serde_json::json!(relays).to_string();
    Self { relays, policy }
  }
}

#[derive(Clone)]
struct Entry {
  policy: String,
  state: CountState,
  fresh_until: Option<u64>,
  write_key: Option<String>,
}

#[derive(Default)]
struct Registry {
  active: HashMap<Key, Weak<Active>>,
  cache: IndexMap<Key, Entry>,
}

impl Registry {
  fn trim(&mut self, capacity: usize) {
    if self.cache.len() <= capacity {
      return;
    }
    let inactive = self
      .cache
      .keys()
      .filter(|key| !self.active.contains_key(*key))
      .cloned()
      .collect::<Vec<_>>();
    for key in inactive
      .iter()
      .take(inactive.len().saturating_sub(capacity))
    {
      self.cache.shift_remove(key);
    }
  }
}

struct Inner {
  log: LoaderLog,
  relay_log: LoaderLog,
  pool: Arc<dyn CountRelayPool>,
  scheduler: CountScheduler,
  options: CountServiceOptions,
  persistent: Option<Persistent>,
  registry: Mutex<Registry>,
  routes: BehaviorSubject<Routes>,
  retention: Mutex<Option<CountRetention>>,
  subscriptions: Mutex<Vec<Subscription>>,
  invalidated: Subject<Option<String>>,
  stopped: ReplaySubject<()>,
  stop: CancellationToken,
}

impl Drop for Inner {
  fn drop(&mut self) {
    self.stop.cancel();
  }
}

#[derive(Clone)]
pub struct CountService(Arc<Inner>);

struct Active {
  owner: CountService,
  key: Key,
  source: Rx<CountState>,
}

impl Drop for Active {
  fn drop(&mut self) {
    let mut registry = self.owner.0.registry.lock();
    // A replacement may have subscribed between the final release and drop.
    if registry
      .active
      .get(&self.key)
      .is_some_and(|entry| std::ptr::eq(entry.as_ptr(), self))
    {
      registry.active.remove(&self.key);
      registry.trim(self.owner.0.options.cache_capacity);
    }
    drop(registry);
    self.owner.0.log.log(&[
      "Metric released".into(),
      (&self.key.0).into(),
      (&self.key.1).into(),
    ]);
    self.owner.report("released", None, None);
  }
}

// Scheduler and relay observers outlive the stack that registered them. Avoid
// retaining the service through its own subscriptions or pending cache writes.
#[derive(Clone)]
struct Listener(Weak<Inner>);

impl Listener {
  fn report(&self, kind: &'static str, latency: Option<u64>, status: Option<CountSchedulerStatus>) {
    if let Some(owner) = self.0.upgrade() {
      CountService(owner).report(kind, latency, status);
    }
  }
  fn route(&self, urls: Vec<String>) {
    if let Some(owner) = self.0.upgrade() {
      CountService(owner).route(urls);
    }
  }
  fn stop(&self) {
    if let Some(owner) = self.0.upgrade() {
      CountService(owner).stop();
    }
  }
}

#[derive(Clone)]
pub struct EventCountHandle {
  pub reactions: ChainableObservable<CountState>,
  pub reactions_observable: Rx<Option<u64>>,
  pub comments: ChainableObservable<CountState>,
  pub comments_observable: Rx<Option<u64>>,
  service: CountService,
  target: CountTarget,
}

impl EventCountHandle {
  pub fn metric(&self, metric: CountMetric) -> ChainableObservable<CountState> {
    as_chain(self.service.states(CountQuery {
      target: self.target.clone(),
      metric,
    }))
  }
}

fn as_chain(states: Rx<CountState>) -> ChainableObservable<CountState> {
  rx::chainable(states.map(Some).into_cloneable_boxed())
}

fn values(states: Rx<CountState>) -> Rx<Option<u64>> {
  states
    .map(|s| s.value)
    .distinct_until_changed()
    .into_cloneable_boxed()
}

pub fn create_count_service(
  pool: impl CountRelayPool,
  options: CountServiceOptions,
) -> Result<CountService, LoaderError> {
  build_service(Arc::new(pool), options)
}

fn build_service(
  pool: Arc<dyn CountRelayPool>,
  options: CountServiceOptions,
) -> Result<CountService, LoaderError> {
  validate_count_timeout("attemptTimeout", options.attempt_timeout)?;
  validate_count_timeout("cacheTimeout", options.cache_timeout)?;
  if options.minimum_refresh.is_zero() || options.cache_retention == Some(Duration::ZERO) {
    return Err(LoaderError::Invalid(
      "positive count refresh and cache retention required",
    ));
  }
  let scheduler = if let Some(shared) = &options.count_scheduler {
    if options.concurrency.is_some() {
      return Err(LoaderError::Invalid(
        "configure concurrency on the shared count scheduler",
      ));
    }
    shared.clone()
  } else {
    create_count_scheduler(CountSchedulerOptions {
      concurrency: options.concurrency.unwrap_or(20),
      random: options
        .random
        .clone()
        .unwrap_or_else(|| Arc::new(rand::random)),
      ..Default::default()
    })?
  };
  let persistent = options
    .cache
    .as_ref()
    .map(|cache| Persistent::new(cache.clone(), scheduler.clone(), options.cache_timeout));
  let log = logging::base(options.logger.as_ref(), "count-service");
  let service = CountService(Arc::new(Inner {
    relay_log: log.extend("relay"),
    log,
    pool,
    scheduler,
    options,
    persistent,
    registry: Mutex::default(),
    routes: BehaviorSubject::shared(Routes::new(vec![])),
    retention: Mutex::default(),
    subscriptions: Mutex::default(),
    invalidated: Subject::shared(),
    stopped: ReplaySubject::shared(Some(1)),
    stop: CancellationToken::new(),
  }));
  service.connect();
  Ok(service)
}

fn timestamp(now: u64, duration: Option<Duration>) -> Option<u64> {
  duration.map(|d| now.saturating_add(d.as_millis().min(u64::MAX as u128) as u64))
}

impl CountService {
  fn listener(&self) -> Listener {
    Listener(Arc::downgrade(&self.0))
  }

  fn connect(&self) {
    let listener = self.listener();
    let events = self.0.scheduler.status().subscribe_with_callback(
      move |event| listener.report("scheduler", None, Some(event)),
      |_| (),
    );
    self.0.subscriptions.lock().push(events);
    match self.0.options.relays.clone() {
      Input::Static(urls) => self.route(urls),
      Input::Live(source) => {
        let listener = self.listener();
        let done = listener.clone();
        let routes = source.subscribe_with_callback(
          move |urls| listener.route(urls),
          move |termination| {
            if let Termination::Error(_) = termination {
              done.route(vec![]);
            }
          },
        );
        self.0.subscriptions.lock().push(routes);
      }
    }
    if let Some(signal) = self.0.options.signal.clone() {
      if signal.is_cancelled() {
        self.stop();
        return;
      }
      let stopped = self.0.stop.clone();
      let listener = self.listener();
      tokio::spawn(async move {
        tokio::select! {
          () = stopped.cancelled() => {},
          () = signal.cancelled() => listener.stop(),
        }
      });
    }
  }

  fn route(&self, urls: Vec<String>) {
    let routes = Routes::new(urls);
    if self.0.routes.value().policy == routes.policy || self.0.stop.is_cancelled() {
      return;
    }
    let lease = self
      .0
      .scheduler
      .retain(&routes.relays)
      .expect("normalized relay addresses");
    let previous = self.0.retention.lock().replace(lease);
    drop(previous);
    let _ = self.0.routes.clone().on_next(routes);
  }

  fn report(
    &self,
    kind: &'static str,
    latency: Option<u64>,
    snapshot: Option<CountSchedulerStatus>,
  ) {
    let Some(report) = &self.0.options.diagnostic else {
      return;
    };
    let (cache_entries, active_metrics) = {
      let registry = self.0.registry.lock();
      (registry.cache.len(), registry.active.len())
    };
    let status = snapshot.unwrap_or_else(|| self.0.scheduler.snapshot());
    report(CountDiagnostic {
      kind,
      active: status.active,
      requests: status.requests,
      cache_entries,
      active_metrics,
      latency,
      relays: (kind == "scheduler").then_some(status.relays),
    });
  }

  pub fn event(&self, target: impl Into<CountTarget>) -> EventCountHandle {
    let target = target.into();
    let states = |metric| {
      self.states(CountQuery {
        target: target.clone(),
        metric,
      })
    };
    let reactions = states(REACTION_COUNT_METRIC.clone());
    let comments = states(ROOT_COMMENT_COUNT_METRIC.clone());
    EventCountHandle {
      reactions: as_chain(reactions.clone()),
      reactions_observable: values(reactions),
      comments: as_chain(comments.clone()),
      comments_observable: values(comments),
      service: self.clone(),
      target,
    }
  }

  pub fn states(&self, query: CountQuery) -> Rx<CountState> {
    let service = self.clone();
    Defer::new(move || {
      if service.0.stop.is_cancelled() {
        return rx::empty();
      }
      let active = service.activate(query);
      active
        .source
        .clone()
        .do_finally(move || drop(active))
        .into_cloneable_boxed()
    })
    .into_cloneable_boxed()
  }

  fn activate(&self, query: CountQuery) -> Arc<Active> {
    let key = query.key();
    let mut registry = self.0.registry.lock();
    if let Some(active) = registry.active.get(&key).and_then(Weak::upgrade) {
      return active;
    }
    let service = self.clone();
    let route_source = self.0.routes.clone().into_cloneable_boxed();
    let updates = rx::switch_map(route_source, move |routes| {
      let identity = query.target.identity();
      let reload = service
        .0
        .invalidated
        .clone()
        .filter(move |id| id.as_ref().is_none_or(|value| value == &identity))
        .map(|_| ())
        .start_with([()])
        .into_cloneable_boxed();
      let service = service.clone();
      let query = query.clone();
      rx::switch_map(reload, move |_| service.load(query.clone(), routes.clone()))
    });
    let began = self.now();
    let mut first = true;
    let service = self.clone();
    let source = rx::take_until(updates, self.0.stopped.clone().into_cloneable_boxed())
      .do_before_next(move |state| {
        if first && state.value.is_some() {
          first = false;
          service.report(
            "first-value",
            Some(service.now().saturating_sub(began)),
            None,
          );
        }
      })
      .replay(Some(1))
      .ref_count()
      .into_cloneable_boxed();
    let active = Arc::new(Active {
      owner: self.clone(),
      key: key.clone(),
      source,
    });
    registry.active.insert(key, Arc::downgrade(&active));
    drop(registry);
    self.0.log.log(&[
      "Metric activated".into(),
      (&active.key.0).into(),
      (&active.key.1).into(),
    ]);
    active
  }

  fn now(&self) -> u64 {
    self.0.scheduler.now_ms()
  }

  fn lifetime(&self, query: &CountQuery) -> Option<Duration> {
    let age = (self.now() as f64 / 1000.0 - query.target.created_at as f64).max(0.0);
    let ttl = match &self.0.options.ttl {
      Some(ttl) => ttl(&CountFreshnessContext {
        age,
        query: query.clone(),
      }),
      None => Some(default_ttl(age)),
    };
    ttl.map(|ttl| ttl.max(self.0.options.minimum_refresh))
  }

  fn load(&self, query: CountQuery, routes: Routes) -> Rx<CountState> {
    let key = query.key();
    self.0.log.log(&[
      "Relay set observed".into(),
      (&key.0).into(),
      (&key.1).into(),
    ]);
    let memory = self
      .0
      .registry
      .lock()
      .cache
      .get(&key)
      .cloned()
      .filter(|entry| entry.policy == routes.policy);
    let service = self.clone();
    if self.0.persistent.is_some()
      && memory
        .as_ref()
        .is_none_or(|entry| entry.write_key.is_none())
    {
      return rx::cold(move || {
        let service = service.clone();
        let query = query.clone();
        let memory = memory.clone();
        let routes = routes.clone();
        async_stream::stream! {
          let cache = service
            .0
            .persistent
            .as_ref()
            .expect("persistent count cache");
          let (target, metric) = query.key();
          let stored = cache.read(target, metric, routes.policy.clone()).await;
          if let Err(error) = &stored {
            service
              .0
              .log
              .log(&["Cache read failed".into(), LogValue::Error(error)]);
            service.report("cache-read-failed", None, None);
          }
          let entry = service.initial(&query, routes.policy.clone(), memory, stored.ok());
          yield entry.state.clone();
          let mut updates = service.updates(query, routes, entry);
          while let Some(state) = updates.next().await {
            yield state;
          }
        }
      });
    }
    let entry = self.initial(&query, routes.policy.clone(), memory, None);
    let initial = entry.state.clone();
    rx::cold(move || service.updates(query.clone(), routes.clone(), entry.clone()))
      .start_with([initial])
      .into_cloneable_boxed()
  }

  fn initial(
    &self,
    query: &CountQuery,
    policy: String,
    memory: Option<Entry>,
    stored: Option<Stored>,
  ) -> Entry {
    let key = query.key();
    let mut entry = match (memory, stored) {
      (Some(mut entry), stored) => {
        if let Some(stored) = stored {
          entry.write_key = Some(stored.write_key);
        }
        entry
      }
      (
        None,
        Some(Stored {
          record: Some(record),
          write_key,
        }),
      ) => {
        self.report("persistent-cache-hit", None, None);
        Entry {
          policy,
          state: record.state,
          fresh_until: record.fresh_until,
          write_key: Some(write_key),
        }
      }
      (None, stored) => Entry {
        policy,
        state: CountState::default(),
        fresh_until: None,
        write_key: stored.map(|s| s.write_key),
      },
    };
    {
      let mut registry = self.0.registry.lock();
      registry.cache.shift_remove(&key);
      if entry.state.observed_at.is_some() || entry.state.failure.is_some() {
        registry.cache.insert(key, entry.clone());
      }
    }
    let now = self.now();
    let state = &mut entry.state;
    let fresh = state.failure.is_none()
      && state.observed_at.is_some_and(|at| {
        self
          .lifetime(query)
          .is_none_or(|ttl| Duration::from_millis(now.saturating_sub(at)) < ttl)
          && entry.fresh_until.is_none_or(|t| t > now)
      });
    state.fresh = fresh;
    state.refreshing = !fresh;
    self.0.log.log(&[
      "Cache %s".into(),
      (if fresh { "hit" } else { "miss" }).into(),
      (&query.target.id).into(),
      (&query.metric.id).into(),
    ]);
    self.report(if fresh { "cache-hit" } else { "cache-miss" }, None, None);
    entry
  }

  fn updates(&self, query: CountQuery, routes: Routes, mut entry: Entry) -> BoxStream<CountState> {
    let service = self.clone();
    Box::pin(async_stream::stream! {
      loop {
        if entry.state.fresh {
          let now = service.now();
          let age = Duration::from_millis(
            now.saturating_sub(entry.state.observed_at.expect("fresh timestamp")),
          );
          let delay = service.lifetime(&query).map(|ttl| ttl.saturating_sub(age));
          let stored = entry
            .fresh_until
            .map(|time| Duration::from_millis(time.saturating_sub(now)));
          let delay = delay
            .into_iter()
            .chain(stored)
            .min()
            .map(|d| d.max(service.0.options.minimum_refresh));
          if let Some(duration) = delay {
            service.0.log.log(&[
              "Refresh scheduled".into(),
              (&query.target.id).into(),
              "delay".into(),
              (duration.as_millis() as u64).into(),
            ]);
          } else {
            service.0.log.log(&[
              "Automatic refresh disabled".into(),
              (&query.target.id).into(),
            ]);
          }
          deadline(delay).await;
          entry.state.fresh = false;
          entry.state.refreshing = true;
          yield entry.state.clone();
        }
        service.0.log.log(&[
          "Resolution started".into(),
          (&query.target.id).into(),
          (&query.metric.id).into(),
        ]);
        let resolved = service.resolve(&query, &routes).await;
        entry.state = match resolved {
          Ok(state) => {
            service.0.log.log(&[
              "Resolution succeeded".into(),
              (&query.target.id).into(),
              (&query.metric.id).into(),
            ]);
            state
          }
          Err(error) => {
            service.0.log.log(&[
              "Resolution failed".into(),
              (&query.target.id).into(),
              LogValue::Error(&error),
            ]);
            CountState {
              fresh: false,
              refreshing: false,
              failure: Some(error),
              ..entry.state
            }
          }
        };
        entry.fresh_until = None;
        service.remember(&query, &entry);
        yield entry.state.clone();
        if entry.state.failure.is_some() {
          std::future::pending::<()>().await;
        }
      }
    })
  }

  async fn resolve(&self, query: &CountQuery, routes: &Routes) -> Result<CountState, LoaderError> {
    let filters = (query.metric.filters)(&query.target)
      .filter(|filters| !filters.is_empty())
      .ok_or(LoaderError::Invalid("metric does not support this target"))?;
    let listener = self.listener();
    let log = self.0.relay_log.clone();
    let (target, metric) = query.key();
    let options = CountScheduleOptions {
      attempt_timeout: self.0.options.attempt_timeout,
      diagnostic: Some(Arc::new(move |kind, latency| {
        log.log(&[
          "COUNT %s".into(),
          kind.into(),
          (&target).into(),
          (&metric).into(),
          latency.map_or(LogValue::Undefined, LogValue::from),
        ]);
        listener.report(kind, latency, None)
      })),
    };
    let request = self
      .0
      .scheduler
      .count(self.0.pool.clone(), &routes.relays, filters, options);
    let answer = read(request).next().await.ok_or(LoaderError::Invalid(
      "count scheduler ended without a response",
    ))??;
    Ok(CountState {
      value: Some(answer.response.count),
      origin: Some(CountOrigin {
        relay: answer.relay,
      }),
      approximate: answer.response.approximate,
      observed_at: Some(self.now()),
      fresh: true,
      refreshing: false,
      failure: None,
    })
  }

  fn remember(&self, query: &CountQuery, entry: &Entry) {
    let key = query.key();
    {
      let mut registry = self.0.registry.lock();
      registry.cache.shift_remove(&key);
      registry.cache.insert(key, entry.clone());
      registry.trim(self.0.options.cache_capacity);
    }
    if let (Some(cache), Some(key), Some(at)) = (
      &self.0.persistent,
      &entry.write_key,
      entry.state.observed_at,
    ) && entry.state.failure.is_none()
    {
      let record = CountCacheRecord {
        version: 1,
        policy: entry.policy.clone(),
        state: entry.state.clone(),
        fresh_until: timestamp(at, self.lifetime(query)),
        retain_until: timestamp(at, self.0.options.cache_retention),
      };
      let listener = self.listener();
      let log = self.0.log.clone();
      cache.write(key.clone(), record, move || {
        log.log(&["Cache write failed".into()]);
        listener.report("cache-write-failed", None, None)
      });
    }
  }

  pub async fn invalidate(&self, target: Option<&CountTarget>) -> Result<(), LoaderError> {
    let identity = target.map(CountTarget::identity);
    self
      .0
      .registry
      .lock()
      .cache
      .retain(|(target, _), _| identity.as_ref().is_some_and(|id| id != target));
    let deletion = self
      .0
      .persistent
      .as_ref()
      .map(|cache| cache.invalidate(identity.as_deref()));
    self.0.log.log(&[
      "Invalidated".into(),
      identity.as_deref().unwrap_or("all targets").into(),
    ]);
    let _ = self.0.invalidated.clone().on_next(identity);
    if let Some(deletion) = deletion {
      deletion.await.inspect_err(|error| {
        self
          .0
          .log
          .log(&["Cache invalidation failed".into(), LogValue::Error(error)])
      })?;
    }
    Ok(())
  }

  pub fn stop(&self) {
    if self.0.stop.is_cancelled() {
      return;
    }
    self.0.stop.cancel();
    let (active, cached) = {
      let registry = self.0.registry.lock();
      (registry.active.len(), registry.cache.len())
    };
    self.0.log.log(&[
      "Stopped".into(),
      "observed metrics".into(),
      active.into(),
      "cached entries".into(),
      cached.into(),
    ]);
    let subscriptions = std::mem::take(&mut *self.0.subscriptions.lock());
    drop(subscriptions);
    let _ = self.0.stopped.clone().on_next(());
    self
      .0
      .stopped
      .clone()
      .on_termination(Termination::Completed);
    let retention = self.0.retention.lock().take();
    drop(retention);
    self.0.routes.clone().on_termination(Termination::Completed);
    if self.0.options.count_scheduler.is_none() {
      self.0.scheduler.stop();
    }
    self
      .0
      .invalidated
      .clone()
      .on_termination(Termination::Completed);
    *self.0.registry.lock() = Registry::default();
  }
}

#[cfg(test)]
mod tests;
