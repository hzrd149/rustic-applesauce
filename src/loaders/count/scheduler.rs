use std::collections::HashSet;
use std::fmt::Debug;
use std::sync::{Arc, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::StreamExt;
use indexmap::{IndexMap, IndexSet};
use parking_lot::Mutex;
use tokio::{
  sync::Notify,
  time::{Instant, timeout},
};
use tokio_util::sync::CancellationToken;

use super::{CountRandom, MAX_SAFE_INTEGER};
use crate::Filter;
use crate::helpers::normalize_url;
use crate::loaders::{Load, LoaderError, pool::on_relay, read};
use crate::relay::{
  PooledRelayError, RelayAuthOptions, RelayClientError, RelayCountOptions, RelayCountResponse,
  RelayFactory, RelayPool, RetryPolicy, TypedRelaySocket,
};
use crate::rx::{self, BehaviorSubject, ObservableExt, Observer, Rx, Termination};

pub fn validate_count_timeout(name: &str, value: Duration) -> Result<Duration, LoaderError> {
  if value.is_zero() || value > Duration::from_millis(i32::MAX as u64) {
    return Err(LoaderError::InvalidTimeout(name.into()));
  }
  Ok(value)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CountFailure {
  RateLimit,
  Transport,
  Timeout,
  Auth,
  Unsupported,
  InvalidQuery,
  Malformed,
  Refused,
}

impl CountFailure {
  fn closed(reason: &str) -> Self {
    if reason.starts_with("rate-limited:") {
      Self::RateLimit
    } else if reason.starts_with("unsupported:") {
      Self::Unsupported
    } else if reason.starts_with("invalid:") {
      Self::InvalidQuery
    } else {
      Self::Refused
    }
  }

  fn classify(error: LoaderError) -> Self {
    match error {
      LoaderError::Count(category) => category,
      LoaderError::Timeout => Self::Timeout,
      LoaderError::Authentication(_) => Self::Auth,
      _ => Self::Transport,
    }
  }

  fn client<P>(error: PooledRelayError<RelayClientError<P>>) -> LoaderError {
    use RelayClientError as Failure;
    let category = match error {
      PooledRelayError::Relay(Failure::Closed(reason)) => Self::closed(&reason),
      PooledRelayError::Relay(Failure::CountResponse(_)) => Self::Malformed,
      PooledRelayError::Relay(Failure::CountTimeout(_) | Failure::Timeout(_)) => Self::Timeout,
      PooledRelayError::Relay(error) if error.is_terminal_auth() => Self::Auth,
      _ => Self::Transport,
    };
    LoaderError::Count(category)
  }

  pub fn as_str(self) -> &'static str {
    match self {
      Self::RateLimit => "rate-limit",
      Self::Transport => "transport",
      Self::Timeout => "timeout",
      Self::Auth => "auth",
      Self::Unsupported => "unsupported",
      Self::InvalidQuery => "invalid-query",
      Self::Malformed => "malformed",
      Self::Refused => "refused",
    }
  }
}

pub trait CountRelayPool: Send + Sync + 'static {
  fn count(
    &self,
    url: String,
    filters: Vec<Filter>,
    options: RelayCountOptions,
  ) -> Load<RelayCountResponse>;
}

impl<F> CountRelayPool for F
where
  F: Fn(String, Vec<Filter>, RelayCountOptions) -> Load<RelayCountResponse> + Send + Sync + 'static,
{
  fn count(
    &self,
    url: String,
    filters: Vec<Filter>,
    options: RelayCountOptions,
  ) -> Load<RelayCountResponse> {
    self(url, filters, options)
  }
}

impl CountRelayPool for Arc<dyn CountRelayPool> {
  fn count(
    &self,
    url: String,
    filters: Vec<Filter>,
    options: RelayCountOptions,
  ) -> Load<RelayCountResponse> {
    self.as_ref().count(url, filters, options)
  }
}

impl<F: RelayFactory> CountRelayPool for RelayPool<F>
where
  <F::Socket as TypedRelaySocket>::ParentEvent: Debug + Sync,
{
  fn count(
    &self,
    url: String,
    filters: Vec<Filter>,
    options: RelayCountOptions,
  ) -> Load<RelayCountResponse> {
    on_relay(self.clone(), url, move |relay| {
      rx::from_operation(relay.count_with_options(filters.clone(), options.clone()))
        .map_err(CountFailure::client)
        .into_cloneable_boxed()
    })
  }
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct CountRelayStatus {
  pub relay: String,
  pub active: usize,
  pub maximum: usize,
  pub limit: usize,
  pub latency: Option<f64>,
  pub baseline: Option<f64>,
  pub samples: u64,
  pub sampled_at: Option<u64>,
  pub cooldown_until: u64,
  pub failure: Option<CountFailure>,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct CountSchedulerStatus {
  pub active: usize,
  pub requests: usize,
  pub relays: Vec<CountRelayStatus>,
}

#[derive(Clone)]
pub struct CountSchedulerOptions {
  pub concurrency: usize,
  pub random: CountRandom,
  pub epoch_ms: Option<u64>,
  pub max_pending: usize,
}

impl Default for CountSchedulerOptions {
  fn default() -> Self {
    Self {
      concurrency: 20,
      random: Arc::new(rand::random),
      epoch_ms: None,
      max_pending: 16_384,
    }
  }
}

pub type CountScheduleDiagnostic = Arc<dyn Fn(&'static str, Option<u64>) + Send + Sync>;

#[derive(Clone)]
pub struct CountScheduleOptions {
  pub attempt_timeout: Duration,
  pub diagnostic: Option<CountScheduleDiagnostic>,
}

impl Default for CountScheduleOptions {
  fn default() -> Self {
    Self {
      attempt_timeout: Duration::from_secs(5),
      diagnostic: None,
    }
  }
}

impl CountScheduleOptions {
  fn report(&self, kind: &'static str, latency: Option<u64>) {
    if let Some(report) = &self.diagnostic {
      report(kind, latency);
    }
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScheduledCount {
  pub relay: String,
  pub response: RelayCountResponse,
}

struct Record {
  status: CountRelayStatus,
  owners: usize,
  generation: u64,
  streak: u32,
  updated: Option<u64>,
  started: u64,
  slow_start: bool,
}

impl Record {
  fn new(relay: String, maximum: usize) -> Self {
    Self {
      status: CountRelayStatus {
        relay,
        maximum,
        limit: 8.min(maximum),
        ..Default::default()
      },
      owners: 0,
      generation: 0,
      streak: 0,
      updated: None,
      started: 0,
      slow_start: true,
    }
  }

  fn stale(&self, now: u64) -> bool {
    self
      .status
      .sampled_at
      .is_none_or(|t| now.saturating_sub(t) > 30_000)
  }

  fn sample(&mut self, now: u64, latency: u64) {
    if self.status.sampled_at.is_some() && self.stale(now) {
      self.status.baseline = None;
      self.status.latency = None;
      self.updated = Some(now);
    }
    let status = &mut self.status;
    let value = latency.max(1) as f64;
    status.samples += 1;
    status.sampled_at = Some(now);
    status.baseline = Some(status.baseline.map_or(value, |x| value.min(x * 1.001)));
    status.latency = Some(status.latency.map_or(value, |x| x * 0.8 + value * 0.2));
  }

  fn succeed(&mut self, now: u64, latency: Option<u64>) {
    self.status.failure = None;
    self.streak = 0;
    let Some(latency) = latency else {
      return;
    };
    self.sample(now, latency);
    let status = &mut self.status;
    let threshold = status.latency.expect("just sampled").max(100.0);
    if status.active >= status.limit
      && self
        .updated
        .is_none_or(|t| now.saturating_sub(t) as f64 >= threshold)
    {
      self.updated = Some(now);
      status.limit = status.maximum.min(if self.slow_start {
        status.limit * 2
      } else {
        status.limit + 1
      });
    }
  }

  fn fail(&mut self, now: u64, category: CountFailure, elapsed: u64, random: f64) {
    if category == CountFailure::InvalidQuery {
      return;
    }
    self.status.failure = Some(category);
    if category == CountFailure::Timeout {
      self.sample(now, elapsed);
      return;
    }
    // Only the first error from a generation can shrink its admission limit.
    self.generation += 1;
    self.streak = (self.streak + 1).min(6);
    let delay = if matches!(category, CountFailure::Transport | CountFailure::RateLimit) {
      self.slow_start = false;
      self.status.limit = (self.status.limit / 2).max(1);
      let jitter = if random.is_finite() {
        random.clamp(0.0, 1.0)
      } else {
        0.5
      };
      let delay = (1000_u64 << (self.streak - 1)).min(30_000);
      (delay as f64 * (0.8 + 0.4 * jitter)).ceil() as u64
    } else {
      30_000
    };
    self.updated = Some(now);
    self.status.cooldown_until = now.saturating_add(delay);
  }
}

#[derive(Clone)]
struct Reservation {
  relay: String,
  generation: u64,
  began: u64,
}

struct Demand {
  relays: Vec<String>,
  attempted: HashSet<String>,
  retry_at: u64,
  active: Option<Reservation>,
  ready: Arc<Notify>,
}

impl Demand {
  fn choose(
    &self,
    records: &IndexMap<String, Record>,
    now: u64,
    dispatches: u64,
  ) -> Option<String> {
    let eligible: Vec<_> = self
      .relays
      .iter()
      .filter(|url| !self.attempted.contains(*url))
      .filter_map(|url| records.get(url))
      .filter(|record| {
        let s = &record.status;
        record.owners > 0 && s.active < s.limit && s.cooldown_until <= now
      })
      .collect();
    if dispatches % 16 == 15
      && let Some(probe) = eligible
        .iter()
        .filter(|r| r.status.active == 0 && r.stale(now))
        .min_by_key(|r| r.started)
    {
      return Some(probe.status.relay.clone());
    }
    let mut measured: Vec<_> = eligible.iter().filter_map(|r| r.status.latency).collect();
    measured.sort_by(f64::total_cmp);
    let cold = measured.get(measured.len() / 2).copied().unwrap_or(100.0);
    let score = |r: &Record| {
      let s = &r.status;
      if s.samples == 0 && s.active == 0 {
        0.0
      } else {
        (s.active + 1) as f64 * s.latency.unwrap_or(cold)
      }
    };
    eligible
      .into_iter()
      .min_by(|a, b| {
        score(a)
          .total_cmp(&score(b))
          .then(a.started.cmp(&b.started))
      })
      .map(|r| r.status.relay.clone())
  }
}

#[derive(Default)]
struct State {
  records: IndexMap<String, Record>,
  demands: IndexMap<u64, Demand>,
  next_id: u64,
  dispatches: u64,
  timer: Option<(u64, CancellationToken)>,
  stopped: bool,
}

impl State {
  fn snapshot(&self) -> CountSchedulerStatus {
    CountSchedulerStatus {
      active: self.records.values().map(|r| r.status.active).sum(),
      requests: self.demands.len(),
      relays: self.records.values().map(|r| r.status.clone()).collect(),
    }
  }

  fn dispatch(&mut self, now: u64) -> Option<u64> {
    self
      .records
      .retain(|_, r| r.owners > 0 || r.status.active > 0);
    let mut next = None;
    let mut waiting = false;
    for demand in self.demands.values_mut() {
      if demand.active.is_some() {
        continue;
      }
      if demand.retry_at > now {
        next = Some(demand.retry_at.min(next.unwrap_or(u64::MAX)));
        continue;
      }
      let Some(url) = demand.choose(&self.records, now, self.dispatches) else {
        waiting = true;
        continue;
      };
      let record = self.records.get_mut(&url).expect("selected retained relay");
      self.dispatches += 1;
      record.started = self.dispatches;
      record.status.active += 1;
      demand.attempted.insert(url.clone());
      demand.active = Some(Reservation {
        relay: url,
        generation: record.generation,
        began: now,
      });
      demand.ready.notify_one();
    }
    if waiting {
      for record in self
        .records
        .values()
        .filter(|r| r.status.cooldown_until > now)
      {
        next = Some(record.status.cooldown_until.min(next.unwrap_or(u64::MAX)));
      }
    }
    next
  }

  fn cancel_timer(&mut self) {
    if let Some((_, token)) = self.timer.take() {
      token.cancel();
    }
  }
}

struct Inner {
  config: CountSchedulerOptions,
  state: Mutex<State>,
  clock: Instant,
  epoch: u64,
  status: BehaviorSubject<CountSchedulerStatus>,
  stopped: CancellationToken,
}

#[derive(Clone)]
pub struct CountScheduler(Arc<Inner>);

pub fn create_count_scheduler(
  config: CountSchedulerOptions,
) -> Result<CountScheduler, LoaderError> {
  if config.concurrency == 0
    || config.concurrency as u64 > MAX_SAFE_INTEGER
    || config.max_pending == 0
  {
    return Err(LoaderError::Invalid(
      "positive count concurrency and pending capacity required",
    ));
  }
  let epoch = config.epoch_ms.unwrap_or_else(|| {
    SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .unwrap_or_default()
      .as_millis() as u64
  });
  Ok(CountScheduler(Arc::new(Inner {
    config,
    state: Mutex::new(State::default()),
    clock: Instant::now(),
    epoch,
    status: BehaviorSubject::shared(CountSchedulerStatus::default()),
    stopped: CancellationToken::new(),
  })))
}

fn canonical(urls: &[String]) -> Result<Vec<String>, LoaderError> {
  urls
    .iter()
    .map(|url| normalize_url(url).map_err(|_| LoaderError::Invalid("COUNT relay URL")))
    .collect::<Result<IndexSet<_>, _>>()
    .map(|urls| urls.into_iter().collect())
}

pub struct CountRetention {
  owner: CountScheduler,
  relays: Vec<String>,
}

impl CountRetention {
  pub fn release(&mut self) {
    if self.relays.is_empty() {
      return;
    }
    let mut state = self.owner.0.state.lock();
    for url in self.relays.drain(..) {
      if let Some(record) = state.records.get_mut(&url) {
        record.owners -= 1;
      }
    }
    drop(state);
    self.owner.dispatch();
  }
}

impl Drop for CountRetention {
  fn drop(&mut self) {
    self.release();
  }
}

impl CountScheduler {
  fn wake(owner: Weak<Inner>) {
    if let Some(inner) = owner.upgrade() {
      Self(inner).dispatch();
    }
  }

  pub fn status(&self) -> Rx<CountSchedulerStatus> {
    self.0.status.clone().into_cloneable_boxed()
  }

  pub fn snapshot(&self) -> CountSchedulerStatus {
    self.0.state.lock().snapshot()
  }

  pub fn now_ms(&self) -> u64 {
    self
      .0
      .epoch
      .saturating_add(self.0.clock.elapsed().as_millis() as u64)
  }

  fn dispatch(&self) {
    let now = self.now_ms();
    let mut state = self.0.state.lock();
    if state.stopped {
      return;
    }
    let next = state.dispatch(now);
    // One deadline for every dormant demand, including cooldowns and retries.
    if state.timer.as_ref().map(|(t, _)| *t) != next {
      state.cancel_timer();
      if let Some(at) = next {
        let cancel = CancellationToken::new();
        state.timer = Some((at, cancel.clone()));
        let weak = Arc::downgrade(&self.0);
        let deadline = tokio::time::sleep(Duration::from_millis(at - now));
        tokio::spawn(async move {
          tokio::select! {
            biased;
            () = cancel.cancelled() => {},
            () = deadline => Self::wake(weak),
          }
        });
      }
    }
    let status = state.snapshot();
    drop(state);
    let _ = self.0.status.clone().on_next(status);
  }

  pub fn retain(&self, urls: &[String]) -> Result<CountRetention, LoaderError> {
    let mut state = self.0.state.lock();
    let relays = if state.stopped {
      vec![]
    } else {
      canonical(urls)?
    };
    for url in &relays {
      state
        .records
        .entry(url.clone())
        .or_insert_with(|| Record::new(url.clone(), self.0.config.concurrency))
        .owners += 1;
    }
    drop(state);
    self.dispatch();
    Ok(CountRetention {
      owner: self.clone(),
      relays,
    })
  }

  pub fn count(
    &self,
    pool: impl CountRelayPool,
    urls: &[String],
    filters: Vec<Filter>,
    options: CountScheduleOptions,
  ) -> Load<ScheduledCount> {
    let pool: Arc<dyn CountRelayPool> = Arc::new(pool);
    let scheduler = self.clone();
    let urls = urls.to_vec();
    rx::try_cold(move || {
      let scheduler = scheduler.clone();
      let pool = pool.clone();
      let urls = urls.clone();
      let filters = filters.clone();
      let options = options.clone();
      rx::primed(async_stream::try_stream! {
        let Some(mut pending) = Pending::register(scheduler.clone(), &urls, options)? else {
          return;
        };
        let answer = tokio::select! {
          biased;
          () = scheduler.0.stopped.cancelled() => None,
          response = pending.execute(pool, filters) => Some(response),
        };
        if let Some(response) = answer {
          yield response;
        }
      })
    })
  }

  pub fn stop(&self) {
    let mut state = self.0.state.lock();
    if state.stopped {
      return;
    }
    state.stopped = true;
    state.cancel_timer();
    state.records.clear();
    state.demands.clear();
    drop(state);
    self.0.stopped.cancel();
    let _ = self
      .0
      .status
      .clone()
      .on_next(CountSchedulerStatus::default());
    self.0.status.clone().on_termination(Termination::Completed);
  }
}

struct Pending {
  scheduler: CountScheduler,
  id: u64,
  ready: Arc<Notify>,
  options: CountScheduleOptions,
  started: Option<u64>,
}

impl Pending {
  fn register(
    scheduler: CountScheduler,
    urls: &[String],
    options: CountScheduleOptions,
  ) -> Result<Option<Self>, LoaderError> {
    let mut state = scheduler.0.state.lock();
    if state.stopped {
      return Ok(None);
    }
    validate_count_timeout("attemptTimeout", options.attempt_timeout)?;
    if state.demands.len() >= scheduler.0.config.max_pending {
      return Err(LoaderError::Saturated);
    }
    let relays = canonical(urls)?;
    state.next_id += 1;
    let id = state.next_id;
    let ready = Arc::new(Notify::new());
    state.demands.insert(
      id,
      Demand {
        relays,
        attempted: HashSet::new(),
        retry_at: 0,
        active: None,
        ready: ready.clone(),
      },
    );
    drop(state);
    let pending = Self {
      scheduler,
      id,
      ready,
      options,
      started: None,
    };
    pending.scheduler.dispatch();
    Ok(Some(pending))
  }

  fn reserved(&self) -> Option<Reservation> {
    self
      .scheduler
      .0
      .state
      .lock()
      .demands
      .get(&self.id)?
      .active
      .clone()
  }

  async fn execute(
    &mut self,
    pool: Arc<dyn CountRelayPool>,
    filters: Vec<Filter>,
  ) -> ScheduledCount {
    loop {
      self.ready.notified().await;
      let Some(slot) = self.reserved() else {
        continue;
      };
      self.started = Some(slot.began);
      self.options.report("dispatched", None);
      // A dispatch observer may synchronously cancel the subscription.
      tokio::task::yield_now().await;
      let sent = Arc::new(Mutex::new(None));
      let sent_at = sent.clone();
      let scheduler = self.scheduler.clone();
      let budget = self.options.attempt_timeout;
      let opts = RelayCountOptions {
        timeout: None,
        retries: RetryPolicy::never(),
        auth: RelayAuthOptions {
          auth_timeout: Some(budget),
          ..Default::default()
        },
        on_sent: Some(Arc::new(move || *sent_at.lock() = Some(scheduler.now_ms()))),
        ..Default::default()
      };
      let mut source = read(pool.count(slot.relay.clone(), filters.clone(), opts));
      let result = match timeout(budget, source.next()).await {
        Ok(Some(Ok(value))) if value.count <= MAX_SAFE_INTEGER => Ok(value),
        Ok(Some(Err(error))) => Err(CountFailure::classify(error)),
        Ok(_) => Err(CountFailure::Malformed),
        Err(_) => Err(CountFailure::Timeout),
      };
      // The transport must give up its slot before another caller can use it.
      drop(source);
      let now = self.scheduler.now_ms();
      let latency = sent.lock().map(|start| now.saturating_sub(start));
      let elapsed = now.saturating_sub(slot.began);
      let failure = result.as_ref().err().copied();
      self.release(&slot, now, latency, failure);
      self
        .options
        .report(failure.map_or("answered", CountFailure::as_str), None);
      self.options.report("transport-duration", Some(elapsed));
      self.started = None;
      self.scheduler.dispatch();
      if let Ok(response) = result {
        return ScheduledCount {
          relay: slot.relay,
          response,
        };
      }
    }
  }

  fn release(
    &self,
    slot: &Reservation,
    now: u64,
    latency: Option<u64>,
    failure: Option<CountFailure>,
  ) {
    let jitter = if failure.is_some() {
      (self.scheduler.0.config.random)()
    } else {
      0.5
    };
    let mut state = self.scheduler.0.state.lock();
    let Some(mut demand) = state.demands.shift_remove(&self.id) else {
      return;
    };
    let record = state
      .records
      .get_mut(&slot.relay)
      .expect("active count reservation");
    if record.generation == slot.generation {
      if let Some(error) = failure {
        record.fail(
          now,
          error,
          latency.unwrap_or(now.saturating_sub(slot.began)),
          jitter,
        );
      } else {
        record.succeed(now, latency);
      }
    }
    record.status.active -= 1;
    if failure.is_some() {
      demand.active = None;
      if demand.attempted.len() >= demand.relays.len() {
        demand.attempted.clear();
        demand.retry_at = now.saturating_add(1000);
      }
      state.demands.insert(self.id, demand);
    }
  }
}

impl Drop for Pending {
  fn drop(&mut self) {
    let mut state = self.scheduler.0.state.lock();
    if let Some(demand) = state.demands.shift_remove(&self.id) {
      if let Some(active) = demand.active {
        state
          .records
          .get_mut(&active.relay)
          .expect("active count reservation")
          .status
          .active -= 1;
      }
      drop(state);
      self.scheduler.dispatch();
    } else {
      drop(state);
    }
    if let Some(began) = self.started {
      self.options.report("cancelled", None);
      self.options.report(
        "transport-duration",
        Some(self.scheduler.now_ms().saturating_sub(began)),
      );
    }
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::relay::RelayCountResponseError;

  #[tokio::test(start_paused = true)]
  async fn stopped_schedulers_ignore_late_admission_wakes_and_transport_completion() {
    let scheduler = create_count_scheduler(Default::default()).unwrap();
    let weak = Arc::downgrade(&scheduler.0);
    let urls = ["wss://relay.test/".to_owned()];
    let lease = scheduler.retain(&urls).unwrap();
    let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observed = attempts.clone();
    let pool: Arc<dyn CountRelayPool> = Arc::new(move |_, _, _| {
      observed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
      crate::loaders::values(vec![RelayCountResponse {
        count: 3,
        approximate: None,
        hll: None,
        extra: Default::default(),
      }])
    });
    let request = scheduler.count(pool.clone(), &urls, vec![], Default::default());
    let answers = read(request).collect::<Vec<_>>().await;
    assert_eq!(answers[0].as_ref().unwrap().response.count, 3);
    let mut pending = Pending::register(scheduler.clone(), &urls, Default::default())
      .unwrap()
      .unwrap();
    let slot = pending.reserved().unwrap();
    scheduler.stop();
    assert!(pending.reserved().is_none());
    pending.release(&slot, 0, None, None);
    assert!(futures_util::FutureExt::now_or_never(pending.execute(pool, vec![])).is_none());
    assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(scheduler.snapshot(), CountSchedulerStatus::default());
    drop((pending, lease, scheduler));
    assert_eq!(weak.strong_count(), 0);
    CountScheduler::wake(weak);
  }

  #[test]
  fn count_failure_classification_keeps_unsupported_invalid_and_auth_distinct() {
    type E = RelayClientError<()>;
    for (failure, expected, kind) in [
      (
        E::Closed("rate-limited: busy".into()),
        CountFailure::RateLimit,
        "rate-limit",
      ),
      (
        E::Closed("unsupported: COUNT".into()),
        CountFailure::Unsupported,
        "unsupported",
      ),
      (
        E::Closed("invalid: query".into()),
        CountFailure::InvalidQuery,
        "invalid-query",
      ),
      (
        E::Closed("blocked".into()),
        CountFailure::Refused,
        "refused",
      ),
      (
        E::CountResponse(RelayCountResponseError::InvalidCount),
        CountFailure::Malformed,
        "malformed",
      ),
      (E::AuthRequired("auth".into()), CountFailure::Auth, "auth"),
      (
        E::CountTimeout(Duration::from_secs(5)),
        CountFailure::Timeout,
        "timeout",
      ),
      (E::ReplyViewExhausted, CountFailure::Transport, "transport"),
    ] {
      let error = CountFailure::client(PooledRelayError::Relay(failure));
      assert_eq!(CountFailure::classify(error), expected);
      assert_eq!(expected.as_str(), kind);
    }
    assert_eq!(
      CountFailure::classify(LoaderError::Timeout),
      CountFailure::Timeout
    );
    assert_eq!(
      CountFailure::classify(LoaderError::Authentication("denied".into())),
      CountFailure::Auth
    );
    assert_eq!(
      CountFailure::classify(LoaderError::Request("closed".into())),
      CountFailure::Transport
    );
  }

  #[test]
  fn count_admission_doubles_before_congestion_then_grows_linearly_and_refreshes_stale_samples() {
    let mut relay = Record::new("x".into(), 64);
    relay.status.active = 8;
    relay.succeed(0, Some(20));
    assert_eq!(relay.status.limit, 16);
    relay.status.active = 16;
    relay.succeed(30, Some(20));
    assert_eq!(relay.status.limit, 16);
    relay.fail(100, CountFailure::RateLimit, 0, f64::NAN);
    assert_eq!(relay.status.limit, 8);
    assert_eq!(relay.status.cooldown_until, 1100);
    relay.succeed(1100, Some(40));
    assert_eq!(relay.status.limit, 9);
    assert_eq!(relay.status.latency, Some(24.0));
    relay.succeed(31200, Some(500));
    assert_eq!(relay.status.latency, Some(500.0));
    assert_eq!(relay.status.baseline, Some(500.0));
    relay.fail(31300, CountFailure::InvalidQuery, 10, 0.0);
    assert_eq!(relay.status.failure, None);
    relay.fail(31400, CountFailure::Timeout, 5000, 0.0);
    assert_eq!(relay.status.limit, 9);
    assert_eq!(relay.status.failure, Some(CountFailure::Timeout));
    relay.fail(32000, CountFailure::Unsupported, 0, 0.0);
    assert_eq!(relay.status.cooldown_until, 62000);
    relay.fail(62000, CountFailure::Transport, 0, 0.731);
    assert_eq!(relay.status.cooldown_until, 64185);
  }

  #[test]
  fn count_probe_explores_stale_routes_only_every_sixteenth_dispatch() {
    let mut records = IndexMap::new();
    for (relay, latency, time, order) in [("slow", 1000, 0, 1), ("fast", 10, 31_000, 14)] {
      let mut r = Record::new(relay.into(), 8);
      r.owners = 1;
      r.sample(time, latency);
      r.started = order;
      records.insert(relay.to_owned(), r);
    }
    let demand = Demand {
      relays: records.keys().cloned().collect(),
      attempted: HashSet::new(),
      retry_at: 0,
      active: None,
      ready: Arc::new(Notify::new()),
    };
    assert_eq!(demand.choose(&records, 32_000, 14).as_deref(), Some("fast"));
    assert_eq!(demand.choose(&records, 32_000, 15).as_deref(), Some("slow"));
    assert_eq!(demand.choose(&records, 32_000, 16).as_deref(), Some("fast"));
  }
}
