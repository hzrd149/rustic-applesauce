mod connection;
mod failure;
pub use failure::RequestFailure;

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use futures_util::StreamExt;
use futures_util::future::BoxFuture;
use indexmap::{IndexMap, IndexSet};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::watch;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::helpers::normalize_url;
use crate::relay::{Relay, RelayFactory, RelayPool, TypedRelaySocket};
use crate::rx::{self, BehaviorSubject, ObservableExt, Observer, Rx, Termination};
use crate::streams::BoxStream;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RelayHealthState {
  Online,
  #[default]
  Offline,
  Dead,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RelayState {
  pub state: RelayHealthState,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub first_failure_time: Option<u64>,
  pub failure_count: u32,
  pub last_failure_time: u64,
  pub last_success_time: u64,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub backoff_until: Option<u64>,
}

impl RelayState {
  fn excluded(&self) -> bool {
    self.state == RelayHealthState::Dead || self.backoff_until.is_some()
  }
}

#[async_trait]
pub trait LivenessStorage: Send + Sync {
  async fn get_item(&self, key: &str) -> Result<Option<Value>, String>;
  async fn set_item(&self, key: &str, value: Value) -> Result<(), String>;
}

#[derive(Clone)]
pub struct LivenessOptions {
  pub min_failure_duration: u64,
  pub connectivity_window: u64,
  pub failure_window: u64,
  pub dead_retry_delay: u64,
  pub recovery_grace_period: u64,
  pub max_failures_before_dead: u32,
  pub backoff_base_delay: u64,
  pub backoff_max_delay: u64,
  pub storage: Option<Arc<dyn LivenessStorage>>,
}

impl Default for LivenessOptions {
  fn default() -> Self {
    Self {
      min_failure_duration: 600_000,
      connectivity_window: 60_000,
      failure_window: 1_800_000,
      dead_retry_delay: 3_600_000,
      recovery_grace_period: 15_000,
      max_failures_before_dead: 5,
      backoff_base_delay: 30_000,
      backoff_max_delay: 300_000,
      storage: None,
    }
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("liveness delays must fit a signed 32-bit timer and failure threshold must be positive")]
pub struct InvalidLivenessOptions;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LivenessFailure {
  Connection,
  FirstResponseTimeout,
  Close { was_clean: bool },
  Other,
}

pub type LivenessConnection = BoxFuture<'static, ()>;
type States = IndexMap<String, RelayState>;

struct PoolCleanup(Mutex<Option<Box<dyn FnOnce() + Send>>>);

impl PoolCleanup {
  fn disconnect(&self) {
    let cleanup = self.0.lock().take();
    if let Some(disconnect) = cleanup {
      disconnect();
    }
  }
}

impl Drop for PoolCleanup {
  fn drop(&mut self) {
    self.disconnect();
  }
}

// All clones of the configured pool share ownership of its monitor.
// Explicit shutdown and the final drop race to run the same cleanup once.
#[derive(Clone)]
pub struct PoolLivenessAttachment(Arc<PoolCleanup>);

impl PoolLivenessAttachment {
  pub fn new(cleanup: impl FnOnce() + Send + 'static) -> Self {
    Self(Arc::new(PoolCleanup(Mutex::new(Some(Box::new(cleanup))))))
  }

  pub fn disconnect(&self) {
    self.0.disconnect();
  }
}

#[derive(Default)]
struct Evidence {
  states: Arc<States>,
  next_backoff_until: Option<u64>,
  seen: IndexSet<String>,
  successes: IndexMap<String, u64>,
  offline: bool,
  hidden: bool,
  recovery_until: u64,
  writing: bool,
}

struct Tracker {
  options: LivenessOptions,
  evidence: Mutex<Evidence>,
  changes: watch::Sender<Arc<States>>,
  notifications: BehaviorSubject<()>,
  clock_ms: Arc<dyn Fn() -> u64 + Send + Sync>,
  closed: CancellationToken,
  connections: Mutex<HashMap<usize, Arc<CancellationToken>>>,
  writes: tokio::sync::Mutex<()>,
}

#[derive(Clone)]
pub struct RelayLiveness(Arc<Tracker>);

impl fmt::Debug for RelayLiveness {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("RelayLiveness")
      .field("states", &self.0.changes.borrow())
      .finish_non_exhaustive()
  }
}

impl Default for RelayLiveness {
  fn default() -> Self {
    Self::new(LivenessOptions::default()).expect("default liveness options are valid")
  }
}

pub trait RelayLivenessSource: Clone + Send + Sync + 'static {
  fn unhealthy_observable(&self) -> Rx<Vec<String>>;
  fn note_seen(&self, _relay: &str) {}
}

pub trait PoolLivenessSource: RelayLivenessSource {
  fn filter(&self, relays: &[String]) -> Vec<String>;
  fn attach_pool<F: RelayFactory>(&self, _pool: &RelayPool<F>) -> Option<PoolLivenessAttachment>
  where
    <F::Socket as TypedRelaySocket>::ParentEvent: fmt::Debug + Sync,
  {
    None
  }
  fn unhealthy_stream(&self) -> BoxStream<Vec<String>> {
    rx::latest(self.unhealthy_observable())
  }
  fn observe_relay<S: TypedRelaySocket>(
    &self,
    _url: &str,
    _relay: &Relay<S>,
  ) -> LivenessConnection {
    Box::pin(std::future::pending())
  }
}

impl RelayLivenessSource for RelayLiveness {
  fn unhealthy_observable(&self) -> Rx<Vec<String>> {
    self.unhealthy_observable()
  }

  fn note_seen(&self, relay: &str) {
    self.0.evidence.lock().seen.insert(relay.to_owned());
  }
}

impl PoolLivenessSource for RelayLiveness {
  fn unhealthy_stream(&self) -> BoxStream<Vec<String>> {
    self.unhealthy_stream()
  }
  fn observe_relay<S: TypedRelaySocket>(&self, url: &str, relay: &Relay<S>) -> LivenessConnection {
    self.observe_relay(url, relay)
  }

  fn filter(&self, relays: &[String]) -> Vec<String> {
    self.filter(relays)
  }
}

pub(super) fn canonical(url: &str) -> String {
  normalize_url(url).unwrap_or_else(|_| url.to_owned())
}

fn selected(states: &States, include: impl Fn(&RelayState) -> bool) -> Vec<String> {
  states
    .iter()
    .filter(|(_, s)| include(s))
    .map(|(key, _)| key.clone())
    .collect()
}

impl RelayLiveness {
  pub fn new(options: LivenessOptions) -> Result<Self, InvalidLivenessOptions> {
    // Project monotonic elapsed time onto a portable Unix epoch for persistence.
    let epoch = Instant::now();
    let epoch_ms = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .unwrap_or_default()
      .as_millis() as u64;
    Self::with_clock(
      options,
      Arc::new(move || epoch_ms.saturating_add(epoch.elapsed().as_millis() as u64)),
    )
  }

  pub fn with_clock(
    options: LivenessOptions,
    clock_ms: Arc<dyn Fn() -> u64 + Send + Sync>,
  ) -> Result<Self, InvalidLivenessOptions> {
    let limits = [
      options.min_failure_duration,
      options.connectivity_window,
      options.failure_window,
      options.dead_retry_delay,
      options.recovery_grace_period,
      options.backoff_base_delay,
      options.backoff_max_delay,
      u64::from(options.max_failures_before_dead),
    ];
    if options.max_failures_before_dead == 0 || limits.into_iter().any(|v| v > i32::MAX as u64) {
      return Err(InvalidLivenessOptions);
    }
    let evidence = Evidence::default();
    Ok(Self(Arc::new(Tracker {
      options,
      changes: watch::channel(evidence.states.clone()).0,
      notifications: BehaviorSubject::shared(()),
      evidence: Mutex::new(evidence),
      clock_ms,
      closed: CancellationToken::new(),
      connections: Mutex::default(),
      writes: tokio::sync::Mutex::new(()),
    })))
  }

  pub fn storage(&self) -> Option<&Arc<dyn LivenessStorage>> {
    self.0.options.storage.as_ref()
  }

  pub fn now_ms(&self) -> u64 {
    (self.0.clock_ms)()
  }

  // Every read observes elapsed cooldowns even without an asynchronous driver.
  // Active views also wake at the earliest deadline. A newer outcome always
  // replaces the snapshot, so a stale timer cannot clear an extended cooldown.
  fn update(
    &self,
    change: impl FnOnce(&mut Evidence, u64, &LivenessOptions) -> bool,
  ) -> Arc<States> {
    let now = self.now_ms();
    let mut data = self.0.evidence.lock();
    if self.0.closed.is_cancelled() {
      return data.states.clone();
    }
    let expired = data.next_backoff_until.is_some_and(|t| t <= now);
    if expired {
      for state in Arc::make_mut(&mut data.states).values_mut() {
        if state.backoff_until.is_some_and(|t| t <= now) {
          state.backoff_until = None;
          state.state = RelayHealthState::Offline;
        }
      }
    }
    let updated = change(&mut data, now, &self.0.options) || expired;
    if updated {
      data.next_backoff_until = data.states.values().filter_map(|s| s.backoff_until).min();
      self.0.changes.send_replace(data.states.clone());
      if self.0.options.storage.is_some()
        && !data.writing
        && let Ok(runtime) = tokio::runtime::Handle::try_current()
      {
        data.writing = true;
        let tracker = self.clone();
        runtime.spawn(async move { tracker.flush_changes().await });
      }
    }
    let states = data.states.clone();
    drop(data);
    if updated {
      // Observers may reenter the tracker. Notify outside the lock and let
      // each view read the current snapshot so concurrent updates never
      // replace fresh state with a delayed older notification.
      let _ = self.0.notifications.clone().on_next(());
    }
    states
  }

  fn snapshot(&self) -> Arc<States> {
    self.update(|_, _, _| false)
  }

  fn stream<T: Send + 'static>(
    &self,
    select: impl Fn(&States) -> T + Send + 'static,
  ) -> BoxStream<T> {
    let tracker = self.clone();
    let mut changes = self.0.changes.subscribe();
    Box::pin(async_stream::stream! {
      while !tracker.0.closed.is_cancelled() {
        tracker.snapshot();
        let states = changes.borrow_and_update().clone();
        let deadline = states.values().filter_map(|s| s.backoff_until).min();
        yield select(&states);
        let wait = async {
          if let Some(deadline) = deadline {
            let remaining = deadline.saturating_sub(tracker.now_ms()).min(i32::MAX as u64);
            let duration = Duration::from_millis(remaining);
            let _ = tokio::time::timeout(duration, changes.changed()).await;
          } else {
            let _ = changes.changed().await;
          }
        };
        tokio::select! {
          _ = tracker.0.closed.cancelled() => break,
          _ = wait => {}
        }
      }
    })
  }

  fn view<T: Send + 'static>(
    &self,
    select: impl Fn(&States) -> T + Send + Sync + 'static,
  ) -> Rx<T> {
    let tracker = self.clone();
    let select = Arc::new(select);
    rx::defer(move || {
      tracker.snapshot();
      let changes = tracker.0.changes.clone();
      let select = select.clone();
      let values = tracker
        .0
        .notifications
        .clone()
        .map(move |_| select(&changes.borrow()))
        .into_cloneable_boxed();
      // Current values and all explicit updates are synchronous. Only
      // automatic cooldown expiry needs a Tokio timer while subscribed.
      if tokio::runtime::Handle::try_current().is_err() {
        return values;
      }
      let deadlines = tracker.clone();
      let timer = rx::cold(move || {
        deadlines
          .stream(|_| ())
          .filter_map(|_| std::future::ready(None))
      });
      values.merge(timer).into_cloneable_boxed()
    })
  }

  fn observe(&self, include: fn(&RelayState) -> bool) -> Rx<Vec<String>> {
    self.view(move |states| selected(states, include))
  }

  pub fn online(&self) -> Vec<String> {
    selected(&self.snapshot(), |s| s.state == RelayHealthState::Online)
  }
  pub fn offline(&self) -> Vec<String> {
    selected(&self.snapshot(), |s| s.state == RelayHealthState::Offline)
  }
  pub fn dead(&self) -> Vec<String> {
    selected(&self.snapshot(), |s| s.state == RelayHealthState::Dead)
  }
  pub fn healthy(&self) -> Vec<String> {
    selected(&self.snapshot(), |s| !s.excluded())
  }
  pub fn unhealthy(&self) -> Vec<String> {
    selected(&self.snapshot(), RelayState::excluded)
  }

  pub fn online_observable(&self) -> Rx<Vec<String>> {
    self.observe(|s| s.state == RelayHealthState::Online)
  }
  pub fn offline_observable(&self) -> Rx<Vec<String>> {
    self.observe(|s| s.state == RelayHealthState::Offline)
  }
  pub fn dead_observable(&self) -> Rx<Vec<String>> {
    self.observe(|s| s.state == RelayHealthState::Dead)
  }
  pub fn healthy_observable(&self) -> Rx<Vec<String>> {
    self.observe(|s| !s.excluded())
  }

  pub fn unhealthy_observable(&self) -> Rx<Vec<String>> {
    self
      .observe(RelayState::excluded)
      .distinct_until_changed()
      .into_cloneable_boxed()
  }

  pub fn unhealthy_stream(&self) -> BoxStream<Vec<String>> {
    let mut updates = self.stream(|states| selected(states, RelayState::excluded));
    Box::pin(async_stream::stream! {
      let mut last = None;
      while let Some(next) = updates.next().await {
        if last.as_ref() != Some(&next) {
          last = Some(next.clone());
          yield next;
        }
      }
    })
  }

  pub fn state(&self, relay: &str) -> Rx<Option<RelayState>> {
    let key = canonical(relay);
    self.view(move |states| states.get(&key).copied())
  }

  pub fn get_state(&self, relay: &str) -> Option<RelayState> {
    self.snapshot().get(&canonical(relay)).copied()
  }

  pub fn get_backoff_remaining(&self, relay: &str) -> u64 {
    self
      .get_state(relay)
      .and_then(|s| s.backoff_until)
      .unwrap_or_default()
      .saturating_sub(self.now_ms())
  }

  pub fn is_in_backoff(&self, relay: &str) -> bool {
    self.get_backoff_remaining(relay) != 0
  }

  pub fn filter(&self, relays: &[String]) -> Vec<String> {
    let states = self.snapshot();
    let mut seen = self.0.evidence.lock();
    relays
      .iter()
      .filter(|relay| {
        seen.seen.insert((*relay).clone());
        !states
          .get(&canonical(relay))
          .is_some_and(RelayState::excluded)
      })
      .cloned()
      .collect()
  }

  pub fn seen(&self) -> IndexSet<String> {
    self.0.evidence.lock().seen.clone()
  }

  pub fn get_seen_relays(&self) -> Vec<String> {
    self.0.evidence.lock().seen.iter().cloned().collect()
  }

  pub fn revive(&self, relay: &str) {
    let key = canonical(relay);
    self.update(|data, now, options| {
      let Some(state) = data.states.get(&key) else {
        return false;
      };
      let replacement = RelayState {
        last_success_time: state.last_success_time,
        backoff_until: Some(now.saturating_add(options.backoff_max_delay)),
        ..Default::default()
      };
      Arc::make_mut(&mut data.states).insert(key, replacement);
      true
    });
  }

  pub fn record_success(&self, relay: &str) {
    let key = canonical(relay);
    self.update(|data, now, options| {
      data.seen.insert(key.clone());
      data.successes.insert(key.clone(), now);
      if data.states.get(&key).is_some_and(|s| {
        s.state == RelayHealthState::Online
          && now.saturating_sub(s.last_success_time) < 1000.max(options.connectivity_window / 2)
      }) {
        return false;
      }
      Arc::make_mut(&mut data.states).insert(
        key,
        RelayState {
          state: RelayHealthState::Online,
          last_success_time: now,
          ..Default::default()
        },
      );
      true
    });
  }

  pub fn record_request_failure(
    &self,
    relay: &str,
    error: impl RequestFailure,
    started_at: Option<u64>,
  ) {
    if matches!(
      error.classify(relay),
      LivenessFailure::Connection
        | LivenessFailure::FirstResponseTimeout
        | LivenessFailure::Close { was_clean: false }
    ) {
      self.fail(canonical(relay), started_at);
    }
  }

  pub fn record_failure(&self, relay: &str) {
    self.fail(canonical(relay), None)
  }

  fn fail(&self, key: String, started_at: Option<u64>) {
    self.update(|data, now, options| {
      if data.offline
        || data.hidden
        || now < data.recovery_until
        || started_at.is_some_and(|start| data.successes.get(&key).is_some_and(|t| *t > start))
      {
        return false;
      }
      let previous = data.states.get(&key).copied();
      if previous.is_none() {
        data.seen.insert(key.clone());
      }
      let previous = previous.unwrap_or_default();
      if previous.excluded() {
        return false;
      }
      let recent = now.saturating_sub(previous.last_failure_time) < options.failure_window;
      let failures = if recent {
        previous.failure_count.saturating_add(1)
      } else {
        1
      };
      let first = if recent {
        previous.first_failure_time.unwrap_or(now)
      } else {
        now
      };
      let dead = failures >= options.max_failures_before_dead
        && now.saturating_sub(first) >= options.min_failure_duration
        && data.successes.iter().any(|(other, &time)| {
          other != &key
            && now.saturating_sub(time) <= options.connectivity_window
            && (previous.failure_count == 0 || time > previous.last_failure_time)
        });
      let (state, delay) = if dead {
        (RelayHealthState::Dead, options.dead_retry_delay)
      } else {
        let factor = 1u64 << (failures - 1).min(63);
        (
          RelayHealthState::Offline,
          options
            .backoff_base_delay
            .saturating_mul(factor)
            .min(options.backoff_max_delay),
        )
      };
      Arc::make_mut(&mut data.states).insert(
        key,
        RelayState {
          state,
          failure_count: failures,
          first_failure_time: Some(first),
          last_failure_time: now,
          last_success_time: previous.last_success_time,
          backoff_until: Some(now.saturating_add(delay)),
        },
      );
      true
    });
  }

  pub fn set_network_available(&self, available: bool) {
    self.availability(false, available)
  }

  pub fn set_visible(&self, visible: bool) {
    self.availability(true, visible)
  }

  fn availability(&self, visibility: bool, available: bool) {
    self.update(|data, now, options| {
      let flag = if visibility {
        &mut data.hidden
      } else {
        &mut data.offline
      };
      let unavailable = !available;
      if *flag == unavailable {
        return false;
      }
      *flag = unavailable;
      if !available {
        return false;
      }
      data.recovery_until = now.saturating_add(options.recovery_grace_period);
      data.successes.clear();
      for state in Arc::make_mut(&mut data.states).values_mut() {
        if state.state != RelayHealthState::Online {
          *state = RelayState {
            last_success_time: state.last_success_time,
            ..Default::default()
          };
        }
      }
      true
    });
  }

  pub fn reset(&self, relay: Option<&str>) {
    self.update(|data, _, _| {
      if let Some(url) = relay {
        let key = canonical(url);
        data.seen.shift_remove(&key);
        data.successes.shift_remove(&key);
        Arc::make_mut(&mut data.states).shift_remove(&key);
      } else {
        data.seen.clear();
        data.successes.clear();
        data.states = Arc::default();
      }
      true
    });
  }

  pub fn destroy(&self) {
    self.0.closed.cancel();
    self
      .0
      .notifications
      .clone()
      .on_termination(Termination::Completed);
  }

  pub async fn load(&self) {
    let Some(storage) = &self.0.options.storage else {
      return;
    };
    let Ok(Some(Value::Array(known))) = storage.get_item("known").await else {
      return;
    };
    let mut restored = States::new();
    for key in known.iter().filter_map(Value::as_str) {
      let Ok(url) = normalize_url(key) else {
        continue;
      };
      let Ok(Some(value)) = storage.get_item(key).await else {
        continue;
      };
      let Ok(mut state) = serde_json::from_value::<RelayState>(value) else {
        continue;
      };
      let now = self.now_ms();
      state.state = RelayHealthState::Offline;
      state.last_success_time = state.last_success_time.min(now);
      state.first_failure_time = None;
      if state.last_failure_time > now
        || now - state.last_failure_time >= self.0.options.failure_window
      {
        state.last_failure_time = 0;
        state.failure_count = 0;
        state.backoff_until = None;
      } else {
        state.backoff_until = state
          .backoff_until
          .filter(|until| *until > now)
          .map(|until| until.min(now.saturating_add(self.0.options.backoff_max_delay)));
      }
      restored.entry(url).or_insert(state);
    }
    self.update(|data, _, _| {
      let states = Arc::make_mut(&mut data.states);
      let before = states.len();
      for (key, state) in restored {
        states.entry(key).or_insert(state);
      }
      states.len() != before
    });
  }

  // One writer for the tracker, never a queue of writes per incoming frame.
  // Skip superseded snapshots and commit the known index after the records.
  async fn flush_changes(&self) {
    let mut changes = self.0.changes.subscribe();
    loop {
      changes.mark_unchanged();
      tokio::select! {
        _ = self.0.closed.cancelled() => return,
        _ = self.save() => {}
      }
      let mut data = self.0.evidence.lock();
      if !changes.has_changed().unwrap_or_default() {
        data.writing = false;
        return;
      }
    }
  }

  pub async fn save(&self) -> Result<(), String> {
    let Some(storage) = &self.0.options.storage else {
      return Ok(());
    };
    let _guard = self.0.writes.lock().await;
    let states = self.0.changes.borrow().clone();
    for (url, state) in states.iter() {
      storage.set_item(url, serde_json::json!(state)).await?;
    }
    storage
      .set_item(
        "known",
        serde_json::json!(states.keys().collect::<Vec<_>>()),
      )
      .await
  }
}

#[cfg(test)]
mod tests;
