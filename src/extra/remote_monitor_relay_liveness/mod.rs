mod evidence;

use std::{
  collections::{BTreeMap, HashMap, HashSet},
  fmt::{Debug, Display},
  sync::Arc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use futures_util::StreamExt;
use indexmap::IndexSet;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::{
  runtime::Handle,
  sync::{oneshot, watch},
  time::{Instant, sleep},
};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};

use crate::{
  Event, Filter,
  common::{
    casts::{RelayDiscovery, RelayMonitor},
    helpers::{RELAY_DISCOVERY_KIND, RELAY_MONITOR_ANNOUNCEMENT_KIND},
  },
  helpers::{
    get_tag_value, get_url_hostname, merge_relay_sets, normalize_to_pubkey, normalize_url,
  },
  relay::{
    GroupSubscriptionOptions, PoolLivenessAttachment, PoolLivenessSource, RelayFactory,
    RelayLivenessSource, RelayPool, RelaySubscriptionOptions, RetryPolicy, TypedRelaySocket,
  },
  rx::{self, BehaviorSubject, ObservableExt, Observer, Rx, Termination},
  store::EventStore,
};
use evidence::{Evidence, Snapshot};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Nip66RelayStatus {
  Online,
  Offline,
  #[default]
  Unknown,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Nip66Capability {
  Open,
  #[default]
  Read,
  Write,
}

impl Nip66Capability {
  pub fn as_str(self) -> &'static str {
    match self {
      Self::Open => "open",
      Self::Read => "read",
      Self::Write => "write",
    }
  }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Nip66Network {
  #[default]
  Clearnet,
  Tor,
  I2p,
  Loki,
}

impl Nip66Network {
  pub fn as_str(self) -> &'static str {
    match self {
      Self::Clearnet => "clearnet",
      Self::Tor => "tor",
      Self::I2p => "i2p",
      Self::Loki => "loki",
    }
  }
}

pub type InterpretReport =
  Arc<dyn Fn(&RelayDiscovery, Nip66Capability) -> Result<Nip66RelayStatus, String> + Send + Sync>;

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct Nip66Monitor {
  pub pubkey: String,
  pub relays: Vec<String>,
  #[serde(skip)]
  pub interpret_report: Option<InterpretReport>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Nip66LivenessOptions {
  pub monitors: Vec<Nip66Monitor>,
  pub capability: Nip66Capability,
  pub network: Nip66Network,
  pub max_age: u64,
  pub max_clock_skew: u64,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub offline_quorum: Option<usize>,
  pub limit: usize,
  pub stale_as_offline: bool,
}

impl Default for Nip66LivenessOptions {
  fn default() -> Self {
    Self {
      monitors: Vec::new(),
      capability: Nip66Capability::Read,
      network: Nip66Network::Clearnet,
      max_age: 3_600_000,
      max_clock_skew: 60_000,
      offline_quorum: None,
      limit: 2000,
      stale_as_offline: false,
    }
  }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Nip66RelayObservation {
  pub monitor: String,
  pub state: Nip66RelayStatus,
  pub event_id: String,
  pub observed_at: u64,
  pub expires_at: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Nip66RelayState {
  pub state: Nip66RelayStatus,
  pub observations: Vec<Nip66RelayObservation>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Nip66LivenessError {
  #[error("Monitors must have distinct valid public keys and at least one relay")]
  InvalidMonitor,
  #[error("offlineQuorum must fit the configured monitor count")]
  InvalidQuorum,
  #[error("limit must be a positive integer")]
  InvalidLimit,
  #[error("Observation durations must be finite timer-safe values")]
  InvalidDuration,
  #[error("RemoteMonitorRelayLiveness needs a Tokio runtime")]
  MissingRuntime,
  #[error("RemoteMonitorRelayLiveness has been destroyed")]
  Destroyed,
}

impl Nip66LivenessOptions {
  fn validate(&mut self) -> Result<usize, Nip66LivenessError> {
    let mut keys = HashSet::new();
    for monitor in &mut self.monitors {
      monitor.pubkey =
        normalize_to_pubkey(&monitor.pubkey).ok_or(Nip66LivenessError::InvalidMonitor)?;
      monitor.relays = merge_relay_sets(&monitor.relays);
      if monitor.relays.is_empty() || !keys.insert(&monitor.pubkey) {
        return Err(Nip66LivenessError::InvalidMonitor);
      }
    }
    let count = self.monitors.len();
    let quorum = self.offline_quorum.unwrap_or(2.min(count));
    if !(1..=count).contains(&quorum) {
      return Err(Nip66LivenessError::InvalidQuorum);
    }
    if self.limit == 0 {
      return Err(Nip66LivenessError::InvalidLimit);
    }
    if !(1..=i32::MAX as u64).contains(&self.max_age) || self.max_clock_skew > i32::MAX as u64 {
      return Err(Nip66LivenessError::InvalidDuration);
    }
    Ok(quorum)
  }

  fn filters(&self, monitor: &Nip66Monitor, now: u64) -> Vec<Filter> {
    let filter = |kind, limit, since| Filter {
      kinds: Some(vec![kind]),
      authors: Some(vec![monitor.pubkey.clone()]),
      limit: Some(limit),
      since,
      ..Default::default()
    };
    vec![
      filter(RELAY_MONITOR_ANNOUNCEMENT_KIND, 1, None),
      filter(
        RELAY_DISCOVERY_KIND,
        self.limit,
        (!self.stale_as_offline).then(|| now.saturating_sub(self.max_age) / 1000),
      ),
    ]
  }
}

struct Tracker {
  store: EventStore,
  options: Nip66LivenessOptions,
  quorum: usize,
  clock: Arc<dyn Fn() -> u64 + Send + Sync>,
  seen: Mutex<IndexSet<String>>,
  evidence: Mutex<Evidence>,
  changes: watch::Sender<Arc<Snapshot>>,
  notifications: BehaviorSubject<()>,
  closed: CancellationToken,
}

struct Subscriptions {
  _timeline: AbortOnDropHandle<()>,
  pools: HashMap<usize, MonitorConnection>,
}

#[derive(Default)]
struct MonitorConnection {
  _workers: Vec<AbortOnDropHandle<()>>,
  generation: Arc<()>,
  attachments: usize,
}

#[derive(Clone)]
pub struct RemoteMonitorRelayLiveness {
  tracker: Arc<Tracker>,
  runtime: Handle,
  subscriptions: Arc<Mutex<Option<Subscriptions>>>,
}

impl RemoteMonitorRelayLiveness {
  pub fn new(store: EventStore, options: Nip66LivenessOptions) -> Result<Self, Nip66LivenessError> {
    Self::with_clock(store, options, || {
      SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
    })
  }

  pub fn with_clock(
    store: EventStore,
    mut options: Nip66LivenessOptions,
    clock: impl Fn() -> u64 + Send + Sync + 'static,
  ) -> Result<Self, Nip66LivenessError> {
    let quorum = options.validate()?;
    let runtime = Handle::try_current().map_err(|_| Nip66LivenessError::MissingRuntime)?;
    let filter = Filter {
      authors: Some(options.monitors.iter().map(|m| m.pubkey.clone()).collect()),
      kinds: Some(vec![RELAY_DISCOVERY_KIND, RELAY_MONITOR_ANNOUNCEMENT_KIND]),
      ..Default::default()
    };
    let timeline = store.timeline(&[filter]);
    let tracker = Arc::new(Tracker {
      options,
      store,
      quorum,
      clock: Arc::new(clock),
      seen: Mutex::default(),
      evidence: Mutex::default(),
      changes: watch::channel(Arc::default()).0,
      notifications: BehaviorSubject::shared(()),
      closed: CancellationToken::new(),
    });
    let subscriptions = Subscriptions {
      _timeline: AbortOnDropHandle::new(runtime.spawn(tracker.clone().watch_store(timeline))),
      pools: HashMap::new(),
    };
    Ok(Self {
      tracker,
      runtime,
      subscriptions: Arc::new(Mutex::new(Some(subscriptions))),
    })
  }

  pub fn seen(&self) -> IndexSet<String> {
    self.tracker.seen.lock().clone()
  }

  pub fn get_state(&self, relay: &str) -> Nip66RelayState {
    self.tracker.snapshot().get(relay)
  }

  pub fn state(&self, relay: &str) -> Rx<Nip66RelayState> {
    let relay = relay.to_owned();
    self.observe(move |s| s.get(&relay))
  }

  pub fn online(&self) -> Vec<String> {
    self.tracker.snapshot().online()
  }
  pub fn unhealthy(&self) -> Vec<String> {
    self.tracker.snapshot().unhealthy()
  }
  pub fn healthy(&self) -> Vec<String> {
    self.tracker.snapshot().healthy()
  }
  pub fn online_observable(&self) -> Rx<Vec<String>> {
    self.observe(Snapshot::online)
  }
  pub fn unhealthy_observable(&self) -> Rx<Vec<String>> {
    self.observe(Snapshot::unhealthy)
  }
  pub fn healthy_observable(&self) -> Rx<Vec<String>> {
    self.observe(Snapshot::healthy)
  }
  pub fn errors_observable(&self) -> Rx<BTreeMap<String, String>> {
    self.observe(|s| s.errors.clone())
  }

  pub fn filter(&self, relays: &[String]) -> Vec<String> {
    let snapshot = self.tracker.snapshot();
    self.tracker.seen.lock().extend(relays.iter().cloned());
    relays
      .iter()
      .filter(|url| snapshot.status(url) != Nip66RelayStatus::Offline)
      .cloned()
      .collect()
  }

  fn observe<T: Clone + Eq + Send + 'static>(
    &self,
    select: impl Fn(&Snapshot) -> T + Clone + Send + Sync + 'static,
  ) -> Rx<T> {
    let owner = self.clone();
    self
      .tracker
      .notifications
      .clone()
      .map(move |()| select(&owner.tracker.snapshot()))
      .distinct_until_changed()
      .into_cloneable_boxed()
  }

  pub fn connect_to_pool<F: RelayFactory>(
    &self,
    pool: &RelayPool<F>,
  ) -> Result<(), Nip66LivenessError>
  where
    <F::Socket as TypedRelaySocket>::ParentEvent: Debug + Sync,
  {
    self.register(pool, |_| ())
  }

  fn register<F: RelayFactory, T>(
    &self,
    pool: &RelayPool<F>,
    attach: impl FnOnce(&mut MonitorConnection) -> T,
  ) -> Result<T, Nip66LivenessError>
  where
    <F::Socket as TypedRelaySocket>::ParentEvent: Debug + Sync,
  {
    let now = (self.tracker.clock)();
    let mut subscriptions = self.subscriptions.lock();
    let active = subscriptions
      .as_mut()
      .ok_or(Nip66LivenessError::Destroyed)?;
    let connection = active.pools.entry(pool.pool_id()).or_insert_with(|| {
      let options = &self.tracker.options;
      let workers = options
        .monitors
        .iter()
        .map(|monitor| {
          let source = pool.subscription_with_options(
            monitor.relays.clone(),
            options.filters(monitor, now),
            GroupSubscriptionOptions {
              relay: Some(RelaySubscriptionOptions {
                reconnect: RetryPolicy::never(),
                ..Default::default()
              }),
              // The store verifies signatures before deduplication. A bad
              // copy from one relay must not suppress a valid copy elsewhere.
              event_store: None,
              deduplicate: false,
            },
          );
          AbortOnDropHandle::new(
            self
              .runtime
              .spawn(self.tracker.clone().follow(monitor.pubkey.clone(), source)),
          )
        })
        .collect();
      MonitorConnection {
        _workers: workers,
        ..Default::default()
      }
    });
    Ok(attach(connection))
  }

  pub fn disconnect_from_pool<F: RelayFactory>(&self, pool: &RelayPool<F>) {
    if let Some(active) = self.subscriptions.lock().as_mut() {
      active.pools.remove(&pool.pool_id());
    }
  }

  pub fn destroy(&self) {
    self.tracker.closed.cancel();
    let active = self.subscriptions.lock().take();
    if active.is_some() {
      drop(active);
      self
        .tracker
        .notifications
        .clone()
        .on_termination(Termination::Completed);
    }
  }
}

impl RelayLivenessSource for RemoteMonitorRelayLiveness {
  fn unhealthy_observable(&self) -> Rx<Vec<String>> {
    self.unhealthy_observable()
  }
  fn note_seen(&self, relay: &str) {
    self.tracker.seen.lock().insert(relay.to_owned());
  }
}
impl PoolLivenessSource for RemoteMonitorRelayLiveness {
  fn filter(&self, relays: &[String]) -> Vec<String> {
    self.filter(relays)
  }

  fn attach_pool<F: RelayFactory>(&self, pool: &RelayPool<F>) -> Option<PoolLivenessAttachment>
  where
    <F::Socket as TypedRelaySocket>::ParentEvent: Debug + Sync,
  {
    let id = pool.pool_id();
    let generation = self
      .register(pool, |connection| {
        connection.attachments += 1;
        connection.generation.clone()
      })
      .ok()?;
    // Keep no owning reference to the pool. Re-attaching an explicitly
    // disconnected pool creates a generation older guards must not cancel.
    let subscriptions = Arc::downgrade(&self.subscriptions);
    Some(PoolLivenessAttachment::new(move || {
      if let Some(subscriptions) = subscriptions.upgrade()
        && let Some(active) = subscriptions.lock().as_mut()
        && let Some(connection) = active.pools.get_mut(&id)
        && Arc::ptr_eq(&connection.generation, &generation)
      {
        connection.attachments -= 1;
        if connection.attachments == 0 {
          active.pools.remove(&id);
        }
      }
    }))
  }
}

impl Tracker {
  async fn watch_store(self: Arc<Self>, timeline: Rx<Vec<Event>>) {
    // Coalesce only whole store snapshots, after signature validation and
    // replacement. One timer covers expiry for every observing projection.
    let mut updates = rx::latest(timeline);
    let mut changes = self.changes.subscribe();
    let mut batch = None;
    let mut audit = None;
    let mut finished = false;
    loop {
      let next = changes.borrow_and_update().next_expiry;
      let expiry = next.map(|end| {
        let remaining = end.saturating_sub((self.clock)()).min(i32::MAX as u64);
        Instant::now() + Duration::from_millis(remaining)
      });
      let wake = async |at: Option<Instant>| {
        if let Some(at) = at {
          tokio::time::sleep_until(at).await;
        } else {
          std::future::pending::<()>().await;
        }
      };
      tokio::select! {
        biased;
        _ = wake(audit) => {
          self.replace_reports(batch.take().unwrap_or_default());
          audit = None;
        }
        _ = changes.changed() => {},
        _ = wake(expiry) => { self.snapshot(); },
        change = updates.next(), if !finished => match change {
          Some(snapshot) => {
            batch = Some(snapshot);
            audit.get_or_insert_with(|| Instant::now() + Duration::from_millis(50));
          }
          None => finished = true,
        },
      }
    }
  }

  async fn follow<E: Display + Send + 'static>(
    self: Arc<Self>,
    monitor: String,
    source: Rx<Event, E>,
  ) {
    let author = monitor.clone();
    let events = source
      .filter(move |event| {
        event.pubkey == author
          && matches!(
            event.kind,
            RELAY_DISCOVERY_KIND | RELAY_MONITOR_ANNOUNCEMENT_KIND
          )
      })
      .into_cloneable_boxed();
    let stored = rx::map_events_to_store(events, self.store.clone(), false);
    let mut delay = Duration::from_secs(5);
    loop {
      let (done, result) = oneshot::channel();
      let tracker = self.clone();
      let key = monitor.clone();
      let subscription = stored.clone().subscribe_with_callback(
        move |_| tracker.set_error(&key, None),
        move |termination| {
          let _ = done.send(termination);
        },
      );
      let Ok(Termination::Error(error)) = result.await else {
        return;
      };
      drop(subscription);
      self.set_error(&monitor, Some(error.to_string()));
      sleep(delay).await;
      delay = (delay * 2).min(Duration::from_secs(60));
    }
  }
}

#[cfg(test)]
mod tests;
