use std::{
  collections::HashSet,
  error::Error,
  sync::Arc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use indexmap::IndexMap;
use lru::LruCache;
use parking_lot::Mutex;
use rand::RngCore;
use rx_rust::{
  disposable::callback_disposal::CallbackDisposal, observable::Observable,
  operators::creating::create::Create,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::{
  runtime::Handle,
  task::AbortHandle,
  time::{Instant, sleep_until},
};

use super::EventVerifier;
use crate::{
  Event,
  helpers::{CachedEvent, get_event_hash, get_seen_relays, is_event},
  rx::{BehaviorSubject, ObservableExt, Observer, Rx, Subject},
  signers::verify_event,
};

const DAY: u64 = 86_400_000;
const PREFIX: &str = "applesauce:optimistic-verifier:v1:";
const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;

pub type EvidenceStorageError = Box<dyn Error + Send + Sync>;

#[async_trait]
pub trait OptimisticVerifierStorage: Send + Sync + 'static {
  async fn get_item(&self, key: &str) -> Result<Option<String>, EvidenceStorageError>;
  async fn set_item(&self, key: &str, value: &str) -> Result<(), EvidenceStorageError>;
}

#[derive(Clone)]
pub struct OptimisticEventVerifierOptions {
  pub storage: Option<Arc<dyn OptimisticVerifierStorage>>,
  pub minimum_verification_rate: f64,
  pub verified_events_for_trust: u64,
  pub days_for_trust: u64,
  pub verified_events_per_day: u64,
  pub history_days: u64,
  pub cache_size: usize,
  pub verify_event: Option<EventVerifier>,
}

impl Default for OptimisticEventVerifierOptions {
  fn default() -> Self {
    Self {
      storage: None,
      minimum_verification_rate: 0.1,
      verified_events_for_trust: 10_000,
      days_for_trust: 14,
      verified_events_per_day: 20,
      history_days: 30,
      cache_size: 10_000,
      verify_event: None,
    }
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum VerifierError {
  #[error("minimum verification rate must be greater than zero and at most one")]
  Rate,
  #[error("evidence counts and cache size must be positive safe integers")]
  Count,
  #[error("history must retain at least as many days as needed for trust")]
  History,
  #[error("asynchronous evidence storage requires a Tokio runtime")]
  Runtime,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RelayVerificationHistory {
  pub timestamp: u64,
  pub verified: u64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RelayVerificationState {
  pub relay: String,
  pub ready: bool,
  pub trust: f64,
  pub verification_probability: f64,
  pub verified: u64,
  pub history: Vec<RelayVerificationHistory>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VerificationResult {
  Verified,
  Skipped,
  Cached,
  Invalid,
}

#[derive(Clone, Debug, PartialEq)]
pub struct OptimisticVerification {
  pub event: Event,
  pub relays: Vec<String>,
  pub probability: f64,
  pub result: VerificationResult,
  pub signature_checked: bool,
}

#[derive(Serialize, Deserialize)]
struct Evidence {
  version: u8,
  days: Vec<(u64, u64)>,
  #[serde(skip_serializing_if = "Option::is_none")]
  reset: Option<u64>,
}

impl Evidence {
  fn empty(reset: Option<u64>) -> Self {
    Self {
      version: 1,
      days: Vec::new(),
      reset,
    }
  }

  fn parse(raw: &str, cap: u64) -> Option<Self> {
    let mut evidence: Self = serde_json::from_str(raw).ok()?;
    if evidence.version != 1 || evidence.reset.is_some_and(|reset| reset > MAX_SAFE_INTEGER) {
      return None;
    }
    let mut days = HashSet::new();
    for (day, count) in &mut evidence.days {
      if *day > MAX_SAFE_INTEGER || *count > MAX_SAFE_INTEGER || !days.insert(*day) {
        return None;
      }
      *count = (*count).min(cap);
    }
    evidence.days.sort_unstable_by_key(|(day, _)| *day);
    Some(evidence)
  }

  fn prune(&mut self, now: u64, days: u64) {
    self.days.retain(|(day, _)| *day <= now && now - day < days);
  }
}

struct Progress {
  evidence: Evidence,
  ready: bool,
  dirty: bool,
  worker: Option<AbortHandle>,
}

impl Drop for Progress {
  fn drop(&mut self) {
    if let Some(worker) = self.worker.take() {
      worker.abort();
    }
  }
}

struct Relay {
  url: String,
  progress: Mutex<Progress>,
  changes: BehaviorSubject<()>,
}

struct Cache {
  signatures: LruCache<(String, String), ()>,
  credited: LruCache<String, ()>,
}

struct Inner {
  options: OptimisticEventVerifierOptions,
  storage: Option<(Handle, Arc<dyn OptimisticVerifierStorage>)>,
  daily_cap: u64,
  clock: Arc<dyn Fn() -> u64 + Send + Sync>,
  random: Arc<dyn Fn() -> u32 + Send + Sync>,
  relays: Mutex<IndexMap<String, Arc<Relay>>>,
  cache: Mutex<Cache>,
  known: BehaviorSubject<Vec<String>>,
  outcomes: Subject<OptimisticVerification>,
}

#[derive(Clone)]
pub struct OptimisticEventVerifier(Arc<Inner>);

impl Default for OptimisticEventVerifier {
  fn default() -> Self {
    Self::new()
  }
}

impl OptimisticEventVerifier {
  pub fn new() -> Self {
    Self::with_options(OptimisticEventVerifierOptions::default()).expect("valid default options")
  }

  pub fn with_options(options: OptimisticEventVerifierOptions) -> Result<Self, VerifierError> {
    Self::build(
      options,
      || {
        SystemTime::now()
          .duration_since(UNIX_EPOCH)
          .unwrap_or_default()
          .as_millis() as u64
      },
      || rand::rngs::OsRng.next_u32(),
    )
  }

  pub(super) fn build(
    mut options: OptimisticEventVerifierOptions,
    clock: impl Fn() -> u64 + Send + Sync + 'static,
    random: impl Fn() -> u32 + Send + Sync + 'static,
  ) -> Result<Self, VerifierError> {
    if !(options.minimum_verification_rate > 0.0 && options.minimum_verification_rate <= 1.0) {
      return Err(VerifierError::Rate);
    }
    if [
      options.verified_events_for_trust,
      options.days_for_trust,
      options.verified_events_per_day,
      options.history_days,
      options.cache_size as u64,
    ]
    .into_iter()
    .any(|count| !(1..=MAX_SAFE_INTEGER).contains(&count))
    {
      return Err(VerifierError::Count);
    }
    if options.history_days < options.days_for_trust {
      return Err(VerifierError::History);
    }
    let storage = if let Some(storage) = options.storage.take() {
      Some((
        Handle::try_current().map_err(|_| VerifierError::Runtime)?,
        storage,
      ))
    } else {
      None
    };
    let daily_cap = options
      .verified_events_for_trust
      .div_ceil(options.days_for_trust)
      .max(options.verified_events_per_day);
    Ok(Self(Arc::new(Inner {
      options,
      storage,
      daily_cap,
      clock: Arc::new(clock),
      random: Arc::new(random),
      relays: Mutex::default(),
      // Allocate only on demand. A caller may choose a very large cache size.
      cache: Mutex::new(Cache {
        signatures: LruCache::unbounded(),
        credited: LruCache::unbounded(),
      }),
      known: BehaviorSubject::shared(Vec::new()),
      outcomes: Subject::shared(),
    })))
  }

  pub fn relays(&self) -> Rx<Vec<String>> {
    self.0.known.clone().into_cloneable_boxed()
  }

  pub fn verifications(&self) -> Rx<OptimisticVerification> {
    self.0.outcomes.clone().into_cloneable_boxed()
  }

  fn state(&self, url: &str) -> Arc<Relay> {
    let mut relays = self.0.relays.lock();
    if let Some(relay) = relays.get(url) {
      return relay.clone();
    }
    let relay = Arc::new(Relay {
      url: url.to_owned(),
      progress: Mutex::new(Progress {
        evidence: Evidence::empty(None),
        ready: self.0.storage.is_none(),
        dirty: false,
        worker: None,
      }),
      changes: BehaviorSubject::shared(()),
    });
    relays.insert(url.to_owned(), relay.clone());
    let keys = relays.keys().cloned().collect();
    drop(relays);
    let _ = self.0.known.clone().on_next(keys);
    self.persist(&relay);
    relay
  }

  fn persist(&self, relay: &Arc<Relay>) {
    let Some((runtime, storage)) = &self.0.storage else {
      return;
    };
    let mut progress = relay.progress.lock();
    if progress.worker.is_some() {
      return;
    }
    let storage = storage.clone();
    let key = format!("{PREFIX}{}", relay.url);
    let cap = self.0.daily_cap;
    let weak = Arc::downgrade(relay);
    // One writer per relay coalesces overlapping changes. It owns no strong
    // reference to the relay across an external storage await.
    let task = runtime.spawn(async move {
      loop {
        let loaded = storage
          .get_item(&key)
          .await
          .ok()
          .flatten()
          .and_then(|raw| Evidence::parse(&raw, cap));
        let serialized = {
          let Some(relay) = weak.upgrade() else { return };
          let mut progress = relay.progress.lock();
          let pending = !progress.ready;
          let mut changed = pending;
          if let Some(stored) = loaded
            && ((pending && !progress.dirty)
              || stored.reset.unwrap_or_default() > progress.evidence.reset.unwrap_or_default())
          {
            progress.evidence = stored;
            changed = true;
          }
          progress.ready = true;
          let value = if progress.dirty {
            progress.dirty = false;
            Some(serde_json::to_string(&progress.evidence).expect("serializable evidence"))
          } else {
            progress.worker = None;
            None
          };
          drop(progress);
          if changed {
            let _ = relay.changes.clone().on_next(());
          }
          value
        };
        let Some(value) = serialized else { return };
        // Persistence errors must not reject an independently verified event.
        let _ = storage.set_item(&key, &value).await;
        let Some(relay) = weak.upgrade() else { return };
        let mut progress = relay.progress.lock();
        if !progress.dirty {
          progress.worker = None;
          return;
        }
      }
    });
    progress.worker = Some(task.abort_handle());
  }

  pub fn get_relay_state(&self, url: &str) -> RelayVerificationState {
    self.snapshot(&self.state(url))
  }

  fn snapshot(&self, state: &Relay) -> RelayVerificationState {
    let options = &self.0.options;
    let today = (self.0.clock)() / DAY;
    let mut progress = state.progress.lock();
    progress.evidence.prune(today, options.history_days);
    let history = progress
      .evidence
      .days
      .iter()
      .map(|(day, verified)| RelayVerificationHistory {
        timestamp: day * DAY,
        verified: *verified,
      })
      .collect::<Vec<_>>();
    let verified = history
      .iter()
      .fold(0u64, |sum, bucket| sum.saturating_add(bucket.verified));
    let qualified = history
      .iter()
      .filter(|bucket| bucket.verified >= options.verified_events_per_day)
      .count();
    let trust = if progress.ready {
      1.0f64
        .min(verified as f64 / options.verified_events_for_trust as f64)
        .min(qualified as f64 / options.days_for_trust as f64)
    } else {
      0.0
    };
    RelayVerificationState {
      relay: state.url.clone(),
      ready: progress.ready,
      verified,
      history,
      trust,
      verification_probability: options.minimum_verification_rate.powf(trust),
    }
  }

  pub fn relay(&self, url: &str) -> Rx<RelayVerificationState> {
    let state = self.state(url);
    let verifier = self.clone();
    let clock = self.0.clock.clone();
    Create::shared_boxed(move |observer| {
      let mut ticks = state.changes.clone();
      let timer = Handle::try_current().ok().map(|runtime| {
        let first = Instant::now() + Duration::from_millis(DAY - clock() % DAY);
        runtime.spawn(async move {
          let mut until = first;
          loop {
            sleep_until(until).await;
            let _ = ticks.on_next(());
            until = Instant::now() + Duration::from_millis(DAY - clock() % DAY);
          }
        })
      });
      state
        .changes
        .clone()
        .map(move |_| verifier.snapshot(&state))
        .subscribe(observer)
        .then(CallbackDisposal::new(move || {
          if let Some(timer) = timer {
            timer.abort();
          }
        }))
    })
    .distinct_until_changed()
    .into_cloneable_boxed()
  }

  pub fn history(&self, url: &str) -> Rx<Vec<RelayVerificationHistory>> {
    self
      .relay(url)
      .map(|state| state.history)
      .distinct_until_changed()
      .into_cloneable_boxed()
  }

  pub fn trust(&self, url: &str) -> Rx<f64> {
    self
      .relay(url)
      .map(|state| state.trust)
      .distinct_until_changed()
      .into_cloneable_boxed()
  }

  fn credit(&self, relay: &Arc<Relay>, today: u64) {
    let mut progress = relay.progress.lock();
    if !progress.ready {
      return;
    }
    let days = &mut progress.evidence.days;
    match days.binary_search_by_key(&today, |(day, _)| *day) {
      Ok(index) => days[index].1 = (days[index].1 + 1).min(self.0.daily_cap),
      Err(index) => days.insert(index, (today, 1)),
    }
    progress.dirty = true;
    drop(progress);
    self.persist(relay);
    let _ = relay.changes.clone().on_next(());
  }

  pub fn verify_event(&self, event: &CachedEvent) -> bool {
    let sources = get_seen_relays(event)
      .into_iter()
      .flatten()
      .map(|url| self.state(url))
      .collect::<Vec<_>>();
    let now = (self.0.clock)();
    let report = |result, probability, signature_checked| {
      let _ = self.0.outcomes.clone().on_next(OptimisticVerification {
        event: (**event).clone(),
        relays: sources.iter().map(|source| source.url.clone()).collect(),
        probability,
        result,
        signature_checked,
      });
    };
    let fail = |probability, checked| {
      for relay in &sources {
        let mut progress = relay.progress.lock();
        progress.evidence = Evidence::empty(Some(now));
        progress.dirty = true;
        drop(progress);
        self.persist(relay);
        let _ = relay.changes.clone().on_next(());
      }
      report(VerificationResult::Invalid, probability, checked);
      false
    };
    if !is_event(&serde_json::to_value(&**event).expect("serializable event"))
      || get_event_hash(event) != event.id
    {
      return fail(1.0, false);
    }
    let key = (event.id.clone(), event.sig.clone());
    if self.0.cache.lock().signatures.get(&key).is_some() {
      report(VerificationResult::Cached, 1.0, false);
      return true;
    }
    let probability = sources
      .iter()
      .map(|relay| self.snapshot(relay).verification_probability)
      .reduce(f64::max)
      .unwrap_or(1.0);
    // Sampling affects additional validation and evidence credit only.
    // The standard signature check always runs on an uncached wire event.
    if !verify_event(event) {
      return fail(probability, true);
    }
    if probability < 1.0 && (self.0.random)() as f64 / 4294967296.0 >= probability {
      report(VerificationResult::Skipped, probability, true);
      return true;
    }
    if self
      .0
      .options
      .verify_event
      .as_ref()
      .is_some_and(|check| !check(event))
    {
      return fail(probability, true);
    }
    let mut cache = self.0.cache.lock();
    cache.signatures.put(key, ());
    if cache.signatures.len() > self.0.options.cache_size {
      cache.signatures.pop_lru();
    }
    let credited = cache.credited.put(event.id.clone(), ()).is_some();
    if cache.credited.len() > self.0.options.cache_size {
      cache.credited.pop_lru();
    }
    drop(cache);
    report(VerificationResult::Verified, probability, true);
    if !credited {
      for relay in &sources {
        self.credit(relay, now / DAY);
      }
    }
    true
  }
}
