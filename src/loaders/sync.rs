use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use indexmap::IndexMap;
use parking_lot::Mutex;
use tokio::time::Instant;
use tokio_stream::StreamMap;

use super::{
  Input, Load, LoadStream, LoaderError, LoaderLog, logging, read_with_capacity, timed, values,
};
use crate::helpers::merge_relay_sets;
use crate::logger::LogValue;
use crate::relay::protocol::RelayAuthOptions;
use rand::distributions::{Alphanumeric, DistString};
mod progress;
use crate::relay::support::RelayLiveness;
pub use crate::relay::support::SyncReceiveFilter;
use crate::rx::{self, ObservableExt, Termination, rx_rust::observer::Event as Notification};
use crate::store::EventStore;
use crate::streams::BoxStream;
use crate::{Event, Filter};
use progress::{Progress, monitor};

const TIMEOUT: Option<Duration> = Some(Duration::from_secs(30));
const PAGE_LIMIT: usize = 500;
const SYNC_CAPACITY: usize = 16_384;

fn read<T: Send + 'static>(source: Load<T>) -> LoadStream<T> {
  // Large catch-up pages can exceed the bridge's normal single-event budget.
  read_with_capacity(source, SYNC_CAPACITY)
}

pub type SyncRequestMethod =
  Arc<dyn Fn(String, Vec<Filter>, SyncMethodOptions) -> Load<Event> + Send + Sync>;
pub type SyncSupportedMethod = Arc<dyn Fn(String) -> Load<Option<Vec<u64>>> + Send + Sync>;
pub type SyncMaxLimitMethod = Arc<dyn Fn(String) -> Load<Option<usize>> + Send + Sync>;
pub type SyncSyncMethod =
  Arc<dyn Fn(String, Filter, SyncMethodOptions) -> Load<SyncResult> + Send + Sync>;
pub type FilterRelays = Arc<dyn Fn(&[String]) -> Vec<String> + Send + Sync>;

#[derive(Clone, Default)]
pub struct SyncMethodOptions {
  pub auth: RelayAuthOptions,
  pub batch_size: Option<usize>,
  pub receive_filter: Option<SyncReceiveFilter>,
}

#[derive(Clone, Debug)]
pub enum SyncResult {
  Received {
    from: String,
    event: Event,
  },
  Sent {
    from: String,
    event: Event,
    response: crate::relay::PublishAck,
  },
  SendFailed {
    from: String,
    event: Event,
    error: LoaderError,
  },
  RelayFailed {
    from: String,
    error: LoaderError,
  },
}

impl From<Event> for SyncResult {
  fn from(event: Event) -> Self {
    Self::Received {
      from: String::new(),
      event,
    }
  }
}

#[derive(Clone)]
pub struct SyncLoaderMethods {
  pub request: SyncRequestMethod,
  pub get_supported: SyncSupportedMethod,
  pub get_max_limit: Option<SyncMaxLimitMethod>,
  pub sync: Option<SyncSyncMethod>,
  pub filter_relays: Option<FilterRelays>,
}

impl SyncLoaderMethods {
  pub fn new(
    request: impl Fn(String, Vec<Filter>, SyncMethodOptions) -> Load<Event> + Send + Sync + 'static,
  ) -> Self {
    Self {
      request: Arc::new(request),
      get_supported: Arc::new(|_| values(vec![None])),
      get_max_limit: None,
      sync: None,
      filter_relays: None,
    }
  }
}

pub trait SyncLoaderRelay: Send + Sync + 'static {
  fn request(&self, filters: Vec<Filter>, options: SyncMethodOptions) -> Load<Event>;
  fn get_supported(&self) -> Load<Option<Vec<u64>>>;
  fn get_limitations(&self) -> Load<Option<usize>>;
  fn sync(
    &self,
    store: &EventStore,
    filter: Filter,
    options: SyncMethodOptions,
  ) -> Load<SyncResult>;
}

pub trait SyncLoaderPool: Clone + Send + Sync + 'static {
  type Relay: SyncLoaderRelay;

  fn relay(&self, url: &str) -> Result<Self::Relay, LoaderError>;
  fn filter_relays(&self, urls: &[String]) -> Vec<String>;

  fn into_sync_methods(self, store: &EventStore) -> SyncLoaderMethods {
    super::pool::methods(self, store)
  }
}

pub trait IntoSyncLoaderMethods {
  fn resolve(self, store: &EventStore) -> SyncLoaderMethods;
}

impl<P: SyncLoaderPool> IntoSyncLoaderMethods for P {
  fn resolve(self, store: &EventStore) -> SyncLoaderMethods {
    self.into_sync_methods(store)
  }
}

impl IntoSyncLoaderMethods for SyncLoaderMethods {
  fn resolve(self, _: &EventStore) -> SyncLoaderMethods {
    self
  }
}

pub trait SyncLivenessTracker: Send + Sync + 'static {
  fn record_success(&self, relay: &str);
  fn record_failure(&self, relay: &str);
}

impl SyncLivenessTracker for RelayLiveness {
  fn record_success(&self, relay: &str) {
    self.record_success(relay);
  }

  fn record_failure(&self, relay: &str) {
    self.record_failure(relay);
  }
}

#[derive(Clone)]
pub struct SyncLoaderOptions {
  pub logger: Option<LoaderLog>,
  pub event_store: EventStore,
  pub methods: SyncLoaderMethods,
  pub liveness: Option<Arc<dyn SyncLivenessTracker>>,
}

impl SyncLoaderOptions {
  pub fn new(pool: impl IntoSyncLoaderMethods, store: impl Into<EventStore>) -> Self {
    let store = store.into();
    Self {
      methods: pool.resolve(&store),
      logger: None,
      event_store: store,
      liveness: None,
    }
  }
}

#[derive(Clone)]
pub struct SyncLoadRequest {
  pub relays: Input<Vec<String>>,
  pub filter: Filter,
  pub limit: usize,
  pub timeout: Option<Duration>,
  pub concurrency: usize,
  pub method_options: SyncMethodOptions,
}

impl SyncLoadRequest {
  pub fn new(relays: impl Into<Input<Vec<String>>>, filter: Filter) -> Self {
    Self {
      relays: relays.into(),
      filter,
      limit: PAGE_LIMIT,
      timeout: TIMEOUT,
      concurrency: 10,
      method_options: SyncMethodOptions::default(),
    }
  }
}

#[derive(Clone, Default, PartialEq, Eq, Debug)]
pub struct SyncLoaderStatus {
  pub relays: IndexMap<String, SyncRelayStatus>,
  pub loaded: usize,
  pub done: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum SyncRelayMethod {
  Request,
  Negentropy,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub enum SyncRelayState {
  #[default]
  Pending,
  Checking,
  Loading,
  Complete,
  Incomplete,
  Error,
  Skipped,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum SyncIncomplete {
  Boundary { timestamp: u64 },
}

#[derive(Clone, Default, Debug, PartialEq, Eq)]
pub struct SyncRelayStatus {
  pub relay: String,
  pub state: SyncRelayState,
  pub negentropy: Option<bool>,
  pub method: Option<SyncRelayMethod>,
  pub count: usize,
  pub incomplete: Option<SyncIncomplete>,
  pub fallback_reason: Option<LoaderError>,
  pub error: Option<LoaderError>,
}

#[derive(Clone)]
pub struct PaginatedSyncLoaderOptions {
  pub log: Option<LoaderLog>,
  pub method_options: SyncMethodOptions,
  pub timeout: Option<Duration>,
  pub first_timeout: Option<Duration>,
  pub limit: usize,
  pub max_limit: Option<usize>,
  pub on_incomplete: Option<Arc<dyn Fn(u64) + Send + Sync>>,
}

impl Default for PaginatedSyncLoaderOptions {
  fn default() -> Self {
    Self {
      method_options: SyncMethodOptions::default(),
      timeout: TIMEOUT,
      first_timeout: None,
      limit: PAGE_LIMIT,
      max_limit: None,
      on_incomplete: None,
      log: None,
    }
  }
}

#[derive(Clone)]
pub struct NegentropyLoaderOptions {
  pub method_options: SyncMethodOptions,
  pub timeout: Option<Duration>,
  pub first_timeout: Option<Duration>,
  pub max_limit: Option<usize>,
}

impl Default for NegentropyLoaderOptions {
  fn default() -> Self {
    Self {
      method_options: SyncMethodOptions::default(),
      timeout: TIMEOUT,
      first_timeout: None,
      max_limit: None,
    }
  }
}

fn progress_timeout(timeout: Option<Duration>) -> Result<Option<Duration>, LoaderError> {
  if timeout.is_some_and(|t| t > Duration::from_millis(i32::MAX as u64)) {
    return Err(LoaderError::Invalid("sync timeout exceeds 2147483647ms"));
  }
  Ok(timeout.filter(|t| !t.is_zero()))
}

fn pages(
  request: SyncRequestMethod,
  relay: String,
  filter: Filter,
  options: PaginatedSyncLoaderOptions,
) -> LoadStream<Event> {
  Box::pin(async_stream::try_stream! {
    let page_size = options.limit.min(options.max_limit.unwrap_or(usize::MAX));
    let mut until = filter.until;
    let mut boundary = HashSet::new();
    loop {
      if let Some(log) = &options.log {
        log.log(&[
          "Loading block until:%s".into(),
          until.map_or(LogValue::Undefined, LogValue::from),
        ]);
      }
      let block = Filter {
        until,
        limit: Some(page_size),
        ..filter.clone()
      };
      let mut source = read(request(
        relay.clone(),
        vec![block],
        options.method_options.clone(),
      ));
      let mut ids = HashSet::new();
      let mut oldest_ids = HashSet::new();
      let mut count = 0;
      let mut oldest = None;
      let mut fresh = false;
      while let Some(item) = source.next().await {
        let event = item?;
        if until.is_some_and(|t| event.created_at > t)
          || filter.since.is_some_and(|t| event.created_at < t)
        {
          continue;
        }
        // Duplicate frames still occupy a slot in the relay's page.
        count += 1;
        if !ids.insert(event.id.clone()) {
          continue;
        }
        if oldest.is_none_or(|t| event.created_at < t) {
          oldest = Some(event.created_at);
          oldest_ids.clear();
        }
        if oldest == Some(event.created_at) {
          oldest_ids.insert(event.id.clone());
        }
        if boundary.contains(&event.id) {
          continue;
        }
        fresh = true;
        yield event;
      }
      if let Some(log) = &options.log {
        log.log(&["Found %d events".into(), count.into()]);
      }
      let Some(oldest) = oldest else { break };
      // Re-read the inclusive boundary until it stops producing fresh IDs.
      // A full repeated second is ambiguous. Flag it and continue farther back.
      if until == Some(oldest) && !fresh {
        if count >= page_size {
          if let Some(log) = &options.log {
            log.log(&["Incomplete boundary at:%d".into(), oldest.into()]);
          }
          if let Some(report) = &options.on_incomplete {
            report(oldest);
          }
        }
        let Some(next) = oldest
          .checked_sub(1)
          .filter(|t| *t >= filter.since.unwrap_or(0))
        else {
          break;
        };
        until = Some(next);
        boundary.clear();
      } else {
        if until == Some(oldest) {
          oldest_ids.extend(boundary);
        }
        until = Some(oldest);
        boundary = oldest_ids;
      }
    }
  })
}

pub fn paginated_sync_loader(
  request: SyncRequestMethod,
  relay: impl Into<String>,
  filter: Filter,
  options: PaginatedSyncLoaderOptions,
) -> Load<Event> {
  let relay = relay.into();
  rx::try_cold(move || {
    let mut options = options.clone();
    let progress = Progress::install(&mut options.method_options);
    rx::primed(paginated(
      request.clone(),
      relay.clone(),
      filter.clone(),
      options,
      progress,
    ))
  })
}

fn paginated(
  request: SyncRequestMethod,
  relay: String,
  filter: Filter,
  options: PaginatedSyncLoaderOptions,
  progress: Arc<Progress>,
) -> LoadStream<Event> {
  let (timeout, first) = (options.timeout, options.first_timeout);
  monitor(
    pages(request, relay, filter, options),
    progress,
    timeout,
    first,
  )
}

pub fn negentropy_loader(
  sync: SyncSyncMethod,
  relay: impl Into<String>,
  filter: Filter,
  options: NegentropyLoaderOptions,
) -> Load<Event> {
  let relay = relay.into();
  rx::try_cold(move || {
    let mut options = options.clone();
    let progress = Progress::install(&mut options.method_options);
    rx::primed(negentropy(
      sync.clone(),
      relay.clone(),
      filter.clone(),
      options,
      progress,
    ))
  })
}

fn negentropy(
  sync: SyncSyncMethod,
  relay: String,
  filter: Filter,
  mut options: NegentropyLoaderOptions,
  progress: Arc<Progress>,
) -> LoadStream<Event> {
  if let Some(size) = options.max_limit.filter(|n| *n > 0) {
    options.method_options.batch_size = Some(size);
  }
  let source = read(sync(relay, filter, options.method_options));
  Box::pin(monitor(source, progress, options.timeout, options.first_timeout).filter_map(received))
}

fn received(
  item: Result<SyncResult, LoaderError>,
) -> std::future::Ready<Option<Result<Event, LoaderError>>> {
  std::future::ready(match item {
    Ok(SyncResult::Received { event, .. }) => Some(Ok(event)),
    Ok(_) => None,
    Err(error) => Some(Err(error)),
  })
}

async fn probe<T: Send + 'static>(source: Load<Option<T>>, timeout: Option<Duration>) -> Option<T> {
  timed(read(source), timeout).next().await?.ok()?
}

enum Update {
  Loading(bool),
  Fallback(LoaderError),
  Event(Event),
  Finished(Option<SyncIncomplete>),
  Failed(LoaderError),
}

fn load_relay(
  methods: SyncLoaderMethods,
  request: SyncLoadRequest,
  relay: String,
  log: LoaderLog,
) -> BoxStream<Update> {
  // Derive the whole namespace once per relay, before capability discovery.
  let request_log = log
    .extend(&relay)
    .extend("request")
    .extend("backward")
    .extend(&correlation(8));
  Box::pin(async_stream::stream! {
    let started = Instant::now();
    let (supported, max_limit) = tokio::join!(
      probe((methods.get_supported)(relay.clone()), request.timeout),
      async {
        if let Some(max) = methods.get_max_limit {
          probe(max(relay.clone()), request.timeout)
            .await
            .filter(|size| *size > 0)
        } else {
          None
        }
      },
    );
    let first_timeout = request.timeout.map(|t| t.saturating_sub(started.elapsed()));
    let supports_sync = supported.is_some_and(|nips| nips.contains(&77)) && methods.sync.is_some();
    let method = if supports_sync {
      "negentropy"
    } else {
      "request"
    };
    log.log(&[
      "Loading from %s via %s".into(),
      (&relay).into(),
      method.into(),
    ]);
    yield Update::Loading(supports_sync);
    let mut options = request.method_options;
    let progress = Progress::install(&mut options);
    if let Some(sync) = methods.sync.filter(|_| supports_sync) {
      let mut events = negentropy(
        sync,
        relay.clone(),
        request.filter.clone(),
        NegentropyLoaderOptions {
          method_options: options.clone(),
          timeout: request.timeout,
          first_timeout,
          max_limit,
        },
        progress.clone(),
      );
      loop {
        match events.next().await {
          Some(Ok(event)) => yield Update::Event(event),
          Some(Err(error @ LoaderError::Authentication(_))) => {
            log.log(&[
              "Negentropy sync auth-required for %s".into(),
              (&relay).into(),
              LogValue::Error(&error),
            ]);
            yield Update::Failed(error);
            return;
          }
          Some(Err(error)) => {
            progress.close_auth();
            log.log(&[
              "Negentropy sync failed for %s, falling back to request".into(),
              (&relay).into(),
              LogValue::Error(&error),
            ]);
            yield Update::Fallback(error);
            break;
          }
          None => {
            yield Update::Finished(None);
            return;
          }
        }
      }
    }
    let incomplete = Arc::new(Mutex::new(None));
    let record = incomplete.clone();
    let mut events = paginated(
      methods.request,
      relay,
      request.filter,
      PaginatedSyncLoaderOptions {
        log: Some(request_log),
        method_options: options,
        timeout: request.timeout,
        first_timeout: if supports_sync { None } else { first_timeout },
        limit: request.limit,
        max_limit,
        on_incomplete: Some(Arc::new(move |timestamp| {
          record
            .lock()
            .get_or_insert(SyncIncomplete::Boundary { timestamp });
        })),
      },
      progress,
    );
    while let Some(item) = events.next().await {
      match item {
        Ok(event) => yield Update::Event(event),
        Err(error) => {
          yield Update::Failed(error);
          return;
        }
      }
    }
    let boundary = *incomplete.lock();
    yield Update::Finished(boundary);
  })
}

#[derive(Clone)]
pub(super) enum Message {
  Status(SyncLoaderStatus),
  Event(usize, Event),
}

fn snapshot(status: &mut SyncLoaderStatus) -> Message {
  status.done = status.relays.values().all(|entry| {
    matches!(
      entry.state,
      SyncRelayState::Complete
        | SyncRelayState::Incomplete
        | SyncRelayState::Error
        | SyncRelayState::Skipped
    )
  });
  Message::Status(status.clone())
}

fn apply_list(
  status: &mut SyncLoaderStatus,
  active: &mut StreamMap<String, BoxStream<Update>>,
  urls: Vec<String>,
  filter: Option<&FilterRelays>,
) -> bool {
  let urls = merge_relay_sets(urls);
  let allowed = filter.map(|select| select(&urls).into_iter().collect::<HashSet<_>>());
  let retained: HashSet<_> = urls.iter().collect();
  let before = status.relays.len();
  status.relays.retain(|url, _| {
    if retained.contains(url) {
      return true;
    }
    active.remove(url);
    false
  });
  let mut changed = before != status.relays.len();
  for relay in urls {
    if status.relays.contains_key(&relay) {
      continue;
    }
    let skipped = allowed.as_ref().is_some_and(|list| !list.contains(&relay));
    status.relays.insert(
      relay.clone(),
      SyncRelayStatus {
        relay,
        state: if skipped {
          SyncRelayState::Skipped
        } else {
          SyncRelayState::Pending
        },
        ..Default::default()
      },
    );
    changed = true;
  }
  changed
}

fn run(
  options: SyncLoaderOptions,
  mut request: SyncLoadRequest,
  log: LoaderLog,
) -> LoadStream<Message> {
  let dynamic = matches!(request.relays, Input::Live(_));
  let mut lists = std::mem::take(&mut request.relays).into_stream();
  Box::pin(async_stream::stream! {
    let store = crate::store::AsyncEventStore::from(options.event_store);
    request.timeout = match progress_timeout(request.timeout) {
      Ok(timeout) => timeout,
      Err(e) => {
        yield Err(e);
        return;
      }
    };
    let mut status = SyncLoaderStatus::default();
    let local = crate::helpers::is_never_matching_filter(&request.filter);
    let mut seen = HashSet::new();
    let mut active = StreamMap::new();
    let mut progress = super::ProgressTimer::default();
    let mut listing = true;
    let mut listed = false;
    if dynamic {
      yield Ok(Message::Status(status.clone()));
    }
    loop {
      while active.len() < request.concurrency.max(1) {
        let Some(relay) = status
          .relays
          .values_mut()
          .find(|r| r.state == SyncRelayState::Pending)
        else {
          break;
        };
        // A request that cannot match needs neither NIP-11 discovery nor a
        // transport. Completing locally supplies no evidence of relay health.
        if local {
          relay.state = SyncRelayState::Complete;
          yield Ok(snapshot(&mut status));
          continue;
        }
        relay.state = SyncRelayState::Checking;
        active.insert(
          relay.relay.clone(),
          load_relay(
            options.methods.clone(),
            request.clone(),
            relay.relay.clone(),
            log.clone(),
          ),
        );
        progress.clear();
        yield Ok(snapshot(&mut status));
      }
      if !listing && active.is_empty() {
        break;
      }
      tokio::select! {
        list = lists.next(), if listing => {
          if let Some(Ok(relays)) = list {
            let changed = apply_list(
              &mut status,
              &mut active,
              relays,
              options.methods.filter_relays.as_ref(),
            );
            if changed || !listed {
              progress.clear();
              yield Ok(snapshot(&mut status));
            }
            listed = true;
          } else {
            if let Some(Err(error)) = list {
              log.log(&["Relay list failed".into(), LogValue::Error(&error)]);
            }
            listing = false;
            if !listed {
              yield Ok(snapshot(&mut status));
            }
          }
        }
        update = active.next(), if !active.is_empty() => {
          let Some((url, update)) = update else {
            continue;
          };
          let entry = status.relays.get_mut(&url).expect("active relay is listed");
          match update {
            Update::Loading(negentropy) => {
              entry.state = SyncRelayState::Loading;
              entry.negentropy = Some(negentropy);
              entry.method = Some(if negentropy {
                SyncRelayMethod::Negentropy
              } else {
                SyncRelayMethod::Request
              });
            }
            Update::Fallback(reason) => {
              entry.method = Some(SyncRelayMethod::Request);
              entry.fallback_reason = Some(reason);
              entry.count = 0;
            }
            Update::Event(event) => {
              if let Ok(Some(event)) = store.add_from(event, &url).await {
                entry.count += 1;
                progress.schedule();
                if seen.insert(event.id.clone()) {
                  status.loaded += 1;
                  yield Ok(Message::Event(status.loaded, event));
                }
              }
              continue;
            }
            Update::Finished(incomplete) => {
              active.remove(&url);
              entry.incomplete = incomplete;
              entry.state = if incomplete.is_some() {
                SyncRelayState::Incomplete
              } else {
                SyncRelayState::Complete
              };
              if let Some(tracker) = &options.liveness {
                tracker.record_success(&url);
              }
            }
            Update::Failed(error) => {
              log.log(&[
                "Relay %s failed".into(),
                (&url).into(),
                LogValue::Error(&error),
              ]);
              active.remove(&url);
              entry.state = SyncRelayState::Error;
              if let Some(tracker) = options
                .liveness
                .as_ref()
                .filter(|_| entry.count == 0 && !matches!(error, LoaderError::Authentication(_)))
              {
                tracker.record_failure(&url);
              }
              entry.error = Some(error);
            }
          }
          progress.clear();
          yield Ok(snapshot(&mut status));
        }
        () = progress.tick() => {
          progress.clear();
          yield Ok(snapshot(&mut status));
        }
      }
    }
  })
}

#[derive(Clone)]
pub struct SyncLoaderResult {
  pub events: Load<Event>,
  pub status: Load<SyncLoaderStatus>,
}

pub(super) fn share_run(work: Load<Message>, capacity: usize) -> SyncLoaderResult {
  let run = work.share().into_cloneable_boxed();
  let statuses = run
    .clone()
    .filter_map(|message| match message {
      Message::Status(status) => Some(status),
      _ => None,
    })
    .replay(Some(1))
    .ref_count()
    .into_cloneable_boxed();
  let events = run
    .filter_map(|message| match message {
      Message::Event(sequence, event) => Some((sequence, event)),
      _ => None,
    })
    .replay(Some(capacity))
    .ref_count()
    .into_cloneable_boxed();

  // Either view keeps both replay buffers alive. A late event subscriber
  // receives an explicit lag error if it missed the beginning of the run.
  let status = events
    .clone()
    .filter_map(|_| None)
    .merge(statuses.clone())
    .into_cloneable_boxed();
  let mut expected = 1;
  let events = statuses
    .filter_map(|_| None)
    .merge(events)
    .materialize()
    .map(move |message| match message {
      Notification::Next((index, event)) if index == expected => {
        expected += 1;
        Notification::Next(event)
      }
      Notification::Next((index, _)) => {
        Notification::Termination(Termination::Error(LoaderError::Lagged {
          missed: (index - expected) as u64,
        }))
      }
      Notification::Termination(reason) => Notification::Termination(reason),
    })
    .dematerialize()
    .share()
    .into_cloneable_boxed();
  SyncLoaderResult { events, status }
}

#[derive(Clone)]
pub struct SyncLoader(SyncLoaderOptions, LoaderLog);

fn correlation(length: usize) -> String {
  Alphanumeric.sample_string(&mut rand::thread_rng(), length)
}

pub fn create_sync_loader(options: SyncLoaderOptions) -> SyncLoader {
  let log = logging::base(options.logger.as_ref(), "sync-loader");
  SyncLoader(options, log)
}

impl SyncLoader {
  pub fn load(&self, request: SyncLoadRequest) -> SyncLoaderResult {
    let options = self.0.clone();
    let log = self.1.extend(&correlation(4));
    share_run(
      rx::try_cold(move || run(options.clone(), request.clone(), log.clone())),
      SYNC_CAPACITY,
    )
  }
}
