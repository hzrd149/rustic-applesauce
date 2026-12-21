use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use futures_util::{
  StreamExt,
  stream::{self, SelectAll},
};
use indexmap::IndexMap;
use parking_lot::Mutex;
use tokio::sync::Semaphore;
use tokio_stream::StreamMap;

use super::{
  CacheEmission, CacheRequest, Input, Load, LoadStream, LoaderError, NostrRequest, UpstreamPool,
  read, timed,
};
use crate::helpers::{ProfilePointer, get_public_contacts, merge_relay_sets};
use crate::rx::{self, ObservableExt};
use crate::store::EventStore;
use crate::streams::BoxStream;
use crate::{Event, Filter};

const RETRY_FILTERS: usize = 20;
const CACHE_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SocialGraphLoadRequest {
  pub pubkey: String,
  pub relays: Vec<String>,
  pub distance: usize,
  pub since: Option<u64>,
}

impl SocialGraphLoadRequest {
  pub fn new(pointer: ProfilePointer, distance: usize) -> Self {
    Self {
      pubkey: pointer.pubkey,
      relays: pointer.relays,
      distance,
      since: None,
    }
  }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SocialGraphRelayStatus {
  pub relay: String,
  pub requests: usize,
  pub events: usize,
  pub retries: usize,
  pub errors: usize,
  pub error: Option<LoaderError>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SocialGraphStatus {
  pub requested: usize,
  pub found: usize,
  pub missing: usize,
  pub queued: usize,
  pub in_flight: usize,
  pub done: bool,
  pub relays: IndexMap<String, SocialGraphRelayStatus>,
}

#[derive(Clone)]
pub struct SocialGraphLoaderResult {
  pub events: Load<Event>,
  pub status: Load<SocialGraphStatus>,
}

#[derive(Clone)]
pub struct SocialGraphLoaderOptions {
  pub event_store: Option<EventStore>,
  pub cache_request: Option<CacheRequest>,
  pub parallel: usize,
  pub concurrency: usize,
  pub extra_relays: Input<Vec<String>>,
  pub hints: bool,
  pub max_hint_relays: usize,
  pub max_requests_per_relay: usize,
  pub max_pending: usize,
}

impl Default for SocialGraphLoaderOptions {
  fn default() -> Self {
    Self {
      event_store: None,
      cache_request: None,
      parallel: 100,
      concurrency: 6,
      extra_relays: Input::default(),
      hints: false,
      max_hint_relays: 8,
      max_requests_per_relay: 4,
      max_pending: 100_000,
    }
  }
}

#[derive(Clone)]
pub struct SocialGraphLoader {
  pool: NostrRequest,
  options: SocialGraphLoaderOptions,
}

pub fn create_social_graph_loader(
  pool: impl UpstreamPool,
  options: SocialGraphLoaderOptions,
) -> SocialGraphLoader {
  SocialGraphLoader {
    pool: Arc::new(pool),
    options,
  }
}

fn contact_filters(pointers: &[SocialGraphLoadRequest]) -> Vec<Filter> {
  let mut groups = IndexMap::<_, Vec<_>>::new();
  for p in pointers {
    groups.entry(p.since).or_default().push(p.pubkey.clone());
  }
  groups
    .into_iter()
    .map(|(since, authors)| Filter {
      kinds: Some(vec![3]),
      authors: Some(authors),
      since,
      ..Default::default()
    })
    .collect()
}

type Graph = HashMap<String, Event>;
type Routes = IndexMap<String, Vec<SocialGraphLoadRequest>>;

fn route_batch(
  pointers: &[SocialGraphLoadRequest],
  base: &[String],
  opts: &SocialGraphLoaderOptions,
  found: &Graph,
) -> Routes {
  let mut pointers = pointers.to_vec();
  if let Some(oldest) = found.values().map(|e| e.created_at).min() {
    for p in &mut pointers {
      if found.contains_key(&p.pubkey) {
        p.since = Some(p.since.unwrap_or(0).max(oldest.saturating_add(1)));
      }
    }
  }
  let mut routes: Routes = base
    .iter()
    .map(|url| (url.clone(), pointers.clone()))
    .collect();
  if opts.hints {
    let mut hints = Routes::new();
    for pointer in pointers {
      for url in merge_relay_sets(&pointer.relays) {
        if !routes.contains_key(&url) {
          hints.entry(url).or_default().push(pointer.clone());
        }
      }
    }
    hints.sort_by(|_, a, _, b| b.len().cmp(&a.len()));
    routes.extend(hints.into_iter().take(opts.max_hint_relays));
  }
  routes
}

#[derive(Clone)]
struct Session {
  loader: SocialGraphLoader,
  base: Vec<String>,
  slots: Arc<Mutex<HashMap<String, Arc<Semaphore>>>>,
}

#[derive(Default)]
struct Response {
  events: usize,
  authors: HashSet<String>,
}

enum Attempt {
  Open(bool),
  Error(LoaderError),
  Event(Event),
}

enum BatchUpdate {
  Relay(String, Attempt),
  Found(Event, bool),
  Complete(Vec<SocialGraphLoadRequest>, Graph),
}

type Wire = BoxStream<(String, Attempt)>;

impl Session {
  fn request(&self, relay: String, filters: Vec<Filter>, retry: bool) -> Wire {
    let permits = self
      .loader
      .options
      .max_requests_per_relay
      .clamp(1, Semaphore::MAX_PERMITS);
    let slot = self
      .slots
      .lock()
      .entry(relay.clone())
      .or_insert_with(|| Arc::new(Semaphore::new(permits)))
      .clone();
    let pool = self.loader.pool.clone();
    Box::pin(async_stream::stream! {
      let _permit = slot
        .acquire_owned()
        .await
        .expect("relay slots stay open for this run");
      yield (relay.clone(), Attempt::Open(retry));
      let mut source = read(pool.request(vec![relay.clone()], filters));
      while let Some(item) = source.next().await {
        match item {
          Ok(event) => yield (relay.clone(), Attempt::Event(event)),
          Err(error) => {
            yield (relay.clone(), Attempt::Error(error));
            break;
          }
        }
      }
    })
  }

  fn batch(&self, pointers: Vec<SocialGraphLoadRequest>) -> LoadStream<BatchUpdate> {
    let session = self.clone();
    Box::pin(async_stream::try_stream! {
      let opts = &session.loader.options;
      let authors: HashSet<_> = pointers.iter().map(|p| p.pubkey.clone()).collect();
      let mut found = Graph::new();
      let mut cache: LoadStream<CacheEmission> = match &opts.cache_request {
        Some(cache) => timed(read(cache(contact_filters(&pointers))), Some(CACHE_TIMEOUT)),
        None => Box::pin(stream::empty()),
      };
      let mut requests = SelectAll::<Wire>::new();
      let mut responses = HashMap::<String, Response>::new();
      let mut routes = None;
      let mut retries = VecDeque::new();
      let mut retrying = false;
      let mut cache_done = false;
      loop {
        if requests.is_empty() && routes.is_some() {
          if !retrying {
            let current = routes.as_ref().expect("started routes");
            retries = retry_requests(current, &responses, &found);
            retrying = true;
          }
          if let Some((relay, filters)) = retries.pop_front() {
            requests.push(session.request(relay, filters, true));
          } else if cache_done || found.len() == authors.len() {
            break;
          }
        }

        // Cache release freezes refresh filters. Later cache hits can still
        // supply a newer contact list until every relay request is settled.
        enum Next {
          Cache(Option<Result<CacheEmission, LoaderError>>),
          Wire(Option<(String, Attempt)>),
        }
        let next = tokio::select! {
          cached = cache.next(), if !cache_done => Next::Cache(cached),
          reply = requests.next(), if !requests.is_empty() => Next::Wire(reply),
        };
        let event = match next {
          Next::Cache(Some(Ok(CacheEmission::Event(event)))) => event,
          Next::Cache(item) => {
            if let Some(Err(error @ (LoaderError::Lagged { .. } | LoaderError::Saturated))) = &item
            {
              Err(error.clone())?;
            }
            cache_done = !matches!(item, Some(Ok(CacheEmission::Release)));
            if routes.is_none() {
              let ordered = route_batch(&pointers, &session.base, opts, &found);
              for (relay, targets) in &ordered {
                requests.push(session.request(relay.clone(), contact_filters(targets), false));
              }
              routes = Some(ordered);
            }
            continue;
          }
          Next::Wire(None) => continue,
          Next::Wire(Some((relay, Attempt::Event(event)))) => {
            yield BatchUpdate::Relay(relay.clone(), Attempt::Event(event.clone()));
            if authors.contains(&event.pubkey) {
              let response = responses.entry(relay).or_default();
              response.events += 1;
              response.authors.insert(event.pubkey.clone());
            }
            event
          }
          Next::Wire(Some((relay, other))) => {
            yield BatchUpdate::Relay(relay, other);
            continue;
          }
        };
        if event.kind != 3
          || !authors.contains(&event.pubkey)
          || found
            .get(&event.pubkey)
            .is_some_and(|e| e.created_at >= event.created_at)
        {
          continue;
        }
        let first = found.insert(event.pubkey.clone(), event.clone()).is_none();
        yield BatchUpdate::Found(event, first);
      }
      yield BatchUpdate::Complete(pointers, found);
    })
  }
}

// A relay that returned duplicate versions or far fewer users than its peers
// may have truncated its result set. Retry only globally missing users.
fn retry_requests(
  routes: &Routes,
  responses: &HashMap<String, Response>,
  found: &Graph,
) -> VecDeque<(String, Vec<Filter>)> {
  let mut retries = VecDeque::new();
  for (url, targets) in routes {
    let Some(response) = responses.get(url) else {
      continue;
    };
    let count = targets
      .iter()
      .filter(|p| found.contains_key(&p.pubkey))
      .count();
    let covered = response.authors.len();
    if response.events <= covered && covered * 10 >= count * 9 {
      continue;
    }
    let missing: Vec<_> = targets
      .iter()
      .filter(|p| !found.contains_key(&p.pubkey))
      .collect();
    for chunk in missing.chunks(RETRY_FILTERS) {
      let filters = chunk
        .iter()
        .flat_map(|p| contact_filters(std::slice::from_ref(*p)))
        .collect();
      retries.push_back((url.clone(), filters));
    }
  }
  retries
}

#[derive(Clone)]
enum Message {
  Status(SocialGraphStatus),
  Event(Event),
}

impl SocialGraphLoader {
  fn run(&self, user: SocialGraphLoadRequest) -> LoadStream<Message> {
    let loader = self.clone();
    let mut extra_relays = loader.options.extra_relays.clone().into_stream();
    Box::pin(async_stream::try_stream! {
      let options = &loader.options;
      let store = options
        .event_store
        .clone()
        .map(crate::store::AsyncEventStore::from);
      let extra = extra_relays
        .next()
        .await
        .ok_or(LoaderError::Invalid("empty extra relay source"))??;
      drop(extra_relays);
      let session = Session {
        loader: loader.clone(),
        base: merge_relay_sets(user.relays.iter().chain(&extra)),
        slots: Arc::default(),
      };
      let mut seen = HashSet::from([user.pubkey.clone()]);
      let mut queue = VecDeque::from([user]);
      let mut active = StreamMap::<usize, LoadStream<BatchUpdate>>::new();
      let mut status = SocialGraphStatus::default();
      let mut progress = super::ProgressTimer::default();
      loop {
        while active.len() < options.concurrency.max(1) && !queue.is_empty() {
          let count = queue.len().min(options.parallel.max(1));
          let batch = queue.drain(..count).collect();
          status.requested += count;
          active.insert(status.requested, session.batch(batch));
          status.queued = queue.len();
          status.in_flight = active.len();
          progress.clear();
          yield Message::Status(status.clone());
        }
        if active.is_empty() {
          break;
        }
        let result = tokio::select! {
          () = progress.tick() => None,
          next = active.next() => next,
        };
        let Some((id, item)) = result else {
          progress.clear();
          yield Message::Status(status.clone());
          continue;
        };
        progress.schedule();
        match item? {
          BatchUpdate::Relay(relay, attempt) => {
            let stats =
              status
                .relays
                .entry(relay.clone())
                .or_insert_with(|| SocialGraphRelayStatus {
                  relay,
                  ..Default::default()
                });
            match attempt {
              Attempt::Open(retry) => {
                stats.requests += 1;
                stats.retries += usize::from(retry);
              }
              Attempt::Event(_) => stats.events += 1,
              Attempt::Error(error) => {
                stats.errors += 1;
                stats.error = Some(error);
                progress.clear();
                yield Message::Status(status.clone());
              }
            }
          }
          BatchUpdate::Found(event, first) => {
            status.found += usize::from(first);
            let stored = match &store {
              Some(store) => store.add(event).await.ok().flatten(),
              None => Some(event),
            };
            if let Some(event) = stored {
              yield Message::Event(event);
            }
          }
          BatchUpdate::Complete(pointers, mut graph) => {
            active.remove(&id);
            status.in_flight = active.len();
            for pointer in pointers {
              let latest = match graph.remove(&pointer.pubkey) {
                Some(event) => event,
                None => {
                  let cached = match &store {
                    Some(store) => store
                      .get_replaceable(3, &pointer.pubkey, None)
                      .await
                      .map_err(super::pool::request_error)?,
                    None => None,
                  };
                  match cached {
                    Some(event) => {
                      status.found += 1;
                      event
                    }
                    None => {
                      status.missing += 1;
                      continue;
                    }
                  }
                }
              };
              if pointer.distance > 0 {
                for contact in get_public_contacts(&latest) {
                  if !seen.insert(contact.pubkey.clone()) {
                    continue;
                  }
                  if queue.len() >= options.max_pending {
                    Err(LoaderError::Saturated)?;
                  }
                  let mut queued = SocialGraphLoadRequest::new(contact, pointer.distance - 1);
                  queued.since = pointer.since;
                  queue.push_back(queued);
                }
              }
            }
            status.queued = queue.len();
            if !active.is_empty() || !queue.is_empty() {
              progress.clear();
              yield Message::Status(status.clone());
            }
          }
        }
      }
      status.done = true;
      yield Message::Status(status);
    })
  }

  pub fn load(&self, user: SocialGraphLoadRequest) -> SocialGraphLoaderResult {
    let loader = self.clone();
    let work = rx::try_cold(move || loader.run(user.clone()))
      .share()
      .into_cloneable_boxed();
    SocialGraphLoaderResult {
      events: work
        .clone()
        .filter_map(|msg| match msg {
          Message::Event(e) => Some(e),
          _ => None,
        })
        .into_cloneable_boxed(),
      status: work
        .filter_map(|msg| match msg {
          Message::Status(s) => Some(s),
          _ => None,
        })
        .into_cloneable_boxed(),
    }
  }
}
