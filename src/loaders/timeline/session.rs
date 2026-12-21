use std::collections::HashSet;
use std::time::Duration;

use futures_util::StreamExt;
use indexmap::IndexMap;
use tokio::time::{Instant, sleep_until, timeout_at};
use tokio_stream::StreamMap;

use super::ranges::{Branch, Window};
use super::{
  Routing, TimelineFilterMap, TimelineLoader, TimelineOutboxFilter, TimelineState, TimelineStatus,
  TimelineWindow,
};
use crate::helpers::{OutboxMap, unix_now};
use crate::loaders::{
  Input, LoadStream, LoaderError,
  helpers::{Arrival, make_cache_request},
  read,
};
use crate::rx::Observer;
use crate::streams::BoxStream;
use crate::{Event, Filter};

#[derive(Clone, PartialEq, Eq, Hash)]
enum Source {
  Cache,
  Relay(String),
}

impl Source {
  fn name(&self) -> &str {
    match self {
      Self::Cache => "cache",
      Self::Relay(relay) => relay,
    }
  }
}

enum Change {
  Relays(Vec<String>),
  Filters(Vec<Filter>),
  Map(TimelineFilterMap),
  Cache(Vec<Filter>),
  Outbox(OutboxMap, TimelineOutboxFilter),
}

type Updates = StreamMap<usize, LoadStream<Change>>;

fn changes<T: Clone + Send + 'static>(
  input: Input<T>,
  update: impl Fn(T) -> Change + Send + 'static,
) -> LoadStream<Change> {
  Box::pin(input.into_stream().map(move |next| next.map(&update)))
}

fn inputs(loader: &TimelineLoader) -> Updates {
  let mut sources = Updates::new();
  match loader.routing.clone() {
    Routing::Common(relays, filters) => {
      sources.insert(0, changes(relays, Change::Relays));
      sources.insert(1, changes(filters, Change::Filters));
    }
    Routing::Map(map) => {
      sources.insert(0, changes(map, Change::Map));
      if loader.options.cache.is_some()
        && let Some(cache) = loader.options.cache_filters.clone()
      {
        sources.insert(1, changes(cache, Change::Cache));
      }
    }
    Routing::Outbox(outboxes, filter) => {
      sources.insert(
        0,
        changes(outboxes, move |map| Change::Outbox(map, filter.clone())),
      );
    }
    Routing::Cache(cache) => {
      sources.insert(0, changes(cache, Change::Cache));
    }
  }
  sources
}

enum Reply {
  Event(Event),
  End(Option<LoaderError>),
}

fn responses(
  mut stream: LoadStream<Event>,
  started: Instant,
  timeout: Duration,
) -> BoxStream<Reply> {
  Box::pin(async_stream::stream! {
    let mut next = if let Some(deadline) = started.checked_add(timeout) {
      timeout_at(deadline, stream.next())
        .await
        .unwrap_or(Some(Err(LoaderError::Timeout)))
    } else {
      stream.next().await
    };
    while let Some(item) = next {
      match item {
        Ok(event) => yield Reply::Event(event),
        Err(error) => {
          yield Reply::End(Some(error));
          return;
        }
      }
      next = stream.next().await;
    }
    yield Reply::End(None);
  })
}

struct Session {
  loader: TimelineLoader,
  filters: Option<Vec<Filter>>,
  relays: Option<Vec<String>>,
  window: Option<Window>,
  horizon: u64,
  branches: IndexMap<Source, Branch>,
  active: StreamMap<Source, BoxStream<Reply>>,
  statuses: Vec<TimelineStatus>,
}

impl Session {
  fn new(mut loader: TimelineLoader) -> Self {
    let _ = loader.status.on_next(Vec::new());
    Self {
      loader,
      filters: None,
      relays: None,
      window: None,
      horizon: unix_now(),
      branches: IndexMap::new(),
      active: StreamMap::new(),
      statuses: vec![],
    }
  }

  fn reconcile(&mut self, source: Source, filters: Vec<Filter>) {
    if filters.is_empty() {
      self.active.remove(&source);
      self.branches.shift_remove(&source);
    } else if self
      .branches
      .entry(source.clone())
      .or_default()
      .reconcile(filters, self.window)
    {
      self.active.remove(&source);
    }
  }

  fn map(&mut self, map: TimelineFilterMap) {
    self.branches.retain(|source, _| {
      if let Source::Relay(url) = source
        && !map.contains_key(url)
      {
        self.active.remove(source);
        return false;
      }
      true
    });
    for (url, filters) in map {
      self.reconcile(Source::Relay(url), filters);
    }
  }

  fn change(&mut self, change: Change) {
    match change {
      Change::Relays(relays) => self.relays = Some(relays),
      Change::Filters(filters) => {
        if self.loader.options.cache.is_some() {
          self.reconcile(Source::Cache, filters.clone());
        }
        self.filters = Some(filters);
      }
      Change::Map(map) => self.map(map),
      Change::Cache(filters) => self.reconcile(Source::Cache, filters),
      Change::Outbox(outboxes, filter) => {
        if self.loader.pool.is_some() {
          self.map(
            outboxes
              .iter()
              .map(|(url, users)| (url.clone(), filter.for_users(users, false)))
              .collect(),
          );
        }
        if self.loader.options.cache.is_some() {
          let users: Vec<_> = outboxes
            .into_values()
            .flatten()
            .map(|p| (p.pubkey.clone(), p))
            .collect::<IndexMap<_, _>>()
            .into_values()
            .collect();
          let filters = if users.is_empty() {
            vec![]
          } else {
            filter.for_users(&users, true)
          };
          self.reconcile(Source::Cache, filters);
        }
      }
    }
    if let (Some(relays), Some(filters)) = (&self.relays, &self.filters) {
      self.map(
        relays
          .iter()
          .map(|url| (url.clone(), filters.clone()))
          .collect(),
      );
    }
  }

  fn set_window(&mut self, visible: TimelineWindow) {
    self.horizon = self.horizon.max(visible.until);
    let options = &self.loader.options;
    let window = Window {
      visible,
      horizon: self.horizon,
      prefetch: options.prefetch.unwrap_or(options.limit),
    };
    self.window = Some(window);
    for (source, branch) in &mut self.branches {
      if branch.change_window(window) {
        self.active.remove(source);
      }
    }
  }

  fn prepare(&mut self) {
    let Some(window) = self.window else {
      return;
    };
    let opts = &self.loader.options;
    let mut statuses = Vec::new();
    for (source, branch) in &mut self.branches {
      let now = opts.liveness.as_ref().map_or(0, |t| t.now_ms());
      if let Some((filters, started)) = branch.start(window, opts.limit, now) {
        let request = match source {
          Source::Cache => make_cache_request(opts.cache.clone().expect("cache source"), filters),
          Source::Relay(url) => self
            .loader
            .pool
            .as_ref()
            .expect("relay source")
            .request(vec![url.clone()], filters),
        };
        self.active.insert(
          source.clone(),
          responses(read(request), started, opts.response_timeout),
        );
      }
      statuses.extend(branch.statuses(source.name(), window));
    }
    if statuses == self.statuses {
      return;
    }
    let previous = std::mem::replace(&mut self.statuses, statuses);
    let _ = self.loader.status.on_next(self.statuses.clone());
    if let Some(report) = &opts.on_status {
      for mut old in previous {
        if !self
          .statuses
          .iter()
          .any(|s| s.source == old.source && s.filter == old.filter)
        {
          old.state = TimelineState::Removed;
          old.buffer = old.window;
          old.reason = None;
          old.error = None;
          report(old);
        }
      }
      for status in &self.statuses {
        report(status.clone());
      }
    }
  }

  fn finish(&mut self, source: Source, error: Option<LoaderError>) {
    self.active.remove(&source);
    let opts = &self.loader.options;
    let branch = self.branches.get_mut(&source).expect("active source");
    if let (Some(error), Some(log)) = (&error, &opts.logger) {
      log.log(&[
        "Timeline request failed".into(),
        crate::logger::LogValue::Error(error),
      ]);
    }
    let started = branch.finish(
      self.window.expect("active window"),
      error.as_ref(),
      opts.retry_delay,
    );
    if let Source::Relay(relay) = source
      && let Some(tracker) = &opts.liveness
    {
      if let Some(error) = error {
        tracker.record_request_failure(&relay, &error, started);
      } else {
        tracker.record_success(&relay);
      }
    }
  }

  async fn event(&mut self, source: Source, event: Event, store: bool) -> Option<Event> {
    let branch = self.branches.get_mut(&source).expect("active source");
    if !branch.receive(&event) {
      return None;
    }
    if !store {
      return Some(event);
    }
    let store = self
      .loader
      .options
      .event_store
      .clone()
      .map(crate::store::AsyncEventStore::from);
    match (source, store) {
      (Source::Cache, store) => Arrival::cache(event)
        .stored(store.as_ref())
        .await
        .map(|a| a.event),
      (Source::Relay(url), Some(store)) => store.add_from(event, &url).await.ok().flatten(),
      (_, None) => Some(event),
    }
  }
}

enum InputChange {
  Window(Option<Result<TimelineWindow, LoaderError>>),
  Routes(Option<(usize, Result<Change, LoaderError>)>),
  Reply(Option<(Source, Reply)>),
  Retry,
}

pub(super) fn run(
  loader: TimelineLoader,
  input: Input<TimelineWindow>,
  store: bool,
) -> LoadStream<Event> {
  let mut changes = inputs(&loader);
  let mut windows = input.into_stream();
  Box::pin(async_stream::try_stream! {
    let mut session = Session::new(loader);
    let mut live = true;
    let mut listed = HashSet::new();
    let mut seen = HashSet::new();
    loop {
      if !live && changes.is_empty() && session.active.is_empty() {
        break;
      }
      let retry = if live {
        session.branches.values().filter_map(Branch::retry_at).min()
      } else {
        None
      };
      let update = tokio::select! {
        biased;
        next = windows.next(), if live => InputChange::Window(next),
        next = changes.next(), if !changes.is_empty() => InputChange::Routes(next),
        next = session.active.next(), if !session.active.is_empty() => InputChange::Reply(next),
        () = sleep_until(retry.unwrap_or_else(Instant::now)), if retry.is_some() => InputChange::Retry,
      };
      match update {
        InputChange::Window(Some(input)) => session.set_window(input?.normalize(unix_now())?),
        InputChange::Window(None) => {
          if session.window.is_none() {
            break;
          }
          live = false;
          // Freeze each live route source at its last mapping. A source
          // that has not emitted may still provide the first mapping.
          for index in &listed {
            changes.remove(index);
          }
        }
        InputChange::Routes(Some((index, input))) => {
          if !live {
            changes.remove(&index);
          }
          listed.insert(index);
          session.change(input?);
        }
        InputChange::Reply(Some((source, Reply::Event(event)))) => {
          if let Some(value) = session
            .event(source, event, store)
            .await
            .filter(|e| !store || seen.insert(e.id.clone()))
          {
            yield value;
          }
          continue;
        }
        InputChange::Reply(Some((source, Reply::End(error)))) => session.finish(source, error),
        InputChange::Retry => {
          for branch in session.branches.values_mut() {
            branch.expire();
          }
        }
        InputChange::Routes(None) | InputChange::Reply(None) => continue,
      }
      session.prepare();
    }
  })
}
