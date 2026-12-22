//! Follow contacts to their write relays, then share one selection between
//! the history loader, live subscription and relay inspector.

mod view;

use std::{sync::Arc, time::Duration};

use futures_util::{StreamExt, future::try_join_all};
use rustic_applesauce::{
  Event, EventStore, Filter, ObservableExt, RelayPool, Rx,
  helpers::{
    OutboxMap, ProfilePointer, get_public_contacts, group_pubkeys_by_relay, merge_contacts,
    merge_relay_sets, unix_now,
  },
  loaders::{
    TimelineLoaderOptions, TimelineReason, TimelineState, TimelineWindow,
    create_outbox_timeline_loader,
  },
  relay::{
    GroupSubscriptionOptions, PoolConfig, RelayGroupError, RelayLiveness, WebSocketRelayFactory,
    ignore_unhealthy_relays, ignore_unhealthy_relays_on_pointers,
  },
  rx::{
    self, BehaviorSubject, Branches, Observer, Subscription, Termination, ValueError,
    observable::{
      MailboxKind, filter_optimal_relays, include_fallback_relays, include_mailboxes,
      watch_timeline_updates,
    },
  },
  store::EventStoreOptions,
  transport::ConnectionConfig,
};
use tokio::sync::watch;

use crate::model::{Settings, Snapshot, Source};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

const NOTE_LIMIT: usize = 250;

#[derive(Debug, thiserror::Error)]
#[error("The lookup relays couldn't load {0}.")]
struct LookupError(&'static str, #[source] RelayGroupError);

struct Session {
  pool: RelayPool<WebSocketRelayFactory>,
  health: RelayLiveness,
  store: EventStore,
}

// Switching profiles can drop the whole future, even during discovery.
impl Drop for Session {
  fn drop(&mut self) {
    self.pool.shutdown();
    self.store.dispose();
    self.health.destroy();
  }
}

pub async fn run(
  source: Source,
  settings: watch::Receiver<Settings>,
  output: watch::Sender<Snapshot>,
) -> Result<()> {
  // A lookup socket can receive three concurrent batches of 100 profiles
  // and 100 mailbox lists, plus EOSE and connection events.
  let config = PoolConfig::default().with_connection_config(ConnectionConfig {
    event_capacity: 1024,
    ..Default::default()
  });
  let (pool, driver) =
    RelayPool::new(WebSocketRelayFactory, config).expect("valid bounded pool configuration");
  let health = RelayLiveness::default();
  let session = Session {
    pool: pool.with_liveness([health.clone()]),
    health,
    store: EventStore::with_options(EventStoreOptions {
      model_keep_warm: Duration::ZERO,
      ..Default::default()
    }),
  };
  output.send_replace(Snapshot {
    loading: true,
    ..Default::default()
  });

  // Closing the last tab drops the session and lets the driver drain.
  let reader = async move {
    tokio::select! {
      _ = output.closed() => Ok(()),
      result = read(&session, &source, settings, &output) => result,
    }
  };
  let (result, drained) = tokio::join!(reader, driver);
  drained.map_err(Into::into).and(result)
}

// Bootstrap from trusted lookup relays. No relay supplied by a contact gets
// dialed by discovery, and the store verifies signatures before projection.
async fn discover(session: &Session, source: &Source) -> Result<(Vec<ProfilePointer>, usize)> {
  let Session { pool, store, .. } = session;
  let lookup = async |authors, kinds, what| -> Result<()> {
    let filter = Filter {
      authors: Some(authors),
      kinds: Some(kinds),
      ..Default::default()
    };
    let events = pool
      .request(source.lookup.clone(), filter.clone())
      .filter(move |event| filter.matches(event))
      .into_cloneable_boxed();
    // Missing profiles and mailboxes are normal. Fallback routing handles them.
    let stored = rx::map_events_to_store(events, store.clone(), true);
    if let Err(ValueError::Source(error)) = rx::last_value_from(stored).await {
      return Err(LookupError(what, error).into());
    }
    Ok(())
  };
  lookup(vec![source.pubkey.clone()], vec![0, 3], "the follow list").await?;
  let follows = store
    .get_replaceable(3, &source.pubkey, None)
    .ok_or("No verified follow list on the lookup relays")?;
  // Deduplicate the signed public contacts before bounding the work.
  let mut contacts = merge_contacts(get_public_contacts(&follows));
  let total = contacts.len();
  contacts.truncate(300);
  // Up to three requests share the same sockets and run concurrently.
  let batches = contacts.chunks(100).map(|group| {
    let authors = group.iter().map(|p| p.pubkey.clone()).collect();
    lookup(authors, vec![0, 10002], "profiles and write relays")
  });
  try_join_all(batches).await?;
  Ok((contacts, total))
}

pub(super) fn outbox_map(
  contacts: Vec<ProfilePointer>,
  store: &EventStore,
  health: &RelayLiveness,
  allowed: Vec<String>,
  settings: Rx<Settings>,
) -> Rx<OutboxMap> {
  let mailboxes = include_mailboxes(rx::of(contacts), store, MailboxKind::Outbox)
    .map({
      let allowed = allowed.clone();
      move |mut people| {
        for person in &mut people {
          person.relays.retain(|url| allowed.contains(url));
        }
        people
      }
    })
    .into_cloneable_boxed();
  let healthy = ignore_unhealthy_relays_on_pointers(mailboxes, health.clone());
  let health = health.clone();
  let selection = rx::switch_map(settings, move |options| {
    let mut fallbacks = merge_relay_sets(options.fallbacks);
    fallbacks.retain(|url| allowed.contains(url));
    let fallbacks = ignore_unhealthy_relays(rx::of(fallbacks), health.clone());
    let users = include_fallback_relays(healthy.clone(), fallbacks);
    filter_optimal_relays(users, options.max_connections, options.max_per_author)
  });
  let maps = selection
    .map(|users| group_pubkeys_by_relay(&users))
    .distinct_until_changed()
    .into_cloneable_boxed();
  // History, live notes and the inspector all need the same current selection.
  rx::share_replay(maps, 1, true)
}

async fn read(
  session: &Session,
  source: &Source,
  mut settings: watch::Receiver<Settings>,
  output: &watch::Sender<Snapshot>,
) -> Result<()> {
  let Session {
    pool,
    store,
    health,
  } = session;
  let (contacts, total_follows) = discover(session, source).await?;
  let authors: Vec<_> = contacts.iter().map(|p| p.pubkey.clone()).collect();
  let people = authors
    .iter()
    .map(|key| view::profile(store, key))
    .collect();
  output.send_modify(|state| {
    state.owner = view::profile(store, &source.pubkey);
    state.people = people;
    state.total_follows = total_follows;
    state.loading = !authors.is_empty();
  });

  let mut current = settings.borrow_and_update().clone();
  let mut limits = BehaviorSubject::shared(current.clone());
  let maps = outbox_map(
    contacts,
    store,
    health,
    source.allowed.clone(),
    limits.clone().into_cloneable_boxed(),
  );
  let routes = view::activity(pool.client(), maps.clone(), health, source.allowed.clone());

  let notes = Filter {
    kinds: Some(vec![1]),
    ..Default::default()
  };
  let until = unix_now();
  let range =
    |days: u64| TimelineWindow::new(until.saturating_sub(days.saturating_mul(86400)), until);
  let mut windows = BehaviorSubject::<TimelineWindow>::shared(range(current.days));
  let history = create_outbox_timeline_loader(
    pool.clone(),
    maps.clone(),
    notes.clone(),
    TimelineLoaderOptions {
      event_store: Some(store.clone()),
      liveness: Some(Arc::new(health.clone())),
      ..Default::default()
    },
  )
  .expect("the default timeline limits are valid");
  // Each history request targets one relay. Its failure belongs in the
  // inspector while the other routes can still supply notes.
  let activity = (routes, history.status())
    .combine()
    .map(|(mut routes, states)| {
      for route in &mut routes {
        for entry in states.iter().filter(|entry| entry.source == route.url) {
          route.unhealthy |= entry.reason == Some(TimelineReason::Request);
          route.partial |= entry.reason == Some(TimelineReason::Boundary);
        }
      }
      let loading = states
        .iter()
        .any(|entry| entry.state == TimelineState::Loading);
      (routes, loading)
    });
  let mut activity = rx::latest(activity.distinct_until_changed().into_cloneable_boxed());
  let _history = consume(history.load(windows.clone().into_cloneable_boxed()), output);

  let listen = |since| {
    let filter = Filter {
      since: Some(since),
      limit: Some(NOTE_LIMIT),
      ..notes.clone()
    };
    let options = GroupSubscriptionOptions::default().with_event_store(store.clone());
    consume(
      pool.outbox_subscription_with_options(maps.clone(), filter, options),
      output,
    )
  };
  let mut resume = until.saturating_sub(60);
  let mut live = current.live.then(|| listen(resume));

  // The store merges duplicate deliveries, including provenance updates.
  let timeline = store.timeline(&[Filter {
    authors: Some(authors),
    ..notes.clone()
  }]);
  let mut timeline = rx::latest(watch_timeline_updates(timeline, store));
  let mut events = Vec::new();
  loop {
    tokio::select! {
      changed = settings.changed() => {
        if changed.is_err() { break; }
        let next = settings.borrow_and_update().clone();
        if next.live != current.live {
          // A dropped subscription sends CLOSE. Resume inclusively to fill
          // the gap even if several notes arrived in the same second.
          if next.live {
            output.send_modify(|s| s.error = None);
            live = Some(listen(resume));
          } else {
            resume = unix_now();
            drop(live.take());
          }
        }
        if next.days != current.days {
          let _ = windows.on_next(range(next.days));
        }
        if next.max_connections != current.max_connections
          || next.max_per_author != current.max_per_author
          || next.fallbacks != current.fallbacks {
          let _ = limits.on_next(next.clone());
        }
        current = next;
      }
      Some((routes, loading)) = activity.next() => {
        output.send_modify(|s| {
          s.relays = routes;
          s.loading = loading;
          report_outage(s);
        });
        continue;
      }
      Some(mut items) = timeline.next() => {
        // A live timeline claims its members. Retire notes outside the reader's
        // window from this session's private memory store as well as the UI.
        if items.len() > NOTE_LIMIT {
          let ids = items.drain(NOTE_LIMIT..).map(|event| event.id).collect();
          store.remove_by_filters(&[Filter { ids: Some(ids), ..Default::default() }]);
        }
        events = items;
      }
    }
    let since = range(current.days).since;
    let items = events
      .iter()
      .take_while(|e| e.created_at >= since)
      .map(|event| view::note(store, event))
      .collect();
    output.send_if_modified(|s| {
      if s.notes == items {
        return false;
      }
      s.notes = items;
      report_outage(s);
      true
    });
  }
  Ok(())
}

fn report_outage(state: &mut Snapshot) {
  const OUTAGE: &str = "None of the selected relays could load this feed.";
  // A recovering relay can clear this warning, but a terminated subscription
  // still needs the reader's attention.
  if state.error.as_deref().is_none_or(|error| error == OUTAGE) {
    let failed = !state.loading
      && state.notes.is_empty()
      && !state.relays.is_empty()
      && state.relays.iter().all(|route| route.unhealthy);
    state.error = failed.then(|| OUTAGE.to_owned());
  }
}

// The library writes each accepted event into the configured store before
// emitting it. Retain the subscription and report only terminal failures.
fn consume<E: std::fmt::Display + Send + 'static>(
  events: Rx<Event, E>,
  output: &watch::Sender<Snapshot>,
) -> Subscription {
  let output = output.clone();
  events.subscribe_with_callback(drop, move |end| {
    if let Termination::Error(error) = end {
      output.send_modify(|s| {
        s.loading = false;
        s.error = Some(error.to_string());
      });
    }
  })
}

#[cfg(test)]
#[test]
fn terminal_stream_errors_survive_later_relay_status_updates() {
  let (output, updates) = watch::channel(Snapshot {
    loading: true,
    ..Default::default()
  });
  let completed = rx::empty().with_error_type().into_cloneable_boxed();
  let _finished = consume::<RelayGroupError>(completed, &output);
  assert!(!updates.has_changed().unwrap());
  let failure = RelayGroupError::Timeout(Duration::from_secs(30));
  let _live = consume(rx::throw_error(failure.clone()), &output);
  output.send_modify(report_outage);
  let state = updates.borrow();
  assert!(!state.loading);
  assert_eq!(state.error, Some(failure.to_string()));
}
