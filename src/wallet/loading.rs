use std::fmt::Debug;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use indexmap::IndexMap;

use super::{WALLET_HISTORY_KIND, WALLET_KIND, WALLET_TOKEN_KIND};
use crate::helpers::relay_set;
use crate::loaders::{
  Load, LoaderError, SyncLoadRequest, SyncLoaderOptions, SyncLoaderStatus, SyncRelayState,
  create_sync_loader,
};
use crate::logger::Debugger;
use crate::relay::{GroupSubscriptionOptions, RelayFactory, RelayPool, TypedRelaySocket};
use crate::rx::{self, ObservableExt, Rx, Termination, rx_rust::observer::Event as Notification};
use crate::store::EventStore;
use crate::{Event, Filter};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WalletLoaderStatus {
  Relays { relays: Vec<String> },
  NegentropySupport { support: IndexMap<String, bool> },
  Loading,
  Loaded,
  Syncing,
  Synced { count: usize },
  Error { error: LoaderError },
}

pub type WalletSubscription = Arc<dyn Fn(Vec<String>, Vec<Filter>) -> Load<Event> + Send + Sync>;

#[derive(Clone)]
pub struct WalletLoaderOptions {
  pub sync: SyncLoaderOptions,
  pub subscription: WalletSubscription,
  pub pubkey: String,
  pub relays: Rx<Vec<String>>,
  pub use_delete_events: bool,
  pub report_synced_count: bool,
  pub logger: Option<Debugger>,
}

impl WalletLoaderOptions {
  pub fn new<F: RelayFactory>(
    pool: RelayPool<F>,
    store: EventStore,
    pubkey: impl Into<String>,
    relays: Rx<Vec<String>>,
  ) -> Self
  where
    <F::Socket as TypedRelaySocket>::ParentEvent: Debug + Sync,
  {
    Self::with_methods(
      SyncLoaderOptions::new(pool.clone(), store.clone()),
      Arc::new(move |urls, filters| {
        pool
          .subscription_with_options(
            urls,
            filters,
            GroupSubscriptionOptions {
              event_store: Some(store.clone()),
              ..Default::default()
            },
          )
          .map_err(|error| LoaderError::Request(error.to_string()))
          .into_cloneable_boxed()
      }),
      pubkey,
      relays,
    )
  }

  pub fn with_methods(
    sync: SyncLoaderOptions,
    subscription: WalletSubscription,
    pubkey: impl Into<String>,
    relays: Rx<Vec<String>>,
  ) -> Self {
    Self {
      sync,
      subscription,
      pubkey: pubkey.into(),
      relays,
      use_delete_events: false,
      report_synced_count: false,
      logger: None,
    }
  }
}

fn filters(options: &WalletLoaderOptions) -> Vec<Filter> {
  let kinds = [WALLET_KIND, WALLET_TOKEN_KIND, WALLET_HISTORY_KIND];
  let mut filters = vec![Filter {
    authors: Some(vec![options.pubkey.clone()]),
    kinds: Some(kinds.to_vec()),
    ..Default::default()
  }];
  if options.use_delete_events {
    filters.push(Filter {
      authors: Some(vec![options.pubkey.clone()]),
      kinds: Some(vec![5]),
      tags: [("#k".into(), kinds.iter().map(u64::to_string).collect())].into(),
      ..Default::default()
    });
  }
  filters
}

fn progress(
  status: Load<SyncLoaderStatus>,
  report_support: bool,
  loaded: Arc<AtomicUsize>,
) -> Rx<WalletLoaderStatus> {
  let mut previous = None;
  let mut counted = 0;
  status
    .materialize()
    .concat_map(move |message| {
      let mut updates = Vec::new();
      match message {
        Notification::Next(status) => {
          // Either view drives the shared sync loader. Its cumulative count
          // includes each event exactly once, even across duplicate relays.
          loaded.fetch_add(status.loaded - counted, Ordering::Relaxed);
          counted = status.loaded;
          if report_support
            && let Some(support) = status
              .relays
              .iter()
              .map(|(url, relay)| Some((url.clone(), relay.negentropy?)))
              .collect::<Option<IndexMap<_, _>>>()
            && previous.as_ref() != Some(&support)
          {
            previous = Some(support.clone());
            updates.push(WalletLoaderStatus::NegentropySupport { support });
          }
          for relay in status.relays.into_values() {
            if relay.state == SyncRelayState::Error
              && let Some(error) = relay.error
            {
              updates.push(WalletLoaderStatus::Error { error });
            }
          }
        }
        Notification::Termination(Termination::Error(error)) => {
          updates.push(WalletLoaderStatus::Error { error });
        }
        Notification::Termination(_) => {}
      }
      rx::from_iter(updates)
    })
    .into_cloneable_boxed()
}

fn load_relays(options: &WalletLoaderOptions, relays: Vec<String>) -> Rx<WalletLoaderStatus> {
  use WalletLoaderStatus::{Loaded, Loading, Relays, Synced, Syncing};

  if relays.is_empty() {
    if let Some(log) = &options.logger {
      log.log(&["Waiting for relays before loading wallet events".into()]);
    }
    return rx::of(Loaded);
  }
  if let Some(log) = &options.logger {
    log.log(&[
      "Loading wallet events from %d relays %o".into(),
      relays.len().into(),
      (&serde_json::json!(relays)).into(),
    ]);
  }
  let filters = filters(options);
  let loaded = Arc::new(AtomicUsize::new(0));
  let loader = create_sync_loader(options.sync.clone());
  let requests = filters.iter().enumerate().map(|(index, filter)| {
    let result = loader.load(SyncLoadRequest::new(relays.clone(), filter.clone()));
    progress(result.status, index == 0, loaded.clone())
  });
  let sync = rx::merge(requests);
  // The pinned TS implementation captures this value when it creates
  // of({ type: "synced", count: loaded }), before the cold backfill starts.
  let initial_count = loaded.load(Ordering::Relaxed);
  let report_synced_count = options.report_synced_count;
  let live = (options.subscription)(relays.clone(), filters.clone());
  let store = options.sync.event_store.clone();
  let logger = options.logger.clone();
  let live = live.materialize().filter_map(move |message| {
    match message {
      Notification::Next(event) => {
        // The pool adds relay provenance. Injected subscriptions may
        // instead deliver raw events for this adapter to store.
        if !store.has_event(&event.id) && filters.iter().any(|filter| filter.matches(&event)) {
          store.add(event);
        }
      }
      Notification::Termination(Termination::Error(error)) => {
        if let Some(log) = &logger {
          log.log(&["Subscription error: %s".into(), (&error.to_string()).into()]);
        }
      }
      Notification::Termination(_) => {}
    }
    None
  });

  rx::from_iter([Relays { relays }, Loading, Syncing])
    .concat(sync)
    .concat(rx::of(Loaded))
    .concat(rx::defer(move || {
      rx::of(Synced {
        count: if report_synced_count {
          loaded.load(Ordering::Relaxed)
        } else {
          initial_count
        },
      })
    }))
    .merge(live)
    .into_cloneable_boxed()
}

pub fn load_wallet_events(options: WalletLoaderOptions) -> Rx<WalletLoaderStatus> {
  let relays = options
    .relays
    .clone()
    .map(|urls| {
      let mut urls = relay_set(urls);
      urls.sort();
      urls
    })
    .distinct_until_changed()
    .into_cloneable_boxed();
  rx::switch_map(relays, move |urls| load_relays(&options, urls))
}

#[cfg(test)]
mod tests {
  use super::WalletLoaderStatus::*;
  use super::*;
  use crate::factory::EventTemplate;
  use crate::loaders::{SyncLoaderMethods, SyncResult, values};
  use crate::relay::{PoolConfig, WebSocketRelayFactory};
  use crate::rx::{BehaviorSubject, Observer};
  use crate::signers::{PrivateKeySigner, Signer};
  use crate::streams::Capacity;
  use futures_util::{StreamExt, TryStreamExt};
  use parking_lot::Mutex;

  const A: &str = "wss://a.example/";
  const B: &str = "wss://b.example/";

  async fn collect(status: Rx<WalletLoaderStatus>) -> Vec<WalletLoaderStatus> {
    rx::bounded(status, Capacity::new(32).unwrap())
      .try_collect()
      .await
      .unwrap()
  }

  fn fixture() -> WalletLoaderOptions {
    WalletLoaderOptions::with_methods(
      SyncLoaderOptions::new(
        SyncLoaderMethods::new(|_, _, _| values(vec![])),
        EventStore::new(),
      ),
      Arc::new(|_, _| values(vec![])),
      "bb".repeat(32),
      rx::of(vec![A.into()]),
    )
  }

  fn capture() -> (Debugger, Arc<Mutex<Vec<String>>>) {
    let messages = Arc::new(Mutex::new(Vec::new()));
    let record = messages.clone();
    let logger = Debugger::with_writer(std::io::sink());
    logger.enable_namespaces("*");
    logger.set_sink(Arc::new(move |_, line| {
      record.lock().push(line.message.clone());
    }));
    (logger, messages)
  }

  async fn signed(kind: u64, tags: Vec<Vec<String>>) -> Event {
    PrivateKeySigner::from_bytes(&[1; 32])
      .unwrap()
      .sign_event(EventTemplate {
        kind,
        tags,
        created_at: if kind == 5 { 11 } else { 10 },
        ..Default::default()
      })
      .await
      .unwrap()
  }

  #[tokio::test]
  async fn wallet_backfill_matches_pinned_zero_count_trace_and_can_report_successes() {
    let event = signed(WALLET_TOKEN_KIND, vec![]).await;
    for (report, count) in [(false, 0), (true, 1)] {
      let mut options = fixture();
      options.pubkey = event.pubkey.clone();
      options.report_synced_count = report;
      let stored = options.sync.event_store.clone();
      let token = event.clone();
      options.sync.methods.request = Arc::new(move |url, filters, _| {
        assert_eq!(url, A);
        assert_eq!(filters.len(), 1);
        let query = &filters[0];
        assert!(query.matches(&token));
        assert_eq!(query.kinds, Some(vec![17375, 7375, 7376]));
        assert_eq!(query.authors, Some(vec![token.pubkey.clone()]));
        values(if query.until.is_none() {
          vec![token.clone(), token.clone()]
        } else {
          vec![]
        })
      });
      assert!(!options.use_delete_events);
      assert_eq!(
        collect(load_wallet_events(options)).await,
        vec![
          Relays {
            relays: vec![A.into()]
          },
          Loading,
          Syncing,
          NegentropySupport {
            support: [(A.into(), false)].into()
          },
          Loaded,
          Synced { count }
        ]
      );
      assert_eq!(stored.get_event(&event.id).as_ref(), Some(&event));
      assert_eq!(stored.get_seen_relays(&event.id), vec![A]);
    }
  }

  #[tokio::test]
  async fn wallet_delete_filter_is_opt_in_for_sync_and_live_and_restricted_to_wallet_events() {
    let token = signed(WALLET_TOKEN_KIND, vec![]).await;
    let delete = signed(
      5,
      vec![
        vec!["k".into(), "7375".into()],
        vec!["e".into(), token.id.clone()],
      ],
    )
    .await;
    let unrelated = signed(5, vec![vec!["k".into(), "1".into()]]).await;
    for enabled in [false, true] {
      let mut options = fixture();
      let stored = options.sync.event_store.clone();
      options.pubkey = token.pubkey.clone();
      options.use_delete_events = enabled;
      let calls = Arc::new(Mutex::new(Vec::new()));
      let requests = calls.clone();
      options.sync.methods.request = Arc::new(move |_, filters, _| {
        requests.lock().push(filters[0].kinds.clone().unwrap());
        values(vec![])
      });
      let events = vec![
        token.clone(),
        token.clone(),
        unrelated.clone(),
        delete.clone(),
      ];
      options.subscription = Arc::new(move |urls, filters| {
        assert_eq!(urls, vec![A]);
        assert_eq!(filters.len(), 1 + usize::from(enabled));
        assert!(filters[0].matches(&events[0]));
        if enabled {
          assert_eq!(filters[1].kinds, Some(vec![5]));
          assert_eq!(filters[1].tags["#k"], vec!["17375", "7375", "7376"]);
          assert!(!filters[1].matches(&events[2]));
          assert!(filters[1].matches(&events[3]));
        }
        values(events.clone())
      });
      let statuses = collect(load_wallet_events(options)).await;
      assert_eq!(statuses.len(), 6);
      assert_eq!(stored.has_event(&token.id), !enabled);
      assert!(!stored.has_event(&unrelated.id));
      assert_eq!(calls.lock().len(), 1 + usize::from(enabled));
      assert_eq!(calls.lock().contains(&vec![5]), enabled);
    }
  }

  #[tokio::test]
  async fn wallet_negentropy_support_waits_for_every_relay_and_combines_backfill_counts() {
    let token = signed(WALLET_TOKEN_KIND, vec![]).await;
    let deletion = signed(5, vec![vec!["k".into(), "7375".into()]]).await;
    let mut options = fixture();
    options.pubkey = token.pubkey.clone();
    options.relays = rx::of(vec![B.into(), A.into()]);
    options.use_delete_events = true;
    options.report_synced_count = true;
    options.sync.methods.get_supported =
      Arc::new(|url| values(vec![(url == A).then_some(vec![77])]));
    options.sync.methods.sync = Some(Arc::new(move |url, filter, _| {
      assert_eq!(url, A);
      let selected = if filter.matches(&token) {
        &token
      } else {
        &deletion
      };
      assert!(filter.matches(selected));
      values(vec![SyncResult::from(selected.clone())])
    }));
    let statuses = collect(load_wallet_events(options)).await;
    assert_eq!(
      statuses,
      vec![
        Relays {
          relays: vec![A.into(), B.into()]
        },
        Loading,
        Syncing,
        NegentropySupport {
          support: [(A.into(), true), (B.into(), false)].into()
        },
        Loaded,
        Synced { count: 2 }
      ]
    );
  }

  #[tokio::test]
  async fn wallet_backfill_errors_are_statuses_but_live_errors_only_reach_the_logger() {
    let mut options = fixture();
    let (logger, messages) = capture();
    options.logger = Some(logger);
    options.use_delete_events = true;
    options.sync.methods.request = Arc::new(|_, filters, _| {
      if filters[0].kinds == Some(vec![5]) {
        rx::throw_error(LoaderError::Timeout)
      } else {
        rx::throw_error(LoaderError::Authentication("wallet".into()))
      }
    });
    options.subscription = Arc::new(|_, _| rx::throw_error(LoaderError::Request("closed".into())));
    let statuses = collect(load_wallet_events(options)).await;
    assert_eq!(statuses.len(), 8);
    assert!(statuses.contains(&Error {
      error: LoaderError::Timeout
    }));
    assert!(statuses.contains(&Error {
      error: LoaderError::Authentication("wallet".into())
    }));
    assert_eq!(statuses.last(), Some(&Synced { count: 0 }));
    assert!(
      messages
        .lock()
        .iter()
        .any(|message| message.contains("closed"))
    );
    assert_eq!(
      collect(progress(
        rx::throw_error(LoaderError::Saturated),
        true,
        Arc::default()
      ))
      .await,
      vec![Error {
        error: LoaderError::Saturated
      }]
    );
  }

  #[tokio::test]
  async fn wallet_switches_on_distinct_relay_sets_and_releases_the_previous_subscription() {
    let mut relays = BehaviorSubject::<Vec<String>>::shared(vec![]);
    let mut options = fixture();
    let (logger, messages) = capture();
    options.logger = Some(logger);
    options.relays = relays.clone().into_cloneable_boxed();
    let timeline = Arc::new(Mutex::new(Vec::new()));
    let trace = timeline.clone();
    let active = rx::Subject::<Event, LoaderError>::shared();
    options.subscription = Arc::new(move |urls, _| {
      trace.lock().push(Some(urls));
      let trace = trace.clone();
      active
        .clone()
        .do_before_disposal(move || trace.lock().push(None))
        .into_cloneable_boxed()
    });
    let source = load_wallet_events(options);
    assert!(messages.lock().is_empty());
    let mut status = rx::bounded(source.clone(), Capacity::new(16).unwrap());
    assert_eq!(status.next().await, Some(Ok(Loaded)));
    assert!(messages.lock()[0].contains("Waiting for relays"));
    let _ = relays.on_next(vec![B.into(), "wss://a.example".into(), A.into()]);
    let _ = relays.on_next(vec![A.into(), B.into()]);
    assert_eq!(
      status.next().await,
      Some(Ok(Relays {
        relays: vec![A.into(), B.into()]
      }))
    );
    let _ = relays.on_next(vec![B.into()]);
    assert_eq!(
      *timeline.lock(),
      vec![Some(vec![A.into(), B.into()]), None, Some(vec![B.into()])]
    );
    drop(status);
    assert_eq!(timeline.lock().last(), Some(&None));
    let mut again = rx::bounded(source, Capacity::new(16).unwrap());
    assert_eq!(
      again.next().await,
      Some(Ok(Relays {
        relays: vec![B.into()]
      }))
    );
    let _ = relays.on_next(vec![]);
    assert_eq!(timeline.lock().len(), 6);
    assert_eq!(timeline.lock().last(), Some(&None));
  }

  #[tokio::test(start_paused = true)]
  async fn wallet_removing_relays_cancels_both_backfills_and_ignores_late_events() {
    use std::time::Duration;
    use tokio::time::timeout;

    let token = signed(WALLET_TOKEN_KIND, vec![]).await;
    let mut relays = BehaviorSubject::<Vec<String>>::shared(vec![A.into()]);
    let mut pending = rx::Subject::<Event, LoaderError>::shared();
    let backfill = pending.clone();
    let (progress, mut steps) = tokio::sync::mpsc::channel(4);
    let mut options = fixture();
    options.pubkey = token.pubkey.clone();
    options.relays = relays.clone().into_cloneable_boxed();
    options.use_delete_events = true;
    let store = options.sync.event_store.clone();
    options.sync.methods.request = Arc::new(move |_, _, _| {
      let start = progress.clone();
      let stop = progress.clone();
      backfill
        .clone()
        .do_before_subscription(move || start.try_send("start").unwrap())
        .do_before_disposal(move || stop.try_send("stop").unwrap())
        .into_cloneable_boxed()
    });
    let mut statuses = rx::bounded(load_wallet_events(options), Capacity::new(16).unwrap());
    assert_eq!(
      statuses.next().await,
      Some(Ok(Relays {
        relays: vec![A.into()]
      }))
    );
    for _ in 0..2 {
      assert_eq!(
        timeout(Duration::from_secs(1), steps.recv()).await.unwrap(),
        Some("start")
      );
    }
    let _ = relays.on_next(vec![]);
    relays.on_termination(Termination::Completed);
    for _ in 0..2 {
      assert_eq!(
        timeout(Duration::from_secs(1), steps.recv()).await.unwrap(),
        Some("stop")
      );
    }
    let _ = pending.on_next(token.clone());
    let rest = statuses.try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(rest.last(), Some(&Loaded));
    assert!(!rest.iter().any(|status| matches!(status, Synced { .. })));
    assert!(!store.has_event(&token.id));
  }

  #[tokio::test(start_paused = true)]
  async fn wallet_pool_adapter_surfaces_shutdown_and_never_opens_a_socket() {
    let (pool, _driver) = RelayPool::new(WebSocketRelayFactory, PoolConfig::default()).unwrap();
    assert!(pool.shutdown());
    let options = WalletLoaderOptions::new(
      pool,
      EventStore::new(),
      "bb".repeat(32),
      rx::of(vec![A.into()]),
    );
    let statuses = collect(load_wallet_events(options)).await;
    assert!(statuses.iter().any(|status| matches!(
      status,
      Error {
        error: LoaderError::Request(_)
      }
    )));
    assert_eq!(statuses.last(), Some(&Synced { count: 0 }));
  }
}
