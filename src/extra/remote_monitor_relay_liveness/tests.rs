use super::*;
use crate::{
  factory::EventTemplate,
  helpers::npub_encode,
  relay::{PoolConfig, WebSocketRelayFactory, ignore_unhealthy_relays},
  rx::Subject,
  signers::{PrivateKeySigner, Signer},
};
use futures_util::SinkExt;
use serde_json::{Value, json};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use tokio::{net::TcpListener, time::timeout};
use tokio_tungstenite::{accept_async, tungstenite::Message};

use Nip66LivenessError::*;
use Nip66RelayStatus::*;

const NOW: u64 = 1_800_000_000_000;
const RELAY: &str = "wss://relay.example/";
const OTHER: &str = "wss://other.example/";
const ALIAS: &str = "wss://RELAY.example";
const GOOD: &[(&str, &str)] = &[("rtt-read", "10")];
const BAD: &[(&str, &str)] = &[("failed-read", "true")];

fn signer(key: u8) -> PrivateKeySigner {
  PrivateKeySigner::from_bytes(&[key; 32]).unwrap()
}
fn monitor(key: u8) -> Nip66Monitor {
  Nip66Monitor {
    pubkey: signer(key).public_key(),
    relays: vec!["wss://monitor.example/".to_owned()],
    interpret_report: None,
  }
}
fn explicit(key: u8) -> Nip66Monitor {
  Nip66Monitor {
    interpret_report: Some(Arc::new(|report, capability| {
      let tag = format!("failed-{}", capability.as_str());
      Ok(if get_tag_value(&report.event, &tag).is_some() {
        Offline
      } else if report.rtt_read().is_some() {
        Online
      } else {
        Unknown
      })
    })),
    ..monitor(key)
  }
}
fn options(monitors: Vec<Nip66Monitor>) -> Nip66LivenessOptions {
  Nip66LivenessOptions {
    monitors,
    max_age: 60_000,
    ..Default::default()
  }
}
fn create(store: &EventStore, opts: Nip66LivenessOptions) -> RemoteMonitorRelayLiveness {
  let start = Instant::now();
  RemoteMonitorRelayLiveness::with_clock(store.clone(), opts, move || {
    NOW + start.elapsed().as_millis() as u64
  })
  .unwrap()
}
async fn signed(key: u8, kind: u64, offset: i64, tags: Vec<Vec<String>>) -> Event {
  signer(key)
    .sign_event(EventTemplate {
      kind,
      created_at: (NOW / 1000).checked_add_signed(offset).unwrap(),
      content: String::new(),
      tags,
    })
    .await
    .unwrap()
}
async fn report(key: u8, url: &str, tags: &[(&str, &str)], offset: i64) -> Event {
  let mut fields = vec![vec!["d".to_owned(), url.to_owned()]];
  fields.extend(
    tags
      .iter()
      .map(|(name, value)| vec![(*name).to_owned(), (*value).to_owned()]),
  );
  signed(key, 30166, offset, fields).await
}
async fn announce(key: u8, frequency: u64, offset: i64) -> Event {
  signed(
    key,
    10166,
    offset,
    vec![vec!["frequency".to_owned(), frequency.to_string()]],
  )
  .await
}
async fn flush() {
  sleep(Duration::from_millis(80)).await;
}

#[test]
fn nip66_validates_monitors_quorum_limits_durations_and_runtime() {
  let store = EventStore::new();
  let check = |opts| {
    RemoteMonitorRelayLiveness::new(store.clone(), opts)
      .err()
      .unwrap()
  };
  let base = options(vec![monitor(7)]);
  assert_eq!(check(base.clone()), MissingRuntime);
  assert_eq!(check(options(vec![])), InvalidQuorum);
  let mut bad = monitor(7);
  bad.pubkey.clear();
  assert_eq!(check(options(vec![bad])), InvalidMonitor);
  let mut duplicate = monitor(7);
  duplicate.pubkey = npub_encode(&duplicate.pubkey).unwrap();
  assert_eq!(check(options(vec![duplicate, monitor(7)])), InvalidMonitor);
  let mut aliases = base.clone();
  aliases.monitors[0].relays = vec!["https://relay.example".into(), ALIAS.into()];
  assert_eq!(aliases.validate(), Ok(1));
  assert_eq!(aliases.monitors[0].relays, [RELAY]);
  let mut bad = monitor(7);
  bad.relays = vec!["bad relay".into()];
  assert_eq!(check(options(vec![bad])), InvalidMonitor);
  for quorum in [0, 2] {
    assert_eq!(
      check(Nip66LivenessOptions {
        offline_quorum: Some(quorum),
        ..base.clone()
      }),
      InvalidQuorum
    );
  }
  for max_age in [0, i32::MAX as u64 + 1] {
    assert_eq!(
      check(Nip66LivenessOptions {
        max_age,
        ..base.clone()
      }),
      InvalidDuration
    );
  }
  assert_eq!(
    check(Nip66LivenessOptions {
      max_clock_skew: u64::MAX,
      ..base.clone()
    }),
    InvalidDuration
  );
  assert_eq!(
    check(Nip66LivenessOptions { limit: 0, ..base }),
    InvalidLimit
  );
}

#[tokio::test(start_paused = true)]
async fn nip66_signed_timeline_replays_distinct_lists_and_expires_without_new_reports() {
  let store = EventStore::new();
  let handler = monitor(7);
  let tracker = create(&store, options(vec![handler.clone()]));
  let mut states = rx::latest(tracker.state(RELAY));
  let mut online = rx::latest(tracker.online_observable());
  let mut healthy = rx::latest(tracker.healthy_observable());
  let mut unhealthy = rx::latest(tracker.unhealthy_observable());
  assert_eq!(states.next().await, Some(Nip66RelayState::default()));
  assert_eq!(online.next().await, Some(vec![]));
  assert_eq!(healthy.next().await, Some(vec![]));
  assert_eq!(unhealthy.next().await, Some(vec![]));
  assert_eq!(tracker.filter(&[ALIAS.into()]), [ALIAS]);
  assert_eq!(tracker.get_state("invalid").state, Unknown);
  let event = report(7, ALIAS, GOOD, 0).await;
  store.add(event.clone()).unwrap();
  flush().await;
  let latest = Nip66RelayState {
    state: Online,
    observations: vec![Nip66RelayObservation {
      monitor: handler.pubkey,
      event_id: event.id,
      state: Online,
      observed_at: NOW,
      expires_at: NOW + 60_000,
    }],
  };
  assert_eq!(states.next().await, Some(latest.clone()));
  assert_eq!(tracker.get_state(ALIAS), latest);
  assert_eq!(
    serde_json::to_value(&latest).unwrap()["observations"][0]["expiresAt"],
    NOW + 60_000
  );
  assert_eq!(online.next().await.unwrap(), [RELAY]);
  assert_eq!(healthy.next().await.unwrap(), [RELAY]);
  assert!(tracker.unhealthy().is_empty());
  assert_eq!(tracker.online(), [RELAY]);
  assert!(
    timeout(Duration::from_millis(100), unhealthy.next())
      .await
      .is_err()
  );
  assert_eq!(
    timeout(Duration::from_secs(60), states.next())
      .await
      .unwrap()
      .unwrap(),
    Nip66RelayState::default()
  );
  assert_eq!(online.next().await, Some(vec![]));
  assert_eq!(tracker.healthy(), [RELAY]);
  assert_eq!(tracker.seen().into_iter().collect::<Vec<_>>(), [ALIAS]);
  tracker.destroy();
  assert!(states.next().await.is_none());
  assert!(online.next().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn nip66_cadence_caps_lifetime_and_getters_recheck_wall_clock_jumps() {
  let store = EventStore::new();
  let clock = Arc::new(AtomicU64::new(NOW));
  let read = clock.clone();
  let tracker = RemoteMonitorRelayLiveness::with_clock(
    store.clone(),
    options(vec![monitor(7), monitor(8)]),
    move || read.load(Ordering::Relaxed),
  )
  .unwrap();
  store.add(announce(7, 5, 0).await).unwrap();
  store.add(announce(8, 100, 0).await).unwrap();
  store.add(report(7, RELAY, GOOD, 0).await).unwrap();
  store.add(report(8, OTHER, GOOD, 0).await).unwrap();
  flush().await;
  assert_eq!(
    tracker.get_state(RELAY).observations[0].expires_at,
    NOW + 15_000
  );
  assert_eq!(
    tracker.get_state(OTHER).observations[0].expires_at,
    NOW + 60_000
  );
  clock.store(NOW + 15_000, Ordering::Relaxed);
  assert_eq!(tracker.get_state(RELAY).state, Unknown);
  assert_eq!(tracker.online(), [OTHER]);
  clock.store(NOW + 120_000, Ordering::Relaxed);
  assert!(tracker.online().is_empty());
  store.dispose();
  flush().await;
  tracker.destroy();
}

#[tokio::test(start_paused = true)]
async fn nip66_scopes_reports_to_transport_capability_and_domain() {
  let store = EventStore::new();
  let configure = |network, capability| {
    create(
      &store,
      Nip66LivenessOptions {
        network,
        capability,
        ..options(vec![monitor(7)])
      },
    )
  };
  use Nip66Capability::*;
  use Nip66Network::*;
  let clear = configure(Clearnet, Read);
  let tor = configure(Tor, Read);
  let writes = configure(Tor, Write);
  let i2p = configure(I2p, Open);
  let loki = configure(Loki, Read);
  let onion = "ws://example.onion/";
  let garlic = "ws://example.i2p/";
  store
    .add(report(7, RELAY, &[("rtt-read", "0"), ("n", "tor")], 0).await)
    .unwrap();
  store
    .add(report(7, OTHER, &[("rtt-open", "10")], 0).await)
    .unwrap();
  store.add(report(7, onion, GOOD, 0).await).unwrap();
  store.add(report(7, garlic, GOOD, 0).await).unwrap();
  flush().await;
  assert_eq!(clear.online(), Vec::<String>::new());
  assert_eq!(clear.get_state(OTHER).state, Unknown);
  assert_eq!(clear.filter(&[RELAY.into(), OTHER.into()]), [RELAY, OTHER]);
  assert_eq!(tor.online(), [RELAY]);
  assert_eq!(writes.get_state(RELAY).state, Unknown);
  assert!(loki.online().is_empty());
  store
    .add(report(7, garlic, &[("n", "i2p"), ("rtt-open", "12")], 1).await)
    .unwrap();
  store
    .add(report(7, onion, &[("n", "tor"), ("rtt-write", "21")], 1).await)
    .unwrap();
  flush().await;
  assert_eq!(i2p.online(), [garlic]);
  assert_eq!(writes.online(), [onion]);
}

#[tokio::test(start_paused = true)]
async fn nip66_ignores_forged_untrusted_future_and_malformed_evidence() {
  let store = EventStore::new();
  let tracker = create(&store, options(vec![monitor(7)]));
  store.add(report(9, RELAY, GOOD, 0).await).unwrap();
  let mut fake = report(7, RELAY, GOOD, 0).await;
  fake.sig = "0".repeat(128);
  assert!(store.add(fake).is_none());
  store.add(report(7, RELAY, GOOD, 3600).await).unwrap();
  store.add(announce(7, 1, 1000).await).unwrap();
  for invalid in ["", "not a URL", "https://no-websocket.test/"] {
    store.add(report(7, invalid, GOOD, 0).await).unwrap();
  }
  for (i, bad) in ["NaN", "-1", "10bad", "", "0x", "0o8", "Infinity", " "]
    .iter()
    .enumerate()
  {
    store
      .add(
        report(
          7,
          &format!("wss://bad{i}.example/"),
          &[("rtt-read", bad)],
          0,
        )
        .await,
      )
      .unwrap();
  }
  flush().await;
  assert!(tracker.online().is_empty());
  assert_eq!(tracker.get_state(RELAY), Nip66RelayState::default());
  assert_eq!(tracker.healthy().len(), 9);
  for rtt in ["0X2a", "0b110", "0o7", "1e-2", "\u{feff}2\t", "-0"] {
    assert!(evidence::non_negative_number(rtt));
  }
}

#[tokio::test(start_paused = true)]
async fn nip66_counts_each_publisher_once_and_applies_quorum_and_positive_veto() {
  let store = EventStore::new();
  let default = options(vec![explicit(7), explicit(8)]);
  let tracker = create(&store, default.clone());
  let single = create(
    &store,
    Nip66LivenessOptions {
      offline_quorum: Some(1),
      ..default
    },
  );
  let first = report(7, RELAY, BAD, 0).await;
  let second = report(7, ALIAS, BAD, 0).await;
  let winner = first.id.clone().min(second.id.clone());
  store.add(first).unwrap();
  store.add(second).unwrap();
  store
    .add(report(7, "wss://RELAY.example/", GOOD, -1).await)
    .unwrap();
  flush().await;
  let state = tracker.get_state(ALIAS);
  assert_eq!(state.observations.len(), 1);
  assert_eq!(state.observations[0].event_id, winner);
  assert_eq!(state.state, Unknown);
  assert!(tracker.unhealthy().is_empty());
  assert_eq!(single.unhealthy(), [RELAY]);
  store.add(report(8, RELAY, BAD, 0).await).unwrap();
  flush().await;
  assert_eq!(tracker.unhealthy(), [RELAY]);
  assert!(tracker.healthy().is_empty());
  assert_eq!(
    PoolLivenessSource::filter(&tracker, &[ALIAS.into(), OTHER.into()]),
    [OTHER]
  );
  let votes = tracker.get_state(RELAY).observations;
  assert!(votes[0].monitor < votes[1].monitor);
  store.add(report(8, RELAY, GOOD, 1).await).unwrap();
  flush().await;
  assert_eq!(single.get_state(RELAY).state, Online);
  assert_eq!(tracker.get_state(RELAY).state, Online);
}

#[tokio::test(start_paused = true)]
async fn nip66_filter_restores_eligibility_on_expiry_revisions_and_removal() {
  let store = EventStore::new();
  let tracker = create(&store, options(vec![explicit(7)]));
  let mut results = rx::latest(ignore_unhealthy_relays(
    rx::of(vec![RELAY.into()]),
    tracker.clone(),
  ));
  assert_eq!(results.next().await.unwrap(), [RELAY]);
  assert!(tracker.seen().contains(RELAY));
  store.add(report(7, RELAY, BAD, 0).await).unwrap();
  flush().await;
  assert_eq!(results.next().await, Some(vec![]));
  assert_eq!(
    timeout(Duration::from_secs(60), results.next())
      .await
      .unwrap()
      .unwrap(),
    [RELAY]
  );
  store.add(report(7, RELAY, BAD, 60).await).unwrap();
  flush().await;
  assert_eq!(tracker.get_state(RELAY).state, Offline);
  let event = report(7, RELAY, GOOD, 61).await;
  store.add(event.clone()).unwrap();
  flush().await;
  assert_eq!(tracker.get_state(RELAY).state, Online);
  assert!(store.remove(&event.id));
  flush().await;
  assert_eq!(tracker.get_state(RELAY).state, Unknown);
  assert!(tracker.healthy().is_empty());
}

#[tokio::test(start_paused = true)]
async fn nip66_decoder_failures_are_unknown_and_only_active_monitors_can_infer_stale_negatives() {
  let store = EventStore::new();
  let base = options(vec![monitor(7), monitor(8)]);
  let enabled = create(
    &store,
    Nip66LivenessOptions {
      stale_as_offline: true,
      ..base.clone()
    },
  );
  let ordinary = create(&store, base);
  let failed = create(
    &store,
    options(vec![Nip66Monitor {
      interpret_report: Some(Arc::new(|_, _| Err("Unknown provider schema".to_owned()))),
      ..monitor(7)
    }]),
  );
  for key in [7, 8] {
    store.add(report(key, RELAY, GOOD, -120).await).unwrap();
  }
  flush().await;
  assert_eq!(enabled.get_state(RELAY).state, Unknown);
  store.add(report(7, OTHER, GOOD, 0).await).unwrap();
  flush().await;
  assert_eq!(enabled.get_state(RELAY).state, Unknown);
  assert_eq!(failed.get_state(OTHER).observations[0].state, Unknown);
  store.add(report(8, OTHER, GOOD, 0).await).unwrap();
  flush().await;
  assert_eq!(enabled.get_state(RELAY).state, Offline);
  assert_eq!(enabled.filter(&[RELAY.into(), OTHER.into()]), [OTHER]);
  assert_eq!(ordinary.get_state(RELAY).state, Unknown);
  store.add(report(8, RELAY, GOOD, 0).await).unwrap();
  flush().await;
  assert_eq!(enabled.get_state(RELAY).state, Online);
  sleep(Duration::from_secs(61)).await;
  assert!(enabled.get_state(RELAY).observations.is_empty());
}

#[tokio::test(start_paused = true)]
async fn nip66_transport_errors_suspend_negative_votes_until_a_verified_report_arrives() {
  let store = EventStore::new();
  let author = signer(7).public_key();
  let tracker = create(&store, options(vec![explicit(7)]));
  let mut errors = rx::latest(tracker.errors_observable());
  assert!(errors.next().await.unwrap().is_empty());
  let mut first = Subject::<Event, &str>::shared();
  let active = Arc::new(Mutex::new(first.clone()));
  let source = active.clone();
  let attempts = Arc::new(AtomicUsize::new(0));
  let calls = attempts.clone();
  let messages = rx::defer(move || {
    calls.fetch_add(1, Ordering::Relaxed);
    source.lock().clone().into_cloneable_boxed()
  });
  let worker = tokio::spawn(tracker.tracker.clone().follow(author.clone(), messages));
  tokio::task::yield_now().await;
  let _ = first.on_next(report(7, RELAY, BAD, 0).await);
  flush().await;
  assert_eq!(tracker.unhealthy(), [RELAY]);
  first.on_termination(Termination::Error("offline"));
  assert_eq!(
    errors.next().await.unwrap(),
    BTreeMap::from([(author.clone(), "offline".into())])
  );
  assert!(tracker.unhealthy().is_empty());
  let mut next = Subject::<Event, &str>::shared();
  *active.lock() = next.clone();
  sleep(Duration::from_secs(4)).await;
  assert_eq!(attempts.load(Ordering::Relaxed), 1);
  sleep(Duration::from_millis(1001)).await;
  assert_eq!(attempts.load(Ordering::Relaxed), 2);
  let stranger = report(8, RELAY, GOOD, 0).await;
  let unrelated = signed(7, 1, 0, vec![]).await;
  let _ = next.on_next(stranger.clone());
  let _ = next.on_next(unrelated.clone());
  assert!(!store.has_event(&stranger.id));
  assert!(!store.has_event(&unrelated.id));
  let mut fake = report(7, RELAY, BAD, 1).await;
  fake.sig = "0".repeat(128);
  let _ = next.on_next(fake);
  assert!(tracker.unhealthy().is_empty());
  let _ = next.on_next(report(7, RELAY, BAD, 1).await);
  assert!(errors.next().await.unwrap().is_empty());
  assert_eq!(tracker.unhealthy(), [RELAY]);
  next.on_termination(Termination::Completed);
  worker.await.unwrap();
  tracker.destroy();
  assert!(errors.next().await.is_none());
}

#[tokio::test]
async fn nip66_pool_uses_scoped_filters_and_detaches_idempotently_without_shutting_down_the_pool() {
  timeout(Duration::from_secs(15), async {
    let store = EventStore::new();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = format!("ws://{}/", listener.local_addr().unwrap());
    let author = signer(7).public_key();
    let mut handler = monitor(7);
    handler.pubkey = npub_encode(&author).unwrap();
    handler.relays = vec![source.clone(), source];
    let (pool, driver) = RelayPool::new(WebSocketRelayFactory, PoolConfig::default()).unwrap();
    let task = tokio::spawn(driver);
    let tracker =
      RemoteMonitorRelayLiveness::with_clock(store.clone(), options(vec![handler.clone()]), || NOW)
        .unwrap();
    let pool = pool.with_liveness([tracker.clone()]);
    let mut socket = accept_async(listener.accept().await.unwrap().0)
      .await
      .unwrap();
    tracker.connect_to_pool(&pool).unwrap();
    tracker.connect_to_pool(&pool.clone()).unwrap();
    let req: Value =
      serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    assert_eq!(req[0], "REQ");
    assert_eq!(
      req[2],
      json!({"kinds":[10166],"authors":[author],"limit":1})
    );
    assert_eq!(
      req[3],
      json!({"kinds":[30166],"authors":[author],"limit":2000,"since":(NOW-60_000)/1000})
    );
    let event = report(7, RELAY, GOOD, 0).await;
    let mut forged = event.clone();
    forged.sig = "0".repeat(128);
    for candidate in [&forged, &event] {
      socket
        .send(Message::Text(
          json!(["EVENT", req[1], candidate]).to_string().into(),
        ))
        .await
        .unwrap();
    }
    let mut online = rx::latest(tracker.online_observable());
    while online.next().await.unwrap().is_empty() {}
    assert_eq!(tracker.online(), [RELAY]);
    assert_eq!(store.get_event(&event.id).as_ref(), Some(&event));
    tracker.disconnect_from_pool(&pool);
    tracker.disconnect_from_pool(&pool);
    let close: Value =
      serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    assert_eq!(close, json!(["CLOSE", req[1]]));
    tracker.destroy();
    assert_eq!(tracker.connect_to_pool(&pool), Err(Destroyed));
    tracker.disconnect_from_pool(&pool);
    assert!(online.next().await.is_none());
    let stale = RemoteMonitorRelayLiveness::new(
      store.clone(),
      Nip66LivenessOptions {
        stale_as_offline: true,
        limit: 25,
        ..options(vec![handler])
      },
    )
    .unwrap();
    stale.connect_to_pool(&pool).unwrap();
    let req: Value =
      serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    assert_eq!(
      req[3],
      json!({"kinds":[30166],"authors":[author],"limit":25})
    );
    stale.destroy();
    let close: Value =
      serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    assert_eq!(close, json!(["CLOSE", req[1]]));
    assert!(pool.shutdown());
    task.await.unwrap().unwrap();
  })
  .await
  .unwrap();
}

#[tokio::test]
async fn nip66_pool_attachments_release_only_their_own_generation() {
  let mut handler = monitor(7);
  handler.relays = vec!["ws://127.0.0.1:1234/".into()];
  let tracker = create(&EventStore::new(), options(vec![handler]));
  let (pool, _driver) = RelayPool::new(WebSocketRelayFactory, PoolConfig::default()).unwrap();
  let connected = || {
    tracker
      .subscriptions
      .lock()
      .as_ref()
      .unwrap()
      .pools
      .contains_key(&pool.pool_id())
  };
  let first = tracker.attach_pool(&pool).unwrap();
  tracker.disconnect_from_pool(&pool);
  assert!(!connected());
  let current = tracker.attach_pool(&pool).unwrap();
  let duplicate = tracker.attach_pool(&pool).unwrap();
  drop(first);
  assert!(connected());
  drop(duplicate);
  assert!(connected());
  drop(current);
  assert!(!connected());

  let configured = pool.clone().with_liveness([tracker.clone()]);
  drop(configured.clone());
  assert!(connected());
  drop(configured);
  assert!(!connected());
  let configured = pool.clone().with_liveness([tracker.clone()]);
  assert!(connected());
  assert!(configured.shutdown());
  assert!(!connected());
  tracker.destroy();
  assert!(tracker.attach_pool(&pool).is_none());
}

#[tokio::test(start_paused = true)]
async fn nip66_reconsiders_future_reports_and_announcements_when_prior_observations_expire() {
  let store = EventStore::new();
  let tracker = create(&store, options(vec![monitor(7), monitor(8)]));
  store.add(report(7, RELAY, GOOD, 61).await).unwrap();
  store.add(announce(7, 2, 61).await).unwrap();
  store.add(report(8, OTHER, GOOD, -58).await).unwrap();
  flush().await;
  assert_eq!(tracker.online(), [OTHER]);
  let mut updates = rx::latest(tracker.state(RELAY));
  assert_eq!(updates.next().await.unwrap().state, Unknown);
  let current = timeout(Duration::from_secs(3), updates.next())
    .await
    .unwrap()
    .unwrap();
  assert_eq!(current.state, Online);
  assert_eq!(current.observations[0].expires_at, NOW + 67_000);
  assert_eq!(tracker.online(), [RELAY]);
}

#[tokio::test(start_paused = true)]
async fn nip66_retry_backoff_is_capped_and_destroy_cancels_pending_retries() {
  let tracker = create(&EventStore::new(), options(vec![monitor(7)]));
  let attempts = Arc::new(AtomicUsize::new(0));
  let counter = attempts.clone();
  let messages = rx::try_cold(move || {
    counter.fetch_add(1, Ordering::Relaxed);
    futures_util::stream::iter([Err::<Event, _>("transport error")])
  });
  let worker = tokio::spawn(
    tracker
      .tracker
      .clone()
      .follow(signer(7).public_key(), messages),
  );
  tracker.subscriptions.lock().as_mut().unwrap().pools.insert(
    0,
    MonitorConnection {
      _workers: vec![AbortOnDropHandle::new(worker)],
      ..Default::default()
    },
  );
  flush().await;
  for (i, delay) in [5, 10, 20, 40, 60, 60].into_iter().enumerate() {
    sleep(Duration::from_secs(delay - 1)).await;
    assert_eq!(attempts.load(Ordering::Relaxed), i + 1);
    sleep(Duration::from_secs(1)).await;
    assert_eq!(attempts.load(Ordering::Relaxed), i + 2);
  }
  tracker.destroy();
  sleep(Duration::from_secs(120)).await;
  assert_eq!(attempts.load(Ordering::Relaxed), 7);
}

#[tokio::test(start_paused = true)]
async fn nip66_subscriptions_replay_before_returning_and_complete_once_on_destroy() {
  let store = EventStore::new();
  let tracker = create(&store, options(vec![monitor(7)]));
  let seen = Arc::new(Mutex::new(Vec::new()));
  let completed = Arc::new(AtomicUsize::new(0));
  let collect = seen.clone();
  let done = completed.clone();
  let _sub = tracker.state(RELAY).subscribe_with_callback(
    move |value| collect.lock().push(value.state),
    move |_| {
      done.fetch_add(1, Ordering::Relaxed);
    },
  );
  assert_eq!(*seen.lock(), [Unknown]);
  store.add(report(7, RELAY, GOOD, 0).await).unwrap();
  flush().await;
  assert_eq!(*seen.lock(), [Unknown, Online]);
  let lists = Arc::new(Mutex::new(Vec::new()));
  let update = lists.clone();
  let _online = tracker
    .online_observable()
    .subscribe_with_callback(move |urls| update.lock().push(urls), drop);
  assert_eq!(*lists.lock(), [vec![RELAY.to_owned()]]);
  tracker.destroy();
  tracker.destroy();
  assert_eq!(completed.load(Ordering::Relaxed), 1);
  assert!(rx::latest(tracker.state(RELAY)).next().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn nip66_decoder_can_reenter_after_a_monitor_recovers_without_reinstating_the_old_error() {
  let store = EventStore::new();
  let reference = Arc::new(Mutex::new(std::sync::Weak::<Tracker>::new()));
  let owner = reference.clone();
  let source = Nip66Monitor {
    interpret_report: Some(Arc::new(move |report, _| {
      let tracker = owner.lock().upgrade().unwrap();
      tracker.set_error(&report.event.pubkey, None);
      Ok(Offline)
    })),
    ..monitor(7)
  };
  let tracker = create(&store, options(vec![source, explicit(8)]));
  *reference.lock() = Arc::downgrade(&tracker.tracker);
  store.add(announce(7, 0, 0).await).unwrap();
  store.add(report(7, RELAY, BAD, 0).await).unwrap();
  store.add(report(8, RELAY, &[], 0).await).unwrap();
  flush().await;
  tracker
    .tracker
    .set_error(&signer(7).public_key(), Some("recovered".to_owned()));
  let current = tracker.get_state(RELAY);
  assert_eq!(current.state, Unknown);
  assert_eq!(current.observations.len(), 2);
  assert!(
    current
      .observations
      .iter()
      .any(|o| o.state == Offline && o.expires_at == NOW + 60_000)
  );
  assert!(current.observations.iter().any(|o| o.state == Unknown));
  assert!(
    rx::first_value_from(tracker.errors_observable())
      .await
      .unwrap()
      .is_empty()
  );
}
