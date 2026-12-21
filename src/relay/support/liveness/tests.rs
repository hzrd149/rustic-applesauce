use super::*;
use crate::relay::RelayIdentity;
use serde_json::json;
use tokio::time::advance;

const A: &str = "wss://a.example/";
const B: &str = "wss://b.example/";
const ALIAS: &str = "WSS://A.example:443";

fn tracker() -> RelayLiveness {
  RelayLiveness::new(LivenessOptions {
    backoff_base_delay: 1000,
    backoff_max_delay: 60_000,
    ..Default::default()
  })
  .unwrap()
}

async fn step(ms: u64) {
  advance(Duration::from_millis(ms)).await;
}

#[test]
fn rejects_unsafe_timers_and_handles_malformed_hints() {
  assert!(
    RelayLiveness::new(LivenessOptions {
      max_failures_before_dead: 0,
      ..Default::default()
    })
    .is_err()
  );
  assert!(
    RelayLiveness::new(LivenessOptions {
      backoff_base_delay: i32::MAX as u64 + 1,
      ..Default::default()
    })
    .is_err()
  );
  let tracker = RelayLiveness::default();
  assert!(format!("{tracker:?}").contains("RelayLiveness"));
  tracker.revive(A);
  assert_eq!(tracker.get_state(A), None);
  let hints = [ALIAS.to_owned(), A.to_owned(), "not a url".to_owned()];
  assert_eq!(PoolLivenessSource::filter(&tracker, &hints), hints);
  tracker.note_seen(B);
  assert_eq!(tracker.get_seen_relays(), [ALIAS, A, "not a url", B]);
  assert!(tracker.seen().contains(B));
  tracker.reset(None);
  assert!(tracker.get_seen_relays().is_empty());
  tracker.record_failure(A);
  assert!(tracker.is_in_backoff(A));
  tracker.reset(Some(ALIAS));
  assert_eq!(tracker.get_backoff_remaining(A), 0);
  tracker.record_failure("wss://A.example:443//events///notes?q=1//2");
  assert_eq!(tracker.unhealthy(), ["wss://a.example/events/notes?q=1//2"]);
}

#[tokio::test(start_paused = true)]
async fn timer_replacement_distinct_updates_and_aliases() {
  let l = tracker();
  let mut updates = l.unhealthy_stream();
  assert!(updates.next().await.unwrap().is_empty());
  l.record_failure(ALIAS);
  assert_eq!(updates.next().await.unwrap(), [A]);
  assert_eq!(
    l.filter(&[A.to_owned(), ALIAS.to_owned(), B.to_owned()]),
    [B]
  );
  l.record_success(B);
  assert!(futures_util::FutureExt::now_or_never(updates.next()).is_none());
  step(500).await;
  l.record_success(A);
  assert!(updates.next().await.unwrap().is_empty());
  step(100).await;
  l.record_failure(A);
  l.record_failure(A);
  assert_eq!(updates.next().await.unwrap(), [A]);
  step(500).await;
  assert_eq!(l.get_backoff_remaining(A), 500);
  assert_eq!(l.get_state(A).unwrap().failure_count, 1);
  assert!(updates.next().await.unwrap().is_empty());
  assert!(!l.is_in_backoff(A));
  assert_eq!(l.offline(), [A]);
  assert_eq!(l.online(), [B]);
  assert_eq!(l.healthy(), [A, B]);
  l.destroy();
  assert!(updates.next().await.is_none());
  l.record_failure(A);
  assert!(l.unhealthy().is_empty());
}

#[tokio::test(start_paused = true)]
async fn cooldown_rearms_when_the_wall_clock_moves_backwards() {
  use futures_util::FutureExt;
  use std::sync::atomic::{AtomicU64, Ordering};
  let base = Arc::new(AtomicU64::new(100_000));
  let epoch = base.clone();
  let start = Instant::now();
  let l = RelayLiveness::with_clock(
    LivenessOptions {
      backoff_base_delay: 1000,
      ..Default::default()
    },
    Arc::new(move || epoch.load(Ordering::Acquire) + start.elapsed().as_millis() as u64),
  )
  .unwrap();
  let mut updates = l.unhealthy_stream();
  l.record_failure(A);
  assert_eq!(updates.next().await.unwrap(), [A]);
  assert!(updates.next().now_or_never().is_none());
  base.fetch_sub(10_000, Ordering::AcqRel);
  step(1_000).await;
  assert!(updates.next().now_or_never().is_none());
  assert!(l.is_in_backoff(A));
  assert_eq!(l.get_backoff_remaining(A), 10_000);
  step(10_000).await;
  assert!(updates.next().await.unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn sustained_failures_need_fresh_independent_connectivity_evidence() {
  let l = RelayLiveness::new(LivenessOptions {
    min_failure_duration: 10_000,
    max_failures_before_dead: 2,
    dead_retry_delay: 5000,
    backoff_base_delay: 1000,
    ..Default::default()
  })
  .unwrap();
  l.record_success(B);
  l.record_failure(A);
  step(1000).await;
  l.record_failure(A);
  assert_eq!(l.get_backoff_remaining(A), 2000);
  step(9000).await;
  l.record_failure(A);
  assert!(l.dead().is_empty());
  step(4000).await;
  l.record_success(B);
  l.record_failure(A);
  assert_eq!(l.dead(), [A]);
  assert_eq!(l.unhealthy(), [A]);
  assert_eq!(l.get_backoff_remaining(A), 5000);
  step(5000).await;
  assert_eq!(l.filter(&[A.to_owned()]), [A]);
  assert!(l.dead().is_empty());
  step(31 * 60_000).await;
  l.record_failure(A);
  assert_eq!(l.get_state(A).unwrap().failure_count, 1);
  for _ in 0..12 {
    step(300_000).await;
    l.record_failure(A);
  }
  assert!(l.dead().is_empty());
}

#[tokio::test(start_paused = true)]
async fn revive_and_observables_follow_real_evidence() {
  let l = RelayLiveness::new(LivenessOptions {
    min_failure_duration: 0,
    max_failures_before_dead: 1,
    backoff_max_delay: 1000,
    ..Default::default()
  })
  .unwrap();
  l.record_success(B);
  l.record_failure(A);
  assert_eq!(rx::latest(l.dead_observable()).next().await.unwrap(), [A]);
  assert_eq!(rx::latest(l.online_observable()).next().await.unwrap(), [B]);
  assert_eq!(
    rx::latest(l.healthy_observable()).next().await.unwrap(),
    [B]
  );
  assert_eq!(
    rx::latest(RelayLivenessSource::unhealthy_observable(&l))
      .next()
      .await
      .unwrap(),
    [A]
  );
  l.revive(A);
  let mut state = rx::latest(l.state(ALIAS));
  assert_eq!(
    state.next().await.unwrap().unwrap().state,
    RelayHealthState::Offline
  );
  assert_eq!(
    rx::latest(l.offline_observable()).next().await.unwrap(),
    [A]
  );
  assert_eq!(l.get_backoff_remaining(A), 1000);
  step(1000).await;
  l.record_failure(A);
  assert_eq!(l.dead(), [A]);
  l.record_success(A);
  assert!(l.unhealthy().is_empty());
  assert_eq!(l.get_state(A).unwrap().failure_count, 0);
}

#[tokio::test(start_paused = true)]
async fn ignores_offline_background_grace_stale_failures_and_policy_errors() {
  let l = tracker();
  l.record_failure(A);
  l.record_success(B);
  l.set_network_available(false);
  step(1000).await;
  l.record_failure(A);
  assert_eq!(l.get_state(A).unwrap().failure_count, 1);
  l.set_network_available(true);
  l.record_failure(A);
  assert_eq!(l.get_state(A).unwrap().failure_count, 0);
  step(15_000).await;
  l.set_network_available(true);
  l.record_failure(A);
  assert_eq!(l.get_state(A).unwrap().failure_count, 1);
  l.set_visible(false);
  step(1000).await;
  l.record_failure(A);
  assert_eq!(l.get_state(A).unwrap().failure_count, 1);
  l.set_visible(true);
  assert_eq!(l.get_state(A).unwrap().last_success_time, 0);
  step(15_000).await;
  l.record_request_failure(A, LivenessFailure::Close { was_clean: true }, None);
  l.record_request_failure(A, LivenessFailure::Other, None);
  assert!(l.unhealthy().is_empty());
  l.record_request_failure(A, LivenessFailure::Close { was_clean: false }, None);
  assert_eq!(l.unhealthy(), [A]);
  l.reset(Some(A));
  l.record_request_failure(A, LivenessFailure::FirstResponseTimeout, None);
  assert_eq!(l.unhealthy(), [A]);
  l.record_success(A);
  let started = l.now_ms();
  step(100).await;
  l.record_success(ALIAS);
  assert_eq!(l.get_state(A).unwrap().last_success_time, started);
  l.record_request_failure(A, LivenessFailure::Connection, Some(started));
  assert!(l.unhealthy().is_empty());
  l.record_request_failure(A, LivenessFailure::Connection, Some(l.now_ms()));
  assert_eq!(l.unhealthy(), [A]);
}

#[derive(Default)]
struct Storage(Mutex<IndexMap<String, Value>>);
#[async_trait]
impl LivenessStorage for Storage {
  async fn get_item(&self, key: &str) -> Result<Option<Value>, String> {
    let value = self.0.lock().get(key).cloned();
    tokio::task::yield_now().await;
    Ok(value)
  }
  async fn set_item(&self, key: &str, value: Value) -> Result<(), String> {
    tokio::task::yield_now().await;
    self.0.lock().insert(key.to_owned(), value);
    Ok(())
  }
}

#[tokio::test(start_paused = true)]
async fn restores_recent_cooldowns_as_offline_without_overwriting_live_evidence() {
  let l = tracker();
  l.load().await;
  l.save().await.unwrap();
  let db = Arc::new(Storage::default());
  let l = RelayLiveness::new(LivenessOptions {
    storage: Some(db.clone()),
    backoff_max_delay: 1000,
    ..Default::default()
  })
  .unwrap();
  assert!(l.storage().is_some());
  l.load().await;
  let now = l.now_ms();
  let state = json!({"state":"dead","failureCount":9,"lastFailureTime":now,"lastSuccessTime":now+1000,"backoffUntil":now+1_000_000});
  {
    let mut records = db.0.lock();
    records.insert(
      "known".into(),
      json!([
        A,
        ALIAS,
        B,
        "invalid",
        "wss://unknown/",
        "wss://invalid/",
        "wss://old/",
        5
      ]),
    );
    records.insert(A.into(), state.clone());
    records.insert(
      ALIAS.into(),
      json!({"state":"online","failureCount":0,"lastFailureTime":0,"lastSuccessTime":0}),
    );
    records.insert(B.into(), state.clone());
    records.insert("wss://invalid/".into(), json!(false));
    records.insert(
      "wss://old/".into(),
      json!({"state":"online","failureCount":5,"lastFailureTime":0,"lastSuccessTime":0}),
    );
  }
  tokio::join!(l.load(), async {
    tokio::task::yield_now().await;
    l.record_success(B);
  });
  assert_eq!(l.get_state(B).unwrap().state, RelayHealthState::Online);
  assert_eq!(l.get_state(A).unwrap().last_success_time, now);
  assert_eq!(l.get_backoff_remaining(A), 1000);
  assert_eq!(l.offline(), [A, "wss://old/"]);
  assert_eq!(l.unhealthy(), [A]);
  step(1000).await;
  assert!(l.unhealthy().is_empty());
  l.save().await.unwrap();
  assert_eq!(db.0.lock()["known"], json!([B, A, "wss://old/"]));
  l.reset(Some(A));
  l.save().await.unwrap();
  assert_eq!(db.0.lock()["known"], json!([B, "wss://old/"]));
  l.reset(None);
  l.save().await.unwrap();
  assert_eq!(db.0.lock()["known"], json!([]));
  l.destroy();
}

#[tokio::test]
async fn pool_attachment_is_lazy_tracks_membership_and_disposes_without_leases() {
  use crate::relay::{PoolConfig, RelayPool, WebSocketRelayFactory};
  use futures_util::FutureExt;
  let l = tracker();
  let (pool, _driver) = RelayPool::new(WebSocketRelayFactory, PoolConfig::default()).unwrap();
  let mut first = l.connect_to_pool(&pool);
  let a = pool.relay(A).unwrap();
  assert!(l.get_seen_relays().is_empty());
  assert!(first.as_mut().now_or_never().is_none());
  assert_eq!(l.get_seen_relays(), [A]);
  assert_eq!(l.connect_to_pool(&pool).now_or_never(), Some(()));
  let _b = pool.relay(B).unwrap();
  assert!(first.as_mut().now_or_never().is_none());
  assert_eq!(l.get_seen_relays(), [A, B]);
  assert!(l.online().is_empty());
  a.as_relay().close();
  assert!(first.as_mut().now_or_never().is_none());
  pool.remove(A).unwrap();
  let _new_a = pool.relay(A).unwrap();
  assert!(first.as_mut().now_or_never().is_none());
  l.disconnect_from_pool(&pool);
  let mut second = l.connect_to_pool(&pool);
  assert!(second.as_mut().now_or_never().is_none());
  assert_eq!(first.now_or_never(), Some(()));
  assert_eq!(l.0.connections.lock().len(), 1);
  drop(second);
  assert!(l.0.connections.lock().is_empty());
  l.disconnect_from_pool(&pool);
  let mut attached = l.connect_to_pool(&pool);
  assert!(attached.as_mut().now_or_never().is_none());
  l.destroy();
  assert_eq!(attached.now_or_never(), Some(()));
}

#[tokio::test]
async fn ending_a_pool_or_a_relay_releases_its_passive_observer() {
  use crate::relay::{
    PoolConfig, RelayPool, WebSocketRelayFactory, support::test_socket::FakeSocket,
  };
  use futures_util::FutureExt;
  let l = tracker();
  let (pool, driver) = RelayPool::new(WebSocketRelayFactory, PoolConfig::default()).unwrap();
  let mut attachment = l.connect_to_pool(&pool);
  assert!(attachment.as_mut().now_or_never().is_none());
  drop((pool, driver));
  assert_eq!(attachment.now_or_never(), Some(()));
  assert!(l.0.connections.lock().is_empty());

  let (socket, relay) = FakeSocket::new();
  let mut watch = l.observe_relay(A, &relay);
  assert!(watch.as_mut().now_or_never().is_none());
  relay.close();
  assert_eq!(watch.now_or_never(), Some(()));
  assert!(l.unhealthy().is_empty());
  assert!(socket.empty());
}

#[tokio::test(start_paused = true)]
async fn storage_failure_preserves_the_known_index_and_destroy_stops_pending_writes() {
  #[derive(Default)]
  struct Denied(Mutex<Vec<String>>);
  #[async_trait]
  impl LivenessStorage for Denied {
    async fn get_item(&self, _: &str) -> Result<Option<Value>, String> {
      Err("no read access".to_owned())
    }

    async fn set_item(&self, key: &str, _: Value) -> Result<(), String> {
      self.0.lock().push(key.to_owned());
      Err("no write access".to_owned())
    }
  }
  let db = Arc::new(Denied::default());
  let l = RelayLiveness::new(LivenessOptions {
    storage: Some(db.clone()),
    ..Default::default()
  })
  .unwrap();
  l.load().await;
  l.record_success(A);
  assert_eq!(l.save().await.unwrap_err(), "no write access");
  assert_eq!(*db.0.lock(), [A]);
  // Hold off the auto-save until the tracker has gone away.
  let blocked = l.0.writes.lock().await;
  tokio::task::yield_now().await;
  l.destroy();
  tokio::task::yield_now().await;
  drop(blocked);
  l.record_success(B);
  assert_eq!(l.online(), [A]);
  assert_eq!(*db.0.lock(), [A]);
}

#[tokio::test]
async fn passive_observation_requires_a_real_reply_after_reopening() {
  use crate::relay::{
    RelayMessage,
    support::test_socket::{FakeSocket, Signal},
  };
  use futures_util::FutureExt;
  let l = tracker();
  let (socket, relay) = FakeSocket::new();
  let mut watch = l.observe_relay(A, &relay);
  assert!(watch.as_mut().now_or_never().is_none());
  socket.signal(Signal::Open);
  assert!(watch.as_mut().now_or_never().is_none());
  assert_eq!(l.online(), [A]);
  socket.signal(Signal::Lost);
  assert!(watch.as_mut().now_or_never().is_none());
  assert_eq!(l.unhealthy(), [A]);
  socket.signal(Signal::Open);
  socket.signal(Signal::Lagged);
  socket.message(RelayMessage::NegErr {
    id: "interaction".into(),
    message: "refused".into(),
  });
  socket.message(RelayMessage::NegMsg {
    id: "interaction".into(),
    message: "reconcile".into(),
  });
  socket.message(RelayMessage::Custom(vec!["CUSTOM".into()]));
  assert!(watch.as_mut().now_or_never().is_none());
  assert_eq!(l.unhealthy(), [A]);
  assert_eq!(l.get_state(A).unwrap().failure_count, 1);
  socket.message(RelayMessage::Notice("connected".into()));
  assert!(watch.as_mut().now_or_never().is_none());
  assert_eq!(l.online(), [A]);
  assert!(socket.empty());
  l.destroy();
  assert_eq!(watch.now_or_never(), Some(()));
}

#[test]
fn nested_failures_are_scoped_to_the_requested_relay() {
  use crate::relay::{
    PooledRelayError, RelayClientError, RelayFailure, RelayGroupError,
    protocol::{RelayConnectionClosedError, RelayConnectionError},
    support::test_socket::Signal,
  };
  use crate::transport::{ConnectionError, ManagedSocketEvent};
  let tracker = tracker();
  type Client = RelayClientError<ManagedSocketEvent>;
  let group = |failure| RelayGroupError::new([(RelayIdentity::try_new(A).unwrap(), failure)]);
  let timeout = || Client::FirstResponseTimeout(Duration::from_secs(3));
  let nested = group(RelayFailure::new(group(RelayFailure::new(timeout()))));
  tracker.record_request_failure(B, &nested, None);
  tracker.record_request_failure("invalid", &nested, None);
  tracker.record_request_failure(
    A,
    &group(RelayFailure::new(std::io::Error::other("policy error"))),
    None,
  );
  tracker.record_request_failure(A, &Client::Timeout(Duration::from_secs(3)), None);
  assert!(tracker.unhealthy().is_empty());
  tracker.record_request_failure(ALIAS, &nested, None);
  assert_eq!(tracker.unhealthy(), [A]);
  let pooled = group(RelayFailure::new(PooledRelayError::Relay(timeout())));
  assert_eq!((&pooled).classify(A), LivenessFailure::FirstResponseTimeout);
  let custom = group(RelayFailure::from(PooledRelayError::Relay(
    RelayClientError::<Signal>::FirstResponseTimeout(Duration::from_secs(3)),
  )));
  assert_eq!((&custom).classify(A), LivenessFailure::FirstResponseTimeout);
  assert_eq!((&custom).classify(B), LivenessFailure::Other);
  let closed = group(RelayFailure::new(RelayConnectionClosedError {
    url: A.into(),
    code: 1000,
    reason: "bye".into(),
    was_clean: true,
  }));
  assert_eq!(
    (&closed).classify(A),
    LivenessFailure::Close { was_clean: true }
  );
  let error = group(RelayFailure::new(RelayConnectionError {
    url: A.into(),
    cause: ConnectionError::ConnectTimeout,
  }));
  assert_eq!((&error).classify(A), LivenessFailure::Connection);
  assert_eq!(
    (&RelayClientError::Transport(Signal::Lost)).classify(B),
    LivenessFailure::Connection
  );
  assert_eq!(
    (&Client::Admission(crate::streams::SendError::NotOpen)).classify(A),
    LivenessFailure::Connection
  );
  assert!(tracker.storage().is_none());
}

#[tokio::test]
async fn pool_sources_adapt_observables_and_relay_observers() {
  use crate::relay::support::test_socket::FakeSocket;
  use futures_util::FutureExt;
  #[derive(Clone)]
  struct Fixed;
  impl RelayLivenessSource for Fixed {
    fn unhealthy_observable(&self) -> Rx<Vec<String>> {
      rx::of(vec![B.to_owned()])
    }
  }
  impl PoolLivenessSource for Fixed {
    fn filter(&self, relays: &[String]) -> Vec<String> {
      relays
        .iter()
        .filter(|url| url.as_str() != B)
        .cloned()
        .collect()
    }
  }
  let (_, relay) = FakeSocket::new();
  let (pool, _driver) =
    RelayPool::new(crate::relay::WebSocketRelayFactory, Default::default()).unwrap();
  assert!(Fixed.attach_pool(&pool).is_none());
  Fixed.note_seen(A);
  assert_eq!(Fixed.filter(&[A.to_owned(), B.to_owned()]), [A]);
  assert_eq!(Fixed.unhealthy_stream().next().await.unwrap(), [B]);
  assert!(Fixed.observe_relay(A, &relay).now_or_never().is_none());
  let tracker = tracker();
  assert!(
    PoolLivenessSource::observe_relay(&tracker, A, &relay)
      .now_or_never()
      .is_none()
  );
  tracker.record_failure(A);
  assert_eq!(
    PoolLivenessSource::unhealthy_stream(&tracker)
      .next()
      .await
      .unwrap(),
    [A]
  );
}

#[test]
fn pool_attachments_disconnect_once_when_the_last_clone_drops_or_the_pool_shuts_down() {
  use std::sync::atomic::{AtomicUsize, Ordering};
  for explicit in [false, true] {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let attachment = PoolLivenessAttachment::new(move || {
      counter.fetch_add(1, Ordering::SeqCst);
    });
    let retained = attachment.clone();
    drop(attachment);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    if explicit {
      retained.disconnect();
      retained.disconnect();
      assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
    drop(retained);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
  }
}

#[test]
fn liveness_views_replay_and_emit_inline_without_a_runtime_and_allow_reentrant_reads() {
  let l = tracker();
  let emissions = Arc::new(Mutex::new(Vec::new()));
  let received = emissions.clone();
  let reader = l.clone();
  let completed = Arc::new(Mutex::new(false));
  let done = completed.clone();
  let _sub = l.unhealthy_observable().subscribe_with_callback(
    move |urls| {
      assert_eq!(reader.unhealthy(), urls);
      received.lock().push(urls);
    },
    move |end| *done.lock() = matches!(end, Termination::Completed),
  );
  assert_eq!(emissions.lock().len(), 1);
  l.record_failure(ALIAS);
  l.record_success(B);
  l.record_success(A);
  assert_eq!(*emissions.lock(), [vec![], vec![A.to_owned()], vec![]]);
  l.destroy();
  assert!(*completed.lock());
}

#[tokio::test(start_paused = true)]
async fn reactive_cooldowns_drive_expiry_and_stop_when_destroyed() {
  let l = tracker();
  let mut updates = rx::latest(l.unhealthy_observable());
  assert_eq!(updates.next().await, Some(vec![]));
  l.record_failure(A);
  assert_eq!(updates.next().await, Some(vec![A.to_owned()]));
  assert_eq!(updates.next().await, Some(vec![]));
  assert_eq!(l.get_state(A).unwrap().backoff_until, None);
  l.destroy();
  assert!(updates.next().await.is_none());
}
