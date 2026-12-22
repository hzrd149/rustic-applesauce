use super::{PoolConfig, PoolRemoval, PooledRelayError, RelayFactory, RelayPool, RelayPoolError};
use crate::event::{Event, Filter};
use crate::relay::identity::RelayIdentity;
use crate::relay::protocol::{
  ParentSignal, Relay, RelayCapabilities, RelayConfig, RelayEvent, ReqAdmissionError, ReqMode,
  TypedRelaySocket,
};
use crate::streams::{BoxStream, Driver, SendError};
use futures_util::StreamExt;
use futures_util::future::BoxFuture;
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio::sync::{Barrier, Notify};
use tokio::time::{Duration, timeout};

type FakeRoute = fn(&[String], ReqMode) -> BoxStream<RelayEvent<FakeParent>>;

#[derive(Clone, Default)]
struct FakeSocket {
  route: Option<FakeRoute>,
  shutdowns: Arc<AtomicUsize>,
  stopped: Arc<AtomicBool>,
  changed: Arc<Notify>,
}

#[derive(Clone, Debug)]
struct FakeParent;

impl ParentSignal for FakeParent {}

impl TypedRelaySocket for FakeSocket {
  type ParentEvent = FakeParent;

  fn relay_events(&self) -> BoxStream<RelayEvent<Self::ParentEvent>> {
    Box::pin(futures_util::stream::empty())
  }

  fn request_router(&self) -> Option<crate::relay::RequestRouter<'_, FakeParent>> {
    Some(Box::new(self.route?))
  }

  fn send_req(
    &self,
    _id: String,
    _filters: Vec<Filter>,
    _mode: ReqMode,
  ) -> BoxFuture<'static, Result<(), ReqAdmissionError>> {
    Box::pin(async { Ok(()) })
  }

  fn close_req(&self, _id: String) -> Result<(), SendError> {
    Ok(())
  }

  fn send_event(&self, _event: Event) -> BoxFuture<'static, Result<(), SendError>> {
    Box::pin(async { Ok(()) })
  }

  fn capabilities(&self) -> RelayCapabilities {
    RelayCapabilities::WIRE
  }

  fn shutdown(&self) {
    if !self.stopped.swap(true, Ordering::AcqRel) {
      self.shutdowns.fetch_add(1, Ordering::SeqCst);
      self.changed.notify_one();
    }
  }
}

#[derive(Clone, Default)]
struct FakeFactory {
  calls: Arc<AtomicUsize>,
  drivers: Arc<AtomicUsize>,
  shutdowns: Arc<AtomicUsize>,
  cleanups: Arc<AtomicUsize>,
}

impl RelayFactory for FakeFactory {
  type Socket = FakeSocket;
  type Error = Infallible;

  fn create(
    &self,
    _identity: &RelayIdentity,
    _config: &PoolConfig,
  ) -> Result<(Relay<Self::Socket>, Driver), Self::Error> {
    self.calls.fetch_add(1, Ordering::SeqCst);
    self.drivers.fetch_add(1, Ordering::SeqCst);
    let stopped = Arc::new(AtomicBool::new(false));
    let changed = Arc::new(Notify::new());
    let socket = FakeSocket {
      route: None,
      shutdowns: Arc::clone(&self.shutdowns),
      stopped,
      changed: Arc::clone(&changed),
    };
    let cleanups = Arc::clone(&self.cleanups);
    let driver: Driver = Box::pin(async move {
      changed.notified().await;
      cleanups.fetch_add(1, Ordering::SeqCst);
      Ok(())
    });
    Ok((Relay::new(socket), driver))
  }
}

#[tokio::test]
async fn concurrent_equivalent_lookups_share_one_pair() {
  let calls = Arc::new(AtomicUsize::new(0));
  let drivers = Arc::new(AtomicUsize::new(0));
  let factory = FakeFactory {
    calls: Arc::clone(&calls),
    drivers: Arc::clone(&drivers),
    shutdowns: Arc::new(AtomicUsize::new(0)),
    cleanups: Arc::new(AtomicUsize::new(0)),
  };
  let (pool, _driver) = RelayPool::new(factory, PoolConfig::default()).unwrap();
  let barrier = Arc::new(Barrier::new(2));
  let first_pool = pool.clone();
  let first_barrier = Arc::clone(&barrier);
  let first = tokio::spawn(async move {
    first_barrier.wait().await;
    first_pool.relay("WSS://RELAY.EXAMPLE:443/").unwrap()
  });
  let second_pool = pool.clone();
  let second_barrier = Arc::clone(&barrier);
  let second = tokio::spawn(async move {
    second_barrier.wait().await;
    second_pool.relay("wss://relay.example").unwrap()
  });
  let first = first.await.unwrap();
  let second = second.await.unwrap();
  assert_eq!(first.identity(), second.identity());
  assert_eq!(first.generation(), second.generation());
  assert_eq!(calls.load(Ordering::SeqCst), 1);
  assert_eq!(drivers.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn custom_sockets_can_select_routed_or_legacy_delivery_per_instance() {
  use crate::relay::{RelayMessage, RelayOperationError, RequestEvent, support::test_socket::item};

  fn replies(ids: &[String], mode: ReqMode) -> BoxStream<RelayEvent<FakeParent>> {
    assert_eq!(mode, ReqMode::Request);
    let id = ids[0].clone();
    Box::pin(futures_util::stream::iter([
      RelayEvent::Message(RelayMessage::Event {
        id: id.clone(),
        event: item(1),
      }),
      RelayEvent::Message(RelayMessage::Eose { id }),
    ]))
  }

  let request = |route| {
    let socket = FakeSocket {
      route,
      ..Default::default()
    };
    let multiplex = crate::streams::Multiplex::new(socket.clone());
    assert_eq!(multiplex.request_router().is_some(), route.is_some());
    let relay = Relay::new(socket);
    super::PooledRelay::new_entry(
      RelayIdentity::try_new("wss://relay.example").unwrap(),
      relay,
      PoolConfig::default().with_operation_capacity(1),
      1,
    )
    .request(vec![Filter::default()])
    .activate()
  };
  let mut routed = request(Some(replies));
  assert_eq!(
    routed.next().await.unwrap().unwrap(),
    RequestEvent::Event(item(1))
  );
  assert_eq!(routed.next().await.unwrap().unwrap(), RequestEvent::Eose);
  assert!(routed.next().await.is_none());
  assert!(matches!(
    request(None).next().await,
    Some(Err(PooledRelayError::Relay(
      RelayOperationError::ReplyViewExhausted
    )))
  ));
}

#[tokio::test]
async fn operation_capacity_bounds_delivery_and_reports_lag() {
  use crate::streams::{CapacityError, OperationSpec};
  let (pool, _driver) = RelayPool::new(
    FakeFactory::default(),
    PoolConfig::default().with_operation_capacity(1),
  )
  .unwrap();
  let pooled = pool.relay("wss://relay.example").unwrap();
  assert_eq!(pooled.operation_capacity(), 1);
  assert_eq!(
    pooled.clone().with_operation_capacity(0).err(),
    Some(CapacityError::Zero)
  );
  assert_eq!(
    pooled.clone().with_operation_capacity(usize::MAX).err(),
    Some(CapacityError::TooLarge)
  );
  let source: OperationSpec<u8, &'static str, ()> =
    OperationSpec::new(|| Ok(((), Box::pin(futures_util::stream::iter((0_u8..4).map(Ok))))));
  let mut operation = pooled.guard(source).activate();
  assert_eq!(
    operation.next().await.unwrap().unwrap_err().to_string(),
    "pooled operation lagged and missed 3 values"
  );

  let derived = pooled.clone().with_operation_capacity(8).unwrap();
  assert_eq!(derived.operation_capacity(), 8);
  assert_eq!(pooled.operation_capacity(), 1);
  let updates: OperationSpec<u8, &'static str, ()> = OperationSpec::new(|| {
    Ok((
      (),
      Box::pin(futures_util::stream::iter([Ok(3), Err("denied")])),
    ))
  });
  let mut operation = derived.guard(updates).activate();
  assert_eq!(operation.next().await.unwrap().unwrap(), 3);
  assert_eq!(
    operation.next().await.unwrap().unwrap_err().to_string(),
    "relay operation failed: denied"
  );
  assert!(operation.next().await.is_none());
}

#[test]
fn defaults_are_immutable_and_overridable() {
  let defaults = PoolConfig::default();
  let derived = defaults.clone().with_retry_attempts(2);
  assert_eq!(defaults.retry_attempts(), 0);
  assert_eq!(derived.retry_attempts(), 2);
  assert_eq!(defaults.operation_capacity(), 256);

  let calls = Arc::new(AtomicUsize::new(0));
  let factory = FakeFactory {
    calls: Arc::clone(&calls),
    drivers: Arc::new(AtomicUsize::new(0)),
    shutdowns: Arc::new(AtomicUsize::new(0)),
    cleanups: Arc::new(AtomicUsize::new(0)),
  };
  let (pool, _driver) = RelayPool::new(factory, defaults).unwrap();
  let pooled = pool.relay("wss://relay.example").unwrap();
  assert_eq!(pooled.retry_attempts(), 0);
  assert_eq!(pooled.with_retry_attempts(3).retry_attempts(), 3);
  assert_eq!(calls.load(Ordering::SeqCst), 1);

  let incompatible = PoolConfig::default()
    .with_relay_config(RelayConfig::default().with_request_timeout(Duration::from_secs(1)));
  assert_eq!(
    pool
      .relay_with_config("wss://relay.example", incompatible)
      .err()
      .unwrap()
      .to_string(),
    "relay wss://relay.example/ already has incompatible physical settings"
  );
}

#[tokio::test]
async fn removal_stales_handles_and_recreation_gets_a_fresh_generation() {
  let factory = FakeFactory {
    calls: Arc::new(AtomicUsize::new(0)),
    drivers: Arc::new(AtomicUsize::new(0)),
    shutdowns: Arc::new(AtomicUsize::new(0)),
    cleanups: Arc::new(AtomicUsize::new(0)),
  };
  let shutdowns = Arc::clone(&factory.shutdowns);
  let (pool, _driver) = RelayPool::new(factory, PoolConfig::default()).unwrap();
  let first = pool.relay("wss://relay.example").unwrap();

  assert_eq!(
    pool.remove("wss://relay.example").unwrap(),
    PoolRemoval::Removed
  );
  assert_eq!(
    pool.remove("wss://relay.example").unwrap(),
    PoolRemoval::NotPresent
  );
  assert_eq!(shutdowns.load(Ordering::SeqCst), 1);

  let mut operation = first.subscribe(vec![]).activate();
  assert_eq!(
    operation.next().await.unwrap().unwrap_err().to_string(),
    "pooled relay was removed"
  );
  first.as_relay().socket().shutdown();
  assert_eq!(shutdowns.load(Ordering::SeqCst), 1);

  let recreated = pool.relay("wss://relay.example").unwrap();
  assert_ne!(first.generation(), recreated.generation());
}

#[tokio::test]
async fn shutdown_waits_for_all_child_drivers() {
  let factory = FakeFactory {
    calls: Arc::new(AtomicUsize::new(0)),
    drivers: Arc::new(AtomicUsize::new(0)),
    shutdowns: Arc::new(AtomicUsize::new(0)),
    cleanups: Arc::new(AtomicUsize::new(0)),
  };
  let shutdowns = Arc::clone(&factory.shutdowns);
  let cleanups = Arc::clone(&factory.cleanups);
  let (pool, driver) = RelayPool::new(factory, PoolConfig::default()).unwrap();
  pool.relay("wss://one.example").unwrap();
  pool.relay("wss://two.example").unwrap();
  let driver = tokio::spawn(driver);
  tokio::task::yield_now().await;

  assert!(pool.shutdown());
  assert!(!pool.shutdown());
  assert_eq!(
    pool.relay("wss://three.example").err().unwrap().to_string(),
    "relay pool has been shut down"
  );
  timeout(Duration::from_secs(1), driver)
    .await
    .expect("aggregate driver should finish after child shutdown")
    .unwrap()
    .unwrap();
  assert_eq!(shutdowns.load(Ordering::SeqCst), 2);
  assert_eq!(cleanups.load(Ordering::SeqCst), 2);
}

fn event() -> Event {
  Event {
    id: "hello".into(),
    pubkey: "alice".into(),
    created_at: 5,
    kind: 1,
    tags: vec![],
    content: "hello".into(),
    sig: "test".into(),
  }
}

#[tokio::test]
async fn pool_changes_are_passive_bounded_and_generation_specific() {
  use crate::rx::{self, DeliveryError};
  use crate::streams::Capacity;
  use futures_util::FutureExt;
  let (pool, driver) = RelayPool::new(FakeFactory::default(), PoolConfig::default()).unwrap();
  assert_eq!(pool.pool_id(), pool.clone().pool_id());
  let mut snapshots = rx::latest(pool.relays_observable());
  assert!(snapshots.next().await.unwrap().is_empty());
  let mut added = rx::try_bounded(pool.added(), Capacity::new(4).unwrap());
  let mut removed = rx::try_bounded(pool.removed(), Capacity::new(4).unwrap());
  assert!(added.next().now_or_never().is_none());
  assert!(removed.next().now_or_never().is_none());
  let relay = pool.relay("wss://A.test").unwrap();
  let same = pool.relay("wss://a.test:443/").unwrap();
  assert_eq!(
    added.next().await.unwrap().unwrap().generation(),
    same.generation()
  );
  let before = snapshots.next().await.unwrap();
  assert_eq!(before.len(), 1);
  assert_eq!(before["wss://a.test/"].generation(), relay.generation());
  assert_eq!(relay.as_relay().capabilities(), RelayCapabilities::WIRE);
  assert_eq!(pool.remove_relay(&same, false), PoolRemoval::Removed);
  assert!(snapshots.next().await.unwrap().is_empty());
  assert_eq!(
    removed.next().await.unwrap().unwrap().generation(),
    relay.generation()
  );
  assert!(relay.entry.termination.status().is_none());
  let other = pool.relay("wss://a.test").unwrap();
  assert_eq!(pool.remove_relay(&relay, true), PoolRemoval::NotPresent);
  assert_eq!(
    added.next().await.unwrap().unwrap().generation(),
    other.generation()
  );
  assert_eq!(before["wss://a.test/"].generation(), relay.generation());
  pool.close();
  assert_eq!(
    removed.next().await.unwrap().unwrap().generation(),
    other.generation()
  );
  assert!(pool.relays().is_empty());
  let third = pool.relay("wss://a.test").unwrap();
  assert_eq!(
    added.next().await.unwrap().unwrap().generation(),
    third.generation()
  );
  assert!(pool.shutdown());
  assert_eq!(
    removed.next().await.unwrap().unwrap().generation(),
    third.generation()
  );
  assert_eq!(
    relay.entry.termination.status(),
    Some(super::PoolTermination::PoolShutdown)
  );
  driver.await.unwrap();

  let (pool, _driver) = RelayPool::new(
    FakeFactory::default(),
    PoolConfig::default().with_operation_capacity(1),
  )
  .unwrap();
  let mut added = rx::try_bounded(pool.added(), Capacity::new(3).unwrap());
  assert!(added.next().now_or_never().is_none());
  for i in 0..3 {
    pool.relay(format!("wss://a{i}.test")).unwrap();
  }
  let loss = added.next().await.unwrap().err().unwrap();
  assert_eq!(
    loss,
    DeliveryError::Source(crate::StreamError::Lagged { missed: 2 })
  );
}

#[tokio::test]
async fn removal_wakes_pending_operations_and_preserves_first_cause() {
  use crate::streams::OperationSpec;
  use futures_util::FutureExt;
  let (pool, _driver) = RelayPool::new(FakeFactory::default(), PoolConfig::default()).unwrap();
  let relay = pool.relay("wss://a.test").unwrap();
  let stalled: OperationSpec<(), Infallible, ()> =
    OperationSpec::new(|| Ok(((), Box::pin(futures_util::stream::pending()))));
  let mut op = relay.guard(stalled).activate();
  assert!(op.next().now_or_never().is_none());
  tokio::task::yield_now().await;
  assert_eq!(pool.remove_relay(&relay, true), PoolRemoval::Removed);
  assert!(
    !relay
      .entry
      .termination
      .terminate(super::PoolTermination::PoolShutdown)
  );
  assert_eq!(
    op.next().await.unwrap().unwrap_err().to_string(),
    "pooled relay was removed"
  );
  assert!(op.next().await.is_none());
}

#[tokio::test]
async fn pooled_operations_apply_retries_deadlines_and_stop_on_shutdown() {
  use crate::streams::OperationSpec;
  let (pool, _driver) = RelayPool::new(FakeFactory::default(), PoolConfig::default()).unwrap();
  let relay = pool.relay("wss://a.test").unwrap().with_retry_attempts(2);
  let attempts = Arc::new(AtomicUsize::new(0));
  let attempt_count = Arc::clone(&attempts);
  let action: OperationSpec<u8, &'static str, ()> = OperationSpec::new(move || {
    if attempt_count.fetch_add(1, Ordering::SeqCst) < 2 {
      Err("failed")
    } else {
      Ok(((), Box::pin(futures_util::stream::iter([Ok(7)]))))
    }
  });
  let result = relay
    .with_configured_retry(relay.guard(action))
    .activate()
    .next()
    .await
    .unwrap();
  assert_eq!(result.unwrap(), 7);
  assert_eq!(attempts.load(Ordering::SeqCst), 3);
  assert_eq!(
    PooledRelayError::Relay("failed").to_string(),
    "relay operation failed: failed"
  );
  assert!(
    PooledRelayError::<Infallible>::Lagged { missed: 7 }
      .to_string()
      .contains('7')
  );
  let invalid = relay.request_with_timeout(vec![], Duration::from_secs(5));
  assert!(invalid.activate().next().await.unwrap().is_err());
  assert!(
    relay
      .publish(event())
      .activate()
      .next()
      .await
      .unwrap()
      .is_err()
  );
  pool.shutdown();
  let failed = relay
    .publish_with_timeout(event(), Duration::from_secs(5))
    .activate()
    .next()
    .await
    .unwrap();
  assert_eq!(failed.unwrap_err().to_string(), "relay pool was shut down");
}

#[test]
fn pool_configuration_errors_are_rejected_before_driver_admission() {
  use super::{PoolConfigError, WebSocketRelayFactory, WebSocketRelayFactoryError};
  use crate::transport::{ConnectionConfig, ManagedSocketSetupError};
  let defaults =
    PoolConfig::try_new(ConnectionConfig::default(), RelayConfig::default(), 7, 2).unwrap();
  assert_eq!(defaults.relay_config(), RelayConfig::default());
  assert_eq!(
    defaults.connection_config().command_capacity,
    ConnectionConfig::default().command_capacity
  );
  let bad_connection = ConnectionConfig {
    command_capacity: 0,
    ..Default::default()
  };
  let invalid = defaults.clone().with_connection_config(bad_connection);
  for (config, reason) in [
    (invalid.clone(), "invalid pool connection"),
    (
      defaults.clone().with_relay_config(RelayConfig {
        request_timeout: Duration::ZERO,
        ..Default::default()
      }),
      "request timeout",
    ),
    (
      defaults.clone().with_relay_config(RelayConfig {
        publish_timeout: Duration::ZERO,
        ..Default::default()
      }),
      "publish timeout",
    ),
    (
      defaults.clone().with_operation_capacity(0),
      "operation capacity",
    ),
  ] {
    assert!(config.validate().unwrap_err().to_string().contains(reason));
    assert!(RelayPool::new(FakeFactory::default(), config).is_err());
  }
  assert!(PoolConfig::try_new(Default::default(), Default::default(), 0, 1).is_err());
  let (pool, _driver) = RelayPool::new(FakeFactory::default(), defaults).unwrap();
  assert_eq!(pool.config().retry_attempts(), 2);
  let url = "wss://example.test";
  let identity = RelayIdentity::try_new(url).unwrap();
  assert!(
    pool
      .relay_with_config(url, invalid.clone())
      .err()
      .unwrap()
      .to_string()
      .contains("configuration")
  );
  assert!(
    pool
      .relay_identity_with_config(identity.clone(), invalid.clone())
      .is_err()
  );
  assert!(
    pool
      .relay("bad")
      .err()
      .unwrap()
      .to_string()
      .contains("invalid relay identity")
  );
  assert!(pool.remove("bad").is_err());
  let setup = WebSocketRelayFactory
    .create(&identity, &invalid)
    .err()
    .unwrap();
  assert!(setup.to_string().contains("setup failed"));
  let WebSocketRelayFactoryError::Setup(error) = setup;
  assert_eq!(
    error,
    ManagedSocketSetupError::InvalidConfig(
      crate::transport::ConnectionConfigError::ZeroCommandCapacity
    )
  );
  assert!(pool.relays().is_empty());
  pool.relay(url).unwrap();
  let incompatible = PoolConfig::default()
    .with_relay_config(RelayConfig::default().with_publish_timeout(Duration::from_secs(1)));
  assert!(
    pool
      .relay_with_config(url, incompatible)
      .err()
      .unwrap()
      .to_string()
      .contains("incompatible")
  );
  pool.shutdown();
  assert_eq!(
    pool.relay(url).err().unwrap().to_string(),
    "relay pool has been shut down"
  );
  assert!(RelayPoolError::Factory("oops").to_string().contains("oops"));
  assert!(
    RelayPoolError::<Infallible>::Config(PoolConfigError::ZeroOperationCapacity)
      .to_string()
      .contains("operation capacity")
  );
}

#[tokio::test]
async fn early_driver_failure_stales_its_generation_and_surfaces_on_drain() {
  use crate::streams::DriverError;
  use futures_util::FutureExt;
  let (pool, mut driver) = RelayPool::new(FakeFactory::default(), Default::default()).unwrap();
  let relay = pool.relay("wss://failed.test").unwrap();
  pool
    .state
    .lock()
    .unwrap()
    .drivers
    .get_mut(&relay.generation())
    .unwrap()
    .driver = Some(Box::pin(async { Err(DriverError("offline".into())) }));
  assert!((&mut driver).now_or_never().is_none());
  let error = relay
    .request(vec![Filter::default()])
    .activate()
    .next()
    .await
    .unwrap()
    .unwrap_err();
  assert_eq!(error.to_string(), "pooled relay driver stopped");
  pool.shutdown();
  assert_eq!(
    driver.await.unwrap_err().to_string(),
    "pool child driver 1 failed: offline"
  );
}

#[tokio::test]
async fn native_pool_constructs_a_passive_relay_and_drains_without_connecting() {
  let (pool, driver) = RelayPool::new(super::WebSocketRelayFactory, Default::default()).unwrap();
  let relay = pool.relay("wss://inert.invalid").unwrap();
  assert_eq!(relay.as_relay().capabilities(), RelayCapabilities::WIRE);
  pool.shutdown();
  driver.await.unwrap();
}

#[tokio::test]
async fn pool_status_replays_complete_snapshots_and_detaches_old_generations() {
  use crate::rx;
  let (pool, _driver) = RelayPool::new(FakeFactory::default(), PoolConfig::default()).unwrap();
  let status = pool.status();
  let mut snapshots = rx::latest(status.clone());
  assert!(snapshots.next().await.unwrap().is_empty());
  let a = pool.relay("wss://A.test").unwrap();
  let initial = snapshots.next().await.unwrap();
  assert!(initial[a.identity()].ready);
  assert_eq!(initial[a.identity()].url, a.identity().as_str());
  a.as_relay().set_ready(false);
  assert!(!snapshots.next().await.unwrap()[a.identity()].ready);
  let b = pool.relay("wss://b.test").unwrap();
  let latest = snapshots.next().await.unwrap();
  assert_eq!(latest.len(), 2);
  assert!(!latest[a.identity()].ready);
  assert!(latest[b.identity()].ready);
  let mut second = rx::latest(status);
  assert_eq!(second.next().await.unwrap(), latest);
  pool.remove_relay(&a, false);
  assert_eq!(snapshots.next().await.unwrap().len(), 1);
  let replacement = pool.relay("wss://a.test").unwrap();
  assert!(snapshots.next().await.unwrap()[replacement.identity()].ready);
  a.as_relay().set_ready(true);
  a.as_relay().set_ready(false);
  b.as_relay().set_ready(false);
  let snapshot = snapshots.next().await.unwrap();
  assert!(snapshot[replacement.identity()].ready);
  assert!(!snapshot[b.identity()].ready);
  assert!(initial[a.identity()].ready);
  pool.shutdown();
  assert!(snapshots.next().await.unwrap().is_empty());
}

#[test]
fn pooled_terminal_reasons_preserve_typed_sources_and_distinct_messages() {
  use super::PoolTermination;
  use std::{error::Error, io};
  for (reason, message) in [
    (PoolTermination::Removed, "pooled relay was removed"),
    (PoolTermination::PoolShutdown, "relay pool was shut down"),
    (
      PoolTermination::DriverStopped,
      "pooled relay driver stopped",
    ),
  ] {
    let error = PooledRelayError::<io::Error>::from_termination(reason);
    assert_eq!(error.to_string(), message);
    assert!(error.source().is_none());
  }
  let loss = PooledRelayError::<io::Error>::Lagged { missed: 1 };
  assert_eq!(
    loss.to_string(),
    "pooled operation lagged and missed 1 values"
  );
  let inner = PooledRelayError::Relay(io::Error::other("connection lost"));
  assert_eq!(inner.to_string(), "relay operation failed: connection lost");
  assert_eq!(
    inner
      .source()
      .unwrap()
      .downcast_ref::<io::Error>()
      .unwrap()
      .kind(),
    io::ErrorKind::Other
  );
}

#[tokio::test]
async fn detach_by_url_leaves_existing_handles_usable_until_shutdown() {
  use std::error::Error;
  let factory = FakeFactory::default();
  let (pool, driver) = RelayPool::new(factory.clone(), Default::default()).unwrap();
  let handle = pool.relay("wss://example.test/").unwrap();
  assert_eq!(
    pool
      .remove_with_options("WSS://EXAMPLE.TEST", false)
      .unwrap(),
    PoolRemoval::Removed
  );
  assert!(pool.relays().is_empty());
  assert_eq!(factory.shutdowns.load(Ordering::SeqCst), 0);
  let mut subscription = handle.subscribe(vec![Filter::default()]).activate();
  let end = subscription.next().await.unwrap().unwrap_err();
  assert!(end.source().is_some());
  assert!(subscription.next().await.is_none());
  assert_eq!(
    pool.remove_identity(handle.identity()),
    PoolRemoval::NotPresent
  );
  pool.shutdown();
  driver.await.unwrap();
  assert_eq!(factory.shutdowns.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn pool_removal_by_url_and_bulk_close_report_each_retired_generation_once() {
  use crate::rx;
  use crate::streams::Capacity;
  use futures_util::FutureExt;
  let factory = FakeFactory::default();
  let (pool, driver) = RelayPool::new(factory.clone(), PoolConfig::default()).unwrap();
  let mut removed = rx::try_bounded(pool.removed(), Capacity::new(4).unwrap());
  assert!(removed.next().now_or_never().is_none());
  let one = pool.relay("wss://one.local/").unwrap();
  let two = pool.relay("wss://two.local/").unwrap();
  let three = pool.relay("wss://three.local/").unwrap();
  assert_eq!(
    pool.remove("WSS://ONE.LOCAL:443").unwrap(),
    PoolRemoval::Removed
  );
  assert_eq!(
    removed.next().await.unwrap().unwrap().generation(),
    one.generation()
  );
  pool.close();
  assert!(pool.relays().is_empty());
  let mut retired = Vec::new();
  for _ in 0..2 {
    retired.push(removed.next().await.unwrap().unwrap().generation());
  }
  retired.sort();
  assert_eq!(retired, [two.generation(), three.generation()]);
  assert_eq!(factory.shutdowns.load(Ordering::SeqCst), 3);
  assert!(removed.next().now_or_never().is_none());
  assert!(pool.shutdown());
  driver.await.unwrap();
}
