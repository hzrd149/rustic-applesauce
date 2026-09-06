//! Black-box adversarial checks for Phase 04's public pool and group contracts.

use futures_util::{FutureExt, StreamExt, future::BoxFuture};
use rustic_applesauce::relay::{
  DynamicRelayGroup, GroupConfig, GroupOperationError, GroupRelayError, Relay, RelayCapabilities,
  RelayEvent, RelayFactory, RelayGroup, RelayIdentity, RelayMessage, RelayPool, ReqAdmissionError,
  ReqMode, RequestEvent, TypedRelaySocket,
};
use rustic_applesauce::streams::{BoxStream, Driver, OperationSpec, SendError};
use rustic_applesauce::{Event, Filter};
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::broadcast;
use tokio_stream::wrappers::BroadcastStream;

#[derive(Clone, Debug)]
struct Parent;
impl rustic_applesauce::relay::ParentSignal for Parent {}

#[derive(Clone)]
struct TestSocket {
  events: broadcast::Sender<RelayEvent<Parent>>,
  requests: Arc<AtomicUsize>,
  closes: Arc<AtomicUsize>,
  send_eose: bool,
}

impl TypedRelaySocket for TestSocket {
  type ParentEvent = Parent;

  fn relay_events(&self) -> BoxStream<RelayEvent<Self::ParentEvent>> {
    Box::pin(
      BroadcastStream::new(self.events.subscribe()).filter_map(|item| async move { item.ok() }),
    )
  }

  fn send_req(
    &self,
    id: String,
    _: Vec<Filter>,
    _: ReqMode,
  ) -> BoxFuture<'static, Result<(), ReqAdmissionError>> {
    let events = self.events.clone();
    let requests = Arc::clone(&self.requests);
    let send_eose = self.send_eose;
    Box::pin(async move {
      requests.fetch_add(1, Ordering::SeqCst);
      tokio::task::yield_now().await;
      if send_eose {
        let _ = events.send(RelayEvent::Message(RelayMessage::Eose { id }));
      }
      Ok(())
    })
  }

  fn close_req(&self, _: String) -> Result<(), SendError> {
    self.closes.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
  fn send_event(&self, _: Event) -> BoxFuture<'static, Result<(), SendError>> {
    Box::pin(async { Ok(()) })
  }
  fn capabilities(&self) -> RelayCapabilities {
    RelayCapabilities::WIRE
  }
  fn shutdown(&self) {}
}

#[derive(Clone)]
struct TestFactory {
  creates: Arc<AtomicUsize>,
  requests: Arc<AtomicUsize>,
  closes: Arc<AtomicUsize>,
  fail: Option<RelayIdentity>,
  silent: Option<RelayIdentity>,
}

#[derive(Debug)]
struct FactoryError;
impl std::fmt::Display for FactoryError {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    f.write_str("factory rejected relay")
  }
}
impl std::error::Error for FactoryError {}

impl RelayFactory for TestFactory {
  type Socket = TestSocket;
  type Error = FactoryError;

  fn create(
    &self,
    identity: &RelayIdentity,
    _: &rustic_applesauce::relay::PoolConfig,
  ) -> Result<(Relay<TestSocket>, Driver), FactoryError> {
    if self.fail.as_ref() == Some(identity) {
      return Err(FactoryError);
    }
    self.creates.fetch_add(1, Ordering::SeqCst);
    let (events, _) = broadcast::channel(16);
    Ok((
      Relay::new(TestSocket {
        events,
        requests: Arc::clone(&self.requests),
        closes: Arc::clone(&self.closes),
        send_eose: self.silent.as_ref() != Some(identity),
      }),
      Box::pin(async { Ok(()) }),
    ))
  }
}

fn pool(
  fail: Option<RelayIdentity>,
) -> (RelayPool<TestFactory>, Arc<AtomicUsize>, Arc<AtomicUsize>) {
  let creates = Arc::new(AtomicUsize::new(0));
  let requests = Arc::new(AtomicUsize::new(0));
  let closes = Arc::new(AtomicUsize::new(0));
  let (pool, _driver) = RelayPool::new(
    TestFactory {
      creates: Arc::clone(&creates),
      requests: Arc::clone(&requests),
      closes,
      fail,
      silent: None,
    },
    Default::default(),
  )
  .unwrap();
  (pool, creates, requests)
}

#[test]
fn pool_defaults_remain_immutable_across_independent_overrides() {
  let defaults = rustic_applesauce::relay::PoolConfig::default();
  let first = defaults
    .clone()
    .with_retry_attempts(1)
    .with_operation_capacity(7);
  let second = defaults
    .clone()
    .with_retry_attempts(9)
    .with_operation_capacity(11);

  assert_eq!(defaults.retry_attempts(), 0);
  assert_eq!(defaults.operation_capacity(), 256);
  assert_eq!(first.retry_attempts(), 1);
  assert_eq!(first.operation_capacity(), 7);
  assert_eq!(second.retry_attempts(), 9);
  assert_eq!(second.operation_capacity(), 11);
}

#[tokio::test]
async fn group_deduplication_keeps_first_provenance_and_reemits_after_bounded_eviction() {
  use rustic_applesauce::streams::{Capacity, Tagged, dedup_lru_by};

  let values = dedup_lru_by(
    futures_util::stream::iter([
      Tagged {
        key: "first",
        value: Some("event-a"),
      },
      Tagged {
        key: "second",
        value: Some("event-a"),
      },
      Tagged {
        key: "status",
        value: None,
      },
      Tagged {
        key: "third",
        value: Some("event-b"),
      },
      Tagged {
        key: "after-eviction",
        value: Some("event-a"),
      },
    ]),
    Capacity::new(1).unwrap(),
    |item| item.value,
  )
  .collect::<Vec<_>>()
  .await;

  assert_eq!(
    values.iter().map(|item| item.key).collect::<Vec<_>>(),
    vec!["first", "status", "third", "after-eviction"]
  );
}

#[tokio::test]
async fn fixed_group_is_cold_deduplicates_members_and_activations_stay_independent() {
  let relay = RelayIdentity::try_new("wss://relay.example").unwrap();
  let (pool, creates, requests) = pool(None);
  let group = RelayGroup::new(pool, [relay.clone(), relay]).unwrap();
  let spec = group.request(vec![Filter::default()]);
  assert_eq!(
    creates.load(Ordering::SeqCst),
    0,
    "constructing a group must not create a relay"
  );

  let mut first = spec.activate();
  let mut second = spec.activate();
  let (first_eose, second_eose) = tokio::join!(first.next(), second.next());
  assert!(
    matches!(first_eose, Some(Ok(tagged)) if matches!(tagged.outcome, Ok(RequestEvent::Eose)))
  );
  assert!(
    matches!(second_eose, Some(Ok(tagged)) if matches!(tagged.outcome, Ok(RequestEvent::Eose)))
  );
  assert_eq!(
    creates.load(Ordering::SeqCst),
    1,
    "the pool must share one physical relay"
  );
  assert_eq!(
    requests.load(Ordering::SeqCst),
    2,
    "each group activation must own one child operation"
  );
}

#[tokio::test(start_paused = true)]
async fn fixed_request_keeps_partial_failure_provenance_and_finishes_after_grace() {
  let healthy = RelayIdentity::try_new("wss://healthy.example").unwrap();
  let rejected = RelayIdentity::try_new("wss://rejected.example").unwrap();
  let silent = RelayIdentity::try_new("wss://silent.example").unwrap();
  let creates = Arc::new(AtomicUsize::new(0));
  let requests = Arc::new(AtomicUsize::new(0));
  let (pool, _) = RelayPool::new(
    TestFactory {
      creates,
      requests,
      closes: Arc::new(AtomicUsize::new(0)),
      fail: Some(rejected.clone()),
      silent: Some(silent.clone()),
    },
    Default::default(),
  )
  .unwrap();
  let group = RelayGroup::new(pool, [healthy.clone(), rejected.clone(), silent]).unwrap();
  let mut operation = group.request(vec![Filter::default()]).activate();

  let first = operation.next().await.unwrap().unwrap();
  let second = operation.next().await.unwrap().unwrap();
  let tagged = [first, second];
  assert!(
    tagged
      .iter()
      .any(|item| item.relay == healthy && matches!(item.outcome, Ok(RequestEvent::Eose)))
  );
  assert!(
    tagged
      .iter()
      .any(|item| item.relay == rejected && matches!(item.outcome, Err(GroupRelayError::Pool(_))))
  );
  assert!(
    operation.next().now_or_never().is_none(),
    "EOSE must remain observable before the grace deadline"
  );
  tokio::time::advance(Duration::from_secs(5)).await;
  assert!(
    operation.next().await.is_none(),
    "first EOSE must end the group after exactly one grace interval"
  );
}

#[tokio::test]
async fn dynamic_open_empty_membership_waits_then_starts_exactly_one_child() {
  let relay = RelayIdentity::try_new("wss://later.example").unwrap();
  let (pool, creates, requests) = pool(None);
  let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
  let receiver = Arc::new(std::sync::Mutex::new(Some(rx)));
  let membership: OperationSpec<Vec<RelayIdentity>, Infallible, ()> =
    OperationSpec::new(move || {
      let rx = receiver
        .lock()
        .unwrap()
        .take()
        .expect("test membership activates once");
      Ok((
        (),
        Box::pin(tokio_stream::wrappers::UnboundedReceiverStream::new(rx)),
      ))
    });
  let group = DynamicRelayGroup::new(pool, membership, GroupConfig::default());
  let mut operation = group.request(vec![Filter::default()]).activate();

  assert!(
    tokio::time::timeout(Duration::from_millis(10), operation.next())
      .await
      .is_err(),
    "an open empty membership must stay pending"
  );
  assert_eq!(creates.load(Ordering::SeqCst), 0);
  tx.send(Ok(vec![relay.clone(), relay.clone()])).unwrap();
  let value = operation.next().await.unwrap().unwrap();
  assert_eq!(value.relay, relay);
  assert!(matches!(value.outcome, Ok(RequestEvent::Eose)));
  assert_eq!(
    creates.load(Ordering::SeqCst),
    1,
    "duplicate membership identities must create one child"
  );
  assert_eq!(requests.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn dynamic_membership_removal_cancels_only_the_removed_live_child() {
  let relay = RelayIdentity::try_new("wss://removed.example").unwrap();
  let creates = Arc::new(AtomicUsize::new(0));
  let requests = Arc::new(AtomicUsize::new(0));
  let closes = Arc::new(AtomicUsize::new(0));
  let (pool, _) = RelayPool::new(
    TestFactory {
      creates: Arc::clone(&creates),
      requests,
      closes: Arc::clone(&closes),
      fail: None,
      silent: None,
    },
    Default::default(),
  )
  .unwrap();
  let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
  let receiver = Arc::new(std::sync::Mutex::new(Some(rx)));
  let membership: OperationSpec<Vec<RelayIdentity>, Infallible, ()> =
    OperationSpec::new(move || {
      let rx = receiver
        .lock()
        .unwrap()
        .take()
        .expect("test membership activates once");
      Ok((
        (),
        Box::pin(tokio_stream::wrappers::UnboundedReceiverStream::new(rx)),
      ))
    });
  let group = DynamicRelayGroup::new(pool, membership, GroupConfig::default());
  let mut operation = group.subscribe(vec![Filter::default()]).activate();

  tx.send(Ok(vec![relay])).unwrap();
  assert!(
    matches!(operation.next().await, Some(Ok(tagged)) if matches!(tagged.outcome, Ok(rustic_applesauce::relay::SubscriptionEvent::Eose)))
  );
  assert_eq!(creates.load(Ordering::SeqCst), 1);
  tx.send(Ok(vec![])).unwrap();
  assert!(
    tokio::time::timeout(Duration::from_millis(10), operation.next())
      .await
      .is_err()
  );
  assert_eq!(
    closes.load(Ordering::SeqCst),
    1,
    "removing one member must drop its live child once"
  );
}

#[tokio::test(start_paused = true)]
async fn dynamic_request_timeout_is_one_group_terminal_outcome() {
  let (pool, _, _) = pool(None);
  let membership: OperationSpec<Vec<RelayIdentity>, Infallible, ()> =
    OperationSpec::new(|| Ok(((), Box::pin(futures_util::stream::pending()))));
  let config =
    GroupConfig::try_new(64, 4096, Duration::from_secs(5), Duration::from_secs(1)).unwrap();
  let group = DynamicRelayGroup::new(pool, membership, config);
  let mut operation = group.request(vec![Filter::default()]).activate();
  tokio::time::advance(Duration::from_secs(1)).await;
  assert!(matches!(
    operation.next().await,
    Some(Err(GroupOperationError::Timeout { .. }))
  ));
  assert!(
    operation.next().await.is_none(),
    "timeout must fuse the operation tree and emit no synthetic child results"
  );
}
