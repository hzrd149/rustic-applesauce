use super::*;
use crate::helpers::{FilterMap, FilterSet, OutboxMap, ProfilePointer};
use crate::relay::pool::{PoolConfig, PoolRemoval};
use crate::relay::protocol::{
  AuthPhaseGate, ClientMessage, Relay, RelayCapabilities, RelayClientError, RelayCountOptions,
  RelayEvent, RelayInformation, RelayInformationCache, RelayMessage, RelayPublishOptions,
  RelayReqMessage, RelayReqOptions, RelayRequestOptions, RelaySubscriptionOptions,
  ReqAdmissionError, ReqMode, RetryPolicy,
};
use crate::relay::support::{RelayLiveness, RelaySyncOptions, SyncDirection, SyncMessage};
use crate::rx::{self, BehaviorSubject, DeliveryError, ObservableExt, Observer, Rx};
use crate::streams::{BoxStream, Driver, SendError};
use futures_util::{FutureExt, TryStreamExt, future::BoxFuture};
use serde_json::json;
use std::collections::BTreeMap;
use std::io;
use tokio::sync::{Mutex, broadcast, mpsc};
use tokio::time::{Instant, advance, timeout};
use tokio_stream::wrappers::BroadcastStream;
use tokio_util::sync::CancellationToken;

const ONE: &str = "wss://one.local/";
const TWO: &str = "wss://two.local/";
const DOWN: &str = "wss://down.local/";
const DENY: &str = "wss://deny.local/";
const AUTH: &str = "wss://auth.local/";
const UNSUPPORTED: &str = "wss://unsupported.local/";
const BROKEN: &str = "wss://broken.local/";
const DELAYED: &str = "wss://delayed.local/";
const WAIT: Duration = Duration::from_secs(3);

type Parent = crate::transport::ManagedSocketEvent;

#[derive(Clone)]
struct MockSocket {
  url: String,
  messages: broadcast::Sender<RelayEvent<Parent>>,
  sent: mpsc::Sender<ClientMessage>,
  outbox: Arc<Mutex<mpsc::Receiver<ClientMessage>>>,
  req_gate: Option<Arc<tokio::sync::Notify>>,
  closed: CancellationToken,
}

impl MockSocket {
  fn reply(&self, message: RelayMessage) {
    self.messages.send(RelayEvent::Message(message)).unwrap();
  }

  fn event(&self, id: &str, value: &str) {
    self.reply(RelayMessage::Event {
      id: id.into(),
      event: sample(value),
    });
  }

  fn eose(&self, id: &str) {
    self.reply(RelayMessage::Eose { id: id.into() });
  }

  fn reject(&self, id: &str) {
    self.reply(RelayMessage::Closed {
      id: id.into(),
      message: "blocked: access denied".into(),
    });
  }

  async fn next(&self) -> ClientMessage {
    timeout(WAIT, self.outbox.lock().await.recv())
      .await
      .unwrap()
      .unwrap()
  }

  fn wire(message: ClientMessage) -> Vec<serde_json::Value> {
    serde_json::from_str(&message.to_json().unwrap()).unwrap()
  }

  async fn frame(&self, kind: &str) -> Vec<serde_json::Value> {
    let frame = Self::wire(self.next().await);
    assert_eq!(frame[0], kind);
    frame
  }

  async fn request(&self) -> (String, Vec<Filter>) {
    let mut frame = self.frame("REQ").await;
    let filters = serde_json::from_value(serde_json::Value::Array(frame.split_off(2))).unwrap();
    (frame[1].as_str().unwrap().into(), filters)
  }

  async fn count(&self) -> String {
    let frame = self.frame("COUNT").await;
    assert_eq!(&frame[2..], &[json!(Filter::default())]);
    frame[1].as_str().unwrap().into()
  }

  async fn neg_open(&self) -> (String, String) {
    let frame = self.frame("NEG-OPEN").await;
    (
      frame[1].as_str().unwrap().into(),
      frame[3].as_str().unwrap().into(),
    )
  }

  async fn close(&self, id: &str) {
    assert_eq!(self.next().await, ClientMessage::Close { id: id.into() });
  }

  async fn quiet(&self) {
    tokio::task::yield_now().await;
    assert!(
      self.outbox.lock().await.is_empty(),
      "unexpected send on {}",
      self.url
    );
  }
}

impl TypedRelaySocket for MockSocket {
  type ParentEvent = Parent;
  fn relay_events(&self) -> BoxStream<RelayEvent<Self::ParentEvent>> {
    Box::pin(BroadcastStream::new(self.messages.subscribe()).map(Result::unwrap))
  }
  fn send_req(
    &self,
    id: String,
    filters: Vec<Filter>,
    _: ReqMode,
  ) -> BoxFuture<'static, Result<(), ReqAdmissionError>> {
    let result = self.try_send_message(ClientMessage::Req { id, filters });
    let gate = self.req_gate.clone();
    Box::pin(async move {
      if let Some(gate) = gate {
        gate.notified().await;
      }
      result.map_err(ReqAdmissionError::Transport)
    })
  }
  fn close_req(&self, id: String) -> Result<(), SendError> {
    self.try_send_message(ClientMessage::Close { id })
  }
  fn send_event(&self, event: Event) -> BoxFuture<'static, Result<(), SendError>> {
    self.send_message(ClientMessage::Event(event))
  }
  fn send_message(&self, message: ClientMessage) -> BoxFuture<'static, Result<(), SendError>> {
    let result = self.try_send_message(message);
    Box::pin(async move { result })
  }
  fn try_send_message(&self, message: ClientMessage) -> Result<(), SendError> {
    if self.url == DOWN {
      return Err(SendError::Stopped);
    }
    if let ClientMessage::Event(event) = &message
      && event.id != "await-verdict"
    {
      let accepted = self.url != DENY && self.url != AUTH;
      self.reply(RelayMessage::Ok {
        event_id: event.id.clone(),
        accepted,
        message: if accepted {
          "saved".into()
        } else if self.url == AUTH {
          "auth-required: sign in".into()
        } else {
          "blocked: denied".into()
        },
      });
    }
    self.sent.try_send(message).unwrap();
    Ok(())
  }
  fn shutdown(&self) {
    self.closed.cancel();
  }
  fn capabilities(&self) -> RelayCapabilities {
    RelayCapabilities::WIRE
  }
}

#[derive(Default)]
struct MockFactory {
  failed_creations: Arc<std::sync::atomic::AtomicUsize>,
}

#[async_trait::async_trait]
impl RelayInformationCache for MockFactory {
  async fn get(&self, key: &str) -> Result<Option<RelayInformation>, String> {
    let nips = if key == UNSUPPORTED {
      vec![1]
    } else {
      vec![1, 77]
    };
    Ok(Some(json!({"supported_nips": nips})))
  }
  async fn set(&self, _: &str, _: &RelayInformation, _: Duration) -> Result<(), String> {
    Err("fixture is read-only".into())
  }
}

impl RelayFactory for MockFactory {
  type Socket = MockSocket;
  type Error = io::Error;
  fn create(
    &self,
    identity: &RelayIdentity,
    _: &PoolConfig,
  ) -> Result<(Relay<MockSocket>, Driver), io::Error> {
    if identity.as_str() == BROKEN {
      self
        .failed_creations
        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
      return Err(io::Error::other("factory unavailable"));
    }
    let (sent, received) = mpsc::channel(128);
    let closed = CancellationToken::new();
    let socket = MockSocket {
      url: identity.to_string(),
      messages: broadcast::channel(128).0,
      sent,
      outbox: Arc::new(Mutex::new(received)),
      req_gate: (identity.as_str() == DELAYED).then(Default::default),
      closed: closed.clone(),
    };
    let relay = Relay::new(socket).with_information_cache(Arc::new(MockFactory::default()));
    Ok((
      relay,
      Box::pin(async move {
        closed.cancelled().await;
        Ok(())
      }),
    ))
  }
}

fn pool() -> RelayPool<MockFactory> {
  RelayPool::new(MockFactory::default(), PoolConfig::default())
    .unwrap()
    .0
}

fn socket(pool: &RelayPool<MockFactory>, url: &str) -> MockSocket {
  pool.relay(url).unwrap().as_relay().socket().clone()
}

pub(super) fn sample(id: &str) -> Event {
  Event {
    id: id.into(),
    pubkey: "alice".into(),
    kind: 1,
    created_at: 7,
    tags: vec![],
    content: id.into(),
    sig: String::new(),
  }
}

type GroupStream<T> = BoxStream<Result<T, DeliveryError<RelayGroupError>>>;
fn observe<T: Send + 'static>(source: Rx<T, RelayGroupError>) -> GroupStream<T> {
  let stream = rx::try_bounded(source, Capacity::new(64).unwrap());
  let mut stream = Box::pin(stream.peekable());
  let _ = stream.as_mut().peek().now_or_never();
  stream
}

async fn value<T>(stream: &mut GroupStream<T>) -> T {
  timeout(WAIT, stream.next())
    .await
    .unwrap()
    .unwrap()
    .unwrap()
}

async fn failed<T: fmt::Debug>(stream: &mut GroupStream<T>) -> RelayGroupError {
  let error = timeout(WAIT, stream.next())
    .await
    .unwrap()
    .unwrap()
    .unwrap_err();
  let error = error.into();
  assert!(stream.next().await.is_none());
  error
}

#[tokio::test(start_paused = true)]
async fn subscription_waits_for_each_relay_and_keeps_early_events() {
  use crate::signers::{NostrPool, SignerError};

  let pool = pool();
  let fast = socket(&pool, ONE);
  let delayed = socket(&pool, DELAYED);
  let urls = [ONE.into(), BROKEN.into(), DELAYED.into(), ONE.into()];
  let filters = [Filter::default()];
  let mut opening = NostrPool::subscribe(&pool, &urls, &filters);
  assert!(opening.as_mut().now_or_never().is_none());
  let (first, _) = fast.request().await;
  let (second, _) = delayed.request().await;
  fast.event(&first, "early");
  fast.eose(&first);
  tokio::task::yield_now().await;
  assert!(opening.as_mut().now_or_never().is_none());
  // The working inbox ends the initial connection deadline. Give a slow
  // sibling time to finish its own connection attempt before publishing.
  advance(pool.config().connection_config().connect_timeout).await;
  assert!(opening.as_mut().now_or_never().is_none());
  delayed.req_gate.as_ref().unwrap().notify_one();
  let mut events = timeout(WAIT, opening).await.unwrap().unwrap();
  assert_eq!(
    timeout(WAIT, events.next()).await.unwrap(),
    Some(Ok(sample("early")))
  );
  delayed.event(&second, "later");
  assert_eq!(
    timeout(WAIT, events.next()).await.unwrap(),
    Some(Ok(sample("later")))
  );
  drop(events);
  fast.close(&first).await;
  delayed.close(&second).await;

  for urls in [vec![], vec![BROKEN.into(), DOWN.into()]] {
    let result = timeout(WAIT, NostrPool::subscribe(&pool, &urls, &filters))
      .await
      .unwrap();
    assert_eq!(result.err(), Some(SignerError::Unavailable));
  }
}

#[tokio::test(start_paused = true)]
async fn subscription_startup_obeys_the_configured_connection_timeout() {
  use crate::signers::{NostrPool, SignerError};
  use crate::transport::ConnectionConfig;

  let connect_timeout = Duration::from_secs(2);
  let config = PoolConfig::default().with_connection_config(ConnectionConfig {
    connect_timeout,
    ..Default::default()
  });
  let (pool, _driver) = RelayPool::new(MockFactory::default(), config).unwrap();
  let start = Instant::now();
  let result = NostrPool::subscribe(&pool, &[DELAYED.into()], &[Filter::default()]).await;
  assert_eq!(result.err(), Some(SignerError::Timeout));
  assert_eq!(start.elapsed(), connect_timeout);

  // A custom socket might never resolve its write, even with a healthy peer.
  let start = Instant::now();
  let urls = [ONE.into(), DELAYED.into()];
  let result = NostrPool::subscribe(&pool, &urls, &[Filter::default()]).await;
  assert_eq!(result.err(), Some(SignerError::Timeout));
  assert_eq!(
    start.elapsed(),
    pool.config().relay_config().request_timeout
  );
}

#[tokio::test(start_paused = true)]
async fn pool_req_shares_open_events_and_errors_without_deduplication() {
  let pool = pool();
  let raw = pool.req([ONE, TWO, DOWN, "WSS://ONE.LOCAL:443"], Filter::default());
  assert!(pool.relays().is_empty());
  let mut left = observe(raw.clone());
  let mut right = observe(raw);
  let a = socket(&pool, ONE);
  let b = socket(&pool, TWO);
  let (a_id, _) = a.request().await;
  let (b_id, _) = b.request().await;
  a.event(&a_id, "shared");
  a.eose(&a_id);
  b.event(&b_id, "shared");
  b.eose(&b_id);
  b.reply(RelayMessage::Closed {
    id: b_id.clone(),
    message: "done".into(),
  });
  for stream in [&mut left, &mut right] {
    let mut opens = BTreeSet::new();
    let mut events = vec![];
    let mut eose = BTreeSet::new();
    let mut failures = vec![];
    let mut closed = vec![];
    for _ in 0..8 {
      let next = value(stream).await;
      let progress = is_group_req_progress(&next);
      match next {
        GroupReqMessage::Message(RelayReqMessage::Open { from, .. }) => {
          assert!(!progress);
          opens.insert(from);
        }
        GroupReqMessage::Message(RelayReqMessage::Event { event, .. }) => {
          assert!(progress);
          events.push(event.id);
        }
        GroupReqMessage::Message(RelayReqMessage::Eose { from, .. }) => {
          assert!(progress);
          eose.insert(from);
        }
        GroupReqMessage::Error { from, error } => {
          assert!(!progress);
          assert!(error.0.is::<PooledRelayError<RelayClientError<Parent>>>());
          failures.push(from.to_string());
        }
        GroupReqMessage::Message(RelayReqMessage::Closed { from, reason, .. }) => {
          assert!(progress);
          closed.push((from, reason));
        }
      }
    }
    assert_eq!(opens, BTreeSet::from([ONE.to_string(), TWO.to_string()]));
    assert_eq!(eose, opens);
    assert_eq!(events, ["shared", "shared"]);
    assert_eq!(failures, [DOWN]);
    assert_eq!(closed, [(TWO.to_string(), "done".to_string())]);
  }
  drop(left);
  a.quiet().await;
  drop(right);
  a.close(&a_id).await;
  b.quiet().await;
}

#[tokio::test(start_paused = true)]
async fn group_refcount_resets_keep_raw_ids_per_relay_and_one_count_id() {
  let pool = pool();
  let a = socket(&pool, ONE);
  let b = socket(&pool, TWO);
  let urls = [ONE, TWO];
  for raw in [
    pool.req(urls, Filter::default()),
    pool.req_with_options(urls, Filter::default(), RelayReqOptions::default()),
  ] {
    let mut ids = Vec::new();
    for _ in 0..2 {
      let stream = observe(raw.clone());
      let left = a.request().await.0;
      let right = b.request().await.0;
      assert_ne!(left, right);
      drop(stream);
      a.close(&left).await;
      b.close(&right).await;
      ids.push((left, right));
    }
    assert_eq!(ids[0], ids[1]);
  }
  for query in [
    pool.subscription(urls, Filter::default()),
    pool.request(urls, Filter::default()),
  ] {
    let mut seen = BTreeSet::new();
    for _ in 0..2 {
      let stream = observe(query.clone());
      let left = a.request().await.0;
      let right = b.request().await.0;
      drop(stream);
      a.close(&left).await;
      b.close(&right).await;
      assert!(seen.insert(left));
      assert!(seen.insert(right));
    }
  }
  let counts = pool.count(urls, Filter::default());
  let mut ids = BTreeSet::new();
  for _ in 0..2 {
    let stream = observe(counts.clone());
    ids.insert(a.count().await);
    ids.insert(b.count().await);
    drop(stream);
  }
  assert_eq!(ids.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn group_raw_options_are_forwarded_to_every_relay() {
  let pool = pool();
  let mut stream = observe(pool.req_with_options(
    [ONE, TWO],
    vec![Filter::default()],
    RelayReqOptions {
      id: Some("shared-id".into()),
      ..Default::default()
    },
  ));
  let a = socket(&pool, ONE);
  let b = socket(&pool, TWO);
  assert_eq!(a.request().await.0, "shared-id");
  assert_eq!(b.request().await.0, "shared-id");
  for _ in 0..2 {
    let message = value(&mut stream).await;
    assert!(!is_group_req_progress(&message));
  }
}

#[tokio::test(start_paused = true)]
async fn group_request_finishes_at_mixed_eose_and_deduplicates_before_delivery() {
  let pool = pool();
  let mut stream = observe(pool.request([ONE, TWO, DOWN], Filter::default()));
  let a = socket(&pool, ONE);
  let b = socket(&pool, TWO);
  let a_id = a.request().await.0;
  let b_id = b.request().await.0;
  a.event(&a_id, "same");
  a.eose(&a_id);
  assert_eq!(value(&mut stream).await, sample("same"));
  b.event(&b_id, "same");
  b.event(&b_id, "second");
  b.eose(&b_id);
  assert_eq!(value(&mut stream).await, sample("second"));
  assert!(stream.next().await.is_none());
  a.close(&a_id).await;
  b.close(&b_id).await;
}

#[tokio::test(start_paused = true)]
async fn all_failed_has_normalized_urls_and_original_errors_after_activity() {
  let pool = pool();
  let mut stream =
    observe(pool.subscription([ONE, DOWN, "WSS://ONE.LOCAL:443"], Filter::default()));
  let a = socket(&pool, ONE);
  let id = a.request().await.0;
  a.eose(&id);
  advance(Duration::from_secs(600)).await;
  a.event(&id, "live");
  assert_eq!(value(&mut stream).await, sample("live"));
  a.reject(&id);
  let error = failed(&mut stream).await;
  assert_eq!(error.to_string(), "All relays failed");
  let outcomes = error.outcomes().unwrap();
  assert_eq!(outcomes.len(), 2);
  let original = outcomes[ONE]
    .0
    .source()
    .unwrap()
    .downcast_ref::<RelayClientError<Parent>>()
    .unwrap();
  assert_eq!(original.reason(), Some("blocked: access denied"));
  assert!(outcomes[DOWN].to_string().contains("relay send failed"));
}

#[tokio::test(start_paused = true)]
async fn empty_requests_complete_and_empty_subscriptions_reactivate_after_membership_changes() {
  let pool = pool();
  let group = LiveRelayGroup::new(pool.clone(), Vec::<String>::new()).unwrap();
  assert!(
    observe(group.request(Filter::default()))
      .next()
      .await
      .is_none()
  );
  let mut stream = observe(group.subscription(Filter::default()));
  assert!(
    timeout(Duration::from_secs(60), stream.next())
      .await
      .is_err()
  );
  assert!(group.add(ONE).unwrap());
  assert!(!group.add("WSS://ONE.LOCAL:443").unwrap());
  assert!(group.has(ONE).unwrap());
  assert_eq!(
    group.relays().unwrap(),
    [RelayIdentity::try_new(ONE).unwrap()]
  );
  let a = socket(&pool, ONE);
  let id = a.request().await.0;
  a.event(&id, "first");
  assert_eq!(value(&mut stream).await, sample("first"));
  assert!(group.remove(ONE).unwrap());
  a.close(&id).await;
  assert!(!group.remove(ONE).unwrap());
  assert!(!group.has(ONE).unwrap());
  assert!(group.add(TWO).unwrap());
  let b = socket(&pool, TWO);
  let second = b.request().await.0;
  b.event(&second, "second");
  assert_eq!(value(&mut stream).await, sample("second"));
}

#[tokio::test(start_paused = true)]
async fn relay_local_projection_is_stable_until_its_own_member_is_replaced() {
  let pool = pool();
  let group = pool.group([ONE]).unwrap();
  let (tx, mut opened) = mpsc::channel(4);
  let input = FilterInput::ByRelay(Arc::new(move |identity| {
    tx.try_send(identity.clone()).unwrap();
    Ok(vec![Filter::default()])
  }));
  let mut stream = observe(group.subscription(input));
  let a = socket(&pool, ONE);
  let b = socket(&pool, TWO);
  let first = a.request().await.0;
  assert_eq!(opened.try_recv().unwrap().as_str(), ONE);
  assert!(group.add(TWO).unwrap());
  let second = b.request().await.0;
  assert_eq!(opened.try_recv().unwrap().as_str(), TWO);
  assert!(group.remove(ONE).unwrap());
  a.close(&first).await;
  assert!(group.add(ONE).unwrap());
  let replaced = a.request().await.0;
  assert_ne!(first, replaced);
  assert_eq!(opened.try_recv().unwrap().as_str(), ONE);
  assert!(opened.is_empty());
  b.event(&second, "unaffected");
  assert_eq!(value(&mut stream).await, sample("unaffected"));
  b.quiet().await;
}

#[tokio::test(start_paused = true)]
async fn relay_local_filter_failures_and_synchronous_setup_errors_are_attributed() {
  let pool = pool();
  let failure = RelayFailure::new(io::Error::other("filter failed"));
  let original = failure.0.clone();
  let input = FilterInput::ByRelay(Arc::new(move |url| {
    if url.as_str() == ONE {
      Err(failure.clone())
    } else {
      Ok(vec![Filter::default()])
    }
  }));
  let mut stream = observe(pool.request([ONE, BROKEN, TWO], input));
  let b = socket(&pool, TWO);
  let (id, filters) = b.request().await;
  assert_eq!(filters, [Filter::default()]);
  b.reject(&id);
  let error = failed(&mut stream).await;
  let outcomes = error.outcomes().unwrap();
  assert_eq!(outcomes.len(), 3);
  assert!(outcomes[TWO].to_string().contains("blocked: access denied"));
  assert!(Arc::ptr_eq(&outcomes[ONE].0, &original));
  assert!(Arc::ptr_eq(&error.errors().next().unwrap().0, &original));
  assert_eq!(
    outcomes[BROKEN].to_string(),
    "relay factory failed: factory unavailable"
  );
}

#[tokio::test(start_paused = true)]
async fn group_request_has_one_auth_suspended_lifetime_across_activity_and_failed_relays() {
  let pool = pool();
  let gate = AuthPhaseGate::new();
  let mut relay = RelaySubscriptionOptions::default();
  relay.auth.gate = Some(gate.clone());
  let mut stream = observe(pool.request_with_options(
    [ONE, TWO, DOWN],
    Filter::default(),
    LiveRequestOptions {
      timeout: Some(Duration::from_millis(50)),
      first_response_timeout: None,
      subscription: GroupSubscriptionOptions {
        relay: Some(relay),
        ..Default::default()
      },
      ..Default::default()
    },
  ));
  let a = socket(&pool, ONE);
  let b = socket(&pool, TWO);
  let id = a.request().await.0;
  let _ = b.request().await;
  advance(Duration::from_millis(20)).await;
  a.event(&id, "event");
  assert_eq!(value(&mut stream).await, sample("event"));
  let left = gate.enter();
  let right = gate.enter();
  advance(Duration::from_millis(100)).await;
  drop(left);
  advance(Duration::from_millis(100)).await;
  assert!(stream.next().now_or_never().is_none());
  drop(right);
  let start = Instant::now();
  assert!(
    matches!(failed(&mut stream).await,RelayGroupError::Timeout(t) if t==Duration::from_millis(50))
  );
  assert_eq!(start.elapsed(), Duration::from_millis(30));
}

#[tokio::test(start_paused = true)]
async fn silent_relays_fail_at_first_response_deadline_even_after_open() {
  let pool = pool();
  let mut stream = observe(pool.request([ONE, TWO], Filter::default()));
  let _ = socket(&pool, ONE).request().await;
  let _ = socket(&pool, TWO).request().await;
  let start = Instant::now();
  let error = RelayGroupError::from(stream.next().await.unwrap().unwrap_err());
  assert!(stream.next().await.is_none());
  let failures = error.outcomes().unwrap();
  assert_eq!(failures.len(), 2);
  assert_eq!(start.elapsed(), Duration::from_secs(10));
  let tracker = RelayLiveness::default();
  tracker.record_request_failure("WSS://ONE.LOCAL:443", &error, None);
  assert_eq!(tracker.get_state(ONE).unwrap().failure_count, 1);
  assert!(tracker.get_state(TWO).is_none());
  for failure in failures.values() {
    assert_eq!(
      failure.liveness(),
      Some(crate::relay::support::LivenessFailure::FirstResponseTimeout)
    );
    assert!(
      matches!(failure.0.downcast_ref::<PooledRelayError<RelayClientError<Parent>>>(),
      Some(PooledRelayError::Relay(RelayClientError::FirstResponseTimeout(t))) if *t==Duration::from_secs(10))
    );
  }
}

#[tokio::test(start_paused = true)]
async fn pool_removal_preserves_its_reason_without_penalizing_relay_health() {
  let pool = pool();
  let mut stream = observe(pool.request([ONE], Filter::default()));
  let _ = socket(&pool, ONE).request().await;
  assert_eq!(pool.remove(ONE).unwrap(), PoolRemoval::Removed);
  let error = failed(&mut stream).await;
  let failure = &error.outcomes().unwrap()[ONE];
  let reason = failure
    .0
    .downcast_ref::<PooledRelayError<RelayClientError<Parent>>>()
    .unwrap();
  assert_eq!(reason.to_string(), "pooled relay was removed");
  assert_eq!(failure.liveness(), None);
  let tracker = RelayLiveness::default();
  tracker.record_request_failure(ONE, &error, None);
  assert!(tracker.get_state(ONE).is_none());
}

#[tokio::test(start_paused = true)]
async fn idle_completion_handles_silent_and_trickling_relays_at_grace_and_cap() {
  let pool = pool();
  let group = pool.group([ONE, TWO]).unwrap();
  let a = socket(&pool, ONE);
  let b = socket(&pool, TWO);
  for (grace, idle, cap, events, stop) in [(100, 20, 2000, 0, 100), (20, 80, 200, 3, 200)] {
    let mut stream = observe(group.request_with_options(
      Filter::default(),
      LiveRequestOptions {
        complete: complete_after_idle(CompleteAfterIdleOptions {
          grace: Duration::from_millis(grace),
          idle: Duration::from_millis(idle),
          cap: Duration::from_millis(cap),
          ..Default::default()
        }),
        ..Default::default()
      },
    ));
    let left = a.request().await.0;
    let right = b.request().await.0;
    let start = Instant::now();
    a.event(&left, "first");
    a.eose(&left);
    assert_eq!(value(&mut stream).await, sample("first"));
    for i in 0..events {
      advance(Duration::from_millis(50)).await;
      let id = i.to_string();
      b.event(&right, &id);
      assert_eq!(value(&mut stream).await, sample(&id));
    }
    assert!(stream.next().await.is_none());
    assert_eq!(start.elapsed(), Duration::from_millis(stop));
    a.close(&left).await;
    b.close(&right).await;
  }
}

#[tokio::test(start_paused = true)]
async fn default_idle_completion_keeps_waiting_for_new_ids_after_the_first_eose() {
  let pool = pool();
  let mut stream = observe(pool.request([ONE, TWO], Filter::default()));
  let a = socket(&pool, ONE);
  let b = socket(&pool, TWO);
  let a_id = a.request().await.0;
  let b_id = b.request().await.0;
  a.eose(&a_id);
  tokio::task::yield_now().await;
  advance(Duration::from_millis(2750)).await;
  b.event(&b_id, "late");
  assert_eq!(value(&mut stream).await, sample("late"));
  advance(Duration::from_millis(1100)).await;
  b.event(&b_id, "later");
  assert_eq!(value(&mut stream).await, sample("later"));
  let start = Instant::now();
  assert!(stream.next().await.is_none());
  assert_eq!(start.elapsed(), Duration::from_millis(1500));
  b.close(&b_id).await;
}

#[tokio::test(start_paused = true)]
async fn custom_group_conditions_forward_events_and_errors_but_never_mask_total_failure() {
  let pool = pool();
  let options = |complete| LiveRequestOptions {
    complete,
    timeout: None,
    ..Default::default()
  };
  let on_error =
    GroupCompletion::custom(|| |message| Ok(matches!(message, GroupReqMessage::Error { .. })));
  let mut failed_relay =
    observe(pool.request_with_options([DOWN], Filter::default(), options(on_error.clone())));
  assert_eq!(failed(&mut failed_relay).await.outcomes().unwrap().len(), 1);
  let mut mixed =
    observe(pool.request_with_options([TWO, ONE], Filter::default(), options(on_error)));
  let b = socket(&pool, TWO);
  let a = socket(&pool, ONE);
  let b_id = b.request().await.0;
  let a_id = a.request().await.0;
  b.reject(&b_id);
  assert!(mixed.next().await.is_none());
  a.close(&a_id).await;
  let mut custom = observe(pool.request_with_options(
    [ONE],
    Filter::default(),
    options(GroupCompletion::custom(|| {
      |message| {
        if matches!(
          message,
          GroupReqMessage::Message(RelayReqMessage::Event { .. })
        ) {
          Err(RelayFailure::new(io::Error::other("condition rejected")))
        } else {
          Ok(false)
        }
      }
    })),
  ));
  let a = socket(&pool, ONE);
  let id = a.request().await.0;
  a.event(&id, "forwarded");
  assert_eq!(value(&mut custom).await, sample("forwarded"));
  assert_eq!(failed(&mut custom).await.to_string(), "condition rejected");
  a.close(&id).await;
  let mut finite = observe(pool.request_with_options(
    [ONE],
    Filter::default(),
    options(GroupCompletion::custom(|| {
      |message| Ok(is_group_req_progress(message))
    })),
  ));
  let id = a.request().await.0;
  a.event(&id, "done");
  assert_eq!(value(&mut finite).await, sample("done"));
  assert!(finite.next().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn group_subscription_defers_signature_verification_to_the_selected_store() {
  use crate::factory::EventTemplate;
  use crate::helpers::{finalize_event, get_event_hash, normalize_to_secret_key};
  let template = EventTemplate {
    kind: 1,
    created_at: 1_700_000_000,
    tags: vec![],
    content: "original".into(),
  };
  let event = finalize_event(template, &normalize_to_secret_key([7; 32]).unwrap())
    .await
    .unwrap();
  let mut changed = event.clone();
  changed.content = "forged".into();
  changed.id = get_event_hash(&changed);
  let pool = pool();
  let a = socket(&pool, ONE);
  let group = pool.group([ONE]).unwrap();
  let mut live = observe(group.subscription(Filter::default()));
  let id = a.request().await.0;
  a.reply(RelayMessage::Event {
    id: id.clone(),
    event: changed.clone(),
  });
  assert_eq!(value(&mut live).await, changed);
  drop(live);
  a.close(&id).await;
  let verified = crate::store::EventStore::new();
  let mut live = observe(group.subscription_with_options(
    Filter::default(),
    GroupSubscriptionOptions::default().with_event_store(verified.clone()),
  ));
  let id = a.request().await.0;
  for candidate in [changed.clone(), event.clone()] {
    a.reply(RelayMessage::Event {
      id: id.clone(),
      event: candidate,
    });
  }
  assert_eq!(value(&mut live).await, event);
  assert!(verified.has_event(&event.id));
  assert!(!verified.has_event(&changed.id));
}

#[tokio::test(start_paused = true)]
async fn group_store_verification_and_duplicate_delivery_are_opt_in() {
  let pool = pool();
  let a = socket(&pool, ONE);
  let verified = crate::store::EventStore::new();
  let mut stream = observe(pool.request_with_options(
    [ONE],
    Filter::default(),
    LiveRequestOptions {
      subscription: GroupSubscriptionOptions {
        event_store: Some(verified.clone()),
        ..Default::default()
      },
      ..Default::default()
    },
  ));
  let id = a.request().await.0;
  a.event(&id, "forged");
  a.eose(&id);
  assert!(stream.next().await.is_none());
  assert!(!verified.has_event("forged"));
  a.close(&id).await;
  let memory = crate::store::EventStore::unverified();
  let mut live = observe(pool.subscription_with_options(
    [ONE],
    Filter::default(),
    GroupSubscriptionOptions {
      deduplicate: false,
      event_store: Some(memory.clone()),
      ..Default::default()
    },
  ));
  let id = a.request().await.0;
  a.event(&id, "twice");
  a.event(&id, "twice");
  assert_eq!(value(&mut live).await, sample("twice"));
  assert_eq!(value(&mut live).await, sample("twice"));
  assert!(memory.has_event("twice"));
  assert_eq!(memory.get_seen_relays("twice"), [ONE]);
}

#[tokio::test(start_paused = true)]
async fn observable_membership_replaces_active_cohort_before_settlement() {
  let pool = pool();
  let mut urls = BehaviorSubject::<Vec<String>>::shared(vec![ONE.to_owned(), DOWN.to_owned()]);
  let group = pool.group_observable(urls.clone().into_cloneable_boxed());
  for error in [
    group.relays().unwrap_err(),
    group.has(ONE).unwrap_err(),
    group.add(TWO).unwrap_err(),
    group.remove(ONE).unwrap_err(),
  ] {
    assert_eq!(error.to_string(), RelayGroupError::Controlled.to_string());
  }
  let mut stream = observe(group.request(Filter::default()));
  let a = socket(&pool, ONE);
  let b = socket(&pool, TWO);
  let a_id = a.request().await.0;
  let _ = urls.on_next(vec![TWO.to_owned(), BROKEN.to_owned()]);
  let b_id = b.request().await.0;
  a.close(&a_id).await;
  b.event(&b_id, "new");
  assert_eq!(value(&mut stream).await, sample("new"));
  b.reject(&b_id);
  let error = failed(&mut stream).await;
  assert_eq!(
    error
      .outcomes()
      .unwrap()
      .keys()
      .map(RelayIdentity::as_str)
      .collect::<Vec<_>>(),
    [TWO, BROKEN]
  );
}

#[tokio::test(start_paused = true)]
async fn count_is_cumulative_shared_replayed_and_isolates_failed_relays() {
  let pool = pool();
  let counts = pool.count([ONE, TWO, DOWN], Filter::default());
  let mut first = observe(counts.clone());
  let a = socket(&pool, ONE);
  let b = socket(&pool, TWO);
  let id = a.count().await;
  assert_eq!(b.count().await, id);
  let offline = value(&mut first).await;
  assert_eq!(offline.len(), 1);
  assert!(offline[DOWN].is_err());
  a.reply(RelayMessage::Count {
    id: id.clone(),
    response: json!({"count":7}),
  });
  let fast = value(&mut first).await;
  assert_eq!(fast.len(), 2);
  assert_eq!(fast[ONE].as_ref().unwrap().count, 7);
  let mut second = observe(counts.clone());
  assert_eq!(value(&mut second).await.len(), 2);
  b.reply(RelayMessage::Count {
    id,
    response: json!({"count":19,"approximate":true}),
  });
  let mut replay = observe(counts);
  for stream in [&mut first, &mut second, &mut replay] {
    let mut snapshot = value(stream).await;
    if snapshot.len() == 2 {
      snapshot = value(stream).await;
    }
    assert_eq!(snapshot.len(), 3);
    assert_eq!(snapshot[TWO].as_ref().unwrap().count, 19);
    assert_eq!(snapshot[TWO].as_ref().unwrap().approximate, Some(true));
    assert!(stream.next().await.is_none());
  }
  a.quiet().await;
  b.quiet().await;
}

#[tokio::test(start_paused = true)]
async fn count_reorders_two_settled_relays_while_the_remaining_count_is_pending() {
  let pool = pool();
  let mut urls =
    BehaviorSubject::<Vec<String>>::shared(vec![ONE.to_owned(), TWO.to_owned(), DENY.to_owned()]);
  let mut counts = observe(pool.count(urls.clone().into_cloneable_boxed(), Filter::default()));
  let a = socket(&pool, ONE);
  let b = socket(&pool, TWO);
  let c = socket(&pool, DENY);
  let id = a.count().await;
  assert_eq!(b.count().await, id);
  assert_eq!(c.count().await, id);
  for (socket, count) in [(&b, 11), (&a, 22)] {
    socket.reply(RelayMessage::Count {
      id: id.clone(),
      response: json!({"count":count}),
    });
    let snapshot = value(&mut counts).await;
    assert_eq!(snapshot[socket.url.as_str()].as_ref().unwrap().count, count);
  }
  let _ = urls.on_next(vec![TWO.to_owned(), ONE.to_owned(), DENY.to_owned()]);
  let reordered = value(&mut counts).await;
  assert_eq!(
    reordered.keys().cloned().collect::<Vec<_>>(),
    identities(&[TWO, ONE])
  );
  c.reply(RelayMessage::Count {
    id,
    response: json!({"count":33}),
  });
  let final_snapshot = value(&mut counts).await;
  assert_eq!(
    final_snapshot.keys().cloned().collect::<Vec<_>>(),
    identities(&[TWO, ONE, DENY])
  );
  assert!(counts.next().await.is_none());
  for socket in [a, b, c] {
    socket.quiet().await;
  }
}

#[tokio::test(start_paused = true)]
async fn count_retracts_settled_outcomes_without_replaying_empty_or_stale_snapshots() {
  let pool = pool();
  let group = pool.group([ONE, TWO]).unwrap();
  let counts = group.count(Filter::default());
  let mut first = observe(counts.clone());
  let a = socket(&pool, ONE);
  let id = a.count().await;
  let _ = socket(&pool, TWO).count().await;
  a.reply(RelayMessage::Count {
    id,
    response: json!({"count":8}),
  });
  assert_eq!(value(&mut first).await.len(), 1);
  assert!(group.remove(ONE).unwrap());
  tokio::task::yield_now().await;
  let mut later = observe(counts.clone());
  assert!(later.next().now_or_never().is_none());
  assert!(group.remove(TWO).unwrap());
  assert!(first.next().await.is_none());
  assert!(later.next().await.is_none());
  assert!(observe(counts).next().await.is_none());
  assert!(
    observe(pool.count(Vec::<String>::new(), Filter::default()))
      .next()
      .await
      .is_none()
  );
}

#[tokio::test(start_paused = true)]
async fn count_preserves_pending_members_after_upstream_completion_and_shares_an_explicit_id() {
  let pool = pool();
  let mut empty = observe(pool.group_observable(rx::empty()).count(Filter::default()));
  assert!(empty.next().await.is_none());
  let group = pool.group_observable(rx::of(vec![ONE.into()]));
  let mut counts = observe(group.count(Filter::default()));
  let a = socket(&pool, ONE);
  let id = a.count().await;
  a.reply(RelayMessage::Count {
    id,
    response: json!({"count":5}),
  });
  assert_eq!(value(&mut counts).await[ONE].as_ref().unwrap().count, 5);
  assert!(counts.next().await.is_none());
  let mut counts = observe(pool.count_with_options(
    [ONE, TWO],
    Filter::default(),
    RelayCountOptions {
      id: Some("batch".into()),
      retries: RetryPolicy::never(),
      timeout: Some(Duration::from_millis(25)),
      ..Default::default()
    },
  ));
  assert_eq!(a.count().await, "batch");
  assert_eq!(socket(&pool, TWO).count().await, "batch");
  assert!(value(&mut counts).await.values().all(Result::is_err));
  assert_eq!(value(&mut counts).await.len(), 2);
  assert!(counts.next().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn group_raw_event_collects_every_positive_ack_and_its_relay() {
  let pool = pool();
  let group = pool.group([ONE, TWO]).unwrap();
  let replies = observe(group.event(sample("event")))
    .try_collect::<Vec<_>>()
    .await
    .unwrap();
  assert_eq!(replies.len(), 2);
  let mut seen = BTreeSet::new();
  for reply in replies {
    assert!(reply.ok);
    assert!(reply.error.is_none());
    assert_eq!(reply.message, "saved");
    assert!(seen.insert(reply.from));
  }
  assert_eq!(seen, identities(&[ONE, TWO]).into_iter().collect());
}

#[tokio::test(start_paused = true)]
async fn raw_and_retrying_publishes_attribute_rejections_and_errors_without_failing_siblings() {
  let pool = pool();
  let raw = pool.event([ONE, DENY, DOWN], sample("event"));
  let left = observe(raw.clone());
  let right = observe(raw);
  for values in [left, right] {
    let replies = values.try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(replies.len(), 3);
    let ok = replies.iter().find(|r| r.from.as_str() == ONE).unwrap();
    assert!(ok.ok);
    assert_eq!(ok.message, "saved");
    let rejected = replies.iter().find(|r| r.from.as_str() == DENY).unwrap();
    assert!(!rejected.ok);
    assert_eq!(rejected.message, "blocked: denied");
    assert!(
      rejected
        .error
        .as_ref()
        .unwrap()
        .0
        .is::<crate::relay::protocol::RelayEventVerdictError>()
    );
    let failed = replies.iter().find(|r| r.from.as_str() == DOWN).unwrap();
    let cause = failed.error.as_ref().unwrap();
    assert!(cause.0.is::<PooledRelayError<RelayClientError<Parent>>>());
    assert_eq!(failed.message, cause.to_string());
  }
  for url in [ONE, DENY] {
    let socket = socket(&pool, url);
    assert!(matches!(socket.next().await,ClientMessage::Event(value) if value==sample("event")));
    socket.quiet().await;
  }
  let published = pool.publish([ONE, BROKEN], sample("retry")).await.unwrap();
  assert_eq!(published.len(), 2);
  assert_eq!(published.iter().filter(|r| r.ok).count(), 1);
  let failed = pool
    .publish_with_options(
      [DOWN],
      sample("disabled"),
      RelayPublishOptions {
        retries: RetryPolicy::never(),
        ..Default::default()
      },
    )
    .await
    .unwrap();
  assert!(!failed[0].ok);
  assert!(
    pool
      .publish(Vec::<String>::new(), sample("empty"))
      .await
      .unwrap()
      .is_empty()
  );
}

#[tokio::test(start_paused = true)]
async fn group_filter_updates_reuse_the_wire_id_and_close_only_when_done() {
  let pool = pool();
  let first = Filter::default();
  let second = Filter {
    kinds: Some(vec![1]),
    ..Default::default()
  };
  let mut filters = BehaviorSubject::<Vec<Filter>>::shared(vec![first.clone()]);
  let mut stream = observe(pool.subscription([ONE], filters.clone().into_cloneable_boxed()));
  let a = socket(&pool, ONE);
  let (id, applied) = a.request().await;
  assert_eq!(applied, std::slice::from_ref(&first));
  let _ = filters.on_next(vec![first.clone()]);
  assert_eq!(a.request().await, (id.clone(), vec![first.clone()]));
  let _ = filters.on_next(vec![second.clone()]);
  let (current, applied) = a.request().await;
  assert_eq!(id, current);
  assert_eq!(applied, [second]);
  a.event(&current, "current");
  assert_eq!(value(&mut stream).await, sample("current"));
  filters.on_termination(rx::Termination::Completed);
  a.close(&current).await;
  assert!(stream.next().now_or_never().is_none());
  drop(stream);

  for input in [rx::empty::<Vec<Filter>>(), rx::of(vec![first])] {
    let mut empty = observe(pool.request([ONE], input));
    assert_eq!(
      RelayGroupError::from(empty.next().await.unwrap().unwrap_err()).to_string(),
      RelayGroupError::Timeout(Duration::from_secs(30)).to_string()
    );
    a.quiet().await;
  }
}

#[tokio::test(start_paused = true)]
async fn pool_subscription_maps_follow_each_relays_filter_and_settle_against_the_current_directory()
{
  let pool = pool();
  let a = socket(&pool, ONE);
  let b = socket(&pool, TWO);
  let first = Filter {
    kinds: Some(vec![1]),
    ..Default::default()
  };
  let second = Filter {
    authors: Some(vec!["alice".to_owned()]),
    ..Default::default()
  };
  let mut map =
    BehaviorSubject::<FilterMap>::shared(FilterMap::from([(ONE.into(), first.clone())]));
  let mut stream = observe(pool.subscription_map(map.clone().into_cloneable_boxed()));
  let (id, filters) = a.request().await;
  assert_eq!(filters, std::slice::from_ref(&first));
  let _ = map.on_next(FilterMap::from([
    (ONE.into(), first),
    (TWO.into(), second.clone()),
  ]));
  let (b_id, filters) = b.request().await;
  assert_eq!(filters, std::slice::from_ref(&second));
  a.quiet().await;
  let _ = map.on_next(FilterMap::from([
    (TWO.into(), second.clone()),
    (BROKEN.into(), second.clone()),
  ]));
  a.close(&id).await;
  b.event(&b_id, "live");
  assert_eq!(value(&mut stream).await, sample("live"));
  b.reject(&b_id);
  let error = failed(&mut stream).await;
  assert_eq!(error.outcomes().unwrap().len(), 2);
  assert!(!error.outcomes().unwrap().contains_key(ONE));

  let outbox = OutboxMap::from([(
    ONE.into(),
    vec![ProfilePointer {
      pubkey: "alice".into(),
      relays: vec![ONE.into()],
    }],
  )]);
  let live_outbox = BehaviorSubject::<OutboxMap>::shared(outbox);
  let mut outbox_stream =
    observe(pool.outbox_subscription(live_outbox.into_cloneable_boxed(), Filter::default()));
  let (id, filters) = a.request().await;
  assert_eq!(filters, [second]);
  a.event(&id, "from-outbox");
  assert_eq!(value(&mut outbox_stream).await, sample("from-outbox"));
}

#[tokio::test(start_paused = true)]
async fn admitted_pool_handles_guard_queries_count_and_sync_even_after_removal() {
  let pool = pool();
  let relay = pool.relay(ONE).unwrap();
  let a = socket(&pool, ONE);
  let filters = vec![Filter::default()];
  let mut request = relay
    .request_with_options(filters.clone(), RelayRequestOptions::default())
    .activate();
  assert!(request.next().now_or_never().is_none());
  let id = a.request().await.0;
  a.event(&id, "fetched");
  a.eose(&id);
  assert_eq!(request.next().await.unwrap().unwrap(), sample("fetched"));
  assert!(request.next().await.is_none());
  a.close(&id).await;
  let mut subscription = relay
    .subscription_with_options(filters.clone(), RelaySubscriptionOptions::default())
    .activate();
  assert!(subscription.next().now_or_never().is_none());
  let id = a.request().await.0;
  a.eose(&id);
  assert_eq!(
    subscription.next().await.unwrap().unwrap(),
    SubscriptionEvent::Eose
  );
  let count = relay.count(filters.clone());
  let timed = relay.count_with_timeout(filters, Duration::from_secs(2));
  let sync = relay.sync(
    Vec::<Event>::new(),
    Filter::default(),
    RelaySyncOptions::default(),
  );
  assert_eq!(pool.remove_relay(&relay, true), PoolRemoval::Removed);
  for error in [
    subscription.next().await.unwrap().unwrap_err().to_string(),
    count
      .activate()
      .next()
      .await
      .unwrap()
      .unwrap_err()
      .to_string(),
    timed
      .activate()
      .next()
      .await
      .unwrap()
      .unwrap_err()
      .to_string(),
    sync
      .activate()
      .next()
      .await
      .unwrap()
      .unwrap_err()
      .to_string(),
  ] {
    assert_eq!(error, "pooled relay was removed");
  }
}

#[test]
fn group_sync_distinguishes_challenge_failures_from_connection_errors() {
  use crate::relay::support::negentropy::NegentropyError;
  let from = RelayIdentity::try_new(ONE).unwrap();
  let response = |cause: RelayClientError<Parent>| GroupSyncMessage::<Parent>::RelayFailed {
    from: from.clone(),
    error: RelayFailure::new(PooledRelayError::Relay(SyncError::Negentropy(
      NegentropyError::Relay(cause),
    ))),
  };
  for cause in [
    RelayClientError::AuthRequired("auth-required: authenticate".into()),
    RelayClientError::AuthTimeout("authentication expired".into()),
    RelayClientError::AuthHandler {
      reason: "auth-required: authenticate".into(),
      cause: "declined".into(),
    },
    RelayClientError::AuthChallengeStale,
    RelayClientError::AuthChallengeTimeout(WAIT),
    RelayClientError::AuthChallengeChanged,
  ] {
    assert!(response(cause).is_auth_failure());
  }
  assert!(!response(RelayClientError::Admission(SendError::Stopped)).is_auth_failure());
}

#[tokio::test(start_paused = true)]
async fn group_sync_reports_unsupported_members_while_a_sibling_publishes_to_an_empty_inventory() {
  let pool = pool();
  let event = sample(&"01".repeat(32));
  let mut stream = observe(pool.sync_with_options(
    [ONE, UNSUPPORTED, AUTH],
    vec![event.clone()],
    Filter::default(),
    RelaySyncOptions {
      direction: SyncDirection::Send,
      auth: crate::relay::protocol::RelayAuthOptions {
        auth_retries: 0,
        ..Default::default()
      },
      ..Default::default()
    },
  ));
  let a = socket(&pool, ONE);
  assert_eq!(
    MockFactory::default()
      .set(UNSUPPORTED, &json!({}), WAIT)
      .await
      .unwrap_err(),
    "fixture is read-only"
  );
  let (id, message) = a.neg_open().await;
  let unsupported = value(&mut stream).await;
  assert!(unsupported.message().is_none());
  assert!(!unsupported.is_auth_failure());
  let (from, error) = unsupported.failure().unwrap();
  assert_eq!(from.as_str(), UNSUPPORTED);
  assert!(error.to_string().contains("NIP-77"));
  let protected = socket(&pool, AUTH);
  let (auth_id, _) = protected.neg_open().await;
  protected.reply(RelayMessage::NegErr {
    id: auth_id,
    message: "auth-required: authenticate".into(),
  });
  let dropped = value(&mut stream).await;
  assert_eq!(dropped.failure().unwrap().0.as_str(), AUTH);
  assert!(dropped.is_auth_failure());
  let mut storage = ::negentropy::NegentropyStorageVector::new();
  storage.seal().unwrap();
  let mut server = ::negentropy::Negentropy::owned(storage, 4096).unwrap();
  let reply = server.reconcile(&hex::decode(message).unwrap()).unwrap();
  a.reply(RelayMessage::NegMsg {
    id,
    message: hex::encode(reply),
  });
  let sent = value(&mut stream).await;
  assert!(sent.failure().is_none());
  assert!(!sent.is_auth_failure());
  assert!(
    matches!(sent.message().unwrap(), SyncMessage::Sent {from, event:sent, response}
    if from == ONE && sent == &event && response.accepted)
  );
  assert!(stream.next().await.is_none());
  assert!(
    observe(pool.sync(Vec::<String>::new(), Vec::<Event>::new(), Filter::default()))
      .next()
      .await
      .is_none()
  );
}

#[tokio::test(start_paused = true)]
async fn sync_removes_pending_children_and_replaces_instances_of_the_same_url() {
  let pool = pool();
  let mut urls = BehaviorSubject::<Vec<String>>::shared(vec![ONE.to_owned()]);
  let group = pool.group_observable(urls.clone().into_cloneable_boxed());
  let mut stream = observe(group.sync(Vec::<Event>::new(), Filter::default()));
  let old = pool.relay(ONE).unwrap();
  let a = old.as_relay().socket();
  let id = a.neg_open().await.0;
  assert_eq!(pool.remove_relay(&old, false), PoolRemoval::Removed);
  let b = socket(&pool, ONE);
  let _ = urls.on_next(vec!["WSS://ONE.LOCAL:443".to_owned()]);
  let replacement = b.neg_open().await.0;
  assert_eq!(a.next().await, ClientMessage::NegClose { id });
  let _ = urls.on_next(vec![]);
  assert!(stream.next().await.is_none());
  assert_eq!(b.next().await, ClientMessage::NegClose { id: replacement });
}

#[tokio::test(start_paused = true)]
async fn group_status_follows_controlled_membership_and_surfaces_input_errors() {
  let pool = pool();
  let mut urls = BehaviorSubject::<Vec<String>>::shared(vec![ONE.to_owned()]);
  let group = pool.group_observable(urls.clone().into_cloneable_boxed());
  let mut stream = observe(group.status());
  assert!(value(&mut stream).await.is_empty());
  assert_eq!(value(&mut stream).await[ONE].url, ONE);
  let _ = urls.on_next(vec![TWO.into(), ONE.into()]);
  assert!(value(&mut stream).await.is_empty());
  assert_eq!(value(&mut stream).await[TWO].url, TWO);
  assert_eq!(value(&mut stream).await.len(), 2);
  let _ = urls.on_next(vec![TWO.into()]);
  assert!(value(&mut stream).await.is_empty());
  assert!(!value(&mut stream).await.contains_key(ONE));
  let _ = urls.on_next(vec![BROKEN.into()]);
  assert_eq!(
    failed(&mut stream).await.to_string(),
    "relay factory failed: factory unavailable"
  );
  let mut missing = observe(pool.group_observable(rx::empty()).status());
  assert!(missing.next().await.is_none());
  let mut invalid = observe(pool.request(["not a url"], Filter::default()));
  let error = failed(&mut invalid).await;
  assert_eq!(
    error.to_string(),
    "invalid relay URL: missing authority separator"
  );
  let mut status = observe(pool.group_observable(rx::of(vec!["bad".into()])).status());
  assert_eq!(failed(&mut status).await.to_string(), error.to_string());
  assert!(error.outcomes().is_none());
}

#[tokio::test(start_paused = true)]
async fn pool_liveness_rejoins_live_subscriptions_while_one_shot_groups_remain_stable() {
  let left = RelayLiveness::default();
  let right = RelayLiveness::default();
  left.record_failure(ONE);
  right.record_failure(TWO);
  let pool = pool().with_liveness([left.clone(), right.clone()]);
  assert!(pool.filter_relays(&[ONE.into(), TWO.into()]).is_empty());
  let stable = pool.group([ONE, TWO]).unwrap();
  assert!(stable.relays().unwrap().is_empty());
  let a = socket(&pool, ONE);
  let b = socket(&pool, TWO);
  let mut live = observe(pool.subscription([ONE, TWO], Filter::default()));
  a.quiet().await;
  b.quiet().await;
  left.record_success(ONE);
  let id = a.request().await.0;
  b.quiet().await;
  assert!(
    observe(stable.request(Filter::default()))
      .next()
      .await
      .is_none()
  );
  a.event(&id, "recovered");
  assert_eq!(value(&mut live).await, sample("recovered"));
  right.record_success(TWO);
  let _ = b.request().await;
  a.quiet().await;
  left.record_failure(ONE);
  a.close(&id).await;
  b.quiet().await;
}

#[tokio::test(start_paused = true)]
async fn monitored_pool_driver_owns_passive_status_taps_and_drains_after_tracker_shutdown() {
  for destroy_first in [true, false] {
    let (pool, driver) = RelayPool::new(MockFactory::default(), PoolConfig::default()).unwrap();
    let tracker = RelayLiveness::default();
    let pool = pool.with_liveness([tracker.clone()]);
    let a = socket(&pool, ONE);
    let task = tokio::spawn(driver);
    a.quiet().await;
    let mut raw = observe(pool.req([ONE], Filter::default()));
    let id = a.request().await.0;
    a.eose(&id);
    let _ = value(&mut raw).await;
    let _ = value(&mut raw).await;
    tokio::task::yield_now().await;
    assert!(tracker.get_state(ONE).is_some());
    if destroy_first {
      tracker.destroy();
      tokio::task::yield_now().await;
    }
    assert!(pool.shutdown());
    timeout(WAIT, task).await.unwrap().unwrap().unwrap();
  }
}

#[test]
fn live_group_rejects_bad_urls_oversized_membership_and_unsafe_channel_limits() {
  let pool = pool();
  let capacity = GroupConfig::default().membership_capacity().get();
  let handles: Vec<_> = (0..=capacity)
    .map(|index| pool.relay(format!("wss://{index}.example.com/")).unwrap())
    .collect();
  let too_many = GroupConfigError::TooManyMembers { capacity }.to_string();
  let error = LiveRelayGroup::from_relays(pool.clone(), handles.clone())
    .err()
    .unwrap();
  assert_eq!(error.to_string(), too_many);
  let clients = handles.iter().map(|h| h.as_relay().client()).collect();
  let error = LiveRelayGroup::from_clients(&pool, clients).err().unwrap();
  assert_eq!(error.to_string(), too_many);
  let config = GroupConfig::try_new(1, 1, WAIT, WAIT).unwrap();
  let full = GroupConfigError::TooManyMembers { capacity: 1 };
  let error = LiveRelayGroup::with_config(pool.clone(), [ONE, TWO], config.clone())
    .err()
    .unwrap();
  assert_eq!(error.to_string(), full.to_string());
  let error = LiveRelayGroup::with_config(pool.clone(), [ONE, "bad"], config.clone())
    .err()
    .unwrap();
  assert_eq!(
    error.to_string(),
    "invalid relay URL: missing authority separator"
  );
  let group = LiveRelayGroup::with_config(pool, [ONE, ONE], config).unwrap();
  assert_eq!(group.add(TWO).unwrap_err().to_string(), full.to_string());
  assert!(group.remove("bad URL").is_err());
  assert!(group.add("bad URL").is_err());
  assert!(group.has("bad URL").is_err());
  let error = PoolConfig::default()
    .with_operation_capacity(usize::MAX)
    .validate()
    .unwrap_err();
  assert_eq!(error.to_string(), CapacityError::TooLarge.to_string());
  let error = GroupConfig::try_new(usize::MAX, 1, WAIT, WAIT).unwrap_err();
  assert_eq!(error.to_string(), CapacityError::TooLarge.to_string());
}

fn identities(urls: &[&str]) -> Vec<RelayIdentity> {
  urls
    .iter()
    .map(|url| RelayIdentity::try_new(url).unwrap())
    .collect()
}

fn members(urls: &[&str]) -> OperationSpec<Vec<RelayIdentity>, &'static str, ()> {
  let membership = identities(urls);
  OperationSpec::new(move || {
    Ok((
      (),
      Box::pin(futures_util::stream::iter([Ok(membership.clone())])),
    ))
  })
}

#[test]
fn legacy_group_limits_reject_zero_and_oversized_inputs_with_typed_causes() {
  let zero = Duration::ZERO;
  for (result, expected) in [
    (
      GroupConfig::try_new(0, 1, WAIT, WAIT),
      GroupConfigError::ZeroMembershipCapacity,
    ),
    (
      GroupConfig::try_new(1, 0, WAIT, WAIT),
      GroupConfigError::ZeroDedupCapacity,
    ),
    (
      GroupConfig::try_new(1, 1, zero, WAIT),
      GroupConfigError::ZeroEoseGrace,
    ),
    (
      GroupConfig::try_new(1, 1, WAIT, zero),
      GroupConfigError::ZeroRequestTimeout,
    ),
  ] {
    let error = result.unwrap_err();
    assert_eq!(error, expected);
    assert!(error.to_string().contains("non-zero"));
  }
  let config = GroupConfig::try_new(1, 2, WAIT, WAIT).unwrap();
  let error = RelayGroup::try_new(pool(), identities(&[ONE, TWO]), config.clone())
    .err()
    .unwrap();
  assert_eq!(error, GroupConfigError::TooManyMembers { capacity: 1 });
  assert!(error.to_string().ends_with("of 1"));
  let options = GroupRequestOptions::from_config(&config);
  assert_eq!(
    options.clone().with_eose_grace(zero).err(),
    Some(GroupConfigError::ZeroEoseGrace)
  );
  assert_eq!(
    options.clone().with_timeout(zero).err(),
    Some(GroupConfigError::ZeroRequestTimeout)
  );
  assert_eq!(
    options.clone().with_dedup_capacity(0).err(),
    Some(GroupConfigError::ZeroDedupCapacity)
  );
  let options = options
    .with_eose_grace(WAIT)
    .unwrap()
    .with_timeout(WAIT)
    .unwrap()
    .with_dedup_capacity(3)
    .unwrap()
    .with_condition(any_condition([
      all_current_relays_settled(),
      complete_after_first_eose(),
    ]));
  assert_eq!(options.dedup_capacity.get(), 3);
  assert!(options.condition.uses_eose_grace());
  let mut active = options.condition.activate(2);
  let [one, two]: [_; 2] = identities(&[ONE, TWO]).try_into().unwrap();
  assert!(!active.observe(&one, &RequestEvent::Event(sample("one"))));
  assert!(!active.observe(
    &one,
    &RequestEvent::Closed {
      message: "end".into()
    }
  ));
  assert!(active.observe(&two, &RequestEvent::Eose));
  let mut any =
    any_condition([all_current_relays_settled(), complete_after_first_eose()]).activate(2);
  assert!(any.observe(&one, &RequestEvent::Eose));
  for (error, hint) in [
    (GroupOperationError::Timeout { duration: WAIT }, "3s"),
    (GroupOperationError::TooManyMembers { capacity: 4 }, "4"),
    (GroupOperationError::Membership("bad input"), "bad input"),
    (GroupOperationError::Lagged { missed: 7 }, "7 values"),
  ] {
    assert!(error.to_string().ends_with(hint));
  }
}

#[tokio::test(start_paused = true)]
async fn legacy_fixed_and_dynamic_publishing_preserve_acknowledgements_and_pool_errors() {
  let pool = pool();
  let urls = [ONE, BROKEN, DOWN];
  let fixed = RelayGroup::new(pool.clone(), identities(&urls)).unwrap();
  let changed = DynamicRelayGroup::new(pool.clone(), members(&urls), GroupConfig::default());
  let fixed = fixed
    .publish(sample("one"))
    .activate()
    .try_collect::<Vec<_>>()
    .await
    .unwrap();
  let changed = changed
    .publish(sample("two"))
    .activate()
    .try_collect::<Vec<_>>()
    .await
    .unwrap();
  for responses in [fixed, changed] {
    assert_eq!(responses.len(), 3);
    let outcomes: BTreeMap<_, _> = responses
      .into_iter()
      .map(|item| (item.relay, item.outcome.clone()))
      .collect();
    assert!(outcomes[ONE].as_ref().unwrap().accepted);
    assert!(
      outcomes[BROKEN]
        .as_ref()
        .unwrap_err()
        .to_string()
        .contains("pooled relay lookup failed")
    );
    assert!(
      outcomes[DOWN]
        .as_ref()
        .unwrap_err()
        .to_string()
        .contains("pooled relay operation failed")
    );
  }
}

#[tokio::test(start_paused = true)]
async fn legacy_subscriptions_keep_per_relay_eose_and_bound_duplicate_history() {
  let pool = pool();
  let a = socket(&pool, ONE);
  let group = RelayGroup::try_new(
    pool,
    identities(&[ONE]),
    GroupConfig::try_new(1, 1, WAIT, WAIT).unwrap(),
  )
  .unwrap();
  assert_eq!(group.config().dedup_capacity().get(), 1);
  let mut live = group.subscribe(vec![Filter::default()]).activate();
  assert!(live.next().now_or_never().is_none());
  let id = a.request().await.0;
  a.event(&id, "first");
  a.event(&id, "first");
  a.event(&id, "second");
  a.event(&id, "first");
  a.eose(&id);
  for expected in ["first", "second", "first"] {
    let item = live.next().await.unwrap().unwrap();
    assert_eq!(item.relay.as_str(), ONE);
    assert!(matches!(item.outcome,Ok(SubscriptionEvent::Event(event)) if event.id==expected));
  }
  assert_eq!(
    live.next().await.unwrap().unwrap().outcome.unwrap(),
    SubscriptionEvent::Eose
  );
  drop(live);
  a.close(&id).await;
}

#[tokio::test(start_paused = true)]
async fn legacy_requests_deduplicate_and_complete_while_a_silent_member_remains() {
  let pool = pool();
  let a = socket(&pool, ONE);
  let b = socket(&pool, TWO);
  let group = RelayGroup::new(pool.clone(), identities(&[ONE, TWO])).unwrap();
  let mut request = group.request(vec![Filter::default()]).activate();
  assert!(request.next().now_or_never().is_none());
  let id = a.request().await.0;
  let _ = b.request().await;
  a.event(&id, "first");
  a.event(&id, "first");
  a.eose(&id);
  assert!(
    matches!(request.next().await.unwrap().unwrap().outcome,Ok(RequestEvent::Event(event)) if event.id=="first")
  );
  assert_eq!(
    request.next().await.unwrap().unwrap().outcome.unwrap(),
    RequestEvent::Eose
  );
  let start = Instant::now();
  assert!(request.next().await.is_none());
  assert_eq!(start.elapsed(), Duration::from_secs(5));
  let pool2 = super::integration::pool();
  let a = socket(&pool2, ONE);
  let dynamic = DynamicRelayGroup::new(pool2, members(&[ONE, TWO]), GroupConfig::default());
  let options = GroupRequestOptions::from_config(&GroupConfig::default()).with_condition(
    GroupRequestCondition::Predicate(Arc::new(|_, event| matches!(event, RequestEvent::Event(_)))),
  );
  let mut request = dynamic
    .request_with_options(vec![Filter::default()], options)
    .activate();
  assert!(request.next().now_or_never().is_none());
  let id = a.request().await.0;
  a.event(&id, "terminal");
  let value = request.next().await.unwrap().unwrap();
  assert!(matches!(value.outcome,Ok(RequestEvent::Event(event)) if event.id=="terminal"));
  assert!(request.next().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn legacy_completion_reports_lag_membership_errors_and_capacity_without_fake_lag() {
  let config = GroupConfig::try_new(1, 1, WAIT, WAIT).unwrap();
  let dynamic = DynamicRelayGroup::new(pool(), members(&[ONE, TWO]), config);
  let mut too_many = dynamic.subscribe(vec![Filter::default()]).activate();
  assert_eq!(
    too_many.next().await.unwrap().unwrap_err(),
    GroupOperationError::TooManyMembers { capacity: 1 }
  );
  let lagged: OperationSpec<(), ShareError<GroupOperationError>, ()> =
    OperationSpec::new(|| Err(ShareError::Lagged { missed: 9 }));
  assert_eq!(
    map_completion_error(lagged).activate().next().await,
    Some(Err(GroupOperationError::Lagged { missed: 9 }))
  );
  let failed: OperationSpec<(), ShareError<GroupOperationError>, ()> = OperationSpec::new(|| {
    Err(ShareError::Source(GroupOperationError::Timeout {
      duration: WAIT,
    }))
  });
  assert_eq!(
    map_completion_error(failed).activate().next().await,
    Some(Err(GroupOperationError::Timeout { duration: WAIT }))
  );

  for failure in [true, false] {
    let source = Shared::new(
      move || {
        Box::pin(futures_util::stream::iter(
          failure.then_some(Err("membership")),
        ))
      },
      ShareConfig::new(4),
    )
    .unwrap();
    let values = Shared::new(
      || Box::pin(futures_util::stream::pending()),
      ShareConfig::new(4),
    )
    .unwrap();
    let mut events = values.events();
    assert!(events.next().now_or_never().is_none());
    tokio::task::yield_now().await;
    let mut completion = dynamic_request_completion::<io::Error, SendError, _>(
      events,
      source,
      complete_after_first_eose(),
      WAIT,
    );
    let next = completion.next().await;
    if failure {
      assert_eq!(
        next,
        Some(Err(ShareError::Source(GroupOperationError::Membership(
          ShareError::Source("membership")
        ))))
      );
    } else {
      assert!(next.is_none());
    }
  }
}

#[tokio::test(start_paused = true)]
async fn pool_status_reports_disconnect_and_readiness_before_membership_removal() {
  let pool = pool();
  let a = socket(&pool, ONE);
  let mut raw = observe(pool.req([ONE], Filter::default()));
  let id = a.request().await.0;
  a.eose(&id);
  let _ = value(&mut raw).await;
  let _ = value(&mut raw).await;
  let mut snapshots = rx::bounded(pool.status(), Capacity::new(8).unwrap());
  let initial = snapshots.next().await.unwrap().unwrap();
  assert!(initial[ONE].ready && initial[ONE].connected);
  assert_eq!(pool.remove(ONE).unwrap(), PoolRemoval::Removed);
  let disconnected = snapshots.next().await.unwrap().unwrap();
  assert!(!disconnected[ONE].connected);
  assert!(disconnected[ONE].ready);
  let stopped = snapshots.next().await.unwrap().unwrap();
  assert!(!stopped[ONE].connected);
  assert!(!stopped[ONE].ready);
  assert!(snapshots.next().await.unwrap().unwrap().is_empty());
  assert!(initial[ONE].connected);
}

#[tokio::test(start_paused = true)]
async fn pool_applies_notice_and_reconnect_options_separately_from_tracking() {
  let options = crate::relay::protocol::RelayOptions {
    keep_alive: Duration::ZERO,
    notice_limit: 2,
    subscription_reconnect: RetryPolicy::immediate(5),
    request_reconnect: RetryPolicy::immediate(2),
    ..Default::default()
  };
  let config = PoolConfig::default().with_relay_options(options.clone());
  assert_eq!(config.connection_config().idle_timeout, Duration::ZERO);
  assert_eq!(config.relay_options(), Some(&options));
  let (pool, _driver) = RelayPool::new(MockFactory::default(), config).unwrap();
  let pool = pool.with_liveness([RelayLiveness::default()]);
  assert_eq!(pool.options(), Some(&options));
  assert_eq!(pool.liveness().len(), 1);
  let relay = pool.relay(ONE).unwrap();
  assert_eq!(relay.as_relay().options().subscription_reconnect.retries, 5);
  assert_eq!(relay.as_relay().options().request_reconnect.retries, 2);
  let a = relay.as_relay().socket();
  let mut raw = observe(pool.req([ONE], Filter::default()));
  let id = a.request().await.0;
  for notice in ["first", "second", "third"] {
    a.reply(RelayMessage::Notice(notice.to_owned()));
  }
  a.eose(&id);
  let _ = value(&mut raw).await;
  let _ = value(&mut raw).await;
  assert_eq!(relay.as_relay().notices(), ["second", "third"]);
}

#[derive(Clone)]
struct CustomLiveness {
  blocked: Arc<std::sync::atomic::AtomicBool>,
  changes: Rx<Vec<String>>,
}
impl crate::relay::support::RelayLivenessSource for CustomLiveness {
  fn unhealthy_observable(&self) -> Rx<Vec<String>> {
    self.changes.clone()
  }
}
impl crate::relay::support::PoolLivenessSource for CustomLiveness {
  fn filter(&self, urls: &[String]) -> Vec<String> {
    let blocked = self.blocked.load(std::sync::atomic::Ordering::SeqCst);
    urls
      .iter()
      .filter(|url| !blocked || url.as_str() != TWO)
      .cloned()
      .collect()
  }
}

#[tokio::test(start_paused = true)]
async fn custom_liveness_filters_observable_lists_and_detaches_without_closing_a_handle() {
  let mut changes = BehaviorSubject::shared(vec![TWO.to_owned()]);
  let blocked = Arc::new(std::sync::atomic::AtomicBool::new(true));
  let tracker = CustomLiveness {
    blocked: blocked.clone(),
    changes: changes.clone().into_cloneable_boxed(),
  };
  let (pool, driver) = RelayPool::new(MockFactory::default(), PoolConfig::default()).unwrap();
  let pool = pool.with_liveness([tracker]);
  let driver = tokio::spawn(driver);
  let urls = rx::of(vec![ONE.to_owned(), TWO.to_owned()]);
  let mut request = observe(pool.request(urls.clone(), Filter::default()));
  let a = socket(&pool, ONE);
  let first = a.request().await.0;
  let mut live = observe(pool.subscription(urls, Filter::default()));
  let current = a.request().await.0;
  assert!(!pool.relays().contains_key(TWO));
  blocked.store(false, std::sync::atomic::Ordering::SeqCst);
  let _ = changes.on_next(Vec::new());
  let second = socket(&pool, TWO);
  let live_id = second.request().await.0;
  second.quiet().await;
  a.eose(&first);
  assert!(request.next().await.is_none());
  second.event(&live_id, "available");
  assert_eq!(value(&mut live).await, sample("available"));
  let old = pool.relay(ONE).unwrap();
  assert_eq!(pool.remove_relay(&old, false), PoolRemoval::Removed);
  a.event(&current, "detached");
  assert_eq!(value(&mut live).await, sample("detached"));
  assert!(!a.closed.is_cancelled());
  assert!(pool.shutdown());
  driver.await.unwrap().unwrap();
  assert!(a.closed.is_cancelled());
}

#[tokio::test(start_paused = true)]
async fn pool_auth_handlers_receive_the_right_wire_request_on_each_operation() {
  use crate::relay::protocol::{AuthRequirement, RelayAuthOptions};
  let pool = pool();
  let (tx, mut rx) = mpsc::channel(16);
  let auth = RelayAuthOptions {
    auth_timeout: Some(Duration::from_secs(2)),
    auth_retries: 2,
    wait_for_auth: AuthRequirement::Pubkeys(vec!["alice".to_owned()]),
    on_auth_required: Some(Arc::new(move |context| {
      tx.try_send(context).unwrap();
      Box::pin(async { Err("declined".to_owned()) })
    })),
    ..Default::default()
  };
  let relay = RelaySubscriptionOptions {
    auth: auth.clone(),
    ..Default::default()
  };
  let a = socket(&pool, ONE);
  let mut raw =
    observe(pool.req_with_options([ONE], Filter::default(), RelayReqOptions::default()));
  let id = a.request().await.0;
  a.reply(RelayMessage::Closed {
    id,
    message: "auth-required: raw".into(),
  });
  let _ = value(&mut raw).await;
  assert!(
    matches!(value(&mut raw).await, GroupReqMessage::Error {from,error} if from.as_str() == ONE && error.to_string().contains("auth-required: raw"))
  );
  drop(raw);
  assert!(rx.is_empty());
  let subscription = GroupSubscriptionOptions {
    relay: Some(relay),
    ..Default::default()
  };
  let mut request = observe(pool.request_with_options(
    [TWO],
    Filter::default(),
    LiveRequestOptions {
      subscription: subscription.clone(),
      ..Default::default()
    },
  ));
  let b = socket(&pool, TWO);
  let id = b.request().await.0;
  b.reply(RelayMessage::Closed {
    id,
    message: "auth-required: request".into(),
  });
  let outcome = failed(&mut request).await;
  assert!(
    outcome.outcomes().unwrap()[TWO]
      .to_string()
      .contains("declined")
  );
  let mut stream = observe(pool.subscription_with_options([AUTH], Filter::default(), subscription));
  let c = socket(&pool, AUTH);
  let id = c.request().await.0;
  c.reply(RelayMessage::Closed {
    id,
    message: "auth-required: live".into(),
  });
  assert!(
    failed(&mut stream).await.outcomes().unwrap()[AUTH]
      .to_string()
      .contains("declined")
  );
  let mut counts = observe(pool.count_with_options(
    [ONE],
    Filter::default(),
    RelayCountOptions {
      auth: auth.clone(),
      ..Default::default()
    },
  ));
  let id = a.count().await;
  a.reply(RelayMessage::Closed {
    id,
    message: "auth-required: count".into(),
  });
  assert!(
    value(&mut counts).await[ONE]
      .as_ref()
      .unwrap_err()
      .to_string()
      .contains("declined")
  );
  let published = pool
    .publish_with_options(
      [AUTH],
      sample("publish"),
      RelayPublishOptions {
        auth: auth.clone(),
        ..Default::default()
      },
    )
    .await
    .unwrap();
  assert!(published[0].message.contains("declined"));
  let mut sync = observe(pool.sync_with_options(
    [TWO],
    Vec::<Event>::new(),
    Filter::default(),
    RelaySyncOptions {
      auth,
      ..Default::default()
    },
  ));
  let id = b.neg_open().await.0;
  b.reply(RelayMessage::NegErr {
    id,
    message: "auth-required: sync".into(),
  });
  let result = value(&mut sync).await;
  assert!(result.is_auth_failure());
  let (from, error) = result.failure().unwrap();
  assert_eq!(from.as_str(), TWO);
  assert!(error.to_string().contains("declined"));
  let mut seen = vec![];
  for _ in 0..5 {
    let context = timeout(WAIT, rx.recv()).await.unwrap().unwrap();
    assert_eq!(
      context.requirement,
      AuthRequirement::Pubkeys(vec!["alice".into()])
    );
    assert_eq!(context.missing_pubkeys, Some(vec!["alice".into()]));
    seen.push(
      MockSocket::wire(context.request)[0]
        .as_str()
        .unwrap()
        .to_string(),
    );
  }
  assert_eq!(seen, ["REQ", "REQ", "COUNT", "EVENT", "NEG-OPEN"]);
}

#[test]
fn failed_pool_admission_preserves_each_error_and_leaves_existing_entries_alone() {
  let pool = pool();
  let key = RelayIdentity::try_new(ONE).unwrap();
  let relay = pool.relay_identity(key.clone()).unwrap();
  let conflict = PoolConfig::default().with_relay_config(
    crate::relay::protocol::RelayConfig::default().with_publish_timeout(Duration::from_secs(2)),
  );
  let invalid = PoolConfig::default().with_operation_capacity(0);
  for (result, fragment) in [
    (
      pool.relay_identity_with_config(key.clone(), conflict),
      "incompatible physical settings",
    ),
    (
      pool.relay_identity_with_config(key.clone(), invalid),
      "invalid relay pool configuration",
    ),
    (
      pool.relay(BROKEN),
      "relay factory failed: factory unavailable",
    ),
    (pool.relay("missing"), "invalid relay identity"),
  ] {
    assert!(result.err().unwrap().to_string().contains(fragment));
  }
  assert_eq!(pool.relays().len(), 1);
  assert_eq!(pool.relay(ONE).unwrap().generation(), relay.generation());
  pool.shutdown();
  assert_eq!(
    pool
      .relay_identity_with_config(key, PoolConfig::default())
      .err()
      .unwrap()
      .to_string(),
    "relay pool has been shut down"
  );
}

#[tokio::test(start_paused = true)]
async fn controlled_inputs_report_exact_lag_and_invalid_maps_before_admission() {
  let pool = pool();
  let mut invalid =
    observe(pool.subscription_map(FilterMap::from([("bad".into(), Filter::default())])));
  assert_eq!(
    failed(&mut invalid).await.to_string(),
    "invalid relay URL: missing authority separator"
  );
  let urls = rx::from_iter(vec![vec![ONE.to_owned()]; 80]);
  let mut membership = observe(pool.group_observable(urls).status());
  let expected = crate::StreamError::Lagged { missed: 16 }.to_string();
  assert_eq!(failed(&mut membership).await.to_string(), expected);
  let maps = rx::from_iter(vec![FilterMap::<Filter>::new(); 80]);
  let mut mapped = observe(pool.subscription_map(maps));
  assert_eq!(failed(&mut mapped).await.to_string(), expected);
  assert!(pool.relays().is_empty());
}

#[tokio::test(start_paused = true)]
async fn static_and_observable_filter_maps_aggregate_all_current_failures() {
  use std::sync::atomic::Ordering;
  let factory = MockFactory::default();
  let failed_creations = factory.failed_creations.clone();
  let pool = RelayPool::new(factory, PoolConfig::default()).unwrap().0;
  let pinned = pool.group([BROKEN]).unwrap();
  assert_eq!(failed_creations.load(Ordering::SeqCst), 1);
  let mut request = observe(pinned.request(Filter::default()));
  assert_eq!(failed(&mut request).await.outcomes().unwrap().len(), 1);
  assert_eq!(failed_creations.load(Ordering::SeqCst), 1);
  let filters = FilterMap::from([
    (BROKEN.into(), Filter::default()),
    (DOWN.into(), Filter::default()),
  ]);
  let outbox = OutboxMap::from([(
    BROKEN.into(),
    vec![ProfilePointer {
      pubkey: "alice".into(),
      relays: vec![BROKEN.into()],
    }],
  )]);
  let mut unavailable =
    observe(pool.subscription_map(FilterMap::from([(BROKEN.into(), Filter::default())])));
  assert_eq!(failed(&mut unavailable).await.outcomes().unwrap().len(), 1);
  let filters = BehaviorSubject::<FilterMap>::shared(filters);
  let mut direct = observe(pool.subscription_map(filters.into_cloneable_boxed()));
  let mut converted = observe(pool.outbox_subscription(rx::of(outbox), Filter::default()));
  let error = failed(&mut direct).await;
  let outcomes = error.outcomes().unwrap();
  assert_eq!(outcomes.len(), 2);
  assert!(outcomes[DOWN].to_string().contains("relay send failed"));
  let error = failed(&mut converted).await;
  assert_eq!(failed_creations.load(Ordering::SeqCst), 4);
  assert_eq!(
    error.outcomes().unwrap()[BROKEN].to_string(),
    "relay factory failed: factory unavailable"
  );
}

#[tokio::test(start_paused = true)]
async fn group_count_retracts_a_replaced_instance_without_replaying_its_settled_outcome() {
  let pool = pool();
  let old = pool.relay(ONE).unwrap();
  let anchor = socket(&pool, TWO);
  let mut urls = BehaviorSubject::<Vec<String>>::shared(vec![ONE.to_owned(), TWO.to_owned()]);
  let counts = pool.count(urls.clone().into_cloneable_boxed(), Filter::default());
  let mut early = observe(counts.clone());
  let id = old.as_relay().socket().count().await;
  assert_eq!(anchor.count().await, id);
  old.as_relay().socket().reply(RelayMessage::Count {
    id: id.clone(),
    response: json!({"count":1}),
  });
  assert_eq!(value(&mut early).await[ONE].as_ref().unwrap().count, 1);
  assert_eq!(pool.remove_relay(&old, false), PoolRemoval::Removed);
  let replacement = socket(&pool, ONE);
  let _ = urls.on_next(vec!["WSS://ONE.LOCAL:443".to_owned(), TWO.to_owned()]);
  assert_eq!(replacement.count().await, id);
  anchor.quiet().await;
  let mut late = observe(counts);
  assert!(late.next().now_or_never().is_none());
  replacement.reply(RelayMessage::Count {
    id: id.clone(),
    response: json!({"count":2}),
  });
  for stream in [&mut early, &mut late] {
    assert_eq!(value(stream).await[ONE].as_ref().unwrap().count, 2);
  }
  anchor.reply(RelayMessage::Count {
    id,
    response: json!({"count":3}),
  });
  for stream in [&mut early, &mut late] {
    let total = value(stream).await;
    assert_eq!(total[ONE].as_ref().unwrap().count, 2);
    assert_eq!(total[TWO].as_ref().unwrap().count, 3);
    assert!(stream.next().await.is_none());
  }
}

#[tokio::test(start_paused = true)]
async fn all_eose_finite_requests_keep_successes_and_stop_waiting_for_silent_siblings() {
  let pool = pool();
  let a = socket(&pool, ONE);
  let b = socket(&pool, TWO);
  let mut request = observe(pool.request_with_options(
    [ONE, TWO],
    Filter::default(),
    LiveRequestOptions {
      complete: complete_on_all_eose(),
      first_response_timeout: Some(Duration::from_millis(100)),
      ..Default::default()
    },
  ));
  let id = a.request().await.0;
  let _ = b.request().await;
  let start = Instant::now();
  a.event(&id, "first");
  a.eose(&id);
  assert_eq!(value(&mut request).await, sample("first"));
  assert!(request.next().await.is_none());
  assert_eq!(start.elapsed(), Duration::from_millis(100));

  let mut silent = observe(pool.request_with_options(
    [DOWN, ONE],
    Filter::default(),
    LiveRequestOptions {
      first_response_timeout: None,
      timeout: Some(Duration::from_millis(300)),
      ..Default::default()
    },
  ));
  a.close(&id).await;
  let _ = a.request().await;
  let start = Instant::now();
  let error = failed(&mut silent).await;
  assert_eq!(error.to_string(), "group request timed out after 300ms");
  assert_eq!(start.elapsed(), Duration::from_millis(300));
  assert!(error.outcomes().is_none());
}

#[tokio::test(start_paused = true)]
async fn subscription_maps_support_mixed_filter_sets_and_single_observable_inputs() {
  let pool = pool();
  let a = socket(&pool, ONE);
  let b = socket(&pool, TWO);
  let first = Filter {
    kinds: Some(vec![0]),
    ..Default::default()
  };
  let second = Filter {
    kinds: Some(vec![1]),
    ..Default::default()
  };
  let filters = vec![first.clone(), second.clone()];
  let map = FilterMap::from([
    (ONE.to_owned(), FilterSet::One(first.clone())),
    (TWO.to_owned(), FilterSet::Many(filters.clone())),
  ]);
  let live = BehaviorSubject::<FilterMap<FilterSet>>::shared(map);
  let mut stream = observe(pool.subscription_map(live.into_cloneable_boxed()));
  let (id, singles) = a.request().await;
  let (id_b, multiples) = b.request().await;
  assert_eq!(singles, std::slice::from_ref(&first));
  assert_eq!(multiples, filters);
  b.event(&id_b, "mixed");
  assert_eq!(value(&mut stream).await, sample("mixed"));
  drop(stream);
  a.close(&id).await;
  b.close(&id_b).await;
  let single = BehaviorSubject::<Filter>::shared(second.clone());
  let mut one = observe(pool.request([ONE], single.into_cloneable_boxed()));
  let (id, single) = a.request().await;
  assert_eq!(single, [second]);
  a.eose(&id);
  assert!(one.next().await.is_none());
  let many = BehaviorSubject::<FilterSet>::shared(FilterSet::Many(filters.clone()));
  let mut multi = observe(pool.request([TWO], many.into_cloneable_boxed()));
  let (id, both) = b.request().await;
  assert_eq!(both, filters);
  b.eose(&id);
  assert!(multi.next().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn group_auth_retries_are_independent_and_preserve_the_original_failure_category() {
  use crate::relay::protocol::RelayAuthOptions;
  let pool = pool();
  let a = socket(&pool, ONE);
  let b = socket(&pool, TWO);
  let (tx, mut invoked) = mpsc::channel(2);
  let relay = RelaySubscriptionOptions {
    id: Some("subscription".into()),
    auth: RelayAuthOptions {
      on_auth_required: Some(Arc::new(move |context| {
        tx.try_send((context.url.clone(), context.challenge.clone()))
          .unwrap();
        Box::pin(async move {
          if context.url == ONE {
            return Err("denied".into());
          }
          let relay = context.relay.as_ref().unwrap().get::<MockSocket>().unwrap();
          let mut auth = relay.auth(sample("proof")).activate();
          assert!(auth.next().await.unwrap().unwrap().accepted);
          Ok(())
        })
      })),
      ..Default::default()
    },
    ..Default::default()
  };
  let mut stream = observe(pool.subscription_with_options(
    [ONE, TWO],
    Filter::default(),
    GroupSubscriptionOptions {
      relay: Some(relay),
      ..Default::default()
    },
  ));
  for socket in [&a, &b] {
    assert_eq!(socket.request().await.0, "subscription");
    socket.reply(RelayMessage::Auth(socket.url.clone()));
    socket.reply(RelayMessage::Closed {
      id: "subscription".into(),
      message: "auth-required: sign in".into(),
    });
  }
  assert_eq!(b.next().await, ClientMessage::Auth(sample("proof")));
  b.reply(RelayMessage::Ok {
    event_id: "proof".into(),
    accepted: true,
    message: "ok".into(),
  });
  assert_eq!(b.request().await.0, "subscription");
  let mut urls = BTreeSet::new();
  for _ in 0..2 {
    let (url, challenge) = invoked.recv().await.unwrap();
    assert_eq!(url, challenge.unwrap());
    urls.insert(url);
  }
  assert_eq!(urls, BTreeSet::from([ONE.to_string(), TWO.to_string()]));
  b.event("subscription", "survived");
  assert_eq!(value(&mut stream).await, sample("survived"));
  b.reject("subscription");
  let aggregate = failed(&mut stream).await;
  let outcomes = aggregate.outcomes().unwrap();
  for (url, auth) in [(ONE, true), (TWO, false)] {
    let error = outcomes[url]
      .0
      .source()
      .unwrap()
      .downcast_ref::<RelayClientError<Parent>>()
      .unwrap();
    assert_eq!(error.is_terminal_auth(), auth);
  }
}

#[tokio::test(start_paused = true)]
async fn authenticated_count_resend_keeps_other_group_members_alive() {
  use crate::relay::protocol::{AuthRequirement, RelayAuthOptions};
  let pool = pool();
  let a = socket(&pool, ONE);
  let b = socket(&pool, TWO);
  let (tx, mut calls) = mpsc::channel(1);
  let mut counts = observe(pool.count_with_options(
    [ONE, TWO],
    Filter::default(),
    RelayCountOptions {
      id: Some("batch".into()),
      auth: RelayAuthOptions {
        wait_for_auth: AuthRequirement::Pubkeys(Vec::new()),
        on_auth_required: Some(Arc::new(move |context| {
          tx.try_send(context.url).unwrap();
          Box::pin(async { Ok(()) })
        })),
        ..Default::default()
      },
      ..Default::default()
    },
  ));
  assert_eq!(a.count().await, "batch");
  assert_eq!(b.count().await, "batch");
  a.reply(RelayMessage::Closed {
    id: "batch".into(),
    message: "auth-required: challenge".into(),
  });
  assert_eq!(a.count().await, "batch");
  assert_eq!(calls.try_recv().unwrap(), ONE);
  a.reply(RelayMessage::Count {
    id: "batch".into(),
    response: json!({"count":3}),
  });
  assert_eq!(value(&mut counts).await[ONE].as_ref().unwrap().count, 3);
  b.reply(RelayMessage::Count {
    id: "batch".into(),
    response: json!({"count":5}),
  });
  let total = value(&mut counts).await;
  assert_eq!(total[ONE].as_ref().unwrap().count, 3);
  assert_eq!(total[TWO].as_ref().unwrap().count, 5);
  assert!(counts.next().await.is_none());
  assert!(calls.is_empty());
}

#[test]
fn explicit_group_handles_preserve_instance_identity_order_and_capacity() {
  let pool = pool();
  let original = pool.relay(ONE).unwrap();
  let foreign = super::integration::pool().relay(ONE).unwrap();
  let sibling = pool.relay(TWO).unwrap();
  assert_eq!(foreign.generation(), original.generation());
  assert!(!foreign.same_instance(&original));
  let group = LiveRelayGroup::from_relays(
    pool.clone(),
    vec![original.clone(), sibling.clone(), foreign.clone()],
  )
  .unwrap();
  assert_eq!(group.relays().unwrap(), identities(&[ONE, TWO, ONE]));
  let handles = group.relay_handles().unwrap();
  assert!(handles[0].same_instance(&original));
  assert!(handles[1].same_instance(&sibling));
  assert!(handles[2].same_instance(&foreign));
  assert!(group.has_relay(&foreign).unwrap());
  assert!(group.has_relay(&original).unwrap());
  assert!(group.remove_relay(&original).unwrap());
  assert_eq!(group.relays().unwrap(), identities(&[TWO, ONE]));
  assert!(!group.remove_relay(&original).unwrap());
  assert!(group.add_relay(original.clone()).unwrap());
  assert!(!group.add_relay(original.clone()).unwrap());
  assert_eq!(group.relays().unwrap(), identities(&[TWO, ONE, ONE]));
  assert!(group.remove_relay(&foreign).unwrap());
  assert!(group.has_relay(&original).unwrap());
  assert!(!group.has_relay(&foreign).unwrap());
  let dynamic = pool.group([TWO]).unwrap();
  assert!(dynamic.has_relay(&sibling).unwrap());
  assert!(dynamic.remove_relay(&sibling).unwrap());
  let too_many = (0..65)
    .map(|key| pool.relay(format!("wss://{key}.local")).unwrap())
    .collect::<Vec<_>>();
  let error = LiveRelayGroup::from_relays(pool, too_many).err().unwrap();
  assert_eq!(
    error.to_string(),
    GroupConfigError::TooManyMembers { capacity: 64 }.to_string()
  );
}

#[tokio::test(start_paused = true)]
async fn controlled_relay_handles_retire_every_old_generation_before_settlement() {
  let pool = pool();
  let first = pool.relay(ONE).unwrap();
  let other = super::integration::pool();
  let second = other.relay(ONE).unwrap();
  let anchor = pool.relay(TWO).unwrap();
  let mut relays =
    BehaviorSubject::<Vec<PooledRelay<MockSocket>>>::shared(vec![first.clone(), anchor.clone()]);
  let group =
    LiveRelayGroup::from_relays(pool.clone(), relays.clone().into_cloneable_boxed()).unwrap();
  assert!(group.relay_handles().is_err());
  assert!(group.has_relay(&first).is_err());
  assert!(group.remove_relay(&first).is_err());
  let mut stream = observe(group.subscription(Filter::default()));
  let a = first.as_relay().socket();
  let b = second.as_relay().socket();
  let c = anchor.as_relay().socket();
  let first_id = a.request().await.0;
  let anchor_id = c.request().await.0;
  let _ = relays.on_next(vec![second.clone(), anchor.clone()]);
  let second_id = b.request().await.0;
  a.close(&first_id).await;
  c.quiet().await;
  b.event(&second_id, "new");
  assert_eq!(value(&mut stream).await, sample("new"));
  b.reject(&second_id);
  c.event(&anchor_id, "anchor");
  assert_eq!(value(&mut stream).await, sample("anchor"));
  let _ = relays.on_next(vec![anchor.clone()]);
  tokio::task::yield_now().await;
  let _ = relays.on_next(vec![anchor.clone(), first.clone()]);
  let restarted = a.request().await.0;
  c.quiet().await;
  c.reject(&anchor_id);
  a.reject(&restarted);
  let aggregate = failed(&mut stream).await;
  assert_eq!(
    aggregate
      .outcomes()
      .unwrap()
      .keys()
      .cloned()
      .collect::<Vec<_>>(),
    identities(&[TWO, ONE])
  );

  let queued = rx::from_iter(vec![vec![first]; 65]);
  let controlled = LiveRelayGroup::from_relays(pool, queued).unwrap();
  let mut stream = observe(controlled.status());
  assert_eq!(
    failed(&mut stream).await.to_string(),
    crate::StreamError::Lagged { missed: 1 }.to_string()
  );
}

#[tokio::test(start_paused = true)]
async fn relay_specific_observables_hold_pending_cohorts_and_refresh_only_their_own_branch() {
  let pool = pool();
  let group = pool.group([ONE, TWO]).unwrap();
  let mut filters = rx::Subject::<Vec<Filter>>::shared();
  let local = filters.clone().into_cloneable_boxed();
  let mut burst = rx::Subject::<Vec<Filter>>::shared();
  let flood = burst.clone().into_cloneable_boxed();
  let (tx, mut opened) = mpsc::channel(4);
  let input = FilterInput::ObservableByRelay(Arc::new(move |identity| {
    tx.try_send(identity.clone()).unwrap();
    match identity.as_str() {
      ONE => Ok(local.clone()),
      TWO => Err(RelayFailure::new(io::Error::other("no matching authors"))),
      _ => Ok(flood.clone()),
    }
  }));
  let mut stream = observe(group.subscription(input));
  let a = socket(&pool, ONE);
  a.quiet().await;
  tokio::task::yield_now().await;
  assert_eq!(opened.try_recv().unwrap().as_str(), ONE);
  assert_eq!(opened.try_recv().unwrap().as_str(), TWO);
  assert!(stream.next().now_or_never().is_none());
  let _ = filters.on_next(vec![Filter::default()]);
  let first = a.request().await.0;
  a.event(&first, "before");
  assert_eq!(value(&mut stream).await, sample("before"));
  assert!(group.add(DENY).unwrap());
  assert_eq!(opened.recv().await.unwrap().as_str(), DENY);
  for _ in 0..80 {
    let _ = burst.on_next(vec![Filter::default()]);
  }
  a.quiet().await;
  assert!(opened.is_empty());
  let update = Filter {
    authors: Some(vec!["alice".to_owned()]),
    ..Default::default()
  };
  let _ = filters.on_next(vec![update.clone()]);
  let (replacement, applied) = a.request().await;
  assert_eq!(first, replacement);
  assert_eq!(applied, [update]);
  a.event(&replacement, "after");
  assert_eq!(value(&mut stream).await, sample("after"));
  assert!(group.remove(ONE).unwrap());
  a.close(&replacement).await;
  let aggregate = failed(&mut stream).await;
  let outcomes = aggregate.outcomes().unwrap();
  assert_eq!(outcomes[TWO].to_string(), "no matching authors");
  assert!(
    outcomes[DENY]
      .to_string()
      .contains("missed 16 relay messages")
  );

  let mut events = observe(pool.request([ONE], FilterSet::One(Filter::default())));
  let id = a.request().await.0;
  a.eose(&id);
  assert!(events.next().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn fallible_filter_maps_outboxes_and_handles_preserve_the_original_source() {
  let pool = pool();
  let cause = Arc::new(io::Error::other("input unavailable"));
  let failed_handles = LiveRelayGroup::from_relays(
    pool.clone(),
    rx::throw_error::<Vec<PooledRelay<MockSocket>>, _>(cause.clone()),
  )
  .unwrap();
  for query in [
    failed_handles.subscription(Filter::default()),
    pool.subscription_map(rx::throw_error::<FilterMap, _>(cause.clone())),
    pool.outbox_subscription(
      rx::throw_error::<OutboxMap, _>(cause.clone()),
      Filter::default(),
    ),
  ] {
    let mut stream = observe(query);
    let error = failed(&mut stream).await;
    let original = std::error::Error::source(&error)
      .unwrap()
      .downcast_ref::<Arc<io::Error>>()
      .unwrap();
    assert!(Arc::ptr_eq(original, &cause));
  }
  assert!(pool.relays().is_empty());
  let mut request = observe(pool.request([ONE], rx::throw_error::<Filter, _>(cause.clone())));
  let aggregate = failed(&mut request).await;
  let failure = &aggregate.outcomes().unwrap()[ONE];
  assert!(Arc::ptr_eq(
    failure.0.downcast_ref::<Arc<io::Error>>().unwrap(),
    &cause
  ));
  socket(&pool, ONE).quiet().await;
}

#[tokio::test(start_paused = true)]
async fn fallible_membership_cancels_active_relays_and_preserves_a_source_error() {
  let pool = pool();
  let mut members = rx::Subject::<Vec<String>, Arc<io::Error>>::shared();
  let mut stream =
    observe(pool.subscription(members.clone().into_cloneable_boxed(), Filter::default()));
  let a = socket(&pool, ONE);
  tokio::task::yield_now().await;
  let _ = members.on_next(vec![ONE.to_owned()]);
  let id = a.request().await.0;
  let error = Arc::new(io::Error::other("directory unavailable"));
  members.on_termination(rx::Termination::Error(error.clone()));
  let failure = failed(&mut stream).await;
  assert_eq!(failure.to_string(), error.to_string());
  assert_eq!(failure.errors().count(), 0);
  assert!(Arc::ptr_eq(
    std::error::Error::source(&failure)
      .unwrap()
      .downcast_ref::<Arc<io::Error>>()
      .unwrap(),
    &error
  ));
  a.close(&id).await;
  let mut burst = rx::Subject::<Vec<String>, Arc<io::Error>>::shared();
  let mut stream =
    observe(pool.subscription(burst.clone().into_cloneable_boxed(), Filter::default()));
  tokio::task::yield_now().await;
  for _ in 0..66 {
    let _ = burst.on_next(vec![ONE.to_owned()]);
  }
  assert_eq!(
    failed(&mut stream).await.to_string(),
    crate::StreamError::Lagged { missed: 2 }.to_string()
  );
}

#[tokio::test(start_paused = true)]
async fn group_store_drains_async_writes_after_eose_and_skips_failed_inserts() {
  use crate::store::{AsyncEventDatabase, AsyncEventStore, AsyncEventStoreOptions};
  struct Delayed;
  #[async_trait::async_trait]
  impl AsyncEventDatabase for Delayed {
    type Error = io::Error;
    async fn get_by_filters(&self, _: &[Filter]) -> Result<Vec<Event>, Self::Error> {
      Ok(Vec::new())
    }
    async fn transaction(&self, add: Option<&Event>, _: &[String]) -> Result<(), Self::Error> {
      tokio::time::sleep(Duration::from_millis(25)).await;
      if add.unwrap().id == "declined" {
        return Err(io::Error::other("write failed"));
      }
      Ok(())
    }
  }
  let store = AsyncEventStore::with_database(
    AsyncEventStoreOptions {
      verify_event: None,
      ..Default::default()
    },
    Delayed,
  )
  .await
  .unwrap();
  let pool = pool();
  let a = socket(&pool, ONE);
  let mut stream = observe(pool.request_with_options(
    [ONE],
    Filter::default(),
    LiveRequestOptions {
      subscription: GroupSubscriptionOptions::default().with_event_store(store.clone()),
      timeout: Some(Duration::from_millis(10)),
      ..Default::default()
    },
  ));
  let id = a.request().await.0;
  let start = Instant::now();
  a.event(&id, "declined");
  a.event(&id, "stored");
  a.eose(&id);
  a.close(&id).await;
  assert_eq!(start.elapsed(), Duration::ZERO);
  assert_eq!(value(&mut stream).await, sample("stored"));
  assert_eq!(start.elapsed(), Duration::from_millis(50));
  assert!(stream.next().await.is_none());
  assert_eq!(store.get_seen_relays("stored"), [ONE]);
}

#[tokio::test]
async fn pool_information_caches_share_normalized_urls_and_respect_per_pool_expiry() {
  use crate::relay::protocol::{DEFAULT_INFORMATION_CACHE_MS, RelayOptions};
  use std::sync::atomic::{AtomicU64, Ordering};
  use tokio::io::{AsyncReadExt, AsyncWriteExt};

  #[derive(Default)]
  struct Cache {
    now: AtomicU64,
    values: parking_lot::Mutex<BTreeMap<String, (u64, RelayInformation)>>,
  }
  #[async_trait::async_trait]
  impl RelayInformationCache for Cache {
    async fn get(&self, key: &str) -> Result<Option<RelayInformation>, String> {
      let now = self.now.load(Ordering::SeqCst);
      Ok(
        self
          .values
          .lock()
          .get(key)
          .filter(|(until, _)| *until > now)
          .map(|(_, value)| value.clone()),
      )
    }
    async fn set(&self, key: &str, value: &RelayInformation, ttl: Duration) -> Result<(), String> {
      let until = self.now.load(Ordering::SeqCst) + ttl.as_millis() as u64;
      self
        .values
        .lock()
        .insert(key.into(), (until, value.clone()));
      Ok(())
    }
  }

  let cache = Arc::new(Cache::default());
  let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let url = format!("ws://{}", listener.local_addr().unwrap());
  let canonical = format!("{url}/");
  let http = tokio::spawn(async move {
    for version in [0, 1, 2, 3] {
      let (mut socket, _) = listener.accept().await.unwrap();
      let mut headers = Vec::new();
      while !headers.ends_with(b"\r\n\r\n") {
        headers.push(socket.read_u8().await.unwrap());
      }
      let data = json!({"name":format!("version-{version}")}).to_string();
      let status = if version == 0 {
        "503 Unavailable"
      } else {
        "200 OK"
      };
      let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/nostr+json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{data}",
        data.len()
      );
      socket.write_all(response.as_bytes()).await.unwrap();
    }
  });
  let read = |url: String, options: RelayOptions| {
    let config = PoolConfig::default().with_relay_options(options);
    let pool = RelayPool::new(MockFactory::default(), config)
      .unwrap()
      .0
      .with_information_cache(cache.clone());
    async move {
      let relay = pool.clone().relay(url).unwrap();
      relay.as_relay().get_information().await
    }
  };
  let default = RelayOptions::default();
  let short = RelayOptions {
    information_cache_ms: 100,
    ..Default::default()
  };
  assert!(read(url.clone(), default.clone()).await.is_none());
  assert!(cache.values.lock().is_empty());
  let first = read(url.clone(), default.clone()).await.unwrap();
  assert_eq!(first["name"], "version-1");
  assert_eq!(
    read(canonical.to_uppercase(), default).await.unwrap(),
    first
  );
  assert_eq!(
    cache.values.lock()[&canonical].0,
    DEFAULT_INFORMATION_CACHE_MS
  );
  cache
    .now
    .store(DEFAULT_INFORMATION_CACHE_MS + 1, Ordering::SeqCst);
  assert_eq!(
    read(url.clone(), short.clone()).await.unwrap()["name"],
    "version-2"
  );
  cache.now.fetch_add(101, Ordering::SeqCst);
  assert_eq!(read(url, short).await.unwrap()["name"], "version-3");
  timeout(WAIT, http).await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn all_failed_raw_requests_keep_each_failure_as_an_attributed_message() {
  let pool = pool();
  let group = pool.group([DOWN, BROKEN]).unwrap();
  let mut stream = observe(group.req(Filter::default()));
  let mut seen = BTreeSet::new();
  for _ in 0..2 {
    let next = value(&mut stream).await;
    assert!(!is_group_req_progress(&next));
    assert!(matches!(next,GroupReqMessage::Error { from,.. } if seen.insert(from.clone())));
  }
  assert_eq!(seen, identities(&[DOWN, BROKEN]).into_iter().collect());
  assert!(stream.next().now_or_never().is_none());
}

#[tokio::test(start_paused = true)]
async fn pool_status_forwards_synchronous_subscriber_changes_without_reordering() {
  let pool = pool();
  let relay = pool.relay(ONE).unwrap();
  let states = pool
    .status()
    .map(move |next| {
      let ready = next[ONE].ready;
      if ready {
        relay.as_relay().set_ready(false);
      }
      ready
    })
    .into_cloneable_boxed();
  let mut changes = rx::bounded(states, Capacity::new(4).unwrap());
  assert!(changes.next().await.unwrap().unwrap());
  assert!(!changes.next().await.unwrap().unwrap());
  assert!(changes.next().now_or_never().is_none());
}

#[tokio::test(start_paused = true)]
async fn reactive_completion_observes_each_request_independently_and_cannot_mask_final_failure() {
  let pool = pool();
  let operator = GroupCompletion::operator(|source| {
    let mut failures = 0;
    source
      .map(move |message| {
        if let GroupReqMessage::Error { .. } = message {
          failures += 1;
        }
        failures == 2
      })
      .into_cloneable_boxed()
  });
  let f = |complete| LiveRequestOptions {
    complete,
    ..Default::default()
  };
  let requests = pool.request_with_options([DOWN, BROKEN], Filter::default(), f(operator.clone()));
  for _ in 0..2 {
    let mut request = observe(requests.clone());
    let aggregate = failed(&mut request).await;
    assert_eq!(aggregate.errors().count(), 2);
  }
  let mut mixed =
    observe(pool.request_with_options([ONE, TWO, DOWN], Filter::default(), f(operator)));
  let a = socket(&pool, ONE);
  let b = socket(&pool, TWO);
  let left = a.request().await.0;
  let right = b.request().await.0;
  b.event(&right, "before-failures");
  assert_eq!(value(&mut mixed).await, sample("before-failures"));
  a.reject(&left);
  assert!(mixed.next().await.is_none());
  b.close(&right).await;
}

#[tokio::test(start_paused = true)]
async fn reactive_completion_composes_with_timers_and_silence_without_reopening_children() {
  let pool = pool();
  let a = socket(&pool, ONE);
  let b = socket(&pool, TWO);
  let on_event = GroupCompletion::operator(|source| {
    source
      .filter(|message| {
        matches!(
          message,
          GroupReqMessage::Message(RelayReqMessage::Event { .. })
        )
      })
      .map(|_| true)
      .into_cloneable_boxed()
  });
  let after = complete_after_first_relay(Duration::from_millis(15));
  let f = |complete| LiveRequestOptions {
    complete,
    ..Default::default()
  };
  let mut all = observe(pool.request_with_options(
    [ONE, TWO],
    Filter::default(),
    f(complete_on_all([after.clone(), on_event.clone()])),
  ));
  let a_id = a.request().await.0;
  let b_id = b.request().await.0;
  let start = Instant::now();
  b.event(&b_id, "ready");
  assert_eq!(value(&mut all).await, sample("ready"));
  a.eose(&a_id);
  assert!(all.next().await.is_none());
  assert_eq!(start.elapsed(), Duration::from_millis(15));
  a.close(&a_id).await;
  b.close(&b_id).await;
  let mut any = observe(pool.request_with_options(
    [ONE],
    Filter::default(),
    f(complete_on_any([on_event, after])),
  ));
  let id = a.request().await.0;
  a.event(&id, "first");
  assert_eq!(value(&mut any).await, sample("first"));
  assert!(any.next().await.is_none());
  a.close(&id).await;
  let timer = GroupCompletion::operator(|_| {
    rx::try_cold(|| {
      futures_util::stream::once(async {
        tokio::time::sleep(Duration::from_millis(30)).await;
        Ok(true)
      })
    })
  });
  let start = Instant::now();
  let mut timed = observe(pool.request_with_options([ONE], Filter::default(), f(timer)));
  let id = a.request().await.0;
  assert!(timed.next().await.is_none());
  assert_eq!(start.elapsed(), Duration::from_millis(30));
  a.close(&id).await;
}

#[tokio::test(start_paused = true)]
async fn reactive_completion_passes_operator_errors_and_ignores_empty_notifiers() {
  let pool = pool();
  let a = socket(&pool, ONE);
  let f = |complete| LiveRequestOptions {
    complete,
    ..Default::default()
  };
  let empty =
    GroupCompletion::operator(|input| input.map(|_| false).take(1).into_cloneable_boxed());
  let mut stream = observe(pool.request_with_options([ONE], Filter::default(), f(empty)));
  let id = a.request().await.0;
  a.event(&id, "kept");
  a.eose(&id);
  assert_eq!(value(&mut stream).await, sample("kept"));
  assert!(stream.next().await.is_none());
  let cause = RelayFailure::new(io::Error::other("completion failed"));
  let original = cause.0.clone();
  let failed_policy =
    GroupCompletion::operator(move |_| rx::throw_error(RelayGroupError::Source(cause.clone())));
  let mut stream = observe(pool.request_with_options([ONE], Filter::default(), f(failed_policy)));
  let error = failed(&mut stream).await;
  let original_error = original.downcast_ref::<io::Error>().unwrap();
  let forwarded = std::error::Error::source(&error)
    .unwrap()
    .downcast_ref::<io::Error>()
    .unwrap();
  assert!(std::ptr::eq(forwarded, original_error));

  let policy = GroupCompletion::operator(|source| {
    source
      .map(|msg| is_group_req_progress(&msg))
      .into_cloneable_boxed()
  });
  let mut decisions = observe(policy.first_match(
    pool.req([TWO], Filter::default()),
    Capacity::new(8).unwrap(),
  ));
  let b = socket(&pool, TWO);
  let id = b.request().await.0;
  b.eose(&id);
  assert!(value(&mut decisions).await);
  assert!(decisions.next().await.is_none());
  b.close(&id).await;
}

#[tokio::test(start_paused = true)]
async fn group_store_releases_seen_identity_on_remove_or_prune_without_losing_provenance() {
  let pool = pool();
  let store = crate::store::EventStore::unverified();
  let mut stream = observe(pool.subscription_with_options(
    [ONE, TWO],
    Filter::default(),
    GroupSubscriptionOptions::default().with_event_store(store.clone()),
  ));
  let a = socket(&pool, ONE);
  let b = socket(&pool, TWO);
  let left = a.request().await.0;
  let right = b.request().await.0;
  a.event(&left, "tracked");
  assert_eq!(value(&mut stream).await, sample("tracked"));
  b.event(&right, "tracked");
  b.event(&right, "marker");
  assert_eq!(value(&mut stream).await, sample("marker"));
  assert_eq!(store.get_seen_relays("tracked"), [ONE, TWO]);
  assert!(store.remove("tracked"));
  a.event(&left, "tracked");
  assert_eq!(value(&mut stream).await, sample("tracked"));
  assert_eq!(store.prune(None), 2);
  b.event(&right, "tracked");
  assert_eq!(value(&mut stream).await, sample("tracked"));
}

#[tokio::test(start_paused = true)]
async fn group_subscribes_to_hot_filters_before_the_first_executor_turn() {
  let pool = pool();
  let a = socket(&pool, ONE);
  let b = socket(&pool, TWO);
  let mut filters = rx::Subject::<Filter>::shared();
  let raw = pool.req([ONE, TWO], filters.clone().into_cloneable_boxed());
  let (tx, mut opened) = mpsc::channel(4);
  let _subscriber = raw.subscribe_with_callback(
    move |message| {
      tx.try_send(message).unwrap();
    },
    drop,
  );
  let first = Filter {
    kinds: Some(vec![1]),
    ..Default::default()
  };
  let second = Filter {
    kinds: Some(vec![2]),
    ..Default::default()
  };
  let _ = filters.on_next(first.clone());
  let _ = filters.on_next(second.clone());
  filters.on_termination(rx::Termination::Completed);
  for socket in [&a, &b] {
    let (id, applied) = socket.request().await;
    assert_eq!(applied, std::slice::from_ref(&first));
    assert_eq!(socket.request().await, (id.clone(), vec![second.clone()]));
    socket.close(&id).await;
    socket.quiet().await;
  }
  for _ in 0..4 {
    let message = timeout(WAIT, opened.recv()).await.unwrap().unwrap();
    assert!(!is_group_req_progress(&message));
  }
}

#[tokio::test(start_paused = true)]
async fn same_turn_membership_updates_and_hot_map_filter_listeners_observe_their_own_sources() {
  let pool = pool();
  let a = socket(&pool, ONE);
  let mut urls = rx::Subject::<Vec<String>>::shared();
  let (tx, mut events) = mpsc::channel(2);
  let request = pool.request(urls.clone().into_cloneable_boxed(), Filter::default());
  let _subscriber = request.subscribe_with_callback(move |event| tx.try_send(event).unwrap(), drop);
  let _ = urls.on_next(vec![ONE.into()]);
  urls.on_termination(rx::Termination::Completed);
  let id = a.request().await.0;
  a.event(&id, "from-hot-urls");
  a.eose(&id);
  assert_eq!(
    timeout(WAIT, events.recv()).await.unwrap().unwrap(),
    sample("from-hot-urls")
  );
  a.close(&id).await;
  let mut maps = rx::Subject::<FilterMap>::shared();
  let mut stream = observe(pool.subscription_map(maps.clone().into_cloneable_boxed()));
  // The first hot emission admits the relay. Its own filter subscription
  // only sees subsequent updates on a non-replaying Subject.
  let directory = FilterMap::from([(ONE.into(), Filter::default())]);
  let _ = maps.on_next(directory.clone());
  assert!(
    timeout(Duration::from_millis(1), stream.next())
      .await
      .is_err()
  );
  a.quiet().await;
  let _ = maps.on_next(directory.clone());
  let (id, filters) = a.request().await;
  assert_eq!(filters, [Filter::default()]);
  let _ = maps.on_next(directory);
  let updated = Filter {
    kinds: Some(vec![1]),
    ..Default::default()
  };
  let _ = maps.on_next(FilterMap::from([(ONE.into(), updated.clone())]));
  assert_eq!(a.request().await, (id.clone(), vec![updated]));
  a.event(&id, "from-hot-map");
  assert_eq!(value(&mut stream).await, sample("from-hot-map"));
  maps.on_termination(rx::Termination::Completed);
  a.close(&id).await;
  assert!(
    timeout(Duration::from_millis(1), stream.next())
      .await
      .is_err()
  );
  drop(stream);
  a.quiet().await;
}

#[tokio::test(start_paused = true)]
async fn synchronous_directories_finish_their_filter_source_before_sending_a_request() {
  let pool = pool();
  let a = socket(&pool, ONE);
  let filters = FilterMap::from([(ONE.to_owned(), Filter::default())]);
  let outbox = OutboxMap::from([(
    ONE.to_owned(),
    vec![ProfilePointer {
      pubkey: "alice".to_owned(),
      relays: vec![ONE.to_owned()],
    }],
  )]);
  for query in [
    pool.subscription_map(filters.clone()),
    pool.subscription_map(rx::of(filters)),
    pool.outbox_subscription(outbox, Filter::default()),
  ] {
    let mut stream = observe(query);
    assert!(
      timeout(Duration::from_millis(1), stream.next())
        .await
        .is_err()
    );
    a.quiet().await;
  }
}

#[tokio::test(start_paused = true)]
async fn empty_membership_and_missing_membership_have_distinct_query_lifetimes() {
  let pool = pool();
  let filters = rx::Subject::<Vec<Filter>>::shared();
  let mut empty = observe(pool.request(Vec::<String>::new(), filters.into_cloneable_boxed()));
  assert!(timeout(WAIT, empty.next()).await.unwrap().is_none());
  let mut missing = observe(pool.request(rx::empty::<Vec<String>>(), Filter::default()));
  let error = RelayGroupError::from(missing.next().await.unwrap().unwrap_err());
  assert_eq!(
    error.to_string(),
    RelayGroupError::Timeout(Duration::from_secs(30)).to_string()
  );
  for live in [
    pool.subscription(rx::empty::<Vec<String>>(), Filter::default()),
    pool.subscription(rx::of(Vec::<String>::new()), Filter::default()),
    pool.subscription_map(FilterMap::<Filter>::new()),
  ] {
    let mut stream = observe(live);
    assert!(
      timeout(Duration::from_secs(60), stream.next())
        .await
        .is_err()
    );
  }
  assert!(pool.relays().is_empty());
}

#[tokio::test]
async fn pool_monitors_attach_before_registration_and_disconnect_once_outside_the_state_lock() {
  use crate::relay::support::{PoolLivenessAttachment, PoolLivenessSource, RelayLivenessSource};
  use std::sync::atomic::{AtomicUsize, Ordering};
  #[derive(Clone, Default)]
  struct Attached {
    passive: bool,
    connections: Arc<AtomicUsize>,
    disconnections: Arc<AtomicUsize>,
  }
  impl RelayLivenessSource for Attached {
    fn unhealthy_observable(&self) -> Rx<Vec<String>> {
      rx::empty()
    }
  }
  impl PoolLivenessSource for Attached {
    fn filter(&self, urls: &[String]) -> Vec<String> {
      urls.to_vec()
    }

    fn attach_pool<F: RelayFactory>(&self, pool: &RelayPool<F>) -> Option<PoolLivenessAttachment>
    where
      <F::Socket as TypedRelaySocket>::ParentEvent: fmt::Debug + Sync,
    {
      if self.passive {
        return None;
      }
      self.connections.fetch_add(1, Ordering::SeqCst);
      assert!(pool.liveness().is_empty());
      let detached = self.disconnections.clone();
      let pool = pool.clone();
      Some(PoolLivenessAttachment::new(move || {
        assert!(pool.relays().is_empty());
        detached.fetch_add(1, Ordering::SeqCst);
      }))
    }
  }
  let monitor = Attached::default();
  let original = pool();
  let configured = original.clone().with_liveness(vec![
    monitor.clone(),
    Attached {
      passive: true,
      ..monitor.clone()
    },
    monitor.clone(),
  ]);
  assert_eq!(configured.liveness().len(), 3);
  let retained = configured.clone();
  assert_eq!(monitor.connections.load(Ordering::SeqCst), 2);
  assert_eq!(configured.filter_relays(&[ONE.into()]), [ONE]);
  assert!(configured.liveness()[0].changes().next().await.is_none());
  drop(configured);
  assert_eq!(monitor.disconnections.load(Ordering::SeqCst), 0);
  assert!(original.shutdown());
  assert!(!original.shutdown());
  assert_eq!(monitor.disconnections.load(Ordering::SeqCst), 2);
  drop(retained);
  assert_eq!(monitor.disconnections.load(Ordering::SeqCst), 2);
  let _after_shutdown = original.with_liveness(vec![monitor.clone()]);
  assert_eq!(monitor.disconnections.load(Ordering::SeqCst), 3);
  let independent = pool();
  drop(independent.clone().with_liveness([monitor.clone()]));
  assert_eq!(monitor.disconnections.load(Ordering::SeqCst), 4);
  let new = independent.with_liveness([monitor.clone()]);
  assert_eq!(monitor.connections.load(Ordering::SeqCst), 5);
  drop(new);
  assert_eq!(monitor.disconnections.load(Ordering::SeqCst), 5);
}

#[tokio::test(start_paused = true)]
async fn explicit_static_groups_keep_their_selected_handles_across_pool_replacements() {
  let pool = pool();
  assert!(pool.group(["bad"]).is_err());
  assert!(pool.relays().is_empty());
  let selected = pool.group([ONE]).unwrap();
  let original = pool.relays()[ONE].clone();
  let before = original.as_relay().socket();
  before.quiet().await;
  assert!(selected.has_relay(&original).unwrap());
  assert_eq!(pool.remove_relay(&original, false), PoolRemoval::Removed);
  let replacement = pool.relay(ONE).unwrap();
  assert!(selected.has_relay(&original).unwrap());
  assert!(!selected.has_relay(&replacement).unwrap());
  let expected = before.outbox.clone();
  let input = FilterInput::for_relay::<MockSocket>(move |relay| {
    assert_eq!(relay.url(), ONE);
    assert!(Arc::ptr_eq(&relay.socket().outbox, &expected));
    Ok(vec![Filter::default()])
  });
  let mut stream = observe(selected.request(input.clone()));
  let id = before.request().await.0;
  before.event(&id, "from-original");
  before.eose(&id);
  assert_eq!(value(&mut stream).await, sample("from-original"));
  assert!(stream.next().await.is_none());
  replacement.as_relay().socket().quiet().await;
  // The concrete socket can differ after a filter factory is erased. Never
  // poll the other pool driver: validation happens before network admission.
  let (other, _driver) = RelayPool::new(
    crate::relay::pool::WebSocketRelayFactory,
    PoolConfig::default(),
  )
  .unwrap();
  let mut invalid = observe(other.request([ONE], input));
  assert_eq!(
    failed(&mut invalid).await.outcomes().unwrap()[ONE].to_string(),
    GroupConfigError::IncompatibleSocket.to_string()
  );
  let live = pool.live_group([ONE]).unwrap();
  assert!(live.has_relay(&replacement).unwrap());
  let controlled = pool.group(rx::of(vec![ONE.to_owned()])).unwrap();
  assert!(controlled.relays().is_err());
}

#[tokio::test(start_paused = true)]
async fn group_zero_timeouts_disable_both_deadlines_and_keep_the_subscription_active() {
  let pool = pool();
  let a = socket(&pool, ONE);
  let mut stream = observe(pool.request_with_options(
    [ONE],
    Filter::default(),
    LiveRequestOptions {
      timeout: Some(Duration::ZERO),
      first_response_timeout: Some(Duration::ZERO),
      ..Default::default()
    },
  ));
  let id = a.request().await.0;
  advance(Duration::from_secs(120)).await;
  a.event(&id, "after-deadline");
  a.eose(&id);
  assert_eq!(value(&mut stream).await, sample("after-deadline"));
  assert!(stream.next().await.is_none());
  a.close(&id).await;
}

#[tokio::test(start_paused = true)]
async fn group_dynamic_filter_validation_and_transport_failures_keep_their_types() {
  let pool = pool();
  let filters = BehaviorSubject::<Vec<Filter>>::shared(vec![Filter::default()]);
  let mut invalid = observe(pool.subscription_with_options(
    [ONE],
    filters.into_cloneable_boxed(),
    GroupSubscriptionOptions {
      relay: Some(RelaySubscriptionOptions {
        id: Some(String::new()),
        ..Default::default()
      }),
      ..Default::default()
    },
  ));
  let error = failed(&mut invalid).await;
  let original = error.outcomes().unwrap()[ONE]
    .0
    .source()
    .unwrap()
    .downcast_ref::<RelayClientError<Parent>>()
    .unwrap();
  assert_eq!(
    original,
    &RelayClientError::InvalidInput(crate::relay::protocol::Nip01EncodeError(
      "subscription id must contain between 1 and 64 characters".into()
    ))
  );
  let valid = BehaviorSubject::<Filter>::shared(Filter::default());
  let mut admission = observe(pool.request([DOWN], valid.into_cloneable_boxed()));
  let error = failed(&mut admission).await;
  assert!(
    error.outcomes().unwrap()[DOWN]
      .to_string()
      .contains("relay send failed")
  );
}

#[tokio::test(start_paused = true)]
async fn group_publish_releases_the_selector_while_a_verdict_is_pending() {
  use std::sync::atomic::{AtomicBool, Ordering};
  let pool = pool();
  let a = socket(&pool, ONE);
  let b = socket(&pool, TWO);
  let mut urls = BehaviorSubject::<Vec<String>>::shared(vec![ONE.to_owned()]);
  let released = Arc::new(AtomicBool::new(false));
  let dropped = released.clone();
  let selected = urls
    .clone()
    .do_finally(move || dropped.store(true, Ordering::SeqCst))
    .into_cloneable_boxed();
  let mut replies = observe(pool.event(selected, sample("await-verdict")));
  assert!(released.load(Ordering::SeqCst));
  assert_eq!(
    a.next().await,
    ClientMessage::Event(sample("await-verdict"))
  );
  let _ = urls.on_next(vec![TWO.to_owned()]);
  b.quiet().await;
  a.reply(RelayMessage::Ok {
    event_id: "await-verdict".into(),
    accepted: true,
    message: "late".into(),
  });
  let response = value(&mut replies).await;
  assert_eq!(response.from.as_str(), ONE);
  assert_eq!(response.message, "late");
  assert!(replies.next().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn group_sync_restarts_finished_members_on_the_next_cohort_change() {
  let pool = pool();
  let a = socket(&pool, ONE);
  let b = socket(&pool, TWO);
  let mut urls =
    BehaviorSubject::<Vec<String>>::shared(vec![ONE.to_owned(), UNSUPPORTED.to_owned()]);
  let mut sync = observe(pool.sync(
    urls.clone().into_cloneable_boxed(),
    Vec::<Event>::new(),
    Filter::default(),
  ));
  let _ = a.neg_open().await;
  assert_eq!(
    value(&mut sync).await.failure().unwrap().0.as_str(),
    UNSUPPORTED
  );
  let _ = urls.on_next(vec![ONE.to_owned(), UNSUPPORTED.to_owned(), TWO.to_owned()]);
  let _ = b.neg_open().await;
  assert_eq!(
    value(&mut sync).await.failure().unwrap().0.as_str(),
    UNSUPPORTED
  );
  a.quiet().await;
  let _ = urls.on_next(Vec::new());
  assert!(sync.next().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn count_accepts_observable_filters_and_reports_lag_only_for_the_affected_relay() {
  let pool = pool();
  let a = socket(&pool, ONE);
  let input = FilterInput::ObservableByRelay(Arc::new(|identity| {
    let copies = if identity.as_str() == ONE { 1 } else { 80 };
    Ok(rx::from_iter(vec![vec![Filter::default()]; copies]))
  }));
  let mut stream = observe(pool.count([ONE, TWO], input));
  let id = a.count().await;
  let first = value(&mut stream).await;
  assert_eq!(
    first[TWO].as_ref().unwrap_err().to_string(),
    crate::StreamError::Lagged { missed: 16 }.to_string()
  );
  a.reply(RelayMessage::Count {
    id,
    response: json!({"count":42}),
  });
  let final_counts = value(&mut stream).await;
  assert_eq!(final_counts[ONE].as_ref().unwrap().count, 42);
  assert!(stream.next().await.is_none());

  let mut shared = observe(pool.count([ONE], rx::of(Filter::default())));
  let id = a.count().await;
  a.reply(RelayMessage::Count {
    id,
    response: json!({"count":7}),
  });
  assert_eq!(value(&mut shared).await[ONE].as_ref().unwrap().count, 7);
  assert!(shared.next().await.is_none());
  let typed = FilterInput::observable_for_relay::<MockSocket>(|relay| {
    assert_eq!(relay.url(), ONE);
    Ok(rx::of(vec![Filter::default()]))
  });
  let mut projected = observe(pool.count([ONE], typed));
  let id = a.count().await;
  a.reply(RelayMessage::Count {
    id,
    response: json!({"count":5}),
  });
  assert_eq!(value(&mut projected).await[ONE].as_ref().unwrap().count, 5);
  assert!(projected.next().await.is_none());
  let mut empty = observe(pool.count([ONE], rx::empty::<Filter>()));
  assert!(timeout(WAIT, empty.next()).await.unwrap().is_none());
  a.quiet().await;
}

#[tokio::test(start_paused = true)]
async fn dynamic_groups_listen_to_hot_filters_in_the_same_turn_their_relay_is_selected() {
  let pool = pool();
  let a = socket(&pool, ONE);
  let filters = (1..=3)
    .map(|kind| Filter {
      kinds: Some(vec![kind]),
      ..Default::default()
    })
    .collect::<Vec<_>>();
  let mut maps = rx::Subject::<FilterMap>::shared();
  let stream = observe(pool.subscription_map(maps.clone().into_cloneable_boxed()));
  for filter in &filters {
    let _ = maps.on_next(FilterMap::from([(ONE.into(), filter.clone())]));
  }
  maps.on_termination(rx::Termination::Completed);
  // A Subject has no replay. Only the two later maps reach the listener
  // created by the first key set.
  let (id, received) = a.request().await;
  assert_eq!(received, &filters[1..2]);
  assert_eq!(a.request().await, (id.clone(), filters[2..].to_vec()));
  a.close(&id).await;
  drop(stream);
  a.quiet().await;

  let mut urls = rx::Subject::<Vec<String>>::shared();
  let mut updates = rx::Subject::<Filter>::shared();
  let direct = observe(pool.subscription(
    urls.clone().into_cloneable_boxed(),
    updates.clone().into_cloneable_boxed(),
  ));
  let _ = urls.on_next(vec![ONE.into()]);
  let _ = updates.on_next(filters[0].clone());
  updates.on_termination(rx::Termination::Completed);
  let (id, received) = a.request().await;
  assert_eq!(received, &filters[..1]);
  a.close(&id).await;
  drop(direct);
  a.quiet().await;
}

#[tokio::test(start_paused = true)]
async fn all_eose_uses_the_open_requests_even_when_a_member_is_still_waiting_for_filters() {
  let pool = pool();
  let active = socket(&pool, ONE);
  let waiting = socket(&pool, TWO);
  let filters = FilterInput::observable_for_relay::<MockSocket>(move |relay| {
    Ok(if relay.url() == ONE {
      BehaviorSubject::<Vec<Filter>>::shared(vec![Filter::default()]).into_cloneable_boxed()
    } else {
      rx::never()
    })
  });
  for (complete, grace) in [
    (complete_on_all_eose(), Duration::ZERO),
    (GroupCompletion::default(), Duration::from_secs(3)),
  ] {
    let mut request = observe(pool.request_with_options(
      [ONE, TWO],
      filters.clone(),
      LiveRequestOptions {
        complete,
        ..Default::default()
      },
    ));
    let id = active.request().await.0;
    let start = Instant::now();
    active.eose(&id);
    assert!(
      timeout(Duration::from_secs(4), request.next())
        .await
        .unwrap()
        .is_none()
    );
    assert_eq!(start.elapsed(), grace);
    active.close(&id).await;
    waiting.quiet().await;
  }
}

#[tokio::test(start_paused = true)]
async fn group_requests_complete_locally_for_empty_tag_selectors() {
  let pool = pool();
  let group = pool.group([ONE, TWO]).unwrap();
  let filter = serde_json::from_value::<Filter>(json!({"#e":[]})).unwrap();
  let mut events = observe(group.request(vec![filter]));
  assert!(timeout(WAIT, events.next()).await.unwrap().is_none());
  socket(&pool, ONE).quiet().await;
  socket(&pool, TWO).quiet().await;
}

#[tokio::test(start_paused = true)]
async fn group_counts_empty_id_selectors_as_zero_per_relay() {
  let pool = pool();
  let group = pool.group([ONE, TWO]).unwrap();
  let mut counts = observe(group.count(Filter {
    ids: Some(vec![]),
    ..Default::default()
  }));
  let first = value(&mut counts).await;
  assert_eq!(first.len(), 1);
  let snapshot = value(&mut counts).await;
  assert_eq!(snapshot.len(), 2);
  assert!(counts.next().await.is_none());
  for url in [ONE, TWO] {
    assert_eq!(
      serde_json::to_value(snapshot[url].as_ref().unwrap()).unwrap(),
      json!({"count":0})
    );
    socket(&pool, url).quiet().await;
  }
}

#[tokio::test(start_paused = true)]
async fn pool_requests_complete_locally_for_empty_kind_selectors() {
  let pool = pool();
  let filter = Filter {
    kinds: Some(vec![]),
    ..Default::default()
  };
  let mut events = observe(pool.request([ONE, TWO], vec![filter]));
  assert!(timeout(WAIT, events.next()).await.unwrap().is_none());
  socket(&pool, ONE).quiet().await;
  socket(&pool, TWO).quiet().await;
}

#[tokio::test(start_paused = true)]
async fn same_url_handles_preserve_raw_fanout_and_use_each_normalized_operations_order() {
  let left = pool();
  let right = pool();
  let first = left.relay(ONE).unwrap();
  let sibling = left.relay(TWO).unwrap();
  let last = right.relay(ONE).unwrap();
  let a = first.as_relay().socket();
  let b = sibling.as_relay().socket();
  let c = last.as_relay().socket();
  let group =
    LiveRelayGroup::from_relays(left, vec![first.clone(), sibling.clone(), last.clone()]).unwrap();

  let raw = observe(group.req(Filter::default()));
  let a_id = a.request().await.0;
  let b_id = b.request().await.0;
  let c_id = c.request().await.0;
  assert_ne!(a_id, c_id);
  drop(raw);
  a.close(&a_id).await;
  b.close(&b_id).await;
  c.close(&c_id).await;

  let mut request = observe(group.request(Filter::default()));
  let b_id = b.request().await.0;
  let c_id = c.request().await.0;
  a.quiet().await;
  b.reject(&b_id);
  c.reject(&c_id);
  let aggregate = failed(&mut request).await;
  assert_eq!(
    aggregate
      .outcomes()
      .unwrap()
      .keys()
      .cloned()
      .collect::<Vec<_>>(),
    identities(&[ONE, TWO])
  );

  let mut counts = observe(group.count(Filter::default()));
  let b_id = b.count().await;
  let c_id = c.count().await;
  a.quiet().await;
  c.reply(RelayMessage::Count {
    id: c_id,
    response: json!({"count":1}),
  });
  assert_eq!(value(&mut counts).await.len(), 1);
  b.reply(RelayMessage::Count {
    id: b_id,
    response: json!({"count":2}),
  });
  assert_eq!(
    value(&mut counts).await.into_keys().collect::<Vec<_>>(),
    identities(&[TWO, ONE])
  );
  assert!(counts.next().await.is_none());

  let note = sample("per-handle");
  let mut published = observe(group.event(note.clone()));
  for socket in [a, b, c] {
    assert_eq!(socket.next().await, ClientMessage::Event(note.clone()));
    assert!(value(&mut published).await.ok);
  }
  assert!(published.next().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn controlled_same_url_handles_transfer_only_the_selected_dynamic_filter_subscription() {
  let left = pool();
  let right = pool();
  let first = left.relay(ONE).unwrap();
  let sibling = left.relay(TWO).unwrap();
  let last = right.relay(ONE).unwrap();
  let a = first.as_relay().socket();
  let b = sibling.as_relay().socket();
  let c = last.as_relay().socket();
  let mut relays = BehaviorSubject::<Vec<PooledRelay<MockSocket>>>::shared(vec![
    first.clone(),
    sibling.clone(),
    last.clone(),
  ]);
  let group = LiveRelayGroup::from_relays(left, relays.clone().into_cloneable_boxed()).unwrap();
  let selected = FilterInput::observable_for_relay::<MockSocket>(|_| {
    Ok(BehaviorSubject::<Vec<Filter>>::shared(vec![Filter::default()]).into_cloneable_boxed())
  });
  let mut events = observe(group.subscription(selected.clone()));
  let b_id = b.request().await.0;
  let c_id = c.request().await.0;
  a.quiet().await;
  let _ = relays.on_next(vec![last.clone(), sibling.clone(), first.clone()]);
  c.close(&c_id).await;
  let a_id = a.request().await.0;
  b.quiet().await;
  a.event(&a_id, "now-selected");
  assert_eq!(value(&mut events).await, sample("now-selected"));
  drop(events);
  a.close(&a_id).await;
  b.close(&b_id).await;

  // Raw requests follow object identity even when both instances have the
  // same URL. Removing one keeps the other's subscription and ID intact.
  let raw = observe(group.req(selected));
  let a_id = a.request().await.0;
  let b_id = b.request().await.0;
  let c_id = c.request().await.0;
  assert_ne!(a_id, c_id);
  let _ = relays.on_next(vec![last.clone(), sibling.clone()]);
  a.close(&a_id).await;
  b.quiet().await;
  c.quiet().await;
  let _ = relays.on_next(vec![first.clone(), sibling.clone(), last.clone()]);
  assert_eq!(a.request().await.0, a_id);
  drop(raw);
  a.close(&a_id).await;
  b.close(&b_id).await;
  c.close(&c_id).await;
}

#[tokio::test(start_paused = true)]
async fn client_adapters_for_one_native_relay_share_membership_and_one_wire_request() {
  let home = pool();
  let (native, _driver) = MockFactory::default()
    .create(
      &RelayIdentity::try_new(ONE).unwrap(),
      &PoolConfig::default(),
    )
    .unwrap();
  let native = native.with_url(ONE);
  let owners = Arc::strong_count(&native.socket().outbox);
  {
    let first = native.client();
    let second = native.client();
    let group = LiveRelayGroup::from_clients(&home, vec![first.clone(), second.clone()]).unwrap();
    assert_eq!(group.clients().unwrap().len(), 1);
    assert!(group.has_client(&native.client()).unwrap());
    assert!(!group.add_client(&second).unwrap());
    let rebound = native.clone().with_url(TWO).client();
    assert!(!group.has_client(&rebound).unwrap());
    let fresh = native
      .clone()
      .with_runtime_options(Default::default())
      .client();
    assert!(!group.has_client(&fresh).unwrap());
  }
  // The native handle only keeps a weak link to the standalone group entry.
  assert_eq!(Arc::strong_count(&native.socket().outbox), owners);
  let group = LiveRelayGroup::from_clients(&home, vec![native.client(), native.client()]).unwrap();
  let stream = observe(group.req(Filter::default()));
  let id = native.socket().request().await.0;
  native.socket().quiet().await;
  assert!(group.remove_client(&native.client()).unwrap());
  native.socket().close(&id).await;
  drop(stream);
  native.socket().quiet().await;
}

#[tokio::test(start_paused = true)]
async fn client_readapted_from_a_pool_keeps_the_original_entry_after_replacement() {
  let home = pool();
  let pooled = home.relay(ONE).unwrap();
  let adapted = pooled.as_relay().client();
  let original = home.client().relay(ONE).unwrap();
  let group = LiveRelayGroup::from_clients(&home, vec![adapted.clone(), original.clone()]).unwrap();
  let handles = group.relay_handles().unwrap();
  assert_eq!(handles.len(), 1);
  assert!(handles[0].same_instance(&pooled));
  assert_eq!(handles[0].generation(), pooled.generation());
  assert_eq!(home.remove_relay(&pooled, false), PoolRemoval::Removed);
  let replacement = home.client().relay(ONE).unwrap();
  assert!(group.has_client(&pooled.as_relay().client()).unwrap());
  assert!(!group.has_client(&replacement).unwrap());
  let stream = observe(group.req(Filter::default()));
  let id = original.socket().request().await.0;
  replacement.socket().quiet().await;
  assert!(group.remove_client(&original).unwrap());
  adapted.socket().close(&id).await;
  drop(stream);
}

#[tokio::test(start_paused = true)]
async fn client_groups_preserve_standalone_and_cross_pool_instances_at_one_url() {
  let home = pool().client();
  let other = pool().client();
  let first = home.relay(ONE).unwrap();
  let second = other.relay(ONE).unwrap();
  let (native, _driver) = MockFactory::default()
    .create(
      &RelayIdentity::try_new(ONE).unwrap(),
      &PoolConfig::default(),
    )
    .unwrap();
  let direct = native.clone().with_url(ONE).client();
  let group = LiveRelayGroup::from_clients(&home, vec![first.clone(), direct.clone()]).unwrap();
  assert!(group.has_client(&direct).unwrap());
  assert!(!group.has_client(&second).unwrap());
  assert!(group.add_client(&second).unwrap());
  assert!(!group.add_client(&home.relay(ONE).unwrap()).unwrap());
  assert!(!group.add_client(&direct).unwrap());
  let members = group.clients().unwrap();
  assert_eq!(members.len(), 3);
  for (actual, expected) in members.iter().zip([&first, &direct, &second]) {
    assert!(actual.same_instance(expected));
  }
  let stream = observe(group.req(Filter::default()));
  let a = first.socket().request().await.0;
  let b = direct.socket().request().await.0;
  let c = second.socket().request().await.0;
  assert_ne!(a, b);
  assert_ne!(b, c);
  assert!(group.remove_client(&members[1]).unwrap());
  direct.socket().close(&b).await;
  assert!(!group.has_client(&direct).unwrap());
  assert!(group.has_client(&first).unwrap());
  assert!(group.has_client(&second).unwrap());
  drop(stream);
  first.socket().close(&a).await;
  second.socket().close(&c).await;
  assert_eq!(home.remove_relay(&first, false), PoolRemoval::Removed);
  let replacement = home.relay(ONE).unwrap();
  assert!(!group.has_client(&replacement).unwrap());
  assert!(!group.remove_client(&replacement).unwrap());
  assert!(group.remove_client(&first).unwrap());
  assert_eq!(group.clients().unwrap().len(), 1);
  let bad = native.with_url("not a relay").client();
  assert_eq!(
    group.has_client(&bad).unwrap_err().to_string(),
    RelayIdentity::try_new(bad.url()).unwrap_err().to_string()
  );
  assert!(group.add_client(&bad).is_err());
  assert!(group.remove_client(&bad).is_err());
  assert!(LiveRelayGroup::from_clients(&home, vec![bad]).is_err());
}

#[tokio::test(start_paused = true)]
async fn client_group_observable_switches_instances_and_reports_invalid_members() {
  let home = pool().client();
  let other = pool().client();
  let first = home.relay(ONE).unwrap();
  let second = other.relay(ONE).unwrap();
  let mut input = BehaviorSubject::<Vec<_>>::shared(vec![first.clone()]);
  let group = LiveRelayGroup::from_client_observable(&home, input.clone().into_cloneable_boxed());
  assert_eq!(
    group.clients().err().unwrap().to_string(),
    RelayGroupError::Controlled.to_string()
  );
  let mut stream = observe(group.subscription(Filter::default()));
  let a = first.socket().request().await.0;
  let _ = input.on_next(vec![second.clone()]);
  first.socket().close(&a).await;
  let b = second.socket().request().await.0;
  second.socket().event(&b, "new instance");
  assert_eq!(value(&mut stream).await, sample("new instance"));
  let invalid = (*first).clone().with_url("https://one.local/").client();
  let _ = input.on_next(vec![invalid]);
  assert_eq!(
    failed(&mut stream).await.to_string(),
    RelayIdentity::try_new("https://one.local/")
      .unwrap_err()
      .to_string()
  );
  second.socket().close(&b).await;
}
