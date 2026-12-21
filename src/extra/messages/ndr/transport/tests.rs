use super::*;
use crate::{
  factory::EventTemplate,
  relay::{RelayEvent, RelayMessage, RelayPool, TypedRelaySocket, WebSocketRelayFactory},
  rx::Subject,
  signers::{PrivateKeySigner, ReadonlySigner, SignerError},
  store::EventDatabase,
};
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use nostr_double_ratchet::{ProtocolContext, Session, UnixSeconds, parse_message_event};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio::{
  net::{TcpListener, TcpStream},
  sync::Notify,
  time::{self, advance},
};
use tokio_tungstenite::{WebSocketStream, accept_async};

const RELAYS: [&str; 2] = ["wss://ndr.example.com/", "wss://backup.example.com/"];

fn owner() -> PrivateKeySigner {
  PrivateKeySigner::from_bytes(&[1; 32]).unwrap()
}

fn authorization() -> UnsignedEvent {
  UnsignedEvent {
    pubkey: String::new(),
    template: EventTemplate {
      kind: 37368,
      created_at: 100,
      content: "authorization".into(),
      tags: vec![],
    },
  }
}

async fn envelope(content: &str) -> Event {
  PrivateKeySigner::from_bytes(&[2; 32])
    .unwrap()
    .sign_event(EventTemplate {
      kind: 1060,
      created_at: 100,
      content: content.into(),
      tags: vec![],
    })
    .await
    .unwrap()
}

fn filter() -> Filter {
  Filter {
    kinds: Some(vec![1060]),
    ..Default::default()
  }
}

struct FakePool {
  incoming: Subject<Event, MessageError>,
  fetched: Subject<Event, MessageError>,
  active: Arc<AtomicUsize>,
  wait_all: AtomicBool,
  fail: AtomicBool,
  pending: AtomicBool,
  dispose_on_accept: Mutex<Option<NdrTransport>>,
  release: Notify,
  published: Mutex<Vec<Event>>,
}

impl Default for FakePool {
  fn default() -> Self {
    Self {
      incoming: Subject::shared(),
      fetched: Subject::shared(),
      active: Arc::default(),
      wait_all: AtomicBool::default(),
      fail: AtomicBool::default(),
      pending: AtomicBool::default(),
      dispose_on_accept: Mutex::default(),
      release: Notify::new(),
      published: Mutex::default(),
    }
  }
}

impl FakePool {
  fn observe(
    &self,
    source: Subject<Event, MessageError>,
    relays: Vec<String>,
    filters: Vec<Filter>,
  ) -> Rx<Event, MessageError> {
    assert_eq!(relays, RELAYS);
    assert_eq!(filters, [filter()]);
    if self.fail.load(Ordering::SeqCst) {
      return rx::throw_error(MessageError::Relay);
    }
    let active = self.active.clone();
    active.fetch_add(1, Ordering::SeqCst);
    source
      .do_finally(move || {
        active.fetch_sub(1, Ordering::SeqCst);
      })
      .into_cloneable_boxed()
  }

  fn active(&self) -> usize {
    self.active.load(Ordering::SeqCst)
  }

  fn incoming(&self, event: Event) {
    let _ = self.incoming.clone().on_next(event);
  }

  fn fetched(&self, event: Event) {
    let _ = self.fetched.clone().on_next(event);
  }
}

#[async_trait]
impl MessagePool for FakePool {
  fn request(&self, relays: Vec<String>, filters: Vec<Filter>) -> Rx<Event, MessageError> {
    self.observe(self.fetched.clone(), relays, filters)
  }

  fn request_all(&self, relays: Vec<String>, filters: Vec<Filter>) -> Rx<Event, MessageError> {
    self.wait_all.store(true, Ordering::SeqCst);
    self.request(relays, filters)
  }

  fn subscription(&self, relays: Vec<String>, filters: Vec<Filter>) -> Rx<Event, MessageError> {
    self.observe(self.incoming.clone(), relays, filters)
  }

  async fn publish(&self, relays: Vec<String>, event: Event) -> Result<(), MessageError> {
    assert_eq!(relays, RELAYS);
    self.published.lock().push(event);
    if self.fail.load(Ordering::SeqCst) {
      return Err(MessageError::Rejected);
    }
    if self.pending.load(Ordering::SeqCst) {
      self.release.notified().await;
    }
    if let Some(transport) = self.dispose_on_accept.lock().take() {
      transport.dispose();
    }
    Ok(())
  }
}

struct Fixture {
  pool: Arc<FakePool>,
  context: NdrTransportContext,
  options: NdrTransportOptions,
  errors: Arc<Mutex<Vec<MessageError>>>,
}

impl Fixture {
  fn new() -> Self {
    let pool = Arc::<FakePool>::default();
    let context = NdrTransportContext {
      event_store: EventStore::new(),
      pool: pool.clone(),
      timeout: None,
    };
    let errors = Arc::new(Mutex::new(Vec::new()));
    let record = errors.clone();
    let mut options = NdrTransportOptions::new(
      owner().public_key(),
      vec![
        "wss://NDR.example.com".into(),
        RELAYS[1].into(),
        RELAYS[0].into(),
      ],
      move |error| record.lock().push(error),
    );
    options.signer = Some(Arc::new(owner()));
    Self {
      pool,
      context,
      options,
      errors,
    }
  }

  fn transport(&self) -> NdrTransport {
    create_ndr_transport(self.context.clone(), self.options.clone()).unwrap()
  }

  fn store(&self) -> &EventStore {
    &self.context.event_store
  }
}

fn listen(transport: &NdrTransport) -> (NdrSubscription, Arc<Mutex<Vec<Event>>>) {
  let events = Arc::new(Mutex::new(Vec::new()));
  let received = events.clone();
  let subscription = transport
    .nostr_subscribe(filter(), move |event| received.lock().push(event))
    .unwrap();
  (subscription, events)
}

async fn fetch(
  transport: &NdrTransport,
) -> tokio::task::JoinHandle<Result<Vec<Event>, MessageError>> {
  let handle = transport.clone();
  let task = tokio::spawn(async move { handle.nostr_fetch(filter()).await });
  tokio::task::yield_now().await;
  task
}

#[tokio::test]
async fn ndr_transport_validates_normalized_relays_and_total_deadlines() {
  let mut fixture = Fixture::new();
  let t = fixture.transport();
  assert_eq!(t.0.relays, RELAYS);
  assert_eq!(t.0.fetch_timeout, Duration::from_secs(4));
  assert_eq!(t.0.action_timeout, Duration::from_secs(60));
  fixture.context.timeout = Some(Duration::from_secs(12));
  assert_eq!(fixture.transport().0.fetch_timeout, Duration::from_secs(12));
  fixture.options.fetch_timeout = Some(Duration::from_secs(5));
  assert_eq!(fixture.transport().0.fetch_timeout, Duration::from_secs(5));
  for (fetch, action) in [
    (Duration::ZERO, Duration::from_secs(1)),
    (Duration::from_secs(1), Duration::MAX),
  ] {
    let mut invalid = fixture.options.clone();
    invalid.fetch_timeout = Some(fetch);
    invalid.action_timeout = Some(action);
    assert_eq!(
      create_ndr_transport(fixture.context.clone(), invalid).err(),
      Some(MessageError::InvalidDeadline)
    );
  }
  fixture.options.relays.clear();
  assert_eq!(
    create_ndr_transport(fixture.context, fixture.options).err(),
    Some(MessageError::NoRelays)
  );
}

#[tokio::test(start_paused = true)]
async fn ndr_transport_rechecks_cached_envelopes_and_rejects_unsigned_rumors() {
  let mut fixture = Fixture::new();
  fixture.context.event_store = EventStore::unverified();
  let t = fixture.transport();
  let mut forged = envelope("forged").await;
  forged.sig = "0".repeat(128);
  let mut rumor = envelope("rumor").await;
  rumor.sig.clear();
  fixture.store().add(forged.clone());
  fixture.store().add(rumor.clone());
  assert_eq!(fixture.store().get_by_filters(&[filter()]).len(), 2);
  assert!(t.nostr_fetch(filter()).await.unwrap().is_empty());
  let (_listener, events) = listen(&t);
  fixture.pool.incoming(forged);
  fixture.pool.incoming(rumor);
  let valid = envelope("valid").await;
  fixture.pool.incoming(valid.clone());
  assert_eq!(events.lock().as_slice(), std::slice::from_ref(&valid));
  let (_late, replayed) = listen(&t);
  assert_eq!(replayed.lock().as_slice(), [valid]);
}

#[tokio::test(start_paused = true)]
async fn ndr_transport_verifies_each_distinct_envelope_once_and_deduplicates_store_echoes() {
  let mut fixture = Fixture::new();
  let checks = Arc::new(AtomicUsize::new(0));
  let count = checks.clone();
  fixture.options.verify_event = Some(Arc::new(move |event| {
    count.fetch_add(1, Ordering::SeqCst);
    verify_event(event)
  }));
  let t = fixture.transport();
  let (_listener, events) = listen(&t);
  let live = envelope("live").await;
  fixture.pool.incoming(live.clone());
  fixture.pool.incoming(live.clone());
  assert_eq!(events.lock().len(), 1);
  assert_eq!(checks.load(Ordering::SeqCst), 1);
  let task = fetch(&t).await;
  let second = envelope("fetched").await;
  fixture.pool.fetched(live.clone());
  fixture.pool.fetched(second.clone());
  fixture.pool.fetched(second.clone());
  advance(Duration::from_secs(5)).await;
  assert_eq!(task.await.unwrap().unwrap(), [live.clone(), second]);
  assert_eq!(checks.load(Ordering::SeqCst), 2);
  let mut changed = live.clone();
  changed.content = "changed".into();
  fixture.pool.incoming(changed);
  assert_eq!(checks.load(Ordering::SeqCst), 3);
  assert_eq!(fixture.store().get_event(&live.id).unwrap(), live);
  assert_eq!(events.lock().len(), 2);
}

#[tokio::test]
async fn ndr_transport_respects_failed_custom_verification_and_reports_pool_errors() {
  let mut fixture = Fixture::new();
  fixture.options.verify_event = Some(Arc::new(|_| false));
  let t = fixture.transport();
  let (listener, events) = listen(&t);
  fixture.pool.incoming(envelope("unenrolled").await);
  assert!(events.lock().is_empty());
  fixture
    .pool
    .incoming
    .clone()
    .on_termination(Termination::Error(MessageError::Busy));
  assert_eq!(fixture.errors.lock().as_slice(), [MessageError::Busy]);
  listener.unsubscribe();
  let pending = fetch(&t).await;
  fixture
    .pool
    .fetched
    .clone()
    .on_termination(Termination::Error(MessageError::Relay));
  assert_eq!(pending.await.unwrap(), Err(MessageError::Relay));
  fixture.pool.fail.store(true, Ordering::SeqCst);
  assert_eq!(t.nostr_fetch(filter()).await, Err(MessageError::Relay));
  let (stop, events) = listen(&t);
  assert!(events.lock().is_empty());
  assert_eq!(
    fixture.errors.lock().as_slice(),
    [MessageError::Busy, MessageError::Relay]
  );
  stop.unsubscribe();
}

#[tokio::test(start_paused = true)]
async fn ndr_fetch_keeps_the_first_and_last_envelopes_of_a_synchronous_burst() {
  let mut fixture = Fixture::new();
  fixture.context.event_store = EventStore::unverified();
  let t = fixture.transport();
  let task = fetch(&t).await;
  let first = envelope("first").await;
  let last = envelope("last").await;
  fixture.pool.fetched(first.clone());
  for _ in 0..512 {
    fixture.pool.fetched(last.clone());
  }
  fixture
    .pool
    .fetched
    .clone()
    .on_termination(Termination::Completed);
  assert_eq!(task.await.unwrap().unwrap(), [first, last]);
  assert_eq!(fixture.pool.active(), 0);
}

#[tokio::test(start_paused = true)]
async fn ndr_fetch_waits_for_the_slow_relay_and_stops_on_completion() {
  let mut fixture = Fixture::new();
  fixture.options.fetch_timeout = Some(Duration::from_secs(8));
  let t = fixture.transport();
  let task = fetch(&t).await;
  advance(Duration::from_secs(5)).await;
  assert!(fixture.pool.wait_all.load(Ordering::SeqCst));
  assert_eq!(fixture.pool.active(), 1);
  let late = envelope("slow relay").await;
  fixture.pool.fetched(late.clone());
  fixture
    .pool
    .fetched
    .clone()
    .on_termination(Termination::Completed);
  assert_eq!(task.await.unwrap().unwrap(), [late]);
  assert_eq!(fixture.pool.active(), 0);
}

#[tokio::test(start_paused = true)]
async fn ndr_fetch_returns_partial_results_at_the_deadline_and_ignores_later_events() {
  let mut fixture = Fixture::new();
  fixture.options.fetch_timeout = Some(Duration::from_millis(25));
  let t = fixture.transport();
  let task = fetch(&t).await;
  let first = envelope("first").await;
  let late = envelope("too late").await;
  advance(Duration::from_millis(20)).await;
  fixture.pool.fetched(first.clone());
  advance(Duration::from_millis(5)).await;
  fixture.pool.fetched(late.clone());
  assert_eq!(task.await.unwrap().unwrap(), [first]);
  assert_eq!(fixture.pool.active(), 0);
  fixture.pool.fetched(late.clone());
  assert_eq!(fixture.store().get_event(&late.id), None);
}

#[tokio::test(start_paused = true)]
async fn ndr_disposal_stops_owned_work_without_closing_the_shared_pool() {
  let fixture = Fixture::new();
  let t = fixture.transport();
  let (one, first) = listen(&t);
  let (_two, second) = listen(&t);
  let other = fixture.transport();
  let (_shared, third) = listen(&other);
  t.nostr_subscribe(filter(), drop).unwrap().unsubscribe();
  one.unsubscribe();
  fixture.pool.incoming(envelope("before").await);
  assert!(first.lock().is_empty());
  assert_eq!(second.lock().len(), 1);
  let task = fetch(&t).await;
  assert_eq!(fixture.pool.active(), 3);
  t.dispose();
  t.dispose();
  assert_eq!(task.await.unwrap(), Err(MessageError::Disposed));
  assert_eq!(fixture.pool.active(), 1);
  assert_eq!(t.nostr_fetch(filter()).await, Err(MessageError::Disposed));
  assert_eq!(
    t.nostr_subscribe(filter(), drop).err(),
    Some(MessageError::Disposed)
  );
  assert_eq!(
    t.nostr_sign(authorization()).await,
    Err(MessageError::Disposed)
  );
  assert_eq!(
    t.nostr_publish(envelope("closed").await).await,
    Err(MessageError::Disposed)
  );
  fixture.pool.incoming(envelope("after").await);
  assert_eq!(second.lock().len(), 1);
  assert_eq!(third.lock().len(), 2);
  drop(other);
  assert_eq!(fixture.pool.active(), 0);
  assert!(fixture.errors.lock().is_empty());
}

#[tokio::test]
async fn ndr_publish_preserves_device_signatures_and_only_caches_after_acceptance() {
  let mut fixture = Fixture::new();
  fixture.options.signer = None;
  let t = fixture.transport();
  let signed = envelope("linked").await;
  let mut invalid = signed.clone();
  invalid.sig.clear();
  assert_eq!(
    t.nostr_publish(invalid).await,
    Err(MessageError::InvalidMessage)
  );
  assert_eq!(
    t.nostr_sign(authorization()).await,
    Err(MessageError::SignerUnavailable)
  );
  assert!(fixture.pool.published.lock().is_empty());
  fixture.pool.fail.store(true, Ordering::SeqCst);
  assert_eq!(
    t.nostr_publish(signed.clone()).await,
    Err(MessageError::Rejected)
  );
  assert_eq!(fixture.store().get_event(&signed.id), None);
  fixture.pool.fail.store(false, Ordering::SeqCst);
  assert_eq!(t.nostr_publish(signed.clone()).await.unwrap(), signed);
  assert_eq!(
    fixture.store().get_event(&signed.id).as_ref(),
    Some(&signed)
  );
  assert_eq!(
    fixture.pool.published.lock().as_slice(),
    [signed.clone(), signed]
  );
}

#[tokio::test]
async fn ndr_owner_hooks_fill_empty_pubkeys_and_reject_identity_mismatches() {
  let mut fixture = Fixture::new();
  let t = fixture.transport();
  let mut supplied = authorization();
  supplied.pubkey = owner().public_key();
  let signed = t.nostr_sign(authorization()).await.unwrap();
  assert!(verify_event(&signed));
  assert_eq!(signed.pubkey, supplied.pubkey);
  assert_eq!(signed.id, get_event_hash(&supplied));
  assert!(fixture.pool.published.lock().is_empty());
  let published = t.nostr_publish(supplied.clone()).await.unwrap();
  assert_eq!(published.id, signed.id);
  let mut malformed = signed;
  malformed.id.clear();
  malformed.sig.clear();
  assert_eq!(
    t.nostr_publish(malformed).await,
    Err(MessageError::InvalidMessage)
  );
  assert_eq!(fixture.pool.published.lock().len(), 1);
  supplied.pubkey = "different".into();
  assert_eq!(
    t.nostr_sign(supplied).await,
    Err(MessageError::SignerMismatch)
  );
  fixture.options.owner_pubkey = "another".into();
  assert_eq!(
    fixture.transport().nostr_sign(authorization()).await,
    Err(MessageError::SignerMismatch)
  );
}

#[tokio::test]
async fn ndr_owner_hooks_propagate_signer_errors_and_require_verified_results() {
  let mut fixture = Fixture::new();
  fixture.options.signer = Some(Arc::new(
    ReadonlySigner::new(&owner().public_key()).unwrap(),
  ));
  assert_eq!(
    fixture.transport().nostr_publish(authorization()).await,
    Err(MessageError::Signer(SignerError::Unsupported))
  );
  fixture.options.signer = Some(Arc::new(owner()));
  fixture.options.verify_event = Some(Arc::new(|_| false));
  assert_eq!(
    fixture.transport().nostr_publish(authorization()).await,
    Err(MessageError::SignerChangedEvent)
  );
  assert!(fixture.pool.published.lock().is_empty());
}

#[derive(Default)]
struct ControlledSigner {
  wait: AtomicBool,
  wait_when_signing: AtomicBool,
  reject_identity: AtomicBool,
  dispose_on_lookup: Mutex<Option<NdrTransport>>,
  dispose_on_sign: Mutex<Option<NdrTransport>>,
  release: Notify,
  signs: AtomicUsize,
}

#[async_trait]
impl Signer for ControlledSigner {
  async fn get_public_key(&self) -> Result<String, SignerError> {
    if self.reject_identity.load(Ordering::SeqCst) {
      return Err(SignerError::Rejected);
    }
    if self.wait.load(Ordering::SeqCst) {
      self.release.notified().await;
    }
    if let Some(transport) = self.dispose_on_lookup.lock().take() {
      transport.dispose();
    }
    Ok(owner().public_key())
  }

  async fn sign_event(&self, mut template: EventTemplate) -> Result<Event, SignerError> {
    self.signs.fetch_add(1, Ordering::SeqCst);
    if self.wait_when_signing.load(Ordering::SeqCst) {
      self.release.notified().await;
    }
    if let Some(transport) = self.dispose_on_sign.lock().take() {
      transport.dispose();
    }
    template.content = "changed".into();
    owner().sign_event(template).await
  }
}

#[tokio::test(start_paused = true)]
async fn ndr_owner_lookup_timeout_prevents_late_signing_and_changed_content_is_rejected() {
  let mut fixture = Fixture::new();
  let signer = Arc::<ControlledSigner>::default();
  signer.wait.store(true, Ordering::SeqCst);
  fixture.options.signer = Some(signer.clone());
  fixture.options.action_timeout = Some(Duration::from_millis(25));
  let t = fixture.transport();
  let start = Instant::now();
  assert_eq!(
    t.nostr_publish(authorization()).await,
    Err(MessageError::Timeout)
  );
  assert_eq!(start.elapsed(), Duration::from_millis(25));
  signer.release.notify_one();
  tokio::task::yield_now().await;
  assert_eq!(signer.signs.load(Ordering::SeqCst), 0);
  assert_eq!(
    t.nostr_publish(authorization()).await,
    Err(MessageError::SignerChangedEvent)
  );
  assert_eq!(signer.signs.load(Ordering::SeqCst), 1);
  assert!(fixture.pool.published.lock().is_empty());
}

#[tokio::test(start_paused = true)]
async fn ndr_transport_ignores_late_acceptance_on_deadline_or_disposal() {
  let mut fixture = Fixture::new();
  fixture.options.action_timeout = Some(Duration::from_millis(25));
  fixture.pool.pending.store(true, Ordering::SeqCst);
  let t = fixture.transport();
  let event = envelope("device").await;
  assert_eq!(
    t.nostr_publish(event.clone()).await,
    Err(MessageError::Timeout)
  );
  fixture.pool.release.notify_waiters();
  tokio::task::yield_now().await;
  assert_eq!(fixture.store().get_event(&event.id), None);
  let handle = t.clone();
  let copy = event.clone();
  let pending = tokio::spawn(async move { handle.nostr_publish(copy).await });
  tokio::task::yield_now().await;
  assert_eq!(fixture.pool.published.lock().len(), 2);
  t.dispose();
  assert_eq!(pending.await.unwrap(), Err(MessageError::Disposed));
  fixture.pool.release.notify_waiters();
  assert_eq!(fixture.store().get_event(&event.id), None);
}

struct UnavailableStore {
  read_only: bool,
}

impl EventDatabase for UnavailableStore {
  type Error = std::io::Error;

  fn get_by_filters(&self, _: &[Filter]) -> Result<Vec<Event>, Self::Error> {
    if self.read_only {
      Ok(Vec::new())
    } else {
      Err(std::io::Error::other("unavailable"))
    }
  }

  fn transaction(&self, _: Option<&Event>, _: &[String]) -> Result<(), Self::Error> {
    Err(std::io::Error::other("read-only"))
  }
}

#[tokio::test]
async fn ndr_fetch_surfaces_local_storage_failures_before_starting_a_request() {
  let mut fixture = Fixture::new();
  fixture.context.event_store =
    EventStore::with_database(Default::default(), UnavailableStore { read_only: false }).unwrap();
  assert_eq!(
    fixture.transport().nostr_fetch(filter()).await,
    Err(MessageError::Storage)
  );
  assert_eq!(fixture.pool.active(), 0);
}

#[tokio::test]
async fn ndr_transport_propagates_persistence_errors_in_every_relay_hook() {
  let mut fixture = Fixture::new();
  fixture.context.event_store =
    EventStore::with_database(Default::default(), UnavailableStore { read_only: true }).unwrap();
  let t = fixture.transport();
  let (_listener, delivered) = listen(&t);
  let event = envelope("rejected").await;
  fixture.pool.incoming(event.clone());
  assert!(delivered.lock().is_empty());
  assert_eq!(fixture.errors.lock().as_slice(), [MessageError::Storage]);
  let pending = fetch(&t).await;
  fixture.pool.fetched(event.clone());
  assert_eq!(pending.await.unwrap(), Err(MessageError::Storage));
  assert_eq!(t.nostr_publish(event).await, Err(MessageError::Storage));
}

#[tokio::test(start_paused = true)]
async fn ndr_transport_cancels_pending_signing_before_relay_publication() {
  let mut fixture = Fixture::new();
  let signer = Arc::<ControlledSigner>::default();
  signer.wait_when_signing.store(true, Ordering::SeqCst);
  fixture.options.signer = Some(signer.clone());
  let t = fixture.transport();
  assert_eq!(
    t.nostr_publish(authorization()).await,
    Err(MessageError::Timeout)
  );
  signer.release.notify_waiters();
  let handle = t.clone();
  let pending = tokio::spawn(async move { handle.nostr_publish(authorization()).await });
  tokio::task::yield_now().await;
  assert_eq!(signer.signs.load(Ordering::SeqCst), 2);
  t.dispose();
  signer.release.notify_waiters();
  assert_eq!(pending.await.unwrap(), Err(MessageError::Disposed));
  assert!(fixture.pool.published.lock().is_empty());
}

fn javascript_session() -> (Event, Value) {
  let mut data: Value = serde_json::from_str(include_str!("../fixtures/ndr-0.0.190.json")).unwrap();
  (
    serde_json::from_value(data["event"].take()).unwrap(),
    data["innerEvent"].take(),
  )
}

#[tokio::test]
async fn ndr_transport_delivers_javascript_session_ciphertext_exactly_once() {
  let fixture = Fixture::new();
  let t = fixture.transport();
  let (_listener, delivered) = listen(&t);
  let (envelope, expected) = javascript_session();
  assert!(
    !envelope
      .content
      .contains(expected["content"].as_str().unwrap())
  );
  t.nostr_publish(envelope.clone()).await.unwrap();
  fixture.pool.incoming(envelope);
  let delivered = delivered.lock();
  assert_eq!(delivered.len(), 1);
  let wire: nostr::Event =
    serde_json::from_value(serde_json::to_value(&delivered[0]).unwrap()).unwrap();
  let session = Session::init(wire.pubkey, [2; 32], false, [3; 32], None).unwrap();
  let mut rng = rand::rngs::OsRng;
  let mut context = ProtocolContext::new(UnixSeconds(1760000000), &mut rng);
  let plan = session
    .plan_receive(&mut context, &parse_message_event(&wire).unwrap())
    .unwrap();
  let inner = serde_json::from_slice::<nostr::UnsignedEvent>(&plan.payload).unwrap();
  inner.verify_id().unwrap();
  assert_eq!(serde_json::to_value(inner).unwrap(), expected);
}

async fn accept_request(listener: TcpListener) -> (WebSocketStream<TcpStream>, Value) {
  let (stream, _) = listener.accept().await.unwrap();
  let mut socket = accept_async(stream).await.unwrap();
  let frame = socket.next().await.unwrap().unwrap();
  let command: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
  assert_eq!(command[0], "REQ");
  assert_eq!(command[2]["kinds"], json!([1060]));
  (socket, command[1].clone())
}

#[tokio::test]
async fn ndr_fetch_keeps_the_second_pool_relay_open_after_the_first_eose() {
  let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let urls = [&a, &b].map(|server| format!("ws://{}/", server.local_addr().unwrap()));
  let (pool, driver) = RelayPool::new(WebSocketRelayFactory, Default::default()).unwrap();
  let driver = tokio::spawn(driver);
  let context = NdrTransportContext {
    event_store: EventStore::new(),
    pool: Arc::new(pool.clone()),
    timeout: Some(Duration::from_secs(8)),
  };
  let options = NdrTransportOptions::new(String::new(), urls.to_vec(), drop);
  let transport = create_ndr_transport(context, options).unwrap();
  let mut wire = pool
    .relay(&urls[0])
    .unwrap()
    .as_relay()
    .socket()
    .relay_events();
  let eose = tokio::spawn(async move {
    loop {
      if let RelayEvent::Message(RelayMessage::Eose { id }) = wire.next().await.unwrap() {
        return id;
      }
    }
  });
  let fetched = fetch(&transport).await;
  time::timeout(Duration::from_secs(20), async {
    let ((mut fast, id_a), (mut slow, id_b)) = tokio::join!(accept_request(a), accept_request(b));
    fast
      .send(json!(["EOSE", id_a]).to_string().into())
      .await
      .unwrap();
    // Observe the actual frame before advancing the pool's idle timer.
    assert_eq!(eose.await.unwrap(), id_a);
    tokio::task::yield_now().await;
    time::pause();
    advance(Duration::from_secs(5)).await;
    time::resume();
    assert!(!fetched.is_finished());
    let (event, _) = javascript_session();
    slow
      .send(json!(["EVENT", id_b, event]).to_string().into())
      .await
      .unwrap();
    slow
      .send(json!(["EOSE", id_b]).to_string().into())
      .await
      .unwrap();
    assert_eq!(fetched.await.unwrap().unwrap(), [event]);
  })
  .await
  .unwrap();
  pool.shutdown();
  driver.await.unwrap().unwrap();
}

#[tokio::test]
async fn ndr_transport_detects_synchronous_disposal_during_owner_callbacks() {
  let mut fixture = Fixture::new();
  let signer = Arc::<ControlledSigner>::default();
  fixture.options.signer = Some(signer.clone());
  signer.reject_identity.store(true, Ordering::SeqCst);
  assert_eq!(
    fixture.transport().nostr_publish(authorization()).await,
    Err(MessageError::Signer(SignerError::Rejected))
  );
  signer.reject_identity.store(false, Ordering::SeqCst);
  let before_signing = fixture.transport();
  *signer.dispose_on_lookup.lock() = Some(before_signing.clone());
  assert_eq!(
    before_signing.nostr_publish(authorization()).await,
    Err(MessageError::Disposed)
  );
  assert_eq!(signer.signs.load(Ordering::SeqCst), 0);
  let after_signing = fixture.transport();
  *signer.dispose_on_sign.lock() = Some(after_signing.clone());
  assert_eq!(
    after_signing.nostr_publish(authorization()).await,
    Err(MessageError::Disposed)
  );
  assert_eq!(signer.signs.load(Ordering::SeqCst), 1);
  assert!(fixture.pool.published.lock().is_empty());
}

#[tokio::test]
async fn ndr_transport_checks_disposal_after_verification_and_relay_acknowledgement() {
  let mut fixture = Fixture::new();
  let target = Arc::new(Mutex::new(None::<NdrTransport>));
  let stop = target.clone();
  fixture.options.verify_event = Some(Arc::new(move |event| {
    stop.lock().take().unwrap().dispose();
    verify_event(event)
  }));
  let signing = fixture.transport();
  *target.lock() = Some(signing.clone());
  assert_eq!(
    signing.nostr_sign(authorization()).await,
    Err(MessageError::Disposed)
  );
  let before_publish = fixture.transport();
  *target.lock() = Some(before_publish.clone());
  let event = envelope("closed").await;
  assert_eq!(
    before_publish.nostr_publish(event.clone()).await,
    Err(MessageError::Disposed)
  );
  assert!(fixture.pool.published.lock().is_empty());
  let live = fixture.transport();
  *target.lock() = Some(live.clone());
  let (_listener, delivered) = listen(&live);
  fixture.pool.incoming(event.clone());
  assert!(delivered.lock().is_empty());
  assert_eq!(fixture.store().get_event(&event.id), None);
  let cached = fixture.transport();
  *target.lock() = Some(cached.clone());
  fixture.store().add(event.clone());
  assert_eq!(
    cached.nostr_fetch(filter()).await,
    Err(MessageError::Disposed)
  );
  assert!(!fixture.pool.wait_all.load(Ordering::SeqCst));
  assert_eq!(fixture.pool.active(), 0);

  let event = envelope("accepted").await;
  fixture.options.verify_event = None;
  let after_publish = fixture.transport();
  *fixture.pool.dispose_on_accept.lock() = Some(after_publish.clone());
  assert_eq!(
    after_publish.nostr_publish(event.clone()).await,
    Err(MessageError::Disposed)
  );
  assert_eq!(fixture.pool.published.lock().len(), 1);
  assert_eq!(fixture.store().get_event(&event.id), None);
}
