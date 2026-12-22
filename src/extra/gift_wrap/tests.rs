use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::{FutureExt, StreamExt};
use serde_json::{Value, json};
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

use crate::{
  common::{
    helpers::{get_gift_wrap_rumor, get_gift_wrap_seal, unlock_gift_wrap},
    operations::gift_wrap::{seal_rumor, to_rumor, wrap_seal},
  },
  extra::messages::{
    incoming,
    tests::{FakePool, signed, signer},
  },
  factory::EventTemplate,
  helpers::{ContentError, EncryptedContentCache, Rumor, get_encrypted_content, unix_now},
  loaders::{self, CacheEmission, LoaderError},
  relay::protocol::{AuthRequirement, ClientMessage, RelayAuthContext},
  signers::SignerError,
  store::AsyncRumorStore,
  streams::{BoxStream, Capacity},
};
use GiftWrapFailureCode as Code;
use GiftWrapProcessingStatus as Status;
use GiftWrapReadResult as Read;
use GiftWrapRetry as Retry;
use GiftWrapStage as Stage;

fn options(pool: Arc<FakePool>) -> GiftWrapReceiverOptions {
  let owner = signer(22);
  let mut options = GiftWrapReceiverOptions::new(owner.public_key(), EventStore::new(), pool);
  options.signer = Some(owner);
  options.relays = Some(vec!["wss://inbox.test".into()]);
  options
}

fn setup() -> GiftWrapReceiverOptions {
  options(Arc::default())
}

async fn envelope(kind: u64) -> (Event, Event) {
  let sender = signer(21);
  let pk = signer(22).public_key();
  let rumor = to_rumor(
    EventTemplate {
      kind,
      created_at: 1700000000 + kind,
      content: format!("rumor {kind}"),
      tags: Vec::new(),
    },
    Some(sender.as_ref()),
  )
  .await
  .unwrap();
  let seal = seal_rumor(&rumor, &pk, Some(sender.as_ref()))
    .await
    .unwrap();
  let wrap = wrap_seal(&seal, &pk, Default::default())
    .await
    .unwrap()
    .into_event();
  (wrap, rumor.into())
}

async fn eventually(test: impl Fn() -> bool) {
  timeout(Duration::from_secs(5), async {
    while !test() {
      tokio::task::yield_now().await;
    }
  })
  .await
  .unwrap()
}

// The Rx-to-Stream adapter is lazy. Poll it before triggering a hot source.
fn subscribe<T>(mut stream: BoxStream<T>) -> BoxStream<T> {
  assert!(stream.next().now_or_never().is_none());
  stream
}

async fn next_result(stream: &mut BoxStream<Result<Read, MessageError>>) -> Read {
  timeout(Duration::from_secs(5), stream.next())
    .await
    .unwrap()
    .unwrap()
    .unwrap()
}

fn cancelled() -> GiftWrapOperationOptions {
  let signal = CancellationToken::new();
  signal.cancel();
  GiftWrapOperationOptions { signal }
}

#[tokio::test]
async fn receiver_checks_configuration_and_owns_only_its_default_destination() {
  let options = setup();
  let mut invalid = options.clone();
  invalid.pubkey.clear();
  assert_eq!(
    GiftWrapReceiver::new(invalid).err(),
    Some(MessageError::InvalidPubkey)
  );
  for (max_queued, decryption_concurrency, processing_concurrency) in [
    (0, 1, None),
    (1, 0, None),
    (1, 1, Some(0)),
    (1, usize::MAX, None),
    (
      usize::try_from(MAX_SAFE_INTEGER + 1).unwrap_or(usize::MAX),
      1,
      None,
    ),
  ] {
    let bad = GiftWrapReceiverOptions {
      max_queued,
      decryption_concurrency,
      processing_concurrency,
      ..options.clone()
    };
    assert!(matches!(
      GiftWrapReceiver::new(bad),
      Err(MessageError::InvalidConfiguration(_))
    ));
  }
  let mut bad = options.clone();
  bad.retry_policy.max_attempts = 0;
  assert!(GiftWrapReceiver::new(bad).is_err());
  let mut bad = options.clone();
  let destination = RumorStore::new();
  bad.event_store = (*destination).clone();
  bad.rumor_store = Some(destination.clone());
  assert!(GiftWrapReceiver::new(bad.clone()).is_err());
  bad.async_rumor_store = Some(AsyncRumorStore::new());
  assert!(GiftWrapReceiver::new(bad).is_err());
  assert_eq!(options.decryption_concurrency, 4);
  assert_eq!(options.max_queued, 64);
  assert_eq!(options.timeout, Duration::from_secs(10));
  assert_eq!(options.decryption_timeout, Duration::from_secs(60));
  assert_eq!(options.history_span, 30 * 86400);
  assert!(!options.auto_auth);
  assert_eq!(options.auth_options.auth_timeout, None);
  let receiver = GiftWrapReceiver::new(options.clone()).unwrap();
  assert_eq!(receiver.pubkey(), options.pubkey);
  assert_eq!(
    receiver.signer().unwrap().get_public_key().await.unwrap(),
    options.pubkey
  );
  assert!(Arc::ptr_eq(&receiver.pool(), &options.pool));
  assert!(receiver.event_store().ptr_eq(&options.event_store));
  let view = receiver.rumor_store().clone();
  assert!(!receiver.event_store().ptr_eq(&view));
  drop(receiver.clone());
  assert!(!view.is_disposed());
  drop(receiver);
  assert!(view.is_disposed());
  assert!(!options.event_store.is_disposed());
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    rumor_store: Some(destination.clone()),
    ..options
  })
  .unwrap();
  assert!(receiver.rumor_store().ptr_eq(&destination));
  receiver.dispose();
  receiver.dispose();
  assert!(!destination.is_disposed());
}

#[tokio::test]
async fn typescript_gift_wrap_factory_fixture_round_trips_into_a_private_rumor_store() {
  // Pinned GiftWrapFactory.create, generated with the test keys from receiver.test.ts.
  let fixture: Value =
    serde_json::from_str(include_str!("fixtures/applesauce-040025bb.json")).unwrap();
  let event: Event = serde_json::from_value(fixture["gift"].clone()).unwrap();
  let rumor: Event = serde_json::from_value::<Rumor>(fixture["rumor"].clone())
    .unwrap()
    .into();
  let receiver = GiftWrapReceiver::new(setup()).unwrap();
  assert_eq!(receiver.ingest(event.clone()).await.unwrap(), event);
  assert!(!receiver.rumor_store().has_event(&rumor.id));
  let locked = rx::first_value_from(receiver.decryption_state())
    .await
    .unwrap();
  assert_eq!((locked.total, locked.locked, locked.pending), (1, 1, 0));
  let result = receiver
    .unlock(Some(&event), Default::default())
    .await
    .unwrap();
  assert_eq!(result, Some(rumor.clone()));
  assert_eq!(
    rx::first_value_from(receiver.gift_wraps()).await.unwrap(),
    std::slice::from_ref(&event)
  );
  assert_eq!(
    rx::first_value_from(receiver.rumors()).await.unwrap(),
    std::slice::from_ref(&rumor)
  );
  assert_eq!(
    receiver.get_rumor(&rumor.id).await.unwrap(),
    Some(rumor.clone())
  );
  assert_eq!(
    receiver.get_rumors(&[Filter::default()]).await.unwrap(),
    std::slice::from_ref(&rumor)
  );
  let unlocked = rx::first_value_from(receiver.decryption_state())
    .await
    .unwrap();
  assert_eq!(
    (
      unlocked.total,
      unlocked.locked,
      unlocked.unlocked,
      unlocked.pending
    ),
    (1, 0, 1, 0)
  );
  assert!(unlocked.errors.is_empty());
  let cached = receiver.event_store().get_cached_event(&event.id).unwrap();
  assert_eq!(get_gift_wrap_rumor(&cached), Some(rumor.clone()));
  assert!(!receiver.event_store().has_event(&rumor.id));
  assert!(
    !receiver
      .event_store()
      .has_event(&get_gift_wrap_seal(&cached).unwrap().id)
  );
  assert_eq!(receiver.read_next(Default::default()).await, Ok(None));
  assert_eq!(
    receiver
      .unlock(Some(&event), Default::default())
      .await
      .unwrap(),
    Some(rumor.clone())
  );
  receiver.rumor_store().remove(&rumor.id);
  assert_eq!(
    receiver
      .unlock(Some(&event), Default::default())
      .await
      .unwrap(),
    Some(rumor)
  );
}

#[derive(Clone, Default)]
struct DelayedRumorDatabase {
  rows: Arc<Mutex<Vec<Event>>>,
  unavailable: Arc<std::sync::atomic::AtomicBool>,
  writing: Arc<tokio::sync::Notify>,
  commit: Arc<tokio::sync::Notify>,
}

#[async_trait]
impl crate::store::AsyncEventDatabase for DelayedRumorDatabase {
  type Error = std::io::Error;
  async fn get_by_filters(&self, filters: &[Filter]) -> Result<Vec<Event>, Self::Error> {
    if self.unavailable.load(Ordering::SeqCst) {
      return Err(std::io::Error::other("database unavailable"));
    }
    Ok(
      self
        .rows
        .lock()
        .iter()
        .filter(|event| filters.iter().any(|filter| filter.matches(*event)))
        .cloned()
        .collect(),
    )
  }
  async fn transaction(&self, add: Option<&Event>, remove: &[String]) -> Result<(), Self::Error> {
    assert!(remove.is_empty());
    self.writing.notify_one();
    self.commit.notified().await;
    self.rows.lock().push(add.unwrap().clone());
    Ok(())
  }
}

#[tokio::test]
async fn async_rumor_destination_is_awaited_and_preserved_after_disposal() {
  let database = DelayedRumorDatabase::default();
  let store = AsyncRumorStore::with_database(Default::default(), database.clone())
    .await
    .unwrap();
  let options = GiftWrapReceiverOptions {
    async_rumor_store: Some(store.clone()),
    ..setup()
  };
  let receiver = GiftWrapReceiver::new(options).unwrap();
  let (event, rumor) = envelope(14).await;
  let job = tokio::spawn({
    let receiver = receiver.clone();
    async move { receiver.unlock(Some(&event), Default::default()).await }
  });
  timeout(Duration::from_secs(3), database.writing.notified())
    .await
    .unwrap();
  assert!(!job.is_finished());
  assert!(database.rows.lock().is_empty());
  database.commit.notify_one();
  assert_eq!(job.await.unwrap().unwrap(), Some(rumor.clone()));
  assert_eq!(*database.rows.lock(), std::slice::from_ref(&rumor));
  assert_eq!(
    receiver.get_rumor(&rumor.id).await.unwrap(),
    Some(rumor.clone())
  );
  assert_eq!(
    receiver.get_rumors(&[Filter::default()]).await.unwrap(),
    std::slice::from_ref(&rumor)
  );
  database.unavailable.store(true, Ordering::SeqCst);
  assert_eq!(
    receiver.get_rumor("missing").await,
    Err(MessageError::Storage)
  );
  assert_eq!(
    receiver.get_rumors(&[Filter::default()]).await,
    Err(MessageError::Storage)
  );
  let (second, _) = envelope(15).await;
  assert_eq!(
    receiver.unlock(Some(&second), Default::default()).await,
    Err(MessageError::Storage)
  );
  database.unavailable.store(false, Ordering::SeqCst);
  receiver.dispose();
  assert_eq!(store.get_event(&rumor.id).await.unwrap(), Some(rumor));
}

#[tokio::test]
async fn strict_addressing_and_store_verification_precede_all_signer_calls() {
  let receiver = GiftWrapReceiver::new(setup()).unwrap();
  let (event, _) = envelope(1313).await;
  let mut errors = subscribe(rx::latest(receiver.errors()));
  for mut invalid in [event.clone(), event.clone(), event.clone(), event.clone()]
    .into_iter()
    .enumerate()
  {
    match invalid.0 {
      0 => invalid.1.kind = 1,
      1 => invalid.1.tags = vec![vec!["p".into(), signer(1).public_key()]],
      2 => invalid
        .1
        .tags
        .push(vec!["p".into(), receiver.pubkey().into()]),
      _ => invalid.1.sig.clear(),
    }
    assert!(matches!(
      receiver.unlock(Some(&invalid.1), Default::default()).await,
      Err(MessageError::InvalidGiftWrap(_))
    ));
    let failure = errors.next().await.unwrap().failure.unwrap();
    assert_eq!(
      (failure.stage, failure.code, failure.retry),
      (Stage::Envelope, Code::InvalidEnvelope, Retry::Never)
    );
  }
  assert!(receiver.event_store().get_event(&event.id).is_none());
  let unverified = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    event_store: EventStore::unverified(),
    ..setup()
  })
  .unwrap();
  let mut unsigned = event;
  unsigned.sig.clear();
  assert!(
    unverified
      .unlock(Some(&unsigned), Default::default())
      .await
      .is_ok()
  );
}

#[tokio::test]
async fn cache_and_live_reads_snapshot_narrow_filters_while_explicit_unlock_allows_other_envelopes()
{
  let pool = Arc::<FakePool>::default();
  let mut opts = options(pool.clone());
  let mut filter = Filter {
    kinds: Some(vec![1]),
    since: Some(1),
    until: Some(2),
    limit: Some(1),
    search: Some("invite".into()),
    ..Default::default()
  };
  filter.tags.insert("#p".into(), vec!["foreign".into()]);
  filter.tags.insert("#k".into(), vec!["3313".into()]);
  opts.filter = filter;
  let requests = Arc::new(Mutex::new(Vec::new()));
  let captured = requests.clone();
  opts.cache_request = Some(Arc::new(move |filters| {
    captured.lock().push(filters);
    loaders::values(vec![CacheEmission::Release])
  }));
  let receiver = GiftWrapReceiver::new(opts).unwrap();
  let (mut invite, rumor) = envelope(3313).await;
  let seal = signer(22)
    .nip44_decrypt(&invite.pubkey, &invite.content)
    .await
    .unwrap();
  let owner = receiver.pubkey().to_owned();
  invite = signed(
    21,
    1059,
    unix_now(),
    &signer(21).nip44_encrypt(&owner, &seal).await.unwrap(),
    vec![
      vec!["p".into(), owner.clone()],
      vec!["k".into(), "3313".into()],
    ],
  )
  .await;
  let (excluded, other) = envelope(14).await;
  assert_eq!(receiver.read_next(Default::default()).await, Ok(None));
  receiver.ingest(excluded.clone()).await.unwrap();
  receiver.ingest(invite.clone()).await.unwrap();
  assert_eq!(
    receiver.read_next(Default::default()).await.unwrap(),
    Some(Read::Success {
      event: invite.clone(),
      rumor
    })
  );
  assert_eq!(receiver.read_next(Default::default()).await, Ok(None));
  assert_eq!(
    receiver
      .unlock(Some(&excluded), Default::default())
      .await
      .unwrap(),
    Some(other)
  );
  receiver.start().await.unwrap();
  eventually(|| !requests.lock().is_empty() && !pool.reads.lock().is_empty()).await;
  let mut expected = Filter {
    kinds: Some(vec![1059]),
    ..Default::default()
  };
  expected.tags.insert("#k".into(), vec!["3313".into()]);
  expected.tags.insert("#p".into(), vec![owner]);
  assert_eq!(*requests.lock(), [vec![expected.clone()]]);
  {
    let reads = pool.reads.lock();
    assert_eq!(reads[0].relays, ["wss://inbox.test/"]);
    assert!(reads[0].live);
    expected.since = reads[0].filters[0].since;
    assert!(expected.since.is_some());
    assert_eq!(reads[0].filters, [expected]);
  }
  receiver.event_store().add(envelope(4).await.0);
  assert_eq!(
    rx::first_value_from(receiver.gift_wraps()).await.unwrap(),
    [invite]
  );
  assert_eq!(
    rx::first_value_from(receiver.decryption_state())
      .await
      .unwrap()
      .total,
    1
  );
  receiver.stop();
}
#[derive(Default)]
struct TrackingSigner {
  calls: AtomicUsize,
  denied: Mutex<Option<SignerError>>,
  pause: usize,
  gate: tokio::sync::Notify,
  pause_identity: bool,
  identity_error: Option<SignerError>,
  panic_identity: bool,
  identities: AtomicUsize,
}

#[async_trait]
impl Signer for TrackingSigner {
  async fn sign_event(&self, draft: EventTemplate) -> Result<Event, SignerError> {
    signer(22).sign_event(draft).await
  }
  fn supports_nip44(&self) -> bool {
    true
  }
  async fn get_public_key(&self) -> Result<String, SignerError> {
    assert!(!self.panic_identity, "identity provider crashed");
    if let Some(error) = self.identity_error {
      return Err(error);
    }
    if self.identities.fetch_add(1, Ordering::SeqCst) == 0 && self.pause_identity {
      self.gate.notified().await;
    }
    Ok(signer(22).public_key())
  }
  async fn nip44_decrypt(&self, peer: &str, ciphertext: &str) -> Result<String, SignerError> {
    let index = self.calls.fetch_add(1, Ordering::SeqCst);
    if index < self.pause {
      self.gate.notified().await;
    }
    if let Some(error) = *self.denied.lock() {
      return Err(error);
    }
    signer(22).nip44_decrypt(peer, ciphertext).await
  }
}

impl TrackingSigner {
  fn count(&self) -> usize {
    self.calls.load(Ordering::SeqCst)
  }
  fn options(self: &Arc<Self>) -> GiftWrapReceiverOptions {
    GiftWrapReceiverOptions {
      signer: Some(self.clone()),
      ..setup()
    }
  }
}

#[derive(Default)]
struct Plaintexts {
  values: Mutex<HashMap<String, String>>,
  reads: Mutex<Vec<String>>,
  writes: AtomicUsize,
  broken: bool,
  hang: bool,
}
#[async_trait]
impl EncryptedContentCache for Plaintexts {
  async fn get_item(&self, key: &str) -> Result<Option<String>, ContentError> {
    self.reads.lock().push(key.to_owned());
    if self.hang {
      return std::future::pending().await;
    }
    if self.broken {
      return Err(ContentError::Storage("cache reader".into()));
    }
    Ok(self.values.lock().get(key).cloned())
  }
  async fn set_item(&self, key: &str, value: &str) -> Result<(), ContentError> {
    self.writes.fetch_add(1, Ordering::SeqCst);
    if self.broken {
      return Err(ContentError::Storage("cache writer".into()));
    }
    self.values.lock().insert(key.to_owned(), value.to_owned());
    Ok(())
  }
}

#[derive(Default)]
struct Checkpoints {
  rows: Mutex<Vec<Result<Value, MessageError>>>,
  lists: AtomicUsize,
  writes: Mutex<Vec<GiftWrapProcessingRecord>>,
  reject: Mutex<Option<Status>>,
  reject_stage: Option<Stage>,
  panic_processing: bool,
  gate_status: Option<Status>,
  gate: Arc<tokio::sync::Notify>,
  delayed: bool,
}
#[async_trait]
impl GiftWrapProcessingStore for Checkpoints {
  fn list(&self) -> BoxStream<Result<Value, MessageError>> {
    self.lists.fetch_add(1, Ordering::SeqCst);
    let rows = self.rows.lock().clone();
    let pending = self.delayed;
    let gate = self.gate.clone();
    Box::pin(async_stream::stream! {
      if pending{gate.notified().await;}
      for row in rows{yield row;}
    })
  }
  async fn set(&self, record: GiftWrapProcessingRecord) -> Result<(), MessageError> {
    let status = record.status;
    let first = {
      let mut writes = self.writes.lock();
      let first = !writes.iter().any(|write| write.status == status);
      writes.push(record.clone());
      first
    };
    if first && self.gate_status == Some(status) {
      self.gate.notified().await;
    }
    if status == Status::Processing {
      assert!(!self.panic_processing, "checkpoint writer crashed");
      if self.reject_stage == Some(record.stage) {
        return Err(MessageError::Storage);
      }
    }
    if self
      .reject
      .lock()
      .is_some_and(|rejected| rejected == status)
    {
      return Err(MessageError::Storage);
    }
    let mut rows = self.rows.lock();
    rows.retain(|row| {
      !row
        .as_ref()
        .is_ok_and(|value| value["eventId"] == record.event_id)
    });
    rows.push(Ok(json!(record)));
    Ok(())
  }
}

impl Checkpoints {
  fn options(self: &Arc<Self>) -> GiftWrapReceiverOptions {
    GiftWrapReceiverOptions {
      processing_store: Some(self.clone()),
      ..setup()
    }
  }
  fn put(&self, value: Value) {
    self.rows.lock().push(Ok(value));
  }
  fn last(&self) -> GiftWrapProcessingRecord {
    self.writes.lock().last().unwrap().clone()
  }
}

fn completed(event: &Event, rumor: &Event) -> Value {
  json!({"version":1,"eventId":event.id,"rumorId":rumor.id,"attempts":1,"stage":"checkpoint","status":"completed"})
}
fn failed(event: &Event, stage: Stage, retry: Retry) -> Value {
  json!({"version":1,"eventId":event.id,"attempts":1,"stage":stage,"status":"failed",
    "failure":{"eventId":event.id,"stage":stage,"attempts":1,"code":"decryption-failed","message":"prior attempt","retry":retry}})
}

#[tokio::test]
async fn checkpoint_restore_skips_invalid_rows_and_commits_all_pages_atomically() {
  let store = Arc::<Checkpoints>::default();
  let (event, rumor) = envelope(1).await;
  let (bad, _) = envelope(2).await;
  store.put(completed(&event, &rumor));
  store.rows.lock().push(Err(MessageError::Storage));
  let receiver = GiftWrapReceiver::new(store.options()).unwrap();
  receiver.ingest(event.clone()).await.unwrap();
  receiver.ingest(bad.clone()).await.unwrap();
  let mut errors = subscribe(rx::latest(receiver.errors()));
  assert_eq!(receiver.ready().await, Err(MessageError::Storage));
  assert_eq!(
    errors.next().await.unwrap().operation,
    GiftWrapOperation::Persistence
  );
  assert!(!receiver.core().progress.lock().completed(&event.id));
  store.rows.lock().clear();
  for invalid in [
    Value::Null,
    json!({"eventId":"malformed"}),
    json!({"eventId":event.id,"version":1,"attempts":0}),
  ] {
    store.put(invalid);
  }
  for (field, invalid) in [
    ("version", json!(2)),
    ("eventId", json!("bad")),
    ("attempts", json!(9007199254740992u64)),
    ("rumorId", json!("bad")),
    ("rumorId", Value::Null),
  ] {
    let mut row = completed(&event, &rumor);
    row[field] = invalid;
    store.put(row);
  }
  for (field, invalid) in [
    ("stage", json!("rumor")),
    ("attempts", json!(2)),
    ("eventId", json!(event.id)),
  ] {
    let mut row = failed(&bad, Stage::Wrap, Retry::Automatic);
    row["failure"][field] = invalid;
    store.put(row);
  }
  store.put(completed(&event, &rumor));
  store.put(failed(&bad, Stage::Wrap, Retry::Automatic));
  receiver.ready().await.unwrap();
  assert_eq!(
    errors.next().await.unwrap().error,
    MessageError::InvalidData
  );
  assert!(receiver.core().progress.lock().completed(&event.id));
  assert_eq!(store.lists.load(Ordering::SeqCst), 2);
  assert_eq!(receiver.read_next(Default::default()).await, Ok(None));
  let failure = rx::first_value_from(receiver.decryption_state())
    .await
    .unwrap()
    .errors[&bad.id]
    .clone();
  assert_eq!(failure.retry, Retry::Manual);
  assert_eq!(
    failure.cause,
    MessageError::Persisted("prior attempt".into())
  );
  assert_eq!(
    receiver.retry(&bad.id, Default::default()).await.unwrap(),
    Read::Success {
      event: bad.clone(),
      rumor: receiver.get_rumors(&[Filter::default()]).await.unwrap()[0].clone()
    }
  );
  assert_eq!(store.last().attempts, 2);
  assert_eq!(store.last().status, Status::Completed);
  assert!(
    rx::first_value_from(receiver.decryption_state())
      .await
      .unwrap()
      .errors
      .is_empty()
  );
}

#[tokio::test]
async fn shared_restoration_gates_manual_and_background_processing_before_the_final_page() {
  let store = Arc::new(Checkpoints {
    delayed: true,
    ..Default::default()
  });
  let (event, rumor) = envelope(9).await;
  store.put(completed(&event, &rumor));
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    auto_unlock: true,
    ..store.options()
  })
  .unwrap();
  receiver.ingest(event.clone()).await.unwrap();
  let mut results = subscribe(incoming(receiver.receive()));
  let read = receiver.read_next(Default::default());
  tokio::pin!(read);
  assert!(read.as_mut().now_or_never().is_none());
  eventually(|| store.lists.load(Ordering::SeqCst) == 1).await;
  assert!(store.writes.lock().is_empty());
  store.gate.notify_one();
  assert_eq!(read.await, Ok(None));
  assert_eq!(store.lists.load(Ordering::SeqCst), 1);
  assert!(results.next().now_or_never().is_none());
  receiver.event_store().remove(&event.id);
  receiver.ingest(event).await.unwrap();
  assert_eq!(receiver.read_next(Default::default()).await, Ok(None));
  assert!(store.writes.lock().is_empty());
}

#[tokio::test]
async fn successful_results_wait_for_the_final_checkpoint_and_survive_plaintext_eviction() {
  let store = Arc::new(Checkpoints {
    gate_status: Some(Status::Completed),
    ..Default::default()
  });
  let destination = RumorStore::new();
  let opts = GiftWrapReceiverOptions {
    rumor_store: Some(destination.clone()),
    ..store.options()
  };
  let receiver = GiftWrapReceiver::new(opts).unwrap();
  let (event, rumor) = envelope(7).await;
  let mut results = subscribe(incoming(receiver.receive()));
  let job = tokio::spawn({
    let receiver = receiver.clone();
    let event = event.clone();
    async move { receiver.unlock(Some(&event), Default::default()).await }
  });
  eventually(|| {
    store
      .writes
      .lock()
      .last()
      .is_some_and(|row| row.status == Status::Completed)
  })
  .await;
  assert!(destination.has_event(&rumor.id));
  assert!(!job.is_finished());
  assert!(results.next().now_or_never().is_none());
  store.gate.notify_one();
  assert_eq!(job.await.unwrap().unwrap(), Some(rumor.clone()));
  assert_eq!(
    next_result(&mut results).await,
    Read::Success {
      event: event.clone(),
      rumor: rumor.clone()
    }
  );
  assert_eq!(
    store
      .writes
      .lock()
      .iter()
      .map(|record| record.stage)
      .collect::<Vec<_>>(),
    [Stage::Wrap, Stage::Seal, Stage::Storage, Stage::Checkpoint]
  );
  receiver.dispose();
  let unlocked = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    rumor_store: Some(destination),
    signer: None,
    ..store.options()
  })
  .unwrap();
  assert_eq!(
    unlocked
      .unlock(Some(&event), Default::default())
      .await
      .unwrap(),
    Some(rumor)
  );
  assert_eq!(store.writes.lock().len(), 4);
}

#[tokio::test]
async fn checkpoint_failure_after_storage_reloads_without_new_decryptions_or_writes_to_the_destination()
 {
  let store = Arc::<Checkpoints>::default();
  *store.reject.lock() = Some(Status::Completed);
  let rumors = RumorStore::new();
  let (event, rumor) = envelope(14).await;
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    rumor_store: Some(rumors.clone()),
    ..store.options()
  })
  .unwrap();
  assert_eq!(
    receiver.unlock(Some(&event), Default::default()).await,
    Err(MessageError::Storage)
  );
  let last = store.last();
  assert_eq!(last.status, Status::Failed);
  assert_eq!(last.rumor_id.as_ref(), Some(&rumor.id));
  assert_eq!(last.failure.unwrap().code, Code::PersistenceFailed);
  receiver.dispose();
  *store.reject.lock() = None;
  let recovered = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    signer: None,
    rumor_store: Some(rumors.clone()),
    ..store.options()
  })
  .unwrap();
  recovered.ingest(event.clone()).await.unwrap();
  let mut changes = rumors.changes();
  assert_eq!(
    recovered
      .retry(&event.id, Default::default())
      .await
      .unwrap(),
    Read::Success {
      event: event.clone(),
      rumor
    }
  );
  assert!(changes.next().now_or_never().is_none());
  assert_eq!(store.last().status, Status::Completed);
  assert_eq!(store.last().attempts, 2);
}

#[tokio::test]
async fn timeout_preserves_checkpoint_order_even_if_the_database_settles_after_the_reader() {
  let store = Arc::new(Checkpoints {
    gate_status: Some(Status::Processing),
    ..Default::default()
  });
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    timeout: Duration::from_millis(10),
    ..store.options()
  })
  .unwrap();
  let (event, _) = envelope(19).await;
  let mut errors = subscribe(rx::latest(receiver.errors()));
  assert_eq!(
    receiver.unlock(Some(&event), Default::default()).await,
    Err(MessageError::Timeout)
  );
  let failure = errors.next().await.unwrap();
  assert_eq!(failure.operation, GiftWrapOperation::Persistence);
  assert_eq!(store.writes.lock().len(), 1);
  store.gate.notify_one();
  eventually(|| store.writes.lock().len() == 2).await;
  assert_eq!(store.last().status, Status::Failed);
  assert_eq!(store.last().failure.unwrap().code, Code::PersistenceFailed);
}

#[tokio::test]
async fn stopping_during_failure_checkpoint_prevents_late_failure_publication() {
  let store = Arc::new(Checkpoints {
    gate_status: Some(Status::Failed),
    ..Default::default()
  });
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    signer: None,
    ..store.options()
  })
  .unwrap();
  let (event, _) = envelope(3).await;
  let mut errors = subscribe(rx::latest(receiver.errors()));
  let job = tokio::spawn({
    let receiver = receiver.clone();
    async move { receiver.unlock(Some(&event), Default::default()).await }
  });
  eventually(|| {
    store
      .writes
      .lock()
      .last()
      .is_some_and(|row| row.status == Status::Failed)
  })
  .await;
  receiver.stop();
  store.gate.notify_one();
  assert_eq!(job.await.unwrap(), Err(MessageError::Cancelled));
  assert!(errors.next().now_or_never().is_none());
}
#[tokio::test]
async fn pull_iterators_skip_nonmatches_and_pace_failures_and_manual_retries() {
  let tracker = Arc::<TrackingSigner>::default();
  *tracker.denied.lock() = Some(SignerError::Rejected);
  let mut opts = tracker.options();
  opts.retry_policy.max_attempts = 3;
  opts.retry_policy.delay = Duration::ZERO;
  let receiver = GiftWrapReceiver::new(opts).unwrap();
  let (first, _) = envelope(1).await;
  let (second, _) = envelope(2).await;
  receiver.ingest(first).await.unwrap();
  receiver.ingest(second).await.unwrap();
  let mut pulls = receiver.read_inbox(Default::default());
  assert_eq!(tracker.count(), 0);
  for count in 1..=2 {
    let Read::Failed { failure, .. } = next_result(&mut pulls).await else {
      panic!("expected rejection")
    };
    assert_eq!(
      (failure.stage, failure.code, failure.retry),
      (Stage::Wrap, Code::SignerRejected, Retry::Manual)
    );
    assert_eq!(tracker.count(), count);
    tokio::task::yield_now().await;
    assert_eq!(tracker.count(), count);
  }
  assert!(pulls.next().await.is_none());
  *tracker.denied.lock() = None;
  let mut retries = receiver.retry_failed(Default::default());
  assert_eq!(tracker.count(), 2);
  assert!(matches!(
    next_result(&mut retries).await,
    Read::Success { .. }
  ));
  assert_eq!(tracker.count(), 4);
  drop(retries);
  let state = rx::first_value_from(receiver.decryption_state())
    .await
    .unwrap();
  assert_eq!((state.total, state.unlocked, state.errors.len()), (2, 1, 1));
  assert_eq!(
    receiver.retry("missing", Default::default()).await,
    Err(MessageError::NotLoaded)
  );
  let mut retries = receiver.retry_failed(Default::default());
  assert!(matches!(
    next_result(&mut retries).await,
    Read::Success { .. }
  ));
  assert!(retries.next().await.is_none());
  assert_eq!(
    receiver.read_next(cancelled()).await,
    Err(MessageError::Cancelled)
  );
  assert_eq!(
    receiver.read_inbox(cancelled()).next().await,
    Some(Err(MessageError::Cancelled))
  );
  assert_eq!(
    receiver.retry_failed(cancelled()).next().await,
    Some(Err(MessageError::Cancelled))
  );
}

#[tokio::test]
async fn untrusted_decrypted_layers_never_enter_the_rumor_store() {
  let receiver = GiftWrapReceiver::new(setup()).unwrap();
  let pk = receiver.pubkey().to_owned();
  for (text, stage, code) in [
    ("not a seal", Stage::Seal, Code::InvalidSeal),
    ("{}", Stage::Rumor, Code::InvalidRumor),
  ] {
    let plaintext = if stage == Stage::Seal {
      text.to_owned()
    } else {
      let inner = signer(21).nip44_encrypt(&pk, text).await.unwrap();
      serde_json::to_string(&signed(21, 13, unix_now(), &inner, vec![]).await).unwrap()
    };
    let cipher = signer(20).nip44_encrypt(&pk, &plaintext).await.unwrap();
    let event = signed(
      20,
      1059,
      unix_now(),
      &cipher,
      vec![vec!["p".into(), pk.clone()]],
    )
    .await;
    receiver.ingest(event.clone()).await.unwrap();
    let Read::Failed { failure, .. } = receiver
      .read_next(Default::default())
      .await
      .unwrap()
      .unwrap()
    else {
      panic!("accepted malformed layer")
    };
    assert_eq!(
      (failure.code, failure.stage, failure.retry),
      (code, stage, Retry::Never)
    );
  }
  assert!(
    receiver
      .get_rumors(&[Filter::default()])
      .await
      .unwrap()
      .is_empty()
  );
}

#[tokio::test]
async fn bulk_unlock_survives_bad_ciphertext_and_does_not_repeat_existing_failures() {
  let tracker = Arc::<TrackingSigner>::default();
  let receiver = GiftWrapReceiver::new(tracker.options()).unwrap();
  let (good, rumor) = envelope(1).await;
  let broken = signed(
    21,
    1059,
    unix_now(),
    "broken",
    vec![vec!["p".into(), receiver.pubkey().to_owned()]],
  )
  .await;
  receiver.ingest(broken.clone()).await.unwrap();
  receiver.ingest(good).await.unwrap();
  assert_eq!(receiver.unlock(None, Default::default()).await, Ok(None));
  assert_eq!(tracker.count(), 3);
  assert_eq!(receiver.get_rumor(&rumor.id).await.unwrap(), Some(rumor));
  let state = rx::first_value_from(receiver.decryption_state())
    .await
    .unwrap();
  assert_eq!(state.errors[&broken.id].code, Code::DecryptionFailed);
  assert_eq!(receiver.unlock(None, Default::default()).await, Ok(None));
  assert_eq!(tracker.count(), 3);
}

#[tokio::test]
async fn signer_identity_is_checked_and_external_plaintext_repairs_a_prior_failure() {
  for (signer_option, code) in [
    (None, Code::SignerUnavailable),
    (Some(signer(19) as Arc<dyn Signer>), Code::SignerMismatch),
  ] {
    let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
      signer: signer_option,
      ..setup()
    })
    .unwrap();
    let (event, rumor) = envelope(17).await;
    receiver.ingest(event.clone()).await.unwrap();
    let mut results = subscribe(incoming(receiver.receive()));
    let first = receiver
      .read_next(Default::default())
      .await
      .unwrap()
      .unwrap();
    let Read::Failed { ref failure, .. } = first else {
      panic!("unexpected signer success")
    };
    assert_eq!((failure.code, failure.retry), (code, Retry::Manual));
    assert_eq!(next_result(&mut results).await, first);
    let mut cached = receiver.event_store().get_cached_event(&event.id).unwrap();
    unlock_gift_wrap(&mut cached, signer(22).as_ref())
      .await
      .unwrap();
    receiver.event_store().update_cached_event(cached);
    assert_eq!(
      next_result(&mut results).await,
      Read::Success { event, rumor }
    );
    assert!(results.next().now_or_never().is_none());
    assert!(
      rx::first_value_from(receiver.decryption_state())
        .await
        .unwrap()
        .errors
        .is_empty()
    );
  }
}

#[tokio::test]
async fn completed_and_failed_envelopes_restore_plaintext_independently_of_durable_progress() {
  let cache = Arc::<Plaintexts>::default();
  let first = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    decryption_cache: Some(cache.clone()),
    ..setup()
  })
  .unwrap();
  let (event, rumor) = envelope(1).await;
  assert_eq!(
    first
      .unlock(Some(&event), Default::default())
      .await
      .unwrap(),
    Some(rumor.clone())
  );
  assert_eq!(cache.writes.load(Ordering::SeqCst), 2);
  first.dispose();
  for stage in [
    None,
    Some(Stage::Wrap),
    Some(Stage::Seal),
    Some(Stage::Storage),
    Some(Stage::Checkpoint),
  ] {
    let checkpoints = Arc::<Checkpoints>::default();
    match stage {
      Some(Stage::Checkpoint) => checkpoints.put(completed(&event, &rumor)),
      Some(stage) => checkpoints.put(failed(&event, stage, Retry::Manual)),
      None => {}
    }
    let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
      decryption_cache: Some(cache.clone()),
      signer: None,
      ..checkpoints.options()
    })
    .unwrap();
    receiver.ingest(event.clone()).await.unwrap();
    let mut results = subscribe(incoming(receiver.receive()));
    eventually(|| {
      receiver
        .event_store()
        .get_cached_event(&event.id)
        .as_ref()
        .is_some_and(is_gift_wrap_unlocked)
    })
    .await;
    if matches!(stage, Some(Stage::Storage | Stage::Checkpoint)) {
      assert!(checkpoints.writes.lock().is_empty());
      assert!(results.next().now_or_never().is_none());
    } else {
      assert_eq!(
        next_result(&mut results).await,
        Read::Success {
          event: event.clone(),
          rumor: rumor.clone()
        }
      );
      assert_eq!(checkpoints.last().status, Status::Completed);
    }
    assert_eq!(cache.writes.load(Ordering::SeqCst), 2);
  }
}

#[tokio::test]
async fn cache_misses_are_passive_and_cache_failures_are_reported_without_hiding_success() {
  let (event, rumor) = envelope(1).await;
  for hang in [false, true] {
    let checkpoints = Arc::<Checkpoints>::default();
    let cache = Arc::new(Plaintexts {
      broken: !hang,
      hang,
      ..Default::default()
    });
    let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
      decryption_cache: Some(cache.clone()),
      timeout: Duration::from_millis(40),
      ..checkpoints.options()
    })
    .unwrap();
    let mut errors = subscribe(rx::latest(receiver.errors()));
    let mut outcomes = subscribe(incoming(receiver.receive()));
    receiver.ingest(event.clone()).await.unwrap();
    let error = timeout(Duration::from_secs(3), errors.next())
      .await
      .unwrap()
      .unwrap();
    assert_eq!(error.operation, GiftWrapOperation::Cache);
    assert_eq!(error.event_id.as_ref(), Some(&event.id));
    if hang {
      assert_eq!(error.error, MessageError::Timeout);
    }
    assert!(checkpoints.writes.lock().is_empty());
    assert!(outcomes.next().now_or_never().is_none());
    assert_eq!(
      receiver
        .unlock(Some(&event), Default::default())
        .await
        .unwrap(),
      Some(rumor.clone())
    );
    assert_eq!(checkpoints.last().attempts, 1);
    assert_eq!(
      next_result(&mut outcomes).await,
      Read::Success {
        event: event.clone(),
        rumor: rumor.clone()
      }
    );
  }
}

#[tokio::test]
async fn wraps_sharing_a_seal_and_concurrent_readers_share_each_decryption() {
  let tracker = Arc::new(TrackingSigner {
    pause: 1,
    ..Default::default()
  });
  let cache = Arc::<Plaintexts>::default();
  let (event, rumor) = envelope(1).await;
  let seal = signer(22)
    .nip44_decrypt(&event.pubkey, &event.content)
    .await
    .unwrap();
  let signed_seal: Event = serde_json::from_str(&seal).unwrap();
  let other = wrap_seal(&signed_seal, &signer(22).public_key(), Default::default())
    .await
    .unwrap();
  assert!(get_encrypted_content(&other).is_some());
  let other = other.into_event();
  for wrap in [&event, &other] {
    cache.values.lock().insert(wrap.id.clone(), seal.clone());
  }
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    decryption_cache: Some(cache.clone()),
    ..tracker.options()
  })
  .unwrap();
  let first = receiver.unlock(Some(&event), Default::default());
  let second = receiver.unlock(Some(&event), Default::default());
  let third = receiver.unlock(Some(&other), Default::default());
  let release = async {
    eventually(|| tracker.count() > 0).await;
    assert_eq!(tracker.count(), 1);
    assert_eq!(
      cache
        .reads
        .lock()
        .iter()
        .filter(|id| **id == signed_seal.id)
        .count(),
      1
    );
    tracker.gate.notify_one();
  };
  let (a, b, c, ()) = tokio::join!(biased;first,second,third,release);
  for result in [a, b, c] {
    assert_eq!(result.unwrap(), Some(rumor.clone()));
  }
  assert_eq!(tracker.count(), 1);
}

#[tokio::test]
async fn cancellation_holds_the_physical_signer_slot_and_drops_the_abandoned_seal() {
  let tracker = Arc::new(TrackingSigner {
    pause: 1,
    ..Default::default()
  });
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    decryption_concurrency: 1,
    ..tracker.options()
  })
  .unwrap();
  let (first, _) = envelope(1).await;
  let (second, rumor) = envelope(2).await;
  let options = GiftWrapOperationOptions::default();
  let signal = options.signal.clone();
  let abandoned = receiver.unlock(Some(&first), options);
  tokio::pin!(abandoned);
  assert!(abandoned.as_mut().now_or_never().is_none());
  eventually(|| tracker.count() == 1).await;
  let state = rx::first_value_from(receiver.decryption_state())
    .await
    .unwrap();
  assert_eq!(state.pending, 1);
  signal.cancel();
  assert_eq!(abandoned.await, Err(MessageError::Cancelled));
  let next = receiver.unlock(Some(&second), Default::default());
  tokio::pin!(next);
  assert!(next.as_mut().now_or_never().is_none());
  assert_eq!(tracker.count(), 1);
  tracker.gate.notify_one();
  assert_eq!(next.await.unwrap(), Some(rumor));
  assert_eq!(tracker.count(), 3);
  let state = rx::first_value_from(receiver.decryption_state())
    .await
    .unwrap();
  assert_eq!(state.pending, 0);
  assert!(state.errors.is_empty());
}

#[tokio::test]
async fn timeout_releases_readers_but_an_unresolved_signer_remains_serialized() {
  let tracker = Arc::new(TrackingSigner {
    pause: 1,
    ..Default::default()
  });
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    decryption_concurrency: 1,
    decryption_timeout: Duration::from_millis(250),
    ..tracker.options()
  })
  .unwrap();
  let (first, _) = envelope(1).await;
  let (second, rumor) = envelope(2).await;
  assert_eq!(
    receiver.unlock(Some(&first), Default::default()).await,
    Err(MessageError::Timeout)
  );
  let state = rx::first_value_from(receiver.decryption_state())
    .await
    .unwrap();
  assert_eq!(state.errors[&first.id].code, Code::Timeout);
  let next = receiver.unlock(Some(&second), Default::default());
  tokio::pin!(next);
  assert!(next.as_mut().now_or_never().is_none());
  assert_eq!(tracker.count(), 1);
  tracker.gate.notify_one();
  assert_eq!(next.await.unwrap(), Some(rumor));
  assert_eq!(tracker.count(), 3);
}

#[tokio::test]
async fn aborting_identity_lookup_releases_the_pull_reservation_without_decrypting() {
  let tracker = Arc::new(TrackingSigner {
    pause_identity: true,
    ..Default::default()
  });
  let receiver = GiftWrapReceiver::new(tracker.options()).unwrap();
  let (event, rumor) = envelope(77).await;
  receiver.ingest(event.clone()).await.unwrap();
  let options = GiftWrapOperationOptions::default();
  let signal = options.signal.clone();
  let reading = receiver.read_next(options);
  tokio::pin!(reading);
  assert!(reading.as_mut().now_or_never().is_none());
  eventually(|| tracker.identities.load(Ordering::SeqCst) > 0).await;
  assert_eq!(receiver.read_next(Default::default()).await, Ok(None));
  signal.cancel();
  assert_eq!(reading.await, Err(MessageError::Cancelled));
  tracker.gate.notify_one();
  assert_eq!(
    receiver.read_next(Default::default()).await.unwrap(),
    Some(Read::Success { event, rumor })
  );
  assert_eq!(tracker.count(), 2);
}
#[tokio::test]
async fn read_relays_follow_advertisements_and_update_only_changed_live_subscriptions() {
  let pool = Arc::<FakePool>::default();
  let mut extras = Subject::shared();
  let mut opts = options(pool.clone());
  opts.relays = None;
  opts.fallback_relays = vec!["wss://fallback.test".into()];
  opts.extra_stream = Some(extras.clone().into_cloneable_boxed());
  let receiver = GiftWrapReceiver::new(opts).unwrap();
  let mut selected = rx::latest(receiver.relays());
  let mut read = rx::latest(receiver.read_relays());
  assert_eq!(selected.next().await.unwrap(), ["wss://fallback.test/"]);
  assert_eq!(read.next().await.unwrap(), ["wss://fallback.test/"]);
  receiver.start().await.unwrap();
  eventually(|| pool.updates.receiver_count() == 1).await;
  assert!(
    extras
      .on_next(vec!["wss://extra.test".into()])
      .is_continue()
  );
  assert_eq!(
    read.next().await.unwrap(),
    ["wss://extra.test/", "wss://fallback.test/"]
  );
  eventually(|| pool.updates.receiver_count() == 2).await;
  assert!(
    extras
      .on_next(vec![
        "wss://extra.test/".into(),
        "wss://fallback.test".into(),
        "wss://extra.test".into(),
      ])
      .is_continue()
  );
  assert_eq!(pool.reads.lock().len(), 2);
  assert!(read.next().now_or_never().is_none());
  assert!(extras.on_next(vec![]).is_continue());
  eventually(|| pool.updates.receiver_count() == 1).await;
  receiver.event_store().add(
    signed(
      22,
      10050,
      unix_now(),
      "",
      vec![vec!["relay".into(), "wss://advertised.test".into()]],
    )
    .await,
  );
  assert_eq!(selected.next().await.unwrap(), ["wss://advertised.test/"]);
  eventually(|| pool.reads.lock().len() == 3 && pool.updates.receiver_count() == 1).await;
  assert_eq!(pool.reads.lock()[2].relays, ["wss://advertised.test/"]);
  receiver.stop();
  eventually(|| pool.updates.receiver_count() == 0).await;
  let explicit = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    relay_stream: Some(rx::of(vec!["wss://configured.test".into()])),
    extra_stream: Some(rx::empty()),
    ..setup()
  })
  .unwrap();
  assert_eq!(
    rx::first_value_from(explicit.read_relays()).await.unwrap(),
    ["wss://configured.test/"]
  );
}

#[tokio::test]
async fn watch_is_cold_shares_processing_and_restarts_with_independent_explicit_ownership() {
  let pool = Arc::<FakePool>::default();
  let receiver = GiftWrapReceiver::new(options(pool.clone())).unwrap();
  let mut lifecycle = rx::latest(receiver.lifecycle());
  assert_eq!(lifecycle.next().await, Some(MessageLifecycle::Idle));
  let mut permissions = rx::latest(receiver.auto_unlock());
  assert_eq!(permissions.next().await, Some(false));
  let mut processing = subscribe(incoming(receiver.receive()));
  let watch = receiver.watch();
  assert!(pool.reads.lock().is_empty());
  let mut watch = subscribe(incoming(watch));
  receiver.start().await.unwrap();
  receiver.start().await.unwrap();
  assert_eq!(lifecycle.next().await, Some(MessageLifecycle::Running));
  eventually(|| pool.updates.receiver_count() == 1).await;
  let (event, rumor) = envelope(1).await;
  pool.updates.send(event.clone()).unwrap();
  eventually(|| receiver.event_store().has_event(&event.id)).await;
  assert!(!receiver.rumor_store().has_event(&rumor.id));
  receiver.set_auto_unlock(true).unwrap();
  assert!(receiver.auto_unlock_enabled());
  assert_eq!(permissions.next().await, Some(true));
  let result = Read::Success { event, rumor };
  assert_eq!(next_result(&mut watch).await, result);
  assert_eq!(next_result(&mut processing).await, result);
  drop(watch);
  assert_eq!(pool.updates.receiver_count(), 1);
  receiver.stop();
  assert_eq!(lifecycle.next().await, Some(MessageLifecycle::Idle));
  eventually(|| pool.updates.receiver_count() == 0).await;
  assert_eq!(processing.next().await, None);
  receiver.start().await.unwrap();
  eventually(|| pool.updates.receiver_count() == 1).await;
  receiver.dispose();
  assert!(receiver.is_disposed());
  eventually(|| pool.updates.receiver_count() == 0).await;
  while let Some(state) = lifecycle.next().await {
    if state == MessageLifecycle::Disposed {
      break;
    }
  }
  assert!(lifecycle.next().await.is_none());
  assert_eq!(receiver.set_auto_unlock(false), Err(MessageError::Disposed));
  assert_eq!(receiver.start().await, Err(MessageError::Disposed));
  assert_eq!(
    incoming(receiver.receive()).next().await,
    Some(Err(MessageError::Disposed))
  );
  assert_eq!(
    incoming(receiver.watch()).next().await,
    Some(Err(MessageError::Disposed))
  );
  assert_eq!(receiver.ready().await, Err(MessageError::Disposed));
}

#[tokio::test]
async fn receive_releases_observation_on_unsubscribe_and_rescans_store_on_resubscribe() {
  let pool = Arc::<FakePool>::default();
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    auto_unlock: true,
    ..options(pool.clone())
  })
  .unwrap();
  let (first, rumor) = envelope(1).await;
  receiver.event_store().add(first.clone());
  let mut results = subscribe(incoming(receiver.receive()));
  assert_eq!(
    next_result(&mut results).await,
    Read::Success {
      event: first,
      rumor
    }
  );
  drop(results);
  tokio::task::yield_now().await;
  let (second, rumor) = envelope(2).await;
  receiver.event_store().add(second.clone());
  for _ in 0..10 {
    tokio::task::yield_now().await;
  }
  assert!(!receiver.rumor_store().has_event(&rumor.id));
  let mut results = subscribe(incoming(receiver.receive()));
  assert_eq!(
    next_result(&mut results).await,
    Read::Success {
      event: second,
      rumor
    }
  );
  assert!(pool.reads.lock().is_empty());
  receiver.event_store().dispose();
  tokio::task::yield_now().await;
}

#[tokio::test]
async fn relay_and_cache_errors_are_nonterminal_while_other_sources_keep_receiving() {
  let pool = Arc::<FakePool>::default();
  pool.failures.lock().push_back(MessageError::Relay);
  let opts = GiftWrapReceiverOptions {
    auto_unlock: true,
    cache_request: Some(Arc::new(|_| rx::throw_error(LoaderError::Timeout))),
    ..options(pool)
  };
  let receiver = GiftWrapReceiver::new(opts).unwrap();
  let mut errors = subscribe(rx::bounded(receiver.errors(), Capacity::new(8).unwrap()));
  let mut results = subscribe(incoming(receiver.watch()));
  let mut observed = vec![];
  for _ in 0..2 {
    observed.push(
      timeout(Duration::from_secs(3), errors.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .operation,
    );
  }
  assert!(observed.contains(&GiftWrapOperation::Read));
  assert!(observed.contains(&GiftWrapOperation::Cache));
  let (event, rumor) = envelope(5).await;
  receiver.ingest(event.clone()).await.unwrap();
  assert_eq!(
    next_result(&mut results).await,
    Read::Success { event, rumor }
  );
}

#[tokio::test]
async fn sync_defers_cache_and_relay_requests_preserving_inclusive_envelope_bounds() {
  let pool = Arc::<FakePool>::default();
  let captures = Arc::new(Mutex::new(Vec::new()));
  let captured = captures.clone();
  let (event, _) = envelope(1313).await;
  let cached = event.clone();
  let opts = GiftWrapReceiverOptions {
    extra_relays: vec!["wss://extra.test".into()],
    cache_request: Some(Arc::new(move |filters| {
      captured.lock().push(filters);
      loaders::values(vec![CacheEmission::Event(cached.clone())])
    })),
    ..options(pool.clone())
  };
  let receiver = GiftWrapReceiver::new(opts).unwrap();
  let history = GiftWrapHistoryOptions {
    since: Some(event.created_at),
    until: Some(event.created_at + 1),
    ..Default::default()
  };
  let cold = receiver.sync(history.clone());
  assert!(pool.reads.lock().is_empty());
  assert!(captures.lock().is_empty());
  let result = timeout(
    Duration::from_secs(5),
    receiver.load_history(history.clone()),
  )
  .await
  .unwrap()
  .unwrap();
  assert!(result.done);
  assert_eq!(result.relays.len(), 2);
  assert_eq!(
    rx::first_value_from(receiver.lifecycle()).await.unwrap(),
    MessageLifecycle::Idle
  );
  assert!(receiver.event_store().has_event(&event.id));
  {
    let calls = captures.lock();
    assert_eq!(calls.len(), 1);
    let query = &calls[0][0];
    assert_eq!((query.since, query.until), (history.since, history.until));
    assert_eq!(query.kinds, Some(vec![1059]));
    assert_eq!(query.tags["#p"], [receiver.pubkey()]);
  }
  assert!(
    pool
      .reads
      .lock()
      .iter()
      .all(|read| !read.live && read.filters[0].tags["#p"] == [receiver.pubkey()])
  );
  let mut progress = incoming(cold);
  assert!(progress.next().await.unwrap().is_ok());
  receiver.stop();
  drop(progress);
  let signal = cancelled().signal;
  assert_eq!(
    receiver
      .load_history(GiftWrapHistoryOptions { signal, ..history })
      .await,
    Err(MessageError::Cancelled)
  );
  receiver.dispose();
  assert_eq!(
    receiver.load_history(Default::default()).await,
    Err(MessageError::Disposed)
  );
}

#[tokio::test]
async fn manual_and_automatic_auth_requests_are_scoped_to_the_fixed_account() {
  let mut opts = setup();
  opts.auto_auth = true;
  let invoked = Arc::new(AtomicUsize::new(0));
  let calls = invoked.clone();
  opts.auth_options.on_auth_required = Some(Arc::new(move |_| {
    calls.fetch_add(1, Ordering::SeqCst);
    Box::pin(async { Ok(()) })
  }));
  let receiver = GiftWrapReceiver::new(opts).unwrap();
  let url = "wss://auth.test/";
  let context = RelayAuthContext {
    relay: None,
    url: url.into(),
    challenge: None,
    request: ClientMessage::Req {
      id: "a".into(),
      filters: vec![],
    },
    requirement: AuthRequirement::Any,
    missing_pubkeys: None,
    reason: "auth".into(),
    signal: CancellationToken::new(),
  };
  let auth = receiver.auth_options();
  assert_eq!(
    auth.wait_for_auth,
    AuthRequirement::Pubkeys(vec![receiver.pubkey().into()])
  );
  let mut messages = rx::latest(receiver.auth_requests());
  assert!(messages.next().await.unwrap().is_empty());
  let mut errors = subscribe(rx::latest(receiver.errors()));
  let auth = auth.on_auth_required.unwrap();
  let signal = context.signal.clone();
  let (result, ()) = tokio::join!(biased;auth(context),async{
    assert!(receiver.has_auth_request(url));
    assert_eq!(receiver.current_auth_requests().len(),1);
    assert_eq!(receiver.authenticate(url).await,Err(MessageError::NoAuthRequest));
    assert_eq!(receiver.authenticate_all().await.unwrap().len(),1);
    signal.cancel();
  });
  assert!(result.is_ok());
  assert_eq!(invoked.load(Ordering::SeqCst), 1);
  assert!(!receiver.has_auth_request(url));
  assert_eq!(
    errors.next().await.unwrap().operation,
    GiftWrapOperation::Read
  );
  receiver.dispose();
  assert_eq!(
    receiver.authenticate(url).await,
    Err(MessageError::Disposed)
  );
  assert_eq!(
    receiver.authenticate_all().await,
    Err(MessageError::Disposed)
  );
}
#[tokio::test]
async fn retry_budget_backoff_and_explicit_rejection_classification_are_preserved() {
  let tracker = Arc::<TrackingSigner>::default();
  *tracker.denied.lock() = Some(SignerError::Decryption);
  let checkpoints = Arc::<Checkpoints>::default();
  let policy = GiftWrapRetryPolicy {
    max_attempts: 3,
    delay: Duration::from_millis(20),
    max_delay: Duration::from_millis(30),
    classify: Some(Arc::new(|_| {
      GiftWrapSignerFailure::DecryptionFailed(Retry::Automatic)
    })),
  };
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    processing_store: Some(checkpoints.clone()),
    retry_policy: policy.clone(),
    ..tracker.options()
  })
  .unwrap();
  let (event, _) = envelope(1).await;
  let mut errors = subscribe(rx::bounded(receiver.errors(), Capacity::new(8).unwrap()));
  assert!(
    receiver
      .unlock(Some(&event), Default::default())
      .await
      .is_err()
  );
  for attempts in 1..=3 {
    let failure = timeout(Duration::from_secs(3), errors.next())
      .await
      .unwrap()
      .unwrap()
      .unwrap()
      .failure
      .unwrap();
    assert_eq!(failure.attempts, attempts);
    assert_eq!(failure.code, Code::DecryptionFailed);
    assert_eq!(
      failure.retry,
      if attempts == 3 {
        Retry::Manual
      } else {
        Retry::Automatic
      }
    );
  }
  assert_eq!(tracker.count(), 3);
  assert_eq!(checkpoints.last().retry_at, None);
  assert!(
    checkpoints
      .writes
      .lock()
      .iter()
      .any(|row| row.retry_at.is_some())
  );
  let mut opts = tracker.options();
  opts.retry_policy = policy;
  opts.retry_policy.classify = Some(Arc::new(|_| GiftWrapSignerFailure::Rejected));
  let manual = GiftWrapReceiver::new(opts).unwrap();
  assert!(
    manual
      .unlock(Some(&event), Default::default())
      .await
      .is_err()
  );
  let error = rx::first_value_from(manual.decryption_state())
    .await
    .unwrap()
    .errors[&event.id]
    .clone();
  assert_eq!(
    (error.code, error.retry),
    (Code::SignerRejected, Retry::Manual)
  );
}

#[tokio::test]
async fn stop_cancels_scheduled_retry_and_ready_resumes_the_remaining_budget() {
  let tracker = Arc::<TrackingSigner>::default();
  let (event, rumor) = envelope(1313).await;
  let checkpoints = Arc::<Checkpoints>::default();
  checkpoints.put(failed(&event, Stage::Wrap, Retry::Automatic));
  let mut opts = tracker.options();
  opts.retry_policy.max_attempts = 2;
  opts.retry_policy.delay = Duration::from_millis(60);
  opts.processing_store = Some(checkpoints.clone());
  let receiver = GiftWrapReceiver::new(opts).unwrap();
  receiver.ingest(event.clone()).await.unwrap();
  receiver.ready().await.unwrap();
  receiver.stop();
  tokio::time::sleep(Duration::from_millis(100)).await;
  assert_eq!(tracker.count(), 0);
  receiver.ready().await.unwrap();
  eventually(|| receiver.rumor_store().has_event(&rumor.id)).await;
  eventually(|| checkpoints.last().status == Status::Completed).await;
  assert_eq!(checkpoints.last().attempts, 2);
  assert_eq!(tracker.count(), 2);
}

#[tokio::test]
async fn automatic_storage_recovery_reuses_both_validated_layers() {
  let tracker = Arc::<TrackingSigner>::default();
  let (event, rumor) = envelope(14).await;
  let destination = RumorStore::new();
  let calls = Arc::new(AtomicUsize::new(0));
  let verifies = calls.clone();
  destination.set_verify_event(Some(Arc::new(move |event| {
    crate::helpers::verify_rumor(event) && verifies.fetch_add(1, Ordering::SeqCst) > 0
  })));
  let mut opts = tracker.options();
  opts.rumor_store = Some(destination.clone());
  opts.retry_policy.max_attempts = 2;
  opts.retry_policy.delay = Duration::from_millis(40);
  let receiver = GiftWrapReceiver::new(opts).unwrap();
  let mut subscriber = subscribe(incoming(receiver.receive()));
  assert_eq!(
    receiver.unlock(Some(&event), Default::default()).await,
    Err(MessageError::Storage)
  );
  let Read::Failed { failure, .. } = next_result(&mut subscriber).await else {
    panic!("storage rejection ignored")
  };
  assert_eq!(
    (failure.stage, failure.code, failure.retry),
    (Stage::Storage, Code::StorageFailed, Retry::Automatic)
  );
  assert_eq!(
    next_result(&mut subscriber).await,
    Read::Success {
      event,
      rumor: rumor.clone()
    }
  );
  assert!(destination.has_event(&rumor.id));
  assert_eq!(calls.load(Ordering::SeqCst), 2);
  assert_eq!(tracker.count(), 2);
}

#[tokio::test]
async fn processing_capacity_is_bounded_and_background_resumes_after_manual_work() {
  let tracker = Arc::new(TrackingSigner {
    pause: 1,
    ..Default::default()
  });
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    max_queued: 1,
    auto_unlock: true,
    ..tracker.options()
  })
  .unwrap();
  let (first, rumor) = envelope(14).await;
  let (second, other) = envelope(21).await;
  let manual = receiver.unlock(Some(&first), Default::default());
  tokio::pin!(manual);
  assert!(manual.as_mut().now_or_never().is_none());
  eventually(|| tracker.count() == 1).await;
  assert_eq!(
    receiver.unlock(Some(&second), Default::default()).await,
    Err(MessageError::Busy)
  );
  assert!(matches!(
    receiver
      .retry(&second.id, Default::default())
      .await
      .unwrap(),
    Read::Failed {
      failure: GiftWrapFailure {
        cause: MessageError::Busy,
        ..
      },
      ..
    }
  ));
  let mut subscribed = subscribe(incoming(receiver.receive()));
  tokio::task::yield_now().await;
  assert_eq!(tracker.count(), 1);
  tracker.gate.notify_one();
  assert_eq!(manual.await.unwrap(), Some(rumor.clone()));
  assert_eq!(
    next_result(&mut subscribed).await,
    Read::Success {
      event: first.clone(),
      rumor
    }
  );
  assert_eq!(
    next_result(&mut subscribed).await,
    Read::Success {
      event: second,
      rumor: other
    }
  );
  assert_eq!(tracker.count(), 4);
}

#[tokio::test]
async fn default_signer_parallelism_is_four_and_disabling_auto_unlock_skips_next_layers() {
  let tracker = Arc::new(TrackingSigner {
    pause: 4,
    ..Default::default()
  });
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    auto_unlock: true,
    ..tracker.options()
  })
  .unwrap();
  for kind in 10..16 {
    receiver.ingest(envelope(kind).await.0).await.unwrap();
  }
  let _subscriber = subscribe(incoming(receiver.receive()));
  eventually(|| tracker.count() >= 4).await;
  assert_eq!(tracker.count(), 4);
  receiver.set_auto_unlock(false).unwrap();
  tracker.gate.notify_waiters();
  eventually(|| receiver.core().processing.lock().is_empty()).await;
  eventually(|| receiver.core().permits.available_permits() == 4).await;
  assert_eq!(tracker.count(), 4);
  assert!(
    receiver
      .get_rumors(&[Filter::default()])
      .await
      .unwrap()
      .is_empty()
  );
  receiver.set_auto_unlock(true).unwrap();
  eventually(|| {
    receiver
      .rumor_store()
      .get_by_filters(&[Filter::default()])
      .len()
      == 6
  })
  .await;
  assert_eq!(tracker.count(), 12);
}

#[tokio::test]
async fn queued_arrivals_get_a_turn_between_backlog_results() {
  let tracker = Arc::new(TrackingSigner {
    pause: 1,
    ..Default::default()
  });
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    decryption_concurrency: 1,
    auto_unlock: true,
    ..tracker.options()
  })
  .unwrap();
  for kind in [10, 11, 12] {
    receiver.ingest(envelope(kind).await.0).await.unwrap();
  }
  let mut results = subscribe(incoming(receiver.receive()));
  eventually(|| tracker.count() == 1).await;
  let (live, rumor) = envelope(13).await;
  receiver.ingest(live.clone()).await.unwrap();
  tracker.gate.notify_one();
  assert!(matches!(
    next_result(&mut results).await,
    Read::Success { .. }
  ));
  assert_eq!(
    next_result(&mut results).await,
    Read::Success { event: live, rumor }
  );
}

#[tokio::test]
async fn lagged_candidate_changes_trigger_a_fresh_snapshot_without_losing_envelopes() {
  let store = EventStore::with_options(crate::store::EventStoreOptions {
    change_capacity: Capacity::new(1).unwrap(),
    ..Default::default()
  });
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    event_store: store.clone(),
    ..setup()
  })
  .unwrap();
  assert_eq!(receiver.read_next(Default::default()).await, Ok(None));
  let (first, _) = envelope(1).await;
  let (second, _) = envelope(2).await;
  let (third, _) = envelope(3).await;
  let mut errors = subscribe(rx::latest(receiver.errors()));
  store.add(first);
  store.add(second);
  store.add(third);
  let mut stream = receiver.read_inbox(Default::default());
  for _ in 0..3 {
    assert!(matches!(
      next_result(&mut stream).await,
      Read::Success { .. }
    ));
  }
  assert!(stream.next().await.is_none());
  assert!(matches!(
    errors.next().await.unwrap().error,
    MessageError::Lagged(_)
  ));
  assert_eq!(
    rx::first_value_from(receiver.rumors()).await.unwrap().len(),
    3
  );
}
#[tokio::test]
async fn explicit_start_returns_to_idle_after_a_restore_error_and_can_restart() {
  let records = Arc::<Checkpoints>::default();
  records.rows.lock().push(Err(MessageError::Storage));
  let receiver = GiftWrapReceiver::new(records.options()).unwrap();
  let mut errors = subscribe(rx::bounded(receiver.errors(), Capacity::new(4).unwrap()));
  receiver.start().await.unwrap();
  for operation in [GiftWrapOperation::Persistence, GiftWrapOperation::Read] {
    let report = timeout(Duration::from_secs(3), errors.next())
      .await
      .unwrap()
      .unwrap()
      .unwrap();
    assert_eq!(
      (report.operation, report.error),
      (operation, MessageError::Storage)
    );
  }
  assert_eq!(
    rx::first_value_from(receiver.lifecycle()).await.unwrap(),
    MessageLifecycle::Idle
  );
  records.rows.lock().clear();
  receiver.start().await.unwrap();
  receiver.ready().await.unwrap();
  assert_eq!(
    rx::first_value_from(receiver.lifecycle()).await.unwrap(),
    MessageLifecycle::Running
  );
  receiver.stop();
}

#[tokio::test]
async fn explicit_reader_can_follow_a_parked_cache_only_miss_without_retaining_a_signer() {
  let cache = Arc::new(Plaintexts {
    hang: true,
    ..Default::default()
  });
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    decryption_cache: Some(cache),
    timeout: Duration::from_millis(20),
    ..setup()
  })
  .unwrap();
  let (event, rumor) = envelope(1).await;
  receiver.ingest(event.clone()).await.unwrap();
  let token = receiver.core().control.context().unwrap();
  let passive = receiver.core().read(event.clone(), false, &token, &token);
  tokio::pin!(passive);
  assert!(passive.as_mut().now_or_never().is_none());
  let (first, second) = timeout(Duration::from_secs(3), async {
    tokio::join!(
      receiver.unlock(Some(&event), Default::default()),
      receiver.unlock(Some(&event), Default::default())
    )
  })
  .await
  .unwrap();
  assert_eq!(first, Ok(Some(rumor)));
  assert_eq!(second, first);
  assert_eq!(passive.await, Ok(None));
}

#[tokio::test]
async fn invalid_envelopes_do_not_publish_a_superseded_failure_after_stop() {
  let store = Arc::new(Checkpoints {
    gate_status: Some(Status::Failed),
    ..Default::default()
  });
  let receiver = GiftWrapReceiver::new(store.options()).unwrap();
  let (mut event, _) = envelope(3).await;
  event.kind = 4;
  let mut errors = subscribe(rx::latest(receiver.errors()));
  let task = tokio::spawn({
    let receiver = receiver.clone();
    async move { receiver.unlock(Some(&event), Default::default()).await }
  });
  eventually(|| !store.writes.lock().is_empty()).await;
  receiver.stop();
  store.gate.notify_one();
  assert!(matches!(
    task.await.unwrap(),
    Err(MessageError::InvalidGiftWrap(_))
  ));
  assert!(errors.next().now_or_never().is_none());
}
#[tokio::test]
async fn interrupted_checkpoints_resume_without_repeating_completed_candidates() {
  let store = Arc::<Checkpoints>::default();
  let (event, rumor) = envelope(1).await;
  store
    .put(json!({"version":1,"eventId":event.id,"attempts":2,"stage":"seal","status":"processing"}));
  let receiver = GiftWrapReceiver::new(store.options()).unwrap();
  receiver.ingest(event.clone()).await.unwrap();
  assert_eq!(
    receiver.read_next(Default::default()).await.unwrap(),
    Some(Read::Success {
      event: event.clone(),
      rumor
    })
  );
  assert_eq!(store.last().attempts, 3);
  assert!(receiver.event_store().remove(&event.id));
  receiver.ingest(event).await.unwrap();
  assert_eq!(receiver.read_next(Default::default()).await.unwrap(), None);
}

#[tokio::test]
async fn four_concurrent_cache_checks_can_share_a_serialized_signer() {
  let cache = Arc::new(Plaintexts {
    hang: true,
    ..Default::default()
  });
  let tracker = Arc::<TrackingSigner>::default();
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    processing_concurrency: Some(4),
    decryption_concurrency: 1,
    decryption_cache: Some(cache.clone()),
    auto_unlock: true,
    ..tracker.options()
  })
  .unwrap();
  for kind in 20..24 {
    receiver.ingest(envelope(kind).await.0).await.unwrap();
  }
  let _subscriber = subscribe(incoming(receiver.receive()));
  eventually(|| cache.reads.lock().len() == 4).await;
  assert_eq!(tracker.count(), 0);
  assert_eq!(
    rx::first_value_from(receiver.decryption_state())
      .await
      .unwrap()
      .pending,
    4
  );
  receiver.stop();
}

#[tokio::test]
async fn cache_restoration_does_not_consume_attempts_on_a_passive_miss() {
  let cache = Arc::<Plaintexts>::default();
  let records = Arc::<Checkpoints>::default();
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    decryption_cache: Some(cache.clone()),
    ..records.options()
  })
  .unwrap();
  let (event, rumor) = envelope(14).await;
  receiver.ingest(event.clone()).await.unwrap();
  let mut outcomes = subscribe(incoming(receiver.receive()));
  eventually(|| !cache.reads.lock().is_empty()).await;
  assert!(records.writes.lock().is_empty());
  assert!(outcomes.next().now_or_never().is_none());
  receiver.set_auto_unlock(true).unwrap();
  assert_eq!(
    next_result(&mut outcomes).await,
    Read::Success { event, rumor }
  );
  assert_eq!(records.last().attempts, 1);
}
#[derive(Default)]
struct ProtectedPool {
  signed: Mutex<Vec<Event>>,
  acknowledged: tokio::sync::Notify,
  reconciliation: Mutex<Vec<(Filter, bool)>>,
  fallback: AtomicUsize,
}

#[async_trait]
impl MessagePool for ProtectedPool {
  fn request(&self, _relays: Vec<String>, _filters: Vec<Filter>) -> Rx<Event, MessageError> {
    self.fallback.fetch_add(1, Ordering::SeqCst);
    rx::empty().with_error_type().into_cloneable_boxed()
  }
  fn subscription(&self, _relays: Vec<String>, _filters: Vec<Filter>) -> Rx<Event, MessageError> {
    rx::never().with_error_type().into_cloneable_boxed()
  }
  async fn publish(&self, _relays: Vec<String>, event: Event) -> Result<(), MessageError> {
    self.signed.lock().push(event);
    self.acknowledged.notified().await;
    Ok(())
  }
  async fn authenticate(
    &self,
    url: &str,
    signer: Arc<dyn Signer>,
    _signal: CancellationToken,
  ) -> Result<(), MessageError> {
    let auth = signer
      .sign_event(EventTemplate {
        kind: 22242,
        created_at: unix_now(),
        content: String::new(),
        tags: vec![
          vec!["challenge".into(), "proof".into()],
          vec!["relay".into(), url.into()],
        ],
      })
      .await?;
    self.publish(vec![url.to_owned()], auth).await
  }
  fn sync_methods(self: Arc<Self>, _store: &EventStore) -> loaders::SyncLoaderMethods {
    let fallback = self.clone();
    let mut methods = loaders::SyncLoaderMethods::new(move |url, filters, _| {
      fallback
        .request(vec![url], filters)
        .map_err(crate::extra::messages::as_loader_error)
        .into_cloneable_boxed()
    });
    methods.get_supported = Arc::new(|url| {
      let supported = if url.contains("protected") {
        vec![77]
      } else {
        vec![]
      };
      loaders::values(vec![Some(supported)])
    });
    methods.sync = Some(Arc::new(move |_, filter, options| {
      self.reconciliation.lock().push((
        filter,
        matches!(
          options.receive_filter,
          Some(loaders::SyncReceiveFilter::Sync)
        ),
      ));
      loaders::values(vec![])
    }));
    methods
  }
}

#[tokio::test]
async fn authentication_deduplicates_concurrent_approvals_independently_of_decryption() {
  for auto_auth in [false, true] {
    let pool = Arc::<ProtectedPool>::default();
    let tracker = Arc::new(TrackingSigner {
      pause: 1,
      ..Default::default()
    });
    let url = "wss://protected.test/";
    let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
      pool: pool.clone(),
      decryption_concurrency: 1,
      auto_auth,
      relays: Some(vec![]),
      extra_relays: vec![url.into()],
      ..tracker.options()
    })
    .unwrap();
    let (event, rumor) = envelope(1).await;
    let unlock = receiver.unlock(Some(&event), Default::default());
    tokio::pin!(unlock);
    assert!(unlock.as_mut().now_or_never().is_none());
    eventually(|| tracker.count() == 1).await;
    let _watch = subscribe(incoming(receiver.watch()));
    let context = RelayAuthContext {
      relay: None,
      url: url.into(),
      challenge: Some("proof".into()),
      request: ClientMessage::Req {
        id: "approval".into(),
        filters: vec![],
      },
      requirement: AuthRequirement::Pubkeys(vec![receiver.pubkey().into()]),
      missing_pubkeys: Some(vec![receiver.pubkey().into()]),
      reason: "auth-required".into(),
      signal: CancellationToken::new(),
    };
    let hook = receiver.auth_options().on_auth_required.unwrap()(context);
    let approvals = async {
      assert_eq!(receiver.current_auth_requests().len(), 1);
      if auto_auth {
        eventually(|| !pool.signed.lock().is_empty()).await;
      } else {
        assert!(pool.signed.lock().is_empty());
      }
      let release = async {
        eventually(|| !pool.signed.lock().is_empty()).await;
        assert_eq!(pool.signed.lock().len(), 1);
        assert_eq!(pool.signed.lock()[0].pubkey, receiver.pubkey());
        tracker.gate.notify_one();
        assert_eq!(unlock.await.unwrap(), Some(rumor));
        assert_eq!(tracker.count(), 2);
        assert!(receiver.has_auth_request(url));
        pool.acknowledged.notify_one();
      };
      let (a, b, ()) =
        tokio::join!(biased;receiver.authenticate(url),receiver.authenticate(url),release);
      assert_eq!((a, b), (Ok(()), Ok(())));
    };
    let (result, ()) = tokio::join!(biased;hook,approvals);
    assert_eq!(result, Ok(()));
    assert!(
      rx::first_value_from(receiver.auth_requests())
        .await
        .unwrap()
        .is_empty()
    );
  }
}

#[tokio::test]
async fn negentropy_downloads_retain_inbox_and_recipient_filters() {
  let pool = Arc::<ProtectedPool>::default();
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    pool: pool.clone(),
    relays: Some(vec![
      "wss://protected.test".into(),
      "wss://plain.test".into(),
    ]),
    ..setup()
  })
  .unwrap();
  let status = receiver
    .load_history(GiftWrapHistoryOptions {
      since: Some(100),
      until: Some(200),
      ..Default::default()
    })
    .await
    .unwrap();
  assert!(status.done);
  assert_eq!(pool.fallback.load(Ordering::SeqCst), 1);
  let queries = pool.reconciliation.lock();
  assert_eq!(queries.len(), 1);
  let (query, preserve) = &queries[0];
  assert!(*preserve);
  assert_eq!(query.kinds, Some(vec![1059]));
  assert_eq!(query.tags["#p"], [receiver.pubkey()]);
  assert_eq!((query.since, query.until), (Some(100), Some(200)));
}
#[tokio::test(start_paused = true)]
async fn one_timed_out_pull_does_not_cancel_or_fail_the_other_reader() {
  let tracker = Arc::new(TrackingSigner {
    pause: 1,
    ..Default::default()
  });
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    decryption_timeout: Duration::from_secs(2),
    ..tracker.options()
  })
  .unwrap();
  let (event, rumor) = envelope(14).await;
  receiver.ingest(event.clone()).await.unwrap();
  let first = receiver.read_next(Default::default());
  tokio::pin!(first);
  assert!(first.as_mut().now_or_never().is_none());
  tokio::task::yield_now().await;
  assert_eq!(tracker.count(), 1);
  tokio::time::advance(Duration::from_millis(500)).await;
  let second = receiver.unlock(Some(&event), Default::default());
  tokio::pin!(second);
  assert!(second.as_mut().now_or_never().is_none());
  tokio::time::advance(Duration::from_millis(1501)).await;
  let Some(Read::Failed { failure, .. }) = first.await.unwrap() else {
    panic!("reader deadline ignored")
  };
  assert_eq!(failure.code, Code::Timeout);
  assert_eq!((failure.stage, failure.attempts), (Stage::Wrap, 1));
  assert!(receiver.core().progress.lock().failure(&event.id).is_none());
  tracker.gate.notify_one();
  assert_eq!(second.await.unwrap(), Some(rumor));
  assert_eq!(tracker.count(), 2);
}

#[tokio::test]
async fn busy_background_workers_requeue_without_stalling_a_manual_reader() {
  let tracker = Arc::new(TrackingSigner {
    pause: 2,
    ..Default::default()
  });
  let (manual, rumor) = envelope(1).await;
  let mut backlog = Vec::new();
  for kind in 10..15 {
    backlog.push(envelope(kind).await.0);
  }
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    auto_unlock: true,
    max_queued: 2,
    processing_concurrency: Some(2),
    filter: Filter {
      ids: Some(backlog.iter().map(|event| event.id.clone()).collect()),
      ..Default::default()
    },
    ..tracker.options()
  })
  .unwrap();
  let pull = receiver.unlock(Some(&manual), Default::default());
  tokio::pin!(pull);
  assert!(pull.as_mut().now_or_never().is_none());
  for event in &backlog[..2] {
    receiver.ingest(event.clone()).await.unwrap();
  }
  let mut results = subscribe(incoming(receiver.receive()));
  eventually(|| tracker.count() == 2).await;
  for event in &backlog[2..] {
    receiver.ingest(event.clone()).await.unwrap();
  }
  tokio::task::yield_now().await;
  assert_eq!(receiver.core().processing.lock().len(), 2);
  tracker.gate.notify_waiters();
  assert_eq!(pull.await.unwrap(), Some(rumor));
  let mut seen = std::collections::HashSet::new();
  for _ in 0..6 {
    let Read::Success { event, .. } = next_result(&mut results).await else {
      panic!("capacity failure leaked into results")
    };
    assert!(seen.insert(event.id));
  }
  assert_eq!(tracker.count(), 12);
}

#[tokio::test]
async fn background_rescans_a_lagged_store_and_reports_the_gap() {
  let store = EventStore::with_options(crate::store::EventStoreOptions {
    change_capacity: Capacity::new(1).unwrap(),
    ..Default::default()
  });
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    event_store: store.clone(),
    auto_unlock: true,
    ..setup()
  })
  .unwrap();
  let (a, _) = envelope(1).await;
  let (b, _) = envelope(2).await;
  let (c, _) = envelope(3).await;
  let mut errors = subscribe(rx::latest(receiver.errors()));
  let mut outcomes = subscribe(incoming(receiver.receive()));
  eventually(|| receiver.core().restored.initialized()).await;
  store.add(a);
  store.add(b);
  store.add(c);
  let error = timeout(Duration::from_secs(3), errors.next())
    .await
    .unwrap()
    .unwrap();
  assert_eq!(error.operation, GiftWrapOperation::Read);
  assert!(matches!(error.error, MessageError::Lagged(_)));
  let mut ids = std::collections::HashSet::new();
  for _ in 0..3 {
    let Read::Success { event, .. } = next_result(&mut outcomes).await else {
      panic!("unexpected failure")
    };
    assert!(ids.insert(event.id));
  }
}

#[tokio::test]
async fn stored_invalid_address_fails_once_even_with_passive_processing() {
  let tracker = Arc::<TrackingSigner>::default();
  let receiver = GiftWrapReceiver::new(tracker.options()).unwrap();
  let recipient = vec!["p".into(), receiver.pubkey().into()];
  let event = signed(
    23,
    1059,
    unix_now(),
    "bad",
    vec![recipient.clone(), recipient],
  )
  .await;
  receiver.event_store().add(event.clone()).unwrap();
  let mut results = subscribe(incoming(receiver.receive()));
  let Read::Failed { failure, .. } = next_result(&mut results).await else {
    panic!("foreign address was accepted")
  };
  assert_eq!(
    (failure.stage, failure.code, failure.attempts),
    (Stage::Envelope, Code::InvalidEnvelope, 1)
  );
  assert_eq!(tracker.count(), 0);
  receiver.event_store().remove(&event.id);
  tokio::task::yield_now().await;
  let state = rx::first_value_from(receiver.decryption_state())
    .await
    .unwrap();
  assert_eq!(state, GiftWrapDecryptionState::default());
}

#[tokio::test]
async fn observing_an_already_restored_inbox_resumes_retries_for_newly_loaded_envelopes() {
  let records = Arc::<Checkpoints>::default();
  let (event, rumor) = envelope(11).await;
  let mut row = failed(&event, Stage::Wrap, Retry::Automatic);
  row["retryAt"] = json!(0);
  records.put(row);
  let mut opts = records.options();
  opts.retry_policy.max_attempts = 2;
  opts.retry_policy.delay = Duration::from_secs(60);
  let receiver = GiftWrapReceiver::new(opts).unwrap();
  receiver.ready().await.unwrap();
  receiver.ingest(event.clone()).await.unwrap();
  let mut results = subscribe(incoming(receiver.receive()));
  assert_eq!(
    next_result(&mut results).await,
    Read::Success { event, rumor }
  );
  assert_eq!(records.last().attempts, 2);
}
#[tokio::test]
async fn metadata_notifications_do_not_duplicate_a_pending_lookup_or_hide_external_decryption() {
  let cache = Arc::new(Plaintexts {
    hang: true,
    ..Default::default()
  });
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    signer: None,
    decryption_cache: Some(cache.clone()),
    timeout: Duration::from_millis(100),
    ..setup()
  })
  .unwrap();
  let (event, rumor) = envelope(1).await;
  receiver.ingest(event.clone()).await.unwrap();
  let mut stream = subscribe(incoming(receiver.receive()));
  eventually(|| cache.reads.lock().len() == 1).await;
  receiver
    .event_store()
    .mark_seen(&event.id, "wss://source.test/");
  tokio::task::yield_now().await;
  let mut stored = receiver.event_store().get_cached_event(&event.id).unwrap();
  unlock_gift_wrap(&mut stored, signer(22).as_ref())
    .await
    .unwrap();
  receiver.event_store().update_cached_event(stored);
  assert_eq!(
    next_result(&mut stream).await,
    Read::Success { event, rumor }
  );
  assert_eq!(cache.reads.lock().len(), 1);
  assert!(stream.next().now_or_never().is_none());
}

#[tokio::test]
async fn evicting_queued_arrivals_releases_backlog_ids_before_the_next_signer_call() {
  let tracker = Arc::new(TrackingSigner {
    pause: 1,
    ..Default::default()
  });
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    auto_unlock: true,
    max_queued: 1,
    ..tracker.options()
  })
  .unwrap();
  let (first, _) = envelope(10).await;
  let (second, _) = envelope(11).await;
  let (removed, _) = envelope(12).await;
  let (fourth, _) = envelope(13).await;
  receiver.ingest(first).await.unwrap();
  let mut stream = subscribe(incoming(receiver.receive()));
  eventually(|| tracker.count() == 1).await;
  receiver.ingest(second).await.unwrap();
  receiver.ingest(removed.clone()).await.unwrap();
  receiver.ingest(fourth).await.unwrap();
  assert!(receiver.event_store().remove(&removed.id));
  tokio::task::yield_now().await;
  tracker.gate.notify_one();
  for _ in 0..3 {
    let Read::Success { event, .. } = next_result(&mut stream).await else {
      panic!("arrival failed")
    };
    assert_ne!(event.id, removed.id);
  }
  assert_eq!(tracker.count(), 6);
}

#[tokio::test]
async fn a_pull_skips_the_manually_active_envelope_and_resumes_after_cancellation() {
  let tracker = Arc::new(TrackingSigner {
    pause: 1,
    ..Default::default()
  });
  let receiver = GiftWrapReceiver::new(tracker.options()).unwrap();
  let (event, rumor) = envelope(1).await;
  let options = GiftWrapOperationOptions::default();
  let signal = options.signal.clone();
  let active = receiver.unlock(Some(&event), options);
  tokio::pin!(active);
  assert!(active.as_mut().now_or_never().is_none());
  eventually(|| tracker.count() == 1).await;
  assert_eq!(receiver.read_next(Default::default()).await.unwrap(), None);
  signal.cancel();
  assert_eq!(active.await, Err(MessageError::Cancelled));
  tracker.gate.notify_one();
  eventually(|| receiver.core().permits.available_permits() == 4).await;
  assert_eq!(
    receiver.read_next(Default::default()).await.unwrap(),
    Some(Read::Success {
      event: event.clone(),
      rumor
    })
  );
  assert_eq!(tracker.count(), 2);
}
#[tokio::test]
async fn disposed_operations_reject_input_and_cancellation_during_a_pull_releases_its_reservation()
{
  let tracker = Arc::new(TrackingSigner {
    pause: 1,
    ..Default::default()
  });
  let receiver = GiftWrapReceiver::new(tracker.options()).unwrap();
  let (event, _) = envelope(1).await;
  receiver.ingest(event.clone()).await.unwrap();
  let pull = receiver.read_next(Default::default());
  tokio::pin!(pull);
  assert!(pull.as_mut().now_or_never().is_none());
  eventually(|| tracker.count() == 1).await;
  receiver.dispose();
  tracker.gate.notify_one();
  assert_eq!(pull.await, Err(MessageError::Cancelled));
  assert_eq!(
    receiver.ingest(event.clone()).await,
    Err(MessageError::Disposed)
  );
  assert_eq!(
    receiver.retry(&event.id, Default::default()).await,
    Err(MessageError::Disposed)
  );
  assert_eq!(
    receiver.unlock(Some(&event), Default::default()).await,
    Err(MessageError::Disposed)
  );
}

#[tokio::test]
async fn queued_pulls_discard_removed_ids_before_the_next_available_item() {
  let receiver = GiftWrapReceiver::new(setup()).unwrap();
  assert_eq!(receiver.read_next(Default::default()).await.unwrap(), None);
  let (removed, _) = envelope(1).await;
  let (kept, rumor) = envelope(2).await;
  receiver.ingest(removed.clone()).await.unwrap();
  receiver.ingest(kept.clone()).await.unwrap();
  receiver.event_store().remove(&removed.id);
  assert_eq!(
    receiver.read_next(Default::default()).await.unwrap(),
    Some(Read::Success { event: kept, rumor })
  );
}

#[tokio::test]
async fn automatic_auth_propagates_application_failures_without_prompting() {
  let mut opts = setup();
  opts.auto_auth = true;
  opts.auth_options.on_auth_required = Some(Arc::new(|_| Box::pin(async { Err("denied".into()) })));
  let receiver = GiftWrapReceiver::new(opts).unwrap();
  let callback = receiver.auth_options().on_auth_required.unwrap();
  let result = callback(RelayAuthContext {
    relay: None,
    url: "wss://approval.test/".into(),
    challenge: None,
    request: ClientMessage::Req {
      id: "approval".into(),
      filters: vec![],
    },
    requirement: AuthRequirement::Any,
    missing_pubkeys: None,
    reason: "auth-required".into(),
    signal: CancellationToken::new(),
  })
  .await;
  assert_eq!(result, Err("denied".into()));
  assert!(receiver.current_auth_requests().is_empty());
}

#[tokio::test]
async fn completed_and_partially_stored_records_surface_rumor_database_read_errors() {
  let database = DelayedRumorDatabase::default();
  let store = AsyncRumorStore::with_database(Default::default(), database.clone())
    .await
    .unwrap();
  database.unavailable.store(true, Ordering::SeqCst);
  for finished in [true, false] {
    let (event, rumor) = envelope(2).await;
    let records = Arc::<Checkpoints>::default();
    let mut row = completed(&event, &rumor);
    if !finished {
      row["status"] = json!("processing");
    }
    records.put(row);
    records
      .put(json!({"version":1,"status":"failed","eventId":event.id,"attempts":1,"stage":"seal"}));
    let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
      async_rumor_store: Some(store.clone()),
      ..records.options()
    })
    .unwrap();
    assert_eq!(
      receiver.unlock(Some(&event), Default::default()).await,
      Err(MessageError::Storage)
    );
  }
}

#[tokio::test]
async fn readiness_cancellation_can_be_followed_by_a_new_generation() {
  let records = Arc::new(Checkpoints {
    delayed: true,
    ..Default::default()
  });
  let receiver = GiftWrapReceiver::new(records.options()).unwrap();
  let ready = receiver.ready();
  tokio::pin!(ready);
  assert!(ready.as_mut().now_or_never().is_none());
  receiver.stop();
  assert_eq!(ready.await, Err(MessageError::Cancelled));
  records.gate.notify_one();
  receiver.ready().await.unwrap();
  assert_eq!(records.lists.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn background_failure_reporting_distinguishes_invalid_seal_ciphertext_from_bad_signatures() {
  let owner = signer(22).public_key();
  let seal = signed(21, 13, unix_now(), "broken", vec![]).await;
  let wrap = wrap_seal(&seal, &owner, Default::default())
    .await
    .unwrap()
    .into_event();
  let receiver = GiftWrapReceiver::new(setup()).unwrap();
  receiver.ingest(wrap).await.unwrap();
  let Some(Read::Failed { failure, .. }) = receiver.read_next(Default::default()).await.unwrap()
  else {
    panic!("invalid seal decrypted")
  };
  assert_eq!(
    (failure.stage, failure.code),
    (Stage::Seal, Code::DecryptionFailed)
  );
}

#[tokio::test(start_paused = true)]
async fn automated_retry_waits_for_a_free_reader_and_skips_removed_envelopes() {
  let records = Arc::<Checkpoints>::default();
  let tracker = Arc::new(TrackingSigner {
    pause: 1,
    ..Default::default()
  });
  let (other, pending) = envelope(11).await;
  let (due, rumor) = envelope(12).await;
  let (removed, lost) = envelope(13).await;
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    max_queued: 1,
    processing_store: Some(records.clone()),
    retry_policy: GiftWrapRetryPolicy {
      delay: Duration::from_secs(2),
      max_attempts: 2,
      ..Default::default()
    },
    ..tracker.options()
  })
  .unwrap();
  for envelope in [due, removed.clone()] {
    records.put(failed(&envelope, Stage::Wrap, Retry::Automatic));
    receiver.ingest(envelope).await.unwrap();
  }
  receiver.ready().await.unwrap();
  receiver.event_store().remove(&removed.id);
  let manual = receiver.unlock(Some(&other), Default::default());
  tokio::pin!(manual);
  assert!(manual.as_mut().now_or_never().is_none());
  tokio::task::yield_now().await;
  assert!(manual.as_mut().now_or_never().is_none());
  tokio::task::yield_now().await;
  assert_eq!(tracker.count(), 1);
  tokio::time::advance(Duration::from_millis(2100)).await;
  tokio::task::yield_now().await;
  assert_eq!(tracker.count(), 1);
  tracker.gate.notify_one();
  assert_eq!(manual.await, Ok(Some(pending)));
  tokio::time::advance(Duration::from_millis(100)).await;
  for _ in 0..50 {
    tokio::task::yield_now().await;
  }
  assert!(receiver.rumor_store().has_event(&rumor.id));
  assert!(!receiver.rumor_store().has_event(&lost.id));
  assert_eq!(tracker.count(), 4);
}

#[tokio::test]
async fn signer_identity_rejection_and_provider_exit_are_typed_failures() {
  let (event, _) = envelope(1).await;
  for (panic_identity, expected) in [
    (true, MessageError::SignerUnavailable),
    (false, MessageError::Signer(SignerError::Rejected)),
  ] {
    let signer = Arc::new(TrackingSigner {
      panic_identity,
      identity_error: Some(SignerError::Rejected),
      ..Default::default()
    });
    let receiver = GiftWrapReceiver::new(signer.options()).unwrap();
    assert_eq!(
      receiver.unlock(Some(&event), Default::default()).await,
      Err(expected)
    );
    assert_eq!(signer.count(), 0);
  }
}

#[tokio::test]
async fn interrupted_checkpoint_writes_do_not_advance_the_message_or_hide_a_persistence_failure() {
  let (event, rumor) = envelope(2).await;
  for stage in [
    None,
    Some(Stage::Seal),
    Some(Stage::Storage),
    Some(Stage::Wrap),
  ] {
    let records = Arc::new(Checkpoints {
      reject_stage: stage,
      panic_processing: stage.is_none(),
      ..Default::default()
    });
    let receiver = GiftWrapReceiver::new(records.options()).unwrap();
    if stage == Some(Stage::Wrap) {
      let mut unlocked = CachedEvent::new(event.clone());
      unlock_gift_wrap(&mut unlocked, signer(22).as_ref())
        .await
        .unwrap();
      receiver.event_store().add_cached(unlocked).unwrap();
      let mut results = subscribe(incoming(receiver.receive()));
      let Read::Failed { failure, .. } = next_result(&mut results).await else {
        panic!("failed checkpoint reported as a successful read")
      };
      assert_eq!(failure.cause, MessageError::Storage);
    } else {
      assert_eq!(
        receiver.unlock(Some(&event), Default::default()).await,
        Err(MessageError::Storage)
      );
    }
    assert_eq!(
      records.last().failure.unwrap().code,
      Code::PersistenceFailed
    );
    assert!(!receiver.rumor_store().has_event(&rumor.id));
  }
}

#[tokio::test]
async fn manual_read_keeps_its_snapshot_when_the_source_store_evicts_the_wrap() {
  let records = Arc::new(Checkpoints {
    gate_status: Some(Status::Processing),
    ..Default::default()
  });
  let receiver = GiftWrapReceiver::new(records.options()).unwrap();
  let (event, rumor) = envelope(3).await;
  let manual = receiver.unlock(Some(&event), Default::default());
  tokio::pin!(manual);
  assert!(manual.as_mut().now_or_never().is_none());
  eventually(|| !records.writes.lock().is_empty()).await;
  receiver.event_store().remove(&event.id);
  records.gate.notify_one();
  assert_eq!(manual.await, Ok(Some(rumor)));
  assert!(!receiver.event_store().has_event(&event.id));
  assert_eq!(records.last().status, Status::Completed);
}

#[tokio::test]
async fn read_next_skips_an_envelope_removed_by_a_reentrant_lag_listener() {
  let store = EventStore::with_options(crate::store::EventStoreOptions {
    change_capacity: Capacity::new(1).unwrap(),
    ..Default::default()
  });
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    event_store: store.clone(),
    ..setup()
  })
  .unwrap();
  assert_eq!(receiver.read_next(Default::default()).await, Ok(None));
  let (first, _) = envelope(11).await;
  let (second, _) = envelope(12).await;
  receiver.ingest(first.clone()).await.unwrap();
  receiver.ingest(second.clone()).await.unwrap();
  let _subscriber = receiver.errors().subscribe_with_callback(
    move |gap| {
      assert_eq!(gap.operation, GiftWrapOperation::Read);
      store.remove(&first.id);
      store.remove(&second.id);
    },
    drop,
  );
  assert_eq!(receiver.read_next(Default::default()).await, Ok(None));
  assert!(receiver.core().loaded().is_empty());
}

#[tokio::test]
async fn removing_the_rest_of_a_backlog_during_delivery_never_calls_the_signer_again() {
  let tracker = Arc::<TrackingSigner>::default();
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    auto_unlock: true,
    processing_concurrency: Some(1),
    ..tracker.options()
  })
  .unwrap();
  let store = receiver.event_store().clone();
  let (first, _) = envelope(11).await;
  let (second, _) = envelope(12).await;
  receiver.ingest(first.clone()).await.unwrap();
  receiver.ingest(second.clone()).await.unwrap();
  let _subscriber = receiver.receive().subscribe_with_callback(
    move |_| {
      store.remove(&first.id);
      store.remove(&second.id);
    },
    drop,
  );
  eventually(|| receiver.core().loaded().is_empty()).await;
  tokio::task::yield_now().await;
  assert_eq!(tracker.count(), 2);
}

#[tokio::test(start_paused = true)]
async fn background_reader_reports_its_own_deadline_while_a_newer_reader_finishes() {
  let tracker = Arc::new(TrackingSigner {
    pause: 1,
    ..Default::default()
  });
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    auto_unlock: true,
    decryption_timeout: Duration::from_secs(2),
    ..tracker.options()
  })
  .unwrap();
  let (event, rumor) = envelope(14).await;
  let mut errors = subscribe(rx::latest(receiver.errors()));
  let _watch = subscribe(incoming(receiver.receive()));
  receiver.ingest(event.clone()).await.unwrap();
  eventually(|| tracker.count() == 1).await;
  tokio::time::advance(Duration::from_millis(500)).await;
  let manual = receiver.unlock(Some(&event), Default::default());
  tokio::pin!(manual);
  assert!(manual.as_mut().now_or_never().is_none());
  tokio::time::advance(Duration::from_millis(1501)).await;
  let error = timeout(Duration::from_millis(250), errors.next())
    .await
    .unwrap()
    .unwrap();
  assert_eq!(error.operation, GiftWrapOperation::Decrypt);
  assert_eq!(error.error, MessageError::Timeout);
  assert_eq!(error.failure, None);
  tracker.gate.notify_one();
  assert_eq!(manual.await, Ok(Some(rumor)));
  assert_eq!(tracker.count(), 2);
}

#[tokio::test]
async fn explicit_reader_shares_a_passive_cache_hit_through_its_last_checkpoint() {
  let records = Arc::new(Checkpoints {
    gate_status: Some(Status::Completed),
    ..Default::default()
  });
  let mut options = records.options();
  options.signer = None;
  let receiver = GiftWrapReceiver::new(options).unwrap();
  let (event, rumor) = envelope(11).await;
  let mut unlocked = CachedEvent::new(event.clone());
  unlock_gift_wrap(&mut unlocked, signer(22).as_ref())
    .await
    .unwrap();
  receiver.event_store().add_cached(unlocked).unwrap();
  let mut results = subscribe(incoming(receiver.receive()));
  eventually(|| {
    records
      .writes
      .lock()
      .last()
      .is_some_and(|row| row.status == Status::Completed)
  })
  .await;
  let manual = receiver.unlock(Some(&event), Default::default());
  tokio::pin!(manual);
  assert!(manual.as_mut().now_or_never().is_none());
  records.gate.notify_one();
  assert_eq!(manual.await, Ok(Some(rumor.clone())));
  assert_eq!(
    next_result(&mut results).await,
    Read::Success {
      event: event.clone(),
      rumor
    }
  );
  assert_eq!(records.last().attempts, 1);
}

#[tokio::test]
async fn cancellation_of_the_active_generation_completes_the_background_observer_without_read_errors()
 {
  let pool = Arc::<FakePool>::default();
  let receiver = GiftWrapReceiver::new(options(pool.clone())).unwrap();
  let mut errors = subscribe(rx::latest(receiver.errors()));
  receiver.start().await.unwrap();
  eventually(|| pool.updates.receiver_count() == 1).await;
  receiver.core().control.context().unwrap().cancel();
  eventually(|| pool.updates.receiver_count() == 0).await;
  assert!(errors.next().now_or_never().is_none());
  receiver.stop();
}

#[tokio::test]
async fn pulls_skip_three_thousand_restored_completions_then_follow_arrivals_and_removals() {
  let records = Arc::<Checkpoints>::default();
  let tracker = Arc::<TrackingSigner>::default();
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    event_store: EventStore::unverified(),
    processing_store: Some(records.clone()),
    ..tracker.options()
  })
  .unwrap();
  let (template, _) = envelope(14).await;
  for index in 1..=3000 {
    let event = Event {
      id: format!("{index:064x}"),
      ..template.clone()
    };
    records.put(completed(&event, &event));
    receiver.ingest(event).await.unwrap();
  }
  for kind in 1..=12 {
    receiver.ingest(envelope(kind).await.0).await.unwrap();
  }
  let mut inbox = receiver.read_inbox(Default::default());
  for _ in 0..12 {
    assert!(matches!(inbox.next().await, Some(Ok(Read::Success { .. }))));
  }
  assert!(inbox.next().await.is_none());
  assert_eq!(tracker.count(), 24);
  let (next, rumor) = envelope(15).await;
  receiver.ingest(next.clone()).await.unwrap();
  receiver.event_store().remove(&next.id);
  assert_eq!(receiver.read_next(Default::default()).await, Ok(None));
  receiver.ingest(next.clone()).await.unwrap();
  assert_eq!(
    receiver.read_next(Default::default()).await,
    Ok(Some(Read::Success { event: next, rumor }))
  );
  assert_eq!(tracker.count(), 26);
  assert_eq!(records.lists.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn receive_and_watch_share_one_signer_error_then_share_a_manual_retry_and_the_next_arrival() {
  let tracker = Arc::<TrackingSigner>::default();
  *tracker.denied.lock() = Some(SignerError::Unavailable);
  let pool = Arc::<FakePool>::default();
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    pool: pool.clone(),
    auto_unlock: true,
    ..tracker.options()
  })
  .unwrap();
  let mut watch = subscribe(incoming(receiver.watch()));
  let mut receive = subscribe(incoming(receiver.receive()));
  let mut errors = subscribe(rx::latest(receiver.errors()));
  eventually(|| pool.updates.receiver_count() == 1).await;
  let (event, rumor) = envelope(13).await;
  pool.updates.send(event.clone()).unwrap();
  let failed = next_result(&mut watch).await;
  assert_eq!(next_result(&mut receive).await, failed);
  let Read::Failed { failure, .. } = failed else {
    panic!("unexpected signer success")
  };
  assert_eq!(failure.code, Code::DecryptionFailed);
  assert_eq!(
    failure.cause,
    MessageError::Content(ContentError::Signer(SignerError::Unavailable))
  );
  assert_eq!(errors.next().await.unwrap().failure, Some(failure));
  *tracker.denied.lock() = None;
  let retried = receiver.retry(&event.id, Default::default()).await.unwrap();
  assert_eq!(retried, Read::Success { event, rumor });
  assert_eq!(next_result(&mut watch).await, retried);
  assert_eq!(next_result(&mut receive).await, retried);
  assert_eq!(tracker.count(), 3);
  drop(receive);
  let (event, rumor) = envelope(14).await;
  pool.updates.send(event.clone()).unwrap();
  assert_eq!(
    next_result(&mut watch).await,
    Read::Success { event, rumor }
  );
  assert!(errors.next().now_or_never().is_none());
  receiver.stop();
  assert!(watch.next().await.is_none());
}

#[tokio::test]
async fn externally_unlocked_plaintext_repairs_current_and_reloaded_signer_rejections() {
  for restored in [false, true] {
    let records = Arc::<Checkpoints>::default();
    let tracker = Arc::<TrackingSigner>::default();
    *tracker.denied.lock() = Some(SignerError::Rejected);
    let (event, rumor) = envelope(14).await;
    if restored {
      let mut row = failed(&event, Stage::Wrap, Retry::Manual);
      row["failure"]["code"] = json!("signer-rejected");
      records.put(row);
    }
    let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
      processing_store: Some(records.clone()),
      auto_unlock: true,
      ..tracker.options()
    })
    .unwrap();
    receiver.ingest(event.clone()).await.unwrap();
    let mut outcomes = subscribe(incoming(receiver.receive()));
    receiver.ready().await.unwrap();
    if !restored {
      let Read::Failed { failure, .. } = next_result(&mut outcomes).await else {
        panic!("rejection ignored")
      };
      assert_eq!(failure.code, Code::SignerRejected);
    }
    let mut cached = receiver.event_store().get_cached_event(&event.id).unwrap();
    unlock_gift_wrap(&mut cached, signer(22).as_ref())
      .await
      .unwrap();
    receiver.event_store().update_cached_event(cached);
    assert_eq!(
      next_result(&mut outcomes).await,
      Read::Success { event, rumor }
    );
    assert_eq!(tracker.count(), usize::from(!restored));
    assert_eq!(records.last().status, Status::Completed);
  }
}

#[tokio::test]
async fn narrowed_history_uses_the_same_recipient_and_tags_on_all_relays_and_in_the_cache() {
  for follow_relays in [true, false] {
    let pool = Arc::<FakePool>::default();
    let captured = Arc::new(Mutex::new(Vec::new()));
    let cache = captured.clone();
    let mut opts = options(pool.clone());
    opts.filter.tags.insert("#k".into(), vec!["3313".into()]);
    opts.extra_stream = Some(rx::of(vec!["wss://extra.test".into()]));
    opts.cache_request = Some(Arc::new(move |filters| {
      cache.lock().push(filters);
      loaders::values(vec![CacheEmission::Release])
    }));
    let receiver = GiftWrapReceiver::new(opts).unwrap();
    let mut statuses = incoming(receiver.sync(GiftWrapHistoryOptions {
      since: Some(100),
      until: Some(200),
      follow_relays,
      ..Default::default()
    }));
    timeout(Duration::from_secs(5), async {
      while statuses.next().await.unwrap().unwrap().relays.len() != 2 {}
    })
    .await
    .unwrap();
    eventually(|| pool.reads.lock().len() >= 2).await;
    let captures = captured.lock();
    assert_eq!(captures.len(), 1);
    let query = &captures[0][0];
    assert_eq!(query.kinds, Some(vec![1059]));
    assert_eq!(query.tags["#k"], ["3313"]);
    assert_eq!(query.tags["#p"], [receiver.pubkey()]);
    assert_eq!((query.since, query.until), (Some(100), Some(200)));
    let reads = pool.reads.lock();
    for relay in ["wss://extra.test/", "wss://inbox.test/"] {
      assert!(
        reads
          .iter()
          .any(|read| read.relays == [relay] && read.filters[0].tags == query.tags)
      );
    }
  }
}

#[tokio::test]
async fn completed_rumors_survive_cache_eviction_or_read_errors_across_restarts() {
  let records = Arc::<Checkpoints>::default();
  let destination = RumorStore::new();
  let (event, rumor) = envelope(1).await;
  let first = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    rumor_store: Some(destination.clone()),
    ..records.options()
  })
  .unwrap();
  assert_eq!(
    first.unlock(Some(&event), Default::default()).await,
    Ok(Some(rumor.clone()))
  );
  first.dispose();
  let writes = records.writes.lock().len();
  for broken in [false, true] {
    let cache = Arc::new(Plaintexts {
      broken,
      ..Default::default()
    });
    let tracker = Arc::<TrackingSigner>::default();
    let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
      auto_unlock: true,
      rumor_store: Some(destination.clone()),
      processing_store: Some(records.clone()),
      decryption_cache: Some(cache.clone()),
      ..tracker.options()
    })
    .unwrap();
    let mut errors = subscribe(rx::latest(receiver.errors()));
    let mut outcomes = subscribe(incoming(receiver.receive()));
    receiver.ingest(event.clone()).await.unwrap();
    eventually(|| !cache.reads.lock().is_empty()).await;
    assert_eq!(receiver.read_next(Default::default()).await, Ok(None));
    assert_eq!(
      receiver.unlock(Some(&event), Default::default()).await,
      Ok(Some(rumor.clone()))
    );
    assert_eq!(tracker.count(), 0);
    assert_eq!(records.writes.lock().len(), writes);
    assert!(outcomes.next().now_or_never().is_none());
    if broken {
      assert_eq!(
        errors.next().await.unwrap().operation,
        GiftWrapOperation::Cache
      );
    }
    assert_eq!(records.last().attempts, 1);
  }
}

#[tokio::test(start_paused = true)]
async fn durable_retry_at_keeps_its_remaining_delay_instead_of_starting_the_full_backoff_again() {
  let tracker = Arc::<TrackingSigner>::default();
  let records = Arc::<Checkpoints>::default();
  let (event, rumor) = envelope(1).await;
  let mut row = failed(&event, Stage::Wrap, Retry::Automatic);
  let now = std::time::SystemTime::now()
    .duration_since(std::time::UNIX_EPOCH)
    .unwrap()
    .as_millis();
  row["retryAt"] = json!(now + 10_000);
  records.put(row);
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    retry_policy: GiftWrapRetryPolicy {
      max_attempts: 2,
      delay: Duration::from_secs(30),
      ..Default::default()
    },
    processing_store: Some(records.clone()),
    ..tracker.options()
  })
  .unwrap();
  receiver.ingest(event.clone()).await.unwrap();
  receiver.ready().await.unwrap();
  let mut outcomes = subscribe(incoming(receiver.receive()));
  tokio::task::yield_now().await;
  tokio::time::advance(Duration::from_secs(5)).await;
  tokio::task::yield_now().await;
  assert_eq!(tracker.count(), 0);
  tokio::time::advance(Duration::from_secs(6)).await;
  assert_eq!(
    next_result(&mut outcomes).await,
    Read::Success { event, rumor }
  );
  assert_eq!(records.last().attempts, 2);
  assert_eq!(tracker.count(), 2);
}

#[tokio::test]
async fn explicit_bulk_and_background_readers_observe_the_same_two_signer_limit() {
  enum Mode {
    Explicit,
    Bulk,
    Background,
  }
  for mode in [Mode::Explicit, Mode::Bulk, Mode::Background] {
    let tracker = Arc::new(TrackingSigner {
      pause: 2,
      ..Default::default()
    });
    let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
      decryption_concurrency: 2,
      processing_concurrency: Some(4),
      auto_unlock: true,
      ..tracker.options()
    })
    .unwrap();
    let mut wraps = Vec::new();
    for kind in 10..14 {
      let event = envelope(kind).await.0;
      receiver.ingest(event.clone()).await.unwrap();
      wraps.push(event);
    }
    let watch = matches!(mode, Mode::Background).then(|| subscribe(incoming(receiver.watch())));
    let readers = async {
      match mode {
        Mode::Explicit => {
          let reads = wraps
            .iter()
            .map(|event| receiver.unlock(Some(event), Default::default()));
          for result in futures_util::future::join_all(reads).await {
            assert!(result.unwrap().is_some());
          }
        }
        Mode::Bulk => {
          assert_eq!(receiver.unlock(None, Default::default()).await, Ok(None));
        }
        Mode::Background => {
          eventually(|| {
            receiver
              .rumor_store()
              .get_by_filters(&[Filter::default()])
              .len()
              == 4
          })
          .await
        }
      }
    };
    let release = async {
      eventually(|| tracker.count() >= 2).await;
      assert_eq!(tracker.count(), 2);
      assert_eq!(receiver.core().permits.available_permits(), 0);
      tracker.gate.notify_waiters();
    };
    tokio::join!(readers, release);
    assert_eq!(tracker.count(), 8);
    assert_eq!(
      receiver
        .rumor_store()
        .get_by_filters(&[Filter::default()])
        .len(),
      4
    );
    drop(watch);
  }
}

#[tokio::test]
async fn manual_storage_retry_uses_the_opened_layers_and_clears_the_failed_state() {
  let tracker = Arc::<TrackingSigner>::default();
  let destination = RumorStore::new();
  destination.set_verify_event(Some(Arc::new(|_| false)));
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    rumor_store: Some(destination.clone()),
    ..tracker.options()
  })
  .unwrap();
  let (event, rumor) = envelope(14).await;
  assert_eq!(
    receiver.unlock(Some(&event), Default::default()).await,
    Err(MessageError::Storage)
  );
  let state = rx::first_value_from(receiver.decryption_state())
    .await
    .unwrap();
  assert_eq!(state.errors[&event.id].stage, Stage::Storage);
  destination.set_verify_event(Some(Arc::new(crate::helpers::verify_rumor)));
  assert_eq!(
    receiver.retry(&event.id, Default::default()).await,
    Ok(Read::Success { event, rumor })
  );
  assert_eq!(tracker.count(), 2);
  assert!(
    rx::first_value_from(receiver.decryption_state())
      .await
      .unwrap()
      .errors
      .is_empty()
  );
}

#[tokio::test]
async fn cancelled_history_and_stopped_watch_reject_late_synchronous_cache_notifications() {
  let pool = Arc::<FakePool>::default();
  let (accepted, _) = envelope(1).await;
  let (late, _) = envelope(2).await;
  let mut cache = rx::Subject::<CacheEmission, LoaderError>::shared();
  let source = cache.clone();
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    cache_request: Some(Arc::new(move |_| source.clone().into_cloneable_boxed())),
    ..options(pool.clone())
  })
  .unwrap();
  let history = GiftWrapHistoryOptions::default();
  let signal = history.signal.clone();
  let mut sync = subscribe(incoming(receiver.sync(history)));
  let _ = cache.on_next(CacheEmission::Event(accepted.clone()));
  assert!(receiver.event_store().has_event(&accepted.id));
  signal.cancel();
  let _ = cache.on_next(CacheEmission::Event(late.clone()));
  assert_eq!(sync.next().await, None);
  assert!(!receiver.event_store().has_event(&late.id));
  assert!(pool.reads.lock().is_empty());
  receiver.event_store().remove(&accepted.id);
  let mut watch = subscribe(incoming(receiver.watch()));
  let _ = cache.on_next(CacheEmission::Event(accepted.clone()));
  assert!(receiver.event_store().has_event(&accepted.id));
  receiver.stop();
  let _ = cache.on_next(CacheEmission::Event(late.clone()));
  assert!(watch.next().await.is_none());
  assert!(!receiver.event_store().has_event(&late.id));
}

#[tokio::test]
async fn a_parked_cancelled_reader_cannot_hold_the_only_slot_after_restart() {
  let tracker = Arc::new(TrackingSigner {
    pause: 1,
    ..Default::default()
  });
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    max_queued: 1,
    auto_unlock: true,
    ..tracker.options()
  })
  .unwrap();
  let (first, _) = envelope(11).await;
  let (second, rumor) = envelope(12).await;
  let parked = receiver.unlock(Some(&first), Default::default());
  tokio::pin!(parked);
  assert!(parked.as_mut().now_or_never().is_none());
  eventually(|| tracker.count() == 1).await;
  receiver.stop();
  assert_eq!(
    rx::first_value_from(receiver.decryption_state())
      .await
      .unwrap()
      .pending,
    0
  );
  receiver.event_store().remove(&first.id);
  receiver.ingest(second.clone()).await.unwrap();
  let mut resumed = subscribe(incoming(receiver.receive()));
  assert_eq!(
    next_result(&mut resumed).await,
    Read::Success {
      event: second,
      rumor
    }
  );
  tracker.gate.notify_one();
  assert_eq!(parked.await, Err(MessageError::Cancelled));
  assert_eq!(tracker.count(), 3);
}

#[tokio::test]
async fn admission_failure_keeps_the_candidate_available_for_a_later_pull() {
  let tracker = Arc::new(TrackingSigner {
    pause: 1,
    ..Default::default()
  });
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    max_queued: 1,
    ..tracker.options()
  })
  .unwrap();
  let (occupied, first) = envelope(1).await;
  let (event, rumor) = envelope(2).await;
  let manual = receiver.unlock(Some(&occupied), Default::default());
  tokio::pin!(manual);
  assert!(manual.as_mut().now_or_never().is_none());
  eventually(|| tracker.count() == 1).await;
  receiver.ingest(event.clone()).await.unwrap();
  let Some(Read::Failed { failure, .. }) = receiver.read_next(Default::default()).await.unwrap()
  else {
    panic!("busy inbox silently lost an envelope")
  };
  assert_eq!(failure.cause, MessageError::Busy);
  assert_eq!(failure.stage, Stage::Envelope);
  assert!(receiver.core().progress.lock().failure(&event.id).is_none());
  tracker.gate.notify_one();
  assert_eq!(manual.await, Ok(Some(first)));
  assert_eq!(
    receiver.read_next(Default::default()).await,
    Ok(Some(Read::Success { event, rumor }))
  );
  assert_eq!(receiver.read_next(Default::default()).await, Ok(None));
}

#[tokio::test]
async fn classifier_panics_leave_the_original_signer_cause_visible_for_manual_retry() {
  let tracker = Arc::<TrackingSigner>::default();
  *tracker.denied.lock() = Some(SignerError::Decryption);
  let mut options = tracker.options();
  options.retry_policy.classify = Some(Arc::new(|_| panic!("classification plugin crashed")));
  let receiver = GiftWrapReceiver::new(options).unwrap();
  let (event, rumor) = envelope(1).await;
  receiver.ingest(event.clone()).await.unwrap();
  let Some(Read::Failed { failure, .. }) = receiver.read_next(Default::default()).await.unwrap()
  else {
    panic!("unexpected signer success")
  };
  assert_eq!(failure.code, Code::DecryptionFailed);
  assert_eq!(failure.retry, Retry::Manual);
  assert_eq!(
    failure.cause,
    MessageError::Content(ContentError::Signer(SignerError::Decryption))
  );
  *tracker.denied.lock() = None;
  assert_eq!(
    receiver.retry(&event.id, Default::default()).await,
    Ok(Read::Success { event, rumor })
  );
}

#[tokio::test(start_paused = true)]
async fn the_reader_deadline_during_a_checkpoint_is_distinct_from_a_database_failure() {
  let records = Arc::new(Checkpoints {
    gate_status: Some(Status::Processing),
    ..Default::default()
  });
  let receiver = GiftWrapReceiver::new(GiftWrapReceiverOptions {
    decryption_timeout: Duration::from_secs(2),
    timeout: Duration::from_secs(10),
    ..records.options()
  })
  .unwrap();
  let (event, _) = envelope(1).await;
  receiver.ingest(event).await.unwrap();
  let reader = receiver.read_next(Default::default());
  tokio::pin!(reader);
  assert!(reader.as_mut().now_or_never().is_none());
  eventually(|| !records.writes.lock().is_empty()).await;
  tokio::time::advance(Duration::from_secs(3)).await;
  assert!(reader.as_mut().now_or_never().is_none());
  records.gate.notify_one();
  let Some(Read::Failed { failure, .. }) = reader.await.unwrap() else {
    panic!("deadline ignored")
  };
  assert_eq!(failure.stage, Stage::Checkpoint);
  assert_eq!(failure.code, Code::Timeout);
  assert_eq!(failure.cause, MessageError::Timeout);
  assert_eq!(records.last().failure.unwrap().code, Code::Timeout);
}

#[tokio::test]
async fn checkpoint_retry_times_match_javascript_fractional_milliseconds_and_invalid_values() {
  let (event, _) = envelope(1).await;
  let mut row = failed(&event, Stage::Wrap, Retry::Automatic);
  assert_eq!(
    serde_json::from_value::<GiftWrapProcessingRecord>(row.clone())
      .unwrap()
      .retry_at,
    None
  );
  for invalid in [Value::Null, json!(-0.25), json!("5")] {
    row["retryAt"] = invalid;
    assert!(serde_json::from_value::<GiftWrapProcessingRecord>(row.clone()).is_err());
  }
  row["retryAt"] = json!(u64::MAX - 1);
  assert_eq!(
    serde_json::from_value::<GiftWrapProcessingRecord>(row.clone())
      .unwrap()
      .retry_at,
    Some(u64::MAX - 1)
  );
  row["retryAt"] = json!(1_730_000_000_000.25);
  let record = serde_json::from_value::<GiftWrapProcessingRecord>(row).unwrap();
  assert_eq!(record.retry_at, Some(1_730_000_000_001));
}
