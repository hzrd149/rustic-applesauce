use super::*;
use crate::Filter;
use crate::extra::messages::{
  LegacyMessagesClientOptions, MemoryMessageStorage, MessagePool, MessageStorage, incoming,
  tests::{FakePool, signed, signer},
};
use crate::helpers::{ContentError, EncryptedContentCache};
use crate::store::EventStore;
use async_trait::async_trait;
use futures_util::StreamExt;
use serde_json::json;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::Semaphore;

fn request(content: &str) -> LegacyMessageSendRequest {
  LegacyMessageSendRequest {
    recipient: signer(2).public_key(),
    content: content.into(),
    ..Default::default()
  }
}
fn options(pool: Arc<dyn MessagePool>) -> LegacyMessagesClientOptions {
  let mut options =
    LegacyMessagesClientOptions::new(signer(1).public_key(), EventStore::new(), pool);
  options.signer = Some(signer(1));
  options.fallback_relays = vec!["wss://fallback.test".to_owned()];
  options.timeout = Duration::from_millis(5);
  options
}
fn create(options: LegacyMessagesClientOptions) -> (LegacyMessagesClient, LegacyConversation) {
  let client = LegacyMessagesClient::new(options).unwrap();
  let conversation = client.conversation(&signer(2).public_key()).unwrap();
  (client, conversation)
}
async fn eventually(test: impl Fn() -> bool) {
  tokio::time::timeout(Duration::from_secs(3), async {
    while !test() {
      tokio::task::yield_now().await;
    }
  })
  .await
  .unwrap()
}
async fn state(message: &PreparedLegacyMessage) -> LegacyPublicationState {
  rx::first_value_from(message.state()).await.unwrap()
}

#[tokio::test]
async fn legacy_preparation_freezes_delivery_routes_plaintext_and_signature_until_acceptance() {
  let pool = Arc::new(FakePool::default());
  let mut opts = options(pool.clone());
  opts.emojis = vec![Emoji {
    shortcode: "crab".into(),
    url: "https://cdn.test/crab".into(),
    address: None,
  }];
  let (client, conversation) = create(opts);
  let reader = conversation.receiver();
  assert_eq!(reader.correspondent, signer(2).public_key());
  assert_eq!(reader.pubkey(), client.pubkey());
  assert_eq!(client.emojis().len(), 1);
  assert!(!rx::first_value_from(conversation.sending()).await.unwrap());
  let mut availability =
    incoming(client.discover_observable(&reader.correspondent, Default::default()));
  let empty = availability.next().await.unwrap().unwrap();
  assert!(empty.can_send && empty.has_fallback && empty.relays.is_empty());
  assert_eq!(empty.support, RecipientSupport::Unknown);
  assert_eq!(conversation.discover().await.unwrap(), empty);
  let store = client.event_store();
  store.add(signed(2, 10002, 20, "", vec![]).await).unwrap();
  assert_eq!(
    availability.next().await.unwrap().unwrap().support,
    RecipientSupport::Unsupported
  );
  store
    .add(
      signed(
        2,
        10050,
        20,
        "",
        vec![vec!["relay".into(), "wss://dm.test".into()]],
      )
      .await,
    )
    .unwrap();
  assert_eq!(
    availability.next().await.unwrap().unwrap().relays,
    ["wss://dm.test/"]
  );
  store
    .add(
      signed(
        2,
        10002,
        21,
        "",
        vec![vec!["r".into(), "wss://in.test/".into(), "read".into()]],
      )
      .await,
    )
    .unwrap();
  let advertised = availability.next().await.unwrap().unwrap();
  assert_eq!(advertised.support, RecipientSupport::Supported);
  assert_eq!(
    client.discover(&reader.correspondent).await.unwrap(),
    advertised
  );
  store
    .add(
      signed(
        1,
        10002,
        20,
        "",
        vec![vec!["r".into(), "wss://out.test".into(), "write".into()]],
      )
      .await,
    )
    .unwrap();
  let mut pending = incoming(conversation.pending_publications());
  assert!(pending.next().await.unwrap().unwrap().is_empty());
  let prepared = client.prepare_send(request("hello :crab:")).await.unwrap();
  let id = &prepared.message.id;
  let first = loop {
    let entries = pending.next().await.unwrap().unwrap();
    if let Some(first) = entries.first() {
      break first.message.clone();
    }
  };
  assert_eq!(first, prepared.message);
  assert_eq!(client.plaintext(id).as_deref(), Some("hello :crab:"));
  assert_ne!(prepared.message.content, "hello :crab:");
  assert!(crate::signers::verify_event(&prepared.message));
  assert!(prepared.message.tags.iter().any(|tag| tag[0] == "emoji"));
  assert!(!store.has_event(id));
  store.add(signed(2, 10050, 21, "", vec![]).await).unwrap();
  let mut states = incoming(prepared.state());
  assert_eq!(
    states.next().await.unwrap().unwrap(),
    LegacyPublicationState::Prepared
  );
  pool.answers.lock().push_back(Err(MessageError::Rejected));
  assert_eq!(prepared.publish().await, Err(MessageError::Rejected));
  assert_eq!(
    states.next().await.unwrap().unwrap(),
    LegacyPublicationState::Publishing
  );
  assert_eq!(
    states.next().await.unwrap().unwrap(),
    LegacyPublicationState::Failed(MessageError::Rejected)
  );
  let event = conversation
    .publish(id.as_str(), Default::default())
    .await
    .unwrap();
  assert_eq!(event, prepared.message);
  assert_eq!(
    states.next().await.unwrap().unwrap(),
    LegacyPublicationState::Publishing
  );
  assert_eq!(
    states.next().await.unwrap().unwrap(),
    LegacyPublicationState::Accepted
  );
  assert_eq!(prepared.publish().await.unwrap(), event);
  assert_eq!(client.plaintext(id).as_deref(), Some("hello :crab:"));
  assert!(pending.next().await.unwrap().unwrap().is_empty());
  assert_eq!(pool.sent.lock().len(), 2);
  assert_eq!(
    pool.sent.lock()[0].0,
    ["wss://dm.test/", "wss://in.test/", "wss://out.test/"]
  );
  {
    let sent = pool.sent.lock();
    assert_eq!(sent[0], sent[1]);
  }
  assert_eq!(store.get_event(id), Some(event.clone()));
  let child = client
    .reply(&event, "hello".into(), Default::default())
    .await
    .unwrap();
  assert!(child.tags.iter().any(|t| t[0] == "e" && t[1] == *id));
  assert_eq!(client.timeline(1).len(), 1);
  conversation.stop();
  assert!(states.next().await.is_none());
  assert_eq!(prepared.publish().await, Err(MessageError::Cancelled));
  assert_eq!(
    incoming(prepared.state()).next().await,
    Some(Err(MessageError::Cancelled))
  );
  assert_eq!(
    rx::first_value_from(conversation.publication_state(id.as_str()))
      .await
      .unwrap(),
    LegacyPublicationState::Accepted
  );
  conversation.dispose();
  while let Some(update) = pending.next().await {
    assert!(update.is_ok());
  }
  assert_eq!(
    incoming(prepared.state()).next().await,
    Some(Err(MessageError::Disposed))
  );
  assert_eq!(prepared.publish().await, Err(MessageError::Disposed));
  assert!(conversation.discard_publication(&prepared).await.is_err());
  assert!(conversation.prepare_send(request("late")).await.is_err());
  assert!(
    conversation
      .prepare_draft(Default::default())
      .await
      .is_err()
  );
  assert!(conversation.load_publications().await.is_err());
  assert!(
    incoming(conversation.pending_publications())
      .next()
      .await
      .unwrap()
      .is_err()
  );
  assert!(conversation.discover().await.is_err());
  conversation.dispose();
}

#[derive(Default)]
struct Storage {
  data: MemoryMessageStorage,
  reject_read: AtomicBool,
  reject_write: AtomicBool,
  reject_remove: AtomicBool,
}
#[async_trait]
impl MessageStorage for Storage {
  async fn get_item(&self, key: &str) -> Result<Option<String>, MessageError> {
    if self.reject_read.swap(false, Ordering::Relaxed) {
      return Err(MessageError::Storage);
    }
    self.data.get_item(key).await
  }
  async fn set_item(&self, key: &str, value: String) -> Result<(), MessageError> {
    if self.reject_write.swap(false, Ordering::Relaxed) {
      return Err(MessageError::Storage);
    }
    self.data.set_item(key, value).await
  }
  async fn remove_item(&self, key: &str) -> Result<(), MessageError> {
    if self.reject_remove.swap(false, Ordering::Relaxed) {
      return Err(MessageError::Storage);
    }
    self.data.remove_item(key).await
  }
}

#[tokio::test]
async fn durable_legacy_outbox_restores_without_signer_and_never_resurrects_clean_terminal_entries()
{
  let pool = Arc::new(FakePool::default());
  let storage = Arc::new(Storage::default());
  let mut opts = options(pool.clone());
  opts.publication_storage = Some(storage.clone());
  let (_, original) = create(opts.clone());
  let key = original.storage_key();
  storage.reject_read.store(true, Ordering::Relaxed);
  assert_eq!(
    original.prepare_send(request("not loaded")).await.err(),
    Some(MessageError::Storage)
  );
  let (a, b) = tokio::join!(
    original.prepare_send(request("one")),
    original.prepare_send(request("two"))
  );
  let (a, b) = (a.unwrap(), b.unwrap());
  let current = original.load_publications().await.unwrap();
  assert_eq!(current.len(), 2);
  let serialized = storage.get_item(&key).await.unwrap().unwrap();
  assert!(!serialized.contains(r#""content":"one""#));
  assert!(serialized.contains("preparedAt"));
  storage.reject_write.store(true, Ordering::Relaxed);
  assert_eq!(
    original.prepare_send(request("three")).await.err(),
    Some(MessageError::Storage)
  );
  assert_eq!(storage.get_item(&key).await.unwrap().unwrap(), serialized);
  assert_eq!(original.load_publications().await.unwrap().len(), 2);
  original.stop();
  assert_eq!(
    original.discard_publication(&a).await,
    Err(MessageError::Cancelled)
  );
  let valid = original.load_publications().await.unwrap();
  assert_eq!(valid.len(), 2);
  let (_, second) = create(opts.clone());
  assert_eq!(
    second.discard_publication(&a).await,
    Err(MessageError::ForeignPublication)
  );
  original.dispose();
  opts.signer = None;
  let (_, restored) = create(opts.clone());
  storage.reject_read.store(true, Ordering::Relaxed);
  assert_eq!(
    restored
      .publish(a.message.id.as_str(), Default::default())
      .await,
    Err(MessageError::Storage)
  );
  assert_eq!(
    restored.publish("unknown", Default::default()).await,
    Err(MessageError::NotLoaded)
  );
  let mut errors = rx::latest(restored.errors());
  storage.reject_write.store(true, Ordering::Relaxed);
  let a_id = a.message.id.as_str();
  let b_id = b.message.id.as_str();
  let recovered = restored.load_publications().await.unwrap();
  let first = recovered.iter().find(|h| h.message.id == a_id).unwrap();
  let second = recovered.iter().find(|h| h.message.id == b_id).unwrap();
  assert_eq!(state(first).await, LegacyPublicationState::Prepared);
  let (result, error) = tokio::join!(biased;errors.next(),first.publish());
  assert_eq!(error.unwrap(), a.message);
  let result = result.unwrap();
  assert_eq!(result.operation, MessageClientOperation::Storage);
  assert_eq!(result.error, MessageError::Storage);
  assert_eq!(result.event_id.as_deref(), Some(a_id));
  assert_eq!(state(first).await, LegacyPublicationState::Accepted);
  assert_eq!(first.publish().await.unwrap(), a.message);
  assert_eq!(pool.sent.lock().len(), 1);
  assert_eq!(restored.load_publications().await.unwrap().len(), 1);
  storage.reject_remove.store(true, Ordering::Relaxed);
  assert_eq!(
    restored.discard_publication(b_id).await,
    Err(MessageError::Storage)
  );
  assert_eq!(state(second).await, LegacyPublicationState::Prepared);
  restored.discard_publication(second).await.unwrap();
  restored.discard_publication(b_id).await.unwrap();
  assert_eq!(state(second).await, LegacyPublicationState::Discarded);
  assert_eq!(second.publish().await, Err(MessageError::Discarded));
  assert_eq!(storage.get_item(&key).await.unwrap(), None);
  assert!(restored.load_publications().await.unwrap().is_empty());
  assert!(create(opts).1.load_publications().await.unwrap().is_empty());
}

#[tokio::test]
async fn durable_publications_reject_malformed_duplicate_tampered_and_wrong_account_records() {
  let pool = Arc::new(FakePool::default());
  let storage = Arc::new(Storage::default());
  let mut opts = options(pool);
  opts.publication_storage = Some(storage.clone());
  let (_, chat) = create(opts.clone());
  let prepared = chat.prepare_send(request("test")).await.unwrap();
  let key = chat.storage_key();
  let record = storage.get_item(&key).await.unwrap().unwrap();
  let entry = serde_json::from_str::<serde_json::Value>(&record).unwrap()["messages"][0].clone();
  let mut tampered = entry.clone();
  tampered["event"]["content"] = json!("tampered");
  let mut wrong_peer = entry.clone();
  wrong_peer["event"]["tags"][0][1] = json!(signer(3).public_key());
  let mut wrong_author = entry.clone();
  wrong_author["event"]["pubkey"] = json!(signer(3).public_key());
  let mut wrong_kind = entry.clone();
  wrong_kind["event"]["kind"] = json!(1);
  let mut unsafe_time = entry.clone();
  unsafe_time["preparedAt"] = json!(9_007_199_254_740_992u64);
  let mut invalid_urls = entry.clone();
  invalid_urls["relays"] = json!(["https://bad.test"]);
  let mut empty = entry.clone();
  empty["relays"] = json!([]);
  for data in [
    "invalid".to_owned(),
    json!({"version":2,"messages":[]}).to_string(),
    json!({"version":1,"messages":[entry,entry]}).to_string(),
  ]
  .into_iter()
  .chain(
    [
      tampered,
      wrong_peer,
      wrong_author,
      wrong_kind,
      unsafe_time,
      invalid_urls,
      empty,
    ]
    .into_iter()
    .map(|one| json!({"version":1,"messages":[one]}).to_string()),
  ) {
    storage.set_item(&key, data.clone()).await.unwrap();
    let (_, bad) = create(opts.clone());
    assert_eq!(
      bad.load_publications().await.err(),
      Some(MessageError::InvalidData)
    );
    assert_eq!(storage.get_item(&key).await.unwrap().unwrap(), data);
  }
  storage.set_item(&key, record).await.unwrap();
  opts.event_store.set_verify_event(Some(Arc::new(|_| false)));
  let (_, bad) = create(opts.clone());
  assert_eq!(
    bad.load_publications().await.err(),
    Some(MessageError::InvalidData)
  );
  opts.event_store.set_verify_event(Some(Arc::new(|_| true)));
  assert_eq!(
    bad.load_publications().await.unwrap()[0].message,
    prepared.message
  );
}

struct LatePool {
  started: AtomicUsize,
  gate: Semaphore,
  reject: AtomicBool,
}
#[async_trait]
impl MessagePool for LatePool {
  fn request(&self, _: Vec<String>, _: Vec<Filter>) -> Rx<Event, MessageError> {
    rx::empty::<Event>()
      .with_error_type()
      .into_cloneable_boxed()
  }
  fn subscription(&self, urls: Vec<String>, filters: Vec<Filter>) -> Rx<Event, MessageError> {
    self.request(urls, filters)
  }
  async fn publish_observed(
    &self,
    relays: Vec<String>,
    event: Event,
    _: crate::relay::protocol::RelayAuthOptions,
  ) -> Result<Vec<String>, MessageError> {
    self.publish(relays.clone(), event).await?;
    Ok(relays)
  }
  async fn publish(&self, _: Vec<String>, _: Event) -> Result<(), MessageError> {
    self.started.fetch_add(1, Ordering::Release);
    self.gate.acquire().await.unwrap().forget();
    if self.reject.load(Ordering::Acquire) {
      Err(MessageError::Rejected)
    } else {
      Ok(())
    }
  }
}

#[tokio::test]
async fn cancellation_stops_observing_a_publication_while_late_relay_settlement_stays_canonical() {
  let pool = Arc::new(LatePool {
    started: AtomicUsize::new(0),
    gate: Semaphore::new(0),
    reject: AtomicBool::new(true),
  });
  let (_, chat) = create(options(pool.clone()));
  let prepared = chat.prepare_send(request("late")).await.unwrap();
  let id = prepared.message.id.as_str();
  for attempt in 1..=2 {
    let signal = CancellationToken::new();
    let options = MessageOperationOptions {
      signal: signal.clone(),
    };
    let (result, ()) = tokio::join!(prepared.publish_with_options(options), async {
      eventually(|| pool.started.load(Ordering::Acquire) == attempt).await;
      assert_eq!(prepared.publish().await, Err(MessageError::Busy));
      if attempt == 1 {
        signal.cancel()
      } else {
        chat.stop()
      }
    });
    assert_eq!(result, Err(MessageError::Cancelled));
    assert_eq!(
      chat.publish(id, Default::default()).await,
      Err(MessageError::Busy)
    );
    assert_eq!(chat.discard_publication(id).await, Err(MessageError::Busy));
    assert_eq!(
      prepared.delivery.current(),
      LegacyPublicationState::Publishing
    );
    pool.gate.add_permits(1);
    eventually(|| !*prepared.delivery.gate.lock()).await;
    if attempt == 1 {
      assert_eq!(
        prepared.delivery.current(),
        LegacyPublicationState::Prepared
      );
      pool.reject.store(false, Ordering::Release);
    }
  }
  assert_eq!(
    prepared.delivery.current(),
    LegacyPublicationState::Accepted
  );
  assert_eq!(
    chat.publish(id, Default::default()).await.unwrap(),
    prepared.message
  );
  let accepted = chat.event_store().get_cached_event(id).unwrap();
  let relays = crate::helpers::get_seen_relays(&accepted).unwrap();
  assert_eq!(
    relays.iter().map(String::as_str).collect::<Vec<_>>(),
    ["wss://fallback.test/"]
  );
  assert_eq!(pool.started.load(Ordering::Acquire), 2);
}

struct BrokenCache;
#[async_trait]
impl EncryptedContentCache for BrokenCache {
  async fn get_item(&self, _: &str) -> Result<Option<String>, ContentError> {
    Ok(None)
  }
  async fn set_item(&self, _: &str, _: &str) -> Result<(), ContentError> {
    Err(ContentError::Storage("read-only".into()))
  }
}

#[tokio::test]
async fn legacy_draft_preparation_clears_the_current_draft_and_reports_auxiliary_storage_failures()
{
  let storage = Arc::new(Storage::default());
  let mut opts = options(Arc::new(FakePool::default()));
  opts.draft_storage = Some(storage.clone());
  opts.publication_storage = Some(storage.clone());
  let (_, chat) = create(opts);
  assert_eq!(
    chat.prepare_draft(Default::default()).await.err(),
    Some(MessageError::NoDraft)
  );
  let mut drafts = incoming(chat.draft());
  assert!(drafts.next().await.unwrap().unwrap().is_none());
  let draft = MessageDraft {
    content: "draft".into(),
    ..Default::default()
  };
  chat.set_draft(draft.clone()).await.unwrap();
  assert_eq!(
    drafts.next().await.unwrap().unwrap().unwrap().content,
    draft.content
  );
  let current = chat.load_draft().await.unwrap().unwrap();
  chat.send(request("other")).await.unwrap();
  assert!(Arc::ptr_eq(
    &current,
    &chat.load_draft().await.unwrap().unwrap()
  ));
  let prepared = chat.prepare_draft(Default::default()).await.unwrap();
  assert_eq!(
    chat.decryptor().plaintext(&prepared.message.id).as_deref(),
    Some("draft")
  );
  assert!(chat.load_draft().await.unwrap().is_none());
  chat.set_draft(draft.clone()).await.unwrap();
  storage.reject_remove.store(true, Ordering::Relaxed);
  let mut errors = rx::latest(chat.errors());
  let (error, result) = tokio::join!(biased;errors.next(),chat.prepare_draft(Default::default()));
  assert_eq!(error.unwrap().event_id, Some(result.unwrap().message.id));
  chat.clear_draft().await.unwrap();
  chat.set_draft(draft).await.unwrap();
  storage.reject_write.store(true, Ordering::Relaxed);
  assert_eq!(
    chat.prepare_draft(Default::default()).await.err(),
    Some(MessageError::Storage)
  );
  assert!(chat.load_draft().await.unwrap().is_some());
  let mut opts = options(Arc::new(FakePool::default()));
  opts.decryption_cache = Some(Arc::new(BrokenCache));
  let (_, chat) = create(opts);
  let mut errors = rx::latest(chat.errors());
  let (error, message) =
    tokio::join!(biased;errors.next(),chat.prepare_send(request("unsaved plaintext")));
  assert_eq!(error.unwrap().event_id, Some(message.unwrap().message.id));
}

#[tokio::test]
async fn mirrored_expiration_uses_the_newest_valid_duration_and_honors_explicit_values() {
  let mut opts = options(Arc::new(FakePool::default()));
  opts.mirror_expiration = true;
  let (_, chat) = create(opts);
  let now = unix_now();
  assert_eq!(chat.get_expiration(now), None);
  for (i, s) in [
    None,
    Some("abc"),
    Some("9007199254740992"),
    Some("1"),
    Some("9999999999999999999999999999"),
  ]
  .into_iter()
  .enumerate()
  {
    let mut tags = vec![vec!["p".into(), chat.pubkey().into()]];
    if let Some(value) = s {
      tags.push(vec!["expiration".into(), value.into()]);
    }
    let event = signed(2, 4, now + i as u64, "encrypted", tags).await;
    chat.event_store().add(event);
    assert_eq!(chat.get_expiration(now), None);
  }
  let incomplete = signed(
    2,
    4,
    now + 50,
    "encrypted",
    vec![
      vec!["p".into(), chat.pubkey().into()],
      vec!["expiration".into()],
    ],
  )
  .await;
  chat.event_store().add(incomplete).unwrap();
  assert_eq!(chat.get_expiration(now), None);
  let t = now + 100;
  let expires = t + 60;
  let event = signed(
    2,
    4,
    t,
    "encrypted",
    vec![
      vec!["p".into(), chat.pubkey().into()],
      vec!["expiration".into(), expires.to_string()],
    ],
  )
  .await;
  let tie = signed(2, 4, t, "another", event.tags.clone()).await;
  chat.event_store().add(tie).unwrap();
  chat.event_store().add(event).unwrap();
  assert_eq!(chat.get_expiration(now), Some(now + 60));
  let message = chat
    .prepare_send(request("temporary"))
    .await
    .unwrap()
    .message;
  assert!(message.tags.contains(&vec![
    "expiration".into(),
    (message.created_at + 60).to_string()
  ]));
  let message = chat
    .prepare_send(LegacyMessageSendRequest {
      expiration: Some(t),
      emojis: vec![Emoji {
        shortcode: "test".into(),
        url: "https://cdn.test".into(),
        address: None,
      }],
      ..request(":test:")
    })
    .await
    .unwrap()
    .message;
  assert!(
    message
      .tags
      .contains(&vec!["expiration".into(), t.to_string()])
  );
}

#[tokio::test]
async fn legacy_signing_identity_discovery_and_deadlines_are_checked_before_publishing() {
  let pool = Arc::new(FakePool::default());
  let mut opts = options(pool.clone());
  opts.signer = None;
  let (client, chat) = create(opts.clone());
  assert_eq!(
    client.send(request("x")).await,
    Err(MessageError::SignerUnavailable)
  );
  assert_eq!(
    LegacyConversation::new(&client, "bad").err().unwrap(),
    MessageError::InvalidPubkey
  );
  assert_eq!(
    client.discover("bad").await,
    Err(MessageError::InvalidPubkey)
  );
  assert_eq!(
    client
      .prepare_send(LegacyMessageSendRequest::default())
      .await
      .err(),
    Some(MessageError::InvalidPubkey)
  );
  assert_eq!(
    client.send(Default::default()).await,
    Err(MessageError::InvalidPubkey)
  );
  let invalid = signed(1, 4, 1, "invalid", vec![]).await;
  assert_eq!(
    client
      .reply(&invalid, "test".into(), Default::default())
      .await,
    Err(MessageError::InvalidMessage)
  );
  assert_eq!(
    chat
      .reply(&invalid, "test".into(), Default::default())
      .await,
    Err(MessageError::InvalidMessage)
  );
  let signal = CancellationToken::new();
  signal.cancel();
  let cancelled = MessageOperationOptions { signal };
  assert_eq!(
    chat.prepare_draft(cancelled.clone()).await.err(),
    Some(MessageError::Cancelled)
  );
  assert_eq!(
    incoming(chat.discover_observable(cancelled.clone()))
      .next()
      .await,
    Some(Err(MessageError::Cancelled))
  );
  assert_eq!(
    chat.send_with_options(request("early"), cancelled).await,
    Err(MessageError::Cancelled)
  );
  assert_eq!(
    chat
      .send(LegacyMessageSendRequest {
        recipient: signer(3).public_key(),
        ..request("peer")
      })
      .await,
    Err(MessageError::InvalidPubkey)
  );
  opts.signer = Some(signer(3));
  assert_eq!(
    create(opts.clone()).1.send(request("wrong key")).await,
    Err(MessageError::SignerMismatch)
  );
  opts.signer = Some(signer(1));
  opts.fallback_relays.clear();
  let (_, no_relays) = create(opts.clone());
  assert!(!no_relays.discover().await.unwrap().can_send);
  assert_eq!(
    no_relays.send(request("nowhere")).await,
    Err(MessageError::NoRelays)
  );
  opts.action_timeout = Duration::from_millis(5);
  opts.timeout = Duration::from_secs(10);
  let (_, timeout) = create(opts);
  assert_eq!(
    timeout.send(request("late")).await,
    Err(MessageError::Timeout)
  );
  assert!(pool.sent.lock().is_empty());
}

use crate::factory::EventTemplate;
use crate::signers::{Signer, SignerError};

struct DelayedStorage {
  inner: Storage,
  delay: Mutex<Option<&'static str>>,
  blocked: Semaphore,
  resume: Semaphore,
  key_requests: AtomicUsize,
  reject: AtomicBool,
}
impl DelayedStorage {
  fn pause(action: &'static str) -> Arc<Self> {
    Arc::new(Self {
      inner: Storage::default(),
      delay: Mutex::new(Some(action)),
      blocked: Semaphore::new(0),
      resume: Semaphore::new(0),
      key_requests: AtomicUsize::new(0),
      reject: AtomicBool::new(false),
    })
  }
  async fn pause_once(&self, action: &str) {
    if self
      .delay
      .lock()
      .take_if(|expected| *expected == action)
      .is_some()
    {
      self.blocked.add_permits(1);
      self.resume.acquire().await.unwrap().forget();
    }
  }
  async fn wait(&self) {
    tokio::time::timeout(Duration::from_secs(3), self.blocked.acquire())
      .await
      .unwrap()
      .unwrap()
      .forget();
  }
  fn release(&self) {
    self.resume.add_permits(1);
  }
  fn check(&self) -> Result<(), SignerError> {
    if self.reject.swap(false, Ordering::Relaxed) {
      Err(SignerError::Rejected)
    } else {
      Ok(())
    }
  }
}
#[async_trait]
impl Signer for DelayedStorage {
  fn supports_nip04(&self) -> bool {
    true
  }
  async fn get_public_key(&self) -> Result<String, SignerError> {
    self.key_requests.fetch_add(1, Ordering::Relaxed);
    self.pause_once("key").await;
    self.check()?;
    Ok(signer(1).public_key())
  }
  async fn nip04_encrypt(&self, public_key: &str, text: &str) -> Result<String, SignerError> {
    self.pause_once("encrypt").await;
    self.check()?;
    signer(1).nip04_encrypt(public_key, text).await
  }
  async fn sign_event(&self, template: EventTemplate) -> Result<Event, SignerError> {
    self.pause_once("sign").await;
    self.check()?;
    signer(1).sign_event(template).await
  }
}
#[async_trait]
impl MessageStorage for DelayedStorage {
  async fn get_item(&self, key: &str) -> Result<Option<String>, MessageError> {
    self.pause_once("read").await;
    self.inner.get_item(key).await
  }
  async fn set_item(&self, key: &str, value: String) -> Result<(), MessageError> {
    self.pause_once("write").await;
    self.inner.set_item(key, value).await
  }
  async fn remove_item(&self, key: &str) -> Result<(), MessageError> {
    self.pause_once("remove").await;
    self.inner.remove_item(key).await
  }
}
#[async_trait]
impl EncryptedContentCache for DelayedStorage {
  async fn get_item(&self, _: &str) -> Result<Option<String>, ContentError> {
    Ok(None)
  }
  async fn set_item(&self, _: &str, _: &str) -> Result<(), ContentError> {
    self.pause_once("cache").await;
    Ok(())
  }
}

fn draft(content: &str) -> MessageDraft {
  MessageDraft {
    content: content.into(),
    reply_to: Some("ab".repeat(32)),
    expiration: Some(unix_now() + 600),
    ..Default::default()
  }
}

fn cancel_at(stage: &str, signal: &CancellationToken, chat: &LegacyConversation) {
  match stage {
    "abort" => signal.cancel(),
    "stop" => chat.stop(),
    "dispose" => chat.dispose(),
    _ => unreachable!(),
  }
}

#[tokio::test]
async fn legacy_preparation_keeps_activity_through_signer_and_storage_and_settles_failure() {
  for stage in ["key", "encrypt", "sign", "read", "write", "cache"] {
    for fail in [false, true] {
      if fail && stage == "cache" {
        continue;
      }
      let storage = DelayedStorage::pause(stage);
      let mut opts = options(Arc::new(FakePool::default()));
      opts.publication_storage = Some(storage.clone());
      opts.decryption_cache = Some(storage.clone());
      opts.signer = Some(storage.clone());
      let (_, chat) = create(opts);
      let mut activity = rx::latest(chat.sending());
      assert_eq!(activity.next().await, Some(false));
      let (prepared, ()) = tokio::join!(chat.prepare_send(request("first")), async {
        storage.wait().await;
        assert_eq!(activity.next().await, Some(true));
        assert!(rx::first_value_from(chat.sending()).await.unwrap());
        assert_eq!(
          chat
            .prepare_send(LegacyMessageSendRequest {
              recipient: "invalid".into(),
              ..Default::default()
            })
            .await
            .err(),
          Some(MessageError::InvalidPubkey)
        );
        assert!(rx::first_value_from(chat.sending()).await.unwrap());
        if fail {
          match stage {
            "read" => storage.inner.reject_read.store(true, Ordering::Relaxed),
            "write" => storage.inner.reject_write.store(true, Ordering::Relaxed),
            _ => storage.reject.store(true, Ordering::Relaxed),
          }
        }
        storage.release();
      });
      assert_eq!(prepared.is_err(), fail, "at {stage}");
      assert_eq!(activity.next().await, Some(false));
      assert_eq!(chat.load_publications().await.unwrap().is_empty(), fail);
    }
  }
}

#[tokio::test]
async fn legacy_draft_handoff_forwards_metadata_and_preserves_a_replacement_with_identical_text() {
  for replacement in ["same", "different", ""] {
    let storage = DelayedStorage::pause("sign");
    let mut opts = options(Arc::new(FakePool::default()));
    opts.draft_storage = Some(storage.clone());
    opts.signer = Some(storage.clone());
    let (_, chat) = create(opts.clone());
    let snapshot = draft("same");
    chat.set_draft(snapshot.clone()).await.unwrap();
    let (_, restored) = create(opts);
    let mut next = snapshot.clone();
    next.content = replacement.into();
    let (result, ()) = tokio::join!(restored.prepare_draft(Default::default()), async {
      storage.wait().await;
      restored.set_draft(next.clone()).await.unwrap();
      storage.release();
    });
    let prepared = result.unwrap();
    assert!(
      prepared
        .message
        .tags
        .iter()
        .any(|tag| tag[0] == "e" && tag[1] == snapshot.reply_to.as_deref().unwrap())
    );
    assert!(prepared.message.tags.contains(&vec![
      "expiration".into(),
      snapshot.expiration.unwrap().to_string()
    ]));
    assert_eq!(
      restored
        .decryptor()
        .plaintext(&prepared.message.id)
        .as_deref(),
      Some("same")
    );
    assert!(!restored.event_store().has_event(&prepared.message.id));
    prepared.publish().await.unwrap();
    prepared.publish().await.unwrap();
    assert!(restored.load_draft().await.unwrap().as_deref() == Some(&next));
    let again = restored.prepare_draft(Default::default()).await.unwrap();
    assert_eq!(
      restored.decryptor().plaintext(&again.message.id).as_deref(),
      Some(replacement)
    );
    assert!(restored.load_draft().await.unwrap().is_none());
    let prompts = storage.key_requests.load(Ordering::Relaxed);
    assert_eq!(
      restored.prepare_draft(Default::default()).await.err(),
      Some(MessageError::NoDraft)
    );
    assert_eq!(storage.key_requests.load(Ordering::Relaxed), prompts);
  }
}

#[tokio::test]
async fn legacy_draft_cancellation_during_read_sign_or_commit_keeps_the_saved_version() {
  for stage in ["read", "key", "sign", "write"] {
    for cancel in ["abort", "stop", "dispose"] {
      let storage = DelayedStorage::pause(stage);
      let mut opts = options(Arc::new(FakePool::default()));
      opts.signer = Some(storage.clone());
      opts.draft_storage = Some(if stage == "write" {
        Arc::new(Storage::default())
      } else {
        storage.clone()
      });
      opts.publication_storage = Some(storage.clone());
      let (_, initial) = create(opts.clone());
      initial.set_draft(draft("keep")).await.unwrap();
      let (_, chat) = create(opts.clone());
      let signal = CancellationToken::new();
      let (result, ()) = tokio::join!(
        chat.prepare_draft(MessageOperationOptions {
          signal: signal.clone()
        }),
        async {
          storage.wait().await;
          assert!(rx::first_value_from(chat.sending()).await.unwrap());
          cancel_at(cancel, &signal, &chat);
        }
      );
      assert_eq!(result.err(), Some(MessageError::Cancelled));
      assert!(!rx::first_value_from(chat.sending()).await.unwrap());
      storage.release();
      if stage == "read" {
        assert_eq!(storage.key_requests.load(Ordering::Relaxed), 0);
      }
      drop(chat.0.queue.lock().await);
      let (_, fresh) = create(opts);
      assert_eq!(fresh.load_draft().await.unwrap().unwrap().content, "keep");
      assert_eq!(
        fresh.load_publications().await.unwrap().len(),
        usize::from(stage == "write")
      );
    }
  }
}

#[tokio::test]
async fn legacy_drafts_return_retained_deliveries_after_cancellation_and_queue_edits_after_removal()
{
  for cancel in ["abort", "stop", "dispose"] {
    let delayed = DelayedStorage::pause("remove");
    let mut opts = options(Arc::new(FakePool::default()));
    opts.draft_storage = Some(delayed.clone());
    opts.publication_storage = Some(Arc::new(Storage::default()));
    let (_, chat) = create(opts.clone());
    chat.set_draft(draft("keep")).await.unwrap();
    let snapshot = chat.load_draft().await.unwrap().unwrap();
    let signal = CancellationToken::new();
    let generation = chat.context().unwrap();
    let handle = chat.prepare_send(request("keep")).await.unwrap();
    cancel_at(cancel, &signal, &chat);
    let handle = chat
      .finish_draft(&snapshot, handle, &generation, &signal)
      .await;
    let (_, fresh) = create(opts);
    assert_eq!(fresh.load_draft().await.unwrap().unwrap().content, "keep");
    assert_eq!(
      fresh.load_publications().await.unwrap()[0].message,
      handle.message
    );
    if cancel == "abort" {
      assert_eq!(handle.publish().await.unwrap(), handle.message);
    } else {
      assert!(handle.publish().await.is_err());
    }
    if cancel == "stop" {
      let renewed = chat.load_publications().await.unwrap().pop().unwrap();
      assert_eq!(renewed.publish().await.unwrap(), handle.message);
    }
    let signal = CancellationToken::new();
    let (prepared, ()) = tokio::join!(
      fresh.prepare_draft(MessageOperationOptions {
        signal: signal.clone()
      }),
      async {
        delayed.wait().await;
        cancel_at(cancel, &signal, &fresh);
        assert!(rx::first_value_from(fresh.sending()).await.unwrap());
        if cancel == "dispose" {
          delayed.release();
        } else {
          let change = fresh.set_draft(draft("newer"));
          tokio::pin!(change);
          assert!(futures_util::poll!(&mut change).is_pending());
          delayed.release();
          change.await.unwrap();
        }
      }
    );
    assert!(!prepared.unwrap().message.id.is_empty());
    assert!(!rx::first_value_from(fresh.sending()).await.unwrap());
    if cancel != "dispose" {
      assert_eq!(fresh.load_draft().await.unwrap().unwrap().content, "newer");
    }
  }
}

#[tokio::test]
async fn a_cancelled_legacy_draft_removal_still_reports_storage_failure_and_returns_a_handle() {
  let storage = DelayedStorage::pause("remove");
  let mut opts = options(Arc::new(FakePool::default()));
  opts.draft_storage = Some(storage.clone());
  let (_, chat) = create(opts);
  chat.set_draft(draft("keep")).await.unwrap();
  let signal = CancellationToken::new();
  let mut errors = rx::latest(chat.errors());
  let (error, result, ()) = tokio::join!(biased;errors.next(),chat.prepare_draft(MessageOperationOptions{signal:signal.clone()}),async{
    storage.wait().await;
    signal.cancel();
    storage.inner.reject_remove.store(true,Ordering::Relaxed);
    storage.release();
  });
  let error = error.unwrap();
  assert_eq!(error.operation, MessageClientOperation::Storage);
  assert_eq!(error.event_id, Some(result.unwrap().message.id));
  assert_eq!(chat.load_draft().await.unwrap().unwrap().content, "keep");
}

#[tokio::test]
async fn an_expired_legacy_signer_prompt_releases_sending_and_cannot_retain_a_late_result() {
  let storage = DelayedStorage::pause("sign");
  let mut opts = options(Arc::new(FakePool::default()));
  opts.action_timeout = Duration::from_millis(100);
  opts.signer = Some(storage.clone());
  let (_, chat) = create(opts);
  let (result, ()) = tokio::join!(chat.prepare_send(request("timeout")), storage.wait());
  assert_eq!(result.err(), Some(MessageError::Timeout));
  storage.release();
  assert!(!rx::first_value_from(chat.sending()).await.unwrap());
  assert!(chat.load_publications().await.unwrap().is_empty());
}

#[tokio::test]
async fn legacy_acceptance_is_visible_before_cleanup_and_disposal_releases_state_observers() {
  let storage = DelayedStorage::pause("remove");
  let pool = Arc::new(FakePool::default());
  let mut opts = options(pool.clone());
  opts.publication_storage = Some(storage.clone());
  let (_, chat) = create(opts);
  let prepared = chat.prepare_send(request("cleanup")).await.unwrap();
  let id = prepared.message.id.as_str();
  let (result, ()) = tokio::join!(prepared.publish(), async {
    storage.wait().await;
    assert!(rx::first_value_from(chat.sending()).await.unwrap());
    let mut states = incoming(prepared.state());
    assert_eq!(
      states.next().await,
      Some(Ok(LegacyPublicationState::Accepted))
    );
    assert_eq!(
      rx::first_value_from(chat.publication_state(id))
        .await
        .unwrap(),
      LegacyPublicationState::Accepted
    );
    assert_eq!(
      chat.publish(id, Default::default()).await,
      Err(MessageError::Busy)
    );
    assert_eq!(chat.discard_publication(id).await, Err(MessageError::Busy));
    chat.dispose();
    assert!(states.next().await.is_none());
  });
  assert_eq!(result, Err(MessageError::Cancelled));
  assert_eq!(
    incoming(prepared.state()).next().await,
    Some(Err(MessageError::Disposed))
  );
  assert_eq!(
    chat.discard_publication(id).await,
    Err(MessageError::Disposed)
  );
  storage.release();
  eventually(|| !*prepared.delivery.gate.lock()).await;
  assert!(
    storage
      .inner
      .get_item(&chat.storage_key())
      .await
      .unwrap()
      .is_none()
  );
  assert_eq!(pool.sent.lock().len(), 1);
}

#[tokio::test]
async fn legacy_outbox_retries_only_dirty_cleanup_after_unrelated_durable_writes() {
  let storage = Arc::new(Storage::default());
  let pool = Arc::new(FakePool::default());
  let mut opts = options(pool.clone());
  opts.publication_storage = Some(storage.clone());
  let (_, chat) = create(opts);
  let saved = || async {
    chat
      .parse(
        &storage
          .get_item(&chat.storage_key())
          .await
          .unwrap()
          .unwrap(),
      )
      .unwrap()
      .into_iter()
      .map(|item| item.event.id)
      .collect::<Vec<_>>()
  };
  let accepted = chat.prepare_send(request("accept")).await.unwrap();
  storage.reject_remove.store(true, Ordering::Relaxed);
  accepted.publish().await.unwrap();
  assert!(!rx::first_value_from(chat.sending()).await.unwrap());
  let discarded = chat.prepare_send(request("discard")).await.unwrap();
  chat.discard_publication(&discarded).await.unwrap();
  let pending = chat.prepare_send(request("pending")).await.unwrap();
  assert_eq!(
    saved().await,
    [accepted.message.id.clone(), pending.message.id.clone()]
  );
  chat
    .publish(accepted.message.id.as_str(), Default::default())
    .await
    .unwrap();
  assert_eq!(saved().await, std::slice::from_ref(&pending.message.id));
  let next = chat.prepare_send(request("next")).await.unwrap();
  assert_eq!(saved().await, [pending.message.id, next.message.id]);
  assert_eq!(pool.sent.lock().len(), 1);
  assert_eq!(state(&accepted).await, LegacyPublicationState::Accepted);
  assert_eq!(state(&discarded).await, LegacyPublicationState::Discarded);
}

#[tokio::test]
async fn legacy_failed_deliveries_share_lazy_recovery_and_reject_forged_or_stale_handles() {
  let storage = DelayedStorage::pause("none");
  let pool = Arc::new(FakePool::default());
  let mut opts = options(pool.clone());
  opts.publication_storage = Some(storage.clone());
  let (_, chat) = create(opts.clone());
  let original = chat.prepare_send(request("recover")).await.unwrap();
  let mut forged = original.clone();
  forged.message.content = "forged".into();
  assert_eq!(
    forged.publish().await,
    Err(MessageError::ForeignPublication)
  );
  let (_, other) = create(opts.clone());
  assert_eq!(
    other.publish(&original, Default::default()).await,
    Err(MessageError::ForeignPublication)
  );
  assert!(pool.sent.lock().is_empty());
  pool.answers.lock().push_back(Err(MessageError::Rejected));
  assert_eq!(
    chat.publish(&original, Default::default()).await,
    Err(MessageError::Rejected)
  );
  assert_eq!(
    state(&original).await,
    LegacyPublicationState::Failed(MessageError::Rejected)
  );
  assert!(!rx::first_value_from(chat.sending()).await.unwrap());
  chat.dispose();
  assert_eq!(original.publish().await, Err(MessageError::Disposed));
  let pool = Arc::new(LatePool {
    started: AtomicUsize::new(0),
    gate: Semaphore::new(0),
    reject: AtomicBool::new(false),
  });
  opts.pool = pool.clone();
  opts.signer = None;
  *storage.delay.lock() = Some("read");
  let (_, reloaded) = create(opts);
  let id = original.message.id.as_str();
  let (first, ()) = tokio::join!(reloaded.publish(id, Default::default()), async {
    storage.wait().await;
    assert!(rx::first_value_from(reloaded.sending()).await.unwrap());
    let second = reloaded.publish(id, Default::default());
    tokio::pin!(second);
    assert!(futures_util::poll!(&mut second).is_pending());
    storage.release();
    assert_eq!(second.await, Err(MessageError::Busy));
    eventually(|| pool.started.load(Ordering::Acquire) == 1).await;
    let pending = rx::first_value_from(reloaded.pending_publications())
      .await
      .unwrap();
    assert_eq!(pending[0].message, original.message);
    assert_eq!(pending[0].publish().await, Err(MessageError::Busy));
    pool.gate.add_permits(1);
  });
  assert_eq!(first.unwrap(), original.message);
  assert_eq!(pool.started.load(Ordering::Acquire), 1);
  assert!(reloaded.load_publications().await.unwrap().is_empty());
}

#[tokio::test]
async fn sending_emits_before_immediate_failures_and_once_for_nested_preparation() {
  let (_owner, conversation) = create(options(Arc::new(FakePool::default())));
  let states = Arc::new(Mutex::new(Vec::new()));
  let activity = states.clone();
  let _lifetime = conversation
    .sending()
    .subscribe_with_callback(move |sending| activity.lock().push(sending), drop);
  assert_eq!(*states.lock(), [false]);
  assert_eq!(
    conversation.prepare_draft(Default::default()).await.err(),
    Some(MessageError::NoDraft)
  );
  assert_eq!(*states.lock(), [false, true, false]);
  conversation.set_draft(draft("saved")).await.unwrap();
  let prepared = conversation
    .prepare_draft(Default::default())
    .await
    .unwrap();
  assert_eq!(*states.lock(), [false, true, false, true, false]);
  prepared.publish().await.unwrap();
  assert_eq!(
    *states.lock(),
    [false, true, false, true, false, true, false]
  );
}

#[tokio::test]
async fn legacy_concurrent_sends_keep_activity_until_independent_publications_and_cleanup_finish() {
  let storage = DelayedStorage::pause("remove");
  let pool = Arc::new(LatePool {
    started: AtomicUsize::new(0),
    gate: Semaphore::new(0),
    reject: AtomicBool::new(false),
  });
  let mut opts = options(pool.clone());
  opts.publication_storage = Some(storage.clone());
  let (_, chat) = create(opts);
  let mut activity = rx::latest(chat.sending());
  assert_eq!(activity.next().await, Some(false));
  let first = chat.send(request("a"));
  let second = chat.send(request("b"));
  let (a, b, ()) = tokio::join!(first, second, async {
    eventually(|| pool.started.load(Ordering::Acquire) == 2).await;
    assert_eq!(activity.next().await, Some(true));
    pool.gate.add_permits(1);
    eventually(|| chat.0.sending.count() == 2).await;
    assert!(rx::first_value_from(chat.sending()).await.unwrap());
    pool.gate.add_permits(1);
    storage.wait().await;
    assert!(rx::first_value_from(chat.sending()).await.unwrap());
    storage.release();
  });
  assert_ne!(a.unwrap().id, b.unwrap().id);
  assert_eq!(activity.next().await, Some(false));
  assert!(chat.load_publications().await.unwrap().is_empty());
}

#[tokio::test]
async fn legacy_discovery_and_send_survive_unsubscribing_an_unrelated_viewport() {
  for preparation_first in [true, false] {
    let storage = DelayedStorage::pause("none");
    let pool = Arc::new(LatePool {
      started: AtomicUsize::new(0),
      gate: Semaphore::new(0),
      reject: AtomicBool::new(false),
    });
    let mut opts = options(pool.clone());
    opts.signer = Some(storage.clone());
    let (_, chat) = create(opts);
    let published = chat.prepare_send(request("publish")).await.unwrap();
    *storage.delay.lock() = Some("key");
    let mut watcher = incoming(chat.watch());
    assert!(futures_util::poll!(watcher.next()).is_pending());
    let mut discovery = incoming(chat.discover_observable(Default::default()));
    let (a, b, ()) = tokio::join!(
      published.publish(),
      chat.prepare_send(request("prepare")),
      async {
        storage.wait().await;
        eventually(|| pool.started.load(Ordering::Acquire) == 1).await;
        drop(watcher);
        assert!(discovery.next().await.unwrap().unwrap().can_send);
        if preparation_first {
          storage.release();
        } else {
          pool.gate.add_permits(1);
        }
        eventually(|| chat.0.sending.count() == 1).await;
        assert!(rx::first_value_from(chat.sending()).await.unwrap());
        if preparation_first {
          pool.gate.add_permits(1);
        } else {
          storage.release();
        }
      }
    );
    assert_eq!(a.unwrap(), published.message);
    let pending = b.unwrap();
    let late = pending.state();
    chat.stop();
    let recovered = chat.load_publications().await.unwrap().pop().unwrap();
    assert_eq!(
      incoming(late).next().await,
      Some(Err(MessageError::Cancelled))
    );
    assert_eq!(pending.publish().await, Err(MessageError::Cancelled));
    pool.gate.add_permits(1);
    assert_eq!(
      chat.publish(&recovered, Default::default()).await.unwrap(),
      pending.message
    );
    assert_eq!(pending.publish().await, Err(MessageError::Cancelled));
    assert!(!rx::first_value_from(chat.sending()).await.unwrap());
  }
}

#[tokio::test]
async fn per_protocol_draft_adapters_preserve_conversation_keys_and_serialized_edits() {
  use crate::extra::messages::{WrappedMessagesClient, WrappedMessagesClientOptions};
  let storage = DelayedStorage::pause("write");
  let pool = Arc::new(FakePool::default());
  let mut opts = options(pool.clone());
  opts.draft_storage = Some(storage.clone());
  let (client, chat) = create(opts.clone());
  let key = format!("draft:{}", chat.id());
  let mut first = draft("first");
  let writing = chat.set_draft(first.clone());
  first.content = "mutated".to_owned();
  let (saved, edited, cleared, ()) = tokio::join!(biased;writing,chat.set_draft(draft("second")),chat.clear_draft(),async{
    storage.wait().await;
    assert!(storage.inner.get_item(&key).await.unwrap().is_none());
    storage.release();
  });
  saved.unwrap();
  edited.unwrap();
  cleared.unwrap();
  assert!(chat.load_draft().await.unwrap().is_none());
  assert!(storage.inner.get_item(&key).await.unwrap().is_none());
  storage
    .inner
    .set_item(
      &key,
      r#"{"version":1,"draft":{"content":"old"}}"#.to_owned(),
    )
    .await
    .unwrap();
  *storage.delay.lock() = Some("read");
  let (_, restored) = create(opts);
  let (old, edit, ()) = tokio::join!(biased;restored.load_draft(),restored.set_draft(draft("new")),async{
    storage.wait().await;
    storage.release();
  });
  assert_eq!(old.unwrap().unwrap().content, "old");
  edit.unwrap();
  assert_eq!(restored.load_draft().await.unwrap().unwrap().content, "new");
  let mut a = incoming(restored.draft());
  let mut b = incoming(restored.draft());
  let (a, b) = tokio::join!(a.next(), b.next());
  assert!(Arc::ptr_eq(
    &a.unwrap().unwrap().unwrap(),
    &b.unwrap().unwrap().unwrap()
  ));
  assert!(
    client
      .conversation(&signer(1).public_key())
      .unwrap()
      .load_draft()
      .await
      .unwrap()
      .is_none()
  );
  let wrapped = |adapter: Arc<dyn MessageStorage>| {
    let mut opts =
      WrappedMessagesClientOptions::new(signer(1).public_key(), EventStore::new(), pool.clone());
    opts.draft_storage = Some(adapter);
    WrappedMessagesClient::new(opts).unwrap()
  };
  let participants = vec![signer(2).public_key()];
  let same = wrapped(storage.clone())
    .conversation(&participants)
    .unwrap();
  assert_eq!(same.id, chat.id());
  assert_eq!(same.load_draft().await.unwrap().unwrap().content, "new");
  let separate = wrapped(Arc::new(Storage::default()))
    .conversation(&participants)
    .unwrap();
  assert!(separate.load_draft().await.unwrap().is_none());
  client.dispose();
  assert_eq!(chat.set_draft(first).await, Err(MessageError::Disposed));
  assert_eq!(chat.clear_draft().await, Err(MessageError::Disposed));
  assert!(storage.inner.get_item(&key).await.unwrap().is_some());
}

#[tokio::test]
async fn legacy_replies_keep_expiration_and_outgoing_only_threads_do_not_share_cancellation() {
  let pool = Arc::new(LatePool {
    started: AtomicUsize::new(0),
    gate: Semaphore::new(0),
    reject: AtomicBool::new(false),
  });
  let (client, chat) = create(options(pool.clone()));
  let own = client.conversation(client.pubkey()).unwrap();
  let prepare_signal = MessageOperationOptions::default();
  let peer = client
    .prepare_send_with_options(request("same"), prepare_signal.clone())
    .await
    .unwrap();
  prepare_signal.signal.cancel();
  let other = client.prepare_send(request("same")).await.unwrap();
  assert_ne!(other.message.id, peer.message.id);
  let pending = chat.load_publications().await.unwrap();
  assert_eq!(
    pending.iter().map(|m| &m.message.id).collect::<Vec<_>>(),
    [&peer.message.id, &other.message.id]
  );
  let private = own
    .prepare_send(LegacyMessageSendRequest {
      content: "myself".into(),
      ..Default::default()
    })
    .await
    .unwrap();
  let (a, b, ()) = tokio::join!(peer.publish(), private.publish(), async {
    eventually(|| pool.started.load(Ordering::Acquire) == 2).await;
    assert!(rx::first_value_from(chat.sending()).await.unwrap());
    assert!(rx::first_value_from(own.sending()).await.unwrap());
    chat.stop();
    eventually(|| chat.0.sending.count() == 0).await;
    assert!(rx::first_value_from(own.sending()).await.unwrap());
    pool.gate.add_permits(2);
  });
  assert_eq!(a, Err(MessageError::Cancelled));
  assert_eq!(b.unwrap(), private.message);
  assert_eq!(peer.publish().await, Err(MessageError::Cancelled));
  eventually(|| !*peer.delivery.gate.lock()).await;
  let listed = client
    .conversations(Default::default())
    .collect::<Vec<_>>()
    .await;
  assert!(
    listed
      .iter()
      .any(|entry| entry.as_ref().unwrap().id == chat.id())
  );
  let parent = signed(
    2,
    4,
    unix_now(),
    "encrypted",
    vec![vec!["p".into(), client.pubkey().into()]],
  )
  .await;
  let expires = unix_now() + 3600;
  pool.gate.add_permits(1);
  let reply = client
    .reply(
      &parent,
      "answer".into(),
      LegacyReplyOptions {
        expiration: Some(expires),
        ..Default::default()
      },
    )
    .await
    .unwrap();
  assert!(
    reply
      .tags
      .contains(&vec!["expiration".into(), expires.to_string()])
  );
  assert!(
    reply
      .tags
      .iter()
      .any(|tag| tag[0] == "e" && tag[1] == parent.id)
  );
  assert_eq!(
    own
      .reply(&parent, "incorrect".into(), Default::default())
      .await,
    Err(MessageError::InvalidMessage)
  );
  client.dispose();
  assert_eq!(
    client
      .reply(&parent, "disposed".into(), Default::default())
      .await,
    Err(MessageError::Disposed)
  );
}

#[tokio::test]
async fn disposing_during_storage_restore_drops_the_late_snapshot() {
  let storage = DelayedStorage::pause("read");
  let mut configured = options(Arc::new(FakePool::default()));
  configured.publication_storage = Some(storage.clone());
  let (_owner, chat) = create(configured);
  storage
    .inner
    .data
    .set_item(&chat.storage_key(), r#"{"version":1,"messages":[]}"#.into())
    .await
    .unwrap();
  let (result, ()) = tokio::join!(chat.load_publications(), async {
    storage.wait().await;
    chat.dispose();
    storage.release();
  });
  assert_eq!(result.err(), Some(MessageError::Disposed));
  assert!(chat.0.entries.lock().is_empty());
  assert!(chat.0.pending.borrow().is_empty());
}

#[tokio::test]
async fn conversation_errors_report_read_failures_and_ignore_unaddressed_replies() {
  let pool = Arc::new(FakePool::default());
  pool.failures.lock().push_back(MessageError::Relay);
  let (owner, chat) = create(options(pool));
  assert!(owner == owner.clone());
  let mut failures = rx::latest(chat.errors());
  let (report, ()) = tokio::join!(biased;failures.next(),async{chat.start().unwrap();});
  assert_eq!(report.unwrap().operation, MessageClientOperation::Read);
  let parent = signed(1, 4, 50, "data", vec![vec!["p".into(), "not-a-key".into()]]).await;
  owner.event_store().add(parent.clone()).unwrap();
  assert_eq!(
    owner
      .reply(&parent, "reply".into(), Default::default())
      .await,
    Err(MessageError::InvalidPubkey)
  );
  assert!(
    owner
      .conversations(Default::default())
      .next()
      .await
      .is_none()
  );
  owner.dispose();
}
