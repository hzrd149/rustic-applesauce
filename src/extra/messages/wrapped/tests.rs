use super::super::{
  MemoryConversationIndexStore, MemoryMessageStorage, MessageDraft, RecipientSupport, UploadedFile,
  incoming,
  tests::{FakePool, signed, signer},
};
use super::*;
use crate::common::helpers::{get_gift_wrap_cached_rumor, get_wrapped_message_parent};
use crate::factory::EventTemplate;
use crate::helpers::{ContentError, EncryptedContentCache, Rumor, get_event_hash};
use crate::relay::protocol::{AuthRequirement, ClientMessage, RelayAuthContext};
use crate::rx::BehaviorSubject;
use crate::store::{AsyncRumorStore, RumorStore};
use async_trait::async_trait;
use futures_util::TryStreamExt;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio::sync::Semaphore;

fn key(id: u8) -> String {
  signer(id).public_key()
}
fn request(text: &str) -> WrappedMessageSendRequest {
  WrappedMessageSendRequest {
    recipients: vec![key(2)],
    content: text.into(),
    ..Default::default()
  }
}
fn options(pool: Arc<dyn MessagePool>) -> WrappedMessagesClientOptions {
  let mut options = WrappedMessagesClientOptions::new(key(1), EventStore::new(), pool);
  options.signer = Some(signer(1));
  options.fallback_relays = vec!["wss://fallback.test".to_owned()];
  options.timeout = Duration::from_millis(10);
  options
}
fn emoji(code: &str) -> Emoji {
  Emoji {
    shortcode: code.into(),
    url: format!("https://cdn.test/{code}"),
    address: None,
  }
}
async fn advertise(store: &EventStore, id: u8, t: u64) {
  let address = format!("wss://dm-{id}.test");
  store
    .add(signed(id, 10050, t, "", vec![vec!["relay".into(), address]]).await)
    .unwrap();
}
async fn client(options: WrappedMessagesClientOptions) -> WrappedMessagesClient {
  advertise(&options.event_store, 1, 1).await;
  advertise(&options.event_store, 2, 1).await;
  WrappedMessagesClient::new(options).unwrap()
}
fn rumor(peer: u8, t: u64, participants: &[u8]) -> Event {
  let mut rumor = Rumor {
    pubkey: key(peer),
    id: String::new(),
    template: EventTemplate {
      kind: 14,
      tags: participants
        .iter()
        .map(|id| vec!["p".into(), key(*id)])
        .collect(),
      created_at: t,
      content: format!("message {t}"),
    },
  };
  rumor.id = get_event_hash(&rumor);
  rumor.into()
}
async fn eventually(test: impl Fn() -> bool) {
  tokio::time::timeout(Duration::from_secs(3), async {
    while !test() {
      tokio::task::yield_now().await
    }
  })
  .await
  .unwrap()
}

#[tokio::test]
async fn wrapped_sessions_prepare_distinct_envelopes_and_retry_only_failed_recipients() {
  let pool = Arc::new(FakePool::default());
  let mut opt = options(pool.clone());
  let mut emojis = BehaviorSubject::<Vec<Emoji>>::shared(vec![emoji("crab")]);
  opt.emoji_stream = Some(emojis.clone().into_cloneable_boxed());
  let owner = client(opt).await;
  assert_eq!(owner.pubkey(), key(1));
  assert_eq!(
    owner.signer().unwrap().get_public_key().await.unwrap(),
    key(1)
  );
  assert!(Arc::ptr_eq(
    &owner.pool(),
    &(pool.clone() as Arc<dyn MessagePool>)
  ));
  assert_eq!(owner.emojis(), vec![emoji("crab")]);
  assert_eq!(owner.message_filters().len(), 2);
  assert_eq!(
    rx::first_value_from(owner.status()).await.unwrap(),
    WrappedMessagesStatus::Idle
  );
  assert!(!rx::first_value_from(owner.busy()).await.unwrap());
  let availability = owner.discover(&[key(2), key(2)]).await.unwrap();
  assert!(availability.can_send);
  assert_eq!(availability.recipients.len(), 2);
  assert_eq!(availability.support, RecipientSupport::Supported);
  let expiry = unix_now() + 600;
  let request = WrappedMessageSendRequest {
    expiration: Some(expiry),
    envelope_expiration: Some(expiry + 10),
    recipients: vec![key(2), key(2)],
    ..request("😺 :crab: :fox: nostr:npub1hello")
  };
  let options = MessageOperationOptions::default();
  let prepared = owner
    .prepare_send_with_options(request.clone(), options.clone())
    .await
    .unwrap();
  options.signal.cancel();
  let _ = emojis.on_next(vec![emoji("fox")]);
  let next = owner.prepare_send(request.clone()).await.unwrap();
  let message = &prepared.message;
  assert_eq!(message.content, request.content);
  assert!(message.sig.is_empty());
  assert_eq!(message.kind, 14);
  assert_eq!(message.tags.iter().filter(|t| t[0] == "p").count(), 1);
  assert!(
    message
      .tags
      .iter()
      .any(|t| t[0] == "emoji" && t[1] == "crab")
  );
  assert!(
    next
      .message
      .tags
      .iter()
      .any(|t| t[0] == "emoji" && t[1] == "fox")
  );
  assert!(
    message
      .tags
      .contains(&vec!["expiration".into(), expiry.to_string()])
  );
  let initial = prepared.publications();
  assert_eq!(initial.len(), 2);
  assert_ne!(initial[0].event_id, initial[1].event_id);
  assert_ne!(initial[0].event_id, next.publications()[0].event_id);
  assert_eq!(
    rx::first_value_from(owner.publications()).await.unwrap()[&message.id],
    WrappedPublicationState::Prepared
  );
  let publication_states = Arc::new(Mutex::new(Vec::new()));
  let snapshots = publication_states.clone();
  let id = message.id.clone();
  let _publication = owner.publications().subscribe_with_callback(
    move |updates| snapshots.lock().push(updates.get(&id).copied()),
    drop,
  );
  pool
    .answers
    .lock()
    .extend([Err(MessageError::Rejected), Ok(())]);
  let mut errors = rx::latest(owner.errors());
  let activity = Arc::new(Mutex::new(Vec::new()));
  let changes = activity.clone();
  let _busy = owner
    .busy()
    .subscribe_with_callback(move |busy| changes.lock().push(busy), drop);
  let (error, result) = tokio::join!(biased;errors.next(),prepared.publish());
  assert_eq!(*activity.lock(), [false, true, false]);
  assert_eq!(
    *publication_states.lock(),
    [
      Some(WrappedPublicationState::Prepared),
      Some(WrappedPublicationState::Publishing),
      Some(WrappedPublicationState::Failed),
    ]
  );
  let failure = error.unwrap();
  assert_eq!(failure.operation, MessageClientOperation::Send);
  let MessageError::Incomplete(incomplete) = result.unwrap_err() else {
    panic!()
  };
  assert_eq!(&incomplete.rumor, message);
  assert_eq!(incomplete.publications, prepared.publications());
  assert_eq!(
    incomplete.to_string(),
    "DM publication incomplete: 1/2 envelopes accepted"
  );
  assert!(!incomplete.publications[0].accepted);
  assert!(incomplete.publications[1].accepted);
  assert_eq!(
    incomplete.publications[0].error,
    Some(MessageError::Rejected.to_string())
  );
  assert_eq!(
    rx::first_value_from(owner.publications()).await.unwrap()[&message.id],
    WrappedPublicationState::Failed
  );
  assert_eq!(
    owner.rumor_store().get_event(&message.id).as_ref(),
    Some(message)
  );
  assert!(!owner.event_store().has_event(&message.id));
  assert!(pool.reads.lock().is_empty());
  assert_eq!(prepared.publish().await.unwrap(), *message);
  assert_eq!(prepared.publish().await.unwrap(), *message);
  assert_eq!(
    *activity.lock(),
    [false, true, false, true, false, true, false]
  );
  assert_eq!(
    rx::first_value_from(owner.publications()).await.unwrap()[&message.id],
    WrappedPublicationState::Accepted
  );
  assert!(
    prepared
      .publications()
      .iter()
      .all(|p| p.accepted && p.error.is_none())
  );
  let sent = pool.sent.lock().clone();
  assert_eq!(sent.len(), 3);
  assert_eq!(sent[0], sent[2]);
  assert_eq!(sent[0].0, ["wss://dm-2.test/"]);
  assert_eq!(sent[1].0, ["wss://dm-1.test/"]);
  assert_eq!(sent[0].1.kind, 1059);
  assert!(
    sent[1]
      .1
      .tags
      .contains(&vec!["expiration".into(), (expiry + 10).to_string()])
  );
  assert!(!sent[0].1.content.contains(":crab:"));
  assert!(sent[0].1.tags.iter().all(|t| t[0] != "emoji"));
  let cached = owner.event_store().get_cached_event(&sent[1].1.id).unwrap();
  assert_eq!(
    get_gift_wrap_cached_rumor(&cached).unwrap().as_ref(),
    message
  );
  assert_eq!(owner.timeline(10), std::slice::from_ref(message));
  assert_eq!(
    rx::first_value_from(owner.gift_wraps()).await.unwrap(),
    [sent[1].1.clone()]
  );
  let state = rx::first_value_from(owner.decryption_state())
    .await
    .unwrap();
  assert_eq!((state.total, state.unlocked, state.locked), (1, 1, 0));
  let peer = WrappedMessagesClient::new({
    let mut opt = options_for_peer(pool.clone(), 2);
    opt.event_store = EventStore::new();
    opt
  })
  .unwrap();
  peer.event_store().add(sent[0].1.clone()).unwrap();
  assert_eq!(
    rx::first_value_from(peer.decryption_state())
      .await
      .unwrap()
      .locked,
    1
  );
  peer
    .unlock(Some(&sent[0].1), Default::default())
    .await
    .unwrap();
  peer.retry_decryption(&sent[0].1).await.unwrap();
  assert_eq!(peer.timeline(4), std::slice::from_ref(message));
  owner.stop();
  assert_eq!(next.publish().await, Err(MessageError::Cancelled));
  owner.dispose();
  use WrappedPublicationState::{Accepted, Failed, Prepared, Publishing};
  assert_eq!(
    *publication_states.lock(),
    [
      Some(Prepared),
      Some(Publishing),
      Some(Failed),
      Some(Publishing),
      Some(Accepted),
      Some(Publishing),
      Some(Accepted),
      None,
    ]
  );
  assert_eq!(prepared.publish().await, Err(MessageError::Disposed));
  let _ = emojis.on_next(vec![]);
  assert_eq!(owner.emojis(), vec![emoji("fox")]);
  assert!(
    rx::first_value_from(owner.publications())
      .await
      .unwrap()
      .is_empty()
  );
}
fn options_for_peer(pool: Arc<dyn MessagePool>, peer: u8) -> WrappedMessagesClientOptions {
  let mut opt = options(pool);
  opt.pubkey = key(peer);
  opt.signer = Some(signer(peer));
  opt
}

#[tokio::test]
async fn wrapped_relay_discovery_requires_all_recipients_including_the_owner_before_signing() {
  let pool = Arc::new(FakePool::default());
  let mut opts = options(pool.clone());
  let owner = WrappedMessagesClient::new(opts.clone()).unwrap();
  assert_eq!(owner.discover(&[]).await, Err(MessageError::InvalidPubkey));
  assert_eq!(
    owner.discover(&["no".into()]).await,
    Err(MessageError::InvalidPubkey)
  );
  assert_eq!(
    owner.discover(&[key(2)]).await.unwrap().support,
    RecipientSupport::Unknown
  );
  assert_eq!(
    owner.send(Default::default()).await,
    Err(MessageError::InvalidPubkey)
  );
  assert_eq!(
    owner.send(request("nothing")).await,
    Err(MessageError::NoRelays)
  );
  owner
    .event_store()
    .add(signed(2, 10050, 1, "", vec![]).await)
    .unwrap();
  let absent = owner.discover(&[key(2)]).await.unwrap();
  assert_eq!(absent.support, RecipientSupport::Unsupported);
  assert!(!absent.can_send);
  opts.signer = None;
  let read_only = WrappedMessagesClient::new(opts.clone()).unwrap();
  assert_eq!(
    read_only.prepare_send(request("test")).await.err(),
    Some(MessageError::SignerUnavailable)
  );
  opts.signer = Some(signer(2));
  assert_eq!(
    WrappedMessagesClient::new(opts)
      .unwrap()
      .send(request("test"))
      .await,
    Err(MessageError::SignerMismatch)
  );
  assert!(pool.sent.lock().is_empty());
  owner.dispose();
  assert_eq!(owner.discover(&[key(2)]).await, Err(MessageError::Disposed));
  assert_eq!(
    owner.send(request("gone")).await,
    Err(MessageError::Disposed)
  );
  assert_eq!(owner.start().await, Err(MessageError::Disposed));
  assert_eq!(owner.set_auto_unlock(true), Err(MessageError::Disposed));
  assert_eq!(
    owner.unlock(None, Default::default()).await,
    Err(MessageError::Disposed)
  );
  assert_eq!(owner.authenticate("x").await, Err(MessageError::Disposed));
  assert_eq!(owner.authenticate_all().await, Err(MessageError::Disposed));
  assert_eq!(
    owner.index_conversations(Default::default()).await,
    Err(MessageError::Disposed)
  );
  assert_eq!(
    owner.conversations(Default::default()).next().await,
    Some(Err(MessageError::Disposed))
  );
  assert_eq!(
    owner.load_history(Default::default()).await,
    Err(MessageError::Disposed)
  );
  assert_eq!(
    owner.conversation(&key(2)).err(),
    Some(MessageError::Disposed)
  );
}

#[tokio::test]
async fn wrapped_conversations_scope_history_replies_and_drafts_to_exact_participants() {
  let pool = Arc::new(FakePool::default());
  let mut opt = options(pool.clone());
  let store = RumorStore::new();
  opt.rumor_store = Some(store.clone());
  opt.draft_storage = Some(Arc::new(MemoryMessageStorage::default()));
  let owner = client(opt).await;
  let chat = owner.conversation(&key(2)).unwrap();
  let same = owner.conversation(&vec![key(2), key(1), key(2)]).unwrap();
  assert_eq!(chat.id, same.id);
  assert_eq!(chat.participants.len(), 2);
  assert_eq!(chat.filter.authors.as_ref().unwrap(), &chat.participants);
  assert_eq!(chat.filter.tags["#p"], chat.participants);
  assert_eq!(chat.client().pubkey(), owner.pubkey());
  assert!(store.ptr_eq(chat.rumor_store()));
  let own = WrappedConversation::new(
    owner.clone(),
    &key(1),
    ConversationDraftState::new("x".into(), None, None),
  )
  .unwrap();
  assert!(own.filter.tags.is_empty());
  let mut drafts = incoming(chat.draft());
  assert!(drafts.next().await.unwrap().unwrap().is_none());
  same
    .set_draft(MessageDraft {
      content: "draft".into(),
      ..Default::default()
    })
    .await
    .unwrap();
  assert_eq!(
    drafts.next().await.unwrap().unwrap().unwrap().content,
    "draft"
  );
  assert_eq!(chat.load_draft().await.unwrap().unwrap().content, "draft");
  chat.clear_draft().await.unwrap();
  assert!(same.load_draft().await.unwrap().is_none());
  let first = rumor(2, 20, &[1]);
  let other = rumor(2, 21, &[1, 3]);
  assert!(chat.matches(&first));
  assert!(!chat.matches(&other));
  assert_eq!(
    chat
      .reply(&other, request("foreign"), Default::default())
      .await,
    Err(MessageError::InvalidMessage)
  );
  store.add(first.clone()).unwrap();
  store.add(other.clone()).unwrap();
  let loaded = chat
    .get_messages(Default::default(), Default::default())
    .await
    .unwrap();
  assert_eq!(loaded, std::slice::from_ref(&first));
  // Native limits apply before the exact participant check.
  assert!(
    chat
      .get_messages(
        Filter {
          limit: Some(1),
          ..Default::default()
        },
        Default::default()
      )
      .await
      .unwrap()
      .is_empty()
  );
  let mut timeline = rx::latest(chat.timeline(Default::default()));
  assert_eq!(timeline.next().await.unwrap(), std::slice::from_ref(&first));
  let reply = chat
    .reply(
      &first,
      WrappedMessageSendRequest {
        recipients: vec![key(3)],
        ..request("reply")
      },
      Default::default(),
    )
    .await
    .unwrap();
  assert_eq!(get_wrapped_message_parent(&reply), Some(first.id.as_str()));
  assert!(chat.matches(&reply));
  assert_eq!(
    rx::first_value_from(chat.replies(&first.id, Default::default()))
      .await
      .unwrap(),
    std::slice::from_ref(&reply)
  );
  let reply2 = owner
    .reply(&reply, "client reply".into(), Default::default())
    .await
    .unwrap();
  assert!(chat.matches(&reply2));
  assert_eq!(get_wrapped_message_parent(&reply2), Some(reply.id.as_str()));
  assert_eq!(
    chat
      .send(
        WrappedMessageSendRequest {
          content: "plain".into(),
          ..Default::default()
        },
        Default::default()
      )
      .await
      .unwrap()
      .content,
    "plain"
  );
  let cancelled = MessageOperationOptions::default();
  cancelled.signal.cancel();
  assert_eq!(
    chat.get_messages(Default::default(), cancelled).await,
    Err(MessageError::Cancelled)
  );
  let mut invalid = first.clone();
  invalid.kind = 1;
  assert!(
    owner
      .reply(&invalid, "test".into(), Default::default())
      .await
      .is_err()
  );
  assert!(owner.conversation(&invalid).is_err());
  assert!(
    WrappedConversation::new(
      owner.clone(),
      &invalid,
      ConversationDraftState::new("x".into(), None, None)
    )
    .is_err()
  );
  owner.dispose();
  assert!(chat.load_draft().await.is_err());
  assert!(!store.is_disposed());
  assert!(store.remove(&first));
  assert!(
    chat
      .get_messages(Default::default(), Default::default())
      .await
      .unwrap()
      .iter()
      .all(|e| e.id != first.id)
  );
}

struct Upload;
#[async_trait]
impl MessageFileUploader for Upload {
  async fn upload(
    &self,
    blob: MessageBlob,
    _: CancellationToken,
  ) -> Result<UploadedFile, MessageError> {
    assert_ne!(&*blob.bytes, b"abc");
    Ok(UploadedFile {
      url: "https://cdn.test/video.bin".into(),
      fallback: vec![],
    })
  }
}
#[derive(Default)]
struct Cache {
  writes: AtomicUsize,
}
#[async_trait]
impl EncryptedContentCache for Cache {
  async fn get_item(&self, _: &str) -> Result<Option<String>, ContentError> {
    Ok(None)
  }
  async fn set_item(&self, _: &str, _: &str) -> Result<(), ContentError> {
    self.writes.fetch_add(1, Ordering::Relaxed);
    Err(ContentError::Storage("readonly".into()))
  }
}
#[tokio::test]
async fn wrapped_file_sends_keep_keys_private_and_cache_only_the_two_owner_layers() {
  let file = MessageBlob {
    bytes: Arc::from(&b"abc"[..]),
    mime_type: "video/mp4".into(),
  };
  let mut opts = options(Arc::new(FakePool::default()));
  let missing = WrappedMessagesClient::new(opts.clone()).unwrap();
  assert_eq!(
    missing.upload_file(&file, Default::default()).await,
    Err(MessageError::MissingUploader)
  );
  let cache = Arc::new(Cache::default());
  opts.upload = Some(Arc::new(Upload));
  opts.emojis = vec![emoji("crab")];
  opts.decryption_cache = Some(cache.clone());
  let owner = client(opts).await;
  let chat = owner.conversation(&key(2)).unwrap();
  let metadata = chat.upload_file(&file, Default::default()).await.unwrap();
  assert_eq!(metadata.mime_type.as_deref(), Some("video/mp4"));
  let mut req = request(":crab:");
  req.file = Some(Default::default());
  assert!(chat.send(req.clone(), Default::default()).await.is_err());
  req.file = Some(metadata.clone());
  req.reply_to = Some("a".repeat(64));
  let prepared = chat.prepare_send(req, Default::default()).await.unwrap();
  assert_eq!(cache.writes.load(Ordering::Relaxed), 2);
  let sent = prepared.publish().await.unwrap();
  assert_eq!(sent.kind, 15);
  assert_eq!(sent.content, metadata.url.unwrap());
  assert!(sent.tags.iter().any(|t| t[0] == "decryption-key"));
  assert!(sent.tags.iter().all(|t| t[0] != "emoji"));
  owner.dispose();
  assert_eq!(
    owner.upload_file(&file, Default::default()).await,
    Err(MessageError::Disposed)
  );
}

#[tokio::test]
async fn wrapped_lifecycle_tracks_dynamic_inbox_relays_and_includes_envelope_overlap() {
  let pool = Arc::new(FakePool::default());
  let mut opts = options(pool.clone());
  let mut extras = BehaviorSubject::<Vec<String>>::shared(vec!["wss://extra.test".into()]);
  opts.relays = Some(vec!["wss://inbox.test".into()]);
  opts.extra_stream = Some(extras.clone().into_cloneable_boxed());
  let owner = WrappedMessagesClient::new(opts).unwrap();
  assert_eq!(
    rx::first_value_from(owner.relays()).await.unwrap(),
    ["wss://inbox.test/"]
  );
  let mut statuses = rx::latest(owner.relay_status());
  assert_eq!(
    statuses
      .next()
      .await
      .unwrap()
      .into_iter()
      .map(|s| s.url)
      .collect::<Vec<_>>(),
    ["wss://extra.test/", "wss://inbox.test/"]
  );
  let _ = extras.on_next(vec![]);
  let remaining = statuses.next().await.unwrap();
  assert_eq!(remaining.len(), 1);
  assert_eq!(remaining[0].url, "wss://inbox.test/");
  assert_eq!(remaining[0].connection, None);
  assert!(
    rx::first_value_from(owner.sync_status())
      .await
      .unwrap()
      .is_none()
  );
  owner.set_auto_unlock(true).unwrap();
  assert!(owner.receiver().auto_unlock_enabled());
  let history = WrappedMessageHistoryOptions {
    since: Some(400_000),
    until: Some(500_000),
    ..Default::default()
  };
  let pending = owner.sync(history.clone());
  assert!(pool.reads.lock().is_empty());
  let status = rx::last_value_from(pending).await.unwrap();
  assert!(status.done && status.mailboxes.len() == 1);
  assert!(pool.reads.lock().iter().any(|r| {
    r.filters
      .iter()
      .any(|filter| filter.since == Some(400_000 - TWO_DAYS) && filter.until == Some(500_000))
  }));
  assert_eq!(owner.load_history(history).await.unwrap(), 0);
  assert_eq!(
    rx::first_value_from(owner.status()).await.unwrap(),
    WrappedMessagesStatus::Idle
  );
  owner.start().await.unwrap();
  owner.start().await.unwrap();
  eventually(|| *owner.0.status.current.lock() == WrappedMessagesStatus::Ready).await;
  eventually(|| pool.updates.receiver_count() > 0).await;
  assert!(
    rx::first_value_from(owner.sync_status())
      .await
      .unwrap()
      .unwrap()
      .done
  );
  assert!(pool.reads.lock().iter().any(|r| r.live));
  owner.stop();
  eventually(|| pool.updates.receiver_count() == 0).await;
  owner.start().await.unwrap();
  eventually(|| pool.updates.receiver_count() > 0).await;
  owner.receiver().stop();
  eventually(|| *owner.0.status.current.lock() == WrappedMessagesStatus::Idle).await;
  owner.receiver().dispose();
  assert!(owner.start().await.is_err());
  owner.dispose();
  owner.dispose();
  assert!(owner.receiver().is_disposed());
  assert!(owner.rumor_store().is_disposed());
  assert_eq!(
    rx::first_value_from(owner.status()).await.unwrap(),
    WrappedMessagesStatus::Disposed
  );
}

#[tokio::test]
async fn wrapped_clients_validate_injected_receivers_and_keep_shared_authentication_and_stores_alive()
 {
  let pool = Arc::new(FakePool::default());
  let mut opts = options(pool.clone());
  let store = RumorStore::new();
  opts.rumor_store = Some(store.clone());
  let mut inbox = opts.inbox.clone();
  inbox.signer = None;
  let receiver = GiftWrapReceiver::new(inbox).unwrap();
  opts.receiver = Some(receiver.clone());
  opts.receiver_options = Some(opts.inbox.clone());
  assert!(WrappedMessagesClient::new(opts.clone()).is_err());
  opts.receiver_options = None;
  let mut bad = opts.clone();
  bad.event_store = EventStore::new();
  assert!(WrappedMessagesClient::new(bad).is_err());
  let mut bad = opts.clone();
  bad.pool = Arc::new(FakePool::default());
  assert!(WrappedMessagesClient::new(bad).is_err());
  let mut bad = opts.clone();
  bad.pubkey = key(3);
  assert!(WrappedMessagesClient::new(bad).is_err());
  let mut bad = opts.clone();
  bad.rumor_store = Some(RumorStore::new());
  assert!(WrappedMessagesClient::new(bad).is_err());
  let mut bad = opts.clone();
  bad.async_rumor_store = Some(AsyncRumorStore::new());
  assert!(WrappedMessagesClient::new(bad).is_err());
  let owner = client(opts.clone()).await;
  assert!(owner == owner.clone());
  assert!(owner.rumor_store().ptr_eq(&store));
  let sent = owner.send(request("before start")).await.unwrap();
  assert_eq!(store.get_event(&sent.id), Some(sent));
  let phases = Arc::new(Mutex::new(Vec::new()));
  let lifecycle = phases.clone();
  let _state = owner
    .status()
    .subscribe_with_callback(move |phase| lifecycle.lock().push(phase), drop);
  owner.start().await.unwrap();
  owner.start().await.unwrap();
  use WrappedMessagesStatus::{Disposed, Idle, Loading, Ready};
  assert_eq!(*phases.lock(), [Idle, Loading, Ready]);
  assert_eq!(
    rx::first_value_from(owner.status()).await.unwrap(),
    WrappedMessagesStatus::Ready
  );
  assert!(pool.reads.lock().is_empty());
  assert_eq!(
    rx::first_value_from(receiver.lifecycle()).await.unwrap(),
    MessageLifecycle::Idle
  );
  let context = RelayAuthContext {
    relay: None,
    url: "wss://inbox.test/".into(),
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
  let auth = receiver.authentication();
  let _hold = auth.track(context.clone(), None).unwrap();
  let notify = owner.0.auth.options.on_auth_required.clone().unwrap();
  let mut other = context.clone();
  other.url = "wss://other.test/".into();
  let task = tokio::spawn(notify(other));
  let mut requests = rx::latest(owner.auth_requests());
  while requests.next().await.unwrap().len() != 2 {}
  assert!(owner.authenticate(&context.url).await.is_err());
  assert_eq!(owner.authenticate_all().await.unwrap().len(), 2);
  owner.stop();
  assert_eq!(receiver.current_auth_requests().len(), 1);
  task.await.unwrap().unwrap();
  owner.dispose();
  assert_eq!(*phases.lock(), [Idle, Loading, Ready, Idle, Disposed]);
  assert!(!receiver.is_disposed());
  assert!(!store.is_disposed());
  // The pending update from stop() may have reached the latest-value bridge
  // before disposal cancelled the client's auth stream.
  while let Some(active) = requests.next().await {
    assert!(active.iter().all(|request| request.url == context.url));
  }
  opts.receiver = None;
  opts.pubkey = "bad".into();
  assert!(WrappedMessagesClient::new(opts).is_err());
}

#[derive(Default)]
struct Index {
  inner: MemoryConversationIndexStore,
  fail: AtomicBool,
}
impl ConversationIndexStore for Index {
  fn get(&self, id: &str) -> Result<Option<ConversationIndexEntry>, MessageError> {
    self.inner.get(id)
  }
  fn set(&self, entry: ConversationIndexEntry) -> Result<(), MessageError> {
    if self.fail.swap(false, Ordering::Relaxed) {
      return Err(MessageError::Storage);
    }
    self.inner.set(entry)
  }
  fn list(&self) -> Result<Vec<ConversationIndexEntry>, MessageError> {
    if self.fail.swap(false, Ordering::Relaxed) {
      return Err(MessageError::Storage);
    }
    self.inner.list()
  }
}

#[tokio::test]
async fn wrapped_index_scans_history_and_tracks_only_exact_newest_rumors_after_an_error() {
  let index = Arc::new(Index::default());
  let mut opts = options(Arc::new(FakePool::default()));
  opts.conversation_index = Some(index.clone());
  let store = RumorStore::new();
  opts.rumor_store = Some(store.clone());
  for e in [
    rumor(2, 10, &[1]),
    rumor(3, 10, &[1]),
    rumor(4, 20, &[3]),
    rumor(2, 5, &[1]),
  ] {
    store.add(e).unwrap();
  }
  let owner = WrappedMessagesClient::new(opts.clone()).unwrap();
  assert!(index.list().unwrap().is_empty());
  let cancelled = ConversationIndexingOptions::default();
  cancelled.signal.cancel();
  assert_eq!(
    owner.index_conversations(cancelled).await,
    Err(MessageError::Cancelled)
  );
  index.fail.store(true, Ordering::Release);
  assert_eq!(
    owner.index_conversations(Default::default()).await,
    Err(MessageError::Storage)
  );
  assert_eq!(
    owner.index_conversations(Default::default()).await.unwrap(),
    3
  );
  assert_eq!(index.list().unwrap().len(), 2);
  index.fail.store(true, Ordering::Release);
  let mut errors = rx::latest(owner.errors());
  let (error, ()) = tokio::join!(biased;errors.next(),async{store.add(rumor(4,11,&[1])).unwrap();});
  assert_eq!(error.unwrap().operation, MessageClientOperation::Storage);
  let mut changes = rx::latest(owner.conversation_inserts());
  let (change, ()) =
    tokio::join!(biased;changes.next(),async{store.add(rumor(4,12,&[1])).unwrap();});
  let added = change.unwrap();
  assert_eq!(added.last_activity, 12);
  let mut updates = rx::latest(owner.conversation_updates());
  let (change, ()) = tokio::join!(biased;updates.next(),async{store.add(rumor(4,8,&[1])).unwrap();store.add(rumor(4,15,&[1])).unwrap();});
  assert_eq!(change.unwrap().last_activity, 15);
  assert_eq!(index.list().unwrap().len(), 3);
  let mut all = owner.conversations(Default::default());
  assert_eq!(all.next().await.unwrap().unwrap().last_activity, 15);
  let signal = MessageOperationOptions::default();
  let mut later = owner.conversations(signal.clone());
  assert!(later.next().await.unwrap().is_ok());
  signal.signal.cancel();
  assert_eq!(later.next().await, Some(Err(MessageError::Cancelled)));
  assert_eq!(
    owner.conversations(signal).next().await,
    Some(Err(MessageError::Cancelled))
  );
  index.fail.store(true, Ordering::Release);
  assert_eq!(
    owner.conversations(Default::default()).next().await,
    Some(Err(MessageError::Storage))
  );
  owner.dispose();
  assert_eq!(all.next().await, Some(Err(MessageError::Disposed)));
  opts.rumor_store = None;
  let restored = WrappedMessagesClient::new(opts).unwrap();
  let summary = restored
    .conversations(Default::default())
    .try_collect::<Vec<_>>()
    .await
    .unwrap();
  assert_eq!(summary[0].id, added.id);
  assert!(summary.iter().all(|s| s.last_message.is_none()));
}

struct HeldPool {
  count: AtomicUsize,
  gate: Semaphore,
}
#[async_trait]
impl MessagePool for HeldPool {
  fn request(&self, _: Vec<String>, _: Vec<Filter>) -> Rx<Event, MessageError> {
    rx::throw_error(MessageError::Relay)
  }
  fn subscription(&self, urls: Vec<String>, filters: Vec<Filter>) -> Rx<Event, MessageError> {
    self.request(urls, filters)
  }
  async fn publish(&self, relays: Vec<String>, event: Event) -> Result<(), MessageError> {
    self
      .publish_observed(relays, event, Default::default())
      .await
      .map(drop)
  }
  async fn publish_observed(
    &self,
    relays: Vec<String>,
    _: Event,
    _: crate::relay::protocol::RelayAuthOptions,
  ) -> Result<Vec<String>, MessageError> {
    self.count.fetch_add(1, Ordering::Relaxed);
    self.gate.acquire().await.unwrap().forget();
    Ok(relays)
  }
}
#[tokio::test]
async fn stopping_wrapped_delivery_cancels_the_remaining_recipients_and_releases_busy_state() {
  let pool = Arc::new(HeldPool {
    count: AtomicUsize::new(0),
    gate: Semaphore::new(1),
  });
  let owner = client(options(pool.clone())).await;
  let prepared = owner.prepare_send(request("wait")).await.unwrap();
  let options = MessageOperationOptions::default();
  let (result, ()) = tokio::join!(prepared.publish_with_options(options.clone()), async {
    eventually(|| pool.count.load(Ordering::Relaxed) == 2).await;
    assert!(rx::first_value_from(owner.busy()).await.unwrap());
    assert_eq!(prepared.publish().await, Err(MessageError::Busy));
    options.signal.cancel();
  });
  assert_eq!(result, Err(MessageError::Cancelled));
  assert!(!rx::first_value_from(owner.busy()).await.unwrap());
  assert!(prepared.publications()[0].accepted);
  pool.gate.add_permits(1);
  assert_eq!(prepared.publish().await.unwrap(), prepared.message);
  assert_eq!(pool.count.load(Ordering::Relaxed), 3);
}

use crate::common::factories::{GiftWrapFactory, GiftWrapOptions};
use crate::common::helpers::get_gift_wrap_seal;
use crate::extra::gift_wrap::{
  GiftWrapFailureCode, GiftWrapProcessingRecord, GiftWrapProcessingStore,
};
use crate::helpers::{CachedEvent, get_encrypted_content};
use crate::signers::SignerError;
use serde_json::{Value, json};

async fn incoming_gift(t: u64, recipient: u8) -> (CachedEvent, Event) {
  let mut inner = Rumor {
    pubkey: key(2),
    id: String::new(),
    template: EventTemplate {
      kind: 14,
      tags: vec![vec!["p".into(), key(recipient)]],
      created_at: t,
      content: format!("rumor {t}"),
    },
  };
  inner.id = get_event_hash(&inner);
  let wrap = GiftWrapFactory::wrap_event(
    signer(2).as_ref(),
    &key(1),
    inner.clone(),
    GiftWrapOptions::default(),
  )
  .await
  .unwrap();
  (wrap, inner.into())
}

struct PausedSigner {
  calls: AtomicUsize,
  release: Semaphore,
  locked: AtomicBool,
}
impl PausedSigner {
  fn new(permits: usize) -> Arc<Self> {
    Arc::new(Self {
      calls: AtomicUsize::new(0),
      release: Semaphore::new(permits),
      locked: AtomicBool::new(false),
    })
  }
}
#[async_trait]
impl Signer for PausedSigner {
  fn supports_nip44(&self) -> bool {
    true
  }
  async fn get_public_key(&self) -> Result<String, SignerError> {
    if self.locked.load(Ordering::Acquire) {
      Err(SignerError::Locked)
    } else {
      Ok(key(1))
    }
  }
  async fn nip44_decrypt(&self, peer: &str, payload: &str) -> Result<String, SignerError> {
    self.calls.fetch_add(1, Ordering::Release);
    self.release.acquire().await.unwrap().forget();
    signer(1).nip44_decrypt(peer, payload).await
  }
}

#[tokio::test]
async fn wrapped_unlock_shares_the_app_reader_and_ignores_envelopes_arriving_mid_request() {
  let prompt = PausedSigner::new(0);
  let mut opts = options(Arc::new(FakePool::default()));
  opts.signer = Some(prompt.clone());
  let receiver = GiftWrapReceiver::new(opts.inbox.clone()).unwrap();
  opts.receiver = Some(receiver.clone());
  let owner = WrappedMessagesClient::new(opts).unwrap();
  let (first, message) = incoming_gift(10, 1).await;
  let (later, other) = incoming_gift(20, 1).await;
  owner.event_store().add(first.as_ref().clone()).unwrap();
  let (caller, app, ()) = tokio::join!(biased;owner.unlock(Some(&first),Default::default()),receiver.unlock(Some(&first),Default::default()),async{
    eventually(||prompt.calls.load(Ordering::Acquire)==1).await;
    owner.event_store().add(later.as_ref().clone()).unwrap();
    owner.stop();
    prompt.release.add_permits(2);
  });
  assert_eq!(caller, Err(MessageError::Cancelled));
  assert_eq!(app.unwrap().as_ref(), Some(&message));
  assert_eq!(
    receiver.get_rumor(&message.id).await.unwrap(),
    Some(message)
  );
  assert!(receiver.get_rumor(&other.id).await.unwrap().is_none());
  assert_eq!(prompt.calls.load(Ordering::Acquire), 2);
}

#[derive(Default)]
struct Processing {
  fail_list: AtomicBool,
  fail_save: AtomicBool,
  rows: Mutex<Vec<Value>>,
  lists: AtomicUsize,
}
#[async_trait]
impl GiftWrapProcessingStore for Processing {
  fn list(&self) -> BoxStream<Result<Value, MessageError>> {
    self.lists.fetch_add(1, Ordering::Relaxed);
    if self.fail_list.load(Ordering::Acquire) {
      return futures_util::stream::iter([Err(MessageError::Storage)]).boxed();
    }
    futures_util::stream::iter(self.rows.lock().clone().into_iter().map(Ok)).boxed()
  }
  async fn set(&self, record: GiftWrapProcessingRecord) -> Result<(), MessageError> {
    if self.fail_save.swap(false, Ordering::AcqRel) {
      return Err(MessageError::Storage);
    }
    self.rows.lock().push(serde_json::to_value(record).unwrap());
    Ok(())
  }
}

#[tokio::test]
async fn wrapped_checkpoints_survive_restarts_and_surface_single_recoverable_storage_failures() {
  let records = Arc::new(Processing::default());
  let prompt = PausedSigner::new(6);
  let pool = Arc::new(FakePool::default());
  let mut opts = options(pool.clone());
  opts.processing_store = Some(records.clone());
  opts.signer = Some(prompt.clone());
  let store = RumorStore::new();
  opts.rumor_store = Some(store.clone());
  let (gift, message) = incoming_gift(40, 1).await;
  opts.event_store.add(gift.as_ref().clone()).unwrap();
  store.add(message.clone()).unwrap();
  records.rows.lock().push(json!({"version":1,"eventId":gift.id,"rumorId":message.id,"status":"completed","stage":"checkpoint","attempts":1}));
  let owner = WrappedMessagesClient::new(opts.clone()).unwrap();
  owner.unlock(Some(&gift), Default::default()).await.unwrap();
  assert_eq!(records.lists.load(Ordering::Acquire), 1);
  assert_eq!(prompt.calls.load(Ordering::Acquire), 0);
  let errors = Arc::new(Mutex::new(Vec::new()));
  let report = errors.clone();
  let _lifetime = owner
    .errors()
    .subscribe_with_callback(move |e| report.lock().push(e), drop);
  let (next, rumor) = incoming_gift(41, 1).await;
  records.fail_save.store(true, Ordering::Release);
  assert_eq!(
    owner.unlock(Some(&next), Default::default()).await,
    Err(MessageError::Storage)
  );
  assert_eq!(
    *errors.lock(),
    [MessageClientError {
      operation: MessageClientOperation::Storage,
      event_id: Some(next.id.clone()),
      error: MessageError::Storage
    }]
  );
  let state = rx::first_value_from(owner.receiver().decryption_state())
    .await
    .unwrap();
  assert_eq!(
    state.errors[&next.id].code,
    GiftWrapFailureCode::PersistenceFailed
  );
  owner.retry_decryption(&next).await.unwrap();
  assert_eq!(store.get_event(&rumor.id), Some(rumor));
  owner.dispose();
  records.fail_list.store(true, Ordering::Release);
  let owner = WrappedMessagesClient::new(opts).unwrap();
  let mut errors = rx::latest(owner.errors());
  let (err, ()) = tokio::join!(biased;errors.next(),async{owner.start().await.unwrap();});
  assert_eq!(err.unwrap().operation, MessageClientOperation::Read);
  eventually(|| {
    *owner.0.status.current.lock() == WrappedMessagesStatus::Idle
      && pool.updates.receiver_count() == 0
  })
  .await;
}

#[derive(Clone, Default)]
struct AsyncMessages {
  events: Arc<Mutex<Vec<Event>>>,
  fail: Arc<AtomicBool>,
  cancel: Arc<Mutex<Option<CancellationToken>>>,
}
#[async_trait]
impl crate::store::AsyncEventDatabase for AsyncMessages {
  type Error = std::io::Error;
  async fn get_by_filters(&self, filters: &[Filter]) -> Result<Vec<Event>, Self::Error> {
    if self.fail.load(Ordering::Acquire) {
      return Err(std::io::Error::other("offline"));
    }
    if let Some(signal) = self.cancel.lock().take() {
      signal.cancel();
    }
    Ok(
      self
        .events
        .lock()
        .iter()
        .filter(|event| filters.iter().any(|f| f.matches(event)))
        .cloned()
        .collect(),
    )
  }
  async fn transaction(&self, add: Option<&Event>, remove: &[String]) -> Result<(), Self::Error> {
    if self.fail.load(Ordering::Acquire) {
      return Err(std::io::Error::other("offline"));
    }
    let mut events = self.events.lock();
    events.retain(|e| !remove.contains(&e.id));
    if let Some(event) = add {
      events.push(event.clone());
    }
    Ok(())
  }
}

#[tokio::test]
async fn wrapped_async_rumor_queries_track_removals_and_keep_network_acceptance_when_storage_is_offline()
 {
  let pool = Arc::new(FakePool::default());
  let database = AsyncMessages::default();
  let store = AsyncRumorStore::with_database(Default::default(), database.clone())
    .await
    .unwrap();
  let mut opts = options(pool.clone());
  opts.async_rumor_store = Some(store.clone());
  let item = rumor(2, unix_now().saturating_sub(10), &[1]);
  store.add(item.clone()).await.unwrap().unwrap();
  let owner = client(opts).await;
  assert!(owner.rumor_store().ptr_eq(&store));
  let chat = owner.conversation(&key(2)).unwrap();
  let mut updates = rx::latest(chat.timeline(Default::default()));
  assert_eq!(updates.next().await.unwrap(), std::slice::from_ref(&item));
  assert_eq!(
    chat
      .get_messages(Default::default(), Default::default())
      .await
      .unwrap(),
    std::slice::from_ref(&item)
  );
  let signal = MessageOperationOptions::default();
  *database.cancel.lock() = Some(signal.signal.clone());
  assert_eq!(
    chat.get_messages(Default::default(), signal).await,
    Err(MessageError::Cancelled)
  );
  assert!(store.remove(&item).await.unwrap());
  assert!(updates.next().await.unwrap().is_empty());
  assert!(
    chat
      .get_messages(Default::default(), Default::default())
      .await
      .unwrap()
      .is_empty()
  );
  assert!(pool.reads.lock().is_empty());
  database.fail.store(true, Ordering::Release);
  assert_eq!(
    chat
      .get_messages(Default::default(), Default::default())
      .await,
    Err(MessageError::Storage)
  );
  assert_eq!(
    owner.index_conversations(Default::default()).await,
    Err(MessageError::Storage)
  );
  let mut errors = rx::latest(owner.errors());
  let prepared = owner.prepare_send(request("still accepted")).await.unwrap();
  let (err, result) = tokio::join!(biased;errors.next(),prepared.publish());
  assert_eq!(err.unwrap().operation, MessageClientOperation::Storage);
  assert_eq!(result.unwrap(), prepared.message);
  assert!(prepared.publications().iter().all(|p| p.accepted));
  prepared.publish().await.unwrap();
  assert_eq!(pool.sent.lock().len(), 2);
  assert_eq!(
    rx::first_value_from(owner.receiver().decryption_state())
      .await
      .unwrap()
      .errors
      .len(),
    1
  );
}

#[derive(Default)]
struct Layers(Mutex<BTreeMap<String, String>>);
#[async_trait]
impl EncryptedContentCache for Layers {
  async fn get_item(&self, key: &str) -> Result<Option<String>, ContentError> {
    Ok(self.0.lock().get(key).cloned())
  }
  async fn set_item(&self, key: &str, value: &str) -> Result<(), ContentError> {
    self.0.lock().insert(key.into(), value.into());
    Ok(())
  }
}

#[tokio::test]
async fn wrapped_cached_layers_expose_native_rumors_without_prompts_and_deduplicate_duplicate_envelopes()
 {
  let pool = Arc::new(FakePool::default());
  let cache = Arc::<Layers>::default();
  let mut opts = options(pool.clone());
  let prompt = PausedSigner::new(8);
  opts.signer = Some(prompt.clone());
  opts.decryption_cache = Some(cache.clone());
  let (gift, message) = incoming_gift(150, 1).await;
  let seal = get_gift_wrap_seal(&gift).unwrap();
  for part in [&gift, &seal] {
    cache.0.lock().insert(
      part.id.clone(),
      get_encrypted_content(part).unwrap().to_owned(),
    );
  }
  opts.event_store.add(gift.as_ref().clone()).unwrap();
  let owner = WrappedMessagesClient::new(opts).unwrap();
  owner.start().await.unwrap();
  eventually(|| owner.rumor_store().has_event(&message.id)).await;
  assert_eq!(prompt.calls.load(Ordering::Acquire), 0);
  owner.stop();
  let (duplicate, _) = incoming_gift(150, 1).await;
  let (unrelated, _) = incoming_gift(151, 2).await;
  owner.event_store().add(duplicate.as_ref().clone()).unwrap();
  owner.event_store().add(unrelated.as_ref().clone()).unwrap();
  owner.unlock(None, Default::default()).await.unwrap();
  assert_eq!(owner.timeline(10), std::slice::from_ref(&message));
  let chat = owner.conversation(&[key(1), key(2)]).unwrap();
  assert_eq!(
    chat
      .get_messages(Default::default(), Default::default())
      .await
      .unwrap(),
    std::slice::from_ref(&message)
  );
  assert_eq!(
    owner
      .conversation(&chat.id)
      .unwrap()
      .get_messages(Default::default(), Default::default())
      .await
      .unwrap(),
    [message]
  );
}

#[tokio::test]
async fn wrapped_sessions_surface_signer_failures_and_override_emojis_for_a_single_message() {
  let signer = PausedSigner::new(0);
  let pool = Arc::new(FakePool::default());
  let mut opts = options(pool.clone());
  opts.signer = Some(signer.clone());
  let actor = client(opts).await;
  signer.locked.store(true, Ordering::Release);
  assert_eq!(
    actor.prepare_send(request("locked")).await.err(),
    Some(MessageError::Signer(SignerError::Locked))
  );
  signer.locked.store(false, Ordering::Release);
  assert!(actor.prepare_send(request("cannot sign")).await.is_err());
  assert!(pool.sent.lock().is_empty());
  assert!(actor == actor.clone());
  let cache = Arc::new(Layers::default());
  let mut opts = options(pool);
  opts.emojis = vec![emoji("fox")];
  opts.decryption_cache = Some(cache.clone());
  let other = client(opts).await;
  assert!(actor != other);
  let prepared = other
    .prepare_send(WrappedMessageSendRequest {
      emojis: vec![emoji("crab")],
      ..request(":crab: :fox:")
    })
    .await
    .unwrap();
  let emoji_names = prepared
    .message
    .tags
    .iter()
    .filter(|t| t[0] == "emoji")
    .map(|t| t[1].as_str())
    .collect::<Vec<_>>();
  assert_eq!(emoji_names, ["crab"]);
  assert_eq!(cache.0.lock().len(), 2);
  assert_eq!(other.emojis(), [emoji("fox")]);
  other.dispose();
  other.set_state(&prepared.message.id, WrappedPublicationState::Failed);
  assert!(
    rx::first_value_from(other.publications())
      .await
      .unwrap()
      .is_empty()
  );
}

#[tokio::test]
async fn wrapped_relay_status_handles_empty_routes_and_observes_idle_pool_handles() {
  use crate::relay::{RelayPool, WebSocketRelayFactory};
  let (pool, _driver) = RelayPool::new(WebSocketRelayFactory, Default::default()).unwrap();
  let mut opts = options(Arc::new(pool));
  opts.relays = Some(vec![]);
  let empty = WrappedMessagesClient::new(opts.clone()).unwrap();
  assert!(
    rx::first_value_from(empty.relay_status())
      .await
      .unwrap()
      .is_empty()
  );
  opts.relays = Some(vec!["wss://idle.test/".into()]);
  let owner = WrappedMessagesClient::new(opts).unwrap();
  let routes = rx::first_value_from(owner.relay_status()).await.unwrap();
  assert_eq!(routes.len(), 1);
  assert_eq!(
    routes[0].connection.as_ref().unwrap().url,
    "wss://idle.test/"
  );
  assert_eq!(routes[0].error, None);
}

#[tokio::test]
async fn wrapped_lifecycle_observers_can_stop_during_startup_and_on_the_last_sync_update() {
  let pool = Arc::new(FakePool::default());
  let mut opts = options(pool.clone());
  opts.relays = Some(vec!["wss://inbox.test".into()]);
  let owner = WrappedMessagesClient::new(opts).unwrap();
  let phases = Arc::new(Mutex::new(Vec::new()));
  let captured = phases.clone();
  let actor = owner.clone();
  use WrappedMessagesStatus::{Idle, Loading};
  let _status = owner.status().subscribe_with_callback(
    move |phase| {
      let first_start = {
        let mut phases = captured.lock();
        phases.push(phase);
        phases.len() == 2
      };
      if first_start {
        actor.stop();
      }
    },
    drop,
  );
  owner.start().await.unwrap();
  assert_eq!(*phases.lock(), [Idle, Loading, Idle]);
  assert!(pool.reads.lock().is_empty());
  let actor = owner.clone();
  let _progress = owner.sync_status().subscribe_with_callback(
    move |progress| {
      if progress.is_some_and(|update| update.done) {
        actor.stop();
      }
    },
    drop,
  );
  owner.start().await.unwrap();
  eventually(|| phases.lock().len() >= 5).await;
  assert_eq!(*phases.lock(), [Idle, Loading, Idle, Loading, Idle]);
  assert!(owner.0.background.lock().is_empty());
  eventually(|| pool.updates.receiver_count() == 0).await;
}

#[tokio::test]
async fn wrapped_start_does_not_restore_subscriptions_after_reentrant_shutdown() {
  use std::sync::Weak;
  for turn in [0, 1, 2] {
    let pool = Arc::new(FakePool::default());
    let mut opts = options(pool.clone());
    let owner = Arc::new(Mutex::new(Weak::<Client>::new()));
    let handler = owner.clone();
    let calls = AtomicUsize::new(0);
    opts.cache_request = Some(Arc::new(move |_| {
      let attempt = calls.fetch_add(1, Ordering::Relaxed);
      let active = WrappedMessagesClient(handler.lock().upgrade().unwrap());
      if turn == 2 {
        active.receiver().dispose();
      } else if attempt == turn {
        active.stop();
      }
      rx::empty().with_error_type().into_cloneable_boxed()
    }));
    let actor = WrappedMessagesClient::new(opts).unwrap();
    *owner.lock() = Arc::downgrade(&actor.0);
    let errors = Arc::new(Mutex::new(Vec::new()));
    let report = errors.clone();
    let _hold = actor
      .errors()
      .subscribe_with_callback(move |e| report.lock().push(e), drop);
    actor.start().await.unwrap();
    eventually(|| {
      *actor.0.status.current.lock() == WrappedMessagesStatus::Idle
        && pool.updates.receiver_count() == 0
    })
    .await;
    assert!(actor.0.background.lock().is_empty());
    if turn == 2 {
      assert!(errors.lock().iter().any(|e|e.operation==MessageClientOperation::Sync&&e.error==MessageError::Disposed));
    }
  }
}

struct InterruptPublish(CancellationToken);

#[async_trait]
impl MessagePool for InterruptPublish {
  fn request(&self, _: Vec<String>, _: Vec<Filter>) -> Rx<Event, MessageError> {
    rx::throw_error(MessageError::Relay)
  }
  fn subscription(&self, urls: Vec<String>, filters: Vec<Filter>) -> Rx<Event, MessageError> {
    self.request(urls, filters)
  }
  async fn publish(&self, _: Vec<String>, _: Event) -> Result<(), MessageError> {
    self.0.cancel();
    Ok(())
  }
}
#[tokio::test]
async fn cancellation_between_synchronous_acknowledgements_preserves_only_the_accepted_recipient() {
  let operation = MessageOperationOptions::default();
  let pool = Arc::new(InterruptPublish(operation.signal.clone()));
  let owner = client(options(pool)).await;
  let prepared = owner.prepare_send(request("cancel")).await.unwrap();
  assert_eq!(
    prepared.publish_with_options(operation).await,
    Err(MessageError::Cancelled)
  );
  let recipients = prepared.publications();
  assert!(recipients[0].accepted);
  assert!(!recipients[1].accepted);
  assert_eq!(prepared.publish().await.unwrap(), prepared.message);
}

#[tokio::test]
async fn wrapped_conversations_validate_event_participants_and_index_only_valid_file_messages() {
  let store = RumorStore::new();
  let index = Arc::new(MemoryConversationIndexStore::new());
  let mut opts = options(Arc::new(FakePool::default()));
  opts.rumor_store = Some(store.clone());
  opts.conversation_index = Some(index.clone());
  let owner = WrappedMessagesClient::new(opts).unwrap();
  let message = rumor(2, 10, &[1]);
  let unrelated = signed(2, 1, 20, "public note", vec![]).await;
  let drafts = ConversationDraftState::new("x".into(), None, None);
  let scoped = WrappedConversation::new(owner.clone(), &message, drafts.clone()).unwrap();
  assert_eq!(owner.conversation(&message).unwrap().id, scoped.id);
  let invalid = MessageError::Message(crate::common::helpers::MessageError::InvalidKind);
  assert_eq!(owner.conversation(&unrelated).err(), Some(invalid.clone()));
  assert_eq!(
    WrappedConversation::new(owner.clone(), &unrelated, drafts).err(),
    Some(invalid)
  );

  let mut file = rumor(2, 20, &[1]);
  file.kind = 15;
  file.id = get_event_hash(&file);
  store.add(file).unwrap();
  store.add(message.clone()).unwrap();
  assert_eq!(
    owner.index_conversations(Default::default()).await.unwrap(),
    2
  );
  assert_eq!(
    index.list().unwrap(),
    [ConversationIndexEntry {
      id: scoped.id,
      last_message_id: message.id,
      last_activity: 10,
    }]
  );
  owner.dispose();
  assert_eq!(
    owner.conversation(&unrelated).err(),
    Some(MessageError::Disposed)
  );
}
