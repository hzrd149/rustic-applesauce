use crate::signers::Signer;

use super::super::{
  ConversationIndexEntry, ConversationIndexStore, MemoryConversationIndexStore,
  MessageAuthenticationStatus, MessageError, MessageLifecycle, MessageOperationOptions,
  MessagePool, incoming,
  tests::{FakePool, signed, signer},
};
use super::*;
use crate::loaders::{self, CacheEmission, LoaderError};
use crate::relay::protocol::{AuthRequirement, ClientMessage, RelayAuthContext};
use crate::rx::{self, ObservableExt};
use crate::store::EventStore;
use crate::{Event, Filter};
use futures_util::{StreamExt, TryStreamExt};
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

fn options(pool: Arc<dyn MessagePool>) -> LegacyMessagesClientOptions {
  let mut options =
    LegacyMessagesClientOptions::new(signer(1).public_key(), EventStore::new(), pool);
  options.signer = Some(signer(1));
  options.fallback_relays = vec!["wss://fallback.test".to_owned()];
  options.timeout = Duration::from_millis(100);
  options
}
async fn legacy_dm(peer: u8, t: u64) -> Event {
  let owner = signer(1).public_key();
  let body = signer(peer)
    .nip04_encrypt(&owner, &format!("mail {t}"))
    .await
    .unwrap();
  signed(peer, 4, t, &body, vec![vec!["p".into(), owner]]).await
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
async fn legacy_client_keeps_injected_receivers_independent_and_replaces_disposed_conversations() {
  let pool = Arc::new(FakePool::default());
  let mut opts = options(pool.clone());
  assert_eq!(opts.pubkey, signer(1).public_key());
  let receiver = LegacyInboxReceiver::new(opts.inbox.clone()).unwrap();
  opts.receiver = Some(receiver.clone());
  opts.receiver_options = Some(opts.inbox.clone());
  assert!(LegacyMessagesClient::new(opts.clone()).is_err());
  opts.receiver_options = None;
  let mut mismatch = opts.clone();
  mismatch.pool = Arc::new(FakePool::default());
  assert!(LegacyMessagesClient::new(mismatch).is_err());
  let mut mismatch = opts.clone();
  mismatch.event_store = EventStore::new();
  assert!(LegacyMessagesClient::new(mismatch).is_err());
  let mut mismatch = opts.clone();
  mismatch.pubkey = signer(4).public_key();
  assert!(LegacyMessagesClient::new(mismatch).is_err());
  let client = LegacyMessagesClient::new(opts.clone()).unwrap();
  assert!(client == client.clone());
  assert_eq!(client.pubkey(), receiver.pubkey());
  assert!(Arc::ptr_eq(&client.pool(), &receiver.pool()));
  assert_eq!(
    client.signer().unwrap().get_public_key().await.unwrap(),
    client.pubkey()
  );
  assert_eq!(
    rx::first_value_from(client.cache_error()).await.unwrap(),
    None
  );
  assert_eq!(
    rx::first_value_from(client.relays()).await.unwrap(),
    ["wss://fallback.test/"]
  );
  assert_eq!(
    rx::first_value_from(client.decryption_state())
      .await
      .unwrap()
      .total,
    0
  );
  assert!(
    rx::first_value_from(client.messages())
      .await
      .unwrap()
      .is_empty()
  );
  assert!(!rx::first_value_from(client.auto_unlock()).await.unwrap());
  let peer = signer(2).public_key();
  let chat = client.conversation(&peer).unwrap();
  assert_eq!(chat.client().unwrap().pubkey(), client.pubkey());
  assert!(chat.same_instance(&client.conversation(&peer).unwrap()));
  assert!(
    rx::first_value_from(client.conversation_messages(&peer).unwrap())
      .await
      .unwrap()
      .is_empty()
  );
  assert!(client.conversation_messages("bad").is_err());
  client.set_auto_unlock(true).unwrap();
  assert!(receiver.auto_unlock_enabled() && chat.auto_unlock_enabled());
  chat.set_auto_unlock(false).unwrap();
  assert!(receiver.auto_unlock_enabled());
  chat.dispose();
  let fresh = client.conversation(&peer).unwrap();
  assert!(!chat.same_instance(&fresh));
  assert!(fresh.auto_unlock_enabled());
  let mut lifecycle = rx::latest(client.lifecycle());
  assert_eq!(lifecycle.next().await, Some(MessageLifecycle::Idle));
  client.start().unwrap();
  client.start().unwrap();
  assert_eq!(lifecycle.next().await, Some(MessageLifecycle::Running));
  assert_eq!(
    rx::first_value_from(receiver.lifecycle()).await.unwrap(),
    MessageLifecycle::Idle
  );
  receiver.start().unwrap();
  client.stop();
  assert_eq!(lifecycle.next().await, Some(MessageLifecycle::Idle));
  assert_eq!(
    rx::first_value_from(receiver.lifecycle()).await.unwrap(),
    MessageLifecycle::Running
  );
  client.dispose();
  client.dispose();
  assert_eq!(lifecycle.next().await, Some(MessageLifecycle::Disposed));
  assert_eq!(
    rx::first_value_from(client.lifecycle()).await.unwrap(),
    MessageLifecycle::Disposed
  );
  assert!(!receiver.is_disposed());
  assert!(fresh.is_disposed());
  assert_eq!(client.start(), Err(MessageError::Disposed));
  assert_eq!(client.set_auto_unlock(false), Err(MessageError::Disposed));
  assert_eq!(
    client.conversation(&peer).err(),
    Some(MessageError::Disposed)
  );
  assert_eq!(
    client.unlock(None, Default::default()).await,
    Err(MessageError::Disposed)
  );
  assert_eq!(client.authenticate("x").await, Err(MessageError::Disposed));
  assert_eq!(client.authenticate_all().await, Err(MessageError::Disposed));
  assert_eq!(
    client.conversations(Default::default()).next().await,
    Some(Err(MessageError::Disposed))
  );
  assert_eq!(
    client.index_conversations(Default::default()).await,
    Err(MessageError::Disposed)
  );
  assert_eq!(
    client.load_history(Default::default()).await,
    Err(MessageError::Disposed)
  );
  assert_eq!(
    incoming(client.read_messages(Default::default()))
      .next()
      .await,
    Some(Err(MessageError::Disposed))
  );
  let external = LegacyMessagesClient::new(opts.clone()).unwrap();
  receiver.dispose();
  assert_eq!(external.set_auto_unlock(true), Err(MessageError::Disposed));
  opts.receiver = None;
  let owner = LegacyMessagesClient::new(opts.clone()).unwrap();
  owner.receiver().dispose();
  assert_eq!(owner.start(), Err(MessageError::Disposed));
  opts.pubkey = "bad".into();
  assert_eq!(
    LegacyMessagesClient::new(opts).err(),
    Some(MessageError::InvalidPubkey)
  );
}

#[tokio::test]
async fn legacy_conversation_watches_share_readers_and_forward_live_and_decryption_failures() {
  let pool = Arc::new(FakePool::default());
  let client = LegacyMessagesClient::new(options(pool.clone())).unwrap();
  let peer = signer(2).public_key();
  let chat = client.conversation(&peer).unwrap();
  let reports = Arc::new(Mutex::new(Vec::new()));
  let captured = reports.clone();
  let _errors = chat.errors().subscribe_with_callback(
    move |error| {
      captured.lock().push(error);
    },
    drop,
  );
  let stream = chat.watch();
  let first = stream.clone().subscribe_with_callback(drop, drop);
  let second = stream.subscribe_with_callback(drop, drop);
  eventually(|| pool.updates.receiver_count() == 2).await;
  drop(first);
  chat.start().unwrap();
  drop(second);
  assert_eq!(pool.updates.receiver_count(), 2);
  let malformed = signed(
    2,
    4,
    22,
    "broken",
    vec![vec!["p".into(), client.pubkey().into()]],
  )
  .await;
  client.event_store().add(malformed.clone()).unwrap();
  assert_eq!(
    client.retry_decryption(&malformed).await,
    Err(MessageError::InvalidMessage)
  );
  assert_eq!(
    rx::first_value_from(chat.decryption_state())
      .await
      .unwrap()
      .errors[&malformed.id],
    MessageError::InvalidMessage
  );
  let other = signed(
    2,
    4,
    crate::helpers::unix_now(),
    "broken",
    vec![vec!["p".into(), client.pubkey().into()]],
  )
  .await;
  chat.set_auto_unlock(true).unwrap();
  pool.updates.send(other.clone()).unwrap();
  eventually(|| chat.decryptor().failure(&other.id).is_some()).await;
  assert!(reports.lock().is_empty());
  chat.stop();
  eventually(|| pool.updates.receiver_count() == 0).await;
  pool.failures.lock().push_back(MessageError::Relay);
  chat.start().unwrap();
  eventually(|| {
    reports
      .lock()
      .iter()
      .any(|e| e.error == MessageError::Relay)
  })
  .await;
  chat.stop();
  pool.failures.lock().push_back(MessageError::Relay);
  let mut mailbox = rx::latest(client.mailbox_errors());
  let (failure, ()) = tokio::join!(biased;mailbox.next(),async{client.start().unwrap();});
  assert_eq!(failure.unwrap().error, MessageError::Relay);
  client.dispose();
  assert!(mailbox.next().await.is_none());
}

#[tokio::test]
async fn legacy_snapshot_live_reads_and_history_obey_scope_and_cancellation() {
  let pool = Arc::new(FakePool::default());
  let a = legacy_dm(2, 5).await;
  let b = legacy_dm(3, 10).await;
  pool.history.lock().extend([a.clone(), b.clone()]);
  let client = LegacyMessagesClient::new(options(pool)).unwrap();
  let history = LegacyMessageHistoryOptions {
    correspondent: Some(a.pubkey.clone()),
    ..Default::default()
  };
  client.load_history(history).await.unwrap();
  assert!(client.event_store().has_event(&a.id));
  assert!(!client.event_store().has_event(&b.id));
  let mut messages = rx::latest(client.incoming_messages());
  let (fresh, progress) =
    tokio::join!(biased;messages.next(),client.load_history_status(Default::default()));
  assert_eq!(fresh.unwrap(), b);
  assert!(progress.unwrap().done);
  assert_eq!(
    client
      .load_history(LegacyMessageHistoryOptions {
        correspondent: Some("bad".into()),
        ..Default::default()
      })
      .await,
    Err(MessageError::InvalidPubkey)
  );
  let history = LegacyReadMessagesOptions {
    history: true,
    ..Default::default()
  };
  let read = incoming(client.read_messages(history))
    .try_collect::<Vec<_>>()
    .await
    .unwrap();
  assert_eq!(read.len(), 2);
  assert_eq!(client.plaintext(&a.id).as_deref(), Some("mail 5"));
  let options = LegacyReadMessagesOptions::default();
  let mut live = incoming(client.read_messages(options.clone()));
  assert!(live.next().await.unwrap().is_ok());
  assert!(live.next().await.unwrap().is_ok());
  options.signal.cancel();
  assert!(live.next().await.is_none());
  assert_eq!(
    incoming(client.read_messages(options)).next().await,
    Some(Err(MessageError::Cancelled))
  );
  let mut live = incoming(client.read_messages(Default::default()));
  assert!(live.next().await.unwrap().is_ok());
  assert!(live.next().await.unwrap().is_ok());
  client.stop();
  assert!(live.next().await.is_none());
  client.dispose();
  assert!(messages.next().await.is_none());
}

#[derive(Default)]
struct Index {
  fail: AtomicBool,
  index: MemoryConversationIndexStore,
}
impl ConversationIndexStore for Index {
  fn get(&self, id: &str) -> Result<Option<ConversationIndexEntry>, MessageError> {
    self.index.get(id)
  }
  fn set(&self, entry: ConversationIndexEntry) -> Result<(), MessageError> {
    if self.fail.swap(false, Ordering::Relaxed) {
      return Err(MessageError::Storage);
    }
    self.index.set(entry)
  }
  fn list(&self) -> Result<Vec<ConversationIndexEntry>, MessageError> {
    if self.fail.swap(false, Ordering::Relaxed) {
      return Err(MessageError::Storage);
    }
    self.index.list()
  }
}

#[tokio::test]
async fn legacy_index_orders_conversations_and_keeps_newest_only_after_transient_errors() {
  let mut opts = options(Arc::new(FakePool::default()));
  let index = Arc::new(Index::default());
  opts.conversation_index = Some(index.clone());
  let a = legacy_dm(2, 10).await;
  let b = legacy_dm(2, 20).await;
  let c = legacy_dm(3, 30).await;
  opts.event_store.add(c.clone()).unwrap();
  let client = LegacyMessagesClient::new(opts.clone()).unwrap();
  eventually(|| !index.list().unwrap().is_empty()).await;
  assert_eq!(
    client
      .index_conversations(Default::default())
      .await
      .unwrap(),
    0
  );
  let mut inserts = rx::latest(client.conversation_inserts());
  let mut updates = rx::latest(client.conversation_updates());
  let mut errors = rx::latest(client.conversation_index_error());
  assert_eq!(errors.next().await, Some(None));
  index.fail.store(true, Ordering::Relaxed);
  client.event_store().add(legacy_dm(4, 5).await).unwrap();
  assert_eq!(errors.next().await, Some(Some(MessageError::Storage)));
  let (new, ()) =
    tokio::join!(biased;inserts.next(),async{client.event_store().add(a.clone()).unwrap();});
  assert_eq!(new.unwrap().last_message, Some(a.clone()));
  assert_eq!(errors.next().await, Some(None));
  let (update, ()) =
    tokio::join!(biased;updates.next(),async{client.event_store().add(b.clone()).unwrap();});
  assert_eq!(update.unwrap().last_message, Some(b.clone()));
  client.event_store().add(legacy_dm(2, 15).await).unwrap();
  let all = client
    .conversations(Default::default())
    .try_collect::<Vec<_>>()
    .await
    .unwrap();
  assert_eq!(all.len(), 2);
  assert_eq!(all[0].last_message, Some(c));
  assert_eq!(all[1].correspondent, a.pubkey);
  assert_eq!(all[1].last_message, Some(b));
  let cancelled = MessageOperationOptions::default();
  let mut iter = client.conversations(cancelled.clone());
  assert!(iter.next().await.unwrap().is_ok());
  cancelled.signal.cancel();
  assert_eq!(iter.next().await, Some(Err(MessageError::Cancelled)));
  assert_eq!(
    client.conversations(cancelled).next().await,
    Some(Err(MessageError::Cancelled))
  );
  index.fail.store(true, Ordering::Relaxed);
  assert_eq!(
    client.conversations(Default::default()).next().await,
    Some(Err(MessageError::Storage))
  );
  let mut it = client.conversations(Default::default());
  assert!(it.next().await.unwrap().is_ok());
  client.dispose();
  assert_eq!(it.next().await, Some(Err(MessageError::Disposed)));
  opts.event_store = EventStore::new();
  let restored = LegacyMessagesClient::new(opts).unwrap();
  let summary = restored
    .conversations(Default::default())
    .next()
    .await
    .unwrap()
    .unwrap();
  assert_eq!(summary.id, all[0].id);
  assert!(summary.last_message.is_none());
}

#[tokio::test]
async fn legacy_cache_index_preserves_tied_timestamps_and_rejects_partial_scan_failures() {
  let mut opts = options(Arc::new(FakePool::default()));
  let index = Arc::new(Index::default());
  opts.conversation_index = Some(index.clone());
  let events = [
    legacy_dm(2, 10).await,
    legacy_dm(3, 10).await,
    legacy_dm(2, 5).await,
  ];
  opts.cache_request = Some(Arc::new(move |filters: Vec<Filter>| {
    loaders::values(
      events
        .iter()
        .filter(|e| filters.iter().any(|f| f.matches(e)))
        .cloned()
        .map(CacheEmission::Event)
        .collect::<Vec<_>>(),
    )
  }));
  let client = LegacyMessagesClient::new(opts.clone()).unwrap();
  index.fail.store(true, Ordering::Relaxed);
  assert_eq!(
    client.index_conversations(Default::default()).await,
    Err(MessageError::Storage)
  );
  assert_eq!(
    client
      .index_conversations(Default::default())
      .await
      .unwrap(),
    3
  );
  assert_eq!(index.list().unwrap().len(), 2);
  assert!(client.timeline(1).is_empty());
  opts.cache_request = Some(Arc::new(move |_| {
    rx::throw_error(LoaderError::Request("failure".into()))
  }));
  let client = LegacyMessagesClient::new(opts).unwrap();
  assert!(
    client
      .index_conversations(Default::default())
      .await
      .is_err()
  );
}

#[tokio::test]
async fn legacy_authentication_routes_to_the_owner_of_each_pending_request() {
  let client = LegacyMessagesClient::new(options(Arc::new(FakePool::default()))).unwrap();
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
  let mut requests = rx::latest(client.auth_requests());
  assert!(requests.next().await.unwrap().is_empty());
  let auth = client.receiver().authentication();
  let lease = auth.track(context.clone(), None).unwrap();
  eventually(|| auth.has_request(url)).await;
  assert_eq!(requests.next().await.unwrap()[0].url, url);
  assert!(client.authenticate(url).await.is_err());
  let outcomes = client.authenticate_all().await.unwrap();
  assert!(matches!(
    outcomes[0].status,
    MessageAuthenticationStatus::Failed(_)
  ));
  drop(lease);
  let mut other = context;
  other.url = "wss://publish.test/".into();
  let callback = client
    .account()
    .auth
    .options
    .on_auth_required
    .clone()
    .unwrap();
  let _attempt = tokio::spawn(callback(other.clone()));
  eventually(|| !client.receiver().has_auth_request(url)).await;
  while requests
    .next()
    .await
    .unwrap()
    .first()
    .is_none_or(|r| r.url != other.url)
  {}
  assert!(client.authenticate(&other.url).await.is_err());
  client.dispose();
}

#[tokio::test]
async fn legacy_automatic_auth_errors_have_no_mailbox_and_are_reported_only_by_the_receiver() {
  let mut opts = options(Arc::new(FakePool::default()));
  opts.auto_auth = true;
  let owner = LegacyMessagesClient::new(opts).unwrap();
  let context = RelayAuthContext {
    relay: None,
    url: "wss://automatic.test/".into(),
    challenge: Some("challenge".into()),
    request: ClientMessage::Req {
      id: "a".into(),
      filters: vec![],
    },
    requirement: AuthRequirement::Any,
    missing_pubkeys: None,
    reason: "auth".into(),
    signal: CancellationToken::new(),
  };
  let callback = owner.receiver().auth_options().on_auth_required.unwrap();
  let mut reports = rx::latest(owner.receiver().errors());
  let mailbox = Arc::new(Mutex::new(Vec::new()));
  let observed = mailbox.clone();
  let _lifetime = owner
    .mailbox_errors()
    .subscribe_with_callback(move |error| observed.lock().push(error), drop);
  let stop = context.signal.clone();
  tokio::time::timeout(Duration::from_secs(3), async {
    let ((), result) = tokio::join!(biased;async{
      let failure=reports.next().await.unwrap();
      assert_eq!(failure.operation,LegacyReceiverOperation::Read);
      assert_eq!(failure.mailbox,None);
      assert_eq!(failure.error,MessageError::NoAuthRequest);
      stop.cancel();
    },callback(context));
    result.unwrap();
  })
  .await
  .unwrap();
  assert!(mailbox.lock().is_empty());
}

#[tokio::test]
async fn auto_unlock_emits_each_setter_synchronously_and_resets_only_local_overrides() {
  fn record(source: rx::Rx<bool>) -> (Arc<Mutex<Vec<bool>>>, rx::Subscription) {
    let values = Arc::new(Mutex::new(Vec::new()));
    let next = values.clone();
    let subscription = source.subscribe_with_callback(move |value| next.lock().push(value), drop);
    (values, subscription)
  }

  for initial in [false, true] {
    let mut opts = options(Arc::new(FakePool::default()));
    opts.auto_unlock = initial;
    let owner = LegacyMessagesClient::new(opts).unwrap();
    let existing = owner.conversation(&signer(2).public_key()).unwrap();
    let (client, _client) = record(owner.auto_unlock());
    let (peer, _peer) = record(existing.auto_unlock());
    assert_eq!(*client.lock(), [initial]);
    assert_eq!(*peer.lock(), [initial]);
    owner.set_auto_unlock(!initial).unwrap();
    let created = owner.conversation(owner.pubkey()).unwrap();
    let (sibling, _sibling) = record(created.auto_unlock());
    assert_eq!(*sibling.lock(), [!initial]);
    owner.set_auto_unlock(initial).unwrap();
    existing.set_auto_unlock(!initial).unwrap();
    assert_eq!(*client.lock(), [initial, !initial, initial]);
    assert_eq!(*sibling.lock(), [!initial, initial]);
    assert_eq!(*peer.lock(), [initial, !initial, initial, !initial]);

    // Reapplying the same account setting still replaces a local override.
    owner.set_auto_unlock(initial).unwrap();
    assert_eq!(
      *peer.lock(),
      [initial, !initial, initial, !initial, initial]
    );
    assert_eq!(*client.lock(), [initial, !initial, initial, initial]);
    assert_eq!(*sibling.lock(), [!initial, initial, initial]);
    assert_eq!(existing.auto_unlock_enabled(), initial);
  }
}

#[tokio::test]
async fn legacy_lifecycle_replays_immediately_and_emits_every_synchronous_transition() {
  use MessageLifecycle::{Disposed, Idle, Running};
  let pool = Arc::new(FakePool::default());
  let owner = LegacyMessagesClient::new(options(pool.clone())).unwrap();
  let events = Arc::new(Mutex::new(Vec::new()));
  let seen = events.clone();
  let reentrant = owner.clone();
  let completed = Arc::new(AtomicBool::new(false));
  let done = completed.clone();
  let _lifetime = owner.lifecycle().subscribe_with_callback(
    move |phase| {
      let count = {
        let mut events = seen.lock();
        events.push(phase);
        events.len()
      };
      if count == 2 && phase == Running {
        reentrant.stop();
      }
    },
    move |_| done.store(true, Ordering::Release),
  );
  assert_eq!(*events.lock(), [Idle]);
  owner.start().unwrap();
  assert_eq!(*events.lock(), [Idle, Running, Idle]);
  assert!(pool.reads.lock().is_empty());
  owner.start().unwrap();
  owner.start().unwrap();
  owner.stop();
  owner.stop();
  owner.start().unwrap();
  owner.dispose();
  assert_eq!(
    *events.lock(),
    [Idle, Running, Idle, Running, Idle, Running, Disposed]
  );
  assert!(!completed.load(Ordering::Acquire));
  assert_eq!(rx::first_value_from(owner.lifecycle()).await, Ok(Disposed));
}

#[tokio::test]
async fn legacy_conversations_replay_disposal_after_their_receivers_have_completed() {
  use MessageLifecycle::{Disposed, Idle, Running};
  let pool = Arc::new(FakePool::default());
  let client = LegacyMessagesClient::new(options(pool.clone())).unwrap();
  let peer = client.conversation(&signer(2).public_key()).unwrap();
  let own = client.conversation(client.pubkey()).unwrap();
  assert!(!peer.is_disposed());
  let phases = Arc::new(Mutex::new(Vec::new()));
  let events = phases.clone();
  let _lifetime = peer
    .lifecycle()
    .subscribe_with_callback(move |phase| events.lock().push(phase), drop);
  peer.start().unwrap();
  peer.start().unwrap();
  own.start().unwrap();
  eventually(|| pool.updates.receiver_count() == 4).await;
  peer.stop();
  peer.stop();
  eventually(|| pool.updates.receiver_count() == 2).await;
  peer.start().unwrap();
  eventually(|| pool.updates.receiver_count() == 4).await;
  client.dispose();
  peer.dispose();
  peer.stop();
  eventually(|| pool.updates.receiver_count() == 0).await;
  assert_eq!(
    *phases.lock(),
    [Idle, Running, Idle, Running, Idle, Disposed]
  );
  assert_eq!(rx::first_value_from(peer.lifecycle()).await, Ok(Disposed));
  assert!(peer.is_disposed() && own.is_disposed());
  assert_eq!(
    rx::first_value_from(peer.receiver().lifecycle()).await,
    Err(rx::ValueError::Empty)
  );
  assert_eq!(peer.start(), Err(MessageError::Disposed));
  assert_eq!(own.start(), Err(MessageError::Disposed));
}

#[tokio::test]
async fn legacy_conversation_start_skips_the_receiver_when_an_observer_stops_it() {
  let pool = Arc::new(FakePool::default());
  let owner = LegacyMessagesClient::new(options(pool.clone())).unwrap();
  let chat = owner.conversation(&signer(2).public_key()).unwrap();
  let actor = chat.clone();
  let _stop = chat.lifecycle().subscribe_with_callback(
    move |state| {
      if state == MessageLifecycle::Running {
        actor.stop();
      }
    },
    drop,
  );
  chat.start().unwrap();
  assert!(pool.reads.lock().is_empty());
  assert_eq!(
    rx::first_value_from(chat.lifecycle()).await,
    Ok(MessageLifecycle::Idle)
  );
}
