use super::*;
use serde_json::Value;

#[derive(Default)]
struct PausingStorage {
  inner: MemoryNdrStorage,
  block: AtomicBool,
  started: Notify,
  resume: Notify,
  fail_delete: AtomicBool,
  fail_write: Mutex<Option<&'static str>>,
  fail_published: AtomicBool,
  fail_get: AtomicBool,
  fail_list: AtomicBool,
  block_list: AtomicBool,
}

#[async_trait]
impl NdrStorage for PausingStorage {
  async fn get(&self, key: &str) -> Result<Option<Value>, MessageError> {
    if self.fail_get.load(Ordering::SeqCst) {
      return Err(MessageError::Storage);
    }
    self.inner.get(key).await
  }
  async fn put(&self, key: &str, value: Value) -> Result<(), MessageError> {
    if self.block.swap(false, Ordering::SeqCst) {
      self.started.notify_one();
      self.resume.notified().await;
    }
    if self
      .fail_write
      .lock()
      .is_some_and(|prefix| key.starts_with(prefix))
    {
      return Err(MessageError::Storage);
    }
    if self.fail_published.load(Ordering::SeqCst) && value["delivery"] == "published" {
      return Err(MessageError::Storage);
    }
    self.inner.put(key, value).await
  }
  async fn del(&self, key: &str) -> Result<(), MessageError> {
    if self.fail_delete.load(Ordering::SeqCst) {
      return Err(MessageError::Storage);
    }
    self.inner.del(key).await
  }
  async fn list(&self, prefix: &str) -> Result<Vec<String>, MessageError> {
    if self.block_list.swap(false, Ordering::SeqCst) {
      self.started.notify_one();
      self.resume.notified().await;
    }
    if self.fail_list.load(Ordering::SeqCst) {
      return Err(MessageError::Storage);
    }
    self.inner.list(prefix).await
  }
}

#[tokio::test]
async fn ndr_a_new_writer_waits_for_storage_in_flight_at_disposal() {
  let storage = Arc::new(PausingStorage::default());
  let relay = Arc::new(TestRelay::default());
  let mut config = options(&relay, 6);
  config.storage = storage.clone();
  config.lock_name = Some(format!("ndr:test:lease:{}", config.pubkey));
  let first = NdrMessagesClient::new(config.clone()).unwrap();
  first.start().await.unwrap();
  let next = NdrMessagesClient::new(config).unwrap();
  storage.block.store(true, Ordering::SeqCst);
  let writer = first.clone();
  let pending =
    tokio::spawn(async move { writer.set_device_label("device", Some("written")).await });
  storage.started.notified().await;
  first.dispose();
  let replacement = next.clone();
  let start = tokio::spawn(async move { replacement.start().await });
  tokio::task::yield_now().await;
  assert!(!start.is_finished());
  storage.resume.notify_one();
  pending.await.unwrap().unwrap();
  start.await.unwrap().unwrap();
  assert_eq!(next.history().label("device").as_deref(), Some("written"));
  assert_eq!(
    first.set_device_label("device", Some("late")).await,
    Err(MessageError::Disposed)
  );
  next.dispose();
}

#[tokio::test]
async fn ndr_store_sent_reconciles_a_publication_accepted_during_the_local_history_write() {
  let storage = Arc::new(PausingStorage::default());
  let relay = Arc::new(TestRelay::default());
  let mut config = options(&relay, 7);
  config.storage = storage.clone();
  let client = NdrMessagesClient::new(config).unwrap();
  client.start().await.unwrap();
  let mut inner = signed(7, 14, 100, "queued", vec![]).await;
  inner.sig.clear();
  let peer = signer(8).public_key();
  storage.block.store(true, Ordering::SeqCst);
  let (result, ()) = tokio::join!(client.store_sent(&peer, &inner), async {
    storage.started.notified().await;
    client.0.published.lock().put(inner.id.clone(), ());
    storage.resume.notify_one();
  });
  result.unwrap();
  assert_eq!(
    client.history().messages(&peer)[0].delivery,
    NdrDeliveryState::Published
  );
}

#[tokio::test(start_paused = true)]
async fn ndr_storage_purge_reports_background_failures_and_stops_on_disposal() {
  let storage = Arc::new(PausingStorage::default());
  let relay = Arc::new(TestRelay::default());
  let mut config = options(&relay, 1);
  config.storage = storage.clone();
  let client = NdrMessagesClient::new(config).unwrap();
  let mut errors = watch_errors(&client);
  client.start().await.unwrap();
  client
    .history()
    .add_message(StoredNdrMessage {
      id: "expired".into(),
      conversation_id: "peer".into(),
      expires_at: Some(2),
      ..Default::default()
    })
    .await
    .unwrap();
  storage.fail_delete.store(true, Ordering::SeqCst);
  tokio::task::yield_now().await;
  tokio::time::advance(Duration::from_secs(60)).await;
  assert_eq!(
    errors.next().await,
    Some(NdrClientError {
      operation: NdrOperation::Storage,
      error: MessageError::Storage
    })
  );
  storage.fail_delete.store(false, Ordering::SeqCst);
  tokio::time::advance(Duration::from_secs(60)).await;
  tokio::task::yield_now().await;
  assert!(
    storage
      .inner
      .list("app/messages/")
      .await
      .unwrap()
      .is_empty()
  );
  client.dispose();
  tokio::task::yield_now().await;
  assert!(errors.next().await.is_none());
}

fn with_storage(relay: &Arc<TestRelay>) -> (NdrMessagesClient, Arc<PausingStorage>) {
  let storage = Arc::new(PausingStorage::default());
  let mut config = options(relay, 6);
  config.storage = storage.clone();
  (NdrMessagesClient::new(config).unwrap(), storage)
}

#[tokio::test]
async fn ndr_restore_reports_storage_errors_and_cancellation_can_resume_after_taking_a_lease() {
  let relay = Arc::new(TestRelay::default());
  for phase in ["list", "read", "write"] {
    let (client, storage) = with_storage(&relay);
    storage.fail_list.store(phase == "list", Ordering::SeqCst);
    storage.fail_get.store(phase == "read", Ordering::SeqCst);
    if phase == "write" {
      *storage.fail_write.lock() = Some("v1/")
    }
    assert_eq!(client.start().await, Err(MessageError::Storage));
    assert_eq!(value(client.lifecycle()).await, NdrClientLifecycle::Error);
  }

  let storage = Arc::new(PausingStorage::default());
  let mut config = options(&relay, 6);
  config.storage = storage.clone();
  config.lock_name = Some("ndr:restart-cancelled-start".into());
  let client = NdrMessagesClient::new(config).unwrap();
  storage.block_list.store(true, Ordering::SeqCst);
  use futures_util::FutureExt;
  let mut start = Box::pin(client.start());
  assert!(start.as_mut().now_or_never().is_none());
  storage.started.notified().await;
  drop(start);
  assert_eq!(
    value(client.lifecycle()).await,
    NdrClientLifecycle::Starting
  );
  client.start().await.unwrap();
  assert_eq!(value(client.lifecycle()).await, NdrClientLifecycle::Ready);
  client.dispose();

  for pause_list in [true, false] {
    let (client, storage) = with_storage(&relay);
    storage.block_list.store(pause_list, Ordering::SeqCst);
    storage.block.store(!pause_list, Ordering::SeqCst);
    let (result, ()) = tokio::join!(client.start(), async {
      storage.started.notified().await;
      client.dispose();
      storage.resume.notify_one();
    });
    assert_eq!(result, Err(MessageError::Disposed));
    assert_eq!(
      value(client.lifecycle()).await,
      NdrClientLifecycle::Disposed
    );
  }
}

#[tokio::test(start_paused = true)]
async fn ndr_failed_outbox_ack_commit_leaves_the_original_wire_event_for_retry() {
  let relay = Arc::new(TestRelay::default());
  let (client, storage) = with_storage(&relay);
  client.start().await.unwrap();
  let runtime = client.runtime();
  let event = signed(2, 30078, 123, "invite", vec![]).await;
  *storage.fail_write.lock() = Some("v1/");
  assert_eq!(
    runtime.enqueue_publication(event.clone(), None).await,
    Err(MessageError::Storage)
  );
  assert_eq!(value(client.pending_publications()).await, 0);
  *storage.fail_write.lock() = None;
  runtime
    .enqueue_publication(event.clone(), None)
    .await
    .unwrap();
  *storage.fail_write.lock() = Some("v1/");
  let mut errors = watch_errors(&client);
  tokio::time::advance(Duration::from_secs(30)).await;
  assert_eq!(
    errors.next().await,
    Some(NdrClientError {
      operation: NdrOperation::Storage,
      error: MessageError::Storage
    })
  );
  assert_eq!(value(client.pending_publications()).await, 1);
  assert_eq!(relay.events.lock()[0], event);
  *storage.fail_write.lock() = None;
  client.retry_publications().await.unwrap();
  assert_eq!(value(client.pending_publications()).await, 0);
  assert_eq!(relay.events.lock()[0], event);
  client.dispose();
}

#[tokio::test]
async fn ndr_storage_failures_do_not_clear_drafts_or_mark_unpersisted_messages_seen() {
  let relay = Arc::new(TestRelay::default());
  let (alice, storage) = with_storage(&relay);
  let bob = new_client(&relay, 2);
  tokio::join!(register(&alice), register(&bob));
  let peer = bob.pubkey();
  let direct = alice.conversation(peer);
  let group = alice.create_group("team", &[peer.into()]).await.unwrap();
  let id = group.group_id();
  let mut rumor = signed(2, 14, 100, "incoming", vec![]).await;
  rumor.sig.clear();
  alice.receive_direct(&rumor, peer, None).await.unwrap();
  let mut labeled = signed(2, 14, 101, "group", vec![vec!["l".into(), id.into()]]).await;
  labeled.sig.clear();
  alice.receive_direct(&labeled, peer, None).await.unwrap();

  *storage.fail_write.lock() = Some("app/read/");
  assert_eq!(direct.mark_seen().await, Err(MessageError::Storage));
  assert_eq!(group.mark_seen().await, Err(MessageError::Storage));
  assert_eq!(alice.history().last_read(peer), 0);
  assert_eq!(alice.history().last_read(group.id()), 0);
  *storage.fail_write.lock() = Some("v1/");
  assert_eq!(direct.mark_seen().await, Err(MessageError::Storage));
  assert_eq!(alice.history().last_read(peer), rumor.created_at);
  assert_eq!(
    direct.send(chat("fail checkpoint")).await.err(),
    Some(MessageError::Storage)
  );
  assert_eq!(
    group.send(chat("fail checkpoint")).await.err(),
    Some(MessageError::Storage)
  );
  assert_eq!(group.rename("updated").await, Err(MessageError::Storage));
  assert_eq!(
    alice.create_group("uncommitted", &[]).await.err(),
    Some(MessageError::Storage)
  );
  *storage.fail_write.lock() = Some("app/messages/");
  assert_eq!(
    direct.send(chat("fail write")).await.err(),
    Some(MessageError::Storage)
  );
  assert!(!value(direct.sending()).await);
  assert_eq!(
    group.send(chat("fail group write")).await.err(),
    Some(MessageError::Storage)
  );
  assert!(!value(group.sending()).await);
  *storage.fail_write.lock() = None;

  storage.fail_get.store(true, Ordering::SeqCst);
  assert_eq!(direct.send_draft(vec![]).await, Err(MessageError::Storage));
  assert_eq!(group.send_draft(vec![]).await, Err(MessageError::Storage));
  storage.fail_get.store(false, Ordering::SeqCst);
  let draft = MessageDraft {
    content: "saved".into(),
    ..Default::default()
  };
  direct.set_draft(draft.clone()).await.unwrap();
  group.set_draft(draft.clone()).await.unwrap();
  storage.fail_delete.store(true, Ordering::SeqCst);
  assert_eq!(direct.send_draft(vec![]).await, Err(MessageError::Storage));
  assert_eq!(group.send_draft(vec![]).await, Err(MessageError::Storage));
  assert_eq!(
    direct
      .load_draft()
      .await
      .unwrap()
      .as_deref()
      .map(|d| d.content.as_str()),
    Some("saved")
  );
  assert_eq!(group.leave().await, Err(MessageError::Storage));
  assert_eq!(direct.delete().await, Err(MessageError::Storage));
  alice.dispose();
  bob.dispose();
}

#[tokio::test]
async fn ndr_disposal_in_an_observer_prevents_start_from_publishing_ready() {
  let relay = Arc::new(TestRelay::default());
  let mut config = options(&relay, 6);
  config.lock_name = Some("ndr:cancel-start".into());
  let client = NdrMessagesClient::new(config).unwrap();
  let cancellation = client.0.closed.clone();
  let _lifecycle = client.lifecycle().subscribe_with_callback(
    move |phase| {
      if phase == NdrClientLifecycle::Starting {
        cancellation.cancel();
      }
    },
    drop,
  );
  assert_eq!(client.start().await, Err(MessageError::Disposed));
  client.dispose();
  let client = new_client(&relay, 6);
  let stop = client.clone();
  let _state = client.state().subscribe_with_callback(
    move |state| {
      if state.session_manager_ready {
        stop.dispose();
      }
    },
    drop,
  );
  assert_eq!(client.start().await, Err(MessageError::Disposed));
  assert_eq!(
    value(client.lifecycle()).await,
    NdrClientLifecycle::Disposed
  );
}

#[tokio::test]
async fn ndr_early_acceptance_and_delivery_write_errors_keep_publication_state_consistent() {
  let relay = Arc::new(TestRelay::default());
  let (client, storage) = with_storage(&relay);
  client.start().await.unwrap();
  let peer = signer(8).public_key();
  let mut sent = signed(6, 14, 100, "early", vec![]).await;
  sent.sig.clear();
  client.0.published.lock().put(sent.id.clone(), ());
  client.store_sent(&peer, &sent).await.unwrap();
  assert_eq!(
    client.history().messages(&peer)[0].delivery,
    NdrDeliveryState::Published
  );

  let mut late = signed(6, 14, 200, "crossing", vec![]).await;
  late.sig.clear();
  storage.fail_published.store(true, Ordering::SeqCst);
  storage.block.store(true, Ordering::SeqCst);
  let (result, ()) = tokio::join!(client.store_sent(&peer, &late), async {
    storage.started.notified().await;
    client.0.published.lock().put(late.id.clone(), ());
    storage.resume.notify_one();
  });
  assert_eq!(result, Err(MessageError::Storage));
  assert_eq!(
    client.history().messages(&peer)[0].delivery,
    NdrDeliveryState::Queued
  );

  let envelope = signed(8, 30078, 123, "pending", vec![]).await;
  client
    .runtime()
    .enqueue_publication(envelope, Some(late.id.clone()))
    .await
    .unwrap();
  assert_eq!(
    client.retry_publications().await,
    Err(MessageError::Storage)
  );
  assert_eq!(value(client.pending_publications()).await, 1);
  storage.fail_published.store(false, Ordering::SeqCst);
  client.retry_publications().await.unwrap();
  assert_eq!(value(client.pending_publications()).await, 0);
  assert_eq!(
    client.history().messages(&peer)[0].delivery,
    NdrDeliveryState::Published
  );
  client.dispose();
}

#[tokio::test]
async fn ndr_received_content_propagates_each_failed_history_write() {
  let relay = Arc::new(TestRelay::default());
  let (client, storage) = with_storage(&relay);
  let me = client.pubkey();
  let peer = signer(2).public_key();
  let group = NdrGroupRecord {
    data: NdrGroupData {
      id: "team".into(),
      members: vec![me.into(), peer.clone()],
      ..Default::default()
    },
    ..Default::default()
  };
  client.history().put_group(group).await.unwrap();

  *storage.fail_write.lock() = Some("app/");
  for group in [false, true] {
    let mut tags = vec![vec!["e".into(), "target".into()]];
    if group {
      tags.push(vec!["l".into(), "team".into()]);
    }
    for (kind, content) in [(14, "hello"), (7, "+")] {
      let mut rumor = signed(2, kind, 100, content, tags.clone()).await;
      rumor.sig.clear();
      assert_eq!(
        client.receive_direct(&rumor, &peer, None).await,
        Err(MessageError::Storage)
      );
    }
  }
  let mut receipt = signed(
    2,
    15,
    101,
    "seen",
    vec![
      vec!["e".into(), "target".into()],
      vec!["p".into(), peer.clone()],
    ],
  )
  .await;
  receipt.sig.clear();
  assert_eq!(
    client.receive_direct(&receipt, &peer, None).await,
    Err(MessageError::Storage)
  );
  assert_eq!(
    client.receive_direct(&receipt, me, None).await,
    Err(MessageError::Storage)
  );
  assert_eq!(client.history().last_read(&peer), 0);
  assert!(client.history().messages(&peer).is_empty());
  assert!(client.history().messages("group:team").is_empty());
  client.dispose();
  assert_eq!(
    client.receive_direct(&receipt, &peer, None).await,
    Err(MessageError::Disposed)
  );
}

#[tokio::test]
async fn ndr_device_operations_surface_storage_failures_and_preserve_local_device_state() {
  let relay = Arc::new(TestRelay::default());
  let (client, storage) = with_storage(&relay);
  let runtime = client.runtime();
  client.start().await.unwrap();
  let prepared = client.prepare_registration(None).await.unwrap();
  let unused = new_client(&relay, 1);
  assert_eq!(
    unused.publish_registration(prepared.clone(), None).await,
    Err(MessageError::NotLoaded)
  );
  unused.dispose();
  *storage.fail_write.lock() = Some("v1/");
  assert_eq!(
    client.publish_registration(prepared, None).await,
    Err(MessageError::Storage)
  );
  assert_eq!(
    client.create_link_invite(None).await,
    Err(MessageError::Storage)
  );
  assert_eq!(client.rotate_invite().await, Err(MessageError::Storage));
  let device = signer(3).public_key();
  assert_eq!(
    runtime.register_device_identity(&device, None).await,
    Err(MessageError::Storage)
  );

  *storage.fail_write.lock() = Some("app/labels/");
  let prepared = client.prepare_registration(Some("phone")).await.unwrap();
  assert_eq!(
    client.publish_registration(prepared, None).await,
    Err(MessageError::Storage)
  );
  assert!(runtime.get_state().is_current_device_registered);
  assert_eq!(
    runtime
      .register_device_identity(&device, Some("desktop"))
      .await,
    Err(MessageError::Storage)
  );
  let laptop = new_client(&relay, 6);
  laptop.start().await.unwrap();
  let url = laptop.create_link_invite(None).await.unwrap();
  assert_eq!(
    client.approve_link(&url, Some("laptop")).await,
    Err(MessageError::Storage)
  );
  *storage.fail_write.lock() = Some("v1/");
  let url = laptop.create_link_invite(None).await.unwrap();
  assert_eq!(
    client.approve_link(&url, None).await,
    Err(MessageError::Storage)
  );
  client.dispose();
  laptop.dispose();
  assert_eq!(
    client.prepare_registration(None).await.unwrap_err(),
    MessageError::Disposed
  );
}

#[tokio::test]
async fn ndr_disposal_while_restoring_a_registered_device_suppresses_republication() {
  let relay = Arc::new(TestRelay::default());
  let config = options(&relay, 1);
  let client = NdrMessagesClient::new(config.clone()).unwrap();
  register(&client).await;
  client.dispose();
  let restored = NdrMessagesClient::new(config).unwrap();
  let stop = restored.clone();
  let _state = restored.state().subscribe_with_callback(
    move |state| {
      if state.is_current_device_registered {
        stop.dispose();
      }
    },
    drop,
  );
  assert_eq!(restored.start().await, Err(MessageError::Disposed));
}

#[tokio::test]
async fn ndr_refresh_preserves_queued_work_if_the_storage_layer_is_unavailable() {
  let relay = Arc::new(TestRelay::default());
  let (client, storage) = with_storage(&relay);
  register(&client).await;
  let chatroom = client.conversation(&signer(2).public_key());
  chatroom.send(chat("queued")).await.unwrap();
  *storage.fail_write.lock() = Some("v1/");
  assert_eq!(
    client.retry_publications().await,
    Err(MessageError::Storage)
  );
  let prepared = client.prepare_registration(None).await.unwrap().event;
  let roster = signed(
    6,
    prepared.kind,
    prepared.created_at,
    &prepared.content,
    prepared.tags,
  )
  .await;
  assert_eq!(
    client.runtime().receive(roster).await,
    Err(MessageError::Storage)
  );
  let revoked = ndr::AppKeys::new(vec![]).get_event_at(
    nostr::PublicKey::from_hex(client.pubkey()).unwrap(),
    unix_now() + 30,
  );
  let revoked = serde_json::to_value(revoked).unwrap();
  let tags = serde_json::from_value(revoked["tags"].clone()).unwrap();
  let signed_event = signed(6, 37368, unix_now() + 30, "", tags).await;
  relay.reply.lock().push_back(vec![signed_event]);
  assert_eq!(
    client.retry_publications().await,
    Err(MessageError::Storage)
  );
  client.dispose();
}
