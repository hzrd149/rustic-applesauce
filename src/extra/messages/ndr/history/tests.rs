use super::*;
use NdrDeliveryState::*;
use async_trait::async_trait;
use parking_lot::Mutex as SyncMutex;
use serde_json::json;
use std::sync::atomic::{AtomicU64, Ordering};

fn message(conversation: &str, id: &str, at: u64, delivery: NdrDeliveryState) -> StoredNdrMessage {
  StoredNdrMessage {
    id: id.into(),
    conversation_id: conversation.into(),
    content: "hello".into(),
    sender: if delivery == Received {
      conversation
    } else {
      "alice"
    }
    .into(),
    created_at: at,
    delivery,
    ..Default::default()
  }
}

fn reaction(id: &str, target: &str, content: &str, sender: &str) -> StoredNdrReaction {
  StoredNdrReaction {
    id: id.into(),
    target: target.into(),
    content: content.into(),
    sender: sender.into(),
  }
}

fn group(id: &str) -> NdrGroupRecord {
  NdrGroupRecord {
    data: NdrGroupData {
      id: id.into(),
      name: "Team".into(),
      members: vec!["alice".into(), "bob".into()],
      admins: vec!["alice".into()],
      created_at: 50_999,
      secret: Some("confidential".into()),
      accepted: Some(true),
      ..Default::default()
    },
    revision: 1,
    created_by: "alice".into(),
    removed: false,
  }
}

fn clock(now: &Arc<AtomicU64>) -> impl Fn() -> u64 + Send + Sync + 'static {
  let now = now.clone();
  move || now.load(Ordering::SeqCst)
}

#[tokio::test]
async fn ndr_history_preserves_original_plaintext_emoji_and_attachments_on_replay() {
  let storage = Arc::new(MemoryNdrStorage::default());
  storage.put("v1/session", json!(1)).await.unwrap();
  storage
    .put("app/future", json!({"future": true}))
    .await
    .unwrap();
  let history = NdrHistory::new(storage.clone());
  let record = json!({
    "id": "m1", "conversationId": "bob", "content": ":wave:", "sender": "alice",
    "createdAt": 100, "senderDevice": "phone", "replyTo": "m0", "delivery": "queued",
    "emojis": [{"shortcode": "wave", "url": "https://example.com/wave.png"}],
    "attachments": [{"url":"https://files.example.com/a", "type":"image/png", "decryptionKey": "11".repeat(32)}]
  });
  let first = from_value::<StoredNdrMessage>(record.clone()).unwrap();
  assert!(history.add_message(first.clone()).await.unwrap());
  assert!(
    !history
      .add_message(message("bob", "m1", 200, Received))
      .await
      .unwrap()
  );
  assert_eq!(
    storage.get("app/messages/bob/m1").await.unwrap(),
    Some(record.clone())
  );
  let restored = NdrHistory::new(storage.clone());
  restored.restore().await.unwrap();
  let rows = restored.messages("bob");
  assert_eq!(rows, [NdrMessage::from(first.clone())]);
  let mut hydrated = record;
  hydrated["reactions"] = json!({});
  assert_eq!(json!(rows[0]), hydrated);
  assert!(!format!("{first:?} {:?}", rows[0]).contains(":wave:"));
  assert!(!format!("{first:?} {:?}", rows[0]).contains(&"11".repeat(32)));
  restored.clear_conversation("bob").await.unwrap();
  assert_eq!(
    storage.list("").await.unwrap(),
    ["v1/session", "app/future"]
  );
}

#[tokio::test]
async fn ndr_reactions_and_receipts_follow_the_message_and_conversation() {
  let history = NdrHistory::new(Arc::new(MemoryNdrStorage::default()));
  for (id, sender) in [
    ("r1", "bob"),
    ("r1", "alice"),
    ("r2", "alice"),
    ("r3", "bob"),
  ] {
    history
      .add_reaction("bob", reaction(id, "shared", "+", sender))
      .await
      .unwrap();
  }
  let answer = reaction("r1", "shared", "-", "bob");
  assert!(!format!("{answer:?}").contains("bob"));
  history.add_reaction("alice", answer).await.unwrap();
  history
    .add_message(message("bob", "shared", 100, Received))
    .await
    .unwrap();
  history
    .add_message(message("alice", "shared", 100, Queued))
    .await
    .unwrap();
  history.advance_delivery("shared", Published).await.unwrap();
  history
    .advance_delivery("unknown", Published)
    .await
    .unwrap();
  for conversation in ["bob", "alice"] {
    history
      .add_receipt(conversation, &["shared".into()], Seen)
      .await
      .unwrap();
  }
  history.mark_read("alice", 100).await.unwrap();
  let summaries = history.conversations();
  assert_eq!(summaries.len(), 2);
  assert_eq!(summaries[0].id, "bob");
  assert_eq!(summaries[0].unread, 1);
  assert_eq!(summaries[1].id, "alice");
  assert_eq!(summaries[1].unread, 0);
  for summary in &summaries {
    assert_eq!(
      summary.last_message.as_ref(),
      history.messages(&summary.id).first()
    );
  }
  let incoming = summaries[0].last_message.as_ref().unwrap();
  assert_eq!(incoming.delivery, Received);
  assert_eq!(json!(incoming.reactions), json!({"+":["bob","alice"]}));
  let outgoing = summaries[1].last_message.as_ref().unwrap();
  assert_eq!(outgoing.delivery, Seen);
  assert_eq!(json!(outgoing.reactions), json!({"-":["bob"]}));
}

#[tokio::test]
async fn ndr_delivery_and_read_markers_only_advance() {
  let history = NdrHistory::new(Arc::new(MemoryNdrStorage::default()));
  history
    .add_message(message("bob", "m1", 100, Received))
    .await
    .unwrap();
  history
    .add_message(message("bob", "m2", 200, Received))
    .await
    .unwrap();
  history
    .add_message(message("bob", "m3", 300, Queued))
    .await
    .unwrap();
  assert_eq!(history.conversations()[0].unread, 2);
  assert_eq!(history.conversations()[0].kind, NdrConversationType::Direct);
  assert_eq!(history.last_read("bob"), 0);
  history.mark_read("bob", 100).await.unwrap();
  history.mark_read("bob", 99).await.unwrap();
  assert_eq!(history.last_read("bob"), 100);
  assert_eq!(history.conversations()[0].unread, 1);
  assert_eq!(
    history.conversations()[0].last_message.as_ref().unwrap().id,
    "m3"
  );
  history.advance_delivery("m3", Published).await.unwrap();
  history.advance_delivery("m3", Queued).await.unwrap();
  assert_eq!(history.messages("bob")[0].delivery, Published);
  let ids = ["m3".into()];
  assert_eq!(
    history.add_receipt("bob", &ids, Queued).await,
    Err(MessageError::InvalidMessage)
  );
  history.add_receipt("bob", &ids, Delivered).await.unwrap();
  assert_eq!(history.messages("bob")[0].delivery, Delivered);
  history.add_receipt("bob", &ids, Seen).await.unwrap();
  history.add_receipt("bob", &ids, Delivered).await.unwrap();
  history.advance_delivery("m3", Published).await.unwrap();
  assert_eq!(history.messages("bob")[0].delivery, Seen);
}

#[tokio::test]
async fn ndr_nested_group_history_does_not_mix_siblings() {
  let history = NdrHistory::new(Arc::new(MemoryNdrStorage::default()));
  let parent = get_ndr_group_conversation_id("team");
  let nested = get_ndr_group_conversation_id("team/room");
  let sibling = get_ndr_group_conversation_id("team/roommate");
  assert_eq!(parent, "group:team");
  assert_eq!(get_ndr_group_id("bob"), None);
  assert_eq!(get_ndr_group_id(&nested), Some("team/room"));
  let groups = ["team", "team/room", "team/roommate", "empty"].map(group);
  for record in &groups {
    history.put_group(record.clone()).await.unwrap();
  }
  assert!(!format!("{:?}", groups[1]).contains("confidential"));
  assert_eq!(history.groups(), groups);
  assert_eq!(history.group("team/room").as_ref(), Some(&groups[1]));
  history
    .add_message(message(&nested, "nested/message", 100, Received))
    .await
    .unwrap();
  history
    .add_message(message(&sibling, "sibling", 200, Queued))
    .await
    .unwrap();
  history
    .add_reaction(
      &nested,
      reaction("nested/reaction", "nested/message", "+", "bob"),
    )
    .await
    .unwrap();
  history
    .add_receipt(&nested, &["nested/message".into()], Seen)
    .await
    .unwrap();
  history.mark_read(&nested, 100).await.unwrap();
  let summaries = history.conversations();
  assert_eq!(
    summaries.iter().map(|s| s.id.as_str()).collect::<Vec<_>>(),
    [&parent, &sibling, &nested, "group:empty"]
  );
  assert_eq!(summaries[0].unread, 1);
  assert_eq!(summaries[0].last_message.as_ref().unwrap().id, "sibling");
  assert!(
    summaries[1]
      .last_message
      .as_ref()
      .unwrap()
      .reactions
      .is_empty()
  );
  assert_eq!(summaries[2].kind, NdrConversationType::Group);
  assert_eq!(summaries[2].group_id.as_deref(), Some("team/room"));
  assert_eq!(summaries[2].unread, 0);
  assert_eq!(
    summaries[2].last_message.as_ref().unwrap().reactions["+"],
    ["bob"]
  );
  assert_eq!(summaries[3].last_message, None);
  for summary in &summaries {
    assert_eq!(
      summary.last_message.as_ref(),
      history.messages(&summary.id).first()
    );
  }
  history.remove_group("team/room").await.unwrap();
  assert_eq!(history.group("team/room"), None);
  assert_eq!(history.last_read(&nested), 0);
  assert_eq!(history.messages(&parent), history.messages(&sibling));
  history.remove_group("team").await.unwrap();
  assert!(history.messages(&sibling).is_empty());
  assert_eq!(history.groups().len(), 2);
}

#[tokio::test]
async fn ndr_restore_removes_expired_messages_and_hydrates_nested_metadata() {
  let now = Arc::new(AtomicU64::new(1000));
  let storage = Arc::new(MemoryNdrStorage::default());
  let history = NdrHistory::with_clock(storage.clone(), clock(&now));
  let id = "group:team/room";
  history.put_group(group("team/room")).await.unwrap();
  history
    .add_message(message(id, "older", 100, Queued))
    .await
    .unwrap();
  let mut expiring = message(id, "expiring", 200, Received);
  expiring.expires_at = Some(1500);
  history.add_message(expiring).await.unwrap();
  history
    .add_reaction(id, reaction("r1", "older", "+", "bob"))
    .await
    .unwrap();
  history
    .add_receipt(id, &["older".into()], Seen)
    .await
    .unwrap();
  history.mark_read(id, 150).await.unwrap();
  let summary = || {
    history
      .conversations()
      .into_iter()
      .find(|s| s.id == id)
      .unwrap()
  };
  assert_eq!(summary().unread, 1);
  assert_eq!(summary().last_message.unwrap().id, "expiring");
  now.store(1500, Ordering::SeqCst);
  assert_eq!(summary().unread, 0);
  let older = summary().last_message.unwrap();
  assert_eq!(older.id, "older");
  assert_eq!(older.delivery, Seen);
  assert_eq!(older.reactions["+"], ["bob"]);
  let restored = NdrHistory::with_clock(storage.clone(), clock(&now));
  restored.restore().await.unwrap();
  assert_eq!(restored.conversations(), history.conversations());
  assert_eq!(restored.last_read(id), 150);
  assert_eq!(
    storage
      .get(&format!("app/messages/{id}/expiring"))
      .await
      .unwrap(),
    None
  );
  for (at, unread) in [(150, 0), (151, 1)] {
    restored
      .add_message(message(id, &at.to_string(), at, Received))
      .await
      .unwrap();
    assert_eq!(
      restored
        .conversations()
        .iter()
        .find(|s| s.id == id)
        .unwrap()
        .unread,
      unread
    );
  }
  restored.remove_group("team/room").await.unwrap();
  assert_eq!(restored.last_read(id), 0);
  assert!(restored.conversations().is_empty());
  assert!(storage.list("app/").await.unwrap().is_empty());
}

#[tokio::test]
async fn ndr_history_changes_replay_the_latest_revision_and_keep_snapshots_stable() {
  let now = Arc::new(AtomicU64::new(1000));
  let history = NdrHistory::with_clock(Arc::new(MemoryNdrStorage::default()), clock(&now));
  let updates = Arc::new(SyncMutex::new(Vec::new()));
  let recorder = updates.clone();
  let read = history.clone();
  let _subscription = history.changes().subscribe_with_callback(
    move |revision| {
      recorder.lock().push((revision, read.conversations()));
    },
    drop,
  );
  for (at, id) in [(100, "m1"), (200, "m2")] {
    let mut m = message("bob", id, at, Received);
    m.expires_at = Some(1500);
    history.add_message(m).await.unwrap();
    assert_eq!(updates.lock().last().unwrap().1[0].unread, 1);
    if at == 100 {
      history.mark_read("bob", 100).await.unwrap();
      assert_eq!(updates.lock().last().unwrap().1[0].unread, 0);
    }
  }
  now.store(1500, Ordering::SeqCst);
  assert_eq!(
    json!(history.conversations()),
    json!([{"id":"bob","type":"direct","unread":0}])
  );
  assert!(history.messages("bob").is_empty());
  assert_eq!(history.purge_expired().await.unwrap(), 2);
  assert_eq!(history.purge_expired().await.unwrap(), 0);
  history
    .add_message(message("bob", "m3", 300, Queued))
    .await
    .unwrap();
  history.clear_conversation("bob").await.unwrap();
  history.clear_conversation("bob").await.unwrap();
  let captured = updates.lock();
  assert_eq!(
    captured.iter().map(|(r, _)| *r).collect::<Vec<_>>(),
    [0, 1, 2, 3, 4, 5, 6]
  );
  assert_eq!(captured[1].1[0].last_message.as_ref().unwrap().id, "m1");
  assert!(captured[4].1.is_empty());
  assert!(captured[6].1.is_empty());
  let _late = history
    .changes()
    .subscribe_with_callback(|revision| assert_eq!(revision, 6), drop);
}

#[tokio::test]
async fn ndr_history_uses_the_same_custom_message_view_for_summaries() {
  let base = NdrHistory::new(Arc::new(MemoryNdrStorage::default()));
  for row in [
    message("bob", "visible", 100, Queued),
    message("bob", "hidden", 200, Received),
    message("alice", "other", 150, Received),
  ] {
    base.add_message(row).await.unwrap();
  }
  let reads = Arc::new(SyncMutex::new(Vec::new()));
  let recorded = reads.clone();
  let history = base.clone().with_message_view(move |id, mut messages| {
    recorded.lock().push(id.to_string());
    messages.retain(|m| m.id != "hidden");
    messages
  });
  let summaries = history.conversations();
  assert_eq!(reads.lock().as_slice(), ["bob", "alice"]);
  assert_eq!(summaries[0].id, "alice");
  assert_eq!(summaries[0].unread, 1);
  assert_eq!(summaries[1].id, "bob");
  assert_eq!(summaries[1].unread, 0);
  assert_eq!(summaries[1].last_message.as_ref().unwrap().id, "visible");
  assert_eq!(history.messages("bob").len(), 1);
  assert_eq!(base.messages("bob").len(), 2);
  base
    .add_message(message("bob", "a", 200, Queued))
    .await
    .unwrap();
  assert_eq!(base.messages("bob")[0].id, "a");
}

#[tokio::test]
async fn ndr_storage_distinguishes_cleared_labels_and_disabled_ttls() {
  let storage = Arc::new(MemoryNdrStorage::default());
  let history = NdrHistory::new(storage.clone());
  assert_eq!(history.ttl("bob"), None);
  assert_eq!(history.label("phone"), None);
  history.set_ttl("bob", Some(60)).await.unwrap();
  history
    .set_label("phone", Some("Phone".into()))
    .await
    .unwrap();
  let restored = NdrHistory::new(storage.clone());
  restored.restore().await.unwrap();
  assert_eq!(restored.ttl("bob"), Some(60));
  assert_eq!(restored.label("phone").as_deref(), Some("Phone"));
  restored.set_ttl("bob", None).await.unwrap();
  restored
    .set_label("phone", Some(String::new()))
    .await
    .unwrap();
  restored.set_label("desktop", None).await.unwrap();
  assert_eq!(storage.get("app/ttl/bob").await.unwrap(), Some(Value::Null));
  assert!(storage.list("app/labels/").await.unwrap().is_empty());
  history.restore().await.unwrap();
  assert_eq!(history.ttl("bob"), None);
  assert_eq!(history.label("phone"), None);
  assert!(history.conversations().is_empty());
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StorageFailure {
  List,
  Read,
  Write,
  Delete(&'static str),
}

#[derive(Default)]
struct DelayedStorage {
  inner: MemoryNdrStorage,
  failing: SyncMutex<Option<StorageFailure>>,
}

#[async_trait]
impl NdrStorage for DelayedStorage {
  async fn get(&self, key: &str) -> Result<Option<Value>, MessageError> {
    if *self.failing.lock() == Some(StorageFailure::Read) {
      return Err(MessageError::Storage);
    }
    self.inner.get(key).await
  }
  async fn list(&self, prefix: &str) -> Result<Vec<String>, MessageError> {
    if *self.failing.lock() == Some(StorageFailure::List) {
      return Err(MessageError::Storage);
    }
    let mut keys = self.inner.list(prefix).await.unwrap();
    keys.push("app/messages/vanished".into());
    Ok(keys)
  }
  async fn put(&self, key: &str, value: Value) -> Result<(), MessageError> {
    tokio::task::yield_now().await;
    if *self.failing.lock() == Some(StorageFailure::Write) {
      return Err(MessageError::Storage);
    }
    self.inner.put(key, value).await
  }
  async fn del(&self, key: &str) -> Result<(), MessageError> {
    if let Some(StorageFailure::Delete(prefix)) = *self.failing.lock()
      && key.starts_with(prefix)
    {
      return Err(MessageError::Storage);
    }
    self.inner.del(key).await
  }
}

#[tokio::test]
async fn ndr_history_serializes_racing_replays_and_propagates_storage_errors() {
  let storage = Arc::new(DelayedStorage::default());
  let history = NdrHistory::new(storage.clone());
  let first = message("bob", "m1", 100, Queued);
  let (a, b) = tokio::join!(
    history.add_message(first.clone()),
    history.add_message(first)
  );
  assert_eq!((a.unwrap(), b.unwrap()), (true, false));
  history.restore().await.unwrap();
  assert_eq!(history.messages("bob").len(), 1);
  *storage.failing.lock() = Some(StorageFailure::Write);
  assert_eq!(
    history.advance_delivery("m1", Published).await,
    Err(MessageError::Storage)
  );
  *storage.failing.lock() = Some(StorageFailure::Delete(MESSAGES));
  assert_eq!(
    history.clear_conversation("bob").await,
    Err(MessageError::Storage)
  );
  assert_eq!(history.messages("bob")[0].delivery, Queued);
  *storage.failing.lock() = None;
  for prefix in [MESSAGES, REACTIONS, RECEIPTS, READ, GROUPS, TTLS, LABELS] {
    let key = format!("{prefix}invalid");
    storage.put(&key, json!({"unknown":true})).await.unwrap();
    assert_eq!(history.restore().await, Err(MessageError::InvalidData));
    assert_eq!(history.messages("bob").len(), 1);
    storage.del(&key).await.unwrap();
  }
  history.clear_conversation("bob").await.unwrap();
  assert!(history.messages("bob").is_empty());
}

#[tokio::test]
async fn ndr_history_round_trips_records_and_inbox_from_pinned_typescript() {
  // Captured immediately before and after NdrHistory.restore at 040025bb, t=1000.
  let fixture: Value = serde_json::from_str(include_str!("pinned_history.json")).unwrap();
  let storage = Arc::new(MemoryNdrStorage::default());
  for (key, value) in fixture["initial"].as_object().unwrap() {
    storage.put(key, value.clone()).await.unwrap();
  }
  let history = NdrHistory::with_clock(storage.clone(), || 1000);
  history.restore().await.unwrap();
  assert_eq!(json!(history.conversations()), fixture["conversations"]);
  assert_eq!(history.ttl("peer"), Some(90));
  assert_eq!(history.label("device").as_deref(), Some("Laptop"));
  assert_eq!(history.last_read("peer"), 30);
  assert_eq!(storage.get("app/messages/peer/12").await.unwrap(), None);
  assert_eq!(
    json!(history.group("g")),
    fixture["initial"]["app/groups/g"]
  );
  for (key, value) in history.inner.records.read().iter() {
    assert_eq!(json!(value), fixture["initial"][key]);
  }
}

#[tokio::test]
async fn ndr_an_empty_group_suffix_does_not_promote_a_direct_summary() {
  let history = NdrHistory::new(Arc::new(MemoryNdrStorage::default()));
  history.put_group(group("")).await.unwrap();
  history
    .add_message(message("peer", "m", 1, Queued))
    .await
    .unwrap();
  let inbox = history.conversations();
  assert_eq!(inbox[0].id, "peer");
  assert_eq!(
    json!(inbox[1]),
    json!({"id":"group:","groupId":"","type":"direct","unread":0})
  );
}

#[tokio::test]
async fn ndr_history_failed_writes_do_not_update_the_mirror_or_notify_listeners() {
  let storage = Arc::new(DelayedStorage::default());
  let history = NdrHistory::new(storage.clone());
  let revisions = Arc::new(SyncMutex::new(Vec::new()));
  let updates = revisions.clone();
  let _subscription = history
    .changes()
    .subscribe_with_callback(move |value| updates.lock().push(value), drop);
  *storage.failing.lock() = Some(StorageFailure::Write);
  assert_eq!(
    history.add_message(message("p", "m", 32, Queued)).await,
    Err(MessageError::Storage)
  );
  assert_eq!(
    history
      .add_reaction("p", reaction("r", "m", "+", "p"))
      .await,
    Err(MessageError::Storage)
  );
  assert_eq!(
    history.add_receipt("p", &["m".into()], Seen).await,
    Err(MessageError::Storage)
  );
  assert_eq!(history.mark_read("p", 32).await, Err(MessageError::Storage));
  assert_eq!(
    history.put_group(group("g")).await,
    Err(MessageError::Storage)
  );
  assert_eq!(
    history.set_ttl("p", Some(60)).await,
    Err(MessageError::Storage)
  );
  assert_eq!(
    history.set_label("p", Some("phone".into())).await,
    Err(MessageError::Storage)
  );
  *storage.failing.lock() = Some(StorageFailure::Delete("app/"));
  assert_eq!(
    history.set_label("p", None).await,
    Err(MessageError::Storage)
  );
  assert_eq!(history.remove_group("g").await, Err(MessageError::Storage));
  assert_eq!(revisions.lock().as_slice(), [0]);
  assert!(history.inner.records.read().is_empty());
  assert!(storage.inner.list("").await.unwrap().is_empty());
}

#[tokio::test]
async fn ndr_history_propagates_failures_during_restore_cleanup_and_group_removal() {
  let storage = Arc::new(DelayedStorage::default());
  let history = NdrHistory::with_clock(storage.clone(), || 100);
  let mut expired = message("peer", "old", 10, Received);
  expired.expires_at = Some(100);
  history.add_message(expired).await.unwrap();
  history.put_group(group("g")).await.unwrap();
  history
    .add_message(message("group:g", "m", 20, Received))
    .await
    .unwrap();
  for failure in [
    StorageFailure::List,
    StorageFailure::Read,
    StorageFailure::Delete(MESSAGES),
  ] {
    *storage.failing.lock() = Some(failure);
    assert_eq!(history.restore().await, Err(MessageError::Storage));
    assert_eq!(history.messages("group:g").len(), 1);
  }
  assert_eq!(history.remove_group("g").await, Err(MessageError::Storage));
  assert_eq!(history.group("g"), None);
  assert_eq!(history.messages("group:g").len(), 1);
  *storage.failing.lock() = None;
  history.restore().await.unwrap();
  history.remove_group("g").await.unwrap();
  assert!(history.conversations().is_empty());
}
