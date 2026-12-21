use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::{FutureExt, StreamExt, TryStreamExt};
use tokio::sync::{mpsc, oneshot};
use tokio::time::timeout;

use super::*;
use crate::{
  casts::{CastError, EventCast},
  helpers::{
    ContentError, get_encrypted_content, is_encrypted_content_from_cache,
    set_encrypted_content_cache,
  },
  rx::{
    Observer, Termination, defer, from_iter, of,
    tests::{capacity, collect, note},
    throw_error, try_bounded,
  },
};

#[tokio::test]
async fn observable_exports_compose_subjects_and_first_and_last_value_conversions() {
  let mut events = Subject::<u8>::shared();
  let mut latest = BehaviorSubject::<u8>::shared(2);
  let mut history = ReplaySubject::<u8>::shared(Some(1));
  let _ = history.on_next(3);
  let stream: Observable<Vec<u8>> = combine_latest([
    events.clone().into_cloneable_boxed(),
    latest.clone().into_cloneable_boxed(),
    history.clone().into_cloneable_boxed(),
  ]);
  let (_sub, values, _) = collect(stream);
  let _ = events.on_next(1);
  let _ = latest.on_next(4);
  let _ = history.on_next(5);
  assert_eq!(
    *values.lock().unwrap(),
    [vec![1, 2, 3], vec![1, 4, 3], vec![1, 4, 5]]
  );
  let merged = merge([of(1), of(2)]);
  assert_eq!(first_value_from(merged.clone()).await, Ok(1));
  assert_eq!(last_value_from(merged).await, Ok(2));
}

#[test]
fn dynamic_inline_errors_wrap_messages_and_primitives_but_null_terminates_the_source() {
  for (value, message) in [
    (serde_json::json!({"message":"custom"}), Some("custom")),
    (serde_json::json!("primitive"), Some("")),
    (Value::Null, None),
  ] {
    let source = of(1)
      .with_error_type()
      .concat(throw_error(value))
      .into_cloneable_boxed();
    let (_sub, values, done) = collect(catch_error_inline_json(source));
    if let Some(message) = message {
      assert_eq!(
        *values.lock().unwrap(),
        [Ok(1), Err(InlineError::Message(message.into()))]
      );
      assert_eq!(*done.lock().unwrap(), Some(Termination::Completed));
    } else {
      assert_eq!(*values.lock().unwrap(), [Ok(1)]);
      assert_eq!(
        *done.lock().unwrap(),
        Some(Termination::Error(InlineError::NullReceiver))
      );
    }
  }
}

#[derive(Clone, Debug)]
struct Note(EventCast);

impl Cast for Note {
  fn new(event: Event, store: &EventStore) -> Result<Self, CastError> {
    if event.kind != 1 {
      return Err(CastError::InvalidKind(event.kind));
    }
    Ok(Self(EventCast::new(event, store)))
  }

  fn base_mut(&mut self) -> &mut EventCast {
    &mut self.0
  }
}

#[test]
fn event_cast_preserves_absence_and_timeline_cast_skips_failed_items_in_order() {
  let store = EventStore::unverified();
  let invalid = Event {
    kind: 2,
    ..note("b", 2)
  };
  let first = note("a", 1);
  let last = note("c", 3);
  let input = from_iter([
    Some(first.clone()),
    Some(invalid.clone()),
    None,
    Some(last.clone()),
  ]);
  let (_, values, _) = collect(cast_event_stream::<Note>(input, &store));
  let events = values.lock().unwrap();
  let ids = events
    .iter()
    .map(|n| n.as_ref().map(|note| note.0.id()))
    .collect::<Vec<_>>();
  assert_eq!(ids, [Some("a"), None, None, Some("c")]);
  let input = from_iter([vec![first, invalid.clone(), last], vec![invalid]]);
  let (_, values, _) = collect(cast_timeline_stream::<Note>(input, &store));
  let timeline = values.lock().unwrap();
  assert_eq!(
    timeline[0]
      .iter()
      .map(|note| note.0.id())
      .collect::<Vec<_>>(),
    ["a", "c"]
  );
  assert!(timeline[1].is_empty());
}

#[test]
fn event_watch_reemits_only_the_current_id_until_the_selection_is_cleared() {
  let store = EventStore::unverified();
  let a = store.add(note("a", 1)).unwrap();
  let b = store.add(note("b", 1)).unwrap();
  let mut source = Subject::<Option<Event>>::shared();
  let (_sub, values, _) = collect(watch_event_updates(
    source.clone().into_cloneable_boxed(),
    &store,
  ));
  let _ = source.on_next(None);
  assert!(store.update(a.clone()));
  let _ = source.on_next(Some(a.clone()));
  assert!(store.update(a.clone()));
  assert!(store.update(b.clone()));
  let _ = source.on_next(Some(b.clone()));
  assert!(store.update(a.clone()));
  let _ = source.on_next(None);
  assert!(store.update(b.clone()));
  assert_eq!(
    *values.lock().unwrap(),
    [None, Some(a.clone()), Some(a), Some(b), None]
  );
}

#[test]
fn timeline_subscriptions_start_empty_and_rebuild_membership_after_replacement() {
  let store = EventStore::unverified();
  let a = store.add(note("a", 1)).unwrap();
  let b = store.add(note("b", 2)).unwrap();
  let mut source = Subject::<Vec<Event>>::shared();
  let view = watch_timeline_updates(source.clone().into_cloneable_boxed(), &store);
  let (_first, first, _) = collect(view.clone());
  let _ = source.on_next(vec![a.clone()]);
  let (_second, second, _) = collect(view);
  assert!(store.update(a.clone()));
  assert!(second.lock().unwrap().is_empty());
  let _ = source.on_next(vec![b.clone()]);
  assert!(store.update(a.clone()));
  assert!(store.update(b.clone()));
  let _ = source.on_next(vec![]);
  assert!(store.update(b.clone()));
  assert_eq!(
    *first.lock().unwrap(),
    [
      vec![a.clone()],
      vec![a],
      vec![b.clone()],
      vec![b.clone()],
      vec![]
    ]
  );
  assert_eq!(*second.lock().unwrap(), [vec![b.clone()], vec![b], vec![]]);
}

#[test]
fn shared_event_identity_is_distinct_from_equal_wire_fields() {
  let item = Arc::new(note("same", 1));
  let replacement = Arc::new(note("same", 1));
  let mut arrays = Subject::shared();
  let mut updates = Subject::shared();
  let view = watch_events_by_identity(
    arrays.clone().into_cloneable_boxed(),
    updates.clone().into_cloneable_boxed(),
  );
  let (_sub, values, _) = collect(view);
  let _ = arrays.on_next(vec![item.clone()]);
  let _ = updates.on_next(replacement.clone());
  let _ = updates.on_next(item.clone());
  let _ = arrays.on_next(vec![replacement.clone()]);
  let _ = updates.on_next(item.clone());
  let _ = updates.on_next(replacement.clone());
  let snapshots = values.lock().unwrap();
  assert_eq!(snapshots.len(), 4);
  for (snapshot, expected) in snapshots
    .iter()
    .zip([&item, &item, &replacement, &replacement])
  {
    assert!(Arc::ptr_eq(&snapshot[0], expected));
  }
}

#[test]
fn a_cold_timeline_tracks_different_snapshots_for_simultaneous_subscriptions() {
  let store = EventStore::unverified();
  let a = store.add(note("a", 1)).unwrap();
  let b = store.add(note("b", 2)).unwrap();
  let calls = AtomicUsize::new(0);
  let source = defer(move || {
    let id = if calls.fetch_add(1, Ordering::SeqCst) == 0 {
      "a"
    } else {
      "b"
    };
    of(vec![note(id, 1)])
  });
  let view = watch_events_updates(source, &store);
  let (_first, first, _) = collect(view.clone());
  let (_second, second, _) = collect(view);
  assert!(store.update(a));
  assert_eq!(first.lock().unwrap().len(), 2);
  assert_eq!(second.lock().unwrap().len(), 1);
  assert!(store.update(b));
  assert_eq!(first.lock().unwrap().len(), 2);
  assert_eq!(second.lock().unwrap().len(), 2);
}

#[test]
fn duplicate_filter_forgets_removed_events_and_allows_reinsertion() {
  let store = EventStore::unverified();
  let item = note("a", 1);
  let mut input = Subject::<Event>::shared();
  let (_sub, values, _) = collect(filter_duplicate_events(
    input.clone().into_cloneable_boxed(),
    store.clone(),
  ));
  for _ in 0..2 {
    let _ = input.on_next(item.clone());
  }
  assert_eq!(
    values.lock().unwrap().as_slice(),
    std::slice::from_ref(&item)
  );
  assert!(store.remove(&item.id));
  let _ = input.on_next(item.clone());
  assert_eq!(*values.lock().unwrap(), [item.clone(), item]);
  store.dispose();
}

#[tokio::test]
async fn async_store_mapping_releases_deduplication_state_on_store_eviction() {
  let store = AsyncEventStore::with_options(crate::store::EventStoreOptions {
    verify_event: None,
    ..Default::default()
  });
  let mut source = Subject::<Event>::shared();
  let mapped = filter_duplicate_events_async(
    source.clone().into_cloneable_boxed(),
    store.clone(),
    capacity(2),
  );
  let mut output = try_bounded(mapped, capacity(2));
  assert!(output.next().now_or_never().is_none());
  let first = note("a", 1);
  let second = note("b", 2);
  let _ = source.on_next(first.clone());
  assert_eq!(output.next().await, Some(Ok(first.clone())));
  let _ = source.on_next(first.clone());
  let _ = source.on_next(second.clone());
  assert_eq!(output.next().await, Some(Ok(second)));
  assert!(store.remove(&first.id).await.unwrap());
  let _ = source.on_next(first.clone());
  assert_eq!(output.next().await, Some(Ok(first.clone())));
  assert_eq!(store.prune(None), 2);
  let _ = source.on_next(first.clone());
  source.on_termination(Termination::Completed);
  assert_eq!(output.next().await, Some(Ok(first)));
  assert_eq!(output.next().await, None);
}

fn user(name: &str, relays: &[&str]) -> ProfilePointer {
  ProfilePointer {
    pubkey: name.into(),
    relays: relays.iter().map(|url| url.to_string()).collect(),
  }
}

fn list(name: &str) -> Event {
  Event {
    pubkey: name.into(),
    kind: 10002,
    tags: vec![
      vec!["r".into(), "wss://read.example.com/".into(), "read".into()],
      vec![
        "r".into(),
        "wss://write.example.com/".into(),
        "write".into(),
      ],
    ],
    ..note(name, 5)
  }
}

#[test]
fn mailbox_lookup_preserves_contacts_without_lists_and_selects_the_requested_direction() {
  let store = EventStore::unverified();
  let contacts = vec![
    user("alice", &["wss://hint.example.com/"]),
    user("bob", &[]),
  ];
  let source = of(contacts.clone());
  let (_out, outbox, _) = collect(include_mailboxes(
    source.clone(),
    &store,
    MailboxKind::default(),
  ));
  let (_in, inbox, _) = collect(include_mailboxes(source, &store, MailboxKind::Inbox));
  assert_eq!(outbox.lock().unwrap()[0], contacts);
  assert!(store.add(list("alice")).is_some());
  assert_eq!(
    outbox.lock().unwrap()[1],
    [
      user(
        "alice",
        &["wss://write.example.com/", "wss://hint.example.com/"]
      ),
      contacts[1].clone()
    ]
  );
  assert_eq!(
    inbox.lock().unwrap()[1][0].relays,
    ["wss://read.example.com/", "wss://hint.example.com/"]
  );
}

#[test]
fn mailbox_subscriptions_retain_active_users_batch_contact_changes_and_stop_removed_users() {
  let mut contacts = Subject::<Vec<ProfilePointer>>::shared();
  let mut alice = Subject::<Option<Event>>::shared();
  let mut bob = Subject::<Option<Event>>::shared();
  let calls = Arc::new(Mutex::new(Vec::new()));
  let history = calls.clone();
  let a = alice.clone().into_cloneable_boxed();
  let b = bob.clone().into_cloneable_boxed();
  let source = include_mailboxes_with(
    contacts.clone().into_cloneable_boxed(),
    MailboxKind::Outbox,
    move |key| {
      let branch = if key == "alice" { a.clone() } else { b.clone() };
      history.lock().push(key);
      branch
    },
  );
  let (_sub, values, end) = collect(source);
  let _ = contacts.on_next(vec![user("alice", &[]), user("alice", &[])]);
  assert!(values.lock().unwrap().is_empty());
  let _ = alice.on_next(Some(list("alice")));
  assert_eq!(values.lock().unwrap()[0].len(), 2);
  let _ = contacts.on_next(vec![user("bob", &[]), user("alice", &[])]);
  assert_eq!(values.lock().unwrap().len(), 1);
  let _ = bob.on_next(None);
  assert_eq!(values.lock().unwrap().len(), 2);
  let _ = contacts.on_next(vec![user("bob", &[])]);
  let _ = alice.on_next(None);
  assert_eq!(values.lock().unwrap().len(), 3);
  let _ = contacts.on_next(vec![]);
  assert_eq!(*calls.lock(), ["alice", "bob"]);
  assert_eq!(values.lock().unwrap()[3], vec![]);
  contacts.on_termination(Termination::Completed);
  assert_eq!(*end.lock().unwrap(), Some(Termination::Completed));
}

#[test]
fn relay_choices_recompute_for_live_blacklists_fallbacks_and_limits() {
  let users = vec![user("alice", &["r1", "r2"]), user("bob", &["r2"])];
  let mut blacklist = BehaviorSubject::shared(Vec::<String>::new());
  let mut fallback = BehaviorSubject::shared(vec!["r3".to_owned()]);
  let input =
    ignore_blacklisted_relays(of(users.clone()), blacklist.clone().into_cloneable_boxed());
  let (_sub, values, _) = collect(include_fallback_relays(
    input,
    fallback.clone().into_cloneable_boxed(),
  ));
  assert_eq!(values.lock().unwrap()[0], users);
  let _ = blacklist.on_next(vec!["r2".into()]);
  let _ = fallback.on_next(vec!["r4".into()]);
  assert_eq!(
    values.lock().unwrap()[1],
    [user("alice", &["r1"]), user("bob", &["r3"])]
  );
  assert_eq!(values.lock().unwrap()[2][1], user("bob", &["r4"]));
  let mut limits = BehaviorSubject::shared(1usize);
  let mut cap = BehaviorSubject::shared(2usize);
  let input = filter_optimal_relays(
    of(users.clone()),
    limits.clone().into_cloneable_boxed(),
    cap.clone().into_cloneable_boxed(),
  );
  let (_sub, values, _) = collect(input);
  let _ = limits.on_next(2);
  let _ = cap.on_next(1);
  let expected = vec![user("alice", &["r2"]), user("bob", &["r2"])];
  assert_eq!(values.lock().unwrap()[0], expected);
  assert_eq!(values.lock().unwrap()[1][0].relays, ["r2", "r1"]);
  assert_eq!(values.lock().unwrap()[2], expected);
  let (_, fixed, _) = collect(filter_optimal_relays(of(users), 2usize, 1usize));
  assert_eq!(fixed.lock().unwrap()[0], expected);
}

#[test]
fn relay_selection_waits_for_controls_and_propagates_control_and_upstream_errors() {
  let mut controls = Subject::<Vec<String>, &str>::shared();
  let users = of(vec![user("alice", &["relay"])])
    .with_error_type()
    .into_cloneable_boxed();
  let view = ignore_blacklisted_relays(users, controls.clone().into_cloneable_boxed());
  let view = include_fallback_relays(view, vec!["fallback".to_owned()]);
  let (_sub, values, done) = collect(filter_optimal_relays(view, 1, 1));
  assert!(values.lock().unwrap().is_empty());
  let _ = controls.on_next(vec!["relay".into()]);
  assert_eq!(
    *values.lock().unwrap(),
    [vec![user("alice", &["fallback"])]]
  );
  controls.on_termination(Termination::Error("control failed"));
  assert_eq!(
    *done.lock().unwrap(),
    Some(Termination::Error("control failed"))
  );

  let view = include_fallback_relays(throw_error("source failed"), Vec::new());
  let (_, values, done) = collect(view);
  assert!(values.lock().unwrap().is_empty());
  assert_eq!(
    *done.lock().unwrap(),
    Some(Termination::Error("source failed"))
  );
}

type Reads = mpsc::Sender<(String, oneshot::Sender<()>)>;

#[derive(Default)]
struct Cache {
  requests: Option<Reads>,
  keys: Mutex<Vec<String>>,
  saved: Mutex<std::collections::HashMap<String, String>>,
  writes: AtomicUsize,
}

#[async_trait]
impl EncryptedContentCache for Cache {
  async fn get_item(&self, key: &str) -> Result<Option<String>, ContentError> {
    self.keys.lock().push(key.to_owned());
    if let Some(requests) = &self.requests {
      let (reply, gate) = oneshot::channel();
      requests.send((key.to_owned(), reply)).await.unwrap();
      gate.await.unwrap();
    }
    match key {
      "miss" => Ok(None),
      "bad" => Err(ContentError::Storage("test failure".into())),
      "hit" => Ok(self.saved.lock().get(key).cloned()),
      _ => Ok(Some("cached".into())),
    }
  }
  async fn set_item(&self, key: &str, value: &str) -> Result<(), ContentError> {
    self.saved.lock().insert(key.to_owned(), value.to_owned());
    self.writes.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

fn encrypted(id: &str) -> CachedEvent {
  CachedEvent::new(Event {
    kind: 4,
    ..note(id, 1)
  })
}

#[tokio::test]
async fn cache_restoration_reads_supported_locked_events_and_preserves_every_miss_or_failure() {
  let mut known = encrypted("known");
  set_encrypted_content_cache(&mut known, "existing".into());
  let source = from_iter([
    encrypted("hit"),
    encrypted("miss"),
    encrypted("bad"),
    known,
    CachedEvent::new(note("public", 1)),
  ]);
  let storage = Arc::new(Cache::default());
  storage.set_item("hit", "").await.unwrap();
  let view = restore_encrypted_content_from_cache(source, storage.clone(), 1).unwrap();
  let values = try_bounded(view, capacity(5))
    .try_collect::<Vec<_>>()
    .await
    .unwrap();
  assert_eq!(
    values.iter().map(|e| e.id.as_str()).collect::<Vec<_>>(),
    ["hit", "miss", "bad", "known", "public"]
  );
  assert_eq!(get_encrypted_content(&values[0]), Some(""));
  assert!(is_encrypted_content_from_cache(&values[0]));
  assert_eq!(get_encrypted_content(&values[1]), None);
  assert_eq!(get_encrypted_content(&values[2]), None);
  assert_eq!(get_encrypted_content(&values[3]), Some("existing"));
  assert_eq!(*storage.keys.lock(), ["hit", "miss", "bad"]);
  assert_eq!(storage.writes.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn cache_restoration_limits_pending_reads_and_waits_for_each_in_completion_order() {
  let (sender, mut reads) = mpsc::channel(3);
  let storage = Arc::new(Cache {
    requests: Some(sender),
    ..Default::default()
  });
  let view = restore_encrypted_content_from_cache(
    from_iter([encrypted("a"), encrypted("b"), encrypted("c")]),
    storage.clone(),
    2,
  )
  .unwrap();
  assert!(storage.keys.lock().is_empty());
  let mut output = try_bounded(view, capacity(3));
  assert!(output.next().now_or_never().is_none());
  timeout(Duration::from_secs(2), async {
    let (a, first) = reads.recv().await.unwrap();
    let (b, second) = reads.recv().await.unwrap();
    assert_eq!([a, b], ["a", "b"]);
    assert!(reads.try_recv().is_err());
    second.send(()).unwrap();
    let (c, third) = reads.recv().await.unwrap();
    assert_eq!(c, "c");
    let value = output.next().await.unwrap().unwrap();
    assert_eq!(value.id, "b");
    assert_eq!(get_encrypted_content(&value), Some("cached"));
    first.send(()).unwrap();
    assert_eq!(output.next().await.unwrap().unwrap().id, "a");
    third.send(()).unwrap();
    assert_eq!(output.next().await.unwrap().unwrap().id, "c");
    assert!(output.next().await.is_none());
  })
  .await
  .unwrap();
}

#[tokio::test(start_paused = true)]
async fn cache_unsubscription_cancels_the_active_lookup_without_starting_queued_work() {
  let (sender, mut reads) = mpsc::channel(2);
  let storage = Arc::new(Cache {
    requests: Some(sender),
    ..Default::default()
  });
  let source = from_iter([encrypted("a"), encrypted("b")]);
  let view = restore_encrypted_content_from_cache(source, storage.clone(), 1).unwrap();
  let (subscription, values, _) = collect(view);
  let (_, mut reply) = timeout(Duration::from_secs(2), reads.recv())
    .await
    .unwrap()
    .unwrap();
  drop(subscription);
  timeout(Duration::from_secs(2), reply.closed())
    .await
    .unwrap();
  assert_eq!(*storage.keys.lock(), ["a"]);
  assert!(values.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn cache_subscribes_to_hot_input_immediately_and_upstream_errors_cancel_a_blocked_lookup() {
  let (sender, mut reads) = mpsc::channel(1);
  let storage = Arc::new(Cache {
    requests: Some(sender),
    ..Default::default()
  });
  let mut source = Subject::<CachedEvent, &str>::shared();
  let view =
    restore_encrypted_content_from_cache(source.clone().into_cloneable_boxed(), storage, 1)
      .unwrap();
  let (subscription, values, done) = collect(view);
  let _ = source.on_next(encrypted("hot"));
  timeout(Duration::from_secs(2), async {
    let (id, mut gate) = reads.recv().await.unwrap();
    assert_eq!(id, "hot");
    source.on_termination(Termination::Error("aborted"));
    gate.closed().await;
  })
  .await
  .unwrap();
  assert!(values.lock().unwrap().is_empty());
  assert_eq!(
    *done.lock().unwrap(),
    Some(Termination::Error(DeliveryError::Source("aborted")))
  );
  drop(subscription);
}

#[tokio::test]
async fn cache_rejects_bad_limits_and_propagates_source_errors_and_queue_lag() {
  let cache = Arc::new(Cache::default());
  assert_eq!(
    restore_encrypted_content_from_cache(of(encrypted("a")), cache.clone(), 0).err(),
    Some(CapacityError::Zero)
  );
  let source = throw_error::<CachedEvent, _>("upstream");
  let view = restore_encrypted_content_from_cache(source, cache.clone(), None).unwrap();
  assert_eq!(
    first_value_from(view).await.err(),
    Some(ValueError::Source(DeliveryError::Source("upstream")))
  );
  let view = restore_encrypted_content_with_limits(
    from_iter([encrypted("a"), encrypted("b")]),
    cache,
    capacity(1),
    capacity(1),
  );
  assert_eq!(
    first_value_from(view).await.err(),
    Some(ValueError::Source(DeliveryError::Lagged { missed: 1 }))
  );
}
