use super::*;
use std::sync::mpsc::{Receiver, sync_channel};
use std::time::Duration;

use crate::{
  helpers::{lock_hidden_tags, set_hidden_tags_cache},
  rx::{BehaviorSubject, Observer},
  store::EventStoreOptions,
};
use serde_json::json;

fn store() -> EventStore {
  EventStore::with_options(EventStoreOptions {
    verify_event: None,
    model_keep_warm: Duration::ZERO,
    ..Default::default()
  })
}

fn observe<T: Send + 'static>(source: Rx<T>) -> (impl Drop, Receiver<T>) {
  let (tx, rx) = sync_channel(128);
  let sub = source.subscribe_with_callback(move |value| tx.try_send(value).unwrap(), drop);
  (sub, rx)
}

fn event(kind: u64, index: u64) -> Event {
  Event {
    id: format!("{index:064x}"),
    pubkey: "1".repeat(64),
    created_at: index,
    kind,
    tags: vec![],
    content: String::new(),
    sig: String::new(),
  }
}

#[tokio::test(start_paused = true)]
async fn finite_replay_expires_from_completion_even_with_retained_subscription_handles() {
  use std::sync::atomic::{AtomicUsize, Ordering};
  use tokio::time::advance;

  let store = EventStore::with_options(EventStoreOptions {
    model_keep_warm: Duration::from_secs(2),
    ..Default::default()
  });
  let calls = Arc::new(AtomicUsize::new(0));
  let reads = calls.clone();
  let model = store.model("finite", move |_| {
    rx::of(())
      .map(move |_| reads.fetch_add(1, Ordering::SeqCst))
      .into_cloneable_boxed()
  });
  let (first, original) = observe(model.clone());
  assert_eq!(original.try_recv().unwrap(), 0);
  assert!(store.models().is_empty());
  let fresh = store.model("finite", |_| rx::of(77usize));
  assert_eq!(store.models(), ["finite"]);
  advance(Duration::from_millis(1500)).await;
  let (late, replay) = observe(model.clone());
  assert_eq!(replay.try_recv().unwrap(), 0);
  advance(Duration::from_millis(501)).await;
  tokio::task::yield_now().await;
  let (renewed, now) = observe(model.clone());
  assert_eq!(now.try_recv().unwrap(), 1);
  drop((first, late));
  assert_eq!(observe(model).1.try_recv().unwrap(), 1);
  assert_eq!(calls.load(Ordering::SeqCst), 2);
  drop(renewed);
  let same = store.model("finite", |_| rx::of(88usize));
  assert_eq!(observe(same).1.try_recv().unwrap(), 77);
  drop(fresh);
  store.dispose();
}

#[tokio::test(start_paused = true)]
async fn nested_warm_models_disconnect_without_resubscribing_under_a_registry_lock() {
  use tokio::time::advance;

  let store = EventStore::unverified();
  let note = event(1, 23);
  let pointer = note.id.clone();
  let source = store.model("nested", |store| store.event(&pointer));
  assert_eq!(observe(source.clone()).1.try_recv().unwrap(), None);
  store.add(note.clone());
  assert_eq!(
    observe(source.clone()).1.try_recv().unwrap(),
    Some(note.clone())
  );
  advance(Duration::from_secs(61)).await;
  tokio::task::yield_now().await;
  assert!(store.is_claimed(&note));
  advance(Duration::from_secs(61)).await;
  tokio::task::yield_now().await;
  assert!(!store.is_claimed(&note));
  assert!(store.models().is_empty());
  assert_eq!(observe(source).1.try_recv().unwrap(), Some(note));
  store.dispose();
}

#[tokio::test(start_paused = true)]
async fn a_warm_connection_that_finishes_restores_its_full_completion_window() {
  use crate::rx::{Subject, Termination};
  use tokio::time::advance;

  let store = EventStore::unverified();
  let mut subject = Subject::<u32>::shared();
  let model = store.model("complete", |_| subject.clone().into_cloneable_boxed());
  let (sub, values) = observe(model.clone());
  let _ = subject.on_next(1);
  assert_eq!(values.try_recv().unwrap(), 1);
  drop(sub);
  advance(Duration::from_secs(30)).await;
  let _ = subject.on_next(2);
  subject.on_termination(Termination::Completed);
  assert!(store.models().is_empty());
  advance(Duration::from_secs(31)).await;
  tokio::task::yield_now().await;
  let (_late, replay) = observe(model.clone());
  assert_eq!(replay.try_recv().unwrap(), 2);
  advance(Duration::from_secs(30)).await;
  tokio::task::yield_now().await;
  let (_new, empty) = observe(model);
  assert!(empty.try_recv().is_err());
}

#[test]
fn event_model_starts_with_presence_then_follows_insert_and_removal() {
  let store = store();
  let note = event(1, 1);
  let (_late, later) = observe(event_model(&store, note.id.as_str()));
  assert_eq!(later.try_recv().unwrap(), None);
  store.add(note.clone());
  assert_eq!(later.try_recv().unwrap(), Some(note.clone()));
  let (_early, existing) = observe(event_model(&store, &note));
  assert_eq!(existing.try_recv().unwrap(), Some(note.clone()));
  store.remove(&note.id);
  assert_eq!(existing.try_recv().unwrap(), None);
  assert_eq!(later.try_recv().unwrap(), None);
}

#[test]
fn replaceable_model_follows_winners_and_clears_the_current_version() {
  let store = store();
  let old = event(0, 1);
  let new = event(0, 2);
  store.add(old.clone());
  let (_sub, values) = observe(replaceable_model(
    &store,
    &AddressPointer {
      kind: 0,
      pubkey: old.pubkey.clone(),
      identifier: String::new(),
      relays: vec![],
    },
  ));
  assert_eq!(values.try_recv().unwrap(), Some(old));
  store.add(new.clone());
  assert_eq!(values.try_recv().unwrap(), Some(new.clone()));
  store.remove(&new.id);
  assert_eq!(values.try_recv().unwrap(), None);
}

#[test]
fn filters_model_only_new_skips_the_snapshot_and_keeps_matching_inserts() {
  let store = store();
  let filters = [Filter {
    kinds: Some(vec![1]),
    ..Default::default()
  }];
  let first = event(1, 1);
  let second = event(1, 2);
  store.add(first.clone());
  let (_snapshot, all) = observe(filters_model(&store, &filters, false));
  let (_live, live) = observe(filters_model(&store, &filters, true));
  store.add(event(7, 3));
  store.add(second.clone());
  assert_eq!(all.try_iter().collect::<Vec<_>>(), [first, second.clone()]);
  assert_eq!(live.try_iter().collect::<Vec<_>>(), [second]);
}

#[tokio::test(start_paused = true)]
async fn timeline_model_batches_on_a_fixed_window_and_releases_claims() {
  let store = store();
  let first = event(1, 1);
  let second = event(1, 2);
  let filters = [Filter::default()];
  let (batch, values) = observe(timeline_model(&store, &filters, false));
  let (immediate, live) = observe(timeline_model(
    &store,
    &filters,
    TimelineOptions {
      batch_window: None,
      ..Default::default()
    },
  ));
  assert!(values.try_recv().unwrap().is_empty());
  assert!(live.try_recv().unwrap().is_empty());
  store.add(first.clone());
  assert_eq!(live.try_recv().unwrap(), std::slice::from_ref(&first));
  tokio::time::advance(Duration::from_millis(15)).await;
  store.add(second.clone());
  assert!(values.try_recv().is_err());
  let snapshot = live.try_recv().unwrap();
  assert_eq!(snapshot, [second.clone(), first.clone()]);
  tokio::time::advance(Duration::from_millis(1)).await;
  tokio::task::yield_now().await;
  assert_eq!(values.try_recv().unwrap(), snapshot);
  drop(immediate);
  assert!(store.is_claimed(&second));
  store.remove(&first.id);
  tokio::time::advance(Duration::from_millis(16)).await;
  tokio::task::yield_now().await;
  assert_eq!(values.try_recv().unwrap(), std::slice::from_ref(&second));
  assert_eq!(snapshot, [second.clone(), first]);
  drop(batch);
  assert!(!store.is_claimed(&second));
}

#[test]
fn profile_model_filters_invalid_metadata_and_replays_the_last_usable_value() {
  let store = store();
  let mut profile = event(0, 1);
  let (_first, values) = observe(store.profile(&profile.pubkey));
  assert!(values.try_recv().is_err());
  profile.content = r#"{"name":"Ada","website":"ada.example.com"}"#.into();
  store.add(profile.clone());
  let expected = Some(json!({"name":"Ada","website":"https://ada.example.com"}));
  assert_eq!(values.try_recv().unwrap(), expected);
  store.add(event(0, 2));
  assert!(values.try_recv().is_err());
  let (_second, replay) = observe(profile_model(&store, &profile.pubkey));
  assert_eq!(replay.try_recv().unwrap(), expected);
}

#[test]
fn contact_models_distinguish_missing_locked_and_unlocked_content() {
  let store = store();
  let mut contact = event(3, 1);
  let alice = ProfilePointer::from("a".repeat(64));
  let bob = ProfilePointer::from("b".repeat(64));
  contact.tags.push(vec!["p".into(), alice.pubkey.clone()]);
  contact.content = "ciphertext".into();
  let (_all, all) = observe(store.contacts(&contact.pubkey));
  let (_public, public) = observe(store.public_contacts(&contact.pubkey));
  let (_hidden, hidden) = observe(store.hidden_contacts(&contact.pubkey));
  let (_content, plaintext) = observe(store.encrypted_content(&contact.id));
  assert!(all.try_recv().unwrap().is_empty());
  assert_eq!(public.try_recv().unwrap(), None);
  assert_eq!(hidden.try_recv().unwrap(), None);
  assert_eq!(plaintext.try_recv().unwrap(), None);
  store.add(contact.clone());
  assert_eq!(all.try_recv().unwrap(), std::slice::from_ref(&alice));
  assert_eq!(public.try_recv().unwrap(), Some(vec![alice.clone()]));
  assert_eq!(hidden.try_recv().unwrap(), Some(None));
  assert_eq!(plaintext.try_recv().unwrap(), None);
  let mut cached = store.get_cached_event(&contact.id).unwrap();
  let mut registry = crate::helpers::EncryptionRegistry::default();
  registry.set_hidden_tags_encryption_method(3, crate::helpers::EncryptionMethod::Nip04);
  registry.apply(&mut cached);
  let tags = vec![vec!["p".into(), bob.pubkey.clone()]];
  set_hidden_tags_cache(&mut cached, tags.clone()).unwrap();
  assert_eq!(all.try_recv().unwrap(), [alice.clone(), bob.clone()]);
  assert_eq!(hidden.try_recv().unwrap(), Some(Some(vec![bob])));
  let expected = Some(serde_json::to_string(&tags).unwrap());
  assert_eq!(plaintext.try_recv().unwrap(), expected);
  let (_direct, direct) = observe(encrypted_content_model(&store, contact.clone()));
  let (_owned, owned) = observe(encrypted_content_model(&store, contact.id));
  assert_eq!(direct.try_recv().unwrap(), expected);
  assert_eq!(owned.try_recv().unwrap(), expected);
  lock_hidden_tags(&mut cached);
  assert_eq!(plaintext.try_recv().unwrap(), None);
  assert_eq!(direct.try_recv().unwrap(), None);
  assert_eq!(hidden.try_recv().unwrap(), Some(None));
  assert_eq!(all.try_recv().unwrap(), [alice]);
  assert!(public.try_recv().is_err());
}

#[test]
fn contacts_from_an_external_loader_keep_public_tags_after_eviction() {
  let store = store();
  let mut contact = event(3, 1);
  let alice = ProfilePointer::from("a".repeat(64));
  contact.tags.push(vec!["p".into(), alice.pubkey.clone()]);
  let author = contact.pubkey.clone();
  let loaded = contact.clone();
  store.set_event_loader(move |_| rx::of(loaded.clone()));
  let (_sub, values) = observe(store.contacts(&author));
  assert_eq!(
    values.try_iter().last().unwrap(),
    std::slice::from_ref(&alice)
  );
  assert!(store.remove(&contact.id));
  assert_eq!(contacts_for(&store, &contact), [alice]);
}

const READ: &str = "wss://read.example.com/";
const WRITE: &str = "wss://write.example.com/";

fn relays(key: &str, id: u64) -> Event {
  let mut list = event(10002, id);
  list.pubkey = key.to_owned();
  list.tags = vec![
    vec!["r".into(), READ.into(), "read".into()],
    vec!["r".into(), WRITE.into(), "write".into()],
  ];
  list
}

#[test]
fn mailboxes_model_selects_read_and_write_relays_and_refreshes_late_contacts() {
  let store = store();
  let keys = ["a".repeat(64), "b".repeat(64), "c".repeat(64)];
  let mut contact = event(3, 1);
  contact.tags = keys
    .iter()
    .map(|key| vec!["p".into(), key.clone()])
    .collect();
  let author = contact.pubkey.clone();
  store.add(contact);
  let (_list, mailbox) = observe(store.mailboxes(&keys[1]));
  assert_eq!(mailbox.try_recv().unwrap(), None);
  store.add(relays(&keys[1], 2));
  assert_eq!(
    mailbox.try_recv().unwrap(),
    Some(Mailboxes {
      inboxes: vec![READ.into()],
      outboxes: vec![WRITE.into()],
    })
  );
  let (_selection, selection) = observe(store.outbox(&author, OutboxModelOptions::new(10)));
  let mut expected = keys.map(ProfilePointer::from);
  expected[1].relays = vec![WRITE.into()];
  assert_eq!(selection.try_recv().unwrap(), expected);
  store.add(relays(&expected[2].pubkey, 3));
  expected[2].relays = vec![WRITE.into()];
  assert_eq!(selection.try_recv().unwrap(), expected);

  let mut options = OutboxModelOptions::new(10);
  options.kind = MailboxKind::Inbox;
  let (_sub, inboxes) = observe(outbox_model(&store, author, options));
  expected[1].relays = vec![READ.into()];
  expected[2].relays = vec![READ.into()];
  assert_eq!(inboxes.try_recv().unwrap(), expected);
}

#[test]
fn outbox_model_applies_fixed_and_live_blacklists_after_mailbox_expansion() {
  let store = store();
  let mut contact = event(3, 1);
  let author = contact.pubkey.clone();
  let key = "a".repeat(64);
  contact.tags.push(vec!["p".into(), key.clone()]);
  store.add(contact);
  store.add(relays(&key, 2));
  let mut options = OutboxModelOptions::new(10);
  options.blacklist = Some(vec![WRITE.to_owned()].into());
  let (_fixed, fixed) = observe(store.outbox(&author, options.clone()));
  let blocked = ProfilePointer::from(key);
  assert_eq!(fixed.try_recv().unwrap(), std::slice::from_ref(&blocked));
  let mut blacklist = BehaviorSubject::<Vec<String>>::shared(vec![]);
  options.blacklist = Some(blacklist.clone().into_cloneable_boxed().into());
  let (_hot, hot) = observe(store.outbox(&author, options));
  let mut allowed = blocked.clone();
  allowed.relays.push(WRITE.to_owned());
  assert_eq!(hot.try_recv().unwrap(), std::slice::from_ref(&allowed));
  let _ = blacklist.on_next(vec![WRITE.to_owned()]);
  assert_eq!(hot.try_recv().unwrap(), [blocked]);
  let _ = blacklist.on_next(vec![]);
  assert_eq!(hot.try_recv().unwrap(), [allowed]);
  assert!(fixed.try_recv().is_err());
}

#[test]
fn outbox_model_keys_share_identical_options_and_distinguish_live_inputs() {
  let mut user = ProfilePointer::from("a");
  let mut options = OutboxModelOptions::new(10);
  options.max_relays_per_user = Some(2);
  options.blacklist = Some(vec![READ.to_owned()].into());
  let first = options.get_key(&user);
  user.relays.push(WRITE.to_owned());
  assert_eq!(first, options.clone().get_key(&user));
  options.blacklist = Some(vec![WRITE.to_owned()].into());
  assert_ne!(first, options.get_key(&user));
  options.blacklist = Some(rx::of(vec![READ.to_owned()]).into());
  let live = options.clone();
  options.blacklist = Some(rx::of(vec![READ.to_owned()]).into());
  assert_ne!(live.get_key(&user), options.get_key(&user));
  assert_eq!(live.get_key(&user), live.clone().get_key(&user));
  options.score = Some(|_, coverage, _| coverage);
  assert_eq!(options.score.unwrap()(WRITE, 0.5, 1), 0.5);
  let by_coverage = options.get_key(&user);
  options.score = Some(|_, _, popularity| popularity as f64);
  assert_eq!(options.score.unwrap()(WRITE, 0.5, 1), 1.0);
  assert_ne!(by_coverage, options.get_key(&user));
}

mod timeline;
