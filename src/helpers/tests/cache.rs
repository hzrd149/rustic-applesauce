use super::*;
use std::sync::{
  Arc,
  atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

#[test]
fn metadata_is_typed_copy_on_write_and_omitted_from_wire_events() {
  let mut cached = CachedEvent::new(event(1));
  assert!(cached.cache().is_empty());
  set_cached_value(&mut cached, "memo", "memo-a".to_owned());
  assert_eq!(
    get_cached_value::<String>(&cached, "memo").unwrap(),
    "memo-a"
  );
  assert_eq!(get_cached_value::<Vec<String>>(&cached, "memo"), None);
  assert_eq!(json!(cached), json!(event(1)));
  assert!(!format!("{cached:?}").contains("memo-a"));
  let mut clone = cached.clone();
  assert!(remove_cached_value(&mut clone, "memo"));
  assert!(!delete_cached_value(&mut clone, "memo"));
  assert!(cached.cache().contains("memo"));
  let mut copy = CachedEvent::from(Event {
    content: "edited".into(),
    ..cached.clone().into_event()
  });
  assert!(copy.cache().is_empty());
  let mut calls = 0;
  let mut compute = || {
    calls += 1;
    calls
  };
  assert_eq!(
    *get_or_compute_cached_value(&mut cached, "epoch", &mut compute),
    1
  );
  assert_eq!(
    *get_or_compute_cached_value(&mut cached, "epoch", &mut compute),
    1
  );
  assert_eq!(
    *get_or_compute_cached_value(&mut copy, "epoch", &mut compute),
    2
  );
  assert_eq!(calls, 2);
  assert_eq!(copy.content, "edited");
  assert_eq!(cached.into_event(), event(1));
}

#[test]
fn identity_memos_are_stable_but_changed_wire_copies_recompute() {
  let mut post = event(30023);
  post.tags = vec![
    strings(&["d", "original"]),
    strings(&["expiration", "1732999999"]),
    strings(&["t", "old"]),
  ];
  let mut cached = CachedEvent::from(post);
  let address = format!("30023:{}:original", cached.pubkey);
  assert_eq!(cached.get_event_uid(), address);
  assert_eq!(cached.get_replaceable_address(), Some(address.as_str()));
  assert_eq!(cached.get_replaceable_identifier(), "original");
  assert_eq!(cached.get_expiration_timestamp(), Some(1732999999));
  assert_eq!(cached.get_expiration_timestamp(), Some(1732999999));
  assert!(cached.get_indexable_tags().contains("t:old"));
  for key in [
    EVENT_UID_SYMBOL,
    REPLACEABLE_ADDRESS_SYMBOL,
    REPLACEABLE_IDENTIFIER_SYMBOL,
    EXPIRATION_TIMESTAMP_SYMBOL,
    EVENT_INDEXABLE_TAGS_SYMBOL,
  ] {
    assert!(cached.cache().contains(key));
    assert!(json!(cached).get(key).is_none());
  }
  let mut wire = cached.into_event();
  wire.tags = vec![strings(&["d", "new"]), strings(&["t", "fresh"])];
  let mut edited = CachedEvent::from(wire);
  assert!(edited.cache().is_empty());
  assert!(edited.get_event_uid().ends_with(":new"));
  assert_eq!(edited.get_expiration_timestamp(), None);
  assert!(edited.get_indexable_tags().contains("t:fresh"));
  assert!(!edited.get_indexable_tags().contains("t:old"));
}

#[test]
fn profile_contact_and_mailbox_memos_are_isolated_by_symbol() {
  let mut metadata = event(0);
  metadata.content = r#"{"name":"Ada"}"#.into();
  let mut cached = CachedEvent::new(metadata);
  assert_eq!(cached.get_profile_content().unwrap()["name"], "Ada");
  assert!(cached.cache().contains(PROFILE_CONTENT_SYMBOL));
  let mut contacts = event(3);
  contacts.tags.push(strings(&["p", &contacts.pubkey]));
  contacts.content = r#"{"wss://read.com":{"read":true}}"#.into();
  let mut cached = CachedEvent::new(contacts);
  assert_eq!(cached.get_public_contacts().len(), 1);
  assert_eq!(
    cached.get_relays_from_contacts_event().unwrap()["wss://read.com"],
    "inbox"
  );
  assert!(cached.cache().contains(PUBLIC_CONTACTS_SYMBOL));
  assert!(cached.cache().contains(CONTACTS_RELAYS_SYMBOL));
  let mut mailboxes = event(10002);
  mailboxes.tags.push(strings(&["r", "wss://both.com"]));
  let mut cached = CachedEvent::from(mailboxes);
  assert_eq!(cached.get_inboxes(), ["wss://both.com/"]);
  assert_eq!(cached.get_outboxes(), ["wss://both.com/"]);
  assert!(cached.cache().contains(MAILBOXES_INBOXES_SYMBOL));
  assert!(cached.cache().contains(MAILBOXES_OUTBOXES_SYMBOL));
}

#[test]
fn event_provenance_and_verification_markers_do_not_change_signature_checks() {
  let mut cached = CachedEvent::new(event(1));
  assert!(!is_from_cache(&cached));
  assert!(get_seen_relays(&cached).is_none());
  assert!(!is_from_relay(&cached, "a"));
  mark_from_cache(&mut cached);
  assert!(is_from_cache(&cached));
  assert!(fake_verify_event(&mut cached));
  assert_eq!(
    get_cached_value::<bool>(&cached, VERIFIED_SYMBOL),
    Some(&true)
  );
  assert!(!verify_event(&cached));
  assert!(VerifiedEvent::try_from(cached.clone().into_event()).is_err());
  assert_eq!(add_seen_relay(&mut cached, "a").len(), 1);
  assert_eq!(add_seen_relay(&mut cached, "a").len(), 1);
  assert_eq!(add_seen_relay(&mut cached, "b").len(), 2);
  let snapshot = cached.clone();
  assert_eq!(add_seen_relay(&mut cached, "c").len(), 3);
  assert!(is_from_relay(&snapshot, "b"));
  assert!(!is_from_relay(&snapshot, "c"));
  assert!(cached.cache().contains(SEEN_RELAYS_SYMBOL));
  assert!(cached.cache().contains(FROM_CACHE_SYMBOL));
  let copy = CachedEvent::from(cached.into_event());
  assert!(!is_from_cache(&copy));
  assert!(!copy.cache().contains(VERIFIED_SYMBOL));
  assert_eq!(get_seen_relays(&copy), None);
}

#[test]
fn duplicate_memos_are_merged_only_for_matching_event_versions() {
  let mut duplicate = CachedEvent::new(event(10000));
  set_hidden_tags_cache(&mut duplicate, vec![strings(&["p", "private"])]).unwrap();
  mark_from_cache(&mut duplicate);
  set_cached_value(&mut duplicate, WALLET_SPENT_LOCALLY_SYMBOL, true);
  set_cached_value(&mut duplicate, WALLET_PENDING_PUBLISH_SYMBOL, true);
  fake_verify_event(&mut duplicate);
  add_seen_relay(&mut duplicate, "relay-a");
  let mut same = CachedEvent::new(event(10000));
  add_seen_relay(&mut same, "relay-b");
  assert!(merge_cached_event(&mut same, &duplicate));
  assert!(!merge_cached_event(&mut same, &duplicate));
  assert_eq!(get_seen_relays(&same).unwrap().len(), 2);
  assert!(is_from_cache(&same));
  assert!(is_hidden_tags_unlocked(&same));
  assert!(same.cache().contains(VERIFIED_SYMBOL));
  assert!(same.cache().contains(WALLET_SPENT_LOCALLY_SYMBOL));
  assert!(same.cache().contains(WALLET_PENDING_PUBLISH_SYMBOL));
  let mut next = CachedEvent::new(Event {
    id: "other-id".into(),
    ..event(10000)
  });
  assert!(merge_cached_event(&mut next, &duplicate));
  assert!(is_from_cache(&next));
  assert!(is_from_relay(&next, "relay-a"));
  assert!(!is_encrypted_content_unlocked(&next));
  assert!(!next.cache().contains(VERIFIED_SYMBOL));
  assert!(!next.cache().contains(WALLET_SPENT_LOCALLY_SYMBOL));
  assert!(!next.cache().contains(WALLET_PENDING_PUBLISH_SYMBOL));
  for wrong in [
    event(1),
    Event {
      pubkey: "different".into(),
      ..event(10000)
    },
    Event {
      id: "other".into(),
      tags: vec![strings(&["d", "different"])],
      ..event(10000)
    },
  ] {
    let mut target = CachedEvent::new(wrong);
    assert!(!merge_cached_event(&mut target, &duplicate));
    assert!(target.cache().is_empty());
  }
  let mut regular = CachedEvent::new(event(1));
  let mut other = CachedEvent::new(Event {
    id: "a".into(),
    ..event(1)
  });
  mark_from_cache(&mut other);
  assert!(!merge_cached_event(&mut regular, &other));
}

#[test]
fn parent_notifications_are_explicit_and_never_serialize_callbacks() {
  let mut note = CachedEvent::new(event(1));
  notify_event_update(&note);
  assert!(get_parent_event_store(&note).is_none());
  let count = Arc::new(AtomicUsize::new(0));
  let copy = count.clone();
  set_parent_event_store(&mut note, move |updated| {
    assert_eq!(updated.kind, 1);
    copy.fetch_add(1, Ordering::SeqCst);
  });
  assert!(get_parent_event_store(&note).is_some());
  assert!(note.cache().contains(EVENT_STORE_SYMBOL));
  notify_event_update(&note);
  assert_eq!(count.load(Ordering::SeqCst), 1);
  assert_eq!(json!(note), json!(event(1)));
}

#[test]
fn lru_access_promotes_entries_and_eviction_unlinks_the_oldest() {
  let mut cache = LRU::<i32>::default();
  assert_eq!(cache.max(), 0);
  assert_eq!(cache.ttl(), Duration::ZERO);
  assert!(!cache.reset_ttl());
  cache.set("a", 1).set("b", 2).set("c", 3);
  assert_eq!(cache.get("a"), Some(&1));
  assert_eq!(cache.keys(), ["b", "c", "a"]);
  assert_eq!(cache.values(), [Some(2), Some(3), Some(1)]);
  assert_eq!(cache.first(), Some(("b", &2)));
  assert_eq!(cache.last(), Some(("a", &1)));
  assert_eq!(cache.items().count(), 3);
  cache.delete("c").delete("missing");
  assert_eq!(cache.keys(), ["b", "a"]);
  assert_eq!(cache.size(), 2);
  assert_eq!(
    cache.entries(),
    [("b".into(), Some(2)), ("a".into(), Some(1))]
  );
  assert_eq!(
    cache.entries_for(strings(&["missing", "a"])),
    [("missing".into(), None), ("a".into(), Some(1))]
  );
  cache.evict();
  assert!(!cache.has("b"));
  cache.clear().evict();
  assert!(cache.is_empty());
  let mut limited = Lru::new(2);
  limited.set("a", 1).set("b", 2).set("a", 3);
  assert_eq!(limited.size(), 2);
  assert_eq!(limited.get("a"), Some(&3));
  limited.set("c", 4);
  assert_eq!(limited.keys(), ["a", "c"]);
  assert!(!limited.has("b"));
  assert_eq!(
    limited.values_for(["c", "missing", "a"]),
    [Some(4), None, Some(3)]
  );
  assert_eq!(limited.keys(), ["c", "a"]);
}

#[tokio::test(start_paused = true)]
async fn lru_expiry_is_lazy_and_reads_never_reset_the_deadline() {
  use tokio::time::{Instant, advance};
  let ttl = Duration::from_secs(1);
  let mut cache = Lru::with_ttl(0, ttl, false);
  let now = Instant::now();
  cache.set("a", 1).set("b", 1);
  assert_eq!(cache.expires_at("a"), Some(now + ttl));
  advance(ttl / 2).await;
  cache.set("a", 2).set_with_reset("b", 2, true);
  assert_eq!(cache.get("a"), Some(&2));
  assert_eq!(cache.expires_at("a"), Some(now + ttl));
  assert_eq!(cache.expires_at("b"), Some(now + ttl + ttl / 2));
  advance(ttl / 2).await;
  assert!(cache.has("a"));
  assert_eq!(cache.get("a"), None);
  assert!(!cache.has("a"));
  assert_eq!(cache.get("b"), Some(&2));
  advance(ttl / 2).await;
  assert_eq!(cache.get("b"), None);
}

#[test]
fn metadata_copies_detach_individual_relay_sets_and_reject_mistyped_plaintext() {
  let mut cached = CachedEvent::from(event(10000));
  set_cached_value(&mut cached, ENCRYPTED_CONTENT_SYMBOL, 123);
  set_cached_value(&mut cached, HIDDEN_TAGS_SYMBOL, "bad");
  assert_eq!(get_encrypted_content(&cached), None);
  assert_eq!(get_hidden_tags(&cached), None);
  assert!(!merge_cached_event(
    &mut cached,
    &CachedEvent::from(event(10000))
  ));
  add_seen_relay(&mut cached, "r1");
  let mut clone = cached.clone();
  set_cached_value(&mut clone, "memo", 1);
  add_seen_relay(&mut clone, "r2");
  assert!(is_from_relay(&clone, "r2"));
  assert!(!is_from_relay(&cached, "r2"));
}

#[test]
fn duplicate_unlocks_copy_provenance_only_for_a_newly_adopted_plaintext() {
  let mut from_disk = CachedEvent::new(event(13));
  set_plaintext(&mut from_disk, "old".into(), true);
  let mut target = CachedEvent::new(event(13));
  assert!(merge_cached_event(&mut target, &from_disk));
  assert_eq!(get_encrypted_content(&target), Some("old"));
  assert!(is_encrypted_content_from_cache(&target));
  set_encrypted_content_cache(&mut target, "new".into());
  assert!(!merge_cached_event(&mut target, &from_disk));
  assert_eq!(get_encrypted_content(&target), Some("new"));
  assert!(!is_encrypted_content_from_cache(&target));
  let mut fresh = CachedEvent::new(event(13));
  mark_encrypted_content_from_cache(&mut fresh);
  assert!(merge_cached_event(&mut fresh, &target));
  assert_eq!(get_encrypted_content(&fresh), Some("new"));
  assert!(!is_encrypted_content_from_cache(&fresh));
}
