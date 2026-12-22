mod managers;
mod upstream;

use std::sync::{
  Arc,
  atomic::{AtomicU64, AtomicUsize, Ordering},
};

use futures_util::{FutureExt, StreamExt};
use parking_lot::Mutex;
use tokio::time::{Duration, advance};

use crate::{
  factory::EventTemplate,
  helpers::{
    AddressPointer, CacheEventSource, EventPointer, get_event_hash, mark_from_cache,
    notify_event_update,
  },
  signers::{PrivateKeySigner, Signer},
};

use super::*;

fn note(n: u64) -> Event {
  Event {
    id: format!("{n:064x}"),
    pubkey: "a".repeat(64),
    created_at: n,
    kind: 1,
    tags: vec![],
    content: format!("note {n}"),
    sig: String::new(),
  }
}

fn profile(n: u64) -> Event {
  Event { kind: 0, ..note(n) }
}

fn tag(name: &str, value: &str) -> Vec<String> {
  vec![name.to_owned(), value.to_owned()]
}

fn address(n: u64, identifier: &str) -> Event {
  Event {
    kind: 30001,
    tags: vec![tag("d", identifier)],
    ..note(n)
  }
}

fn deletion(n: u64, tags: Vec<Vec<String>>) -> Event {
  Event {
    kind: 5,
    tags,
    ..note(n)
  }
}

fn rumor(mut event: Event) -> Event {
  event.id = get_event_hash(&event);
  event
}

fn trusted() -> EventStoreOptions {
  EventStoreOptions {
    verify_event: None,
    model_keep_warm: Duration::ZERO,
    ..Default::default()
  }
}

fn tagged(constraints: &[(&str, &[&str])]) -> Filter {
  Filter {
    tags: constraints
      .iter()
      .map(|(name, values)| {
        (
          name.to_string(),
          values.iter().map(|v| v.to_string()).collect(),
        )
      })
      .collect(),
    ..Default::default()
  }
}

fn record<T: Send + 'static>(source: Rx<T>) -> (Arc<Mutex<Vec<T>>>, Subscription) {
  let values = Arc::new(Mutex::new(Vec::new()));
  let target = values.clone();
  let subscription = source.subscribe_with_callback(move |value| target.lock().push(value), |_| {});
  (values, subscription)
}

#[test]
fn memory_keeps_indexes_independent_and_removes_all_versions() {
  let mut memory = EventMemory::new();
  assert!(memory.is_empty());
  let old = address(1, "alpha");
  let new = address(3, "alpha");
  let other = address(2, "beta");
  for event in [&new, &other, &old] {
    assert_eq!(memory.add(event.clone()), *event);
  }
  assert_eq!(
    memory.add(Event {
      content: "conflict".into(),
      ..old.clone()
    }),
    old
  );
  assert_eq!(memory.size(), 3);
  assert_eq!(memory.get_event(&old.id), Some(old.clone()));
  assert!(memory.has_replaceable(old.kind, &old.pubkey, Some("alpha")));
  assert_eq!(
    memory.get_replaceable(new.kind, &old.pubkey, Some("alpha")),
    Some(new.clone())
  );
  assert_eq!(
    memory.get_replaceable_history(old.kind, &old.pubkey, Some("alpha")),
    [new.clone(), old.clone()]
  );
  assert_eq!(
    memory
      .iterate_ids(&[other.id.clone(), "missing".into()])
      .collect::<Vec<_>>(),
    [&other]
  );
  assert_eq!(
    memory.iterate_kinds(&[1, 30001]).collect::<Vec<_>>(),
    [&new, &other, &old]
  );
  assert_eq!(
    memory
      .iterate_authors(&[old.pubkey.clone(), "missing".into()])
      .count(),
    3
  );
  assert_eq!(
    memory
      .iterate_tag("d", &["alpha".into()])
      .collect::<Vec<_>>(),
    [&new, &old]
  );
  assert_eq!(
    memory.iterate_time(Some(2), Some(3)).collect::<Vec<_>>(),
    [&new, &other]
  );
  assert_eq!(memory.iterate_time(Some(4), Some(2)).count(), 0);
  assert!(memory.remove(&new.id));
  assert_eq!(
    memory.get_replaceable(old.kind, &old.pubkey, Some("alpha")),
    Some(old.clone())
  );
  assert!(!memory.remove(&new.id));
  assert_eq!(
    memory.remove_by_filters(&[tagged(&[("#d", &["alpha"])])]),
    1
  );
  assert!(!memory.has_replaceable(old.kind, &old.pubkey, Some("alpha")));
  assert_eq!(memory.iterate_tag("d", &["alpha".into()]).count(), 0);
  assert_eq!(memory.get_timeline(&[Filter::default()]), [other]);
  memory.reset();
  assert!(memory.get_by_filters(&[Filter::default()]).is_empty());
  assert_eq!(memory.iterate_time(None, None).count(), 0);
}

#[test]
fn indexed_queries_reject_unsupported_tag_constraints() {
  let mut memory = EventMemory::new();
  let event = memory.add(Event {
    tags: vec![tag("t", "x"), tag("foo", "x")],
    ..note(1)
  });
  for key in ["#foo", "&foo", "#", "&1", "#é"] {
    let mut filter = Filter::default();
    filter.tags.insert(key.into(), vec!["x".into()]);
    let mut mixed = filter.clone();
    mixed.tags.insert("#t".into(), vec!["x".into()]);
    for filter in [filter, mixed] {
      assert!(!filter.matches(&event));
      assert!(
        memory
          .get_by_filters(std::slice::from_ref(&filter))
          .is_empty(),
        "{filter:?}"
      );
    }
  }
}

#[test]
fn query_conditions_limits_ties_and_unions_are_independent() {
  let mut memory = EventMemory::new();
  let mut a = note(1);
  a.tags = vec![tag("t", "a"), tag("t", "b"), tag("t", "b"), tag("t", "c")];
  let b = Event {
    tags: vec![tag("t", "a"), tag("t", "b")],
    created_at: 1,
    ..note(2)
  };
  let c = Event {
    pubkey: "b".repeat(64),
    ..note(3)
  };
  let d = profile(4);
  for x in [&a, &b, &c, &d] {
    memory.add(x.clone());
  }
  assert_eq!(memory.get_by_filters(&[]), []);
  let all = Filter::default();
  assert_eq!(
    memory.get_by_filters(std::slice::from_ref(&all)),
    [a.clone(), b.clone(), c.clone(), d.clone()]
  );
  let author = Filter {
    authors: Some(vec![a.pubkey.clone()]),
    ..Default::default()
  };
  let kind = Filter {
    kinds: Some(vec![1]),
    ..Default::default()
  };
  let both = Filter {
    kinds: kind.kinds.clone(),
    ..author.clone()
  };
  assert_eq!(
    memory.get_by_filters(std::slice::from_ref(&both)),
    [a.clone(), b.clone()]
  );
  assert_eq!(
    memory.get_timeline(std::slice::from_ref(&both)),
    [b.clone(), a.clone()]
  );
  let pairs = memory.get_sync_pairs(&[author.clone(), kind.clone()]);
  assert_eq!(
    pairs.iter().map(|p| p.id.as_str()).collect::<Vec<_>>(),
    [a.id.as_str(), b.id.as_str(), d.id.as_str(), c.id.as_str()]
  );
  let ids = Filter {
    ids: Some(vec![a.id.clone(), a.id.clone(), c.id.clone()]),
    ..Default::default()
  };
  assert_eq!(memory.get_by_filters(&[ids]), [a.clone(), c.clone()]);
  let broad = Filter {
    authors: Some(vec![a.pubkey.clone(); 21]),
    ..kind.clone()
  };
  assert_eq!(memory.get_by_filters(&[broad]), [a.clone(), b.clone()]);
  let narrowing = Filter {
    limit: Some(1),
    ..both.clone()
  };
  assert_eq!(memory.get_by_filters(&[narrowing]), [a.clone()]);
  assert_eq!(
    memory.get_by_filters(&[Filter {
      limit: Some(1),
      until: Some(1),
      ..Default::default()
    }]),
    [a.clone()]
  );
  assert_eq!(
    memory.get_by_filters(&[
      Filter {
        limit: Some(1),
        ..all.clone()
      },
      Filter {
        limit: Some(1),
        ..kind.clone()
      }
    ]),
    [d.clone(), c.clone()]
  );
  assert_eq!(
    memory.get_by_filters(&[Filter {
      since: Some(2),
      until: Some(3),
      ..Default::default()
    }]),
    [c]
  );
  assert_eq!(
    memory.get_by_filters(&[Filter {
      search: Some("note".into()),
      ..all
    }]),
    []
  );
  for (filter, count) in [
    (tagged(&[("&t", &["a", "b"]), ("#t", &["a", "b", "c"])]), 1),
    (tagged(&[("&t", &["a", "b"]), ("#t", &["a", "b"])]), 2),
    (tagged(&[("#t", &["a", "b", "c", "x"])]), 2),
    (tagged(&[("&t", &[])]), 0),
    (tagged(&[("&t", &["x"])]), 0),
    (tagged(&[("#t", &["b"])]), 2),
    (tagged(&[("x", &["foo"])]), 4),
  ] {
    assert_eq!(
      memory.get_by_filters(std::slice::from_ref(&filter)).len(),
      count,
      "{filter:?}"
    );
  }
  assert_eq!(memory.get_by_filters(&[both]), [a.clone(), b]);
  assert!(memory.remove(&a.id));
  assert_eq!(memory.iterate_tag("t", &["b".into()]).count(), 1);
}

#[test]
fn time_index_survives_large_out_of_order_insertions_and_tie_removal() {
  let mut memory = EventMemory::new();
  let mut expected = Vec::new();
  for id in 1..=3100 {
    let event = Event {
      created_at: (id * 73) % 7,
      ..note(id)
    };
    expected.push(event.clone());
    memory.add(event);
  }
  expected.reverse();
  expected.sort_by_key(|event| std::cmp::Reverse(event.created_at));
  assert_eq!(memory.get_timeline(&[Filter::default()]), expected);
  for i in (0..expected.len()).step_by(2) {
    assert!(memory.remove(&expected[i].id));
  }
  assert_eq!(
    memory.iterate_time(Some(2), Some(5)).collect::<Vec<_>>(),
    expected
      .iter()
      .skip(1)
      .step_by(2)
      .filter(|event| (2..=5).contains(&event.created_at))
      .collect::<Vec<_>>()
  );
}

#[test]
fn claims_are_counted_and_pruning_walks_least_recent_first() {
  let mut memory = EventMemory::new();
  let [a, b, c] = [note(1), note(2), note(3)];
  for event in [&a, &b, &c] {
    memory.add(event.clone());
  }
  memory.claim(&a);
  memory.claim(&a);
  memory.remove_claim(&a);
  assert!(memory.is_claimed(&a));
  memory.touch(&b);
  assert_eq!(memory.unclaimed().collect::<Vec<_>>(), [&c, &b]);
  assert_eq!(memory.prune(Some(1)), 1);
  assert!(memory.has_event(&b.id));
  memory.remove_claim(&a);
  memory.remove_claim(&a);
  memory.claim(&b);
  memory.clear_claim(&b);
  assert_eq!(memory.prune(None), 2);
  assert!(memory.is_empty());
}

#[test]
fn event_store_emits_changes_and_merges_only_compatible_metadata() {
  let store = EventStore::with_options(trusted());
  let (inserts, _insert) = record(store.inserts());
  let (updates, _update) = record(store.updates());
  let (removals, _remove) = record(store.removals());
  let (loser, winner) = (
    profile(2),
    Event {
      created_at: 2,
      ..profile(1)
    },
  );
  assert_eq!(
    store.add_from(loser.clone(), "wss://a"),
    Some(loser.clone())
  );
  assert_eq!(store.add(loser.clone()), Some(loser.clone()));
  assert_eq!(
    store.add_from(winner.clone(), "wss://b"),
    Some(winner.clone())
  );
  assert_eq!(*inserts.lock(), [loser.clone(), winner.clone()]);
  assert_eq!(*removals.lock(), std::slice::from_ref(&loser));
  assert!(!store.has_event(&loser.id));
  assert_eq!(store.add_from(loser, "wss://c"), Some(winner.clone()));
  assert_eq!(store.get_seen_relays(&winner.id), ["wss://b", "wss://c"]);
  assert_eq!(
    store.add_from(winner.clone(), "wss://d"),
    Some(winner.clone())
  );
  assert!(store.mark_seen(&winner.id, "wss://e"));
  assert!(!store.mark_seen(&winner.id, "wss://e"));
  assert!(!store.mark_seen("absent", "wss://e"));
  let mut metadata = store.get_cached_event(&winner.id).unwrap();
  mark_from_cache(&mut metadata);
  notify_event_update(&metadata);
  assert!(crate::helpers::is_from_cache(
    &store.get_cached_event(&winner.id).unwrap()
  ));
  assert!(!store.update_cached_event(note(5).into()));
  let tampered = Event {
    content: "changed".to_owned(),
    ..winner.clone()
  };
  assert!(!store.update_cached_event(tampered.clone().into()));
  assert!(!store.update(tampered));
  assert!(store.update(winner.clone()));
  assert_eq!(updates.lock().len(), 5);
  assert!(store.has_replaceable(0, &winner.pubkey, None));
  assert_eq!(
    store.get_replaceable(0, &winner.pubkey, None),
    Some(winner.clone())
  );
  assert_eq!(
    store.get_replaceable_history(0, &winner.pubkey, None),
    std::slice::from_ref(&winner)
  );
  assert_eq!(store.size(), 1);
  store.touch(&winner);
  store.claim(&winner);
  assert!(store.is_claimed(&winner));
  assert_eq!(store.unclaimed(), []);
  store.clear_claim(&winner);
  assert_eq!(store.unclaimed(), std::slice::from_ref(&winner));
  assert_eq!(store.prune(Some(1)), 1);
  assert!(!store.remove(&winner.id));
  assert_eq!(store.get_seen_relays(&winner.id), Vec::<String>::new());
  store.dispose();
  store.dispose();
  assert!(store.is_disposed());
  assert!(matches!(store.try_remove("no"), Err(StoreError::Disposed)));
  assert!(matches!(
    store.try_add(winner.clone()),
    Err(StoreError::Disposed)
  ));
  assert!(!store.update(winner));
  assert!(!store.update_cached_event(metadata));
}

#[test]
fn deletion_state_uses_author_and_monotonic_coordinate_cutoffs() {
  let manager = DeleteManager::new();
  let (deletions, _guard) = record(manager.deleted());
  let old = address(1, "key:part");
  let later = address(3, "key:part");
  let other = Event {
    pubkey: "b".repeat(64),
    ..old.clone()
  };
  let exact = note(4);
  let request = deletion(
    2,
    vec![
      tag("e", &exact.id),
      tag("a", &format!("30001:{}:key:part", old.pubkey)),
      tag("a", &format!("30001:{}:key:part", other.pubkey)),
      tag("e", "malformed"),
      tag("a", "bad"),
    ],
  );
  assert!(manager.add(&old).is_empty());
  assert_eq!(manager.add(&request).len(), 2);
  assert_eq!(deletions.lock().len(), 2);
  assert!(manager.check(&exact));
  assert!(manager.check(&old));
  assert!(!manager.check(&other));
  assert!(!manager.check(&later));
  let stale = Event {
    created_at: 0,
    ..request.clone()
  };
  manager.add(&stale);
  assert_eq!(
    manager.filter(&[old.clone(), later.clone(), other.clone(), exact]),
    [later.clone(), other.clone()]
  );
  let store = EventStore::with_options(EventStoreOptions {
    keep_old_versions: true,
    delete_manager: Some(manager.clone()),
    ..trusted()
  });
  assert_eq!(store.add(old.clone()), Some(old.clone()));
  assert!(!store.has_event(&old.id));
  store.add(later.clone());
  manager.add(&Event {
    created_at: 3,
    ..request
  });
  assert!(!store.has_event(&later.id));
  let store = EventStore::with_options(EventStoreOptions {
    keep_deleted: true,
    ..trusted()
  });
  store.add(old.clone());
  store.add(deletion(2, vec![tag("e", &old.id)]));
  assert_eq!(store.get_event(&old.id), Some(old));
}

#[test]
fn deleting_history_matches_correct_slots_before_and_after_arrival() {
  let store = EventStore::with_options(EventStoreOptions {
    keep_old_versions: true,
    ..trusted()
  });
  let first = address(1, "alpha");
  let second = address(2, "alpha");
  let latest = address(4, "alpha");
  let other = address(3, "");
  let different = Event {
    pubkey: "b".repeat(64),
    ..note(5)
  };
  for event in [&first, &second, &latest, &other, &different] {
    store.add(event.clone());
  }
  assert_eq!(
    store
      .get_replaceable_history(30001, &first.pubkey, Some("alpha"))
      .len(),
    3
  );
  store.add(deletion(
    3,
    vec![
      tag("a", &format!("30001:{}:alpha", first.pubkey)),
      tag("e", &first.id),
      tag("e", &different.id),
    ],
  ));
  assert_eq!(
    store.get_replaceable_history(30001, &first.pubkey, Some("alpha")),
    [latest]
  );
  store.add(deletion(
    6,
    vec![
      tag("e", &different.id),
      tag("a", &format!("30001:{}:", first.pubkey)),
    ],
  ));
  assert!(store.has_event(&different.id));
  assert!(!store.has_event(&other.id));
  let future = note(10);
  store.add(future.clone());
  store.add(deletion(7, vec![tag("e", &future.id)]));
  assert!(store.has_event(&future.id));
  let unseen = profile(8);
  store.add(deletion(11, vec![tag("e", &unseen.id)]));
  store.add(unseen.clone());
  assert!(!store.has_event(&unseen.id));
  assert_eq!(store.remove_by_filters(&[Filter::default()]), 3);
  assert_eq!(store.remove_by_filters(&[Filter::default()]), 0);
}

#[tokio::test]
async fn verifies_nip09_before_mutating_deletion_state() {
  let signer = PrivateKeySigner::from_bytes(&[1; 32]).unwrap();
  let normal = signer
    .sign_event(EventTemplate {
      kind: 1,
      created_at: 1,
      ..Default::default()
    })
    .await
    .unwrap();
  let delete = signer
    .sign_event(EventTemplate {
      kind: 5,
      created_at: 2,
      tags: vec![tag("e", &normal.id)],
      ..Default::default()
    })
    .await
    .unwrap();
  let fake = Event {
    content: "spoofed".into(),
    ..delete.clone()
  };
  let store = EventStore::default();
  assert_eq!(store.add(fake.clone()), None);
  assert_eq!(store.add(normal.clone()), Some(normal.clone()));
  assert_eq!(store.add(fake), None);
  assert!(store.has_event(&normal.id));
  assert_eq!(store.add(delete.clone()), Some(delete));
  assert!(!store.has_event(&normal.id));
  assert_eq!(store.add(note(3)), None);
  let checks = Arc::new(AtomicUsize::new(0));
  let c = checks.clone();
  store.set_verify_event(Some(Arc::new(move |_| {
    c.fetch_add(1, Ordering::Relaxed);
    false
  })));
  assert_eq!(store.add(note(4)), None);
  assert_eq!(checks.load(Ordering::Relaxed), 1);
  let async_manager = AsyncDeleteManager::new();
  let (seen, _guard) = record(async_manager.deleted());
  assert_eq!(
    async_manager
      .add(&deletion(5, vec![tag("e", &note(4).id)]))
      .await
      .len(),
    1
  );
  assert_eq!(seen.lock().len(), 1);
  assert!(async_manager.check(&note(4)).await);
  assert_eq!(async_manager.filter(&[note(3), note(4)]).await, [note(3)]);
}

#[test]
fn rumor_store_checks_ids_and_rejects_signed_objects() {
  let store = RumorStore::default();
  let first = rumor(profile(1));
  assert_eq!(store.add(first.clone()), Some(first.clone()));
  assert_eq!(store.add(profile(2)), None);
  let signed = Event {
    sig: "a".repeat(128),
    ..rumor(note(2))
  };
  assert_eq!(store.add(signed), None);
  let latest = rumor(profile(3));
  assert_eq!(store.add(latest.clone()), Some(latest.clone()));
  assert_eq!(
    store.get_replaceable(0, &first.pubkey, None),
    Some(latest.clone())
  );
  let deletion = rumor(deletion(4, vec![tag("e", &latest.id)]));
  assert_eq!(store.add(deletion.clone()), Some(deletion));
  assert!(!store.has_event(&latest.id));
}

fn expiring(id: u64, seconds: u64) -> Event {
  Event {
    tags: vec![tag("expiration", &seconds.to_string())],
    ..note(id)
  }
}

#[tokio::test(start_paused = true)]
async fn expiration_reschedules_removes_and_disposes_without_leaking_timers() {
  let now = Arc::new(AtomicU64::new(100));
  let clock = now.clone();
  let manager = ExpirationManager::with_clock(move || clock.load(Ordering::Acquire));
  let (expired, _guard) = record(manager.expired());
  let store = EventStore::with_options(EventStoreOptions {
    expiration_manager: Some(manager.clone()),
    ..trusted()
  });
  let (removed, _removes) = record(store.removals());
  assert!(manager.check(&expiring(1, 100)));
  assert!(!manager.check(&expiring(1, 0)));
  assert_eq!(store.add(expiring(1, 100)), None);
  manager.track(&expiring(1, 100));
  manager.track(&note(1));
  manager.track(&Event {
    tags: vec![tag("expiration", "123bad")],
    ..note(1)
  });
  store.add(expiring(2, 102));
  store.add(expiring(3, 101));
  store.add(expiring(4, 102));
  assert!(store.remove(&note(4).id));
  store.add(expiring(5, 200_000));
  assert_eq!(store.size(), 3);
  now.store(101, Ordering::Release);
  advance(Duration::from_secs(1)).await;
  tokio::task::yield_now().await;
  assert_eq!(*expired.lock(), [note(3).id]);
  assert!(!store.has_event(&note(3).id));
  now.store(102, Ordering::Release);
  advance(Duration::from_secs(1)).await;
  tokio::task::yield_now().await;
  assert_eq!(*expired.lock(), [note(3).id, note(2).id]);
  assert_eq!(removed.lock().len(), 3);
  now.store(100_000, Ordering::Release);
  advance(Duration::from_secs(86_400)).await;
  tokio::task::yield_now().await;
  assert!(store.has_event(&note(5).id));
  now.store(200_000, Ordering::Release);
  assert_eq!(manager.expire_now(), [note(5).id]);
  assert_eq!(store.size(), 0);
  manager.track(&expiring(6, 200_001));
  manager.forget(&note(6).id);
  manager.track(&expiring(7, 200_002));
  manager.dispose();
  manager.track(&expiring(8, 200_003));
  now.store(200_005, Ordering::Release);
  assert!(manager.expire_now().is_empty());
  assert_eq!(expired.lock().len(), 3);
  let keep = EventStore::with_options(EventStoreOptions {
    keep_expired: true,
    ..trusted()
  });
  assert!(keep.add(expiring(8, 1)).is_some());
}

#[tokio::test]
async fn bounded_store_changes_report_lag_then_resume_and_complete() {
  let store = EventStore::with_options(EventStoreOptions {
    change_capacity: Capacity::new(2).unwrap(),
    ..trusted()
  });
  let mut changes = store.changes();
  let mut cached = store.cache_events();
  assert!(changes.next().now_or_never().is_none());
  assert!(cached.next().now_or_never().is_none());
  let event = note(1);
  let mut item = CachedEvent::new(event.clone());
  mark_from_cache(&mut item);
  store.add_cached(item);
  assert!(crate::helpers::is_from_cache(
    &cached.next().await.unwrap().unwrap()
  ));
  store.update(event.clone());
  store.remove(&event.id);
  assert_eq!(
    changes.next().await,
    Some(Err(StreamError::Lagged { missed: 1 }))
  );
  assert_eq!(
    changes.next().await,
    Some(Ok(StoreChange::Update(event.clone())))
  );
  assert_eq!(changes.next().await, Some(Ok(StoreChange::Remove(event))));
  store.dispose();
  assert_eq!(changes.next().await, None);
  assert!(cached.next().await.is_none());
}

#[test]
fn each_filter_subscription_gets_its_own_snapshot_then_synchronous_inserts() {
  let store = EventStore::unverified();
  let a = note(1);
  let b = note(2);
  store.add(a.clone());
  store.add(b.clone());
  let filter = Filter {
    kinds: Some(vec![1]),
    ..Default::default()
  };
  let source = store.filters(std::slice::from_ref(&filter), false);
  let (first, sub) = record(source.clone());
  assert_eq!(first.lock().len(), 2);
  drop(sub);
  let (second, _sub) = record(source);
  let (new, _new) = record(store.filters(&[filter], true));
  store.add(profile(3));
  let late = note(4);
  store.add(late.clone());
  assert_eq!(first.lock().len(), 2);
  assert_eq!(second.lock().len(), 3);
  assert_eq!(*new.lock(), std::slice::from_ref(&late));
  store.remove(&late.id);
  store.add(late);
  assert_eq!(new.lock().len(), 2);
  store.dispose();
  assert!(
    record(store.filters(&[Filter::default()], false))
      .0
      .lock()
      .is_empty()
  );
}

#[test]
fn event_model_shares_replays_claims_and_handles_repeated_removals() {
  let store = EventStore::with_options(trusted());
  let event = note(1);
  let pointer = EventLookup::Event(EventPointer::from(event.id.clone()));
  let (first, first_guard) = record(store.current_event(pointer.clone()));
  assert_eq!(*first.lock(), [None]);
  store.add(event.clone());
  assert!(store.is_claimed(&event));
  assert_eq!(store.prune(None), 0);
  let (other, other_guard) = record(store.current_event(pointer));
  assert_eq!(*other.lock(), [Some(event.clone())]);
  store.add(event.clone());
  store.add(note(2));
  store.update(event.clone());
  assert_eq!(first.lock().len(), 2);
  drop(first_guard);
  assert!(store.is_claimed(&event));
  for _ in 0..2 {
    store.remove(&event.id);
    assert!(!store.is_claimed(&event));
    store.add(event.clone());
    assert!(store.is_claimed(&event));
  }
  assert_eq!(
    *other.lock(),
    [
      Some(event.clone()),
      None,
      Some(event.clone()),
      None,
      Some(event.clone())
    ]
  );
  drop(other_guard);
  assert!(!store.is_claimed(&event));
  let expected = store.get_event(&event.id);
  let (seen, _guard) =
    record(store.event_by_pointer(EventLookup::Event(EventPointer::from(event.id.clone()))));
  assert_eq!(*seen.lock(), [expected]);
  store.dispose();
  assert!(!store.is_claimed(&event));
}

#[test]
fn addressable_models_use_exact_identifiers_and_latest_history() {
  let store = EventStore::with_options(EventStoreOptions {
    keep_old_versions: true,
    ..trusted()
  });
  let first = address(2, "d");
  let newer = address(4, "d");
  let pointer = AddressPointer {
    pubkey: first.pubkey.clone(),
    kind: 30001,
    identifier: "d".into(),
    ..Default::default()
  };
  store.add(first.clone());
  let (values, _subscription) = record(store.current_event(EventLookup::Address(pointer.clone())));
  assert_eq!(*values.lock(), [Some(first.clone())]);
  store.add(address(1, "d"));
  store.add(address(3, "other"));
  assert_eq!(values.lock().len(), 1);
  store.add(newer.clone());
  assert_eq!(values.lock().last(), Some(&Some(newer.clone())));
  assert!(!store.is_claimed(&first));
  assert!(store.is_claimed(&newer));
  store.remove(&newer.id);
  assert_eq!(values.lock().last(), Some(&Some(first)));
  let (profile_values, _guard) = record(store.replaceable(0, &pointer.pubkey, None));
  let profile = profile(5);
  store.add(profile.clone());
  assert_eq!(*profile_values.lock(), [None, Some(profile.clone())]);
  assert!(store.is_claimed(&profile));
  store.remove(&profile.id);
  assert_eq!(*profile_values.lock(), [None, Some(profile.clone()), None]);
  assert!(!store.is_claimed(&profile));
  store.add(profile.clone());
  assert!(store.is_claimed(&profile));
  assert_eq!(profile_values.lock().last(), Some(&Some(profile)));
}

#[test]
fn loader_is_lazy_rejects_unrelated_events_and_can_mutate_the_store_reentrantly() {
  let store = EventStore::with_options(trusted());
  let incoming = Subject::<Event>::shared();
  let count = Arc::new(AtomicUsize::new(0));
  let calls = count.clone();
  let events = incoming.clone();
  store.set_event_loader(move |_| {
    calls.fetch_add(1, Ordering::Relaxed);
    events.clone().into_cloneable_boxed()
  });
  let first = note(1);
  let observable = store.event(&first.id);
  assert_eq!(count.load(Ordering::Relaxed), 0);
  let (values, _sub) = record(observable);
  assert_eq!(count.load(Ordering::Relaxed), 1);
  let _ = incoming.clone().on_next(note(2));
  assert!(!store.has_event(&note(2).id));
  let _ = incoming.clone().on_next(first.clone());
  assert_eq!(*values.lock(), [None, Some(first.clone())]);
  assert_eq!(store.get_event(&first.id), Some(first));
  incoming.on_termination(Termination::Completed);
  store.clear_event_loader();
  let (missing, _guard) = record(store.event("new-id"));
  assert_eq!(*missing.lock(), [None]);
  let writer = store.clone();
  let _reentrant = store.inserts().subscribe_with_callback(
    move |event| {
      if event.created_at == 4 {
        writer.add(note(5));
      }
    },
    |_| {},
  );
  store.add(note(4));
  assert!(store.has_event(&note(5).id));
  store.dispose();
}

#[tokio::test(start_paused = true)]
async fn warm_models_disconnect_at_deadline_and_disposal_releases_claims() {
  let store = EventStore::unverified();
  let event = note(1);
  store.add(event.clone());
  drop(record(store.event(&event.id)));
  assert!(store.is_claimed(&event));
  advance(Duration::from_secs(59)).await;
  let (resumed, guard) = record(store.event(&event.id));
  assert_eq!(*resumed.lock(), [Some(event.clone())]);
  drop(guard);
  advance(Duration::from_secs(60)).await;
  tokio::task::yield_now().await;
  assert!(!store.is_claimed(&event));
  let completed = Arc::new(AtomicBool::new(false));
  let output = completed.clone();
  let _live = store
    .event(&event.id)
    .subscribe_with_callback(|_| {}, move |_| output.store(true, Ordering::Release));
  store.dispose();
  assert!(completed.load(Ordering::Acquire));
  assert!(!store.is_claimed(&event));
}

#[tokio::test(start_paused = true)]
async fn timeline_batches_incrementally_claims_members_and_flushes_on_completion() {
  let store = EventStore::with_options(EventStoreOptions {
    keep_old_versions: true,
    ..trusted()
  });
  let first = profile(3);
  let older = profile(1);
  let n = note(2);
  store.add(first.clone());
  store.add(older.clone());
  let filters = [Filter::default()];
  let (values, guard) = record(store.timeline(&filters));
  assert_eq!(*values.lock(), [vec![first.clone()]]);
  assert!(store.is_claimed(&first));
  assert!(!store.is_claimed(&older));
  store.add(n.clone());
  let newest = profile(5);
  store.add(newest.clone());
  assert!(store.is_claimed(&n));
  assert!(!store.is_claimed(&first));
  assert!(store.is_claimed(&newest));
  store.remove(&first.id);
  assert_eq!(values.lock().len(), 1);
  advance(Duration::from_millis(16)).await;
  tokio::task::yield_now().await;
  assert_eq!(values.lock().last(), Some(&vec![newest.clone(), n.clone()]));
  store.add(note(6));
  store.remove(&note(6).id);
  advance(Duration::from_millis(16)).await;
  tokio::task::yield_now().await;
  assert_eq!(values.lock().len(), 2);
  let (history, history_sub) = record(store.timeline_with_options(&filters, true));
  assert_eq!(
    history.lock()[0],
    [newest.clone(), n.clone(), older.clone()]
  );
  store.add(profile(4));
  store.remove(&n.id);
  drop(history_sub);
  assert!(!store.is_claimed(&older));
  store.dispose();
  assert_eq!(values.lock().last(), Some(&vec![newest.clone()]));
  assert!(!store.is_claimed(&newest));
  drop(guard);
}

#[test]
fn immediate_timeline_handles_replacements_equal_seconds_and_filter_limits() {
  let store = EventStore::with_options(trusted());
  let options = TimelineOptions {
    batch_window: None,
    ..Default::default()
  };
  let filters = [Filter {
    kinds: Some(vec![1]),
    limit: Some(1),
    ..Default::default()
  }];
  store.add(note(1));
  let n = note(2);
  store.add(n.clone());
  let (values, _guard) = record(store.timeline_with_options(&filters, options));
  assert_eq!(*values.lock(), [vec![n.clone()]]);
  store.add(profile(4));
  store.remove(&profile(4).id);
  store.update(n.clone());
  assert_eq!(values.lock().len(), 1);
  let tie = Event {
    created_at: 2,
    ..note(3)
  };
  store.add(tie.clone());
  assert_eq!(values.lock().last(), Some(&vec![tie.clone(), n.clone()]));
  store.remove(&n.id);
  assert_eq!(values.lock().last(), Some(&vec![tie]));
  store.dispose();
}

#[test]
fn rx_event_sink_forgets_evicted_instances_and_snapshots_cannot_mutate_indexes() {
  let store = EventStore::with_options(trusted());
  let mut input = Subject::<Event>::shared();
  let (seen, _guard) = record(rx::map_events_to_store(
    input.clone().into_cloneable_boxed(),
    store.clone(),
    true,
  ));
  let event = note(1);
  let _ = input.on_next(event.clone());
  let _ = input.on_next(event.clone());
  let mut snapshot = store.memory_snapshot();
  assert!(snapshot.update(&event));
  assert_eq!(snapshot.events().collect::<Vec<_>>(), [&event]);
  snapshot.reset();
  assert!(store.has_event(&event.id));
  assert!(store.remove(&event.id));
  let _ = input.on_next(event.clone());
  assert_eq!(store.prune(None), 1);
  let _ = input.on_next(event.clone());
  assert_eq!(*seen.lock(), [event.clone(), event.clone(), event]);
  input.on_termination(Termination::Completed);
  assert!(store.database().is_none());
  let mut target = CachedEvent::from(address(1, "a"));
  let mut source = CachedEvent::from(address(2, "a"));
  mark_from_cache(&mut source);
  assert!(EventStore::copy_symbols_to_duplicate_event(&source, &mut target).unwrap());
  assert!(!EventStore::copy_symbols_to_duplicate_event(&source, &mut target).unwrap());
  assert!(matches!(
    EventStore::copy_symbols_to_duplicate_event(&address(2, "b").into(), &mut target),
    Err(StoreError::MismatchedEvent)
  ));
  assert!(matches!(
    EventStore::copy_symbols_to_duplicate_event(
      &Event {
        pubkey: "b".repeat(64),
        ..address(3, "a")
      }
      .into(),
      &mut target
    ),
    Err(StoreError::MismatchedEvent)
  ));
}

#[derive(Clone, Default)]
struct FakeDatabase {
  data: Arc<Mutex<EventMemory>>,
  fail_reads: Arc<AtomicBool>,
  fail_writes: Arc<AtomicBool>,
  writes: Arc<AtomicUsize>,
  pause_read: Arc<AtomicBool>,
  pause_next: Arc<AtomicBool>,
  panic_next: Arc<AtomicBool>,
  admitted: Arc<tokio::sync::Notify>,
  resume: Arc<tokio::sync::Notify>,
}

impl FakeDatabase {
  fn seeded(events: &[Event]) -> Self {
    let database = Self::default();
    for event in events {
      database.data.lock().add(event.clone());
    }
    database
  }
}

impl EventDatabase for FakeDatabase {
  type Error = std::io::Error;

  fn validate_removal(&self, filters: &[Filter]) -> Result<(), Self::Error> {
    if filters.iter().any(|filter| filter.search.is_some()) {
      return Err(std::io::Error::other("write selector denied"));
    }
    Ok(())
  }

  fn get_by_filters(&self, filters: &[Filter]) -> Result<Vec<Event>, Self::Error> {
    if self.fail_reads.load(Ordering::Acquire) {
      return Err(std::io::Error::other("read failed"));
    }
    Ok(self.data.lock().get_by_filters(filters))
  }

  fn transaction(&self, add: Option<&Event>, remove: &[String]) -> Result<(), Self::Error> {
    if self.fail_writes.load(Ordering::Acquire) {
      return Err(std::io::Error::other("write failed"));
    }
    self.writes.fetch_add(1, Ordering::Relaxed);
    let mut memory = self.data.lock();
    for id in remove {
      memory.remove(id);
    }
    if let Some(event) = add {
      memory.add(event.clone());
    }
    Ok(())
  }
}

#[async_trait::async_trait]
impl AsyncEventDatabase for FakeDatabase {
  type Error = std::io::Error;

  fn validate_removal(&self, filters: &[Filter]) -> Result<(), Self::Error> {
    EventDatabase::validate_removal(self, filters)
  }

  async fn get_by_filters(&self, filters: &[Filter]) -> Result<Vec<Event>, Self::Error> {
    if self.pause_read.swap(false, Ordering::AcqRel) {
      self.admitted.notify_one();
      self.resume.notified().await;
    }
    EventDatabase::get_by_filters(self, filters)
  }

  async fn transaction(&self, add: Option<&Event>, remove: &[String]) -> Result<(), Self::Error> {
    assert!(
      !self.panic_next.swap(false, Ordering::AcqRel),
      "injected backend task panic"
    );
    if self.pause_next.swap(false, Ordering::AcqRel) {
      self.admitted.notify_one();
      self.resume.notified().await;
    }
    EventDatabase::transaction(self, add, remove)
  }
}

#[test]
fn persistence_loads_on_demand_and_pruning_preserves_durable_events() {
  let a = address(1, "key");
  let b = address(2, "key");
  let db = FakeDatabase::seeded(&[a.clone(), b.clone(), note(3)]);
  let store = EventStore::with_database(trusted(), db.clone()).unwrap();
  let query = &[Filter::default()];
  assert!(store.database().is_some());
  assert_eq!(
    store.get_sync_pairs(query),
    db.data.lock().get_sync_pairs(query)
  );
  assert_eq!(store.size(), 0);
  assert!(store.has_replaceable(a.kind, &a.pubkey, Some("key")));
  assert_eq!(
    store.get_replaceable_history(a.kind, &a.pubkey, Some("key")),
    [b.clone(), a.clone()]
  );
  assert_eq!(store.get_timeline(query), [note(3), b.clone(), a.clone()]);
  assert_eq!(store.prune(Some(0)), 3);
  assert!(store.has_event(&a.id));
  assert!(store.get_cached_event(&b.id).is_some());
  let c = address(4, "key");
  assert_eq!(store.add(c.clone()), Some(c.clone()));
  assert_eq!(store.add(a.clone()), Some(c.clone()));
  assert_eq!(store.add(c.clone()), Some(c.clone()));
  assert_eq!(db.writes.load(Ordering::Relaxed), 1);
  assert_eq!(db.data.lock().get_timeline(query), [c.clone(), note(3)]);
  store.prune(None);
  let delete = deletion(
    5,
    vec![
      tag("e", &note(3).id),
      tag("a", &format!("30001:{}:key", c.pubkey)),
    ],
  );
  assert_eq!(store.add(delete.clone()), Some(delete));
  assert!(store.get_by_filters(query).is_empty());
  assert!(db.data.lock().is_empty());
  db.data.lock().add(note(6));
  assert!(store.remove(&note(6).id));
  assert!(!store.remove(&note(6).id));
  assert_eq!(store.get_event("unknown"), None);
  db.data.lock().add(note(7));
  assert_eq!(store.remove_by_filters(query), 1);
  assert_eq!(store.remove_by_filters(query), 0);
  assert!(db.data.lock().is_empty());
  let plain = EventStore::default();
  assert!(plain.database().is_none());
  assert!(plain.options().verify_event.is_some());
  assert!(plain.get_sync_pairs(query).is_empty());
  let (errors, _guard) = record(plain.errors());
  plain.dispose();
  assert_eq!(plain.add(note(8)), None);
  assert!(errors.lock().is_empty());
}

#[test]
fn failed_durable_writes_keep_prior_state_and_emit_typed_errors() {
  let db = FakeDatabase::seeded(&[profile(1)]);
  let manager = DeleteManager::new();
  let store = EventStore::with_database(
    EventStoreOptions {
      delete_manager: Some(manager.clone()),
      ..trusted()
    },
    db.clone(),
  )
  .unwrap();
  let query = &[Filter::default()];
  let (errors, _errors) = record(store.errors());
  let (inserts, _insert) = record(store.inserts());
  let (removals, _remove) = record(store.removals());
  db.fail_writes.store(true, Ordering::Release);
  assert_eq!(store.add(profile(2)), None);
  assert_eq!(store.get_event(&profile(1).id), Some(profile(1)));
  assert_eq!(store.get_event(&profile(2).id), None);
  assert!(!store.remove(&profile(1).id));
  assert_eq!(store.remove_by_filters(query), 0);
  assert!(
    store
      .try_add(deletion(3, vec![tag("e", &profile(1).id)]))
      .is_err()
  );
  assert!(!manager.check(&profile(1)));
  assert_eq!(errors.lock().len(), 3);
  assert!(inserts.lock().is_empty() && removals.lock().is_empty());
  db.fail_reads.store(true, Ordering::Release);
  assert!(store.get_timeline(query).is_empty());
  assert!(store.get_sync_pairs(query).is_empty());
  assert!(store.get_by_filters(query).is_empty());
  assert!(store.try_remove_by_filters(query).is_err());
  assert!(store.try_remove("unknown").is_err());
  assert!(store.try_get_event("unknown").is_err());
  assert!(store.try_add(note(2)).is_err());
  manager.add(&deletion(5, vec![tag("e", &profile(1).id)]));
  assert_eq!(errors.lock().len(), 7);
  assert!(
    errors
      .lock()
      .iter()
      .all(|e| matches!(e, StoreError::Database(_)))
  );
  assert!(errors.lock()[0].to_string().contains("write failed"));
  db.fail_reads.store(false, Ordering::Release);
  db.fail_writes.store(false, Ordering::Release);
  assert_eq!(store.add(note(6)), Some(note(6)));
  assert_eq!(store.remove_by_filters(query), 2);
}

#[test]
fn compatible_duplicates_merge_relay_metadata_without_mutating_the_signed_wire_event() {
  let mut incoming = CachedEvent::from(profile(1));
  assert!(!EventStore::copy_symbols_to_duplicate_event(&incoming, &mut profile(1).into()).unwrap());
  add_seen_relay(&mut incoming, "wss://source");
  let mut current = CachedEvent::from(profile(2));
  assert!(EventStore::copy_symbols_to_duplicate_event(&incoming, &mut current).unwrap());
  assert_eq!(*current, profile(2));
  assert!(get_seen_relays(&current).unwrap().contains("wss://source"));
  assert!(matches!(
    EventStore::copy_symbols_to_duplicate_event(&note(2).into(), &mut current),
    Err(StoreError::MismatchedEvent)
  ));
  assert!(
    EventStore::copy_symbols_to_duplicate_event(
      &address(1, "a").into(),
      &mut address(2, "b").into()
    )
    .is_err()
  );
  let stranger = Event {
    pubkey: "b".repeat(64),
    ..profile(2)
  };
  assert!(EventStore::copy_symbols_to_duplicate_event(&stranger.into(), &mut current).is_err());
  let db = FakeDatabase::default();
  let store = RumorStore::with_database(trusted(), db.clone()).unwrap();
  let event = rumor(note(1));
  assert_eq!(store.add(event.clone()), Some(event.clone()));
  assert!(db.data.lock().has_event(&event.id));
  assert!(store.add(note(2)).is_none());
}

#[tokio::test]
async fn asynchronous_delete_and_rumor_stores_match_hash_and_author_scoping() {
  let manager = AsyncDeleteManager::new();
  let (notifications, _guard) = record(manager.deleted());
  let event = rumor(note(1));
  let other = rumor(note(2));
  let request = rumor(deletion(3, vec![tag("e", &event.id)]));
  assert_eq!(manager.add(&request).await.len(), 1);
  assert_eq!(notifications.lock().len(), 1);
  assert!(manager.check(&event).await);
  assert_eq!(
    manager.filter(&[event.clone(), other.clone()]).await,
    std::slice::from_ref(&other)
  );
  let db = FakeDatabase::default();
  let persistent = AsyncRumorStore::with_database(trusted(), db.clone())
    .await
    .unwrap();
  for store in [AsyncRumorStore::default(), persistent] {
    assert_eq!(store.add(event.clone()).await.unwrap(), Some(event.clone()));
    assert_eq!(store.add(note(5)).await.unwrap(), None);
    assert_eq!(
      store
        .add(Event {
          sig: "invalid".into(),
          ..other.clone()
        })
        .await
        .unwrap(),
      None
    );
    assert_eq!(
      store.add(request.clone()).await.unwrap(),
      Some(request.clone())
    );
    assert_eq!(store.get_event(&event.id).await.unwrap(), None);
    store.dispose();
  }
  assert!(db.data.lock().is_empty());
}

#[tokio::test]
async fn asynchronous_snapshots_claim_and_prune_without_hydrating_sync_pairs() {
  let db = FakeDatabase::seeded(&[profile(1), note(2)]);
  let store = AsyncEventStore::with_database(trusted(), db.clone())
    .await
    .unwrap();
  let query = &[Filter::default()];
  let (inserts, _insert) = record(store.inserts());
  let (updates, _update) = record(store.updates());
  let (removals, _remove) = record(store.removals());
  let first = profile(1);
  assert!(store.database().is_some());
  assert_eq!(store.get_sync_pairs(query).await.unwrap().len(), 2);
  assert!(store.memory_snapshot().is_empty());
  assert!(store.has_replaceable(0, &first.pubkey, None).await.unwrap());
  assert_eq!(
    store
      .get_by_pointer(&EventLookup::Address(AddressPointer {
        kind: 0,
        pubkey: first.pubkey.clone(),
        ..Default::default()
      }))
      .await
      .unwrap(),
    Some(first.clone())
  );
  assert!(store.has_event(&note(2).id).await.unwrap());
  assert_eq!(
    store
      .get_by_pointer(&EventLookup::Event(EventPointer::from(note(2).id)))
      .await
      .unwrap(),
    Some(note(2))
  );
  assert_eq!(
    store.get_by_filters(query).await.unwrap(),
    [first.clone(), note(2)]
  );
  assert_eq!(
    store.get_timeline(query).await.unwrap(),
    [note(2), first.clone()]
  );
  store.touch(&first);
  store.claim(&first);
  store.claim(&first);
  store.remove_claim(&first);
  assert!(store.is_claimed(&first));
  assert_eq!(store.unclaimed(), [note(2)]);
  assert_eq!(store.prune(Some(1)), 1);
  assert!(db.data.lock().has_event(&note(2).id));
  store.clear_claim(&first);
  assert_eq!(store.unclaimed(), std::slice::from_ref(&first));
  assert_eq!(store.prune(None), 1);
  assert_eq!(store.get_event(&first.id).await.unwrap(), Some(first));
  assert_eq!(
    store.add_from(profile(3), "wss://relay").await.unwrap(),
    Some(profile(3))
  );
  assert_eq!(store.get_seen_relays(&profile(3).id), ["wss://relay"]);
  assert_eq!(store.add(profile(1)).await.unwrap(), Some(profile(3)));
  assert!(store.update(profile(3)).await.unwrap());
  assert!(store.update(note(4)).await.unwrap());
  assert_eq!(*inserts.lock(), [profile(3)]);
  assert_eq!(*updates.lock(), [profile(3), note(4)]);
  assert!(store.remove(&note(4)).await.unwrap());
  assert!(store.remove(&profile(3).id).await.unwrap());
  assert!(!store.remove(&profile(3).id).await.unwrap());
  assert_eq!(store.remove_by_filters(query).await.unwrap(), 1);
  assert_eq!(removals.lock().last(), Some(&note(2)));
  assert!(db.data.lock().is_empty());
  store.dispose();
  assert!(store.is_disposed());
  assert!(matches!(
    store.add(note(10)).await,
    Err(StoreError::Disposed)
  ));
  assert!(matches!(
    store.remove("id").await,
    Err(StoreError::Disposed)
  ));
  let memory = AsyncEventStore::new();
  assert!(memory.database().is_none());
  assert!(memory.add(note(1)).await.unwrap().is_none());
  memory.set_verify_event(None);
  assert!(memory.add(note(1)).await.unwrap().is_some());
  assert!(memory.update(note(1)).await.unwrap());
  assert_eq!(memory.get_timeline(query).await.unwrap(), [note(1)]);
  assert_eq!(memory.get_sync_pairs(query).await.unwrap().len(), 1);
  assert_eq!(memory.get_by_filters(query).await.unwrap(), [note(1)]);
  assert!(
    memory
      .get_replaceable_history(0, &note(1).pubkey, None)
      .await
      .unwrap()
      .is_empty()
  );
  assert_eq!(memory.remove_by_filters(query).await.unwrap(), 1);
  assert!(!memory.remove("no").await.unwrap());
}

#[tokio::test]
async fn asynchronous_commit_survives_caller_cancellation_and_serializes_queries() {
  let db = FakeDatabase::default();
  let store = AsyncEventStore::with_database(trusted(), db.clone())
    .await
    .unwrap();
  let (inserts, _guard) = record(store.inserts());
  db.pause_next.store(true, Ordering::Release);
  let writer = store.clone();
  let first = tokio::spawn(async move { writer.add(note(1)).await });
  db.admitted.notified().await;
  first.abort();
  assert!(first.await.unwrap_err().is_cancelled());
  assert!(store.memory_snapshot().is_empty());
  assert!(
    store
      .get_by_filters(&[Filter::default()])
      .now_or_never()
      .is_none()
  );
  assert!(store.add(note(2)).now_or_never().is_none());
  db.resume.notify_one();
  assert_eq!(
    store.get_by_filters(&[Filter::default()]).await.unwrap(),
    [note(1)]
  );
  assert_eq!(*inserts.lock(), [note(1)]);
  assert_eq!(db.writes.load(Ordering::Acquire), 1);
  db.fail_writes.store(true, Ordering::Release);
  assert!(matches!(
    store.add(note(2)).await,
    Err(StoreError::Database(_))
  ));
  assert!(store.remove(&note(1).id).await.is_err());
  assert_eq!(*inserts.lock(), [note(1)]);
  assert!(store.has_event(&note(1).id).await.unwrap());
  db.fail_reads.store(true, Ordering::Release);
  assert!(store.add(note(2)).await.is_err());
  assert!(store.remove_by_filters(&[Filter::default()]).await.is_err());
  assert!(store.get_by_filters(&[Filter::default()]).await.is_err());
  assert!(store.get_sync_pairs(&[Filter::default()]).await.is_err());
  assert!(store.get_timeline(&[Filter::default()]).await.is_err());
  assert!(store.get_event("unknown").await.is_err());
  assert!(store.update(note(9)).await.is_err());
  assert!(store.has_event("unknown").await.is_err());
  assert!(store.has_replaceable(0, "missing", None).await.is_err());
  assert!(store.get_replaceable(0, "missing", None).await.is_err());
  assert!(
    store
      .get_replaceable_history(0, "missing", None)
      .await
      .is_err()
  );
  store.dispose();
}

#[tokio::test]
async fn asynchronous_models_enroll_before_later_commits_and_cancel_pending_reads() {
  let initial = profile(1);
  let db = FakeDatabase::seeded(std::slice::from_ref(&initial));
  let store = AsyncEventStore::with_database(trusted(), db.clone())
    .await
    .unwrap();
  let query = &[Filter::default()];
  let (events, _event) = record(store.replaceable(0, &initial.pubkey, None));
  let (filtered, filter_guard) = record(store.filters(query, false));
  let (live, _live) = record(store.filters(query, true));
  let (timeline, _timeline) = record(store.timeline_with_options(
    query,
    TimelineOptions {
      include_old_version: false,
      batch_window: None,
    },
  ));
  tokio::task::yield_now().await;
  assert_eq!(*events.lock(), [Some(initial.clone())]);
  assert_eq!(*filtered.lock(), std::slice::from_ref(&initial));
  assert_eq!(*timeline.lock(), [vec![initial.clone()]]);
  assert!(live.lock().is_empty());
  store.add(profile(2)).await.unwrap();
  assert_eq!(*events.lock(), [Some(initial.clone()), Some(profile(2))]);
  assert_eq!(*filtered.lock(), [initial, profile(2)]);
  assert_eq!(*live.lock(), [profile(2)]);
  assert_eq!(timeline.lock().last(), Some(&vec![profile(2)]));
  drop(filter_guard);
  let (canceled, canceled_guard) = record(store.filters(query, false));
  drop(canceled_guard);
  assert!(canceled.lock().is_empty());
  let (errors, _error) = record(store.errors());
  db.fail_reads.store(true, Ordering::Release);
  let (_filter, _failed_filter) = record(store.filters(query, false));
  let (_timeline, _failed_timeline) = record(store.timeline(query));
  let (_absent, _failed_pointer) = record(store.event("none"));
  tokio::task::yield_now().await;
  assert_eq!(errors.lock().len(), 3);
  assert!(
    errors
      .lock()
      .iter()
      .all(|error| matches!(error, StoreError::Database(_)))
  );
  let (unused, _last) = record(store.filters(query, false));
  store.dispose();
  tokio::task::yield_now().await;
  assert!(unused.lock().is_empty());
  assert!(!store.is_claimed(&profile(2)));
}

#[tokio::test]
async fn asynchronous_loader_persists_only_matches_and_reports_backpressure() {
  let db = FakeDatabase::default();
  let store = AsyncEventStore::with_database(
    EventStoreOptions {
      change_capacity: Capacity::new(1).unwrap(),
      ..trusted()
    },
    db.clone(),
  )
  .await
  .unwrap();
  let incoming = Subject::<Event>::shared();
  let source = incoming.clone();
  store.set_event_loader(move |_| source.clone().into_cloneable_boxed());
  let (events, guard) = record(store.event(&note(4).id));
  let (errors, _error) = record(store.errors());
  tokio::task::yield_now().await;
  assert_eq!(*events.lock(), [None]);
  for n in 1..=4 {
    let _ = incoming.clone().on_next(note(n));
  }
  for _ in 0..4 {
    tokio::task::yield_now().await;
  }
  assert!(matches!(&errors.lock()[..], [StoreError::LoaderLagged(3)]));
  assert_eq!(*events.lock(), [None, Some(note(4))]);
  assert!(db.data.lock().has_event(&note(4).id));
  let _ = incoming.clone().on_next(note(2));
  tokio::task::yield_now().await;
  assert!(!db.data.lock().has_event(&note(2).id));
  incoming.on_termination(Termination::Completed);
  tokio::task::yield_now().await;
  drop(guard);
  assert!(!store.is_claimed(&note(4)));
  store.clear_event_loader();
}

#[tokio::test]
async fn async_expiration_and_external_deletes_reconcile_lag_and_persist_removals() {
  let now = Arc::new(AtomicU64::new(100));
  let clock = now.clone();
  let expiration = ExpirationManager::with_clock(move || clock.load(Ordering::Acquire));
  let manager = DeleteManager::new();
  let db = FakeDatabase::default();
  let store = AsyncEventStore::with_database(
    EventStoreOptions {
      delete_manager: Some(manager.clone()),
      expiration_manager: Some(expiration.clone()),
      change_capacity: Capacity::new(1).unwrap(),
      ..trusted()
    },
    db.clone(),
  )
  .await
  .unwrap();
  let mut removed = rx::bounded(store.removals(), Capacity::new(8).unwrap());
  assert!(removed.next().now_or_never().is_none());
  store.add(expiring(1, 101)).await.unwrap();
  now.store(101, Ordering::Release);
  assert_eq!(expiration.expire_now(), [note(1).id]);
  assert_eq!(removed.next().await.unwrap().unwrap(), expiring(1, 101));
  assert!(db.data.lock().is_empty());
  for i in 2..=4 {
    store.add(note(i)).await.unwrap();
  }
  manager.add(&deletion(
    5,
    vec![tag("e", &note(2).id), tag("e", &note(3).id)],
  ));
  assert_eq!(removed.next().await.unwrap().unwrap(), note(2));
  assert_eq!(removed.next().await.unwrap().unwrap(), note(3));
  assert_eq!(db.data.lock().size(), 1);
  let (errors, _errors) = record(store.errors());
  db.fail_reads.store(true, Ordering::Release);
  let request = deletion(5, vec![tag("e", &note(4).id)]);
  manager.add(&request);
  tokio::task::yield_now().await;
  assert!(!errors.lock().is_empty());
  db.fail_reads.store(false, Ordering::Release);
  manager.add(&request);
  assert_eq!(removed.next().await.unwrap().unwrap(), note(4));
  assert!(db.data.lock().is_empty());
  store.dispose();
  let kept = AsyncEventStore::with_database(
    EventStoreOptions {
      keep_deleted: true,
      keep_expired: true,
      keep_old_versions: true,
      delete_manager: Some(manager.clone()),
      ..trusted()
    },
    db.clone(),
  )
  .await
  .unwrap();
  let options = kept.options();
  assert!(options.keep_deleted && options.keep_expired && options.keep_old_versions);
  kept.add(profile(6)).await.unwrap();
  kept.add(profile(7)).await.unwrap();
  kept.add(expiring(8, 1)).await.unwrap();
  manager.add(&deletion(9, vec![tag("e", &note(8).id)]));
  tokio::task::yield_now().await;
  assert_eq!(db.data.lock().size(), 3);
  kept.dispose();
  let strict = AsyncEventStore::with_database(EventStoreOptions::default(), db.clone())
    .await
    .unwrap();
  assert!(strict.add(note(10)).await.unwrap().is_none());
  assert!(
    strict
      .add(deletion(11, vec![tag("e", &note(8).id)]))
      .await
      .unwrap()
      .is_none()
  );
  assert_eq!(db.data.lock().size(), 3);
}

#[tokio::test]
async fn model_registry_handles_nested_constructors_and_unrepresentable_keep_warm() {
  let store = EventStore::with_options(EventStoreOptions {
    model_keep_warm: Duration::MAX,
    ..trusted()
  });
  assert_eq!(store.options().model_keep_warm, Duration::MAX);
  let mut nested = None;
  let model = store.model("key", |view| {
    nested = Some(view.model("key", |_| rx::of(Some(note(1)))));
    rx::of(Some(note(2)))
  });
  assert_eq!(store.models(), ["key"]);
  let (seen, guard) = record(model.clone());
  assert_eq!(*seen.lock(), [Some(note(1))]);
  drop(guard);
  drop(nested);
  drop(model);
  assert!(store.models().is_empty());
  store.dispose();
}

const EVIDENCE_DAY: u64 = 86_400_000;
const RELAY: &str = "wss://relay.example.com/";
const STORAGE_KEY: &str = "applesauce:optimistic-verifier:v1:wss://relay.example.com/";

#[derive(Default)]
struct EvidenceStore {
  items: Mutex<HashMap<String, String>>,
  writes: AtomicUsize,
  fail: AtomicBool,
  delay: AtomicBool,
  wake: tokio::sync::Notify,
}

impl EvidenceStore {
  fn with_raw(raw: &str) -> Arc<Self> {
    let store = Arc::new(Self::default());
    store.items.lock().insert(STORAGE_KEY.into(), raw.into());
    store
  }

  fn options(self: &Arc<Self>) -> OptimisticEventVerifierOptions {
    OptimisticEventVerifierOptions {
      storage: Some(self.clone()),
      ..Default::default()
    }
  }
}

#[async_trait::async_trait]
impl OptimisticVerifierStorage for EvidenceStore {
  async fn get_item(&self, key: &str) -> Result<Option<String>, EvidenceStorageError> {
    if self.fail.load(Ordering::Acquire) {
      return Err(std::io::Error::other("temporary read failure").into());
    }
    Ok(self.items.lock().get(key).cloned())
  }

  async fn set_item(&self, key: &str, value: &str) -> Result<(), EvidenceStorageError> {
    if self.delay.swap(false, Ordering::AcqRel) {
      self.wake.notified().await;
    }
    self.writes.fetch_add(1, Ordering::Relaxed);
    if self.fail.load(Ordering::Acquire) {
      return Err(std::io::Error::other("temporary write failure").into());
    }
    self.items.lock().insert(key.into(), value.into());
    Ok(())
  }
}

async fn signed_cached(n: u64) -> CachedEvent {
  let signer = PrivateKeySigner::from_bytes(&[1; 32]).unwrap();
  let event = signer
    .sign_event(EventTemplate {
      kind: 1,
      created_at: n,
      content: format!("hello {n}"),
      ..Default::default()
    })
    .await
    .unwrap();
  let mut event = CachedEvent::from(event);
  add_seen_relay(&mut event, RELAY);
  event
}

fn invalid_signature(event: &CachedEvent) -> CachedEvent {
  let mut bad = CachedEvent::from(Event {
    sig: "0".repeat(128),
    ..(**event).clone()
  });
  add_seen_relay(&mut bad, RELAY);
  bad
}

#[test]
fn rejects_invalid_sampling_configuration_and_requires_runtime_for_storage() {
  let base = OptimisticEventVerifierOptions::default();
  for rate in [0.0, -1.0, 1.1, f64::NAN] {
    assert_eq!(
      OptimisticEventVerifier::with_options(OptimisticEventVerifierOptions {
        minimum_verification_rate: rate,
        ..base.clone()
      })
      .err(),
      Some(VerifierError::Rate)
    );
  }
  for options in [
    OptimisticEventVerifierOptions {
      cache_size: 0,
      ..base.clone()
    },
    OptimisticEventVerifierOptions {
      history_days: 0,
      ..base.clone()
    },
    OptimisticEventVerifierOptions {
      verified_events_for_trust: u64::MAX,
      ..base.clone()
    },
    OptimisticEventVerifierOptions {
      days_for_trust: 0,
      ..base.clone()
    },
    OptimisticEventVerifierOptions {
      verified_events_per_day: 0,
      ..base.clone()
    },
  ] {
    assert_eq!(
      OptimisticEventVerifier::with_options(options).err(),
      Some(VerifierError::Count)
    );
  }
  assert_eq!(
    OptimisticEventVerifier::with_options(OptimisticEventVerifierOptions {
      history_days: 1,
      ..base
    })
    .err(),
    Some(VerifierError::History)
  );
  assert_eq!(
    OptimisticEventVerifier::with_options(EvidenceStore::with_raw("bad").options()).err(),
    Some(VerifierError::Runtime)
  );
  let verifier = OptimisticEventVerifier::default();
  let (state, _guard) = record(verifier.relay(RELAY));
  assert_eq!(state.lock()[0].trust, 0.0);
  assert!(!verifier.verify_event(&note(1).into()));
}

#[tokio::test]
async fn optimistic_verifier_reports_detached_stats_and_store_rejects_bad_signatures() {
  let verifier = OptimisticEventVerifier::default();
  let (known, _known) = record(verifier.relays());
  let (states, _states) = record(verifier.relay(RELAY));
  let (scores, _scores) = record(verifier.trust(RELAY));
  let (history, _history) = record(verifier.history(RELAY));
  let (reports, _reports) = record(verifier.verifications());
  let store = EventStore::with_options(EventStoreOptions {
    optimistic_verifier: Some(verifier.clone()),
    ..Default::default()
  });
  assert!(store.options().optimistic_verifier.is_some());
  let event = signed_cached(1).await;
  assert_eq!(store.add_cached(event.clone()), Some((*event).clone()));
  assert_eq!(store.add_cached(event.clone()), Some((*event).clone()));
  assert_eq!(*known.lock(), [Vec::<String>::new(), vec![RELAY.into()]]);
  assert_eq!(*scores.lock(), [0.0]);
  assert_eq!(history.lock().len(), 2);
  assert_eq!(states.lock()[0].verified, 0);
  assert_eq!(states.lock()[1].verified, 1);
  let mut detached = verifier.get_relay_state(RELAY);
  detached.history[0].verified = 999;
  assert_eq!(verifier.get_relay_state(RELAY).verified, 1);
  assert!(store.add_cached(invalid_signature(&event)).is_none());
  assert_eq!(states.lock().last().unwrap().verified, 0);
  assert_eq!(
    reports
      .lock()
      .iter()
      .map(|report| report.result)
      .collect::<Vec<_>>(),
    [
      VerificationResult::Verified,
      VerificationResult::Cached,
      VerificationResult::Invalid
    ]
  );
  assert!(reports.lock()[0].signature_checked);
  assert!(!reports.lock()[1].signature_checked);
  assert_eq!(reports.lock()[2].relays, [RELAY]);
  assert_eq!(store.get_event(&event.id), Some((*event).clone()));
  store.set_verify_event(None);
  assert!(store.options().optimistic_verifier.is_none());
}

#[tokio::test]
async fn daily_credit_trust_sampling_and_rolling_retention_are_independent() {
  let clock = Arc::new(AtomicU64::new(EVIDENCE_DAY));
  let now = clock.clone();
  let sample = Arc::new(AtomicBool::new(true));
  let decision = sample.clone();
  let checks = Arc::new(AtomicUsize::new(0));
  let counter = checks.clone();
  let verifier = OptimisticEventVerifier::build(
    OptimisticEventVerifierOptions {
      minimum_verification_rate: 0.25,
      verified_events_for_trust: 4,
      days_for_trust: 2,
      verified_events_per_day: 2,
      history_days: 2,
      cache_size: 1,
      verify_event: Some(Arc::new(move |event| {
        counter.fetch_add(1, Ordering::Relaxed);
        event.created_at != 8
      })),
      ..Default::default()
    },
    move || now.load(Ordering::Acquire),
    move || {
      if decision.load(Ordering::Acquire) {
        0
      } else {
        u32::MAX
      }
    },
  )
  .unwrap();
  let (outcomes, _guard) = record(verifier.verifications());
  assert!(verifier.verify_event(&signed_cached(1).await));
  assert_eq!(verifier.get_relay_state(RELAY).trust, 0.0);
  assert!(verifier.verify_event(&signed_cached(2).await));
  assert!(verifier.verify_event(&signed_cached(3).await));
  let state = verifier.get_relay_state(RELAY);
  assert_eq!(state.verified, 2);
  assert_eq!(state.trust, 0.5);
  assert_eq!(state.verification_probability, 0.5);
  clock.store(EVIDENCE_DAY * 2, Ordering::Release);
  assert!(verifier.verify_event(&signed_cached(4).await));
  assert!(verifier.verify_event(&signed_cached(5).await));
  let state = verifier.get_relay_state(RELAY);
  assert_eq!(state.trust, 1.0);
  assert_eq!(state.verification_probability, 0.25);
  sample.store(false, Ordering::Release);
  let trusted = signed_cached(6).await;
  assert!(verifier.verify_event(&trusted));
  assert!(verifier.verify_event(&trusted));
  assert_eq!(outcomes.lock()[5].result, VerificationResult::Skipped);
  assert_eq!(outcomes.lock()[6].result, VerificationResult::Skipped);
  assert!(outcomes.lock()[6].signature_checked);
  assert_eq!(checks.load(Ordering::Relaxed), 5);
  let mut mixed = signed_cached(7).await;
  add_seen_relay(&mut mixed, "wss://new");
  assert!(verifier.verify_event(&mixed));
  assert_eq!(outcomes.lock().last().unwrap().probability, 1.0);
  assert_eq!(checks.load(Ordering::Relaxed), 6);
  clock.store(EVIDENCE_DAY * 3, Ordering::Release);
  assert_eq!(verifier.get_relay_state(RELAY).verified, 2);
  assert_eq!(verifier.get_relay_state(RELAY).trust, 0.5);
  assert!(!verifier.verify_event(&invalid_signature(&trusted)));
  assert_eq!(verifier.get_relay_state(RELAY).trust, 0.0);
  assert!(!verifier.verify_event(&signed_cached(8).await));
  assert_eq!(checks.load(Ordering::Relaxed), 7);
  let malformed = Event {
    content: "changed".to_owned(),
    ..(*trusted).clone()
  };
  assert!(!verifier.verify_event(&malformed.into()));
  assert!(!outcomes.lock().last().unwrap().signature_checked);
  assert!(verifier.verify_event(&(*trusted).clone().into()));
  assert!(outcomes.lock().last().unwrap().relays.is_empty());
}

#[tokio::test(start_paused = true)]
async fn relay_hydration_caps_buckets_expires_at_utc_midnight_and_stops_on_drop() {
  let db = EvidenceStore::with_raw(r#"{"version":1,"days":[[44,1000],[43,1000],[99,50],[1,8]]}"#);
  let clock = Arc::new(AtomicU64::new(44 * EVIDENCE_DAY + 1));
  let now = clock.clone();
  let verifier = OptimisticEventVerifier::build(
    OptimisticEventVerifierOptions {
      days_for_trust: 2,
      verified_events_for_trust: 10,
      verified_events_per_day: 1,
      ..db.options()
    },
    move || now.load(Ordering::Relaxed),
    || u32::MAX,
  )
  .unwrap();
  let (states, guard) = record(verifier.relay(RELAY));
  assert!(!states.lock()[0].ready);
  tokio::task::yield_now().await;
  let loaded = verifier.get_relay_state(RELAY);
  assert!(loaded.ready);
  assert_eq!(loaded.verified, 10);
  assert_eq!(loaded.trust, 1.0);
  assert_eq!(loaded.history[0].timestamp, 43 * EVIDENCE_DAY);
  assert_eq!(loaded.history[0].verified, 5);
  assert_eq!(loaded.verification_probability, 0.1);
  assert_eq!(states.lock().last(), Some(&loaded));
  clock.store(75 * EVIDENCE_DAY, Ordering::Release);
  advance(Duration::from_millis(EVIDENCE_DAY)).await;
  tokio::task::yield_now().await;
  assert_eq!(states.lock().last().unwrap().trust, 0.0);
  assert!(states.lock().last().unwrap().history.is_empty());
  drop(guard);
}

#[tokio::test]
async fn persisted_verification_credits_only_ready_distinct_events_and_coalesces_writes() {
  let db = EvidenceStore::with_raw("null");
  let verifier = OptimisticEventVerifier::with_options(db.options()).unwrap();
  let event = signed_cached(1).await;
  assert!(verifier.verify_event(&event));
  tokio::task::yield_now().await;
  assert_eq!(verifier.get_relay_state(RELAY).verified, 0);
  assert!(verifier.verify_event(&event));
  db.delay.store(true, Ordering::Release);
  let second = signed_cached(2).await;
  assert!(verifier.verify_event(&second));
  assert!(verifier.verify_event(&second));
  tokio::task::yield_now().await;
  assert_eq!(db.writes.load(Ordering::Acquire), 0);
  assert!(verifier.verify_event(&signed_cached(3).await));
  db.wake.notify_one();
  tokio::task::yield_now().await;
  assert_eq!(db.writes.load(Ordering::Acquire), 2);
  let stored: serde_json::Value = serde_json::from_str(&db.items.lock()[STORAGE_KEY]).unwrap();
  assert_eq!(stored["days"][0][1], 2);
  db.fail.store(true, Ordering::Release);
  let offline = OptimisticEventVerifier::with_options(db.options()).unwrap();
  offline.get_relay_state(RELAY);
  tokio::task::yield_now().await;
  assert!(offline.verify_event(&signed_cached(4).await));
  tokio::task::yield_now().await;
  assert_eq!(offline.get_relay_state(RELAY).verified, 1);
}

#[tokio::test]
async fn newer_resets_override_shared_evidence_and_unreadable_storage_starts_untrusted() {
  let db = EvidenceStore::with_raw(r#"{"version":1,"days":[[1,1000]]}"#);
  let build = || {
    OptimisticEventVerifier::build(
      OptimisticEventVerifierOptions {
        days_for_trust: 1,
        verified_events_for_trust: 1,
        verified_events_per_day: 1,
        ..db.options()
      },
      || EVIDENCE_DAY,
      || 0,
    )
    .unwrap()
  };
  let stale = build();
  let primary = build();
  stale.get_relay_state(RELAY);
  primary.get_relay_state(RELAY);
  tokio::task::yield_now().await;
  assert_eq!(primary.get_relay_state(RELAY).trust, 1.0);
  let event = signed_cached(1).await;
  assert!(!primary.verify_event(&invalid_signature(&event)));
  tokio::task::yield_now().await;
  assert!(stale.verify_event(&event));
  tokio::task::yield_now().await;
  assert_eq!(stale.get_relay_state(RELAY).trust, 0.0);
  let fresh = build();
  fresh.get_relay_state(RELAY);
  tokio::task::yield_now().await;
  assert_eq!(fresh.get_relay_state(RELAY).trust, 0.0);
  let pending = build();
  assert!(!pending.verify_event(&invalid_signature(&event)));
  tokio::task::yield_now().await;
  assert!(pending.get_relay_state(RELAY).ready);
  for malformed in [
    "broken",
    r#"{"version":2,"days":[]}"#,
    r#"{"version":1,"days":[[1,2],[1,2]]}"#,
    r#"{"version":1,"days":[[1,9007199254740992]]}"#,
    r#"{"version":1,"days":[[9007199254740992,1]]}"#,
    r#"{"version":1,"days":[],"reset":9007199254740992}"#,
  ] {
    db.items.lock().insert(STORAGE_KEY.into(), malformed.into());
    let verifier = build();
    verifier.get_relay_state(RELAY);
    tokio::task::yield_now().await;
    assert_eq!(verifier.get_relay_state(RELAY).trust, 0.0);
  }
  drop(build().get_relay_state(RELAY));
}

#[test]
fn reusable_model_constructors_memoize_with_default_and_custom_keys() {
  let store: EventModels = EventStore::with_options(trusted());
  let calls = Arc::new(AtomicUsize::new(0));
  let counter = calls.clone();
  let constructor = ModelConstructor::new("one", move |n: u64| {
    counter.fetch_add(1, Ordering::Relaxed);
    Arc::new(move |store: &EventStore| store.event(&note(n).id))
  });
  let first = store.model_with(&constructor, 1);
  let another = store.model_with(&constructor, 1);
  let second = store.model_with(&constructor, 2);
  assert_eq!(calls.load(Ordering::Acquire), 2);
  let (first_seen, _first) = record(first);
  let (another_seen, _another) = record(another);
  let (second_seen, _second) = record(second);
  store.add(note(1));
  assert_eq!(*first_seen.lock(), [None, Some(note(1))]);
  assert_eq!(*first_seen.lock(), *another_seen.lock());
  assert_eq!(*second_seen.lock(), [None]);
  let other = ModelConstructor::new("one", |_: u64| {
    Arc::new(|_: &EventStore| rx::of(Some(note(9))))
  });
  let (different, _different) = record(store.model_with(&other, 1));
  assert_eq!(*different.lock(), [Some(note(9))]);
  let custom = constructor.with_key(|n| (n % 2).to_string());
  let (odd, _odd) = record(store.model_with(&custom, 3));
  assert_eq!(*odd.lock(), [Some(note(1))]);
  assert_eq!(calls.load(Ordering::Acquire), 2);
  let direct = custom.bind(2);
  let (bound, _bound) = record(direct(&store));
  assert_eq!(*bound.lock(), [None]);
  let elsewhere = EventStore::unverified();
  let (other, other_guard) = record(elsewhere.model_with(&custom, 3));
  assert_eq!(*other.lock(), [None]);
  drop(other_guard);
  assert!(elsewhere.models().is_empty());
  assert_eq!(calls.load(Ordering::Acquire), 4);
}

#[test]
fn sync_database_contract_defaults_cover_point_queries_and_transactions() {
  let db = FakeDatabase::default();
  let store = EventStore::with_database(trusted(), db.clone()).unwrap();
  let database = store.database().unwrap();
  let first = address(1, "key");
  let second = address(2, "key");
  assert!(!database.has_event(&first.id).unwrap());
  assert_eq!(database.add(first.clone()).unwrap(), first);
  assert_eq!(database.add(first.clone()).unwrap(), first);
  assert!(database.has_event(&first.id).unwrap());
  assert!(database.update(&first).unwrap());
  assert!(database.update(&second).is_ok_and(|value| !value));
  assert_eq!(database.get_event(&first.id).unwrap(), Some(first.clone()));
  assert!(
    database
      .has_replaceable(first.kind, &first.pubkey, Some("key"))
      .unwrap()
  );
  assert!(
    !database
      .has_replaceable(first.kind, &first.pubkey, None)
      .unwrap()
  );
  database.add(second.clone()).unwrap();
  database.add(address(3, "other")).unwrap();
  assert_eq!(
    database
      .get_replaceable(first.kind, &first.pubkey, Some("key"))
      .unwrap(),
    Some(second.clone())
  );
  assert_eq!(
    database
      .get_replaceable_history(first.kind, &first.pubkey, Some("key"))
      .unwrap(),
    [second.clone(), first.clone()]
  );
  let pointer = EventLookup::Event(EventPointer::from(first.id.clone()));
  assert!(store.has_by_pointer(&pointer));
  assert!(store.update(first.clone()));
  let tampered = Event {
    content: "changed".to_owned(),
    ..first.clone()
  };
  assert!(!store.update(tampered));
  assert!(database.remove(&first.id).unwrap());
  assert!(!database.remove(&first.id).unwrap());
  assert!(!store.try_update(first.clone()).unwrap());
  db.fail_reads.store(true, Ordering::Release);
  assert!(database.remove(&second.id).is_err());
  assert!(database.add(note(4)).is_err());
  assert!(store.try_update(first.clone()).is_err());
  db.fail_reads.store(false, Ordering::Release);
  db.fail_writes.store(true, Ordering::Release);
  assert!(database.remove_by_filters(&[Filter::default()]).is_err());
  assert!(database.add(note(4)).is_err());
  db.fail_writes.store(false, Ordering::Release);
  assert_eq!(database.remove_by_filters(&[Filter::default()]).unwrap(), 2);
  assert!(db.data.lock().is_empty());
}

#[tokio::test]
async fn async_database_contract_defaults_cover_point_queries_and_transactions() {
  let db = FakeDatabase::default();
  let store = AsyncEventStore::with_database(trusted(), db.clone())
    .await
    .unwrap();
  let database = store.database().unwrap();
  let first = address(1, "key");
  let second = address(2, "key");
  assert!(!database.has_event(&first.id).await.unwrap());
  assert_eq!(database.add(first.clone()).await.unwrap(), first);
  assert_eq!(database.add(first.clone()).await.unwrap(), first);
  assert!(database.has_event(&first.id).await.unwrap());
  assert!(database.update(&first).await.unwrap());
  assert!(database.update(&second).await.is_ok_and(|value| !value));
  assert_eq!(
    database.get_event(&first.id).await.unwrap(),
    Some(first.clone())
  );
  assert!(
    database
      .has_replaceable(first.kind, &first.pubkey, Some("key"))
      .await
      .unwrap()
  );
  assert!(
    !database
      .has_replaceable(first.kind, &first.pubkey, None)
      .await
      .unwrap()
  );
  database.add(second.clone()).await.unwrap();
  database.add(address(3, "other")).await.unwrap();
  assert_eq!(
    database
      .get_replaceable(first.kind, &first.pubkey, Some("key"))
      .await
      .unwrap(),
    Some(second.clone())
  );
  assert_eq!(
    database
      .get_replaceable_history(first.kind, &first.pubkey, Some("key"))
      .await
      .unwrap(),
    [second.clone(), first.clone()]
  );
  let pointer = EventLookup::Event(EventPointer::from(first.id.clone()));
  assert!(store.has_by_pointer(&pointer).await.unwrap_or_default());
  assert!(store.update(first.clone()).await.unwrap_or_default());
  let tampered = Event {
    content: "changed".to_owned(),
    ..first.clone()
  };
  assert!(!store.update(tampered).await.unwrap_or_default());
  assert!(database.remove(&first.id).await.unwrap());
  assert!(!database.remove(&first.id).await.unwrap());
  assert!(!store.update(first.clone()).await.unwrap());
  db.fail_reads.store(true, Ordering::Release);
  assert!(database.remove(&second.id).await.is_err());
  assert!(database.add(note(4)).await.is_err());
  assert!(store.update(first.clone()).await.is_err());
  db.fail_reads.store(false, Ordering::Release);
  db.fail_writes.store(true, Ordering::Release);
  assert!(
    database
      .remove_by_filters(&[Filter::default()])
      .await
      .is_err()
  );
  assert!(database.add(note(4)).await.is_err());
  db.fail_writes.store(false, Ordering::Release);
  assert_eq!(
    database
      .remove_by_filters(&[Filter::default()])
      .await
      .unwrap(),
    2
  );
  assert!(db.data.lock().is_empty());
}

#[test]
fn copies_and_repeated_tags_do_not_leave_claims_or_dangling_callbacks() {
  let mut memory = EventMemory::new();
  let event = Event {
    tags: vec![tag("t", "repeated"), tag("t", "repeated")],
    ..note(1)
  };
  memory.claim(&event);
  assert!(!memory.is_claimed(&event));
  memory.add(event.clone());
  assert!(memory.remove(&event.id));
  assert!(
    memory
      .get_by_filters(&[tagged(&[("#t", &["repeated"])])])
      .is_empty()
  );
  let mut pointer = EventPointer::from(&event);
  pointer.kind = Some(2);
  assert!(!EventLookup::Event(pointer.clone()).matches(&event));
  pointer.kind = Some(1);
  assert!(EventLookup::Event(pointer).matches(&event));
  let cached = {
    let store = EventStore::with_options(trusted());
    store.add(event.clone());
    store.get_cached_event(&event.id).unwrap()
  };
  notify_event_update(&cached);
  let wake = ExpirationManager::new().wakeup();
  wake();
  let now = Arc::new(AtomicU64::new(10));
  let clock = now.clone();
  let manager = ExpirationManager::with_clock(move || clock.load(Ordering::Acquire));
  let store = EventStore::with_options(EventStoreOptions {
    keep_expired: true,
    expiration_manager: Some(manager.clone()),
    ..trusted()
  });
  let event = expiring(2, 11);
  manager.track(&event);
  store.add(event.clone());
  now.store(11, Ordering::Release);
  assert_eq!(manager.expire_now(), std::slice::from_ref(&event.id));
  assert!(store.has_event(&event.id));
  let result = AsyncEventStore::with_database(trusted(), FakeDatabase::default())
    .now_or_never()
    .unwrap();
  assert!(matches!(result, Err(StoreError::Database(_))));
}

#[tokio::test]
async fn queued_store_cleanup_is_safe_across_failure_and_owner_destruction() {
  let now = Arc::new(AtomicU64::new(10));
  let clock = now.clone();
  let expiration = ExpirationManager::with_clock(move || clock.load(Ordering::Acquire));
  let manager = DeleteManager::new();
  let db = FakeDatabase::default();
  let options = EventStoreOptions {
    change_capacity: Capacity::new(1).unwrap(),
    delete_manager: Some(manager.clone()),
    expiration_manager: Some(expiration.clone()),
    ..trusted()
  };
  let store = AsyncEventStore::with_database(options, db.clone())
    .await
    .unwrap();
  let (errors, _guard) = record(store.errors());
  store.add(expiring(1, 11)).await.unwrap();
  let synchronous: &EventStore = &store;
  assert!(matches!(
    synchronous.try_update(note(1)),
    Err(StoreError::AsyncRequired)
  ));
  assert!(matches!(
    synchronous.try_add(note(2)),
    Err(StoreError::AsyncRequired)
  ));
  assert!(matches!(
    synchronous.try_remove(&note(1).id),
    Err(StoreError::AsyncRequired)
  ));
  db.fail_reads.store(true, Ordering::Release);
  now.store(11, Ordering::Release);
  expiration.expire_now();
  tokio::task::yield_now().await;
  assert_eq!(errors.lock().len(), 1);
  manager.add(&deletion(
    5,
    vec![tag("e", &note(2).id), tag("e", &note(3).id)],
  ));
  tokio::task::yield_now().await;
  assert_eq!(errors.lock().len(), 3);
  db.fail_reads.store(false, Ordering::Release);
  db.panic_next.store(true, Ordering::Release);
  assert!(matches!(
    store.add(note(4)).await,
    Err(StoreError::Database(_))
  ));
  assert!(!store.has_event(&note(4).id).await.unwrap());
  let source = Subject::<Event>::shared();
  let loader = source.clone();
  store.set_event_loader(move |_| loader.clone().into_cloneable_boxed());
  let _reading = store
    .load(EventLookup::Event(EventPointer::from(note(7).id)))
    .unwrap();
  tokio::task::yield_now().await;
  let _ = source.clone().on_next(note(7));
  manager.add(&deletion(8, vec![tag("e", &note(1).id)]));
  let weak = Arc::downgrade(&synchronous.0);
  drop(store);
  tokio::task::yield_now().await;
  assert!(weak.upgrade().is_none());
  assert_eq!(db.data.lock().size(), 1);
}

#[tokio::test]
async fn prune_during_admitted_replacement_does_not_double_publish_removals() {
  let db = FakeDatabase::seeded(&[profile(1)]);
  let store = AsyncEventStore::with_database(trusted(), db.clone())
    .await
    .unwrap();
  let (removals, _guard) = record(store.removals());
  db.pause_next.store(true, Ordering::Release);
  let writer = store.clone();
  let next = tokio::spawn(async move { writer.add(profile(2)).await });
  db.admitted.notified().await;
  assert_eq!(store.prune(None), 1);
  assert!(removals.lock().is_empty());
  db.resume.notify_one();
  assert_eq!(next.await.unwrap().unwrap(), Some(profile(2)));
  assert_eq!(*removals.lock(), [profile(1)]);
  assert_eq!(db.data.lock().size(), 1);
}

#[tokio::test(start_paused = true)]
async fn cache_receives_insert_even_when_an_earlier_observer_removes_it_immediately() {
  let store = EventStore::with_options(trusted());
  let writer = store.clone();
  let _remove = store.inserts().subscribe_with_callback(
    move |event| {
      writer.remove(&event.id);
    },
    drop,
  );
  let mut cache = store.cache_events();
  assert!(cache.next().now_or_never().is_none());
  store.add(note(1));
  assert_eq!(*cache.next().await.unwrap().unwrap(), note(1));
  assert!(store.memory_snapshot().is_empty());
  drop(_remove);
  let (timeline, _timeline) = record(store.timeline(&[Filter::default()]));
  store.add(note(2));
  store.remove(&note(2).id);
  advance(Duration::from_millis(17)).await;
  tokio::task::yield_now().await;
  assert_eq!(*timeline.lock(), [Vec::<Event>::new()]);
}

#[tokio::test(start_paused = true)]
async fn both_stores_complete_notifications_and_detach_their_loader_on_dispose() {
  let asynchronous = AsyncEventStore::with_database(trusted(), FakeDatabase::default())
    .await
    .unwrap();
  let synchronous = EventStore::unverified();
  for view in [&synchronous, &*asynchronous] {
    let closures = Arc::new(AtomicUsize::new(0));
    let guards: Vec<_> = [view.inserts(), view.updates(), view.removals()]
      .into_iter()
      .map(|stream| {
        let closures = closures.clone();
        stream.subscribe_with_callback(drop, move |_| {
          closures.fetch_add(1, Ordering::Release);
        })
      })
      .collect();
    let loader = Arc::new(());
    let owner = loader.clone();
    view.set_event_loader(move |_| {
      let _ = &owner;
      rx::of(note(8))
    });
    let _active = record(view.event(&note(8).id));
    tokio::task::yield_now().await;
    assert_eq!(Arc::strong_count(&loader), 2);
    view.dispose();
    assert_eq!(closures.load(Ordering::Acquire), 3);
    assert_eq!(Arc::strong_count(&loader), 1);
    assert!(view.models().is_empty());
    drop(guards);
  }
  let expiration = ExpirationManager::default();
  let closed = Arc::new(AtomicBool::new(false));
  let complete = closed.clone();
  let _guard = expiration
    .expired()
    .subscribe_with_callback(drop, move |_| complete.store(true, Ordering::Release));
  expiration.dispose();
  assert!(closed.load(Ordering::Acquire));
}

#[test]
fn final_handle_drop_closes_store_and_expiration_streams_exactly_once() {
  let closed = Arc::new(AtomicUsize::new(0));
  let store = EventStore::new();
  let end = closed.clone();
  let _store = store.inserts().subscribe_with_callback(drop, move |_| {
    end.fetch_add(1, Ordering::Release);
  });
  let copy = store.clone();
  assert!(copy.ptr_eq(&store));
  assert!(!copy.ptr_eq(&EventStore::new()));
  drop(store);
  assert_eq!(closed.load(Ordering::Acquire), 0);
  drop(copy);
  assert_eq!(closed.load(Ordering::Acquire), 1);
  let asynchronous = AsyncEventStore::new();
  let end = closed.clone();
  let _async = asynchronous
    .updates()
    .subscribe_with_callback(drop, move |_| {
      end.fetch_add(1, Ordering::Release);
    });
  drop(asynchronous);
  assert_eq!(closed.load(Ordering::Acquire), 2);
  let manager = ExpirationManager::new();
  let end = closed.clone();
  let _expiration = manager.expired().subscribe_with_callback(drop, move |_| {
    end.fetch_add(1, Ordering::Release);
  });
  drop(manager);
  assert_eq!(closed.load(Ordering::Acquire), 3);
}

#[test]
fn verification_memoization_and_metadata_are_scoped_to_the_signed_version() {
  use crate::helpers::{
    ENCRYPTED_CONTENT_SYMBOL, VERIFIED_SYMBOL, get_cached_value, set_cached_value,
  };
  let calls = Arc::new(AtomicUsize::new(0));
  let count = calls.clone();
  let store = EventStore::with_options(EventStoreOptions {
    verify_event: Some(Arc::new(move |event| {
      count.fetch_add(1, Ordering::Release);
      event.content == profile(1).content
    })),
    ..trusted()
  });
  assert_eq!(store.add(profile(1)), Some(profile(1)));
  assert_eq!(store.add(profile(1)), Some(profile(1)));
  assert_eq!(calls.load(Ordering::Acquire), 1);
  assert_eq!(
    store.add(Event {
      content: "changed".to_owned(),
      ..profile(1)
    }),
    None
  );
  assert_eq!(calls.load(Ordering::Acquire), 2);
  let mut source = CachedEvent::from(profile(1));
  set_cached_value(&mut source, VERIFIED_SYMBOL, true);
  set_cached_value(&mut source, ENCRYPTED_CONTENT_SYMBOL, "private".to_owned());
  mark_from_cache(&mut source);
  let mut different = CachedEvent::from(profile(2));
  assert!(EventStore::copy_symbols_to_duplicate_event(&source, &mut different).unwrap());
  assert!(crate::helpers::is_from_cache(&different));
  assert!(get_cached_value::<bool>(&different, VERIFIED_SYMBOL).is_none());
  assert!(get_cached_value::<String>(&different, ENCRYPTED_CONTENT_SYMBOL).is_none());
  let mut same = CachedEvent::from(profile(1));
  assert!(EventStore::copy_symbols_to_duplicate_event(&source, &mut same).unwrap());
  assert_eq!(
    get_cached_value::<bool>(&same, VERIFIED_SYMBOL),
    Some(&true)
  );
  assert_eq!(
    get_cached_value::<String>(&same, ENCRYPTED_CONTENT_SYMBOL).unwrap(),
    "private"
  );
  assert!(!EventStore::copy_symbols_to_duplicate_event(&source, &mut same).unwrap());
}

#[tokio::test]
async fn separate_verification_and_credit_lrus_do_not_count_rechecked_entries_twice() {
  let verifier = OptimisticEventVerifier::with_options(OptimisticEventVerifierOptions {
    cache_size: 2,
    ..Default::default()
  })
  .unwrap();
  let one = signed_cached(1).await;
  let two = signed_cached(2).await;
  let three = signed_cached(3).await;
  for event in [&one, &two, &one, &three, &two] {
    assert!(verifier.verify_event(event));
  }
  assert_eq!(verifier.get_relay_state(RELAY).verified, 3);
  let verifier = OptimisticEventVerifier::with_options(OptimisticEventVerifierOptions {
    verified_events_for_trust: 1,
    days_for_trust: 1,
    verified_events_per_day: 1,
    ..Default::default()
  })
  .unwrap();
  let (outcomes, _guard) = record(verifier.verifications());
  assert!(verifier.verify_event(&one));
  assert!(verifier.verify_event(&two));
  assert_eq!(outcomes.lock()[1].probability, 0.1);
  assert!(outcomes.lock()[1].signature_checked);
}

#[tokio::test]
async fn verifier_ownership_can_end_inside_storage_callbacks() {
  #[derive(Default)]
  struct ReleasingStore {
    release_on_read: Mutex<Option<OptimisticEventVerifier>>,
    release_on_write: Mutex<Option<OptimisticEventVerifier>>,
    writes: AtomicUsize,
  }
  #[async_trait::async_trait]
  impl OptimisticVerifierStorage for ReleasingStore {
    async fn get_item(&self, _: &str) -> Result<Option<String>, EvidenceStorageError> {
      self.release_on_read.lock().take();
      Ok(None)
    }
    async fn set_item(&self, _: &str, _: &str) -> Result<(), EvidenceStorageError> {
      self.release_on_write.lock().take();
      self.writes.fetch_add(1, Ordering::Release);
      Ok(())
    }
  }
  let storage = Arc::new(ReleasingStore::default());
  let create = || {
    OptimisticEventVerifier::with_options(OptimisticEventVerifierOptions {
      storage: Some(storage.clone()),
      ..Default::default()
    })
    .unwrap()
  };
  let reader = create();
  reader.get_relay_state(RELAY);
  *storage.release_on_read.lock() = Some(reader);
  tokio::task::yield_now().await;
  assert!(storage.release_on_read.lock().is_none());
  let writer = create();
  writer.get_relay_state(RELAY);
  tokio::task::yield_now().await;
  assert!(writer.verify_event(&signed_cached(2).await));
  *storage.release_on_write.lock() = Some(writer);
  tokio::task::yield_now().await;
  assert!(storage.release_on_write.lock().is_none());
  assert_eq!(storage.writes.load(Ordering::Acquire), 1);
}

#[tokio::test(start_paused = true)]
async fn disposal_flushes_warm_models_and_prevents_replaying_stale_values() {
  let store = EventStore::unverified();
  store.add(note(1));
  let stream = store.event(&note(1).id);
  drop(record(stream.clone()));
  assert!(store.is_claimed(&note(1)));
  store.dispose();
  assert!(!store.is_claimed(&note(1)));
  let (stale, _guard) = record(stream);
  assert!(stale.lock().is_empty());
}

#[tokio::test(start_paused = true)]
async fn completed_model_handles_resubscribe_after_the_warm_window() {
  let store = EventStore::with_options(EventStoreOptions {
    model_keep_warm: Duration::from_secs(2),
    ..trusted()
  });
  let calls = Arc::new(AtomicUsize::new(0));
  let reads = calls.clone();
  let model = store.model("finite", move |_| {
    rx::of(())
      .map(move |_| reads.fetch_add(1, Ordering::Relaxed))
      .into_cloneable_boxed()
  });
  let (first, connected) = record(model.clone());
  assert_eq!(*first.lock(), [0]);
  drop(connected);
  let (warm, quick) = record(model.clone());
  assert_eq!(*warm.lock(), [0]);
  drop(quick);
  advance(Duration::from_secs(3)).await;
  tokio::task::yield_now().await;
  let (renewed, _guard) = record(model);
  assert_eq!(*renewed.lock(), [1]);
  assert_eq!(calls.load(Ordering::Acquire), 2);
}

#[test]
fn disabling_verification_warns_current_and_late_subscribers_without_logging() {
  let store = EventStore::unverified();
  let (warnings, _guard) = record(store.warnings());
  assert_eq!(*warnings.lock(), [StoreWarning::VerificationDisabled]);
  store.set_verify_event(Some(Arc::new(crate::signers::verify_event)));
  let (enabled, _guard2) = record(store.warnings());
  assert!(enabled.lock().is_empty());
  store.set_verify_event(None);
  assert_eq!(warnings.lock().len(), 2);
  assert_eq!(*enabled.lock(), [StoreWarning::VerificationDisabled]);
}

#[tokio::test]
async fn closing_store_cancels_stalled_snapshot_and_only_new_never_queries_database() {
  let db = FakeDatabase::default();
  let store = AsyncEventStore::with_database(trusted(), db.clone())
    .await
    .unwrap();
  db.pause_read.store(true, Ordering::Release);
  let done = Arc::new(AtomicBool::new(false));
  let end = done.clone();
  let _reading = store
    .filters(&[Filter::default()], false)
    .subscribe_with_callback(drop, move |_| end.store(true, Ordering::Release));
  db.admitted.notified().await;
  store.dispose();
  tokio::task::yield_now().await;
  assert!(done.load(Ordering::Acquire));
  assert!(
    store
      .get_by_filters(&[Filter::default()])
      .now_or_never()
      .is_some()
  );
  let store = EventStore::with_database(trusted(), db.clone()).unwrap();
  db.fail_reads.store(true, Ordering::Release);
  let (errors, _guard) = record(store.errors());
  let (events, _sub) = record(store.filters(&[Filter::default()], true));
  assert!(errors.lock().is_empty());
  assert!(events.lock().is_empty());
}
