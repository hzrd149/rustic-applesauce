use super::*;
use crate::helpers::{
  ENCRYPTED_CONTENT_SYMBOL, compile_filter, get_cached_value, get_parent_event_store,
  is_from_cache, match_filter, remove_cached_value, set_cached_value,
};

fn kind(kind: u64) -> Filter {
  Filter {
    kinds: Some(vec![kind]),
    ..Default::default()
  }
}

fn author(event: &Event) -> Filter {
  Filter {
    authors: Some(vec![event.pubkey.clone()]),
    ..Default::default()
  }
}

fn event_ids(events: &[Event]) -> Vec<String> {
  events.iter().map(|event| event.id.clone()).collect()
}

fn keys(memory: &EventMemory, filters: &[Filter]) -> Vec<u64> {
  let mut result = memory
    .get_by_filters(filters)
    .iter()
    .map(|event| u64::from_str_radix(&event.id, 16).unwrap())
    .collect::<Vec<_>>();
  result.sort_unstable();
  result
}

#[test]
fn empty_selectors_reject_reads_and_deletions_without_poisoning_filter_unions() {
  let tagged_note = Event {
    tags: vec![tag("t", "meme"), tag("T", "meme")],
    ..note(1)
  };
  let mut memory = EventMemory::new();
  memory.add(tagged_note.clone());
  memory.add(note(2));
  let valid = Filter {
    ids: Some(vec![tagged_note.id.clone()]),
    ..Default::default()
  };
  for query in [
    r##"{"#t":[]}"##,
    r#"{"&t":[]}"#,
    r##"{"&t":[],"#t":["meme"]}"##,
    r#"{"&t":["meme"],"&T":[]}"#,
    r#"{"ids":[]}"#,
    r#"{"authors":[]}"#,
    r#"{"kinds":[]}"#,
    r##"{"#t":[],"&t":["meme"]}"##,
    r##"{"#t":[],"&t":[]}"##,
    r##"{"#t":["meme"],"#p":[]}"##,
    r##"{"#T":[]}"##,
    r##"{"#t":[],"limit":1}"##,
    r#"{"kinds":[1],"&t":[]}"#,
  ] {
    let filter: Filter = serde_json::from_str(query).unwrap();
    let filters = std::slice::from_ref(&filter);
    assert!(memory.get_by_filters(filters).is_empty(), "{query}");
    assert!(memory.get_timeline(filters).is_empty(), "{query}");
    assert!(memory.get_sync_pairs(filters).is_empty(), "{query}");
    assert!(!match_filter(&filter, &tagged_note), "{query}");
    assert!(!compile_filter(&filter)(&tagged_note), "{query}");
    for union in [
      [filter.clone(), valid.clone()],
      [valid.clone(), filter.clone()],
    ] {
      assert_eq!(
        memory.get_by_filters(&union),
        std::slice::from_ref(&tagged_note)
      );
    }
    assert_eq!(memory.remove_by_filters(filters), 0, "{query}");
    assert_eq!(memory.size(), 2);
  }

  let impossible = Filter {
    ids: valid.ids,
    ..tagged(&[("#t", &[])])
  };
  memory.touch(&note(2));
  assert!(memory.get_sync_pairs(&[impossible]).is_empty());
  assert_eq!(memory.prune(Some(1)), 1);
  assert!(!memory.has_event(&tagged_note.id));
}

#[test]
fn absent_selectors_and_nonempty_nip91_overlap_keep_their_distinct_meanings() {
  let event = Event {
    tags: vec![tag("t", "meme"), tag("t", "cat")],
    ..note(1)
  };
  let mut memory = EventMemory::new();
  memory.add(event.clone());
  let mut absent = tagged(&[("#t", &[])]);
  absent.tags.remove("#t");
  for filter in [
    Filter::default(),
    absent,
    tagged(&[("#t", &["meme"])]),
    tagged(&[("&t", &["meme"]), ("#t", &["meme"])]),
    tagged(&[("&t", &["meme"]), ("#t", &["meme", "cat"])]),
  ] {
    assert_eq!(
      memory.get_by_filters(std::slice::from_ref(&filter)),
      std::slice::from_ref(&event)
    );
    assert!(match_filter(&filter, &event));
    assert!(compile_filter(&filter)(&event));
  }
  for filter in [
    tagged(&[("#t", &["dog"])]),
    tagged(&[("&t", &["meme"]), ("#t", &["meme", "dog"])]),
  ] {
    assert!(memory.get_by_filters(&[filter]).is_empty());
  }
}

#[test]
fn zero_timestamp_bounds_are_inclusive_across_indexes_and_live_queries() {
  let epoch = note(0);
  for since in [None, Some(0)] {
    let store = EventStore::with_options(trusted());
    store.add(epoch.clone());
    store.add(note(1));
    let filter = Filter {
      since,
      until: Some(0),
      ..kind(1)
    };
    let filters = std::slice::from_ref(&filter);
    assert_eq!(store.get_by_filters(filters), std::slice::from_ref(&epoch));
    assert_eq!(store.get_timeline(filters), std::slice::from_ref(&epoch));
    assert_eq!(
      store.get_sync_pairs(filters),
      [SyncPair {
        id: epoch.id.clone(),
        created_at: 0
      }]
    );
    let (observed, _guard) = record(store.filters(filters, false));
    store.add(note(2));
    assert_eq!(*observed.lock(), std::slice::from_ref(&epoch));
    let live = Event {
      created_at: 0,
      ..note(3)
    };
    store.add(live.clone());
    assert_eq!(*observed.lock(), [epoch.clone(), live.clone()]);
    let unrestricted = [Filter {
      since: Some(0),
      limit: Some(0),
      ..Default::default()
    }];
    assert_eq!(
      store.get_timeline(&unrestricted),
      [note(2), note(1), live, epoch.clone()]
    );
    assert_eq!(store.remove_by_filters(filters), 2);
    assert_eq!(store.get_timeline(&unrestricted), [note(2), note(1)]);
  }
}

#[test]
fn single_filter_results_and_sync_pairs_are_independent_and_preserve_order() {
  let mut memory = EventMemory::new();
  let first = note(100);
  let second = note(200);
  let tied = Event {
    created_at: 200,
    ..note(201)
  };
  let query = [kind(1)];
  assert!(memory.get_by_filters(&query).is_empty());
  assert!(memory.get_timeline(&query).is_empty());
  for event in [&first, &second, &tied, &profile(300)] {
    memory.add(event.clone());
  }
  let mut first_read = memory.get_by_filters(&query);
  let second_read = memory.get_by_filters(&query);
  first_read.reverse();
  first_read.pop();
  first_read[0].content.clear();
  assert_eq!(second_read, [first.clone(), second.clone(), tied.clone()]);
  let mut pairs = memory.get_sync_pairs(&query);
  pairs[0].id.clear();
  pairs[0].created_at = 0;
  pairs.pop();
  assert_eq!(
    memory.get_sync_pairs(&query)[0],
    SyncPair {
      id: first.id.clone(),
      created_at: 100
    }
  );
  assert_eq!(memory.get_timeline(&query), [tied, second, first]);
  assert_eq!(memory.get_by_filters(&query), second_read);
  assert!(memory.get_sync_pairs(&[]).is_empty());
  assert!(memory.get_by_filters(&[]).is_empty());
  assert!(memory.get_by_filters(&[kind(321)]).is_empty());
}

#[test]
fn indexed_filters_intersect_ids_kinds_authors_tags_and_inclusive_times() {
  let mut memory = EventMemory::new();
  let a = Event {
    tags: vec![tag("t", "rust")],
    ..note(1)
  };
  let b = Event {
    pubkey: "b".repeat(64),
    tags: vec![tag("t", "rust"), tag("t", "nostr")],
    ..note(2)
  };
  let c = Event {
    tags: vec![tag("t", "nostr")],
    ..profile(3)
  };
  let d = Event {
    pubkey: b.pubkey.clone(),
    kind: 7,
    ..note(4)
  };
  let e = Event {
    pubkey: "c".repeat(64),
    kind: 7,
    ..note(5)
  };
  for event in [&a, &b, &c, &d, &e] {
    memory.add(event.clone());
  }
  assert!(!memory.has_event(&note(6).id));
  for (filter, expect) in [
    (kind(1), vec![1, 2]),
    (
      Filter {
        kinds: Some(vec![0, 7]),
        ..Default::default()
      },
      vec![3, 4, 5],
    ),
    (author(&a), vec![1, 3]),
    (
      Filter {
        authors: Some(vec![a.pubkey.clone(), b.pubkey.clone()]),
        ..Default::default()
      },
      vec![1, 2, 3, 4],
    ),
    (
      Filter {
        authors: Some(vec![a.pubkey.clone(), b.pubkey.clone()]),
        kinds: Some(vec![0, 7]),
        ..Default::default()
      },
      vec![3, 4],
    ),
    (
      Filter {
        ids: Some(vec![d.id.clone()]),
        ..Default::default()
      },
      vec![4],
    ),
    (
      Filter {
        ids: Some(vec![d.id.clone(), b.id.clone(), d.id.clone()]),
        ..Default::default()
      },
      vec![2, 4],
    ),
    (tagged(&[("#t", &["rust"])]), vec![1, 2]),
    (tagged(&[("#t", &["rust", "nostr"])]), vec![1, 2, 3]),
    (
      Filter {
        since: Some(3),
        ..Default::default()
      },
      vec![3, 4, 5],
    ),
    (
      Filter {
        until: Some(2),
        ..Default::default()
      },
      vec![1, 2],
    ),
    (
      Filter {
        until: Some(0),
        ..kind(1)
      },
      vec![],
    ),
    (
      Filter {
        until: Some(2),
        since: Some(3),
        ..kind(1)
      },
      vec![],
    ),
    (
      Filter {
        until: Some(3),
        since: Some(2),
        authors: author(&b).authors,
        kinds: Some(vec![1]),
        ..tagged(&[("#t", &["rust"])])
      },
      vec![2],
    ),
    (
      Filter {
        limit: Some(1),
        ..kind(1)
      },
      vec![2],
    ),
    (
      Filter {
        limit: Some(2),
        ..Default::default()
      },
      vec![4, 5],
    ),
    (kind(1), vec![1, 2]),
    (tagged(&[("#t", &["rust"])]), vec![1, 2]),
  ] {
    assert_eq!(
      keys(&memory, std::slice::from_ref(&filter)),
      expect,
      "{filter:?}"
    );
  }
  assert_eq!(keys(&memory, &[author(&a), kind(1)]), [1, 2, 3]);
  assert_eq!(memory.get_timeline(&[kind(1)]), [b.clone(), a]);
  assert_eq!(
    event_ids(&memory.get_timeline(&[Filter::default()])),
    [e.id, d.id, c.id, b.id, note(1).id]
  );
  assert_eq!(memory.remove_by_filters(&[kind(1), kind(1)]), 2);
  assert_eq!(keys(&memory, &[Filter::default()]), [3, 4, 5]);
}

#[test]
fn nip91_combines_all_values_remaining_alternatives_and_independent_tag_names() {
  let mut memory = EventMemory::new();
  for (id, topics, author) in [
    (1, "ab", "a"),
    (2, "abc", "b"),
    (3, "bc", "a"),
    (4, "abcd", "a"),
  ] {
    let mut event = note(id);
    event.pubkey = author.repeat(64);
    event.tags = topics
      .chars()
      .map(|topic| tag("t", &topic.to_string()))
      .collect();
    if id != 3 {
      event.tags.push(tag("p", "alice"));
    }
    if id >= 3 {
      event.tags.push(tag("e", "event"));
    }
    memory.add(event);
  }
  let all = tagged(&[("&t", &["a", "b"])]);
  let third = tagged(&[("&t", &["b", "c"]), ("&e", &["event"])]);
  for (f, expected) in [
    (all.clone(), vec![1, 2, 4]),
    (tagged(&[("&t", &["a"])]), vec![1, 2, 4]),
    (tagged(&[("&t", &["a", "never"])]), vec![]),
    (
      tagged(&[("&t", &["a", "b"]), ("#t", &["c", "d"])]),
      vec![2, 4],
    ),
    (
      tagged(&[("&t", &["a", "b"]), ("#t", &["a", "c"])]),
      vec![2, 4],
    ),
    (
      tagged(&[("&t", &["a", "b"]), ("#t", &["a", "b"])]),
      vec![1, 2, 4],
    ),
    (tagged(&[("&p", &["alice"]), ("&e", &["event"])]), vec![4]),
    (
      tagged(&[("&p", &["alice"]), ("#t", &["c", "d"])]),
      vec![2, 4],
    ),
    (
      Filter {
        authors: author(&note(1)).authors,
        ..all.clone()
      },
      vec![1, 4],
    ),
    (
      Filter {
        since: Some(2),
        until: Some(3),
        ..all.clone()
      },
      vec![2],
    ),
    (tagged(&[("&t", &[])]), vec![]),
    (tagged(&[("&x", &["never"])]), vec![]),
    (
      Filter {
        since: Some(2),
        authors: author(&note(1)).authors,
        kinds: Some(vec![1]),
        ..tagged(&[
          ("&t", &["a", "b"]),
          ("#t", &["a", "c"]),
          ("&p", &["alice"]),
          ("#e", &["event"]),
        ])
      },
      vec![4],
    ),
  ] {
    assert_eq!(keys(&memory, std::slice::from_ref(&f)), expected, "{f:?}");
  }
  assert_eq!(keys(&memory, &[all, third]), [1, 2, 3, 4]);
}

#[test]
fn sparse_time_ranges_and_tied_limits_choose_the_same_winners_as_dense_queries() {
  let mut memory = EventMemory::new();
  for n in 1..=240 {
    memory.add(Event {
      created_at: if n <= 4 { 1000 } else { n },
      kind: if n <= 4 { 1 } else { 2 },
      ..note(n)
    });
  }
  assert_eq!(
    memory
      .get_by_filters(&[Filter {
        limit: Some(2),
        ..kind(1)
      }])
      .iter()
      .map(|event| event.id.clone())
      .collect::<Vec<_>>(),
    [note(1).id, note(2).id]
  );
  assert_eq!(
    keys(
      &memory,
      &[Filter {
        limit: Some(2),
        ..kind(2)
      }]
    ),
    [239, 240]
  );
  assert_eq!(
    keys(
      &memory,
      &[Filter {
        kinds: Some(vec![1, 2, 3, 4, 5, 6]),
        authors: Some(vec!["a".repeat(64); 5]),
        since: Some(240),
        ..Default::default()
      }]
    ),
    [1, 2, 3, 4, 240]
  );
  let query = Filter {
    ids: Some((1..=24).map(|id| note(id).id).collect()),
    ..Default::default()
  };
  let ordered = memory.get_by_filters(&[query]);
  assert_eq!(ordered.len(), 24);
  assert_eq!(memory.events().last().unwrap().id, note(24).id);
  assert_eq!(
    memory
      .get_by_filters(&[Filter::default()])
      .first()
      .unwrap()
      .id,
    note(25).id
  );
  memory.reset();
  assert_eq!(memory.iterate_time(None, None).count(), 0);
  assert_eq!(memory.iterate_time(Some(0), Some(1000)).count(), 0);
  assert_eq!(memory.size(), 0);
}

#[test]
fn removing_a_copied_event_clears_every_query_and_claim_before_reinsert() {
  let event = Event {
    tags: vec![tag("t", "remove-copy")],
    ..note(1)
  };
  let tests = [
    Filter::default(),
    Filter {
      ids: Some(vec![event.id.clone()]),
      ..Default::default()
    },
    kind(event.kind),
    author(&event),
    Filter {
      authors: author(&event).authors,
      ..kind(event.kind)
    },
    Filter {
      since: Some(1),
      until: Some(1),
      ..Default::default()
    },
    tagged(&[("#t", &["remove-copy"])]),
  ];
  let mut memory = EventMemory::new();
  for query in &tests {
    let query = std::slice::from_ref(query);
    memory.add(event.clone());
    assert_eq!(memory.get_by_filters(query), std::slice::from_ref(&event));
    memory.claim(&event);
    assert!(memory.is_claimed(&event));
    let copied = event.clone();
    assert!(memory.remove(&copied));
    assert!(!memory.is_claimed(&event));
    assert!(!memory.has_event(&event.id));
    assert_eq!(memory.get_event(&event.id), None);
    assert!(memory.get_by_filters(query).is_empty());
    assert!(memory.get_timeline(query).is_empty());
    assert!(memory.get_sync_pairs(query).is_empty());
    assert!(!memory.remove(&event.id));
    assert_eq!(memory.size(), 0);
  }
  memory.add(event.clone());
  assert_eq!(
    memory.get_by_filters(&[kind(1)]),
    std::slice::from_ref(&event)
  );
  assert_eq!(
    memory.iterate_time(None, None).collect::<Vec<_>>(),
    [&event]
  );
  for (older, newer, identifier) in [
    (profile(2), profile(3), None),
    (address(4, "id"), address(5, "id"), Some("id")),
  ] {
    memory.add(older.clone());
    memory.add(newer.clone());
    let (kind, pubkey, id) = (older.kind, older.pubkey.as_str(), identifier);
    assert_eq!(
      memory.get_replaceable_history(kind, pubkey, id),
      [newer.clone(), older.clone()]
    );
    assert!(memory.remove(&newer.clone()));
    assert_eq!(
      memory.get_replaceable(kind, pubkey, id),
      Some(older.clone())
    );
    assert_eq!(
      memory.get_replaceable_history(kind, pubkey, id),
      std::slice::from_ref(&older)
    );
    assert!(memory.remove(&older.clone()));
    assert!(!memory.has_replaceable(kind, pubkey, id));
    assert!(memory.get_replaceable_history(kind, pubkey, id).is_empty());
  }
}

#[test]
fn deletion_intent_is_author_scoped_works_without_identifiers_and_never_moves_backwards() {
  let manager = DeleteManager::new();
  let notes = [note(1), note(2), note(3), profile(4)];
  let refs = notes
    .iter()
    .map(|event| tag("e", &event.id))
    .collect::<Vec<_>>();
  assert!(!manager.check(&notes[0]));
  assert!(manager.add(&deletion(5, vec![])).is_empty());
  assert!(
    manager
      .add(&Event {
        tags: refs.clone(),
        ..note(5)
      })
      .is_empty()
  );
  manager.add(&Event {
    pubkey: "b".repeat(64),
    ..deletion(5, refs.clone())
  });
  assert!(notes.iter().all(|event| !manager.check(event)));
  assert_eq!(manager.add(&deletion(6, refs)).len(), 4);
  assert!(notes.iter().all(|event| manager.check(event)));
  let addressless = Event {
    kind: 30000,
    ..note(7)
  };
  let coordinates = vec![
    tag("a", &format!("0:{}:", notes[0].pubkey)),
    tag("a", &format!("30000:{}:", notes[0].pubkey)),
  ];
  manager.add(&deletion(8, coordinates.clone()));
  assert!(manager.check(&addressless));
  assert!(manager.check(&profile(7)));
  assert!(!manager.check(&profile(9)));
  for cutoff in [10, 8] {
    manager.add(&deletion(cutoff, coordinates.clone()));
    assert!(manager.check(&profile(9)));
    assert!(manager.check(&profile(10)));
    assert!(!manager.check(&profile(11)));
  }
}

#[test]
fn late_profile_and_address_deletes_preserve_the_newer_incumbent() {
  let store = EventStore::with_options(EventStoreOptions {
    keep_old_versions: true,
    ..trusted()
  });
  let before = profile(1);
  store.add(deletion(2, vec![tag("e", &before.id)]));
  store.add(before.clone());
  assert_eq!(store.get_event(&before.id), None);
  store.add(profile(3));
  assert_eq!(store.get_event(&profile(3).id), Some(profile(3)));
  for (old, newer, id) in [
    (profile(4), profile(8), ""),
    (address(5, "item"), address(9, "item"), "item"),
  ] {
    store.add(old.clone());
    store.add(newer.clone());
    store.add(deletion(
      6,
      vec![tag("a", &format!("{}:{}:{id}", old.kind, old.pubkey))],
    ));
    assert_eq!(store.get_event(&old.id), None);
    assert_eq!(store.get_event(&newer.id), Some(newer.clone()));
    assert_eq!(
      store.get_replaceable(newer.kind, &newer.pubkey, Some(id)),
      Some(newer)
    );
  }
}

#[tokio::test]
async fn explicit_verification_settings_apply_to_deletes_before_any_side_effect() {
  for asynchronous in [false, true] {
    for accepted in [None, Some(false), Some(true)] {
      let calls = Arc::new(Mutex::new(Vec::new()));
      let observed = calls.clone();
      let manager = DeleteManager::new();
      let (deletes, _guard) = record(manager.deleted());
      let options = EventStoreOptions {
        delete_manager: Some(manager.clone()),
        verify_event: accepted.map(|answer| {
          Arc::new(move |event: &Event| {
            observed.lock().push(event.clone());
            answer
          }) as EventVerifier
        }),
        ..trusted()
      };
      let deletion = Event {
        sig: "0".repeat(128),
        ..deletion(3, vec![tag("e", &note(2).id)])
      };
      let result = if asynchronous {
        let store = AsyncEventStore::with_database(options, FakeDatabase::default())
          .await
          .unwrap();
        store.add(deletion.clone()).await.unwrap()
      } else {
        EventStore::with_options(options).add(deletion.clone())
      };
      let allowed = accepted.unwrap_or(true);
      assert_eq!(manager.check(&note(2)), allowed);
      assert_eq!(result, allowed.then(|| deletion.clone()));
      assert_eq!(deletes.lock().len(), usize::from(allowed));
      assert_eq!(
        *calls.lock(),
        accepted.map(|_| deletion).into_iter().collect::<Vec<_>>()
      );
    }
  }
}

#[test]
fn tied_versions_emit_only_winners_unless_history_is_requested() {
  let store = EventStore::with_options(trusted());
  let winner = profile(10);
  let loser = Event {
    created_at: 10,
    ..profile(11)
  };
  let (inserted, _insert) = record(store.inserts());
  let (removed, _remove) = record(store.removals());
  store.add(winner.clone());
  store.add(profile(9));
  store.add(loser.clone());
  assert_eq!(*inserted.lock(), std::slice::from_ref(&winner));
  assert!(removed.lock().is_empty());
  store.add(profile(12));
  assert_eq!(*removed.lock(), std::slice::from_ref(&winner));
  let store = EventStore::with_options(EventStoreOptions {
    keep_old_versions: true,
    ..trusted()
  });
  store.add(winner.clone());
  store.add(loser.clone());
  assert_eq!(
    store.get_replaceable_history(0, &winner.pubkey, None),
    [winner.clone(), loser.clone()]
  );
  assert_eq!(store.get_event(&winner.id), Some(winner));
  assert_eq!(store.get_event(&loser.id), Some(loser));
  let empty = Event {
    kind: 30000,
    ..note(13)
  };
  store.add(empty.clone());
  assert_eq!(
    store.get_replaceable(empty.kind, &empty.pubkey, None),
    Some(empty)
  );
}

#[test]
fn addressable_and_event_models_match_the_pinned_removal_traces() {
  let store = EventStore::with_options(EventStoreOptions {
    keep_old_versions: true,
    ..trusted()
  });
  let first = address(1, "d");
  let newest = address(3, "d");
  let pointer = AddressPointer {
    kind: first.kind,
    pubkey: first.pubkey.clone(),
    identifier: "d".into(),
    ..Default::default()
  };
  let (slot, _slot) = record(store.addressable(&pointer));
  let (exact, _exact) = record(store.replaceable(first.kind, &first.pubkey, Some("d")));
  store.add(first.clone());
  store.add(address(2, "other"));
  store.add(newest.clone());
  store.remove(&newest);
  assert_eq!(
    *slot.lock(),
    [None, Some(first.clone()), Some(newest), None]
  );
  assert_eq!(
    store.get_by_pointer(&EventLookup::Address(pointer)),
    Some(first)
  );
  store.add(address(7, "d"));
  store.add(address(6, "d"));
  assert_eq!(slot.lock().len(), 5);
  assert_eq!(slot.lock().last(), Some(&Some(address(7, "d"))));
  assert_eq!(*slot.lock(), *exact.lock());

  let note = note(9);
  let (seen, _by_id) = record(store.event(&note.id));
  store.add(note.clone());
  for _ in 0..2 {
    store.remove(&note);
    store.add(note.clone());
  }
  // The event model takes a single removal and suppresses repeated ids.
  assert_eq!(*seen.lock(), [None, Some(note.clone()), None, Some(note)]);
}

#[test]
fn event_and_coordinate_subscriptions_stay_live_across_removal_and_reinsertion() {
  let store = EventStore::with_options(trusted());
  let event = profile(9);
  store.add(event.clone());
  for stream in [
    store.event(&event.id),
    store.replaceable(0, &event.pubkey, None),
  ] {
    let completed = Arc::new(AtomicBool::new(false));
    let end = completed.clone();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let output = seen.clone();
    let _guard = stream.subscribe_with_callback(
      move |event| output.lock().push(event),
      move |_| end.store(true, Ordering::Release),
    );
    assert_eq!(*seen.lock(), [Some(event.clone())]);
    assert!(store.is_claimed(&event));
    store.add(profile(8));
    store.add(profile(7));
    assert_eq!(*seen.lock(), [Some(event.clone())]);
    assert!(store.remove(&event.id));
    assert_eq!(*seen.lock(), [Some(event.clone()), None]);
    assert!(!store.is_claimed(&event));
    assert!(!completed.load(Ordering::Acquire));
    store.add(event.clone());
    assert_eq!(
      *seen.lock(),
      [Some(event.clone()), None, Some(event.clone())]
    );
  }
}

async fn frame() {
  advance(Duration::from_millis(16)).await;
  tokio::task::yield_now().await;
}

#[tokio::test(start_paused = true)]
async fn timeline_snapshots_ignore_duplicate_notices_and_unrelated_mutations() {
  let store = EventStore::with_options(trusted());
  let (notes, _notes) = record(store.timeline(&[kind(1)]));
  let (profiles, _profiles) = record(store.timeline(&[kind(0)]));
  assert_eq!(*notes.lock(), [Vec::<Event>::new()]);
  for event in [note(1), profile(2)] {
    store.add(event.clone());
    let _ = store.0.changes.clone().on_next(StoreChange::Insert(event));
  }
  frame().await;
  assert_eq!(*notes.lock(), [vec![], vec![note(1)]]);
  assert_eq!(*profiles.lock(), [vec![], vec![profile(2)]]);
  for id in [3, 4] {
    store.add(note(id));
    frame().await;
  }
  assert_eq!(
    *notes.lock(),
    [
      vec![],
      vec![note(1)],
      vec![note(3), note(1)],
      vec![note(4), note(3), note(1)]
    ]
  );
  notes.lock()[1].clear();
  assert_eq!(notes.lock()[3], [note(4), note(3), note(1)]);
  store.remove(&note(4).id);
  store.add(profile(1));
  frame().await;
  assert_eq!(*profiles.lock(), [vec![], vec![profile(2)]]);
  store.remove(&profile(2).id);
  frame().await;
  assert_eq!(*profiles.lock(), [vec![], vec![profile(2)], vec![]]);
}

#[tokio::test(start_paused = true)]
async fn async_disposal_finishes_active_and_idle_models_without_waiting_for_warmth() {
  let store = AsyncEventStore::with_database(
    EventStoreOptions {
      model_keep_warm: Duration::from_secs(60),
      ..trusted()
    },
    FakeDatabase::seeded(&[note(1), profile(2)]),
  )
  .await
  .unwrap();
  let (seen, idle) = record(store.timeline(&[kind(1)]));
  let completed = Arc::new(AtomicBool::new(false));
  let end = completed.clone();
  let _active = store
    .timeline(&[kind(0)])
    .subscribe_with_callback(drop, move |_| end.store(true, Ordering::Release));
  tokio::task::yield_now().await;
  assert_eq!(*seen.lock(), [vec![note(1)]]);
  drop(idle);
  assert!(store.is_claimed(&note(1)));
  assert!(store.is_claimed(&profile(2)));
  store.dispose();
  assert!(completed.load(Ordering::Acquire));
  assert!(!store.is_claimed(&note(1)));
  assert!(!store.is_claimed(&profile(2)));
}

#[tokio::test(start_paused = true)]
async fn far_future_expirations_rearm_before_the_timer_cap_and_forget_stale_deadlines() {
  const DAY: u64 = 86_400;
  let now = Arc::new(AtomicU64::new(0));
  let clock = now.clone();
  let checks = Arc::new(AtomicUsize::new(0));
  let count = checks.clone();
  let manager = ExpirationManager::with_clock(move || {
    count.fetch_add(1, Ordering::Relaxed);
    clock.load(Ordering::Acquire)
  });
  let (expired, _guard) = record(manager.expired());
  manager.track(&expiring(1, 10));
  manager.forget(&note(1).id);
  now.store(11, Ordering::Release);
  advance(Duration::from_secs(11)).await;
  tokio::task::yield_now().await;
  manager.track(&expiring(2, 21));
  now.store(22, Ordering::Release);
  advance(Duration::from_secs(11)).await;
  tokio::task::yield_now().await;
  assert_eq!(*expired.lock(), [note(2).id]);
  for days in [365, 26, 24] {
    manager.track(&expiring(days, days * DAY + 22));
  }
  let mut previous = 0;
  let mut expected = vec![note(2).id];
  for day in [1, 24, 26, 365] {
    let reads = checks.load(Ordering::Relaxed);
    now.store(22 + day * DAY, Ordering::Release);
    advance(Duration::from_secs((day - previous) * DAY)).await;
    tokio::task::yield_now().await;
    assert!(checks.load(Ordering::Relaxed) > reads);
    if day > 1 {
      expected.push(note(day).id);
    }
    assert_eq!(*expired.lock(), expected);
    previous = day;
  }
}

fn copied(event: &Event) -> Event {
  serde_json::from_slice(&serde_json::to_vec(event).unwrap()).unwrap()
}

fn typed(mut event: Event) -> crate::helpers::Rumor {
  event.id = get_event_hash(&event);
  serde_json::from_value(serde_json::to_value(event).unwrap()).unwrap()
}

#[tokio::test]
async fn typed_rumors_keep_unsigned_wire_values_across_sync_and_async_models() {
  let store = RumorStore::with_options(trusted());
  let a = typed(note(1));
  assert!(store.add_rumor(a.clone()).as_ref() == Some(&a));
  assert!(store.get_rumor(&a.id).as_ref() == Some(&a));
  assert!(serde_json::to_value(&a).unwrap().get("sig").is_none());
  let (one, _guard) = record(store.rumor(&a.id));
  let (filtered, _filtered) = record(store.rumor_filters(&[kind(1)], false));
  let (timeline, _timeline) = record(store.rumor_timeline(&[kind(1)]));
  assert!(one.lock()[0].as_ref() == Some(&a));
  assert!(filtered.lock()[0] == a);
  assert!(timeline.lock()[0] == std::slice::from_ref(&a));
  let p1 = typed(profile(2));
  let p2 = typed(profile(3));
  for p in [&p1, &p2] {
    store.add_rumor(p.clone());
  }
  assert!(store.get_replaceable_rumor(0, &p1.pubkey, None).as_ref() == Some(&p2));
  let (newest, _live) = record(store.replaceable_rumor(0, &p1.pubkey, None));
  assert!(newest.lock()[0].as_ref() == Some(&p2));
  assert!(store.remove(&p2));
  assert!(newest.lock()[1].is_none());
  let signed = signed_cached(5).await.into_event();
  let db = FakeDatabase::seeded(&[signed.clone(), note(7)]);
  let store = AsyncRumorStore::with_database(trusted(), db).await.unwrap();
  assert!(store.get_rumor(&signed.id).await.unwrap().is_none());
  assert!(store.get_rumor(&note(7).id).await.unwrap().is_none());
  assert!(store.add_rumor(a.clone()).await.unwrap().as_ref() == Some(&a));
  assert!(store.get_rumor(&a.id).await.unwrap().as_ref() == Some(&a));
  for p in [&p1, &p2] {
    store.add_rumor(p.clone()).await.unwrap();
  }
  assert!(
    store
      .get_replaceable_rumor(0, &p1.pubkey, None)
      .await
      .unwrap()
      .as_ref()
      == Some(&p2)
  );
  let (timeline, _guard) = record(store.rumor_timeline(&[kind(1)]));
  tokio::task::yield_now().await;
  assert!(timeline.lock()[0] == [a]);
}

fn removed_sync(store: &EventStore, event: Event) {
  let (removed, _guard) = record(store.removals());
  assert_eq!(store.add(event.clone()), Some(event.clone()));
  assert!(store.remove(&copied(&event)));
  assert_eq!(*removed.lock(), std::slice::from_ref(&event));
  assert!(
    store
      .memory_snapshot()
      .get_by_filters(&[kind(event.kind)])
      .is_empty()
  );
  assert!(store.get_by_filters(&[kind(event.kind)]).is_empty());
  assert!(store.get_timeline(&[author(&event)]).is_empty());
  assert!(!store.has_event(&event.id));
  assert_eq!(store.get_event(&event.id), None);
}

async fn removed_async(store: &AsyncEventStore, event: Event) {
  let (removed, _guard) = record(store.removals());
  assert_eq!(store.add(event.clone()).await.unwrap(), Some(event.clone()));
  assert!(store.remove(&copied(&event)).await.unwrap());
  assert_eq!(*removed.lock(), std::slice::from_ref(&event));
  assert!(
    store
      .memory_snapshot()
      .get_by_filters(&[kind(event.kind)])
      .is_empty()
  );
  assert!(
    store
      .get_by_filters(&[kind(event.kind)])
      .await
      .unwrap()
      .is_empty()
  );
  assert!(
    store
      .get_timeline(&[author(&event)])
      .await
      .unwrap()
      .is_empty()
  );
  assert!(!store.has_event(&event.id).await.unwrap());
  assert_eq!(store.get_event(&event.id).await.unwrap(), None);
}

#[tokio::test]
async fn removing_copied_events_and_rumors_clears_durable_and_in_memory_queries() {
  let event = signed_cached(3).await.into_event();
  let options = EventStoreOptions::default();
  removed_sync(&EventStore::default(), event.clone());
  removed_sync(
    &EventStore::with_database(options.clone(), FakeDatabase::default()).unwrap(),
    event.clone(),
  );
  removed_sync(&RumorStore::default(), rumor(note(1)));
  let asynchronous = AsyncEventStore::with_database(options.clone(), FakeDatabase::default())
    .await
    .unwrap();
  removed_async(&asynchronous, event).await;
  let rumors = AsyncRumorStore::with_database(options, FakeDatabase::default())
    .await
    .unwrap();
  removed_async(&rumors, rumor(note(1))).await;
}

#[tokio::test]
async fn converted_store_handles_share_internal_parent_links_but_serialization_drops_them() {
  let sync = EventStore::with_options(trusted());
  let adapted = AsyncEventStore::from(sync.clone());
  assert!(EventStore::from(adapted.clone()).ptr_eq(&sync));
  let persistent = AsyncEventStore::with_database(trusted(), FakeDatabase::default())
    .await
    .unwrap();
  for store in [adapted, persistent] {
    let (inserts, _guard) = record(store.inserts());
    for _ in 0..2 {
      assert_eq!(store.add(note(1)).await.unwrap(), Some(note(1)));
    }
    assert_eq!(*inserts.lock(), [note(1)]);
    let cached = store.get_cached_event(&note(1).id).unwrap();
    assert!(get_parent_event_store(&cached).is_some());
    let json = serde_json::to_value(&cached).unwrap();
    assert_eq!(json, serde_json::to_value(note(1)).unwrap());
    let fresh = CachedEvent::from(serde_json::from_value::<Event>(json).unwrap());
    assert!(get_parent_event_store(&fresh).is_none());
  }
}

#[test]
fn metadata_updates_keep_concurrent_relay_hints_and_allow_intentional_plaintext_removal() {
  let store = EventStore::with_options(trusted());
  let event = address(1, "id");
  store.add_from(event.clone(), "wss://first");
  let mut unlock = store.get_cached_event(&event.id).unwrap();
  store.mark_seen(&event.id, "wss://second");
  set_cached_value(&mut unlock, ENCRYPTED_CONTENT_SYMBOL, "private".to_owned());
  notify_event_update(&unlock);
  assert_eq!(
    store.get_seen_relays(&event.id),
    ["wss://first", "wss://second"]
  );
  let mut current = store.get_cached_event(&event.id).unwrap();
  assert_eq!(
    get_cached_value::<String>(&current, ENCRYPTED_CONTENT_SYMBOL).unwrap(),
    "private"
  );
  assert!(remove_cached_value(&mut current, ENCRYPTED_CONTENT_SYMBOL));
  assert!(store.update_cached_event(current));
  let mut display = store.get_cached_event(&event.id).unwrap();
  assert!(get_cached_value::<String>(&display, ENCRYPTED_CONTENT_SYMBOL).is_none());
  assert!(EventStore::copy_symbols_to_duplicate_event(&unlock, &mut display).unwrap());
  assert_eq!(
    serde_json::to_value(&display).unwrap(),
    serde_json::to_value(event).unwrap()
  );
  set_cached_value(&mut unlock, ENCRYPTED_CONTENT_SYMBOL, "another".to_owned());
  assert!(!EventStore::copy_symbols_to_duplicate_event(&unlock, &mut display).unwrap());
  assert_eq!(
    get_cached_value::<String>(&display, ENCRYPTED_CONTENT_SYMBOL).unwrap(),
    "private"
  );
}

#[tokio::test]
async fn real_signed_replacements_never_share_payload_or_signature_verdicts() {
  let signer = PrivateKeySigner::from_bytes(&[1; 32]).unwrap();
  let build = |n| EventTemplate {
    kind: 30003,
    tags: vec![tag("d", "bookmarks")],
    created_at: n,
    content: format!("version {n}"),
  };
  let old = signer.sign_event(build(1)).await.unwrap();
  let new = signer.sign_event(build(2)).await.unwrap();
  assert_ne!(old.id, new.id);
  assert_ne!(old.content, new.content);
  let store = EventStore::new();
  store.add(new.clone());
  let mut previous = CachedEvent::from(old);
  set_cached_value(
    &mut previous,
    ENCRYPTED_CONTENT_SYMBOL,
    "private".to_owned(),
  );
  mark_from_cache(&mut previous);
  assert_eq!(store.add_cached(previous.clone()), Some(new.clone()));
  let stored = store.get_cached_event(&new.id).unwrap();
  assert!(is_from_cache(&stored));
  assert!(get_cached_value::<String>(&stored, ENCRYPTED_CONTENT_SYMBOL).is_none());
  let mut rejected = invalid_signature(&previous);
  let verdict = verify_event(&rejected);
  assert!(!verdict);
  set_cached_value(&mut rejected, crate::helpers::VERIFIED_SYMBOL, verdict);
  assert_eq!(store.add_cached(rejected.clone()), Some(new.clone()));
  assert!(!store.has_event(&rejected.id));
  assert!(store.get_seen_relays(&new.id).is_empty());
  let asynchronous = AsyncEventStore::with_database(
    EventStoreOptions::default(),
    FakeDatabase::seeded(std::slice::from_ref(&new)),
  )
  .await
  .unwrap();
  assert_eq!(
    asynchronous.add_cached(rejected).await.unwrap(),
    Some(new.clone())
  );
  assert!(asynchronous.get_seen_relays(&new.id).is_empty());
  let still_valid = store.get_cached_event(&new.id).unwrap();
  assert!(get_cached_value::<bool>(&still_valid, crate::helpers::VERIFIED_SYMBOL).is_none());
  assert!(verify_event(&still_valid));
  let mut duplicate = CachedEvent::from(new.clone());
  set_cached_value(
    &mut duplicate,
    ENCRYPTED_CONTENT_SYMBOL,
    "current".to_owned(),
  );
  assert_eq!(store.add_cached(duplicate), Some(new.clone()));
  let merged = store.get_cached_event(&new.id).unwrap();
  assert_eq!(
    get_cached_value::<String>(&merged, ENCRYPTED_CONTENT_SYMBOL).unwrap(),
    "current"
  );
}

#[tokio::test]
async fn strict_rate_missing_provenance_and_unusable_evidence_always_check_signatures() {
  let event = signed_cached(9).await;
  for (raw, provenance, rate) in [
    (r#"{"version":1,"days":[[44,1000]]}"#, false, 0.1),
    (r#"{"version":1,"days":[[44,1000]]}"#, true, 1.0),
    (r#"{"version":1,"days":[[5,1000]]}"#, true, 0.1),
    ("broken", true, 0.1),
  ] {
    let storage = EvidenceStore::with_raw(raw);
    let verifier = OptimisticEventVerifier::build(
      OptimisticEventVerifierOptions {
        days_for_trust: 1,
        verified_events_for_trust: 1,
        verified_events_per_day: 1,
        minimum_verification_rate: rate,
        ..storage.options()
      },
      || 44 * EVIDENCE_DAY,
      || u32::MAX,
    )
    .unwrap();
    let (outcomes, _guard) = record(verifier.verifications());
    verifier.get_relay_state(RELAY);
    tokio::task::yield_now().await;
    assert_eq!(
      verifier.get_relay_state(RELAY).trust,
      if raw.contains("44") { 1.0 } else { 0.0 }
    );
    let bad = invalid_signature(&event);
    let bad = if provenance {
      bad
    } else {
      bad.into_event().into()
    };
    assert!(!verifier.verify_event(&bad));
    let outcome = &outcomes.lock()[0];
    assert_eq!(outcome.probability, 1.0);
    assert_eq!(outcome.result, VerificationResult::Invalid);
    assert!(outcome.signature_checked);
  }
}

#[test]
fn overriding_union_or_single_filter_selection_applies_to_every_projection() {
  struct Reverse(Arc<Mutex<Vec<Vec<Filter>>>>);
  impl EventMemoryQuery for Reverse {
    fn query<'a>(&self, memory: &'a EventMemory, filters: &[Filter]) -> Vec<&'a Event> {
      self.0.lock().push(filters.to_vec());
      let mut matches = memory.indexed_query(filters);
      matches.reverse();
      matches
    }
  }
  let calls = Arc::new(Mutex::new(Vec::new()));
  let mut memory = EventMemory::with_query(Reverse(calls.clone()));
  for event in [note(1), note(2), profile(3)] {
    memory.add(event);
  }
  let query = [kind(1)];
  assert_eq!(memory.get_by_filters(&query), [note(2), note(1)]);
  assert_eq!(
    memory
      .get_sync_pairs(&query)
      .iter()
      .map(|pair| pair.created_at)
      .collect::<Vec<_>>(),
    [2, 1]
  );
  assert_eq!(memory.get_timeline(&query), [note(2), note(1)]);
  assert_eq!(*calls.lock(), vec![query.to_vec(); 3]);
  memory.reset();
  assert!(memory.get_by_filters(&query).is_empty());
  assert_eq!(calls.lock().len(), 4);

  struct Repeat;
  impl EventMemoryQuery for Repeat {
    fn select<'a>(&self, memory: &'a EventMemory, filter: &Filter) -> Vec<&'a Event> {
      memory
        .indexed_query(std::slice::from_ref(filter))
        .into_iter()
        .flat_map(|event| [event, event])
        .collect()
    }
  }
  let mut memory = EventMemory::with_query(Repeat);
  memory.add(note(4));
  assert_eq!(memory.get_by_filters(&query), [note(4)]);
  assert_eq!(
    memory.get_sync_pairs(&query),
    [SyncPair {
      id: note(4).id,
      created_at: 4
    }]
  );

  struct Unmodified;
  impl EventMemoryQuery for Unmodified {}
  let mut memory = EventMemory::with_query(Unmodified);
  memory.add(note(4));
  assert_eq!(
    memory.get_by_filters(&[kind(1), Filter::default()]),
    [note(4)]
  );
}

#[test]
fn memory_retains_independent_coordinates_and_removes_only_the_selected_tie() {
  let mut memory = EventMemory::new();
  let pk = profile(1).pubkey;
  for event in [
    profile(2),
    profile(1),
    profile(3),
    address(4, "a"),
    address(5, "b"),
  ] {
    memory.add(event);
  }
  assert!(memory.has_replaceable(0, &pk, None));
  assert_eq!(memory.get_replaceable(0, &pk, None), Some(profile(3)));
  assert_eq!(
    memory.get_replaceable_history(0, &pk, None),
    [profile(3), profile(2), profile(1)]
  );
  for (n, id) in [(4, "a"), (5, "b")] {
    assert_eq!(
      memory.get_replaceable(30001, &pk, Some(id)),
      Some(address(n, id))
    );
  }
  memory.reset();
  let tie = |i| Event {
    created_at: 55,
    ..note(i)
  };
  for i in 1..=3 {
    memory.add(tie(i));
  }
  assert_eq!(memory.get_timeline(&[kind(1)]), [tie(3), tie(2), tie(1)]);
  assert!(memory.remove(&tie(2)));
  assert_eq!(memory.get_timeline(&[kind(1)]), [tie(3), tie(1)]);
  assert_eq!(memory.remove_by_filters(&[author(&tie(1))]), 2);
}

#[tokio::test]
async fn trusted_relay_sampling_skips_credit_but_still_rejects_an_invalid_signature() {
  let evidence = EvidenceStore::with_raw(r#"{"version":1,"days":[[44,1000]]}"#);
  let verifier = OptimisticEventVerifier::build(
    OptimisticEventVerifierOptions {
      days_for_trust: 1,
      verified_events_for_trust: 1,
      verified_events_per_day: 1,
      ..evidence.options()
    },
    || 44 * EVIDENCE_DAY,
    || u32::MAX,
  )
  .unwrap();
  let (outcomes, _guard) = record(verifier.verifications());
  let first = signed_cached(1).await;
  let later = signed_cached(2).await;
  assert!(verifier.verify_event(&first));
  assert_eq!(outcomes.lock()[0].result, VerificationResult::Verified);
  assert_eq!(outcomes.lock()[0].probability, 1.0);
  tokio::task::yield_now().await;
  assert_eq!(verifier.get_relay_state(RELAY).trust, 1.0);
  assert!(verifier.verify_event(&later));
  assert!(verifier.verify_event(&later));
  for outcome in &outcomes.lock()[1..3] {
    assert_eq!(outcome.result, VerificationResult::Skipped);
    assert!(outcome.signature_checked);
    assert_eq!(outcome.probability, 0.1);
  }
  assert!(get_cached_value::<bool>(&later, crate::helpers::VERIFIED_SYMBOL).is_none());
  assert_eq!(evidence.writes.load(Ordering::Acquire), 0);
  let bad = invalid_signature(&later);
  assert!(!verifier.verify_event(&bad));
  assert_eq!(outcomes.lock()[3].result, VerificationResult::Invalid);
  assert_eq!(outcomes.lock()[3].probability, 0.1);
  assert!(outcomes.lock()[3].signature_checked);
  let mut changed = CachedEvent::from(Event {
    content: "tampered".into(),
    ..(*later).clone()
  });
  add_seen_relay(&mut changed, RELAY);
  assert!(!verifier.verify_event(&changed));
  assert_eq!(
    verifier.get_relay_state(RELAY).verification_probability,
    1.0
  );
  assert!(!verifier.verify_event(&bad));
  assert_eq!(outcomes.lock().last().unwrap().probability, 1.0);
}

#[test]
fn unknown_touches_and_updates_without_relay_metadata_do_not_create_index_entries() {
  let mut memory = EventMemory::new();
  memory.touch(&note(1));
  assert!(memory.peek_cached_mut(&note(1).id).is_none());
  assert!(memory.events().next().is_none());
  let store = EventStore::with_options(trusted());
  store.add(note(2));
  let mut cached = store.get_cached_event(&note(2).id).unwrap();
  mark_from_cache(&mut cached);
  assert!(store.update_cached_event(cached));
  assert!(store.get_seen_relays(&note(2).id).is_empty());
  assert!(is_from_cache(&store.get_cached_event(&note(2).id).unwrap()));
}

#[tokio::test]
async fn asynchronous_rumor_reads_and_writes_preserve_database_errors() {
  let db = FakeDatabase::default();
  let store = AsyncRumorStore::with_database(trusted(), db.clone())
    .await
    .unwrap();
  db.fail_reads.store(true, Ordering::Release);
  let p = typed(profile(2));
  assert!(store.get_rumor(&p.id).await.is_err());
  assert!(
    store
      .get_replaceable_rumor(0, &p.pubkey, None)
      .await
      .is_err()
  );
  assert!(store.add_rumor(p).await.is_err());
}

#[test]
fn invalid_versions_have_no_fallback_when_retaining_history() {
  let store = EventStore::with_options(EventStoreOptions {
    keep_old_versions: true,
    ..trusted()
  });
  store.add(profile(8));
  store.set_verify_event(Some(Arc::new(|_| false)));
  assert_eq!(store.add(profile(1)), None);
  assert_eq!(
    store.get_replaceable_history(0, &note(1).pubkey, None),
    [profile(8)]
  );
}

#[test]
fn async_loader_reports_a_missing_runtime_without_losing_the_subscription() {
  let store = EventStore::with_options(trusted());
  let (errors, _guard) = record(store.errors());
  store.set_async_event_loader(|pointer| {
    std::future::ready(pointer.matches(&note(2)).then(|| note(2)))
  });
  let (seen, _listener) = record(store.event(&note(1).id));
  assert!(matches!(
    errors.lock().as_slice(),
    [StoreError::LoaderRuntime]
  ));
  assert_eq!(*seen.lock(), [None]);
  store.add(note(1));
  assert_eq!(*seen.lock(), [None, Some(note(1))]);

  // A later consumer in a runtime can still use the same registered loader.
  tokio::runtime::Builder::new_current_thread()
    .enable_time()
    .build()
    .unwrap()
    .block_on(async {
      let mut stream = rx::bounded(store.event(&note(2).id), Capacity::new(2).unwrap());
      assert_eq!(stream.next().await, Some(Ok(None)));
      assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), stream.next())
          .await
          .unwrap(),
        Some(Ok(Some(note(2))))
      );
    });
  assert_eq!(errors.lock().len(), 1);
}

#[tokio::test]
async fn future_loader_is_lazy_skips_absence_and_cancels_with_its_last_listener() {
  let store = EventStore::with_options(trusted());
  let calls = Arc::new(AtomicUsize::new(0));
  let observed = calls.clone();
  store.set_async_event_loader(move |pointer| {
    observed.fetch_add(1, Ordering::AcqRel);
    async move { pointer.matches(&note(1)).then(|| note(1)) }
  });
  let model = store.event(&note(1).id);
  assert_eq!(calls.load(Ordering::Acquire), 0);
  let mut stream = rx::bounded(model, Capacity::new(2).unwrap());
  assert_eq!(stream.next().await, Some(Ok(None)));
  assert_eq!(
    tokio::time::timeout(Duration::from_secs(2), stream.next())
      .await
      .unwrap(),
    Some(Ok(Some(note(1))))
  );
  assert_eq!(store.get_event(&note(1).id), Some(note(1)));
  let (absent, _guard) = record(store.event(&note(2).id));
  tokio::task::yield_now().await;
  assert_eq!(calls.load(Ordering::Acquire), 2);
  assert_eq!(*absent.lock(), [None]);
  let (mut sender, receiver) = tokio::sync::oneshot::channel::<Event>();
  let receiver = Mutex::new(Some(receiver));
  store.set_async_event_loader(move |_| {
    let receiver = receiver.lock().take().unwrap();
    async move { receiver.await.ok() }
  });
  let (_, listening) = record(store.event(&note(3).id));
  tokio::task::yield_now().await;
  assert!(!sender.is_closed());
  drop(listening);
  tokio::time::timeout(Duration::from_secs(2), sender.closed())
    .await
    .unwrap();
  assert!(!store.has_event(&note(3).id));
}

#[test]
fn store_reads_follow_the_pinned_lru_trace_without_touching_losing_versions() {
  let store = EventStore::with_options(trusted());
  for event in [profile(3), note(2), note(4), profile(1)] {
    store.add(event);
  }
  let initial = [profile(3), note(2), note(4)];
  assert_eq!(store.unclaimed(), initial);
  assert!(store.has_by_pointer(&EventLookup::Event(EventPointer::from(note(2).id))));
  assert_eq!(store.get_sync_pairs(&[kind(1)]).len(), 2);
  assert_eq!(store.unclaimed(), initial);
  assert_eq!(store.get_by_filters(&[kind(0)]), [profile(3)]);
  assert_eq!(store.unclaimed(), [note(2), note(4), profile(3)]);
  assert_eq!(store.get_timeline(&[kind(1)]), [note(4), note(2)]);
  assert_eq!(store.unclaimed(), [profile(3), note(4), note(2)]);
  store.add(profile(1));
  assert_eq!(store.unclaimed(), [profile(3), note(4), note(2)]);
  store.add(note(4));
  assert_eq!(store.unclaimed(), initial);
  assert_eq!(store.prune(Some(1)), 1);
  assert_eq!(store.unclaimed(), [note(2), note(4)]);
}

#[tokio::test]
async fn existence_probes_leave_persisted_rows_cold_until_requested() {
  let first = address(1, "key");
  let db = FakeDatabase::seeded(std::slice::from_ref(&first));
  let id = EventLookup::Event(EventPointer::from(first.id.clone()));
  let coordinate = EventLookup::Address(AddressPointer {
    kind: first.kind,
    pubkey: first.pubkey.clone(),
    identifier: "key".into(),
    ..Default::default()
  });
  let store = EventStore::with_database(trusted(), db.clone()).unwrap();
  let asynchronous = AsyncEventStore::with_database(trusted(), db.clone())
    .await
    .unwrap();
  for pointer in [&id, &coordinate] {
    assert!(store.has_by_pointer(pointer));
    assert!(asynchronous.has_by_pointer(pointer).await.unwrap());
  }
  assert_eq!(store.size(), 0);
  assert_eq!(asynchronous.size(), 0);
  assert_eq!(
    store.get_replaceable(first.kind, &first.pubkey, Some("key")),
    Some(first.clone())
  );
  assert_eq!(store.prune(None), 1);
  assert_eq!(
    store.get_cached_event(&first.id).unwrap().into_event(),
    first
  );
  assert_eq!(
    asynchronous.get_event(&first.id).await.unwrap(),
    Some(first.clone())
  );
  db.fail_reads.store(true, Ordering::Release);
  for pointer in [&id, &coordinate] {
    assert!(asynchronous.has_by_pointer(pointer).await.unwrap());
    assert!(store.has_by_pointer(pointer));
  }
  let synchronous_view = AsyncEventStore::from(store);
  assert!(synchronous_view.has_event("missing").await.is_err());
  assert!(
    synchronous_view
      .has_replaceable(0, "missing", None)
      .await
      .is_err()
  );
}

#[test]
fn update_accepts_new_rows_without_an_insert_and_preserves_authoritative_versions() {
  let db = FakeDatabase::seeded(&[note(1)]);
  let store = EventStore::with_database(trusted(), db.clone()).unwrap();
  let (inserts, _insert) = record(store.inserts());
  let (updates, _update) = record(store.updates());
  let (removals, _remove) = record(store.removals());
  assert!(store.update(note(1)));
  assert!(store.update(profile(2)));
  assert!(store.update(profile(3)));
  assert!(!store.update(profile(2)));
  assert!(!store.update(deletion(7, vec![tag("e", &note(1).id)])));
  assert_eq!(store.get_event(&note(1).id), Some(note(1)));
  assert_eq!(store.get_event(&profile(3).id), Some(profile(3)));
  assert!(store.get_event(&profile(2).id).is_none());
  assert!(inserts.lock().is_empty());
  assert_eq!(*updates.lock(), [note(1), profile(2), profile(3)]);
  assert_eq!(*removals.lock(), [profile(2)]);
  assert_eq!(db.data.lock().size(), 2);
  db.fail_reads.store(true, Ordering::Release);
  assert!(store.try_update(note(4)).is_err());
  assert!(!EventStore::new().update(note(1)));
}

#[tokio::test]
async fn async_update_checks_storage_and_disposal_before_publishing() {
  let db = FakeDatabase::seeded(&[profile(3)]);
  let store = AsyncEventStore::with_database(trusted(), db.clone())
    .await
    .unwrap();
  let (updates, _guard) = record(store.updates());
  assert!(store.update(profile(3)).await.unwrap());
  assert!(!store.update(profile(1)).await.unwrap());
  db.fail_writes.store(true, Ordering::Release);
  assert!(store.update(note(4)).await.is_err());
  assert!(!store.has_event(&note(4).id).await.unwrap());
  db.pause_read.store(true, Ordering::Release);
  let writer = store.clone();
  let update = tokio::spawn(async move { writer.update(profile(3)).await });
  db.admitted.notified().await;
  store.dispose();
  db.resume.notify_one();
  assert!(!update.await.unwrap().unwrap());
  assert_eq!(*updates.lock(), [profile(3)]);
  let verified = AsyncEventStore::with_database(EventStoreOptions::default(), db)
    .await
    .unwrap();
  assert!(!verified.update(note(1)).await.unwrap());
}

#[test]
fn ordered_query_trace_matches_pinned_applesauce_after_id_touches_and_cold_tag_lookups() {
  let mut memory = EventMemory::new();
  for id in 1..=9 {
    let even = id % 2 == 0;
    let reaction = id % 3 == 0;
    let mut tags = vec![
      tag("t", if even { "a" } else { "b" }),
      tag("p", if reaction { "p" } else { "q" }),
    ];
    if id % 4 == 0 {
      tags.push(tag("t", "c"));
    }
    memory.add(Event {
      id: id.to_string(),
      kind: if reaction { 7 } else { 1 },
      pubkey: if even { "b" } else { "a" }.to_owned(),
      created_at: id % 4,
      tags,
      ..note(id)
    });
  }
  // With one-digit ids the ordered event and pair projections fit in one
  // column. Read all three in order, as in the trace from Applesauce 040025bb.
  for (filters, ordered, timeline) in [
    (r#"[{}]"#, "123456789", "736295184"),
    (r#"[{"kinds":[1]}]"#, "124578", "725184"),
    (r#"[{"ids":["8","2","8"]}]"#, "82", "28"),
    (r#"[{}]"#, "134567928", "736295184"),
    (r##"[{"#t":["a"]}]"##, "4628", "6284"),
    (
      r##"[{"#t":["b","a"],"kinds":[7,1]}]"##,
      "736295184",
      "736295184",
    ),
    (r##"[{"#t":["b","a"],"limit":4}]"##, "7362", "7362"),
    (r##"[{"#t":["a","c"],"&t":["a"]}]"##, "48", "84"),
    (r#"[{"until":1,"kinds":[1],"authors":["b"]}]"#, "48", "84"),
    (
      r#"[{"authors":["a"]},{"ids":["1","2","3"]}]"#,
      "135792",
      "732951",
    ),
    (
      r#"[{"ids":["9","1","2"]},{"authors":["a"],"limit":1}]"#,
      "9123",
      "3291",
    ),
    (r#"[{}]"#, "456783912", "736295184"),
  ] {
    let filters = serde_json::from_str::<Vec<Filter>>(filters).unwrap();
    assert_eq!(
      event_ids(&memory.get_by_filters(&filters)).concat(),
      ordered
    );
    assert_eq!(
      memory
        .get_sync_pairs(&filters)
        .into_iter()
        .map(|p| p.id)
        .collect::<String>(),
      ordered
    );
    assert_eq!(event_ids(&memory.get_timeline(&filters)).concat(), timeline);
  }
}
