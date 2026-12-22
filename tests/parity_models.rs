use std::{
  collections::{BTreeMap, BTreeSet},
  sync::mpsc::{Receiver, sync_channel},
};

use futures_util::{FutureExt, StreamExt};
use rustic_applesauce::{
  AsyncEventStore, Event, Filter, RumorStore,
  core::{
    EventStore, ObservableExt, Rx,
    helpers::{
      AddressPointer, EncryptionMethod, EncryptionRegistry, ProfilePointer, get_event_hash,
      lock_hidden_tags, set_hidden_tags_cache,
    },
    models::*,
  },
  rx::{Subscription, bounded},
  sqlite::AsyncSqliteEventDatabase,
  store::{EventStoreOptions, TimelineOptions},
  streams::Capacity,
};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Deserialize)]
struct Trace {
  core_exports: Vec<String>,
  common_exports: Vec<String>,
  models: BTreeSet<String>,
  inputs: Inputs,
  results: BTreeMap<String, Vec<Value>>,
  pointers: Pointers,
}

#[derive(Deserialize)]
struct Pointers {
  events: Vec<Event>,
  changes: Vec<PointerChange>,
  results: BTreeMap<String, Vec<Value>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum PointerChange {
  Add(usize),
  Remove(usize),
}

#[derive(Deserialize)]
struct Inputs {
  initial: Event,
  steps: Vec<Event>,
  hidden: Vec<Vec<String>>,
}

struct Probe {
  _subscription: Subscription,
  values: Receiver<Value>,
}

fn watch<T: Send + 'static>(source: Rx<T>, select: fn(T) -> Value) -> Probe {
  let (tx, values) = sync_channel(32);
  let sub = source.subscribe_with_callback(move |value| tx.try_send(select(value)).unwrap(), drop);
  Probe {
    _subscription: sub,
    values,
  }
}

fn id(value: Option<Event>) -> Value {
  json!(value.map(|event| event.id))
}

#[tokio::test]
async fn empty_selector_models_ignore_stored_and_live_events_in_all_three_stores() {
  let db = AsyncSqliteEventDatabase::new().await.unwrap();
  let asynchronous = AsyncEventStore::with_database(
    EventStoreOptions {
      verify_event: None,
      ..Default::default()
    },
    db,
  )
  .await
  .unwrap();
  for (store, unsigned) in [
    (EventStore::unverified(), false),
    (EventStore::from(asynchronous), false),
    ((*RumorStore::new()).clone(), true),
  ] {
    let make_event = |created_at| {
      let mut event = Event {
        id: String::new(),
        pubkey: "11".repeat(32),
        created_at,
        kind: 1,
        tags: vec![vec!["t".into(), "meme".into()]],
        content: String::new(),
        sig: if unsigned {
          String::new()
        } else {
          "00".repeat(64)
        },
      };
      event.id = get_event_hash(&event);
      event
    };
    let writer = AsyncEventStore::from(store.clone());
    let existing = make_event(1);
    let inserted = make_event(2);
    assert_eq!(
      writer.add(existing.clone()).await.unwrap(),
      Some(existing.clone())
    );
    let tag = |values| {
      [Filter {
        tags: [("#t".to_owned(), values)].into(),
        ..Default::default()
      }]
    };
    let impossible = tag(vec![]);
    let valid = tag(vec!["meme".into()]);
    let options = TimelineOptions {
      batch_window: None,
      ..Default::default()
    };
    let capacity = Capacity::new(4).unwrap();
    let mut empty = bounded(timeline_model(&store, &impossible, options), capacity);
    let mut ignored = bounded(filters_model(&store, &impossible, false), capacity);
    let mut matched = bounded(filters_model(&store, &valid, false), capacity);
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
      assert!(ignored.next().now_or_never().is_none());
      assert_eq!(empty.next().await, Some(Ok(vec![])));
      assert_eq!(matched.next().await, Some(Ok(existing)));
      assert!(ignored.next().now_or_never().is_none());
      assert_eq!(
        writer.add(inserted.clone()).await.unwrap(),
        Some(inserted.clone())
      );
      assert_eq!(matched.next().await, Some(Ok(inserted)));
      store.dispose();
      assert_eq!(ignored.next().await, None);
      assert_eq!(empty.next().await, None);
    })
    .await
    .expect("snapshot and completion must reach each model");
  }
}

fn people(pointers: Vec<ProfilePointer>) -> Value {
  json!(
    pointers
      .into_iter()
      .map(|p| (p.pubkey, p.relays))
      .collect::<Vec<_>>()
  )
}

#[test]
fn all_core_models_follow_the_pinned_applesauce_trace_and_forget_relocked_contacts() {
  let trace: Trace = serde_json::from_str(include_str!("parity/models.json")).unwrap();
  let Inputs {
    initial,
    steps,
    hidden,
  } = trace.inputs;
  let store = EventStore::unverified();
  let author = initial.pubkey.clone();
  let contact_id = steps[6].id.clone();
  let filters = [Filter {
    kinds: Some(vec![1]),
    ..Default::default()
  }];
  let mut outbox = OutboxModelOptions::new(2);
  outbox.blacklist = Some(vec!["wss://blocked.example.com/".to_owned()].into());
  assert_eq!(get_event_hash(&initial), initial.id);
  store.add(initial).unwrap();

  let models = [
    (
      "EventModel",
      watch(event_model(&store, steps[0].id.as_str()), id),
    ),
    (
      "FiltersModel",
      watch(filters_model(&store, &filters, false), |v| json!(v.id)),
    ),
    (
      "FiltersModel:live",
      watch(filters_model(&store, &filters, true), |v| json!(v.id)),
    ),
    (
      "ReplaceableModel",
      watch(
        replaceable_model(
          &store,
          &AddressPointer {
            pubkey: author.clone(),
            kind: 0,
            ..Default::default()
          },
        ),
        id,
      ),
    ),
    (
      "TimelineModel",
      watch(
        timeline_model(
          &store,
          &[Filter {
            kinds: Some(vec![0, 1]),
            ..Default::default()
          }],
          TimelineOptions {
            batch_window: None,
            ..Default::default()
          },
        ),
        |events| json!(events.into_iter().map(|e| e.id).collect::<Vec<_>>()),
      ),
    ),
    (
      "ProfileModel",
      watch(profile_model(&store, &author), |v| json!(v)),
    ),
    (
      "ContactsModel",
      watch(contacts_model(&store, &author), people),
    ),
    (
      "PublicContactsModel",
      watch(public_contacts_model(&store, &author), |v| {
        json!(v.map(people))
      }),
    ),
    (
      "HiddenContactsModel",
      watch(hidden_contacts_model(&store, &author), |v| match v {
        Some(Some(contacts)) => people(contacts),
        Some(None) => json!("locked"),
        None => Value::Null,
      }),
    ),
    (
      "EncryptedContentModel",
      watch(encrypted_content_model(&store, contact_id.as_str()), |v| {
        json!(v)
      }),
    ),
    (
      "MailboxesModel",
      watch(mailboxes_model(&store, &steps[7].pubkey), |v| {
        json!(v.map(|boxes| json!({"inboxes":boxes.inboxes,"outboxes":boxes.outboxes})))
      }),
    ),
    (
      "OutboxModel",
      watch(outbox_model(&store, &author, outbox), people),
    ),
  ];
  assert_eq!(
    models
      .iter()
      .map(|(name, _)| name.split(':').next().unwrap().to_string())
      .collect::<BTreeSet<_>>(),
    trace.models,
  );
  for event in &steps {
    assert_eq!(get_event_hash(event), event.id);
    store.add(event.clone());
  }
  let mut cached = store.get_cached_event(&contact_id).unwrap();
  let mut registry = EncryptionRegistry::default();
  registry.set_hidden_tags_encryption_method(3, EncryptionMethod::Nip04);
  registry.apply(&mut cached);
  set_hidden_tags_cache(&mut cached, hidden).unwrap();
  lock_hidden_tags(&mut cached);
  store.remove(&steps[0].id);
  store.remove(&steps[5].id);
  assert_eq!(models.len(), trace.results.len());
  for (name, probe) in models {
    let actual: Vec<_> = probe.values.try_iter().collect();
    let expected = &trace.results[name];
    match name {
      // The pinned JS helper keeps its derived private contact cache after
      // relocking. Only this last emission differs. Rust erases that cache.
      "ContactsModel" | "HiddenContactsModel" | "OutboxModel" => {
        let (stale, earlier) = expected.split_last().unwrap();
        assert_eq!(Some(stale), earlier.last(), "{name}");
        let (locked, rest) = actual.split_last().unwrap();
        assert_eq!(rest, earlier, "{name}");
        assert_eq!(locked, &earlier[earlier.len() - 2], "{name}");
        assert_ne!(locked, stale, "{name}");
      }
      _ => assert_eq!(&actual, expected, "{name}"),
    }
  }
  store.dispose();
}

#[test]
fn pointer_models_match_the_pinned_reinsertion_and_address_history_traces() {
  use rustic_applesauce::store::EventStoreOptions;

  let trace: Trace = serde_json::from_str(include_str!("parity/models.json")).unwrap();
  let Pointers {
    events,
    changes,
    results,
  } = trace.pointers;
  let store = EventStore::with_options(EventStoreOptions {
    keep_old_versions: true,
    verify_event: None,
    model_keep_warm: std::time::Duration::ZERO,
    ..Default::default()
  });
  let author = &events[0].pubkey;
  let routes = [
    ("id", watch(store.event(&events[0].id), id)),
    ("profile", watch(store.replaceable(0, author, None), id)),
    ("any", watch(store.replaceable(30001, author, None), id)),
    (
      "empty",
      watch(store.replaceable(30001, author, Some("")), id),
    ),
    (
      "first",
      watch(store.replaceable(30001, author, Some("first")), id),
    ),
    (
      "second",
      watch(store.replaceable(30001, author, Some("second")), id),
    ),
  ];
  assert_eq!(routes.len(), results.len());
  for change in changes {
    match change {
      PointerChange::Add(i) => {
        let event = &events[i];
        assert_eq!(get_event_hash(event), event.id);
        store.add(event.clone()).unwrap();
      }
      PointerChange::Remove(i) => assert!(store.remove(&events[i].id)),
    }
  }
  for (name, route) in routes {
    assert_eq!(
      route.values.try_iter().collect::<Vec<_>>(),
      results[name],
      "{name}"
    );
  }
  assert!(store.models().is_empty());
  for event in &events {
    assert!(!store.is_claimed(event));
  }
  store.dispose();
}

#[tokio::test]
async fn the_public_core_promise_factory_resolves_each_waiter() {
  use rustic_applesauce::core::promise::{Deferred, create_defer};
  let value: Deferred<usize> = create_defer();
  let first = value.clone();
  let second = value.clone();
  assert!(value.resolve(17));
  assert_eq!(tokio::join!(first, second), (Ok(17), Ok(17)));
}

// Resolve the concrete public paths as a downstream crate, including namespace
// exports. A string-only comparison would miss a private import or broken alias.
macro_rules! package_exports {
  ($package:ident, $exports:ident, $test:ident, $($rust:ident => $js:literal),+ $(,)?) => {
    pub mod $exports {
      pub use rustic_applesauce::$package::{$($rust),+};
    }

    #[test]
    fn $test() {
      let trace: Trace = serde_json::from_str(include_str!("parity/models.json")).unwrap();
      assert_eq!(trace.$exports, [$($js),+]);
    }
  };
}

package_exports! {
  common, common_exports, public_common_names_match_the_pinned_package_exports,
  casts => "Casts",
  factories => "Factories",
  helpers => "Helpers",
  models => "Models",
  observable => "Observable",
  operations => "Operations",
}

package_exports! {
  core, core_exports, public_core_names_match_the_pinned_package_exports,
  AsyncDeleteManager => "AsyncDeleteManager",
  AsyncEventStore => "AsyncEventStore",
  AsyncRumorStore => "AsyncRumorStore",
  BehaviorSubject => "BehaviorSubject",
  CASTS_SYMBOL => "CASTS_SYMBOL",
  CAST_FAILURES_SYMBOL => "CAST_FAILURES_SYMBOL",
  CAST_REF_SYMBOL => "CAST_REF_SYMBOL",
  DeleteFactory => "DeleteFactory",
  DeleteManager => "DeleteManager",
  EventCast => "EventCast",
  EventFactory => "EventFactory",
  EventMemory => "EventMemory",
  EventModels => "EventModels",
  EventStore => "EventStore",
  ExpirationManager => "ExpirationManager",
  factories => "Factories",
  helpers => "Helpers",
  MailboxesFactory => "MailboxesFactory",
  models => "Models",
  Observable => "Observable",
  operations => "Operations",
  OptimisticEventVerifier => "OptimisticEventVerifier",
  ProfileFactory => "ProfileFactory",
  PubkeyCast => "PubkeyCast",
  ReplaySubject => "ReplaySubject",
  RumorStore => "RumorStore",
  Subject => "Subject",
  TimeoutError => "TimeoutError",
  User => "User",
  blank_event_template => "blankEventTemplate",
  cast_event => "castEvent",
  cast_pubkey => "castPubkey",
  cast_user => "castUser",
  catch_error_inline => "catchErrorInline",
  chainable => "chainable",
  combine_latest => "combineLatest",
  combine_latest_by => "combineLatestBy",
  combine_latest_by_index => "combineLatestByIndex",
  combine_latest_by_key => "combineLatestByKey",
  combine_latest_by_value => "combineLatestByValue",
  defined => "defined",
  disable_logger_colors => "disableLoggerColors",
  disable_logger_namespaces => "disableLoggerNamespaces",
  enable_logger_colors => "enableLoggerColors",
  enable_logger_namespaces => "enableLoggerNamespaces",
  filter_duplicate_events => "filterDuplicateEvents",
  filter_optimal_relays => "filterOptimalRelays",
  first_value_from => "firstValueFrom",
  get_logger_namespaces => "getLoggerNamespaces",
  get_logger_sink => "getLoggerSink",
  get_observable_value => "getObservableValue",
  ignore_blacklisted_relays => "ignoreBlacklistedRelays",
  include_fallback_relays => "includeFallbackRelays",
  include_mailboxes => "includeMailboxes",
  is_logger_colors_enabled => "isLoggerColorsEnabled",
  is_logger_namespace_enabled => "isLoggerNamespaceEnabled",
  last_value_from => "lastValueFrom",
  logger => "logger",
  map_events_to_store => "mapEventsToStore",
  map_events_to_timeline => "mapEventsToTimeline",
  merge => "merge",
  perform_cast => "performCast",
  restore_encrypted_content_from_cache => "restoreEncryptedContentFromCache",
  set_logger_sink => "setLoggerSink",
  simple_timeout => "simpleTimeout",
  timeout_with_ignore => "timeoutWithIgnore",
  to_event_template => "toEventTemplate",
  watch_event_updates => "watchEventUpdates",
  watch_events_updates => "watchEventsUpdates",
  watch_timeline_updates => "watchTimelineUpdates",
  with_immediate_value_or_default => "withImmediateValueOrDefault",
}
