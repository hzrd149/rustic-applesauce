use super::*;
use crate::store::{AsyncEventDatabase, AsyncEventStore, AsyncEventStoreOptions};

const HINT: &str = "wss://hint.test/";
const EXTRA: &str = "wss://extra.test/";
const LOOKUP: &str = "wss://lookup.test/";

fn profile(author: &str) -> Event {
  addressed(&address(0, author, None), author, 1)
}

fn hinted(author: &str, url: &str) -> LoadableAddressPointer {
  LoadableAddressPointer {
    relays: vec![url.to_owned()],
    ..address(0, author, None)
  }
}

#[test]
fn address_filter_grouping_preserves_commas_quotes_empty_and_shared_identifiers() {
  for (left, right) in [
    (&["x,y"][..], &["x", "y"][..]),
    (&[",x"], &["", "x"]),
    (
      &["https://example.com/x,https://example.com/y"],
      &["https://example.com/x", "https://example.com/y"],
    ),
    (&["x", "y"], &["x", "y"]),
    (&[r#"x","y"#], &["x", "y"]),
  ] {
    let mut pointers = Vec::new();
    let mut expected = Vec::new();
    for (author, ids) in [("a".repeat(64), left), ("b".repeat(64), right)] {
      for id in ids {
        pointers.push(address(30000, &author, Some(id)));
        expected.push((30000, author.clone(), id.to_string()));
      }
    }
    let filters = crate::loaders::helpers::create_filters_from_address_pointers(&pointers);
    assert_eq!(filters.len(), if left == right { 1 } else { 2 });
    let mut actual = Vec::new();
    for filter in filters {
      for kind in filter.kinds.unwrap() {
        for author in filter.authors.as_ref().unwrap() {
          for id in &filter.tags["#d"] {
            actual.push((kind, author.clone(), id.clone()));
          }
        }
      }
    }
    actual.sort();
    expected.sort();
    assert_eq!(actual, expected);
  }
}

#[tokio::test(start_paused = true)]
async fn address_batches_forward_inputs_and_complete_consumers_by_request() {
  let (tx, mut requests) = tokio::sync::mpsc::channel(3);
  let loader = batch_loader(
    BatchLoaderOptions::default(),
    move |items: Vec<LoadableAddressPointer>| {
      let source = Subject::<Event, LoaderError>::shared();
      tx.try_send((items, source.clone())).unwrap();
      source.into_cloneable_boxed()
    },
    |_, _| true,
    None,
  );
  let a = address(0, "alice", None);
  let b = address(3, "alice", None);
  let first = open(loader.load(a.clone()));
  let second = open(loader.load(b.clone()));
  let (items, both) = requests.recv().await.unwrap();
  assert_eq!(items, [a.clone(), b.clone()]);
  both.on_termination(Termination::Completed);
  assert!(first.collect::<Vec<_>>().await.is_empty());
  assert!(second.collect::<Vec<_>>().await.is_empty());
  let mut first = open(loader.load(a.clone()));
  let (items, one) = requests.recv().await.unwrap();
  assert_eq!(items, [a]);
  let mut second = open(loader.load(b.clone()));
  let (items, two) = requests.recv().await.unwrap();
  assert_eq!(items, [b]);
  one.on_termination(Termination::Completed);
  assert_eq!(first.next().await, None);
  assert!(futures_util::FutureExt::now_or_never(second.next()).is_none());
  two.on_termination(Termination::Completed);
  assert_eq!(second.next().await, None);
}

#[tokio::test(start_paused = true)]
async fn address_hints_remain_scoped_and_a_failed_hint_does_not_cancel_its_peers() {
  let calls = Arc::new(Mutex::new(Vec::new()));
  let log = calls.clone();
  let pool = wrap_upstream_pool(move |urls: Vec<String>, filters: Vec<Filter>| {
    assert_eq!(urls.len(), 1);
    let response = match urls[0].as_str() {
      HINT => values(vec![profile("alice")]),
      EXTRA => rx::throw_error(LoaderError::Request("closed".into())),
      LOOKUP => never(),
      _ => unreachable!(),
    };
    log
      .lock()
      .push((urls[0].clone(), filters[0].authors.clone().unwrap()));
    response
  });
  let hints = relay_hints_address_pointers_loader(pool.clone());
  let bare = address(3, "carol", None);
  let input = vec![hinted("alice", HINT), hinted("bob", EXTRA), bare.clone()];
  assert_eq!(collect(hints(input)).await, [profile("alice")]);
  assert_eq!(
    *calls.lock(),
    [
      (HINT.to_owned(), vec!["alice".to_owned()]),
      (EXTRA.to_owned(), vec!["bob".to_owned()])
    ]
  );
  assert!(collect(hints(vec![bare.clone()])).await.is_empty());
  let empty = relays_address_pointers_loader(pool, Vec::<String>::new(), None);
  assert!(collect(empty(vec![bare])).await.is_empty());
  assert_eq!(calls.lock().len(), 2);
  let blocked = address_pointer_loading_sequence(vec![
    hints,
    Arc::new(|_| panic!("dead hint has yet to complete")),
  ]);
  let mut stream = open(blocked(vec![hinted("alice", LOOKUP)]));
  assert!(
    tokio::time::timeout(Duration::from_secs(60), stream.next())
      .await
      .is_err()
  );
  assert_eq!(calls.lock().len(), 3);
}

#[tokio::test]
async fn address_sequence_skips_absent_and_failed_stages_and_keeps_partial_matches() {
  let a = address(0, "alice", None);
  let b = address(0, "bob", None);
  let note = event("unrelated", 2);
  for first in [Vec::new(), vec![note], vec![profile("alice")]] {
    let rows = first.clone();
    let stage: AddressPointersLoader = Arc::new(move |_| {
      let rows = rows.clone();
      rx::try_cold(move || {
        stream::iter(
          rows
            .clone()
            .into_iter()
            .map(Ok)
            .chain([Err(LoaderError::Timeout)]),
        )
      })
    });
    let second: AddressPointersLoader = Arc::new({
      let expected = if first.first() == Some(&profile("alice")) {
        vec![b.clone()]
      } else {
        vec![a.clone(), b.clone()]
      };
      move |pending| {
        assert_eq!(pending, expected);
        values(vec![profile("bob")])
      }
    });
    let stages = [None, Some(stage), Some(second)]
      .into_iter()
      .flatten()
      .collect();
    let seq = address_pointer_loading_sequence(stages);
    let mut expected = first;
    expected.push(profile("bob"));
    assert_eq!(collect(seq(vec![a.clone(), b.clone()])).await, expected);
  }
  let seq = address_pointer_loading_sequence(vec![
    Arc::new(|_| values(vec![profile("alice")])),
    Arc::new(|_| panic!("satisfied address should skip the remaining stages")),
  ]);
  assert_eq!(collect(seq(vec![a])).await, [profile("alice")]);
}

#[tokio::test(start_paused = true)]
async fn addresses_consult_cache_then_hints_then_extra_then_lookup_for_unresolved_keys() {
  let calls = Arc::new(Mutex::new(Vec::new()));
  let log = calls.clone();
  let pool = move |urls: Vec<String>, filters: Vec<Filter>| {
    log.lock().push((urls[0].clone(), filters));
    match urls[0].as_str() {
      HINT => values(vec![profile("alice")]),
      EXTRA => values(vec![profile("bob")]),
      LOOKUP => values(vec![profile("carol")]),
      _ => unreachable!(),
    }
  };
  let loader = create_address_loader(
    pool,
    AddressLoaderOptions {
      cache_request: Some(cache_request(|_| vec![profile("cached")])),
      extra_relays: vec![EXTRA.to_owned()].into(),
      lookup_relays: vec![LOOKUP.to_owned()].into(),
      ..Default::default()
    },
  );
  assert_eq!(
    collect(loader.load(hinted("cached", HINT))).await,
    [profile("cached")]
  );
  assert!(calls.lock().is_empty());
  assert_eq!(
    collect(loader.load(hinted("alice", HINT))).await,
    [profile("alice")]
  );
  assert_eq!(calls.lock().len(), 1);
  let a = open(loader.load(hinted("alice", HINT)));
  let b = open(loader.load(address(0, "bob", None)));
  let c = open(loader.load(address(0, "carol", None)));
  assert_eq!(a.collect::<Vec<_>>().await, [Ok(profile("alice"))]);
  assert_eq!(b.collect::<Vec<_>>().await, [Ok(profile("bob"))]);
  assert_eq!(c.collect::<Vec<_>>().await, [Ok(profile("carol"))]);
  let calls = calls.lock();
  assert_eq!(
    calls
      .iter()
      .map(|(url, _)| url.as_str())
      .collect::<Vec<_>>(),
    [HINT, HINT, EXTRA, EXTRA, LOOKUP]
  );
  assert_eq!(calls[2].1[0].authors.as_ref().unwrap(), &["bob", "carol"]);
  assert_eq!(calls[4].1[0].authors.as_ref().unwrap(), &["carol"]);
}

#[tokio::test(start_paused = true)]
async fn address_lookup_batches_kinds_and_waits_for_the_hint_timeout() {
  let calls = Arc::new(Mutex::new(Vec::new()));
  let log = calls.clone();
  let loader = create_address_loader(
    move |urls: Vec<String>, filters: Vec<Filter>| {
      log.lock().push((urls[0].clone(), filters));
      if urls[0] == HINT {
        never()
      } else {
        values(vec![profile("alice")])
      }
    },
    AddressLoaderOptions {
      lookup_relays: vec![LOOKUP.to_owned()].into(),
      ..Default::default()
    },
  );
  let first = open(loader.load(address(0, "alice", None)));
  let second = open(loader.load(address(3, "alice", None)));
  assert_eq!(first.collect::<Vec<_>>().await, [Ok(profile("alice"))]);
  assert!(second.collect::<Vec<_>>().await.is_empty());
  assert_eq!(calls.lock()[0].1[0].kinds.as_ref().unwrap(), &[0, 3]);
  calls.lock().clear();
  let mut dead = open(loader.load(hinted("alice", HINT)));
  assert!(
    tokio::time::timeout(Duration::from_secs(1), dead.next())
      .await
      .is_err()
  );
  assert_eq!(calls.lock().len(), 1);
  assert_eq!(calls.lock()[0].0, HINT);
  assert_eq!(dead.next().await, Some(Ok(profile("alice"))));
  assert_eq!(calls.lock()[1].0, LOOKUP);
}

#[tokio::test]
async fn capped_address_and_id_rounds_retry_only_unresolved_targets_on_the_same_relay() {
  let names: Vec<_> = (0..5).map(|id| id.to_string()).collect();
  let addresses: Vec<_> = names.iter().map(|name| hinted(name, HINT)).collect();
  let events: Vec<_> = names
    .iter()
    .map(|name| LoadableEventPointer {
      id: name.clone(),
      relays: vec![HINT.into()],
      ..Default::default()
    })
    .collect();
  for cap in [0, 2] {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let log = calls.clone();
    let pool = wrap_upstream_pool(move |urls: Vec<String>, filters: Vec<Filter>| {
      assert_eq!(urls, [HINT]);
      let filter = &filters[0];
      let ids = filter.authors.as_ref().or(filter.ids.as_ref()).unwrap();
      log.lock().push(ids.clone());
      let mut batch = Vec::new();
      if !ids.iter().any(|id| id == "0") {
        batch.push(profile("0"));
      }
      batch.extend(ids.iter().take(cap).map(|id| profile(id)));
      values(batch)
    });
    let expected = if cap == 0 {
      Vec::new()
    } else {
      names.iter().map(|s| profile(s)).collect()
    };
    let by_address = relays_address_pointers_loader(pool.clone(), vec![HINT.to_owned()], None);
    let address_hints = relay_hints_address_pointers_loader(pool.clone());
    let by_id = relays_events_loader(pool.clone(), vec![HINT.to_owned()], None);
    let event_hints = relay_hints_events_loader(pool);
    for stream in [
      by_address(addresses.clone()),
      address_hints(addresses.clone()),
      by_id(events.clone()),
      event_hints(events.clone()),
    ] {
      assert_eq!(collect(stream).await, expected);
      let mut log = calls.lock();
      assert_eq!(log.len(), if cap == 0 { 1 } else { 3 });
      if cap > 0 {
        assert_eq!(log[2], ["4"]);
      }
      log.clear();
    }
  }
}

#[tokio::test(start_paused = true)]
async fn pending_event_requests_share_until_a_new_relay_hint_expands_the_search() {
  let calls = Arc::new(Mutex::new(Vec::new()));
  let log = calls.clone();
  let loader = create_event_loader(
    move |urls: Vec<String>, _| {
      log.lock().extend(urls);
      never()
    },
    EventPointerLoaderOptions {
      stage_timeout: Duration::ZERO,
      ..Default::default()
    },
  );
  let mut pointer = LoadableEventPointer::from("a");
  pointer.relays.push(HINT.into());
  let mut consumers = Vec::new();
  for _ in 0..5 {
    consumers.push(open(loader.load(pointer.clone())));
    settle().await;
    advance(Duration::from_millis(250)).await;
    settle().await;
  }
  assert_eq!(*calls.lock(), [HINT]);
  pointer.relays.push(EXTRA.into());
  consumers.push(open(loader.load(pointer)));
  settle().await;
  advance(Duration::from_millis(250)).await;
  settle().await;
  assert!(calls.lock().iter().any(|url| url == EXTRA));
  loader.stop();
  for mut pending in consumers {
    assert_eq!(pending.next().await, None);
  }
}

#[tokio::test(start_paused = true)]
async fn event_fallback_isolated_errors_and_relay_lists_observe_each_pointers_history() {
  let calls = Arc::new(Mutex::new(Vec::new()));
  let log = calls.clone();
  let loader = create_event_loader(
    move |urls: Vec<String>, filters: Vec<Filter>| {
      log
        .lock()
        .push((urls[0].clone(), filters[0].ids.clone().unwrap()));
      if urls[0] == HINT {
        rx::throw_error(LoaderError::Request("failed".into()))
      } else {
        values(vec![event("alice", 1)])
      }
    },
    EventPointerLoaderOptions {
      cache_request: Some(Arc::new(|_| rx::throw_error(LoaderError::Timeout))),
      extra_relays: vec![HINT.to_owned()].into(),
      ..Default::default()
    },
  );
  let mut pointer = LoadableEventPointer::from("alice");
  pointer.relays = vec![HINT.into(), EXTRA.into()];
  let alice = open(loader.load(pointer));
  let bob = open(loader.load("bob"));
  assert_eq!(alice.collect::<Vec<_>>().await, [Ok(event("alice", 1))]);
  assert!(bob.collect::<Vec<_>>().await.is_empty());
  assert_eq!(calls.lock().len(), 3);
  assert_eq!(calls.lock()[2], (HINT.to_owned(), vec!["bob".to_owned()]));

  let loader = create_event_loader(
    |_, _| panic!("empty relay list"),
    EventPointerLoaderOptions {
      extra_relays: Input::Live(never()),
      stage_timeout: Duration::from_secs(1),
      ..Default::default()
    },
  );
  let now = Instant::now();
  assert!(collect(loader.load("a")).await.is_empty());
  assert_eq!(now.elapsed(), Duration::from_millis(1200));
}

#[derive(Clone, Default)]
pub(super) struct Ledger(pub(super) Arc<Mutex<Vec<Event>>>);

#[async_trait::async_trait]
impl AsyncEventDatabase for Ledger {
  type Error = std::io::Error;

  async fn get_by_filters(&self, filters: &[Filter]) -> Result<Vec<Event>, Self::Error> {
    Ok(
      self
        .0
        .lock()
        .iter()
        .filter(|event| filters.iter().any(|f| f.matches(event)))
        .cloned()
        .collect(),
    )
  }

  async fn transaction(&self, add: Option<&Event>, remove: &[String]) -> Result<(), Self::Error> {
    tokio::task::yield_now().await;
    let mut rows = self.0.lock();
    rows.retain(|row| !remove.contains(&row.id));
    rows.extend(add.cloned());
    Ok(())
  }
}

impl Ledger {
  pub(super) async fn open(&self) -> AsyncEventStore {
    AsyncEventStore::with_database(
      AsyncEventStoreOptions {
        verify_event: None,
        ..Default::default()
      },
      self.clone(),
    )
    .await
    .unwrap()
  }
}

#[tokio::test(start_paused = true)]
async fn event_batches_persist_once_even_when_all_consumers_unsubscribe() {
  let database = Ledger::default();
  let store = database.open().await;
  let (tx, mut requests) = tokio::sync::mpsc::channel(1);
  let loader = create_event_loader(
    move |_, _| {
      let source = Subject::<Event, LoaderError>::shared();
      tx.try_send(source.clone()).unwrap();
      source.into_cloneable_boxed()
    },
    EventPointerLoaderOptions {
      event_store: Some(store.into()),
      extra_relays: vec![HINT.to_owned()].into(),
      ..Default::default()
    },
  );
  let first = open(loader.load("one"));
  let second = open(loader.load("one"));
  let mut relay = requests.recv().await.unwrap();
  let _ = relay.on_next(event("one", 1));
  relay.on_termination(Termination::Completed);
  assert_eq!(first.collect::<Vec<_>>().await, [Ok(event("one", 1))]);
  assert_eq!(second.collect::<Vec<_>>().await, [Ok(event("one", 1))]);
  assert_eq!(*database.0.lock(), [event("one", 1)]);
  let late = open(loader.load("two"));
  let mut relay = requests.recv().await.unwrap();
  drop(late);
  settle().await;
  let _ = relay.on_next(event("two", 2));
  relay.on_termination(Termination::Completed);
  settle().await;
  assert_eq!(*database.0.lock(), [event("one", 1), event("two", 2)]);
}
