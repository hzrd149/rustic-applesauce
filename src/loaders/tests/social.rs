use super::*;
use crate::{helpers::ProfilePointer, store::EventStore};

const BASE: &str = "wss://base.test/";
const OTHER: &str = "wss://other.test/";
const HINT: &str = "wss://hint.test/";

fn key(n: usize) -> String {
  format!("{n:064x}")
}

fn follows(author: usize, created: u64, ids: impl IntoIterator<Item = usize>) -> Event {
  let mut list = event(&format!("{author}-{created}"), created);
  list.kind = 3;
  list.pubkey = key(author);
  list.tags = ids
    .into_iter()
    .map(|n| {
      vec![
        "p".into(),
        key(n),
        if n < 3 {
          HINT.to_owned()
        } else {
          format!("wss://{n}.test/")
        },
      ]
    })
    .collect();
  list
}

fn root(distance: usize) -> SocialGraphLoadRequest {
  SocialGraphLoadRequest::new(
    ProfilePointer {
      pubkey: key(0),
      relays: vec![BASE.into()],
    },
    distance,
  )
}

async fn finish_social(run: SocialGraphLoaderResult) -> (Vec<Event>, SocialGraphStatus) {
  let (events, mut statuses) = tokio::join!(collect(run.events), collect(run.status));
  let last = statuses.pop().unwrap();
  assert!(last.done);
  assert_eq!((last.in_flight, last.queued), (0, 0));
  (events, last)
}

#[tokio::test]
async fn social_graph_batches_contacts_skips_cycles_and_shares_status_across_routes() {
  let store = EventStore::unverified();
  let requests = Arc::new(Mutex::new(Vec::new()));
  let calls = requests.clone();
  let graph = create_social_graph_loader(
    move |relays: Vec<String>, filters: Vec<Filter>| {
      assert_eq!(relays.len(), 1);
      assert_eq!(filters.len(), 1);
      let relay = relays[0].as_str();
      let filter = &filters[0];
      assert_eq!(filter.kinds, Some(vec![3]));
      let authors = filter.authors.clone().unwrap();
      calls.lock().push((relay.to_owned(), authors.clone()));
      match relay {
        BASE if authors == [key(0)] => values(vec![event("wrong kind", 1), follows(0, 100, 1..=4)]),
        BASE => values(vec![
          follows(1, 1, [0]),
          follows(2, 1, [1]),
          follows(77, 1, [0]),
        ]),
        OTHER => fail(LoaderError::Request("offline".into())),
        HINT => values(vec![
          follows(1, 3, [0]),
          follows(1, 2, [0]),
          follows(2, 1, [0]),
        ]),
        _ => panic!("only top hint should be contacted"),
      }
    },
    SocialGraphLoaderOptions {
      event_store: Some(store.clone()),
      hints: true,
      max_hint_relays: 1,
      extra_relays: values(vec![vec![OTHER.to_owned(), BASE.to_owned()]]).into(),
      ..Default::default()
    },
  );
  let (events, status) = finish_social(graph.load(root(2))).await;
  assert_eq!((status.requested, status.found, status.missing), (5, 3, 2));
  assert_eq!(status.relays[OTHER].errors, 2);
  assert_eq!(
    status.relays[OTHER].error,
    Some(LoaderError::Request("offline".into()))
  );
  assert_eq!(status.relays[HINT].events, 3);
  assert_eq!(status.relays[HINT].retries, 0);
  assert!(events.contains(&follows(1, 3, [0])));
  assert!(!events.contains(&follows(1, 2, [0])));
  assert_eq!(
    store.get_replaceable(3, &key(1), None),
    Some(follows(1, 3, [0]))
  );
  let requests = requests.lock();
  assert_eq!(requests.len(), 5);
  assert!(requests.contains(&(BASE.into(), (1..=4).map(key).collect())));
  assert!(requests.contains(&(HINT.into(), vec![key(1), key(2)])));
}

#[tokio::test]
async fn social_graph_retries_only_missing_authors_with_twenty_filters_at_a_time() {
  let sizes = Arc::new(Mutex::new(Vec::new()));
  let calls = sizes.clone();
  let graph = create_social_graph_loader(
    move |_: Vec<String>, filters: Vec<Filter>| {
      calls.lock().push(filters.len());
      let authors = filters[0].authors.as_ref().unwrap();
      if authors == &[key(0)] {
        return values(vec![follows(0, 1, 1..=45)]);
      }
      if authors.len() > 1 {
        return values(vec![follows(1, 2, []), follows(1, 1, [])]);
      }
      values(
        filters
          .iter()
          .map(|f| {
            let authors = f.authors.as_ref().unwrap();
            assert_eq!(authors.len(), 1);
            let id = usize::from_str_radix(&authors[0], 16).unwrap();
            follows(id, 1, [])
          })
          .collect(),
      )
    },
    Default::default(),
  );
  let (events, status) = finish_social(graph.load(root(1))).await;
  assert_eq!(*sizes.lock(), [1, 1, 20, 20, 4]);
  assert_eq!(events.len(), 46);
  assert_eq!(status.relays[BASE].retries, 3);
  assert_eq!(status.found, 46);
}

#[tokio::test(start_paused = true)]
async fn social_cache_keeps_delivering_after_release_and_refreshes_newer_than_since() {
  let mut cache = Subject::<CacheEmission, LoaderError>::shared();
  let stream = cache.clone();
  let mut wire = Subject::<Event, LoaderError>::shared();
  let upstream = wire.clone();
  let loader = create_social_graph_loader(
    move |_, filters: Vec<Filter>| {
      assert_eq!(filters[0].since, Some(150));
      upstream.clone().into_cloneable_boxed()
    },
    SocialGraphLoaderOptions {
      cache_request: Some(Arc::new(move |filters| {
        assert_eq!(filters[0].since, Some(150));
        stream.clone().into_cloneable_boxed()
      })),
      ..Default::default()
    },
  );
  let profile = SocialGraphLoadRequest {
    since: Some(150),
    ..root(0)
  };
  let run = loader.load(profile);
  let mut events = open(run.events);
  let mut statuses = open(run.status);
  settle().await;
  let _ = cache.on_next(CacheEmission::Event(follows(0, 100, [])));
  assert_eq!(events.next().await, Some(Ok(follows(0, 100, []))));
  let _ = cache.on_next(CacheEmission::Release);
  settle().await;
  let _ = cache.on_next(CacheEmission::Event(follows(0, 200, [])));
  assert_eq!(events.next().await, Some(Ok(follows(0, 200, []))));
  advance(Duration::from_millis(250)).await;
  assert_eq!(statuses.next().await.unwrap().unwrap().found, 0);
  assert_eq!(statuses.next().await.unwrap().unwrap().found, 1);
  let _ = wire.on_next(follows(0, 300, []));
  wire.on_termination(Termination::Completed);
  assert_eq!(
    events.try_collect::<Vec<_>>().await.unwrap(),
    vec![follows(0, 300, [])]
  );
  assert!(statuses.next().await.unwrap().unwrap().done);
}

#[tokio::test]
async fn social_graph_expands_from_store_and_bounds_queued_users() {
  let store = EventStore::unverified();
  store.add(follows(0, 100, 1..=1100));
  let graph = create_social_graph_loader(
    |_, _| values(vec![]),
    SocialGraphLoaderOptions {
      event_store: Some(store.clone()),
      ..Default::default()
    },
  );
  let (events, status) = finish_social(graph.load(root(1))).await;
  assert_eq!(
    (status.requested, status.found, status.missing),
    (1101, 1, 1100)
  );
  assert_eq!(status.relays[BASE].requests, 12);
  assert!(events.is_empty());
  let bounded = create_social_graph_loader(
    |_, _| values(vec![]),
    SocialGraphLoaderOptions {
      event_store: Some(store),
      max_pending: 1024,
      ..Default::default()
    },
  );
  assert_eq!(
    read(bounded.load(root(1)).events).next().await,
    Some(Err(LoaderError::Saturated))
  );
}

#[tokio::test(start_paused = true)]
async fn social_graph_limits_one_relay_while_other_batches_can_expand_without_waiting() {
  let outstanding = Arc::new(AtomicUsize::new(0));
  let counter = outstanding.clone();
  let calls = Arc::new(Mutex::new(Vec::new()));
  let seen = calls.clone();
  let graph = create_social_graph_loader(
    move |_, filters: Vec<Filter>| {
      let key = usize::from_str_radix(&filters[0].authors.as_ref().unwrap()[0], 16).unwrap();
      seen.lock().push(key);
      let counter = counter.clone();
      rx::try_cold(move || {
        let counter = counter.clone();
        async_stream::try_stream! {
          assert!(counter.fetch_add(1,Ordering::SeqCst)<2);
          if key==1 {tokio::time::sleep(Duration::from_secs(2)).await;}
          counter.fetch_sub(1,Ordering::SeqCst);
          match key {
            0=>yield follows(0,1,1..=3),
            2=>yield follows(2,1,[4]),
            _=>{},
          }
        }
      })
    },
    SocialGraphLoaderOptions {
      parallel: 1,
      concurrency: 3,
      max_requests_per_relay: 2,
      ..Default::default()
    },
  );
  let mut stream = open(graph.load(root(2)).events);
  assert_eq!(stream.next().await.unwrap().unwrap().pubkey, key(0));
  assert_eq!(stream.next().await.unwrap().unwrap().pubkey, key(2));
  settle().await;
  assert!(calls.lock().contains(&4));
  assert_eq!(outstanding.load(Ordering::SeqCst), 1);
  assert_eq!(stream.next().await, None);
}

#[tokio::test]
async fn social_refresh_limits_the_since_cutoff_to_users_with_cached_contacts() {
  let graph = create_social_graph_loader(
    |_, filters: Vec<Filter>| {
      if filters[0].authors.as_ref().unwrap() == &[key(0)] {
        return values(vec![follows(0, 200, [1, 2])]);
      }
      assert_eq!(filters.len(), 2);
      assert_eq!(filters[0].authors.as_ref().unwrap(), &[key(1)]);
      assert_eq!(filters[0].since, Some(101));
      assert_eq!(filters[1].authors.as_ref().unwrap(), &[key(2)]);
      assert_eq!(filters[1].since, None);
      values(vec![follows(2, 120, [])])
    },
    SocialGraphLoaderOptions {
      cache_request: Some(cache_request(|filters| {
        if filters[0].authors.as_ref().unwrap() == &[key(0)] {
          vec![]
        } else {
          vec![follows(1, 100, [])]
        }
      })),
      ..Default::default()
    },
  );
  let (events, status) = finish_social(graph.load(root(1))).await;
  assert_eq!(status.found, 3);
  assert_eq!(
    events,
    [
      follows(0, 200, [1, 2]),
      follows(1, 100, []),
      follows(2, 120, [])
    ]
  );
}

#[tokio::test]
async fn social_graph_uses_cached_timestamp_and_surfaces_input_or_delivery_errors() {
  let graph = create_social_graph_loader(
    |_, filters: Vec<Filter>| {
      assert_eq!(filters[0].since, Some(101));
      values(vec![])
    },
    SocialGraphLoaderOptions {
      cache_request: Some(Arc::new(|_| {
        values(vec![CacheEmission::Event(follows(0, 100, []))])
      })),
      ..Default::default()
    },
  );
  assert_eq!(
    collect(graph.load(root(0)).events).await,
    [follows(0, 100, [])]
  );
  let graph = create_social_graph_loader(
    |_, _| never(),
    SocialGraphLoaderOptions {
      extra_relays: values(vec![]).into(),
      ..Default::default()
    },
  );
  assert!(matches!(
    read(graph.load(root(0)).events).next().await,
    Some(Err(LoaderError::Invalid(_)))
  ));
  let graph = create_social_graph_loader(
    |_, _| never(),
    SocialGraphLoaderOptions {
      cache_request: Some(Arc::new(|_| fail(LoaderError::Lagged { missed: 4 }))),
      ..Default::default()
    },
  );
  assert_eq!(
    read(graph.load(root(0)).events).next().await,
    Some(Err(LoaderError::Lagged { missed: 4 }))
  );
}

#[tokio::test]
async fn social_pool_receives_explicit_since_and_immediate_extra_relay_configuration() {
  struct Pool(Arc<AtomicUsize>);
  impl UpstreamPool for Pool {
    fn request(&self, urls: Vec<String>, queries: Vec<Filter>) -> Load<Event> {
      self.0.fetch_add(1, Ordering::SeqCst);
      assert_eq!(urls, [BASE]);
      assert_eq!(
        queries,
        [Filter {
          kinds: Some(vec![3]),
          authors: Some(vec![key(0)]),
          since: Some(100),
          ..Default::default()
        }]
      );
      values(vec![follows(0, 105, [])])
    }
  }
  let calls = Arc::<AtomicUsize>::default();
  let mut relays = Subject::<Vec<String>, LoaderError>::shared();
  let graph = create_social_graph_loader(
    Pool(calls.clone()),
    SocialGraphLoaderOptions {
      extra_relays: relays.clone().into_cloneable_boxed().into(),
      ..Default::default()
    },
  );
  let mut request = root(0);
  request.since = Some(100);
  request.relays.clear();
  let events = open(graph.load(request).events);
  let _ = relays.on_next(vec![BASE.trim_end_matches('/').to_owned()]);
  let _ = relays.on_next(vec![OTHER.into()]);
  assert_eq!(events.collect::<Vec<_>>().await, [Ok(follows(0, 105, []))]);
  assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn social_graph_keeps_breadth_first_order_and_reports_progress_through_large_batches() {
  let requested = Arc::new(Mutex::new(Vec::new()));
  let history = requested.clone();
  let graph = create_social_graph_loader(
    move |_, filters: Vec<Filter>| {
      let authors = filters[0].authors.as_ref().unwrap();
      history.lock().extend(authors.clone());
      if authors == &[key(0)] {
        values(vec![follows(0, 10, 1..=2200)])
      } else {
        values(vec![])
      }
    },
    SocialGraphLoaderOptions {
      parallel: 100,
      concurrency: 1,
      ..Default::default()
    },
  );
  let statuses = collect(graph.load(root(1)).status).await;
  assert_eq!(*requested.lock(), (0..=2200).map(key).collect::<Vec<_>>());
  assert!(
    statuses
      .iter()
      .any(|status| status.requested == 1101 && status.queued == 1100)
  );
  let last = statuses.last().unwrap();
  assert!(last.done);
  assert_eq!((last.requested, last.queued, last.in_flight), (2201, 0, 0));
}

#[tokio::test]
async fn social_graph_does_not_retry_distinct_lists_or_users_resolved_by_another_relay() {
  for multiple in [false, true] {
    let calls = Arc::<AtomicUsize>::default();
    let observed = calls.clone();
    let graph = create_social_graph_loader(
      move |urls: Vec<String>, filters: Vec<Filter>| {
        observed.fetch_add(1, Ordering::SeqCst);
        let initial = filters[0].authors.as_ref().unwrap() == &[key(0)];
        values(match (initial, multiple, urls[0].as_str()) {
          (true, false, _) => vec![follows(0, 10, 1..=3)],
          (false, false, _) => vec![follows(1, 10, []), follows(2, 10, [])],
          (true, true, BASE) => vec![follows(0, 10, [1])],
          (true, true, _) => vec![],
          (false, true, BASE) => vec![follows(0, 10, [])],
          (false, true, _) => vec![follows(1, 10, [])],
        })
      },
      Default::default(),
    );
    let mut request = root(1);
    if multiple {
      request.relays.push(OTHER.into());
    }
    let (_, status) = finish_social(graph.load(request)).await;
    assert_eq!(calls.load(Ordering::SeqCst), if multiple { 4 } else { 2 });
    assert_eq!(status.relays[BASE].retries, 0);
    assert_eq!(status.missing, usize::from(!multiple));
  }
}

#[tokio::test]
async fn cancelling_social_traversal_releases_both_optional_cache_and_relay_subscriptions() {
  let mut cache = Subject::<CacheEmission, LoaderError>::shared();
  let source = cache.clone();
  let dropped = Arc::<AtomicUsize>::default();
  let cached = dropped.clone();
  let queried = dropped.clone();
  let starts = Arc::<AtomicUsize>::default();
  let opened = starts.clone();
  let graph = create_social_graph_loader(
    move |_, _| {
      opened.fetch_add(1, Ordering::SeqCst);
      let queried = queried.clone();
      never()
        .do_finally(move || {
          queried.fetch_add(1, Ordering::SeqCst);
        })
        .into_cloneable_boxed()
    },
    SocialGraphLoaderOptions {
      cache_request: Some(Arc::new(move |_| {
        let cached = cached.clone();
        source
          .clone()
          .do_finally(move || {
            cached.fetch_add(1, Ordering::SeqCst);
          })
          .into_cloneable_boxed()
      })),
      ..Default::default()
    },
  );
  let events = open(graph.load(root(0)).events);
  settle().await;
  let _ = cache.on_next(CacheEmission::Release);
  settle().await;
  assert_eq!(starts.load(Ordering::SeqCst), 1);
  assert_eq!(dropped.load(Ordering::SeqCst), 0);
  drop(events);
  settle().await;
  assert_eq!(dropped.load(Ordering::SeqCst), 2);
}
