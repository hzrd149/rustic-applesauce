use super::*;
use crate::relay::{AuthRequirement, PublishAck, RelayLiveness};
use crate::store::EventStore;

const RELAY: &str = "wss://one.test/";
const TWO: &str = "wss://two.test/";
const THREE: &str = "wss://three.test/";

fn single() -> SyncLoadRequest {
  SyncLoadRequest::new(vec![RELAY.to_owned()], Filter::default())
}

fn loader(methods: SyncLoaderMethods) -> SyncLoader {
  create_sync_loader(SyncLoaderOptions::new(methods, EventStore::unverified()))
}

async fn finish(result: SyncLoaderResult) -> (Vec<Event>, SyncLoaderStatus) {
  let (events, mut statuses) = tokio::join!(collect(result.events), collect(result.status));
  let status = statuses.pop().unwrap();
  assert!(status.done);
  (events, status)
}

#[tokio::test]
async fn inclusive_paging_recovers_split_seconds_and_honors_request_bounds() {
  let calls = Arc::new(Mutex::new(Vec::new()));
  let history = calls.clone();
  let options = PaginatedSyncLoaderOptions {
    limit: 500,
    max_limit: Some(3),
    ..Default::default()
  };
  let pages = paginated_sync_loader(
    Arc::new(move |_, blocks, methods| {
      assert!(methods.auth.gate.is_some());
      let block = &blocks[0];
      assert_eq!((block.limit, block.since), (Some(3), Some(90)));
      history.lock().push(block.until);
      values(match block.until {
        Some(120) => vec![
          event("invalid", 150),
          event("a", 110),
          event("b", 110),
          event("c", 100),
        ],
        Some(100) => vec![event("c", 100), event("d", 100), event("e", 90)],
        Some(90) => vec![event("e", 90), event("invalid", 89)],
        other => panic!("unexpected page {other:?}"),
      })
    }),
    RELAY,
    Filter {
      since: Some(90),
      until: Some(120),
      ..Default::default()
    },
    options,
  );
  assert!(calls.lock().is_empty());
  for _ in 0..2 {
    let events = collect(pages.clone()).await;
    assert_eq!(
      events.iter().map(|e| e.id.as_str()).collect::<Vec<_>>(),
      ["a", "b", "c", "d", "e"]
    );
  }
  assert_eq!(*calls.lock(), [Some(120), Some(100), Some(90)].repeat(2));
}

#[tokio::test]
async fn sync_keeps_each_saturated_boundary_and_continues_to_the_epoch() {
  let boundaries = Arc::new(Mutex::new(Vec::new()));
  let seen = boundaries.clone();
  let mut notes: Vec<_> = (0..65).map(|id| event(&id.to_string(), 100)).collect();
  notes.push(event("older", 90));
  let pages = paginated_sync_loader(
    Arc::new(move |_, blocks, _| {
      let block = &blocks[0];
      values(
        notes
          .iter()
          .filter(|e| block.until.is_none_or(|t| e.created_at <= t))
          .take(64)
          .cloned()
          .collect(),
      )
    }),
    RELAY,
    Filter::default(),
    PaginatedSyncLoaderOptions {
      limit: 64,
      on_incomplete: Some(Arc::new(move |t| seen.lock().push(t))),
      ..Default::default()
    },
  );
  let events = collect(pages).await;
  assert_eq!(events.len(), 65);
  assert_eq!(events.last().unwrap().id, "older");
  assert_eq!(*boundaries.lock(), [100]);

  let mut request = single();
  request.limit = 2;
  let methods = SyncLoaderMethods::new(|_, blocks, _| {
    values(
      vec![
        event("always", 3),
        if blocks[0].until.unwrap_or(3) >= 3 {
          event("always", 3)
        } else {
          event("epoch", 0)
        },
        event("epoch", 0),
      ]
      .into_iter()
      .filter(|e| e.created_at <= blocks[0].until.unwrap_or(3))
      .take(2)
      .collect(),
    )
  });
  let (events, status) = finish(loader(methods).load(request)).await;
  assert_eq!(events, vec![event("always", 3), event("epoch", 0)]);
  assert_eq!(status.relays[RELAY].state, SyncRelayState::Incomplete);
  assert_eq!(
    status.relays[RELAY].incomplete,
    Some(SyncIncomplete::Boundary { timestamp: 3 })
  );
  assert_eq!(status.loaded, 2);
}

#[tokio::test]
async fn sync_remembers_every_boundary_id_when_a_relay_rotates_subsets() {
  let pages = Arc::new(Mutex::new(
    vec![
      vec!["a", "b"],
      vec!["c", "a"],
      vec!["b", "a"],
      vec!["d"],
      vec![],
    ]
    .into_iter(),
  ));
  let methods = SyncLoaderMethods::new(move |_, _, _| {
    let page = pages.lock().next().unwrap();
    values(
      page
        .into_iter()
        .map(|id| event(id, if id == "d" { 1 } else { 2 }))
        .collect(),
    )
  });
  let (events, status) = finish(loader(methods).load(single())).await;
  assert_eq!(
    events,
    vec![event("a", 2), event("b", 2), event("c", 2), event("d", 1)]
  );
  assert_eq!(status.relays[RELAY].count, 4);
}

#[tokio::test(start_paused = true)]
async fn standalone_sync_watchdogs_pause_for_auth_and_count_non_event_progress() {
  let options = NegentropyLoaderOptions {
    timeout: Some(Duration::from_secs(2)),
    max_limit: Some(7),
    ..Default::default()
  };
  let calls = Arc::new(AtomicUsize::new(0));
  let observed = calls.clone();
  let sync = negentropy_loader(
    Arc::new(move |url, _, opts| {
      observed.fetch_add(1, Ordering::SeqCst);
      assert_eq!(opts.batch_size, Some(7));
      let gate = opts.auth.gate.unwrap();
      rx::try_cold(move || {
        let guard = gate.enter();
        let from = url.clone();
        async_stream::try_stream! {
          tokio::time::sleep(Duration::from_secs(4)).await;
          drop(guard);
          for id in ["s","r","e"] {
            tokio::time::sleep(Duration::from_secs(1)).await;
            yield match id {
              "s" => SyncResult::Sent{from:from.clone(),event:event(id, 1),response:PublishAck {accepted:true,message:"".into()}},
              "r" => SyncResult::RelayFailed{from:from.clone(), error:LoaderError::Request("miss".into())},
              _ => event(id, 1).into(),
            };
          }
        }
      })
    }),
    RELAY,
    Filter::default(),
    options,
  );
  assert_eq!(calls.load(Ordering::SeqCst), 0);
  for _ in 0..2 {
    let started = Instant::now();
    assert_eq!(collect(sync.clone()).await, [event("e", 1)]);
    assert_eq!(started.elapsed(), Duration::from_secs(7));
  }
  assert_eq!(calls.load(Ordering::SeqCst), 2);

  let paginated = paginated_sync_loader(
    Arc::new(|_, _, _| never()),
    RELAY,
    Filter::default(),
    PaginatedSyncLoaderOptions {
      first_timeout: Some(Duration::from_millis(100)),
      ..Default::default()
    },
  );
  let started = Instant::now();
  assert_eq!(
    read(paginated).next().await,
    Some(Err(LoaderError::Timeout))
  );
  assert_eq!(started.elapsed(), Duration::from_millis(100));
}

#[tokio::test(start_paused = true)]
async fn sync_replays_status_and_events_with_immediate_lifecycle_and_coalesced_progress() {
  let mut source = Subject::<Event, LoaderError>::shared();
  let read_events = source.clone();
  let methods = SyncLoaderMethods::new(move |_, blocks, _| {
    if blocks[0].until.is_some() {
      values(vec![])
    } else {
      read_events.clone().into_cloneable_boxed()
    }
  });
  let result = loader(methods).load(single());
  let mut statuses = read(result.status.clone());
  for state in [
    SyncRelayState::Pending,
    SyncRelayState::Checking,
    SyncRelayState::Loading,
  ] {
    assert_eq!(
      statuses.next().await.unwrap().unwrap().relays[RELAY].state,
      state
    );
  }
  settle().await;
  let _ = source.on_next(event("one", 1));
  settle().await;
  let mut events = read(result.events.clone());
  assert_eq!(events.next().await, Some(Ok(event("one", 1))));
  let _ = source.on_next(event("two", 2));
  advance(Duration::from_millis(249)).await;
  assert!(futures_util::FutureExt::now_or_never(statuses.next()).is_none());
  advance(Duration::from_millis(1)).await;
  let progress = statuses.next().await.unwrap().unwrap();
  assert_eq!(progress.loaded, 2);
  assert_eq!(progress.relays[RELAY].count, 2);
  assert_eq!(read(result.status).next().await, Some(Ok(progress)));
  let _ = source.on_next(event("three", 3));
  source.on_termination(Termination::Completed);
  let remaining = events.try_collect::<Vec<_>>().await.unwrap();
  assert_eq!(remaining, [event("two", 2), event("three", 3)]);
  let last = statuses.next().await.unwrap().unwrap();
  assert!(last.done);
  assert_eq!(last.loaded, 3);
  assert!(statuses.next().await.is_none());
}

#[tokio::test]
async fn sync_preserves_seen_relays_ignores_rejected_events_and_filters_skipped_relays() {
  let mut methods = SyncLoaderMethods::new(|_, _, _| panic!("NIP-77 should be used"));
  methods.filter_relays = Some(Arc::new(|urls| urls[..2].to_vec()));
  methods.get_supported = Arc::new(|_| values(vec![Some(vec![77])]));
  methods.sync = Some(Arc::new(|_, _, _| values(vec![event("common", 42).into()])));
  let store = EventStore::unverified();
  let result = create_sync_loader(SyncLoaderOptions::new(methods.clone(), store.clone())).load(
    SyncLoadRequest::new(
      vec![RELAY.into(), TWO.into(), THREE.into(), TWO.into()],
      Filter::default(),
    ),
  );
  let (events, status) = finish(result).await;
  assert_eq!(events, [event("common", 42)]);
  assert_eq!(status.loaded, 1);
  assert_eq!(status.relays[TWO].method, Some(SyncRelayMethod::Negentropy));
  assert_eq!(status.relays[THREE].state, SyncRelayState::Skipped);
  let mut relays = store.get_seen_relays("common");
  relays.sort();
  assert_eq!(relays, [RELAY, TWO]);

  methods.filter_relays = None;
  let loader = create_sync_loader(SyncLoaderOptions::new(methods, EventStore::new()));
  let (events, status) = finish(loader.load(single())).await;
  assert!(events.is_empty());
  assert_eq!(status.loaded, 0);
}

#[tokio::test(start_paused = true)]
async fn sync_fallback_records_failures_reuses_auth_and_never_retries_terminal_auth() {
  let liveness = RelayLiveness::default();
  let mut methods = SyncLoaderMethods::new(|url, blocks, options| {
    assert_eq!(
      options.auth.wait_for_auth,
      AuthRequirement::Pubkeys(vec!["alice".into()])
    );
    assert_eq!(options.auth.auth_retries, 7);
    assert_eq!(options.auth.auth_timeout, None);
    assert_eq!(blocks[0].limit, Some(2));
    match url.as_str() {
      RELAY => fail(LoaderError::Request("request failed".into())),
      TWO => values(vec![]),
      _ => panic!("auth failure cannot fall back"),
    }
  });
  methods.get_supported = Arc::new(|_| values(vec![Some(vec![77])]));
  methods.get_max_limit = Some(Arc::new(|_| values(vec![Some(2)])));
  methods.sync = Some(Arc::new(|relay, _, options| {
    assert_eq!(options.batch_size, Some(2));
    assert_eq!(options.auth.auth_retries, 7);
    assert!(matches!(
      options.receive_filter,
      Some(SyncReceiveFilter::Sync)
    ));
    match relay.as_str() {
      RELAY => fail(LoaderError::Request("sync failed".into())),
      TWO => never(),
      _ => fail(LoaderError::Authentication("denied".into())),
    }
  }));
  let mut opts = SyncLoaderOptions::new(methods, EventStore::unverified());
  opts.liveness = Some(Arc::new(liveness.clone()));
  let mut request = SyncLoadRequest::new(
    vec![RELAY.into(), TWO.into(), THREE.into()],
    Filter::default(),
  );
  request.method_options.auth.wait_for_auth = AuthRequirement::Pubkeys(vec!["alice".into()]);
  request.method_options.auth.auth_retries = 7;
  request.method_options.auth.auth_timeout = None;
  request.method_options.receive_filter = Some(SyncReceiveFilter::Sync);
  let (_, status) = finish(create_sync_loader(opts).load(request)).await;
  let first = &status.relays[RELAY];
  assert_eq!(
    first.error,
    Some(LoaderError::Request("request failed".into()))
  );
  assert_eq!(
    first.fallback_reason,
    Some(LoaderError::Request("sync failed".into()))
  );
  assert_eq!(status.relays[TWO].state, SyncRelayState::Complete);
  assert_eq!(
    status.relays[TWO].fallback_reason,
    Some(LoaderError::Timeout)
  );
  assert_eq!(
    status.relays[THREE].error,
    Some(LoaderError::Authentication("denied".into()))
  );
  assert_eq!(status.relays[THREE].fallback_reason, None);
  assert!(liveness.get_state(THREE).is_none());
  assert_eq!(liveness.get_state(RELAY).unwrap().failure_count, 1);
}

#[tokio::test(start_paused = true)]
async fn sync_discovery_uses_the_first_deadline_even_when_metadata_fails() {
  let mut no_info = SyncLoaderMethods::new(|_, blocks, _| {
    assert_eq!(blocks[0].limit, Some(500));
    values(vec![])
  });
  no_info.get_max_limit = Some(Arc::new(|_| values(vec![])));
  no_info.get_supported = Arc::new(|_| values(vec![]));
  let (_, report) = finish(loader(no_info).load(single())).await;
  assert_eq!(report.relays[RELAY].state, SyncRelayState::Complete);
  let mut methods = SyncLoaderMethods::new(|_, blocks, _| {
    assert_eq!(blocks[0].limit, Some(500));
    never()
  });
  methods.get_max_limit = Some(Arc::new(|_| fail(LoaderError::Request("unknown".into()))));
  methods.get_supported = Arc::new(|_| never());
  let loaded = loader(methods);
  let started = Instant::now();
  let (_, status) = finish(loaded.load(single())).await;
  assert_eq!(status.relays[RELAY].error, Some(LoaderError::Timeout));
  assert_eq!(started.elapsed(), Duration::from_secs(30));
  let request = SyncLoadRequest {
    timeout: Some(Duration::MAX),
    ..single()
  };
  assert!(matches!(
    read(loaded.load(request).status).next().await,
    Some(Err(LoaderError::Invalid(_)))
  ));
}

#[tokio::test(start_paused = true)]
async fn dynamic_sync_cancels_active_and_queued_relays_and_allows_rejoining() {
  let mut lists = Subject::<Vec<String>, LoaderError>::shared();
  let started = Arc::new(Mutex::new(Vec::new()));
  let entries = started.clone();
  let reply = Subject::<Event, LoaderError>::shared();
  let relay = reply.clone();
  let methods = SyncLoaderMethods::new(move |url, _, _| {
    entries.lock().push(url.clone());
    if url == TWO {
      values(vec![])
    } else {
      relay.clone().into_cloneable_boxed()
    }
  });
  let mut request = SyncLoadRequest::new(lists.clone().into_cloneable_boxed(), Filter::default());
  request.concurrency = 1;
  request.timeout = None;
  let run = loader(methods).load(request);
  let mut statuses = read(run.status);
  assert_eq!(
    statuses.next().await.unwrap().unwrap(),
    SyncLoaderStatus::default()
  );
  let _ = lists.on_next(vec![RELAY.into(), THREE.into()]);
  settle().await;
  assert_eq!(*started.lock(), [RELAY]);
  let _ = lists.on_next(vec![RELAY.into(), THREE.into()]);
  let _ = lists.on_next(vec![TWO.into()]);
  settle().await;
  assert_eq!(*started.lock(), [RELAY, TWO]);
  let _ = lists.on_next(vec![TWO.into(), RELAY.into()]);
  settle().await;
  assert_eq!(*started.lock(), [RELAY, TWO, RELAY]);
  lists.on_termination(Termination::Completed);
  reply.on_termination(Termination::Completed);
  let all = statuses.try_collect::<Vec<_>>().await.unwrap();
  let last = all.last().unwrap();
  assert!(last.done);
  assert!(!last.relays.contains_key(THREE));
  assert_eq!(last.relays.len(), 2);
}

#[tokio::test]
async fn sync_empty_and_failed_dynamic_inputs_finish_cleanly_and_runs_restart() {
  for input in [
    values(vec![]),
    fail(LoaderError::Request("list unavailable".into())),
    values(vec![vec![]]),
  ] {
    let methods = SyncLoaderMethods::new(|_, _, _| panic!("missing relays"));
    let result = loader(methods).load(SyncLoadRequest::new(input, Filter::default()));
    for _ in 0..2 {
      let (events, status) = finish(result.clone()).await;
      assert!(events.is_empty());
      assert_eq!(
        status,
        SyncLoaderStatus {
          done: true,
          ..Default::default()
        }
      );
    }
  }
}

#[tokio::test]
async fn late_sync_replay_reports_the_exact_number_of_evicted_events() {
  use super::super::sync::{Message, share_run};
  let mut work = Subject::shared();
  let result = share_run(work.clone().into_cloneable_boxed(), 2);
  let _statuses = open(result.status);
  for n in 1..=4 {
    let _ = work.on_next(Message::Event(n, event("reply", n as u64)));
  }
  assert_eq!(
    read(result.events).next().await,
    Some(Err(LoaderError::Lagged { missed: 2 }))
  );
}

#[tokio::test]
async fn pool_adapter_probes_nip11_and_runs_negentropy_and_request_on_one_connection() {
  use crate::relay::{PoolConfig, RelayPool, WebSocketRelayFactory};
  use futures_util::SinkExt;
  use serde_json::{Value, json};
  use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
  };
  use tokio_tungstenite::{accept_async, tungstenite::Message};

  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let url = format!("ws://{}/", listener.local_addr().unwrap());
  let server = tokio::spawn(async move {
    let (mut client, _) = listener.accept().await.unwrap();
    let mut request = Vec::new();
    while !request.ends_with(b"\r\n\r\n") {
      request.push(client.read_u8().await.unwrap());
    }
    assert!(request.starts_with(b"GET / HTTP"));
    let body = json!({"supported_nips":[1,45,77],"limitation":{"max_limit":5}}).to_string();
    client.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/nostr+json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
    drop(client);
    let mut websocket = accept_async(listener.accept().await.unwrap().0)
      .await
      .unwrap();
    let mut negotiated = false;
    let mut requests = 0;
    while let Some(Ok(frame)) = websocket.next().await {
      let Message::Text(payload) = frame else {
        continue;
      };
      let request: Value = serde_json::from_str(&payload).unwrap();
      let reply = match request[0].as_str().unwrap() {
        "NEG-OPEN" => {
          negotiated = true;
          json!(["NEG-ERR", request[1], "blocked: use REQ"])
        }
        "REQ" => {
          if requests == 0 {
            assert_eq!(request[2]["limit"], 5);
          }
          requests += 1;
          if requests == 3 {
            json!(["CLOSED", request[1], "blocked: access denied"])
          } else {
            json!(["EOSE", request[1]])
          }
        }
        "CLOSE" | "NEG-CLOSE" => continue,
        other => panic!("unexpected {other}"),
      };
      websocket
        .send(Message::Text(reply.to_string().into()))
        .await
        .unwrap();
      if requests == 3 {
        return negotiated;
      }
    }
    false
  });
  let (pool, driver) = RelayPool::new(WebSocketRelayFactory, PoolConfig::default()).unwrap();
  let running = tokio::spawn(driver);
  let options = SyncLoaderOptions::new(pool.clone(), EventStore::unverified());
  let request = options.methods.request.clone();
  let missing = (options.methods.get_supported)("!!".into());
  assert!(matches!(
    read(missing).next().await,
    Some(Err(LoaderError::Request(_)))
  ));
  let result =
    create_sync_loader(options).load(SyncLoadRequest::new(vec![url.clone()], Filter::default()));
  let (_, status) = tokio::time::timeout(Duration::from_secs(5), finish(result))
    .await
    .unwrap();
  let entry = &status.relays[&url];
  assert_eq!(entry.state, SyncRelayState::Complete);
  assert_eq!(entry.method, Some(SyncRelayMethod::Request));
  assert!(entry.fallback_reason.is_some());
  let events = make_upstream_request(&pool, vec![url.clone()], vec![Filter::default()]);
  assert!(
    tokio::time::timeout(Duration::from_secs(5), collect(events))
      .await
      .unwrap()
      .is_empty()
  );
  let blocked = read(request(url, vec![Filter::default()], Default::default()))
    .next()
    .await;
  assert!(matches!(blocked, Some(Err(LoaderError::Request(_)))));
  assert!(server.await.unwrap());
  pool.shutdown();
  running.await.unwrap().unwrap();
}

#[tokio::test]
async fn inclusive_sync_handles_known_unknown_and_silent_caps_with_or_without_fallback() {
  struct History<'a> {
    times: &'a [u64],
    cap: usize,
    advertised: bool,
    since: Option<u64>,
    missing: &'a [usize],
    blocked: Option<u64>,
  }
  let uncapped = History {
    times: &[],
    cap: 3,
    advertised: false,
    since: None,
    missing: &[],
    blocked: None,
  };
  let known = History {
    advertised: true,
    ..uncapped
  };
  for history in [
    History {
      times: &[100, 90, 80, 70, 60],
      cap: 2,
      ..uncapped
    },
    History {
      times: &[110, 110, 100, 100, 90],
      ..known
    },
    History {
      times: &[100, 100, 100],
      blocked: Some(100),
      ..known
    },
    History {
      times: &[110, 100, 90, 80, 70, 60, 50],
      ..known
    },
    History {
      times: &[110, 100, 100, 100, 90],
      cap: 2,
      missing: &[3],
      ..uncapped
    },
    History {
      times: &[110, 100, 90, 80, 70],
      ..uncapped
    },
    History {
      times: &[100],
      ..uncapped
    },
    History {
      times: &[110, 100, 90],
      cap: 1,
      ..uncapped
    },
    History {
      times: &[110, 110, 110, 110, 100, 90],
      missing: &[3],
      blocked: Some(110),
      ..uncapped
    },
    History {
      times: &[110, 100, 100, 100],
      since: Some(100),
      blocked: Some(100),
      ..known
    },
    History {
      times: &[110, 100, 100],
      since: Some(100),
      ..known
    },
    History {
      times: &[100, 100, 100, 90],
      cap: 2,
      blocked: Some(100),
      missing: &[2],
      ..known
    },
    History {
      times: &[100, 100, 100, 100, 90],
      blocked: Some(100),
      missing: &[3],
      ..known
    },
    History {
      times: &[110, 110, 110, 100, 100, 100, 90],
      blocked: Some(110),
      ..known
    },
    History {
      times: &[0, 0, 0, 0],
      blocked: Some(0),
      missing: &[3],
      ..known
    },
    known,
    uncapped,
  ] {
    let events: Vec<_> = history
      .times
      .iter()
      .enumerate()
      .map(|(i, &t)| event(&i.to_string(), t))
      .collect();
    let expected: Vec<_> = events
      .iter()
      .enumerate()
      .filter(|(index, _)| !history.missing.contains(index))
      .map(|(_, e)| e.clone())
      .collect();
    for fallback in [false, true] {
      let cap = history.cap;
      let announced = history.advertised.then_some(cap);
      let inputs = events.clone();
      let calls = Arc::new(Mutex::new(Vec::new()));
      let observed = calls.clone();
      let mut methods = SyncLoaderMethods::new(move |_, blocks, _| {
        let filter = &blocks[0];
        let limit = filter.limit.unwrap();
        assert_eq!(limit, announced.unwrap_or(3));
        observed.lock().push(filter.until);
        values(
          inputs
            .iter()
            .filter(|event| filter.matches(event))
            .take(cap.min(limit))
            .cloned()
            .collect(),
        )
      });
      methods.get_supported =
        Arc::new(move |_| values(vec![Some(if fallback { vec![77] } else { vec![1] })]));
      methods.get_max_limit = Some(Arc::new(move |_| values(vec![announced])));
      methods.sync = Some(Arc::new(|_, _, _| {
        rx::throw_error(LoaderError::Request("fallback".into()))
      }));
      let mut request = single();
      request.filter.kinds = Some(vec![1]);
      request.filter.since = history.since;
      request.limit = 3;
      let store = EventStore::unverified();
      let run = create_sync_loader(SyncLoaderOptions::new(methods, store.clone())).load(request);
      let (actual, status) = finish(run).await;
      assert_eq!(actual, expected);
      let relay = &status.relays[RELAY];
      assert_eq!(relay.method, Some(SyncRelayMethod::Request));
      assert_eq!(relay.count, expected.len());
      assert_eq!(
        relay.fallback_reason,
        fallback.then(|| LoaderError::Request("fallback".into()))
      );
      assert_eq!(
        relay.incomplete,
        history
          .blocked
          .map(|timestamp| SyncIncomplete::Boundary { timestamp })
      );
      assert_eq!(
        relay.state,
        if history.blocked.is_some() {
          SyncRelayState::Incomplete
        } else {
          SyncRelayState::Complete
        }
      );
      assert!(actual.iter().all(|e| store.has_event(&e.id)));
      if history.times == [100, 90, 80, 70, 60] {
        assert_eq!(calls.lock().len(), 6);
      }
      if history.times == [110, 110, 100, 100, 90] {
        assert_eq!(calls.lock()[1], Some(100));
      }
      if history.times == [0, 0, 0, 0] {
        assert_eq!(*calls.lock(), [None, Some(0)]);
      }
    }
  }
}

#[tokio::test]
async fn silent_and_changing_page_caps_preserve_bounds_through_every_inclusive_retry() {
  for advertised in [None, Some(100)] {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let log = calls.clone();
    let notes = |times: &[u64]| {
      times
        .iter()
        .map(|&time| event(&time.to_string(), time))
        .collect::<Vec<_>>()
    };
    let data = notes(&[120, 110, 100, 90, 80, 70]);
    let rows = paginated_sync_loader(
      Arc::new(move |_, filters, options| {
        assert!(options.auth.on_auth_required.is_some());
        let block = &filters[0];
        assert_eq!(block.since, Some(80));
        assert_eq!(block.limit, Some(advertised.unwrap_or(500)));
        log.lock().push(block.until.unwrap());
        values(
          data
            .iter()
            .filter(|e| block.matches(e))
            .take(2)
            .cloned()
            .collect(),
        )
      }),
      RELAY,
      Filter {
        since: Some(80),
        until: Some(110),
        ..Default::default()
      },
      PaginatedSyncLoaderOptions {
        max_limit: advertised,
        ..Default::default()
      },
    );
    assert_eq!(collect(rows).await, notes(&[110, 100, 90, 80]));
    assert_eq!(*calls.lock(), [110, 100, 90, 80]);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let log = calls.clone();
    let data = notes(&[110, 100, 90, 80, 70]);
    let rows = paginated_sync_loader(
      Arc::new(move |_, filters, _| {
        let block = &filters[0];
        log.lock().push(block.until);
        let limit = if block.until.is_none() { 3 } else { 1 };
        values(
          data
            .iter()
            .filter(|e| block.matches(e))
            .take(limit)
            .cloned()
            .collect(),
        )
      }),
      RELAY,
      Filter::default(),
      Default::default(),
    );
    assert_eq!(collect(rows).await, notes(&[110, 100, 90, 80, 70]));
    assert_eq!(
      *calls.lock(),
      [
        None,
        Some(90),
        Some(89),
        Some(80),
        Some(79),
        Some(70),
        Some(69)
      ]
    );
  }
}

#[tokio::test]
async fn sync_retains_since_overlapping_pages_and_ignores_outside_and_duplicate_frames() {
  let cases = [
    (
      vec![vec![100, 90], vec![90, 80], vec![80], vec![]],
      None,
      None,
      2,
      vec![100, 90, 80],
      vec![None, Some(90), Some(80), Some(79)],
    ),
    (
      vec![vec![100, 90], vec![80], vec![]],
      Some(75),
      Some(105),
      2,
      vec![100, 90, 80],
      vec![Some(105), Some(90), Some(80)],
    ),
    (
      vec![vec![100, 90], vec![90]],
      Some(90),
      Some(105),
      2,
      vec![100, 90],
      vec![Some(105), Some(90)],
    ),
    (
      vec![vec![110, 95, 80]; 3],
      Some(90),
      Some(100),
      3,
      vec![95],
      vec![Some(100), Some(95), Some(94)],
    ),
    (
      vec![vec![100]; 3],
      None,
      None,
      1,
      vec![100],
      vec![None, Some(100), Some(99)],
    ),
    (
      vec![vec![100, 100], vec![100, 100], vec![]],
      None,
      None,
      2,
      vec![100],
      vec![None, Some(100), Some(99)],
    ),
  ];
  for (pages, since, until, limit, expected, history) in cases {
    let log = Arc::new(Mutex::new(Vec::new()));
    let calls = log.clone();
    let pages = Mutex::new(pages.into_iter());
    let methods = SyncLoaderMethods::new(move |_, blocks, opts| {
      assert!(opts.auth.on_auth_required.is_some());
      assert_eq!(blocks[0].since, since);
      assert_eq!(blocks[0].limit, Some(limit));
      calls.lock().push(blocks[0].until);
      values(
        pages
          .lock()
          .next()
          .unwrap()
          .into_iter()
          .map(|time| event(&time.to_string(), time))
          .collect(),
      )
    });
    let mut request = single();
    request.filter = Filter {
      since,
      until,
      ..Default::default()
    };
    request.limit = limit;
    let (events, status) = finish(loader(methods).load(request)).await;
    assert_eq!(*log.lock(), history);
    assert_eq!(
      events.iter().map(|e| e.created_at).collect::<Vec<_>>(),
      expected
    );
    assert_eq!(status.relays[RELAY].count, events.len());
    if expected == [100] {
      assert_eq!(
        status.relays[RELAY].incomplete,
        Some(SyncIncomplete::Boundary { timestamp: 100 })
      );
    }
  }
}

#[tokio::test(start_paused = true)]
async fn standalone_sync_strategies_forward_failures_and_release_each_cancelled_request() {
  for use_sync in [false, true] {
    for mode in ["empty", "error", "cancel", "timeout"] {
      let closed = Arc::<AtomicUsize>::default();
      let calls = Arc::<AtomicUsize>::default();
      let make = {
        let requests = calls.clone();
        let endings = closed.clone();
        move || {
          requests.fetch_add(1, Ordering::SeqCst);
          let source = match mode {
            "empty" => values(Vec::<Event>::new()),
            "error" => rx::throw_error(LoaderError::Request("closed".into())),
            _ => never(),
          };
          let endings = endings.clone();
          source
            .do_finally(move || {
              endings.fetch_add(1, Ordering::SeqCst);
            })
            .into_cloneable_boxed()
        }
      };
      let stream = if use_sync {
        negentropy_loader(
          Arc::new(move |_, _, _| make().map(SyncResult::from).into_cloneable_boxed()),
          RELAY,
          Filter::default(),
          Default::default(),
        )
      } else {
        paginated_sync_loader(
          Arc::new(move |_, _, _| make()),
          RELAY,
          Filter::default(),
          Default::default(),
        )
      };
      assert_eq!(calls.load(Ordering::SeqCst), 0);
      let mut active = open(stream);
      settle().await;
      match mode {
        "empty" => assert_eq!(active.next().await, None),
        "error" => assert_eq!(
          active.next().await,
          Some(Err(LoaderError::Request("closed".into())))
        ),
        "timeout" => assert_eq!(active.next().await, Some(Err(LoaderError::Timeout))),
        _ => drop(active),
      }
      settle().await;
      assert_eq!(calls.load(Ordering::SeqCst), 1);
      assert_eq!(closed.load(Ordering::SeqCst), 1);
    }
  }
}

#[tokio::test]
async fn pool_filter_and_sync_options_apply_before_discovery_on_an_immediate_hot_list() {
  #[derive(Clone, Default)]
  struct Pool(Arc<AtomicUsize>);
  impl SyncLoaderPool for Pool {
    type Relay = Self;
    fn relay(&self, url: &str) -> Result<Self, LoaderError> {
      assert_eq!(url, RELAY);
      Ok(self.clone())
    }
    fn filter_relays(&self, urls: &[String]) -> Vec<String> {
      assert_eq!(urls, [RELAY, TWO]);
      urls[..1].to_vec()
    }
  }
  impl SyncLoaderRelay for Pool {
    fn request(&self, _: Vec<Filter>, _: SyncMethodOptions) -> Load<Event> {
      panic!("unexpected fallback")
    }
    fn get_supported(&self) -> Load<Option<Vec<u64>>> {
      values(vec![Some(vec![1, 77])])
    }
    fn get_limitations(&self) -> Load<Option<usize>> {
      values(vec![None])
    }
    fn sync(&self, _: &EventStore, filter: Filter, options: SyncMethodOptions) -> Load<SyncResult> {
      assert_eq!(filter, Filter::default());
      assert_eq!(options.auth.auth_retries, 2);
      assert_eq!(options.auth.auth_timeout, Some(Duration::from_secs(5)));
      assert!(options.auth.on_auth_required.is_some());
      self.0.fetch_add(1, Ordering::SeqCst);
      values(vec![event("received", 1).into()])
    }
  }
  let pool = Pool::default();
  let options = SyncLoaderOptions::new(pool.clone(), EventStore::unverified());
  let mut relays = Subject::<Vec<String>, LoaderError>::shared();
  let mut request = SyncLoadRequest::new(
    Input::Live(relays.clone().into_cloneable_boxed()),
    Filter::default(),
  );
  request.method_options.auth.auth_retries = 2;
  request.method_options.auth.auth_timeout = Some(Duration::from_secs(5));
  request.method_options.auth.on_auth_required = Some(Arc::new(|_| Box::pin(async { Ok(()) })));
  let result = create_sync_loader(options).load(request);
  let events = open(result.events);
  let status = open(result.status);
  let _ = relays.on_next(vec![RELAY.into(), TWO.into()]);
  relays.on_termination(Termination::Completed);
  assert_eq!(events.collect::<Vec<_>>().await, [Ok(event("received", 1))]);
  let states = status.try_collect::<Vec<_>>().await.unwrap();
  let last = states.last().unwrap();
  assert!(last.done);
  assert_eq!(last.relays[TWO].state, SyncRelayState::Skipped);
  assert_eq!(pool.0.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn live_negentropy_delivers_received_events_before_completion_and_ignores_outgoing_results() {
  let mut source = Subject::<SyncResult, LoaderError>::shared();
  let replies = source.clone();
  let mut methods = SyncLoaderMethods::new(|_, _, _| panic!("unexpected fallback"));
  methods.get_supported = Arc::new(|_| values(vec![Some(vec![77])]));
  methods.sync = Some(Arc::new(move |_, _, _| {
    replies.clone().into_cloneable_boxed()
  }));
  let mut request = single();
  request.timeout = None;
  let result = loader(methods).load(request);
  let mut events = open(result.events);
  settle().await;
  let mut status = read(result.status);
  let _ = source.on_next(SyncResult::Sent {
    from: RELAY.into(),
    event: event("sent", 3),
    response: PublishAck {
      accepted: true,
      message: "".into(),
    },
  });
  let _ = source.on_next(SyncResult::SendFailed {
    from: RELAY.into(),
    event: event("failed", 2),
    error: LoaderError::Request("rejected".into()),
  });
  let _ = source.on_next(SyncResult::RelayFailed {
    from: TWO.into(),
    error: LoaderError::Request("offline".into()),
  });
  let _ = source.on_next(SyncResult::Received {
    from: RELAY.into(),
    event: event("received", 1),
  });
  assert_eq!(events.next().await, Some(Ok(event("received", 1))));
  assert!(!status.next().await.unwrap().unwrap().done);
  source.on_termination(Termination::Completed);
  assert!(events.next().await.is_none());
  assert_eq!(
    status
      .try_collect::<Vec<_>>()
      .await
      .unwrap()
      .last()
      .unwrap()
      .loaded,
    1
  );
}

#[tokio::test(start_paused = true)]
async fn duplicate_sync_bursts_coalesce_progress_and_release_all_watchdogs() {
  for negentropy in [false, true] {
    let mut source = Subject::<Event, LoaderError>::shared();
    let pages = source.clone();
    let replies = source.clone();
    let mut methods = SyncLoaderMethods::new(move |_, _, _| pages.clone().into_cloneable_boxed());
    methods.get_supported =
      Arc::new(move |_| values(vec![Some(vec![if negentropy { 77 } else { 1 }])]));
    methods.get_max_limit = Some(Arc::new(|_| values(vec![Some(20_000)])));
    methods.sync = Some(Arc::new(move |_, _, _| {
      replies.clone().map(SyncResult::from).into_cloneable_boxed()
    }));
    let mut request = SyncLoadRequest::new(vec![RELAY.into(), TWO.into()], Filter::default());
    request.limit = 20_000;
    let states = open(loader(methods).load(request).status);
    settle().await;
    let start = Instant::now();
    for index in 0..10_000 {
      let _ = source.on_next(event(&format!("{index:064x}"), 100_000 - index));
    }
    source.on_termination(Termination::Completed);
    let status = states.try_collect::<Vec<_>>().await.unwrap();
    let last = status.last().unwrap();
    assert!(last.done);
    assert_eq!(last.loaded, 10_000);
    assert_eq!(last.relays[RELAY].count, 10_000);
    assert_eq!(last.relays[TWO].count, 10_000);
    assert_eq!(start.elapsed(), Duration::ZERO);
    assert!(status.len() <= 8);
  }
}

#[tokio::test(start_paused = true)]
async fn watchdog_and_request_teardown_follow_completion_error_disabled_and_cancelled_paths() {
  for ending in ["complete", "error", "disabled", "cancel"] {
    let input = Subject::<Event, LoaderError>::shared();
    let replies = input.clone();
    let stopped = Arc::<AtomicUsize>::default();
    let closed = stopped.clone();
    let methods = SyncLoaderMethods::new(move |_, _, _| {
      let ending = closed.clone();
      replies
        .clone()
        .do_finally(move || {
          ending.fetch_add(1, Ordering::SeqCst);
        })
        .into_cloneable_boxed()
    });
    let mut request = single();
    request.timeout = (ending != "disabled").then_some(Duration::from_millis(100));
    let status = open(loader(methods).load(request).status);
    settle().await;
    if ending == "disabled" {
      advance(Duration::from_secs(1)).await;
      settle().await;
    }
    assert_eq!(stopped.load(Ordering::SeqCst), 0);
    if ending == "complete" || ending == "error" {
      let terminal = if ending == "complete" {
        Termination::Completed
      } else {
        Termination::Error(LoaderError::Timeout)
      };
      input.on_termination(terminal);
      let status = status.try_collect::<Vec<_>>().await.unwrap();
      let relay = &status.last().unwrap().relays[RELAY];
      assert_eq!(
        relay.state,
        if ending == "complete" {
          SyncRelayState::Complete
        } else {
          SyncRelayState::Error
        }
      );
    } else {
      drop(status);
    }
    settle().await;
    assert_eq!(stopped.load(Ordering::SeqCst), 1);
    advance(Duration::from_secs(2)).await;
    assert_eq!(stopped.load(Ordering::SeqCst), 1);
  }
}

#[tokio::test]
async fn all_terminal_auth_failures_keep_the_original_error_and_do_not_trigger_fallback_or_retries()
{
  use crate::loaders::pool::pooled_error;
  use crate::relay::{
    PooledRelayError, RelayClientError, SyncError,
    group::{is_request_auth_failure, is_sync_auth_failure},
  };
  for cause in [
    RelayClientError::<()>::AuthRequired("sign in".into()),
    RelayClientError::AuthTimeout("sign in".into()),
    RelayClientError::AuthHandler {
      reason: "sign in".into(),
      cause: "failed".into(),
    },
    RelayClientError::AuthChallengeStale,
    RelayClientError::AuthChallengeChanged,
    RelayClientError::AuthChallengeTimeout(Duration::from_secs(5)),
  ] {
    let error = pooled_error(
      PooledRelayError::Relay(SyncError::Relay(cause)),
      is_sync_auth_failure,
    );
    let LoaderError::Authentication(LoaderAuthError::Relay(original)) = &error else {
      panic!("lost auth failure")
    };
    assert!(original.downcast_ref::<SyncError<()>>().is_some());
    assert_ne!(error, LoaderError::Authentication("sign in".into()));
    let mut methods = SyncLoaderMethods::new(|_, _, _| panic!("auth failure must not fall back"));
    methods.get_supported = Arc::new(|_| values(vec![Some(vec![77])]));
    let failure = error.clone();
    methods.sync = Some(Arc::new(move |_, _, _| rx::throw_error(failure.clone())));
    let (events, status) = finish(loader(methods).load(single())).await;
    assert!(events.is_empty());
    assert_eq!(status.relays[RELAY].state, SyncRelayState::Error);
    assert_eq!(status.relays[RELAY].error.as_ref(), Some(&error));
    assert!(status.relays[RELAY].fallback_reason.is_none());
  }
  let calls = Arc::<AtomicUsize>::default();
  let attempts = calls.clone();
  let error = pooled_error(
    PooledRelayError::Relay(RelayClientError::<()>::AuthRequired("sign in".into())),
    is_request_auth_failure,
  );
  let failure = error.clone();
  let methods = SyncLoaderMethods::new(move |_, _, _| {
    attempts.fetch_add(1, Ordering::SeqCst);
    rx::throw_error(failure.clone())
  });
  let (_, status) = finish(loader(methods).load(single())).await;
  assert_eq!(status.relays[RELAY].error.as_ref(), Some(&error));
  assert_eq!(calls.load(Ordering::SeqCst), 1);
}
