use super::*;
use crate::helpers::is_from_relay;
use crate::rx::{self, DeliveryError, Rx};
use crate::streams::Capacity;

mod never_matching;

async fn latest<T: Send + 'static>(source: Rx<T>) -> T {
  tokio::time::timeout(SECOND * 3, rx::first_value_from(source))
    .await
    .unwrap()
    .unwrap()
}

fn values<T: Send + 'static, E: Send + 'static>(
  source: Rx<T, E>,
) -> BoxStream<Result<T, DeliveryError<E>>> {
  rx::try_bounded(source, Capacity::new(32).unwrap())
}

async fn read<T: Send + 'static, E: Send + fmt::Debug + 'static>(
  stream: &mut BoxStream<Result<T, DeliveryError<E>>>,
) -> T {
  tokio::time::timeout(SECOND * 3, stream.next())
    .await
    .unwrap()
    .unwrap()
    .unwrap()
}

async fn sent(wire: &TestWire, count: usize) {
  tokio::time::timeout(SECOND * 3, async {
    while wire.values().len() < count {
      tokio::task::yield_now().await;
    }
  })
  .await
  .unwrap();
  assert_eq!(wire.values().len(), count);
}

#[test]
fn relay_rx_ready_replays_and_emits_every_transition_without_a_tokio_executor() {
  use crate::rx::{Flow, ObservableExt, Termination};
  let (wire, relay) = pair();
  let seen = Arc::new(Mutex::new(Vec::new()));
  let record = seen.clone();
  let closed = Arc::new(AtomicBool::new(false));
  let completed = closed.clone();
  let _subscriber = relay.ready_observable().subscribe_with_callback(
    move |ready| {
      record.lock().push(ready);
      Flow::Continue(())
    },
    move |end| completed.store(end == Termination::Completed, Ordering::SeqCst),
  );
  assert_eq!(*seen.lock(), [true]);
  relay.set_ready(false);
  relay.set_ready(true);
  relay.close();
  assert_eq!(*seen.lock(), [true, false, true, false]);
  assert!(closed.load(Ordering::SeqCst));
  assert!(wire.values().is_empty());
}

#[tokio::test]
async fn relay_rx_preserves_duplicate_notices_and_each_challenge_in_a_single_transport_burst() {
  for limit in [0, 1, 3] {
    let (wire, relay) = pair();
    let relay = relay.with_runtime_options(RelayOptions {
      notice_limit: limit,
      ..Default::default()
    });
    let mut history = values(relay.notices_observable());
    let mut notices = values(relay.notice_observable());
    let mut challenges = values(relay.challenge_observable());
    assert_eq!(read(&mut history).await, Vec::<String>::new());
    assert_eq!(read(&mut challenges).await, None);
    pending(&mut notices);
    let messages = ["duplicate", "duplicate", "third", "fourth"];
    for message in messages {
      wire.reply(json!(["NOTICE", message]));
      wire.reply(json!(["AUTH", message]));
    }
    for (index, message) in messages.into_iter().enumerate() {
      assert_eq!(read(&mut notices).await, message);
      assert_eq!(read(&mut challenges).await.as_deref(), Some(message));
      if limit > 0 {
        let end = index + 1;
        assert_eq!(
          read(&mut history).await,
          messages[end.saturating_sub(limit)..end]
        );
      }
    }
    pending(&mut history);
    wire.disconnect(ConnectionError::RemoteClosed(None));
    assert_eq!(read(&mut challenges).await, None);
    if limit > 0 {
      assert!(read(&mut history).await.is_empty());
    }
    pending(&mut history);
    assert!(wire.values().is_empty());
  }
}

#[tokio::test]
async fn relay_rx_lifecycle_and_message_notifications_are_passive_and_bounded() {
  let (wire, relay) = pair();
  let mut messages = values(relay.message_observable());
  let mut notices = values(relay.notice_observable());
  let mut opened = values(relay.open_observable());
  let mut closing = values(relay.closing_observable());
  let mut closed = values(relay.close_observable());
  pending(&mut messages);
  pending(&mut notices);
  pending(&mut opened);
  pending(&mut closing);
  pending(&mut closed);
  tokio::task::yield_now().await;
  assert_eq!(wire.channel.receiver_count(), 1);
  assert!(latest(relay.ready_observable()).await);
  assert!(!latest(relay.connected_observable()).await);
  assert_eq!(latest(relay.attempts_observable()).await, 0);
  assert_eq!(latest(relay.error_observable()).await, None);
  assert_eq!(
    latest(relay.status_observable()).await,
    relay.current_status()
  );
  wire.connection(ConnectionEvent::Opened);
  read(&mut opened).await;
  wire.reply(json!(["AUTH", "token"]));
  wire.reply(json!(["NOTICE", "notice"]));
  assert_eq!(
    read(&mut messages).await,
    RelayMessage::Auth("token".into())
  );
  assert_eq!(read(&mut notices).await, "notice");
  assert_eq!(
    read(&mut messages).await,
    RelayMessage::Notice("notice".into())
  );
  assert_eq!(
    latest(relay.challenge_observable()).await,
    Some("token".to_owned())
  );
  assert_eq!(latest(relay.notices_observable()).await, ["notice"]);
  assert_eq!(
    latest(relay.last_message_at_observable()).await,
    relay.last_message_at()
  );
  assert!(latest(relay.connected_observable()).await);
  wire.disconnect(ConnectionError::RemoteClose {
    code: 4000,
    reason: "reason".into(),
  });
  let error = read(&mut closed).await;
  assert!(!error.was_clean);
  assert_eq!(error.code, 4000);
  assert_eq!(error.reason, "reason");
  assert!(latest(relay.error_observable()).await.is_some());
  assert_eq!(latest(relay.attempts_observable()).await, 1);
  relay.close();
  read(&mut closing).await;
  assert!(messages.next().await.is_none());
  assert!(wire.values().is_empty());
}

#[tokio::test]
async fn relay_rx_auth_state_replays_pending_accepted_and_per_key_identity() {
  let (wire, relay) = pair();
  let mut state = rx::latest(relay.authenticated_for_observable(vec!["alice".to_owned()]));
  assert_eq!(state.next().await, Some(false));
  let mut login = values(relay.auth_observable(event("login")));
  pending(&mut login);
  sent(&wire, 1).await;
  assert_eq!(
    latest(relay.authentication_observable()).await,
    Some(event("login"))
  );
  assert_eq!(
    latest(relay.authentication_response_observable()).await,
    None
  );
  let snapshot = latest(relay.authentications_observable()).await;
  assert_eq!(snapshot["alice"].response, None);
  wire.reply(json!(["OK", "login", true, "welcome"]));
  let response = read(&mut login).await;
  assert!(response.ok);
  assert_eq!(response.from, URL);
  assert_eq!(response.error, None);
  assert_eq!(state.next().await, Some(true));
  assert!(latest(relay.authenticated_observable()).await);
  assert_eq!(
    latest(relay.authenticated_as_observable()).await,
    Some("alice".to_owned())
  );
  assert_eq!(
    latest(relay.authenticated_pubkeys_observable()).await,
    ["alice"]
  );
  assert_eq!(
    latest(relay.authentication_response_observable()).await,
    Some(response)
  );
  assert_eq!(
    latest(relay.authentications_observable()).await,
    relay.authentications()
  );
  wire.disconnect(ConnectionError::RemoteClosed(None));
  assert_eq!(state.next().await, Some(false));
}

#[tokio::test]
async fn relay_rx_subscription_shares_a_single_req_until_the_last_consumer_detaches() {
  let (wire, relay) = pair();
  let source = relay.subscription_observable(vec![Filter::default()], None);
  assert!(wire.values().is_empty());
  let mut first = values(source.clone());
  let mut second = values(source.clone());
  pending(&mut first);
  pending(&mut second);
  sent(&wire, 1).await;
  let id = wire.last_id();
  assert_eq!(
    latest(relay.reqs_observable()).await[&id],
    [Filter::default()]
  );
  wire.reply(json!(["EVENT", id, event("shared")]));
  assert_eq!(
    read(&mut first).await,
    SubscriptionEvent::Event(event("shared"))
  );
  assert_eq!(
    read(&mut second).await,
    SubscriptionEvent::Event(event("shared"))
  );
  drop(first);
  wire.reply(json!(["EOSE", id]));
  assert_eq!(read(&mut second).await, SubscriptionEvent::Eose);
  assert_eq!(wire.values().len(), 1);
  drop(second);
  sent(&wire, 2).await;
  assert_eq!(wire.values()[1], json!(["CLOSE", id]));
  let mut fresh = values(source);
  pending(&mut fresh);
  sent(&wire, 3).await;
  assert_eq!(wire.last_id(), id);
  drop(fresh);
  sent(&wire, 4).await;
  let mut invalid = values(relay.subscription_observable(
    vec![Filter::default()],
    Some(RelaySubscriptionOptions {
      id: Some(String::new()),
      ..Default::default()
    }),
  ));
  let error = invalid.next().await.unwrap().unwrap_err();
  assert!(
    matches!(error,DeliveryError::Source(RelayClientFailure{url,error:ClientError::InvalidInput(_)}) if url == URL)
  );
  assert!(invalid.next().await.is_none());
}

#[tokio::test]
async fn relay_rx_req_preserves_relay_origin_and_filters_custom_messages() {
  let (wire, relay) = pair();
  let mut req = values(relay.req_observable(Filter::default(), Some("raw".into())));
  assert!(matches!(read(&mut req).await, RelayReqMessage::Open{ref from,..} if from==URL));
  wire.reply(json!(["CLOSED", "raw", "done"]));
  assert_eq!(
    read(&mut req).await,
    RelayReqMessage::Closed {
      from: URL.into(),
      id: "raw".into(),
      reason: "done".into()
    }
  );
  assert!(req.next().await.is_none());
  let mut request = values(relay.request_cached_observable(Filter::default(), None));
  pending(&mut request);
  sent(&wire, 2).await;
  let id = wire.last_id();
  wire.reply(json!(["EVENT", id, event("cached")]));
  wire.reply(json!(["EOSE", id]));
  let received = read(&mut request).await;
  assert!(is_from_relay(&received, URL));
  assert!(request.next().await.is_none());
  sent(&wire, 3).await;
  let mut custom = values(relay.multiplex_observable(
    ClientMessage::Custom(vec![json!("PING")]),
    None,
    |m| matches!(m, RelayMessage::Notice(_)),
  ));
  pending(&mut custom);
  sent(&wire, 4).await;
  wire.reply(json!(["AUTH", "ignored"]));
  wire.reply(json!(["NOTICE", "pong"]));
  assert_eq!(read(&mut custom).await, RelayMessage::Notice("pong".into()));
}

#[tokio::test]
async fn relay_rx_raw_event_and_multiplex_start_one_exchange_per_subscription() {
  let (wire, relay) = pair();
  let sample = event("one");
  let source = relay.event_observable(sample.clone());
  let mut first = values(source.clone());
  let mut second = values(source);
  pending(&mut first);
  pending(&mut second);
  sent(&wire, 2).await;
  assert_eq!(
    wire.values(),
    [json!(["EVENT", sample]), json!(["EVENT", sample])]
  );
  wire.reply(json!(["OK", "one", true, "accepted"]));
  assert!(read(&mut first).await.ok);
  assert!(read(&mut second).await.ok);
  assert!(first.next().await.is_none());
  assert!(second.next().await.is_none());
  let source = relay.multiplex_observable(
    ClientMessage::Req {
      id: "custom".into(),
      filters: vec![Filter::default()],
    },
    Some(ClientMessage::Close {
      id: "custom".into(),
    }),
    |message| matches!(message, RelayMessage::Notice(_)),
  );
  let mut first = values(source.clone());
  let mut second = values(source);
  pending(&mut first);
  pending(&mut second);
  sent(&wire, 4).await;
  wire.reply(json!(["NOTICE", "ok"]));
  assert_eq!(read(&mut first).await, RelayMessage::Notice("ok".into()));
  assert_eq!(read(&mut second).await, RelayMessage::Notice("ok".into()));
  drop(first);
  sent(&wire, 5).await;
  drop(second);
  sent(&wire, 6).await;
  assert_eq!(
    &wire.values()[2..],
    &[
      json!(["REQ", "custom", {}]),
      json!(["REQ", "custom", {}]),
      json!(["CLOSE", "custom"]),
      json!(["CLOSE", "custom"]),
    ]
  );
}

#[tokio::test]
async fn relay_rx_count_and_publish_respect_defaults_and_explicit_options() {
  let (wire, relay) = pair();
  for (i, option) in [None, Some(RelayCountOptions::default())]
    .into_iter()
    .enumerate()
  {
    let mut count = values(relay.count_observable(vec![Filter::default()], option));
    pending(&mut count);
    sent(&wire, i + 1).await;
    wire.reply(json!(["COUNT",wire.last_id(),{"count":3}]));
    assert_eq!(read(&mut count).await.count, 3);
  }
  let mut raw = values(relay.event_observable(event("raw")));
  pending(&mut raw);
  sent(&wire, 3).await;
  wire.reply(json!(["OK", "raw", false, "blocked"]));
  assert_eq!(read(&mut raw).await.error.unwrap().reason, "blocked");
  let mut publish = values(relay.publish_observable(event("post"), None));
  pending(&mut publish);
  sent(&wire, 4).await;
  wire.reply(json!(["OK", "post", true, "accepted"]));
  assert!(read(&mut publish).await.ok);
}

#[tokio::test]
async fn relay_auth_gate_observable_distinguishes_overlapping_manual_phases() {
  let gate = AuthPhaseGate::new();
  let mut states = rx::latest(gate.active_observable());
  assert_eq!(states.next().await, Some(false));
  gate.begin();
  assert_eq!(states.next().await, Some(true));
  gate.begin();
  gate.end();
  tokio::task::yield_now().await;
  pending(&mut states);
  gate.end();
  assert_eq!(states.next().await, Some(false));
  gate.end();
  assert!(!gate.active());
  drop(gate);
  assert!(states.next().await.is_none());
}

#[tokio::test]
async fn relay_rx_count_shares_a_single_wire_exchange_and_releases_without_close() {
  let (wire, relay) = pair();
  let source = relay.count_observable(
    vec![Filter::default()],
    Some(RelayCountOptions {
      id: Some("shared-count".into()),
      ..Default::default()
    }),
  );
  let mut a = values(source.clone());
  let mut b = values(source.clone());
  let mut c = values(source);
  pending(&mut a);
  pending(&mut b);
  pending(&mut c);
  sent(&wire, 1).await;
  assert_eq!(wire.values(), [json!(["COUNT", "shared-count", {}])]);
  drop(a);
  wire.reply(json!(["COUNT","shared-count",{"count":7}]));
  assert_eq!(read(&mut b).await.count, 7);
  assert_eq!(read(&mut c).await.count, 7);
  assert!(b.next().await.is_none());
  assert!(c.next().await.is_none());
  assert_eq!(wire.values().len(), 1);
}

#[tokio::test]
async fn relay_custom_send_and_latest_hundred_notices_preserve_read_snapshots() {
  let (wire, relay) = pair();
  relay
    .send(ClientMessage::Custom(vec![
      json!("CUSTOM"),
      json!("message"),
    ]))
    .await
    .unwrap();
  assert_eq!(wire.values(), [json!(["CUSTOM", "message"])]);
  let mut first = Vec::new();
  for number in 0..105 {
    wire.reply(json!(["NOTICE", number.to_string()]));
    if number == 4 {
      first = relay.notices();
    }
    if number % 20 == 0 {
      tokio::task::yield_now().await;
    }
  }
  assert_eq!(first, ["0", "1", "2", "3", "4"]);
  assert_eq!(
    relay.notices(),
    (5..105).map(|i| i.to_string()).collect::<Vec<_>>()
  );
}

#[tokio::test]
async fn relay_rx_generated_ids_belong_to_the_shared_operation_across_cold_activations() {
  let (wire, relay) = pair();
  let req = relay.req_observable(
    Filter::default(),
    RelayReqOptions {
      verify_event: Some(Arc::new(|event| event.id == "allowed")),
      ..Default::default()
    },
  );
  let count = relay.count_observable(Filter::default(), None);
  let request = relay.request_observable(Filter::default(), None);
  let mut previous = None;
  for offset in [0, 5] {
    let mut raw = values(req.clone());
    read(&mut raw).await;
    let req_id = wire.last_id();
    wire.reply(json!(["EVENT", req_id, event("denied")]));
    wire.reply(json!(["EVENT", req_id, event("allowed")]));
    assert_eq!(
      read(&mut raw).await,
      RelayReqMessage::Event {
        from: URL.into(),
        id: req_id.clone(),
        event: event("allowed"),
      }
    );
    drop(raw);
    sent(&wire, offset + 2).await;
    let mut total = values(count.clone());
    pending(&mut total);
    sent(&wire, offset + 3).await;
    let count_id = wire.last_id();
    wire.reply(json!(["COUNT",count_id,{"count":31}]));
    assert_eq!(read(&mut total).await.count, 31);
    assert!(total.next().await.is_none());
    let mut finite = values(request.clone());
    pending(&mut finite);
    sent(&wire, offset + 4).await;
    let finite_id = wire.last_id();
    wire.reply(json!(["EOSE", finite_id]));
    assert!(finite.next().await.is_none());
    sent(&wire, offset + 5).await;
    assert_ne!(req_id, count_id);
    assert_ne!(finite_id, count_id);
    assert_ne!(req_id, finite_id);
    let ids = (req_id, count_id, finite_id);
    if let Some(first) = previous.replace(ids.clone()) {
      assert_eq!(ids, first);
    }
  }
  let mut anonymous = values(relay.req_observable(Filter::default(), None));
  read(&mut anonymous).await;
  assert_ne!(wire.last_id(), previous.unwrap().0);
}

#[tokio::test]
async fn relay_req_registry_replays_snapshots_and_preserves_every_synchronous_revision() {
  use crate::rx::{Flow, ObservableExt, Termination};
  use std::collections::BTreeMap;
  let (wire, relay) = pair();
  let first = filter(json!({"kinds":[1]}));
  let second = filter(json!({"kinds":[0]}));
  let mut a = relay.raw_req(first.clone(), Some("a".into())).activate();
  item(&mut a).await;
  let original = relay.reqs();
  let mut b = relay.raw_req(second.clone(), Some("b".into())).activate();
  item(&mut b).await;
  drop(a);
  assert_eq!(
    original,
    BTreeMap::from([("a".to_owned(), vec![first.clone()])])
  );
  let current = relay.reqs();
  assert_eq!(current, BTreeMap::from([("b".to_owned(), vec![second])]));
  let records = Arc::new(Mutex::new(Vec::new()));
  let complete = Arc::new(AtomicBool::new(false));
  let captured = records.clone();
  let finished = complete.clone();
  let _subscription = relay.reqs_observable().subscribe_with_callback(
    move |record| {
      captured.lock().push(record);
      Flow::Continue(())
    },
    move |termination| finished.store(termination == Termination::Completed, Ordering::SeqCst),
  );
  drop(b);
  let mut a = relay.raw_req(first.clone(), Some("a".into())).activate();
  item(&mut a).await;
  drop(a);
  assert_eq!(
    *records.lock(),
    [current, BTreeMap::new(), original.clone(), BTreeMap::new()]
  );
  let mut a = relay.raw_req(first, Some("a".into())).activate();
  item(&mut a).await;
  wire.lag(3);
  assert_eq!(failure(&mut a).await, ClientError::Lagged { missed: 3 });
  assert_eq!(records.lock().last(), Some(&BTreeMap::new()));
  let mut last = relay.raw_req(Filter::default(), None).activate();
  item(&mut last).await;
  relay.close();
  assert!(complete.load(Ordering::SeqCst));
  assert_eq!(records.lock().last(), Some(&BTreeMap::new()));
}

#[tokio::test]
async fn relay_socket_router_uses_one_receiver_and_separates_subscription_and_event_ids() {
  use SocketRouteKind::*;
  let (wire, relay) = pair();
  let router = relay.socket_router();
  let mut a = values(router.route(Subscription, "a"));
  let mut b = values(router.route(Subscription, "b"));
  let mut ok = values(router.route(Ok, "a"));
  pending(&mut a);
  pending(&mut b);
  pending(&mut ok);
  assert_eq!(wire.channel.receiver_count(), 2);
  for message in [
    json!(["NOTICE", "a"]),
    json!(["EVENT", "a", event("hit")]),
    json!(["EOSE", "b"]),
    json!(["OK", "a", true, "saved"]),
    json!(["COUNT","b",{"count":3}]),
    json!(["CLOSED", "a", "done"]),
  ] {
    wire.reply(message);
  }
  assert_eq!(
    read(&mut a).await,
    RelayMessage::Event {
      id: "a".into(),
      event: event("hit")
    }
  );
  assert_eq!(read(&mut b).await, RelayMessage::Eose { id: "b".into() });
  assert_eq!(
    read(&mut ok).await,
    RelayMessage::Ok {
      event_id: "a".into(),
      accepted: true,
      message: "saved".into()
    }
  );
  assert_eq!(
    read(&mut b).await,
    RelayMessage::Count {
      id: "b".into(),
      response: json!({"count":3})
    }
  );
  assert_eq!(
    read(&mut a).await,
    RelayMessage::Closed {
      id: "a".into(),
      message: "done".into()
    }
  );
  drop((a, b));
  assert_eq!(wire.channel.receiver_count(), 2);
  drop(ok);
  tokio::task::yield_now().await;
  assert_eq!(wire.channel.receiver_count(), 1);
}

#[tokio::test]
async fn relay_socket_router_resets_after_error_and_completes_every_route_on_clean_shutdown() {
  let (wire, relay) = pair();
  let router = relay.socket_router();
  for error in [true, false] {
    let mut a = values(router.route(SocketRouteKind::Subscription, "a"));
    let mut b = values(router.route(SocketRouteKind::Ok, "b"));
    pending(&mut a);
    pending(&mut b);
    wire.disconnect(ConnectionError::RemoteClose {
      code: if error { 1006 } else { 1000 },
      reason: "closed".into(),
    });
    for stream in [&mut a, &mut b] {
      if error {
        assert!(
          matches!(stream.next().await, Some(Err(DeliveryError::Source(RelayClientFailure{url,error}))) if error.is_reconnectable() && url==URL)
        );
      }
      assert!(stream.next().await.is_none());
    }
  }
  let mut exhausted = TestWire::new();
  exhausted.exhausted = true;
  let router = Relay::new(Nip01Codec::new(exhausted)).socket_router();
  let mut finished = values(router.route(SocketRouteKind::Subscription, "b"));
  assert!(finished.next().await.is_none());
}

#[tokio::test]
async fn relay_package_exports_compose_public_operators_types_and_typed_failures() {
  use crate::relay;
  use relay::RelayClientError::*;
  let relay: relay::Relay<_> = relay::Relay::new(Nip01Codec::new(TestWire::new()));
  assert_eq!(
    relay.options().information_cache_ms,
    relay::DEFAULT_INFORMATION_CACHE_MS
  );
  let signer: Arc<dyn relay::AuthSigner> =
    Arc::new(|_: relay::AuthTemplate| std::future::ready(Ok(event("proof"))));
  assert_eq!(
    signer.sign_auth(Default::default()).await,
    Ok(event("proof"))
  );
  let management = relay::RelayManagement::new(relay, signer).unwrap();
  assert_eq!(management.relay().url(), URL);
  let (pool, _driver) =
    relay::RelayPool::new(relay::WebSocketRelayFactory, Default::default()).unwrap();
  let group = relay::RelayGroup::new(pool, [URL.parse().unwrap()]).unwrap();
  assert_eq!(group.members().next().unwrap().as_str(), URL);
  assert_eq!(
    relay::RelaySyncOptions::default().direction,
    relay::SyncDirection::Receive
  );
  for error in [
    AuthRequired("login".into()),
    AuthTimeout("login".into()),
    AuthHandler {
      reason: "login".into(),
      cause: "failed".into(),
    },
    AuthChallengeChanged,
    AuthChallengeStale,
    AuthChallengeTimeout(SECOND),
    Closed("closed".into()),
    CountTimeout(SECOND),
    EventTimeout(SECOND),
    FirstResponseTimeout(SECOND),
  ] {
    let failure: relay::RelayClientFailure<ManagedSocketEvent> = error.at(URL);
    assert_eq!(failure.url, URL);
    assert!(!failure.error.to_string().is_empty());
  }
  let failures: Vec<Box<dyn std::error::Error>> = vec![
    Box::new(relay::RelayConnectionClosedError {
      url: URL.into(),
      code: 1006,
      reason: "closed".into(),
      was_clean: false,
    }),
    Box::new(relay::RelayConnectionError {
      url: URL.into(),
      cause: ConnectionError::ConnectTimeout,
    }),
    Box::new(relay::RelayCountResponseError::InvalidCount),
    Box::new(relay::RelayEventVerdictError {
      reason: "blocked".into(),
    }),
    Box::new(relay::RelayGroupError::Timeout(SECOND)),
    Box::new(relay::RelayManagementError::new(
      "auth required",
      None,
      Some(401),
    )),
  ];
  assert!(failures.iter().all(|error| !error.to_string().is_empty()));
  let empty = "00".repeat(256);
  let merged = relay::merge_hll_registers([&empty, &empty]).unwrap();
  assert_eq!(relay::estimate_hll_cardinality(&merged).unwrap(), 0.0);
  let progress = relay::RelayReqMessage::Eose {
    from: URL.into(),
    id: "read".into(),
  };
  assert!(relay::is_req_progress(&progress));
  assert!(relay::is_group_req_progress(
    &relay::GroupReqMessage::Message(progress)
  ));
  let live = relay::RelayLiveness::new(Default::default()).unwrap();
  let urls = vec![URL.to_owned()];
  assert_eq!(
    latest(relay::ignore_unhealthy_relays(
      rx::of(urls.clone()),
      live.clone()
    ))
    .await,
    urls
  );
  let pointer = crate::helpers::ProfilePointer {
    pubkey: "alice".into(),
    relays: urls.clone(),
  };
  assert_eq!(
    latest(relay::ignore_unhealthy_relays_on_pointers(
      rx::of(vec![pointer.clone()]),
      live.clone()
    ))
    .await,
    vec![pointer]
  );
  let inbox = crate::models::Mailboxes {
    inboxes: urls,
    outboxes: Vec::new(),
  };
  assert_eq!(
    latest(relay::ignore_unhealthy_mailboxes(
      rx::of(inbox.clone()),
      live
    ))
    .await,
    inbox
  );
  let store = crate::store::EventStore::unverified();
  let source = rx::from_iter([
    relay::SubscriptionEvent::Event(event("stored")),
    relay::SubscriptionEvent::Eose,
    relay::SubscriptionEvent::Event(event("after")),
  ]);
  let stored = relay::store_events(relay::complete_on_eose(source, false), store.clone());
  let events = relay::reverse_switch_map(relay::only_events(stored), |event, index| {
    rx::of((event, index))
  });
  assert_eq!(latest(events).await, (event("stored"), 0));
  assert_eq!(store.get_event("stored"), Some(event("stored")));
  assert_eq!(store.get_event("after"), None);
}

#[tokio::test]
async fn relay_rx_subscribes_to_hot_filters_before_the_first_same_turn_update_and_completion() {
  use crate::rx::{Flow, ObservableExt, Observer, Subject, Termination};
  let (wire, relay) = pair();
  let mut filters = Subject::<Filter>::shared();
  let source = filters.clone().into_cloneable_boxed();
  let observed = Arc::new(Mutex::new(Vec::new()));
  let received = observed.clone();
  let (completed, mut done) = tokio::sync::mpsc::channel(1);
  let raw = relay.req_observable(source.clone(), Some("raw".into()));
  let finite = relay.request_observable(
    source.clone(),
    Some(RelayRequestOptions {
      id: Some("finite".into()),
      ..Default::default()
    }),
  );
  let live = relay.subscription_observable(
    source,
    Some(RelaySubscriptionOptions {
      id: Some("live".into()),
      ..Default::default()
    }),
  );
  let mut finite = values(finite);
  let mut live = values(live);
  pending(&mut finite);
  pending(&mut live);
  let _raw = raw.subscribe_with_callback(
    move |value| {
      received.lock().push(value);
      Flow::Continue(())
    },
    move |termination| completed.try_send(termination).unwrap(),
  );

  // Producers can update and complete synchronously inside a caller's stack.
  // No scheduler yield between subscribing and the two filter updates.
  for kind in [1, 2] {
    let _ = filters.on_next(filter(json!({"kinds":[kind]})));
  }
  filters.on_termination(Termination::Completed);
  assert!(finite.next().await.is_none());
  assert!(live.next().await.is_none());
  sent(&wire, 9).await;
  assert_eq!(
    tokio::time::timeout(SECOND, done.recv()).await.unwrap(),
    Some(Termination::Completed)
  );
  assert_eq!(observed.lock().len(), 2);
  for id in ["raw", "finite", "live"] {
    let sent: Vec<_> = wire
      .values()
      .into_iter()
      .filter(|message| message[1] == id)
      .collect();
    assert_eq!(
      sent,
      [
        json!(["REQ",id,{"kinds":[1]}]),
        json!(["REQ",id,{"kinds":[2]}]),
        json!(["CLOSE", id]),
      ]
    );
  }
  assert!(relay.reqs().is_empty());
}

#[tokio::test]
async fn relay_rx_filter_registration_respects_readiness_and_disposal_without_activating_native_specs()
 {
  use crate::rx::{ObservableExt, Observer, Subject};
  let (wire, relay) = pair();
  let mut filters = Subject::<Filter>::shared();
  let source = filters.clone().into_cloneable_boxed();
  let calls = Arc::new(AtomicUsize::default());
  let count = calls.clone();
  let input = FilterInput::for_relay(move |_: &TestRelay| {
    count.fetch_add(1, Ordering::SeqCst);
    source.clone()
  });
  let native = relay.raw_req(input.clone(), None).activate();
  let observable = relay.req_observable(input, Some("ready".into()));
  assert_eq!(calls.load(Ordering::SeqCst), 0);
  drop(native);
  relay.set_ready(false);
  let mut stream = values(observable);
  pending(&mut stream);
  let _ = filters.on_next(filter(json!({"kinds":[0]})));
  tokio::task::yield_now().await;
  assert_eq!(calls.load(Ordering::SeqCst), 0);
  assert!(wire.values().is_empty());
  relay.set_ready(true);
  tokio::time::timeout(SECOND, async {
    while calls.load(Ordering::SeqCst) == 0 {
      tokio::task::yield_now().await;
    }
  })
  .await
  .unwrap();
  let _ = filters.on_next(filter(json!({"kinds":[1]})));
  read(&mut stream).await;
  assert_eq!(wire.values(), [json!(["REQ","ready",{"kinds":[1]}])]);
  drop(stream);
  sent(&wire, 2).await;
  let _ = filters.on_next(filter(json!({"kinds":[2]})));
  tokio::task::yield_now().await;
  assert_eq!(wire.values()[1], json!(["CLOSE", "ready"]));
  assert_eq!(wire.values().len(), 2);
}

#[tokio::test]
async fn relay_rx_synchronous_filter_termination_precedes_any_wire_request() {
  let (wire, relay) = pair();
  let filters = rx::of(vec![Filter::default()]);
  let mut raw = values(relay.req_observable(filters.clone(), None));
  let mut finite = values(relay.request_observable(filters.clone(), None));
  let mut live = values(relay.subscription_observable(filters, None));
  assert!(raw.next().await.is_none());
  assert!(finite.next().await.is_none());
  assert!(live.next().await.is_none());
  let error = Nip01EncodeError("bad filters".into());
  let source =
    FilterInput::try_observable(rx::throw_error(error.clone()), Capacity::new(1).unwrap());
  let mut invalid = values(relay.req_observable(source, None));
  assert_eq!(
    invalid.next().await,
    Some(Err(DeliveryError::Source(
      ClientError::InvalidInput(error).at(URL)
    )))
  );
  assert!(invalid.next().await.is_none());
  assert!(wire.values().is_empty());
}
