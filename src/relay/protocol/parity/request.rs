use super::*;
use crate::rx::{ObservableExt, Observer, Subject, Termination};
use crate::signers::{PrivateKeySigner, Signer};
use crate::streams::Capacity;

#[tokio::test(start_paused = true)]
async fn relay_reconnect_uses_a_constant_configured_delay_for_finite_and_live_reads() {
  let (wire, relay) = pair();
  let relay = relay.with_runtime_options(RelayOptions {
    reconnect_timer: RelayReconnectTimer::Fixed(Duration::ZERO),
    ..Default::default()
  });
  let delay = Duration::from_millis(5);
  let policy = RelaySubscriptionOptions {
    reconnect: RetryPolicy::fixed(2, delay),
    ..Default::default()
  };
  let mut finite = relay
    .request_with_options(Filter::default(), policy.clone().into())
    .activate();
  let mut live = relay
    .subscription_with_options(Filter::default(), policy)
    .activate();
  pending(&mut finite);
  pending(&mut live);
  for attempt in 1..=2 {
    wire.disconnect(ConnectionError::ConnectTimeout);
    pending(&mut finite);
    pending(&mut live);
    assert_eq!(wire.values().len(), attempt * 2);
    advance(delay).await;
    pending(&mut finite);
    pending(&mut live);
    assert_eq!(wire.values().len(), (attempt + 1) * 2);
  }
  wire.disconnect(ConnectionError::ConnectTimeout);
  assert!(failure(&mut finite).await.is_reconnectable());
  assert!(failure(&mut live).await.is_reconnectable());
}

#[tokio::test(start_paused = true)]
async fn relay_repeat_counts_total_subscriptions_and_only_delays_reopening_after_clean_closed() {
  for (resubscribe, writes) in [
    (false.into(), 1),
    (0usize.into(), 0),
    (1usize.into(), 1),
    (2usize.into(), 2),
    (true.into(), 4),
    (
      RelayRepeat {
        count: Some(2),
        delay: SECOND,
      },
      2,
    ),
  ] {
    let (wire, relay) = pair();
    let options = RelaySubscriptionOptions {
      id: Some("subscription".into()),
      resubscribe,
      ..Default::default()
    };
    let mut finite = relay
      .request_with_options(
        Filter::default(),
        RelayRequestOptions {
          id: Some("request".into()),
          ..options.clone().into()
        },
      )
      .activate();
    let mut live = relay
      .subscription_with_options(Filter::default(), options)
      .activate();
    for index in 0..writes {
      if index > 0 && !resubscribe.delay.is_zero() {
        pending(&mut finite);
        pending(&mut live);
        assert!(relay.reqs().is_empty());
        assert_eq!(wire.values().len(), index * 2);
        advance(SECOND).await;
      }
      pending(&mut finite);
      pending(&mut live);
      assert_eq!(wire.values().len(), (index + 1) * 2);
      for id in ["request", "subscription"] {
        wire.reply(json!(["CLOSED", id, ""]));
      }
    }
    if resubscribe.count.is_some() {
      assert!(finite.next().await.is_none());
      assert!(live.next().await.is_none());
    }
    assert_eq!(wire.values().len(), writes * 2);
  }
}

#[tokio::test]
async fn relay_req_filters_by_wire_id_and_local_and_tags_then_cleans_up_exactly_once() {
  let (wire, relay) = pair();
  let original = filter(json!({"&t":["x","y"]}));
  let source = relay.raw_req(original.clone(), Some("test".into()));
  let mut stream = source.activate();
  assert!(wire.values().is_empty());
  let open = item(&mut stream).await;
  assert!(!is_req_progress(&open));
  let filters = vec![filter(json!({"&t":["x","y"],"#t":["x"]}))];
  assert_eq!(
    open,
    RelayReqMessage::Open {
      from: URL.into(),
      id: "test".into(),
      filters: filters.clone()
    }
  );
  assert_eq!(relay.reqs()["test"], filters);
  assert_eq!(original.tags.len(), 1);
  let mut partial = event("filtered");
  partial.tags.pop();
  wire.reply(json!(["NOTICE", "notice"]));
  wire.reply(json!(["EVENT", "other", event("unrelated")]));
  wire.reply(json!(["EOSE", "other"]));
  wire.reply(json!(["CLOSED", "other", "ignored"]));
  wire.reply(json!(["EVENT", "test", partial]));
  pending(&mut stream);
  wire.reply(json!(["EVENT", "test", event("accepted")]));
  let message = item(&mut stream).await;
  assert!(is_req_progress(&message));
  assert_eq!(
    message,
    RelayReqMessage::Event {
      from: URL.into(),
      id: "test".into(),
      event: event("accepted")
    }
  );
  wire.reply(json!(["EOSE", "test"]));
  assert_eq!(
    item(&mut stream).await,
    RelayReqMessage::Eose {
      from: URL.into(),
      id: "test".into()
    }
  );
  wire.reply(json!(["CLOSED", "test", "done"]));
  assert_eq!(
    item(&mut stream).await,
    RelayReqMessage::Closed {
      from: URL.into(),
      id: "test".into(),
      reason: "done".into()
    }
  );
  assert!(stream.next().await.is_none());
  assert!(relay.reqs().is_empty());
  assert_eq!(wire.values().len(), 1);
  let mut again = source.activate();
  item(&mut again).await;
  drop(again);
  assert_eq!(wire.values().last().unwrap(), &json!(["CLOSE", "test"]));
  assert_eq!(wire.values().len(), 3);
}

#[tokio::test]
async fn relay_req_split_search_routes_deduplicates_and_ends_on_every_child_eose() {
  let (wire, relay) = pair();
  let mut source = relay
    .raw_req(
      vec![
        filter(json!({"search":"rust","&t":["x","y"]})),
        filter(json!({"search":"nostr"})),
        filter(json!({"kinds":[1]})),
      ],
      Some("parent".into()),
    )
    .activate();
  let open = item(&mut source).await;
  assert_eq!(
    open,
    RelayReqMessage::Open {
      from: URL.into(),
      id: "parent".into(),
      filters: vec![
        filter(json!({"search":"rust","&t":["x","y"],"#t":["x"]})),
        filter(json!({"search":"nostr"})),
        filter(json!({"kinds":[1]}))
      ]
    }
  );
  let sent = wire.values();
  assert_eq!(sent.len(), 3);
  assert_eq!(
    sent[0][2],
    json!({"search":"rust","&t":["x","y"],"#t":["x"]})
  );
  assert_eq!(sent[1][2], json!({"search":"nostr"}));
  assert_eq!(sent[2][2], json!({"kinds":[1]}));
  assert_eq!(relay.reqs().len(), 3);
  for request in &sent {
    wire.reply(json!(["EVENT", request[1], event("same")]));
  }
  assert_eq!(
    item(&mut source).await,
    RelayReqMessage::Event {
      from: URL.into(),
      id: "parent".into(),
      event: event("same")
    }
  );
  wire.reply(json!(["EOSE", sent[0][1]]));
  wire.reply(json!(["EOSE", sent[0][1]]));
  wire.reply(json!(["EOSE", sent[1][1]]));
  pending(&mut source);
  wire.reply(json!(["EOSE", sent[2][1]]));
  assert_eq!(
    item(&mut source).await,
    RelayReqMessage::Eose {
      from: URL.into(),
      id: "parent".into()
    }
  );
  drop(source);
  assert!(relay.reqs().is_empty());
  for (request, close) in sent.iter().zip(&wire.values()[3..]) {
    assert_eq!(*close, json!(["CLOSE", request[1]]));
  }
}

#[tokio::test]
async fn relay_dynamic_filter_updates_replace_one_req_and_close_when_the_producer_finishes() {
  let (wire, relay) = pair();
  let mut filters = Subject::<Vec<Filter>>::shared();
  let input = FilterInput::observable(
    filters.clone().into_cloneable_boxed(),
    Capacity::new(1).unwrap(),
  );
  let operation = relay.raw_req(input, Some("live".into()));
  let mut source = operation.activate();
  pending(&mut source);
  assert!(wire.values().is_empty());
  for kind in [1, 2] {
    let _ = filters.on_next(vec![filter(json!({"kinds":[kind]}))]);
    assert_eq!(
      item(&mut source).await,
      RelayReqMessage::Open {
        from: URL.into(),
        id: "live".into(),
        filters: vec![filter(json!({"kinds":[kind]}))]
      }
    );
    assert_eq!(
      wire.values().last().unwrap(),
      &json!(["REQ","live",{"kinds":[kind]}])
    );
  }
  assert_eq!(wire.values().len(), 2);
  let mut lagging = operation.activate();
  pending(&mut lagging);
  for _ in 0..2 {
    let _ = filters.on_next(vec![Filter::default()]);
  }
  assert_eq!(
    failure(&mut lagging).await,
    ClientError::Lagged { missed: 1 }
  );
  assert_eq!(
    failure(&mut source).await,
    ClientError::Lagged { missed: 1 }
  );
  let mut complete = operation.activate();
  pending(&mut complete);
  let _ = filters.on_next(vec![Filter::default()]);
  item(&mut complete).await;
  filters.on_termination(Termination::Completed);
  assert!(complete.next().await.is_none());
  assert_eq!(wire.values().last().unwrap(), &json!(["CLOSE", "live"]));
  assert!(relay.reqs().is_empty());
}

#[tokio::test]
async fn relay_request_and_live_subscription_expose_distinct_eose_semantics() {
  let (wire, relay) = pair();
  let input = FilterInput::factory(|relay: &TestRelay| {
    assert_eq!(relay.url(), URL);
    Ok(vec![Filter::default()])
  });
  let mut request = relay
    .request_with_options(input, Default::default())
    .activate();
  pending(&mut request);
  let id = wire.last_id();
  wire.reply(json!(["EVENT", id, event("a")]));
  wire.reply(json!(["EOSE", id]));
  wire.reply(json!(["EVENT", id, event("late")]));
  assert_eq!(item(&mut request).await, event("a"));
  assert!(request.next().await.is_none());
  assert_eq!(wire.values().last().unwrap(), &json!(["CLOSE", id]));
  let mut subscription = relay.subscription(Filter::default()).activate();
  pending(&mut subscription);
  let sub = wire.last_id();
  assert_ne!(id, sub);
  wire.reply(json!(["EOSE", sub]));
  wire.reply(json!(["EVENT", sub, event("live")]));
  assert_eq!(item(&mut subscription).await, SubscriptionEvent::Eose);
  assert_eq!(
    item(&mut subscription).await,
    SubscriptionEvent::Event(event("live"))
  );
  wire.reply(json!(["CLOSED", sub, "error: invalid"]));
  assert_eq!(
    failure(&mut subscription).await.reason(),
    Some("error: invalid")
  );
  assert!(subscription.next().await.is_none());
  assert!(relay.reqs().is_empty());
}

#[tokio::test]
async fn relay_optional_verification_uses_the_library_signer_and_rejects_tampered_content() {
  let (wire, relay) = pair();
  let signer = PrivateKeySigner::from_bytes(&[3; 32]).unwrap();
  let signed = signer
    .sign_event(AuthTemplate {
      kind: 1,
      created_at: 10,
      content: "original".into(),
      tags: vec![],
    })
    .await
    .unwrap();
  let mut invalid = signed.clone();
  invalid.content = "changed".into();
  let mut stream = relay
    .request_with_options(
      Filter::default(),
      RelayRequestOptions::default().with_verification(),
    )
    .activate();
  pending(&mut stream);
  let id = wire.last_id();
  wire.reply(json!(["EVENT", id, invalid]));
  wire.reply(json!(["EVENT", id, signed]));
  wire.reply(json!(["EOSE", id]));
  assert_eq!(item(&mut stream).await, signed);
  assert!(stream.next().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn relay_subscription_retries_only_reconnectable_failures_and_repeats_only_closed() {
  let (wire, relay) = pair();
  let relay = relay.with_runtime_options(RelayOptions {
    reconnect_timer: RelayReconnectTimer::Fixed(Duration::ZERO),
    ..Default::default()
  });
  let operation = relay.req_lifecycle(
    Filter::default(),
    RelayRequestOptions {
      reconnect: RetryPolicy::immediate(1),
      resubscribe: 2usize.into(),
      ..Default::default()
    },
  );
  let mut stream = operation.activate();
  let opened = item(&mut stream).await;
  let id = wire.last_id();
  wire.disconnect(ConnectionError::ConnectTimeout);
  assert_eq!(item(&mut stream).await, opened);
  wire.reply(json!(["EOSE", id]));
  assert!(is_req_progress(&item(&mut stream).await));
  wire.disconnect(ConnectionError::Read("second".into()));
  assert_eq!(item(&mut stream).await, opened);
  for remaining in [1, 0] {
    wire.reply(json!(["CLOSED", id, "finished"]));
    let closed = item(&mut stream).await;
    assert_eq!(
      closed,
      RelayReqMessage::Closed {
        from: URL.into(),
        id: id.clone(),
        reason: "finished".into()
      }
    );
    assert!(is_req_progress(&closed));
    if remaining > 0 {
      assert_eq!(item(&mut stream).await, opened);
    }
  }
  assert!(stream.next().await.is_none());
  assert_eq!(wire.values().len(), 4);
  let mut stream = operation.activate();
  item(&mut stream).await;
  wire.disconnect(ConnectionError::RemoteClose {
    code: 1000,
    reason: "normal".into(),
  });
  assert!(stream.next().await.is_none());
  let mut stream = operation.activate();
  item(&mut stream).await;
  wire.disconnect(ConnectionError::ConnectTimeout);
  item(&mut stream).await;
  wire.disconnect(ConnectionError::ConnectTimeout);
  assert!(failure(&mut stream).await.is_reconnectable());
}

#[tokio::test(start_paused = true)]
async fn relay_req_auth_retry_ignores_open_and_restores_budget_only_on_progress() {
  let (wire, relay) = pair();
  let gate = AuthPhaseGate::new();
  let operation = relay.req_lifecycle(
    Filter::default(),
    RelayRequestOptions {
      auth: RelayAuthOptions {
        gate: Some(gate.clone()),
        ..Default::default()
      },
      timeout: Some(SECOND * 3),
      first_response_timeout: Some(SECOND * 2),
      ..Default::default()
    },
  );
  let mut stream = operation.activate();
  let open = item(&mut stream).await;
  let id = wire.last_id();
  advance(SECOND).await;
  wire.reply(json!(["CLOSED", id, "auth-required: first"]));
  pending(&mut stream);
  assert!(gate.active());
  advance(SECOND * 8).await;
  let mut login = relay.auth(event("login")).activate();
  pending(&mut login);
  wire.reply(json!(["OK", "login", true, "ok"]));
  assert!(item(&mut login).await.accepted);
  assert_eq!(item(&mut stream).await, open);
  assert!(!gate.active());
  wire.reply(json!(["EVENT", id, event("progress")]));
  assert!(is_req_progress(&item(&mut stream).await));
  wire.reply(json!(["CLOSED", id, "auth-required: second"]));
  assert_eq!(item(&mut stream).await, open);
  wire.reply(json!(["CLOSED", id, "auth-required: exhausted"]));
  assert_eq!(
    failure(&mut stream).await.reason(),
    Some("auth-required: exhausted")
  );
  let mut raw = relay.raw_req(Filter::default(), None).activate();
  item(&mut raw).await;
  wire.reply(json!(["CLOSED", wire.last_id(), "auth-required: raw"]));
  assert_eq!(
    failure(&mut raw).await,
    ClientError::AuthRequired("auth-required: raw".into())
  );
}

#[tokio::test(start_paused = true)]
async fn relay_request_timeout_is_a_lifetime_and_first_response_requires_event_or_eose() {
  let (wire, relay) = pair();
  let options = RelayRequestOptions {
    first_response_timeout: Some(SECOND),
    timeout: Some(SECOND * 3),
    resubscribe: true.into(),
    ..Default::default()
  };
  let mut first = relay
    .request_with_options(Filter::default(), options.clone())
    .activate();
  pending(&mut first);
  wire.reply(json!(["CLOSED", wire.last_id(), "normal"]));
  pending(&mut first);
  let error = failure(&mut first).await;
  assert_eq!(error, ClientError::FirstResponseTimeout(SECOND));
  assert_eq!(error.at(URL).url, URL);
  let mut finite = relay
    .request_with_options(Filter::default(), options)
    .activate();
  pending(&mut finite);
  wire.reply(json!(["EVENT", wire.last_id(), event("stored")]));
  assert_eq!(item(&mut finite).await, event("stored"));
  advance(SECOND * 2).await;
  pending(&mut finite);
  assert_eq!(failure(&mut finite).await, ClientError::Timeout(SECOND * 3));
  assert!(relay.reqs().is_empty());
}

#[tokio::test(start_paused = true)]
async fn relay_completion_conditions_start_after_open_reset_and_combine_latest() {
  let (wire, relay) = pair();
  let options = |completion| RelayRequestOptions {
    completion: Some(completion),
    ..Default::default()
  };
  let rule = TestRelay::default_complete(SECOND * 15, None);
  relay.set_ready(false);
  let mut first = relay
    .req_lifecycle(Filter::default(), options(rule))
    .activate();
  pending(&mut first);
  advance(SECOND * 3).await;
  relay.set_ready(true);
  item(&mut first).await;
  advance(SECOND * 9).await;
  pending(&mut first);
  advance(SECOND).await;
  assert!(first.next().await.is_none());
  assert!(relay.reqs().is_empty());
  let eose = RelayCompletion::predicate(|m| matches!(m, RelayReqMessage::Eose { .. }));
  let grouped = TestRelay::complete_and(vec![
    TestRelay::after_open(eose),
    RelayCompletion::Timer(SECOND),
  ]);
  let mut stream = relay
    .req_lifecycle(Filter::default(), options(grouped))
    .activate();
  item(&mut stream).await;
  wire.reply(json!(["EOSE", wire.last_id()]));
  item(&mut stream).await;
  pending(&mut stream);
  advance(SECOND).await;
  assert!(stream.next().await.is_none());
  let complete = TestRelay::complete_or(vec![
    RelayCompletion::Timer(Duration::MAX),
    RelayCompletion::Timer(Duration::ZERO),
    RelayCompletion::Timer(SECOND),
  ]);
  let mut stream = relay
    .req_lifecycle(Filter::default(), options(complete))
    .activate();
  assert!(stream.next().await.is_none());
  let mut stream = relay
    .req_lifecycle(
      Filter::default(),
      RelayRequestOptions {
        complete: Some(Arc::new(is_req_progress)),
        ..Default::default()
      },
    )
    .activate();
  item(&mut stream).await;
  wire.reply(json!(["EOSE", wire.last_id()]));
  item(&mut stream).await;
  assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn relay_invalid_filter_and_request_transport_failures_are_terminal() {
  let (wire, relay) = pair();
  let mut invalid = relay.raw_req(Filter::default(), Some("".into())).activate();
  assert_eq!(
    failure(&mut invalid).await,
    ClientError::InvalidInput(Nip01EncodeError(
      "subscription id must contain between 1 and 64 characters".into()
    ))
  );
  let bad = FilterInput::factory(|_| Err(Nip01EncodeError("bad".to_owned())));
  let mut stream = relay.raw_req(bad, None).activate();
  assert_eq!(
    failure(&mut stream).await,
    ClientError::InvalidInput(Nip01EncodeError("bad".to_owned()))
  );
  assert!(wire.values().is_empty());
  wire.fail.lock().push_back(SendError::Stopped);
  let mut stream = relay.raw_req(Filter::default(), None).activate();
  assert_eq!(
    failure(&mut stream).await,
    ClientError::Admission(SendError::Stopped)
  );
  assert!(relay.reqs().is_empty());
  relay.close();
  let mut stream = relay.raw_req(Filter::default(), None).activate();
  assert_eq!(failure(&mut stream).await, ClientError::Cancelled);
}

#[tokio::test]
async fn relay_split_search_without_local_filters_only_creates_search_branches() {
  let (wire, relay) = pair();
  let filters = vec![
    filter(json!({"search":"one","&t":["x","y"]})),
    filter(json!({"search":"two"})),
  ];
  let mut stream = relay.raw_req(filters, None).activate();
  item(&mut stream).await;
  assert_eq!(wire.values().len(), 2);
  let first = wire.values()[0][1].clone();
  wire.reply(json!(["CLOSED", first, "closed"]));
  item(&mut stream).await;
  assert!(stream.next().await.is_none());
  assert_eq!(wire.values().len(), 3);
  assert!(relay.reqs().is_empty());
}

#[tokio::test(start_paused = true)]
async fn relay_raw_and_live_verification_options_preserve_distinct_lifetimes() {
  let (wire, relay) = pair();
  let options = RelayReqOptions {
    id: Some("no-retry".into()),
    ..Default::default()
  }
  .with_verification();
  let mut raw = relay
    .req_with_options(Filter::default(), options)
    .activate();
  assert_eq!(
    item(&mut raw).await,
    RelayReqMessage::Open {
      id: "no-retry".into(),
      from: URL.into(),
      filters: vec![Filter::default()]
    }
  );
  wire.reply(json!(["EVENT", "no-retry", event("invalid")]));
  pending(&mut raw);
  wire.reply(json!(["CLOSED", "no-retry", "auth-required: raw"]));
  assert_eq!(
    failure(&mut raw).await,
    ClientError::AuthRequired("auth-required: raw".into())
  );
  assert_eq!(wire.values(), [json!(["REQ", "no-retry", {}])]);

  let mut subscription = relay
    .subscription_with_options(
      Filter::default(),
      RelaySubscriptionOptions {
        id: Some("live".into()),
        ..Default::default()
      }
      .with_verification(),
    )
    .activate();
  pending(&mut subscription);
  advance(SECOND * 90).await;
  wire.reply(json!(["EVENT", "live", event("invalid")]));
  wire.reply(json!(["EOSE", "live"]));
  assert_eq!(item(&mut subscription).await, SubscriptionEvent::Eose);
  pending(&mut subscription);
  drop(subscription);
  assert_eq!(wire.values().last(), Some(&json!(["CLOSE", "live"])));
}

#[tokio::test]
async fn relay_observable_filter_failures_end_before_dispatch_and_expose_bounded_lag() {
  let (wire, relay) = pair();
  for lagged in [false, true] {
    let mut filters = Subject::<Vec<Filter>, Nip01EncodeError>::shared();
    let input = FilterInput::try_observable(
      filters.clone().into_cloneable_boxed(),
      Capacity::new(1).unwrap(),
    );
    let mut raw = relay.raw_req(input, None).activate();
    pending(&mut raw);
    let expected = if lagged {
      let _ = filters.on_next(vec![Filter::default()]);
      let _ = filters.on_next(vec![Filter::default()]);
      ClientError::Lagged { missed: 1 }
    } else {
      let cause = Nip01EncodeError("filter unavailable".into());
      filters.on_termination(Termination::Error(cause.clone()));
      ClientError::InvalidInput(cause)
    };
    assert_eq!(failure(&mut raw).await, expected);
    assert!(wire.values().is_empty());
    assert!(relay.reqs().is_empty());
  }
}

#[tokio::test(start_paused = true)]
async fn relay_request_and_subscription_keep_auth_local_and_wait_for_all_missing_identities() {
  let (wire, relay) = pair();
  let mut alice = relay.auth(event("alice")).activate();
  pending(&mut alice);
  wire.reply(json!(["OK", "alice", true, "welcome"]));
  assert!(item(&mut alice).await.accepted);
  let seen = Arc::new(Mutex::new(Vec::new()));
  let captured = seen.clone();
  let auth = RelayAuthOptions {
    wait_for_auth: AuthRequirement::Pubkeys(vec!["alice".to_owned(), "bob".to_owned()]),
    on_auth_required: Some(Arc::new(move |context| {
      let failure = context.reason.ends_with("reject");
      captured.lock().push(context);
      Box::pin(std::future::ready(if failure {
        Err("declined".to_owned())
      } else {
        Ok(())
      }))
    })),
    auth_timeout: None,
    ..Default::default()
  };
  let mut request = relay
    .request_with_options(
      Filter::default(),
      RelayRequestOptions {
        id: Some("finite".into()),
        auth: auth.clone(),
        timeout: Some(SECOND),
        ..Default::default()
      },
    )
    .activate();
  let mut subscription = relay
    .subscription_with_options(
      Filter::default(),
      RelaySubscriptionOptions {
        id: Some("live".into()),
        auth: auth.clone(),
        ..Default::default()
      },
    )
    .activate();
  pending(&mut request);
  wire.reply(json!(["AUTH", "token"]));
  wire.reply(json!(["CLOSED", "finite", "auth-required: login"]));
  pending(&mut request);
  pending(&mut subscription);
  assert_eq!(wire.values()[2], json!(["REQ", "live", {}]));
  wire.reply(json!(["CLOSED", "live", "auth-required: login"]));
  pending(&mut subscription);
  let mut rejected = relay
    .request_with_options(
      Filter::default(),
      RelayRequestOptions {
        id: Some("reject".into()),
        auth,
        ..Default::default()
      },
    )
    .activate();
  pending(&mut rejected);
  wire.reply(json!(["CLOSED", "reject", "auth-required: reject"]));
  assert_eq!(
    failure(&mut rejected).await,
    ClientError::AuthHandler {
      reason: "auth-required: reject".into(),
      cause: "declined".into()
    }
  );
  assert_eq!(seen.lock().len(), 3);
  for (i, id) in ["finite", "live", "reject"].into_iter().enumerate() {
    let context = seen.lock()[i].clone();
    assert_eq!(context.url, URL);
    assert_eq!(
      context.request,
      ClientMessage::Req {
        id: id.into(),
        filters: vec![Filter::default()]
      }
    );
    assert_eq!(context.verb(), Some(RelayAuthWireVerb::Req));
    assert_eq!(context.challenge.as_deref(), Some("token"));
    assert_eq!(context.missing_pubkeys, Some(vec!["bob".into()]));
    assert_eq!(context.signal.is_cancelled(), i == 2);
  }
  advance(SECOND * 35).await;
  pending(&mut request);
  pending(&mut subscription);
  assert_eq!(wire.values().len(), 4);
  let mut proof = event("bob");
  proof.pubkey = "bob".into();
  let mut login = relay.auth(proof).activate();
  pending(&mut login);
  wire.reply(json!(["OK", "bob", true, "welcome"]));
  assert!(item(&mut login).await.accepted);
  pending(&mut request);
  pending(&mut subscription);
  assert!(seen.lock().iter().all(|ctx| ctx.signal.is_cancelled()));
  assert_eq!(wire.values()[5], json!(["REQ", "finite", {}]));
  assert_eq!(wire.values()[6], json!(["REQ", "live", {}]));
  for id in ["finite", "live"] {
    wire.reply(json!(["EVENT", id, event("reply")]));
    wire.reply(json!(["EOSE", id]));
  }
  assert_eq!(item(&mut request).await, event("reply"));
  assert!(request.next().await.is_none());
  assert_eq!(
    item(&mut subscription).await,
    SubscriptionEvent::Event(event("reply"))
  );
  assert_eq!(item(&mut subscription).await, SubscriptionEvent::Eose);
  pending(&mut subscription);
}

#[tokio::test(start_paused = true)]
async fn relay_bounded_auth_attempts_never_resend_past_the_configured_limit() {
  for (retries, disabled) in [(0, false), (1, false), (2, false), (1, true)] {
    let (wire, relay) = pair();
    let mut login = relay.auth(event("login")).activate();
    pending(&mut login);
    wire.reply(json!(["OK", "login", true, "welcome"]));
    assert!(item(&mut login).await.accepted);
    let triggers = Arc::new(AtomicUsize::default());
    let calls = triggers.clone();
    let auth = RelayAuthOptions {
      wait_for_auth: if disabled {
        AuthRequirement::Disabled
      } else {
        AuthRequirement::Any
      },
      on_auth_required: Some(Arc::new(move |_| {
        calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(std::future::ready(Ok(())))
      })),
      auth_retries: retries,
      ..Default::default()
    };
    let mut subscription = relay
      .subscription_with_options(
        Filter::default(),
        RelaySubscriptionOptions {
          auth: auth.clone(),
          id: Some("live".into()),
          ..Default::default()
        },
      )
      .activate();
    let mut request = relay
      .request_with_options(
        Filter::default(),
        RelayRequestOptions {
          auth: auth.clone(),
          id: Some("query".into()),
          ..Default::default()
        },
      )
      .activate();
    let mut count = relay
      .count_with_options(
        vec![Filter::default()],
        RelayCountOptions {
          auth,
          id: Some("count".into()),
          ..Default::default()
        },
      )
      .activate();
    let phases = if disabled { 0 } else { retries };
    for n in 0..=phases {
      pending(&mut subscription);
      pending(&mut request);
      pending(&mut count);
      assert_eq!(wire.values().len(), 1 + (n + 1) * 3);
      assert_eq!(triggers.load(Ordering::SeqCst), n * 3);
      for id in ["live", "query", "count"] {
        wire.reply(json!(["CLOSED", id, "auth-required: denied"]));
      }
    }
    let expected = ClientError::AuthRequired("auth-required: denied".into());
    assert_eq!(failure(&mut subscription).await, expected);
    assert_eq!(failure(&mut request).await, expected);
    assert_eq!(failure(&mut count).await, expected);
    assert_eq!(triggers.load(Ordering::SeqCst), phases * 3);
    assert_eq!(wire.values().len(), 1 + (phases + 1) * 3);
  }
}

#[tokio::test(start_paused = true)]
async fn relay_req_ignores_early_replies_and_keeps_unknown_close_reasons_graceful() {
  let (wire, relay) = pair();
  let options = RelayRequestOptions {
    id: Some("id".into()),
    reconnect: RetryPolicy::immediate(1),
    ..Default::default()
  };
  let operation = relay.req_lifecycle(Filter::default(), options);
  relay.set_ready(false);
  let mut sleeping = operation.activate();
  pending(&mut sleeping);
  wire.reply(json!(["EOSE", "id"]));
  advance(SECOND * 60).await;
  pending(&mut sleeping);
  assert!(wire.values().is_empty());
  relay.set_ready(true);
  let open = item(&mut sleeping).await;
  assert!(!is_req_progress(&open));
  pending(&mut sleeping);
  drop(sleeping);
  for reason in [
    "constructor: hostile",
    "__proto__: hostile",
    "unknown: hostile",
  ] {
    let count = wire.values().len();
    let mut active = operation.activate();
    assert_eq!(item(&mut active).await, open);
    wire.reply(json!(["CLOSED", "id", reason]));
    assert_eq!(
      item(&mut active).await,
      RelayReqMessage::Closed {
        from: URL.into(),
        id: "id".into(),
        reason: reason.into()
      }
    );
    assert!(active.next().await.is_none());
    assert_eq!(wire.values().len(), count + 1);
  }
  let mut active = operation.activate();
  item(&mut active).await;
  let sent = wire.values().len();
  wire.reply(json!(["CLOSED", "id", "restricted: not allowed"]));
  assert_eq!(
    failure(&mut active).await,
    ClientError::Closed("restricted: not allowed".into())
  );
  assert_eq!(wire.values().len(), sent);
  let mut raw = relay.raw_req(Filter::default(), None).activate();
  item(&mut raw).await;
  let cause = ConnectionError::RemoteClose {
    code: 1006,
    reason: "relay crashed".into(),
  };
  wire.disconnect(cause.clone());
  assert_eq!(
    failure(&mut raw).await,
    ClientError::Transport(ManagedSocketEvent::Connection(
      ConnectionEvent::Disconnected {
        cause: Arc::new(cause),
        will_retry: false
      }
    ))
  );
  assert_eq!(wire.values().len(), sent + 1);
}

#[tokio::test(start_paused = true)]
async fn relay_live_and_finite_reads_resubscribe_after_closed_and_respect_reconnect_limits() {
  let (wire, relay) = pair();
  let relay = relay.with_runtime_options(RelayOptions {
    reconnect_timer: RelayReconnectTimer::Fixed(Duration::ZERO),
    request_reconnect: RetryPolicy {
      retries: 2,
      ..Default::default()
    },
    subscription_reconnect: RetryPolicy {
      retries: 5,
      ..Default::default()
    },
    ..Default::default()
  });
  assert_eq!(relay.options().request_reconnect.retries, 2);
  assert_eq!(relay.options().subscription_reconnect.retries, 5);
  assert!(relay.options().request_reconnect.reset_on_success);
  assert_eq!(
    relay.options().subscription_reconnect.delay,
    RetryDelay::Linear(SECOND)
  );
  for retries in [0, 1, usize::MAX] {
    let policy = RelaySubscriptionOptions {
      id: Some("live".into()),
      reconnect: RetryPolicy::immediate(retries),
      resubscribe: true.into(),
      ..Default::default()
    };
    let mut finite = relay
      .request_with_options(
        Filter::default(),
        RelayRequestOptions {
          id: Some("request".into()),
          ..policy.clone().into()
        },
      )
      .activate();
    let mut live = relay
      .subscription_with_options(Filter::default(), policy)
      .activate();
    let start = wire.values().len();
    pending(&mut finite);
    pending(&mut live);
    for id in ["request", "live"] {
      wire.reply(json!(["CLOSED", id, ""]));
    }
    pending(&mut finite);
    pending(&mut live);
    assert_eq!(wire.values().len(), start + 4);
    wire.disconnect(ConnectionError::ConnectTimeout);
    if retries == 0 {
      assert!(failure(&mut finite).await.is_reconnectable());
      assert!(failure(&mut live).await.is_reconnectable());
      assert_eq!(wire.values().len(), start + 4);
    } else {
      pending(&mut finite);
      pending(&mut live);
      assert_eq!(wire.values().len(), start + 6);
      for id in ["request", "live"] {
        wire.reply(json!(["EVENT", id, event("reply")]));
        wire.reply(json!(["EOSE", id]));
      }
      assert_eq!(item(&mut finite).await, event("reply"));
      assert!(finite.next().await.is_none());
      assert_eq!(
        item(&mut live).await,
        SubscriptionEvent::Event(event("reply"))
      );
      assert_eq!(item(&mut live).await, SubscriptionEvent::Eose);
    }
  }
}

#[tokio::test]
async fn relay_nip91_keeps_limited_or_predicates_and_preserves_alternative_filters() {
  let (wire, relay) = pair();
  for filter_value in [
    json!({"limit":1,"&t":["meme","cat"],"#t":["black"]}),
    json!({"kinds":[1],"#t":["meme"]}),
  ] {
    let mut stream = relay
      .raw_req(filter(filter_value.clone()), Some("limited".into()))
      .activate();
    item(&mut stream).await;
    assert_eq!(
      wire.values().last(),
      Some(&json!(["REQ", "limited", filter_value]))
    );
  }
  let mut stream = relay
    .raw_req(
      vec![
        filter(json!({"kinds":[1]})),
        filter(json!({"kinds":[30023],"&t":["meme","cat"]})),
      ],
      Some("combined".into()),
    )
    .activate();
  item(&mut stream).await;
  assert_eq!(
    wire.values().last(),
    Some(
      &json!(["REQ","combined",{"kinds":[1]},{"kinds":[30023],"&t":["meme","cat"],"#t":["meme"]}])
    )
  );
  let mut note = event("note");
  note.tags = vec![vec!["t".to_owned(), "meme".to_owned()]];
  let article = Event {
    kind: 30023,
    id: "article".into(),
    ..note.clone()
  };
  wire.reply(json!(["EVENT", "combined", note]));
  wire.reply(json!(["EVENT", "combined", article]));
  wire.reply(json!(["EOSE", "combined"]));
  assert_eq!(
    item(&mut stream).await,
    RelayReqMessage::Event {
      from: URL.into(),
      id: "combined".into(),
      event: note
    }
  );
  assert_eq!(
    item(&mut stream).await,
    RelayReqMessage::Eose {
      from: URL.into(),
      id: "combined".into()
    }
  );
}

#[tokio::test]
async fn relay_synchronous_auth_resends_are_live_and_internal_to_req_and_count() {
  let (wire, relay) = pair();
  let triggers = Arc::new(AtomicUsize::default());
  let calls = triggers.clone();
  let auth = RelayAuthOptions {
    wait_for_auth: AuthRequirement::Pubkeys(Vec::new()),
    on_auth_required: Some(Arc::new(move |_| {
      calls.fetch_add(1, Ordering::SeqCst);
      Box::pin(std::future::ready(Ok(())))
    })),
    ..Default::default()
  };
  let mut req = relay
    .req_lifecycle(
      Filter::default(),
      RelayRequestOptions {
        id: Some("read".into()),
        auth: auth.clone(),
        ..Default::default()
      },
    )
    .activate();
  let mut count = relay
    .count_with_options(
      vec![Filter::default()],
      RelayCountOptions {
        id: Some("count".into()),
        auth,
        ..Default::default()
      },
    )
    .activate();
  let open = item(&mut req).await;
  pending(&mut count);
  for id in ["read", "count"] {
    wire.reply(json!(["CLOSED", id, "auth-required: login"]));
  }
  assert_eq!(item(&mut req).await, open);
  pending(&mut count);
  assert_eq!(triggers.load(Ordering::SeqCst), 2);
  let sent = wire.values();
  assert_eq!(sent.len(), 4);
  assert_eq!(&sent[..2], &sent[2..]);
  wire.reply(json!(["EVENT", "read", event("reply")]));
  wire.reply(json!(["EOSE", "read"]));
  wire.reply(json!(["COUNT","count",{"count":42}]));
  assert_eq!(item(&mut count).await.count, 42);
  assert_eq!(
    item(&mut req).await,
    RelayReqMessage::Event {
      from: URL.into(),
      id: "read".into(),
      event: event("reply")
    }
  );
  assert_eq!(
    item(&mut req).await,
    RelayReqMessage::Eose {
      from: URL.into(),
      id: "read".into()
    }
  );
}

#[tokio::test]
async fn relay_filter_factories_are_rebuilt_per_activation_and_accept_mixed_rx_inputs() {
  use crate::helpers::FilterSet;
  let (wire, relay) = pair();
  let called = Arc::new(AtomicUsize::default());
  let observed = called.clone();
  let mut filters = Subject::<FilterSet>::shared();
  let source = filters.clone().into_cloneable_boxed();
  let input = FilterInput::for_relay(move |relay: &TestRelay| {
    assert_eq!(relay.url(), URL);
    observed.fetch_add(1, Ordering::SeqCst);
    source.clone()
  });
  let operation = relay.raw_req(input, Some("mixed".into()));
  assert_eq!(called.load(Ordering::SeqCst), 0);
  for cycle in 1..=2 {
    let mut current = operation.activate();
    pending(&mut current);
    assert_eq!(called.load(Ordering::SeqCst), cycle);
    for value in [
      FilterSet::One(Filter::default()),
      FilterSet::Many(vec![Filter::default(), filter(json!({"kinds":[1]}))]),
    ] {
      let _ = filters.on_next(value.clone());
      assert_eq!(
        item(&mut current).await,
        RelayReqMessage::Open {
          id: "mixed".into(),
          from: URL.into(),
          filters: Vec::from(value)
        }
      );
    }
  }
  let mut singles = Subject::<Filter>::shared();
  let mut raw = relay
    .raw_req(
      singles.clone().into_cloneable_boxed(),
      Some("single".into()),
    )
    .activate();
  pending(&mut raw);
  let _ = singles.on_next(Filter::default());
  item(&mut raw).await;
  assert_eq!(wire.values().last(), Some(&json!(["REQ", "single", {}])));
  let mut set = relay
    .raw_req(FilterSet::One(Filter::default()), None)
    .activate();
  item(&mut set).await;
  let mut count = relay.count(Filter::default()).activate();
  pending(&mut count);
  assert_eq!(
    wire.values().last(),
    Some(&json!(["COUNT", wire.last_id(), {}]))
  );
}

#[tokio::test]
async fn relay_pool_filter_handoff_keeps_hot_updates_and_rebuilds_the_factory_on_retry() {
  let (wire, relay) = pair();
  let called = Arc::new(AtomicUsize::default());
  let observed = called.clone();
  let mut filters = Subject::<Filter>::shared();
  let source = filters.clone().into_cloneable_boxed();
  let input = FilterInput::for_relay(move |_: &TestRelay| {
    observed.fetch_add(1, Ordering::SeqCst);
    source.clone()
  });
  relay.set_ready(false);
  let input = input.primed(&relay);
  assert_eq!(called.load(Ordering::SeqCst), 0);
  relay.set_ready(true);
  let operation = relay.raw_req(input.primed(&relay), Some("handoff".into()));
  assert_eq!(called.load(Ordering::SeqCst), 1);
  let _ = filters.on_next(filter(json!({"kinds":[1]})));
  assert!(wire.values().is_empty());
  let mut first = operation.activate();
  item(&mut first).await;
  assert_eq!(wire.values()[0], json!(["REQ","handoff",{"kinds":[1]}]));
  drop(first);
  let mut second = operation.activate();
  pending(&mut second);
  assert_eq!(called.load(Ordering::SeqCst), 2);
  let _ = filters.on_next(filter(json!({"kinds":[2]})));
  item(&mut second).await;
  assert_eq!(wire.values()[2], json!(["REQ","handoff",{"kinds":[2]}]));
}
