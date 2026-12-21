use super::*;

#[tokio::test(start_paused = true)]
async fn relay_count_starts_once_when_ready_never_sends_close_and_validates_replies() {
  let (wire, relay) = pair();
  let callback = Arc::new(AtomicUsize::new(0));
  let count = callback.clone();
  let filters = vec![
    filter(json!({"&t":["a","b"]})),
    filter(json!({"&p":["x"],"#p":["other"]})),
  ];
  let operation = relay.count_with_options(
    filters,
    RelayCountOptions {
      id: Some("count".into()),
      on_sent: Some(Arc::new(move || {
        count.fetch_add(1, Ordering::SeqCst);
      })),
      ..Default::default()
    },
  );
  relay.set_ready(false);
  let mut first = operation.activate();
  pending(&mut first);
  assert!(wire.values().is_empty());
  assert_eq!(callback.load(Ordering::SeqCst), 0);
  relay.set_ready(true);
  pending(&mut first);
  assert_eq!(
    wire.values(),
    [json!(["COUNT","count",{"&t":["a","b"],"#t":["a"]},{"&p":["x"],"#p":["other"]}])]
  );
  assert_eq!(callback.load(Ordering::SeqCst), 1);
  wire.reply(json!(["COUNT","other",{"count":-1}]));
  wire.reply(json!(["CLOSED", "other", "error: ignored"]));
  wire.reply(json!(["COUNT","count",{"count":9,"approximate":true,"future":"kept"}]));
  let response = item(&mut first).await;
  assert_eq!(response.count, 9);
  assert_eq!(response.approximate, Some(true));
  assert_eq!(response.extra["future"], "kept");
  assert!(first.next().await.is_none());
  for reply in [
    json!(["COUNT", "count", null]),
    json!(["CLOSED", "count", "finished"]),
    json!(["CLOSED", "count", "blocked: restricted"]),
  ] {
    let mut next = operation.activate();
    pending(&mut next);
    wire.reply(reply.clone());
    let error = failure(&mut next).await;
    if reply[0] == "COUNT" {
      assert_eq!(
        error,
        ClientError::CountResponse(RelayCountResponseError::NotObject)
      );
    } else {
      assert_eq!(error.reason(), reply[2].as_str());
    }
  }
  assert!(wire.values().iter().all(|message| message[0] == "COUNT"));
  let mut timeout = relay
    .count_with_timeout(vec![Filter::default()], SECOND)
    .activate();
  let error = failure(&mut timeout).await.at(URL);
  assert_eq!(error.url, URL);
  assert_eq!(error.error, ClientError::CountTimeout(SECOND));
  let mut empty = relay.count(Vec::new()).activate();
  assert_eq!(item(&mut empty).await, RelayCountResponse::default());
  assert!(empty.next().await.is_none());
  let mut invalid = relay
    .count_with_options(
      vec![Filter::default()],
      RelayCountOptions {
        id: Some(String::new()),
        ..Default::default()
      },
    )
    .activate();
  assert_eq!(
    failure(&mut invalid).await,
    ClientError::InvalidInput(Nip01EncodeError(
      "subscription id must contain between 1 and 64 characters".into()
    ))
  );
}

#[tokio::test(start_paused = true)]
async fn relay_count_retries_transport_and_auth_separately_and_excludes_auth_time() {
  let (wire, relay) = pair();
  let gate = AuthPhaseGate::new();
  let source = relay.count_with_options(
    vec![Filter::default()],
    RelayCountOptions {
      timeout: Some(SECOND * 2),
      auth: RelayAuthOptions {
        gate: Some(gate.clone()),
        ..Default::default()
      },
      retries: RetryPolicy::immediate(1),
      ..Default::default()
    },
  );
  wire.fail.lock().push_back(SendError::NotOpen);
  let mut count = source.activate();
  pending(&mut count);
  let id = wire.last_id();
  advance(SECOND).await;
  wire.reply(json!(["CLOSED", id, "auth-required: login"]));
  pending(&mut count);
  assert!(gate.active());
  advance(SECOND * 5).await;
  let mut auth = relay.auth(event("sign")).activate();
  pending(&mut auth);
  wire.reply(json!(["OK", "sign", true, "welcome"]));
  assert!(item(&mut auth).await.accepted);
  pending(&mut count);
  assert!(!gate.active());
  assert_eq!(wire.last_id(), id);
  wire.reply(json!(["COUNT",id,{"count":1}]));
  assert_eq!(item(&mut count).await.count, 1);
  let mut count = source.activate();
  pending(&mut count);
  wire.lag(3);
  assert_eq!(failure(&mut count).await, ClientError::Lagged { missed: 3 });
  let mut count = source.activate();
  pending(&mut count);
  wire.disconnect(ConnectionError::ConnectTimeout);
  pending(&mut count);
  advance(SECOND * 2).await;
  assert_eq!(
    failure(&mut count).await,
    ClientError::CountTimeout(SECOND * 2)
  );
}

#[tokio::test(start_paused = true)]
async fn relay_event_correlates_ok_and_surfaces_negative_verdict_without_retry() {
  let (wire, relay) = pair();
  let mut raw = relay.event(event("first")).activate();
  pending(&mut raw);
  assert_eq!(wire.values(), [json!(["EVENT", event("first")])]);
  wire.frame(SocketFrame::Text("bad".to_owned()));
  wire.connection(ConnectionEvent::Opened);
  wire.reply(json!(["OK", "other", true, "ignore"]));
  pending(&mut raw);
  wire.reply(json!(["OK", "first", false, "blocked: spam"]));
  let response = item(&mut raw).await.from_relay(URL);
  assert!(!response.ok);
  assert_eq!(response.from, URL);
  assert_eq!(response.error.unwrap().reason, "blocked: spam");
  let mut raw = relay.event(event("auth")).activate();
  pending(&mut raw);
  wire.reply(json!(["OK", "auth", false, "auth-required: account"]));
  let error = failure(&mut raw).await;
  assert!(error.is_terminal_auth());
  assert!(!error.is_retryable_publish());
  assert_eq!(error.reason(), Some("auth-required: account"));
  let mut timeout = relay.event(event("timeout")).activate();
  let timeout = failure(&mut timeout).await;
  assert!(timeout.is_retryable_publish());
  assert_eq!(timeout, ClientError::EventTimeout(SECOND * 10));
  assert_eq!(timeout.at(URL).url, URL);
  let mut publish = relay
    .publish_with_options(event("publish"), Default::default())
    .activate();
  pending(&mut publish);
  wire.reply(json!(["OK", "publish", false, "rate-limited: later"]));
  assert!(!item(&mut publish).await.accepted);
  assert_eq!(wire.values().len(), 4);
}

#[tokio::test(start_paused = true)]
async fn relay_publish_retries_eligible_transport_and_ok_timeouts_under_one_budget() {
  let (wire, relay) = pair();
  wire.fail.lock().push_back(SendError::Stale);
  let mut publish = relay
    .publish_with_options(
      event("post"),
      RelayPublishOptions {
        event_timeout: SECOND,
        timeout: None,
        retries: RetryPolicy {
          retries: 2,
          delay: RetryDelay::Linear(SECOND),
          reset_on_success: true,
        },
        ..Default::default()
      },
    )
    .activate();
  pending(&mut publish);
  assert!(wire.values().is_empty());
  advance(SECOND).await;
  pending(&mut publish);
  assert_eq!(wire.values().len(), 1);
  advance(SECOND).await;
  pending(&mut publish);
  advance(SECOND * 2).await;
  pending(&mut publish);
  assert_eq!(wire.values().len(), 2);
  wire.reply(json!(["OK", "post", true, "stored"]));
  assert!(item(&mut publish).await.accepted);
  let mut deadline = relay
    .publish_with_options(
      event("late"),
      RelayPublishOptions {
        timeout: Some(SECOND),
        ..Default::default()
      },
    )
    .activate();
  assert_eq!(failure(&mut deadline).await, ClientError::Timeout(SECOND));
  wire.fail.lock().push_back(SendError::Stopped);
  let mut stopped = relay
    .publish_with_options(event("failed"), Default::default())
    .activate();
  assert_eq!(
    failure(&mut stopped).await,
    ClientError::Admission(SendError::Stopped)
  );
  assert!(!ClientError::Cancelled.is_reconnectable());
}

#[tokio::test(start_paused = true)]
async fn relay_publish_refusal_handler_receives_wire_event_and_resends_once() {
  let (wire, relay) = pair();
  let seen = Arc::new(Mutex::new(Vec::new()));
  let captured = seen.clone();
  let p = relay.publish_with_options(
    event("post"),
    RelayPublishOptions {
      auth: RelayAuthOptions {
        wait_for_auth: AuthRequirement::Pubkeys(vec!["alice".to_owned()]),
        on_auth_required: Some(Arc::new(move |context| {
          let relay = context
            .relay
            .as_ref()
            .unwrap()
            .get::<Nip01Codec<TestWire>>()
            .unwrap();
          let mut auth = relay.auth(event("proof")).activate();
          captured.lock().push(context);
          Box::pin(async move {
            if item(&mut auth).await.accepted {
              Ok(())
            } else {
              Err("rejected".into())
            }
          })
        })),
        ..Default::default()
      },
      timeout: Some(SECOND),
      ..Default::default()
    },
  );
  let mut publication = p.activate();
  pending(&mut publication);
  wire.reply(json!(["AUTH", "token"]));
  wire.reply(json!(["OK", "post", false, "auth-required: please"]));
  pending(&mut publication);
  let context = seen.lock()[0].clone();
  assert_eq!(context.url, URL);
  assert_eq!(context.challenge.as_deref(), Some("token"));
  assert_eq!(context.missing_pubkeys, Some(vec!["alice".to_owned()]));
  assert_eq!(context.request, ClientMessage::Event(event("post")));
  assert_eq!(context.verb(), Some(RelayAuthWireVerb::Event));
  assert!(
    context
      .relay
      .as_ref()
      .unwrap()
      .get::<Nip01Codec<ManagedSocket>>()
      .is_none()
  );
  for (request, expected) in [
    (
      ClientMessage::Req {
        id: "r".into(),
        filters: vec![Filter::default()],
      },
      Some(RelayAuthWireVerb::Req),
    ),
    (
      ClientMessage::Count {
        id: "c".into(),
        filters: vec![Filter::default()],
      },
      Some(RelayAuthWireVerb::Count),
    ),
    (
      ClientMessage::NegOpen {
        id: "n".into(),
        filter: Filter::default(),
        message: "01".into(),
      },
      Some(RelayAuthWireVerb::NegOpen),
    ),
    (ClientMessage::Close { id: "r".into() }, None),
  ] {
    let request_context = RelayAuthContext {
      request,
      ..context.clone()
    };
    assert_eq!(request_context.verb(), expected);
  }
  assert!(!context.signal.is_cancelled());
  advance(SECOND * 2).await;
  wire.reply(json!(["OK", "proof", true, "yes"]));
  pending(&mut publication);
  assert!(context.signal.is_cancelled());
  assert_eq!(wire.values().len(), 3);
  wire.reply(json!(["OK", "post", false, "auth-required: still"]));
  assert_eq!(
    failure(&mut publication).await.reason(),
    Some("auth-required: still")
  );
  assert_eq!(seen.lock().len(), 1);
  let mut publication = p.activate();
  pending(&mut publication);
  wire.reply(json!(["OK", "post", false, "auth-required: again"]));
  pending(&mut publication);
  assert_eq!(seen.lock()[1].missing_pubkeys, Some(Vec::new()));
  wire.reply(json!(["OK", "proof", false, "no"]));
  let error = failure(&mut publication).await;
  assert_eq!(
    error,
    ClientError::AuthHandler {
      reason: "auth-required: again".into(),
      cause: "rejected".into()
    }
  );
  assert_eq!(error.reason(), Some("auth-required: again"));
  assert!(error.to_string().contains("rejected"));
}

#[tokio::test]
async fn relay_multiplex_sends_close_on_drop_and_preserves_delivery_failures() {
  let (wire, relay) = pair();
  let source = relay.multiplex(
    ClientMessage::Custom(vec![json!("HELLO")]),
    Some(ClientMessage::Custom(vec![json!("BYE")])),
    |message| matches!(message, RelayMessage::Notice(_)),
  );
  let mut stream = source.activate();
  pending(&mut stream);
  wire.reply(json!(["AUTH", "other"]));
  wire.reply(json!(["NOTICE", "yes"]));
  assert_eq!(item(&mut stream).await, RelayMessage::Notice("yes".into()));
  drop(stream);
  assert_eq!(wire.values(), [json!(["HELLO"]), json!(["BYE"])]);
  let mut stream = source.activate();
  pending(&mut stream);
  wire.lag(2);
  assert_eq!(
    failure(&mut stream).await,
    ClientError::Lagged { missed: 2 }
  );
  assert_eq!(wire.values().len(), 4);
  let mut stream = source.activate();
  pending(&mut stream);
  wire.connection(ConnectionEvent::Cancelled);
  assert_eq!(
    failure(&mut stream).await,
    ClientError::Transport(ManagedSocketEvent::Connection(ConnectionEvent::Cancelled))
  );
  assert_eq!(wire.values().len(), 5);
  wire.fail.lock().push_back(SendError::Stopped);
  let mut stream = source.activate();
  assert_eq!(
    failure(&mut stream).await,
    ClientError::Admission(SendError::Stopped)
  );
}

#[tokio::test(start_paused = true)]
async fn relay_gates_raw_event_before_starting_reply_timeout_and_distinguishes_clean_close() {
  let (wire, relay) = pair();
  relay.set_ready(false);
  let operation = relay.event(event("wait"));
  let mut first = operation.activate();
  pending(&mut first);
  advance(SECOND * 20).await;
  pending(&mut first);
  assert!(wire.values().is_empty());
  relay.set_ready(true);
  pending(&mut first);
  assert_eq!(wire.values(), [json!(["EVENT", event("wait")])]);
  let mut count = relay.count(vec![Filter::default()]).activate();
  pending(&mut count);
  wire.disconnect(ConnectionError::RemoteClose {
    code: 1000,
    reason: "finished".into(),
  });
  assert!(first.next().await.is_none());
  assert_eq!(
    failure(&mut count).await,
    ClientError::CountResponse(RelayCountResponseError::NoResponse)
  );
  let mut retry = operation.activate();
  pending(&mut retry);
  wire.disconnect(ConnectionError::RemoteClose {
    code: 4002,
    reason: "failed".into(),
  });
  assert!(failure(&mut retry).await.is_reconnectable());
  assert_eq!(wire.values().len(), 3);
}

#[tokio::test(start_paused = true)]
async fn relay_publish_and_count_preserve_independent_auth_and_transport_budgets() {
  let (wire, relay) = pair();
  let relay = relay.with_runtime_options(RelayOptions {
    reconnect_timer: RelayReconnectTimer::Fixed(Duration::ZERO),
    ..Default::default()
  });
  let mut publish = relay
    .publish_with_options(
      event("post"),
      RelayPublishOptions {
        retries: RetryPolicy::immediate(1),
        ..Default::default()
      },
    )
    .activate();
  let mut count = relay
    .count_with_options(
      vec![Filter::default()],
      RelayCountOptions {
        id: Some("total".into()),
        retries: RetryPolicy::immediate(1),
        ..Default::default()
      },
    )
    .activate();
  pending(&mut publish);
  pending(&mut count);
  wire.disconnect(ConnectionError::Read("retry".into()));
  pending(&mut count);
  pending(&mut publish);
  assert_eq!(wire.values().len(), 4);
  wire.reply(json!(["OK", "post", false, "auth-required: write"]));
  wire.reply(json!(["CLOSED", "total", "auth-required: read"]));
  pending(&mut publish);
  pending(&mut count);
  assert_eq!(wire.values().len(), 4);
  let mut unrelated = relay
    .publish_with_options(event("other"), Default::default())
    .activate();
  pending(&mut unrelated);
  assert_eq!(wire.values()[4], json!(["EVENT", event("other")]));
  wire.reply(json!(["OK", "other", true, "stored"]));
  assert!(item(&mut unrelated).await.accepted);
  let mut login = relay.auth(event("login")).activate();
  pending(&mut login);
  wire.reply(json!(["OK", "login", true, "welcome"]));
  assert!(item(&mut login).await.accepted);
  pending(&mut publish);
  pending(&mut count);
  assert_eq!(wire.values()[6], json!(["EVENT", event("post")]));
  assert_eq!(wire.values()[7], json!(["COUNT", "total", {}]));
  wire.reply(json!(["OK", "post", true, "stored"]));
  wire.reply(json!(["COUNT","total",{"count":11}]));
  assert!(item(&mut publish).await.accepted);
  assert_eq!(item(&mut count).await.count, 11);
}

#[tokio::test(start_paused = true)]
async fn relay_count_and_publish_bound_auth_without_using_transport_retries() {
  for (requirement, handler_failed, timeout) in [
    (AuthRequirement::Disabled, false, Some(SECOND)),
    (AuthRequirement::Any, true, Some(SECOND)),
    (AuthRequirement::Any, false, Some(SECOND)),
    (AuthRequirement::Any, false, None),
  ] {
    let (wire, relay) = pair();
    let contexts = Arc::new(Mutex::new(Vec::new()));
    let recorded = contexts.clone();
    let auth = RelayAuthOptions {
      wait_for_auth: requirement.clone(),
      auth_timeout: timeout,
      on_auth_required: Some(Arc::new(move |ctx| {
        recorded.lock().push(ctx);
        let result = if handler_failed {
          Err("refused".to_owned())
        } else {
          Ok(())
        };
        Box::pin(std::future::ready(result))
      })),
      ..Default::default()
    };
    let mut count = relay
      .count_with_options(
        vec![Filter::default()],
        RelayCountOptions {
          auth: auth.clone(),
          id: Some("one".into()),
          ..Default::default()
        },
      )
      .activate();
    let mut publish = relay
      .publish_with_options(
        event("post"),
        RelayPublishOptions {
          auth,
          ..Default::default()
        },
      )
      .activate();
    pending(&mut count);
    pending(&mut publish);
    wire.reply(json!(["AUTH", "challenge"]));
    wire.reply(json!(["CLOSED", "one", "auth-required: login"]));
    wire.reply(json!(["OK", "post", false, "auth-required: login"]));
    let reason = "auth-required: login".to_owned();
    if timeout.is_none() {
      pending(&mut count);
      pending(&mut publish);
      advance(SECOND * 60).await;
      pending(&mut count);
      pending(&mut publish);
    } else {
      let expected = if requirement == AuthRequirement::Disabled {
        ClientError::AuthRequired(reason)
      } else if handler_failed {
        ClientError::AuthHandler {
          reason,
          cause: "refused".into(),
        }
      } else {
        ClientError::AuthTimeout(reason)
      };
      assert_eq!(failure(&mut count).await, expected);
      assert_eq!(failure(&mut publish).await, expected);
    }
    assert_eq!(wire.values().len(), 2);
    let list = contexts.lock();
    if requirement == AuthRequirement::Disabled {
      assert!(list.is_empty());
    } else {
      assert_eq!(list.len(), 2);
      assert_eq!(
        list[0].request,
        ClientMessage::Count {
          id: "one".into(),
          filters: vec![Filter::default()]
        }
      );
      assert_eq!(list[0].challenge.as_deref(), Some("challenge"));
      assert_eq!(list[0].verb(), Some(RelayAuthWireVerb::Count));
      assert_eq!(list[1].verb(), Some(RelayAuthWireVerb::Event));
      assert!(
        list
          .iter()
          .all(|ctx| ctx.signal.is_cancelled() == timeout.is_some())
      );
    }
  }
}

#[tokio::test(start_paused = true)]
async fn relay_count_deadlines_and_retries_are_per_operation_and_never_emit_close() {
  let (wire, relay) = pair();
  let relay = relay.with_runtime_options(RelayOptions {
    reconnect_timer: RelayReconnectTimer::Fixed(Duration::ZERO),
    ..Default::default()
  });
  let count = |id: &str, retries, timeout| {
    relay
      .count_with_options(
        vec![Filter::default()],
        RelayCountOptions {
          id: Some(id.to_owned()),
          retries,
          timeout,
          ..Default::default()
        },
      )
      .activate()
  };
  let mut no_retry = count("never", RetryPolicy::never(), None);
  let mut retry = count("again", RetryPolicy::immediate(1), None);
  let mut delayed = count(
    "delayed",
    RetryPolicy::default(),
    Some(Duration::from_millis(100)),
  );
  pending(&mut no_retry);
  pending(&mut retry);
  pending(&mut delayed);
  wire.disconnect(ConnectionError::ConnectTimeout);
  assert!(failure(&mut no_retry).await.is_reconnectable());
  pending(&mut retry);
  pending(&mut delayed);
  assert_eq!(wire.values().len(), 4);
  assert_eq!(wire.last_id(), "again");
  assert_eq!(
    failure(&mut delayed).await,
    ClientError::CountTimeout(Duration::from_millis(100))
  );
  advance(SECOND * 120).await;
  pending(&mut retry);
  wire.reply(json!(["COUNT","again",{"count":4}]));
  assert_eq!(item(&mut retry).await.count, 4);
  let mut cancelled = count("drop", RetryPolicy::default(), None);
  pending(&mut cancelled);
  drop(cancelled);
  let mut blocked = count("blocked", RetryPolicy::default(), None);
  pending(&mut blocked);
  wire.reply(json!(["CLOSED", "blocked", "restricted: denied"]));
  assert_eq!(
    failure(&mut blocked).await,
    ClientError::Closed("restricted: denied".into())
  );
  assert_eq!(wire.values().len(), 6);
  assert!(wire.values().iter().all(|message| message[0] == "COUNT"));
}

#[tokio::test]
async fn relay_new_count_starts_while_an_unrelated_read_waits_for_authentication() {
  let (wire, relay) = pair();
  let mut subscription = relay.subscription(Filter::default()).activate();
  pending(&mut subscription);
  wire.reply(json!(["CLOSED", wire.last_id(), "auth-required: login"]));
  pending(&mut subscription);
  let mut count = relay.count(vec![Filter::default()]).activate();
  pending(&mut count);
  assert_eq!(wire.values()[1][0], "COUNT");
  wire.reply(json!(["COUNT",wire.last_id(),{"count":23}]));
  assert_eq!(item(&mut count).await.count, 23);
  pending(&mut subscription);
  assert_eq!(wire.values().len(), 2);
}

#[tokio::test]
async fn relay_multiplex_preserves_extension_arrays_without_accepting_malformed_known_frames() {
  let (wire, relay) = pair();
  let mut messages = relay.passive_messages();
  let mut custom = relay
    .multiplex(
      ClientMessage::Custom(vec![json!("OPEN")]),
      Some(ClientMessage::Custom(vec![json!("END")])),
      |message| matches!(message,RelayMessage::Custom(fields) if fields[0]=="CUSTOM"),
    )
    .activate();
  pending(&mut custom);
  assert_eq!(wire.values(), [json!(["OPEN"])]);
  wire.reply(json!(["OK", "invalid"]));
  let response = json!(["CUSTOM",{"extension":true},42]);
  wire.reply(response.clone());
  let message = item(&mut custom).await;
  assert_eq!(messages.next().await, Some(Ok(message.clone())));
  assert_eq!(message.to_json().unwrap(), response.to_string());
  assert!(decode_relay_message(&response.to_string()).is_err());
  drop(custom);
  assert_eq!(wire.values()[1], json!(["END"]));
}

#[tokio::test]
async fn relay_routes_missing_count_bodies_and_optional_closed_reasons_to_their_own_operation() {
  let (wire, relay) = pair();
  for bad in [json!(["COUNT", ""]), json!(["CLOSED", ""])] {
    assert!(decode_incoming(&bad.to_string(), true).is_err());
  }
  let options = RelayCountOptions {
    id: Some("total".into()),
    ..Default::default()
  };
  let operation = relay.count_with_options(Filter::default(), options);
  for closed in [json!(["CLOSED", "req"]), json!(["CLOSED", "req", null])] {
    assert!(decode_relay_message(&closed.to_string()).is_err());
    let mut raw = relay
      .raw_req(Filter::default(), Some("req".into()))
      .activate();
    let mut total = operation.activate();
    item(&mut raw).await;
    pending(&mut total);
    wire.reply(closed);
    assert_eq!(
      item(&mut raw).await,
      RelayReqMessage::Closed {
        id: "req".into(),
        from: URL.into(),
        reason: String::new()
      }
    );
    assert!(raw.next().await.is_none());
    pending(&mut total);
    let response = json!(["COUNT", "total"]);
    assert!(decode_relay_message(&response.to_string()).is_err());
    wire.reply(response);
    assert_eq!(
      failure(&mut total).await,
      ClientError::CountResponse(RelayCountResponseError::NotObject)
    );
  }
  assert_eq!(wire.values().len(), 4);
}
