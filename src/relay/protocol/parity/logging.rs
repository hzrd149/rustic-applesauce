use super::*;

fn recorded() -> (TestWire, TestRelay, Arc<Mutex<Vec<String>>>) {
  let (wire, mut relay) = pair();
  let logger = crate::logger::Logger::new();
  Arc::get_mut(&mut relay.runtime).unwrap().log = log::RelayLog::new(&logger, URL);
  let entries = Arc::new(Mutex::new(Vec::new()));
  let captured = entries.clone();
  logger.set_sink(Arc::new(move |_, record| {
    captured.lock().push(record.message.clone());
  }));
  logger.enable_namespaces("applesauce:Relay:auth:*");
  (wire, relay, entries)
}

#[tokio::test(start_paused = true)]
async fn relay_auth_logs_distinguish_signer_stall_from_an_unanswered_proof() {
  let (wire, relay, log) = recorded();
  let hung = |_: AuthTemplate| std::future::pending();
  let options = RelayAuthenticateOptions {
    timeout: Some(SECOND),
    ..Default::default()
  };
  let auth = relay.authenticate(&hung, options.clone());
  tokio::pin!(auth);
  assert!(auth.as_mut().now_or_never().is_none());
  let secret = "secret".repeat(256);
  wire.reply(json!(["AUTH", secret]));
  assert_eq!(auth.await, Err(ClientError::AuthChallengeTimeout(SECOND)));
  let lines = log.lock().join("\n");
  assert!(lines.contains("Waiting for NIP-42 authentication challenge"));
  assert!(lines.contains("Signing AUTH event"));
  assert!(lines.contains("Timed out AUTH operation"));
  assert!(!lines.contains("Sending AUTH event"));
  assert!(!lines.contains(&secret));
  assert!(wire.values().is_empty());
  log.lock().clear();
  let signer = |_: AuthTemplate| std::future::ready(Ok(event("proof")));
  let error = relay.authenticate(&signer, options).await.unwrap_err();
  assert_eq!(error, ClientError::AuthChallengeTimeout(SECOND));
  assert_eq!(wire.values(), [json!(["AUTH", event("proof")])]);
  let lines = log.lock().join("\n");
  assert!(lines.contains("Signing AUTH event"));
  assert!(lines.contains("Sending AUTH event for pubkey alice"));
  assert!(!lines.contains("accepted AUTH"));
  assert!(!lines.contains("rejected AUTH"));
}

#[tokio::test]
async fn relay_auth_logs_link_refusal_challenge_signer_verdict_and_retry_without_credentials() {
  let (wire, relay, log) = recorded();
  let handler = |context: RelayAuthContext| -> BoxFuture<'static, Result<(), String>> {
    Box::pin(async move {
      let relay = context
        .relay
        .as_ref()
        .unwrap()
        .get::<Nip01Codec<TestWire>>()
        .unwrap();
      let signer = |_: AuthTemplate| std::future::ready(Ok(event("proof")));
      let ack = relay
        .authenticate(&signer, Default::default())
        .await
        .unwrap();
      assert!(ack.accepted);
      Ok(())
    })
  };
  let mut read = relay
    .subscription_with_options(
      filter(json!({"kinds":[42],"authors":["one","two","three"]})),
      RelaySubscriptionOptions {
        id: Some("lifecycle-success".to_owned()),
        auth: RelayAuthOptions {
          on_auth_required: Some(Arc::new(handler)),
          ..Default::default()
        },
        ..Default::default()
      },
    )
    .activate();
  pending(&mut read);
  wire.reply(json!([
    "CLOSED",
    "lifecycle-success",
    "auth-required: login"
  ]));
  pending(&mut read);
  let challenge = "chal-%o-%O-100%-%s";
  wire.reply(json!(["AUTH", challenge]));
  pending(&mut read);
  assert_eq!(wire.values()[1], json!(["AUTH", event("proof")]));
  wire.reply(json!(["OK", "proof", true, "welcome"]));
  pending(&mut read);
  assert_eq!(wire.values()[2], wire.values()[0]);
  wire.reply(json!(["EOSE", "lifecycle-success"]));
  assert_eq!(item(&mut read).await, SubscriptionEvent::Eose);
  let lines = log.lock().clone();
  let refusal = lines
    .iter()
    .find(|line| line.contains("Relay refused REQ lifecycl"))
    .unwrap();
  assert!(refusal.contains("kinds=[42]"));
  assert!(refusal.contains("authors=3"));
  assert!(
    lines
      .iter()
      .all(|line| !line.contains("signature") && !line.contains("undefined"))
  );
  let mut trace = lines.iter();
  for part in [
    challenge,
    "Signing AUTH event",
    "Sending AUTH event for pubkey alice",
    "accepted AUTH for alice: welcome",
    "wait satisfied",
  ] {
    let line = trace.find(|line| line.contains(part)).unwrap();
    if part == "wait satisfied" {
      assert!(line.contains("alice"));
      assert!(line.contains("REQ lifecycl"));
    }
  }
  wire.disconnect(ConnectionError::ConnectTimeout);
  assert!(!relay.connected());
  let lines = log.lock();
  assert_eq!(
    lines
      .iter()
      .filter(|line| line.contains("Invalidating"))
      .count(),
    1
  );
  assert!(lines.last().unwrap().contains("1 authenticated"));
}

#[tokio::test(start_paused = true)]
async fn relay_auth_logs_bound_hostile_reasons_and_separate_handler_failures_from_timeouts() {
  let (wire, relay, log) = recorded();
  let request = ClientMessage::Req {
    id: "target".into(),
    filters: vec![Filter::default()],
  };
  let auth = RelayAuthOptions {
    auth_timeout: Some(SECOND),
    ..Default::default()
  };
  let hostile = format!(
    "auth-required: verify\naccepted AUTH for bob {}",
    "x".repeat(2048)
  );
  let mut count = 0;
  let phase = relay.run_auth_phase(&auth, request.clone(), hostile.clone(), &mut count);
  tokio::pin!(phase);
  assert!(phase.as_mut().now_or_never().is_none());
  let mut login = relay.auth(event("login")).activate();
  pending(&mut login);
  let rejection = "no".repeat(1024);
  wire.reply(json!(["OK", "login", false, rejection]));
  assert!(!item(&mut login).await.accepted);
  assert_eq!(phase.await, Err(ClientError::AuthTimeout(hostile.clone())));
  let lines = log.lock().clone();
  for (name, original) in [("Relay refused", hostile), ("rejected AUTH", rejection)] {
    let line = lines.iter().find(|line| line.contains(name)).unwrap();
    assert!(line.contains("more chars)"));
    assert!(line.len() < original.len());
    assert!(!line.contains('\n'));
  }
  assert!(lines[0].contains("\\x0aaccepted AUTH for bob"));
  assert!(
    lines
      .iter()
      .any(|line| line.contains("timed out after 1000ms"))
  );
  let auth = RelayAuthOptions {
    on_auth_required: Some(Arc::new(|_| {
      Box::pin(std::future::ready(Err("blocked\nplease retry".into())))
    })),
    ..Default::default()
  };
  let error = relay
    .run_auth_phase(&auth, request, "auth-required: login".into(), &mut 0)
    .await
    .unwrap_err();
  assert!(matches!(error,ClientError::AuthHandler{cause,..} if cause=="blocked\nplease retry"));
  assert!(
    log
      .lock()
      .last()
      .unwrap()
      .contains("onAuthRequired failed in phase 1/1: blocked\\x0aplease retry")
  );
}

#[tokio::test]
async fn relay_auth_logs_attribute_concurrent_outcomes_and_exhaustion_to_one_wire_id() {
  let (wire, relay, log) = recorded();
  let wait = |key: &str| RelayAuthOptions {
    wait_for_auth: AuthRequirement::Pubkeys(vec![key.to_owned()]),
    auth_timeout: None,
    ..Default::default()
  };
  let mut read = relay
    .subscription_with_options(
      Filter::default(),
      RelaySubscriptionOptions {
        id: Some("reqop-alog".into()),
        auth: wait("alice"),
        ..Default::default()
      },
    )
    .activate();
  let mut post = relay
    .publish_with_options(
      event("evtop-alog"),
      RelayPublishOptions {
        auth: wait("bob"),
        ..Default::default()
      },
    )
    .activate();
  pending(&mut read);
  pending(&mut post);
  for message in [
    json!(["AUTH", "token"]),
    json!(["CLOSED", "reqop-alog", "auth-required: read"]),
    json!(["OK", "evtop-alog", false, "auth-required: write"]),
  ] {
    wire.reply(message);
  }
  pending(&mut read);
  pending(&mut post);
  let lines = |key: &str| {
    log
      .lock()
      .iter()
      .filter(|line| line.contains(key))
      .cloned()
      .collect::<Vec<_>>()
  };
  let before = lines("EVENT evtop-al");
  assert!(before.iter().any(|line| line.contains("waiting for bob")));
  assert!(
    lines("REQ reqop-al")
      .iter()
      .any(|line| line.contains("phase 1/1"))
  );
  for key in ["alice", "bob"] {
    let mut login = relay
      .auth(Event {
        pubkey: key.into(),
        ..event(key)
      })
      .activate();
    pending(&mut login);
    wire.reply(json!(["OK", key, true, "welcome"]));
    assert!(item(&mut login).await.accepted);
    pending(&mut read);
    pending(&mut post);
    if key == "alice" {
      assert_eq!(lines("EVENT evtop-al"), before);
      assert!(
        lines("REQ reqop-al")
          .iter()
          .any(|line| line.contains("wait satisfied") && line.contains("alice"))
      );
      assert_eq!(
        wire.values().last(),
        Some(&json!(["REQ", "reqop-alog", {}]))
      );
    }
  }
  assert!(
    lines("EVENT evtop-al")
      .iter()
      .any(|line| line.contains("wait satisfied") && line.contains("bob"))
  );
  assert!(
    log
      .lock()
      .iter()
      .all(|line| !(line.contains("REQ reqop-al") && line.contains("EVENT evtop-al")))
  );
  wire.reply(json!(["OK", "evtop-alog", true, "stored"]));
  assert!(item(&mut post).await.accepted);
  wire.reply(json!(["CLOSED", "reqop-alog", "auth-required: still"]));
  assert_eq!(
    failure(&mut read).await,
    ClientError::AuthRequired("auth-required: still".into())
  );
  assert!(
    lines("REQ reqop-al")
      .last()
      .unwrap()
      .contains("auth retry budget of 1 phase(s) is exhausted")
  );
}
