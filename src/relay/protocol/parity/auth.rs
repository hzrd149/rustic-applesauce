use super::*;
use crate::signers::{PrivateKeySigner, ReadonlySigner, verify_event};

#[tokio::test]
async fn relay_auth_handler_panics_become_typed_terminal_failures() {
  let (_, relay) = pair();
  for (handler, expected) in [
    (
      Arc::new(
        |_: RelayAuthContext| -> futures_util::future::BoxFuture<'static, Result<(), String>> {
          panic!("rejected")
        },
      ) as RelayAuthHandler,
      "rejected",
    ),
    (
      Arc::new(|_| Box::pin(async { std::panic::panic_any(String::from("failed")) })),
      "failed",
    ),
    (
      Arc::new(|_| Box::pin(async { std::panic::panic_any(()) })),
      "authentication handler panicked",
    ),
  ] {
    let options = RelayAuthOptions {
      on_auth_required: Some(handler),
      ..Default::default()
    };
    let failure = relay
      .run_auth_phase(
        &options,
        ClientMessage::Event(event("test")),
        "reason".into(),
        &mut 0,
      )
      .await
      .unwrap_err();
    assert!(matches!(failure, ClientError::AuthHandler {cause, ..} if cause == expected));
  }
}

#[tokio::test(start_paused = true)]
async fn relay_auth_gate_charges_only_active_work_across_overlapping_windows() {
  let gate = AuthPhaseGate::default();
  let start = gate.now();
  let deadline = gate.sleep(SECOND * 3);
  tokio::pin!(deadline);
  assert!(deadline.as_mut().now_or_never().is_none());
  advance(SECOND).await;
  let first = gate.enter();
  let second = gate.enter();
  advance(SECOND * 12).await;
  assert!(deadline.as_mut().now_or_never().is_none());
  drop(first);
  assert!(gate.active());
  let during = gate.sleep(SECOND);
  advance(SECOND * 5).await;
  drop(second);
  assert!(!gate.active());
  assert_eq!(gate.now() - start, SECOND);
  advance(SECOND).await;
  assert!(during.now_or_never().is_some());
  assert!(deadline.as_mut().now_or_never().is_none());
  let before = Instant::now();
  deadline.await;
  assert_eq!(before.elapsed(), SECOND);
  let paired = gate.sleep(SECOND);
  let guard = gate.enter();
  advance(SECOND * 2).await;
  drop(guard);
  assert!(paired.now_or_never().is_none());
}

#[tokio::test(start_paused = true)]
async fn relay_auth_phase_rejects_disabled_or_exhausted_and_bounds_the_handler() {
  let (_, relay) = pair();
  let request = ClientMessage::Event(event("post"));
  let gate = AuthPhaseGate::new();
  let captured = Arc::new(Mutex::new(None));
  let saved = captured.clone();
  let mut options = RelayAuthOptions {
    gate: Some(gate.clone()),
    wait_for_auth: AuthRequirement::Disabled,
    auth_timeout: Some(SECOND),
    on_auth_required: Some(Arc::new(move |context| {
      assert_eq!(context.missing_pubkeys, None);
      *saved.lock() = Some(context.signal);
      Box::pin(std::future::pending())
    })),
    ..Default::default()
  };
  let mut attempts = 0;
  let refused = relay
    .run_auth_phase(
      &options,
      request.clone(),
      "auth-required".into(),
      &mut attempts,
    )
    .await
    .unwrap_err();
  assert!(refused.is_terminal_auth());
  assert!(captured.lock().is_none());
  assert_eq!(attempts, 0);
  options.wait_for_auth = AuthRequirement::Any;
  let timeout = relay
    .run_auth_phase(&options, request.clone(), "slow".into(), &mut attempts)
    .await
    .unwrap_err();
  assert_eq!(timeout, ClientError::AuthTimeout("slow".into()));
  assert_eq!(timeout.reason(), Some("slow"));
  assert_eq!(attempts, 1);
  assert!(captured.lock().as_ref().unwrap().is_cancelled());
  assert!(!gate.active());
  let refused = relay
    .run_auth_phase(&options, request.clone(), "exhausted".into(), &mut attempts)
    .await
    .unwrap_err();
  assert_eq!(refused.reason(), Some("exhausted"));
  options.auth_timeout = None;
  options.on_auth_required = None;
  options.wait_for_auth = AuthRequirement::Pubkeys(Vec::new());
  relay
    .run_auth_phase(&options, request.clone(), "empty".into(), &mut 0)
    .await
    .unwrap();
  options.wait_for_auth = AuthRequirement::Any;
  relay.close();
  assert_eq!(
    relay
      .run_auth_phase(&options, request, "closed".into(), &mut 0)
      .await,
    Err(ClientError::Cancelled)
  );
}

#[tokio::test]
async fn relay_auth_tracks_multiple_keys_and_preserves_accepted_state_on_late_rejection() {
  let (wire, relay) = pair();
  let mut alice = relay.auth(event("alice1")).activate();
  pending(&mut alice);
  assert_eq!(relay.authentication(), Some(event("alice1")));
  assert!(relay.authentication_response().is_none());
  assert!(!relay.authenticated());
  let mut bob_event = event("bob1");
  bob_event.pubkey = "bob".into();
  let mut bob = relay.auth(bob_event.clone()).activate();
  pending(&mut bob);
  assert_eq!(relay.authentications().len(), 2);
  wire.reply(json!(["OK", "alice1", true, "first"]));
  assert!(item(&mut alice).await.accepted);
  assert!(relay.authenticated());
  assert_eq!(relay.authentication(), Some(bob_event));
  assert_eq!(relay.authentication_response(), None);
  assert_eq!(relay.authenticated_as().as_deref(), Some("alice"));
  assert!(!relay.is_authenticated_for(&["alice".to_owned(), "bob".to_owned()]));
  wire.reply(json!(["OK", "bob1", true, "second"]));
  assert!(item(&mut bob).await.accepted);
  assert_eq!(relay.authenticated_pubkeys(), ["alice", "bob"]);
  assert!(relay.is_authenticated("alice"));
  assert!(relay.is_authenticated_for(&["bob".to_owned(), "alice".to_owned()]));
  assert_eq!(relay.authenticated_as().as_deref(), Some("bob"));
  let mut alice2 = relay.auth(event("alice2")).activate();
  pending(&mut alice2);
  assert_eq!(relay.authentications()["alice"].event.id, "alice1");
  wire.reply(json!(["OK", "alice2", false, "auth-required: denied"]));
  assert!(!item(&mut alice2).await.accepted);
  assert!(!relay.authentication_response().unwrap().ok);
  assert!(relay.is_authenticated("alice"));
  assert_eq!(relay.authentications()["alice"].event.id, "alice1");
  wire.reply(json!(["AUTH", "new"]));
  assert_eq!(relay.challenge().as_deref(), Some("new"));
  wire.disconnect(ConnectionError::RemoteClose {
    code: 1000,
    reason: "normal".into(),
  });
  assert!(relay.authentications().is_empty());
  assert!(!relay.authenticated());
  assert_eq!(relay.challenge(), None);
  assert!(relay.authentication().is_none());
}

#[tokio::test]
async fn relay_auth_identical_ids_wait_for_distinct_ok_and_reject_stale_challenge() {
  let (wire, relay) = pair();
  wire.reply(json!(["AUTH", "held"]));
  let source = relay.auth(event("same"));
  let mut first = source.activate();
  let mut second = source.activate();
  pending(&mut first);
  pending(&mut second);
  assert_eq!(wire.values().len(), 1);
  wire.reply(json!(["OK", "same", false, "first"]));
  assert!(!item(&mut first).await.accepted);
  pending(&mut second);
  assert_eq!(wire.values().len(), 2);
  assert_eq!(relay.authentication_response(), None);
  wire.reply(json!(["OK", "same", true, "second"]));
  assert_eq!(item(&mut second).await.message, "second");
  let mut first = source.activate();
  let mut waiting = source.activate();
  pending(&mut first);
  pending(&mut waiting);
  wire.reply(json!(["AUTH", "new"]));
  drop(first);
  let stale = failure(&mut waiting).await;
  assert_eq!(stale, ClientError::AuthChallengeStale);
  assert_eq!(stale.at(URL).url, URL);
  assert_eq!(wire.values().len(), 3);
  let mut auth = source.activate();
  pending(&mut auth);
  wire.reply(json!(["OK", "same", true, "accepted"]));
  wire.disconnect(ConnectionError::Read("closed before dispatch".into()));
  assert!(item(&mut auth).await.accepted);
  assert!(!relay.authenticated());
}

#[tokio::test]
async fn relay_authenticate_signs_the_current_nip42_challenge_with_the_library_signer() {
  let (wire, relay) = pair();
  let signer = PrivateKeySigner::from_bytes(&[1; 32]).unwrap();
  let login = relay.authenticate_with_signer(
    &signer,
    RelayAuthenticateOptions {
      timeout: None,
      ..Default::default()
    },
  );
  tokio::pin!(login);
  assert!(login.as_mut().now_or_never().is_none());
  assert!(wire.values().is_empty());
  wire.connection(ConnectionEvent::Opened);
  wire.reply(json!(["AUTH", "fresh"]));
  assert!(login.as_mut().now_or_never().is_none());
  let sent = wire.values();
  assert_eq!(sent[0][0], "AUTH");
  let candidate: Event = serde_json::from_value(sent[0][1].clone()).unwrap();
  assert_eq!(candidate.kind, 22242);
  assert_eq!(candidate.tags, [["relay", URL], ["challenge", "fresh"]]);
  assert_eq!(candidate.pubkey, signer.public_key());
  assert!(verify_event(&candidate));
  wire.reply(json!(["OK", candidate.id, true, "welcome"]));
  assert!(login.await.unwrap().accepted);
  let readonly = ReadonlySigner::new(&signer.public_key()).unwrap();
  let failure = relay
    .authenticate_with_signer(&readonly, Default::default())
    .await
    .unwrap_err();
  assert_eq!(
    failure,
    ClientError::Signer(crate::signers::SignerError::Unsupported.to_string())
  );
  assert_eq!(wire.values().len(), 1);
}

#[tokio::test]
async fn relay_authenticate_discards_changed_drafts_and_limits_resigning() {
  let (wire, relay) = pair();
  wire.reply(json!(["AUTH", "old"]));
  let signer = |template: AuthTemplate| {
    let challenge = template.tags[1][1].clone();
    if challenge == "old" {
      wire.reply(json!(["AUTH", "current"]));
    }
    std::future::ready(Ok(event(&challenge)))
  };
  let login = relay.authenticate(&signer, Default::default());
  tokio::pin!(login);
  assert!(login.as_mut().now_or_never().is_none());
  assert_eq!(wire.values(), [json!(["AUTH", event("current")])]);
  wire.reply(json!(["OK", "current", true, "signed"]));
  assert!(login.await.unwrap().accepted);
  wire.reply(json!(["AUTH", "old"]));
  let error = relay
    .authenticate(
      &signer,
      RelayAuthenticateOptions {
        challenge_retries: 0,
        ..Default::default()
      },
    )
    .await
    .unwrap_err();
  assert_eq!(error, ClientError::AuthChallengeChanged);
  assert_eq!(error.at(URL).url, URL);
  let mut held = relay.auth(event("current")).activate();
  pending(&mut held);
  let queued = relay.authenticate(&signer, Default::default());
  tokio::pin!(queued);
  assert!(queued.as_mut().now_or_never().is_none());
  wire.reply(json!(["AUTH", "queued"]));
  drop(held);
  assert!(queued.as_mut().now_or_never().is_none());
  assert_eq!(wire.values().last().unwrap()[1]["id"], "queued");
  wire.reply(json!(["OK", "queued", true, "ok"]));
  assert!(queued.await.unwrap().accepted);
}

#[tokio::test(start_paused = true)]
async fn relay_authenticate_deadline_abort_and_disconnect_do_not_send_late_auth() {
  let (wire, relay) = pair();
  let pending_signer = |_: AuthTemplate| std::future::pending();
  for time in [Duration::ZERO, SECOND] {
    let options = RelayAuthenticateOptions {
      timeout: Some(time),
      ..Default::default()
    };
    let failure = relay
      .authenticate(&pending_signer, options)
      .await
      .unwrap_err();
    assert!(matches!(failure,ClientError::AuthChallengeTimeout(t) if t==time));
    assert_eq!(failure.at(URL).url, URL);
  }
  let options = RelayAuthenticateOptions::default();
  let abort = options.signal.clone();
  let login = relay.authenticate(&pending_signer, options);
  tokio::pin!(login);
  assert!(login.as_mut().now_or_never().is_none());
  wire.connection(ConnectionEvent::Opened);
  assert!(login.as_mut().now_or_never().is_none());
  wire.reply(json!(["AUTH", "fresh"]));
  assert!(login.as_mut().now_or_never().is_none());
  abort.cancel();
  assert_eq!(login.await, Err(ClientError::Cancelled));
  let login = relay.authenticate(&pending_signer, Default::default());
  tokio::pin!(login);
  assert!(login.as_mut().now_or_never().is_none());
  wire.lag(14);
  assert_eq!(login.await, Err(ClientError::Lagged { missed: 14 }));
  let login = relay.authenticate(&pending_signer, Default::default());
  tokio::pin!(login);
  assert!(login.as_mut().now_or_never().is_none());
  wire.disconnect(ConnectionError::ConnectTimeout);
  assert_eq!(
    login.await,
    Err(ClientError::Transport(ManagedSocketEvent::Connection(
      ConnectionEvent::Disconnected {
        cause: Arc::new(ConnectionError::ConnectTimeout),
        will_retry: false
      }
    )))
  );
  relay.close();
  let failure = relay
    .authenticate(&pending_signer, Default::default())
    .await
    .unwrap_err();
  assert_eq!(failure, ClientError::Cancelled);
  assert!(wire.values().is_empty());

  let (wire, relay) = pair();
  let waiting = relay.authenticate(&pending_signer, Default::default());
  tokio::pin!(waiting);
  assert!(waiting.as_mut().now_or_never().is_none());
  relay.close();
  assert_eq!(waiting.await, Err(ClientError::Cancelled));
  assert!(wire.values().is_empty());
}

#[tokio::test(start_paused = true)]
async fn relay_auth_orders_concurrent_identities_and_records_negative_verdict_errors() {
  let (wire, relay) = pair();
  let mut alice = relay.auth(event("alice")).activate();
  let mut bob_event = event("bob");
  bob_event.pubkey = "bob".to_owned();
  let mut bob = relay.auth(bob_event).activate();
  pending(&mut alice);
  pending(&mut bob);
  wire.reply(json!(["OK", "bob", true, "welcome"]));
  assert!(item(&mut bob).await.accepted);
  assert_eq!(relay.authenticated_pubkeys(), ["bob"]);
  wire.reply(json!(["OK", "alice", true, "welcome"]));
  assert!(item(&mut alice).await.accepted);
  assert_eq!(relay.authenticated_pubkeys(), ["alice", "bob"]);
  assert_eq!(relay.authenticated_as(), Some("bob".to_owned()));
  let mut charlie = event("charlie");
  charlie.pubkey = "charlie".to_owned();
  let mut expired = relay.auth(charlie.clone()).activate();
  assert_eq!(
    failure(&mut expired).await,
    ClientError::EventTimeout(SECOND * 10)
  );
  assert_eq!(relay.authentications()["charlie"].response, None);
  let mut denied = relay.auth(charlie.clone()).activate();
  pending(&mut denied);
  wire.reply(json!(["OK", "charlie", false, "restricted: forbidden"]));
  assert!(!item(&mut denied).await.accepted);
  let rejected = relay.authentications()["charlie"].response.clone().unwrap();
  assert_eq!(rejected.from, URL);
  assert_eq!(rejected.error.unwrap().reason, "restricted: forbidden");
  assert!(!relay.is_authenticated("charlie"));
  let mut retry = relay.auth(charlie).activate();
  pending(&mut retry);
  wire.reply(json!(["OK", "charlie", true, "welcome"]));
  assert!(item(&mut retry).await.accepted);
  assert!(relay.is_authenticated("charlie"));
  assert_eq!(relay.authenticated_as(), Some("charlie".to_owned()));
}

#[tokio::test(start_paused = true)]
async fn relay_authenticate_cancellation_after_dispatch_ignores_late_acknowledgements() {
  for timeout in [true, false] {
    let (wire, relay) = pair();
    wire.reply(json!(["AUTH", "token"]));
    let options = RelayAuthenticateOptions {
      timeout: Some(SECOND),
      ..Default::default()
    };
    let signal = options.signal.clone();
    let signer = |_: AuthTemplate| std::future::ready(Ok(event("signed")));
    let login = relay.authenticate(&signer, options);
    tokio::pin!(login);
    assert!(login.as_mut().now_or_never().is_none());
    assert_eq!(wire.values(), [json!(["AUTH", event("signed")])]);
    if timeout {
      advance(SECOND).await;
      assert_eq!(login.await, Err(ClientError::AuthChallengeTimeout(SECOND)));
    } else {
      signal.cancel();
      assert_eq!(login.await, Err(ClientError::Cancelled));
    }
    wire.reply(json!(["OK", "signed", true, "late"]));
    assert!(!relay.authenticated());
    assert_eq!(relay.authentication_response(), None);
  }
}

#[tokio::test(start_paused = true)]
async fn relay_authenticate_bounds_signing_and_keeps_a_previous_identity_on_stall_or_cancel() {
  let (wire, relay) = pair();
  wire.reply(json!(["AUTH", "login"]));
  let signer = |_: AuthTemplate| std::future::ready(Ok(event("same")));
  let mut raw = relay.auth(event("same")).activate();
  pending(&mut raw);
  let queued = relay.authenticate(
    &signer,
    RelayAuthenticateOptions {
      timeout: None,
      ..Default::default()
    },
  );
  tokio::pin!(queued);
  assert!(queued.as_mut().now_or_never().is_none());
  assert_eq!(wire.values().len(), 1);
  wire.reply(json!(["OK", "same", true, "welcome"]));
  assert!(item(&mut raw).await.accepted);
  assert!(relay.is_authenticated("alice"));
  assert_eq!(queued.await, Err(ClientError::EventTimeout(SECOND * 10)));
  assert_eq!(wire.values().len(), 2);
  assert!(relay.is_authenticated("alice"));

  let options = RelayAuthenticateOptions::default();
  let signal = options.signal.clone();
  let another = relay.authenticate(&signer, options);
  tokio::pin!(another);
  assert!(another.as_mut().now_or_never().is_none());
  signal.cancel();
  assert_eq!(another.await, Err(ClientError::Cancelled));
  assert!(relay.is_authenticated("alice"));

  let slow = |_: AuthTemplate| std::future::pending();
  let options = RelayAuthenticateOptions {
    timeout: Some(SECOND),
    ..Default::default()
  };
  let started = Instant::now();
  assert_eq!(
    relay.authenticate(&slow, options).await,
    Err(ClientError::AuthChallengeTimeout(SECOND))
  );
  assert_eq!(started.elapsed(), SECOND);
  assert_eq!(wire.values().len(), 3);
  assert!(relay.is_authenticated("alice"));
}

#[tokio::test(start_paused = true)]
async fn relay_auth_queued_on_a_closed_connection_cannot_use_the_next_one() {
  let (wire, relay) = pair();
  wire.reply(json!(["AUTH", "previous"]));
  let operation = relay.auth(event("same"));
  let mut first = operation.activate();
  let mut queued = operation.activate();
  pending(&mut first);
  pending(&mut queued);
  wire.disconnect(ConnectionError::Read("closed".into()));
  assert!(failure(&mut first).await.is_reconnectable());
  assert!(!relay.ready());
  wire.connection(ConnectionEvent::Opened);
  wire.reply(json!(["AUTH", "previous"]));
  assert_eq!(failure(&mut queued).await, ClientError::AuthChallengeStale);
  assert_eq!(wire.values().len(), 1);
  assert!(!relay.authenticated());
}

#[tokio::test(start_paused = true)]
async fn relay_authenticate_resigns_a_queued_candidate_after_transport_replacement() {
  let (wire, relay) = pair();
  let signer = |template: AuthTemplate| std::future::ready(Ok(event(&template.tags[1][1])));
  wire.reply(json!(["AUTH", "old"]));
  let first = relay.authenticate(&signer, Default::default());
  let second = relay.authenticate(&signer, Default::default());
  tokio::pin!(first, second);
  assert!(first.as_mut().now_or_never().is_none());
  assert!(second.as_mut().now_or_never().is_none());
  assert_eq!(wire.values(), [json!(["AUTH", event("old")])]);
  wire.disconnect(ConnectionError::RemoteClose {
    code: 1006,
    reason: "failed".into(),
  });
  assert!(first.await.unwrap_err().is_reconnectable());
  assert!(second.as_mut().now_or_never().is_none());
  wire.connection(ConnectionEvent::Opened);
  assert!(second.as_mut().now_or_never().is_none());
  assert_eq!(wire.values().len(), 1);
  wire.reply(json!(["AUTH", "new"]));
  assert!(second.as_mut().now_or_never().is_none());
  assert_eq!(wire.values()[1], json!(["AUTH", event("new")]));
  wire.reply(json!(["OK", "new", true, "welcome"]));
  assert!(second.await.unwrap().accepted);
  assert!(relay.is_authenticated("alice"));
}

#[tokio::test]
async fn relay_diagnostics_separate_auth_namespaces_bound_peer_text_and_allow_reentrant_sinks() {
  let (wire, mut relay) = pair();
  let logger = crate::logger::Logger::new();
  Arc::get_mut(&mut relay.runtime).unwrap().log = log::RelayLog::new(&logger, URL);
  let emitted = Arc::new(Mutex::new(Vec::new()));
  let captured = emitted.clone();
  let runtime = Arc::downgrade(&relay.runtime);
  logger.set_sink(Arc::new(move |_, record| {
    let connected = runtime.upgrade().unwrap().current(|s| s.status.connected);
    captured.lock().push((record.clone(), connected));
  }));
  logger.enable_namespaces("applesauce:Relay:*");
  wire.connection(ConnectionEvent::Opened);
  assert!(relay.connected());
  wire.reply(json!([
    "AUTH",
    format!("challenge-broad\n%o{}", "x".repeat(300))
  ]));
  assert!(relay.challenge().is_some());
  let entries = emitted.lock().clone();
  assert_eq!(entries.len(), 2);
  assert!(entries[0].1);
  assert_eq!(entries[0].0.namespace, format!("applesauce:Relay:{URL}"));
  assert_eq!(
    entries[1].0.namespace,
    format!("applesauce:Relay:auth:{URL}")
  );
  assert!(entries[1].0.message.contains("challenge-broad"));
  assert!(entries[1].0.message.contains("more chars"));
  assert!(!entries[1].0.message.contains('\n'));
  logger.enable_namespaces(&format!("applesauce:Relay:{URL}*"));
  wire.connection(ConnectionEvent::Opened);
  assert!(relay.connected());
  wire.reply(json!(["AUTH", "challenge-hidden"]));
  assert_eq!(relay.challenge().as_deref(), Some("challenge-hidden"));
  assert_eq!(emitted.lock().len(), 3);
  assert_eq!(emitted.lock()[2].0.message, "Connected");

  logger.enable_namespaces(&format!("applesauce:Relay:auth:{URL}"));
  wire.connection(ConnectionEvent::Opened);
  assert!(relay.connected());
  wire.reply(json!(["AUTH", "challenge-visible"]));
  assert_eq!(relay.challenge().as_deref(), Some("challenge-visible"));
  assert_eq!(emitted.lock().len(), 4);
  assert!(emitted.lock()[3].0.message.contains("challenge-visible"));
  let mut req = relay
    .raw_req(
      filter(json!({"kinds":[1,7],"search":"private words"})),
      Some("sub-refusal-line".into()),
    )
    .activate();
  item(&mut req).await;
  wire.reply(json!([
    "CLOSED",
    "sub-refusal-line",
    "auth-required: authenticate"
  ]));
  assert!(failure(&mut req).await.is_terminal_auth());
  let refusal = emitted.lock().last().unwrap().0.message.clone();
  assert!(refusal.contains("Relay refused REQ sub-refu"));
  assert!(refusal.contains("kinds=[1,7]"));
  assert!(!refusal.contains("private words"));
  for id in ["first-id-00", "other-id-00"] {
    let mut raw = relay.event(event(id)).activate();
    pending(&mut raw);
    wire.reply(json!(["OK", id, false, "auth-required: refused"]));
    assert!(failure(&mut raw).await.is_terminal_auth());
  }
  assert_eq!(
    emitted
      .lock()
      .iter()
      .filter(|(record, _)| record.message.contains("Relay refused EVENT"))
      .count(),
    2
  );
  let mut denied = relay.auth(event("denied")).activate();
  relay.set_ready(false);
  pending(&mut denied);
  assert!(
    !emitted
      .lock()
      .iter()
      .any(|(record, _)| record.message.contains("Sending AUTH"))
  );
  relay.set_ready(true);
  pending(&mut denied);
  assert!(
    emitted
      .lock()
      .last()
      .unwrap()
      .0
      .message
      .contains("Sending AUTH event for pubkey alice")
  );
  wire.reply(json!(["OK", "denied", false, "blocked"]));
  assert!(!item(&mut denied).await.accepted);
  assert!(
    emitted
      .lock()
      .last()
      .unwrap()
      .0
      .message
      .contains("rejected AUTH")
  );
  let invalidations = || {
    emitted
      .lock()
      .iter()
      .filter(|(record, _)| record.message.contains("Invalidating"))
      .map(|(record, _)| record.message.clone())
      .collect::<Vec<_>>()
  };
  wire.disconnect(ConnectionError::ConnectTimeout);
  assert!(!relay.connected());
  assert!(invalidations().is_empty());
  wire.connection(ConnectionEvent::Opened);
  wire.reply(json!(["AUTH", "challenge-with-pending-proof"]));
  let mut unanswered = relay.auth(event("unanswered")).activate();
  pending(&mut unanswered);
  assert_eq!(
    relay.challenge().as_deref(),
    Some("challenge-with-pending-proof")
  );
  assert!(!relay.authenticated());
  wire.disconnect(ConnectionError::ConnectTimeout);
  assert!(!relay.connected());
  assert!(invalidations().is_empty());
  drop(unanswered);
  wire.connection(ConnectionEvent::Opened);
  wire.reply(json!(["AUTH", "challenge"]));
  let mut proof = relay.auth(event("proof")).activate();
  pending(&mut proof);
  wire.reply(json!(["OK", "proof", true, "welcome"]));
  assert!(item(&mut proof).await.accepted);
  assert!(
    emitted
      .lock()
      .last()
      .unwrap()
      .0
      .message
      .contains("accepted AUTH")
  );
  wire.disconnect(ConnectionError::ConnectTimeout);
  assert!(!relay.connected());
  let lines = invalidations();
  assert_eq!(lines.len(), 1);
  assert!(lines[0].contains("1 authenticated"));
  assert!(lines[0].contains("challenge"));
}

#[tokio::test]
async fn relay_active_only_diagnostics_do_not_announce_writes_rejected_by_the_socket() {
  let mut wire = TestWire::new();
  wire.passive = false;
  let mut relay = Relay::new(Nip01Codec::new(wire.clone()));
  let logger = crate::logger::Logger::new();
  Arc::get_mut(&mut relay.runtime).unwrap().log = log::RelayLog::new(&logger, URL);
  logger.enable_namespaces("applesauce:Relay:auth:*");
  let emitted = Arc::new(Mutex::new(Vec::new()));
  let captured = emitted.clone();
  logger.set_sink(Arc::new(move |_, record| {
    captured.lock().push(record.message.clone())
  }));
  wire.fail.lock().push_back(SendError::Stopped);
  let mut auth = relay.auth(event("denied")).activate();
  assert_eq!(
    failure(&mut auth).await,
    ClientError::Admission(SendError::Stopped)
  );
  assert!(emitted.lock().is_empty());
  let mut auth = relay.auth(event("login")).activate();
  pending(&mut auth);
  wire.reply(json!(["OK", "login", true, "ok"]));
  assert!(item(&mut auth).await.accepted);
  let mut input = relay.observed_events();
  wire.disconnect(ConnectionError::ConnectTimeout);
  assert!(input.next().await.is_some());
  let lines = emitted.lock();
  assert_eq!(lines.len(), 3);
  assert!(lines[2].contains("Invalidating"));
  assert!(!lines[2].contains("challenge"));
}

async fn delegated_auth(context: &RelayAuthContext, key: &str, id: &str) -> bool {
  let relay = context
    .relay
    .as_ref()
    .unwrap()
    .get::<Nip01Codec<TestWire>>()
    .unwrap();
  let signer = |template: AuthTemplate| {
    assert_eq!(template.tags[1][1], "c1");
    std::future::ready(Ok(Event {
      pubkey: key.to_owned(),
      ..event(id)
    }))
  };
  relay
    .authenticate(
      &signer,
      RelayAuthenticateOptions {
        signal: context.signal.clone(),
        ..Default::default()
      },
    )
    .await
    .unwrap()
    .accepted
}

#[tokio::test]
async fn relay_overlapping_multi_key_handlers_serialize_each_identical_auth_frame() {
  let (wire, relay) = pair();
  let required = vec!["alice".to_owned(), "bob".to_owned()];
  let options = RelaySubscriptionOptions {
    auth: RelayAuthOptions {
      wait_for_auth: AuthRequirement::Pubkeys(required.clone()),
      on_auth_required: Some(Arc::new(|context| {
        Box::pin(async move {
          let outcomes = tokio::join!(
            delegated_auth(&context, "alice", "first"),
            delegated_auth(&context, "bob", "second")
          );
          assert_eq!(outcomes, (true, true));
          Ok(())
        })
      })),
      ..Default::default()
    },
    ..Default::default()
  };
  let operation = relay.subscription_with_options(Filter::default(), options);
  let mut first = operation.activate();
  let mut second = operation.activate();
  pending(&mut first);
  let a = wire.last_id();
  pending(&mut second);
  let b = wire.last_id();
  wire.reply(json!(["AUTH", "c1"]));
  for id in [&a, &b] {
    wire.reply(json!(["CLOSED", id, "auth-required: protected"]));
  }
  pending(&mut first);
  pending(&mut second);
  assert_eq!(wire.values().len(), 4);
  for round in 1..=2 {
    for id in ["first", "second"] {
      wire.reply(json!(["OK", id, true, "accepted"]));
    }
    pending(&mut first);
    pending(&mut second);
    assert_eq!(
      wire
        .values()
        .iter()
        .filter(|message| message[0] == "REQ")
        .count(),
      2 + round
    );
  }
  assert_eq!(
    wire
      .values()
      .iter()
      .filter(|message| message[0] == "AUTH")
      .count(),
    4
  );
  assert!(relay.is_authenticated_for(&required));
  wire.reply(json!(["EOSE", a]));
  wire.reply(json!(["EOSE", b]));
  assert_eq!(item(&mut first).await, SubscriptionEvent::Eose);
  assert_eq!(item(&mut second).await, SubscriptionEvent::Eose);
}

#[tokio::test]
async fn relay_acceptance_survives_a_sibling_handler_verdict_and_unblocks_the_read() {
  let (wire, relay) = pair();
  let options = RelaySubscriptionOptions {
    auth: RelayAuthOptions {
      wait_for_auth: AuthRequirement::Pubkeys(vec!["alice".to_owned()]),
      on_auth_required: Some(Arc::new(|context| {
        Box::pin(async move {
          let outcomes = tokio::join!(
            delegated_auth(&context, "alice", "accepted"),
            delegated_auth(&context, "alice", "duplicate")
          );
          assert_eq!(outcomes, (true, false));
          Ok(())
        })
      })),
      ..Default::default()
    },
    ..Default::default()
  };
  let mut read = relay
    .subscription_with_options(Filter::default(), options)
    .activate();
  pending(&mut read);
  let id = wire.last_id();
  wire.reply(json!(["AUTH", "c1"]));
  wire.reply(json!(["CLOSED", id, "auth-required: protected"]));
  pending(&mut read);
  assert_eq!(wire.values().len(), 3);
  wire.reply(json!(["OK", "accepted", true, "welcome"]));
  wire.reply(json!(["OK", "duplicate", false, "restricted: duplicate"]));
  pending(&mut read);
  assert_eq!(wire.values()[3], json!(["REQ", id, {}]));
  wire.reply(json!(["EVENT", id, event("reply")]));
  assert_eq!(
    item(&mut read).await,
    SubscriptionEvent::Event(event("reply"))
  );
  assert!(relay.is_authenticated("alice"));
}

#[tokio::test]
async fn relay_dropping_an_auth_blocked_read_cancels_the_whole_handler() {
  let (wire, relay) = pair();
  let signal = Arc::new(Mutex::new(None));
  let captured = signal.clone();
  let options = RelaySubscriptionOptions {
    auth: RelayAuthOptions {
      wait_for_auth: AuthRequirement::Pubkeys(vec!["alice".to_owned(), "bob".to_owned()]),
      on_auth_required: Some(Arc::new(move |context| {
        *captured.lock() = Some(context.signal.clone());
        Box::pin(async move {
          for key in ["alice", "bob"] {
            assert!(delegated_auth(&context, key, key).await);
          }
          Ok(())
        })
      })),
      ..Default::default()
    },
    ..Default::default()
  };
  let operation = relay.subscription_with_options(Filter::default(), options);
  let mut read = operation.activate();
  pending(&mut read);
  wire.reply(json!(["AUTH", "c1"]));
  wire.reply(json!([
    "CLOSED",
    wire.last_id(),
    "auth-required: protected"
  ]));
  pending(&mut read);
  assert_eq!(wire.values()[1][1]["pubkey"], "alice");
  let signal = signal.lock().clone().unwrap();
  assert!(!signal.is_cancelled());
  drop(read);
  assert!(signal.is_cancelled());
  wire.reply(json!(["OK", "alice", true, "late"]));
  assert!(!relay.authenticated());
  assert_eq!(wire.values().len(), 2);
  let mut next = operation.activate();
  pending(&mut next);
  let id = wire.last_id();
  wire.reply(json!(["CLOSED", id, "auth-required: protected"]));
  for (i, key) in ["alice", "bob"].into_iter().enumerate() {
    pending(&mut next);
    assert_eq!(wire.values()[3 + i][1]["pubkey"], key);
    wire.reply(json!(["OK", key, true, "welcome"]));
  }
  pending(&mut next);
  assert_eq!(wire.values()[5], json!(["REQ", id, {}]));
}
