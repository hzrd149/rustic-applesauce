use super::*;
use crate::extra::kehto::tests::fixture;
use async_trait::async_trait;
use std::collections::VecDeque;

struct ChangingSigner {
  keys: Mutex<VecDeque<Result<String, SignerError>>>,
  key: PrivateKeySigner,
}
impl ChangingSigner {
  fn new(keys: Vec<Result<String, SignerError>>) -> Arc<Self> {
    Arc::new(Self {
      keys: Mutex::new(keys.into()),
      key: PrivateKeySigner::from_bytes(&[1; 32]).unwrap(),
    })
  }
}
#[async_trait]
impl Signer for ChangingSigner {
  async fn get_public_key(&self) -> Result<String, SignerError> {
    self
      .keys
      .lock()
      .pop_front()
      .unwrap_or(Err(SignerError::Unavailable))
  }
  async fn sign_event(&self, draft: EventTemplate) -> Result<Event, SignerError> {
    self.key.sign_event(draft).await
  }
  async fn nip44_decrypt(&self, _sender: &str, text: &str) -> Result<String, SignerError> {
    Ok(text.to_owned())
  }
}

#[tokio::test]
async fn cvm_envelopes_recheck_identity_after_every_async_signer_operation() {
  let (ctx, _, alice, bob) = fixture();
  let wire = ChangingSigner::new(vec![])
    .key
    .sign_event(crate::factory::blank_event_template(21059))
    .await
    .unwrap();
  for keys in [
    vec![Err(SignerError::Locked)],
    vec![Ok(bob.clone())],
    vec![Ok(alice.clone()), Err(SignerError::Locked)],
    vec![Ok(alice.clone()), Ok(bob.clone())],
    vec![Ok(alice.clone()), Ok(alice.clone())],
  ] {
    let signer = ChangingSigner::new(keys);
    assert!(
      read_envelope(signer.as_ref(), &alice, &bob, wire.clone())
        .await
        .is_none()
    );
  }
  let signer = ChangingSigner::new(vec![Ok(alice.clone())]);
  assert!(
    read_envelope(&signer.key, &alice, &bob, wire.clone())
      .await
      .is_none()
  );
  let server = CvmServer {
    pubkey: bob.clone(),
    relays: vec!["wss://server.test".into()],
    ..Default::default()
  };
  for (keys, expected) in [
    (
      vec![Err(SignerError::Locked)],
      KehtoError::Signer(SignerError::Locked),
    ),
    (
      vec![Ok(alice.clone()), Err(SignerError::Locked)],
      KehtoError::Signer(SignerError::Locked),
    ),
    (
      vec![Ok(alice.clone()), Ok(bob.clone())],
      KehtoError::Invalid("signer changed the account event"),
    ),
  ] {
    let transport = authenticated_transport(
      &ctx,
      Default::default(),
      alice.clone(),
      ChangingSigner::new(keys),
      Arc::new(verify_event),
    );
    assert_eq!(
      transport
        .publish(
          &server,
          json!({}),
          &Default::default(),
          &ApprovalSignal::new()
        )
        .await,
      Err(expected)
    );
  }
  let signer = Arc::new(crate::signers::ReadonlySigner::new(&alice).unwrap());
  let transport = authenticated_transport(
    &ctx,
    Default::default(),
    alice,
    signer,
    Arc::new(verify_event),
  );
  assert!(matches!(
    transport
      .publish(
        &server,
        json!({}),
        &Default::default(),
        &ApprovalSignal::new()
      )
      .await,
    Err(KehtoError::Signer(_))
  ));
}

#[tokio::test]
async fn cvm_response_queue_reports_lag_then_drains_before_terminal_close() {
  let (tx, mut rx) = broadcast::channel(1);
  tx.send(json!(1)).unwrap();
  tx.send(json!(2)).unwrap();
  drop(tx);
  assert_eq!(next_response(&mut rx).await, Err(KehtoError::Lagged(1)));
  assert_eq!(next_response(&mut rx).await, Ok(json!(2)));
  assert_eq!(next_response(&mut rx).await, Err(SESSION_CLOSED));
}

#[tokio::test]
async fn cvm_transport_rejects_reopening_a_disposed_session() {
  let (ctx, _, _, bob) = fixture();
  let server = CvmServer {
    pubkey: bob,
    relays: vec!["wss://server.test".into()],
    ..Default::default()
  };
  let transport = create_cvm_transport(&ctx, Default::default()).unwrap();
  transport.close(&server);
  transport.dispose();
  assert_eq!(transport.session(&server).err(), Some(DISPOSED));
}

#[tokio::test]
async fn cvm_correlated_calls_stop_on_lag_or_revoked_progress_frames() {
  use futures_util::FutureExt;
  let (mut ctx, _, _, bob) = fixture();
  ctx.capacity = Capacity::new(1).unwrap();
  let config = KehtoCvmOptions {
    timeout_ms: Some(0),
    ..Default::default()
  };
  assert!(create_cvm_options(&ctx, config).is_err());
  let transport = create_cvm_transport(&ctx, Default::default()).unwrap();
  let server = CvmServer {
    pubkey: bob,
    relays: vec!["wss://server.test".into()],
    ..Default::default()
  };
  let invalid = CvmServer {
    pubkey: "0".repeat(64),
    ..server.clone()
  };
  assert!(matches!(
    transport
      .publish(
        &invalid,
        json!({}),
        &Default::default(),
        &ApprovalSignal::new()
      )
      .await,
    Err(KehtoError::Signer(_))
  ));
  transport.close(&invalid);
  let session = transport.session(&server).unwrap();
  let mut notifications = transport.0.notifications.subscribe();
  session.route(
    json!({"id":"not-pending","result":true}),
    &transport.0.notifications,
  );
  assert!(notifications.try_recv().is_err());
  let signal = ApprovalSignal::new();
  let message =
    json!({"id":"id","method":"tools/call","params":{"_meta":{"progressToken":"token"}}});
  let pending = transport.correlated(&session, message.clone(), &signal);
  tokio::pin!(pending);
  assert!(pending.as_mut().now_or_never().is_none());
  session.responses.send(json!({"id":"one"})).unwrap();
  session.responses.send(json!({"id":"two"})).unwrap();
  assert_eq!(pending.await, Err(KehtoError::Lagged(1)));
  assert!(session.pending.lock().is_empty());
  let pending = transport.correlated(&session, message, &signal);
  tokio::pin!(pending);
  assert!(pending.as_mut().now_or_never().is_none());
  for (i, frame) in ["start", "start"].into_iter().enumerate() {
    session.responses.send(json!({"method":"notifications/progress","params":{"progressToken":"token","progress":i,"cvm":{"type":"open-stream","frameType":frame}}})).unwrap();
    if i == 0 {
      assert!(pending.as_mut().now_or_never().is_none());
    }
  }
  signal.cancel();
  assert_eq!(pending.await, Err(KehtoError::Revoked));
  assert!(session.pending.lock().is_empty());
  transport.dispose();
}

#[tokio::test]
async fn cvm_permission_revocation_inside_authorization_discards_the_now_stale_reply() {
  let (ctx, _, _, _) = fixture();
  let service = create_kehto_cvm_service(
    &ctx,
    KehtoCvmOptions {
      default_relays: vec!["wss://server.test".into()],
      ..Default::default()
    },
  )
  .unwrap();
  let target = service.clone();
  service.on_registered(Arc::new(move |access| {
    target.on_permission_revoked(&access.window_id);
    Box::pin(async { Err(KehtoError::Denied) })
  }));
  assert!(
    service
      .handle_message("one", &json!({"type":"cvm.discover"}))
      .await
      .is_none()
  );
  service.dispose();
}
