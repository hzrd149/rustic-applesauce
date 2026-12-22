use super::*;

struct Remote {
  client: NostrConnectSigner,
  remote: PrivateKeySigner,
  hub: Arc<Hub>,
}

impl Remote {
  fn new(options: NostrConnectSignerOptions) -> Self {
    let remote = PrivateKeySigner::new();
    let hub = Hub::new();
    let client = connected_signer(&hub, &remote, options);
    Self {
      client,
      remote,
      hub,
    }
  }

  async fn request(&self) -> NostrConnectRequest {
    self.hub.last_request(&self.remote).await
  }

  async fn answer<T>(&self, future: impl Future<Output = T>, method: Method, result: Value) -> T {
    tokio::pin!(future);
    assert!(futures_util::poll!(&mut future).is_pending());
    let request = self.request().await;
    assert_eq!(request.method, method);
    response(&self.client, &self.remote, &request.id, result, None).await;
    future.await
  }
}

#[test]
fn signer_and_provider_validate_configuration_and_require_a_runtime_to_listen() {
  let hub = Hub::new();
  assert!(NostrConnectSigner::new(hub.clone(), Default::default()).is_err());
  assert!(
    NostrConnectProvider::new(
      hub.clone(),
      Arc::new(PrivateKeySigner::new()),
      Default::default()
    )
    .is_err()
  );
  for opts in [
    NostrConnectSignerOptions {
      remote: Some("bad".into()),
      ..signer_options()
    },
    NostrConnectSignerOptions {
      pubkey: Some("bad".into()),
      ..signer_options()
    },
    NostrConnectSignerOptions {
      max_pending: 0,
      ..signer_options()
    },
  ] {
    assert!(NostrConnectSigner::new(hub.clone(), opts).is_err());
  }
  let client = NostrConnectSigner::new(hub, signer_options()).unwrap();
  assert_eq!(
    futures_util::FutureExt::now_or_never(client.open()),
    Some(Err(SignerError::Unavailable))
  );
}

#[tokio::test(start_paused = true)]
async fn pinned_ack_has_three_params_unknown_ids_do_nothing_and_a_legacy_pubkey_can_resume() {
  let f = Remote::new(signer_options());
  let client = &f.client;
  let mut connect = Box::pin(client.connect(Some("bunker"), &[]));
  assert!(futures_util::poll!(&mut connect).is_pending());
  let request = f.request().await;
  assert_eq!(
    request.params,
    [f.remote.public_key(), "bunker".into(), String::new()]
  );
  assert_eq!(client.pending_requests(), 1);
  response(client, &f.remote, "different", json!("ack"), None).await;
  assert!(futures_util::poll!(&mut connect).is_pending());
  response(client, &f.remote, &request.id, json!("ack"), None).await;
  assert_eq!(connect.await.unwrap(), "ack");
  assert!(client.is_connected());
  assert_eq!(client.pending_requests(), 0);
  let legacy = NostrConnectSigner::new(
    f.hub.clone(),
    NostrConnectSignerOptions {
      pubkey: Some(f.remote.public_key()),
      ..signer_options()
    },
  )
  .unwrap();
  assert!(legacy.remote().is_none());
  legacy.require_connection().await.unwrap();
  assert_eq!(legacy.remote(), Some(f.remote.public_key()));
  assert_eq!(
    legacy.get_public_key().await.unwrap(),
    f.remote.public_key()
  );
  assert_eq!(f.hub.published.lock().len(), 1);
  legacy.close().await;
  client.close().await;
}

#[tokio::test(start_paused = true)]
async fn client_uses_custom_verification_before_decryption_and_rejects_bad_returned_events() {
  let calls = Arc::new(AtomicUsize::new(0));
  let counter = calls.clone();
  let configured = Arc::new(move |event: &Event| {
    counter.fetch_add(1, Ordering::Relaxed);
    event.kind == NOSTR_CONNECT_KIND && verify_event(event)
  });
  let f = Remote::new(NostrConnectSignerOptions {
    verify_event: configured.clone(),
    ..signer_options()
  });
  let c = &f.client;
  let mut pending = Box::pin(c.ping());
  assert!(futures_util::poll!(&mut pending).is_pending());
  let request = f.request().await;
  let other = PrivateKeySigner::new();
  response(c, &other, &request.id, json!("pong"), None).await;
  assert_eq!(calls.load(Ordering::Relaxed), 0);
  let key = c.client_pubkey();
  let mut broken = envelope(
    &f.remote,
    &key,
    &json!({"id":request.id,"result":"pong"}),
    false,
  )
  .await
  .unwrap();
  broken.sig.clear();
  let kind = f.remote.sign_event(template()).await.unwrap();
  let unrelated = envelope(
    &f.remote,
    &other.public_key(),
    &json!({"id":request.id,"result":"pong"}),
    false,
  )
  .await
  .unwrap();
  let malformed = f
    .remote
    .sign_event(EventTemplate {
      kind: NOSTR_CONNECT_KIND,
      tags: broken.tags.clone(),
      ..template()
    })
    .await
    .unwrap();
  let invalid_json = envelope(&f.remote, &key, &"text", false).await.unwrap();
  for invalid in [broken, kind, unrelated, malformed, invalid_json] {
    c.handle_event(&invalid).await.unwrap();
  }
  assert_eq!(calls.load(Ordering::Relaxed), 4);
  assert!(futures_util::poll!(&mut pending).is_pending());
  let legacy = envelope(
    &f.remote,
    &key,
    &json!({"id":request.id,"result":"pong"}),
    true,
  )
  .await
  .unwrap();
  c.handle_event(&legacy).await.unwrap();
  assert_eq!(pending.await.unwrap(), "pong");
  let signed = f.remote.sign_event(template()).await.unwrap();
  assert!(!c.verify_event(&signed));
  let result = json!(serde_json::to_string(&signed).unwrap());
  assert_eq!(
    f.answer(c.sign_event(template()), Method::SignEvent, result)
      .await,
    Err(SignerError::InvalidEvent)
  );
  let session = c.get_nbunksec().unwrap();
  c.close().await;
  let restored = NostrConnectSigner::from_nbunksec(
    &session,
    f.hub.clone(),
    NostrConnectSignerOptions {
      verify_event: configured,
      ..Default::default()
    },
  )
  .await
  .unwrap();
  assert!(!restored.verify_event(&signed));
  restored.set_verify_event(Arc::new(verify_event));
  assert!(restored.verify_event(&signed));
  restored.close().await;
}

#[tokio::test(start_paused = true)]
async fn invalid_drafts_inconsistent_keys_and_non_text_results_are_never_returned_as_signatures() {
  let f = Remote::new(signer_options());
  let c = &f.client;
  assert_eq!(
    f.answer(c.ping(), Method::Ping, json!(false)).await,
    Err(SignerError::InvalidData)
  );
  assert_eq!(
    f.answer(c.get_public_key(), Method::GetPublicKey, json!("bad"))
      .await,
    Err(SignerError::InvalidPublicKey)
  );
  let mut first = Box::pin(c.get_public_key());
  assert!(futures_util::poll!(&mut first).is_pending());
  let a = f.request().await;
  let mut second = Box::pin(c.get_public_key());
  assert!(futures_util::poll!(&mut second).is_pending());
  let b = f.request().await;
  let key = PrivateKeySigner::new().public_key();
  response(c, &f.remote, &a.id, json!(key), None).await;
  assert_eq!(first.await.unwrap(), key);
  response(c, &f.remote, &b.id, json!(f.remote.public_key()), None).await;
  assert_eq!(second.await, Err(SignerError::Mismatch));
  let signed = f.remote.sign_event(template()).await.unwrap();
  assert_eq!(
    f.answer(
      c.sign_event(template()),
      Method::SignEvent,
      json!(serde_json::to_string(&signed).unwrap())
    )
    .await,
    Err(SignerError::Mismatch)
  );
  assert_eq!(
    f.answer(
      c.sign_event(template()),
      Method::SignEvent,
      json!("bad json")
    )
    .await,
    Err(SignerError::InvalidData)
  );
  assert_eq!(
    f.answer(
      c.nip04_decrypt(&key, "test"),
      Method::Nip04Decrypt,
      json!(r#"["message"]"#)
    )
    .await
    .unwrap(),
    "message"
  );
  assert_eq!(
    f.answer(
      c.nip44_decrypt(&key, "test"),
      Method::Nip44Decrypt,
      json!(r#"["message"]"#)
    )
    .await
    .unwrap(),
    "message"
  );
  assert_eq!(
    f.answer(
      c.nip44_decrypt(&key, "test"),
      Method::Nip44Decrypt,
      json!(r#"["a","b"]"#)
    )
    .await,
    Err(SignerError::InvalidData)
  );
  c.close().await;
}

#[tokio::test(start_paused = true)]
async fn remote_account_creation_sets_user_key_and_rejection_closes_the_listener() {
  let f = Remote::new(signer_options());
  let c = &f.client;
  let permissions = vec!["get_public_key".into(), "sign_event:1".into()];
  let mut create = Box::pin(c.create_account(
    "alice",
    "example.com",
    Some("alice@test.invalid"),
    &permissions,
  ));
  assert!(futures_util::poll!(&mut create).is_pending());
  let request = f.request().await;
  assert_eq!(request.method, Method::CreateAccount);
  assert_eq!(
    request.params,
    [
      "alice",
      "example.com",
      "alice@test.invalid",
      "get_public_key,sign_event:1"
    ]
  );
  let key = PrivateKeySigner::new().public_key();
  response(c, &f.remote, &request.id, json!(key), None).await;
  assert_eq!(create.await.unwrap(), key);
  assert!(c.is_connected());
  assert_eq!(c.get_public_key().await.unwrap(), key);
  assert_eq!(
    f.answer(
      c.create_account("bob", "example.com", None, &[]),
      Method::CreateAccount,
      json!("wrong")
    )
    .await,
    Err(SignerError::InvalidPublicKey)
  );
  assert!(!c.listening() && !c.is_connected());
}

#[tokio::test(start_paused = true)]
async fn relay_switch_accepts_arrays_json_strings_and_null_and_preserves_a_working_binding_on_error()
 {
  let f = Remote::new(signer_options());
  let c = &f.client;
  for result in [json!("null"), Value::Null, json!("invalid"), json!(43)] {
    assert_eq!(
      f.answer(c.switch_relays(), Method::SwitchRelays, result)
        .await
        .unwrap(),
      None
    );
    assert_eq!(c.relays(), relays());
  }
  assert_eq!(
    f.answer(c.switch_relays(), Method::SwitchRelays, json!([]))
      .await
      .unwrap(),
    Some(vec![])
  );
  for (result, relay) in [
    (json!(r#"["wss://two.example"]"#), "wss://two.example"),
    (json!([1, "wss://three.example"]), "wss://three.example"),
  ] {
    assert_eq!(
      f.answer(c.switch_relays(), Method::SwitchRelays, result)
        .await
        .unwrap(),
      Some(vec![relay.into()])
    );
    assert_eq!(c.relays(), [relay]);
    assert_eq!(f.hub.subscriptions.lock().last().unwrap().0, c.relays());
  }
  assert_eq!(
    f.answer(
      c.switch_relays(),
      Method::SwitchRelays,
      json!(["file:///tmp"])
    )
    .await,
    Err(SignerError::InvalidData)
  );
  f.hub.fail_subscribe.store(true, Ordering::Relaxed);
  assert_eq!(
    f.answer(
      c.switch_relays(),
      Method::SwitchRelays,
      json!(["wss://four.example"])
    )
    .await,
    Err(SignerError::Unavailable)
  );
  assert_eq!(c.relays(), ["wss://three.example"]);
  c.close().await;
}

#[tokio::test(start_paused = true)]
async fn auth_challenge_is_delivered_once_resets_timeout_and_propagates_callback_errors() {
  let calls = Arc::new(AtomicUsize::new(0));
  let count = calls.clone();
  let f = Remote::new(NostrConnectSignerOptions {
    on_auth: Some(Arc::new(move |url| {
      let first = count.fetch_add(1, Ordering::Relaxed) == 0;
      assert_eq!(url, "https://signin.example/?token=demo#credential");
      Box::pin(async move {
        if first {
          Ok(())
        } else {
          Err(SignerError::Rejected)
        }
      })
    })),
    timeout: Duration::from_secs(5),
    ..signer_options()
  });
  let c = &f.client;
  let mut pending = Box::pin(c.ping());
  assert!(futures_util::poll!(&mut pending).is_pending());
  let id = f.request().await.id;
  tokio::time::advance(Duration::from_secs(4)).await;
  let url = Some("https://signin.example/?token=demo#credential");
  for _ in 0..2 {
    response(c, &f.remote, &id, json!("auth_url"), url).await;
    assert!(futures_util::poll!(&mut pending).is_pending());
  }
  tokio::time::advance(Duration::from_secs(4)).await;
  assert!(futures_util::poll!(&mut pending).is_pending());
  response(c, &f.remote, &id, json!("pong"), None).await;
  assert_eq!(pending.await.unwrap(), "pong");
  assert_eq!(calls.load(Ordering::Relaxed), 1);
  let mut denied = Box::pin(c.ping());
  assert!(futures_util::poll!(&mut denied).is_pending());
  response(c, &f.remote, &f.request().await.id, json!("auth_url"), url).await;
  assert_eq!(denied.await, Err(SignerError::Rejected));
  assert_eq!(c.pending_requests(), 0);
  c.close().await;
}

#[tokio::test(start_paused = true)]
async fn closed_session_cancels_authentication_publishing_and_requests_without_a_timeout() {
  let f = Remote::new(NostrConnectSignerOptions {
    on_auth: Some(Arc::new(|_| Box::pin(std::future::pending()))),
    timeout: Duration::ZERO,
    max_pending: 1,
    ..signer_options()
  });
  let c = &f.client;
  let mut pending = Box::pin(c.ping());
  assert!(futures_util::poll!(&mut pending).is_pending());
  let id = f.request().await.id;
  response(
    c,
    &f.remote,
    &id,
    json!("auth_url"),
    Some("https://example.test/"),
  )
  .await;
  assert!(futures_util::poll!(&mut pending).is_pending());
  assert_eq!(c.ping().await, Err(SignerError::QueueFull));
  c.close().await;
  assert_eq!(pending.await, Err(SignerError::Aborted));
  assert_eq!(c.pending_requests(), 0);
  f.hub.block_publish.store(true, Ordering::Relaxed);
  let mut pending = Box::pin(c.ping());
  assert!(futures_util::poll!(&mut pending).is_pending());
  response(c, &f.remote, &f.request().await.id, json!("pong"), None).await;
  assert!(futures_util::poll!(&mut pending).is_pending());
  c.close().await;
  assert_eq!(pending.await, Err(SignerError::Aborted));
  assert!(!c.listening());
  assert_eq!(c.pending_requests(), 0);
}

#[tokio::test(start_paused = true)]
async fn request_timeout_lag_publish_failure_and_cancellation_release_pending_slots() {
  let f = Remote::new(NostrConnectSignerOptions {
    timeout: Duration::from_secs(1),
    ..signer_options()
  });
  let c = &f.client;
  assert_eq!(c.ping().await, Err(SignerError::Timeout));
  assert_eq!(c.pending_requests(), 0);
  f.hub.fail_publish.store(true, Ordering::Relaxed);
  assert_eq!(c.get_public_key().await, Err(SignerError::Unavailable));
  assert_eq!(c.ping().await, Err(SignerError::Unavailable));
  f.hub.fail_publish.store(false, Ordering::Relaxed);
  f.hub.block_publish.store(true, Ordering::Relaxed);
  assert_eq!(c.ping().await, Err(SignerError::Timeout));
  f.hub.block_publish.store(false, Ordering::Relaxed);
  let mut pending = Box::pin(c.ping());
  assert!(futures_util::poll!(&mut pending).is_pending());
  assert_eq!(c.pending_requests(), 1);
  drop(pending);
  assert_eq!(c.pending_requests(), 0);
  let mut pending = Box::pin(c.ping());
  assert!(futures_util::poll!(&mut pending).is_pending());
  f.hub
    .events
    .send(Err(SignerError::Lagged { missed: 2 }))
    .unwrap();
  assert_eq!(pending.await, Err(SignerError::Lagged { missed: 2 }));
  c.close().await;
  let mut pending = Box::pin(c.ping());
  assert!(futures_util::poll!(&mut pending).is_pending());
  c.logout(NostrConnectLogoutOptions {
    timeout: Some(Duration::from_millis(100)),
  })
  .await;
  assert_eq!(f.request().await.method, Method::Logout);
  assert_eq!(pending.await, Err(SignerError::Aborted));
  assert!(!c.listening() && !c.is_connected());
}

#[tokio::test(start_paused = true)]
async fn cancelling_pairing_releases_only_the_last_waiter_and_unpaired_logout_is_silent() {
  let hub = Hub::new();
  let c = NostrConnectSigner::new(hub.clone(), signer_options()).unwrap();
  let mut first = Box::pin(c.wait_for_signer());
  let mut second = Box::pin(c.wait_for_signer());
  assert!(futures_util::poll!(&mut first).is_pending());
  assert!(futures_util::poll!(&mut second).is_pending());
  assert_eq!(hub.subscriptions.lock().len(), 1);
  drop(first);
  assert!(c.listening());
  drop(second);
  assert!(!c.listening());
  let mut interrupted = Box::pin(c.wait_for_signer());
  assert!(futures_util::poll!(&mut interrupted).is_pending());
  hub.events.send(Err(SignerError::Unavailable)).unwrap();
  assert_eq!(interrupted.await, Err(SignerError::Unavailable));
  let mut stopped = Box::pin(c.wait_for_signer());
  assert!(futures_util::poll!(&mut stopped).is_pending());
  c.close().await;
  assert_eq!(stopped.await, Err(SignerError::Aborted));
  c.logout(None).await;
  c.close().await;
  assert!(hub.published.lock().is_empty());
}

#[tokio::test(start_paused = true)]
async fn invalid_sessions_and_failed_opens_never_leave_a_live_request() {
  let hub = Hub::new();
  let bad = || NostrConnectSignerOptions {
    max_pending: 0,
    ..Default::default()
  };
  let good = PrivateKeySigner::new();
  let issuer =
    NostrConnectProvider::new(hub.clone(), Arc::new(good.clone()), provider_options()).unwrap();
  let uri = issuer.get_bunker_uri().await.unwrap();
  let saved = issuer.get_nbunksec(None).await.unwrap();
  let mut invalid = parse_nbunksec(&saved).unwrap();
  invalid.client_key = "00".repeat(32);
  let broken = NostrConnectSigner::create_nbunksec(&invalid).unwrap();
  assert!(
    NostrConnectSigner::from_bunker_uri("bad", hub.clone(), Default::default(), &[])
      .await
      .is_err()
  );
  assert!(
    NostrConnectSigner::from_bunker_uri(&uri, hub.clone(), bad(), &[])
      .await
      .is_err()
  );
  assert!(
    NostrConnectSigner::from_nbunksec("bad", hub.clone(), Default::default())
      .await
      .is_err()
  );
  assert!(
    NostrConnectSigner::from_nbunksec(&broken, hub.clone(), Default::default())
      .await
      .is_err()
  );
  assert!(
    NostrConnectSigner::from_nbunksec(&saved, hub.clone(), bad())
      .await
      .is_err()
  );
  let empty = NostrConnectSigner::new(hub.clone(), signer_options()).unwrap();
  assert_eq!(
    empty.connect(None, &[]).await,
    Err(SignerError::Unavailable)
  );
  assert_eq!(
    empty.create_account("a", "b", None, &[]).await,
    Err(SignerError::Unavailable)
  );
  assert_eq!(empty.ping().await, Err(SignerError::Unavailable));
  assert_eq!(empty.switch_relays().await, Err(SignerError::Unavailable));
  assert_eq!(
    empty.nip04_decrypt("", "").await,
    Err(SignerError::Unavailable)
  );
  let pinned = connected_signer(&hub, &good, signer_options());
  hub.fail_subscribe.store(true, Ordering::Relaxed);
  assert!(
    NostrConnectSigner::from_bunker_uri(&uri, hub.clone(), Default::default(), &[])
      .await
      .is_err()
  );
  assert!(
    NostrConnectSigner::from_nbunksec(&saved, hub.clone(), Default::default())
      .await
      .is_err()
  );
  assert!(empty.wait_for_signer().await.is_err());
  assert!(pinned.create_account("a", "b", None, &[]).await.is_err());
  assert!(!pinned.listening());
  hub.fail_subscribe.store(false, Ordering::Relaxed);
  hub.fail_publish.store(true, Ordering::Relaxed);
  assert_eq!(pinned.switch_relays().await, Err(SignerError::Unavailable));
  pinned.close().await;
  let invalid = NostrConnectSigner::new(
    hub,
    NostrConnectSignerOptions {
      remote: Some("ff".repeat(32)),
      ..signer_options()
    },
  )
  .unwrap();
  assert_eq!(invalid.ping().await, Err(SignerError::Encryption));
  assert_eq!(invalid.pending_requests(), 0);
  issuer.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_request_can_finish_after_auth_when_the_application_handles_the_prompt_elsewhere() {
  let f = Remote::new(signer_options());
  let c = &f.client;
  let mut waiting = Box::pin(c.ping());
  assert!(futures_util::poll!(&mut waiting).is_pending());
  let id = f.request().await.id;
  response(
    c,
    &f.remote,
    &id,
    json!("auth_url"),
    Some("https://sign.example"),
  )
  .await;
  assert!(futures_util::poll!(&mut waiting).is_pending());
  response(c, &f.remote, &id, json!("pong"), None).await;
  assert_eq!(waiting.await.unwrap(), "pong");
  c.close().await;
}

struct Oversized;

#[async_trait]
impl Signer for Oversized {
  async fn get_public_key(&self) -> Result<String, SignerError> {
    Ok("bad".into())
  }
  async fn nip44_encrypt(&self, _: &str, _: &str) -> Result<String, SignerError> {
    Ok("x".repeat(MAX_MESSAGE_BYTES + 1))
  }
}

#[tokio::test]
async fn signer_rejects_oversized_envelopes_misconfigured_hosts_and_invalid_json_keys() {
  let local = PrivateKeySigner::new();
  let mut event = local.sign_event(template()).await.unwrap();
  event.content = "x".repeat(MAX_MESSAGE_BYTES + 1);
  assert_eq!(
    plaintext(&local, &event).await.err(),
    Some(SignerError::InvalidData)
  );
  drop(event);
  let key = local.public_key();
  assert_eq!(
    envelope(&Oversized, &key, &"test", false).await.err(),
    Some(SignerError::InvalidData)
  );
  assert_eq!(
    envelope(&Oversized, &key, &"test", true).await.err(),
    Some(SignerError::Unsupported)
  );
  let mut invalid = std::collections::BTreeMap::from([(vec![1, 2], true)]);
  assert_eq!(
    envelope(&local, &key, &invalid, false).await.err(),
    Some(SignerError::InvalidData)
  );
  invalid.clear();
  assert_eq!(
    envelope(&Oversized, &key, &invalid, false).await.err(),
    Some(SignerError::InvalidData)
  );
  assert_eq!(
    envelope(&Oversized, &key, &invalid, true).await.err(),
    Some(SignerError::Unsupported)
  );
  assert_eq!(
    envelope(&local, "bad", &invalid, false).await.err(),
    Some(SignerError::InvalidPublicKey)
  );
  for legacy in [true, false] {
    let event = envelope(&local, &key, &invalid, legacy).await.unwrap();
    assert_eq!(plaintext(&local, &event).await.unwrap().as_str(), "{}");
  }
  let hub = Hub::new();
  let provider = NostrConnectProvider::new(
    hub,
    Arc::new(local),
    NostrConnectProviderOptions {
      signer: Some(Arc::new(Oversized)),
      ..provider_options()
    },
  )
  .unwrap();
  assert_eq!(provider.start().await, Err(SignerError::InvalidPublicKey));
}

#[tokio::test(start_paused = true)]
async fn opt_in_protocol_logs_redact_drafts_secrets_messages_emails_and_bearer_urls_before_the_sink()
 {
  let logger = crate::logger::Logger::new();
  let logs = Arc::new(Mutex::new(Vec::new()));
  let captured = logs.clone();
  logger.set_sink(Arc::new(move |message, record| {
    captured
      .lock()
      .extend([message.to_owned(), record.message.clone()]);
  }));
  let f = Remote::new(NostrConnectSignerOptions {
    logger: logger.clone(),
    ..signer_options()
  });
  let c = &f.client;
  f.answer(c.ping(), Method::Ping, json!("pong"))
    .await
    .unwrap();
  assert!(logs.lock().is_empty());
  logger.enable_namespaces("applesauce*");
  let secret = "private pairing proof";
  let draft = EventTemplate {
    content: "secret draft body".into(),
    ..template()
  };
  let signed = f.remote.sign_event(draft.clone()).await.unwrap();
  let key = f.remote.public_key();
  let private = "secret dm body";
  let email = "mail@example.test";
  f.answer(c.connect(Some(secret), &[]), Method::Connect, json!("ack"))
    .await
    .unwrap();
  f.answer(
    c.sign_event(draft.clone()),
    Method::SignEvent,
    json!(serde_json::to_string(&signed).unwrap()),
  )
  .await
  .unwrap();
  f.answer(
    c.nip44_encrypt(&key, private),
    Method::Nip44Encrypt,
    json!("ciphertext"),
  )
  .await
  .unwrap();
  f.answer(
    c.nip44_decrypt(&key, "ciphertext"),
    Method::Nip44Decrypt,
    json!(private),
  )
  .await
  .unwrap();
  let mut pending = Box::pin(c.get_public_key());
  assert!(futures_util::poll!(&mut pending).is_pending());
  let id = f.request().await.id;
  let url = "https://owner:password@sign.example/approve?token=bearer#fragment-secret";
  response(c, &f.remote, &id, json!("auth_url"), Some(url)).await;
  assert!(futures_util::poll!(&mut pending).is_pending());
  response(c, &f.remote, &id, json!(key), None).await;
  assert_eq!(pending.await.unwrap(), key);
  f.answer(
    c.switch_relays(),
    Method::SwitchRelays,
    json!(["wss://one.example", "wss://two.example?relay-credential"]),
  )
  .await
  .unwrap();
  f.answer(
    c.create_account("alice", "example.test", Some(email), &[]),
    Method::CreateAccount,
    json!(key),
  )
  .await
  .unwrap();
  let all = logs.lock().join("\n");
  for method in [
    "connect",
    "sign_event",
    "nip44_encrypt",
    "nip44_decrypt",
    "create_account",
  ] {
    assert!(all.contains(&format!("({method}) [redacted]")));
  }
  for sensitive in [
    secret,
    &draft.content,
    private,
    email,
    "password",
    "bearer",
    "fragment-secret",
    "relay-credential",
  ] {
    assert!(!all.contains(sensitive));
  }
  assert!(all.contains("https://sign.example/approve?[redacted]#[redacted]"));
  assert!(all.contains("(get_public_key) []"));
  assert!(all.contains(&key));
  assert!(all.contains("\"wss://one.example\""));
  c.close().await;
}

#[tokio::test(start_paused = true)]
async fn configured_verifier_applies_before_bunker_uri_bootstrap() {
  let hub = Hub::new();
  let provider = NostrConnectProvider::new(
    hub.clone(),
    Arc::new(PrivateKeySigner::new()),
    NostrConnectProviderOptions {
      bunker_secret: Some("secret".into()),
      ..provider_options()
    },
  )
  .unwrap();
  provider.start().await.unwrap();
  let calls = Arc::new(AtomicUsize::new(0));
  let called = calls.clone();
  let options = NostrConnectSignerOptions {
    verify_event: Arc::new(move |event| {
      called.fetch_add(1, Ordering::Relaxed);
      verify_event(event)
    }),
    ..Default::default()
  };
  let client = NostrConnectSigner::from_bunker_uri(
    &provider.get_bunker_uri().await.unwrap(),
    hub,
    options,
    &[],
  )
  .await
  .unwrap();
  assert_eq!(calls.load(Ordering::Relaxed), 1);
  client.close().await;
  provider.stop().await;
}

#[tokio::test(start_paused = true)]
async fn publish_stream_must_complete_and_errors_reject_the_pending_request() {
  use crate::signers::{NostrConnectionMethodsOptions, get_connection_methods};
  let methods = NostrConnectionMethodsOptions {
    pool: Some(Hub::new()),
    ..Default::default()
  }
  .with_publish_stream(|targets, event| {
    assert_eq!(targets, relays());
    assert!(verify_event(&event));
    let failure = event.kind == NOSTR_CONNECT_KIND;
    futures_util::stream::iter([
      Ok(()),
      if failure {
        Err(SignerError::Rejected)
      } else {
        Ok(())
      },
    ])
  });
  let pool = get_connection_methods(methods, None).unwrap();
  let remote = PrivateKeySigner::new();
  pool
    .publish(&relays(), remote.sign_event(template()).await.unwrap())
    .await
    .unwrap();
  let signer = NostrConnectSigner::new(
    pool,
    NostrConnectSignerOptions {
      remote: Some(remote.public_key()),
      ..signer_options()
    },
  )
  .unwrap();
  assert_eq!(signer.get_public_key().await, Err(SignerError::Rejected));
  assert_eq!(signer.pending_requests(), 0);
  assert!(signer.get_known_public_key().is_none());
  signer.close().await;
}
