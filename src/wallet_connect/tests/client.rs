use tokio::time::{Instant, advance, timeout};
use tokio_util::sync::CancellationToken;

use super::*;

async fn info(author: u8, state: Option<&str>, relay: Option<&str>) -> Event {
  WalletInfoFactory::create(
    &support(),
    Some(&key(1).public_key()),
    Some("wss://hint.example"),
    state,
  )
  .modify_public_tags({
    let relay = relay.map(str::to_owned);
    move |tags| {
      if let Some(relay) = &relay {
        tags.push(vec!["relay".into(), relay.clone()]);
      }
    }
  })
  .sign_with(Arc::new(key(author)))
  .await
  .unwrap()
}

fn unpaired(pool: &Arc<TestPool>) -> WalletConnect {
  WalletConnect::new(WalletConnectOptions::new(key(1), relays(), pool.clone())).unwrap()
}

#[tokio::test]
async fn wallet_connect_round_trips_secret_service_and_relay_configuration() {
  let pool = TestPool::new();
  let wallet = unpaired(&pool);
  assert_eq!(wallet.to_json(), Err(WalletConnectError::Disconnected));
  assert_eq!(wallet.connect_uri(), None);
  assert_eq!(
    wallet.get_balance().await,
    Err(WalletConnectError::Disconnected)
  );
  assert_eq!(wallet.secret().public_key(), key(1).public_key());
  assert_eq!(wallet.default_timeout, Duration::from_secs(30));
  assert!(wallet.accept_relay_hint);
  let mut options = client_options(&pool);
  options.service = Some("invalid".to_owned());
  assert!(WalletConnect::new(options).is_err());
  let mut options = client_options(&pool);
  options.timeout = Duration::ZERO;
  let wallet = WalletConnect::new(options).unwrap();
  assert_eq!(wallet.default_timeout, Duration::from_secs(30));
  let json = wallet.to_json().unwrap();
  let mut invalid = json.clone();
  invalid.secret.clear();
  assert!(WalletConnect::from_json(&invalid, pool.clone()).is_err());
  assert_eq!(json.secret, key(1).secret_key_hex());
  assert_eq!(json.service, key(2).public_key());
  assert_eq!(json.relays, relays());
  let restored = WalletConnect::from_json(&json, pool.clone()).unwrap();
  assert_eq!(restored.connect_uri(), wallet.connect_uri());
  let from_uri =
    WalletConnect::from_connect_uri(&wallet.connect_uri().unwrap(), pool.clone()).unwrap();
  assert_eq!(from_uri.to_json().unwrap(), json);
  let mut configured =
    WalletConnectOptions::from_connect_uri(&wallet.connect_uri().unwrap(), pool.clone()).unwrap();
  configured.timeout = Duration::from_secs(8);
  configured.verify_event = Arc::new(|_| false);
  let custom = WalletConnect::new(configured).unwrap();
  assert_eq!(custom.default_timeout, Duration::from_secs(8));
  assert!(!custom.verify_event(&signed_request().await));
  assert!(WalletConnect::from_connect_uri("malformed", pool.clone()).is_err());
  assert_eq!(pool.subscriptions.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn wallet_auth_state_is_random_and_only_authenticated_services_can_change_relays() {
  let pool = TestPool::new();
  let wallet = unpaired(&pool);
  let mut updates = rx::latest(wallet.service_updates());
  assert_eq!(updates.next().await, Some(None));
  let uri = wallet.get_auth_uri(Default::default()).unwrap();
  let parts = parse_wallet_auth_uri(&uri).unwrap();
  let state = parts.state.unwrap();
  assert_eq!(parts.client, key(1).public_key());
  assert_eq!(state.len(), 32);
  assert!(
    state
      .bytes()
      .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
  );
  assert_eq!(wallet.auth_state(), Some(state.clone()));
  assert_eq!(wallet.get_auth_uri(Default::default()).unwrap(), uri);
  assert_ne!(
    unpaired(&pool).get_auth_uri(Default::default()).unwrap(),
    uri
  );

  let mut waiting = Box::pin(wallet.wait_for_service());
  let mut second = Box::pin(wallet.wait_for_service());
  assert!(futures_util::poll!(&mut waiting).is_pending());
  assert!(futures_util::poll!(&mut second).is_pending());
  pool
    .wait_until(|pool| pool.events.receiver_count() == 1)
    .await;
  pool.emit(info(3, None, Some("wss://attacker.example")).await);
  pool.emit(info(3, Some("wrong"), None).await);
  let mut spoof = info(2, Some(&state), None).await;
  spoof.sig = "00".repeat(64);
  pool.emit(spoof);
  tokio::task::yield_now().await;
  assert!(futures_util::poll!(&mut waiting).is_pending());
  assert_eq!(wallet.service(), None);
  assert_eq!(wallet.relays(), relays());
  pool.emit(info(2, Some(&state), Some("wss://wallet.example")).await);
  let service = key(2).public_key();
  assert_eq!(
    timeout(Duration::from_secs(2), waiting).await.unwrap(),
    Ok(service.clone())
  );
  assert_eq!(second.await, Ok(service.clone()));
  assert_eq!(updates.next().await, Some(Some(service.clone())));
  assert_eq!(wallet.service(), Some(service));
  assert_eq!(wallet.relays(), ["wss://wallet.example"]);
  pool
    .wait_until(|pool| pool.subscriptions.load(Ordering::SeqCst) == 2)
    .await;
}

#[tokio::test]
async fn wallet_auth_uses_custom_verification_and_legacy_hint_only_when_enabled() {
  for (enabled, relay) in [(true, None), (false, None), (true, Some("file:///bad"))] {
    let pool = TestPool::new();
    let mut options = WalletConnectOptions::new(key(1), relays(), pool.clone());
    options.accept_relay_hint = enabled;
    let verified = Arc::new(Mutex::new(Vec::new()));
    options.verify_event = {
      let verified = verified.clone();
      Arc::new(move |event| {
        verified.lock().push(event.id.clone());
        verify_event(event)
      })
    };
    let wallet = WalletConnect::new(options).unwrap();
    let mut waiting = Box::pin(wallet.wait_for_service());
    assert!(futures_util::poll!(&mut waiting).is_pending());
    pool.wait_until(|p| p.events.receiver_count() == 1).await;
    let event = info(2, None, relay).await;
    pool.emit(event.clone());
    assert_eq!(
      timeout(Duration::from_secs(2), waiting).await.unwrap(),
      Ok(event.pubkey)
    );
    assert_eq!(verified.lock().as_slice(), [event.id]);
    if enabled && relay.is_none() {
      assert_eq!(wallet.relays(), ["wss://hint.example"]);
    } else {
      assert_eq!(wallet.relays(), relays());
    }
  }
}

#[tokio::test]
async fn wallet_service_wait_distinguishes_preabort_inflight_abort_and_known_service() {
  let pool = TestPool::new();
  let signal = CancellationToken::new();
  signal.cancel();
  let known = WalletConnect::new(client_options(&pool)).unwrap();
  assert_eq!(
    known.wait_for_service_until(&signal).await,
    known.service().ok_or(WalletConnectError::Empty)
  );
  let unknown = unpaired(&pool);
  assert_eq!(
    unknown.wait_for_service_until(&signal).await,
    Err(WalletConnectError::Aborted)
  );
  assert_eq!(pool.subscriptions.load(Ordering::SeqCst), 0);
  let signal = CancellationToken::new();
  let mut waiting = Box::pin(unknown.wait_for_service_until(&signal));
  assert!(futures_util::poll!(&mut waiting).is_pending());
  signal.cancel();
  assert_eq!(waiting.await, Err(WalletConnectError::Empty));
}

#[tokio::test(start_paused = true)]
async fn wallet_request_timeout_cancels_negotiation_and_late_info_cannot_publish() {
  let pool = TestPool::new();
  let mut options = client_options(&pool);
  options.timeout = Duration::from_millis(50);
  let wallet = WalletConnect::new(options).unwrap();
  let start = Instant::now();
  assert_eq!(wallet.get_info().await, Err(WalletConnectError::Timeout));
  assert_eq!(start.elapsed(), Duration::from_millis(50));
  assert!(pool.sent(WALLET_REQUEST_KIND).is_empty());
  pool.emit(info(2, None, None).await);
  advance(Duration::from_millis(1)).await;
  assert!(pool.sent(WALLET_REQUEST_KIND).is_empty());
  // Shared relay and capability views each implement the 60s idle policy.
  advance(Duration::from_secs(61)).await;
  tokio::task::yield_now().await;
  advance(Duration::from_secs(61)).await;
  tokio::task::yield_now().await;
  assert_eq!(pool.events.receiver_count(), 0);
  let start = Instant::now();
  assert_eq!(
    wallet
      .generic_request("get_info", json!({}), Some(Duration::from_millis(30)))
      .await,
    Err(WalletConnectError::Timeout)
  );
  assert_eq!(start.elapsed(), Duration::from_millis(30));
  let start = Instant::now();
  assert_eq!(
    wallet
      .request_with_timeout(GetInfoMethod {}, Duration::from_millis(20))
      .await,
    Err(WalletConnectError::Timeout)
  );
  assert_eq!(start.elapsed(), Duration::from_millis(20));
  let start = Instant::now();
  let mut call = listen(wallet.call_with_timeout(GetInfoMethod {}, Duration::from_millis(10)));
  assert_eq!(
    call.next().await.unwrap().err(),
    Some(DeliveryError::Source(WalletConnectError::Timeout))
  );
  assert_eq!(start.elapsed(), Duration::from_millis(10));
  assert!(pool.sent(WALLET_REQUEST_KIND).is_empty());
}

#[tokio::test(start_paused = true)]
async fn wallet_deadline_includes_negotiation_and_waiting_for_a_reply() {
  let pool = TestPool::new();
  let mut options = client_options(&pool);
  options.timeout = Duration::from_millis(100);
  let wallet = WalletConnect::new(options).unwrap();
  let start = Instant::now();
  let mut pending = Box::pin(wallet.get_info());
  assert!(futures_util::poll!(&mut pending).is_pending());
  pool.wait_until(|p| p.events.receiver_count() == 1).await;
  advance(Duration::from_millis(60)).await;
  pool.emit(info(2, None, None).await);
  assert_eq!(pending.await, Err(WalletConnectError::Timeout));
  assert_eq!(start.elapsed(), Duration::from_millis(100));
  let sent = pool.sent(WALLET_REQUEST_KIND);
  assert_eq!(sent.len(), 1);
  assert_eq!(
    get_wallet_request_encryption(&sent[0]),
    WalletConnectEncryptionMethod::Nip44V2
  );
}

#[tokio::test(start_paused = true)]
async fn wallet_without_encryption_announcement_falls_back_to_nip04() {
  let pool = TestPool::new();
  let wallet = WalletConnect::new(client_options(&pool)).unwrap();
  let info = WalletInfoFactory::create(&support(), None, None, None)
    .modify_public_tags(|tags| tags.clear())
    .sign_with(Arc::new(key(2)))
    .await
    .unwrap();
  pool.publish(&relays(), info).await.unwrap();
  assert_eq!(wallet.get_info().await, Err(WalletConnectError::Timeout));
  let sent = pool.sent(WALLET_REQUEST_KIND);
  assert_eq!(sent.len(), 1);
  assert_eq!(
    get_wallet_request_encryption(&sent[0]),
    WalletConnectEncryptionMethod::Nip04
  );
  assert!(sent[0].content.contains("?iv="));
}

#[tokio::test]
async fn wallet_support_replays_only_verified_capabilities_and_shares_one_subscription() {
  let pool = TestPool::new();
  let wallet = WalletConnect::new(client_options(&pool)).unwrap();
  let mut supported = listen(wallet.support());
  let mut encryption = listen(wallet.encryption());
  assert!(futures_util::poll!(supported.next()).is_pending());
  assert!(futures_util::poll!(encryption.next()).is_pending());
  pool.wait_until(|p| p.events.receiver_count() == 1).await;
  let mut invalid = info(2, None, None).await;
  invalid.sig.clear();
  pool.emit(invalid);
  pool.emit(info(3, None, None).await);
  let empty = WalletInfoFactory::create(&support(), None, None, None)
    .content("")
    .sign_with(Arc::new(key(2)))
    .await
    .unwrap();
  pool.emit(empty);
  assert_eq!(supported.next().await, Some(Ok(None)));
  assert_eq!(
    encryption.next().await,
    Some(Ok(WalletConnectEncryptionMethod::Nip04))
  );
  assert!(!wallet.supports_method("get_info").await.unwrap());
  assert!(!wallet.supports_notifications().await.unwrap());
  pool.emit(info(2, None, None).await);
  assert_eq!(supported.next().await, Some(Ok(Some(support()))));
  assert_eq!(
    encryption.next().await,
    Some(Ok(WalletConnectEncryptionMethod::Nip44V2))
  );
  assert_eq!(wallet.get_support().await.unwrap(), Some(support()));
  assert!(wallet.supports_method("get_info").await.unwrap());
  assert!(wallet.supports_notifications().await.unwrap());
  assert!(
    wallet
      .supports_notification_type(NotificationType::PaymentSent)
      .await
      .unwrap()
  );
  assert_eq!(pool.subscriptions.load(Ordering::SeqCst), 1);
  drop(wallet);
  assert_eq!(supported.next().await, None);
  assert_eq!(encryption.next().await, None);
}

#[tokio::test(start_paused = true)]
async fn wallet_call_correlates_replies_while_publish_is_pending_and_suppresses_duplicates() {
  let pool = TestPool::new();
  let mut options = client_options(&pool);
  pool
    .publish(&relays(), info(2, None, None).await)
    .await
    .unwrap();
  let fallback = NostrConnectionMethodsOptions {
    pool: Some(pool.clone()),
    ..Default::default()
  };
  let published = Arc::new(AtomicUsize::new(0));
  let transport = NostrConnectionMethodsOptions {
    publish_method: Some(Arc::new({
      let pool = pool.clone();
      let published = published.clone();
      move |relays, event| {
        assert_eq!(relays, &super::relays());
        let pool = pool.clone();
        let published = published.clone();
        Box::pin(async move {
          let sign = Arc::new(key(2));
          let mut result = response();
          result.result_type = "get_info".to_owned();
          result.result = Some(json!({"methods":["get_info"],"alias":"test-wallet"}));
          let factory = WalletResponseFactory::create(&event, result.clone());
          pool.emit(
            factory
              .clone()
              .request_event("wrong")
              .sign_with(sign.clone())
              .await
              .unwrap(),
          );
          let valid = factory.sign_with(sign.clone()).await.unwrap();
          pool.emit(valid.clone());
          pool.emit(valid);
          result.result = Some(json!({"methods":["get_info"],"alias":"second"}));
          pool.emit(
            WalletResponseFactory::create(&event, result)
              .sign_with(sign)
              .await
              .unwrap(),
          );
          tokio::time::sleep(Duration::from_secs(3)).await;
          published.fetch_add(1, Ordering::SeqCst);
          Ok(())
        })
      }
    })),
    ..Default::default()
  };
  options.pool = get_connection_methods(transport, Some(fallback)).unwrap();
  let wallet = WalletConnect::new(options).unwrap();
  assert_eq!(
    wallet.get_info().await.unwrap().alias.as_deref(),
    Some("test-wallet")
  );
  let mut responses = listen(wallet.generic_call("get_info", json!({}), None));
  for alias in ["test-wallet", "second"] {
    let reply = timeout(Duration::from_secs(2), responses.next())
      .await
      .unwrap()
      .unwrap()
      .unwrap();
    assert_eq!(reply.result.unwrap()["alias"], alias);
  }
  assert_eq!(published.load(Ordering::SeqCst), 0);
  advance(Duration::from_secs(4)).await;
  pool
    .wait_until(|_| published.load(Ordering::SeqCst) == 1)
    .await;
  assert_eq!(pool.subscriptions.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn wallet_rejects_spoofed_replies_and_propagates_publish_errors() {
  let pool = TestPool::new();
  let wallet = WalletConnect::new(client_options(&pool)).unwrap();
  pool
    .publish(&relays(), info(2, None, None).await)
    .await
    .unwrap();
  let pending = tokio::spawn({
    let wallet = wallet.clone();
    async move { wallet.get_balance().await }
  });
  pool
    .wait_until(|p| !p.sent(WALLET_REQUEST_KIND).is_empty())
    .await;
  let request = &pool.sent(WALLET_REQUEST_KIND)[0];
  let mut event = WalletResponseFactory::create(request, response())
    .sign_with(Arc::new(key(2)))
    .await
    .unwrap();
  event.sig.clear();
  pool.emit(event);
  assert_eq!(
    pending.await.unwrap(),
    Err(WalletConnectError::Invalid(
      "invalid response event signature"
    ))
  );
  pool.fail_publish.store(true, Ordering::SeqCst);
  assert_eq!(
    wallet.get_balance().await,
    Err(WalletConnectError::Signer(SignerError::Rejected))
  );
  assert_eq!(pool.sent(WALLET_REQUEST_KIND).len(), 1);
}

#[tokio::test(start_paused = true)]
async fn wallet_subscription_recovers_from_resets_and_exposes_lag() {
  let pool = TestPool::new();
  let wallet = WalletConnect::new(client_options(&pool)).unwrap();
  let mut stream = listen(wallet.support());
  assert!(futures_util::poll!(stream.next()).is_pending());
  pool.wait_until(|p| p.events.receiver_count() == 1).await;
  pool.fail_subscribe.store(true, Ordering::SeqCst);
  pool.events.send(Err(SignerError::Unavailable)).unwrap();
  tokio::task::yield_now().await;
  advance(Duration::from_millis(110)).await;
  pool
    .wait_until(|p| p.subscriptions.load(Ordering::SeqCst) == 2)
    .await;
  pool.fail_subscribe.store(false, Ordering::SeqCst);
  advance(Duration::from_millis(110)).await;
  pool.wait_until(|p| p.events.receiver_count() == 1).await;
  pool.emit(info(2, None, None).await);
  assert_eq!(stream.next().await, Some(Ok(Some(support()))));
  pool
    .events
    .send(Err(SignerError::Lagged { missed: 4 }))
    .unwrap();
  assert_eq!(
    stream.next().await,
    Some(Err(DeliveryError::Source(WalletConnectError::Signer(
      SignerError::Lagged { missed: 4 }
    ))))
  );
  let lag = crate::streams::ShareError::<SignerError>::Lagged { missed: 8 };
  assert_eq!(WalletConnectError::from(lag), WalletConnectError::Lagged(8));
}

#[tokio::test(start_paused = true)]
async fn wallet_call_is_cold_per_reader_and_only_the_first_response_has_a_deadline() {
  let pool = TestPool::new();
  let wallet = WalletConnect::new(client_options(&pool)).unwrap();
  pool
    .publish(&relays(), info(2, None, None).await)
    .await
    .unwrap();
  let call = wallet.generic_call("get_balance", json!({}), None);
  let mut a = listen(call.clone());
  let mut b = listen(call);
  assert!(pool.sent(WALLET_REQUEST_KIND).is_empty());
  assert!(futures_util::poll!(a.next()).is_pending());
  pool
    .wait_until(|p| p.sent(WALLET_REQUEST_KIND).len() == 1)
    .await;
  assert!(futures_util::poll!(b.next()).is_pending());
  pool
    .wait_until(|p| p.sent(WALLET_REQUEST_KIND).len() == 2)
    .await;
  let requests = pool.sent(WALLET_REQUEST_KIND);
  assert_ne!(requests[0].id, requests[1].id);
  let signer = Arc::new(key(2));
  pool.emit(
    WalletResponseFactory::create(&requests[0], response())
      .sign_with(signer.clone())
      .await
      .unwrap(),
  );
  assert_eq!(
    a.next().await.unwrap().unwrap().result.unwrap()["balance"],
    21000
  );
  advance(Duration::from_secs(3)).await;
  assert_eq!(
    b.next().await.unwrap().err(),
    Some(DeliveryError::Source(WalletConnectError::Timeout))
  );
  let mut updated = response();
  updated.result = Some(json!({"balance":123}));
  pool.emit(
    WalletResponseFactory::create(&requests[0], updated)
      .sign_with(signer)
      .await
      .unwrap(),
  );
  assert_eq!(
    a.next().await.unwrap().unwrap().result.unwrap()["balance"],
    123
  );
  assert_eq!(pool.subscriptions.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn wallet_discovery_wakes_late_waiters_and_retains_authenticated_info_across_handoff() {
  let pool = TestPool::new();
  let verified = Arc::new(AtomicBool::new(false));
  let mut options = WalletConnectOptions::new(key(1), relays(), pool.clone());
  options.verify_event = {
    let verified = verified.clone();
    Arc::new(move |event| {
      verified.store(true, Ordering::SeqCst);
      verify_event(event)
    })
  };
  let wallet = WalletConnect::new(options).unwrap();
  let mut first = Box::pin(wallet.wait_for_service());
  assert!(futures_util::poll!(&mut first).is_pending());
  pool.wait_until(|p| p.events.receiver_count() == 1).await;
  pool.emit(info(2, None, None).await);
  pool.wait_until(|_| verified.load(Ordering::SeqCst)).await;
  let mut late = Box::pin(wallet.wait_for_service());
  assert!(futures_util::poll!(&mut late).is_pending());
  assert_eq!(first.await.unwrap(), key(2).public_key());
  assert_eq!(late.await.unwrap(), key(2).public_key());
  let supported = timeout(Duration::from_secs(2), wallet.get_support())
    .await
    .unwrap()
    .unwrap();
  assert_eq!(supported, Some(support()));
  assert_eq!(pool.subscriptions.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn wallet_capability_discovery_and_payments_propagate_initial_subscription_failure() {
  let pool = TestPool::new();
  pool.fail_subscribe.store(true, Ordering::SeqCst);
  let failed = WalletConnectError::Signer(SignerError::Unavailable);
  assert_eq!(
    unpaired(&pool).wait_for_service().await,
    Err(failed.clone())
  );
  let wallet = WalletConnect::new(client_options(&pool)).unwrap();
  assert_eq!(wallet.get_support().await, Err(failed.clone()));
  assert_eq!(wallet.supports_method("method").await, Err(failed.clone()));
  assert_eq!(wallet.supports_notifications().await, Err(failed.clone()));
  assert_eq!(
    wallet
      .supports_notification_type(NotificationType::PaymentSent)
      .await,
    Err(failed.clone())
  );
  for expires_at in [None, Some(unix_now() + 100)] {
    let invoice = Transaction {
      expires_at,
      ..transaction()
    };
    assert_eq!(
      wallet
        .wait_for_paid(invoice, Default::default())
        .await
        .err(),
      Some(failed.clone())
    );
  }
  assert!(pool.sent(WALLET_REQUEST_KIND).is_empty());
}

#[derive(serde::Serialize)]
#[serde(untagged)]
enum CustomBalance {
  Encoded(Value),
  Unsupported(std::collections::BTreeMap<Vec<u8>, ()>),
}

impl WalletMethod for CustomBalance {
  const NAME: &'static str = "custom_balance";
  type Response = Balance;
}

#[tokio::test]
async fn wallet_custom_method_checks_param_and_result_shapes_and_remote_errors() {
  let pool = TestPool::new();
  let wallet = WalletConnect::new(client_options(&pool)).unwrap();
  let bad = CustomBalance::Unsupported([(vec![1], ())].into());
  assert_eq!(
    wallet.request(bad).await,
    Err(WalletConnectError::Invalid("invalid wallet message"))
  );
  assert!(pool.sent(WALLET_REQUEST_KIND).is_empty());
  let options = service_options(&pool).with_handler(CustomBalance::NAME, |params| async move {
    if params.is_null() {
      Err(create_wallet_error(WalletErrorCode::NotFound, "unknown"))
    } else {
      Ok(params)
    }
  });
  let mut service = WalletService::new(options).unwrap();
  service.start().await.unwrap();
  assert_eq!(
    wallet
      .request(CustomBalance::Encoded(json!({"balance":7})))
      .await
      .unwrap()
      .balance,
    7
  );
  assert_eq!(
    wallet.request(CustomBalance::Encoded(json!({}))).await,
    Err(WalletConnectError::Invalid("invalid wallet message"))
  );
  assert_eq!(
    wallet.request(CustomBalance::Encoded(Value::Null)).await,
    Err(WalletConnectError::Wallet(create_wallet_error(
      WalletErrorCode::NotFound,
      "unknown"
    )))
  );
}
