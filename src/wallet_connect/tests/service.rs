use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use tokio::time::timeout;

use super::*;

struct PublicOnly;

#[async_trait]
impl Signer for PublicOnly {
  async fn get_public_key(&self) -> Result<String, SignerError> {
    Ok(key(2).public_key())
  }
}

#[tokio::test]
async fn wallet_service_is_restartable_and_advertises_only_after_connecting() {
  let pool = TestPool::new();
  let signer = Arc::new(PublicOnly);
  assert_eq!(signer.get_public_key().await.unwrap(), key(2).public_key());
  assert!(WalletService::new(WalletServiceOptions::new(signer, relays(), pool.clone())).is_err());
  let mut invalid = service_options(&pool);
  invalid.secret = None;
  invalid.client = Some("invalid".to_owned());
  assert!(WalletService::new(invalid).is_err());
  let mut options = WalletServiceOptions::new(Arc::new(key(2)), relays(), pool.clone());
  options.relays.push("wss://two.example/".to_owned());
  let mut service = WalletService::new(options).unwrap();
  assert!(service.get_connect_uri().is_err());
  assert!(!service.is_running());
  assert!(service.get_info().is_none());
  assert!(service.pubkey().is_none());
  assert!(service.state().is_none());
  pool.fail_subscribe.store(true, Ordering::SeqCst);
  assert_eq!(
    service.start().await,
    Err(WalletConnectError::Signer(SignerError::Unavailable))
  );
  assert!(!service.is_running());
  pool.fail_subscribe.store(false, Ordering::SeqCst);
  pool.fail_publish.store(true, Ordering::SeqCst);
  assert_eq!(
    service.start().await,
    Err(WalletConnectError::Signer(SignerError::Rejected))
  );
  assert_eq!(pool.events.receiver_count(), 0);
  assert!(!service.is_running());
  pool.fail_publish.store(false, Ordering::SeqCst);
  service.start().await.unwrap();
  service.start().await.unwrap();
  assert!(service.is_running());
  assert_eq!(service.pubkey(), Some(key(2).public_key().as_str()));
  assert_eq!(pool.sent(WALLET_INFO_KIND).len(), 1);
  let uri = service.get_connect_uri().unwrap();
  let wallet = WalletConnect::from_connect_uri(&uri, pool.clone()).unwrap();
  assert_eq!(wallet.secret().public_key(), service.client());
  assert_eq!(wallet.relays(), service.relays());
  assert_eq!(wallet.service().as_deref(), service.pubkey());
  assert_eq!(wallet.get_info().await.unwrap().methods, ["get_info"]);
  service.stop();
  service.stop();
  assert!(!service.is_running());
  assert!(service.get_connect_uri().is_err());
  service.start().await.unwrap();
  assert_eq!(pool.sent(WALLET_INFO_KIND).len(), 2);
  assert!(service.is_running());
  drop(service);
  drop(wallet);
  pool.wait_until(|p| p.events.receiver_count() == 0).await;
}

#[tokio::test]
async fn wallet_auth_service_echoes_state_and_scopes_methods_notifications_and_policy() {
  let pool = TestPool::new();
  let wallet =
    WalletConnect::new(WalletConnectOptions::new(key(1), relays(), pool.clone())).unwrap();
  let mut parts = WalletAuthUri {
    methods: vec!["get_balance".into()],
    optional_methods: vec!["list_transactions".into()],
    notifications: vec!["payment_received".into()],
    ..Default::default()
  };
  let uri = wallet.get_auth_uri(parts.clone()).unwrap();
  assert!(WalletService::from_auth_uri(&uri, service_options(&pool), None).is_err());
  let minimal = wallet.get_auth_uri(Default::default()).unwrap();
  let minimal_service =
    WalletService::from_auth_uri(&minimal, service_options(&pool), None).unwrap();
  assert_eq!(minimal_service.client(), wallet.secret().public_key());
  assert_eq!(minimal_service.state(), wallet.auth_state().as_deref());
  assert_eq!(minimal_service.relays(), wallet.relays());
  let options = || {
    let mut options = service_options(&pool)
      .with_method(|_: GetBalanceMethod| async { Ok(Balance { balance: 99 }) })
      .with_handler("list_transactions", |_| async {
        Ok(json!({"transactions":[]}))
      });
    let restricted = options.handlers["list_transactions"].clone();
    options.handlers.insert("pay_invoice".into(), restricted);
    options.notifications = support().notifications;
    options
  };
  parts.max_amount = Some(2_000);
  parts.isolated = Some(true);
  let uri = wallet.get_auth_uri(parts).unwrap();
  assert!(WalletService::from_auth_uri(&uri, options(), None).is_err());
  assert!(WalletService::from_auth_uri("malformed", options(), None).is_err());
  assert!(WalletService::from_auth_parts(Default::default(), options(), None).is_err());
  let mut denied = options();
  denied.apply_policy = Some(Arc::new(|_| {
    Err(create_wallet_error(
      WalletErrorCode::Unauthorized,
      "rejected",
    ))
  }));
  assert!(WalletService::from_auth_uri(&uri, denied, None).is_err());
  let select = |hints: &[String]| {
    assert_eq!(hints, relays());
    "wss://selected.example/".to_owned()
  };
  assert!(WalletService::from_auth_uri_with_selector("malformed", options(), select).is_err());
  let mut options = options();
  options.apply_policy = Some(Arc::new(|parts| {
    assert_eq!(parts.max_amount, Some(2_000));
    assert_eq!(parts.isolated, Some(true));
    Ok(())
  }));
  let mut service = WalletService::from_auth_uri_with_selector(&uri, options, select).unwrap();
  assert_eq!(service.client(), key(1).public_key());
  assert_eq!(service.state(), wallet.auth_state().as_deref());
  assert_eq!(service.relays(), ["wss://selected.example/"]);
  assert!(service.get_connect_uri().is_err());
  service.start().await.unwrap();
  assert_eq!(
    timeout(Duration::from_secs(2), wallet.wait_for_service())
      .await
      .unwrap()
      .unwrap(),
    key(2).public_key()
  );
  assert_eq!(wallet.relays(), service.relays());
  let info = &pool.sent(WALLET_INFO_KIND)[0];
  assert_eq!(get_tag_value(info, "state"), wallet.auth_state().as_deref());
  assert!(service.verify_event(info));
  assert!(wallet.verify_event(info));
  assert_eq!(
    get_supported_methods(info),
    ["get_balance", "list_transactions", "get_info"]
  );
  assert_eq!(
    get_supported_notifications(info),
    [NotificationType::PaymentReceived]
  );
  assert_eq!(wallet.get_balance().await.unwrap().balance, 99);
  assert!(
    wallet
      .list_transactions(Default::default())
      .await
      .unwrap()
      .transactions
      .is_empty()
  );
  assert_eq!(
    wallet.pay_invoice("sample", None).await.err(),
    Some(WalletConnectError::Wallet(create_wallet_error(
      WalletErrorCode::NotImplemented,
      "Method pay_invoice not supported"
    )))
  );
  assert!(
    service
      .notify(NotificationType::PaymentSent, transaction(), true)
      .await
      .is_err()
  );
}

#[tokio::test]
async fn wallet_service_dispatches_typed_methods_and_merges_info_capabilities() {
  let pool = TestPool::new();
  let wallet = WalletConnect::new(client_options(&pool)).unwrap();
  let mut options = service_options(&pool)
    .with_method(|_: GetBalanceMethod| async { Ok(Balance { balance: 21000 }) });
  options.get_info = Some(Arc::new(|| {
    Box::pin(async {
      Ok(WalletInfo {
        alias: Some("test-wallet".into()),
        methods: vec!["ignore".into()],
        ..Default::default()
      })
    })
  }));
  options.notifications = support().notifications;
  let mut service = WalletService::new(options).unwrap();
  assert_eq!(
    service.get_info().unwrap()()
      .await
      .unwrap()
      .alias
      .as_deref(),
    Some("test-wallet")
  );
  service.start().await.unwrap();
  let (balance, info) = tokio::join!(wallet.get_balance(), wallet.get_info());
  assert_eq!(balance.unwrap().balance, 21000);
  let info = info.unwrap();
  assert_eq!(info.alias.as_deref(), Some("test-wallet"));
  assert_eq!(info.methods, support().methods);
  assert_eq!(info.encryption, support().encryption);
  assert_eq!(info.notifications, support().notifications);
  assert_eq!(pool.subscriptions.load(Ordering::SeqCst), 2);
  let mut call = listen(wallet.call(GetBalanceMethod {}));
  let response = timeout(Duration::from_secs(2), call.next())
    .await
    .unwrap()
    .unwrap()
    .unwrap();
  assert_eq!(response.into_result("get_balance").unwrap().balance, 21000);
  assert_eq!(pool.sent(WALLET_REQUEST_KIND).len(), 3);
  assert_eq!(pool.sent(WALLET_RESPONSE_KIND).len(), 3);
}

#[derive(Serialize, Deserialize)]
struct UnserializableResult {
  #[serde(default)]
  reject: bool,
}

impl WalletMethod for UnserializableResult {
  const NAME: &'static str = "bad_response";
  type Response = BTreeMap<Vec<u8>, ()>;
}

#[tokio::test]
async fn wallet_service_returns_wire_errors_for_handlers_and_malformed_requests() {
  let pool = TestPool::new();
  let options = service_options(&pool)
    .with_method(|p: UnserializableResult| async move {
      if p.reject {
        Err(create_wallet_error(WalletErrorCode::Restricted, "denied"))
      } else {
        Ok(BTreeMap::from([(vec![1], ())]))
      }
    })
    .with_handler("get_info", |_| async {
      Ok(json!({"alias":"custom","methods":["get_info"]}))
    })
    .with_handler("get_balance", |_| async {
      Ok(json!({"balance":"wrong-type"}))
    })
    .with_handler("pay_invoice", |_| async {
      Err(create_wallet_error(
        WalletErrorCode::InsufficientBalance,
        "insufficient balance",
      ))
    });
  let mut service = WalletService::new(options).unwrap();
  service.start().await.unwrap();
  let wallet = WalletConnect::new(client_options(&pool)).unwrap();
  assert_eq!(
    wallet.get_info().await.unwrap().alias.as_deref(),
    Some("custom")
  );
  assert_eq!(
    wallet.get_balance().await,
    Err(WalletConnectError::Invalid("invalid wallet message"))
  );
  for (method, params, code) in [
    ("bad_response", json!("invalid"), WalletErrorCode::Other),
    ("bad_response", json!({}), WalletErrorCode::Internal),
    (
      "bad_response",
      json!({"reject":true}),
      WalletErrorCode::Restricted,
    ),
    (
      "pay_invoice",
      json!({"invoice":"sample"}),
      WalletErrorCode::InsufficientBalance,
    ),
    ("unsupported", json!({}), WalletErrorCode::NotImplemented),
  ] {
    let err = wallet
      .generic_request(method, params, None)
      .await
      .unwrap_err();
    assert!(
      matches!(err, WalletConnectError::Wallet(WalletBaseError{code: actual,..}) if actual == code)
    );
  }
}

#[tokio::test]
async fn wallet_verification_overrides_are_scoped_and_invalid_requests_never_dispatch() {
  let pool = TestPool::new();
  let called = Arc::new(AtomicUsize::new(0));
  let mut options = service_options(&pool).with_handler("get_balance", {
    let called = called.clone();
    move |_| {
      called.fetch_add(1, Ordering::SeqCst);
      async { Ok(json!({"balance":1})) }
    }
  });
  let rejected = signed_request().await;
  let verified = Arc::new(AtomicUsize::new(0));
  options.verify_event = {
    let verified = verified.clone();
    let reject_id = rejected.id.clone();
    Arc::new(move |event| {
      verified.fetch_add(1, Ordering::SeqCst);
      event.id != reject_id && verify_event(event)
    })
  };
  let mut client = client_options(&pool);
  client.verify_event = options.verify_event.clone();
  let wallet = WalletConnect::new(client).unwrap();
  let mut service = WalletService::new(options).unwrap();
  assert!(!wallet.verify_event(&rejected));
  assert!(!service.verify_event(&rejected));
  assert!(
    WalletConnect::new(client_options(&pool))
      .unwrap()
      .verify_event(&rejected)
  );
  assert!(
    WalletService::new(service_options(&pool))
      .unwrap()
      .verify_event(&rejected)
  );
  service.start().await.unwrap();
  pool.emit(rejected);
  pool
    .wait_until(|_| verified.load(Ordering::SeqCst) == 3)
    .await;
  assert_eq!(called.load(Ordering::SeqCst), 0);
  assert!(pool.sent(WALLET_RESPONSE_KIND).is_empty());
  let good = signed_request().await;
  pool.emit(good.clone());
  pool.emit(good.clone());
  pool
    .wait_until(|p| !p.sent(WALLET_RESPONSE_KIND).is_empty())
    .await;
  assert_eq!(called.load(Ordering::SeqCst), 1);
  service.stop();
  service.start().await.unwrap();
  pool.emit(good);
  pool.emit(signed_request().await);
  pool
    .wait_until(|p| p.sent(WALLET_RESPONSE_KIND).len() == 2)
    .await;
  assert_eq!(called.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn wallet_service_ignores_expired_requests_and_streams_errors_without_stopping() {
  let pool = TestPool::new();
  let mut service = WalletService::new(service_options(&pool)).unwrap();
  let mut errors = rx::bounded(service.errors(), Capacity::new(16).unwrap());
  assert!(futures_util::poll!(errors.next()).is_pending());
  service.start().await.unwrap();
  let request_factory = WalletRequestFactory::create(
    key(2).public_key(),
    request(),
    WalletConnectEncryptionMethod::Nip44V2,
  );
  let signer = Arc::new(key(1));
  let expired = request_factory
    .clone()
    .into_factory()
    .expiration(unix_now() - 10)
    .sign_with(signer.clone())
    .await
    .unwrap();
  pool.emit(expired);
  for (tag, expected) in [
    (
      ["expiration", "invalid"],
      "malformed wallet request expiration",
    ),
    (
      ["encryption", "future"],
      "unsupported wallet request encryption",
    ),
  ] {
    let invalid = request_factory
      .clone()
      .into_factory()
      .modify_public_tags(move |tags| {
        tags.retain(|t| t.first().is_none_or(|name| name != tag[0]));
        tags.push(tag.map(str::to_owned).to_vec());
      })
      .sign_with(signer.clone())
      .await
      .unwrap();
    pool.emit(invalid);
    assert_eq!(
      timeout(Duration::from_secs(2), errors.next())
        .await
        .unwrap(),
      Some(Ok(WalletConnectError::Invalid(expected)))
    );
  }
  assert!(pool.sent(WALLET_RESPONSE_KIND).is_empty());
  pool
    .events
    .send(Err(SignerError::Lagged { missed: 2 }))
    .unwrap();
  assert_eq!(
    errors.next().await,
    Some(Ok(WalletConnectError::Signer(SignerError::Lagged {
      missed: 2
    })))
  );
  pool.fail_publish.store(true, Ordering::SeqCst);
  pool.emit(signed_request().await);
  assert_eq!(
    errors.next().await,
    Some(Ok(WalletConnectError::Signer(SignerError::Rejected)))
  );
  pool.fail_publish.store(false, Ordering::SeqCst);
  pool.emit(signed_request().await);
  pool
    .wait_until(|p| p.sent(WALLET_RESPONSE_KIND).len() == 1)
    .await;
  assert!(service.is_running());
}

#[tokio::test]
async fn wallet_service_notifies_legacy_and_current_clients_and_rejects_spoofing() {
  let pool = TestPool::new();
  let mut options = service_options(&pool);
  options.notifications = support().notifications;
  let mut service = WalletService::new(options).unwrap();
  service.start().await.unwrap();
  let wallet = WalletConnect::new(client_options(&pool)).unwrap();
  let mut all = listen(wallet.notifications());
  let mut received = listen(wallet.notification(NotificationType::PaymentReceived));
  assert!(futures_util::poll!(all.next()).is_pending());
  assert!(futures_util::poll!(received.next()).is_pending());
  pool.wait_until(|p| p.events.receiver_count() == 2).await;
  let txn = transaction();
  service
    .notify(NotificationType::PaymentSent, txn.clone(), true)
    .await
    .unwrap();
  service
    .notify(NotificationType::PaymentReceived, txn.clone(), false)
    .await
    .unwrap();
  assert_eq!(pool.sent(WALLET_LEGACY_NOTIFICATION_KIND).len(), 1);
  for kind in [
    NotificationType::PaymentSent,
    NotificationType::PaymentReceived,
  ] {
    let value = timeout(Duration::from_secs(2), all.next())
      .await
      .unwrap()
      .unwrap()
      .unwrap();
    assert_eq!(value.notification_type, kind);
    assert!(value.notification == txn);
  }
  assert!(received.next().await.unwrap().unwrap() == txn);
  let mut invalid = pool.sent(WALLET_NOTIFICATION_KIND).pop().unwrap();
  invalid.sig.clear();
  pool.emit(invalid);
  assert!(matches!(
    all.next().await,
    Some(Err(DeliveryError::Source(WalletConnectError::Invalid(
      "invalid notification event signature"
    ))))
  ));
}

#[tokio::test]
async fn wallet_connection_defaults_resolve_scoped_pool_read_and_publish_overrides() {
  let pool = TestPool::new();
  let fallback = NostrConnectionMethodsOptions {
    pool: Some(pool.clone()),
    subscription_method: Some(Arc::new({
      let pool = pool.clone();
      move |relays, filters| {
        assert_eq!(relays, super::relays());
        assert!(
          filters[0]
            .kinds
            .as_ref()
            .unwrap()
            .iter()
            .any(|kind| matches!(*kind, WALLET_REQUEST_KIND | WALLET_RESPONSE_KIND))
        );
        pool.subscription(relays, filters)
      }
    })),
    publish_method: Some(Arc::new({
      let pool = pool.clone();
      move |relays, event| {
        let relays = relays.to_vec();
        let pool = pool.clone();
        Box::pin(async move { pool.publish(&relays, event).await })
      }
    })),
  };
  let mut options = service_options(&pool);
  options.pool = get_connection_methods(Default::default(), Some(fallback.clone())).unwrap();
  let mut service = WalletService::new(options).unwrap();
  service.start().await.unwrap();
  let mut client_options = client_options(&pool);
  client_options.pool = get_connection_methods(Default::default(), Some(fallback)).unwrap();
  let wallet = WalletConnect::new(client_options.clone()).unwrap();
  assert_eq!(wallet.get_info().await.unwrap().methods, ["get_info"]);
  client_options.pool = get_connection_methods(
    Default::default(),
    Some(NostrConnectionMethodsOptions {
      pool: Some(pool.clone()),
      ..Default::default()
    }),
  )
  .unwrap();
  let wallet = WalletConnect::new(client_options).unwrap();
  assert_eq!(wallet.get_info().await.unwrap().methods, ["get_info"]);
  assert_eq!(pool.sent(WALLET_INFO_KIND).len(), 1);
  assert_eq!(pool.sent(WALLET_REQUEST_KIND).len(), 2);
  assert_eq!(pool.sent(WALLET_RESPONSE_KIND).len(), 2);
  assert!(get_connection_methods(Default::default(), None).is_err());
}

#[test]
fn serialized_wallet_service_contains_only_the_client_and_relays() {
  let config = SerializedWalletService {
    client: key(1).public_key(),
    relays: relays(),
  };
  let wire = serde_json::to_value(&config).unwrap();
  assert_eq!(
    wire,
    json!({"client":key(1).public_key(),"relays":relays()})
  );
  assert_eq!(
    serde_json::from_value::<SerializedWalletService>(wire).unwrap(),
    config
  );
}

#[tokio::test]
async fn wallet_info_handler_and_batch_publish_failures_are_reported_separately() {
  let pool = TestPool::new();
  let wallet = WalletConnect::new(client_options(&pool)).unwrap();
  let mut options = service_options(&pool).with_handler("multi_pay_invoice", |_| async {
    Ok(json!([{"preimage":"1"},{"preimage":"2"}]))
  });
  options.get_info = Some(Arc::new(|| {
    Box::pin(async {
      Err(create_wallet_error(
        WalletErrorCode::Internal,
        "unavailable",
      ))
    })
  }));
  options.notifications = support().notifications;
  let mut service = WalletService::new(options).unwrap();
  service.start().await.unwrap();
  assert_eq!(
    wallet.get_info().await,
    Err(WalletConnectError::Wallet(create_wallet_error(
      WalletErrorCode::Internal,
      "unavailable"
    )))
  );
  let mut errors = rx::bounded(service.errors(), Capacity::new(8).unwrap());
  assert!(futures_util::poll!(errors.next()).is_pending());
  pool.fail_publish.store(true, Ordering::SeqCst);
  let failed = WalletConnectError::Signer(SignerError::Rejected);
  assert_eq!(
    service
      .notify(NotificationType::PaymentSent, transaction(), true)
      .await,
    Err(failed.clone())
  );
  let batch = WalletRequestFactory::create(
    key(2).public_key(),
    WalletRequest {
      method: "multi_pay_invoice".into(),
      params: json!({"invoices":[{"invoice":"one"},{"invoice":"two"}]}),
    },
    Default::default(),
  )
  .sign_with(Arc::new(key(1)))
  .await
  .unwrap();
  pool.emit(batch);
  assert_eq!(
    timeout(Duration::from_secs(2), errors.next())
      .await
      .unwrap(),
    Some(Ok(failed))
  );
  assert_eq!(pool.sent(WALLET_RESPONSE_KIND).len(), 1);
  assert!(pool.sent(WALLET_LEGACY_NOTIFICATION_KIND).is_empty());
}
