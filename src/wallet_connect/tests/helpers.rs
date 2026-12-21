use super::*;
use crate::{
  factory::EventFactory,
  helpers::{lock_encrypted_content, set_parent_event_store},
};

#[tokio::test]
async fn wallet_info_negotiates_supported_features_and_caches_parsed_values() {
  let capabilities = support();
  let wallet = key(2);
  let client = key(1).public_key();
  let mut cached = WalletInfoFactory::create(
    &capabilities,
    Some(&client),
    Some("wss://hint.example"),
    Some("pair"),
  )
  .state("verified")
  .with_signer(Arc::new(wallet))
  .sign_cached()
  .await
  .unwrap();
  assert_eq!(cached.kind, WALLET_INFO_KIND);
  assert!(verify_event(&cached));
  assert_eq!(cached.content, "get_balance get_info");
  assert_eq!(get_tag_value(&cached, "encryption"), Some("nip04 nip44_v2"));
  assert_eq!(
    get_tag_value(&cached, "notifications"),
    Some("payment_received payment_sent")
  );
  assert_eq!(get_tag_value(&cached, "state"), Some("verified"));
  assert!(!cached.has_tag_value("state", "pair"));
  assert!(
    cached
      .tags
      .contains(&vec!["p".into(), client, "wss://hint.example".into()])
  );
  assert!(!cached.cache().contains(WALLET_INFO_SYMBOL));
  assert_eq!(get_cached_wallet_support(&mut cached), Some(&capabilities));
  assert!(cached.cache().contains(WALLET_INFO_SYMBOL));
  assert_eq!(get_cached_wallet_support(&mut cached), Some(&capabilities));
  let event = cached.into_event();
  assert_eq!(get_wallet_support(&event), Some(capabilities.clone()));
  assert_eq!(get_encryption_methods(&event), capabilities.encryption);
  assert_eq!(
    get_preferred_encryption(&event),
    WalletConnectEncryptionMethod::Nip44V2
  );
  assert!(supports_encryption(
    &capabilities,
    WalletConnectEncryptionMethod::Nip04
  ));
  assert_eq!(get_supported_methods(&event), capabilities.methods);
  assert!(supports_method(&event, "get_info"));
  assert!(supports_notifications(&event));
  assert!(supports_notification_type(
    &event,
    NotificationType::PaymentSent
  ));
  assert_eq!(
    get_supported_notifications(&event),
    capabilities.notifications.unwrap()
  );
}

#[tokio::test]
async fn wallet_info_ignores_unknown_capabilities_and_retains_legacy_defaults() {
  let mut event = EventFactory::from_kind(WALLET_INFO_KIND)
    .content("    get_info   notifications\n")
    .sign_with(Arc::new(key(2)))
    .await
    .unwrap();
  assert_eq!(
    get_preferred_encryption(&event),
    WalletConnectEncryptionMethod::Nip04
  );
  assert_eq!(get_supported_methods(&event), ["get_info"]);
  assert!(!supports_notifications(&event));
  event.tags = vec![
    vec!["encryption".into(), "other".into()],
    vec!["notifications".into(), "garbage".into()],
  ];
  assert!(get_encryption_methods(&event).is_empty());
  assert!(get_supported_notifications(&event).is_empty());
  event.content.clear();
  assert_eq!(get_wallet_support(&event), None);
  event.kind = 1;
  assert_eq!(get_wallet_support(&event), None);
  assert!(!supports_method(&event, "get_info"));
  assert_eq!(get_cached_wallet_support(&mut event.into()), None);
}

#[tokio::test]
async fn request_and_response_factories_round_trip_both_modes_with_non_wire_memos() {
  for method in [
    WalletConnectEncryptionMethod::Nip44V2,
    WalletConnectEncryptionMethod::Nip04,
  ] {
    let signer = Arc::new(key(1));
    let service = Arc::new(key(2));
    let expires = unix_now() + 300;
    let mut cached = WalletRequestFactory::create("unused", request(), method)
      .service(service.public_key())
      .request(request(), method)
      .with_signer(signer.clone())
      .expiration(expires)
      .sign_cached()
      .await
      .unwrap();
    assert!(verify_event(&cached));
    assert!(is_valid_wallet_request(&cached));
    assert_eq!(cached.kind, WALLET_REQUEST_KIND);
    assert_eq!(get_wallet_request_encryption(&cached), method);
    assert_eq!(get_wallet_request_expiration(&cached), Some(expires));
    assert!(!is_wallet_request_expired(&cached));
    assert_eq!(
      get_wallet_request_service_pubkey(&cached),
      Some(service.public_key().as_str())
    );
    assert!(!cached.content.contains("get_balance"));
    assert!(!cached.cache().contains(WALLET_REQUEST_SYMBOL));
    let first = std::ptr::from_ref(get_wallet_request(&mut cached).unwrap());
    assert!(cached.cache().contains(WALLET_REQUEST_SYMBOL));
    assert!(is_wallet_request_unlocked(&mut cached));
    assert_eq!(
      first,
      std::ptr::from_ref(get_wallet_request(&mut cached).unwrap())
    );
    assert_eq!(
      get_wallet_request(&mut cached).unwrap().method,
      "get_balance"
    );
    let wire = serde_json::to_string(&cached).unwrap();
    assert!(!wire.contains("get_balance"));
    let event: Event = serde_json::from_str(&wire).unwrap();
    let mut raw = CachedEvent::new(event);
    assert!(!raw.cache().contains(WALLET_REQUEST_SYMBOL));
    assert!(!is_wallet_request_unlocked(&mut raw));
    assert_eq!(
      unlock_wallet_request(&mut raw, &*service, None)
        .await
        .unwrap()
        .method,
      "get_balance"
    );
    let encryption = nip47_encryption_method_to_nip07_encryption_method(method);
    let mut response_event = WalletResponseFactory::create(&raw, response())
      .request_event(raw.id.clone())
      .client(signer.public_key())
      .response(response(), signer.public_key(), encryption)
      .with_signer(service.clone())
      .sign_cached()
      .await
      .unwrap();
    assert!(is_valid_wallet_response(&response_event));
    assert_eq!(response_event.kind, WALLET_RESPONSE_KIND);
    assert_eq!(
      get_wallet_response_client_pubkey(&response_event),
      Some(signer.public_key().as_str())
    );
    assert_eq!(
      get_wallet_response_request_id(&response_event),
      Some(raw.id.as_str())
    );
    assert!(!response_event.cache().contains(WALLET_RESPONSE_SYMBOL));
    let first = std::ptr::from_ref(get_wallet_response(&mut response_event).unwrap());
    assert!(response_event.cache().contains(WALLET_RESPONSE_SYMBOL));
    assert!(is_wallet_response_unlocked(&mut response_event));
    assert_eq!(
      first,
      std::ptr::from_ref(get_wallet_response(&mut response_event).unwrap())
    );
    let mut received = CachedEvent::new(response_event.into_event());
    assert!(!is_wallet_response_unlocked(&mut received));
    let decoded = unlock_wallet_response(&mut received, &*signer, None)
      .await
      .unwrap()
      .clone();
    assert_eq!(
      decoded.into_result("get_balance").unwrap(),
      json!({"balance":21000})
    );
    let mut without_tag = cached.into_event();
    without_tag.tags.clear();
    assert_eq!(get_wallet_request_encryption(&without_tag), method);
    assert!(!is_valid_wallet_request(&without_tag));
    assert!(!is_valid_wallet_response(&without_tag));
    without_tag.kind = WALLET_RESPONSE_KIND;
    assert!(!is_valid_wallet_response(&without_tag));
    without_tag.tags.push(vec!["e".into(), "id".into()]);
    assert!(!is_valid_wallet_response(&without_tag));
    assert!(!is_wallet_request_expired(&without_tag));
    without_tag.tags.push(vec!["expiration".into(), "1".into()]);
    assert!(is_wallet_request_expired(&without_tag));
  }
}

#[tokio::test]
async fn notification_factory_decrypts_both_kinds_and_malformed_memos_are_not_sticky() {
  let client = key(1);
  let sender = Arc::new(key(2));
  let value = WalletNotification {
    notification_type: NotificationType::PaymentReceived,
    notification: transaction(),
  };
  let current = WalletNotificationFactory::create("old", value.clone())
    .client(client.public_key())
    .notification(value.clone(), client.public_key())
    .into_factory();
  let legacy = WalletLegacyNotificationFactory::create("old", value.clone())
    .client(client.public_key())
    .notification(value.clone(), client.public_key())
    .into_factory();
  for (factory, kind) in [
    (current, WALLET_NOTIFICATION_KIND),
    (legacy, WALLET_LEGACY_NOTIFICATION_KIND),
  ] {
    let mut event = factory
      .with_signer(sender.clone())
      .sign_cached()
      .await
      .unwrap();
    assert_eq!(event.kind, kind);
    assert!(is_valid_wallet_notification(&event));
    assert!(!event.cache().contains(WALLET_NOTIFICATION_SYMBOL));
    let changes = Arc::new(AtomicUsize::new(0));
    let counter = changes.clone();
    set_parent_event_store(&mut event, move |_| {
      counter.fetch_add(1, Ordering::SeqCst);
    });
    let first = std::ptr::from_ref(get_wallet_notification(&mut event).unwrap());
    assert_eq!(
      first,
      std::ptr::from_ref(get_wallet_notification(&mut event).unwrap())
    );
    assert_eq!(changes.load(Ordering::SeqCst), 1);
    assert!(event.cache().contains(WALLET_NOTIFICATION_SYMBOL));
    let mut wire = CachedEvent::new(event.clone().into_event());
    assert!(!wire.cache().contains(WALLET_NOTIFICATION_SYMBOL));
    assert!(
      unlock_wallet_notification(&mut wire, &client)
        .await
        .unwrap()
        == &value
    );
    set_encrypted_content_cache(&mut event, "not json{{".into());
    assert!(!is_wallet_notification_unlocked(&mut event));
    assert!(get_wallet_notification(&mut event).is_none());
    assert!(!event.cache().contains(WALLET_NOTIFICATION_SYMBOL));
    assert!(
      unlock_wallet_notification(&mut event, &client)
        .await
        .is_err()
    );
    assert!(
      unlock_wallet_request(&mut event, &client, Some(EncryptionMethod::Nip44))
        .await
        .is_err()
    );
    assert!(
      unlock_wallet_response(&mut event, &client, Some(EncryptionMethod::Nip04))
        .await
        .is_err()
    );
    set_encrypted_content_cache(&mut event, serde_json::to_string(&value).unwrap());
    assert!(get_wallet_notification(&mut event) == Some(&value));
    lock_encrypted_content(&mut event);
    assert!(!is_wallet_notification_unlocked(&mut event));
    assert!(!event.cache().contains(WALLET_NOTIFICATION_SYMBOL));
  }
}

#[test]
fn wallet_error_codes_round_trip_nip47_and_applesauce_fields() {
  use WalletErrorCode::*;
  for (code, wire) in [
    (RateLimited, "RATE_LIMITED"),
    (NotImplemented, "NOT_IMPLEMENTED"),
    (InsufficientBalance, "INSUFFICIENT_BALANCE"),
    (QuotaExceeded, "QUOTA_EXCEEDED"),
    (Restricted, "RESTRICTED"),
    (Unauthorized, "UNAUTHORIZED"),
    (Internal, "INTERNAL"),
    (UnsupportedEncryption, "UNSUPPORTED_ENCRYPTION"),
    (PaymentFailed, "PAYMENT_FAILED"),
    (NotFound, "NOT_FOUND"),
    (Other, "OTHER"),
  ] {
    let error = create_wallet_error(code, "rejected");
    assert_eq!(error.code, code);
    let value = serde_json::to_value(&error).unwrap();
    assert_eq!(value["type"], wire);
    assert_eq!(value["code"], wire);
    for value in [
      value,
      json!({"type":wire,"message":"rejected"}),
      json!({"code":wire,"message":"rejected"}),
    ] {
      assert_eq!(
        serde_json::from_value::<WalletBaseError>(value).unwrap(),
        error
      );
    }
    let failure = WalletResponse::<Value> {
      result_type: "pay".into(),
      result: None,
      error: Some(error.clone()),
    };
    assert_eq!(
      failure.into_result("pay"),
      Err(WalletConnectError::Wallet(error))
    );
  }
  let unknown =
    serde_json::from_value::<WalletBaseError>(json!({"type":"UNKNOWN","message":"x"})).unwrap();
  assert_eq!(unknown.code, Other);
  assert!(response().into_result("wrong").is_err());
  let mut empty = response();
  empty.result = None;
  assert!(empty.into_result("get_balance").is_err());
}

#[tokio::test]
async fn wallet_signed_wire_events_from_pinned_typescript_decrypt_in_rust() {
  // Created offline by applesauce-wallet-connect 040025bb using key(1) and key(2).
  let events: Vec<Event> = serde_json::from_str(include_str!("wire-events.json")).unwrap();
  assert!(events.iter().all(verify_event));
  assert_eq!(
    events.iter().map(|event| event.kind).collect::<Vec<_>>(),
    [13194, 23194, 23195, 23194, 23195, 23196, 23197]
  );
  let client = key(1);
  let service = key(2);
  assert_eq!(get_wallet_support(&events[0]), Some(support()));
  assert_eq!(get_tag_value(&events[0], "state"), Some("pair"));
  assert_eq!(
    get_tag_value(&events[0], "p"),
    Some(client.public_key().as_str())
  );
  for (i, encryption) in [
    (1, WalletConnectEncryptionMethod::Nip04),
    (3, WalletConnectEncryptionMethod::Nip44V2),
  ] {
    let mut incoming = CachedEvent::new(events[i].clone());
    assert_eq!(get_wallet_request_encryption(&incoming), encryption);
    assert_eq!(
      get_wallet_request_service_pubkey(&incoming),
      Some(service.public_key().as_str())
    );
    assert!(
      unlock_wallet_request(&mut incoming, &service, None)
        .await
        .unwrap()
        == &request()
    );
    let mut reply = CachedEvent::new(events[i + 1].clone());
    assert_eq!(
      get_wallet_response_request_id(&reply),
      Some(incoming.id.as_str())
    );
    assert_eq!(
      get_wallet_response_client_pubkey(&reply),
      Some(client.public_key().as_str())
    );
    assert!(
      unlock_wallet_response(&mut reply, &client, None)
        .await
        .unwrap()
        == &response()
    );
  }
  for notification in &events[5..] {
    let mut wire = CachedEvent::new(notification.clone());
    let decoded = unlock_wallet_notification(&mut wire, &client)
      .await
      .unwrap();
    assert_eq!(decoded.notification_type, NotificationType::PaymentReceived);
    assert_eq!(decoded.notification.amount, 21000);
    assert_eq!(decoded.notification.state, TransactionState::Settled);
    assert_eq!(
      decoded.notification.payment_hash,
      transaction().payment_hash
    );
  }
}

#[tokio::test]
async fn wallet_templates_build_unsigned_drafts_with_the_correct_recipient_kind_and_content() {
  let client = Arc::new(key(1));
  let service = Arc::new(key(2));
  let public = client.public_key();
  let announcement: WalletInfoTemplate =
    WalletInfoFactory::create(&support(), Some(&public), None, None)
      .build_typed()
      .await
      .unwrap();
  assert_eq!(announcement.kind, WALLET_INFO_KIND);
  assert_eq!(announcement.content, "get_balance get_info");
  assert!(
    announcement
      .tags
      .contains(&vec!["p".into(), public.clone()])
  );
  let outgoing: WalletRequestTemplate =
    WalletRequestFactory::create(service.public_key(), request(), Default::default())
      .with_signer(client.clone())
      .build_typed()
      .await
      .unwrap();
  assert_eq!(outgoing.kind, WALLET_REQUEST_KIND);
  assert!(
    outgoing
      .tags
      .contains(&vec!["p".into(), service.public_key()])
  );
  assert!(
    outgoing
      .tags
      .contains(&vec!["encryption".into(), "nip44_v2".into()])
  );
  let signed = client.sign_event(outgoing.into_inner()).await.unwrap();
  let reply: WalletResponseTemplate = WalletResponseFactory::create(&signed, response())
    .with_signer(service.clone())
    .build_typed()
    .await
    .unwrap();
  assert_eq!(reply.kind, WALLET_RESPONSE_KIND);
  assert!(reply.tags.contains(&vec!["e".into(), signed.id]));
  let value = WalletNotification {
    notification_type: NotificationType::PaymentSent,
    notification: transaction(),
  };
  let current: WalletNotificationTemplate =
    WalletNotificationFactory::create(&public, value.clone())
      .with_signer(service.clone())
      .build_typed()
      .await
      .unwrap();
  let legacy: WalletLegacyNotificationTemplate =
    WalletLegacyNotificationFactory::create(&public, value)
      .with_signer(service)
      .build_typed()
      .await
      .unwrap();
  assert_eq!(current.kind, WALLET_NOTIFICATION_KIND);
  assert_eq!(legacy.kind, WALLET_LEGACY_NOTIFICATION_KIND);
  assert!(legacy.content.contains("?iv="));
  for draft in [
    reply.into_inner(),
    current.into_inner(),
    legacy.into_inner(),
  ] {
    assert!(draft.tags.contains(&vec!["p".into(), public.clone()]));
    assert!(!draft.content.is_empty());
    assert!(!draft.content.contains("payment_sent"));
  }
}

#[tokio::test]
async fn wallet_decryption_failures_are_reported_without_caching_bad_ciphertext() {
  let mut event = signed_request().await;
  event.content = "invalid".to_owned();
  for method in [EncryptionMethod::Nip04, EncryptionMethod::Nip44] {
    let mut cached = CachedEvent::new(event.clone());
    assert!(
      unlock_wallet_request(&mut cached, &key(2), Some(method))
        .await
        .is_err()
    );
    assert!(!is_wallet_request_unlocked(&mut cached));
    assert!(
      unlock_wallet_response(&mut cached, &key(2), Some(method))
        .await
        .is_err()
    );
    assert!(!is_wallet_response_unlocked(&mut cached));
  }
  for kind in [WALLET_NOTIFICATION_KIND, WALLET_LEGACY_NOTIFICATION_KIND] {
    event.kind = kind;
    let mut cached = CachedEvent::new(event.clone());
    assert!(
      unlock_wallet_notification(&mut cached, &key(2))
        .await
        .is_err()
    );
    assert!(!is_wallet_notification_unlocked(&mut cached));
  }
}

#[tokio::test]
async fn wallet_connect_types_subpath_exposes_the_interop_connection_contracts() {
  use crate::wallet_connect::types::{NostrPool, NostrPublishMethod, NostrSubscriptionMethod};

  let pool: Arc<dyn NostrPool> = TestPool::new();
  let reader = pool.clone();
  let subscribe: Arc<NostrSubscriptionMethod> =
    Arc::new(move |urls, filters| reader.subscription(urls, filters));
  let publish: Arc<NostrPublishMethod> = Arc::new(move |urls, event| {
    let writer = pool.clone();
    let urls = urls.to_vec();
    Box::pin(async move { writer.publish(&urls, event).await })
  });
  let methods = get_connection_methods(
    NostrConnectionMethodsOptions {
      subscription_method: Some(subscribe),
      publish_method: Some(publish),
      ..Default::default()
    },
    None,
  )
  .unwrap();
  let mut replies = methods
    .subscription(&relays(), &[Filter::default()])
    .unwrap();
  let event = signed_request().await;
  methods.publish(&relays(), event.clone()).await.unwrap();
  assert_eq!(replies.next().await.unwrap().unwrap(), event);
}

#[tokio::test]
async fn checked_wallet_builders_retain_kinds_through_stamping_signing_and_wire_parsing() {
  let client = Arc::new(key(1));
  let service = Arc::new(key(2));
  let info = WalletInfoFactory::create(&support(), None, None, None).with_signer(service.clone());
  let stamp = info.clone().stamp_typed().await.unwrap();
  assert_eq!(stamp.template.kind, WALLET_INFO_KIND);
  assert_eq!(
    stamp,
    info
      .clone()
      .stamp_typed_with(service.clone())
      .await
      .unwrap()
  );
  let signed = info.clone().sign_typed().await.unwrap();
  assert_eq!(
    signed.id,
    info
      .clone()
      .sign_typed_with(service.clone())
      .await
      .unwrap()
      .id
  );
  assert!(verify_event(&signed));
  assert!(
    info
      .transform(|draft| draft.kind = 0)
      .sign_typed()
      .await
      .is_err()
  );
  let outgoing = WalletRequestFactory::create(service.public_key(), request(), Default::default());
  let configured = outgoing.clone().with_signer(client.clone());
  let stamp = configured.clone().stamp_typed().await.unwrap();
  assert_eq!(stamp.template.kind, WALLET_REQUEST_KIND);
  assert_eq!(stamp.pubkey, client.public_key());
  let explicit = configured
    .clone()
    .stamp_typed_with(client.clone())
    .await
    .unwrap();
  assert_eq!(stamp.template.tags, explicit.template.tags);
  assert_eq!(explicit.pubkey, stamp.pubkey);
  let request: WalletRequestEvent = configured.clone().sign_typed().await.unwrap();
  assert!(verify_event(&request));
  let response: WalletResponseEvent = WalletResponseFactory::create(&request, response())
    .sign_typed_with(service.clone())
    .await
    .unwrap();
  assert!(verify_event(&response));
  assert_eq!(
    get_wallet_response_request_id(&response),
    Some(request.id.as_str())
  );
  assert!(WalletRequestEvent::try_from(response.clone().into_inner()).is_err());
  assert!(WalletResponseEvent::try_from(request.clone().into_inner()).is_err());
  assert!(WalletNotificationEvent::try_from(request.clone().into_inner()).is_err());
  assert!(serde_json::from_value::<WalletNotificationEvent>(json!(request)).is_err());
  assert!(serde_json::from_value::<WalletRequestTemplate>(json!(signed)).is_err());
  assert!(
    configured
      .transform(|draft| draft.kind = WALLET_RESPONSE_KIND)
      .build_typed()
      .await
      .is_err()
  );
  let signed: WalletRequestEvent = outgoing.sign_typed_with(client).await.unwrap();
  assert!(is_valid_wallet_request(&signed));
}

#[tokio::test]
async fn notification_event_union_accepts_both_kinds_and_preserves_wire_json() {
  let recipient = key(1).public_key();
  let service = Arc::new(key(2));
  let message = WalletNotification {
    notification_type: NotificationType::PaymentReceived,
    notification: transaction(),
  };
  let current = WalletNotificationFactory::create(&recipient, message.clone())
    .sign_typed_with(service.clone())
    .await
    .unwrap();
  let legacy = WalletLegacyNotificationFactory::create(recipient, message)
    .sign_typed_with(service)
    .await
    .unwrap();
  for raw in [current.into_inner(), legacy.into_inner()] {
    let checked = WalletNotificationEvent::try_from(raw.clone()).unwrap();
    assert!(matches!(
      (&checked, raw.kind),
      (
        WalletNotificationEvent::Current(_),
        WALLET_NOTIFICATION_KIND
      ) | (
        WalletNotificationEvent::Legacy(_),
        WALLET_LEGACY_NOTIFICATION_KIND
      )
    ));
    assert!(is_valid_wallet_notification(&checked));
    assert_eq!(json!(checked), json!(raw));
    assert_eq!(
      serde_json::from_value::<WalletNotificationEvent>(json!(raw)).unwrap(),
      checked
    );
    assert_eq!(Event::from(checked), raw);
  }
}

#[tokio::test]
async fn unlocked_wallet_views_borrow_only_the_correct_live_memo() {
  let client = key(1);
  let service = Arc::new(key(2));
  let mut outgoing = CachedEvent::new(signed_request().await);
  assert!(UnlockedWalletRequest::try_from(&outgoing).is_err());
  let mut reply = WalletResponseFactory::create(&outgoing, response())
    .with_signer(service.clone())
    .sign_cached()
    .await
    .unwrap();
  unlock_wallet_request(&mut outgoing, &*service, None)
    .await
    .unwrap();
  let view = UnlockedWalletRequest::try_from(&outgoing).unwrap();
  assert_eq!(view.message.method, "get_balance");
  assert_eq!(view.event.id, outgoing.id);
  assert!(UnlockedWalletNotification::try_from(&outgoing).is_err());
  assert!(UnlockedWalletResponse::try_from(&outgoing).is_err());
  lock_encrypted_content(&mut outgoing);
  assert!(UnlockedWalletRequest::try_from(&outgoing).is_err());

  assert!(UnlockedWalletResponse::try_from(&reply).is_err());
  get_wallet_response(&mut reply).unwrap();
  assert_eq!(
    UnlockedWalletResponse::try_from(&reply)
      .unwrap()
      .message
      .result_type,
    "get_balance"
  );
  let value = WalletNotification {
    notification_type: NotificationType::PaymentSent,
    notification: transaction(),
  };
  let mut sent = CachedEvent::new(
    WalletLegacyNotificationFactory::create(client.public_key(), value)
      .sign_with(service)
      .await
      .unwrap(),
  );
  assert!(UnlockedWalletNotification::try_from(&sent).is_err());
  unlock_wallet_notification(&mut sent, &client)
    .await
    .unwrap();
  let view = UnlockedWalletNotification::try_from(&sent).unwrap();
  assert_eq!(view.event.kind, WALLET_LEGACY_NOTIFICATION_KIND);
  assert_eq!(
    view.message.notification_type,
    NotificationType::PaymentSent
  );
}
