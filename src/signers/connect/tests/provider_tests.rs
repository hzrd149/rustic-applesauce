use super::*;

struct AllowClient(String);
#[async_trait]
impl ProviderAuthorization for AllowClient {
  async fn on_connect(&self, client: &str, _: &[String]) -> bool {
    client == self.0
  }
}

#[derive(Default)]
struct Gate {
  permit: AtomicBool,
  clients: Mutex<Vec<(String, Vec<String>)>>,
  calls: Mutex<Vec<Method>>,
  connected: Mutex<Vec<String>>,
  disconnected: Mutex<Vec<String>>,
  logged_out: Mutex<Vec<String>>,
}

#[async_trait]
impl ProviderAuthorization for Gate {
  async fn on_connect(&self, client: &str, permissions: &[String]) -> bool {
    self
      .clients
      .lock()
      .push((client.into(), permissions.to_vec()));
    self.permit.load(Ordering::Relaxed)
  }
  async fn on_sign_event(&self, draft: &EventTemplate, client: &str) -> bool {
    assert_eq!(draft, &template());
    assert_eq!(self.connected.lock()[0], client);
    self.calls.lock().push(Method::SignEvent);
    self.permit.load(Ordering::Relaxed)
  }
  async fn on_cipher(&self, method: Method, key: &str, input: &str, client: &str) -> bool {
    assert_eq!(key.len(), 64);
    assert!(!input.is_empty());
    assert_eq!(self.connected.lock()[0], client);
    self.calls.lock().push(method);
    self.permit.load(Ordering::Relaxed)
  }
  async fn on_switch_relays(&self, client: &str) -> Option<Vec<String>> {
    assert_eq!(self.connected.lock()[0], client);
    Some(vec!["wss://alternative.example".into()])
  }
  async fn on_logout(&self, client: &str) {
    self.logged_out.lock().push(client.into());
  }
  fn on_client_connect(&self, client: &str) {
    self.connected.lock().push(client.into());
  }
  fn on_client_disconnect(&self, client: &str) {
    self.disconnected.lock().push(client.into());
  }
}

#[tokio::test(start_paused = true)]
async fn callback_approval_without_a_secret_pairs_the_client_with_empty_permissions() {
  let hub = Hub::new();
  let gate = Arc::new(Gate::default());
  gate.permit.store(true, Ordering::Relaxed);
  let provider = NostrConnectProvider::new(
    hub.clone(),
    Arc::new(PrivateKeySigner::new()),
    NostrConnectProviderOptions {
      authorization: Some(gate.clone()),
      ..provider_options()
    },
  )
  .unwrap();
  let client = NostrConnectSigner::new(
    hub,
    NostrConnectSignerOptions {
      remote: Some(provider.signer().get_public_key().await.unwrap()),
      ..signer_options()
    },
  )
  .unwrap();
  let key = client.client_pubkey();
  provider.start().await.unwrap();
  let mut waiting = Box::pin(provider.wait_for_client());
  assert!(futures_util::poll!(&mut waiting).is_pending());
  assert_eq!(client.connect(None, &[]).await.unwrap(), "ack");
  assert_eq!(waiting.await.unwrap(), key);
  assert_eq!(*gate.clients.lock(), [(key.clone(), Vec::<String>::new())]);
  assert_eq!(provider.client(), Some(key));
  assert!(provider.connected());
  assert_eq!(provider.bunker_secret(), None);
  client.close().await;
  provider.stop().await;
}

#[tokio::test(start_paused = true)]
async fn explicit_approval_controls_pairing_signatures_all_cipher_operations_and_logout() {
  let hub = Hub::new();
  let user = Arc::new(PrivateKeySigner::new());
  let gate = Arc::new(Gate::default());
  let provider = NostrConnectProvider::new(
    hub.clone(),
    user.clone(),
    NostrConnectProviderOptions {
      authorization: Some(gate.clone()),
      ..provider_options()
    },
  )
  .unwrap();
  let key = provider.signer().get_public_key().await.unwrap();
  let client = NostrConnectSigner::new(
    hub.clone(),
    NostrConnectSignerOptions {
      remote: Some(key),
      auto_switch_relays: true,
      ..signer_options()
    },
  )
  .unwrap();
  let public = client.client_pubkey();
  provider.start().await.unwrap();
  assert_eq!(client.connect(None, &[]).await, Err(SignerError::Rejected));
  assert!(!client.listening() && !provider.connected());
  gate.permit.store(true, Ordering::Relaxed);
  let permissions = vec!["get_public_key".into(), "sign_event:1".into()];
  assert_eq!(client.connect(None, &permissions).await.unwrap(), "ack");
  assert_eq!(gate.clients.lock()[1], (public.clone(), permissions));
  assert_eq!(
    gate.connected.lock().as_slice(),
    std::slice::from_ref(&public)
  );
  assert!(client.auto_switch_relays());
  for _ in 0..10 {
    tokio::task::yield_now().await;
  }
  assert_eq!(client.relays(), ["wss://alternative.example"]);
  assert_eq!(hub.subscriptions.lock().last().unwrap().0, client.relays());
  assert!(verify_event(&client.sign_event(template()).await.unwrap()));
  check_encryption(&client).await;
  gate.permit.store(false, Ordering::Relaxed);
  assert_eq!(
    client.sign_event(template()).await,
    Err(SignerError::Rejected)
  );
  let key = user.public_key();
  for cipher in [client.nip04().unwrap(), client.nip44().unwrap()] {
    assert_eq!(
      cipher.encrypt(&key, "test").await,
      Err(SignerError::Rejected)
    );
    assert_eq!(
      cipher.decrypt(&key, "test").await,
      Err(SignerError::Rejected)
    );
  }
  let methods = [
    Method::SignEvent,
    Method::Nip04Encrypt,
    Method::Nip04Decrypt,
    Method::Nip44Encrypt,
    Method::Nip44Decrypt,
  ];
  assert_eq!(*gate.calls.lock(), methods.repeat(2));
  client.logout(None).await;
  assert_eq!(
    gate.logged_out.lock().as_slice(),
    std::slice::from_ref(&public)
  );
  assert_eq!(*gate.disconnected.lock(), [public]);
  assert!(!provider.connected());
  provider.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_network_peer_cannot_claim_an_unconfigured_signer_or_bypass_its_secret() {
  let hub = Hub::new();
  let user = Arc::new(PrivateKeySigner::new());
  let provider = NostrConnectProvider::new(
    hub.clone(),
    user.clone(),
    NostrConnectProviderOptions {
      signer: Some(user.clone()),
      secret: Some("old".into()),
      ..provider_options()
    },
  )
  .unwrap();
  assert_eq!(provider.secret().as_deref(), Some("old"));
  provider.set_secret(None);
  assert!(provider.bunker_secret().is_none());
  assert!(!provider.get_bunker_uri().await.unwrap().contains("secret"));
  provider.start().await.unwrap();
  let client = connected_signer(&hub, &user, signer_options());
  assert_eq!(client.connect(None, &[]).await, Err(SignerError::Rejected));
  assert_eq!(
    client.connect(Some("arbitrary"), &[]).await,
    Err(SignerError::Rejected)
  );
  provider.set_secret(Some("correct".into()));
  assert_eq!(
    client.connect(Some("wrong"), &[]).await,
    Err(SignerError::Rejected)
  );
  assert!(!provider.connected());
  assert_eq!(
    client.connect(Some("correct"), &[]).await.unwrap(),
    "correct"
  );
  let first = hub.published.lock()[6].clone();
  let count = hub.published.lock().len();
  provider.handle_event(&first).await.unwrap();
  let stranger = PrivateKeySigner::new();
  let signed = request(
    &stranger,
    &user.public_key(),
    Method::SignEvent,
    vec![serde_json::to_string(&template()).unwrap()],
    false,
  )
  .await;
  provider.handle_event(&signed).await.unwrap();
  assert_eq!(hub.published.lock().len(), count);
  assert_eq!(provider.client(), Some(client.client_pubkey()));
  assert_eq!(client.connect(Some(""), &[]).await.unwrap(), "ack");
  client.logout(None).await;
  assert!(!provider.connected());
  provider.handle_event(&first).await.unwrap();
  assert!(!provider.connected());
  provider.stop().await;
}

#[tokio::test(start_paused = true)]
async fn approving_a_specific_client_enables_default_callbacks_and_rejects_another() {
  let hub = Hub::new();
  let user = Arc::new(PrivateKeySigner::new());
  let client = connected_signer(&hub, &user, signer_options());
  let provider = NostrConnectProvider::new(
    hub.clone(),
    user.clone(),
    NostrConnectProviderOptions {
      authorization: Some(Arc::new(AllowClient(client.client_pubkey()))),
      signer: Some(user.clone()),
      ..provider_options()
    },
  )
  .unwrap();
  provider.start().await.unwrap();
  let refused = connected_signer(&hub, &user, signer_options());
  assert_eq!(refused.connect(None, &[]).await, Err(SignerError::Rejected));
  assert_eq!(client.connect(None, &[]).await.unwrap(), "ack");
  assert!(verify_event(&client.sign_event(template()).await.unwrap()));
  check_encryption(&client).await;
  assert!(client.switch_relays().await.unwrap().is_none());
  client.logout(None).await;
  provider.stop().await;
}

#[tokio::test]
async fn provider_manual_initial_request_uses_the_pinned_client_and_matches_legacy_nip04() {
  for legacy in [true, false] {
    let hub = Hub::new();
    let user = Arc::new(PrivateKeySigner::new());
    let identity = if legacy {
      user.clone()
    } else {
      Arc::new(PrivateKeySigner::new())
    };
    let remote = identity.public_key();
    let provider = NostrConnectProvider::new(
      hub.clone(),
      user,
      NostrConnectProviderOptions {
        signer: Some(identity),
        ..provider_options()
      },
    )
    .unwrap();
    let client = PrivateKeySigner::new();
    let connect = request(
      &client,
      &remote,
      Method::Connect,
      vec![remote.clone()],
      legacy,
    )
    .await;
    provider.approve_connect_event(&connect).await.unwrap();
    assert!(provider.listening() && provider.connected());
    assert_eq!(
      *hub.subscriptions.lock(),
      vec![(relays(), vec![filter(&remote, Some(client.public_key()))])]
    );
    assert_eq!(is_nip04(&hub.last().content), legacy);
    assert_eq!(hub.last_response(&client).await.result, "ack");
    assert_eq!(
      provider.approve_connect_event(&connect).await,
      Err(SignerError::Rejected)
    );
    let ping = request(&client, &remote, Method::Ping, vec![], legacy).await;
    provider.handle_event(&ping).await.unwrap();
    assert_eq!(hub.last_response(&client).await.result, "pong");
    assert_eq!(is_nip04(&hub.last().content), legacy);
    hub.fail_publish.store(true, Ordering::Relaxed);
    let logout = request(&client, &remote, Method::Logout, vec![], legacy).await;
    assert_eq!(
      provider.handle_event(&logout).await,
      Err(SignerError::Unavailable)
    );
    assert!(!provider.connected());
    assert_eq!(
      provider.approve_connect_event(&connect).await,
      Err(SignerError::Rejected)
    );
    assert_eq!(
      provider.approve_connect_event(&ping).await,
      Err(SignerError::Rejected)
    );
    provider.stop().await;
  }
}

#[tokio::test]
async fn provider_discards_invalid_envelopes_and_answers_only_valid_addressed_requests() {
  let hub = Hub::new();
  let user = Arc::new(PrivateKeySigner::new());
  let provider = NostrConnectProvider::new(
    hub.clone(),
    user.clone(),
    NostrConnectProviderOptions {
      signer: Some(user.clone()),
      ..provider_options()
    },
  )
  .unwrap();
  let client = PrivateKeySigner::new();
  let remote = user.public_key();
  let valid = request(
    &client,
    &remote,
    Method::Connect,
    vec![remote.clone()],
    false,
  )
  .await;
  let wrong_target = request(
    &client,
    &PrivateKeySigner::new().public_key(),
    Method::Ping,
    vec![],
    false,
  )
  .await;
  let mut broken = valid.clone();
  broken.sig.clear();
  let wrong_kind = client.sign_event(template()).await.unwrap();
  for invalid in [broken, wrong_kind, wrong_target] {
    provider.handle_event(&invalid).await.unwrap();
    assert_eq!(
      provider.approve_connect_event(&invalid).await,
      Err(SignerError::InvalidEvent)
    );
  }
  let msg = request(&client, &remote, Method::GetPublicKey, vec![], false).await;
  let non_request = envelope(&client, &remote, &json!({"bad":"json"}), false)
    .await
    .unwrap();
  let plaintext = client
    .sign_event(EventTemplate {
      kind: NOSTR_CONNECT_KIND,
      tags: valid.tags.clone(),
      ..template()
    })
    .await
    .unwrap();
  for invalid in [&msg, &plaintext, &non_request] {
    provider.handle_event(invalid).await.unwrap();
    assert!(provider.approve_connect_event(invalid).await.is_err());
  }
  assert!(hub.published.lock().is_empty());
  provider.approve_connect_event(&valid).await.unwrap();
  for (method, params) in [
    (Method::Connect, vec![]),
    (Method::Connect, vec![client.public_key()]),
    (Method::SignEvent, vec![]),
    (Method::SignEvent, vec!["{".into()]),
    (Method::Nip04Encrypt, vec![]),
    (Method::Nip44Decrypt, vec!["bad".into(), "wrong".into()]),
    (
      Method::CreateAccount,
      vec!["alice".into(), "example.test".into()],
    ),
    (Method::Unknown, vec![]),
  ] {
    provider
      .handle_event(&request(&client, &remote, method, params, false).await)
      .await
      .unwrap();
    assert!(hub.last_response(&client).await.error.is_some());
  }
  provider.stop().await;
  let rejected = NostrConnectProvider::new(
    hub.clone(),
    user.clone(),
    NostrConnectProviderOptions {
      signer: Some(user),
      verify_event: Arc::new(|_| false),
      ..provider_options()
    },
  )
  .unwrap();
  rejected.handle_event(&valid).await.unwrap();
  assert!(!rejected.verify_event(&valid));
  assert_eq!(
    rejected.approve_connect_event(&valid).await,
    Err(SignerError::InvalidEvent)
  );
  assert!(!rejected.connected());
  rejected.set_verify_event(Arc::new(verify_event));
  assert!(rejected.verify_event(&valid));
}

#[tokio::test(start_paused = true)]
async fn stopping_or_cancelling_a_provider_wait_releases_its_subscription_and_allows_restart() {
  let hub = Hub::new();
  let provider = NostrConnectProvider::new(
    hub.clone(),
    Arc::new(PrivateKeySigner::new()),
    provider_options(),
  )
  .unwrap();
  let mut pending = Box::pin(provider.wait_for_client());
  assert!(futures_util::poll!(&mut pending).is_pending());
  assert!(provider.listening());
  provider.stop().await;
  assert_eq!(pending.await, Err(SignerError::Aborted));
  let mut again = Box::pin(provider.wait_for_client());
  assert!(futures_util::poll!(&mut again).is_pending());
  drop(again);
  assert!(!provider.listening());
  provider.start().await.unwrap();
  hub
    .events
    .send(Err(SignerError::Lagged { missed: 4 }))
    .unwrap();
  tokio::task::yield_now().await;
  assert_eq!(
    provider.last_error(),
    Some(SignerError::Lagged { missed: 4 })
  );
  hub.fail_subscribe.store(true, Ordering::Relaxed);
  tokio::time::advance(Duration::from_secs(2)).await;
  tokio::task::yield_now().await;
  assert_eq!(provider.last_error(), Some(SignerError::Unavailable));
  provider.stop().await;
  assert_eq!(provider.start().await, Err(SignerError::Unavailable));
  assert!(!provider.listening());
  hub.fail_subscribe.store(false, Ordering::Relaxed);
  hub.end_stream.store(true, Ordering::Relaxed);
  let count = hub.subscriptions.lock().len();
  provider.start().await.unwrap();
  tokio::task::yield_now().await;
  tokio::time::advance(Duration::from_secs(2)).await;
  tokio::task::yield_now().await;
  assert_eq!(hub.subscriptions.lock().len(), count + 2);
  provider.stop().await;
}

#[tokio::test]
async fn provider_exposes_a_publication_error_and_keeps_serving_the_bound_client() {
  let hub = Hub::new();
  let identity = Arc::new(PrivateKeySigner::new());
  let provider = NostrConnectProvider::new(
    hub.clone(),
    identity.clone(),
    NostrConnectProviderOptions {
      signer: Some(identity.clone()),
      bunker_secret: Some("test".into()),
      ..provider_options()
    },
  )
  .unwrap();
  provider.start().await.unwrap();
  let client = PrivateKeySigner::new();
  let event = request(
    &client,
    &identity.public_key(),
    Method::Connect,
    vec![identity.public_key(), "test".into()],
    false,
  )
  .await;
  hub.fail_publish.store(true, Ordering::Relaxed);
  hub.events.send(Ok(event)).unwrap();
  tokio::task::yield_now().await;
  assert_eq!(provider.last_error(), Some(SignerError::Unavailable));
  assert!(provider.connected());
  hub.fail_publish.store(false, Ordering::Relaxed);
  let ping = request(&client, &identity.public_key(), Method::Ping, vec![], false).await;
  hub.events.send(Ok(ping)).unwrap();
  tokio::task::yield_now().await;
  assert_eq!(hub.last_response(&client).await.result, "pong");
  provider.stop().await;
}

#[tokio::test]
async fn provider_propagates_unavailable_identity_invalid_bootstrap_and_dropped_subscription() {
  let hub = Hub::new();
  let user = Arc::new(PrivateKeySigner::new());
  let bad = NostrConnectProvider::new(
    hub.clone(),
    user.clone(),
    NostrConnectProviderOptions {
      signer: Some(Arc::new(crate::signers::PasswordSigner::new())),
      ..provider_options()
    },
  )
  .unwrap();
  assert_eq!(bad.get_bunker_uri().await, Err(SignerError::Locked));
  assert_eq!(bad.get_nbunksec(None).await, Err(SignerError::Locked));
  assert_eq!(bad.wait_for_client().await, Err(SignerError::Locked));
  assert!(bad.start_from_uri("wrong").await.is_err());
  let client = NostrConnectSigner::new(hub.clone(), signer_options()).unwrap();
  let uri = client.get_nostr_connect_uri().unwrap();
  let mut invalid = parse_nostr_connect_uri(&uri).unwrap();
  invalid.client = "invalid".into();
  assert_eq!(
    bad.handle_nostr_connect_uri(&invalid).await,
    Err(SignerError::InvalidPublicKey)
  );
  assert_eq!(bad.start_from_uri(&uri).await, Err(SignerError::Locked));
  let connect = request(
    client.signer(),
    &user.public_key(),
    Method::Connect,
    vec![user.public_key()],
    false,
  )
  .await;
  assert_eq!(
    bad.approve_connect_event(&connect).await,
    Err(SignerError::Locked)
  );
  let locked = NostrConnectProvider::new(
    hub.clone(),
    Arc::new(crate::signers::PasswordSigner::new()),
    NostrConnectProviderOptions {
      signer: Some(user.clone()),
      bunker_secret: Some("expected".into()),
      ..provider_options()
    },
  )
  .unwrap();
  assert_eq!(
    locked.approve_connect_event(&connect).await,
    Err(SignerError::Rejected)
  );
  assert_eq!(
    locked.start_from_uri(&uri).await,
    Err(SignerError::Rejected)
  );
  locked.set_secret(None);
  hub.fail_subscribe.store(true, Ordering::Relaxed);
  assert_eq!(
    locked.start_from_uri(&uri).await,
    Err(SignerError::Unavailable)
  );
  assert!(!locked.connected());
  hub.fail_subscribe.store(false, Ordering::Relaxed);
  locked.start_from_uri(&uri).await.unwrap();
  let remote = user.public_key();
  for (method, params) in [
    (Method::GetPublicKey, vec![]),
    (
      Method::SignEvent,
      vec![serde_json::to_string(&template()).unwrap()],
    ),
    (Method::Nip04Encrypt, vec![remote.clone(), "data".into()]),
    (Method::Nip04Decrypt, vec![remote.clone(), "data".into()]),
    (Method::Nip44Encrypt, vec![remote.clone(), "data".into()]),
  ] {
    let event = request(client.signer(), &remote, method, params, false).await;
    locked.handle_event(&event).await.unwrap();
    assert!(hub.last_response(client.signer()).await.error.is_some());
  }
  hub.fail_subscribe.store(true, Ordering::Relaxed);
  let logout = request(client.signer(), &remote, Method::Logout, vec![], false).await;
  assert_eq!(
    locked.handle_event(&logout).await,
    Err(SignerError::Unavailable)
  );
  assert!(!locked.connected());
  locked.stop().await;
  locked.stop().await;
}

#[test]
fn explicit_approval_without_an_executor_rolls_back_the_provisional_binding() {
  use futures_util::FutureExt;
  let hub = Hub::new();
  let identity = Arc::new(PrivateKeySigner::new());
  let public = identity.public_key();
  let provider = NostrConnectProvider::new(
    hub.clone(),
    identity.clone(),
    NostrConnectProviderOptions {
      signer: Some(identity),
      ..provider_options()
    },
  )
  .unwrap();
  let client = NostrConnectSigner::new(hub.clone(), signer_options()).unwrap();
  let uri = client.get_nostr_connect_uri().unwrap();
  let event = request(
    client.signer(),
    &public,
    Method::Connect,
    vec![public.clone(), client.connect_secret()],
    false,
  )
  .now_or_never()
  .unwrap();
  assert_eq!(
    provider.start_from_uri(&uri).now_or_never(),
    Some(Err(SignerError::Unavailable))
  );
  assert!(!provider.connected());
  assert_eq!(
    provider.approve_connect_event(&event).now_or_never(),
    Some(Err(SignerError::Unavailable))
  );
  assert!(!provider.connected());
  assert!(hub.published.lock().is_empty());
}

#[tokio::test]
async fn a_readonly_identity_reports_an_unsupported_response_instead_of_publishing_a_plaintext_reply()
 {
  let hub = Hub::new();
  let identity = PrivateKeySigner::new();
  let readonly = crate::signers::ReadonlySigner::new(&identity.public_key()).unwrap();
  let provider = NostrConnectProvider::new(
    hub.clone(),
    Arc::new(identity),
    NostrConnectProviderOptions {
      signer: Some(Arc::new(readonly)),
      ..provider_options()
    },
  )
  .unwrap();
  let client = NostrConnectSigner::new(hub.clone(), signer_options()).unwrap();
  assert_eq!(
    provider
      .start_from_uri(&client.get_nostr_connect_uri().unwrap())
      .await,
    Err(SignerError::Unsupported)
  );
  assert!(hub.published.lock().is_empty());
  provider.stop().await;
}
