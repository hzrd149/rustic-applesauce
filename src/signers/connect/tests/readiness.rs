use super::*;
use futures_util::FutureExt;

// Keep a real response receiver alive while the pool waits for its wire-level
// acknowledgement. Each permit opens exactly one subscription.
struct GatedPool {
  hub: Arc<Hub>,
  ready: Notify,
  on_ready: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl GatedPool {
  fn new() -> Arc<Self> {
    Arc::new(Self {
      hub: Hub::new(),
      ready: Notify::new(),
      on_ready: Mutex::default(),
    })
  }
}

#[async_trait]
impl NostrPool for GatedPool {
  fn subscription(
    &self,
    relays: &[String],
    filters: &[Filter],
  ) -> Result<NostrSubscription, SignerError> {
    self.hub.subscription(relays, filters)
  }

  async fn subscribe(
    &self,
    relays: &[String],
    filters: &[Filter],
  ) -> Result<NostrSubscription, SignerError> {
    let responses = self.subscription(relays, filters)?;
    self.ready.notified().await;
    if let Some(callback) = self.on_ready.lock().take() {
      callback();
    }
    Ok(responses)
  }

  async fn publish(&self, relays: &[String], event: Event) -> Result<(), SignerError> {
    self.hub.publish(relays, event).await
  }
}

#[tokio::test(start_paused = true)]
async fn closing_from_the_pool_callback_invalidates_an_otherwise_ready_subscription() {
  let pool = GatedPool::new();
  let remote = PrivateKeySigner::new();
  let client = Arc::new(signer(&pool, &remote, Duration::ZERO));
  let close_on_ready = || {
    let client = client.clone();
    *pool.on_ready.lock() = Some(Box::new(move || {
      // Start closing synchronously inside the final poll of subscribe().
      let _ = client.close().now_or_never();
    }));
    pool.ready.notify_one();
  };
  close_on_ready();
  assert_eq!(client.open().await, Err(SignerError::Aborted));
  assert!(!client.listening());
  pool.ready.notify_one();
  let mut switch = Box::pin(client.switch_relays());
  assert!(futures_util::poll!(&mut switch).is_pending());
  let request = pool.hub.last_request(&remote).await;
  response(
    &client,
    &remote,
    &request.id,
    json!(["wss://alternative.example"]),
    None,
  )
  .await;
  close_on_ready();
  assert_eq!(switch.await, Err(SignerError::Aborted));
  assert!(!client.listening());
  assert_eq!(client.relays(), relays());
  tokio::task::yield_now().await;
  assert_eq!(pool.hub.events.receiver_count(), 0);
}

#[derive(Default)]
struct StopOnConnect(Mutex<std::sync::Weak<NostrConnectProvider>>);

#[async_trait]
impl ProviderAuthorization for StopOnConnect {
  async fn on_connect(&self, _client: &str, _permissions: &[String]) -> bool {
    true
  }

  fn on_client_connect(&self, _client: &str) {
    let provider = self.0.lock().upgrade().unwrap();
    provider.stop().now_or_never().unwrap();
  }
}

#[tokio::test(start_paused = true)]
async fn stopping_from_provider_callbacks_prevents_activation_and_acknowledgement() {
  let pool = GatedPool::new();
  let stop = Arc::new(StopOnConnect::default());
  let provider = Arc::new(
    NostrConnectProvider::new(
      pool.clone(),
      Arc::new(PrivateKeySigner::new()),
      NostrConnectProviderOptions {
        authorization: Some(stop.clone()),
        ..provider_options()
      },
    )
    .unwrap(),
  );
  *stop.0.lock() = Arc::downgrade(&provider);
  let client = NostrConnectSigner::new(pool.clone(), signer_options()).unwrap();
  let uri = client.get_nostr_connect_uri().unwrap();
  let remote = provider.signer().get_public_key().await.unwrap();
  let event = request(
    client.signer(),
    &remote,
    Method::Connect,
    vec![remote.clone(), client.secret()],
    false,
  )
  .await;
  let closing = provider.clone();
  *pool.on_ready.lock() = Some(Box::new(move || closing.stop().now_or_never().unwrap()));
  // First cancel from subscribe(), then from the authorization callback
  // after the provider has provisionally accepted the new subscription.
  for _ in 0..2 {
    pool.ready.notify_one();
    assert_eq!(
      provider.start_from_uri(&uri).await,
      Err(SignerError::Aborted)
    );
  }
  pool.ready.notify_one();
  assert_eq!(
    provider.approve_connect_event(&event).await,
    Err(SignerError::Aborted)
  );
  assert!(!provider.connected() && !provider.listening());
  assert!(pool.hub.published.lock().is_empty());
  assert_eq!(pool.hub.events.receiver_count(), 0);
}

fn signer(
  pool: &Arc<GatedPool>,
  remote: &PrivateKeySigner,
  timeout: Duration,
) -> NostrConnectSigner {
  NostrConnectSigner::new(
    pool.clone(),
    NostrConnectSignerOptions {
      remote: Some(remote.public_key()),
      timeout,
      ..signer_options()
    },
  )
  .unwrap()
}

#[tokio::test(start_paused = true)]
async fn signer_waits_for_subscription_readiness_before_connect_publication() {
  let pool = GatedPool::new();
  let client = signer(&pool, &PrivateKeySigner::new(), Duration::ZERO);
  let mut connect = Box::pin(client.connect(None, &[]));
  let mut open = Box::pin(client.open());
  assert!(futures_util::poll!(&mut connect).is_pending());
  assert!(futures_util::poll!(&mut open).is_pending());
  assert!(!client.listening());
  assert!(pool.hub.published.lock().is_empty());
  assert_eq!(pool.hub.events.receiver_count(), 1);
  pool.ready.notify_one();
  assert!(futures_util::poll!(&mut connect).is_pending());
  open.await.unwrap();
  assert!(client.listening());
  assert_eq!(pool.hub.subscriptions.lock().len(), 1);
  assert_eq!(pool.hub.published.lock().len(), 1);
  client.close().await;
  assert_eq!(connect.await, Err(SignerError::Aborted));
  assert_eq!(pool.hub.events.receiver_count(), 0);
}

#[tokio::test(start_paused = true)]
async fn close_cancels_both_starting_and_queued_callers_and_allows_a_fresh_open() {
  let pool = GatedPool::new();
  let client = signer(&pool, &PrivateKeySigner::new(), Duration::ZERO);
  let mut connect = Box::pin(client.connect(None, &[]));
  let mut another = Box::pin(client.ping());
  assert!(futures_util::poll!(&mut connect).is_pending());
  assert!(futures_util::poll!(&mut another).is_pending());
  assert_eq!(pool.hub.subscriptions.lock().len(), 1);
  client.close().await;
  let mut fresh = Box::pin(client.open());
  assert!(futures_util::poll!(&mut fresh).is_pending());
  pool.ready.notify_waiters();
  fresh.await.unwrap();
  assert_eq!(connect.await, Err(SignerError::Aborted));
  assert_eq!(another.await, Err(SignerError::Aborted));
  assert_eq!(pool.hub.events.receiver_count(), 1);
  assert!(pool.hub.published.lock().is_empty());
  assert!(client.listening());
  client.close().await;
}

#[tokio::test(start_paused = true)]
async fn readiness_timeout_and_dropped_startup_release_the_subscription_without_publishing() {
  let pool = GatedPool::new();
  let timeout = Duration::from_secs(2);
  let client = signer(&pool, &PrivateKeySigner::new(), timeout);
  let start = tokio::time::Instant::now();
  assert_eq!(client.ping().await, Err(SignerError::Timeout));
  assert_eq!(start.elapsed(), timeout);
  assert_eq!(pool.hub.events.receiver_count(), 0);
  let mut open = Box::pin(client.open());
  assert!(futures_util::poll!(&mut open).is_pending());
  drop(open);
  assert!(!client.listening());
  assert_eq!(pool.hub.events.receiver_count(), 0);
  assert!(pool.hub.published.lock().is_empty());
  let start = tokio::time::Instant::now();
  client.logout(Some(Duration::from_millis(100))).await;
  assert_eq!(start.elapsed(), Duration::from_millis(100));
  assert_eq!(pool.hub.events.receiver_count(), 0);
  pool.hub.fail_subscribe.store(true, Ordering::Relaxed);
  assert_eq!(client.open().await, Err(SignerError::Unavailable));
}

#[tokio::test(start_paused = true)]
async fn stopping_a_provider_cancels_startup_and_manual_pairing_before_the_ack() {
  let pool = GatedPool::new();
  let provider = NostrConnectProvider::new(
    pool.clone(),
    Arc::new(PrivateKeySigner::new()),
    provider_options(),
  )
  .unwrap();
  let mut start = Box::pin(provider.start());
  assert!(futures_util::poll!(&mut start).is_pending());
  assert!(!provider.listening());
  provider.stop().await;
  assert_eq!(start.await, Err(SignerError::Aborted));
  assert_eq!(pool.hub.events.receiver_count(), 0);
  let client = NostrConnectSigner::new(pool.clone(), signer_options()).unwrap();
  let uri = client.get_nostr_connect_uri().unwrap();
  let mut pair = Box::pin(provider.start_from_uri(&uri));
  assert!(futures_util::poll!(&mut pair).is_pending());
  assert!(!provider.listening() && !provider.connected());
  provider.stop().await;
  assert!(pool.hub.published.lock().is_empty());
  let mut fresh = Box::pin(provider.start_from_uri(&uri));
  assert!(futures_util::poll!(&mut fresh).is_pending());
  assert_eq!(pool.hub.events.receiver_count(), 2);
  pool.ready.notify_waiters();
  fresh.await.unwrap();
  assert_eq!(pair.await, Err(SignerError::Aborted));
  assert_eq!(pool.hub.events.receiver_count(), 1);
  assert!(provider.listening() && provider.connected());
  assert_eq!(pool.hub.published.lock().len(), 1);
  provider.stop().await;
}

#[tokio::test(start_paused = true)]
async fn reconnecting_holds_new_requests_and_close_releases_the_retry() {
  let pool = GatedPool::new();
  let remote = PrivateKeySigner::new();
  let client = signer(&pool, &remote, Duration::ZERO);
  pool.ready.notify_one();
  client.require_connection().await.unwrap();
  for resume in [true, false] {
    pool.hub.events.send(Err(SignerError::Unavailable)).unwrap();
    tokio::task::yield_now().await;
    assert_eq!(pool.hub.events.receiver_count(), 0);
    tokio::time::advance(Duration::from_secs(2)).await;
    tokio::task::yield_now().await;
    assert_eq!(pool.hub.events.receiver_count(), 1);
    let sent = pool.hub.published.lock().len();
    let mut ping = Box::pin(client.ping());
    assert!(futures_util::poll!(&mut ping).is_pending());
    assert_eq!(pool.hub.published.lock().len(), sent);
    if resume {
      pool.ready.notify_one();
      tokio::task::yield_now().await;
      assert!(futures_util::poll!(&mut ping).is_pending());
      let request = pool.hub.last_request(&remote).await;
      response(&client, &remote, &request.id, json!("pong"), None).await;
      assert_eq!(ping.await.unwrap(), "pong");
    } else {
      client.close().await;
      assert_eq!(ping.await, Err(SignerError::Aborted));
      assert_eq!(pool.hub.events.receiver_count(), 0);
      assert_eq!(pool.hub.published.lock().len(), sent);
    }
  }
}

#[tokio::test(start_paused = true)]
async fn closing_during_a_relay_switch_discards_the_candidate_and_preserves_the_old_relays() {
  let pool = GatedPool::new();
  let remote = PrivateKeySigner::new();
  let client = signer(&pool, &remote, Duration::ZERO);
  pool.ready.notify_one();
  let mut switch = Box::pin(client.switch_relays());
  assert!(futures_util::poll!(&mut switch).is_pending());
  let request = pool.hub.last_request(&remote).await;
  response(
    &client,
    &remote,
    &request.id,
    json!(["wss://alternative.example"]),
    None,
  )
  .await;
  assert!(futures_util::poll!(&mut switch).is_pending());
  assert_eq!(pool.hub.events.receiver_count(), 2);
  assert_eq!(client.relays(), relays());
  client.close().await;
  let mut fresh = Box::pin(client.open());
  assert!(futures_util::poll!(&mut fresh).is_pending());
  pool.ready.notify_waiters();
  fresh.await.unwrap();
  assert_eq!(switch.await, Err(SignerError::Aborted));
  assert_eq!(pool.hub.events.receiver_count(), 1);
  assert_eq!(client.relays(), relays());
  assert!(client.listening());
  client.close().await;
}
