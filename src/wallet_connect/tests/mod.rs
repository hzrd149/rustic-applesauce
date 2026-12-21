use std::{
  sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
  },
  time::Duration,
};

use async_trait::async_trait;
use futures_util::{StreamExt, stream};
use parking_lot::Mutex;
use serde_json::{Value, json};
use tokio::sync::broadcast;
use tokio_stream::wrappers::BroadcastStream;

use super::{factories::*, *};
use crate::{
  Event, Filter,
  helpers::{CachedEvent, EncryptionMethod, get_tag_value, set_encrypted_content_cache, unix_now},
  rx::{self, DeliveryError, Rx},
  signers::{PrivateKeySigner, Signer, SignerError, verify_event},
  streams::{BoxStream, Capacity},
};

mod client;
mod helpers;
mod payments;
mod service;
mod uri;

pub(super) fn key(seed: u8) -> PrivateKeySigner {
  PrivateKeySigner::from_bytes(&[seed; 32]).unwrap()
}

fn relays() -> Vec<String> {
  vec!["wss://user-chosen.example/".to_owned()]
}

fn transaction() -> Transaction {
  Transaction {
    amount: 21_000,
    payment_hash: Some("a".repeat(64)),
    created_at: unix_now(),
    ..Default::default()
  }
}

pub(super) fn support() -> WalletSupport {
  WalletSupport {
    methods: vec!["get_balance".into(), "get_info".into()],
    notifications: Some(vec![
      NotificationType::PaymentReceived,
      NotificationType::PaymentSent,
    ]),
    encryption: vec![
      WalletConnectEncryptionMethod::Nip04,
      WalletConnectEncryptionMethod::Nip44V2,
    ],
  }
}

fn request() -> WalletRequest {
  WalletRequest {
    method: "get_balance".into(),
    params: json!({}),
  }
}

pub(super) fn response() -> WalletResponse {
  WalletResponse {
    result_type: "get_balance".into(),
    result: Some(json!({"balance":21000})),
    error: None,
  }
}

pub(super) async fn signed_request() -> Event {
  WalletRequestFactory::create(
    key(2).public_key(),
    request(),
    WalletConnectEncryptionMethod::Nip44V2,
  )
  .sign_with(Arc::new(key(1)))
  .await
  .unwrap()
}

pub(super) struct TestPool {
  events: broadcast::Sender<Result<Event, SignerError>>,
  published: Mutex<Vec<Event>>,
  subscriptions: AtomicUsize,
  fail_publish: AtomicBool,
  fail_subscribe: AtomicBool,
}

impl TestPool {
  pub(super) fn new() -> Arc<Self> {
    Arc::new(Self {
      events: broadcast::channel(256).0,
      published: Mutex::new(Vec::new()),
      subscriptions: AtomicUsize::new(0),
      fail_publish: AtomicBool::new(false),
      fail_subscribe: AtomicBool::new(false),
    })
  }
  fn emit(&self, event: Event) {
    let _ = self.events.send(Ok(event));
  }
  fn sent(&self, kind: u64) -> Vec<Event> {
    self
      .published
      .lock()
      .iter()
      .filter(|e| e.kind == kind)
      .cloned()
      .collect()
  }
  async fn wait_until(&self, ready: impl Fn(&Self) -> bool) {
    tokio::time::timeout(Duration::from_secs(3), async {
      for _ in 0..10_000 {
        if ready(self) {
          break;
        }
        tokio::task::yield_now().await;
      }
      assert!(ready(self), "mock relay did not reach expected state");
    })
    .await
    .unwrap();
  }
}

#[async_trait]
impl NostrPool for TestPool {
  fn subscription(
    &self,
    _relays: &[String],
    _filters: &[Filter],
  ) -> Result<NostrSubscription, SignerError> {
    self.subscriptions.fetch_add(1, Ordering::SeqCst);
    if self.fail_subscribe.load(Ordering::SeqCst) {
      return Err(SignerError::Unavailable);
    }
    let updates = BroadcastStream::new(self.events.subscribe()).map(|item| item.unwrap());
    let latest = self.sent(WALLET_INFO_KIND).pop();
    // Deliberately pass unrelated traffic as a noncompliant relay might.
    Ok(Box::pin(stream::iter(latest.map(Ok)).chain(updates)))
  }

  async fn publish(&self, _relays: &[String], event: Event) -> Result<(), SignerError> {
    if self.fail_publish.load(Ordering::SeqCst) {
      return Err(SignerError::Rejected);
    }
    self.published.lock().push(event.clone());
    self.emit(event);
    Ok(())
  }
}

fn client_options(pool: &Arc<TestPool>) -> WalletConnectOptions {
  let mut options = WalletConnectOptions::new(key(1), relays(), pool.clone());
  options.service = Some(key(2).public_key());
  options.timeout = Duration::from_secs(2);
  options
}

pub(super) fn service_options(pool: &Arc<TestPool>) -> WalletServiceOptions {
  let mut options = WalletServiceOptions::new(Arc::new(key(2)), relays(), pool.clone());
  options.secret = Some(key(1));
  options
}

fn listen<T: Send + 'static>(
  rx: Rx<T, WalletConnectError>,
) -> BoxStream<Result<T, DeliveryError<WalletConnectError>>> {
  rx::try_bounded(rx, Capacity::new(64).unwrap())
}
