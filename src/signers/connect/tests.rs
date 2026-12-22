use super::*;
use crate::signers::{
  NostrConnectAppMetadata, NostrConnectMethod as Method, NostrConnectRequest, NostrConnectResponse,
  NostrPool, PrivateKeySigner, SignerExt, parse_nbunksec, parse_nostr_connect_uri,
  tests::{check_encryption, template},
  verify_event,
};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio::sync::broadcast;
use tokio_stream::wrappers::BroadcastStream;

fn relays() -> Vec<String> {
  vec!["wss://relay.example".into()]
}

pub(super) struct Hub {
  events: broadcast::Sender<Result<Event, SignerError>>,
  published: Mutex<Vec<Event>>,
  subscriptions: Mutex<Vec<(Vec<String>, Vec<Filter>)>>,
  fail_publish: AtomicBool,
  block_publish: AtomicBool,
  fail_subscribe: AtomicBool,
  end_stream: AtomicBool,
}

impl Hub {
  pub(super) fn new() -> Arc<Self> {
    Arc::new(Self {
      events: broadcast::channel(64).0,
      published: Mutex::default(),
      subscriptions: Mutex::default(),
      fail_publish: AtomicBool::new(false),
      block_publish: AtomicBool::new(false),
      fail_subscribe: AtomicBool::new(false),
      end_stream: AtomicBool::new(false),
    })
  }
  fn last(&self) -> Event {
    self.published.lock().last().unwrap().clone()
  }
  async fn last_request(&self, remote: &dyn Signer) -> NostrConnectRequest {
    let event = self.last();
    assert!(verify_event(&event));
    let payload = plaintext(remote, &event).await.unwrap();
    serde_json::from_str(&payload).unwrap()
  }
  async fn last_response(&self, client: &dyn Signer) -> NostrConnectResponse {
    let payload = plaintext(client, &self.last()).await.unwrap();
    serde_json::from_str(&payload).unwrap()
  }
}

#[async_trait]
impl NostrPool for Hub {
  fn subscription(
    &self,
    relays: &[String],
    filters: &[Filter],
  ) -> Result<NostrSubscription, SignerError> {
    self
      .subscriptions
      .lock()
      .push((relays.to_vec(), filters.to_vec()));
    if self.fail_subscribe.load(Ordering::Relaxed) {
      return Err(SignerError::Unavailable);
    }
    if self.end_stream.swap(false, Ordering::Relaxed) {
      return Ok(Box::pin(futures_util::stream::empty()));
    }
    let filters = filters.to_vec();
    let stream = BroadcastStream::new(self.events.subscribe()).filter_map(move |message| {
      let item = message.expect("test relay bounded backlog");
      let matches = match &item {
        Ok(event) => filters.iter().any(|f| f.matches(event)),
        Err(_) => true,
      };
      std::future::ready(matches.then_some(item))
    });
    Ok(Box::pin(stream))
  }
  async fn publish(&self, relays: &[String], event: Event) -> Result<(), SignerError> {
    assert!(!relays.is_empty());
    assert!(verify_event(&event));
    self.published.lock().push(event.clone());
    if self.fail_publish.load(Ordering::Relaxed) {
      return Err(SignerError::Unavailable);
    }
    if self.block_publish.load(Ordering::Relaxed) {
      return std::future::pending().await;
    }
    let _ = self.events.send(Ok(event));
    Ok(())
  }
}

fn signer_options() -> NostrConnectSignerOptions {
  NostrConnectSignerOptions {
    relays: relays(),
    ..Default::default()
  }
}

fn provider_options() -> NostrConnectProviderOptions {
  NostrConnectProviderOptions {
    relays: relays(),
    ..Default::default()
  }
}

fn connected_signer(
  hub: &Arc<Hub>,
  remote: &PrivateKeySigner,
  mut opts: NostrConnectSignerOptions,
) -> NostrConnectSigner {
  opts.remote = Some(remote.public_key());
  NostrConnectSigner::new(hub.clone(), opts).unwrap()
}

async fn request(
  client: &PrivateKeySigner,
  target: &str,
  method: Method,
  params: Vec<String>,
  legacy: bool,
) -> Event {
  envelope(
    client,
    target,
    &NostrConnectRequest {
      id: random_id(),
      method,
      params,
    },
    legacy,
  )
  .await
  .unwrap()
}

async fn response(
  client: &NostrConnectSigner,
  remote: &PrivateKeySigner,
  id: &str,
  result: Value,
  error: Option<&str>,
) {
  let payload = NostrConnectResponse {
    id: id.into(),
    result,
    error: error.map(str::to_owned),
  };
  let event = envelope(remote, &client.client_pubkey(), &payload, false)
    .await
    .unwrap();
  client.handle_event(&event).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn bunker_session_roundtrips_with_separate_identity_metadata_and_one_cached_pubkey() {
  let hub = Hub::new();
  let user = Arc::new(PrivateKeySigner::new());
  let secret = "bunker secret";
  let provider = NostrConnectProvider::new(
    hub.clone(),
    user.clone(),
    NostrConnectProviderOptions {
      bunker_secret: Some(secret.into()),
      ..provider_options()
    },
  )
  .unwrap();
  assert!(!provider.listening());
  assert!(!provider.connected());
  assert_eq!(
    provider.upstream().get_public_key().await.unwrap(),
    user.public_key()
  );
  let remote = provider.signer().get_public_key().await.unwrap();
  assert_ne!(remote, user.public_key());
  let uri = provider.get_bunker_uri().await.unwrap();
  let parsed = NostrConnectSigner::parse_bunker_uri(&uri).unwrap();
  assert_eq!(parsed.remote, remote);
  assert_eq!(parsed.relays, provider.relays());
  assert_eq!(parsed.bunker_secret.as_deref(), Some(secret));
  let pair_key = PrivateKeySigner::new();
  let saved = provider.get_nbunksec(Some(pair_key.clone())).await.unwrap();
  let session = NostrConnectSigner::parse_nbunksec(&saved).unwrap();
  assert_eq!(session.client_key, pair_key.secret_key_hex());
  assert_eq!(session.bunker_secret, parsed.bunker_secret);
  assert_eq!(session.remote, remote);
  assert_ne!(
    parse_nbunksec(&provider.get_nbunksec(None).await.unwrap()).unwrap(),
    session
  );
  assert!(hub.subscriptions.lock().is_empty());
  provider.start().await.unwrap();
  provider.start().await.unwrap();
  assert!(provider.listening());
  assert_eq!(
    *hub.subscriptions.lock(),
    vec![(relays(), vec![filter(&remote, None)])]
  );
  let mut waiting = Box::pin(provider.wait_for_client());
  assert!(futures_util::poll!(&mut waiting).is_pending());
  let metadata = NostrConnectAppMetadata {
    name: Some("Client".into()),
    url: Some("https://client.test".into()),
    ..Default::default()
  };
  let opts = NostrConnectSignerOptions {
    signer: Some(pair_key.clone()),
    metadata: Some(metadata.clone()),
    ..Default::default()
  };
  let permissions = NostrConnectSigner::build_signing_permissions(&[1, 2]);
  let client = NostrConnectSigner::from_bunker_uri(&uri, hub.clone(), opts, &permissions)
    .await
    .unwrap();
  assert_eq!(waiting.await.unwrap(), pair_key.public_key());
  assert_eq!(
    provider.wait_for_client().await.unwrap(),
    pair_key.public_key()
  );
  assert_eq!(provider.client(), Some(pair_key.public_key()));
  assert_eq!(client.remote(), Some(remote.clone()));
  assert_eq!(client.metadata(), Some(&metadata));
  assert_eq!(client.timeout(), Duration::from_secs(60));
  assert!(!client.auto_switch_relays());
  assert!(client.listening() && client.is_connected());
  assert_eq!(client.bunker_secret().as_deref(), Some(secret));
  assert_eq!(client.get_nbunksec().unwrap(), saved);
  assert_eq!(client.session().unwrap(), session);
  assert_eq!(
    NostrConnectSigner::create_nbunksec(&session).unwrap(),
    saved
  );
  let connect = hub.published.lock()[0].clone();
  let payload = plaintext(provider.signer(), &connect).await.unwrap();
  let connect: NostrConnectRequest = serde_json::from_str(&payload).unwrap();
  assert_eq!(connect.method, Method::Connect);
  assert_eq!(
    connect.params,
    [
      remote.as_str(),
      secret,
      "get_public_key,sign_event:1,sign_event:2",
      r#"{"name":"Client","url":"https://client.test"}"#
    ]
  );
  let subscriptions = hub.subscriptions.lock().clone();
  assert_eq!(
    subscriptions[1],
    (relays(), vec![filter(&client.client_pubkey(), None)])
  );
  assert_eq!(
    subscriptions[2],
    (
      relays(),
      vec![filter(&remote, Some(client.client_pubkey()))]
    )
  );
  assert!(client.get_known_public_key().is_none());
  assert_eq!(client.get_public_key().await.unwrap(), user.public_key());
  let count = hub.published.lock().len();
  assert_eq!(client.get_public_key().await.unwrap(), user.public_key());
  assert_eq!(client.get_known_public_key(), Some(user.public_key()));
  assert_eq!(hub.published.lock().len(), count);
  assert_eq!(client.ping().await.unwrap(), "pong");
  let signed = client.sign_event(template()).await.unwrap();
  assert_eq!(signed.pubkey, user.public_key());
  assert_eq!(signed.content, template().content);
  assert!(client.verify_event(&signed) && provider.verify_event(&signed));
  assert!((NostrConnectSigner::DEFAULT_VERIFY_EVENT)(&signed));
  assert!((NostrConnectProvider::DEFAULT_VERIFY_EVENT)(&signed));
  check_encryption(&client).await;
  assert_eq!(client.switch_relays().await.unwrap(), None);
  assert_eq!(client.relays(), relays());
  client.close().await;
  assert!(!client.listening() && !client.is_connected());
  let count = hub.published.lock().len();
  let resumed = NostrConnectSigner::from_nbunksec(&saved, hub.clone(), Default::default())
    .await
    .unwrap();
  assert_eq!(count, hub.published.lock().len());
  assert!(resumed.listening() && resumed.is_connected());
  assert_eq!(resumed.client_pubkey(), pair_key.public_key());
  assert_eq!(resumed.ping().await.unwrap(), "pong");
  assert_eq!(hub.published.lock().len(), count + 2);
  resumed.close().await;
  resumed.logout(None).await;
  assert!(!resumed.listening() && !provider.connected());
  assert_eq!(provider.last_error(), None);
  provider.stop().await;
  assert!(!provider.listening());
}

#[tokio::test(start_paused = true)]
async fn nostrconnect_pairing_requires_the_proof_then_reuses_the_existing_identity_after_close() {
  let hub = Hub::new();
  let opts = NostrConnectSignerOptions {
    secret: Some("deprecated".into()),
    metadata: Some(NostrConnectAppMetadata {
      permissions: Some(vec!["ping".into()]),
      ..Default::default()
    }),
    ..signer_options()
  };
  let client = NostrConnectSigner::new(hub.clone(), opts).unwrap();
  assert_eq!(client.connect_secret(), "deprecated");
  assert_eq!(client.set_secret(""), Err(SignerError::InvalidData));
  client.set_secret("test-secret").unwrap();
  assert_eq!(client.secret(), "test-secret");
  assert_eq!(client.get_nbunksec(), Err(SignerError::Unavailable));
  assert_eq!(
    client.require_connection().await,
    Err(SignerError::Unavailable)
  );
  let uri = client.get_nostr_connect_uri().unwrap();
  let mut parsed = parse_nostr_connect_uri(&uri).unwrap();
  assert_eq!(parsed.client, client.client_pubkey());
  assert_eq!(parsed.metadata.as_ref(), client.metadata());
  assert!(
    parse_nostr_connect_uri(&client.get_nostr_connect_uri_with_metadata(None).unwrap())
      .unwrap()
      .metadata
      .is_none()
  );
  let provider = NostrConnectProvider::new(
    hub.clone(),
    Arc::new(PrivateKeySigner::new()),
    provider_options(),
  )
  .unwrap();
  let remote = provider.signer().get_public_key().await.unwrap();
  let mut waiting = Box::pin(client.wait_for_signer());
  assert!(futures_util::poll!(&mut waiting).is_pending());
  assert!(client.listening());
  let other = PrivateKeySigner::new();
  for result in [json!("ack"), json!("bad secret"), json!(null), json!(false)] {
    response(&client, &other, "unrelated", result, None).await;
  }
  response(
    &client,
    &other,
    "denied",
    json!("test-secret"),
    Some("error"),
  )
  .await;
  assert!(client.remote().is_none());
  assert!(futures_util::poll!(&mut waiting).is_pending());
  parsed.connect_secret.clear();
  assert_eq!(
    provider.handle_nostr_connect_uri(&parsed).await,
    Err(SignerError::InvalidData)
  );
  provider.start_from_uri(&uri).await.unwrap();
  waiting.await.unwrap();
  assert_eq!(
    provider.start_from_uri(&uri).await,
    Err(SignerError::Rejected)
  );
  assert_eq!(provider.bunker_secret(), Some(client.connect_secret()));
  assert_eq!(client.remote(), Some(remote));
  assert!(client.is_connected());
  client.wait_for_signer().await.unwrap();
  assert_eq!(client.ping().await.unwrap(), "pong");
  client.close().await;
  assert_eq!(client.ping().await.unwrap(), "pong");
  assert!(client.is_connected());
  client.logout(Some(Duration::from_secs(2))).await;
  assert!(!client.is_connected() && !client.listening());
  assert!(!provider.connected());
  provider.stop().await;
}

mod provider_tests;
mod readiness;
mod rpc;
