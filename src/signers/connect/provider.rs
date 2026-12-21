use std::{num::NonZeroUsize, sync::Arc};

use async_trait::async_trait;
use lru::LruCache;
use parking_lot::Mutex;

use tokio::sync::{OnceCell, watch};

use super::{Binding, Listener, NOSTR_CONNECT_KIND, Peer, envelope, filter, plaintext, random_id};
use crate::signers::{
  BunkerUri, ConnectRequestParams as Params, ConnectResponseResults as Reply, EventVerifier,
  Nbunksec, NostrConnectErrorResponse, NostrConnectMethod as Method, NostrConnectRequest,
  NostrConnectResponse, NostrConnectUri, NostrPool, NostrSubscription, PrivateKeySigner, Signer,
  SignerError, create_bunker_uri, create_nbunksec, helpers::validate_relays, is_nip04,
  parse_nostr_connect_uri, public_key, verify_event,
};
use crate::{Event, factory::EventTemplate};

/// An explicit authorization callback can approve clients without a bunker
/// secret. A connection is never granted to an arbitrary first network peer.
#[async_trait]
pub trait ProviderAuthorization: Send + Sync {
  async fn on_connect(&self, client: &str, permissions: &[String]) -> bool;

  async fn on_sign_event(&self, _draft: &EventTemplate, _client: &str) -> bool {
    true
  }

  async fn on_cipher(&self, _method: Method, _key: &str, _input: &str, _client: &str) -> bool {
    true
  }

  async fn on_switch_relays(&self, _client: &str) -> Option<Vec<String>> {
    None
  }

  async fn on_logout(&self, _client: &str) {}

  fn on_client_connect(&self, _client: &str) {}

  fn on_client_disconnect(&self, _client: &str) {}
}

#[derive(Clone)]
pub struct NostrConnectProviderOptions {
  pub relays: Vec<String>,
  pub signer: Option<Arc<dyn Signer>>,
  pub bunker_secret: Option<String>,
  pub secret: Option<String>,
  pub authorization: Option<Arc<dyn ProviderAuthorization>>,
  pub verify_event: EventVerifier,
}

impl Default for NostrConnectProviderOptions {
  fn default() -> Self {
    Self {
      relays: Vec::new(),
      signer: None,
      bunker_secret: None,
      secret: None,
      authorization: None,
      verify_event: Arc::new(verify_event),
    }
  }
}

struct History {
  seen: LruCache<String, u64>,
  seen_until: u64,
}

impl History {
  fn new() -> Self {
    let capacity =
      NonZeroUsize::new(NostrConnectProvider::MAX_SEEN).expect("positive replay capacity");
    Self {
      seen: LruCache::new(capacity),
      seen_until: 0,
    }
  }

  fn record(&mut self, id: &str, created_at: u64) -> bool {
    if created_at <= self.seen_until || self.seen.contains(id) {
      return false;
    }
    if let Some((_, timestamp)) = self.seen.push(id.to_owned(), created_at) {
      self.seen_until = self.seen_until.max(timestamp);
    }
    true
  }
}

struct Provider {
  pool: Arc<dyn NostrPool>,
  upstream: Arc<dyn Signer>,
  identity: Arc<dyn Signer>,
  key: OnceCell<String>,
  relays: Vec<String>,
  verifier: Mutex<EventVerifier>,
  auth: Option<Arc<dyn ProviderAuthorization>>,
  secret: Mutex<Option<String>>,
  client: watch::Sender<Result<Option<String>, SignerError>>,
  history: Mutex<History>,
  binding: Binding,
  process: tokio::sync::Mutex<()>,
  last_error: Mutex<Option<SignerError>>,
}

impl Provider {
  fn verify_event(&self, event: &Event) -> bool {
    let verify = self.verifier.lock().clone();
    verify(event)
  }

  async fn key(&self) -> Result<&str, SignerError> {
    self
      .key
      .get_or_try_init(|| async {
        Ok::<_, SignerError>(public_key(&self.identity.get_public_key().await?)?.to_hex())
      })
      .await
      .map(String::as_str)
  }

  fn client(&self) -> Option<String> {
    self.client.borrow().clone().ok().flatten()
  }

  fn subscribe_for(&self, author: Option<String>) -> Result<NostrSubscription, SignerError> {
    let key = self.key.get().ok_or(SignerError::Unavailable)?;
    self.pool.subscription(&self.relays, &[filter(key, author)])
  }

  async fn connect(
    &self,
    client: &str,
    target: &str,
    secret: &str,
    permissions: &[String],
    manual: bool,
  ) -> Result<Reply, SignerError> {
    if target != self.key().await? {
      return Err(SignerError::Mismatch);
    }
    let current = self.client();
    if current.is_none() {
      match self.secret.lock().as_deref() {
        Some(expected) if expected != secret => return Err(SignerError::Rejected),
        None if !manual && self.auth.is_none() => return Err(SignerError::Rejected),
        _ => {}
      }
    }
    if let Some(auth) = &self.auth
      && !auth.on_connect(client, permissions).await
    {
      return Err(SignerError::Rejected);
    }
    if current.is_none() {
      let stream = self.subscribe_for(Some(client.into()))?;
      self.binding.replace(stream);
      if !secret.is_empty() {
        self.secret.lock().get_or_insert_with(|| secret.to_owned());
      }
      let _ = self.client.send_replace(Ok(Some(client.into())));
    }
    if let Some(auth) = &self.auth {
      auth.on_client_connect(client);
    }
    Ok(Reply::Text(if secret.is_empty() {
      "ack".into()
    } else {
      secret.into()
    }))
  }

  async fn request(
    &self,
    client: &str,
    request: &NostrConnectRequest,
    manual: bool,
  ) -> Result<Reply, SignerError> {
    let answer = match request.parameters()? {
      Params::Connect {
        remote,
        secret,
        permissions,
        ..
      } => {
        let permissions = permissions
          .filter(|s| !s.is_empty())
          .map(|s| s.split(',').map(String::from).collect::<Vec<_>>())
          .unwrap_or_default();
        return self
          .connect(
            client,
            remote,
            secret.unwrap_or_default(),
            &permissions,
            manual,
          )
          .await;
      }
      Params::GetPublicKey => self.upstream.get_public_key().await?,
      Params::Ping => "pong".into(),
      Params::Logout => "ack".into(),
      Params::SwitchRelays => {
        let relays = match &self.auth {
          Some(auth) => auth.on_switch_relays(client).await,
          None => None,
        };
        return Ok(Reply::Relays(relays));
      }
      Params::SignEvent(json) => {
        let draft: EventTemplate = serde_json::from_str(json)?;
        if let Some(auth) = &self.auth
          && !auth.on_sign_event(&draft, client).await
        {
          return Err(SignerError::Rejected);
        }
        return serde_json::to_string(&self.upstream.sign_event(draft).await?)
          .map(Reply::Text)
          .map_err(Into::into);
      }
      Params::CreateAccount { .. } => return Err(SignerError::Unsupported),
      Params::Cipher { method, key, input } => {
        if let Some(auth) = &self.auth
          && !auth.on_cipher(method, key, input, client).await
        {
          return Err(SignerError::Rejected);
        }
        match method {
          Method::Nip04Encrypt => self.upstream.nip04_encrypt(key, input).await?,
          Method::Nip04Decrypt => self.upstream.nip04_decrypt(key, input).await?,
          Method::Nip44Encrypt => self.upstream.nip44_encrypt(key, input).await?,
          _ => self.upstream.nip44_decrypt(key, input).await?,
        }
      }
    };
    Ok(Reply::Text(answer))
  }

  async fn respond(
    &self,
    client: &str,
    id: String,
    result: Result<Reply, SignerError>,
    legacy: bool,
  ) -> Result<(), SignerError> {
    let response = match result {
      Ok(value) => NostrConnectResponse {
        id,
        result: value.into(),
        error: None,
      },
      Err(reason) => NostrConnectErrorResponse {
        id,
        result: String::new(),
        error: reason.to_string(),
      }
      .into(),
    };
    let event = envelope(self.identity.as_ref(), client, &response, legacy).await?;
    self.pool.publish(&self.relays, event).await
  }

  fn disconnect(&self, next: Result<Option<String>, SignerError>) {
    if let Ok(Some(client)) = self.client.send_replace(next)
      && let Some(auth) = &self.auth
    {
      auth.on_client_disconnect(&client);
    }
  }

  async fn logout(&self, client: &str) -> Result<(), SignerError> {
    if let Some(auth) = &self.auth {
      auth.on_logout(client).await;
    }
    self.disconnect(Ok(None));
    // Keep the replay window so a relay can't restart a logged-out session.
    self.binding.replace(self.subscribe_for(None)?);
    Ok(())
  }
}

#[async_trait]
impl Peer for Provider {
  fn binding(&self) -> &Binding {
    &self.binding
  }

  fn subscription(&self) -> Result<NostrSubscription, SignerError> {
    self.subscribe_for(self.client())
  }

  async fn receive(&self, event: &Event) -> Result<(), SignerError> {
    if event.kind != NOSTR_CONNECT_KIND
      || !self.verify_event(event)
      || !event.has_tag_value("p", self.key().await?)
    {
      return Ok(());
    }
    let _serial = self.process.lock().await;
    let author = &event.pubkey;
    let client = self.client();
    if client.as_ref().is_some_and(|existing| existing != author) {
      return Ok(());
    }
    let Ok(payload) = plaintext(self.identity.as_ref(), event).await else {
      return Ok(());
    };
    let Ok(request) = serde_json::from_str::<NostrConnectRequest>(&payload) else {
      return Ok(());
    };
    if client.is_none() && request.method != Method::Connect {
      return Ok(());
    }
    if !self.history.lock().record(&event.id, event.created_at) {
      return Ok(());
    }
    let result = self.request(author, &request, false).await;
    let logout = result.is_ok() && request.method == Method::Logout;
    let published = self
      .respond(author, request.id, result, is_nip04(&event.content))
      .await;
    // The local revocation stands even when the acknowledgement cannot be sent.
    if logout {
      self.logout(author).await?;
    }
    published
  }

  fn failed(&self, error: SignerError) {
    *self.last_error.lock() = Some(error);
  }
}

/// One NIP-46 provider session with a distinct communication identity.
pub struct NostrConnectProvider {
  inner: Arc<Provider>,
  listener: Listener,
}

impl NostrConnectProvider {
  pub const MAX_SEEN: usize = 1000;
  pub const DEFAULT_VERIFY_EVENT: fn(&Event) -> bool = verify_event;

  pub fn new(
    pool: Arc<dyn NostrPool>,
    upstream: Arc<dyn Signer>,
    options: NostrConnectProviderOptions,
  ) -> Result<Self, SignerError> {
    validate_relays(&options.relays)?;
    let identity = options
      .signer
      .unwrap_or_else(|| Arc::new(PrivateKeySigner::new()));
    Ok(Self {
      inner: Arc::new(Provider {
        pool,
        upstream,
        identity,
        key: OnceCell::new(),
        relays: options.relays,
        auth: options.authorization,
        verifier: Mutex::new(options.verify_event),
        secret: Mutex::new(
          options
            .bunker_secret
            .or(options.secret)
            .filter(|value| !value.is_empty()),
        ),
        client: watch::Sender::new(Ok(None)),
        history: Mutex::new(History::new()),
        binding: Binding::default(),
        process: tokio::sync::Mutex::new(()),
        last_error: Mutex::new(None),
      }),
      listener: Listener::default(),
    })
  }

  pub fn upstream(&self) -> &dyn Signer {
    self.inner.upstream.as_ref()
  }
  pub fn signer(&self) -> &dyn Signer {
    self.inner.identity.as_ref()
  }
  pub fn relays(&self) -> &[String] {
    &self.inner.relays
  }
  pub fn bunker_secret(&self) -> Option<String> {
    self.inner.secret.lock().clone()
  }
  pub fn secret(&self) -> Option<String> {
    self.bunker_secret()
  }
  pub fn set_secret(&self, value: Option<String>) {
    *self.inner.secret.lock() = value.filter(|v| !v.is_empty());
  }
  pub fn set_verify_event(&self, verify: EventVerifier) {
    *self.inner.verifier.lock() = verify;
  }
  pub fn verify_event(&self, event: &Event) -> bool {
    self.inner.verify_event(event)
  }

  pub fn client(&self) -> Option<String> {
    self.inner.client()
  }
  pub fn connected(&self) -> bool {
    self.client().is_some()
  }
  pub fn listening(&self) -> bool {
    self.listener.listening()
  }
  pub fn last_error(&self) -> Option<SignerError> {
    *self.inner.last_error.lock()
  }

  pub async fn get_bunker_uri(&self) -> Result<String, SignerError> {
    create_bunker_uri(&BunkerUri {
      remote: self.inner.key().await?.to_owned(),
      relays: self.relays().to_vec(),
      bunker_secret: self.bunker_secret(),
    })
  }

  pub async fn get_nbunksec(
    &self,
    client: Option<PrivateKeySigner>,
  ) -> Result<String, SignerError> {
    create_nbunksec(&Nbunksec {
      remote: self.inner.key().await?.to_owned(),
      client_key: client.unwrap_or_default().secret_key_hex(),
      relays: self.relays().to_vec(),
      bunker_secret: self.bunker_secret(),
    })
  }

  pub async fn start(&self) -> Result<(), SignerError> {
    self.inner.key().await?;
    if self.inner.client.borrow().is_err() {
      let _ = self.inner.client.send_replace(Ok(None));
    }
    self.listener.open(self.inner.clone())
  }

  async fn activate(&self) -> Result<(), SignerError> {
    self.start().await.inspect_err(|_| self.reset())
  }

  pub async fn start_from_uri(&self, uri: &str) -> Result<(), SignerError> {
    self
      .handle_nostr_connect_uri(&parse_nostr_connect_uri(uri)?)
      .await
  }

  pub async fn handle_nostr_connect_uri(&self, uri: &NostrConnectUri) -> Result<(), SignerError> {
    public_key(&uri.client)?;
    if uri.connect_secret.is_empty() {
      return Err(SignerError::InvalidData);
    }
    let _serial = self.inner.process.lock().await;
    if self.connected() {
      return Err(SignerError::Rejected);
    }
    let permissions = uri
      .metadata
      .as_ref()
      .and_then(|m| m.permissions.as_deref())
      .unwrap_or_default();
    let ack = self
      .inner
      .connect(
        &uri.client,
        self.inner.key().await?,
        &uri.connect_secret,
        permissions,
        true,
      )
      .await?;
    self.activate().await?;
    self
      .inner
      .respond(&uri.client, random_id(), Ok(ack), false)
      .await
  }

  // Approval applies only to this signed, addressed connect request. Starting
  // a general listener never confers approval on its first remote sender.
  pub async fn approve_connect_event(&self, event: &Event) -> Result<(), SignerError> {
    if event.kind != NOSTR_CONNECT_KIND
      || !self.verify_event(event)
      || !event.has_tag_value("p", self.inner.key().await?)
    {
      return Err(SignerError::InvalidEvent);
    }
    let payload = plaintext(self.signer(), event).await?;
    let request: NostrConnectRequest = serde_json::from_str(&payload)?;
    let _serial = self.inner.process.lock().await;
    if request.method != Method::Connect
      || self.connected()
      || !self
        .inner
        .history
        .lock()
        .record(&event.id, event.created_at)
    {
      return Err(SignerError::Rejected);
    }
    let ack = self.inner.request(&event.pubkey, &request, true).await?;
    self.activate().await?;
    self
      .inner
      .respond(&event.pubkey, request.id, Ok(ack), is_nip04(&event.content))
      .await
  }

  pub async fn handle_event(&self, event: &Event) -> Result<(), SignerError> {
    self.inner.receive(event).await
  }

  pub async fn wait_for_client(&self) -> Result<String, SignerError> {
    if let Some(client) = self.client() {
      return Ok(client);
    }
    self.start().await?;
    let mut state = self.inner.client.subscribe();
    let _guard = Waiting(self);
    let result = state
      .wait_for(|v| !matches!(v, Ok(None)))
      .await
      .map(|status| status.clone())
      .unwrap_or(Err(SignerError::Aborted));
    result?.ok_or(SignerError::Aborted)
  }

  fn reset(&self) {
    self.inner.disconnect(Err(SignerError::Aborted));
    self.inner.binding.stream.lock().take();
    *self.inner.history.lock() = History::new();
  }

  pub async fn stop(&self) {
    if let Some(handle) = self.listener.abort() {
      let _ = handle.await;
    }
    self.reset();
  }
}

struct Waiting<'a>(&'a NostrConnectProvider);

impl Drop for Waiting<'_> {
  fn drop(&mut self) {
    if !self.0.connected() && self.0.inner.client.receiver_count() <= 1 {
      self.0.listener.abort();
      self.0.reset();
    }
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn eviction_retains_a_monotonic_replay_cutoff() {
    let mut history = History::new();
    assert!(history.record("first", 10));
    assert!(!history.record("first", 11));
    for n in 0..NostrConnectProvider::MAX_SEEN {
      assert!(history.record(&n.to_string(), 9));
    }
    assert_eq!(history.seen.len(), NostrConnectProvider::MAX_SEEN);
    assert!(!history.seen.contains("first"));
    assert!(!history.record("first", 10));
    assert!(!history.record("new but older", 1));
    assert!(history.record("new", 11));
    assert_eq!(history.seen_until, 10);
  }
}

#[cfg(test)]
mod unavailable {
  use super::super::tests::Hub;
  use super::*;
  use crate::signers::PasswordSigner;

  #[tokio::test]
  async fn a_provider_needs_the_local_identity_before_subscribing_or_accepting_a_client() {
    let provider = NostrConnectProvider::new(
      Hub::new(),
      Arc::new(PrivateKeySigner::new()),
      NostrConnectProviderOptions {
        relays: vec!["wss://relay.example".into()],
        signer: Some(Arc::new(PasswordSigner::new())),
        ..Default::default()
      },
    )
    .unwrap();
    assert_eq!(
      provider.inner.subscribe_for(None).err(),
      Some(SignerError::Unavailable)
    );
    assert_eq!(
      provider
        .inner
        .connect("client", "target", "", &[], false)
        .await
        .err(),
      Some(SignerError::Locked)
    );
  }
}
