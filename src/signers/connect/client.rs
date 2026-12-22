use std::{collections::HashMap, sync::Arc, time::Duration};

use async_trait::async_trait;
use futures_util::future::BoxFuture;
use parking_lot::Mutex;
use serde_json::Value;
use tokio::sync::{mpsc, watch};
use tokio::time::{Instant, timeout_at};
use tokio_util::task::AbortOnDropHandle;

use super::{Binding, Listener, NOSTR_CONNECT_KIND, Peer, envelope, filter, plaintext, random_id};
use crate::signers::{
  EventVerifier, Nbunksec, NostrConnectAppMetadata, NostrConnectMethod as Method,
  NostrConnectRequest, NostrConnectResponse, NostrConnectUri, NostrPool, NostrSubscription,
  PrivateKeySigner, Signer, SignerError, create_connect_metadata, create_nbunksec,
  create_nostr_connect_uri, helpers::validate_relays, host::check_signed, is_error_response,
  parse_bunker_uri, parse_nbunksec, public_key, verify_event,
};
use crate::{
  Event, applesauce_log,
  factory::EventTemplate,
  logger::{Logger, logger},
};

pub type AuthHandler =
  Arc<dyn Fn(String) -> BoxFuture<'static, Result<(), SignerError>> + Send + Sync>;

#[derive(Clone, Copy, Default)]
pub struct NostrConnectLogoutOptions {
  pub timeout: Option<Duration>,
}

impl From<Option<Duration>> for NostrConnectLogoutOptions {
  fn from(timeout: Option<Duration>) -> Self {
    Self { timeout }
  }
}

#[derive(Clone)]
pub struct NostrConnectSignerOptions {
  pub signer: Option<PrivateKeySigner>,
  pub relays: Vec<String>,
  pub pubkey: Option<String>,
  pub remote: Option<String>,
  pub bunker_secret: Option<String>,
  pub connect_secret: Option<String>,
  pub secret: Option<String>,
  pub metadata: Option<NostrConnectAppMetadata>,
  pub verify_event: EventVerifier,
  pub timeout: Duration,
  pub max_pending: usize,
  pub auto_switch_relays: bool,
  pub on_auth: Option<AuthHandler>,
  pub logger: Logger,
}

impl Default for NostrConnectSignerOptions {
  fn default() -> Self {
    Self {
      signer: None,
      relays: vec![],
      pubkey: None,
      remote: None,
      bunker_secret: None,
      connect_secret: None,
      secret: None,
      metadata: None,
      verify_event: Arc::new(verify_event),
      timeout: Duration::from_secs(60),
      max_pending: 64,
      auto_switch_relays: false,
      on_auth: None,
      logger: logger().clone(),
    }
  }
}

// Keep protocol data out of the logger even when its sink is user supplied.
fn request_summary(method: Method) -> String {
  let safe = matches!(
    method,
    Method::GetPublicKey | Method::Ping | Method::SwitchRelays | Method::Logout
  );
  let name = serde_json::json!(method);
  let params = if safe { "[]" } else { "[redacted]" };
  format!("({}) {params}", name.as_str().unwrap_or_default())
}

fn auth_location(value: &str) -> String {
  let Ok(url) = url::Url::parse(value) else {
    return "[invalid-auth-url]".into();
  };
  if !matches!(url.scheme(), "http" | "https") {
    return "[invalid-auth-url]".into();
  }
  let query = if url.query().is_some() {
    "?[redacted]"
  } else {
    ""
  };
  let fragment = if url.fragment().is_some() {
    "#[redacted]"
  } else {
    ""
  };
  format!(
    "{}{}{query}{fragment}",
    url.origin().ascii_serialization(),
    url.path()
  )
}

fn relay_locations(relays: &[String]) -> String {
  let addresses = relays
    .iter()
    .map(|s| s.split(['?', '#']).next().unwrap_or_default())
    .collect::<Vec<_>>();
  serde_json::json!(addresses).to_string()
}

enum Reply {
  Auth(String),
  Done(Result<Value, SignerError>),
}

struct Pending {
  sender: mpsc::Sender<Reply>,
  challenged: bool,
}

struct Session {
  relays: Vec<String>,
  remote: Option<String>,
  pubkey: Option<String>,
  bunker_secret: Option<String>,
  pending: HashMap<String, Pending>,
}

struct Client {
  pool: Arc<dyn NostrPool>,
  signer: PrivateKeySigner,
  session: Mutex<Session>,
  connected: watch::Sender<Result<bool, SignerError>>,
  connect_secret: Mutex<String>,
  timeout: Duration,
  max_pending: usize,
  auto_switch_relays: bool,
  on_auth: Option<AuthHandler>,
  metadata: Option<NostrConnectAppMetadata>,
  verifier: Mutex<EventVerifier>,
  logger: Logger,
}

impl Client {
  fn verifier(&self) -> EventVerifier {
    self.verifier.lock().clone()
  }

  fn pinned_remote(&self) -> Result<String, SignerError> {
    let mut session = self.session.lock();
    if session.remote.is_none() {
      session.remote = session.pubkey.clone();
    }
    session.remote.clone().ok_or(SignerError::Unavailable)
  }

  async fn rpc(
    &self,
    binding: &Binding,
    method: Method,
    params: Vec<String>,
  ) -> Result<Value, SignerError> {
    let target = self.pinned_remote()?;
    let id = random_id();
    let request = NostrConnectRequest {
      id: id.clone(),
      method,
      params,
    };
    let event = envelope(&self.signer, &target, &request, false).await?;
    let mut deadline = self.deadline();
    timed(deadline, binding.run(binding.wait_ready())).await?;
    let (sender, mut replies) = mpsc::channel(2);
    let relays = {
      let mut state = self.session.lock();
      if state.pending.len() >= self.max_pending || state.pending.contains_key(&id) {
        return Err(SignerError::QueueFull);
      }
      state.pending.insert(
        id.clone(),
        Pending {
          sender,
          challenged: false,
        },
      );
      state.relays.clone()
    };
    let _guard = PendingGuard { client: self, id };
    let cancel = &binding.cancel;
    applesauce_log!(self.logger, "Sending", &request_summary(method));
    let publish = self.pool.publish(&relays, event);
    let mut publish = Some(publish);
    let mut result = None;
    loop {
      let next = async {
        tokio::select! {
          biased;
          _ = cancel.cancelled() => return Err(SignerError::Aborted),
          response = async { publish.as_mut().expect("pending publish").await }, if publish.is_some() => {
            response?;
            publish = None;
          }
          reply = replies.recv(), if result.is_none() => match reply.ok_or(SignerError::Aborted)? {
            Reply::Done(value) => { result = Some(value?); }
            Reply::Auth(url) => return Ok(Some(url)),
          }
        }
        Ok::<_, SignerError>(None)
      };
      let auth = timed(deadline, next).await?;
      if let Some(url) = auth {
        applesauce_log!(self.logger, "Got auth_url", &auth_location(&url));
        deadline = self.deadline();
        if let Some(callback) = &self.on_auth {
          tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(SignerError::Aborted),
            result = timed(deadline, callback(url)) => result?,
          };
        }
      }
      if publish.is_none()
        && let Some(value) = result.take()
      {
        return Ok(value);
      }
    }
  }

  fn deadline(&self) -> Option<Instant> {
    let timeout = self.timeout;
    if timeout.is_zero() {
      None
    } else {
      Instant::now().checked_add(timeout)
    }
  }

  async fn switch_relays(&self, binding: &Binding) -> Result<Option<Vec<String>>, SignerError> {
    let response = self.rpc(binding, Method::SwitchRelays, vec![]).await?;
    let value = match response {
      Value::String(json) => serde_json::from_str(&json).unwrap_or(Value::Null),
      value => value,
    };
    let Some(array) = value.as_array() else {
      return Ok(None);
    };
    let relays: Vec<String> = array
      .iter()
      .filter_map(Value::as_str)
      .map(String::from)
      .collect();
    if !relays.is_empty() {
      validate_relays(&relays)?;
      let stream = binding.run(self.subscription_for(&relays)).await?;
      {
        let mut session = self.session.lock();
        binding.replace(stream)?;
        session.relays = relays.clone();
      }
      applesauce_log!(self.logger, "Switching relays", &relay_locations(&relays));
    }
    Ok(Some(relays))
  }

  fn fail_pending(&self, error: SignerError) {
    for (_, request) in self.session.lock().pending.drain() {
      // A request receives at most one challenge and one terminal result.
      let _ = request.sender.try_send(Reply::Done(Err(error)));
    }
  }

  async fn subscription_for(&self, relays: &[String]) -> Result<NostrSubscription, SignerError> {
    let filters = [filter(&self.signer.public_key(), None)];
    timed(self.deadline(), self.pool.subscribe(relays, &filters)).await
  }

  fn route(&self, author: &str, response: NostrConnectResponse) {
    let mut session = self.session.lock();
    if session.remote.is_none() {
      // "ack" is sufficient only for a request addressed to a pinned bunker.
      if !is_error_response(&response) && response.result == *self.connect_secret.lock() {
        session.remote = Some(author.to_owned());
        let _ = self.connected.send_replace(Ok(true));
      }
      return;
    }
    if session.remote.as_deref() != Some(author) {
      return;
    }
    if is_error_response(&response) && response.result == "auth_url" {
      if let Some(request) = session.pending.get_mut(&response.id)
        && !request.challenged
      {
        request.challenged = true;
        let _ = request
          .sender
          .try_send(Reply::Auth(response.error.unwrap_or_default()));
      }
      return;
    }
    if let Some(request) = session.pending.remove(&response.id) {
      let result = if is_error_response(&response) {
        Err(SignerError::Rejected)
      } else {
        Ok(response.result)
      };
      let _ = request.sender.try_send(Reply::Done(result));
    }
  }
}

#[async_trait]
impl Peer for Client {
  async fn subscription(&self) -> Result<NostrSubscription, SignerError> {
    let relays = self.session.lock().relays.clone();
    self.subscription_for(&relays).await
  }

  async fn receive(&self, binding: &Binding, event: &Event) -> Result<(), SignerError> {
    if self
      .session
      .lock()
      .remote
      .as_ref()
      .is_some_and(|remote| remote != &event.pubkey)
      || event.kind != NOSTR_CONNECT_KIND
      || !(self.verifier())(event)
      || !event.has_tag_value("p", &self.signer.public_key())
    {
      return Ok(());
    }
    // A bad frame must not terminate unrelated requests.
    if let Ok(payload) = plaintext(&self.signer, event).await
      && let Ok(response) = serde_json::from_str::<NostrConnectResponse>(&payload)
      && !binding.cancel.is_cancelled()
    {
      self.route(&event.pubkey, response);
    }
    Ok(())
  }

  fn failed(&self, error: SignerError) {
    self.fail_pending(error);
    if self.session.lock().remote.is_none() {
      let _ = self.connected.send_replace(Err(error));
    }
  }
}

struct PendingGuard<'a> {
  client: &'a Client,
  id: String,
}

impl Drop for PendingGuard<'_> {
  fn drop(&mut self) {
    self.client.session.lock().pending.remove(&self.id);
  }
}

/// One NIP-46 client identity. Restoring a session resumes listening without
/// reusing the initial authorization secret.
pub struct NostrConnectSigner {
  client: Arc<Client>,
  listener: Listener,
  switching: Mutex<Option<AbortOnDropHandle<()>>>,
}

impl NostrConnectSigner {
  pub const DEFAULT_VERIFY_EVENT: fn(&Event) -> bool = verify_event;

  pub fn new(
    pool: Arc<dyn NostrPool>,
    mut options: NostrConnectSignerOptions,
  ) -> Result<Self, SignerError> {
    validate_relays(&options.relays)?;
    for value in options.remote.iter().chain(options.pubkey.iter()) {
      public_key(value)?;
    }
    if options.max_pending == 0 {
      return Err(SignerError::InvalidData);
    }
    let session = Session {
      relays: std::mem::take(&mut options.relays),
      remote: options.remote.take(),
      pubkey: options.pubkey.take(),
      bunker_secret: options.bunker_secret.take(),
      pending: HashMap::new(),
    };
    Ok(Self {
      client: Arc::new(Client {
        pool,
        signer: options.signer.take().unwrap_or_default(),
        session: Mutex::new(session),
        connected: watch::Sender::new(Ok(false)),
        connect_secret: Mutex::new(
          options
            .connect_secret
            .take()
            .filter(|s| !s.is_empty())
            .or_else(|| options.secret.take().filter(|s| !s.is_empty()))
            .unwrap_or_else(random_id),
        ),
        timeout: options.timeout,
        max_pending: options.max_pending,
        auto_switch_relays: options.auto_switch_relays,
        on_auth: options.on_auth,
        metadata: options.metadata,
        verifier: Mutex::new(options.verify_event),
        logger: options.logger.extend("NostrConnectSigner"),
      }),
      listener: Listener::default(),
      switching: Mutex::default(),
    })
  }

  pub fn signer(&self) -> &PrivateKeySigner {
    &self.client.signer
  }
  pub fn client_pubkey(&self) -> String {
    self.signer().public_key()
  }
  pub fn remote(&self) -> Option<String> {
    self.client.session.lock().remote.clone()
  }
  pub fn relays(&self) -> Vec<String> {
    self.client.session.lock().relays.clone()
  }
  pub fn bunker_secret(&self) -> Option<String> {
    self.client.session.lock().bunker_secret.clone()
  }
  pub fn connect_secret(&self) -> String {
    self.client.connect_secret.lock().clone()
  }
  pub fn secret(&self) -> String {
    self.connect_secret()
  }
  pub fn set_secret(&self, value: impl Into<String>) -> Result<(), SignerError> {
    let value = value.into();
    if value.is_empty() {
      return Err(SignerError::InvalidData);
    }
    *self.client.connect_secret.lock() = value;
    Ok(())
  }
  pub fn timeout(&self) -> Duration {
    self.client.timeout
  }
  pub fn auto_switch_relays(&self) -> bool {
    self.client.auto_switch_relays
  }
  pub fn set_verify_event(&self, verify: EventVerifier) {
    *self.client.verifier.lock() = verify;
  }
  pub fn verify_event(&self, event: &Event) -> bool {
    (self.client.verifier())(event)
  }
  pub fn build_signing_permissions(kinds: &[u64]) -> Vec<String> {
    crate::signers::build_signing_permissions(kinds)
  }
  pub fn parse_bunker_uri(uri: &str) -> Result<crate::signers::BunkerUri, SignerError> {
    parse_bunker_uri(uri)
  }
  pub fn parse_nbunksec(value: &str) -> Result<Nbunksec, SignerError> {
    parse_nbunksec(value)
  }
  pub fn create_nbunksec(data: &Nbunksec) -> Result<String, SignerError> {
    create_nbunksec(data)
  }

  pub fn listening(&self) -> bool {
    self.listener.listening()
  }
  pub fn is_connected(&self) -> bool {
    *self.client.connected.borrow() == Ok(true)
  }
  pub fn pending_requests(&self) -> usize {
    self.client.session.lock().pending.len()
  }
  pub fn metadata(&self) -> Option<&NostrConnectAppMetadata> {
    self.client.metadata.as_ref()
  }

  pub fn session(&self) -> Result<Nbunksec, SignerError> {
    let session = self.client.session.lock();
    Ok(Nbunksec {
      remote: session.remote.clone().ok_or(SignerError::Unavailable)?,
      client_key: self.signer().secret_key_hex(),
      relays: session.relays.clone(),
      bunker_secret: session.bunker_secret.clone(),
    })
  }

  pub fn get_nbunksec(&self) -> Result<String, SignerError> {
    create_nbunksec(&self.session()?)
  }

  pub fn get_nostr_connect_uri(&self) -> Result<String, SignerError> {
    self.get_nostr_connect_uri_with_metadata(self.metadata().cloned())
  }

  pub fn get_nostr_connect_uri_with_metadata(
    &self,
    metadata: Option<NostrConnectAppMetadata>,
  ) -> Result<String, SignerError> {
    create_nostr_connect_uri(&NostrConnectUri {
      client: self.client_pubkey(),
      relays: self.relays(),
      connect_secret: self.connect_secret(),
      metadata,
    })
  }

  pub async fn from_bunker_uri(
    uri: &str,
    pool: Arc<dyn NostrPool>,
    mut options: NostrConnectSignerOptions,
    permissions: &[String],
  ) -> Result<Self, SignerError> {
    let data = parse_bunker_uri(uri)?;
    options.remote = Some(data.remote);
    options.relays = data.relays;
    options.bunker_secret = data.bunker_secret;
    let client = Self::new(pool, options)?;
    client.connect(None, permissions).await?;
    Ok(client)
  }

  pub async fn from_nbunksec(
    encoded: &str,
    pool: Arc<dyn NostrPool>,
    mut options: NostrConnectSignerOptions,
  ) -> Result<Self, SignerError> {
    let session = parse_nbunksec(encoded)?;
    options.signer = Some(PrivateKeySigner::from_key(&session.client_key)?);
    options.remote = Some(session.remote);
    options.relays = session.relays;
    options.bunker_secret = session.bunker_secret;
    let client = Self::new(pool, options)?;
    client.require_connection().await?;
    Ok(client)
  }

  /// Waits for the pool to acquire the response subscription before returning.
  pub async fn open(&self) -> Result<(), SignerError> {
    self.open_binding().await.map(drop)
  }

  async fn open_binding(&self) -> Result<Arc<Binding>, SignerError> {
    let binding = self.listener.binding();
    if !self.listening() {
      self.client.connected.send_if_modified(|status| {
        if status.is_ok() {
          return false;
        }
        *status = Ok(false);
        true
      });
    }
    self.listener.open(self.client.clone(), &binding).await?;
    Ok(binding)
  }

  fn disconnect(&self, binding: &Binding) -> Option<tokio::task::JoinHandle<()>> {
    let retired = self.listener.abort(binding)?;
    self.switching.lock().take();
    let _ = self
      .client
      .connected
      .send_replace(Err(SignerError::Aborted));
    self.client.fail_pending(SignerError::Aborted);
    retired.task
  }

  /// Cancels pending startup, requests and relay switches. A later open starts a new listener.
  pub async fn close(&self) {
    self.close_binding(&self.listener.binding()).await;
  }

  async fn close_binding(&self, binding: &Binding) {
    if let Some(task) = self.disconnect(binding) {
      let _ = task.await;
    }
  }

  pub async fn handle_event(&self, event: &Event) -> Result<(), SignerError> {
    self.client.receive(&self.listener.binding(), event).await
  }

  pub async fn require_connection(&self) -> Result<(), SignerError> {
    self.connection().await.map(drop)
  }

  async fn connection(&self) -> Result<Arc<Binding>, SignerError> {
    if self.is_connected()
      && let Some(binding) = self.listener.active_binding()
    {
      return Ok(binding);
    }
    self.client.pinned_remote()?;
    let binding = self.open_binding().await?;
    let _ = self.client.connected.send_replace(Ok(true));
    Ok(binding)
  }

  pub async fn wait_for_signer(&self) -> Result<(), SignerError> {
    if self.is_connected() {
      return Ok(());
    }
    let binding = self.open_binding().await?;
    let mut state = self.client.connected.subscribe();
    let guard = PairingGuard(self, &binding);
    binding
      .run(async {
        state
          .wait_for(|v| !matches!(v, Ok(false)))
          .await
          .map(|status| *status)
          .unwrap_or(Err(SignerError::Aborted))
      })
      .await?;
    drop(guard);
    self.auto_switch(&binding);
    Ok(())
  }

  async fn text(
    &self,
    binding: &Binding,
    method: Method,
    params: Vec<String>,
  ) -> Result<String, SignerError> {
    self
      .client
      .rpc(binding, method, params)
      .await?
      .as_str()
      .map(String::from)
      .ok_or(SignerError::InvalidData)
  }

  pub async fn connect(
    &self,
    secret: Option<&str>,
    permissions: &[String],
  ) -> Result<String, SignerError> {
    let remote = self.client.pinned_remote()?;
    let binding = self.open_binding().await?;
    if let Some(secret) = secret {
      self.client.session.lock().bunker_secret = Some(secret.to_owned());
    }
    let mut params = vec![
      remote,
      self.bunker_secret().unwrap_or_default(),
      permissions.join(","),
    ];
    if let Some(metadata) = create_connect_metadata(self.metadata()) {
      params.push(metadata);
    }
    match self.text(&binding, Method::Connect, params).await {
      Ok(ack) => {
        let _ = self.client.connected.send_replace(Ok(true));
        self.auto_switch(&binding);
        Ok(ack)
      }
      Err(error) => {
        self.close_binding(&binding).await;
        Err(error)
      }
    }
  }

  pub async fn create_account(
    &self,
    username: &str,
    domain: &str,
    email: Option<&str>,
    permissions: &[String],
  ) -> Result<String, SignerError> {
    self.client.pinned_remote()?;
    let binding = self.open_binding().await?;
    let result = self
      .text(
        &binding,
        Method::CreateAccount,
        vec![
          username.into(),
          domain.into(),
          email.unwrap_or_default().into(),
          permissions.join(","),
        ],
      )
      .await;
    match result.and_then(|key| public_key(&key)) {
      Ok(key) => {
        self.client.session.lock().pubkey = Some(key.to_hex());
        let _ = self.client.connected.send_replace(Ok(true));
        Ok(key.to_hex())
      }
      Err(error) => {
        self.close_binding(&binding).await;
        Err(error)
      }
    }
  }

  pub async fn ping(&self) -> Result<String, SignerError> {
    let binding = self.connection().await?;
    self.text(&binding, Method::Ping, vec![]).await
  }

  fn auto_switch(&self, binding: &Arc<Binding>) {
    if !self.auto_switch_relays() {
      return;
    }
    let mut slot = self.switching.lock();
    if slot.as_ref().is_some_and(|task| !task.is_finished()) {
      return;
    }
    let client = self.client.clone();
    let binding = binding.clone();
    *slot = Some(AbortOnDropHandle::new(tokio::spawn(async move {
      // Switching is optional. A failed switch leaves the existing binding live.
      let _ = client.switch_relays(&binding).await;
    })));
  }

  pub async fn switch_relays(&self) -> Result<Option<Vec<String>>, SignerError> {
    let binding = self.connection().await?;
    self.client.switch_relays(&binding).await
  }

  pub async fn logout(&self, options: impl Into<NostrConnectLogoutOptions>) {
    let binding = self.listener.binding();
    let deadline = options
      .into()
      .timeout
      .filter(|d| !d.is_zero())
      .and_then(|d| Instant::now().checked_add(d));
    let _ = timed(deadline, async {
      self.require_connection().await?;
      self.client.rpc(&binding, Method::Logout, vec![]).await
    })
    .await;
    self.close_binding(&binding).await;
  }

  async fn cipher(&self, method: Method, key: &str, input: &str) -> Result<String, SignerError> {
    let binding = self.connection().await?;
    let text = self
      .text(&binding, method, vec![key.into(), input.into()])
      .await?;
    if matches!(method, Method::Nip04Decrypt | Method::Nip44Decrypt)
      && text.starts_with("[\"")
      && text.ends_with("\"]")
    {
      let [result]: [String; 1] = serde_json::from_str(&text)?;
      return Ok(result);
    }
    Ok(text)
  }
}

struct PairingGuard<'a>(&'a NostrConnectSigner, &'a Binding);

impl Drop for PairingGuard<'_> {
  fn drop(&mut self) {
    if !self.0.is_connected() && self.0.client.connected.receiver_count() <= 1 {
      self.0.disconnect(self.1);
    }
  }
}

async fn timed<T>(
  deadline: Option<Instant>,
  future: impl Future<Output = Result<T, SignerError>>,
) -> Result<T, SignerError> {
  match deadline {
    Some(deadline) => timeout_at(deadline, future)
      .await
      .or(Err(SignerError::Timeout))?,
    None => future.await,
  }
}

#[async_trait]
impl Signer for NostrConnectSigner {
  fn supports_nip04(&self) -> bool {
    true
  }
  fn supports_nip44(&self) -> bool {
    true
  }
  fn get_known_public_key(&self) -> Option<String> {
    self.client.session.lock().pubkey.clone()
  }

  async fn get_public_key(&self) -> Result<String, SignerError> {
    if let Some(pubkey) = self.get_known_public_key() {
      return Ok(pubkey);
    }
    let binding = self.connection().await?;
    let key = public_key(&self.text(&binding, Method::GetPublicKey, vec![]).await?)?.to_hex();
    applesauce_log!(self.client.logger, "Got public key", &key);
    let mut session = self.client.session.lock();
    if session
      .pubkey
      .as_ref()
      .is_some_and(|existing| existing != &key)
    {
      return Err(SignerError::Mismatch);
    }
    session.pubkey = Some(key.clone());
    Ok(key)
  }

  async fn sign_event(&self, template: EventTemplate) -> Result<Event, SignerError> {
    let binding = self.connection().await?;
    let json = self
      .text(
        &binding,
        Method::SignEvent,
        vec![serde_json::to_string(&template)?],
      )
      .await?;
    let event: Event = serde_json::from_str(&json)?;
    check_signed(
      &event,
      &template,
      self.get_known_public_key().as_deref(),
      &self.client.verifier(),
    )?;
    Ok(event)
  }

  async fn nip04_encrypt(&self, key: &str, plaintext: &str) -> Result<String, SignerError> {
    self.cipher(Method::Nip04Encrypt, key, plaintext).await
  }
  async fn nip04_decrypt(&self, key: &str, ciphertext: &str) -> Result<String, SignerError> {
    self.cipher(Method::Nip04Decrypt, key, ciphertext).await
  }
  async fn nip44_encrypt(&self, key: &str, plaintext: &str) -> Result<String, SignerError> {
    self.cipher(Method::Nip44Encrypt, key, plaintext).await
  }
  async fn nip44_decrypt(&self, key: &str, ciphertext: &str) -> Result<String, SignerError> {
    self.cipher(Method::Nip44Decrypt, key, ciphertext).await
  }
}

#[cfg(test)]
mod tests {
  use super::super::tests::Hub;
  use super::*;

  #[tokio::test(start_paused = true)]
  async fn a_late_pairing_response_cannot_rebind_the_peer_or_launch_another_switch() {
    let signer = NostrConnectSigner::new(
      Hub::new(),
      NostrConnectSignerOptions {
        auto_switch_relays: true,
        relays: vec!["wss://relay.example".into()],
        connect_secret: Some("proof".into()),
        ..Default::default()
      },
    )
    .unwrap();
    assert_eq!(
      signer
        .client
        .rpc(&signer.listener.binding(), Method::Ping, vec![])
        .await,
      Err(SignerError::Unavailable)
    );
    signer.open().await.unwrap();
    let first = PrivateKeySigner::new().public_key();
    let second = PrivateKeySigner::new().public_key();
    for author in [&first, &second] {
      // Both messages may have begun decryption before the first one was routed.
      signer.client.route(
        author,
        NostrConnectResponse {
          id: "test".into(),
          result: Value::String("proof".into()),
          error: None,
        },
      );
    }
    assert_eq!(signer.remote(), Some(first));
    let mut request = Box::pin(signer.ping());
    assert!(futures_util::poll!(&mut request).is_pending());
    // Simulate a reply worker disappearing before it delivers a terminal result.
    signer.client.session.lock().pending.clear();
    assert_eq!(request.await, Err(SignerError::Aborted));
    signer.auto_switch(&signer.listener.binding());
    signer.auto_switch(&signer.listener.binding());
    tokio::task::yield_now().await;
    assert_eq!(signer.pending_requests(), 1);
    signer.close().await;
    assert_eq!(signer.pending_requests(), 0);
  }
  #[test]
  fn non_web_auth_challenges_are_never_copied_into_diagnostics() {
    assert_eq!(auth_location("invalid"), "[invalid-auth-url]");
    assert_eq!(auth_location("data:text,secret"), "[invalid-auth-url]");
    assert_eq!(
      auth_location("https://example.test/ok"),
      "https://example.test/ok"
    );
  }
}
