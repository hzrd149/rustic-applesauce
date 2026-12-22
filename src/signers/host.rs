use std::sync::Arc;

use async_trait::async_trait;
use nostr::ToBech32;
use parking_lot::Mutex;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use tokio::sync::OnceCell;
use tokio_util::sync::CancellationToken;

use super::{
  Event, EventTemplate, ReadonlySigner, Signer, SignerError, public_key, unsigned_event,
  verify_event,
};

pub type EventVerifier = Arc<dyn Fn(&Event) -> bool + Send + Sync>;

// A caller can share verification defaults across new host signers without
// changing the verifier of existing signers or other applications.
#[derive(Clone, Default)]
pub struct HostSignerOptions {
  pub verify_event: Option<EventVerifier>,
}

impl HostSignerOptions {
  pub(super) fn verifier(&self, default: fn(&Event) -> bool) -> EventVerifier {
    self
      .verify_event
      .clone()
      .unwrap_or_else(|| Arc::new(default))
  }
}

pub(super) fn check_signed(
  event: &Event,
  template: &EventTemplate,
  bound: Option<&str>,
  verify: &EventVerifier,
) -> Result<(), SignerError> {
  if !(verify)(event) {
    return Err(SignerError::InvalidEvent);
  }
  if bound.is_some_and(|key| key != event.pubkey)
    || event.kind != template.kind
    || event.created_at != template.created_at
    || event.tags != template.tags
    || event.content != template.content
  {
    return Err(SignerError::Mismatch);
  }
  Ok(())
}

pub(super) fn draft(template: EventTemplate, key: &str) -> Result<Event, SignerError> {
  let id = unsigned_event(&template, public_key(key)?)?.id().to_hex();
  Ok(Event {
    id,
    pubkey: key.to_owned(),
    created_at: template.created_at,
    kind: template.kind,
    tags: template.tags,
    content: template.content,
    sig: String::new(),
  })
}

pub(super) fn with_signature(
  mut event: Event,
  sig: String,
  verify: &EventVerifier,
) -> Result<Event, SignerError> {
  event.sig = sig;
  verify(&event)
    .then_some(event)
    .ok_or(SignerError::InvalidEvent)
}

/// A NIP-07 adapter bound to one key even if the host switches accounts.
pub struct ExtensionSigner {
  host: Option<Arc<dyn Signer>>,
  bound: OnceCell<String>,
  pub verify_event: EventVerifier,
}

impl ExtensionSigner {
  pub const DEFAULT_VERIFY_EVENT: fn(&Event) -> bool = verify_event;

  pub fn new(host: Option<Arc<dyn Signer>>, pubkey: Option<String>) -> Self {
    Self::with_options(host, pubkey, &HostSignerOptions::default())
  }

  pub fn with_options(
    host: Option<Arc<dyn Signer>>,
    pubkey: Option<String>,
    options: &HostSignerOptions,
  ) -> Self {
    Self {
      host,
      bound: OnceCell::new_with(pubkey),
      verify_event: options.verifier(Self::DEFAULT_VERIFY_EVENT),
    }
  }

  pub fn supported(&self) -> bool {
    self.host.is_some()
  }

  fn host(&self) -> Result<&dyn Signer, SignerError> {
    self.host.as_deref().ok_or(SignerError::ExtensionMissing)
  }
}

#[async_trait]
impl Signer for ExtensionSigner {
  fn get_known_public_key(&self) -> Option<String> {
    self.bound.get().cloned()
  }
  fn supports_nip04(&self) -> bool {
    self.host.as_deref().is_some_and(Signer::supports_nip04)
  }
  fn supports_nip44(&self) -> bool {
    self.host.as_deref().is_some_and(Signer::supports_nip44)
  }

  async fn get_public_key(&self) -> Result<String, SignerError> {
    self
      .bound
      .get_or_try_init(|| async { Ok(public_key(&self.host()?.get_public_key().await?)?.to_hex()) })
      .await
      .cloned()
  }

  async fn sign_event(&self, template: EventTemplate) -> Result<Event, SignerError> {
    let event = self.host()?.sign_event(template.clone()).await?;
    check_signed(&event, &template, None, &self.verify_event)?;
    let bound = self
      .bound
      .get_or_init(|| async { event.pubkey.clone() })
      .await;
    if *bound != event.pubkey {
      return Err(SignerError::Mismatch);
    }
    Ok(event)
  }

  async fn nip04_encrypt(&self, key: &str, plaintext: &str) -> Result<String, SignerError> {
    self.host()?.nip04_encrypt(key, plaintext).await
  }
  async fn nip04_decrypt(&self, key: &str, ciphertext: &str) -> Result<String, SignerError> {
    self.host()?.nip04_decrypt(key, ciphertext).await
  }
  async fn nip44_encrypt(&self, key: &str, plaintext: &str) -> Result<String, SignerError> {
    self.host()?.nip44_encrypt(key, plaintext).await
  }
  async fn nip44_decrypt(&self, key: &str, ciphertext: &str) -> Result<String, SignerError> {
    self.host()?.nip44_decrypt(key, ciphertext).await
  }
}

/// Host boundary for opening a NIP-55 intent and reading its clipboard response.
/// Dropping the request future must release any pending host listener.
#[async_trait]
pub trait AmberClipboard: Send + Sync {
  async fn request(&self, intent: &str) -> Result<String, SignerError>;
}

pub struct AmberClipboardSigner {
  host: Option<Arc<dyn AmberClipboard>>,
  pubkey: OnceCell<String>,
  cancel: Mutex<Option<CancellationToken>>,
  pub verify_event: EventVerifier,
}

const URI_COMPONENT: &AsciiSet = &NON_ALPHANUMERIC
  .remove(b'-')
  .remove(b'_')
  .remove(b'.')
  .remove(b'!')
  .remove(b'~')
  .remove(b'*')
  .remove(b'\'')
  .remove(b'(')
  .remove(b')');

impl AmberClipboardSigner {
  pub const DEFAULT_VERIFY_EVENT: fn(&Event) -> bool = verify_event;

  pub fn new(host: Option<Arc<dyn AmberClipboard>>) -> Self {
    Self::with_options(host, &HostSignerOptions::default())
  }

  pub fn with_options(host: Option<Arc<dyn AmberClipboard>>, options: &HostSignerOptions) -> Self {
    Self {
      host,
      pubkey: OnceCell::new(),
      cancel: Mutex::new(Some(CancellationToken::new())),
      verify_event: options.verifier(Self::DEFAULT_VERIFY_EVENT),
    }
  }

  pub fn supported(&self) -> bool {
    self.host.is_some() && self.cancel.lock().is_some()
  }

  pub fn reject_pending(&self) {
    if let Some(token) = self.cancel.lock().as_ref() {
      token.cancel();
    }
  }

  pub fn destroy(&self) {
    if let Some(token) = self.cancel.lock().take() {
      token.cancel();
    }
  }

  async fn request(&self, intent: Result<String, SignerError>) -> Result<String, SignerError> {
    let intent = intent?;
    let host = self.host.as_ref().ok_or(SignerError::Unsupported)?;
    let cancelled = CancellationToken::new();
    {
      // Only the newest request may read the host's shared clipboard.
      let mut state = self.cancel.lock();
      let previous = state.as_mut().ok_or(SignerError::Aborted)?;
      std::mem::replace(previous, cancelled.clone()).cancel();
    }
    tokio::select! {
      biased;
      _ = cancelled.cancelled() => Err(SignerError::Aborted),
      result = host.request(&intent) => {
        let response = result?;
        if response.is_empty() { return Err(SignerError::InvalidData); }
        Ok(response)
      }
    }
  }

  fn intent(method: &str, key: Option<&str>, payload: &str) -> String {
    let encoded = utf8_percent_encode(payload, URI_COMPONENT);
    let public = key
      .map(|value| format!("S.pubKey={value};"))
      .unwrap_or_default();
    format!(
      "intent:{encoded}#Intent;scheme=nostrsigner;{public}S.compressionType=none;S.returnType=signature;S.type={method};end"
    )
  }

  pub fn create_get_public_key_intent() -> String {
    Self::intent("get_public_key", None, "")
  }
  pub fn create_sign_event_intent(event: &impl serde::Serialize) -> Result<String, SignerError> {
    serde_json::to_string(event)
      .map(|raw| Self::intent("sign_event", None, &raw))
      .map_err(Into::into)
  }

  pub async fn sign_event_with_pubkey(
    &self,
    template: EventTemplate,
    key: &str,
  ) -> Result<Event, SignerError> {
    self.sign_draft(template, key, true).await
  }

  async fn sign_draft(
    &self,
    template: EventTemplate,
    key: &str,
    include_pubkey: bool,
  ) -> Result<Event, SignerError> {
    #[derive(serde::Serialize)]
    struct AmberDraft<'a> {
      kind: u64,
      created_at: u64,
      tags: &'a [Vec<String>],
      content: &'a str,
      #[serde(skip_serializing_if = "Option::is_none")]
      pubkey: Option<&'a str>,
      id: &'a str,
    }
    let event = draft(template, key)?;
    let payload = AmberDraft {
      kind: event.kind,
      created_at: event.created_at,
      tags: &event.tags,
      content: &event.content,
      pubkey: include_pubkey.then_some(key),
      id: &event.id,
    };
    let sig = self
      .request(Self::create_sign_event_intent(&payload))
      .await?;
    if sig.len() != 128 || !sig.bytes().all(|b| b.is_ascii_hexdigit()) {
      return Err(SignerError::InvalidEvent);
    }
    with_signature(event, sig, &self.verify_event)
  }

  fn cipher_intent(method: &str, key: &str, payload: &str) -> Result<String, SignerError> {
    public_key(key)?;
    Ok(Self::intent(method, Some(key), payload))
  }

  pub fn create_nip04_encrypt_intent(key: &str, plaintext: &str) -> Result<String, SignerError> {
    Self::cipher_intent("nip04_encrypt", key, plaintext)
  }
  pub fn create_nip04_decrypt_intent(key: &str, ciphertext: &str) -> Result<String, SignerError> {
    Self::cipher_intent("nip04_decrypt", key, ciphertext)
  }
  pub fn create_nip44_encrypt_intent(key: &str, plaintext: &str) -> Result<String, SignerError> {
    Self::cipher_intent("nip44_encrypt", key, plaintext)
  }
  pub fn create_nip44_decrypt_intent(key: &str, ciphertext: &str) -> Result<String, SignerError> {
    Self::cipher_intent("nip44_decrypt", key, ciphertext)
  }
}

#[async_trait]
impl Signer for AmberClipboardSigner {
  fn get_known_public_key(&self) -> Option<String> {
    self.pubkey.get().cloned()
  }
  fn supports_nip04(&self) -> bool {
    self.supported()
  }
  fn supports_nip44(&self) -> bool {
    self.supported()
  }

  async fn get_public_key(&self) -> Result<String, SignerError> {
    self
      .pubkey
      .get_or_try_init(|| async {
        let response = self
          .request(Ok(Self::create_get_public_key_intent()))
          .await?;
        Ok(ReadonlySigner::from_pubkey(&response)?.public_key())
      })
      .await
      .cloned()
  }

  async fn sign_event(&self, template: EventTemplate) -> Result<Event, SignerError> {
    let key = self.pubkey.get().ok_or(SignerError::InvalidPublicKey)?;
    self.sign_draft(template, key, false).await
  }

  async fn nip04_encrypt(&self, key: &str, plaintext: &str) -> Result<String, SignerError> {
    self
      .request(Self::create_nip04_encrypt_intent(key, plaintext))
      .await
  }
  async fn nip04_decrypt(&self, key: &str, ciphertext: &str) -> Result<String, SignerError> {
    self
      .request(Self::create_nip04_decrypt_intent(key, ciphertext))
      .await
  }
  async fn nip44_encrypt(&self, key: &str, plaintext: &str) -> Result<String, SignerError> {
    self
      .request(Self::create_nip44_encrypt_intent(key, plaintext))
      .await
  }
  async fn nip44_decrypt(&self, key: &str, ciphertext: &str) -> Result<String, SignerError> {
    self
      .request(Self::create_nip44_decrypt_intent(key, ciphertext))
      .await
  }
}

/// Host interface for a native Android signer plugin. The host chooses how to
/// launch the app and returns the event ID and signature from the user prompt.
#[async_trait]
pub trait AndroidSignerPlugin: Send + Sync {
  async fn installed_apps(&self) -> Result<Vec<String>, SignerError>;
  async fn set_package_name(&self, package: &str) -> Result<(), SignerError>;
  async fn get_public_key(
    &self,
    package: &str,
    permissions: &[String],
  ) -> Result<String, SignerError>;
  async fn sign_event(
    &self,
    package: &str,
    event: &Event,
    npub: &str,
  ) -> Result<(String, String), SignerError>;
  async fn cipher(
    &self,
    package: &str,
    method: &str,
    key: &str,
    input: &str,
    npub: &str,
  ) -> Result<String, SignerError>;
}

pub struct AndroidNativeSigner {
  plugin: Arc<dyn AndroidSignerPlugin>,
  seeded: Option<String>,
  pub package_name: String,
  pub permissions: Vec<String>,
  connected: OnceCell<ReadonlySigner>,
  pub verify_event: EventVerifier,
}

impl AndroidNativeSigner {
  pub const DEFAULT_VERIFY_EVENT: fn(&Event) -> bool = verify_event;

  pub fn new(
    plugin: Arc<dyn AndroidSignerPlugin>,
    package_name: String,
    pubkey: Option<String>,
  ) -> Self {
    Self::with_options(plugin, package_name, pubkey, &HostSignerOptions::default())
  }

  pub fn with_options(
    plugin: Arc<dyn AndroidSignerPlugin>,
    package_name: String,
    pubkey: Option<String>,
    options: &HostSignerOptions,
  ) -> Self {
    Self {
      plugin,
      package_name,
      seeded: pubkey,
      permissions: Vec::new(),
      connected: OnceCell::new(),
      verify_event: options.verifier(Self::DEFAULT_VERIFY_EVENT),
    }
  }

  pub async fn get_signer_apps(
    plugin: &dyn AndroidSignerPlugin,
  ) -> Result<Vec<String>, SignerError> {
    plugin.installed_apps().await
  }

  pub fn connected(&self) -> bool {
    self.connected.initialized()
  }

  pub async fn setup(&self) -> Result<(), SignerError> {
    self
      .connected
      .get_or_try_init(|| async {
        self.plugin.set_package_name(&self.package_name).await?;
        let value = match &self.seeded {
          Some(key) => key.clone(),
          None => {
            self
              .plugin
              .get_public_key(&self.package_name, &self.permissions)
              .await?
          }
        };
        ReadonlySigner::from_pubkey(&value)
      })
      .await?;
    Ok(())
  }

  fn npub(&self) -> Result<String, SignerError> {
    let key = self.connected.get().ok_or(SignerError::Unavailable)?;
    key.0.to_bech32().or(Err(SignerError::InvalidPublicKey))
  }

  async fn cipher(&self, method: &str, key: &str, input: &str) -> Result<String, SignerError> {
    let npub = self.setup().await.and_then(|()| self.npub())?;
    self
      .plugin
      .cipher(&self.package_name, method, key, input, &npub)
      .await
  }
}

#[async_trait]
impl Signer for AndroidNativeSigner {
  fn get_known_public_key(&self) -> Option<String> {
    self
      .connected
      .get()
      .map(ReadonlySigner::public_key)
      .or_else(|| self.seeded.clone())
  }
  fn supports_nip04(&self) -> bool {
    true
  }
  fn supports_nip44(&self) -> bool {
    true
  }

  async fn get_public_key(&self) -> Result<String, SignerError> {
    self.setup().await?;
    self
      .connected
      .get()
      .map(ReadonlySigner::public_key)
      .ok_or(SignerError::Unavailable)
  }

  async fn sign_event(&self, template: EventTemplate) -> Result<Event, SignerError> {
    let key = self.get_public_key().await?;
    let event = draft(template, &key)?;
    let (id, sig) = self
      .plugin
      .sign_event(&self.package_name, &event, &self.npub()?)
      .await?;
    if event.id != id {
      return Err(SignerError::InvalidEvent);
    }
    with_signature(event, sig, &self.verify_event)
  }
  async fn nip04_encrypt(&self, key: &str, plaintext: &str) -> Result<String, SignerError> {
    self.cipher("nip04_encrypt", key, plaintext).await
  }
  async fn nip04_decrypt(&self, key: &str, ciphertext: &str) -> Result<String, SignerError> {
    self.cipher("nip04_decrypt", key, ciphertext).await
  }
  async fn nip44_encrypt(&self, key: &str, plaintext: &str) -> Result<String, SignerError> {
    self.cipher("nip44_encrypt", key, plaintext).await
  }
  async fn nip44_decrypt(&self, key: &str, ciphertext: &str) -> Result<String, SignerError> {
    self.cipher("nip44_decrypt", key, ciphertext).await
  }
}

#[cfg(test)]
mod tests;
