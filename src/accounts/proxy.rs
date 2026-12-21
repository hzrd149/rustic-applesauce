use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::RwLock;

use crate::{
  Event,
  factory::EventTemplate,
  helpers::EncryptionMethod,
  rx::{ObservableExt, Rx},
  signers::{Signer, SignerError},
};

#[derive(Clone)]
pub struct ProxySigner {
  lookup: Arc<dyn Fn() -> Option<Arc<dyn Signer>> + Send + Sync>,
  error: SignerError,
}

// A retrieved cipher belongs to the account that supplied it. Changes to
// the active account only affect subsequent proxy lookups.
#[derive(Clone)]
pub struct ProxyCipher {
  signer: Arc<dyn Signer>,
  method: EncryptionMethod,
}

impl ProxyCipher {
  pub async fn encrypt(&self, key: &str, plaintext: &str) -> Result<String, SignerError> {
    match self.method {
      EncryptionMethod::Nip04 => self.signer.nip04_encrypt(key, plaintext).await,
      EncryptionMethod::Nip44 => self.signer.nip44_encrypt(key, plaintext).await,
    }
  }

  pub async fn decrypt(&self, key: &str, ciphertext: &str) -> Result<String, SignerError> {
    match self.method {
      EncryptionMethod::Nip04 => self.signer.nip04_decrypt(key, ciphertext).await,
      EncryptionMethod::Nip44 => self.signer.nip44_decrypt(key, ciphertext).await,
    }
  }
}

impl ProxySigner {
  pub fn new(upstream: Rx<Option<Arc<dyn Signer>>>) -> Self {
    Self::with_error(upstream, SignerError::Unavailable)
  }

  pub fn with_error(upstream: Rx<Option<Arc<dyn Signer>>>, error: SignerError) -> Self {
    let latest = Arc::new(RwLock::new(None));
    let writer = latest.clone();
    let subscription = upstream.subscribe_with_callback(
      move |signer| {
        // Host signers can run arbitrary teardown code when their last handle drops.
        let previous = std::mem::replace(&mut *writer.write(), signer);
        drop(previous);
      },
      drop,
    );
    Self {
      lookup: Arc::new(move || {
        // The last proxy owns the upstream subscription and disposes it on drop.
        let _keep_alive = &subscription;
        latest.read().clone()
      }),
      error,
    }
  }

  pub(super) fn from_lookup(
    lookup: impl Fn() -> Option<Arc<dyn Signer>> + Send + Sync + 'static,
  ) -> Self {
    Self {
      lookup: Arc::new(lookup),
      error: SignerError::NoActiveAccount,
    }
  }

  fn signer(&self) -> Result<Arc<dyn Signer>, SignerError> {
    (self.lookup)().ok_or(self.error)
  }

  fn cipher(&self, method: EncryptionMethod) -> Result<ProxyCipher, SignerError> {
    let signer = self.signer()?;
    let supported = match method {
      EncryptionMethod::Nip04 => signer.supports_nip04(),
      EncryptionMethod::Nip44 => signer.supports_nip44(),
    };
    supported
      .then_some(ProxyCipher { signer, method })
      .ok_or(SignerError::Unsupported)
  }

  pub fn nip04(&self) -> Result<ProxyCipher, SignerError> {
    self.cipher(EncryptionMethod::Nip04)
  }

  pub fn nip44(&self) -> Result<ProxyCipher, SignerError> {
    self.cipher(EncryptionMethod::Nip44)
  }
}

#[async_trait]
impl Signer for ProxySigner {
  fn get_known_public_key(&self) -> Option<String> {
    (self.lookup)()?.get_known_public_key()
  }

  fn supports_nip04(&self) -> bool {
    (self.lookup)().is_some_and(|s| s.supports_nip04())
  }

  fn supports_nip44(&self) -> bool {
    (self.lookup)().is_some_and(|s| s.supports_nip44())
  }

  async fn get_public_key(&self) -> Result<String, SignerError> {
    self.signer()?.get_public_key().await
  }

  async fn sign_event(&self, event: EventTemplate) -> Result<Event, SignerError> {
    self.signer()?.sign_event(event).await
  }

  async fn nip04_encrypt(&self, key: &str, plaintext: &str) -> Result<String, SignerError> {
    self.signer()?.nip04_encrypt(key, plaintext).await
  }

  async fn nip04_decrypt(&self, key: &str, ciphertext: &str) -> Result<String, SignerError> {
    self.signer()?.nip04_decrypt(key, ciphertext).await
  }

  async fn nip44_encrypt(&self, key: &str, plaintext: &str) -> Result<String, SignerError> {
    self.signer()?.nip44_encrypt(key, plaintext).await
  }

  async fn nip44_decrypt(&self, key: &str, ciphertext: &str) -> Result<String, SignerError> {
    self.signer()?.nip44_decrypt(key, ciphertext).await
  }
}
