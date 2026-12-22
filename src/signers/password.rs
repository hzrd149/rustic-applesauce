use std::sync::Arc;

use async_trait::async_trait;
use nostr::{FromBech32, ToBech32, nips::nip49::EncryptedSecretKey};
use tokio::sync::{Mutex, watch};
use zeroize::Zeroizing;

use super::{Event, EventTemplate, PrivateKeySigner, Signer, SignerError};

#[async_trait]
pub(super) trait Unlockable: Send + Sync {
  fn known_key(&self) -> Option<String>;
  async fn get_unlocked(&self) -> Result<PrivateKeySigner, SignerError>;
}

#[async_trait]
impl<T: Unlockable> Signer for T {
  fn get_known_public_key(&self) -> Option<String> {
    self.known_key()
  }
  fn supports_nip04(&self) -> bool {
    true
  }
  fn supports_nip44(&self) -> bool {
    true
  }

  async fn get_public_key(&self) -> Result<String, SignerError> {
    if let Some(key) = self.known_key() {
      return Ok(key);
    }
    Ok(self.get_unlocked().await?.public_key())
  }

  async fn sign_event(&self, event: EventTemplate) -> Result<Event, SignerError> {
    self.get_unlocked().await?.sign_event(event).await
  }

  async fn nip04_encrypt(&self, pubkey: &str, plaintext: &str) -> Result<String, SignerError> {
    self
      .get_unlocked()
      .await?
      .nip04_encrypt(pubkey, plaintext)
      .await
  }

  async fn nip04_decrypt(&self, pubkey: &str, ciphertext: &str) -> Result<String, SignerError> {
    self
      .get_unlocked()
      .await?
      .nip04_decrypt(pubkey, ciphertext)
      .await
  }

  async fn nip44_encrypt(&self, pubkey: &str, plaintext: &str) -> Result<String, SignerError> {
    self
      .get_unlocked()
      .await?
      .nip44_encrypt(pubkey, plaintext)
      .await
  }

  async fn nip44_decrypt(&self, pubkey: &str, ciphertext: &str) -> Result<String, SignerError> {
    self
      .get_unlocked()
      .await?
      .nip44_decrypt(pubkey, ciphertext)
      .await
  }
}

#[derive(Default)]
struct State {
  signer: Option<PrivateKeySigner>,
  ncryptsec: Option<String>,
  // A lock while scrypt is running must invalidate the pending unlock.
  generation: u64,
}

/// NIP-49 signer. Signing while locked waits for a successful unlock.
#[derive(Clone)]
pub struct PasswordSigner {
  state: watch::Sender<State>,
  change: Arc<Mutex<()>>,
}

impl Default for PasswordSigner {
  fn default() -> Self {
    Self::new()
  }
}

impl PasswordSigner {
  pub fn new() -> Self {
    Self {
      state: watch::Sender::new(State::default()),
      change: Arc::new(Mutex::new(())),
    }
  }

  pub fn locked(ncryptsec: &str) -> Result<Self, SignerError> {
    EncryptedSecretKey::from_bech32(ncryptsec).map_err(|_| SignerError::InvalidData)?;
    let signer = Self::new();
    signer
      .state
      .send_modify(|s| s.ncryptsec = Some(ncryptsec.to_owned()));
    Ok(signer)
  }

  pub async fn from_ncryptsec(
    ncryptsec: &str,
    password: Option<&str>,
  ) -> Result<Self, SignerError> {
    let signer = Self::locked(ncryptsec)?;
    if let Some(password) = password {
      signer.unlock(password).await?;
    }
    Ok(signer)
  }

  pub async fn from_private_key(private_key: &str, password: &str) -> Result<Self, SignerError> {
    let signer = Self::new();
    let key = PrivateKeySigner::from_key(private_key)?;
    signer.state.send_modify(|s| s.signer = Some(key));
    signer.set_password(password).await.map(|()| signer)
  }

  pub fn key(&self) -> Option<Zeroizing<[u8; 32]>> {
    self
      .state
      .borrow()
      .signer
      .as_ref()
      .map(PrivateKeySigner::key)
  }

  pub async fn wait_for_unlock(&self) -> Result<(), SignerError> {
    self.get_unlocked().await.map(drop)
  }

  pub fn unlocked(&self) -> bool {
    self.state.borrow().signer.is_some()
  }

  pub fn ncryptsec(&self) -> Option<String> {
    self.state.borrow().ncryptsec.clone()
  }

  pub fn unlock_requested(&self) -> bool {
    self.state.receiver_count() > 0
  }

  pub fn lock(&self) {
    self.state.send_modify(|s| {
      s.generation = s.generation.wrapping_add(1);
      s.signer = None;
    });
  }

  // The key derivation work runs outside Tokio's I/O workers. Serializing
  // changes bounds scrypt memory usage and prevents competing unlocks.
  pub async fn set_password(&self, password: &str) -> Result<(), SignerError> {
    let _change = self.change.lock().await;
    let key = self
      .state
      .borrow()
      .signer
      .clone()
      .ok_or(SignerError::Locked)?;
    let password = Zeroizing::new(password.to_owned());
    tokio::task::spawn_blocking(move || {
      key
        .0
        .secret_key()
        .encrypt(&password)
        .ok()
        .and_then(|encrypted| encrypted.to_bech32().ok())
        .ok_or(SignerError::Encryption)
    })
    .await
    .unwrap_or(Err(SignerError::Aborted))
    .map(|encrypted| self.state.send_modify(|s| s.ncryptsec = Some(encrypted)))
  }

  async fn decrypt(&self, password: &str) -> Result<PrivateKeySigner, SignerError> {
    let ncryptsec = self.ncryptsec().ok_or(SignerError::InvalidData)?;
    let password = Zeroizing::new(password.to_owned());
    tokio::task::spawn_blocking(move || {
      EncryptedSecretKey::from_bech32(&ncryptsec)
        .ok()
        .and_then(|encrypted| encrypted.decrypt(&password).ok())
        .map(PrivateKeySigner::from_secret)
        .ok_or(SignerError::Decryption)
    })
    .await
    .unwrap_or(Err(SignerError::Aborted))
  }

  pub async fn test_password(&self, password: &str) -> Result<(), SignerError> {
    let _change = self.change.lock().await;
    self.decrypt(password).await?;
    Ok(())
  }

  pub async fn unlock(&self, password: &str) -> Result<(), SignerError> {
    let _change = self.change.lock().await;
    if self.unlocked() {
      return Ok(());
    }
    let generation = self.state.borrow().generation;
    let key = self.decrypt(password).await?;
    self.finish_unlock(generation, key)
  }

  fn finish_unlock(&self, generation: u64, key: PrivateKeySigner) -> Result<(), SignerError> {
    self
      .state
      .send_if_modified(|s| {
        if s.generation != generation {
          return false;
        }
        s.signer = Some(key);
        true
      })
      .then_some(())
      .ok_or(SignerError::Aborted)
  }
}

#[async_trait]
impl Unlockable for PasswordSigner {
  fn known_key(&self) -> Option<String> {
    self
      .state
      .borrow()
      .signer
      .as_ref()
      .map(PrivateKeySigner::public_key)
  }

  async fn get_unlocked(&self) -> Result<PrivateKeySigner, SignerError> {
    let mut receiver = self.state.subscribe();
    if receiver.borrow().ncryptsec.is_none() {
      return Err(SignerError::Locked);
    }
    loop {
      if let Some(key) = receiver.borrow_and_update().signer.clone() {
        return Ok(key);
      }
      receiver.changed().await.or(Err(SignerError::Aborted))?;
    }
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn locking_invalidates_an_in_flight_unlock() {
    let signer = PasswordSigner::new();
    signer.lock();
    assert_eq!(
      signer.finish_unlock(0, PrivateKeySigner::new()),
      Err(SignerError::Aborted)
    );
    assert!(!signer.unlocked());
  }
}
