pub mod actions;
pub mod casts;
pub mod factories;
pub mod loading;
pub use loading::*;
#[cfg(test)]
mod fake_mint;
pub mod mint;
#[cfg(test)]
mod model_tests;
pub mod models;
pub mod nut_wallet;
pub use actions::CreateWalletOptions;
pub use mint::*;
pub use nut_wallet::*;
pub mod operations;
pub use factories::*;
mod animated;
mod cashu;
mod events;
mod public;
mod recovery;
mod storage;
mod typed;

pub mod helpers {
  pub use super::animated::*;
  pub use super::cashu::*;
  pub use super::events::*;
  pub use super::public::*;
  pub use super::recovery::*;
  pub use super::storage::*;
  pub use super::typed::*;
}

pub use helpers::*;

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum WalletError {
  #[error(transparent)]
  Loader(crate::loaders::LoaderError),
  #[error(transparent)]
  Action(#[from] crate::actions::ActionError),
  #[error("invalid wallet data: {0}")]
  Invalid(&'static str),
  #[error("wallet is locked")]
  Locked,
  #[error("insufficient funds in a single mint")]
  InsufficientFunds,
  #[error("wallet operation is already in progress")]
  Busy,
  #[error("recovery storage unavailable or write failed")]
  Storage,
  #[error("cashu mint operation failed: {0}")]
  Mint(&'static str),
  #[error("event signing or encryption failed")]
  Signer,
  #[error("event could not be published")]
  Publish,
  #[error("mint payment timed out")]
  Timeout,
  #[error("wallet operation cancelled")]
  Cancelled,
}

pub type WalletResult<T> = Result<T, WalletError>;

#[cfg(test)]
mod event_tests;

#[cfg(test)]
mod tests {
  use crate::{
    Event,
    helpers::CachedEvent,
    signers::{PrivateKeySigner, Signer, SignerError},
  };
  use std::sync::Arc;

  pub(super) fn signer() -> Arc<PrivateKeySigner> {
    Arc::new(PrivateKeySigner::from_bytes(&[1; 32]).unwrap())
  }

  pub(super) struct InvalidSigner;
  #[async_trait::async_trait]
  impl Signer for InvalidSigner {
    async fn get_public_key(&self) -> Result<String, crate::signers::SignerError> {
      signer().get_public_key().await
    }
    async fn sign_event(
      &self,
      draft: crate::factory::EventTemplate,
    ) -> Result<Event, crate::signers::SignerError> {
      let mut event = signer().sign_event(draft).await.unwrap();
      event.sig.clear();
      Ok(event)
    }
  }
  pub(super) struct RefusingSigner(pub(super) Option<u64>);

  #[async_trait::async_trait]
  impl Signer for RefusingSigner {
    async fn get_public_key(&self) -> Result<String, SignerError> {
      if self.0.is_none() {
        return Err(SignerError::Locked);
      }
      signer().get_public_key().await
    }

    async fn sign_event(&self, draft: crate::factory::EventTemplate) -> Result<Event, SignerError> {
      if self.0 == Some(draft.kind) {
        return Err(SignerError::Rejected);
      }
      signer().sign_event(draft).await
    }

    async fn nip44_encrypt(&self, pubkey: &str, plaintext: &str) -> Result<String, SignerError> {
      signer().nip44_encrypt(pubkey, plaintext).await
    }

    async fn nip44_decrypt(&self, pubkey: &str, ciphertext: &str) -> Result<String, SignerError> {
      signer().nip44_decrypt(pubkey, ciphertext).await
    }
  }

  // Fail exactly the Nth write, so an operation can distinguish a failed
  // backup from a failed cleanup after an otherwise successful publication.
  #[derive(Default)]
  pub(super) struct FailingWrite {
    data: MemoryRecoveryStorage,
    writes: std::sync::atomic::AtomicUsize,
    reject: usize,
  }

  impl FailingWrite {
    pub(super) fn storage(reject: usize) -> RecoveryStore {
      RecoveryStore::new(Self {
        reject,
        ..Default::default()
      })
    }
    pub(super) fn couch(reject: usize) -> Couch {
      Couch::new(Self::storage(reject))
    }
  }
  #[async_trait::async_trait]
  impl RecoveryStorage for FailingWrite {
    async fn get_item(&self, key: &str) -> WalletResult<Option<String>> {
      self.data.get_item(key).await
    }
    async fn set_item(&self, key: &str, value: &str) -> WalletResult<()> {
      if self
        .writes
        .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
        + 1
        == self.reject
      {
        return Err(WalletError::Storage);
      }
      self.data.set_item(key, value).await
    }
    async fn remove_item(&self, key: &str) -> WalletResult<()> {
      self.data.remove_item(key).await
    }
    async fn keys(&self) -> WalletResult<Vec<String>> {
      self.data.keys().await
    }
  }

  pub(super) fn key() -> nostr::SecretKey {
    nostr::SecretKey::from_slice(&[2; 32]).unwrap()
  }

  pub(super) fn event(kind: u64) -> Event {
    Event {
      id: "aa".repeat(32),
      pubkey: "bb".repeat(32),
      kind,
      created_at: 10,
      tags: vec![],
      content: String::new(),
      sig: String::new(),
    }
  }

  pub(super) async fn signed_token(
    amount: u64,
    secret: &str,
    time: u64,
    deleted: Vec<String>,
  ) -> CachedEvent {
    WalletTokenFactory::create(token(amount, secret), deleted)
      .created(time)
      .with_signer(signer())
      .sign_cached()
      .await
      .unwrap()
  }

  use super::*;

  pub(super) fn proof(amount: u64, secret: &str) -> StoredProof {
    StoredProof {
      id: "0011223344556677".into(),
      amount,
      secret: secret.into(),
      c: "02aa".into(),
      extra: Default::default(),
    }
  }

  pub(super) fn token(amount: u64, secret: &str) -> Token {
    Token::new("https://mint.example", vec![proof(amount, secret)])
  }
}
