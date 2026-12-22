//! Signing capabilities and Nostr signer adapters.

use std::sync::Arc;

use async_trait::async_trait;
use nostr::{
  FromBech32, Keys, Kind, PublicKey, SecretKey, Tag, Timestamp, UnsignedEvent,
  nips::{nip04, nip06::FromMnemonic, nip19::Nip19Profile},
};
use nostr_nip44::{
  key::{PublicKey as Nip44PublicKey, SecretKey as Nip44SecretKey},
  nips::nip44,
};
use thiserror::Error;

use crate::{Event, factory::EventTemplate};

/// Errors intentionally carry no key material, ciphertext or remote error payloads.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum SignerError {
  #[error("invalid public key")]
  InvalidPublicKey,
  #[error("invalid private key")]
  InvalidPrivateKey,
  #[error("invalid event")]
  InvalidEvent,
  #[error("invalid mnemonic or account index")]
  InvalidMnemonic,
  #[error("signer unavailable")]
  Unavailable,
  #[error("request rejected")]
  Rejected,
  #[error("operation unsupported by this signer")]
  Unsupported,
  #[error("signer identity or event does not match")]
  Mismatch,
  #[error("signer queue full")]
  QueueFull,
  #[error("signer event subscription missed {missed} events")]
  Lagged { missed: u64 },
  #[error("request aborted")]
  Aborted,
  #[error("signer locked")]
  Locked,
  #[error("no active account")]
  NoActiveAccount,
  #[error("encryption failed")]
  Encryption,
  #[error("decryption failed")]
  Decryption,
  #[error("invalid signer data")]
  InvalidData,
  #[error("signer timed out")]
  Timeout,
  #[error("passkey prompt cancelled")]
  PasskeyCancelled,
  #[error("passkey does not provide PRF output")]
  PasskeyPrfUnsupported,
  #[error("extension missing")]
  ExtensionMissing,
}

impl From<serde_json::Error> for SignerError {
  fn from(_: serde_json::Error) -> Self {
    Self::InvalidData
  }
}

/// A signer may expose only the public key. Optional capabilities fail explicitly.
#[async_trait]
pub trait Signer: Send + Sync {
  fn get_known_public_key(&self) -> Option<String> {
    None
  }

  fn supports_nip04(&self) -> bool {
    false
  }

  fn supports_nip44(&self) -> bool {
    false
  }

  async fn get_public_key(&self) -> Result<String, SignerError>;

  async fn sign_event(&self, _event: EventTemplate) -> Result<Event, SignerError> {
    Err(SignerError::Unsupported)
  }

  async fn nip04_encrypt(&self, _pubkey: &str, _plaintext: &str) -> Result<String, SignerError> {
    Err(SignerError::Unsupported)
  }

  async fn nip04_decrypt(&self, _pubkey: &str, _ciphertext: &str) -> Result<String, SignerError> {
    Err(SignerError::Unsupported)
  }

  async fn nip44_encrypt(&self, _pubkey: &str, _plaintext: &str) -> Result<String, SignerError> {
    Err(SignerError::Unsupported)
  }

  async fn nip44_decrypt(&self, _pubkey: &str, _ciphertext: &str) -> Result<String, SignerError> {
    Err(SignerError::Unsupported)
  }
}

pub use Signer as ISigner;
pub use Signer as Nip07Interface;

fn public_key(value: &str) -> Result<PublicKey, SignerError> {
  PublicKey::from_hex(value).map_err(|_| SignerError::InvalidPublicKey)
}

fn unsigned_event(template: &EventTemplate, key: PublicKey) -> Result<UnsignedEvent, SignerError> {
  let kind = u16::try_from(template.kind).map_err(|_| SignerError::InvalidEvent)?;
  let tags = template
    .tags
    .iter()
    .map(Tag::parse)
    .collect::<Result<Vec<_>, _>>()
    .map_err(|_| SignerError::InvalidEvent)?;
  Ok(UnsignedEvent::new(
    key,
    Timestamp::from_secs(template.created_at),
    Kind::from(kind),
    tags,
    &template.content,
  ))
}

/// Verify both the canonical event ID and its Schnorr signature.
pub fn verify_event(event: &Event) -> bool {
  let is_hex = |s: &str, length: usize| {
    s.len() == length && s.bytes().all(|b| matches!(b,b'0'..=b'9'|b'a'..=b'f'))
  };
  if event.kind > u16::MAX as u64
    || !is_hex(&event.id, 64)
    || !is_hex(&event.pubkey, 64)
    || !is_hex(&event.sig, 128)
  {
    return false;
  }
  serde_json::to_value(event)
    .and_then(serde_json::from_value::<nostr::Event>)
    .is_ok_and(|parsed| parsed.verify().is_ok())
}

#[derive(Clone, Copy, Default)]
pub struct SeedWordsSignerOptions<'a> {
  pub account: u32,
  pub passphrase: Option<&'a str>,
  pub wordlist: bip39::Language,
}

/// Local signer backed by a single secret shared by its handles.
#[derive(Clone)]
pub struct PrivateKeySigner(Arc<Keys>);

impl Default for PrivateKeySigner {
  fn default() -> Self {
    Self::new()
  }
}

impl PrivateKeySigner {
  pub fn new() -> Self {
    Self(Arc::new(Keys::generate()))
  }

  pub fn from_key(key: &str) -> Result<Self, SignerError> {
    SecretKey::parse(key)
      .map(Self::from_secret)
      .map_err(|_| SignerError::InvalidPrivateKey)
  }

  pub fn from_bytes(key: &[u8]) -> Result<Self, SignerError> {
    SecretKey::from_slice(key)
      .map(Self::from_secret)
      .map_err(|_| SignerError::InvalidPrivateKey)
  }

  pub fn from_secret(key: SecretKey) -> Self {
    Self(Arc::new(Keys::new(key)))
  }

  pub fn from_words_with_options(
    words: &str,
    options: SeedWordsSignerOptions<'_>,
  ) -> Result<Self, SignerError> {
    bip39::Mnemonic::parse_in(options.wordlist, words).or(Err(SignerError::InvalidMnemonic))?;
    Self::from_words(words, options.account, options.passphrase)
  }

  pub fn from_words(
    words: &str,
    account: u32,
    passphrase: Option<&str>,
  ) -> Result<Self, SignerError> {
    use nostr::bip39::Mnemonic;
    use std::borrow::Cow;
    let mut phrase = Cow::Borrowed(words);
    Mnemonic::normalize_utf8_cow(&mut phrase);
    let mut password = Cow::Borrowed(passphrase.unwrap_or_default());
    Mnemonic::normalize_utf8_cow(&mut password);
    let keys = Keys::from_mnemonic_with_account(&*phrase, Some(&*password), Some(account))
      .map_err(|_| SignerError::InvalidMnemonic)?;
    Ok(Self(Arc::new(keys)))
  }

  // The newer NIP-44 codec supports the extended length prefix. Keep its
  // key types private so other Nostr APIs continue to use a single version.
  fn nip44_keys(&self, pubkey: &str) -> Result<(Nip44SecretKey, Nip44PublicKey), SignerError> {
    let peer = Nip44PublicKey::from_byte_array(public_key(pubkey)?.to_bytes());
    Nip44SecretKey::from_slice(self.0.secret_key().as_secret_bytes())
      .map(|secret| (secret, peer))
      .or(Err(SignerError::InvalidPrivateKey))
  }

  pub fn public_key(&self) -> String {
    self.0.public_key().to_hex()
  }

  pub fn key(&self) -> zeroize::Zeroizing<[u8; 32]> {
    zeroize::Zeroizing::new(self.0.secret_key().to_secret_bytes())
  }

  /// Explicit secret export for account persistence. The caller owns the returned secret.
  pub fn secret_key_hex(&self) -> String {
    self.0.secret_key().to_secret_hex()
  }
}

pub type SimpleSigner = PrivateKeySigner;
pub type SeedWordsSigner = PrivateKeySigner;

#[async_trait]
impl Signer for PrivateKeySigner {
  fn supports_nip04(&self) -> bool {
    true
  }
  fn supports_nip44(&self) -> bool {
    true
  }

  fn get_known_public_key(&self) -> Option<String> {
    Some(self.public_key())
  }

  async fn get_public_key(&self) -> Result<String, SignerError> {
    Ok(self.public_key())
  }

  async fn sign_event(&self, template: EventTemplate) -> Result<Event, SignerError> {
    let signed = unsigned_event(&template, self.0.public_key())?
      .sign_with_keys(&self.0)
      .or(Err(SignerError::InvalidEvent))?;
    Ok(Event {
      pubkey: signed.pubkey.to_hex(),
      id: signed.id.to_hex(),
      sig: signed.sig.to_string(),
      created_at: template.created_at,
      kind: template.kind,
      tags: template.tags,
      content: template.content,
    })
  }

  async fn nip04_encrypt(&self, pubkey: &str, plaintext: &str) -> Result<String, SignerError> {
    nip04::encrypt(self.0.secret_key(), &public_key(pubkey)?, plaintext)
      .map_err(|_| SignerError::Encryption)
  }

  async fn nip04_decrypt(&self, pubkey: &str, ciphertext: &str) -> Result<String, SignerError> {
    nip04::decrypt(self.0.secret_key(), &public_key(pubkey)?, ciphertext)
      .map_err(|_| SignerError::Decryption)
  }

  async fn nip44_encrypt(&self, pubkey: &str, plaintext: &str) -> Result<String, SignerError> {
    let (secret, peer) = self.nip44_keys(pubkey)?;
    nip44::encrypt(&secret, &peer, plaintext, nip44::Version::V2)
      .map_err(|_| SignerError::Encryption)
  }

  async fn nip44_decrypt(&self, pubkey: &str, ciphertext: &str) -> Result<String, SignerError> {
    let (secret, peer) = self.nip44_keys(pubkey)?;
    nip44::decrypt(&secret, &peer, ciphertext).map_err(|_| SignerError::Decryption)
  }
}

#[derive(Clone, Debug)]
pub struct ReadonlySigner(PublicKey);

impl ReadonlySigner {
  pub fn new(pubkey: &str) -> Result<Self, SignerError> {
    public_key(pubkey).map(Self)
  }

  pub fn from_pubkey(pubkey: &str) -> Result<Self, SignerError> {
    PublicKey::parse(pubkey)
      .or_else(|_| Nip19Profile::from_bech32(pubkey).map(|p| p.public_key))
      .map(Self)
      .map_err(|_| SignerError::InvalidPublicKey)
  }

  pub fn public_key(&self) -> String {
    self.0.to_hex()
  }
}

#[async_trait]
impl Signer for ReadonlySigner {
  fn get_known_public_key(&self) -> Option<String> {
    Some(self.public_key())
  }

  async fn get_public_key(&self) -> Result<String, SignerError> {
    Ok(self.public_key())
  }
}

mod password;
pub use password::PasswordSigner;

mod interop;
pub use interop::*;

#[cfg(test)]
mod tests;

mod passkey;
pub use SignerError::{
  ExtensionMissing as ExtensionMissingError, Mismatch as ExtensionPubkeyMismatchError,
  Mismatch as PasskeyMismatchError, PasskeyCancelled as PasskeyCancelledError,
  PasskeyPrfUnsupported as PasskeyPrfUnsupportedError,
};
pub use passkey::*;

mod host;
pub use host::*;

pub mod helpers;
pub use helpers::*;

mod connect;
pub use connect::*;

/// Optional protocol views mirror the two encryption capabilities of an ISigner.
pub trait SignerExt: Signer {
  fn nip04(&self) -> Option<Cipher<'_, Self>> {
    self.supports_nip04().then_some(Cipher {
      signer: self,
      protocol: crate::helpers::EncryptionMethod::Nip04,
    })
  }

  fn nip44(&self) -> Option<Cipher<'_, Self>> {
    self.supports_nip44().then_some(Cipher {
      signer: self,
      protocol: crate::helpers::EncryptionMethod::Nip44,
    })
  }
}

impl<S: Signer + ?Sized> SignerExt for S {}

pub struct Cipher<'a, S: ?Sized> {
  signer: &'a S,
  protocol: crate::helpers::EncryptionMethod,
}

impl<S: Signer + ?Sized> Cipher<'_, S> {
  pub async fn encrypt(&self, key: &str, plaintext: &str) -> Result<String, SignerError> {
    match self.protocol {
      crate::helpers::EncryptionMethod::Nip04 => self.signer.nip04_encrypt(key, plaintext).await,
      crate::helpers::EncryptionMethod::Nip44 => self.signer.nip44_encrypt(key, plaintext).await,
    }
  }

  pub async fn decrypt(&self, key: &str, ciphertext: &str) -> Result<String, SignerError> {
    match self.protocol {
      crate::helpers::EncryptionMethod::Nip04 => self.signer.nip04_decrypt(key, ciphertext).await,
      crate::helpers::EncryptionMethod::Nip44 => self.signer.nip44_decrypt(key, ciphertext).await,
    }
  }
}

mod serial;
pub use serial::*;
