use crate::{
  Event,
  factory::EventTemplate,
  signers::{PrivateKeySigner, Signer, SignerError},
};
use lru::LruCache;
use nostr::{
  FromBech32, Keys, SecretKey, ToBech32,
  nips::{nip19, nip49},
};
use nostr_nip44::{
  error::Error,
  key::{PublicKey as Peer, SecretKey as LocalKey},
};
use std::num::NonZeroUsize;
use zeroize::Zeroizing;

pub use nostr::nips::nip04;
pub use nostr_nip44::nips::nip44;

pub trait SecretKeyInput {
  fn to_secret_key(&self) -> Option<SecretKey>;
}

impl<T: SecretKeyInput + ?Sized> SecretKeyInput for &T {
  fn to_secret_key(&self) -> Option<SecretKey> {
    (**self).to_secret_key()
  }
}

impl SecretKeyInput for str {
  fn to_secret_key(&self) -> Option<SecretKey> {
    SecretKey::parse(self).ok()
  }
}

impl SecretKeyInput for String {
  fn to_secret_key(&self) -> Option<SecretKey> {
    self.as_str().to_secret_key()
  }
}

impl SecretKeyInput for [u8] {
  fn to_secret_key(&self) -> Option<SecretKey> {
    SecretKey::from_slice(self).ok()
  }
}

impl<const N: usize> SecretKeyInput for [u8; N] {
  fn to_secret_key(&self) -> Option<SecretKey> {
    self.as_slice().to_secret_key()
  }
}

impl SecretKeyInput for Vec<u8> {
  fn to_secret_key(&self) -> Option<SecretKey> {
    self.as_slice().to_secret_key()
  }
}

pub fn normalize_to_secret_key(value: impl SecretKeyInput) -> Option<SecretKey> {
  value.to_secret_key()
}

pub fn generate_secret_key() -> SecretKey {
  SecretKey::generate()
}

pub fn get_public_key(key: &SecretKey) -> String {
  Keys::new(key.clone()).public_key().to_hex()
}

pub async fn finalize_event(
  template: EventTemplate,
  key: &SecretKey,
) -> Result<Event, SignerError> {
  PrivateKeySigner::from_secret(key.clone())
    .sign_event(template)
    .await
}

pub fn encrypt_secret_key(key: &SecretKey, password: &str) -> Result<String, nip19::Error> {
  key
    .encrypt(password)
    .map_err(nip19::Error::from)
    .and_then(|encrypted| encrypted.to_bech32())
}

pub fn decrypt_secret_key(text: &str, password: &str) -> Result<SecretKey, nip19::Error> {
  Ok(nip49::EncryptedSecretKey::from_bech32(text)?.decrypt(password)?)
}

// Owned by a single secret key. Dropping this cache or evicting an entry
// also clears the corresponding conversation key from the cache's memory.
pub struct ConversationKeyCache {
  secret: LocalKey,
  peers: LruCache<Peer, Zeroizing<[u8; 32]>>,
}

impl ConversationKeyCache {
  pub fn new(key: &SecretKey) -> Self {
    let secret = LocalKey::from_slice(key.as_secret_bytes()).expect("validated nostr secret");
    Self {
      secret,
      peers: LruCache::new(NonZeroUsize::new(1000).expect("positive capacity")),
    }
  }
}

pub fn get_cached_conversation_key<'a>(
  cache: &'a mut ConversationKeyCache,
  peer: &str,
) -> Result<&'a [u8; 32], Error> {
  let public = Peer::from_hex(peer)?;
  let key = cache.peers.try_get_or_insert(public, || {
    let key = nip44::v2::ConversationKey::derive(&cache.secret, &public)?;
    Ok::<_, Error>(Zeroizing::new(
      key.as_bytes().try_into().expect("32-byte conversation key"),
    ))
  })?;
  Ok(key)
}
