use super::{
  CachedEvent, ENCRYPTED_CONTENT_FROM_CACHE_SYMBOL, ENCRYPTED_CONTENT_SYMBOL, EVENT_STORE_SYMBOL,
  FROM_CACHE_SYMBOL, SEEN_RELAYS_SYMBOL, VERIFIED_SYMBOL, ValueCache, get_cached_value,
  notify_event_update, set_cached_value,
};
use crate::Event;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use zeroize::Zeroizing;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EncryptionMethod {
  Nip04,
  Nip44,
}

pub const HIDDEN_TAGS_KINDS: &[u64] = &[
  375, 7376, 10000, 10003, 10004, 10005, 10007, 10009, 10015, 10017, 10018, 10030, 10040, 10086,
  17375, 30000, 30002, 30003, 30004, 30015, 31129,
];

pub static HIDDEN_CONTENT_KINDS: std::sync::LazyLock<indexmap::IndexSet<u64>> =
  std::sync::LazyLock::new(|| {
    [30024, 7375, 23194, 23195, 23196, 23197, 24133, 30078]
      .into_iter()
      .chain(HIDDEN_TAGS_KINDS.iter().copied())
      .collect()
  });

pub fn can_have_hidden_tags(kind: u64) -> bool {
  HIDDEN_TAGS_KINDS.contains(&kind)
}
pub fn can_have_hidden_content(kind: u64) -> bool {
  HIDDEN_CONTENT_KINDS.contains(&kind)
}
pub fn can_have_encrypted_content(kind: u64) -> bool {
  matches!(kind, 4 | 13 | 1059) || can_have_hidden_content(kind)
}

pub fn encryption_method(kind: u64) -> Option<EncryptionMethod> {
  if !can_have_encrypted_content(kind) {
    return None;
  }
  Some(match kind {
    13 | 375 | 1059 | 7375 | 7376 | 10017 | 10018 | 10030 | 10040 | 17375 | 23194 | 23197
    | 24133 | 30078 | 31129 => EncryptionMethod::Nip44,
    _ => EncryptionMethod::Nip04,
  })
}

pub fn is_nip04_encrypted(ciphertext: &str) -> bool {
  let len = ciphertext.len();
  len >= 28 && &ciphertext.as_bytes()[len - 28..len - 24] == b"?iv="
}

pub fn has_encrypted_content(event: &Event) -> bool {
  !event.content.is_empty()
}
pub fn has_hidden_content(event: &Event) -> bool {
  can_have_hidden_content(event.kind) && has_encrypted_content(event)
}
pub fn has_hidden_tags(event: &Event) -> bool {
  can_have_hidden_tags(event.kind) && has_encrypted_content(event)
}

pub(crate) fn js_string(value: &Value) -> String {
  match value {
    Value::String(s) => s.clone(),
    Value::Array(values) => values
      .iter()
      .map(|v| {
        if v.is_null() {
          String::new()
        } else {
          js_string(v)
        }
      })
      .collect::<Vec<_>>()
      .join(","),
    Value::Object(_) => "[object Object]".into(),
    // JS String(number) uses binary64, folds negative zero and uses an
    // exponent only outside the inclusive 1e-6 to exclusive 1e21 range.
    other => match other.as_f64() {
      Some(0.0) => "0".into(),
      Some(v) if v.abs() < 1e-6 => format!("{v:e}"),
      Some(v) if v.abs() >= 1e21 => format!("{v:e}").replace('e', "e+"),
      Some(v) => v.to_string(),
      None => other.to_string(),
    },
  }
}

pub fn parse_hidden_tags(input: &str) -> Option<Vec<Vec<String>>> {
  let list: Vec<Value> = serde_json::from_str(input).ok()?;
  Some(
    list
      .iter()
      .filter_map(Value::as_array)
      .map(|t| t.iter().map(js_string).collect())
      .collect(),
  )
}

pub fn get_encrypted_content(event: &CachedEvent) -> Option<&str> {
  get_cached_value::<String>(event, ENCRYPTED_CONTENT_SYMBOL).map(String::as_str)
}

pub fn get_hidden_content(event: &CachedEvent) -> Option<&str> {
  if !settings(event).is_some_and(|s| s.content) {
    return None;
  }
  get_encrypted_content(event)
}

pub fn get_hidden_tags(event: &CachedEvent) -> Option<&[Vec<String>]> {
  if !settings(event).is_some_and(|s| s.tags) {
    return None;
  }
  get_cached_value::<super::Tags>(event, super::HIDDEN_TAGS_SYMBOL).map(Vec::as_slice)
}

pub fn is_encrypted_content_unlocked(event: &CachedEvent) -> bool {
  get_encrypted_content(event).is_some()
}
pub fn is_hidden_content_unlocked(event: &CachedEvent) -> bool {
  get_hidden_content(event).is_some()
}
pub fn is_hidden_tags_unlocked(event: &CachedEvent) -> bool {
  get_hidden_tags(event).is_some()
}

pub fn mark_encrypted_content_from_cache(event: &mut CachedEvent) {
  set_cached_value(event, ENCRYPTED_CONTENT_FROM_CACHE_SYMBOL, true);
}

pub fn is_encrypted_content_from_cache(event: &CachedEvent) -> bool {
  event.cache().contains(ENCRYPTED_CONTENT_FROM_CACHE_SYMBOL)
}

// Invalidate all derived caches when plaintext changes, including any
// application-specific decoded payloads. Keep delivery and store metadata.
fn invalidate(event: &mut CachedEvent) {
  let mut fresh = ValueCache::default();
  fresh.copy_missing(
    event.cache(),
    &[
      SETTINGS_KEY,
      EVENT_STORE_SYMBOL,
      VERIFIED_SYMBOL,
      FROM_CACHE_SYMBOL,
      SEEN_RELAYS_SYMBOL,
      super::WALLET_SPENT_LOCALLY_SYMBOL,
      super::WALLET_PENDING_PUBLISH_SYMBOL,
    ],
  );
  *event.cache_mut() = fresh;
}

pub(crate) fn set_plaintext(event: &mut CachedEvent, text: String, restored: bool) {
  let tags = if settings(event).is_some_and(|s| s.tags) {
    parse_hidden_tags(&text).map(Zeroizing::new)
  } else {
    None
  };
  invalidate(event);
  if restored {
    mark_encrypted_content_from_cache(event);
  }
  if let Some(tags) = tags {
    set_cached_value(event, super::HIDDEN_TAGS_SYMBOL, tags);
    if event.kind == 3 {
      // Rust's read-only is_hidden_contacts_unlocked guard cannot populate
      // a memo, so make it available before observers see the unlock.
      let _ = event.get_hidden_contacts();
    }
  }
  set_cached_value(event, ENCRYPTED_CONTENT_SYMBOL, Zeroizing::new(text));
  notify_event_update(event);
}

pub fn set_encrypted_content_cache(event: &mut CachedEvent, text: String) {
  set_plaintext(event, text, false);
}

pub fn lock_encrypted_content(event: &mut CachedEvent) {
  invalidate(event);
  notify_event_update(event);
}

pub use lock_encrypted_content as lock_hidden_content;
pub use lock_encrypted_content as lock_hidden_tags;

use crate::signers::{Signer, SignerError};
use async_trait::async_trait;
use std::collections::HashMap;

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ContentError {
  #[error("Event kind does not support this operation")]
  Unsupported,
  #[error("Invalid hidden tags")]
  Malformed,
  #[error("Encrypted content storage failed: {0}")]
  Storage(String),
  #[error(transparent)]
  Signer(#[from] SignerError),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Settings {
  method: EncryptionMethod,
  content: bool,
  tags: bool,
}

impl Settings {
  fn new(kind: u64, method: EncryptionMethod) -> Self {
    Self {
      method,
      content: can_have_hidden_content(kind),
      tags: can_have_hidden_tags(kind),
    }
  }
}

pub(super) const SETTINGS_KEY: &str = "encryption-settings";

// Scoped overrides keep independent accounts and tests from silently changing
// each other's policy. apply() snapshots the policy for one event.
#[derive(Clone, Default, Debug)]
pub struct EncryptionRegistry(HashMap<u64, Settings>);

impl EncryptionRegistry {
  fn register(&mut self, kind: u64, method: EncryptionMethod) -> &mut Settings {
    let settings = self
      .0
      .entry(kind)
      .or_insert_with(|| Settings::new(kind, method));
    settings.method = method;
    settings
  }

  pub fn set_encrypted_content_encryption_method(
    &mut self,
    kind: u64,
    method: EncryptionMethod,
  ) -> u64 {
    self.register(kind, method);
    kind
  }
  pub fn set_hidden_content_encryption_method(
    &mut self,
    kind: u64,
    method: EncryptionMethod,
  ) -> u64 {
    self.register(kind, method).content = true;
    kind
  }
  pub fn set_hidden_tags_encryption_method(&mut self, kind: u64, method: EncryptionMethod) -> u64 {
    let settings = self.register(kind, method);
    settings.content = true;
    settings.tags = true;
    kind
  }
  pub fn encryption_method(&self, kind: u64) -> Option<EncryptionMethod> {
    self
      .0
      .get(&kind)
      .map(|config| config.method)
      .or_else(|| encryption_method(kind))
  }
  pub fn can_have_encrypted_content(&self, kind: u64) -> bool {
    self.encryption_method(kind).is_some()
  }
  pub fn can_have_hidden_content(&self, kind: u64) -> bool {
    self
      .0
      .get(&kind)
      .map_or_else(|| can_have_hidden_content(kind), |config| config.content)
  }
  pub fn can_have_hidden_tags(&self, kind: u64) -> bool {
    self
      .0
      .get(&kind)
      .map_or_else(|| can_have_hidden_tags(kind), |config| config.tags)
  }
  pub fn apply(&self, event: &mut CachedEvent) {
    if let Some(settings) = self.0.get(&event.kind) {
      set_cached_value(event, SETTINGS_KEY, *settings);
    } else {
      event.cache_mut().remove(SETTINGS_KEY);
    }
    invalidate(event);
  }
}

fn settings(event: &CachedEvent) -> Option<Settings> {
  get_cached_value::<Settings>(event, SETTINGS_KEY)
    .copied()
    .or_else(|| encryption_method(event.kind).map(|m| Settings::new(event.kind, m)))
}

pub struct EncryptionMethods<'a> {
  signer: &'a dyn Signer,
  pub method: EncryptionMethod,
}

impl EncryptionMethods<'_> {
  pub async fn encrypt(&self, peer: &str, plaintext: &str) -> Result<String, SignerError> {
    match self.method {
      EncryptionMethod::Nip04 => self.signer.nip04_encrypt(peer, plaintext).await,
      EncryptionMethod::Nip44 => self.signer.nip44_encrypt(peer, plaintext).await,
    }
  }

  pub async fn decrypt(&self, peer: &str, ciphertext: &str) -> Result<String, SignerError> {
    match self.method {
      EncryptionMethod::Nip04 => self.signer.nip04_decrypt(peer, ciphertext).await,
      EncryptionMethod::Nip44 => self.signer.nip44_decrypt(peer, ciphertext).await,
    }
  }
}

pub fn get_encrypted_content_encryption_methods(
  kind: u64,
  signer: &dyn Signer,
  override_method: Option<EncryptionMethod>,
) -> Result<EncryptionMethods<'_>, ContentError> {
  let method = override_method
    .or_else(|| encryption_method(kind))
    .ok_or(ContentError::Unsupported)?;
  let supported = match method {
    EncryptionMethod::Nip04 => signer.supports_nip04(),
    EncryptionMethod::Nip44 => signer.supports_nip44(),
  };
  if !supported {
    return Err(SignerError::Unsupported.into());
  }
  Ok(EncryptionMethods { signer, method })
}

pub use get_encrypted_content_encryption_methods as get_hidden_content_encryption_methods;
pub use get_encrypted_content_encryption_methods as get_hidden_tags_encryption_methods;

pub fn set_hidden_content_cache(event: &mut CachedEvent, text: String) -> Result<(), ContentError> {
  if !settings(event).is_some_and(|s| s.content) {
    return Err(ContentError::Unsupported);
  }
  set_encrypted_content_cache(event, text);
  Ok(())
}

pub fn set_hidden_tags_cache(
  event: &mut CachedEvent,
  tags: Vec<Vec<String>>,
) -> Result<(), ContentError> {
  if !settings(event).is_some_and(|s| s.tags) {
    return Err(ContentError::Unsupported);
  }
  let text = serde_json::to_string(&tags).expect("a string array is JSON");
  set_encrypted_content_cache(event, text);
  Ok(())
}

pub async fn unlock_encrypted_content<'a>(
  event: &'a mut CachedEvent,
  peer: &str,
  signer: &dyn Signer,
) -> Result<&'a str, ContentError> {
  let method = settings(event).ok_or(ContentError::Unsupported)?.method;
  let methods = get_encrypted_content_encryption_methods(event.kind, signer, Some(method))?;
  let text = methods.decrypt(peer, &event.content).await?;
  set_encrypted_content_cache(event, text);
  Ok(get_encrypted_content(event).expect("stored plaintext"))
}

pub async fn unlock_hidden_content_with_method<'a>(
  event: &'a mut CachedEvent,
  signer: &dyn Signer,
  method: Option<EncryptionMethod>,
) -> Result<&'a str, ContentError> {
  let config = settings(event)
    .filter(|s| s.content)
    .ok_or(ContentError::Unsupported)?;
  if !is_encrypted_content_unlocked(event) {
    let methods = get_encrypted_content_encryption_methods(
      event.kind,
      signer,
      Some(method.unwrap_or(config.method)),
    )?;
    let text = methods.decrypt(&event.pubkey, &event.content).await?;
    set_encrypted_content_cache(event, text);
  }
  Ok(get_encrypted_content(event).expect("stored plaintext"))
}

pub async fn unlock_hidden_content<'a>(
  event: &'a mut CachedEvent,
  signer: &dyn Signer,
) -> Result<&'a str, ContentError> {
  unlock_hidden_content_with_method(event, signer, None).await
}

pub async fn unlock_hidden_tags_with_method<'a>(
  event: &'a mut CachedEvent,
  signer: &dyn Signer,
  method: Option<EncryptionMethod>,
) -> Result<&'a [Vec<String>], ContentError> {
  if !settings(event).is_some_and(|s| s.tags) {
    return Err(ContentError::Unsupported);
  }
  unlock_hidden_content_with_method(event, signer, method).await?;
  get_hidden_tags(event).ok_or(ContentError::Malformed)
}

pub async fn unlock_hidden_tags<'a>(
  event: &'a mut CachedEvent,
  signer: &dyn Signer,
) -> Result<&'a [Vec<String>], ContentError> {
  unlock_hidden_tags_with_method(event, signer, None).await
}

pub async fn unlock_hidden_contacts(
  event: &mut CachedEvent,
  signer: &dyn Signer,
) -> Result<Vec<super::ProfilePointer>, ContentError> {
  unlock_hidden_tags(event, signer).await?;
  event
    .get_hidden_contacts()
    .map(<[_]>::to_vec)
    .ok_or(ContentError::Malformed)
}

#[async_trait]
pub trait EncryptedContentCache: Send + Sync {
  async fn get_item(&self, key: &str) -> Result<Option<String>, ContentError>;
  async fn set_item(&self, key: &str, value: &str) -> Result<(), ContentError>;
}

pub async fn restore_encrypted_content<'a>(
  event: &'a mut CachedEvent,
  storage: &dyn EncryptedContentCache,
) -> Result<Option<&'a str>, ContentError> {
  if !is_encrypted_content_unlocked(event)
    && let Some(text) = storage.get_item(&event.id).await?
  {
    super::set_plaintext(event, text, true);
  }
  Ok(get_encrypted_content(event))
}

pub async fn save_encrypted_content(
  event: &CachedEvent,
  storage: &dyn EncryptedContentCache,
) -> Result<bool, ContentError> {
  let Some(text) = get_encrypted_content(event) else {
    return Ok(false);
  };
  storage.set_item(&event.id, text).await?;
  Ok(true)
}

pub async fn get_or_decrypt_encrypted_content<'a, F>(
  event: &'a mut CachedEvent,
  storage: &dyn EncryptedContentCache,
  decrypt: impl FnOnce(&Event) -> F,
) -> Result<&'a str, ContentError>
where
  F: Future<Output = Result<String, ContentError>>,
{
  if restore_encrypted_content(event, storage).await?.is_none() {
    let text = decrypt(event).await?;
    set_encrypted_content_cache(event, text);
    save_encrypted_content(event, storage).await?;
  }
  Ok(get_encrypted_content(event).expect("stored plaintext"))
}
