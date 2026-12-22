pub use crate::helpers::{GIFT_WRAP_SYMBOL, RUMOR_SYMBOL, Rumor, SEAL_SYMBOL};
use crate::{
  Event,
  helpers::{
    CachedEvent, ContentError, delete_cached_value, get_cached_value, get_encrypted_content,
    is_encrypted_content_unlocked, lock_encrypted_content, notify_event_update, set_cached_value,
    unlock_encrypted_content, verify_event, verify_rumor,
  },
  signers::Signer,
};
use indexmap::IndexMap;
use lru::LruCache;
use parking_lot::Mutex;
use serde_json::Value;
use std::{num::NonZeroUsize, sync::Arc};

pub struct UnlockedGiftWrapEvent<'a> {
  pub gift: &'a CachedEvent,
  pub seal: CachedEvent,
  pub rumor: CachedEvent,
}
pub struct UnlockedSeal<'a> {
  pub seal: &'a CachedEvent,
  pub rumor: CachedEvent,
}

impl<'a> TryFrom<&'a CachedEvent> for UnlockedGiftWrapEvent<'a> {
  type Error = GiftWrapError;
  fn try_from(gift: &'a CachedEvent) -> Result<Self, Self::Error> {
    if gift.kind != 1059 || !is_encrypted_content_unlocked(gift) {
      return Err(GiftWrapError::InvalidSeal);
    }
    let seal = get_gift_wrap_seal(gift).ok_or(GiftWrapError::InvalidSeal)?;
    let rumor = get_seal_rumor(&seal).ok_or(GiftWrapError::InvalidRumor)?;
    Ok(Self { gift, seal, rumor })
  }
}
impl<'a> TryFrom<&'a CachedEvent> for UnlockedSeal<'a> {
  type Error = GiftWrapError;
  fn try_from(seal: &'a CachedEvent) -> Result<Self, Self::Error> {
    let rumor = get_seal_rumor(seal).ok_or(GiftWrapError::InvalidRumor)?;
    Ok(Self { seal, rumor })
  }
}
type Parents = Arc<Mutex<IndexMap<String, CachedEvent>>>;

impl CachedEvent {
  pub fn get_rumor_seals(&mut self) -> Vec<CachedEvent> {
    if !is_rumor(self) {
      return Vec::new();
    }
    self
      .memo(SEAL_SYMBOL, |_| Parents::default())
      .lock()
      .values()
      .cloned()
      .collect()
  }

  pub fn get_gift_wrap_seal(&mut self) -> Option<&CachedEvent> {
    let seal = get_gift_wrap_seal(self)?;
    Some(self.memo(SEAL_SYMBOL, |_| seal))
  }

  pub fn get_seal_rumor(&mut self) -> Option<&CachedEvent> {
    let rumor = get_seal_rumor(self)?;
    Some(self.memo(RUMOR_SYMBOL, |_| rumor))
  }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum GiftWrapError {
  #[error(transparent)]
  Content(#[from] ContentError),
  #[error("Failed to read seal in gift wrap")]
  InvalidSeal,
  #[error("Failed to read rumor in gift wrap")]
  InvalidRumor,
}

pub trait RumorShape {
  fn has_rumor_shape(&self) -> bool;
}
impl RumorShape for Event {
  fn has_rumor_shape(&self) -> bool {
    self.id.len() == 64 && self.sig.is_empty() && self.pubkey.len() == 64 && self.created_at > 0
  }
}
impl RumorShape for CachedEvent {
  fn has_rumor_shape(&self) -> bool {
    (**self).has_rumor_shape()
  }
}
impl RumorShape for Rumor {
  fn has_rumor_shape(&self) -> bool {
    self.id.len() == 64 && self.pubkey.len() == 64 && self.template.created_at > 0
  }
}
impl RumorShape for Value {
  fn has_rumor_shape(&self) -> bool {
    self["id"].as_str().is_some_and(|id| id.len() == 64)
      && self.get("sig").is_none()
      && self["pubkey"].as_str().is_some_and(|key| key.len() == 64)
      && self["content"].is_string()
      && self["tags"].is_array()
      && self["created_at"].as_f64().is_some_and(|time| time > 0.0)
  }
}
pub fn is_rumor(event: &impl RumorShape) -> bool {
  event.has_rumor_shape()
}
pub fn is_valid_seal(event: &Event) -> bool {
  event.kind == 13 && verify_event(event)
}

pub fn get_seal_gift_wrap(seal: &CachedEvent) -> Option<CachedEvent> {
  get_cached_value::<CachedEvent>(seal, GIFT_WRAP_SYMBOL).cloned()
}
pub fn get_rumor_seals(rumor: &CachedEvent) -> Vec<CachedEvent> {
  get_cached_value::<Parents>(rumor, SEAL_SYMBOL)
    .map(|p| p.lock().values().cloned().collect())
    .unwrap_or_default()
}
pub fn get_rumor_gift_wraps(rumor: &CachedEvent) -> Vec<CachedEvent> {
  let mut gifts = IndexMap::new();
  for seal in get_rumor_seals(rumor) {
    if let Some(gift) = get_seal_gift_wrap(&seal) {
      gifts.insert(gift.id.clone(), gift);
    }
  }
  gifts.into_values().collect()
}

// Backlinks contain snapshots without their child. This prevents a strong
// reference cycle when the same rumor is addressed to several recipients.
fn link_parent(seal: &CachedEvent, rumor: &mut CachedEvent) {
  let parents = get_cached_value::<Parents>(rumor, SEAL_SYMBOL)
    .cloned()
    .unwrap_or_default();
  let mut parent = seal.clone();
  delete_cached_value(&mut parent, RUMOR_SYMBOL);
  parents.lock().insert(parent.id.clone(), parent);
  set_cached_value(rumor, SEAL_SYMBOL, parents);
}
pub fn link_seal(seal: &mut CachedEvent, rumor: &mut CachedEvent) {
  link_parent(seal, rumor);
  set_cached_value(seal, RUMOR_SYMBOL, rumor.clone());
}
pub fn link_gift_wrap(gift: &mut CachedEvent, seal: &mut CachedEvent, rumor: &mut CachedEvent) {
  let mut parent = gift.clone();
  delete_cached_value(&mut parent, SEAL_SYMBOL);
  set_cached_value(seal, GIFT_WRAP_SYMBOL, parent);
  link_seal(seal, rumor);
  set_cached_value(gift, SEAL_SYMBOL, seal.clone());
}

fn parse_rumor(seal: &CachedEvent) -> Option<CachedEvent> {
  let raw: Value = serde_json::from_str(get_encrypted_content(seal)?).ok()?;
  if !is_rumor(&raw) {
    return None;
  }
  let rumor = Event::from(serde_json::from_value::<Rumor>(raw).ok()?);
  if !verify_rumor(&rumor) || rumor.pubkey != seal.pubkey {
    return None;
  }
  let mut rumor = CachedEvent::new(rumor);
  link_parent(seal, &mut rumor);
  Some(rumor)
}

pub fn get_seal_rumor(seal: &CachedEvent) -> Option<CachedEvent> {
  if !is_valid_seal(seal) {
    return None;
  }
  if let Some(rumor) = get_cached_value::<CachedEvent>(seal, RUMOR_SYMBOL) {
    return (rumor.pubkey == seal.pubkey && verify_rumor(&**rumor)).then(|| rumor.clone());
  }
  parse_rumor(seal)
}
pub fn get_gift_wrap_seal(gift: &CachedEvent) -> Option<CachedEvent> {
  if let Some(seal) = get_cached_value::<CachedEvent>(gift, SEAL_SYMBOL) {
    return is_valid_seal(seal).then(|| seal.clone());
  }
  let parsed: Event = serde_json::from_str(get_encrypted_content(gift)?).ok()?;
  if !is_valid_seal(&parsed) {
    return None;
  }
  let mut seal = CachedEvent::new(parsed);
  set_cached_value(&mut seal, GIFT_WRAP_SYMBOL, gift.clone());
  Some(seal)
}
pub fn get_gift_wrap_cached_rumor(gift: &CachedEvent) -> Option<CachedEvent> {
  get_seal_rumor(&get_gift_wrap_seal(gift)?)
}
pub fn get_gift_wrap_rumor(gift: &CachedEvent) -> Option<Event> {
  get_gift_wrap_cached_rumor(gift).map(CachedEvent::into_event)
}
pub fn is_seal_unlocked(seal: &CachedEvent) -> bool {
  get_seal_rumor(seal).is_some()
}
pub fn is_gift_wrap_unlocked(gift: &CachedEvent) -> bool {
  is_encrypted_content_unlocked(gift)
    && get_gift_wrap_seal(gift)
      .as_ref()
      .is_some_and(is_seal_unlocked)
}

pub async fn unlock_seal(
  seal: &mut CachedEvent,
  signer: &dyn Signer,
) -> Result<CachedEvent, GiftWrapError> {
  if let Some(rumor) = get_seal_rumor(seal) {
    return Ok(rumor);
  }
  if !is_valid_seal(seal) {
    return Err(GiftWrapError::InvalidSeal);
  }
  let pubkey = seal.pubkey.clone();
  let parent = get_seal_gift_wrap(seal);
  unlock_encrypted_content(seal, &pubkey, signer).await?;
  if let Some(gift) = parent {
    set_cached_value(seal, GIFT_WRAP_SYMBOL, gift);
  }
  let mut rumor = parse_rumor(seal).ok_or(GiftWrapError::InvalidRumor)?;
  link_seal(seal, &mut rumor);
  notify_event_update(seal);
  Ok(rumor)
}

pub async fn unlock_gift_wrap(
  gift: &mut CachedEvent,
  signer: &dyn Signer,
) -> Result<CachedEvent, GiftWrapError> {
  unlock_envelope(gift, signer).await.map(|(_, rumor)| rumor)
}

async fn unlock_envelope(
  gift: &mut CachedEvent,
  signer: &dyn Signer,
) -> Result<(CachedEvent, CachedEvent), GiftWrapError> {
  if !is_encrypted_content_unlocked(gift) {
    let pubkey = gift.pubkey.clone();
    unlock_encrypted_content(gift, &pubkey, signer).await?;
  }
  let mut seal = get_gift_wrap_seal(gift).ok_or(GiftWrapError::InvalidSeal)?;
  if let Some(rumor) = get_seal_rumor(&seal) {
    return Ok((seal, rumor));
  }
  let mut rumor = unlock_seal(&mut seal, signer).await?;
  link_gift_wrap(gift, &mut seal, &mut rumor);
  notify_event_update(gift);
  Ok((seal, rumor))
}

pub fn lock_gift_wrap(gift: &mut CachedEvent) {
  if let Some(mut seal) = get_gift_wrap_seal(gift) {
    if let Some(rumor) = get_seal_rumor(&seal)
      && let Some(parents) = get_cached_value::<Parents>(&rumor, SEAL_SYMBOL)
    {
      parents.lock().shift_remove(&seal.id);
    }
    lock_encrypted_content(&mut seal);
  }
  lock_encrypted_content(gift);
}

// A caller-scoped identity map keeps decrypted data isolated between accounts.
// Only verified seals and rumors enter the cache, even on an ID hit.
pub struct GiftWrapEvents {
  events: Mutex<LruCache<String, CachedEvent>>,
}
pub fn internal_gift_wrap_events(capacity: NonZeroUsize) -> GiftWrapEvents {
  GiftWrapEvents {
    events: Mutex::new(LruCache::new(capacity)),
  }
}
impl GiftWrapEvents {
  pub fn reset(&self) {
    self.events.lock().clear()
  }
  pub fn get_event(&self, id: &str) -> Option<CachedEvent> {
    self.events.lock().get(id).cloned()
  }
  pub async fn unlock_gift_wrap(
    &self,
    gift: &mut CachedEvent,
    signer: &dyn Signer,
  ) -> Result<CachedEvent, GiftWrapError> {
    let (mut seal, verified) = unlock_envelope(gift, signer).await?;
    let mut cache = self.events.lock();
    let mut rumor = cache.get(&verified.id).cloned().unwrap_or(verified);
    link_gift_wrap(gift, &mut seal, &mut rumor);
    cache.put(seal.id.clone(), seal);
    cache.put(rumor.id.clone(), rumor.clone());
    Ok(rumor)
  }
  pub fn lock_gift_wrap(&self, gift: &mut CachedEvent) {
    if let Some(seal) = get_gift_wrap_seal(gift) {
      let mut cache = self.events.lock();
      cache.pop(&seal.id);
      if let Some(rumor) = get_seal_rumor(&seal)
        && get_rumor_seals(&rumor).len() <= 1
      {
        cache.pop(&rumor.id);
      }
    }
    lock_gift_wrap(gift)
  }
}
#[cfg(test)]
pub(super) mod fixtures {
  use super::*;
  use crate::{factory::EventTemplate, helpers::get_event_hash, signers::PrivateKeySigner};

  pub fn rumor(sender: &PrivateKeySigner) -> Rumor {
    let mut rumor = Rumor {
      id: String::new(),
      pubkey: sender.public_key(),
      template: EventTemplate {
        kind: 14,
        created_at: 1700000000,
        content: "original".into(),
        tags: vec![],
      },
    };
    rumor.id = get_event_hash(&rumor);
    rumor
  }

  pub async fn encrypted(
    sender: &PrivateKeySigner,
    recipient: &PrivateKeySigner,
    kind: u64,
    text: &str,
  ) -> Event {
    let content = sender
      .nip44_encrypt(&recipient.public_key(), text)
      .await
      .unwrap();
    let tags = if kind == 1059 {
      vec![vec!["p".into(), recipient.public_key()]]
    } else {
      vec![]
    };
    sender
      .sign_event(EventTemplate {
        kind,
        created_at: 1700000000,
        content,
        tags,
      })
      .await
      .unwrap()
  }

  pub async fn gift_for(
    sender: &PrivateKeySigner,
    recipient: &PrivateKeySigner,
    rumor: &Rumor,
  ) -> (CachedEvent, Event) {
    let seal = encrypted(
      sender,
      recipient,
      13,
      &serde_json::to_string(rumor).unwrap(),
    )
    .await;
    let gift = encrypted(
      &PrivateKeySigner::new(),
      recipient,
      1059,
      &serde_json::to_string(&seal).unwrap(),
    )
    .await;
    (gift.into(), seal)
  }
}

#[cfg(test)]
mod tests {
  use super::fixtures::{encrypted, gift_for, rumor};
  use super::*;
  use crate::{helpers::set_encrypted_content_cache, signers::PrivateKeySigner};
  use serde_json::json;

  #[test]
  fn rumor_shapes_distinguish_unsigned_wire_data_and_internal_unsigned_events() {
    let sender = PrivateKeySigner::new();
    let original = rumor(&sender);
    assert!(is_rumor(&original));
    let mut raw = serde_json::to_value(&original).unwrap();
    assert!(is_rumor(&raw));
    raw["sig"] = json!("a".repeat(128));
    assert!(!is_rumor(&raw));
    for malformed in [Value::Null, json!({}), json!({"id":"invalid"})] {
      assert!(!is_rumor(&malformed))
    }
    let mut event = Event::from(original);
    assert!(is_rumor(&event));
    assert!(is_rumor(&CachedEvent::new(event.clone())));
    event.sig = "a".repeat(128);
    assert!(!is_rumor(&event));
  }

  #[tokio::test]
  async fn unlocking_maintains_nested_references_and_relocking_removes_backlinks() {
    let sender = PrivateKeySigner::new();
    let recipient = PrivateKeySigner::new();
    let original = rumor(&sender);
    let (mut gift, raw_seal) = gift_for(&sender, &recipient, &original).await;
    assert!(!is_gift_wrap_unlocked(&gift));
    assert!(UnlockedGiftWrapEvent::try_from(&gift).is_err());
    assert!(get_gift_wrap_rumor(&gift).is_none());
    assert!(get_gift_wrap_seal(&gift).is_none());
    assert!(is_valid_seal(&raw_seal));
    assert!(get_seal_gift_wrap(&raw_seal.clone().into()).is_none());
    let opened = unlock_gift_wrap(&mut gift, &recipient).await.unwrap();
    assert!(is_gift_wrap_unlocked(&gift));
    assert_eq!(opened.content, "original");
    assert_eq!(opened.id, original.id);
    let mut seal = get_gift_wrap_seal(&gift).unwrap();
    let view = UnlockedGiftWrapEvent::try_from(&gift).unwrap();
    assert_eq!(view.seal.id, seal.id);
    assert_eq!(view.gift.id, gift.id);
    assert_eq!(view.rumor.id, opened.id);
    let opened_seal = UnlockedSeal::try_from(&seal).unwrap();
    assert_eq!(opened_seal.seal.id, seal.id);
    assert_eq!(opened_seal.rumor.id, opened.id);
    assert!(is_seal_unlocked(&seal));
    assert_eq!(*seal, raw_seal);
    assert_eq!(*get_seal_gift_wrap(&seal).unwrap(), *gift);
    assert_eq!(*get_seal_rumor(&seal).unwrap(), *opened);
    assert_eq!(get_gift_wrap_rumor(&gift).as_ref(), Some(&*opened));
    assert_eq!(get_rumor_seals(&opened)[0].id, seal.id);
    assert_eq!(get_rumor_gift_wraps(&opened)[0].id, gift.id);
    assert!(std::ptr::eq(&*seal, &**gift.get_gift_wrap_seal().unwrap()));
    assert!(std::ptr::eq(&*opened, &**seal.get_seal_rumor().unwrap()));
    assert!(seal.cache().contains(RUMOR_SYMBOL) && seal.cache().contains(GIFT_WRAP_SYMBOL));
    assert!(gift.cache().contains(SEAL_SYMBOL) && opened.cache().contains(SEAL_SYMBOL));
    for snapshot in [&gift, &seal, &opened] {
      let serialized = serde_json::to_value(snapshot).unwrap();
      for key in [GIFT_WRAP_SYMBOL, SEAL_SYMBOL, RUMOR_SYMBOL] {
        assert!(serialized.get(key).is_none());
      }
      assert!(
        CachedEvent::new(snapshot.clone().into_event())
          .cache()
          .is_empty()
      );
    }
    assert!(
      serde_json::to_value(&seal)
        .unwrap()
        .get(RUMOR_SYMBOL)
        .is_none()
    );
    let wire = gift.clone().into_event();
    assert!(get_gift_wrap_seal(&wire.into()).is_none());
    assert!(std::ptr::eq(
      &*opened,
      &*unlock_gift_wrap(&mut gift, &sender).await.unwrap()
    ));
    assert!(std::ptr::eq(
      &*opened,
      &*unlock_seal(&mut seal, &sender).await.unwrap()
    ));
    lock_gift_wrap(&mut gift);
    assert!(!is_gift_wrap_unlocked(&gift));
    assert!(get_rumor_seals(&opened).is_empty());
    assert!(!gift.cache().contains(SEAL_SYMBOL));
    lock_gift_wrap(&mut gift);
    let mut standalone = CachedEvent::new(raw_seal);
    let alone = unlock_seal(&mut standalone, &recipient).await.unwrap();
    assert_eq!(get_rumor_seals(&alone).len(), 1);
    assert!(get_rumor_gift_wraps(&alone).is_empty());
  }

  #[tokio::test]
  async fn recovering_nested_plaintext_memoizes_only_verified_links_and_reuses_the_parent_set() {
    let sender = PrivateKeySigner::new();
    let recipient = PrivateKeySigner::new();
    let original = rumor(&sender);
    let (mut gift, raw_seal) = gift_for(&sender, &recipient, &original).await;
    assert!(gift.get_gift_wrap_seal().is_none());
    assert!(!gift.cache().contains(SEAL_SYMBOL));
    set_encrypted_content_cache(&mut gift, serde_json::to_string(&raw_seal).unwrap());
    let mut seal = gift.get_gift_wrap_seal().unwrap().clone();
    assert!(gift.get_rumor_seals().is_empty());
    assert!(gift.cache().contains(SEAL_SYMBOL));
    assert_eq!(get_seal_gift_wrap(&seal).unwrap().id, gift.id);
    assert!(seal.get_seal_rumor().is_none());
    assert!(!seal.cache().contains(RUMOR_SYMBOL));
    set_encrypted_content_cache(&mut seal, serde_json::to_string(&original).unwrap());
    assert_eq!(seal.get_seal_rumor().unwrap().id, original.id);
    assert!(seal.cache().contains(RUMOR_SYMBOL));
    let mut fresh = CachedEvent::new(Event::from(original));
    assert!(fresh.get_rumor_seals().is_empty());
    let parents = get_cached_value::<Parents>(&fresh, SEAL_SYMBOL)
      .unwrap()
      .clone();
    link_seal(&mut seal, &mut fresh);
    assert_eq!(fresh.get_rumor_seals()[0].id, seal.id);
    assert!(Arc::ptr_eq(
      &parents,
      get_cached_value(&fresh, SEAL_SYMBOL).unwrap()
    ));
    assert_eq!(parents.lock().len(), 1);
    assert!(CachedEvent::new(fresh.into_event()).cache().is_empty());
  }

  #[tokio::test]
  async fn recipient_scoped_gift_cache_deduplicates_verified_rumors_and_tracks_all_parent_wraps() {
    let sender = PrivateKeySigner::new();
    let bob = PrivateKeySigner::new();
    let charlie = PrivateKeySigner::new();
    let dave = PrivateKeySigner::new();
    let original = rumor(&sender);
    let (mut first, first_seal) = gift_for(&sender, &bob, &original).await;
    let (mut second, second_seal) = gift_for(&sender, &charlie, &original).await;
    let (mut third, _) = gift_for(&sender, &dave, &original).await;
    let cache = internal_gift_wrap_events(NonZeroUsize::new(8).unwrap());
    let a = cache.unlock_gift_wrap(&mut first, &bob).await.unwrap();
    let b = cache.unlock_gift_wrap(&mut second, &charlie).await.unwrap();
    assert!(std::ptr::eq(&*a, &*b));
    assert_eq!(
      get_rumor_seals(&a)
        .into_iter()
        .map(|s| s.id.clone())
        .collect::<Vec<_>>(),
      [first_seal.id.clone(), second_seal.id.clone()]
    );
    assert_eq!(get_rumor_gift_wraps(&a).len(), 2);
    let c = cache.unlock_gift_wrap(&mut third, &dave).await.unwrap();
    assert!(std::ptr::eq(&*a, &*c));
    assert_eq!(get_rumor_seals(&a).len(), 3);
    assert_eq!(get_rumor_gift_wraps(&a).len(), 3);
    assert_eq!(cache.get_event(&first_seal.id).unwrap().kind, 13);
    assert_eq!(cache.get_event(&original.id).unwrap().content, "original");
    cache.lock_gift_wrap(&mut first);
    assert!(cache.get_event(&first_seal.id).is_none());
    cache.lock_gift_wrap(&mut first);
    assert_eq!(get_rumor_gift_wraps(&a).len(), 2);
    cache.lock_gift_wrap(&mut second);
    cache.lock_gift_wrap(&mut third);
    assert!(cache.get_event(&original.id).is_none());
    assert!(get_rumor_seals(&a).is_empty());
    cache.unlock_gift_wrap(&mut third, &dave).await.unwrap();
    cache.reset();
    assert!(cache.get_event(&original.id).is_none());
  }

  #[tokio::test]
  async fn authenticated_wrappers_reject_mismatched_hashes_even_when_an_id_has_been_seen() {
    let sender = PrivateKeySigner::new();
    let recipient = PrivateKeySigner::new();
    let original = rumor(&sender);
    let mut bad = original.clone();
    bad.template.content = "changed".into();
    let (mut invalid, _) = gift_for(&sender, &recipient, &bad).await;
    let (mut valid, verified_seal) = gift_for(&sender, &recipient, &original).await;
    let cache = internal_gift_wrap_events(NonZeroUsize::new(4).unwrap());
    assert_eq!(
      cache
        .unlock_gift_wrap(&mut invalid, &recipient)
        .await
        .unwrap_err(),
      GiftWrapError::InvalidRumor
    );
    assert!(cache.get_event(&original.id).is_none());
    cache
      .unlock_gift_wrap(&mut valid, &recipient)
      .await
      .unwrap();
    assert_eq!(
      cache
        .unlock_gift_wrap(&mut invalid, &recipient)
        .await
        .unwrap_err(),
      GiftWrapError::InvalidRumor
    );
    assert_eq!(cache.get_event(&original.id).unwrap().content, "original");
    let (mut mismatched, _) = gift_for(&PrivateKeySigner::new(), &recipient, &original).await;
    assert_eq!(
      unlock_gift_wrap(&mut mismatched, &recipient)
        .await
        .unwrap_err(),
      GiftWrapError::InvalidRumor
    );
    for change_id in [false, true] {
      let mut rejected = verified_seal.clone();
      if change_id {
        rejected.id = "f".repeat(64);
      } else {
        rejected.content.push('x');
      }
      assert!(!is_valid_seal(&rejected));
      let mut rejected = CachedEvent::new(rejected);
      set_encrypted_content_cache(&mut rejected, serde_json::to_string(&original).unwrap());
      assert!(get_seal_rumor(&rejected).is_none());
      assert_eq!(
        unlock_seal(&mut rejected, &recipient).await.unwrap_err(),
        GiftWrapError::InvalidSeal
      );
      assert!(!rejected.cache().contains(RUMOR_SYMBOL));
    }
    let mut invalid_signature = verified_seal.clone();
    invalid_signature.sig = "0".repeat(128);
    set_encrypted_content_cache(
      &mut invalid,
      serde_json::to_string(&invalid_signature).unwrap(),
    );
    assert!(get_gift_wrap_seal(&invalid).is_none());
    assert_eq!(
      unlock_gift_wrap(&mut invalid, &recipient)
        .await
        .unwrap_err(),
      GiftWrapError::InvalidSeal
    );
    assert!(!invalid.cache().contains(SEAL_SYMBOL));
    assert!(get_gift_wrap_rumor(&invalid).is_none());
    let mut tampered = original.clone();
    tampered.id = "9".repeat(64);
    let (_, mut bad_seal) = gift_for(&sender, &recipient, &tampered).await;
    let mut rejected = CachedEvent::new(bad_seal.clone());
    set_encrypted_content_cache(&mut rejected, serde_json::to_string(&tampered).unwrap());
    assert!(rejected.get_seal_rumor().is_none());
    assert!(!is_seal_unlocked(&rejected));
    assert!(!rejected.cache().contains(RUMOR_SYMBOL));
    assert!(cache.get_event(&tampered.id).is_none());
    bad_seal.id = verified_seal.id.clone();
    set_encrypted_content_cache(&mut invalid, serde_json::to_string(&bad_seal).unwrap());
    assert!(invalid.get_gift_wrap_seal().is_none());
    assert!(!invalid.cache().contains(SEAL_SYMBOL));
    assert_eq!(
      get_seal_gift_wrap(&cache.get_event(&verified_seal.id).unwrap())
        .unwrap()
        .id,
      valid.id
    );
  }

  #[tokio::test]
  async fn malformed_wrapped_payloads_do_not_poison_later_reads_or_other_messages() {
    let alice = PrivateKeySigner::new();
    let bob = PrivateKeySigner::new();
    let original = rumor(&alice);
    let mut invalid = CachedEvent::new(encrypted(&alice, &bob, 13, "not JSON").await);
    assert!(UnlockedSeal::try_from(&invalid).is_err());
    assert!(
      unlock_seal(&mut invalid, &PrivateKeySigner::new())
        .await
        .is_err()
    );
    assert_eq!(
      unlock_seal(&mut invalid, &bob).await.unwrap_err(),
      GiftWrapError::InvalidRumor
    );
    assert!(!invalid.cache().contains(RUMOR_SYMBOL));
    assert!(!is_seal_unlocked(&invalid));
    set_encrypted_content_cache(&mut invalid, "{}".into());
    assert!(get_seal_rumor(&invalid).is_none());
    let mut invalid_tags = json!(original);
    invalid_tags["tags"] = json!([true]);
    assert!(is_rumor(&invalid_tags));
    set_encrypted_content_cache(&mut invalid, invalid_tags.to_string());
    assert!(get_seal_rumor(&invalid).is_none());
    set_encrypted_content_cache(&mut invalid, serde_json::to_string(&original).unwrap());
    assert_eq!(get_seal_rumor(&invalid).unwrap().content, "original");
    let unknown = CachedEvent::new(Event::from(original.clone()));
    assert!(get_rumor_seals(&unknown).is_empty());
    assert!(get_rumor_gift_wraps(&unknown).is_empty());
    let (mut normal, seal) = gift_for(&alice, &bob, &original).await;
    let mut partial = normal.clone();
    set_encrypted_content_cache(&mut partial, "[]".into());
    assert_eq!(
      UnlockedGiftWrapEvent::try_from(&partial).err(),
      Some(GiftWrapError::InvalidSeal)
    );
    set_encrypted_content_cache(&mut partial, serde_json::to_string(&seal).unwrap());
    assert_eq!(
      UnlockedGiftWrapEvent::try_from(&partial).err(),
      Some(GiftWrapError::InvalidRumor)
    );
    let cache = internal_gift_wrap_events(NonZeroUsize::new(1).unwrap());
    cache.lock_gift_wrap(&mut partial);
    assert!(!is_encrypted_content_unlocked(&partial));
    assert!(unlock_gift_wrap(&mut normal, &alice).await.is_err());
    unlock_gift_wrap(&mut normal, &bob).await.unwrap();
    let bad_gift = CachedEvent::new(encrypted(&alice, &bob, 1059, "[]").await);
    let resolved = [bad_gift, normal]
      .iter()
      .filter_map(get_gift_wrap_rumor)
      .collect::<Vec<_>>();
    assert_eq!(resolved.len(), 1);
    assert_eq!(resolved[0].content, "original");
  }
}
