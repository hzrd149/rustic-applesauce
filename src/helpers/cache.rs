use crate::Event;
use indexmap::IndexSet;
use serde::Serialize;
use std::{any::Any, collections::HashMap, fmt, ops::Deref, sync::Arc};

use super::{get_replaceable_identifier, is_replaceable};

pub const GIFT_WRAP_SYMBOL: &str = "gift-wrap";
pub const SEAL_SYMBOL: &str = "seal";
pub const RUMOR_SYMBOL: &str = "rumor";
pub const EVENT_STORE_SYMBOL: &str = "event-store";
pub const EVENT_UID_SYMBOL: &str = "event-uid";
pub const EVENT_INDEXABLE_TAGS_SYMBOL: &str = "indexable-tags";
pub const VERIFIED_SYMBOL: &str = "verified";
pub const FROM_CACHE_SYMBOL: &str = "from-cache";
pub const SEEN_RELAYS_SYMBOL: &str = "seen-relays";
pub const REPLACEABLE_ADDRESS_SYMBOL: &str = "replaceable-address";
pub const REPLACEABLE_IDENTIFIER_SYMBOL: &str = "replaceable-identifier";
pub const EXPIRATION_TIMESTAMP_SYMBOL: &str = "expiration-timestamp";
pub const CONTACTS_RELAYS_SYMBOL: &str = "contacts-relays";
pub const PUBLIC_CONTACTS_SYMBOL: &str = "public-contacts";
pub const HIDDEN_CONTACTS_SYMBOL: &str = "hidden-contacts";
pub const PROFILE_CONTENT_SYMBOL: &str = "profile-content";
pub const MAILBOXES_INBOXES_SYMBOL: &str = "mailboxes-inboxes";
pub const MAILBOXES_OUTBOXES_SYMBOL: &str = "mailboxes-outboxes";
pub const ENCRYPTED_CONTENT_SYMBOL: &str = "encrypted-content";
pub const HIDDEN_CONTENT_SYMBOL: &str = ENCRYPTED_CONTENT_SYMBOL;
pub const ENCRYPTED_CONTENT_FROM_CACHE_SYMBOL: &str = "encrypted-content-from-cache";
pub const HIDDEN_TAGS_SYMBOL: &str = "hidden-tags";
pub(crate) const WALLET_SPENT_LOCALLY_SYMBOL: &str = "wallet-spent-locally";
pub(crate) const WALLET_PENDING_PUBLISH_SYMBOL: &str = "wallet-pending-publish";
pub const PRESERVE_EVENT_SYMBOLS: &[&str] = &[
  ENCRYPTED_CONTENT_SYMBOL,
  GIFT_WRAP_SYMBOL,
  SEAL_SYMBOL,
  RUMOR_SYMBOL,
];

type Values = HashMap<&'static str, Arc<dyn Any + Send + Sync>>;

// An owned snapshot shares opaque metadata until the first write. Neither the
// metadata nor a store callback is exposed through Debug or event serialization.
#[derive(Clone, Default)]
pub struct ValueCache(Arc<Values>);

impl fmt::Debug for ValueCache {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("ValueCache")
      .field("entries", &self.0.len())
      .finish()
  }
}

impl ValueCache {
  pub fn is_empty(&self) -> bool {
    self.0.is_empty()
  }

  pub fn get<T: 'static>(&self, key: &str) -> Option<&T> {
    let value = self.0.get(key)?;
    value
      .downcast_ref()
      .or_else(|| Self::sensitive_value(key, value.as_ref())?.downcast_ref())
  }

  fn sensitive_value<'a>(key: &str, value: &'a dyn Any) -> Option<&'a dyn Any> {
    // Keep ownership of sensitive buffers in Zeroizing while exposing the
    // same borrowed value type as ordinary cached strings and tag lists.
    match key {
      ENCRYPTED_CONTENT_SYMBOL => Some(&**value.downcast_ref::<zeroize::Zeroizing<String>>()?),
      HIDDEN_TAGS_SYMBOL => Some(&**value.downcast_ref::<zeroize::Zeroizing<super::Tags>>()?),
      _ => None,
    }
  }

  pub fn set<T: Send + Sync + 'static>(&mut self, key: &'static str, value: T) {
    Arc::make_mut(&mut self.0).insert(key, Arc::new(value));
  }

  fn unique_mut<T: 'static>(&mut self, key: &str) -> Option<&mut T> {
    let value = Arc::get_mut(&mut self.0)?.get_mut(key)?;
    Arc::get_mut(value)?.downcast_mut()
  }

  pub fn remove(&mut self, key: &str) -> bool {
    Arc::make_mut(&mut self.0).remove(key).is_some()
  }

  pub fn contains(&self, key: &str) -> bool {
    self.0.contains_key(key)
  }

  pub fn copy_missing(&mut self, source: &ValueCache, keys: &[&'static str]) -> bool {
    let mut changed = false;
    for &key in keys {
      if let Some(value) = source.0.get(key)
        && !self.contains(key)
      {
        Arc::make_mut(&mut self.0).insert(key, value.clone());
        if key == ENCRYPTED_CONTENT_SYMBOL {
          // A scoped registration and any parsed tags belong to this
          // plaintext. They must survive a same-kind public edit together.
          for related in [
            super::encrypted_content::SETTINGS_KEY,
            HIDDEN_TAGS_SYMBOL,
            HIDDEN_CONTACTS_SYMBOL,
          ] {
            if let Some(value) = source.0.get(related) {
              Arc::make_mut(&mut self.0)
                .entry(related)
                .or_insert_with(|| value.clone());
            }
          }
        }
        changed = true;
      }
    }
    changed
  }
}

#[derive(Clone, Debug)]
pub struct CachedEvent {
  event: Arc<Event>,
  cache: ValueCache,
}

impl From<Event> for CachedEvent {
  fn from(event: Event) -> Self {
    Self::new(event)
  }
}

impl CachedEvent {
  pub fn new(event: Event) -> Self {
    Self {
      event: Arc::new(event),
      cache: ValueCache::default(),
    }
  }
  pub fn into_event(self) -> Event {
    Arc::unwrap_or_clone(self.event)
  }
  pub fn cache(&self) -> &ValueCache {
    &self.cache
  }
  pub fn cache_mut(&mut self) -> &mut ValueCache {
    &mut self.cache
  }

  // Only a CachedEvent carries identity-scoped entries. Converting back to a
  // wire Event drops them, so an edited copy never inherits a stale result.
  pub(crate) fn memo<T: Send + Sync + 'static>(
    &mut self,
    key: &'static str,
    compute: impl FnOnce(&Self) -> T,
  ) -> &T {
    if self.cache.get::<T>(key).is_none() {
      self.cache.set(key, compute(self));
    }
    self
      .cache
      .get(key)
      .expect("just populated with the requested type")
  }

  pub fn get_event_uid(&mut self) -> &str {
    self.memo(EVENT_UID_SYMBOL, super::get_event_uid)
  }
  pub fn get_replaceable_identifier(&mut self) -> &str {
    self.memo(REPLACEABLE_IDENTIFIER_SYMBOL, |e| {
      super::get_replaceable_identifier(e).to_owned()
    })
  }
  pub fn get_replaceable_address(&mut self) -> Option<&str> {
    self
      .memo(REPLACEABLE_ADDRESS_SYMBOL, super::get_replaceable_address)
      .as_deref()
  }
  pub fn get_expiration_timestamp(&mut self) -> Option<u64> {
    *self.memo(EXPIRATION_TIMESTAMP_SYMBOL, super::get_expiration_timestamp)
  }
  pub fn get_indexable_tags(&mut self) -> &IndexSet<String> {
    self.memo(EVENT_INDEXABLE_TAGS_SYMBOL, super::get_indexable_tags)
  }
  pub fn get_profile_content(&mut self) -> Option<&super::ProfileContent> {
    self
      .memo(PROFILE_CONTENT_SYMBOL, |e| super::get_profile_content(e))
      .as_ref()
  }
  pub fn get_public_contacts(&mut self) -> &[super::ProfilePointer] {
    self.memo(PUBLIC_CONTACTS_SYMBOL, |e| super::get_public_contacts(e))
  }
  pub fn get_hidden_contacts(&mut self) -> Option<&[super::ProfilePointer]> {
    if !super::is_hidden_tags_unlocked(self) {
      return None;
    }
    self
      .memo(HIDDEN_CONTACTS_SYMBOL, super::get_hidden_contacts)
      .as_deref()
  }
  pub fn get_relays_from_contacts_event(
    &mut self,
  ) -> Option<&indexmap::IndexMap<String, &'static str>> {
    self
      .memo(CONTACTS_RELAYS_SYMBOL, |e| {
        super::get_relays_from_contacts_event(e)
      })
      .as_ref()
  }
  pub fn get_inboxes(&mut self) -> &[String] {
    self.memo(MAILBOXES_INBOXES_SYMBOL, |e| super::get_inboxes(e))
  }
  pub fn get_outboxes(&mut self) -> &[String] {
    self.memo(MAILBOXES_OUTBOXES_SYMBOL, |e| super::get_outboxes(e))
  }
}

impl Deref for CachedEvent {
  type Target = Event;
  fn deref(&self) -> &Self::Target {
    &self.event
  }
}

impl AsRef<Event> for CachedEvent {
  fn as_ref(&self) -> &Event {
    self
  }
}

impl Serialize for CachedEvent {
  fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
    self.event.serialize(serializer)
  }
}

pub fn get_cached_value<'a, T: 'static>(event: &'a CachedEvent, key: &str) -> Option<&'a T> {
  event.cache.get(key)
}

pub fn set_cached_value<T: Send + Sync + 'static>(
  event: &mut CachedEvent,
  key: &'static str,
  value: T,
) {
  event.cache.set(key, value);
}

pub fn get_or_compute_cached_value<'a, T: Send + Sync + 'static>(
  event: &'a mut CachedEvent,
  key: &'static str,
  compute: impl FnOnce() -> T,
) -> &'a T {
  event.memo(key, |_| compute())
}

pub fn remove_cached_value(event: &mut CachedEvent, key: &str) -> bool {
  event.cache.remove(key)
}
pub use remove_cached_value as delete_cached_value;

pub fn add_seen_relay<'a>(event: &'a mut CachedEvent, relay: &str) -> &'a IndexSet<String> {
  if !is_from_relay(event, relay) {
    if let Some(relays) = event
      .cache
      .unique_mut::<IndexSet<String>>(SEEN_RELAYS_SYMBOL)
    {
      relays.insert(relay.to_owned());
    } else {
      let mut relays = get_seen_relays(event).cloned().unwrap_or_default();
      relays.insert(relay.to_owned());
      event.cache.set(SEEN_RELAYS_SYMBOL, relays);
    }
  }
  get_seen_relays(event).expect("seen relay set was just installed")
}

pub fn get_seen_relays(event: &CachedEvent) -> Option<&IndexSet<String>> {
  event.cache.get(SEEN_RELAYS_SYMBOL)
}
pub fn is_from_relay(event: &CachedEvent, relay: &str) -> bool {
  get_seen_relays(event).is_some_and(|s| s.contains(relay))
}
pub fn mark_from_cache(event: &mut CachedEvent) {
  event.cache.set(FROM_CACHE_SYMBOL, true);
}
pub fn is_from_cache(event: &CachedEvent) -> bool {
  event.cache.get::<bool>(FROM_CACHE_SYMBOL) == Some(&true)
}

// This explicit test marker never changes cryptographic verification.
pub fn fake_verify_event(event: &mut CachedEvent) -> bool {
  event.cache.set(VERIFIED_SYMBOL, true);
  true
}

pub type EventUpdateHandler = Arc<dyn Fn(&CachedEvent) + Send + Sync>;

pub fn set_parent_event_store(
  event: &mut CachedEvent,
  notify: impl Fn(&CachedEvent) + Send + Sync + 'static,
) {
  event
    .cache
    .set(EVENT_STORE_SYMBOL, Arc::new(notify) as EventUpdateHandler);
}

pub fn get_parent_event_store(event: &CachedEvent) -> Option<&EventUpdateHandler> {
  event.cache.get(EVENT_STORE_SYMBOL)
}

pub fn notify_event_update(event: &CachedEvent) {
  if let Some(notify) = get_parent_event_store(event) {
    notify(event);
  }
}

pub fn merge_cached_event(target: &mut CachedEvent, source: &CachedEvent) -> bool {
  if target.kind != source.kind
    || target.pubkey != source.pubkey
    || (target.id != source.id
      && (!is_replaceable(source.kind)
        || get_replaceable_identifier(target) != get_replaceable_identifier(source)))
  {
    return false;
  }
  let mut changed = target
    .cache
    .copy_missing(&source.cache, &[FROM_CACHE_SYMBOL]);
  if let Some(relays) = get_seen_relays(source) {
    for relay in relays {
      if !is_from_relay(target, relay) {
        add_seen_relay(target, relay);
        changed = true;
      }
    }
  }
  // An older version of the same coordinate can contribute provenance, but
  // its verification result and decrypted content belong only to that version.
  if target.event == source.event {
    changed |= target.cache.copy_missing(
      &source.cache,
      &[
        VERIFIED_SYMBOL,
        WALLET_SPENT_LOCALLY_SYMBOL,
        WALLET_PENDING_PUBLISH_SYMBOL,
      ],
    );
    if target
      .cache
      .copy_missing(&source.cache, &[ENCRYPTED_CONTENT_SYMBOL])
    {
      // Provenance belongs to this plaintext. A duplicate read from storage
      // must not suppress a write of newer, locally decrypted content.
      if source.cache.contains(ENCRYPTED_CONTENT_FROM_CACHE_SYMBOL) {
        target.cache.set(ENCRYPTED_CONTENT_FROM_CACHE_SYMBOL, true);
      } else {
        target.cache.remove(ENCRYPTED_CONTENT_FROM_CACHE_SYMBOL);
      }
      changed = true;
    }
  }
  changed
}
