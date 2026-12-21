use std::{
  any::{Any, TypeId},
  fmt,
  num::NonZeroUsize,
  ops::Deref,
  sync::{Arc, OnceLock, Weak},
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use lru::LruCache;
use parking_lot::Mutex;
use thiserror::Error;

use crate::{
  Event, Filter,
  helpers::{
    ProfilePointer, get_address_pointer_for_event, get_event_hash, get_event_pointer_for_event,
    get_event_uid, get_outboxes, get_replaceable_address, is_hex_key, nprofile_encode, npub_encode,
  },
  rx::{ObservableExt, Rx},
  store::EventStore,
};

pub use crate::store::EventLookup as EventReference;

pub const CAST_REF_SYMBOL: &str = "cast-ref";
pub const CASTS_SYMBOL: &str = "casts";
pub const CAST_FAILURES_SYMBOL: &str = "cast-failures";

#[derive(Clone, Debug, Eq, PartialEq, Error)]
pub enum CastError {
  #[error("invalid pubkey")]
  InvalidPubkey,
  #[error("unsupported kind {0}")]
  InvalidKind(u64),
  #[error("invalid event: {0}")]
  InvalidEvent(String),
  #[error("event is not attached to an event store")]
  MissingStore,
}

pub trait Cast: Clone + Send + Sync + 'static {
  fn new(event: Event, store: &EventStore) -> Result<Self, CastError>;
  fn base_mut(&mut self) -> &mut EventCast;
}

// A cast which accepts unsigned rumors must opt in explicitly.
pub trait RumorCast: Cast {}
impl RumorCast for EventCast {}

pub trait CastEventInput<C: Cast>: Into<Event> {}
impl<C: Cast> CastEventInput<C> for Event {}
impl<C: Cast> CastEventInput<C> for crate::helpers::VerifiedEvent {}
impl<C: RumorCast> CastEventInput<C> for crate::helpers::Rumor {}

type Erased = dyn Any + Send + Sync;
type ReferenceKey = (TypeId, String);
type Reference = Arc<OnceLock<Box<Erased>>>;

struct References(Mutex<LruCache<ReferenceKey, Reference>>);

impl Default for References {
  fn default() -> Self {
    Self(Mutex::new(LruCache::new(
      NonZeroUsize::new(128).expect("positive capacity"),
    )))
  }
}

impl References {
  fn get<T: Clone + Send + Sync + 'static>(
    &self,
    key: impl Into<String>,
    store: &EventStore,
    build: impl FnOnce(&EventStore) -> Rx<T>,
  ) -> Rx<T> {
    let slot = self
      .0
      .lock()
      .get_or_insert((TypeId::of::<T>(), key.into()), Reference::default)
      .clone();
    // A reference can build other references. Release the registry lock first.
    slot
      .get_or_init(|| Box::new(build(store)))
      .downcast_ref::<Rx<T>>()
      .expect("reference keys include the concrete type")
      .clone()
  }
}

#[derive(Clone)]
pub struct EventCast {
  pub event: Event,
  pub store: EventStore,
  refs: Arc<References>,
  // Only returned copies retain the prototype. The store holds a weak reference,
  // so dropping the last cast releases the store and all its cached views.
  prototype: Option<Arc<Erased>>,
}

impl PartialEq for EventCast {
  fn eq(&self, other: &Self) -> bool {
    self.event == other.event
  }
}

impl Eq for EventCast {}

impl fmt::Debug for EventCast {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("EventCast")
      .field("id", &self.id())
      .field("kind", &self.kind())
      .finish()
  }
}

impl Cast for EventCast {
  fn new(event: Event, store: &EventStore) -> Result<Self, CastError> {
    Ok(Self::new(event, store))
  }

  fn base_mut(&mut self) -> &mut EventCast {
    self
  }
}

impl EventCast {
  pub fn new(event: Event, store: &EventStore) -> Self {
    Self {
      event,
      store: store.clone(),
      refs: Arc::default(),
      prototype: None,
    }
  }

  pub fn id(&self) -> &str {
    &self.event.id
  }

  pub fn kind(&self) -> u64 {
    self.event.kind
  }

  pub fn uid(&self) -> String {
    get_event_uid(&self.event)
  }

  pub fn created_at(&self) -> Option<SystemTime> {
    UNIX_EPOCH.checked_add(Duration::from_secs(self.event.created_at))
  }

  pub fn author(&self) -> Result<User, CastError> {
    cast_user(self.event.pubkey.as_str(), &self.store)
  }

  pub fn seen(&self) -> Vec<String> {
    self.store.get_seen_relays(self.id())
  }

  pub fn coordinate(&self) -> Option<String> {
    get_replaceable_address(&self.event)
  }

  pub fn replaceable_address(&self) -> Option<String> {
    self.coordinate()
  }

  pub fn pointer(&self) -> EventReference {
    match get_address_pointer_for_event(&self.event, Vec::new()) {
      Some(address) => EventReference::Address(address),
      None => EventReference::Event(get_event_pointer_for_event(&self.event, Vec::new())),
    }
  }

  pub fn reference<T: Clone + Send + Sync + 'static>(
    &self,
    key: impl Into<String>,
    build: impl FnOnce(&EventStore) -> Rx<T>,
  ) -> Rx<T> {
    self.refs.get(key, &self.store, build)
  }
}

type CastKey = (String, String, String);
type CastSlot<C> = OnceLock<Result<C, CastError>>;
type CacheEntry<C> = Result<Weak<CastSlot<C>>, CastError>;

struct CastRegistry<C>(Mutex<LruCache<CastKey, CacheEntry<C>>>);

impl<C> Default for CastRegistry<C> {
  fn default() -> Self {
    Self(Mutex::new(LruCache::new(
      NonZeroUsize::new(1024).expect("positive capacity"),
    )))
  }
}

pub fn cast_event<C: Cast>(
  event: impl CastEventInput<C>,
  store: &EventStore,
) -> Result<C, CastError> {
  let event = event.into();
  // Unverified fixtures and rumors can share an ID with a different wire value.
  // Never reuse a successful validation across such inputs.
  let key = (event.id.clone(), event.sig.clone(), get_event_hash(&event));
  let registry = store.extension::<CastRegistry<C>>();
  let slot = {
    let mut entries = registry.0.lock();
    let live = match entries.get(&key) {
      Some(Err(error)) => return Err(error.clone()),
      Some(Ok(entry)) => entry.upgrade(),
      None => None,
    };
    live.unwrap_or_else(|| {
      let slot = Arc::new(CastSlot::new());
      entries.put(key.clone(), Ok(Arc::downgrade(&slot)));
      slot
    })
  };
  match slot.get_or_init(|| C::new(event, store)).clone() {
    Ok(mut instance) => {
      instance.base_mut().prototype = Some(slot);
      Ok(instance)
    }
    Err(error) => {
      registry.0.lock().put(key, Err(error.clone()));
      Err(error)
    }
  }
}

pub use cast_event as perform_cast;

pub struct PubkeyCast {
  pub pointer: ProfilePointer,
  pub store: EventStore,
  refs: References,
}

impl fmt::Debug for PubkeyCast {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_tuple("PubkeyCast").field(&self.pointer).finish()
  }
}

impl PubkeyCast {
  pub fn cache(store: &EventStore) -> Arc<PubkeyCache> {
    store.extension::<PubkeyCache>()
  }

  pub fn new(pointer: ProfilePointer, store: &EventStore) -> Result<Self, CastError> {
    if !is_hex_key(&pointer.pubkey) {
      return Err(CastError::InvalidPubkey);
    }
    Ok(Self {
      pointer,
      store: store.clone(),
      refs: References::default(),
    })
  }

  pub fn pubkey(&self) -> &str {
    &self.pointer.pubkey
  }

  pub fn reference<T: Clone + Send + Sync + 'static>(
    &self,
    key: impl Into<String>,
    build: impl FnOnce(&EventStore) -> Rx<T>,
  ) -> Rx<T> {
    self.refs.get(key, &self.store, build)
  }
}

type UserKey = (String, Vec<String>);

pub trait PubkeyCastConstructor: Sized + Send + Sync + 'static {
  fn from_base(base: PubkeyCast) -> Result<Self, CastError>;
}

impl PubkeyCastConstructor for PubkeyCast {
  fn from_base(base: PubkeyCast) -> Result<Self, CastError> {
    Ok(base)
  }
}

pub struct PubkeyCache<C = PubkeyCast> {
  entries: Mutex<std::collections::HashMap<UserKey, Weak<C>>>,
}

impl<C> Default for PubkeyCache<C> {
  fn default() -> Self {
    Self {
      entries: Mutex::default(),
    }
  }
}

impl<C> PubkeyCache<C> {
  pub fn get(&self, pointer: &ProfilePointer) -> Option<Arc<C>> {
    self
      .entries
      .lock()
      .get(&(pointer.pubkey.clone(), pointer.relays.clone()))
      .and_then(Weak::upgrade)
  }

  pub fn prune(&self) {
    self
      .entries
      .lock()
      .retain(|_, user| user.strong_count() > 0);
  }
}

pub fn cast_pubkey(
  input: impl Into<ProfilePointer>,
  store: &EventStore,
) -> Result<Arc<PubkeyCast>, CastError> {
  cast_pubkey_as::<PubkeyCast>(input, store)
}

pub fn cast_pubkey_as<C: PubkeyCastConstructor>(
  input: impl Into<ProfilePointer>,
  store: &EventStore,
) -> Result<Arc<C>, CastError> {
  let pointer = input.into();
  let registry = store.extension::<PubkeyCache<C>>();
  if let Some(user) = registry.get(&pointer) {
    return Ok(user);
  }
  let key = (pointer.pubkey.clone(), pointer.relays.clone());
  // User constructors can call other casts. Never hold the cache lock while
  // constructing, and use the winner if another thread inserted the same key.
  let user = Arc::new(C::from_base(PubkeyCast::new(pointer, store)?)?);
  let mut entries = registry.entries.lock();
  if entries.len() == entries.capacity() {
    entries.retain(|_, user| user.strong_count() > 0);
  }
  let slot = entries.entry(key).or_default();
  Ok(slot.upgrade().unwrap_or_else(|| {
    *slot = Arc::downgrade(&user);
    user
  }))
}

pub fn cast_user(input: impl Into<ProfilePointer>, store: &EventStore) -> Result<User, CastError> {
  cast_pubkey(input, store).map(User)
}

#[derive(Clone, Debug)]
pub struct User(Arc<PubkeyCast>);

impl Deref for User {
  type Target = PubkeyCast;

  fn deref(&self) -> &Self::Target {
    &self.0
  }
}

impl PartialEq for User {
  fn eq(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.0, &other.0)
  }
}

impl Eq for User {}

impl User {
  pub fn cache(store: &EventStore) -> Arc<PubkeyCache> {
    PubkeyCast::cache(store)
  }

  pub fn npub(&self) -> String {
    npub_encode(self.pubkey()).expect("validated public key")
  }

  pub fn pointer(&self) -> ProfilePointer {
    let mut pointer = self.0.pointer.clone();
    if let Some(mailboxes) = self.store.get_replaceable(10002, self.pubkey(), None) {
      pointer.relays = get_outboxes(&mailboxes);
      pointer.relays.truncate(3);
    }
    pointer
  }

  pub fn nprofile(&self) -> String {
    let mut pointer = self.pointer();
    pointer.relays.retain(|url| url.len() <= u8::MAX as usize);
    // A long hint list can exceed the Bech32 limit. Keep the public key in
    // the requested nprofile representation even when hints must be omitted.
    nprofile_encode(&pointer).unwrap_or_else(|| {
      pointer.relays.clear();
      nprofile_encode(&pointer).expect("validated public key without hints")
    })
  }

  pub fn replaceable(&self, kind: u64, identifier: Option<&str>) -> Rx<Option<Event>> {
    self.store.addressable(&crate::helpers::AddressPointer {
      kind,
      pubkey: self.pubkey().to_owned(),
      identifier: identifier.unwrap_or_default().into(),
      relays: self.pointer().relays,
    })
  }

  pub fn addressable(&self, kind: u64, identifier: &str) -> Rx<Option<Event>> {
    self.replaceable(kind, Some(identifier))
  }

  pub fn timeline(&self, filters: &[Filter]) -> Rx<Vec<Event>> {
    let mut scoped = filters.to_vec();
    for filter in &mut scoped {
      filter.authors = Some(vec![self.pubkey().to_owned()]);
    }
    let mut key = serde_json::to_value(&scoped).expect("filter keys are strings");
    key.sort_all_objects();
    self.reference(format!("timeline:{key}"), move |store| {
      store.timeline(&scoped)
    })
  }

  pub fn timeline_kinds(&self, kinds: &[u64]) -> Rx<Vec<Event>> {
    self.timeline(
      &kinds
        .iter()
        .map(|&kind| Filter {
          kinds: Some(vec![kind]),
          ..Filter::default()
        })
        .collect::<Vec<_>>(),
    )
  }

  pub fn cast_timeline<C: Cast>(&self, filters: &[Filter]) -> Rx<Vec<C>> {
    let store = self.store.clone();
    self
      .timeline(filters)
      .map(move |events| {
        events
          .into_iter()
          .filter_map(|event| cast_event(event, &store).ok())
          .collect()
      })
      .into_cloneable_boxed()
  }
}

#[cfg(test)]
mod tests;
