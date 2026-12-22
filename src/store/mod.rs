mod asynchronous;
mod database;
mod deletion;
mod expiration;
mod memory;
mod models;
mod rumor;
mod timeline;
mod verifier;

#[cfg(test)]
mod tests;

use std::{
  any::{Any, TypeId},
  collections::HashMap,
  sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
  },
  time::Duration,
};

use parking_lot::{Mutex, ReentrantMutex};
use rx_rust::disposable::{boxed_disposal::SendBoxedDisposal, dispose_on_drop::DisposeOnDrop};

use crate::{
  Event, Filter, StreamError, candidate_wins,
  helpers::{
    CachedEvent, add_seen_relay, get_seen_relays, merge_cached_event, set_parent_event_store,
  },
  rx::{self, ObservableExt, Observer, ReplaySubject, Rx, Subject, Termination},
  signers::verify_event,
  streams::{BoxStream, Capacity},
};

pub use asynchronous::{AsyncEventStore, AsyncEventStoreOptions, AsyncRumorStore};
pub use database::{AsyncEventDatabase, EventDatabase, StoreError};
pub use deletion::{
  AsyncDeleteManager, AsyncDeleteManagerBackend, DeleteEventNotification, DeleteManager,
  DeleteManagerBackend, EventLookup,
};
pub use expiration::{ExpirationManager, ExpirationManagerBackend};
pub use memory::{AsEventId, EventMemory, EventMemoryQuery, SyncPair};
pub use models::{EventModels, Model, ModelConstructor};
pub use rumor::RumorStore;
pub use timeline::{TimelineConfigError, TimelineOptions, TimelineSources, timeline_from_sources};
pub use verifier::*;

type Subscription = DisposeOnDrop<SendBoxedDisposal<'static>>;
type Loader = Arc<dyn Fn(EventLookup) -> Rx<Event> + Send + Sync>;
type Persist = Box<dyn EventDatabase<Error = StoreError>>;
pub type EventVerifier = Arc<dyn Fn(&Event) -> bool + Send + Sync>;

#[derive(Clone)]
pub struct EventStoreOptions {
  pub keep_old_versions: bool,
  pub keep_deleted: bool,
  pub keep_expired: bool,
  pub verify_event: Option<EventVerifier>,
  pub optimistic_verifier: Option<OptimisticEventVerifier>,
  pub delete_manager: Option<DeleteManager>,
  pub expiration_manager: Option<ExpirationManager>,
  pub change_capacity: Capacity,
  pub model_keep_warm: Duration,
}

impl Default for EventStoreOptions {
  fn default() -> Self {
    Self {
      keep_old_versions: false,
      keep_deleted: false,
      keep_expired: false,
      verify_event: Some(Arc::new(verify_event)),
      optimistic_verifier: None,
      delete_manager: None,
      expiration_manager: None,
      change_capacity: Capacity::new(256).expect("positive capacity"),
      model_keep_warm: Duration::from_secs(60),
    }
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoreWarning {
  VerificationDisabled,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoreChange {
  Insert(Event),
  Update(Event),
  Remove(Event),
}

enum Mutation {
  Insert(CachedEvent),
  Delete(Event),
  Return(Option<Event>),
  Duplicate(String, CachedEvent),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WriteMode {
  Add,
  Update,
}

struct Plan {
  operation: Mutation,
  // Keep the original values through commit. Concurrent cache pruning
  // cannot erase a durable removal notification.
  remove: Vec<Event>,
}

fn removal_ids(events: &[Event]) -> Vec<String> {
  events.iter().map(|event| event.id.clone()).collect()
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Eviction {
  Prune,
  Remove,
}

impl Plan {
  fn new(operation: Mutation) -> Self {
    Self {
      operation,
      remove: Vec::new(),
    }
  }

  fn insertion(&self) -> Option<&Event> {
    match &self.operation {
      Mutation::Insert(event) => Some(event),
      _ => None,
    }
  }

  fn writes(&self) -> bool {
    self.insertion().is_some() || !self.remove.is_empty()
  }
}

struct Inner {
  // Serialize subscription, snapshot and publication in one order. Reentrant
  // observers may mutate the store. Never call them with memory locked.
  writes: ReentrantMutex<()>,
  memory: Mutex<EventMemory>,
  persist: Option<Persist>,
  asynchronous: Option<asynchronous::Backend>,
  verifier: Mutex<(Option<EventVerifier>, Option<OptimisticEventVerifier>)>,
  verification_enabled: rx::BehaviorSubject<bool>,
  loader: Mutex<Option<Loader>>,
  deletes: DeleteManager,
  expiration: ExpirationManager,
  manager_subscriptions: Mutex<Vec<Subscription>>,
  options: EventStoreOptions,
  changes: Subject<StoreChange>,
  pruned: Subject<Event>,
  errors: Subject<StoreError>,
  destroy: ReplaySubject<()>,
  disposed: AtomicBool,
  extensions: Mutex<HashMap<TypeId, Arc<dyn Any + Send + Sync>>>,
}

#[derive(Clone)]
pub struct EventStore(Arc<Inner>);

impl Default for EventStore {
  fn default() -> Self {
    Self::new()
  }
}

impl EventStore {
  pub fn new() -> Self {
    Self::with_options(EventStoreOptions::default())
  }

  pub fn ptr_eq(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.0, &other.0)
  }

  pub fn unverified() -> Self {
    Self::with_options(EventStoreOptions {
      verify_event: None,
      ..Default::default()
    })
  }

  pub fn with_options(options: EventStoreOptions) -> Self {
    Self::init(options, None, None)
  }

  pub fn with_database<D: EventDatabase>(
    options: EventStoreOptions,
    database: D,
  ) -> Result<Self, StoreError> {
    Ok(Self::init(
      options,
      Some(Box::new(database::Erased(database))),
      None,
    ))
  }

  fn init(
    mut options: EventStoreOptions,
    persist: Option<Persist>,
    asynchronous: Option<asynchronous::Backend>,
  ) -> Self {
    let store = Self(Arc::new(Inner {
      writes: ReentrantMutex::new(()),
      memory: Mutex::default(),
      persist,
      asynchronous,
      verification_enabled: rx::BehaviorSubject::shared(
        options.verify_event.is_some() || options.optimistic_verifier.is_some(),
      ),
      verifier: Mutex::new((
        options.verify_event.take(),
        options.optimistic_verifier.take(),
      )),
      loader: Mutex::default(),
      deletes: options.delete_manager.take().unwrap_or_default(),
      expiration: options.expiration_manager.take().unwrap_or_default(),
      manager_subscriptions: Mutex::default(),
      options,
      changes: Subject::shared(),
      pruned: Subject::shared(),
      errors: Subject::shared(),
      destroy: ReplaySubject::shared(Some(1)),
      disposed: AtomicBool::new(false),
      extensions: Mutex::default(),
    }));
    if let Some(backend) = &store.0.asynchronous {
      backend.listen(&store);
      return store;
    }
    let weak = Arc::downgrade(&store.0);
    let expired = store.0.expiration.expired().subscribe_with_callback(
      move |id| {
        if let Some(inner) = weak.upgrade()
          && !inner.options.keep_expired
        {
          Self(inner).remove(&id);
        }
      },
      drop,
    );
    let weak = Arc::downgrade(&store.0);
    let deleted = store.0.deletes.deleted().subscribe_with_callback(
      move |notification| {
        if let Some(inner) = weak.upgrade()
          && !inner.options.keep_deleted
        {
          let store = Self(inner);
          let _guard = store.0.writes.lock();
          let result = store.remove_targets(&notification);
          store.report(result);
        }
      },
      drop,
    );
    *store.0.manager_subscriptions.lock() = vec![expired, deleted];
    store
  }

  pub fn database(&self) -> Option<&dyn EventDatabase<Error = StoreError>> {
    self.0.persist.as_deref()
  }

  pub fn options(&self) -> EventStoreOptions {
    let (verify_event, optimistic_verifier) = self.0.verifier.lock().clone();
    EventStoreOptions {
      verify_event,
      optimistic_verifier,
      delete_manager: Some(self.0.deletes.clone()),
      expiration_manager: Some(self.0.expiration.clone()),
      ..self.0.options.clone()
    }
  }

  pub fn memory_snapshot(&self) -> EventMemory {
    self.0.memory.lock().clone()
  }

  pub fn copy_symbols_to_duplicate_event(
    source: &CachedEvent,
    target: &mut CachedEvent,
  ) -> Result<bool, StoreError> {
    let same_slot = source
      .replace_key()
      .is_some_and(|key| Some(key) == target.replace_key());
    if source.pubkey != target.pubkey
      || source.kind != target.kind
      || (source.id != target.id && !same_slot)
    {
      return Err(StoreError::MismatchedEvent);
    }
    Ok(merge_cached_event(target, source))
  }

  pub fn set_verify_event(&self, verifier: Option<EventVerifier>) {
    let _guard = self.0.writes.lock();
    let enabled = verifier.is_some();
    let old = std::mem::replace(&mut *self.0.verifier.lock(), (verifier, None));
    drop(old);
    let _ = self.0.verification_enabled.clone().on_next(enabled);
  }

  pub fn warnings(&self) -> Rx<StoreWarning> {
    self
      .0
      .verification_enabled
      .clone()
      .filter_map(|enabled| (!enabled).then_some(StoreWarning::VerificationDisabled))
      .into_cloneable_boxed()
  }

  pub fn set_event_loader(
    &self,
    loader: impl Fn(EventLookup) -> Rx<Event> + Send + Sync + 'static,
  ) {
    let previous = self.0.loader.lock().replace(Arc::new(loader));
    drop(previous);
  }

  pub fn set_async_event_loader<F>(&self, load: impl Fn(EventLookup) -> F + Send + Sync + 'static)
  where
    F: std::future::Future<Output = Option<Event>> + Send + 'static,
  {
    let load = Arc::new(load);
    let errors = self.0.errors.clone();
    self.set_event_loader(move |pointer| {
      if tokio::runtime::Handle::try_current().is_err() {
        let _ = errors.clone().on_next(StoreError::LoaderRuntime);
        return rx::empty();
      }
      let load = load.clone();
      rx::cold(move || {
        futures_util::StreamExt::filter_map(
          futures_util::stream::once(load(pointer.clone())),
          std::future::ready,
        )
      })
    });
  }

  pub fn clear_event_loader(&self) {
    let loader = self.0.loader.lock().take();
    drop(loader);
  }

  pub(crate) fn extension<T: Default + Send + Sync + 'static>(&self) -> Arc<T> {
    self
      .0
      .extensions
      .lock()
      .entry(TypeId::of::<T>())
      .or_insert_with(|| Arc::new(T::default()))
      .clone()
      .downcast::<T>()
      .expect("extension key matches its stored type")
  }

  pub(crate) fn accepts(&self, event: &CachedEvent) -> bool {
    let (verifier, optimistic) = self.0.verifier.lock().clone();
    if let Some(optimistic) = optimistic {
      return optimistic.verify_event(event);
    }
    // A replay of the exact signed winner is already admissible. Comparing
    // all wire fields here protects against a different payload under its id.
    if self.selects_winner(event) && self.0.memory.lock().peek(&event.id) == Some(event) {
      return true;
    }
    verifier.is_none_or(|verify| verify(event))
  }

  fn selects_winner(&self, event: &Event) -> bool {
    !self.0.options.keep_old_versions && event.replace_key().is_some()
  }

  // An older version loses even when it fails verification. In that case
  // return only the existing winner, without copying any incoming metadata.
  fn incumbent(&self, rejected: &Event) -> Option<Event> {
    if self.0.options.keep_old_versions {
      return None;
    }
    let (kind, author, identifier) = rejected.replace_key()?;
    self
      .0
      .memory
      .lock()
      .get_replaceable(kind, &author, Some(&identifier))
      .filter(|known| known.id != rejected.id && candidate_wins(known, rejected))
  }

  fn before_write(&self, event: &Event) -> Vec<Filter> {
    if event.kind == 5 {
      return DeleteManager::pointers(event)
        .iter()
        .map(|p| p.pointer.filter())
        .collect();
    }
    if self.selects_winner(event) {
      vec![database::coordinate(event.kind, &event.pubkey)]
    } else {
      vec![database::by_id(&event.id)]
    }
  }

  fn plan(&self, event: CachedEvent) -> Plan {
    if event.kind == 5 {
      let mut remove = Vec::new();
      // A custom manager decides which notifications are authoritative.
      // Only the native manager can pre-plan removals in the same transaction.
      if !self.0.options.keep_deleted && self.0.deletes.native {
        let memory = self.0.memory.lock();
        for pointer in DeleteManager::pointers(&event) {
          remove.extend(pointer.targets(&memory));
        }
        remove.sort_unstable_by(|a, b| a.id.cmp(&b.id));
        remove.dedup_by(|a, b| a.id == b.id);
      }
      return Plan {
        operation: Mutation::Delete(event.into_event()),
        remove,
      };
    }
    if self.0.deletes.check(&event) {
      return Plan::new(Mutation::Return(Some(event.into_event())));
    }
    if !self.0.options.keep_expired && self.0.expiration.check(&event) {
      return Plan::new(Mutation::Return(None));
    }
    let memory = self.0.memory.lock();
    if memory.has_event(&event.id) {
      return Plan::new(Mutation::Duplicate(event.id.clone(), event));
    }
    let mut remove = Vec::new();
    if !self.0.options.keep_old_versions
      && let Some((kind, author, identifier)) = event.replace_key()
      && let Some(current) = memory.get_replaceable(kind, &author, Some(&identifier))
    {
      if !candidate_wins(&event, &current) {
        return Plan::new(Mutation::Duplicate(current.id, event));
      }
      remove = memory.get_replaceable_history(kind, &author, Some(&identifier));
    }
    Plan {
      operation: Mutation::Insert(event),
      remove,
    }
  }

  fn attach(&self, event: &mut CachedEvent) {
    let weak = Arc::downgrade(&self.0);
    set_parent_event_store(event, move |changed| {
      if let Some(inner) = weak.upgrade() {
        Self(inner).update_cached_event(changed.clone());
      }
    });
  }

  fn apply(&self, plan: Plan, mode: WriteMode) -> Option<Event> {
    let mut changes = Vec::new();
    let mut deletion = None;
    let inserted = plan.insertion().is_some();
    let result = {
      let mut memory = self.0.memory.lock();
      let result = match plan.operation {
        Mutation::Return(value) => return value,
        Mutation::Duplicate(id, event) => {
          let current = memory
            .peek_cached_mut(&id)
            .expect("duplicates resolve within the write lock");
          let changed = merge_cached_event(current, &event);
          let value = current.clone().into_event();
          // A losing version is resolved through the history index. Only
          // a real metadata update should make that incumbent more recent.
          if changed || !self.selects_winner(&event) {
            memory.touch(&value);
          }
          if changed {
            changes.push(StoreChange::Update(value.clone()));
          }
          value
        }
        Mutation::Delete(event) => {
          deletion = Some(event.clone());
          event
        }
        Mutation::Insert(mut event) => {
          self.attach(&mut event);
          let value = memory.add_cached(event);
          changes.push(match mode {
            WriteMode::Add => StoreChange::Insert(value.clone()),
            WriteMode::Update => StoreChange::Update(value.clone()),
          });
          value
        }
      };
      for event in plan.remove {
        memory.remove(&event.id);
        changes.push(StoreChange::Remove(event));
      }
      result
    };
    if let Some(event) = deletion {
      self.0.deletes.add(&event);
    }
    for change in &changes {
      match change {
        StoreChange::Insert(event) | StoreChange::Update(event)
          if inserted && !self.0.options.keep_expired =>
        {
          self.0.expiration.track(event)
        }
        StoreChange::Remove(event) => self.0.expiration.forget(&event.id),
        _ => {}
      }
    }
    for change in changes {
      let _ = self.0.changes.clone().on_next(change);
    }
    Some(result)
  }

  pub fn try_add_cached(&self, event: CachedEvent) -> Result<Option<Event>, StoreError> {
    self.write_cached(event, WriteMode::Add)
  }

  fn write_cached(&self, event: CachedEvent, mode: WriteMode) -> Result<Option<Event>, StoreError> {
    let _guard = self.0.writes.lock();
    if self.is_disposed() {
      return Err(StoreError::Disposed);
    }
    if self.0.asynchronous.is_some() {
      return Err(StoreError::AsyncRequired);
    }
    if mode == WriteMode::Update
      && let Some(current) = self.try_get_event(&event.id)?
    {
      if current != *event {
        return Ok(None);
      }
      if let Some(backend) = self.database()
        && !backend.update(&current)?
      {
        return Ok(None);
      }
      return Ok(self.emit_update(current));
    }
    let accepted = self.accepts(&event);
    if !accepted && mode == WriteMode::Update {
      return Ok(None);
    }
    if self.0.persist.is_some() && (accepted || self.selects_winner(&event)) {
      self.try_get_by_filters(&self.before_write(&event))?;
    }
    if !accepted {
      return Ok(self.incumbent(&event));
    }
    let plan = self.plan(event);
    if mode == WriteMode::Update && plan.insertion().is_none() {
      return Ok(None);
    }
    if let Some(persist) = &self.0.persist
      && plan.writes()
    {
      persist.transaction(plan.insertion(), &removal_ids(&plan.remove))?;
    }
    Ok(self.apply(plan, mode))
  }

  pub fn try_add(&self, event: Event) -> Result<Option<Event>, StoreError> {
    self.try_add_cached(event.into())
  }

  pub fn add(&self, event: Event) -> Option<Event> {
    self.add_cached(event.into())
  }

  pub fn add_from(&self, event: Event, relay: &str) -> Option<Event> {
    let mut event = CachedEvent::from(event);
    add_seen_relay(&mut event, relay);
    self.add_cached(event)
  }

  pub fn add_cached(&self, event: CachedEvent) -> Option<Event> {
    self.try_add_cached(event).unwrap_or_else(|error| {
      let _ = self.0.errors.clone().on_next(error);
      None
    })
  }

  pub fn mark_seen(&self, id: &str, relay: &str) -> bool {
    let _guard = self.0.writes.lock();
    let Some(mut event) = self.get_cached_event(id) else {
      return false;
    };
    let before = get_seen_relays(&event).map_or(0, |set| set.len());
    if add_seen_relay(&mut event, relay).len() == before {
      return false;
    }
    self.update_cached_event(event)
  }

  pub fn get_seen_relays(&self, id: &str) -> Vec<String> {
    self
      .get_cached_event(id)
      .map(|event| {
        get_seen_relays(&event)
          .into_iter()
          .flatten()
          .cloned()
          .collect()
      })
      .unwrap_or_default()
  }

  pub fn update_cached_event(&self, mut event: CachedEvent) -> bool {
    let _guard = self.0.writes.lock();
    if self.is_disposed() {
      return false;
    }
    {
      let mut memory = self.0.memory.lock();
      let Some(current) = memory.cached(&event.id) else {
        return false;
      };
      // Metadata is mutable. The signed wire fields must remain immutable.
      if **current != *event {
        return false;
      }
      // An unlock may have started before another relay delivered the
      // same event. Keep provenance without restoring deliberately cleared
      // metadata such as decrypted content.
      if let Some(relays) = get_seen_relays(current) {
        for relay in relays {
          add_seen_relay(&mut event, relay);
        }
      }
      self.attach(&mut event);
      *current = event.clone();
    }
    let _ = self
      .0
      .changes
      .clone()
      .on_next(StoreChange::Update(event.into_event()));
    true
  }

  pub fn update(&self, event: Event) -> bool {
    self.report(self.try_update(event))
  }

  pub fn try_update(&self, event: Event) -> Result<bool, StoreError> {
    // Applesauce admits an unseen event through update(), publishing only
    // update$. The normal insertion checks still apply to this first write.
    self
      .write_cached(event.into(), WriteMode::Update)
      .map(|stored| stored.is_some())
  }

  fn emit_update(&self, event: Event) -> Option<Event> {
    let _guard = self.0.writes.lock();
    if self.is_disposed() || self.0.memory.lock().peek(&event.id) != Some(&event) {
      return None;
    }
    let _ = self
      .0
      .changes
      .clone()
      .on_next(StoreChange::Update(event.clone()));
    Some(event)
  }

  fn remove_targets(&self, notification: &DeleteEventNotification) -> Result<usize, StoreError> {
    if self.0.persist.is_some() {
      self.try_get_by_filters(&[notification.pointer.filter()])?;
    }
    let events = notification.targets(&self.0.memory.lock());
    self.try_remove_events(events)
  }

  fn try_remove_events(&self, events: Vec<Event>) -> Result<usize, StoreError> {
    if self.is_disposed() {
      return Err(StoreError::Disposed);
    }
    if self.0.asynchronous.is_some() {
      return Err(StoreError::AsyncRequired);
    }
    if events.is_empty() {
      return Ok(0);
    }
    if let Some(persist) = &self.0.persist {
      persist.transaction(None, &removal_ids(&events))?;
    }
    Ok(self.evict(events, Eviction::Remove))
  }

  fn evict(&self, events: Vec<Event>, scope: Eviction) -> usize {
    {
      let mut memory = self.0.memory.lock();
      for event in &events {
        memory.remove(&event.id);
      }
    }
    // A durable row can outlive its memory entry. Its timer must still
    // remove it from the database, even if nobody requests it again.
    if scope == Eviction::Remove || (self.0.persist.is_none() && self.0.asynchronous.is_none()) {
      for event in &events {
        self.0.expiration.forget(&event.id);
      }
    }
    let count = events.len();
    for event in events {
      match scope {
        Eviction::Prune => {
          let _ = self.0.pruned.clone().on_next(event);
        }
        Eviction::Remove => {
          let _ = self.0.changes.clone().on_next(StoreChange::Remove(event));
        }
      }
    }
    count
  }

  pub fn try_remove(&self, event: &(impl AsEventId + ?Sized)) -> Result<bool, StoreError> {
    self
      .try_remove_by_filters(&[database::by_id(event.as_event_id())])
      .map(|count| count != 0)
  }

  pub fn remove(&self, event: &(impl AsEventId + ?Sized)) -> bool {
    self.report(self.try_remove(event))
  }

  pub fn try_remove_by_filters(&self, filters: &[Filter]) -> Result<usize, StoreError> {
    let _guard = self.0.writes.lock();
    if let Some(database) = self.database() {
      database.validate_removal(filters)?;
    }
    let events = self.try_get_by_filters(filters)?;
    self.try_remove_events(events)
  }

  pub fn remove_by_filters(&self, filters: &[Filter]) -> usize {
    self.report(self.try_remove_by_filters(filters))
  }

  fn report<T: Default>(&self, result: Result<T, StoreError>) -> T {
    result.unwrap_or_else(|error| {
      let _ = self.0.errors.clone().on_next(error);
      T::default()
    })
  }

  fn hydrate(&self, events: Vec<Event>) -> Vec<Event> {
    let mut memory = self.0.memory.lock();
    let values: Vec<_> = events
      .into_iter()
      .map(|event| {
        if let Some(known) = memory.get_event(&event.id) {
          return known;
        }
        let mut cached = CachedEvent::from(event);
        self.attach(&mut cached);
        memory.add_cached(cached)
      })
      .collect();
    drop(memory);
    if !self.0.options.keep_expired {
      for event in &values {
        self.0.expiration.track(event);
      }
    }
    values
  }

  pub fn has_event(&self, id: &str) -> bool {
    self.report(self.try_has_event(id))
  }

  pub fn try_has_event(&self, id: &str) -> Result<bool, StoreError> {
    if self.0.memory.lock().has_event(id) {
      return Ok(true);
    }
    self.database().map_or(Ok(false), |db| db.has_event(id))
  }

  pub fn try_get_event(&self, id: &str) -> Result<Option<Event>, StoreError> {
    let cached = self.0.memory.lock().get_event(id);
    if cached.is_none() && self.0.persist.is_some() {
      return Ok(
        self
          .try_get_by_filters(&[database::by_id(id)])?
          .into_iter()
          .next(),
      );
    }
    Ok(cached)
  }

  pub fn get_event(&self, id: &str) -> Option<Event> {
    self.report(self.try_get_event(id))
  }

  pub fn get_cached_event(&self, id: &str) -> Option<CachedEvent> {
    if !self.0.memory.lock().has_event(id) {
      self.get_event(id)?;
    }
    self.0.memory.lock().cached(id).cloned()
  }

  pub fn has_by_pointer(&self, pointer: &EventLookup) -> bool {
    match pointer {
      EventLookup::Event(p) => self.has_event(&p.id),
      EventLookup::Address(p) => self.has_replaceable(p.kind, &p.pubkey, Some(&p.identifier)),
    }
  }

  pub fn get_by_pointer(&self, pointer: &EventLookup) -> Option<Event> {
    match pointer {
      EventLookup::Event(p) => self.get_event(&p.id),
      EventLookup::Address(p) => self.get_replaceable(p.kind, &p.pubkey, Some(&p.identifier)),
    }
  }

  pub fn has_replaceable(&self, kind: u64, pubkey: &str, identifier: Option<&str>) -> bool {
    self.report(self.try_has_replaceable(kind, pubkey, identifier))
  }

  pub fn try_has_replaceable(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Result<bool, StoreError> {
    if self
      .0
      .memory
      .lock()
      .has_replaceable(kind, pubkey, identifier)
    {
      return Ok(true);
    }
    self
      .database()
      .map_or(Ok(false), |db| db.has_replaceable(kind, pubkey, identifier))
  }

  pub fn get_replaceable(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Option<Event> {
    let cached = self
      .0
      .memory
      .lock()
      .get_replaceable(kind, pubkey, identifier);
    if cached.is_none() && self.0.persist.is_some() {
      return self
        .get_replaceable_history(kind, pubkey, identifier)
        .into_iter()
        .next();
    }
    cached
  }

  pub fn get_replaceable_history(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Vec<Event> {
    if self.0.persist.is_some() {
      self.get_by_filters(&[database::coordinate(kind, pubkey)]);
    }
    self
      .0
      .memory
      .lock()
      .get_replaceable_history(kind, pubkey, identifier)
  }

  // EventStore maps ordered reads through memory even for its default
  // database. EventMemory itself and sync-pair projections omit that step.
  fn read_memory(&self, read: impl FnOnce(&EventMemory) -> Vec<Event>) -> Vec<Event> {
    let mut memory = self.0.memory.lock();
    let rows = read(&memory);
    for event in &rows {
      memory.touch(event);
    }
    rows
  }

  pub fn try_get_by_filters(&self, filters: &[Filter]) -> Result<Vec<Event>, StoreError> {
    if let Some(database) = &self.0.persist {
      let _guard = self.0.writes.lock();
      return database
        .get_by_filters(filters)
        .map(|events| self.hydrate(events));
    }
    Ok(self.read_memory(|memory| memory.get_by_filters(filters)))
  }

  pub fn get_by_filters(&self, filters: &[Filter]) -> Vec<Event> {
    self.report(self.try_get_by_filters(filters))
  }

  pub fn try_get_sync_pairs(&self, filters: &[Filter]) -> Result<Vec<SyncPair>, StoreError> {
    if let Some(database) = &self.0.persist {
      return database.get_sync_pairs(filters);
    }
    Ok(self.0.memory.lock().get_sync_pairs(filters))
  }

  pub fn get_sync_pairs(&self, filters: &[Filter]) -> Vec<SyncPair> {
    self.report(self.try_get_sync_pairs(filters))
  }

  pub fn try_get_timeline(&self, filters: &[Filter]) -> Result<Vec<Event>, StoreError> {
    if let Some(database) = &self.0.persist {
      let _guard = self.0.writes.lock();
      return database
        .get_timeline(filters)
        .map(|events| self.hydrate(events));
    }
    Ok(self.read_memory(|memory| memory.get_timeline(filters)))
  }

  pub fn get_timeline(&self, filters: &[Filter]) -> Vec<Event> {
    self.report(self.try_get_timeline(filters))
  }

  pub fn size(&self) -> usize {
    self.0.memory.lock().size()
  }

  pub fn touch(&self, event: &Event) {
    self.0.memory.lock().touch(event);
  }

  pub fn claim(&self, event: &Event) {
    self.0.memory.lock().claim(event);
  }

  pub fn is_claimed(&self, event: &Event) -> bool {
    self.0.memory.lock().is_claimed(event)
  }

  pub fn remove_claim(&self, event: &Event) {
    self.0.memory.lock().remove_claim(event);
  }

  pub fn clear_claim(&self, event: &Event) {
    self.0.memory.lock().clear_claim(event);
  }

  pub fn unclaimed(&self) -> Vec<Event> {
    self.0.memory.lock().unclaimed().cloned().collect()
  }

  pub fn prune(&self, limit: Option<usize>) -> usize {
    let _guard = self.0.writes.lock();
    let events = self
      .0
      .memory
      .lock()
      .unclaimed()
      .take(limit.filter(|v| *v > 0).unwrap_or(usize::MAX))
      .cloned()
      .collect();
    self.evict(events, Eviction::Prune)
  }

  pub fn changes(&self) -> BoxStream<Result<StoreChange, StreamError>> {
    rx::bounded(
      self.0.changes.clone().into_cloneable_boxed(),
      self.0.options.change_capacity,
    )
  }

  pub fn inserts(&self) -> Rx<Event> {
    self
      .0
      .changes
      .clone()
      .filter_map(|change| match change {
        StoreChange::Insert(event) => Some(event),
        _ => None,
      })
      .into_cloneable_boxed()
  }

  pub fn updates(&self) -> Rx<Event> {
    self
      .0
      .changes
      .clone()
      .filter_map(|change| match change {
        StoreChange::Update(event) => Some(event),
        _ => None,
      })
      .into_cloneable_boxed()
  }

  pub fn removals(&self) -> Rx<Event> {
    self
      .0
      .changes
      .clone()
      .filter_map(|change| match change {
        StoreChange::Remove(event) => Some(event),
        _ => None,
      })
      .into_cloneable_boxed()
  }

  pub fn errors(&self) -> Rx<StoreError> {
    self.0.errors.clone().into_cloneable_boxed()
  }

  pub fn is_disposed(&self) -> bool {
    self.0.disposed.load(Ordering::Acquire)
  }

  pub fn dispose(&self) {
    self.0.finish();
    self.0.expiration.dispose();
  }
}

impl Inner {
  fn finish(&self) {
    let _guard = self.writes.lock();
    if self.disposed.swap(true, Ordering::AcqRel) {
      return;
    }
    if let Some(backend) = &self.asynchronous {
      backend.closed.cancel();
    }
    let loader = self.loader.lock().take();
    drop(loader);
    let subscriptions = std::mem::take(&mut *self.manager_subscriptions.lock());
    drop(subscriptions);
    self.changes.clone().on_termination(Termination::Completed);
    self.pruned.clone().on_termination(Termination::Completed);
    let _ = self.destroy.clone().on_next(());
    self.destroy.clone().on_termination(Termination::Completed);
    self.errors.clone().on_termination(Termination::Completed);
    self
      .verification_enabled
      .clone()
      .on_termination(Termination::Completed);
    let extensions = std::mem::take(&mut *self.extensions.lock());
    drop(extensions);
  }
}

impl Drop for Inner {
  fn drop(&mut self) {
    self.finish();
  }
}

impl rx::EventClaims for EventStore {
  fn claim(&self, event: &Event) {
    self.claim(event);
  }
  fn remove_claim(&self, event: &Event) {
    self.remove_claim(event);
  }
}

impl rx::EventSink for EventStore {
  fn removals(&self) -> Option<Rx<Event>> {
    // Deduplication follows the lifetime of the canonical in-memory event.
    Some(rx::merge([
      self.removals(),
      self.0.pruned.clone().into_cloneable_boxed(),
    ]))
  }
  fn add(&self, event: Event) -> Option<Event> {
    self.add(event)
  }
}

impl crate::helpers::CacheEventSource for EventStore {
  fn cache_events(&self) -> BoxStream<Result<CachedEvent, StreamError>> {
    let store = self.clone();
    let source = self.inserts().map(move |event| {
      store
        .get_cached_event(&event.id)
        .unwrap_or_else(|| event.into())
    });
    rx::bounded(
      source.into_cloneable_boxed(),
      self.0.options.change_capacity,
    )
  }
}
