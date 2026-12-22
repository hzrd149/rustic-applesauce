use std::{ops::Deref, sync::Arc};

use tokio::{
  runtime::Handle,
  sync::{Mutex, OwnedMutexGuard, broadcast},
};

use crate::{
  Event, Filter,
  helpers::{CachedEvent, Rumor, add_seen_relay},
  rx::{ObservableExt, Observer},
};

use super::{
  AsEventId, AsyncDeleteManager, AsyncEventDatabase, DeleteEventNotification, EventLookup,
  EventStore, EventStoreOptions, Eviction, StoreError, SyncPair, WriteMode, database, removal_ids,
  rumor::{checked_rumor, rumor_options},
};

pub type AsyncEventStoreOptions = EventStoreOptions;

pub(super) struct Backend {
  deletes: Option<AsyncDeleteManager>,
  pub(super) database: Box<dyn AsyncEventDatabase<Error = StoreError>>,
  pub(super) gate: Arc<Mutex<()>>,
  pub(super) closed: tokio_util::sync::CancellationToken,
  pub(super) runtime: Handle,
}

#[derive(Clone)]
enum Cleanup {
  Expire(String),
  Delete(DeleteEventNotification),
}

impl Backend {
  pub(super) fn listen(&self, view: &EventStore) {
    // Register the receiver synchronously. A short overflow calls for a
    // reconciliation against the authoritative managers, never a lost delete.
    let (writer, mut reads) = broadcast::channel(view.0.options.change_capacity.get());
    let expiration = writer.clone();
    let expired = view.0.expiration.expired().subscribe_with_callback(
      move |id| {
        let _ = expiration.send(Cleanup::Expire(id));
      },
      drop,
    );
    let deletes = match &self.deletes {
      Some(manager) => manager.deleted(),
      None => view.0.deletes.deleted(),
    };
    let deleted = deletes.subscribe_with_callback(
      move |notice| {
        let _ = writer.send(Cleanup::Delete(notice));
      },
      drop,
    );
    *view.0.manager_subscriptions.lock() = vec![expired, deleted];
    let weak = Arc::downgrade(&view.0);
    let closed = self.closed.clone();
    self.runtime.spawn(async move {
      loop {
        let job = match reads.recv().await {
          Ok(job) => Some(job),
          Err(broadcast::error::RecvError::Lagged(_)) => None,
          Err(broadcast::error::RecvError::Closed) => return,
        };
        let Some(inner) = weak.upgrade() else { return };
        let store = AsyncEventStore(EventStore(inner));
        if let Some(Err(error)) = closed.run_until_cancelled(store.cleanup(job)).await {
          let _ = store.0.0.errors.clone().on_next(error);
        }
      }
    });
  }
}

#[derive(Clone, Default)]
pub struct AsyncEventStore(pub(super) EventStore);

impl From<EventStore> for AsyncEventStore {
  fn from(store: EventStore) -> Self {
    Self(store)
  }
}

impl From<AsyncEventStore> for EventStore {
  fn from(store: AsyncEventStore) -> Self {
    store.0
  }
}

impl Deref for AsyncEventStore {
  type Target = EventStore;

  fn deref(&self) -> &Self::Target {
    &self.0
  }
}

impl AsyncEventStore {
  pub fn new() -> Self {
    Self::default()
  }

  pub fn with_options(options: AsyncEventStoreOptions) -> Self {
    Self(EventStore::with_options(options))
  }

  pub async fn with_database<D: AsyncEventDatabase>(
    options: AsyncEventStoreOptions,
    database: D,
  ) -> Result<Self, StoreError> {
    Self::init_database(options, database, None)
  }

  pub async fn with_database_and_delete_manager<D: AsyncEventDatabase>(
    options: AsyncEventStoreOptions,
    database: D,
    deletes: AsyncDeleteManager,
  ) -> Result<Self, StoreError> {
    Self::init_database(options, database, Some(deletes))
  }

  fn init_database<D: AsyncEventDatabase>(
    mut options: AsyncEventStoreOptions,
    database: D,
    deletes: Option<AsyncDeleteManager>,
  ) -> Result<Self, StoreError> {
    if deletes.is_some() {
      options.delete_manager = None;
    }
    let backend = Backend {
      deletes,
      database: Box::new(database::Erased(database)),
      gate: Arc::default(),
      closed: tokio_util::sync::CancellationToken::new(),
      runtime: Handle::try_current().map_err(StoreError::database)?,
    };
    Ok(Self(EventStore::init(options, None, Some(backend))))
  }

  fn backend(&self) -> Option<&Backend> {
    self.0.0.asynchronous.as_ref()
  }

  pub fn database(&self) -> Option<&dyn AsyncEventDatabase<Error = StoreError>> {
    self.backend().map(|backend| &*backend.database)
  }

  async fn cleanup(&self, job: Option<Cleanup>) -> Result<(), StoreError> {
    let options = &self.0.0.options;
    match job {
      Some(Cleanup::Expire(id)) if !options.keep_expired => {
        self.remove(&id).await?;
      }
      Some(Cleanup::Delete(notice)) if !options.keep_deleted => {
        self
          .remove_matching(&[notice.pointer.filter()], |event| {
            event.created_at <= notice.until && notice.pointer.matches(event)
          })
          .await?;
      }
      None => {
        if let Some(manager) = self.backend().and_then(|b| b.deletes.as_ref())
          && !options.keep_deleted
        {
          let events = self.get_by_filters(&[Filter::default()]).await?;
          let visible = manager
            .filter(&events)
            .await
            .into_iter()
            .map(|event| event.id)
            .collect::<std::collections::HashSet<_>>();
          let ids = events
            .into_iter()
            .filter(|event| {
              !visible.contains(&event.id)
                || !options.keep_expired && self.0.0.expiration.check(event)
            })
            .map(|event| event.id)
            .collect::<Vec<_>>();
          if !ids.is_empty() {
            self
              .remove_by_filters(&[Filter {
                ids: Some(ids),
                ..Default::default()
              }])
              .await?;
          }
          return Ok(());
        }
        self
          .remove_matching(&[Filter::default()], |event| {
            !options.keep_expired && self.0.0.expiration.check(event)
              || !options.keep_deleted && self.0.0.deletes.check(event)
          })
          .await?;
      }
      _ => {}
    }
    Ok(())
  }

  // Once a transaction is admitted, the task owns the permit through
  // publication. Canceling a caller waiting for the result cannot leave a
  // committed write invisible to the next reader. Waiting callers own no task.
  async fn commit<T: Send + 'static>(
    &self,
    permit: OwnedMutexGuard<()>,
    add: Option<Event>,
    remove: Vec<String>,
    publish: impl FnOnce(&EventStore) -> T + Send + 'static,
  ) -> Result<T, StoreError> {
    let store = self.clone();
    self
      .backend()
      .expect("database permit")
      .runtime
      .spawn(async move {
        let _permit = permit;
        store
          .database()
          .expect("database permit")
          .transaction(add.as_ref(), &remove)
          .await?;
        let _guard = store.0.0.writes.lock();
        Ok(publish(&store.0))
      })
      .await
      .map_err(StoreError::database)?
  }

  pub async fn add(&self, event: Event) -> Result<Option<Event>, StoreError> {
    self.add_cached(event.into()).await
  }

  pub async fn add_from(&self, event: Event, relay: &str) -> Result<Option<Event>, StoreError> {
    let mut event = CachedEvent::from(event);
    add_seen_relay(&mut event, relay);
    self.add_cached(event).await
  }

  pub async fn add_cached(&self, event: CachedEvent) -> Result<Option<Event>, StoreError> {
    self.write_cached(event, WriteMode::Add).await
  }

  async fn write_cached(
    &self,
    event: CachedEvent,
    mode: WriteMode,
  ) -> Result<Option<Event>, StoreError> {
    let Some(backend) = self.backend() else {
      return self.0.write_cached(event, mode);
    };
    let permit = backend.gate.clone().lock_owned().await;
    if self.is_disposed() {
      return Err(StoreError::Disposed);
    }
    if mode == WriteMode::Update {
      let current = match self.0.get_event(&event.id) {
        Some(known) => Some(known),
        None => backend
          .database
          .get_event(&event.id)
          .await?
          .and_then(|stored| self.hydrate(vec![stored]).pop()),
      };
      if let Some(current) = current {
        if current != *event || !backend.database.update(&current).await? {
          return Ok(None);
        }
        return Ok(self.emit_update(current));
      }
    }
    let accepted = self.accepts(&event);
    if !accepted && (mode == WriteMode::Update || !self.selects_winner(&event)) {
      return Ok(None);
    }
    if let Some(manager) = &backend.deletes {
      if event.kind == 5 {
        if mode == WriteMode::Update {
          return Ok(None);
        }
        manager.add(&event).await;
        return Ok(Some(event.into_event()));
      }
      if accepted && manager.check(&event).await {
        return Ok((mode == WriteMode::Add).then(|| event.into_event()));
      }
    }
    let existing = backend
      .database
      .get_by_filters(&self.before_write(&event))
      .await?;
    let plan = {
      let _guard = self.0.0.writes.lock();
      self.hydrate(existing);
      if !accepted {
        return Ok(self.incumbent(&event));
      }
      let plan = self.plan(event);
      if mode == WriteMode::Update && plan.insertion().is_none() {
        return Ok(None);
      }
      if !plan.writes() {
        return Ok(self.apply(plan, mode));
      }
      plan
    };
    self
      .commit(
        permit,
        plan.insertion().cloned(),
        removal_ids(&plan.remove),
        move |store| store.apply(plan, mode),
      )
      .await
  }

  async fn remove_matching(
    &self,
    filters: &[Filter],
    matches: impl Fn(&Event) -> bool,
  ) -> Result<usize, StoreError> {
    let backend = self.backend().expect("asynchronous database");
    let permit = backend.gate.clone().lock_owned().await;
    if self.is_disposed() {
      return Err(StoreError::Disposed);
    }
    let rows = backend.database.get_by_filters(filters).await?;
    let events = self
      .hydrate(rows)
      .into_iter()
      .filter(matches)
      .collect::<Vec<_>>();
    if events.is_empty() {
      return Ok(0);
    }
    self
      .commit(permit, None, removal_ids(&events), move |store| {
        store.evict(events, Eviction::Remove)
      })
      .await
  }

  pub async fn remove(&self, event: &(impl AsEventId + ?Sized)) -> Result<bool, StoreError> {
    let id = event.as_event_id();
    if self.backend().is_none() {
      return self.0.try_remove(id);
    }
    Ok(self.remove_by_filters(&[database::by_id(id)]).await? > 0)
  }

  pub async fn remove_by_filters(&self, filters: &[Filter]) -> Result<usize, StoreError> {
    let Some(database) = self.database() else {
      return self.0.try_remove_by_filters(filters);
    };
    database.validate_removal(filters)?;
    self.remove_matching(filters, |_| true).await
  }

  pub async fn update(&self, event: Event) -> Result<bool, StoreError> {
    self
      .write_cached(event.into(), WriteMode::Update)
      .await
      .map(|stored| stored.is_some())
  }

  pub async fn get_event(&self, id: &str) -> Result<Option<Event>, StoreError> {
    if let Some(event) = self.0.get_event(id) {
      return Ok(Some(event));
    }
    Ok(
      self
        .get_by_filters(&[database::by_id(id)])
        .await?
        .into_iter()
        .next(),
    )
  }

  pub async fn has_by_pointer(&self, pointer: &EventLookup) -> Result<bool, StoreError> {
    match pointer {
      EventLookup::Event(p) => self.has_event(&p.id).await,
      EventLookup::Address(p) => {
        self
          .has_replaceable(p.kind, &p.pubkey, Some(&p.identifier))
          .await
      }
    }
  }

  pub async fn get_by_pointer(&self, pointer: &EventLookup) -> Result<Option<Event>, StoreError> {
    match pointer {
      EventLookup::Event(p) => self.get_event(&p.id).await,
      EventLookup::Address(p) => {
        self
          .get_replaceable(p.kind, &p.pubkey, Some(&p.identifier))
          .await
      }
    }
  }

  pub async fn has_event(&self, id: &str) -> Result<bool, StoreError> {
    let Some(backend) = self.backend() else {
      return self.0.try_has_event(id);
    };
    if self.0.0.memory.lock().has_event(id) {
      return Ok(true);
    }
    let _permit = backend.gate.lock().await;
    backend.database.has_event(id).await
  }

  pub async fn get_replaceable(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Result<Option<Event>, StoreError> {
    if let Some(event) = self.0.get_replaceable(kind, pubkey, identifier) {
      return Ok(Some(event));
    }
    Ok(
      self
        .get_replaceable_history(kind, pubkey, identifier)
        .await?
        .into_iter()
        .next(),
    )
  }

  pub async fn has_replaceable(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Result<bool, StoreError> {
    let Some(backend) = self.backend() else {
      return self.0.try_has_replaceable(kind, pubkey, identifier);
    };
    if self
      .0
      .0
      .memory
      .lock()
      .has_replaceable(kind, pubkey, identifier)
    {
      return Ok(true);
    }
    let _permit = backend.gate.lock().await;
    backend
      .database
      .has_replaceable(kind, pubkey, identifier)
      .await
  }

  pub async fn get_replaceable_history(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Result<Vec<Event>, StoreError> {
    if self.backend().is_some() {
      self
        .get_by_filters(&[database::coordinate(kind, pubkey)])
        .await?;
    }
    Ok(self.0.get_replaceable_history(kind, pubkey, identifier))
  }

  pub async fn get_by_filters(&self, filters: &[Filter]) -> Result<Vec<Event>, StoreError> {
    let Some(backend) = self.backend() else {
      return self.0.try_get_by_filters(filters);
    };
    let _permit = backend.gate.lock().await;
    let events = backend.database.get_by_filters(filters).await?;
    Ok(self.hydrate(events))
  }

  pub async fn get_timeline(&self, filters: &[Filter]) -> Result<Vec<Event>, StoreError> {
    let Some(backend) = self.backend() else {
      return self.0.try_get_timeline(filters);
    };
    let _permit = backend.gate.lock().await;
    let events = backend.database.get_timeline(filters).await?;
    Ok(self.hydrate(events))
  }

  pub async fn get_sync_pairs(&self, filters: &[Filter]) -> Result<Vec<SyncPair>, StoreError> {
    let Some(backend) = self.backend() else {
      return self.0.try_get_sync_pairs(filters);
    };
    let _permit = backend.gate.lock().await;
    backend.database.get_sync_pairs(filters).await
  }
}

#[derive(Clone)]
pub struct AsyncRumorStore(AsyncEventStore);

impl Default for AsyncRumorStore {
  fn default() -> Self {
    Self::new()
  }
}

impl AsyncRumorStore {
  pub async fn add_rumor(&self, rumor: Rumor) -> Result<Option<Rumor>, StoreError> {
    Ok(self.add(rumor.into()).await?.and_then(checked_rumor))
  }

  pub async fn get_rumor(&self, id: &str) -> Result<Option<Rumor>, StoreError> {
    Ok(self.get_event(id).await?.and_then(checked_rumor))
  }

  pub async fn get_replaceable_rumor(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Result<Option<Rumor>, StoreError> {
    Ok(
      self
        .get_replaceable(kind, pubkey, identifier)
        .await?
        .and_then(checked_rumor),
    )
  }

  pub fn new() -> Self {
    Self::with_options(AsyncEventStoreOptions::default())
  }

  pub fn with_options(options: AsyncEventStoreOptions) -> Self {
    Self(AsyncEventStore::with_options(rumor_options(options)))
  }

  pub async fn with_database<D: AsyncEventDatabase>(
    options: AsyncEventStoreOptions,
    database: D,
  ) -> Result<Self, StoreError> {
    AsyncEventStore::with_database(rumor_options(options), database)
      .await
      .map(Self)
  }

  pub async fn with_database_and_delete_manager<D: AsyncEventDatabase>(
    options: AsyncEventStoreOptions,
    database: D,
    deletes: AsyncDeleteManager,
  ) -> Result<Self, StoreError> {
    AsyncEventStore::with_database_and_delete_manager(rumor_options(options), database, deletes)
      .await
      .map(Self)
  }
}

impl Deref for AsyncRumorStore {
  type Target = AsyncEventStore;

  fn deref(&self) -> &Self::Target {
    &self.0
  }
}
