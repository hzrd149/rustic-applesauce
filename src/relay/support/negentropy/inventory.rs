use std::sync::Arc;

use ::negentropy::{Id, NegentropyStorageBase};
use async_trait::async_trait;
use indexmap::IndexMap;
use parking_lot::Mutex;
use thiserror::Error;

use super::NegentropyStorageVector;
use crate::helpers::{CachedEvent, add_seen_relay};
use crate::store::{AsyncEventStore, EventStore, StoreError, SyncPair};
use crate::{Event, Filter};

#[derive(Clone, Debug, Error)]
pub enum NegentropyProtocolError {
  #[error("event id must contain exactly 32 hex-encoded bytes")]
  InvalidId,
  #[error("timestamp cannot be represented in a NIP-77 bound")]
  InvalidTimestamp,
  #[error("invalid hex in NEG-MSG")]
  InvalidHex,
  #[error("duplicate item inserted")]
  DuplicateItem,
  #[error("parse ends prematurely")]
  Truncated,
  #[error("varint too large")]
  VarintTooLarge,
  #[error("varint too long")]
  VarintTooLong,
  #[error("invalid NIP-77 mode")]
  InvalidMode,
  #[error(transparent)]
  Protocol(Arc<::negentropy::Error>),
  #[error(transparent)]
  Store(#[from] StoreError),
}

impl From<::negentropy::Error> for NegentropyProtocolError {
  fn from(error: ::negentropy::Error) -> Self {
    Self::Protocol(Arc::new(error))
  }
}

#[async_trait]
pub trait NegentropyReadStore: Send + Sync + 'static {
  async fn get_by_filters(&self, filters: &[Filter]) -> Result<Vec<Event>, StoreError>;

  async fn get_sync_pairs(&self, filters: &[Filter]) -> Result<Vec<SyncPair>, StoreError> {
    Ok(
      self
        .get_by_filters(filters)
        .await?
        .into_iter()
        .map(|event| SyncPair {
          id: event.id,
          created_at: event.created_at,
        })
        .collect(),
    )
  }

  async fn get_event(&self, id: &str) -> Result<Option<Event>, StoreError> {
    let query = Filter {
      ids: Some(vec![id.to_owned()]),
      ..Default::default()
    };
    Ok(self.get_by_filters(&[query]).await?.into_iter().next())
  }

  async fn inventory(&self, filter: &Filter) -> Result<Vec<SyncPair>, StoreError> {
    self.get_sync_pairs(std::slice::from_ref(filter)).await
  }

  fn as_writer(&self) -> Option<&dyn NegentropyWriteStore> {
    None
  }

  async fn mark_seen(&self, _id: &str, _relay: &str) -> Result<(), StoreError> {
    Ok(())
  }

  async fn mark_shared(&self, ids: &[&str], relay: &str) -> Result<(), StoreError> {
    for id in ids {
      self.mark_seen(id, relay).await?;
    }
    Ok(())
  }
}

#[async_trait]
pub trait NegentropyWriteStore: NegentropyReadStore {
  async fn add_from(&self, event: Event, relay: &str) -> Result<Option<Event>, StoreError>;
}

fn shared_events(ids: &[&str]) -> Filter {
  Filter {
    ids: Some(ids.iter().map(|id| (*id).to_owned()).collect()),
    ..Default::default()
  }
}

#[async_trait]
impl NegentropyReadStore for EventStore {
  async fn get_by_filters(&self, filters: &[Filter]) -> Result<Vec<Event>, StoreError> {
    self.try_get_by_filters(filters)
  }
  async fn get_sync_pairs(&self, filters: &[Filter]) -> Result<Vec<SyncPair>, StoreError> {
    self.try_get_sync_pairs(filters)
  }
  fn as_writer(&self) -> Option<&dyn NegentropyWriteStore> {
    Some(self)
  }
  async fn mark_seen(&self, id: &str, relay: &str) -> Result<(), StoreError> {
    self.try_get_event(id)?;
    self.mark_seen(id, relay);
    Ok(())
  }
  async fn mark_shared(&self, ids: &[&str], relay: &str) -> Result<(), StoreError> {
    // A database may return inventory pairs without hydrating full events.
    // Fetch a bounded page in one query before updating cached provenance.
    if self.database().is_some() {
      self.try_get_by_filters(&[shared_events(ids)])?;
    }
    for id in ids {
      self.mark_seen(id, relay);
    }
    Ok(())
  }
}

#[async_trait]
impl NegentropyReadStore for AsyncEventStore {
  async fn get_by_filters(&self, filters: &[Filter]) -> Result<Vec<Event>, StoreError> {
    self.get_by_filters(filters).await
  }
  async fn get_sync_pairs(&self, filters: &[Filter]) -> Result<Vec<SyncPair>, StoreError> {
    self.get_sync_pairs(filters).await
  }
  fn as_writer(&self) -> Option<&dyn NegentropyWriteStore> {
    Some(self)
  }
  async fn mark_seen(&self, id: &str, relay: &str) -> Result<(), StoreError> {
    // get_sync_pairs can come directly from a database without hydrating events.
    self.get_event(id).await?;
    EventStore::mark_seen(self, id, relay);
    Ok(())
  }
  async fn mark_shared(&self, ids: &[&str], relay: &str) -> Result<(), StoreError> {
    if self.database().is_some() || EventStore::database(self).is_some() {
      self.get_by_filters(&[shared_events(ids)]).await?;
    }
    for id in ids {
      EventStore::mark_seen(self, id, relay);
    }
    Ok(())
  }
}

#[async_trait]
impl NegentropyWriteStore for EventStore {
  async fn add_from(&self, event: Event, relay: &str) -> Result<Option<Event>, StoreError> {
    let mut cached = CachedEvent::from(event);
    add_seen_relay(&mut cached, relay);
    self.try_add_cached(cached)
  }
}

#[async_trait]
impl NegentropyWriteStore for AsyncEventStore {
  async fn add_from(&self, event: Event, relay: &str) -> Result<Option<Event>, StoreError> {
    self.add_from(event, relay).await
  }
}

fn pair(event: &Event) -> SyncPair {
  SyncPair {
    id: event.id.clone(),
    created_at: event.created_at,
  }
}

#[derive(Clone)]
pub struct SyncEventList(Arc<Mutex<IndexMap<String, CachedEvent>>>);

impl SyncEventList {
  pub fn new(events: impl IntoIterator<Item = Event>) -> Self {
    Self(Arc::new(Mutex::new(
      events
        .into_iter()
        .map(|event| (event.id.clone(), CachedEvent::from(event)))
        .collect(),
    )))
  }

  pub fn get(&self, id: &str) -> Option<CachedEvent> {
    self.0.lock().get(id).cloned()
  }
}

#[async_trait]
impl NegentropyReadStore for SyncEventList {
  async fn inventory(&self, _: &Filter) -> Result<Vec<SyncPair>, StoreError> {
    Ok(self.0.lock().values().map(|event| pair(event)).collect())
  }

  async fn get_by_filters(&self, filters: &[Filter]) -> Result<Vec<Event>, StoreError> {
    Ok(
      self
        .0
        .lock()
        .values()
        .filter(|event| filters.iter().any(|f| f.matches(event)))
        .map(|event| event.as_ref().clone())
        .collect(),
    )
  }

  async fn get_event(&self, id: &str) -> Result<Option<Event>, StoreError> {
    Ok(self.get(id).map(CachedEvent::into_event))
  }

  async fn mark_seen(&self, id: &str, relay: &str) -> Result<(), StoreError> {
    if let Some(event) = self.0.lock().get_mut(id) {
      add_seen_relay(event, relay);
    }
    Ok(())
  }
}

#[async_trait]
impl NegentropyReadStore for Vec<Event> {
  // A plain list is already the caller's snapshot, as with a list of pairs.
  async fn inventory(&self, _: &Filter) -> Result<Vec<SyncPair>, StoreError> {
    Ok(self.iter().map(pair).collect())
  }
  async fn get_by_filters(&self, filters: &[Filter]) -> Result<Vec<Event>, StoreError> {
    Ok(
      self
        .iter()
        .filter(|e| filters.iter().any(|f| f.matches(e)))
        .cloned()
        .collect(),
    )
  }
}

#[derive(Clone)]
pub struct SyncStore(pub(super) Arc<dyn NegentropyReadStore>);

impl<S: NegentropyReadStore> From<S> for SyncStore {
  fn from(store: S) -> Self {
    Self(Arc::new(store))
  }
}

impl SyncStore {
  pub fn from_shared(store: Arc<dyn NegentropyReadStore>) -> Self {
    Self(store)
  }
}

#[derive(Clone)]
pub enum SyncInventory {
  Pairs(Arc<[SyncPair]>),
  Store(SyncStore),
}

impl From<Vec<SyncPair>> for SyncInventory {
  fn from(items: Vec<SyncPair>) -> Self {
    Self::Pairs(items.into())
  }
}

impl From<SyncStore> for SyncInventory {
  fn from(store: SyncStore) -> Self {
    Self::Store(store)
  }
}

impl<S: NegentropyReadStore> From<S> for SyncInventory {
  fn from(store: S) -> Self {
    Self::Store(store.into())
  }
}

pub async fn load_sync_pairs(
  store: &dyn NegentropyReadStore,
  filter: &Filter,
) -> Result<Vec<SyncPair>, StoreError> {
  store.get_sync_pairs(std::slice::from_ref(filter)).await
}

pub async fn build_storage_from_filter(
  store: &dyn NegentropyReadStore,
  filter: &Filter,
) -> Result<NegentropyStorageVector, NegentropyProtocolError> {
  build_storage_vector(&load_sync_pairs(store, filter).await?)
}

pub fn build_storage_vector(
  items: &[SyncPair],
) -> Result<NegentropyStorageVector, NegentropyProtocolError> {
  let mut storage = NegentropyStorageVector::with_capacity(items.len());
  items.iter().try_for_each(|item| {
    // Bounds encode a time delta plus one, and JS peers require that
    // value to fit in Number.MAX_SAFE_INTEGER.
    if item.created_at >= (1 << 53) - 1 {
      return Err(NegentropyProtocolError::InvalidTimestamp);
    }
    let mut bytes = [0; 32];
    hex::decode_to_slice(&item.id, &mut bytes).map_err(|_| NegentropyProtocolError::InvalidId)?;
    storage
      .insert(item.created_at, Id::from_byte_array(bytes))
      .map_err(NegentropyProtocolError::from)
  })?;
  // The protocol crate deduplicates during sealing. Applesauce rejects
  // repeated (timestamp, id) pairs when constructing the inventory.
  storage
    .seal()
    .and_then(|()| storage.size())
    .map_err(NegentropyProtocolError::from)
    .and_then(|count| {
      if count == items.len() {
        Ok(storage)
      } else {
        Err(NegentropyProtocolError::DuplicateItem)
      }
    })
}
