use std::{error::Error, sync::Arc};

use async_trait::async_trait;
use thiserror::Error;

use super::{EventLookup, SyncPair};
use crate::{Event, Filter, compare_events_newest_first};

#[derive(Debug, Error, Clone)]
pub enum StoreError {
  #[error("event database failed: {0}")]
  Database(#[source] Arc<dyn Error + Send + Sync>),
  #[error("this database requires an asynchronous operation")]
  AsyncRequired,
  #[error("event store has been disposed")]
  Disposed,
  #[error("event versions must share an author and replacement address")]
  MismatchedEvent,
  #[error("event loader lagged and missed {0} events")]
  LoaderLagged(u64),
  #[error("asynchronous event loading requires a Tokio runtime")]
  LoaderRuntime,
}

impl StoreError {
  pub(super) fn database(error: impl Error + Send + Sync + 'static) -> Self {
    Self::Database(Arc::new(error))
  }
}

fn pairs(events: Vec<Event>) -> Vec<SyncPair> {
  events
    .into_iter()
    .map(|event| SyncPair {
      id: event.id,
      created_at: event.created_at,
    })
    .collect()
}

fn timeline(mut events: Vec<Event>) -> Vec<Event> {
  events.sort_by_key(|event| std::cmp::Reverse(event.created_at));
  events
}

fn history(mut events: Vec<Event>, identifier: Option<&str>) -> Vec<Event> {
  let target = identifier.unwrap_or_default();
  events.retain(|event| event.replace_key().is_some_and(|(_, _, id)| id == target));
  events.sort_unstable_by(compare_events_newest_first);
  events
}

pub trait EventDatabase: Send + Sync + 'static {
  type Error: Error + Send + Sync + 'static;

  fn has_event(&self, id: &str) -> Result<bool, Self::Error> {
    self.get_event(id).map(|event| event.is_some())
  }

  fn get_event(&self, id: &str) -> Result<Option<Event>, Self::Error> {
    self
      .get_by_filters(&[by_id(id)])
      .map(|events| events.into_iter().next())
  }

  fn has_replaceable(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Result<bool, Self::Error> {
    self
      .get_replaceable(kind, pubkey, identifier)
      .map(|event| event.is_some())
  }

  fn get_replaceable(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Result<Option<Event>, Self::Error> {
    self
      .get_replaceable_history(kind, pubkey, identifier)
      .map(|events| events.into_iter().next())
  }

  fn get_replaceable_history(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Result<Vec<Event>, Self::Error> {
    self
      .get_by_filters(&[coordinate(kind, pubkey)])
      .map(|events| history(events, identifier))
  }

  fn add(&self, event: Event) -> Result<Event, Self::Error> {
    if let Some(current) = self.get_event(&event.id)? {
      return Ok(current);
    }
    self.transaction(Some(&event), &[])?;
    Ok(event)
  }

  fn remove(&self, id: &str) -> Result<bool, Self::Error> {
    self.remove_by_filters(&[by_id(id)]).map(|count| count > 0)
  }

  // Stores resolve filters into exact rows before committing a deletion.
  // Adapters can reject unsupported selectors before that conversion.
  fn validate_removal(&self, _filters: &[Filter]) -> Result<(), Self::Error> {
    Ok(())
  }

  fn remove_by_filters(&self, filters: &[Filter]) -> Result<usize, Self::Error> {
    self.validate_removal(filters)?;
    let ids: Vec<_> = self
      .get_sync_pairs(filters)?
      .into_iter()
      .map(|pair| pair.id)
      .collect();
    if !ids.is_empty() {
      self.transaction(None, &ids)?;
    }
    Ok(ids.len())
  }

  fn update(&self, event: &Event) -> Result<bool, Self::Error> {
    // Adapters maintaining metadata indexes can refresh them here.
    self
      .get_event(&event.id)
      .map(|stored| stored.as_ref() == Some(event))
  }

  fn get_by_filters(&self, filters: &[Filter]) -> Result<Vec<Event>, Self::Error>;

  fn get_timeline(&self, filters: &[Filter]) -> Result<Vec<Event>, Self::Error> {
    self.get_by_filters(filters).map(timeline)
  }

  fn get_sync_pairs(&self, filters: &[Filter]) -> Result<Vec<SyncPair>, Self::Error> {
    self.get_by_filters(filters).map(pairs)
  }

  // Replacement and deletion are a single durable change. A failure must
  // leave the previous version readable and must not publish a new snapshot.
  fn transaction(&self, add: Option<&Event>, remove: &[String]) -> Result<(), Self::Error>;
}

#[async_trait]
pub trait AsyncEventDatabase: Send + Sync + 'static {
  type Error: Error + Send + Sync + 'static;

  async fn has_event(&self, id: &str) -> Result<bool, Self::Error> {
    self.get_event(id).await.map(|event| event.is_some())
  }

  async fn get_event(&self, id: &str) -> Result<Option<Event>, Self::Error> {
    self
      .get_by_filters(&[by_id(id)])
      .await
      .map(|events| events.into_iter().next())
  }

  async fn has_replaceable(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Result<bool, Self::Error> {
    self
      .get_replaceable(kind, pubkey, identifier)
      .await
      .map(|event| event.is_some())
  }

  async fn get_replaceable(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Result<Option<Event>, Self::Error> {
    self
      .get_replaceable_history(kind, pubkey, identifier)
      .await
      .map(|events| events.into_iter().next())
  }

  async fn get_replaceable_history(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Result<Vec<Event>, Self::Error> {
    self
      .get_by_filters(&[coordinate(kind, pubkey)])
      .await
      .map(|events| history(events, identifier))
  }

  async fn add(&self, event: Event) -> Result<Event, Self::Error> {
    if let Some(current) = self.get_event(&event.id).await? {
      return Ok(current);
    }
    self.transaction(Some(&event), &[]).await?;
    Ok(event)
  }

  async fn remove(&self, id: &str) -> Result<bool, Self::Error> {
    self
      .remove_by_filters(&[by_id(id)])
      .await
      .map(|count| count > 0)
  }

  // Stores resolve filters into exact rows before committing a deletion.
  // Adapters can reject unsupported selectors before that conversion.
  fn validate_removal(&self, _filters: &[Filter]) -> Result<(), Self::Error> {
    Ok(())
  }

  async fn remove_by_filters(&self, filters: &[Filter]) -> Result<usize, Self::Error> {
    self.validate_removal(filters)?;
    let ids: Vec<_> = self
      .get_sync_pairs(filters)
      .await?
      .into_iter()
      .map(|pair| pair.id)
      .collect();
    if !ids.is_empty() {
      self.transaction(None, &ids).await?;
    }
    Ok(ids.len())
  }

  async fn update(&self, event: &Event) -> Result<bool, Self::Error> {
    // Adapters maintaining metadata indexes can refresh them here.
    self
      .get_event(&event.id)
      .await
      .map(|stored| stored.as_ref() == Some(event))
  }

  async fn get_by_filters(&self, filters: &[Filter]) -> Result<Vec<Event>, Self::Error>;

  async fn get_timeline(&self, filters: &[Filter]) -> Result<Vec<Event>, Self::Error> {
    self.get_by_filters(filters).await.map(timeline)
  }

  async fn get_sync_pairs(&self, filters: &[Filter]) -> Result<Vec<SyncPair>, Self::Error> {
    self.get_by_filters(filters).await.map(pairs)
  }

  async fn transaction(&self, add: Option<&Event>, remove: &[String]) -> Result<(), Self::Error>;
}

pub(super) struct Erased<D>(pub D);

impl<D: EventDatabase> EventDatabase for Erased<D> {
  type Error = StoreError;

  fn has_event(&self, id: &str) -> Result<bool, StoreError> {
    self.0.has_event(id).map_err(StoreError::database)
  }

  fn get_event(&self, id: &str) -> Result<Option<Event>, StoreError> {
    self.0.get_event(id).map_err(StoreError::database)
  }

  fn has_replaceable(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Result<bool, StoreError> {
    self
      .0
      .has_replaceable(kind, pubkey, identifier)
      .map_err(StoreError::database)
  }

  fn get_replaceable(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Result<Option<Event>, StoreError> {
    self
      .0
      .get_replaceable(kind, pubkey, identifier)
      .map_err(StoreError::database)
  }

  fn get_replaceable_history(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Result<Vec<Event>, StoreError> {
    self
      .0
      .get_replaceable_history(kind, pubkey, identifier)
      .map_err(StoreError::database)
  }

  fn add(&self, event: Event) -> Result<Event, StoreError> {
    self.0.add(event).map_err(StoreError::database)
  }

  fn remove(&self, id: &str) -> Result<bool, StoreError> {
    self.0.remove(id).map_err(StoreError::database)
  }

  fn validate_removal(&self, filters: &[Filter]) -> Result<(), StoreError> {
    self
      .0
      .validate_removal(filters)
      .map_err(StoreError::database)
  }

  fn remove_by_filters(&self, filters: &[Filter]) -> Result<usize, StoreError> {
    self
      .0
      .remove_by_filters(filters)
      .map_err(StoreError::database)
  }

  fn update(&self, event: &Event) -> Result<bool, StoreError> {
    self.0.update(event).map_err(StoreError::database)
  }

  fn get_by_filters(&self, filters: &[Filter]) -> Result<Vec<Event>, StoreError> {
    self.0.get_by_filters(filters).map_err(StoreError::database)
  }

  fn get_timeline(&self, filters: &[Filter]) -> Result<Vec<Event>, StoreError> {
    self.0.get_timeline(filters).map_err(StoreError::database)
  }

  fn get_sync_pairs(&self, filters: &[Filter]) -> Result<Vec<SyncPair>, StoreError> {
    self.0.get_sync_pairs(filters).map_err(StoreError::database)
  }

  fn transaction(&self, add: Option<&Event>, remove: &[String]) -> Result<(), StoreError> {
    self
      .0
      .transaction(add, remove)
      .map_err(StoreError::database)
  }
}

#[async_trait]
impl<D: AsyncEventDatabase> AsyncEventDatabase for Erased<D> {
  type Error = StoreError;

  async fn has_event(&self, id: &str) -> Result<bool, StoreError> {
    self.0.has_event(id).await.map_err(StoreError::database)
  }

  async fn get_event(&self, id: &str) -> Result<Option<Event>, StoreError> {
    self.0.get_event(id).await.map_err(StoreError::database)
  }

  async fn has_replaceable(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Result<bool, StoreError> {
    self
      .0
      .has_replaceable(kind, pubkey, identifier)
      .await
      .map_err(StoreError::database)
  }

  async fn get_replaceable(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Result<Option<Event>, StoreError> {
    self
      .0
      .get_replaceable(kind, pubkey, identifier)
      .await
      .map_err(StoreError::database)
  }

  async fn get_replaceable_history(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Result<Vec<Event>, StoreError> {
    self
      .0
      .get_replaceable_history(kind, pubkey, identifier)
      .await
      .map_err(StoreError::database)
  }

  async fn add(&self, event: Event) -> Result<Event, StoreError> {
    self.0.add(event).await.map_err(StoreError::database)
  }

  async fn remove(&self, id: &str) -> Result<bool, StoreError> {
    self.0.remove(id).await.map_err(StoreError::database)
  }

  fn validate_removal(&self, filters: &[Filter]) -> Result<(), StoreError> {
    self
      .0
      .validate_removal(filters)
      .map_err(StoreError::database)
  }

  async fn remove_by_filters(&self, filters: &[Filter]) -> Result<usize, StoreError> {
    self
      .0
      .remove_by_filters(filters)
      .await
      .map_err(StoreError::database)
  }

  async fn update(&self, event: &Event) -> Result<bool, StoreError> {
    self.0.update(event).await.map_err(StoreError::database)
  }

  async fn get_by_filters(&self, filters: &[Filter]) -> Result<Vec<Event>, StoreError> {
    self
      .0
      .get_by_filters(filters)
      .await
      .map_err(StoreError::database)
  }

  async fn get_timeline(&self, filters: &[Filter]) -> Result<Vec<Event>, StoreError> {
    self
      .0
      .get_timeline(filters)
      .await
      .map_err(StoreError::database)
  }

  async fn get_sync_pairs(&self, filters: &[Filter]) -> Result<Vec<SyncPair>, StoreError> {
    self
      .0
      .get_sync_pairs(filters)
      .await
      .map_err(StoreError::database)
  }

  async fn transaction(&self, add: Option<&Event>, remove: &[String]) -> Result<(), StoreError> {
    self
      .0
      .transaction(add, remove)
      .await
      .map_err(StoreError::database)
  }
}

pub(super) fn by_id(id: &str) -> Filter {
  Filter {
    ids: Some(vec![id.to_owned()]),
    ..Default::default()
  }
}

pub(super) fn coordinate(kind: u64, author: &str) -> Filter {
  // A missing "d" tag and an empty "d" tag both identify the empty
  // address. Filtering by kind/author first includes both representations.
  Filter {
    kinds: Some(vec![kind]),
    authors: Some(vec![author.to_owned()]),
    ..Default::default()
  }
}

impl EventLookup {
  pub(super) fn filter(&self) -> Filter {
    match self {
      Self::Event(pointer) => by_id(&pointer.id),
      Self::Address(pointer) => coordinate(pointer.kind, &pointer.pubkey),
    }
  }
}
