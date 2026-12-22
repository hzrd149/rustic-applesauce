use std::{ops::Deref, sync::Arc};

use crate::{
  Event, Filter,
  factory::EventTemplate,
  helpers::{Rumor, verify_rumor},
  rx::{ObservableExt, Rx},
};

use super::{EventDatabase, EventStore, EventStoreOptions, StoreError};

// Only expose the unsigned wire type after checking both invariants. A
// database shared with signed events must not silently strip their signatures.
pub(super) fn checked_rumor(event: Event) -> Option<Rumor> {
  (event.sig.is_empty() && verify_rumor(&event)).then_some(Rumor {
    id: event.id,
    pubkey: event.pubkey,
    template: EventTemplate {
      kind: event.kind,
      created_at: event.created_at,
      content: event.content,
      tags: event.tags,
    },
  })
}

pub(super) fn rumor_options(mut options: EventStoreOptions) -> EventStoreOptions {
  options.optimistic_verifier = None;
  options.verify_event = Some(Arc::new(|event| {
    event.sig.is_empty() && verify_rumor(event)
  }));
  options
}

#[derive(Clone)]
pub struct RumorStore(EventStore);

impl Default for RumorStore {
  fn default() -> Self {
    Self::new()
  }
}

impl RumorStore {
  pub fn new() -> Self {
    Self::with_options(EventStoreOptions::default())
  }

  pub fn with_options(options: EventStoreOptions) -> Self {
    Self(EventStore::with_options(rumor_options(options)))
  }

  pub fn add_rumor(&self, rumor: Rumor) -> Option<Rumor> {
    self.add(rumor.into()).and_then(checked_rumor)
  }

  pub fn get_rumor(&self, id: &str) -> Option<Rumor> {
    self.get_event(id).and_then(checked_rumor)
  }

  pub fn get_replaceable_rumor(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Option<Rumor> {
    self
      .get_replaceable(kind, pubkey, identifier)
      .and_then(checked_rumor)
  }

  pub fn with_database<D: EventDatabase>(
    options: EventStoreOptions,
    database: D,
  ) -> Result<Self, StoreError> {
    EventStore::with_database(rumor_options(options), database).map(Self)
  }
}

impl Deref for RumorStore {
  type Target = EventStore;

  fn deref(&self) -> &Self::Target {
    &self.0
  }
}

impl EventStore {
  pub fn rumor(&self, id: &str) -> Rx<Option<Rumor>> {
    self
      .event(id)
      .map(|event| event.and_then(checked_rumor))
      .into_cloneable_boxed()
  }

  pub fn replaceable_rumor(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Rx<Option<Rumor>> {
    self
      .replaceable(kind, pubkey, identifier)
      .map(|event| event.and_then(checked_rumor))
      .into_cloneable_boxed()
  }

  pub fn rumor_filters(&self, filters: &[Filter], only_new: bool) -> Rx<Rumor> {
    self
      .filters(filters, only_new)
      .filter_map(checked_rumor)
      .into_cloneable_boxed()
  }

  pub fn rumor_timeline(&self, filters: &[Filter]) -> Rx<Vec<Rumor>> {
    self
      .timeline(filters)
      .map(|events| events.into_iter().filter_map(checked_rumor).collect())
      .into_cloneable_boxed()
  }
}
