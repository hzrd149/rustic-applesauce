use std::{
  collections::{HashMap, HashSet},
  sync::Arc,
};

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use crate::{
  Event, ReplaceKey,
  helpers::{AddressPointer, EventPointer, get_delete_address_pointers, get_delete_event_pointers},
  rx::{ObservableExt, Observer, Rx, Subject},
};

use super::EventMemory;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum EventLookup {
  Event(EventPointer),
  Address(AddressPointer),
}

impl EventLookup {
  pub(crate) fn matches(&self, event: &Event) -> bool {
    match self {
      Self::Event(pointer) => {
        pointer.id == event.id
          && pointer
            .author
            .as_ref()
            .is_none_or(|author| *author == event.pubkey)
          && pointer.kind.is_none_or(|kind| kind == event.kind)
      }
      Self::Address(pointer) => event
        .replace_key()
        .is_some_and(|(kind, author, identifier)| {
          kind == pointer.kind && author == pointer.pubkey && identifier == pointer.identifier
        }),
    }
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeleteEventNotification {
  pub pointer: EventLookup,
  pub until: u64,
}

impl DeleteEventNotification {
  pub(super) fn targets(&self, memory: &EventMemory) -> Vec<Event> {
    let events = match &self.pointer {
      EventLookup::Event(pointer) => memory.peek(&pointer.id).cloned().into_iter().collect(),
      EventLookup::Address(pointer) => {
        memory.get_replaceable_history(pointer.kind, &pointer.pubkey, Some(&pointer.identifier))
      }
    };
    events
      .into_iter()
      .filter(|event| event.created_at <= self.until && self.pointer.matches(event))
      .collect()
  }
}

pub trait DeleteManagerBackend: Send + Sync + 'static {
  fn deleted(&self) -> Rx<DeleteEventNotification>;
  fn add(&self, event: &Event) -> Vec<DeleteEventNotification>;
  fn check(&self, event: &Event) -> bool;

  fn filter(&self, events: &[Event]) -> Vec<Event> {
    events
      .iter()
      .filter(|event| !self.check(event))
      .cloned()
      .collect()
  }
}

#[async_trait::async_trait]
pub trait AsyncDeleteManagerBackend: Send + Sync + 'static {
  fn deleted(&self) -> Rx<DeleteEventNotification>;
  async fn add(&self, event: &Event) -> Vec<DeleteEventNotification>;
  async fn check(&self, event: &Event) -> bool;

  async fn filter(&self, events: &[Event]) -> Vec<Event> {
    let mut visible = Vec::new();
    for event in events {
      if !self.check(event).await {
        visible.push(event.clone());
      }
    }
    visible
  }
}

#[derive(Default)]
struct Tombstones {
  ids: HashMap<String, HashSet<String>>,
  addresses: HashMap<ReplaceKey, u64>,
}

#[derive(Clone)]
pub struct DeleteManager {
  backend: Arc<dyn DeleteManagerBackend>,
  pub(super) native: bool,
}

struct MemoryDeletes {
  tombstones: Mutex<Tombstones>,
  notifications: Subject<DeleteEventNotification>,
}

impl Default for DeleteManager {
  fn default() -> Self {
    Self {
      native: true,
      backend: Arc::new(MemoryDeletes {
        tombstones: Mutex::default(),
        notifications: Subject::shared(),
      }),
    }
  }
}

impl DeleteManager {
  pub fn new() -> Self {
    Self::default()
  }

  pub fn with_backend(backend: impl DeleteManagerBackend) -> Self {
    Self {
      native: false,
      backend: Arc::new(backend),
    }
  }

  pub fn deleted(&self) -> Rx<DeleteEventNotification> {
    self.backend.deleted()
  }

  pub fn add(&self, event: &Event) -> Vec<DeleteEventNotification> {
    self.backend.add(event)
  }

  pub fn check(&self, event: &Event) -> bool {
    self.backend.check(event)
  }

  pub fn filter(&self, events: &[Event]) -> Vec<Event> {
    self.backend.filter(events)
  }

  pub(super) fn pointers(event: &Event) -> Vec<DeleteEventNotification> {
    if event.kind != 5 {
      return Vec::new();
    }
    get_delete_event_pointers(event)
      .into_iter()
      .map(EventLookup::Event)
      .chain(
        get_delete_address_pointers(event)
          .into_iter()
          .map(EventLookup::Address),
      )
      .map(|pointer| DeleteEventNotification {
        pointer,
        until: event.created_at,
      })
      .collect()
  }
}

impl DeleteManagerBackend for MemoryDeletes {
  fn deleted(&self) -> Rx<DeleteEventNotification> {
    self.notifications.clone().into_cloneable_boxed()
  }

  fn add(&self, event: &Event) -> Vec<DeleteEventNotification> {
    let notifications = DeleteManager::pointers(event);
    {
      let mut state = self.tombstones.lock();
      for deletion in &notifications {
        match &deletion.pointer {
          EventLookup::Event(pointer) => {
            state
              .ids
              .entry(event.pubkey.clone())
              .or_default()
              .insert(pointer.id.clone());
          }
          EventLookup::Address(pointer) => {
            let key = (
              pointer.kind,
              pointer.pubkey.clone(),
              pointer.identifier.clone(),
            );
            let until = state.addresses.entry(key).or_default();
            // Replaying older deletion requests must not resurrect content.
            *until = (*until).max(deletion.until);
          }
        }
      }
    }
    for deletion in &notifications {
      let _ = self.notifications.clone().on_next(deletion.clone());
    }
    notifications
  }

  fn check(&self, event: &Event) -> bool {
    let state = self.tombstones.lock();
    state
      .ids
      .get(&event.pubkey)
      .is_some_and(|ids| ids.contains(&event.id))
      || event
        .replace_key()
        .and_then(|key| state.addresses.get(&key))
        .is_some_and(|until| *until >= event.created_at)
  }
}

#[derive(Clone)]
pub struct AsyncDeleteManager(Arc<dyn AsyncDeleteManagerBackend>);

#[async_trait::async_trait]
impl AsyncDeleteManagerBackend for DeleteManager {
  fn deleted(&self) -> Rx<DeleteEventNotification> {
    self.deleted()
  }

  async fn add(&self, event: &Event) -> Vec<DeleteEventNotification> {
    self.add(event)
  }

  async fn check(&self, event: &Event) -> bool {
    self.check(event)
  }

  async fn filter(&self, events: &[Event]) -> Vec<Event> {
    self.filter(events)
  }
}

impl Default for AsyncDeleteManager {
  fn default() -> Self {
    Self::with_backend(DeleteManager::default())
  }
}

impl AsyncDeleteManager {
  pub fn new() -> Self {
    Self::default()
  }

  pub fn with_backend(backend: impl AsyncDeleteManagerBackend) -> Self {
    Self(Arc::new(backend))
  }

  pub fn deleted(&self) -> Rx<DeleteEventNotification> {
    self.0.deleted()
  }

  pub async fn add(&self, event: &Event) -> Vec<DeleteEventNotification> {
    self.0.add(event).await
  }

  pub async fn check(&self, event: &Event) -> bool {
    self.0.check(event).await
  }

  pub async fn filter(&self, events: &[Event]) -> Vec<Event> {
    self.0.filter(events).await
  }
}
