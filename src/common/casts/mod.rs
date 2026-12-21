pub use crate::casts::{
  CAST_REF_SYMBOL, CASTS_SYMBOL, Cast, CastError, EventCast, PubkeyCast, User, cast_event,
  cast_pubkey, cast_user,
};
use crate::{
  Event,
  common::{helpers as h, models as m},
  helpers::{AddressPointer, EventPointer, get_replaceable_identifier, naddr_encode},
  rx::{
    ObservableExt, Rx,
    observable::{cast_event_stream, cast_timeline_stream},
    of, with_immediate_value_or_default,
  },
  store::{EventLookup, EventStore},
};

// Newtypes keep the validation boundary distinct from the shared event, author
// and reference machinery. Derived casts expose their parent's methods via Deref.
macro_rules! event_cast {
  ($name:ident, $check:expr) => {
    event_cast!($name, EventCast, $check);
  };
  ($name:ident, $parent:ident, $check:expr) => {
    #[derive(Clone, Debug, PartialEq, Eq)]
    pub struct $name($parent);

    impl $name {
      pub fn new(event: Event, store: &EventStore) -> Result<Self, CastError> {
        <Self as Cast>::new(event, store)
      }
    }

    impl Cast for $name {
      fn new(event: Event, store: &EventStore) -> Result<Self, CastError> {
        if !($check)(&event) {
          return Err(CastError::InvalidEvent(stringify!($name).to_owned()));
        }
        <$parent as Cast>::new(event, store).map(Self)
      }

      fn base_mut(&mut self) -> &mut EventCast {
        self.0.base_mut()
      }
    }

    impl std::ops::Deref for $name {
      type Target = $parent;
      fn deref(&self) -> &Self::Target {
        &self.0
      }
    }
  };
}

macro_rules! metadata_cast {
  ($name:ident, $ty:ty, $parse:expr) => {
    #[derive(Clone, Debug, PartialEq)]
    pub struct $name(EventCast, std::sync::Arc<$ty>);

    impl $name {
      pub fn new(event: Event, store: &EventStore) -> Result<Self, CastError> {
        <Self as Cast>::new(event, store)
      }

      pub fn metadata(&self) -> &$ty {
        &self.1
      }
    }

    impl Cast for $name {
      fn new(event: Event, store: &EventStore) -> Result<Self, CastError> {
        let metadata =
          ($parse)(&event).ok_or_else(|| CastError::InvalidEvent(stringify!($name).to_owned()))?;
        Ok(Self(EventCast::new(event, store), metadata.into()))
      }

      fn base_mut(&mut self) -> &mut EventCast {
        &mut self.0
      }
    }

    impl std::ops::Deref for $name {
      type Target = EventCast;
      fn deref(&self) -> &Self::Target {
        &self.0
      }
    }
  };
}

macro_rules! fields {
  ($($method:ident : $ty:ty = $getter:path),+ $(,)?) => {
    $(pub fn $method(&self) -> $ty { $getter(&self.event) })+
  };
}

macro_rules! timelines {
  ($($method:ident : $cast:ident = $model:ident),+ $(,)?) => {
    $(pub fn $method(&self) -> Rx<Vec<$cast>> {
      self.reference(stringify!($method), |store| {
        cast_timeline_stream(m::$model(store, &self.event), store)
      })
    })+
  };
}

fn pointer(event: &Event) -> AddressPointer {
  AddressPointer {
    kind: event.kind,
    pubkey: event.pubkey.clone(),
    identifier: get_replaceable_identifier(event).to_owned(),
    relays: vec![],
  }
}

fn hinted_pointer(event: &EventCast) -> Rx<AddressPointer> {
  let base = pointer(&event.event);
  let mailboxes = event.store.mailboxes(&event.event.pubkey);
  with_immediate_value_or_default(mailboxes, None)
    .map(move |mailboxes| {
      let mut address = base.clone();
      if let Some(mailboxes) = mailboxes {
        address
          .relays
          .extend(mailboxes.outboxes.into_iter().take(3));
      }
      address
    })
    .into_cloneable_boxed()
}

macro_rules! addressable {
  () => {
    pub fn pointer(&self) -> AddressPointer {
      pointer(&self.event)
    }
    pub fn pointer_stream(&self) -> Rx<AddressPointer> {
      hinted_pointer(self)
    }
    pub fn address(&self) -> Option<String> {
      naddr_encode(&self.pointer())
    }
    pub fn address_stream(&self) -> Rx<Option<String>> {
      self
        .pointer_stream()
        .map(|p| naddr_encode(&p))
        .into_cloneable_boxed()
    }
  };
}

fn link(address: Option<AddressPointer>, event: Option<EventPointer>) -> Option<EventLookup> {
  address
    .map(EventLookup::Address)
    .or_else(|| event.map(EventLookup::Event))
}

fn resolve(store: &EventStore, pointer: Option<EventLookup>) -> Rx<Option<Event>> {
  match pointer {
    Some(pointer) => store.event_by_pointer(pointer),
    None => of(None),
  }
}

fn address_cast<C: Cast>(store: &EventStore, pointer: Option<AddressPointer>) -> Rx<Option<C>> {
  cast_event_stream(resolve(store, pointer.map(EventLookup::Address)), store)
}

fn event_cast_by_id<C: Cast>(store: &EventStore, pointer: Option<EventPointer>) -> Rx<Option<C>> {
  cast_event_stream(resolve(store, pointer.map(EventLookup::Event)), store)
}

mod badges;
mod git;
mod handlers;
mod lists;
mod manifests;
mod media;
mod profile;
mod reports;
mod social;
mod trusted;
mod user;

pub use badges::*;
pub use git::*;
pub use handlers::*;
pub use lists::*;
pub use manifests::*;
pub use media::*;
pub use profile::*;
pub use reports::*;
pub use social::*;
pub use trusted::*;

#[cfg(test)]
mod tests;
