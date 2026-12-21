use super::{Action, edit::*};
use crate::{
  common::factories::{
    BlockedRelaysFactory, DmRelaysFactory, FavoriteRelaysFactory, SearchRelaysFactory, Values,
  },
  helpers::AddressPointer,
};

#[derive(Debug, Clone)]
pub struct RelayEntries<T = String> {
  pub public: Vec<T>,
  pub hidden: Vec<T>,
}

impl<T> From<Vec<T>> for RelayEntries<T> {
  fn from(public: Vec<T>) -> Self {
    Self {
      public,
      hidden: Vec::new(),
    }
  }
}

impl<T> Default for RelayEntries<T> {
  fn default() -> Self {
    Vec::new().into()
  }
}

macro_rules! relay_actions {
  ($add:ident, $remove:ident, $kind:literal, $factory:ident) => {
    pub fn $add(relays: impl Into<Values>, hidden: bool) -> Action {
      let relays = relays.into();
      update($kind, move |event| {
        let factory = upsert(event, $factory::create);
        send(factory.add_relay(relays.clone(), hidden))
      })
    }

    pub fn $remove(relays: impl Into<Values>, hidden: bool) -> Action {
      let relays = relays.into();
      update($kind, move |event| {
        let factory = upsert(event, $factory::create);
        send(factory.remove_relay(relays.clone(), hidden))
      })
    }
  };
}

relay_actions!(
  add_blocked_relay,
  remove_blocked_relay,
  10006,
  BlockedRelaysFactory
);
relay_actions!(
  add_search_relay,
  remove_search_relay,
  10007,
  SearchRelaysFactory
);
relay_actions!(
  add_favorite_relay,
  remove_favorite_relay,
  10012,
  FavoriteRelaysFactory
);

pub fn add_direct_message_relay(relays: impl Into<Values>) -> Action {
  let relays = relays.into();
  update(10050, move |event| {
    let factory = upsert(event, DmRelaysFactory::create);
    send(factory.add_relay(relays.clone(), false))
  })
}

pub fn remove_direct_message_relay(relays: impl Into<Values>) -> Action {
  let relays = relays.into();
  update(10050, move |event| {
    let factory = upsert(event, DmRelaysFactory::create);
    send(factory.remove_relay(relays.clone(), false))
  })
}

pub fn new_direct_message_relays(relays: Vec<String>) -> Action {
  create_list(10050, "DM relays event already exists", move || {
    send(DmRelaysFactory::create().add_relay(relays.clone(), false))
  })
}

pub fn new_search_relays(relays: impl Into<RelayEntries>) -> Action {
  let relays = relays.into();
  create_list(10007, "Search relays event already exists", move || {
    let mut factory = SearchRelaysFactory::create().add_relay(relays.public.clone(), false);
    if !relays.hidden.is_empty() {
      factory = factory.add_relay(relays.hidden.clone(), true);
    }
    send(factory)
  })
}

pub fn add_favorite_relay_set(sets: impl Into<Values<AddressPointer>>, hidden: bool) -> Action {
  let sets = sets.into();
  update(10012, move |event| {
    let factory = upsert(event, FavoriteRelaysFactory::create);
    send(factory.add_relay_set(sets.clone(), hidden))
  })
}

pub fn remove_favorite_relay_set(sets: impl Into<Values<AddressPointer>>, hidden: bool) -> Action {
  let sets = sets.into();
  update(10012, move |event| {
    let factory = upsert(event, FavoriteRelaysFactory::create);
    send(factory.remove_relay_set(sets.clone(), hidden))
  })
}

pub fn new_favorite_relays(
  relays: impl Into<RelayEntries>,
  sets: impl Into<RelayEntries<AddressPointer>>,
) -> Action {
  let relays = relays.into();
  let sets = sets.into();
  create_list(10012, "Favorite relays event already exists", move || {
    let mut factory = FavoriteRelaysFactory::create().add_relay(relays.public.clone(), false);
    if !relays.hidden.is_empty() {
      factory = factory.add_relay(relays.hidden.clone(), true);
    }
    factory = factory.add_relay_set(sets.public.clone(), false);
    if !sets.hidden.is_empty() {
      factory = factory.add_relay_set(sets.hidden.clone(), true);
    }
    send(factory)
  })
}
