use crate::rx::of as once;
use crate::{
  Event, Filter,
  helpers::{AddressPointer, RelationTarget, build_common_event_relation_filters},
  rx::{ObservableExt, Rx},
  store::EventStore,
};

mod channels;
mod git;
mod handlers;
mod lists;
mod messages;
mod nsite;
mod thread;
mod zaps;

pub use channels::*;
pub use git::*;
pub use handlers::*;
pub use lists::*;
pub use messages::*;
pub use nsite::*;
pub use thread::*;
pub use zaps::*;

fn kinds(kinds: &[u64]) -> Filter {
  Filter {
    kinds: Some(kinds.to_vec()),
    ..Filter::default()
  }
}

pub(super) fn authored(event_kinds: &[u64], pubkey: &str) -> Filter {
  Filter {
    authors: Some(vec![pubkey.to_owned()]),
    ..kinds(event_kinds)
  }
}

pub(super) fn tagged(event_kinds: &[u64], tag: &str, value: &str) -> Filter {
  let mut filter = kinds(event_kinds);
  filter
    .tags
    .insert(format!("#{tag}"), vec![value.to_owned()]);
  filter
}

fn related(store: &EventStore, event_kinds: &[u64], target: RelationTarget<'_>) -> Rx<Vec<Event>> {
  store.timeline(&build_common_event_relation_filters(
    &kinds(event_kinds),
    target,
  ))
}

fn matching(
  store: &EventStore,
  filter: Filter,
  predicate: impl Fn(&Event) -> bool + Clone + Send + Sync + 'static,
) -> Rx<Vec<Event>> {
  store
    .timeline(&[filter])
    .map(move |mut values| {
      values.retain(&predicate);
      values
    })
    .into_cloneable_boxed()
}

pub(super) fn by_address(store: &EventStore, pointer: &AddressPointer) -> Rx<Option<Event>> {
  store.addressable(pointer)
}

pub(super) fn lookup(store: &EventStore, target: RelationTarget<'_>) -> Rx<Option<Event>> {
  match target {
    RelationTarget::Id(id) => store.event(id),
    RelationTarget::Event(event) => store.event(&event.id),
    RelationTarget::EventPointer(pointer) => {
      store.event_by_pointer(crate::store::EventLookup::Event(pointer.clone()))
    }
    RelationTarget::AddressPointer(pointer) => by_address(store, pointer),
  }
}

#[cfg(test)]
pub(super) mod tests;
