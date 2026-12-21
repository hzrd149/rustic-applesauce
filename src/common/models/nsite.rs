use super::{Event, EventStore, ObservableExt, Rx, authored, kinds, lookup, matching, tagged};
use crate::{
  common::helpers::{
    NSITE_KIND, NSITE_ROOT_KIND, NSITE_SNAPSHOT_KIND, is_valid_nsite, is_valid_nsite_snapshot,
    is_valid_root_nsite,
  },
  helpers::{
    ProfilePointer, RelationTarget, get_replaceable_address, get_replaceable_address_from_pointer,
  },
};

const LIVE: &[u64] = &[NSITE_ROOT_KIND, NSITE_KIND];
const MANIFESTS: &[u64] = &[NSITE_ROOT_KIND, NSITE_KIND, NSITE_SNAPSHOT_KIND];

fn coordinate(target: RelationTarget<'_>) -> String {
  match target {
    RelationTarget::Id(id) => id.to_owned(),
    RelationTarget::AddressPointer(pointer) => get_replaceable_address_from_pointer(pointer),
    RelationTarget::Event(event) => get_replaceable_address(event).unwrap_or_default(),
    RelationTarget::EventPointer(pointer) => pointer.id.clone(),
  }
}

pub fn nsite_model<'a>(
  store: &EventStore,
  pointer: impl Into<RelationTarget<'a>>,
) -> Rx<Option<Event>> {
  lookup(store, pointer.into())
    .map(|event| event.filter(is_valid_nsite))
    .into_cloneable_boxed()
}

pub fn user_nsites_model(store: &EventStore, user: impl Into<ProfilePointer>) -> Rx<Vec<Event>> {
  let pubkey = &user.into().pubkey;
  matching(store, authored(LIVE, pubkey), is_valid_nsite)
}

pub fn root_nsite_model(store: &EventStore, user: impl Into<ProfilePointer>) -> Rx<Option<Event>> {
  super::user_event(store, NSITE_ROOT_KIND, user)
    .map(|event| event.filter(is_valid_root_nsite))
    .into_cloneable_boxed()
}

pub fn user_nsite_snapshots_model(
  store: &EventStore,
  user: impl Into<ProfilePointer>,
) -> Rx<Vec<Event>> {
  let pubkey = &user.into().pubkey;
  matching(
    store,
    authored(&[NSITE_SNAPSHOT_KIND], pubkey),
    is_valid_nsite_snapshot,
  )
}

pub fn nsite_snapshots_model<'a>(
  store: &EventStore,
  site: impl Into<RelationTarget<'a>>,
) -> Rx<Vec<Event>> {
  matching(
    store,
    tagged(&[NSITE_SNAPSHOT_KIND], "a", &coordinate(site.into())),
    is_valid_nsite_snapshot,
  )
}

pub fn nsite_copies_model<'a>(
  store: &EventStore,
  site: impl Into<RelationTarget<'a>>,
) -> Rx<Vec<Event>> {
  matching(
    store,
    tagged(LIVE, "a", &coordinate(site.into())),
    is_valid_nsite,
  )
}

pub fn nsite_lineage_model<'a>(
  store: &EventStore,
  site: impl Into<RelationTarget<'a>>,
) -> Rx<Vec<Event>> {
  matching(
    store,
    tagged(MANIFESTS, "A", &coordinate(site.into())),
    is_valid_nsite,
  )
}

pub fn app_nsites_model<'a>(
  store: &EventStore,
  app: impl Into<RelationTarget<'a>>,
) -> Rx<Vec<Event>> {
  let address = coordinate(app.into());
  // NIP-01 indexes single-letter tags only.
  matching(store, kinds(MANIFESTS), move |event| {
    is_valid_nsite(event) && event.has_tag_value("app", &address)
  })
}

pub fn nsites_by_hash_model(store: &EventStore, hash: &str) -> Rx<Vec<Event>> {
  matching(store, tagged(MANIFESTS, "x", hash), is_valid_nsite)
}
