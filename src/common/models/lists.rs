use super::{Event, EventStore, ObservableExt, Rx, authored, by_address, tagged};
use crate::{
  common::helpers::{
    BLOSSOM_SERVER_LIST_KIND, BookmarkPointer, CALENDAR_EVENT_RSVP_KIND, FAVORITE_RELAYS_KIND,
    MutedThings, ReadListTags, USER_STATUS_KIND, UserStatusPointer, get_address_pointers_from_list,
    get_blossom_servers_from_list, get_calendar_address_pointers, get_muted_things,
    get_public_muted_things, get_relays_from_list, get_user_status_pointer, get_user_status_type,
    is_user_status_cleared, is_valid_user_status, parse_bookmark_tags, parse_muted_tags,
  },
  helpers::{
    AddressPointer, CachedEvent, EventPointer, ProfilePointer, get_event_pointer_from_e_tag,
    get_hidden_tags, get_replaceable_address, is_e_tag,
  },
  rx::{combine_latest, defined, observable::watch_event_updates},
};
use indexmap::IndexMap;
use url::Url;

pub fn calendar_events_model(store: &EventStore, calendar: &Event) -> Rx<Vec<Event>> {
  combine_latest(
    get_calendar_address_pointers(calendar)
      .iter()
      .map(|p| defined(by_address(store, p))),
  )
}

pub fn calendar_event_rsvps_model(store: &EventStore, event: &Event) -> Rx<Vec<Event>> {
  match get_replaceable_address(event) {
    Some(address) => store.timeline(&[tagged(&[CALENDAR_EVENT_RSVP_KIND], "a", &address)]),
    None => crate::rx::empty(),
  }
}

pub(super) fn user_event(
  store: &EventStore,
  kind: u64,
  user: impl Into<ProfilePointer>,
) -> Rx<Option<Event>> {
  let profile = user.into();
  store.addressable(&AddressPointer {
    kind,
    pubkey: profile.pubkey,
    relays: profile.relays,
    identifier: String::new(),
  })
}

pub fn user_blossom_servers_model(
  store: &EventStore,
  user: impl Into<ProfilePointer>,
) -> Rx<Option<Vec<Url>>> {
  let user = user.into();
  store.model(format!("common:blossom_servers:{user:?}"), move |store| {
    user_event(store, BLOSSOM_SERVER_LIST_KIND, user)
      .map(|event| event.as_ref().map(get_blossom_servers_from_list))
      .into_cloneable_boxed()
  })
}

pub fn user_pinned_model(store: &EventStore, pubkey: &str) -> Rx<Option<Vec<EventPointer>>> {
  store
    .replaceable(10001, pubkey, None)
    .map(|event| {
      event.map(|e| {
        e.tags
          .iter()
          .filter(|tag| is_e_tag(tag))
          .filter_map(|tag| get_event_pointer_from_e_tag(tag))
          .collect()
      })
    })
    .into_cloneable_boxed()
}

pub fn user_bookmark_model(store: &EventStore, pubkey: &str) -> Rx<Option<Vec<BookmarkPointer>>> {
  store
    .replaceable(10003, pubkey, None)
    .map(|event| event.map(|e| parse_bookmark_tags(&e.tags)))
    .into_cloneable_boxed()
}

fn list(
  store: &EventStore,
  kind: u64,
  user: impl Into<ProfilePointer>,
  watch: bool,
) -> Rx<Option<CachedEvent>> {
  let source = user_event(store, kind, user);
  if !watch {
    return source
      .map(|event| event.map(CachedEvent::from))
      .into_cloneable_boxed();
  }
  let source = watch_event_updates(source, store);
  let store = store.clone();
  source
    .map(move |event| event.and_then(|e| store.get_cached_event(&e.id)))
    .into_cloneable_boxed()
}

pub fn user_hidden_bookmark_model(
  store: &EventStore,
  pubkey: &str,
) -> Rx<Option<Option<Vec<BookmarkPointer>>>> {
  // At 040025bb the hidden bookmark model listens to the mute list (kind 10000).
  list(store, 10000, pubkey, true)
    .map(|event| event.map(|e| get_hidden_tags(&e).map(parse_bookmark_tags)))
    .into_cloneable_boxed()
}

pub fn public_mute_model(store: &EventStore, pubkey: &str) -> Rx<Option<MutedThings>> {
  store
    .replaceable(10000, pubkey, None)
    .map(|event| event.as_ref().map(get_public_muted_things))
    .into_cloneable_boxed()
}

pub fn hidden_mute_model(store: &EventStore, pubkey: &str) -> Rx<Option<Option<MutedThings>>> {
  list(store, 10000, pubkey, true)
    .map(|event| event.map(|e| get_hidden_tags(&e).map(parse_muted_tags)))
    .into_cloneable_boxed()
}

pub fn mute_model(store: &EventStore, user: impl Into<ProfilePointer>) -> Rx<Option<MutedThings>> {
  let user = user.into();
  store.model(format!("common:mutes:{user:?}"), move |store| {
    list(store, 10000, user, true)
      .map(|event| event.as_ref().map(get_muted_things))
      .into_cloneable_boxed()
  })
}

fn relays(
  store: &EventStore,
  kind: u64,
  pubkey: &str,
  tags: ReadListTags,
) -> Rx<Option<Vec<String>>> {
  list(store, kind, pubkey, tags != ReadListTags::Public)
    .map(move |event| event.map(|e| get_relays_from_list(&e, tags)))
    .into_cloneable_boxed()
}

pub fn favorite_relays_model(
  store: &EventStore,
  pubkey: &str,
  tags: ReadListTags,
) -> Rx<Option<Vec<String>>> {
  relays(store, FAVORITE_RELAYS_KIND, pubkey, tags)
}

pub fn search_relays_model(
  store: &EventStore,
  pubkey: &str,
  tags: ReadListTags,
) -> Rx<Option<Vec<String>>> {
  relays(store, 10007, pubkey, tags)
}

pub fn blocked_relays_model(
  store: &EventStore,
  pubkey: &str,
  tags: ReadListTags,
) -> Rx<Option<Vec<String>>> {
  relays(store, 10006, pubkey, tags)
}

pub fn favorite_relay_sets_model(
  store: &EventStore,
  pubkey: &str,
  tags: ReadListTags,
) -> Rx<Option<Vec<AddressPointer>>> {
  list(
    store,
    FAVORITE_RELAYS_KIND,
    pubkey,
    tags != ReadListTags::Public,
  )
  .map(move |event| event.map(|e| get_address_pointers_from_list(&e, tags)))
  .into_cloneable_boxed()
}

#[derive(Clone, Debug, PartialEq)]
pub struct UserStatus {
  pub event: Event,
  pub content: String,
  pub pointer: Option<UserStatusPointer>,
}

fn parse_status(event: Event) -> Option<UserStatus> {
  if !is_valid_user_status(&event) || is_user_status_cleared(&event) {
    return None;
  }
  Some(UserStatus {
    content: event.content.clone(),
    pointer: get_user_status_pointer(&event),
    event,
  })
}

pub fn user_status_model(
  store: &EventStore,
  pubkey: &str,
  category: Option<&str>,
) -> Rx<Option<UserStatus>> {
  store
    .replaceable(
      USER_STATUS_KIND,
      pubkey,
      Some(category.unwrap_or("general")),
    )
    .map(|event| event.and_then(parse_status))
    .into_cloneable_boxed()
}

pub fn user_statuses_model(store: &EventStore, pubkey: &str) -> Rx<IndexMap<String, UserStatus>> {
  store
    .timeline(&[authored(&[USER_STATUS_KIND], pubkey)])
    .map(|values| {
      values
        .into_iter()
        .filter_map(parse_status)
        .map(|status| (get_user_status_type(&status.event).to_owned(), status))
        .collect()
    })
    .into_cloneable_boxed()
}

impl EventStore {
  pub fn blossom_servers(&self, user: impl Into<ProfilePointer>) -> Rx<Option<Vec<Url>>> {
    user_blossom_servers_model(self, user)
  }

  pub fn mutes(&self, user: impl Into<ProfilePointer>) -> Rx<Option<MutedThings>> {
    mute_model(self, user)
  }
}
