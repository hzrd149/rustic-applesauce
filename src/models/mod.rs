use std::{
  hash::{DefaultHasher, Hash, Hasher},
  sync::Arc,
};

use crate::{
  Event, Filter,
  helpers::{
    AddressPointer, EventPointer, ProfileContent, ProfilePointer, RelayScore,
    SelectOptimalRelaysOptions, get_contacts, get_encrypted_content, get_hidden_contacts,
    get_inboxes, get_outboxes, get_profile_content, get_public_contacts, select_optimal_relays,
  },
  rx::{
    self, ObservableExt, Rx,
    observable::{ignore_blacklisted_relays, include_mailboxes, watch_event_updates},
  },
  store::{EventLookup, EventStore},
};
pub use crate::{
  rx::observable::MailboxKind,
  store::{
    Model, ModelConstructor, TimelineConfigError, TimelineOptions, TimelineSources,
    timeline_from_sources,
  },
};

#[cfg(test)]
mod tests;

pub fn event_model(store: &EventStore, pointer: impl Into<EventPointer>) -> Rx<Option<Event>> {
  store.pointer_source(EventLookup::Event(pointer.into()))
}

pub fn replaceable_model(store: &EventStore, pointer: &AddressPointer) -> Rx<Option<Event>> {
  store.pointer_source(EventLookup::Address(pointer.clone()))
}

pub fn filters_model(store: &EventStore, filters: &[Filter], only_new: bool) -> Rx<Event> {
  store.filters(filters, only_new)
}

pub fn timeline_model(
  store: &EventStore,
  filters: &[Filter],
  options: impl Into<TimelineOptions>,
) -> Rx<Vec<Event>> {
  let options = options
    .into()
    .validate()
    .expect("invalid timeline batch window");
  store.timeline_source(filters, options)
}

fn user_event(store: &EventStore, user: ProfilePointer, kind: u64) -> Rx<Option<Event>> {
  store.addressable(&AddressPointer {
    kind,
    pubkey: user.pubkey,
    identifier: String::new(),
    relays: user.relays,
  })
}

pub fn profile_model(
  store: &EventStore,
  user: impl Into<ProfilePointer>,
) -> Rx<Option<ProfileContent>> {
  let user = user.into();
  store.model(format!("profile:{user:?}"), move |store| {
    // An invalid replacement must not erase the last usable profile.
    user_event(store, user, 0)
      .filter_map(|event| event.and_then(|event| get_profile_content(&event)))
      .map(Some)
      .into_cloneable_boxed()
  })
}

pub fn contacts_model(
  store: &EventStore,
  user: impl Into<ProfilePointer>,
) -> Rx<Vec<ProfilePointer>> {
  let user = user.into();
  store.model(format!("contacts:{user:?}"), move |store| {
    let source = watch_event_updates(user_event(store, user, 3), store);
    let view = store.clone();
    source
      .map(move |event| event.map_or_else(Vec::new, |event| contacts_for(&view, &event)))
      .into_cloneable_boxed()
  })
}

fn contacts_for(store: &EventStore, event: &Event) -> Vec<ProfilePointer> {
  // The snapshot may already have been evicted by another subscriber.
  match store.get_cached_event(&event.id) {
    Some(cached) => get_contacts(&cached),
    None => get_public_contacts(event),
  }
}

pub fn public_contacts_model(store: &EventStore, pubkey: &str) -> Rx<Option<Vec<ProfilePointer>>> {
  store.model(format!("public-contacts:{pubkey}"), |store| {
    store
      .replaceable(3, pubkey, None)
      .map(|event| event.as_ref().map(get_public_contacts))
      .into_cloneable_boxed()
  })
}

// Missing event, locked list and an unlocked (possibly empty) list are distinct.
pub fn hidden_contacts_model(
  store: &EventStore,
  pubkey: &str,
) -> Rx<Option<Option<Vec<ProfilePointer>>>> {
  store.model(format!("hidden-contacts:{pubkey}"), |store| {
    let source = watch_event_updates(store.replaceable(3, pubkey, None), store);
    let view = store.clone();
    source
      .map(move |event| {
        event.map(|event| {
          view
            .get_cached_event(&event.id)
            .as_ref()
            .and_then(get_hidden_contacts)
        })
      })
      .into_cloneable_boxed()
  })
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Mailboxes {
  pub inboxes: Vec<String>,
  pub outboxes: Vec<String>,
}

pub fn mailboxes_model(
  store: &EventStore,
  user: impl Into<ProfilePointer>,
) -> Rx<Option<Mailboxes>> {
  let user = user.into();
  store.model(format!("mailboxes:{user:?}"), move |store| {
    user_event(store, user, 10002)
      .map(|event| {
        event.map(|event| Mailboxes {
          inboxes: get_inboxes(&event),
          outboxes: get_outboxes(&event),
        })
      })
      .into_cloneable_boxed()
  })
}

pub enum ContentSource {
  Id(String),
  Event(Event),
}

impl From<String> for ContentSource {
  fn from(id: String) -> Self {
    Self::Id(id)
  }
}

impl From<&str> for ContentSource {
  fn from(id: &str) -> Self {
    Self::Id(id.to_owned())
  }
}

impl From<Event> for ContentSource {
  fn from(event: Event) -> Self {
    Self::Event(event)
  }
}

impl ContentSource {
  fn observe(self, store: &EventStore) -> Rx<Option<Event>> {
    match self {
      Self::Id(id) => store.event(&id),
      Self::Event(event) => rx::of(Some(event)),
    }
  }
}

pub fn encrypted_content_model(
  store: &EventStore,
  input: impl Into<ContentSource>,
) -> Rx<Option<String>> {
  let source = input.into().observe(store);
  let updates = watch_event_updates(source, store);
  let view = store.clone();
  // Do not keep a second replay buffer of plaintext after the subscription ends.
  updates
    .map(move |event| {
      let cached = event.and_then(|event| view.get_cached_event(&event.id));
      cached
        .as_ref()
        .and_then(get_encrypted_content)
        .map(str::to_owned)
    })
    .into_cloneable_boxed()
}

#[derive(Clone)]
pub enum RelayBlacklist {
  Fixed(Vec<String>),
  Live(Arc<Rx<Vec<String>>>),
}

impl From<Vec<String>> for RelayBlacklist {
  fn from(relays: Vec<String>) -> Self {
    Self::Fixed(relays)
  }
}

impl From<Rx<Vec<String>>> for RelayBlacklist {
  fn from(source: Rx<Vec<String>>) -> Self {
    Self::Live(Arc::new(source))
  }
}

#[derive(Clone)]
pub struct OutboxModelOptions {
  pub max_connections: usize,
  pub max_relays_per_user: Option<usize>,
  pub score: Option<RelayScore>,
  pub kind: MailboxKind,
  pub blacklist: Option<RelayBlacklist>,
}

impl OutboxModelOptions {
  pub fn new(max_connections: usize) -> Self {
    Self {
      max_connections,
      max_relays_per_user: None,
      score: None,
      kind: MailboxKind::Outbox,
      blacklist: None,
    }
  }

  pub fn get_key(&self, user: &ProfilePointer) -> String {
    // Keep distinct hot inputs separate without putting process addresses in model keys.
    let mut identity = DefaultHasher::new();
    self.score.hash(&mut identity);
    let list = match &self.blacklist {
      Some(RelayBlacklist::Fixed(relays)) => format!("fixed:{relays:?}"),
      Some(RelayBlacklist::Live(source)) => {
        Arc::as_ptr(source).hash(&mut identity);
        "live".into()
      }
      None => String::new(),
    };
    let kind = match self.kind {
      MailboxKind::Inbox => "in",
      MailboxKind::Outbox => "out",
    };
    format!(
      "outbox:{}:{kind}:{}:{:?}:{}:{list}",
      user.pubkey,
      self.max_connections,
      self.max_relays_per_user,
      identity.finish()
    )
  }
}

pub fn outbox_model(
  store: &EventStore,
  user: impl Into<ProfilePointer>,
  options: OutboxModelOptions,
) -> Rx<Vec<ProfilePointer>> {
  let user = user.into();
  store.model(options.get_key(&user), move |store| {
    let contacts = contacts_model(store, user);
    let expanded = include_mailboxes(contacts, store, options.kind);
    // Filter after expansion so the mailbox lookup cannot restore blocked URLs.
    let allowed = match options.blacklist {
      Some(RelayBlacklist::Fixed(relays)) => ignore_blacklisted_relays(expanded, relays),
      Some(RelayBlacklist::Live(source)) => {
        let list = rx::defer(move || (*source).clone());
        ignore_blacklisted_relays(expanded, list)
      }
      None => expanded,
    };
    let policy = SelectOptimalRelaysOptions {
      max_connections: options.max_connections,
      max_relays_per_user: options.max_relays_per_user,
      score: options.score,
    };
    allowed
      .map(move |users| select_optimal_relays(&users, &policy))
      .into_cloneable_boxed()
  })
}

impl EventStore {
  pub fn profile(&self, user: impl Into<ProfilePointer>) -> Rx<Option<ProfileContent>> {
    profile_model(self, user)
  }

  pub fn contacts(&self, user: impl Into<ProfilePointer>) -> Rx<Vec<ProfilePointer>> {
    contacts_model(self, user)
  }

  pub fn public_contacts(&self, pubkey: &str) -> Rx<Option<Vec<ProfilePointer>>> {
    public_contacts_model(self, pubkey)
  }

  pub fn hidden_contacts(&self, pubkey: &str) -> Rx<Option<Option<Vec<ProfilePointer>>>> {
    hidden_contacts_model(self, pubkey)
  }

  pub fn mailboxes(&self, user: impl Into<ProfilePointer>) -> Rx<Option<Mailboxes>> {
    mailboxes_model(self, user)
  }

  pub fn encrypted_content(&self, id: &str) -> Rx<Option<String>> {
    encrypted_content_model(self, id)
  }

  pub fn outbox(&self, pubkey: &str, options: OutboxModelOptions) -> Rx<Vec<ProfilePointer>> {
    outbox_model(self, pubkey, options)
  }
}
