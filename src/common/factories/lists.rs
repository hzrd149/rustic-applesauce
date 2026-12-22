use super::*;
use crate::factory::{
  Emoji,
  operations::{include_emojis, tag},
};
use crate::helpers as core;
use op::{
  blossom, external_identities, git_grasp_list, hashtags, list, tag::bookmarks, trusted_providers,
  user_status,
};

pub use crate::common::helpers::{ExternalIdentity, TrustedProvider};
pub use op::{
  Address, tag::bookmarks::BookmarkTarget, trusted_providers::TrustedProviderSelector,
  user_status::StatusLink,
};

#[derive(Debug, Clone)]
pub struct Values<T = String>(pub Vec<T>);

impl<T> From<Vec<T>> for Values<T> {
  fn from(values: Vec<T>) -> Self {
    Self(values)
  }
}
impl<T> From<T> for Values<T> {
  fn from(value: T) -> Self {
    Self(vec![value])
  }
}
impl From<&str> for Values {
  fn from(value: &str) -> Self {
    Self(vec![value.to_owned()])
  }
}
impl From<&str> for Values<ProfilePointer> {
  fn from(value: &str) -> Self {
    Self(vec![value.into()])
  }
}
impl From<String> for Values<ProfilePointer> {
  fn from(value: String) -> Self {
    Self(vec![value.into()])
  }
}

// List shape and event kind are independent. The untyped list base is only
// used to edit an existing list whose kind is determined by the event.
#[derive(Clone, Copy, Debug, Default)]
pub struct List<const KIND: u64, Items>(std::marker::PhantomData<Items>);

#[derive(Clone, Copy, Debug, Default)]
pub struct Users;
#[derive(Clone, Copy, Debug, Default)]
pub struct Items;
#[derive(Clone, Copy, Debug, Default)]
pub struct Relays;

pub type ListFactory = EventFactory<List<0, ()>>;
pub type NIP51UserListFactory<const N: u64 = 0> = EventFactory<List<N, Users>>;
pub type NIP51ItemListFactory<const N: u64 = 0> = EventFactory<List<N, Items>>;
pub type NIP51RelayListFactory<const N: u64 = 0> = EventFactory<List<N, Relays>>;
pub type FollowSetFactory = NIP51UserListFactory<30000>;
pub type MuteListFactory = NIP51UserListFactory<10000>;
pub type GitAuthorsFactory = NIP51UserListFactory<10017>;
pub type FavoriteGitReposFactory = NIP51ItemListFactory<10018>;
pub type PinListFactory = NIP51ItemListFactory<10001>;
pub type BookmarkListFactory = NIP51ItemListFactory<10003>;
pub type BookmarkSetFactory = NIP51ItemListFactory<30003>;
pub type BlockedRelaysFactory = NIP51RelayListFactory<10006>;
pub type DmRelaysFactory = NIP51RelayListFactory<10050>;
pub type FavoriteRelaysFactory = NIP51RelayListFactory<10012>;
pub type LookupRelayListFactory = NIP51RelayListFactory<10086>;
pub type SearchRelaysFactory = NIP51RelayListFactory<10007>;
pub type RelaySetFactory = NIP51RelayListFactory<30002>;

macro_rules! list_string {
  ($method:ident, $operation:path) => {
    pub fn $method<'a>(self, value: impl Into<Option<&'a str>>) -> Self {
      let value = value.into().map(str::to_owned);
      self.transform(move |draft| $operation(draft, value.as_deref()))
    }
  };
}

fn accepts_list(kind: u64, event: &Event) -> bool {
  match kind {
    0 => true,
    10000 | 10001 | 10003 | 10006 | 10007 | 10050 | 30000 | 30002 | 30003 => {
      core::is_kind(event, &[kind])
    }
    _ => event.kind == kind,
  }
}

impl<const N: u64, T> EventFactory<List<N, T>> {
  pub fn modify(event: &Event) -> Outcome<Self> {
    edit(event, accepts_list(N, event))
  }

  list_string!(title, list::set_title);
  list_string!(description, list::set_description);
  list_string!(image, list::set_image);
}

macro_rules! list_create {
  ($($factory:ident),+) => {
    $(impl $factory {
      pub fn create() -> Self {
        Self::new_list()
      }
    })+
  };
}

impl<const N: u64, T> EventFactory<List<N, T>> {
  fn new_list() -> Self {
    Self::typed(blank_event_template(N))
  }
}

list_create!(
  FollowSetFactory,
  MuteListFactory,
  GitAuthorsFactory,
  FavoriteGitReposFactory,
  PinListFactory,
  BookmarkListFactory,
  BookmarkSetFactory,
  BlockedRelaysFactory,
  DmRelaysFactory,
  FavoriteRelaysFactory,
  LookupRelayListFactory,
  SearchRelaysFactory,
  RelaySetFactory
);

macro_rules! list_identifier {
  ($($factory:ident),+) => {
    $(impl $factory {
      pub fn identifier(self, id:impl Into<String>) -> Self {
        let id=id.into();
        self.transform(move |draft| crate::factory::operations::include_replaceable_identifier(draft, Some(&id)))
      }
    })+
  };
}

list_identifier!(FollowSetFactory, BookmarkSetFactory, RelaySetFactory);

fn change_pointer(tags: &mut Tags, tag: Vec<String>, add: bool) {
  op::remove(tags, op::field(&tag, 0), op::field(&tag, 1));
  if add {
    tags.push(tag);
  }
}

fn change_value<K>(
  factory: EventFactory<K>,
  name: &'static str,
  value: String,
  hidden: bool,
  add: bool,
) -> EventFactory<K> {
  edit_tags(factory, hidden, move |tags| {
    if add {
      op::include(tags, op::pair(name, &value));
    } else {
      op::remove(tags, name, &value);
    }
    Ok(())
  })
}

impl<const N: u64> EventFactory<List<N, Users>> {
  fn users(self, values: Values<ProfilePointer>, hidden: bool, add: bool) -> Self {
    edit_tags(self, hidden, move |tags| {
      for pointer in &values.0 {
        change_pointer(tags, core::create_p_tag_from_profile_pointer(pointer), add);
      }
      Ok(())
    })
  }
  pub fn add_user(self, values: impl Into<Values<ProfilePointer>>, hidden: bool) -> Self {
    self.users(values.into(), hidden, true)
  }
  pub fn remove_user(self, values: impl Into<Values<ProfilePointer>>, hidden: bool) -> Self {
    self.users(values.into(), hidden, false)
  }
}

impl GitAuthorsFactory {
  pub fn add_author(self, values: impl Into<Values<ProfilePointer>>, hidden: bool) -> Self {
    self.add_user(values, hidden)
  }
  pub fn remove_author(self, values: impl Into<Values<ProfilePointer>>, hidden: bool) -> Self {
    self.remove_user(values, hidden)
  }
}

impl<const N: u64> EventFactory<List<N, Items>> {
  pub fn add_event_item(self, item: impl Into<EventPointer>, hidden: bool) -> Self {
    let pointer = item.into();
    edit_tags(self, hidden, move |tags| {
      change_pointer(tags, core::create_e_tag_from_event_pointer(&pointer), true);
      Ok(())
    })
  }
  pub fn remove_event_item(self, item: impl Into<EventPointer>, hidden: bool) -> Self {
    change_value(self, "e", item.into().id, hidden, false)
  }
  fn address_item(self, item: Address, hidden: bool, add: bool, repository: bool) -> Self {
    edit_tags(self, hidden, move |tags| {
      if !add
        && !repository
        && let Address::Coordinate(raw) = &item
      {
        tag::remove_address_pointer_tag(tags, raw);
        return Ok(());
      }
      let pointer = item.pointer()?;
      if repository
        && (pointer.kind != 30617
          || matches!(&item, Address::Coordinate(_) if pointer.identifier.is_empty()))
      {
        return Err(FactoryError::Invalid(
          "Expected a kind 30617 repository address",
        ));
      }
      change_pointer(tags, core::create_a_tag_from_address_pointer(&pointer), add);
      Ok(())
    })
  }
  pub fn add_address_item(self, item: impl Into<Address>, hidden: bool) -> Self {
    self.address_item(item.into(), hidden, true, false)
  }
  pub fn remove_address_item(self, item: impl Into<Address>, hidden: bool) -> Self {
    self.address_item(item.into(), hidden, false, false)
  }
  pub fn add_url_item(self, url: impl Into<String>, hidden: bool) -> Self {
    change_value(self, "r", url.into(), hidden, true)
  }
  pub fn remove_url_item(self, url: impl Into<String>, hidden: bool) -> Self {
    change_value(self, "r", url.into(), hidden, false)
  }
  pub fn add_hashtag_item(self, hashtag: &str, hidden: bool) -> Self {
    change_value(self, "t", hashtags::clean(hashtag), hidden, true)
  }
  pub fn remove_hashtag_item(self, hashtag: &str, hidden: bool) -> Self {
    change_value(self, "t", hashtags::clean(hashtag), hidden, false)
  }
}

impl FavoriteGitReposFactory {
  pub fn add_repository(self, item: impl Into<Address>, hidden: bool) -> Self {
    self.address_item(item.into(), hidden, true, true)
  }
  pub fn remove_repository(self, item: impl Into<Address>, hidden: bool) -> Self {
    self.address_item(item.into(), hidden, false, true)
  }
}

impl PinListFactory {
  pub fn pin_event(self, event: &Event, hidden: bool) -> Self {
    if core::is_replaceable(event.kind) {
      self.add_address_item(event, hidden)
    } else {
      self.add_event_item(event, hidden)
    }
  }
  pub fn unpin_event(self, event: &Event, hidden: bool) -> Self {
    if core::is_replaceable(event.kind) {
      self.remove_address_item(event, hidden)
    } else {
      self.remove_event_item(event, hidden)
    }
  }
}

macro_rules! bookmarks {
  ($($factory:ident),+) => {
    $(impl $factory {
      pub fn bookmark_event(self,target:impl Into<BookmarkTarget>,hidden:bool)->Self {
        let target=target.into();
        edit_tags(self,hidden,move |tags| bookmarks::add_event_bookmark_tag(tags,&target))
      }
      pub fn unbookmark_event(self,target:impl Into<BookmarkTarget>,hidden:bool)->Self {
        let target=target.into();
        edit_tags(self,hidden,move |tags| {
          bookmarks::remove_event_bookmark_tag(tags,&target);
          Ok(())
        })
      }
      pub fn bookmark_url(self,url:impl Into<String>,hidden:bool)->Self { self.add_url_item(url,hidden) }
      pub fn unbookmark_url(self,url:impl Into<String>,hidden:bool)->Self { self.remove_url_item(url,hidden) }
      pub fn bookmark_hashtag(self,value:&str,hidden:bool)->Self { self.add_hashtag_item(value,hidden) }
      pub fn unbookmark_hashtag(self,value:&str,hidden:bool)->Self { self.remove_hashtag_item(value,hidden) }
    })+
  };
}

bookmarks!(BookmarkListFactory, BookmarkSetFactory);

impl MuteListFactory {
  pub fn mute_thread(self, thread: impl Into<EventPointer>, hidden: bool) -> Self {
    let pointer = thread.into();
    edit_tags(self, hidden, move |tags| {
      change_pointer(tags, core::create_e_tag_from_event_pointer(&pointer), true);
      Ok(())
    })
  }
  pub fn unmute_thread(self, thread: impl Into<EventPointer>, hidden: bool) -> Self {
    change_value(self, "e", thread.into().id, hidden, false)
  }
  pub fn mute_word(self, word: &str, hidden: bool) -> Self {
    change_value(self, "word", word.to_lowercase(), hidden, true)
  }
  pub fn unmute_word(self, word: &str, hidden: bool) -> Self {
    change_value(self, "word", word.to_lowercase(), hidden, false)
  }
  pub fn mute_hashtag(self, value: &str, hidden: bool) -> Self {
    change_value(self, "t", value.to_lowercase(), hidden, true)
  }
  pub fn unmute_hashtag(self, value: &str, hidden: bool) -> Self {
    change_value(self, "t", value.to_lowercase(), hidden, false)
  }
  pub fn mute_pubkey(self, key: impl Into<Values<ProfilePointer>>, hidden: bool) -> Self {
    self.add_user(key, hidden)
  }
  pub fn unmute_pubkey(self, key: impl Into<Values<ProfilePointer>>, hidden: bool) -> Self {
    self.remove_user(key, hidden)
  }
}

impl<const N: u64> EventFactory<List<N, Relays>> {
  fn relays(self, urls: Values, hidden: bool, add: bool) -> Self {
    edit_tags(self, hidden, move |tags| {
      for url in &urls.0 {
        if add {
          tag::add_relay_tag(tags, url, "relay", true)?;
        } else {
          tag::remove_relay_tag(tags, url, "relay");
        }
      }
      Ok(())
    })
  }

  pub fn add_relay(self, urls: impl Into<Values>, hidden: bool) -> Self {
    self.relays(urls.into(), hidden, true)
  }
  pub fn remove_relay(self, urls: impl Into<Values>, hidden: bool) -> Self {
    self.relays(urls.into(), hidden, false)
  }
}

impl FavoriteRelaysFactory {
  fn relay_sets(self, addresses: Values<AddressPointer>, hidden: bool, add: bool) -> Self {
    edit_tags(self, hidden, move |tags| {
      for pointer in &addresses.0 {
        change_pointer(tags, core::create_a_tag_from_address_pointer(pointer), add);
      }
      Ok(())
    })
  }
  pub fn add_relay_set(self, addresses: impl Into<Values<AddressPointer>>, hidden: bool) -> Self {
    self.relay_sets(addresses.into(), hidden, true)
  }
  pub fn remove_relay_set(
    self,
    addresses: impl Into<Values<AddressPointer>>,
    hidden: bool,
  ) -> Self {
    self.relay_sets(addresses.into(), hidden, false)
  }
}

checked_factories! { ContactsFactory = 3; }
blank_factories! {
  BlossomServerListFactory = 10063;
  TrustedProviderListFactory = 10040;
}

impl ContactsFactory {
  pub fn create() -> Self {
    Self::blank()
  }
  pub fn add_contact(self, pointer: impl Into<ProfilePointer>, petname: Option<String>) -> Self {
    let pointer = pointer.into();
    self.modify_public_tags(move |tags| {
      let mut tag = core::create_p_tag_from_profile_pointer(&pointer);
      if let Some(name) = petname.as_ref().filter(|s| !s.is_empty()) {
        tag.resize(3, String::new());
        tag.push(name.clone());
      }
      change_pointer(tags, tag, true);
    })
  }
  pub fn remove_contact(self, pointer: impl Into<ProfilePointer>) -> Self {
    let key = pointer.into().pubkey;
    self.modify_public_tags(move |tags| op::remove(tags, "p", &key))
  }
}

impl BlossomServerListFactory {
  pub fn add_server(self, url: impl Into<String>) -> Self {
    let url = url.into();
    self.try_transform(move |draft| blossom::add_blossom_server(draft, &url, true))
  }
  strings!(remove_server => blossom::remove_blossom_server);
  pub fn set_default_server(self, url: impl Into<String>) -> Self {
    let url = url.into();
    self
      .remove_server(&url)
      .modify_public_tags(move |tags| tags.insert(0, op::pair("server", &url)))
  }
  pub fn servers(self, urls: Vec<String>) -> Self {
    self.modify_public_tags(move |tags| op::replace_pairs(tags, "server", &urls))
  }
}

impl TrustedProviderListFactory {
  pub fn add_provider(self, p: TrustedProvider, hidden: bool) -> Self {
    edit_tags(self, hidden, move |tags| {
      trusted_providers::add_provider_tag(tags, &p);
      Ok(())
    })
  }
  pub fn remove_provider(self, selector: TrustedProviderSelector, hidden: bool) -> Self {
    edit_tags(self, hidden, move |tags| {
      trusted_providers::remove_provider_tag(tags, &selector);
      Ok(())
    })
  }
  pub fn set_provider(self, p: TrustedProvider, hidden: bool) -> Self {
    edit_tags(self, hidden, move |tags| {
      trusted_providers::set_provider_tag(tags, &p);
      Ok(())
    })
  }
  pub fn remove_service(self, key: impl Into<String>, hidden: bool) -> Self {
    let key = key.into();
    edit_tags(self, hidden, move |tags| {
      trusted_providers::remove_service_tags(tags, &key);
      Ok(())
    })
  }
}

factories! {
  GitGraspListFactory = 10317;
  ExternalIdentitiesFactory = 10011;
  UserStatusFactory = 30315;
}

impl GitGraspListFactory {
  pub fn create(servers: Vec<String>) -> Self {
    Self::blank().set_servers(servers)
  }
  pub fn set_servers(self, servers: Vec<String>) -> Self {
    self.transform(move |draft| git_grasp_list::set_git_grasp_servers(draft, &servers))
  }
  try_strings!(add_server=>git_grasp_list::add_git_grasp_server, remove_server=>git_grasp_list::remove_git_grasp_server);
}

impl ExternalIdentitiesFactory {
  pub fn create(identities: Vec<ExternalIdentity>) -> Self {
    Self::blank().set_identities(identities)
  }
  pub fn set_identities(self, identities: Vec<ExternalIdentity>) -> Self {
    self.transform(move |draft| external_identities::set_external_identities(draft, &identities))
  }
  pub fn add_identity(self, identity: ExternalIdentity) -> Self {
    self.transform(move |draft| external_identities::add_external_identity(draft, &identity))
  }
  pub fn remove_identity(self, platform: &str, identity: &str) -> Self {
    let (platform, identity) = (platform.to_owned(), identity.to_owned());
    self.transform(move |draft| {
      external_identities::remove_external_identity(draft, &platform, &identity)
    })
  }
}

impl UserStatusFactory {
  pub fn create(status_type: &str, content: &str) -> Self {
    Self::blank().r#type(status_type).status(content, vec![])
  }
  pub fn music(content: &str, expiration: Option<u64>, link: Option<StatusLink>) -> Self {
    let mut factory = Self::create("music", content);
    if let Some(expiration) = expiration.filter(|e| *e > 0) {
      factory = factory.expiration(expiration);
    }
    if let Some(link) = link {
      factory = factory.link(link);
    }
    factory
  }
  strings!(r#type=>user_status::set_status_type);
  pub fn status(self, content: &str, emojis: Vec<Emoji>) -> Self {
    self.content(content).transform(move |draft| {
      op::clear(&mut draft.tags, "emoji");
      include_emojis(draft, &emojis);
    })
  }
  pub fn link(self, link: impl Into<StatusLink>) -> Self {
    let link = link.into();
    self.transform(move |draft| user_status::set_status_link(draft, &link))
  }
  resets!(clear_link=>user_status::clear_status_link);
  pub fn clear_expiration(self) -> Self {
    self.modify_public_tags(|tags| op::clear(tags, "expiration"))
  }
  pub fn clear(self) -> Self {
    self.status("", vec![]).clear_link().clear_expiration()
  }
}
