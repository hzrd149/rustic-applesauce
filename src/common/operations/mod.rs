use crate::Event;
use crate::common::helpers as common;
use crate::factory::operations::tag as factory_tag;
use crate::factory::{EventTemplate, FactoryError, Tag, Tags};
use crate::helpers as core;
use crate::helpers::{AddressPointer, EventPointer, ProfilePointer};
pub(super) use factory_tag::{remove_name_value_tag as remove, remove_singleton_tag as clear};

pub(super) type Draft = EventTemplate;
pub(super) type Outcome<T = ()> = Result<T, FactoryError>;

pub(super) fn field(tag: &[String], index: usize) -> &str {
  tag.get(index).map_or("", String::as_str)
}

pub(super) fn named(tag: &[String], name: &str) -> bool {
  tag.first().is_some_and(|key| key == name)
}

pub(super) fn matches(tag: &[String], name: &str, value: &str) -> bool {
  named(tag, name) && tag.get(1).is_some_and(|v| v == value)
}

pub(super) fn pair(name: &str, value: impl ToString) -> Tag {
  vec![name.to_owned(), value.to_string()]
}

pub(super) fn put(tags: &mut Tags, tag: Tag, predicate: impl Fn(&[String]) -> bool) {
  if let Some(old) = tags.iter_mut().find(|t| predicate(t)) {
    *old = tag;
  } else {
    tags.push(tag);
  }
}

pub(super) fn singleton(tags: &mut Tags, tag: Tag) {
  factory_tag::set_singleton_tag(tags, tag, true);
}

pub(super) fn set(draft: &mut Draft, name: &str, value: impl ToString) {
  singleton(&mut draft.tags, pair(name, value));
}

pub(super) fn include(tags: &mut Tags, tag: Tag) {
  factory_tag::add_name_value_tag(tags, tag, true);
}

pub(super) fn replace_pairs(tags: &mut Tags, name: &str, values: &[String]) {
  clear(tags, name);
  tags.extend(values.iter().map(|value| pair(name, value)));
}

pub(super) fn optional(draft: &mut Draft, name: &str, value: Option<&str>) {
  if let Some(value) = value {
    set(draft, name, value);
  } else {
    clear(&mut draft.tags, name);
  }
}

pub(super) fn relay_hint(relays: &[String]) -> Option<String> {
  relays
    .iter()
    .find(|r| core::is_safe_relay_url(r))
    .and_then(|r| core::normalize_url(r).ok())
}

macro_rules! setters {
  ($($func:ident : $typ:ty => $name:literal),+ $(,)?) => {
    $(
      pub fn $func(draft: &mut Draft, value: $typ) {
        set(draft, $name, value);
      }
    )+
  };
}

mod lists;
pub use lists::*;
pub use tag::bookmarks as tag_operations;

mod messages;
pub use messages::*;
mod apps;
pub mod gift_wrap;
pub mod group;
pub use apps::*;
pub mod napplet_handlers;
pub mod report;
pub use report::*;
mod schedule;
pub use schedule::*;
mod manifests;
pub use manifests::*;
pub use nsite::*;
mod badges;
pub mod nostr_web_token;
pub use badges::*;
mod zaps;
pub use zaps::*;
mod streams;
pub use streams::*;
mod media;
pub mod torrent;
pub use media::*;
pub mod client {
  pub use crate::factory::operations::set_client;
}
mod social;
pub use social::*;
mod git;
pub mod git_repository;
pub use git::*;
