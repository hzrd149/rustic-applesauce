use super::*;

pub mod list {
  use super::*;

  pub fn set_title(draft: &mut Draft, value: Option<&str>) {
    optional(draft, "title", value);
  }

  pub fn set_image(draft: &mut Draft, value: Option<&str>) {
    optional(draft, "image", value);
  }

  pub fn set_description(draft: &mut Draft, value: Option<&str>) {
    optional(draft, "description", value);
  }
}

pub mod hashtags {
  use super::*;

  pub(crate) fn clean(value: &str) -> String {
    value.strip_prefix('#').unwrap_or(value).to_lowercase()
  }

  pub fn add_hashtag(draft: &mut Draft, value: &str) {
    include(&mut draft.tags, pair("t", clean(value)));
  }

  pub fn remove_hashtag(draft: &mut Draft, value: &str) {
    let value = clean(value);
    draft
      .tags
      .retain(|t| !named(t, "t") || field(t, 1).to_lowercase() != value);
  }

  pub fn set_hashtags(draft: &mut Draft, values: &[String]) {
    clear(&mut draft.tags, "t");
    draft
      .tags
      .extend(values.iter().map(|value| pair("t", value.to_lowercase())));
  }

  pub fn include_hashtags(draft: &mut Draft, values: &[String]) {
    for value in values {
      include(&mut draft.tags, pair("t", value.to_lowercase()));
    }
  }
}

pub mod blossom {
  use super::*;

  pub fn add_blossom_server(draft: &mut Draft, url: &str, replace: bool) -> Outcome {
    let url =
      core::normalize_url(url).map_err(|_| FactoryError::Invalid("Invalid Blossom server URL"))?;
    let tag = pair("server", &url);
    put(&mut draft.tags, tag, |t| {
      replace && named(t, "server") && common::are_blossom_servers_equal(field(t, 1), &url)
    });
    Ok(())
  }

  pub fn remove_blossom_server(draft: &mut Draft, url: &str) {
    draft
      .tags
      .retain(|t| !named(t, "server") || !common::are_blossom_servers_equal(field(t, 1), url));
  }
}

pub mod git_grasp_list {
  use super::*;

  fn relay(input: &str) -> Outcome<String> {
    core::normalize_relay_url(input).map_err(|_| FactoryError::Invalid("Invalid Grasp relay URL"))
  }

  pub fn add_git_grasp_server(draft: &mut Draft, url: &str) -> Outcome {
    let url = relay(url)?;
    put(&mut draft.tags, pair("g", &url), |t| {
      named(t, "g") && core::normalize_url(field(t, 1)).as_ref() == Ok(&url)
    });
    Ok(())
  }

  pub fn remove_git_grasp_server(draft: &mut Draft, url: &str) -> Outcome {
    let url = relay(url)?;
    draft
      .tags
      .retain(|t| !named(t, "g") || core::normalize_url(field(t, 1)).as_ref() != Ok(&url));
    Ok(())
  }

  pub fn set_git_grasp_servers(draft: &mut Draft, urls: &[String]) {
    replace_pairs(&mut draft.tags, "g", &core::merge_relay_sets(urls));
  }
}

pub mod external_identities {
  use super::*;
  use common::{ExternalIdentity, create_external_identity_tag};

  pub fn remove_external_identity(draft: &mut Draft, platform: &str, identity: &str) {
    remove(&mut draft.tags, "i", &format!("{platform}:{identity}"));
  }

  pub fn add_external_identity(draft: &mut Draft, identity: &ExternalIdentity) {
    remove_external_identity(draft, &identity.platform, &identity.identity);
    draft.tags.push(create_external_identity_tag(identity));
  }

  pub fn set_external_identities(draft: &mut Draft, values: &[ExternalIdentity]) {
    clear(&mut draft.tags, "i");
    draft
      .tags
      .extend(values.iter().map(create_external_identity_tag));
  }
}

pub mod trusted_providers {
  use super::*;
  use common::{TrustedProvider, create_provider_tag, parse_provider_tag};

  #[derive(Debug, Clone, PartialEq, Eq)]
  pub struct TrustedProviderSelector {
    pub kind: u64,
    pub tag: String,
    pub service_pubkey: Option<String>,
  }

  fn in_slot(tag: &[String], kind: u64, name: &str, key: Option<&str>) -> bool {
    parse_provider_tag(tag)
      .is_some_and(|p| p.kind == kind && p.tag == name && key.is_none_or(|k| p.service_pubkey == k))
  }

  pub fn add_provider_tag(tags: &mut Tags, provider: &TrustedProvider) {
    put(tags, create_provider_tag(provider), |tag| {
      in_slot(
        tag,
        provider.kind,
        &provider.tag,
        Some(&provider.service_pubkey),
      )
    });
  }

  pub fn remove_provider_tag(tags: &mut Tags, selector: &TrustedProviderSelector) {
    tags.retain(|t| {
      !in_slot(
        t,
        selector.kind,
        &selector.tag,
        selector.service_pubkey.as_deref(),
      )
    });
  }

  pub fn set_provider_tag(tags: &mut Tags, provider: &TrustedProvider) {
    tags.retain(|t| !in_slot(t, provider.kind, &provider.tag, None));
    tags.push(create_provider_tag(provider));
  }

  pub fn remove_service_tags(tags: &mut Tags, key: &str) {
    tags.retain(|t| parse_provider_tag(t).is_none_or(|p| p.service_pubkey != key));
  }
}

#[derive(Clone, Debug)]
pub enum Address {
  Coordinate(String),
  Pointer(AddressPointer),
  Event(Event),
}

impl From<String> for Address {
  fn from(value: String) -> Self {
    Self::Coordinate(value)
  }
}
impl From<&str> for Address {
  fn from(value: &str) -> Self {
    Self::Coordinate(value.to_owned())
  }
}
impl From<AddressPointer> for Address {
  fn from(value: AddressPointer) -> Self {
    Self::Pointer(value)
  }
}
impl From<&Event> for Address {
  fn from(value: &Event) -> Self {
    Self::Event(value.clone())
  }
}

impl Address {
  pub fn pointer(&self) -> Outcome<AddressPointer> {
    match self {
      Self::Coordinate(value) => core::parse_replaceable_address(value, false),
      Self::Event(event) => core::get_address_pointer_for_event(event, vec![]),
      Self::Pointer(pointer) => Some(pointer.clone()),
    }
    .ok_or(FactoryError::Invalid("Expected a replaceable address"))
  }
}

pub mod tag {
  pub mod bookmarks {
    use super::super::*;

    #[derive(Debug, Clone)]
    pub enum BookmarkTarget {
      Event(Event),
      ById(EventPointer),
      ByAddress(AddressPointer),
    }

    impl From<&Event> for BookmarkTarget {
      fn from(value: &Event) -> Self {
        Self::Event(value.clone())
      }
    }
    impl From<EventPointer> for BookmarkTarget {
      fn from(value: EventPointer) -> Self {
        Self::ById(value)
      }
    }
    impl From<AddressPointer> for BookmarkTarget {
      fn from(value: AddressPointer) -> Self {
        Self::ByAddress(value)
      }
    }

    impl BookmarkTarget {
      fn as_tag(&self) -> Tag {
        match self {
          Self::Event(event) => match core::get_address_pointer_for_event(event, vec![]) {
            Some(pointer) => core::create_a_tag_from_address_pointer(&pointer),
            None => pair("e", &event.id),
          },
          Self::ByAddress(addr) => core::create_a_tag_from_address_pointer(addr),
          Self::ById(pointer) => core::create_e_tag_from_event_pointer(pointer),
        }
      }
    }

    pub fn add_event_bookmark_tag(tags: &mut Tags, target: &BookmarkTarget) -> Outcome {
      let kind = match target {
        BookmarkTarget::Event(event) => event.kind,
        BookmarkTarget::ByAddress(addr) => addr.kind,
        BookmarkTarget::ById(_) => 1,
      };
      if !matches!(kind, 1 | 30023) {
        return Err(FactoryError::Invalid(
          "Bookmarks require a note or an article",
        ));
      }
      let tag = target.as_tag();
      remove(tags, field(&tag, 0), field(&tag, 1));
      tags.push(tag);
      Ok(())
    }

    pub fn remove_event_bookmark_tag(tags: &mut Tags, target: &BookmarkTarget) {
      let tag = target.as_tag();
      remove(tags, field(&tag, 0), field(&tag, 1));
    }
  }
}

pub mod user_status {
  use super::*;

  pub use common::UserStatusPointer as StatusLink;

  pub fn set_status_type(draft: &mut Draft, value: &str) {
    set(draft, "d", value);
  }
  pub fn clear_status_link(draft: &mut Draft) {
    draft
      .tags
      .retain(|t| !matches!(field(t, 0), "r" | "p" | "e" | "a"));
  }
  pub fn set_status_link(draft: &mut Draft, link: &StatusLink) {
    clear_status_link(draft);
    draft.tags.push(match link {
      StatusLink::Url(url) => pair("r", url),
      StatusLink::Profile(p) => core::create_p_tag_from_profile_pointer(p),
      StatusLink::Event(p) => core::create_e_tag_from_event_pointer(p),
      StatusLink::Address(p) => core::create_a_tag_from_address_pointer(p),
    });
  }
}
