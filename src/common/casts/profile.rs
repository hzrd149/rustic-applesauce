use super::*;
use crate::helpers::{get_expiration_timestamp, get_profile_content, is_t_tag};
use serde_json::Value;

metadata_cast!(Profile, Value, |event: &Event| match event.kind {
  0 | h::APP_HANDLER_KIND => get_profile_content(event),
  _ => None,
});

macro_rules! profile_strings {
  ($($method:ident => $key:literal),+ $(,)?) => {
    $(pub fn $method(&self) -> Option<&str> { self.metadata()[$key].as_str() })+
  };
}

impl Profile {
  profile_strings! {
    name => "name", about => "about", banner => "banner", dns_identity => "nip05",
    website => "website", lud16 => "lud16", lud06 => "lud06",
  }

  pub fn display_name(&self) -> Option<&str> {
    ["display_name", "displayName", "name"]
      .into_iter()
      .filter_map(|key| self.metadata()[key].as_str())
      .find(|value| !value.is_empty())
      .map(str::trim)
  }

  pub fn picture(&self) -> Option<&str> {
    self.metadata()["picture"]
      .as_str()
      .filter(|value| !value.is_empty())
      .or_else(|| self.metadata()["image"].as_str())
      .map(str::trim)
  }

  fn attachment(&self, url: &str) -> Option<h::FileMetadataFields> {
    h::get_media_attachments(&self.event)
      .into_iter()
      .find(|m| m.url.as_deref() == Some(url))
  }

  pub fn picture_metadata(&self) -> Option<h::FileMetadataFields> {
    self.attachment(self.picture()?)
  }
  pub fn banner_metadata(&self) -> Option<h::FileMetadataFields> {
    self.attachment(self.banner()?)
  }

  pub fn lightning_address(&self) -> Option<&str> {
    self
      .lud16()
      .filter(|value| !value.is_empty())
      .or_else(|| self.lud06())
  }

  pub fn bot(&self) -> Option<bool> {
    self.metadata()["bot"].as_bool()
  }
  pub fn birthday(&self) -> Option<&Value> {
    self.metadata().get("birthday")
  }
  pub fn languages(&self) -> Option<&[Value]> {
    self.metadata()["languages"].as_array().map(Vec::as_slice)
  }

  pub fn hashtags(&self) -> Vec<String> {
    self
      .event
      .tags
      .iter()
      .filter(|tag| is_t_tag(tag))
      .filter_map(|tag| tag.get(1))
      .map(|value| value.to_lowercase())
      .collect()
  }
}

event_cast!(UserStatus, h::is_valid_user_status);

impl UserStatus {
  fields! {
    r#type: &str = h::get_user_status_type,
    cleared: bool = h::is_user_status_cleared,
    expiration: Option<u64> = get_expiration_timestamp,
    link: Option<h::UserStatusPointer> = h::get_user_status_pointer,
  }

  pub fn content(&self) -> &str {
    &self.event.content
  }

  pub fn url(&self) -> Option<String> {
    if let Some(h::UserStatusPointer::Url(url)) = self.link() {
      Some(url)
    } else {
      None
    }
  }

  pub fn user(&self) -> Option<User> {
    if let Some(h::UserStatusPointer::Profile(profile)) = self.link() {
      cast_user(profile, &self.store).ok()
    } else {
      None
    }
  }

  pub fn linked_event(&self) -> Rx<Option<Event>> {
    self.reference("linked_event", |store| match self.link() {
      Some(h::UserStatusPointer::Event(p)) => store.event_by_pointer(EventLookup::Event(p)),
      Some(h::UserStatusPointer::Address(p)) => m::by_address(store, &p),
      _ => of(None),
    })
  }
}

impl User {
  pub fn status(&self) -> Rx<Option<UserStatus>> {
    self.reference("status", |store| {
      let source = self.replaceable(h::USER_STATUS_KIND, Some("general"));
      cast_event_stream::<UserStatus>(source, store)
        .map(|event| event.filter(|status| !status.cleared()))
        .into_cloneable_boxed()
    })
  }

  pub fn statuses(&self) -> Rx<Vec<UserStatus>> {
    self.reference("statuses", |_| {
      self
        .cast_timeline::<UserStatus>(&[m::authored(&[h::USER_STATUS_KIND], self.pubkey())])
        .map(|mut events| {
          events.retain(|status| !status.cleared());
          events
        })
        .into_cloneable_boxed()
    })
  }
}
