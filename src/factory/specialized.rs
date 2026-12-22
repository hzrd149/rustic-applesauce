use serde_json::{Value, json};

use super::{EventFactory, FactoryError, blank_event_template, operations, to_event_template};
use crate::{Event, helpers};

pub use super::operations::DeleteTarget;

#[derive(Clone, Copy)]
pub struct Profile;
#[derive(Clone, Copy)]
pub struct Mailboxes;
#[derive(Clone, Copy)]
pub struct Delete;

pub type ProfileFactory = EventFactory<Profile>;
pub type MailboxesFactory = EventFactory<Mailboxes>;
pub type DeleteFactory = EventFactory<Delete>;

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct MailboxesOptions {
  pub inboxes: Option<Vec<String>>,
  pub outboxes: Option<Vec<String>>,
}

impl DeleteFactory {
  pub fn from_events(events: impl IntoIterator<Item = impl Into<DeleteTarget>>) -> Self {
    Self::typed(blank_event_template(5)).events(events)
  }

  pub fn events(self, events: impl IntoIterator<Item = impl Into<DeleteTarget>>) -> Self {
    let targets: Vec<_> = events.into_iter().map(Into::into).collect();
    self.transform(move |draft| operations::set_delete_events(draft, &targets))
  }

  pub fn reason(self, reason: impl Into<String>) -> Self {
    self.content(reason)
  }
}

impl MailboxesFactory {
  pub fn create() -> Self {
    Self::typed(blank_event_template(10002))
  }

  pub fn with_options(options: MailboxesOptions) -> Self {
    let mut result = Self::create();
    if let Some(urls) = options.inboxes {
      result = result.inboxes(urls);
    }
    if let Some(urls) = options.outboxes {
      result = result.outboxes(urls);
    }
    result
  }

  pub fn modify(event: &Event) -> Result<Self, FactoryError> {
    if !helpers::is_mailboxes_event(event) {
      return Err(FactoryError::Invalid("Event is not a relay list"));
    }
    Ok(Self::typed(to_event_template(event)))
  }

  pub fn add_inbox(self, url: impl Into<String>) -> Self {
    let url = url.into();
    self.try_transform(move |draft| operations::add_inbox_relay(draft, &url))
  }

  pub fn add_outbox(self, url: impl Into<String>) -> Self {
    let url = url.into();
    self.try_transform(move |draft| operations::add_outbox_relay(draft, &url))
  }

  pub fn add_relay(self, url: impl Into<String>) -> Self {
    let url = url.into();
    self.try_transform(move |draft| operations::add_mailbox_relay(draft, &url))
  }

  pub fn remove_inbox(self, url: impl Into<String>) -> Self {
    let url = url.into();
    self.try_transform(move |draft| operations::remove_inbox_relay(draft, &url))
  }

  pub fn remove_outbox(self, url: impl Into<String>) -> Self {
    let url = url.into();
    self.try_transform(move |draft| operations::remove_outbox_relay(draft, &url))
  }

  pub fn remove_relay(self, url: impl Into<String>) -> Self {
    let url = url.into();
    self.transform(move |draft| operations::remove_mailbox_relay(draft, &url))
  }

  pub fn inboxes(self, urls: impl IntoIterator<Item = impl Into<String>>) -> Self {
    let urls: Vec<_> = urls.into_iter().map(Into::into).collect();
    self.try_transform(move |draft| operations::set_inbox_relays(draft, &urls))
  }

  pub fn outboxes(self, urls: impl IntoIterator<Item = impl Into<String>>) -> Self {
    let urls: Vec<_> = urls.into_iter().map(Into::into).collect();
    self.try_transform(move |draft| operations::set_outbox_relays(draft, &urls))
  }
}

macro_rules! profile_fields {
  ($($method:ident => $key:literal),+ $(,)?) => {
    $(
      pub fn $method(self, value: impl Into<String>) -> Self {
        self.update(json!({$key: value.into()}))
      }
    )+
  };
}

impl ProfileFactory {
  pub fn create() -> Self {
    Self::typed(blank_event_template(0))
  }

  pub fn modify(event: &Event) -> Result<Self, FactoryError> {
    if !helpers::is_kind(event, &[0]) {
      return Err(FactoryError::Invalid("Event is not a profile event"));
    }
    Ok(Self::typed(to_event_template(event)))
  }

  pub fn r#override(self, content: Value) -> Self {
    self.try_transform(move |draft| operations::set_profile(draft, &content))
  }

  pub fn update(self, content: Value) -> Self {
    self.try_transform(move |draft| operations::update_profile(draft, &content))
  }

  profile_fields! {
    name => "name",
    username => "username",
    display_name => "display_name",
    about => "about",
    picture => "picture",
    banner => "banner",
    website => "website",
    nip05 => "nip05",
    lnurlp => "lud06",
    lightning_address => "lud16",
  }

  pub fn bot(self, bot: bool) -> Self {
    self.update(json!({"bot": bot}))
  }

  pub fn languages(self, languages: Vec<String>) -> Self {
    self.update(json!({"languages": languages}))
  }
}
