use super::{
  CachedEvent, ProfilePointer, get_hidden_tags, get_profile_pointer_from_p_tag, is_kind, is_p_tag,
  is_r_tag, is_safe_relay_url, normalize_url, npub_encode, safe_parse,
};
use crate::Event;
use indexmap::{IndexMap, IndexSet};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Number, Value};

pub type ProfileContent = Value;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TypedProfileContent {
  #[serde(skip_serializing_if = "Option::is_none")]
  pub name: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub username: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub display_name: Option<String>,
  #[serde(rename = "displayName", skip_serializing_if = "Option::is_none")]
  pub legacy_display_name: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub about: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub image: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub picture: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub banner: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub website: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub lud06: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub lud16: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub nip05: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub bot: Option<bool>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub birthday: Option<ProfileBirthday>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub languages: Option<Vec<String>>,
  #[serde(flatten)]
  pub extensions: Map<String, Value>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProfileBirthday {
  #[serde(skip_serializing_if = "Option::is_none")]
  pub year: Option<Number>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub month: Option<Number>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub day: Option<Number>,
  #[serde(flatten)]
  pub extensions: Map<String, Value>,
}

impl TryFrom<&ProfileContent> for TypedProfileContent {
  type Error = serde_json::Error;

  fn try_from(content: &ProfileContent) -> Result<Self, Self::Error> {
    Self::deserialize(content)
  }
}

fn truthy(value: &Value) -> bool {
  match value {
    Value::Null => false,
    Value::Bool(v) => *v,
    Value::Number(v) => v.as_f64() != Some(0.0),
    Value::String(v) => !v.is_empty(),
    _ => true,
  }
}

pub fn get_profile_content(event: &Event) -> Option<ProfileContent> {
  let mut profile: Value = safe_parse(&event.content).filter(truthy)?;
  if let Some(value) = profile.get_mut("nip05")
    && !value.is_string()
    && truthy(value)
  {
    *value = Value::String(super::encrypted_content::js_string(value));
  }
  if let Some(Value::String(website)) = profile.get_mut("website")
    && !website.is_empty()
    && !website.starts_with("http")
  {
    website.insert_str(0, "https://");
  }
  Some(profile)
}

pub fn get_typed_profile_content(
  event: &Event,
) -> Result<Option<TypedProfileContent>, serde_json::Error> {
  get_profile_content(event)
    .map(serde_json::from_value)
    .transpose()
}

pub fn is_valid_profile(event: &Event) -> bool {
  matches!(event.kind, 0 | 31990) && get_profile_content(event).is_some()
}

pub trait ProfileMetadata {
  fn metadata(&self) -> Option<ProfileContent>;
  fn is_missing(&self) -> bool {
    false
  }
  fn fallback_name(&self) -> Option<String> {
    None
  }
}

impl ProfileMetadata for Event {
  fn metadata(&self) -> Option<ProfileContent> {
    if matches!(self.kind, 0 | 31990) {
      get_profile_content(self)
    } else {
      None
    }
  }
  fn fallback_name(&self) -> Option<String> {
    let npub = npub_encode(&self.pubkey)?;
    Some(format!("{}…{}", &npub[..9], &npub[npub.len() - 4..]))
  }
}

impl<const KIND: u64> ProfileMetadata for super::KnownEvent<KIND> {
  fn metadata(&self) -> Option<ProfileContent> {
    (**self).metadata()
  }
  fn fallback_name(&self) -> Option<String> {
    (**self).fallback_name()
  }
}

impl ProfileMetadata for ProfileContent {
  fn metadata(&self) -> Option<ProfileContent> {
    Some(self.clone())
  }
  fn is_missing(&self) -> bool {
    !truthy(self)
  }
}

impl ProfileMetadata for TypedProfileContent {
  fn metadata(&self) -> Option<ProfileContent> {
    serde_json::to_value(self).ok()
  }
}

impl ProfileMetadata for CachedEvent {
  fn metadata(&self) -> Option<ProfileContent> {
    self.as_ref().metadata()
  }
  fn fallback_name(&self) -> Option<String> {
    self.as_ref().fallback_name()
  }
}

impl<T: ProfileMetadata> ProfileMetadata for Option<T> {
  fn metadata(&self) -> Option<ProfileContent> {
    self.as_ref()?.metadata()
  }
  fn is_missing(&self) -> bool {
    self.as_ref().is_none_or(ProfileMetadata::is_missing)
  }
  fn fallback_name(&self) -> Option<String> {
    self.as_ref()?.fallback_name()
  }
}

fn display_field(
  metadata: &impl ProfileMetadata,
  keys: &[&str],
  fallback: Option<&str>,
) -> Option<String> {
  if metadata.is_missing() {
    return fallback.map(str::to_owned);
  }
  let data = metadata.metadata();
  let preferred = data.as_ref().and_then(|p| {
    keys
      .iter()
      .find_map(|k| p[*k].as_str().filter(|s| !s.is_empty()))
  });
  preferred.or(fallback).map(|s| s.trim().into())
}

pub fn get_display_name(metadata: &impl ProfileMetadata, fallback: Option<&str>) -> Option<String> {
  display_field(
    metadata,
    &["display_name", "displayName", "name"],
    fallback.filter(|s| !s.is_empty()),
  )
  .or_else(|| metadata.fallback_name())
  .or_else(|| fallback.map(str::to_owned))
}

pub fn get_profile_picture(
  metadata: &impl ProfileMetadata,
  fallback: Option<&str>,
) -> Option<String> {
  display_field(metadata, &["picture", "image"], fallback)
}

fn contacts(tags: &[Vec<String>]) -> Vec<ProfilePointer> {
  tags
    .iter()
    .filter(|t| is_p_tag(t))
    .filter_map(|t| get_profile_pointer_from_p_tag(t))
    .collect()
}

pub fn get_public_contacts(event: &Event) -> Vec<ProfilePointer> {
  contacts(&event.tags)
}

pub fn get_hidden_contacts(event: &CachedEvent) -> Option<Vec<ProfilePointer>> {
  let tags = get_hidden_tags(event)?;
  Some(
    super::get_cached_value::<Vec<ProfilePointer>>(event, super::HIDDEN_CONTACTS_SYMBOL)
      .cloned()
      .unwrap_or_else(|| contacts(tags)),
  )
}

pub fn is_hidden_contacts_unlocked(event: &CachedEvent) -> bool {
  get_hidden_tags(event).is_some()
}

pub fn merge_contacts(pointers: impl IntoIterator<Item = ProfilePointer>) -> Vec<ProfilePointer> {
  pointers
    .into_iter()
    .map(|p| (p.pubkey.clone(), p))
    .collect::<IndexMap<_, _>>()
    .into_values()
    .collect()
}

pub fn get_contacts(event: &CachedEvent) -> Vec<ProfilePointer> {
  merge_contacts(
    get_public_contacts(event)
      .into_iter()
      .chain(get_hidden_contacts(event).into_iter().flatten()),
  )
}

pub fn get_relays_from_contacts_event(event: &Event) -> Option<IndexMap<String, &'static str>> {
  // Object.entries throws on null. Arrays and primitives only expose
  // numeric or absent keys, which cannot be relay URLs.
  if !event.content.trim_start().starts_with('{') {
    return safe_parse::<Value>(&event.content)
      .filter(|value| !value.is_null())
      .map(|_| IndexMap::new());
  }
  let config: IndexMap<String, Value> = safe_parse(&event.content)?;
  let mut relays = IndexMap::new();
  for (url, options) in config {
    if !is_safe_relay_url(&url) {
      continue;
    }
    if options.is_null() {
      return None;
    }
    let usage = match (truthy(&options["read"]), truthy(&options["write"])) {
      (true, true) => "all",
      (true, false) => "inbox",
      (false, true) => "outbox",
      (false, false) => continue,
    };
    relays.insert(url, usage);
  }
  Some(relays)
}

fn mailboxes(event: &Event, mode: &str) -> Vec<String> {
  event
    .tags
    .iter()
    .filter(|t| is_r_tag(t) && t.get(2).is_none_or(|m| m == mode) && is_safe_relay_url(&t[1]))
    .filter_map(|t| normalize_url(&t[1]).ok())
    .collect::<IndexSet<_>>()
    .into_iter()
    .collect()
}

pub fn get_inboxes(event: &Event) -> Vec<String> {
  mailboxes(event, "read")
}
pub fn get_outboxes(event: &Event) -> Vec<String> {
  mailboxes(event, "write")
}
pub fn is_mailboxes_event(event: &Event) -> bool {
  is_kind(event, &[10002])
}
