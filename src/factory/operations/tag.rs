use crate::factory::{FactoryError, Tag, Tags};
use crate::helpers::{self, AddressPointer, EventPointer, ProfilePointer};

pub(super) fn named(tag: &[String], name: &str) -> bool {
  tag.first().is_some_and(|t| t == name)
}

fn matches(tag: &[String], name: &str, value: &str) -> bool {
  named(tag, name) && tag.get(1).is_some_and(|v| v == value)
}

pub(super) fn ensure_delete_tag(tags: &mut Tags, name: &str, value: &str) {
  if let Some(tag) = tags.iter_mut().find(|tag| matches(tag, name, value)) {
    // Delete references carry the relay hint, but no thread marker or author.
    if matches!(name, "a" | "e") {
      let hinted = tag.get(2).is_some_and(|s| !s.is_empty());
      tag.truncate(if hinted { 3 } else { 2 });
    }
  } else {
    tags.push(vec![name.into(), value.into()]);
  }
}

pub fn set_singleton_tag(tags: &mut Tags, tag: Tag, replace: bool) {
  if let Some(existing) = tags.iter_mut().find(|t| t.first() == tag.first()) {
    if replace {
      *existing = tag;
    }
  } else {
    tags.push(tag);
  }
}

pub fn remove_singleton_tag(tags: &mut Tags, name: &str) {
  tags.retain(|tag| !named(tag, name));
}

pub fn add_name_value_tag(tags: &mut Tags, tag: Tag, replace: bool) {
  add_name_value_tag_by(tags, tag, replace, str::eq);
}

pub fn add_name_value_tag_by(
  tags: &mut Tags,
  tag: Tag,
  replace: bool,
  matcher: impl Fn(&str, &str) -> bool,
) {
  if replace
    && let Some(existing) = tags.iter_mut().find(|t| {
      t.first() == tag.first()
        && t
          .get(1)
          .zip(tag.get(1))
          .is_some_and(|(a, b)| !a.is_empty() && matcher(a, b))
    })
  {
    *existing = tag;
  } else {
    tags.push(tag);
  }
}

pub fn remove_name_value_tag(tags: &mut Tags, name: &str, value: &str) {
  tags.retain(|tag| !matches(tag, name, value));
}

fn add_pointer(tags: &mut Tags, name: &str, key: &str, relay: Option<&str>, replace: bool) {
  if replace {
    remove_name_value_tag(tags, name, key);
  }
  let mut tag = vec![name.into(), key.into()];
  if let Some(hint) = relay.filter(|s| !s.is_empty()) {
    tag.push(hint.into());
  }
  tags.push(tag);
}

fn hint<'a>(relays: &'a [String], fallback: Option<&'a str>) -> Option<&'a str> {
  relays
    .first()
    .map(String::as_str)
    .filter(|s| !s.is_empty())
    .or(fallback)
}

pub fn add_profile_pointer_tag(
  tags: &mut Tags,
  p: &ProfilePointer,
  relay_hint: Option<&str>,
  replace: bool,
) {
  add_pointer(tags, "p", &p.pubkey, hint(&p.relays, relay_hint), replace);
}

pub fn remove_profile_pointer_tag(tags: &mut Tags, pubkey: &str) {
  remove_name_value_tag(tags, "p", pubkey);
}

pub fn add_event_pointer_tag(
  tags: &mut Tags,
  p: &EventPointer,
  relay_hint: Option<&str>,
  replace: bool,
) {
  add_pointer(tags, "e", &p.id, hint(&p.relays, relay_hint), replace);
}

pub fn remove_event_pointer_tag(tags: &mut Tags, id: &str) {
  remove_name_value_tag(tags, "e", id);
}

pub fn add_address_pointer_tag(
  tags: &mut Tags,
  p: &AddressPointer,
  relay_hint: Option<&str>,
  replace: bool,
) {
  add_pointer(
    tags,
    "a",
    &helpers::get_replaceable_address_from_pointer(p),
    hint(&p.relays, relay_hint),
    replace,
  );
}

pub fn remove_address_pointer_tag(tags: &mut Tags, address: &str) {
  if !address.is_empty() {
    remove_name_value_tag(tags, "a", address);
  }
}

pub(super) fn same_url(url: &str, normalized: &str) -> bool {
  helpers::normalize_url(url).is_ok_and(|value| value == normalized)
}

pub fn add_relay_tag(
  tags: &mut Tags,
  url: &str,
  name: &str,
  replace: bool,
) -> Result<(), FactoryError> {
  let normalized = helpers::normalize_url(url)?;
  add_name_value_tag_by(tags, vec![name.into(), normalized], replace, same_url);
  Ok(())
}

pub fn remove_relay_tag(tags: &mut Tags, url: &str, name: &str) {
  if let Ok(normalized) = helpers::normalize_url(url) {
    tags.retain(|t| !named(t, name) || !t.get(1).is_some_and(|v| same_url(v, &normalized)));
  }
}

async fn resolve_hint(
  relays: &[String],
  key: &str,
  resolver: impl AsyncFnOnce(&str) -> Result<Option<String>, FactoryError>,
) -> Result<Option<String>, FactoryError> {
  if hint(relays, None).is_some() {
    Ok(None)
  } else {
    resolver(key).await
  }
}

pub async fn add_profile_pointer_tag_with(
  tags: &mut Tags,
  pointer: &ProfilePointer,
  resolver: impl AsyncFnOnce(&str) -> Result<Option<String>, FactoryError>,
  replace: bool,
) -> Result<(), FactoryError> {
  let relay = resolve_hint(&pointer.relays, &pointer.pubkey, resolver).await?;
  add_profile_pointer_tag(tags, pointer, relay.as_deref(), replace);
  Ok(())
}

pub async fn add_event_pointer_tag_with(
  tags: &mut Tags,
  pointer: &EventPointer,
  resolver: impl AsyncFnOnce(&str) -> Result<Option<String>, FactoryError>,
  replace: bool,
) -> Result<(), FactoryError> {
  let relay = resolve_hint(&pointer.relays, &pointer.id, resolver).await?;
  add_event_pointer_tag(tags, pointer, relay.as_deref(), replace);
  Ok(())
}

pub async fn add_address_pointer_tag_with(
  tags: &mut Tags,
  pointer: &AddressPointer,
  resolver: impl AsyncFnOnce(&str) -> Result<Option<String>, FactoryError>,
  replace: bool,
) -> Result<(), FactoryError> {
  let relay = resolve_hint(&pointer.relays, &pointer.pubkey, resolver).await?;
  add_address_pointer_tag(tags, pointer, relay.as_deref(), replace);
  Ok(())
}
