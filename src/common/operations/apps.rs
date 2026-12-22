use super::*;

pub mod app_data {
  use super::*;
  use crate::factory::{EncryptionMethod, EventFactory};

  setters!(set_identifier:&str => "d");

  pub fn set_content<K>(
    factory: EventFactory<K>,
    data: serde_json::Value,
    encryption: Option<EncryptionMethod>,
  ) -> EventFactory<K> {
    let json = data.to_string();
    match encryption {
      Some(method) => factory.hidden_content(json, Some(method)),
      None => factory.content(json),
    }
  }
}

pub mod app_handler {
  use super::*;

  fn site(draft: &mut Draft, name: &str, site: Option<&AddressPointer>) -> Outcome {
    let mut tag = None;
    if let Some(pointer) = site {
      if pointer.kind != 35128 || !common::is_nsite_address_pointer(pointer) {
        return Err(FactoryError::Invalid("Expected a named nsite address"));
      }
      let mut link = pair(name, core::get_replaceable_address_from_pointer(pointer));
      link.extend(relay_hint(&pointer.relays));
      tag = Some(link);
    }
    clear(&mut draft.tags, name);
    draft.tags.extend(tag);
    Ok(())
  }

  pub fn set_handler_metadata(draft: &mut Draft, metadata: Option<&serde_json::Value>) {
    draft.content = metadata.map(ToString::to_string).unwrap_or_default();
  }

  pub fn add_handler_kind(draft: &mut Draft, kind: u64) {
    include(&mut draft.tags, pair("k", kind));
  }

  pub fn remove_handler_kind(draft: &mut Draft, kind: u64) {
    remove(&mut draft.tags, "k", &kind.to_string());
  }

  pub fn set_handler_link(draft: &mut Draft, platform: &str, url: &str, entity: Option<&str>) {
    remove_handler_link(draft, platform, entity);
    let mut tag = pair(platform, url);
    tag.extend(entity.filter(|v| !v.is_empty()).map(str::to_owned));
    draft.tags.push(tag);
  }

  pub fn remove_handler_link(draft: &mut Draft, platform: &str, entity: Option<&str>) {
    draft
      .tags
      .retain(|t| !named(t, platform) || field(t, 2) != entity.unwrap_or_default());
  }

  pub fn set_handler_latest(draft: &mut Draft, site: Option<&AddressPointer>) -> Outcome {
    self::site(draft, "latest", site)
  }

  pub fn set_handler_next(draft: &mut Draft, site: Option<&AddressPointer>) -> Outcome {
    self::site(draft, "next", site)
  }
}

pub mod app_recommendation {
  use super::*;

  fn handler_address(pointer: &AddressPointer) -> Outcome<String> {
    if pointer.kind != 31990 {
      return Err(FactoryError::Invalid("Expected a NIP-89 handler address"));
    }
    Ok(core::get_replaceable_address_from_pointer(pointer))
  }

  pub fn add_recommended_handler(
    draft: &mut Draft,
    pointer: &AddressPointer,
    platform: Option<&str>,
  ) -> Outcome {
    let address = handler_address(pointer)?;
    let hint = relay_hint(&pointer.relays);
    let mut tag = pair("a", &address);
    if hint.is_some() || platform.is_some() {
      tag.push(hint.unwrap_or_default());
    }
    tag.extend(platform.map(str::to_owned));
    draft
      .tags
      .retain(|t| !matches(t, "a", &address) || t.get(3).map(String::as_str) != platform);
    draft.tags.push(tag);
    Ok(())
  }

  // The outer option selects all platforms, the inner option includes
  // a generic entry without a platform marker.
  pub fn remove_recommended_handler(
    draft: &mut Draft,
    pointer: &AddressPointer,
    platform: Option<Option<&str>>,
  ) -> Outcome {
    let address = handler_address(pointer)?;
    draft.tags.retain(|t| {
      !matches(t, "a", &address) || platform.is_some_and(|p| field(t, 3) != p.unwrap_or_default())
    });
    Ok(())
  }
}
