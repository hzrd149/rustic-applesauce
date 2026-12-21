use std::collections::HashMap;
use std::sync::LazyLock;

use indexmap::IndexMap;
use regex::Regex;
use serde_json::Value;

use crate::factory::{ContentWarning, Emoji, EventTemplate, FactoryError, TextContentOptions};
use crate::helpers::{self, DecodeResult, EventPointer, ProfilePointer};

use super::tag;

static BARE_LINK: LazyLock<Regex> = LazyLock::new(|| {
  Regex::new(
    r"(?i)(^|\s)@?((?:npub|note|nprofile|nevent|naddr)1[qpzry9x8gf2tvdw0s3jn54khce6mua7l]{58,})",
  )
  .expect("valid NIP-19 link pattern")
});

pub fn set_content(draft: &mut EventTemplate, content: impl Into<String>) {
  draft.content = content.into();
}

pub fn repair_nostr_links(draft: &mut EventTemplate) {
  draft.content = BARE_LINK
    .replace_all(&draft.content, "${1}nostr:$2")
    .into_owned();
}

// Preserve the first relay and author hints and fill only missing fields.
// A single content string may mention the same pointer in different forms.
fn tag_indices(draft: &EventTemplate, name: &str) -> HashMap<String, usize> {
  let mut indices = HashMap::new();
  for (index, tag) in draft.tags.iter().enumerate() {
    if tag::named(tag, name)
      && let Some(key) = tag.get(1)
    {
      indices.entry(key.clone()).or_insert(index);
    }
  }
  indices
}

fn merge_mentions(
  draft: &mut EventTemplate,
  name: &str,
  mentions: &mut dyn Iterator<Item = (String, Vec<String>)>,
) {
  let mut indices = tag_indices(draft, name);
  let fields = if name == "q" { 4 } else { 3 };
  for (key, mut mention) in mentions {
    if let Some(&index) = indices.get(&key) {
      let existing = &mut draft.tags[index];
      for position in 2..fields {
        if let Some(old) = existing.get(position).filter(|s| !s.is_empty()) {
          if position >= mention.len() {
            mention.resize(position + 1, String::new());
          }
          mention[position].clone_from(old);
        }
      }
      *existing = mention;
    } else {
      indices.insert(key, draft.tags.len());
      draft.tags.push(mention);
    }
  }
}

pub fn tag_pubkey_mentions(draft: &mut EventTemplate) {
  let mut mentions = helpers::get_content_pointers(&draft.content)
    .into_iter()
    .filter_map(|mention| {
      let pointer = match mention {
        DecodeResult::Nprofile(profile) => profile,
        DecodeResult::Npub(pubkey) => ProfilePointer {
          pubkey,
          ..Default::default()
        },
        DecodeResult::Naddr(address) => ProfilePointer {
          pubkey: address.pubkey,
          ..Default::default()
        },
        _ => return None,
      };
      let tag = helpers::create_p_tag_from_profile_pointer(&pointer);
      Some((pointer.pubkey, tag))
    });
  merge_mentions(draft, "p", &mut mentions);
}

pub fn include_quote_tags(draft: &mut EventTemplate) {
  let mut mentions = helpers::get_content_pointers(&draft.content)
    .into_iter()
    .filter_map(|mention| {
      let pointer = match mention {
        DecodeResult::Note(id) => EventPointer {
          id,
          ..Default::default()
        },
        DecodeResult::Nevent(event) => event,
        _ => return None,
      };
      let tag = helpers::create_q_tag_from_event_pointer(&pointer);
      Some((pointer.id, tag))
    });
  merge_mentions(draft, "q", &mut mentions);
}

pub fn include_content_hashtags(draft: &mut EventTemplate) {
  let mut seen = tag_indices(draft, "t");
  for hashtag in helpers::regexp::hashtags(&draft.content) {
    let name = hashtag.to_lowercase();
    if let Some(&index) = seen.get(&name) {
      draft.tags[index].truncate(2);
    } else {
      seen.insert(name.clone(), draft.tags.len());
      draft.tags.push(vec!["t".into(), name]);
    }
  }
}

pub fn include_emojis(draft: &mut EventTemplate, emojis: &[Emoji]) {
  for shortcode in helpers::regexp::emojis(&draft.content) {
    if let Some(emoji) = emojis
      .iter()
      .find(|e| e.shortcode == shortcode)
      .filter(|e| !e.url.is_empty())
    {
      let mut tag = vec!["emoji".into(), shortcode.into(), emoji.url.clone()];
      if let Some(address) = &emoji.address {
        tag.push(helpers::get_replaceable_address_from_pointer(address));
      }
      draft.tags.push(tag);
    }
  }
}

pub fn set_content_warning(draft: &mut EventTemplate, warning: &ContentWarning) {
  tag::remove_singleton_tag(&mut draft.tags, "content-warning");
  let mut tag = vec!["content-warning".into()];
  match warning {
    ContentWarning::Enabled(false) => return,
    ContentWarning::Enabled(true) => {}
    ContentWarning::Text(value) => tag.push(value.clone()),
  }
  draft.tags.push(tag);
}

pub fn set_short_text_content(
  draft: &mut EventTemplate,
  content: impl Into<String>,
  options: &TextContentOptions,
) {
  set_content(draft, content);
  decorate_text(draft, options);
}

fn decorate_text(draft: &mut EventTemplate, options: &TextContentOptions) {
  repair_nostr_links(draft);
  tag_pubkey_mentions(draft);
  include_quote_tags(draft);
  include_content_hashtags(draft);
  if !options.emojis.is_empty() {
    include_emojis(draft, &options.emojis);
  }
  if let Some(warning) = &options.content_warning {
    set_content_warning(draft, warning);
  }
}

pub fn set_profile(draft: &mut EventTemplate, content: &Value) -> Result<(), FactoryError> {
  if !content.is_object() {
    return Err(FactoryError::Invalid("profile must be an object"));
  }
  set_content(draft, content.to_string());
  Ok(())
}

pub fn update_profile(draft: &mut EventTemplate, content: &Value) -> Result<(), FactoryError> {
  let changes = content
    .as_object()
    .ok_or(FactoryError::Invalid("profile must be an object"))?;
  // Field order changes the event hash. Updating a key keeps its position,
  // while each new key appends just as in an object spread.
  let mut existing =
    serde_json::from_str::<IndexMap<String, Value>>(&draft.content).unwrap_or_default();
  existing.extend(changes.clone());
  set_content(
    draft,
    serde_json::to_string(&existing).expect("a JSON object is serializable"),
  );
  Ok(())
}
