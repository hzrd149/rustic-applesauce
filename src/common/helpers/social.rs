use serde::{Deserialize, Serialize};

use super::{
  Emoji, ListEvent, ReadListTags, decimal, get_emoji_from_tags, lists::list_tags, named, part,
  text, value, values,
};
use crate::{
  Event,
  helpers::{
    AddressPointer, CachedEvent, ContentError, EventPointer, KnownEvent, ProfilePointer,
    WrappedEventVerifier, get_address_pointer_from_a_tag, get_cached_value,
    get_event_pointer_from_e_tag, get_hidden_tags, get_profile_pointer_from_p_tag,
    get_replaceable_identifier, is_a_tag, is_e_tag, is_event, is_hidden_tags_unlocked, is_p_tag,
    notify_event_update, set_cached_value, unlock_hidden_tags,
  },
  signers::Signer,
};

pub type ArticleEvent = KnownEvent<30023>;
pub type BadgeEvent = KnownEvent<30009>;
pub type BadgeAwardEvent = KnownEvent<8>;
pub type CodeSnippetEvent = KnownEvent<CODE_SNIPPET_KIND>;
pub type EmojiPackEvent = KnownEvent<EMOJI_PACK_KIND>;
pub type FavoriteEmojisEvent = KnownEvent<FAVORITE_EMOJI_PACKS_KIND>;
pub type ForumThreadEvent = KnownEvent<FORUM_THREAD_KIND>;
pub type LegacyProfileBadgesEvent = KnownEvent<LEGACY_PROFILE_BADGES_KIND>;
pub type ProfileBadgesEvent = KnownEvent<PROFILE_BADGES_KIND>;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ShareEvent {
  Repost(KnownEvent<6>),
  GenericRepost(KnownEvent<16>),
}

impl TryFrom<Event> for ShareEvent {
  type Error = crate::helpers::KindMismatch;

  fn try_from(event: Event) -> Result<Self, Self::Error> {
    if event.kind == 6 {
      KnownEvent::try_from(event).map(Self::Repost)
    } else {
      KnownEvent::try_from(event).map(Self::GenericRepost)
    }
  }
}

impl std::ops::Deref for ShareEvent {
  type Target = Event;

  fn deref(&self) -> &Event {
    match self {
      Self::Repost(event) => event,
      Self::GenericRepost(event) => event,
    }
  }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BadgeThumbnail {
  pub url: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub width: Option<u64>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub height: Option<u64>,
}

pub fn is_valid_badge(event: &Event) -> bool {
  event.kind == 30009 && !get_replaceable_identifier(event).is_empty()
}

pub fn get_badge_identifier(event: &Event) -> Option<&str> {
  is_valid_badge(event).then(|| get_replaceable_identifier(event))
}

pub fn get_badge_name(event: &Event) -> Option<&str> {
  get_badge_identifier(event)?;
  text(event, "name")
}

pub fn get_badge_description(event: &Event) -> Option<&str> {
  get_badge_identifier(event)?;
  text(event, "description")
}

fn thumbnail(tag: &[String]) -> Option<BadgeThumbnail> {
  let url = part(tag, 1)?;
  let mut dimensions = part(tag, 2).unwrap_or_default().split('x');
  Some(BadgeThumbnail {
    url: url.into(),
    width: dimensions.next().and_then(decimal),
    height: dimensions.next().and_then(decimal),
  })
}

pub fn get_badge_hero_image(event: &Event) -> Option<BadgeThumbnail> {
  get_badge_identifier(event)?;
  named(&event.tags, "image").find_map(thumbnail)
}

pub fn get_badge_thumbnails(event: &Event) -> Vec<BadgeThumbnail> {
  if !is_valid_badge(event) {
    return Vec::new();
  }
  named(&event.tags, "thumb").filter_map(thumbnail).collect()
}

pub fn get_badge_image(event: &Event) -> Option<BadgeThumbnail> {
  get_badge_hero_image(event).or_else(|| get_badge_thumbnails(event).into_iter().next())
}

pub fn is_valid_badge_award(event: &Event) -> bool {
  event.kind == 8
    && event.tags.iter().any(|tag| is_a_tag(tag))
    && event.tags.iter().any(|tag| is_p_tag(tag))
}

pub fn get_badge_award_pointer(event: &Event) -> Option<AddressPointer> {
  if !is_valid_badge_award(event) {
    return None;
  }
  event
    .tags
    .iter()
    .find(|tag| is_a_tag(tag))
    .and_then(|tag| get_address_pointer_from_a_tag(tag))
}

pub fn get_badge_award_recipients(event: &Event) -> Vec<ProfilePointer> {
  if !is_valid_badge_award(event) {
    return Vec::new();
  }
  named(&event.tags, "p")
    .filter_map(get_profile_pointer_from_p_tag)
    .collect()
}

pub const PROFILE_BADGES_KIND: u64 = 10008;
pub const LEGACY_PROFILE_BADGES_KIND: u64 = 30008;
pub const LEGACY_PROFILE_BADGES_IDENTIFIER: &str = "profile_badges";

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProfileBadgeSlot {
  pub badge: AddressPointer,
  pub award: EventPointer,
}

pub fn is_valid_profile_badges(event: &Event) -> bool {
  event.kind == PROFILE_BADGES_KIND
    || event.kind == LEGACY_PROFILE_BADGES_KIND
      && get_replaceable_identifier(event) == LEGACY_PROFILE_BADGES_IDENTIFIER
}

pub fn get_profile_badge_slots(event: &Event) -> Vec<ProfileBadgeSlot> {
  if !is_valid_profile_badges(event) {
    return Vec::new();
  }
  // An award immediately follows its definition. A broken pair cannot
  // consume the definition or award belonging to a later slot.
  event
    .tags
    .windows(2)
    .filter(|pair| is_a_tag(&pair[0]) && is_e_tag(&pair[1]))
    .filter_map(|pair| {
      Some(ProfileBadgeSlot {
        badge: get_address_pointer_from_a_tag(&pair[0])?,
        award: get_event_pointer_from_e_tag(&pair[1])?,
      })
    })
    .collect()
}

pub fn compare_profile_badge_events<'a>(
  a: Option<&'a Event>,
  b: Option<&'a Event>,
) -> Option<&'a Event> {
  match (a, b) {
    (Some(a), Some(b)) if a.created_at >= b.created_at => Some(a),
    (a, b) => b.or(a),
  }
}

// The timestamp and repost kind tags use JS parseInt without an explicit
// radix. Unlike dimensions, these tags may carry a hexadecimal prefix.
fn integer(input: &str) -> Option<u64> {
  let trimmed = input.trim_start();
  let unsigned = trimmed.strip_prefix('+').unwrap_or(trimmed);
  if let Some(hex) = unsigned
    .strip_prefix("0x")
    .or_else(|| unsigned.strip_prefix("0X"))
  {
    let end = hex.bytes().take_while(u8::is_ascii_hexdigit).count();
    u64::from_str_radix(&hex[..end], 16).ok()
  } else {
    let end = unsigned.bytes().take_while(u8::is_ascii_digit).count();
    unsigned[..end].parse().ok()
  }
}

pub fn get_article_title(event: &Event) -> Option<&str> {
  value(event, "title")
}

pub fn get_article_image(event: &Event) -> Option<&str> {
  value(event, "image")
}

pub fn get_article_summary(event: &Event) -> Option<&str> {
  value(event, "summary")
}

pub fn get_article_published(event: &Event) -> u64 {
  value(event, "published_at")
    .and_then(integer)
    .unwrap_or(event.created_at)
}

pub fn is_valid_article(event: &Event) -> bool {
  event.kind == 30023 && get_article_title(event).is_some() && !event.content.is_empty()
}

pub const FORUM_THREAD_KIND: u64 = 11;

pub fn get_forum_thread_title(event: &Event) -> Option<&str> {
  value(event, "title")
}

pub fn is_valid_forum_thread(event: &Event) -> bool {
  event.kind == FORUM_THREAD_KIND
}

pub const CODE_SNIPPET_KIND: u64 = 1337;

pub fn get_code_snippet_language(event: &Event) -> Option<&str> {
  value(event, "l")
}

pub fn get_code_snippet_name(event: &Event) -> Option<&str> {
  value(event, "name")
}

pub fn get_code_snippet_description(event: &Event) -> Option<&str> {
  value(event, "description")
}

pub fn get_code_snippet_extension(event: &Event) -> Option<&str> {
  value(event, "extension")
}

pub fn get_code_snippet_runtime(event: &Event) -> Option<&str> {
  value(event, "runtime")
}

pub fn get_code_snippet_license(event: &Event) -> Vec<String> {
  values(event, "license")
}

pub fn get_code_snippet_repo(event: &Event) -> Option<&str> {
  value(event, "repo")
}

pub fn get_code_snippet_dependencies(event: &Event) -> Vec<String> {
  values(event, "dep")
}

pub fn is_valid_code_snippet(event: &Event) -> bool {
  event.kind == CODE_SNIPPET_KIND && !event.content.is_empty()
}

pub const CHANNEL_METADATA_SYMBOL: &str = "channel-metadata";

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChannelMetadataContent {
  pub name: String,
  pub about: String,
  pub picture: String,
  #[serde(default, skip_serializing_if = "Vec::is_empty")]
  pub relays: Vec<String>,
}

pub fn get_channel_metadata_content(event: &Event) -> Option<ChannelMetadataContent> {
  serde_json::from_str(&event.content).ok()
}

pub fn get_channel_pointer(event: &Event) -> Option<EventPointer> {
  let tag = named(&event.tags, "e").find(|tag| part(tag, 1).is_some())?;
  Some(EventPointer {
    id: tag[1].clone(),
    relays: part(tag, 2).map(str::to_owned).into_iter().collect(),
    ..Default::default()
  })
}

pub const HIGHLIGHT_SOURCE_EVENT_POINTER_SYMBOL: &str = "highlight-source-event-pointer";
pub const HIGHLIGHT_SOURCE_ADDRESS_POINTER_SYMBOL: &str = "highlight-source-address-pointer";
pub const HIGHLIGHT_ATTRIBUTION_SYMBOL: &str = "highlight-attribution";

pub type HighlightAttributionRole = String;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HighlightAttribution {
  pub pubkey: String,
  #[serde(default, skip_serializing_if = "Vec::is_empty")]
  pub relays: Vec<String>,
  pub role: HighlightAttributionRole,
}

pub fn get_highlight_text(event: &Event) -> &str {
  &event.content
}

pub fn get_highlight_source_event_pointer(event: &Event) -> Option<EventPointer> {
  let tag = event.tags.iter().find(|tag| is_e_tag(tag))?;
  get_event_pointer_from_e_tag(tag)
}

pub fn get_highlight_source_address_pointer(event: &Event) -> Option<AddressPointer> {
  let tag = event.tags.iter().find(|tag| is_a_tag(tag))?;
  get_address_pointer_from_a_tag(tag)
}

pub fn get_highlight_source_url(event: &Event) -> Option<&str> {
  value(event, "r")
}

pub fn get_highlight_attributions(event: &Event) -> Vec<HighlightAttribution> {
  named(&event.tags, "p")
    .filter_map(|tag| {
      let pointer = get_profile_pointer_from_p_tag(tag)?;
      Some(HighlightAttribution {
        pubkey: pointer.pubkey,
        relays: pointer.relays,
        role: part(tag, 3).unwrap_or("other").to_owned(),
      })
    })
    .collect()
}

pub fn get_highlight_context(event: &Event) -> Option<&str> {
  value(event, "context")
}

pub fn get_highlight_comment(event: &Event) -> Option<&str> {
  value(event, "comment")
}

pub fn has_highlight_source(event: &Event) -> bool {
  get_highlight_source_event_pointer(event).is_some()
    || get_highlight_source_address_pointer(event).is_some()
    || get_highlight_source_url(event).is_some_and(|url| !url.is_empty())
}

pub const SHARED_EVENT_SYMBOL: &str = "shared-event";
pub const SHARED_EVENT_POINTER_SYMBOL: &str = "shared-event-pointer";
pub const SHARED_ADDRESS_POINTER_SYMBOL: &str = "shared-address-pointer";

pub fn get_shared_event_pointer(event: &Event) -> Option<EventPointer> {
  let mut pointer = get_highlight_source_event_pointer(event)?;
  pointer.kind = value(event, "k").and_then(integer);
  Some(pointer)
}

pub fn get_shared_address_pointer(event: &Event) -> Option<AddressPointer> {
  get_highlight_source_address_pointer(event)
}

pub fn get_embeded_shared_event(event: &Event) -> Option<Event> {
  get_embedded_shared_event_with_verifier(event, &WrappedEventVerifier::default())
}

pub use get_embeded_shared_event as get_embedded_shared_event;
pub use get_embeded_shared_event as parse_shared_event;

pub fn get_embedded_shared_event_with_verifier(
  event: &Event,
  verifier: &WrappedEventVerifier,
) -> Option<Event> {
  let pointer = get_shared_event_pointer(event)?;
  let raw = serde_json::from_str(&event.content).ok()?;
  if !is_event(&raw) {
    return None;
  }
  serde_json::from_value(raw)
    .ok()
    .filter(|shared: &Event| shared.id == pointer.id && verifier.verify_wrapped_event(shared))
}

pub fn is_valid_share(event: &Event) -> bool {
  matches!(event.kind, 6 | 16) && get_shared_event_pointer(event).is_some()
}

pub const FAVORITE_EMOJI_PACKS_KIND: u64 = 10030;
pub const EMOJI_PACK_KIND: u64 = 30030;
pub const FAVORITE_EMOJI_PACKS_PUBLIC_SYMBOL: &str = "favorite-emojis-public";
pub const FAVORITE_EMOJI_PACKS_PUBLIC_POINTERS_SYMBOL: &str =
  "favorite-emoji-packs-public-pointers";
pub const FAVORITE_EMOJI_PACKS_HIDDEN_SYMBOL: &str = "favorite-emojis-hidden";
pub const FAVORITE_EMOJI_PACKS_HIDDEN_POINTERS_SYMBOL: &str =
  "favorite-emoji-packs-hidden-pointers";

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UnlockedFavoriteEmojiPacks {
  pub emojis: Vec<Emoji>,
  pub pack_pointers: Vec<AddressPointer>,
}

fn emoji_tags<'a>(tags: impl Iterator<Item = &'a Vec<String>>) -> Vec<Emoji> {
  tags
    .filter_map(|tag| {
      if tag.first()?.as_str() != "emoji" || part(tag, 2).is_none() {
        return None;
      }
      get_emoji_from_tags(std::slice::from_ref(tag), part(tag, 1)?)
    })
    .collect()
}

fn emoji_pack_pointers<'a>(tags: impl Iterator<Item = &'a Vec<String>>) -> Vec<AddressPointer> {
  tags
    .filter(|tag| is_a_tag(tag))
    .filter_map(|tag| get_address_pointer_from_a_tag(tag))
    .filter(|pointer| pointer.kind == EMOJI_PACK_KIND)
    .collect()
}

pub fn is_valid_favorite_emoji_packs(event: &Event) -> bool {
  event.kind == FAVORITE_EMOJI_PACKS_KIND
}

pub fn is_valid_emoji_pack(event: &Event) -> bool {
  event.kind == EMOJI_PACK_KIND && !get_replaceable_identifier(event).is_empty()
}

pub fn get_emoji_pack_name(event: &Event) -> Option<&str> {
  text(event, "title").or_else(|| value(event, "d"))
}

pub fn get_emoji_pack_description(event: &Event) -> Option<&str> {
  value(event, "description")
}

pub fn get_emoji_pack_emojis(event: &Event) -> Vec<Emoji> {
  emoji_tags(event.tags.iter())
}

pub fn get_favorite_emojis(event: &impl ListEvent, scope: ReadListTags) -> Vec<Emoji> {
  emoji_tags(list_tags(event, scope))
}

pub fn get_favorite_emoji_pack_pointers(
  event: &impl ListEvent,
  scope: ReadListTags,
) -> Vec<AddressPointer> {
  emoji_pack_pointers(list_tags(event, scope))
}

pub fn get_hidden_favorite_emojis(list: &CachedEvent) -> Option<Vec<Emoji>> {
  let tags = get_hidden_tags(list)?;
  Some(
    get_cached_value(list, FAVORITE_EMOJI_PACKS_HIDDEN_SYMBOL)
      .cloned()
      .unwrap_or_else(|| emoji_tags(tags.iter())),
  )
}

pub fn get_hidden_favorite_emoji_pack_pointers(list: &CachedEvent) -> Option<Vec<AddressPointer>> {
  let tags = get_hidden_tags(list)?;
  Some(
    get_cached_value(list, FAVORITE_EMOJI_PACKS_HIDDEN_POINTERS_SYMBOL)
      .cloned()
      .unwrap_or_else(|| emoji_pack_pointers(tags.iter())),
  )
}

pub fn is_hidden_favorite_emoji_packs_unlocked(list: &CachedEvent) -> bool {
  is_hidden_tags_unlocked(list)
}

pub async fn unlock_hidden_favorite_emoji_packs(
  list: &mut CachedEvent,
  signer: &dyn Signer,
) -> Result<UnlockedFavoriteEmojiPacks, ContentError> {
  let was_unlocked = is_hidden_tags_unlocked(list);
  if was_unlocked
    && let (Some(emojis), Some(pack_pointers)) = (
      get_cached_value::<Vec<Emoji>>(list, FAVORITE_EMOJI_PACKS_HIDDEN_SYMBOL),
      get_cached_value::<Vec<AddressPointer>>(list, FAVORITE_EMOJI_PACKS_HIDDEN_POINTERS_SYMBOL),
    )
  {
    return Ok(UnlockedFavoriteEmojiPacks {
      emojis: emojis.clone(),
      pack_pointers: pack_pointers.clone(),
    });
  }
  let tags = unlock_hidden_tags(list, signer).await?;
  let emojis = emoji_tags(tags.iter());
  let pack_pointers = emoji_pack_pointers(tags.iter());
  // Hidden derivatives disappear with the plaintext when the list is locked.
  set_cached_value(list, FAVORITE_EMOJI_PACKS_HIDDEN_SYMBOL, emojis.clone());
  set_cached_value(
    list,
    FAVORITE_EMOJI_PACKS_HIDDEN_POINTERS_SYMBOL,
    pack_pointers.clone(),
  );
  if !was_unlocked {
    notify_event_update(list);
  }
  Ok(UnlockedFavoriteEmojiPacks {
    emojis,
    pack_pointers,
  })
}

#[cfg(test)]
mod tests {
  use super::super::event;
  use super::*;
  use crate::{
    factory::EventTemplate,
    helpers::{get_cached_value, lock_hidden_tags, set_hidden_tags_cache, set_parent_event_store},
    signers::{PrivateKeySigner, ReadonlySigner},
  };
  use serde_json::json;
  use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
  };

  #[test]
  fn social_badge_definitions_require_an_identifier_and_choose_an_image() {
    let mut badge = event(
      30009,
      &[
        &["d", "bravery"],
        &["name", "Bravery"],
        &["name", "Ignored"],
        &["description", "Awarded for bravery"],
        &["image", ""],
        &["image", "https://example.com/image.png", "1024x1024"],
        &["thumb", ""],
        &["thumb", "https://example.com/thumb.png", "256x256"],
        &["thumb", "partial", "badx18px"],
        &["thumb", "unknown"],
      ],
    );
    assert!(is_valid_badge(&badge));
    assert_eq!(get_badge_identifier(&badge), Some("bravery"));
    assert_eq!(get_badge_name(&badge), Some("Bravery"));
    assert_eq!(get_badge_description(&badge), Some("Awarded for bravery"));
    let hero = get_badge_hero_image(&badge).unwrap();
    assert_eq!(hero.url, "https://example.com/image.png");
    assert_eq!((hero.width, hero.height), (Some(1024), Some(1024)));
    assert_eq!(get_badge_image(&badge), Some(hero));
    let thumbs = get_badge_thumbnails(&badge);
    assert_eq!(thumbs.len(), 3);
    assert_eq!(thumbs[0].height, Some(256));
    assert_eq!(
      serde_json::to_value(&thumbs[1]).unwrap(),
      json!({"url":"partial","height":18})
    );
    assert_eq!(
      serde_json::to_value(&thumbs[2]).unwrap(),
      json!({"url":"unknown"})
    );
    badge.tags.retain(|tag| tag[0] != "image");
    assert_eq!(get_badge_image(&badge).as_ref(), thumbs.first());
    badge.tags[0][1].clear();
    assert!(!is_valid_badge(&badge));
    assert_eq!(get_badge_identifier(&badge), None);
    assert_eq!(get_badge_name(&badge), None);
    assert_eq!(get_badge_description(&badge), None);
    assert!(get_badge_thumbnails(&badge).is_empty());
    assert!(get_badge_image(&badge).is_none());
    assert!(!is_valid_badge(&event(1, &[&["d", "test"]])));
  }

  #[test]
  fn social_awards_require_both_tags_and_ignore_malformed_recipients() {
    let a = "a".repeat(64);
    let b = "b".repeat(64);
    let c = "c".repeat(64);
    let address = format!("30009:{a}:bravery");
    let mut award = event(
      8,
      &[
        &["a"],
        &["a", &address, "wss://relay.example.com"],
        &["a", &address],
        &["p", &b],
        &["p", "bad"],
        &["p", &c, "wss://relay.example.com"],
      ],
    );
    assert!(is_valid_badge_award(&award));
    let definition = get_badge_award_pointer(&award).unwrap();
    assert_eq!(definition.kind, 30009);
    assert_eq!(definition.identifier, "bravery");
    assert_eq!(definition.pubkey, a);
    assert_eq!(definition.relays, ["wss://relay.example.com/"]);
    let recipients = get_badge_award_recipients(&award);
    assert_eq!(recipients.len(), 2);
    assert_eq!(recipients[0].pubkey, b);
    assert_eq!(recipients[1].pubkey, c);
    assert_eq!(recipients[1].relays, ["wss://relay.example.com/"]);
    award.tags[1][1] = "malformed".into();
    assert!(get_badge_award_pointer(&award).is_none());
    award.kind = 1;
    assert!(!is_valid_badge_award(&award));
    assert!(get_badge_award_recipients(&award).is_empty());
    assert!(get_badge_award_pointer(&award).is_none());
    assert!(!is_valid_badge_award(&event(8, &[&["p", &b]])));
    assert!(!is_valid_badge_award(&event(8, &[&["a", &address]])));
  }

  #[test]
  fn social_profile_badges_pair_only_adjacent_valid_references() {
    assert_eq!(PROFILE_BADGES_KIND, 10008);
    assert_eq!(LEGACY_PROFILE_BADGES_KIND, 30008);
    assert_eq!(LEGACY_PROFILE_BADGES_IDENTIFIER, "profile_badges");
    let issuer = "a".repeat(64);
    let courage = format!("30009:{issuer}:courage");
    let bravery = format!("30009:{issuer}:bravery");
    let first = "1".repeat(64);
    let second = "f".repeat(64);
    let mut profile = event(
      10008,
      &[
        &["a", &courage],
        &["t", "unrelated"],
        &["e", &second],
        &["a", "invalid"],
        &["e", &second],
        &["a", &bravery],
        &["e", "invalid"],
        &["e", &first],
        &["a", &courage],
        &["e", &first],
        &["a", &bravery],
        &["e", &second],
        &["a", &bravery],
      ],
    );
    assert!(is_valid_profile_badges(&profile));
    let slots = get_profile_badge_slots(&profile);
    assert_eq!(slots.len(), 2);
    assert_eq!(slots[0].badge.identifier, "courage");
    assert_eq!(slots[0].award.id, first);
    assert_eq!(slots[1].badge.identifier, "bravery");
    assert_eq!(slots[1].award.id, second);
    profile.kind = 30008;
    assert!(!is_valid_profile_badges(&profile));
    assert!(get_profile_badge_slots(&profile).is_empty());
    profile.tags.push(vec!["d".into(), "profile_badges".into()]);
    assert!(is_valid_profile_badges(&profile));
    assert_eq!(get_profile_badge_slots(&profile), slots);
    profile.kind = 1;
    assert!(!is_valid_profile_badges(&profile));
  }

  #[test]
  fn social_profile_badge_choice_uses_latest_and_prefers_first_on_ties() {
    let newer = event(PROFILE_BADGES_KIND, &[]);
    let mut older = event(
      LEGACY_PROFILE_BADGES_KIND,
      &[&["d", LEGACY_PROFILE_BADGES_IDENTIFIER]],
    );
    assert_eq!(
      compare_profile_badge_events(Some(&newer), Some(&older)),
      Some(&newer)
    );
    older.created_at -= 1;
    assert_eq!(
      compare_profile_badge_events(Some(&newer), Some(&older)),
      Some(&newer)
    );
    assert_eq!(
      compare_profile_badge_events(Some(&older), Some(&newer)),
      Some(&newer)
    );
    assert_eq!(
      compare_profile_badge_events(None, Some(&older)),
      Some(&older)
    );
    assert_eq!(
      compare_profile_badge_events(Some(&newer), None),
      Some(&newer)
    );
    assert_eq!(compare_profile_badge_events(None, None), None);
  }

  #[test]
  fn social_articles_parse_publication_times_and_distinguish_absent_titles() {
    let mut article = event(
      30023,
      &[
        &["title", ""],
        &["image", "cover"],
        &["summary", "summary"],
        &["published_at", "  +0x21junk"],
      ],
    );
    assert!(!is_valid_article(&article));
    article.content = "A story".into();
    assert!(is_valid_article(&article));
    assert_eq!(get_article_title(&article), Some(""));
    assert_eq!(get_article_image(&article), Some("cover"));
    assert_eq!(get_article_summary(&article), Some("summary"));
    assert_eq!(get_article_published(&article), 33);
    for (time, expected) in [
      ("123more", 123),
      ("0X10", 16),
      ("0", 0),
      ("bad", article.created_at),
      ("", article.created_at),
    ] {
      article.tags[3][1] = time.into();
      assert_eq!(get_article_published(&article), expected);
    }
    article.kind = 1;
    assert!(!is_valid_article(&article));
    article.kind = 30023;
    article.tags.clear();
    assert!(!is_valid_article(&article));
    assert_eq!(get_article_published(&article), article.created_at);
  }

  #[test]
  fn social_forum_threads_use_kind_eleven_with_an_optional_title() {
    assert_eq!(FORUM_THREAD_KIND, 11);
    let thread = event(11, &[&["title", "GM"]]);
    assert!(is_valid_forum_thread(&thread));
    assert_eq!(get_forum_thread_title(&thread), Some("GM"));
    assert!(!is_valid_forum_thread(&event(1, &[])));
    assert_eq!(get_forum_thread_title(&event(11, &[])), None);
  }

  #[test]
  fn social_code_snippets_keep_repeated_licenses_and_dependencies_in_order() {
    assert_eq!(CODE_SNIPPET_KIND, 1337);
    let mut snippet = event(
      1337,
      &[
        &["l", "rust"],
        &["name", "hello"],
        &["description", "A greeting"],
        &["runtime", "native"],
        &["extension", "rs"],
        &["repo", "30617:alice:hello"],
        &["license", "MIT"],
        &["license", "Apache"],
        &["license", ""],
        &["license", "MIT"],
        &["dep", ""],
        &["dep", "lib"],
        &["dep"],
      ],
    );
    assert!(!is_valid_code_snippet(&snippet));
    snippet.content = "fn main() {}".into();
    assert!(is_valid_code_snippet(&snippet));
    assert_eq!(get_code_snippet_language(&snippet), Some("rust"));
    assert_eq!(get_code_snippet_name(&snippet), Some("hello"));
    assert_eq!(get_code_snippet_description(&snippet), Some("A greeting"));
    assert_eq!(get_code_snippet_runtime(&snippet), Some("native"));
    assert_eq!(get_code_snippet_extension(&snippet), Some("rs"));
    assert_eq!(get_code_snippet_repo(&snippet), Some("30617:alice:hello"));
    assert_eq!(get_code_snippet_license(&snippet), ["MIT", "Apache", "MIT"]);
    assert_eq!(get_code_snippet_dependencies(&snippet), ["lib"]);
    snippet.kind = 1;
    assert!(!is_valid_code_snippet(&snippet));
  }

  #[test]
  fn social_channels_parse_required_metadata_and_keep_the_first_nonempty_reference() {
    assert_eq!(CHANNEL_METADATA_SYMBOL, "channel-metadata");
    let mut channel = event(40, &[]);
    assert_eq!(get_channel_pointer(&channel), None);
    for invalid in [
      "",
      "not-json",
      "{}",
      r#"{"name":"x","about":"a"}"#,
      r#"{"name":"x","about":"a","picture":"p","relays":"wss://one"}"#,
    ] {
      channel.content = invalid.into();
      assert_eq!(get_channel_metadata_content(&channel), None);
    }
    channel.content = json!({"name":"x","about":"a","picture":"p"}).to_string();
    let mut content = get_channel_metadata_content(&channel).unwrap();
    assert_eq!(content.name, "x");
    assert_eq!(content.about, "a");
    assert_eq!(content.picture, "p");
    assert!(content.relays.is_empty());
    content.relays.push("wss://channel.example.com".into());
    channel.content = serde_json::to_string(&content).unwrap();
    assert_eq!(get_channel_metadata_content(&channel), Some(content));
    let message = event(
      42,
      &[&["e", ""], &["e", "channel", "wss://hint"], &["e", "reply"]],
    );
    assert_eq!(
      get_channel_pointer(&message).unwrap(),
      EventPointer {
        id: "channel".into(),
        relays: vec!["wss://hint".into()],
        ..Default::default()
      }
    );
    let update = event(41, &[&["e", "channel"]]);
    assert_eq!(
      get_channel_pointer(&update),
      Some(EventPointer::from("channel"))
    );
  }

  #[test]
  fn social_highlights_keep_attribution_roles_and_accept_three_source_forms() {
    assert_eq!(
      HIGHLIGHT_SOURCE_EVENT_POINTER_SYMBOL,
      "highlight-source-event-pointer"
    );
    assert_eq!(
      HIGHLIGHT_SOURCE_ADDRESS_POINTER_SYMBOL,
      "highlight-source-address-pointer"
    );
    assert_eq!(HIGHLIGHT_ATTRIBUTION_SYMBOL, "highlight-attribution");
    let id = "a".repeat(64);
    let pk = "b".repeat(64);
    let mut highlight = event(
      9802,
      &[
        &["p", &pk, "wss://relay.example.com", "author"],
        &["p", &id],
        &["p", "bad"],
        &["p", &id, "", "editor"],
        &["r", ""],
        &["comment", "remark"],
        &["context", "surrounding text"],
      ],
    );
    highlight.content = "a quotation".into();
    assert_eq!(get_highlight_text(&highlight), "a quotation");
    assert_eq!(get_highlight_comment(&highlight), Some("remark"));
    assert_eq!(get_highlight_context(&highlight), Some("surrounding text"));
    assert!(!has_highlight_source(&highlight));
    assert_eq!(get_highlight_source_url(&highlight), Some(""));
    let attributions = get_highlight_attributions(&highlight);
    assert_eq!(
      serde_json::to_value(attributions).unwrap(),
      json!([
        {"pubkey":pk,"role":"author","relays":["wss://relay.example.com/"]},
        {"pubkey":id,"role":"other"},
        {"pubkey":id,"role":"editor"},
      ])
    );
    highlight.tags[4][1] = "https://example.com/essay".into();
    assert!(has_highlight_source(&highlight));
    assert_eq!(
      get_highlight_source_url(&highlight),
      Some("https://example.com/essay")
    );
    let address = event(9802, &[&["a", &format!("30023:{pk}:essay")]]);
    assert!(has_highlight_source(&address));
    assert_eq!(
      get_highlight_source_address_pointer(&address)
        .unwrap()
        .identifier,
      "essay"
    );
    let referenced = event(9802, &[&["e", &id], &["e", &pk]]);
    assert!(has_highlight_source(&referenced));
    assert_eq!(
      get_highlight_source_event_pointer(&referenced),
      Some(EventPointer::from(id))
    );
    assert!(!has_highlight_source(&event(
      9802,
      &[&["a", "invalid"], &["e", "invalid"]]
    )));
  }

  #[tokio::test]
  async fn social_reposts_only_embed_the_referenced_verified_event() {
    assert_eq!(SHARED_EVENT_SYMBOL, "shared-event");
    assert_eq!(SHARED_EVENT_POINTER_SYMBOL, "shared-event-pointer");
    assert_eq!(SHARED_ADDRESS_POINTER_SYMBOL, "shared-address-pointer");
    let signer = PrivateKeySigner::new();
    let post = signer
      .sign_event(EventTemplate {
        created_at: 1700000000,
        kind: 1,
        content: "Hello".into(),
        tags: vec![],
      })
      .await
      .unwrap();
    let mut share = event(
      16,
      &[
        &["e", &post.id, "wss://relay.example.com"],
        &["k", "123foo"],
        &["a", &format!("30023:{}:post", post.pubkey)],
      ],
    );
    assert!(is_valid_share(&share));
    assert_eq!(
      get_shared_address_pointer(&share).unwrap().identifier,
      "post"
    );
    assert_eq!(
      get_shared_event_pointer(&share),
      Some(EventPointer {
        id: post.id.clone(),
        kind: Some(123),
        author: None,
        relays: vec!["wss://relay.example.com/".into()],
      })
    );
    assert!(get_embeded_shared_event(&share).is_none());
    share.content = serde_json::to_string(&post).unwrap();
    assert_eq!(get_embeded_shared_event(&share).as_ref(), Some(&post));
    assert_eq!(get_embedded_shared_event(&share).as_ref(), Some(&post));
    assert_eq!(parse_shared_event(&share).as_ref(), Some(&post));
    let mut reject = WrappedEventVerifier::default();
    reject.set_verify_wrapped_event_method(|_| false);
    assert!(get_embedded_shared_event_with_verifier(&share, &reject).is_none());
    share.tags[0][1] = "0".repeat(64);
    assert!(get_embeded_shared_event(&share).is_none());
    share.tags[0][1] = post.id.clone();
    let mut altered = post;
    altered.content.push('!');
    share.content = serde_json::to_string(&altered).unwrap();
    assert!(get_embeded_shared_event(&share).is_none());
    share.content = "{}".into();
    assert!(get_embeded_shared_event(&share).is_none());
    share.kind = 1;
    assert!(!is_valid_share(&share));
    share.kind = 6;
    assert!(is_valid_share(&share));
    share.tags.truncate(1);
    assert_eq!(get_shared_event_pointer(&share).unwrap().kind, None);
    share.tags.clear();
    assert!(!is_valid_share(&share));
    assert_eq!(get_embeded_shared_event(&share), None);
    assert!(get_shared_address_pointer(&share).is_none());
  }

  #[test]
  fn social_emoji_packs_use_a_title_fallback_and_validate_individual_emoji_tags() {
    assert_eq!(EMOJI_PACK_KIND, 30030);
    let pk = "b".repeat(64);
    let address = format!("30030:{pk}:faces");
    let mut pack = event(
      30030,
      &[
        &[],
        &["d", "faces"],
        &["description", "Faces"],
        &["title", ""],
        &["emoji", "Smile", "https://images.example/smile", &address],
        &["emoji", "star", "https://images.example/star"],
        &["emoji", "", "x"],
        &["emoji", "sad", ""],
        &["emoji", ":wave:", "x"],
      ],
    );
    assert!(is_valid_emoji_pack(&pack));
    assert!(!is_valid_favorite_emoji_packs(&pack));
    assert_eq!(get_emoji_pack_name(&pack), Some("faces"));
    pack.tags[3][1] = "My Faces".into();
    assert_eq!(get_emoji_pack_name(&pack), Some("My Faces"));
    assert_eq!(get_emoji_pack_description(&pack), Some("Faces"));
    assert_eq!(
      serde_json::to_value(get_emoji_pack_emojis(&pack)).unwrap(),
      json!([{
        "shortcode":"Smile","url":"https://images.example/smile",
        "address":{"kind":30030,"pubkey":pk,"identifier":"faces"},
      }, {"shortcode":"star","url":"https://images.example/star"}])
    );
    pack.tags[1][1].clear();
    assert!(!is_valid_emoji_pack(&pack));
    assert!(!is_valid_emoji_pack(&event(30030, &[])));
    assert!(!is_valid_favorite_emoji_packs(&event(10003, &[])));
  }

  #[tokio::test]
  async fn social_favorites_unlock_private_emoji_tags_once_and_clear_derived_cache_on_lock() {
    use ReadListTags::{All, Hidden, Public};
    assert_eq!(FAVORITE_EMOJI_PACKS_KIND, 10030);
    assert_eq!(FAVORITE_EMOJI_PACKS_PUBLIC_SYMBOL, "favorite-emojis-public");
    assert_eq!(
      FAVORITE_EMOJI_PACKS_PUBLIC_POINTERS_SYMBOL,
      "favorite-emoji-packs-public-pointers"
    );
    assert_eq!(FAVORITE_EMOJI_PACKS_HIDDEN_SYMBOL, "favorite-emojis-hidden");
    assert_eq!(
      FAVORITE_EMOJI_PACKS_HIDDEN_POINTERS_SYMBOL,
      "favorite-emoji-packs-hidden-pointers"
    );
    let signer = PrivateKeySigner::new();
    let key = signer.public_key();
    let public = format!("30030:{key}:public");
    let private = format!("30030:{key}:private");
    let mut list = event(
      FAVORITE_EMOJI_PACKS_KIND,
      &[
        &["emoji", "cool", "https://images.example/cool", &public],
        &["a", &public],
        &["a", &format!("30009:{key}:badge")],
        &["a", "broken"],
      ],
    );
    list.pubkey = key.clone();
    let hidden = json!([
      ["emoji", "secret", "https://images.example/secret", private],
      ["a", private]
    ])
    .to_string();
    list.content = signer.nip44_encrypt(&key, &hidden).await.unwrap();
    assert!(is_valid_favorite_emoji_packs(&list));
    assert!(!is_valid_emoji_pack(&list));
    assert_eq!(get_favorite_emojis(&list, Public)[0].shortcode, "cool");
    let pointers = get_favorite_emoji_pack_pointers(&list, Public);
    assert_eq!(pointers.len(), 1);
    assert_eq!(pointers[0].identifier, "public");
    assert_eq!(
      get_favorite_emojis(&list, Public)[0].address.as_ref(),
      pointers.first()
    );
    let mut cached = CachedEvent::new(list);
    assert_eq!(get_hidden_favorite_emojis(&cached), None);
    assert_eq!(get_hidden_favorite_emoji_pack_pointers(&cached), None);
    assert!(!is_hidden_favorite_emoji_packs_unlocked(&cached));
    assert!(get_favorite_emojis(&cached, Hidden).is_empty());
    assert_eq!(get_favorite_emoji_pack_pointers(&cached, All), pointers);
    let reader = ReadonlySigner::new(&key).unwrap();
    assert!(
      unlock_hidden_favorite_emoji_packs(&mut cached, &reader)
        .await
        .is_err()
    );
    let notifications = Arc::new(AtomicUsize::new(0));
    let updated = notifications.clone();
    set_parent_event_store(&mut cached, move |_| {
      updated.fetch_add(1, Ordering::SeqCst);
    });
    let opened = unlock_hidden_favorite_emoji_packs(&mut cached, &signer)
      .await
      .unwrap();
    assert!(is_hidden_favorite_emoji_packs_unlocked(&cached));
    assert_eq!(opened.emojis[0].shortcode, "secret");
    assert_eq!(opened.pack_pointers[0].identifier, "private");
    assert_eq!(
      opened.emojis[0].address.as_ref(),
      opened.pack_pointers.first()
    );
    assert_eq!(
      get_hidden_favorite_emojis(&cached).as_ref(),
      Some(&opened.emojis)
    );
    assert_eq!(
      get_hidden_favorite_emoji_pack_pointers(&cached).as_ref(),
      Some(&opened.pack_pointers)
    );
    assert_eq!(
      get_cached_value(&cached, FAVORITE_EMOJI_PACKS_HIDDEN_SYMBOL),
      Some(&opened.emojis)
    );
    assert_eq!(
      get_cached_value(&cached, FAVORITE_EMOJI_PACKS_HIDDEN_POINTERS_SYMBOL),
      Some(&opened.pack_pointers)
    );
    let before = notifications.load(Ordering::SeqCst);
    assert!(before > 0);
    assert_eq!(
      unlock_hidden_favorite_emoji_packs(&mut cached, &reader)
        .await
        .unwrap(),
      opened
    );
    assert_eq!(notifications.load(Ordering::SeqCst), before);
    assert_eq!(get_favorite_emojis(&cached, Hidden), opened.emojis);
    assert_eq!(
      get_favorite_emoji_pack_pointers(&cached, Hidden),
      opened.pack_pointers
    );
    assert_eq!(
      get_favorite_emojis(&cached, All)
        .iter()
        .map(|emoji| emoji.shortcode.as_str())
        .collect::<Vec<_>>(),
      ["secret", "cool"]
    );
    assert_eq!(
      get_favorite_emoji_pack_pointers(&cached, All)
        .iter()
        .map(|pointer| pointer.identifier.as_str())
        .collect::<Vec<_>>(),
      ["private", "public"]
    );
    assert!(
      !serde_json::to_string(&cached)
        .unwrap()
        .contains("images.example/secret")
    );
    lock_hidden_tags(&mut cached);
    assert!(get_hidden_favorite_emojis(&cached).is_none());
    assert!(get_hidden_favorite_emoji_pack_pointers(&cached).is_none());
    assert!(!cached.cache().contains(FAVORITE_EMOJI_PACKS_HIDDEN_SYMBOL));
    assert!(
      !cached
        .cache()
        .contains(FAVORITE_EMOJI_PACKS_HIDDEN_POINTERS_SYMBOL)
    );
    set_hidden_tags_cache(&mut cached, vec![]).unwrap();
    assert_eq!(get_hidden_favorite_emojis(&cached), Some(vec![]));
    assert_eq!(
      get_hidden_favorite_emoji_pack_pointers(&cached),
      Some(vec![])
    );
  }

  #[tokio::test]
  async fn social_favorites_complete_partial_emoji_caches_and_drop_them_on_copy() {
    let signer = PrivateKeySigner::new();
    let key = signer.public_key();
    let address = format!("30030:{key}:greetings");
    let hidden = json!([
      ["emoji", "wave", "https://images.example/wave", &address],
      ["a", &address]
    ]);
    let mut list = event(10030, &[]);
    list.pubkey = key.clone();
    list.content = signer
      .nip44_encrypt(&key, &hidden.to_string())
      .await
      .unwrap();
    let mut cached = CachedEvent::new(list.clone());
    unlock_hidden_tags(&mut cached, &signer).await.unwrap();
    let emojis = get_hidden_favorite_emojis(&cached).unwrap();
    set_cached_value(&mut cached, FAVORITE_EMOJI_PACKS_HIDDEN_SYMBOL, emojis);
    assert!(
      !cached
        .cache()
        .contains(FAVORITE_EMOJI_PACKS_HIDDEN_POINTERS_SYMBOL)
    );
    let opened = unlock_hidden_favorite_emoji_packs(&mut cached, &signer)
      .await
      .unwrap();
    assert!(is_hidden_favorite_emoji_packs_unlocked(&cached));
    assert_eq!(opened.pack_pointers[0].identifier, "greetings");
    assert_eq!(opened.pack_pointers[0].pubkey, key);
    assert_eq!(opened.pack_pointers[0].kind, EMOJI_PACK_KIND);
    assert_eq!(
      opened.emojis[0].address.as_ref(),
      opened.pack_pointers.first()
    );
    assert_eq!(
      serde_json::to_value(&cached).unwrap(),
      serde_json::to_value(&list).unwrap()
    );
    let copy = CachedEvent::new(cached.as_ref().clone());
    for symbol in [
      FAVORITE_EMOJI_PACKS_HIDDEN_SYMBOL,
      FAVORITE_EMOJI_PACKS_HIDDEN_POINTERS_SYMBOL,
    ] {
      assert!(cached.cache().contains(symbol));
      assert!(!copy.cache().contains(symbol));
    }
  }

  #[test]
  fn social_known_event_types_reject_unrelated_kinds_at_the_wire_boundary() {
    fn check<T: serde::de::DeserializeOwned + std::ops::Deref<Target = Event>>(kind: u64) {
      let raw = event(kind, &[]);
      let typed: T = serde_json::from_value(serde_json::to_value(&raw).unwrap()).unwrap();
      assert_eq!(*typed, raw);
      assert!(serde_json::from_value::<T>(serde_json::to_value(event(1, &[])).unwrap()).is_err());
    }
    check::<ArticleEvent>(30023);
    check::<BadgeEvent>(30009);
    check::<BadgeAwardEvent>(8);
    check::<CodeSnippetEvent>(1337);
    check::<EmojiPackEvent>(30030);
    check::<FavoriteEmojisEvent>(10030);
    check::<ForumThreadEvent>(11);
    check::<LegacyProfileBadgesEvent>(30008);
    check::<ProfileBadgesEvent>(10008);
    check::<ShareEvent>(6);
    check::<ShareEvent>(16);
    for kind in [6, 16] {
      let typed = ShareEvent::try_from(event(kind, &[])).unwrap();
      assert_eq!(typed.kind, kind);
      assert_eq!(
        serde_json::to_value(typed).unwrap(),
        serde_json::to_value(event(kind, &[])).unwrap()
      );
    }
    assert!(ShareEvent::try_from(event(1, &[])).is_err());
  }
}
