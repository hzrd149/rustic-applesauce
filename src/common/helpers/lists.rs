use super::{get_nip10_references, named, part, text};
use crate::{
  Event,
  helpers::{
    AddressPointer, CachedEvent, ContentError, EventPointer, ProfilePointer,
    get_address_pointer_from_a_tag, get_event_pointer_from_e_tag, get_hidden_tags,
    get_profile_pointer_from_p_tag, get_replaceable_address, get_replaceable_address_from_pointer,
    is_addressable_kind, merge_address_pointers, merge_event_pointers, merge_relay_sets,
    unlock_hidden_tags,
  },
  signers::Signer,
};
use indexmap::IndexMap;
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::HashSet;

pub const LIST_PROFILE_POINTERS_SYMBOL: &str = "list-profile-pointers";
pub const LIST_EVENT_POINTERS_SYMBOL: &str = "list-event-pointers";
pub const LIST_ADDRESS_POINTERS_SYMBOL: &str = "list-address-pointers";
pub const LIST_RELAYS_SYMBOL: &str = "list-relays";
pub const BOOKMARK_PUBLIC_SYMBOL: &str = "bookmark-public";
pub const BOOKMARK_HIDDEN_SYMBOL: &str = "bookmark-hidden";
pub const MUTE_PUBLIC_SYMBOL: &str = "mute-public";
pub const MUTE_HIDDEN_SYMBOL: &str = "mute-hidden";
pub const FAVORITE_RELAYS_KIND: u64 = 10012;
pub const LOOKUP_RELAY_LIST_KIND: u64 = 10086;

pub fn is_valid_favorite_relays_list(e: &Event) -> bool {
  e.kind == FAVORITE_RELAYS_KIND
}
pub fn is_valid_lookup_relay_list(e: &Event) -> bool {
  e.kind == LOOKUP_RELAY_LIST_KIND
}
pub fn is_valid_search_relays_list(e: &Event) -> bool {
  e.kind == 10007
}
pub fn is_valid_blocked_relays_list(e: &Event) -> bool {
  e.kind == 10006
}
pub fn is_valid_direct_message_relays_list(e: &Event) -> bool {
  e.kind == 10050
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ReadListTags {
  #[default]
  Public,
  Hidden,
  All,
}

pub trait ListEvent {
  fn as_event(&self) -> &Event;
  fn cached_event(&self) -> Option<&CachedEvent> {
    None
  }
  fn hidden_tags(&self) -> Option<&[Vec<String>]> {
    None
  }
}
impl ListEvent for Event {
  fn as_event(&self) -> &Event {
    self
  }
}
impl ListEvent for CachedEvent {
  fn cached_event(&self) -> Option<&CachedEvent> {
    Some(self)
  }
  fn as_event(&self) -> &Event {
    self
  }
  fn hidden_tags(&self) -> Option<&[Vec<String>]> {
    get_hidden_tags(self)
  }
}

pub fn is_valid_list(event: &Event) -> bool {
  (10000..20000).contains(&event.kind)
    || (is_addressable_kind(event.kind) && text(event, "d").is_some())
}

pub(super) fn list_tags(
  event: &impl ListEvent,
  scope: ReadListTags,
) -> impl Iterator<Item = &Vec<String>> {
  let hidden = if scope == ReadListTags::Public {
    &[][..]
  } else {
    event.hidden_tags().unwrap_or_default()
  };
  let public = if scope == ReadListTags::Hidden {
    &[][..]
  } else {
    &event.as_event().tags[..]
  };
  hidden.iter().chain(public)
}

pub fn get_list_tags(event: &impl ListEvent, scope: ReadListTags) -> Vec<Vec<String>> {
  list_tags(event, scope).cloned().collect()
}

pub trait ListKey {
  fn list_key(&self) -> Cow<'_, str>;
}
impl ListKey for str {
  fn list_key(&self) -> Cow<'_, str> {
    Cow::Borrowed(self)
  }
}
impl ListKey for String {
  fn list_key(&self) -> Cow<'_, str> {
    Cow::Borrowed(self)
  }
}
impl ListKey for EventPointer {
  fn list_key(&self) -> Cow<'_, str> {
    Cow::Borrowed(&self.id)
  }
}
impl ListKey for ProfilePointer {
  fn list_key(&self) -> Cow<'_, str> {
    Cow::Borrowed(&self.pubkey)
  }
}
impl ListKey for AddressPointer {
  fn list_key(&self) -> Cow<'_, str> {
    Cow::Owned(get_replaceable_address_from_pointer(self))
  }
}

fn list_contains(list: &impl ListEvent, scope: ReadListTags, name: &str, key: &str) -> bool {
  list_tags(list, scope)
    .any(|tag| part(tag, 0) == Some(name) && tag.get(1).is_some_and(|s| s == key))
}

pub fn is_event_pointer_in_list(
  list: &impl ListEvent,
  key: &(impl ListKey + ?Sized),
  scope: ReadListTags,
) -> bool {
  list_contains(list, scope, "e", &key.list_key())
}
pub fn is_address_pointer_in_list(
  list: &impl ListEvent,
  key: &(impl ListKey + ?Sized),
  scope: ReadListTags,
) -> bool {
  list_contains(list, scope, "a", &key.list_key())
}
pub fn is_profile_pointer_in_list(
  list: &impl ListEvent,
  key: &(impl ListKey + ?Sized),
  scope: ReadListTags,
) -> bool {
  list_contains(list, scope, "p", &key.list_key())
}
pub fn is_event_in_list(list: &Event, event: &Event) -> bool {
  get_replaceable_address(event).is_some_and(|a| list.has_tag_value("a", &a))
    || list.has_tag_value("e", &event.id)
}

pub fn get_event_pointers_from_list(
  list: &impl ListEvent,
  scope: ReadListTags,
) -> Vec<EventPointer> {
  list_tags(list, scope)
    .filter(|tag| part(tag, 0) == Some("e"))
    .filter_map(|t| get_event_pointer_from_e_tag(t))
    .collect()
}
pub fn get_address_pointers_from_list(
  list: &impl ListEvent,
  scope: ReadListTags,
) -> Vec<AddressPointer> {
  list_tags(list, scope)
    .filter(|tag| part(tag, 0) == Some("a"))
    .filter_map(|t| get_address_pointer_from_a_tag(t))
    .collect()
}
pub fn get_profile_pointers_from_list(
  list: &impl ListEvent,
  scope: ReadListTags,
) -> Vec<ProfilePointer> {
  list_tags(list, scope)
    .filter(|tag| part(tag, 0) == Some("p"))
    .filter_map(|t| get_profile_pointer_from_p_tag(t))
    .collect()
}
pub fn get_relays_from_list(list: &impl ListEvent, scope: ReadListTags) -> Vec<String> {
  merge_relay_sets(
    list_tags(list, scope)
      .filter(|tag| part(tag, 0) == Some("relay"))
      .filter_map(|t| part(t, 1)),
  )
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum BookmarkPointer {
  Event(EventPointer),
  Address(AddressPointer),
}

pub fn is_valid_bookmark_list(e: &Event) -> bool {
  e.kind == 10003
}
pub fn is_valid_bookmark_set(e: &Event) -> bool {
  e.kind == 30003
}
pub fn parse_bookmark_tags(tags: &[Vec<String>]) -> Vec<BookmarkPointer> {
  tags
    .iter()
    .filter_map(|t| match part(t, 0)? {
      "e" => get_event_pointer_from_e_tag(t).map(BookmarkPointer::Event),
      "a" => get_address_pointer_from_a_tag(t)
        .filter(|p| p.kind == 30023)
        .map(BookmarkPointer::Address),
      _ => None,
    })
    .collect()
}

pub fn merge_bookmarks<'a>(
  bookmarks: impl IntoIterator<Item = &'a BookmarkPointer>,
) -> Vec<BookmarkPointer> {
  let mut notes = IndexMap::<String, EventPointer>::new();
  let mut articles = IndexMap::<(u64, String, String), AddressPointer>::new();
  for bookmark in bookmarks {
    match bookmark {
      BookmarkPointer::Event(p) => {
        notes
          .entry(p.id.clone())
          .and_modify(|previous| {
            *previous = merge_event_pointers(previous, p).expect("same event id");
          })
          .or_insert_with(|| p.clone());
      }
      BookmarkPointer::Address(p) => {
        articles
          .entry((p.kind, p.pubkey.clone(), p.identifier.clone()))
          .and_modify(|previous| {
            *previous = merge_address_pointers(previous, p).expect("same address");
          })
          .or_insert_with(|| p.clone());
      }
    }
  }
  notes
    .into_values()
    .map(BookmarkPointer::Event)
    .chain(articles.into_values().map(BookmarkPointer::Address))
    .collect()
}

pub fn get_bookmarks(e: &Event) -> Vec<BookmarkPointer> {
  parse_bookmark_tags(&e.tags)
}
pub fn get_hidden_bookmarks(e: &CachedEvent) -> Option<Vec<BookmarkPointer>> {
  get_hidden_tags(e).map(parse_bookmark_tags)
}
pub fn is_hidden_bookmarks_unlocked(e: &CachedEvent) -> bool {
  get_hidden_tags(e).is_some()
}
pub async fn unlock_hidden_bookmarks(
  e: &mut CachedEvent,
  signer: &dyn Signer,
) -> Result<Vec<BookmarkPointer>, ContentError> {
  unlock_hidden_tags(e, signer).await?;
  e.get_hidden_bookmarks()
    .cloned()
    .ok_or(ContentError::Malformed)
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MutedThings {
  pub pubkeys: HashSet<String>,
  pub threads: HashSet<String>,
  pub hashtags: HashSet<String>,
  pub words: HashSet<String>,
}

pub fn is_valid_mute_list(e: &Event) -> bool {
  e.kind == 10000
}
pub fn parse_muted_tags(tags: &[Vec<String>]) -> MutedThings {
  let mut m = MutedThings::default();
  for t in tags {
    let [name, v, ..] = t.as_slice() else {
      continue;
    };
    match name.as_str() {
      "p" => {
        m.pubkeys.insert(v.clone());
      }
      "e" => {
        m.threads.insert(v.clone());
      }
      "t" => {
        m.hashtags.insert(v.to_lowercase());
      }
      "word" if !v.is_empty() => {
        m.words.insert(v.to_lowercase());
      }
      _ => {}
    }
  }
  m
}

pub fn merge_mutes<'a>(items: impl IntoIterator<Item = &'a MutedThings>) -> MutedThings {
  let mut result = MutedThings::default();
  for muted in items {
    result.pubkeys.extend(muted.pubkeys.iter().cloned());
    result.threads.extend(muted.threads.iter().cloned());
    result.hashtags.extend(muted.hashtags.iter().cloned());
    result.words.extend(muted.words.iter().cloned());
  }
  result
}

pub fn get_public_muted_things(e: &Event) -> MutedThings {
  parse_muted_tags(&e.tags)
}
pub fn get_hidden_muted_things(e: &CachedEvent) -> Option<MutedThings> {
  get_hidden_tags(e).map(parse_muted_tags)
}
pub fn is_hidden_mutes_unlocked(e: &CachedEvent) -> bool {
  get_hidden_tags(e).is_some()
}
pub fn get_muted_things(e: &impl ListEvent) -> MutedThings {
  let public = get_public_muted_things(e.as_event());
  if let Some(hidden) = e.hidden_tags() {
    merge_mutes([&parse_muted_tags(hidden), &public])
  } else {
    public
  }
}
pub async fn unlock_hidden_mutes(
  e: &mut CachedEvent,
  signer: &dyn Signer,
) -> Result<MutedThings, ContentError> {
  unlock_hidden_tags(e, signer).await?;
  e.get_hidden_muted_things()
    .cloned()
    .ok_or(ContentError::Malformed)
}

pub fn create_muted_words_reg_exp(words: &[String]) -> Result<Regex, regex::Error> {
  let escaped = words
    .iter()
    .map(|w| regex::escape(w))
    .collect::<Vec<_>>()
    .join("|");
  // Rust regex has no lookaround. Consume the delimiter on either side for is_match.
  Regex::new(&format!(
    r"(?i)(?:^|[^\pL\pM\pN_])({escaped})(?:$|[^\pL\pM\pN_])"
  ))
}

pub fn match_mutes(mutes: &MutedThings, e: &Event) -> bool {
  if mutes.pubkeys.contains(&e.pubkey)
    || named(&e.tags, "t").any(|t| t.get(1).is_some_and(|s| mutes.hashtags.contains(s)))
  {
    return true;
  }
  if !mutes.threads.is_empty()
    && e.kind == 1
    && get_nip10_references(e)
      .root
      .and_then(|r| r.e)
      .is_some_and(|p| mutes.threads.contains(&p.id))
  {
    return true;
  }
  !mutes.words.is_empty()
    && create_muted_words_reg_exp(&mutes.words.iter().cloned().collect::<Vec<_>>())
      .is_ok_and(|re| re.is_match(&e.content))
}

#[cfg(test)]
mod tests {
  use super::super::event;
  use super::ReadListTags::*;
  use super::*;
  use crate::helpers::{lock_hidden_tags, set_hidden_tags_cache};
  use crate::signers::PrivateKeySigner;
  const KEY: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
  const OTHER: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

  #[test]
  fn list_views_separate_hidden_and_public_tags_through_lock_cycles() {
    assert_eq!(ReadListTags::default(), Public);
    let coordinate = format!("30023:{KEY}:article");
    let public = event(
      10003,
      &[
        &["e", KEY],
        &["p", OTHER],
        &["a", &coordinate],
        &["relay", "wss://public.io"],
      ],
    );
    let hidden = event(
      1,
      &[
        &["e", OTHER],
        &["p", KEY],
        &["a", &format!("30023:{KEY}:secret")],
        &["relay", "wss://hidden.io"],
        &["relay", "wss://public.io"],
      ],
    );
    let mut list = CachedEvent::new(public);
    assert_eq!(get_list_tags(&list, Public), list.tags);
    assert_eq!(get_list_tags(&list, All), list.tags);
    assert!(get_event_pointers_from_list(&list, Hidden).is_empty());
    assert!(get_address_pointers_from_list(&list, Hidden).is_empty());
    assert!(get_profile_pointers_from_list(&list, Hidden).is_empty());
    assert!(get_relays_from_list(&list, Hidden).is_empty());
    assert!(is_event_pointer_in_list(&list, KEY, Public));
    let mut pointer = EventPointer::from(KEY);
    pointer.relays.push("wss://unrelated.test/".into());
    assert!(is_event_pointer_in_list(&list, &pointer, Public));
    assert!(!is_event_pointer_in_list(&list, OTHER, All));
    set_hidden_tags_cache(&mut list, hidden.tags).unwrap();
    let ids = get_event_pointers_from_list(&list, All);
    assert_eq!(ids[0].id, OTHER);
    assert_eq!(ids[1].id, KEY);
    assert_eq!(
      get_address_pointers_from_list(&list, All)[0].identifier,
      "secret"
    );
    assert_eq!(get_profile_pointers_from_list(&list, All)[0].pubkey, KEY);
    assert_eq!(
      get_relays_from_list(&list, All),
      ["wss://hidden.io/", "wss://public.io/"]
    );
    assert!(is_event_pointer_in_list(&list, &ids[0], Hidden));
    assert!(!is_event_pointer_in_list(&list, OTHER, Public));
    assert!(is_profile_pointer_in_list(
      &list,
      &ProfilePointer::from(KEY),
      All
    ));
    assert!(is_address_pointer_in_list(&list, &coordinate, All));
    assert!(is_address_pointer_in_list(
      &list,
      &get_address_pointers_from_list(&list, Public)[0],
      Public
    ));
    lock_hidden_tags(&mut list);
    assert!(!is_event_pointer_in_list(&list, OTHER, All));
    assert_eq!(get_relays_from_list(&list, All), ["wss://public.io/"]);
    let mut article = event(30023, &[&["d", "article"]]);
    article.pubkey = KEY.into();
    article.id = OTHER.into();
    assert!(is_event_in_list(&list, &article));
    assert!(is_event_in_list(&list, &event(1, &[])));
  }

  #[tokio::test]
  async fn bookmarks_merge_hints_by_id_and_address_and_keep_private_tags_separate() {
    let signer = PrivateKeySigner::new();
    let address = format!("30023:{KEY}:article");
    let mut e = event(
      10003,
      &[
        &["a", &address, "wss://a.io"],
        &["e", KEY, "wss://a.io"],
        &["a", &format!("30000:{OTHER}:list")],
        &["p", KEY],
      ],
    );
    let hidden = event(
      1,
      &[
        &["e", KEY, "wss://b.io"],
        &["a", &address, "wss://b.io"],
        &["e", OTHER],
      ],
    )
    .tags;
    e.pubkey = signer.public_key();
    e.content = signer
      .nip04_encrypt(&e.pubkey, &serde_json::to_string(&hidden).unwrap())
      .await
      .unwrap();
    let mut list = CachedEvent::new(e);
    assert!(is_valid_bookmark_list(&list));
    assert!(is_valid_bookmark_set(&event(30003, &[])));
    let public = get_bookmarks(&list);
    assert_eq!(public.len(), 2);
    assert_eq!(parse_bookmark_tags(&list.tags), public);
    assert!(parse_bookmark_tags(&[vec![], vec!["e".into()]]).is_empty());
    assert!(!is_hidden_bookmarks_unlocked(&list));
    assert_eq!(get_hidden_bookmarks(&list), None);
    let unlocked = unlock_hidden_bookmarks(&mut list, &signer).await.unwrap();
    assert!(is_hidden_bookmarks_unlocked(&list));
    assert_eq!(get_hidden_bookmarks(&list), Some(unlocked.clone()));
    let merged = merge_bookmarks(public.iter().chain(&unlocked));
    assert_eq!(merged.len(), 3);
    assert!(
      matches!(&merged[0],BookmarkPointer::Event(p) if p.relays==["wss://a.io/","wss://b.io/"])
    );
    assert!(matches!(&merged[2],BookmarkPointer::Address(p) if p.relays.len()==2));
    assert!(merge_bookmarks([]).is_empty());
    let optional = [None, Some(public.as_slice()), None];
    assert_eq!(
      merge_bookmarks(optional.into_iter().flatten().flatten()),
      merge_bookmarks(&public)
    );
    assert_eq!(
      merge_bookmarks(public.iter().chain(&unlocked).chain(&public)),
      merged
    );
  }

  #[test]
  fn relay_and_list_validators_distinguish_addressable_kinds() {
    assert_eq!(FAVORITE_RELAYS_KIND, 10012);
    assert_eq!(LOOKUP_RELAY_LIST_KIND, 10086);
    assert!(is_valid_list(&event(10006, &[])));
    assert!(is_valid_list(&event(30003, &[&["d", "x"]])));
    assert!(!is_valid_list(&event(30003, &[])));
    assert!(!is_valid_list(&event(3, &[])));
    assert!(is_valid_favorite_relays_list(&event(10012, &[])));
    assert!(is_valid_lookup_relay_list(&event(10086, &[])));
    assert!(is_valid_search_relays_list(&event(10007, &[])));
    assert!(is_valid_blocked_relays_list(&event(10006, &[])));
    assert!(is_valid_direct_message_relays_list(&event(10050, &[])));
  }

  #[tokio::test]
  async fn mute_lists_match_hidden_words_threads_authors_and_hashtags() {
    let signer = PrivateKeySigner::new();
    let mut mute = event(
      10000,
      &[
        &["p", KEY],
        &["e", "root"],
        &["t", "Nostr"],
        &["word", "GM"],
        &["word", ""],
        &["ignored"],
      ],
    );
    assert!(is_valid_mute_list(&mute));
    let public = get_muted_things(&mute);
    assert_eq!(get_public_muted_things(&mute), public);
    assert_eq!(parse_muted_tags(&mute.tags), public);
    mute.pubkey = signer.public_key();
    mute.content = signer
      .nip04_encrypt(&mute.pubkey, r#"[["word","GN"],["t","private"]]"#)
      .await
      .unwrap();
    let mut cached = CachedEvent::new(mute);
    assert!(!is_hidden_mutes_unlocked(&cached));
    assert_eq!(get_hidden_muted_things(&cached), None);
    assert_eq!(get_muted_things(&cached), public);
    let hidden = unlock_hidden_mutes(&mut cached, &signer).await.unwrap();
    assert_eq!(get_hidden_muted_things(&cached), Some(hidden.clone()));
    assert!(is_hidden_mutes_unlocked(&cached));
    let mut all = get_muted_things(&cached);
    assert_eq!(all, merge_mutes([&public, &hidden]));
    assert_eq!(all.words, HashSet::from(["gm".into(), "gn".into()]));
    assert!(match_mutes(&all, &event(1, &[&["e", "root", "", "root"]])));
    assert!(match_mutes(&all, &event(1, &[&["t", "nostr"]])));
    let mut note = event(1, &[]);
    assert!(!match_mutes(&all, &note));
    note.content = "hello GM!".into();
    assert!(match_mutes(&all, &note));
    all.words.remove("gm");
    all.words.insert("replacement".into());
    assert!(!match_mutes(&all, &note));
    all.words.insert("gm".into());
    assert!(match_mutes(&all, &note));
    note.content = "GMing".into();
    assert!(!match_mutes(&all, &note));
    note.pubkey = KEY.into();
    assert!(match_mutes(&all, &note));
  }

  #[test]
  fn muted_word_boundaries_cover_unicode_combining_marks_and_punctuation() {
    let words = ["spam", "привет", "γειά", "café", "🍆", "c++", "猫", "a"].map(String::from);
    let re = create_muted_words_reg_exp(&words).unwrap();
    let muted = MutedThings {
      words: words.into_iter().collect(),
      ..Default::default()
    };
    let mut note = event(1, &[]);
    for phrase in [
      "this is spam",
      "привет всем",
      "γειά σου",
      "I love café",
      "look 🍆",
      "I like c++ a lot",
      "猫 です",
      "(ПРИВЕТ!)",
      "c++",
    ] {
      assert!(re.is_match(phrase), "{phrase}");
      note.content = phrase.into();
      assert!(match_mutes(&muted, &note), "{phrase}");
    }
    for phrase in [
      "spammer",
      "猫が好き",
      "éspam",
      "spamé",
      "_spam",
      "spam_foo",
      "1spam",
      "spam١",
      "a\u{301}",
      "\u{301}a",
      "I like ccc",
    ] {
      assert!(!re.is_match(phrase), "{phrase}");
      note.content = phrase.into();
      assert!(!match_mutes(&muted, &note), "{phrase}");
    }
  }
}
