use super::{ListEvent, first, is_sha256, named, part, text, value, values};
use crate::{
  Event, Filter,
  helpers::{
    AddressPointer, CachedEvent, ContentError, EventPointer, get_address_pointer_from_a_tag,
    get_event_pointer_from_e_tag, get_replaceable_address_from_pointer, get_replaceable_identifier,
    is_hex_key, parse_replaceable_address, unlock_hidden_tags,
  },
  signers::Signer,
};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

pub const NAPPLET_SNAPSHOT_KIND: u64 = 5129;
pub const NAPPLET_ROOT_KIND: u64 = 15129;
pub const NAPPLET_KIND: u64 = 35129;
pub const NAPPLET_KINDS: [u64; 3] = [NAPPLET_SNAPSHOT_KIND, NAPPLET_ROOT_KIND, NAPPLET_KIND];
pub const NAPPLET_ICON_TYPES: [&str; 3] = ["image/png", "image/jpeg", "image/webp"];
pub const NAPPLET_HANDLERS_KIND: u64 = 31129;
pub const NAPPLET_HANDLERS_PUBLIC_SYMBOL: &str = "napplet-handlers-public";
pub const NAPPLET_HANDLERS_HIDDEN_SYMBOL: &str = "napplet-handlers-hidden";

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NappletIntent {
  pub intent: String,
  pub params: Vec<String>,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NappletIcon {
  pub sha256: String,
  #[serde(rename = "type")]
  pub mime_type: String,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum NappletIconType {
  #[serde(rename = "image/png")]
  Png,
  #[serde(rename = "image/jpeg")]
  Jpeg,
  #[serde(rename = "image/webp")]
  Webp,
}
impl NappletIconType {
  pub fn parse(mime_type: &str) -> Option<Self> {
    match mime_type {
      "image/png" => Some(Self::Png),
      "image/jpeg" => Some(Self::Jpeg),
      "image/webp" => Some(Self::Webp),
      _ => None,
    }
  }
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NappletConvention {
  pub archetype: String,
  pub intent: String,
}

pub fn is_napplet_icon_type(mime_type: &str) -> bool {
  NappletIconType::parse(mime_type).is_some()
}
pub fn is_napplet_snapshot(e: &Event) -> bool {
  e.kind == NAPPLET_SNAPSHOT_KIND
}
pub fn is_root_napplet(e: &Event) -> bool {
  e.kind == NAPPLET_ROOT_KIND
}
pub fn is_named_napplet(e: &Event) -> bool {
  e.kind == NAPPLET_KIND
}
pub fn is_valid_napplet(e: &Event) -> bool {
  if !NAPPLET_KINDS.contains(&e.kind) || e.content.trim().is_empty() {
    return false;
  }
  if named(&e.tags, "x").count() != 1 || !get_napplet_artifact_hash(e).is_some_and(is_sha256) {
    return false;
  }
  let n = named(&e.tags, "d").count();
  if is_named_napplet(e) {
    n == 1 && get_napplet_identifier(e).is_some()
  } else {
    n == 0
  }
}
pub fn is_valid_napplet_snapshot(e: &Event) -> bool {
  is_napplet_snapshot(e) && is_valid_napplet(e)
}
pub fn is_valid_named_napplet(e: &Event) -> bool {
  is_named_napplet(e) && is_valid_napplet(e)
}
pub fn is_valid_root_napplet(e: &Event) -> bool {
  is_root_napplet(e) && is_valid_napplet(e)
}
pub fn get_napplet_identifier(e: &Event) -> Option<&str> {
  text(e, "d").filter(|_| is_named_napplet(e))
}
pub fn get_napplet_artifact_hash(e: &Event) -> Option<&str> {
  value(e, "x")
}
pub fn get_napplet_description(e: &Event) -> &str {
  &e.content
}
pub fn get_napplet_title(e: &Event) -> Option<&str> {
  text(e, "title")
}
pub fn get_napplet_source(e: &Event) -> Option<&str> {
  text(e, "source")
}
pub fn get_napplet_servers(e: &Event) -> Vec<String> {
  values(e, "server")
}
pub fn get_napplet_archetypes(e: &Event) -> Vec<String> {
  values(e, "z")
}
pub fn get_napplet_required_domains(e: &Event) -> Vec<String> {
  values(e, "R")
}
pub fn get_napplet_optional_domains(e: &Event) -> Vec<String> {
  values(e, "O")
}
pub fn get_napplet_intents(e: &Event) -> Vec<NappletIntent> {
  named(&e.tags, "i")
    .filter_map(|t| {
      Some(NappletIntent {
        intent: part(t, 1)?.to_owned(),
        params: t[2..].iter().filter(|s| !s.is_empty()).cloned().collect(),
      })
    })
    .collect()
}
pub fn get_napplet_icon(e: &Event) -> Option<NappletIcon> {
  let tag = first(&e.tags, "icon")?;
  let sha256 = part(tag, 1).filter(|s| is_sha256(s))?;
  let mime_type = part(tag, 2).filter(|s| is_napplet_icon_type(s))?;
  Some(NappletIcon {
    sha256: sha256.into(),
    mime_type: mime_type.into(),
  })
}
fn lineage(e: &Event, name: &str) -> Option<AddressPointer> {
  if !is_napplet_snapshot(e) {
    return None;
  }
  named(&e.tags, name)
    .find(|t| part(t, 1).is_some())
    .and_then(get_address_pointer_from_a_tag)
}
pub fn get_napplet_parent_pointer(e: &Event) -> Option<AddressPointer> {
  lineage(e, "a")
}
pub fn get_napplet_root_pointer(e: &Event) -> Option<AddressPointer> {
  lineage(e, "A")
}

pub fn parse_napplet_convention(identity: &str) -> Option<NappletConvention> {
  if identity.contains(['?', '#', '\r', '\n']) {
    return None;
  }
  let (archetype, intent) = identity.strip_prefix("napplet:")?.split_once('/')?;
  if archetype.is_empty() || intent.is_empty() {
    return None;
  }
  Some(NappletConvention {
    archetype: archetype.to_owned(),
    intent: intent.to_owned(),
  })
}
pub fn create_napplet_convention(archetype: &str, intent: &str) -> Option<String> {
  let identity = format!("napplet:{archetype}/{intent}");
  (parse_napplet_convention(&identity)?.archetype == archetype).then_some(identity)
}
pub fn napplet_supports_convention(e: &Event, identity: &str) -> bool {
  parse_napplet_convention(identity)
    .is_some_and(|c| e.has_tag_value("z", &c.archetype) && e.has_tag_value("i", identity))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", content = "pointer", rename_all = "lowercase")]
pub enum NappletHandlerRef {
  Address(AddressPointer),
  Snapshot(EventPointer),
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NappletHandlerEntries {
  pub handlers: Vec<NappletHandlerRef>,
  pub intents: IndexMap<String, Vec<NappletHandlerRef>>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NappletHandlerCandidate {
  pub r#ref: NappletHandlerRef,
  pub hidden: bool,
  pub intent: bool,
}

pub fn is_valid_napplet_handlers(e: &Event) -> bool {
  e.kind == NAPPLET_HANDLERS_KIND && !get_napplet_handlers_archetype(e).is_empty()
}
pub fn get_napplet_handlers_archetype(e: &Event) -> &str {
  get_replaceable_identifier(e)
}
pub fn get_napplet_handlers_filter(archetype: &str, authors: Option<Vec<String>>) -> Filter {
  Filter {
    kinds: Some(vec![NAPPLET_HANDLERS_KIND]),
    authors,
    tags: HashMap::from([("#d".into(), vec![archetype.into()])]),
    ..Default::default()
  }
}
pub fn is_napplet_handler_address(pointer: &AddressPointer) -> bool {
  match pointer.kind {
    NAPPLET_KIND => !pointer.identifier.is_empty(),
    NAPPLET_ROOT_KIND => pointer.identifier.is_empty(),
    _ => false,
  }
}
pub fn get_napplet_handler_ref_key(reference: &NappletHandlerRef) -> String {
  match reference {
    NappletHandlerRef::Address(p) => get_replaceable_address_from_pointer(p),
    NappletHandlerRef::Snapshot(p) => p.id.clone(),
  }
}
pub fn is_same_napplet_handler_ref(a: &NappletHandlerRef, b: &NappletHandlerRef) -> bool {
  get_napplet_handler_ref_key(a) == get_napplet_handler_ref_key(b)
}
pub fn parse_napplet_handler_ref(value: &str) -> Option<NappletHandlerRef> {
  if is_hex_key(value) {
    return Some(NappletHandlerRef::Snapshot(EventPointer {
      id: value.to_ascii_lowercase(),
      kind: Some(NAPPLET_SNAPSHOT_KIND),
      ..Default::default()
    }));
  }
  parse_replaceable_address(value, false)
    .filter(is_napplet_handler_address)
    .map(NappletHandlerRef::Address)
}

fn handler(tag: &[String]) -> Option<NappletHandlerRef> {
  match part(tag, 0)? {
    "a" => get_address_pointer_from_a_tag(tag)
      .filter(is_napplet_handler_address)
      .map(NappletHandlerRef::Address),
    "e" => {
      let mut p = get_event_pointer_from_e_tag(tag)?;
      p.kind = Some(NAPPLET_SNAPSHOT_KIND);
      p.author = tag.get(3).filter(|s| is_hex_key(s)).cloned();
      Some(NappletHandlerRef::Snapshot(p))
    }
    _ => None,
  }
}

pub fn parse_napplet_handler_tags(
  tags: &[Vec<String>],
  archetype: &str,
  hint_tags: &[Vec<String>],
) -> NappletHandlerEntries {
  let mut hints = IndexMap::new();
  for p in tags.iter().filter_map(|tag| handler(tag)) {
    hints.entry(get_napplet_handler_ref_key(&p)).or_insert(p);
  }
  let handlers = hints.values().cloned().collect();
  // Public references supply missing hints but never become hidden handlers.
  for p in hint_tags.iter().filter_map(|tag| handler(tag)) {
    hints.entry(get_napplet_handler_ref_key(&p)).or_insert(p);
  }
  let mut intents = IndexMap::<String, Vec<NappletHandlerRef>>::new();
  let mut seen = HashSet::new();
  for tag in named(tags, "i") {
    let (Some(identity), Some(target)) = (part(tag, 1), part(tag, 2)) else {
      continue;
    };
    if !parse_napplet_convention(identity).is_some_and(|c| c.archetype == archetype) {
      continue;
    }
    let Some(p) = parse_napplet_handler_ref(target) else {
      continue;
    };
    let key = get_napplet_handler_ref_key(&p);
    if seen.insert((identity, key.clone())) {
      intents
        .entry(identity.into())
        .or_default()
        .push(hints.get(&key).cloned().unwrap_or(p));
    }
  }
  NappletHandlerEntries { handlers, intents }
}
pub fn get_public_napplet_handlers(e: &Event) -> NappletHandlerEntries {
  parse_napplet_handler_tags(&e.tags, get_napplet_handlers_archetype(e), &[])
}
pub fn get_hidden_napplet_handlers(e: &impl ListEvent) -> Option<NappletHandlerEntries> {
  let event = e.as_event();
  Some(parse_napplet_handler_tags(
    e.hidden_tags()?,
    get_napplet_handlers_archetype(event),
    &event.tags,
  ))
}
pub fn is_hidden_napplet_handlers_unlocked(e: &CachedEvent) -> bool {
  e.hidden_tags().is_some()
}
pub async fn unlock_hidden_napplet_handlers(
  e: &mut CachedEvent,
  signer: &dyn Signer,
) -> Result<NappletHandlerEntries, ContentError> {
  unlock_hidden_tags(e, signer).await?;
  e.get_hidden_napplet_handlers()
    .cloned()
    .ok_or(ContentError::Malformed)
}
pub fn get_napplet_handler_candidates(
  e: &impl ListEvent,
  identity: &str,
) -> Vec<NappletHandlerCandidate> {
  let public = get_public_napplet_handlers(e.as_event());
  let private = get_hidden_napplet_handlers(e).unwrap_or_default();
  let mut seen = HashSet::new();
  let mut candidates = Vec::new();
  for (items, hidden, intent) in [
    (private.intents.get(identity), true, true),
    (public.intents.get(identity), false, true),
    (Some(&private.handlers), true, false),
    (Some(&public.handlers), false, false),
  ] {
    for p in items.into_iter().flatten() {
      if seen.insert(get_napplet_handler_ref_key(p)) {
        candidates.push(NappletHandlerCandidate {
          r#ref: p.clone(),
          hidden,
          intent,
        });
      }
    }
  }
  candidates
}

#[cfg(test)]
mod tests {
  use super::super::event;
  use super::*;
  use crate::signers::PrivateKeySigner;
  const HASH: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
  const EDIT: &str = "napplet:profile/edit";
  fn manifest(kind: u64, tags: &[&[&str]]) -> Event {
    let mut e = event(kind, tags);
    e.content = "A feed viewer".into();
    e
  }

  #[test]
  fn napplet_kinds_require_one_hash_description_and_correct_identifier_count() {
    assert_eq!(NAPPLET_KINDS, [5129, 15129, 35129]);
    let named = manifest(NAPPLET_KIND, &[&["x", HASH], &["d", "viewer"]]);
    let root = manifest(NAPPLET_ROOT_KIND, &[&["x", HASH]]);
    let snapshot = manifest(NAPPLET_SNAPSHOT_KIND, &[&["x", HASH]]);
    assert!(is_named_napplet(&named));
    assert!(!is_named_napplet(&root));
    assert!(is_root_napplet(&root));
    assert!(is_napplet_snapshot(&snapshot));
    assert!(is_valid_named_napplet(&named));
    assert!(is_valid_root_napplet(&root));
    assert!(is_valid_napplet_snapshot(&snapshot));
    assert!(!is_valid_named_napplet(&root));
    assert!(!is_valid_root_napplet(&named));
    assert!(!is_valid_napplet_snapshot(&named));
    assert!(!is_valid_napplet(&manifest(1, &[&["x", HASH]])));
    assert!(!is_valid_napplet(&event(
      NAPPLET_ROOT_KIND,
      &[&["x", HASH]]
    )));
    for tags in [
      &[][..],
      &[&["x", HASH][..], &["x", HASH]],
      &[&["x", "a"]],
      &[&["x", HASH], &["d", "other"]],
    ] {
      assert!(!is_valid_napplet(&manifest(NAPPLET_ROOT_KIND, tags)));
    }
    assert!(!is_valid_napplet(&manifest(NAPPLET_KIND, &[&["x", HASH]])));
    assert!(!is_valid_napplet(&manifest(
      NAPPLET_KIND,
      &[&["x", HASH], &["d", "x"], &["d", "y"]]
    )));
  }

  #[test]
  fn napplet_manifest_extracts_fields_and_supports_only_declared_conventions() {
    for (mime, kind) in NAPPLET_ICON_TYPES.into_iter().zip([
      NappletIconType::Png,
      NappletIconType::Jpeg,
      NappletIconType::Webp,
    ]) {
      assert_eq!(NappletIconType::parse(mime), Some(kind));
      assert!(is_napplet_icon_type(mime));
      assert_eq!(serde_json::to_value(kind).unwrap(), mime);
    }
    let parent = format!("35129:{HASH}:my-napplet");
    let root = format!("15129:{HASH}:");
    let mut e = manifest(
      NAPPLET_KIND,
      &[
        &["x", HASH],
        &["d", "my-napplet"],
        &["z", "profile"],
        &["i", EDIT, "filters", "", "relays"],
        &["i", "napplet:profile/open"],
        &["R", "relay"],
        &["O", "theme"],
        &["icon", HASH, "image/png"],
        &["server", "https://cdn.io"],
        &["title", "My Napplet"],
        &["source", "src"],
        &["a", &parent, "wss://relay.io/"],
        &["A", &root],
      ],
    );
    assert_eq!(get_napplet_identifier(&e), Some("my-napplet"));
    assert_eq!(get_napplet_artifact_hash(&e), Some(HASH));
    assert_eq!(get_napplet_description(&e), "A feed viewer");
    assert_eq!(get_napplet_title(&e), Some("My Napplet"));
    assert_eq!(get_napplet_source(&e), Some("src"));
    assert_eq!(get_napplet_servers(&e), ["https://cdn.io"]);
    assert_eq!(get_napplet_archetypes(&e), ["profile"]);
    assert_eq!(get_napplet_required_domains(&e), ["relay"]);
    assert_eq!(get_napplet_optional_domains(&e), ["theme"]);
    assert_eq!(get_napplet_icon(&e).unwrap().mime_type, "image/png");
    assert_eq!(get_napplet_intents(&e)[0].params, ["filters", "relays"]);
    assert!(get_napplet_intents(&e)[1].params.is_empty());
    assert!(get_napplet_parent_pointer(&e).is_none());
    assert!(get_napplet_root_pointer(&e).is_none());
    e.kind = NAPPLET_SNAPSHOT_KIND;
    assert_eq!(
      get_napplet_parent_pointer(&e).unwrap().identifier,
      "my-napplet"
    );
    assert_eq!(
      get_napplet_root_pointer(&e).unwrap().kind,
      NAPPLET_ROOT_KIND
    );
    for tag in [
      ["icon", "bad", "image/jpeg"],
      ["icon", HASH, "image/svg+xml"],
    ] {
      assert!(get_napplet_icon(&event(1, &[&tag])).is_none());
    }
    assert_eq!(
      create_napplet_convention("profile", "edit").as_deref(),
      Some(EDIT)
    );
    assert_eq!(create_napplet_convention("a/b", "edit"), None);
    assert_eq!(create_napplet_convention("profile", "edit?x=1"), None);
    for identity in [
      "napplet:profile/edit?x=1",
      "napplet:profile/edit#top",
      "web:profile/edit",
      "napplet:profile/",
      "napplet:profile",
    ] {
      assert!(parse_napplet_convention(identity).is_none());
    }
    assert!(napplet_supports_convention(&e, EDIT));
    assert!(!napplet_supports_convention(&e, "napplet:profile/missing"));
  }

  #[tokio::test]
  async fn handler_preferences_prioritize_private_intents_and_deduplicate_hints() {
    assert_eq!(NAPPLET_HANDLERS_KIND, 31129);
    let editor = format!("35129:{HASH}:editor");
    let viewer = format!("35129:{HASH}:viewer");
    let root = format!("15129:{HASH}:");
    let snapshot = "5".repeat(64);
    let pinned = "6".repeat(64);
    let signer = PrivateKeySigner::new();
    let mut e = event(
      NAPPLET_HANDLERS_KIND,
      &[
        &["d", "profile"],
        &["a", &viewer, "wss://relay.io"],
        &["a", &root],
        &["a", &viewer],
        &["i", EDIT, &editor],
        &["i", EDIT, &editor],
        &["i", EDIT, "bad"],
        &["i", "napplet:feed/edit", &viewer],
        &["i", EDIT],
        &["e", "not-an-id"],
        &["i", "napplet:profile/view", &viewer],
      ],
    );
    assert!(is_valid_napplet_handlers(&e));
    assert!(!is_valid_napplet_handlers(&event(
      NAPPLET_HANDLERS_KIND,
      &[]
    )));
    assert_eq!(get_napplet_handlers_archetype(&e), "profile");
    let filter = get_napplet_handlers_filter("profile", Some(vec![e.pubkey.clone()]));
    assert_eq!(filter.tags["#d"], ["profile"]);
    assert_eq!(filter.kinds, Some(vec![NAPPLET_HANDLERS_KIND]));
    assert_eq!(filter.authors, Some(vec![e.pubkey.clone()]));
    let entries = get_public_napplet_handlers(&e);
    assert_eq!(parse_napplet_handler_tags(&e.tags, "profile", &[]), entries);
    assert_eq!(get_napplet_handler_ref_key(&entries.handlers[0]), viewer);
    assert!(is_napplet_handler_address(&AddressPointer {
      kind: NAPPLET_ROOT_KIND,
      pubkey: HASH.into(),
      ..Default::default()
    }));
    assert_eq!(entries.handlers.len(), 2);
    assert_eq!(entries.intents[EDIT].len(), 1);
    assert_eq!(
      entries.intents["napplet:profile/view"][0],
      entries.handlers[0]
    );
    assert!(is_same_napplet_handler_ref(
      &entries.handlers[0],
      &parse_napplet_handler_ref(&viewer).unwrap()
    ));
    assert!(!is_same_napplet_handler_ref(
      &entries.handlers[0],
      &parse_napplet_handler_ref(&editor).unwrap()
    ));
    for id in [
      format!("35129:{HASH}:"),
      format!("15129:{HASH}:named"),
      format!("30023:{HASH}:article"),
    ] {
      assert!(parse_napplet_handler_ref(&id).is_none());
    }
    assert_eq!(get_napplet_handler_candidates(&e, EDIT).len(), 3);
    let hidden = event(
      1,
      &[
        &["e", &pinned, "", HASH],
        &["a", &viewer],
        &["i", EDIT, &snapshot],
      ],
    )
    .tags;
    e.pubkey = signer.public_key();
    e.content = signer
      .nip44_encrypt(&e.pubkey, &serde_json::to_string(&hidden).unwrap())
      .await
      .unwrap();
    let mut cached = CachedEvent::new(e);
    assert!(
      get_napplet_handler_candidates(&cached, EDIT)
        .iter()
        .all(|c| !c.hidden)
    );
    assert_eq!(get_hidden_napplet_handlers(&cached), None);
    assert!(!is_hidden_napplet_handlers_unlocked(&cached));
    let unlocked = unlock_hidden_napplet_handlers(&mut cached, &signer)
      .await
      .unwrap();
    assert!(is_hidden_napplet_handlers_unlocked(&cached));
    assert!(
      matches!(&unlocked.handlers[0],NappletHandlerRef::Snapshot(p) if p.author.as_deref()==Some(HASH))
    );
    let result = get_napplet_handler_candidates(&cached, EDIT)
      .iter()
      .map(|c| (get_napplet_handler_ref_key(&c.r#ref), c.hidden, c.intent))
      .collect::<Vec<_>>();
    assert_eq!(
      result,
      [
        (snapshot, true, true),
        (editor, false, true),
        (pinned, true, false),
        (viewer, true, false),
        (root, false, false)
      ]
    );
  }

  #[test]
  fn missing_napplet_icons_and_incomplete_intent_tags_are_ignored() {
    let draft = manifest(NAPPLET_KIND, &[&["i"], &["i", ""]]);
    assert!(get_napplet_intents(&draft).is_empty());
    assert_eq!(get_napplet_icon(&draft), None);
    assert_eq!(create_napplet_convention("", "view"), None);
    assert!(
      parse_napplet_handler_tags(&[vec![]], "reader", &[])
        .handlers
        .is_empty()
    );
  }
}
