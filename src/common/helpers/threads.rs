use super::{first, named, part, text};
use crate::Event;
use crate::helpers::{
  AddressPointer, EventPointer, create_replaceable_address, get_address_pointer_from_a_tag,
  get_event_pointer_from_e_tag, get_profile_pointer_from_p_tag, is_addressable_kind,
  is_safe_relay_url, merge_relay_sets, parse_unsigned_integer_prefix, serialize_url,
};
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::sync::LazyLock;

pub const COMMENT_KIND: u64 = 1111;
pub const NIP10_THREAD_REFS_SYMBOL: &str = "nip10-thread-refs";
pub const COMMENT_ROOT_POINTER_SYMBOL: &str = "comment-root-pointer";
pub const COMMENT_REPLY_POINTER_SYMBOL: &str = "comment-reply-pointer";
pub const REACTION_EVENT_POINTER_SYMBOL: &str = "reaction-event-pointer";
pub const REACTION_ADDRESS_POINTER_SYMBOL: &str = "reaction-address-pointer";

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadReferences {
  #[serde(skip_serializing_if = "Option::is_none")]
  pub root: Option<ThreadReference>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub reply: Option<ThreadReference>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadReference {
  #[serde(skip_serializing_if = "Option::is_none")]
  pub e: Option<EventPointer>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub a: Option<AddressPointer>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ThreadTags<'a> {
  pub root: Option<ThreadTag<'a>>,
  pub reply: Option<ThreadTag<'a>>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ThreadTag<'a> {
  pub e: Option<&'a [String]>,
  pub a: Option<&'a [String]>,
}

fn relay_hint(tag: &[String]) -> Option<String> {
  part(tag, 2)
    .filter(|s| is_safe_relay_url(s))
    .map(str::to_owned)
}

pub fn get_event_pointer_from_thread_tag(tag: &[String]) -> Option<EventPointer> {
  let id = part(tag, 1)?.to_owned();
  let author =
    if part(tag, 0) == Some("e") && matches!(part(tag, 3), Some("root" | "reply" | "mention")) {
      tag.get(4).filter(|s| s.len() == 64).cloned()
    } else {
      None
    };
  Some(EventPointer {
    id,
    author,
    relays: relay_hint(tag).into_iter().collect(),
    kind: None,
  })
}

pub fn interpret_thread_tags(tags: &[Vec<String>]) -> ThreadTags<'_> {
  let mut root = ThreadTag::default();
  let mut reply = ThreadTag::default();
  let mut legacy_first = None;
  let mut legacy_last = None;
  for tag in tags {
    if part(tag, 1).is_none() {
      continue;
    }
    let tag = tag.as_slice();
    match (part(tag, 0), part(tag, 3)) {
      (Some("e"), Some("root")) => {
        root.e.get_or_insert(tag);
      }
      (Some("e"), Some("reply")) => {
        reply.e.get_or_insert(tag);
      }
      (Some("a"), Some("root")) => {
        root.a.get_or_insert(tag);
      }
      (Some("a"), Some("reply")) => {
        reply.a.get_or_insert(tag);
      }
      (Some("e"), None) => {
        legacy_first.get_or_insert(tag);
        legacy_last = Some(tag);
      }
      _ => {}
    }
  }
  // The positional convention applies only in the absence of both marked event tags.
  root.e = root.e.or(reply.e);
  reply.e = reply.e.or(root.e).or(legacy_last);
  root.e = root.e.or(legacy_first);
  root.a = root.a.or(reply.a);
  reply.a = reply.a.or(root.a);
  ThreadTags {
    root: (root.e.is_some() || root.a.is_some()).then_some(root),
    reply: (reply.e.is_some() || reply.a.is_some()).then_some(reply),
  }
}

pub fn get_nip10_references(event: &Event) -> ThreadReferences {
  let refs = interpret_thread_tags(&event.tags);
  let pointer = |t: ThreadTag<'_>| ThreadReference {
    e: t.e.and_then(get_event_pointer_from_thread_tag),
    a: t.a.and_then(get_address_pointer_from_a_tag),
  };
  ThreadReferences {
    root: refs.root.map(pointer),
    reply: refs.reply.map(pointer),
  }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExternalPointer {
  pub kind: String,
  pub identifier: String,
}

pub type CommentExternalPointer = ExternalPointer;
pub type ParseResult = ExternalPointer;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExternalIdentifiers<'a> {
  Web(&'a str),
  Hashtag(&'a str),
  Geohash(&'a str),
  Iso3166(&'a str),
  Isbn(&'a str),
  Podcast(&'a str),
  PodcastItem(&'a str),
  PodcastPublisher(&'a str),
  Isan(&'a str),
  Doi(&'a str),
  Transaction { chain: &'a str, identifier: &'a str },
  Address { chain: &'a str, identifier: &'a str },
}
impl ExternalPointer {
  pub fn typed_identifier(&self) -> Option<ExternalIdentifiers<'_>> {
    use ExternalIdentifiers::*;
    let identifier = self.identifier.as_str();
    Some(match self.kind.as_str() {
      "web" => Web(identifier),
      "#" => Hashtag(identifier),
      "geo" => Geohash(identifier),
      "iso3166" => Iso3166(identifier),
      "isbn" => Isbn(identifier),
      "podcast:guid" => Podcast(identifier),
      "podcast:item:guid" => PodcastItem(identifier),
      "podcast:publisher:guid" => PodcastPublisher(identifier),
      "isan" => Isan(identifier),
      "doi" => Doi(identifier),
      other => match other.split_once(':')? {
        (chain, "tx") => Transaction { chain, identifier },
        (chain, "address") => Address { chain, identifier },
        _ => return None,
      },
    })
  }
}

pub fn parse_external_pointer(identifier: &str) -> Option<ParseResult> {
  static BLOCKCHAIN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^([a-z0-9]+):(?:[0-9]+:)?(tx|address):.+$").expect("NIP-73 chain pattern")
  });
  let kind = if identifier.starts_with('#') {
    "#".to_owned()
  } else if let Some(prefix) = [
    "geo:",
    "iso3166:",
    "isbn:",
    "podcast:guid:",
    "podcast:item:guid:",
    "podcast:publisher:guid:",
    "isan:",
    "doi:",
  ]
  .into_iter()
  .find(|p| identifier.starts_with(p))
  {
    prefix.trim_end_matches(':').to_owned()
  } else if let Some(captures) = BLOCKCHAIN.captures(identifier) {
    format!("{}:{}", &captures[1], &captures[2])
  } else {
    let mut url = serialize_url(identifier).ok()?;
    if let Some(fragment) = url.find('#') {
      url.truncate(fragment);
    }
    // Node escapes the last space of an opaque path before a query or
    // fragment. Removing the fragment through Url::set_fragment would trim it.
    let end = url.find('?').unwrap_or(url.len());
    if url[..end].ends_with(' ') {
      url.replace_range(end - 1..end, "%20");
    }
    return Some(ExternalPointer {
      kind: "web".into(),
      identifier: url,
    });
  };
  Some(ExternalPointer {
    kind,
    identifier: identifier.to_owned(),
  })
}

pub fn is_valid_external_pointer(identifier: &str) -> bool {
  parse_external_pointer(identifier).is_some()
}
pub fn get_external_pointer_from_tag(tag: &[String]) -> Option<ExternalPointer> {
  parse_external_pointer(part(tag, 1)?)
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommentEventPointer {
  pub id: String,
  pub kind: u64,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub pubkey: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub relay: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommentAddressPointer {
  #[serde(skip_serializing_if = "Option::is_none")]
  pub id: Option<String>,
  pub kind: u64,
  pub pubkey: String,
  pub identifier: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub relay: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum CommentPointer {
  Event(CommentEventPointer),
  Address(CommentAddressPointer),
  External(ExternalPointer),
}

pub fn get_comment_event_pointer(tags: &[Vec<String>], root: bool) -> Option<CommentEventPointer> {
  let e = first(tags, if root { "E" } else { "e" })?;
  let kind = parse_unsigned_integer_prefix(part(first(tags, if root { "K" } else { "k" })?, 1)?)?;
  // Lowercase p tags may be mentions of unrelated users.
  let fallback = if root {
    first(tags, "P").and_then(|p| part(p, 1))
  } else {
    None
  };
  Some(CommentEventPointer {
    id: part(e, 1)?.to_owned(),
    kind,
    pubkey: part(e, 3).or(fallback).map(str::to_owned),
    relay: relay_hint(e),
  })
}

pub fn get_comment_address_pointer(
  tags: &[Vec<String>],
  root: bool,
) -> Option<CommentAddressPointer> {
  let a = get_address_pointer_from_a_tag(first(tags, if root { "A" } else { "a" })?)?;
  let e = first(tags, if root { "E" } else { "e" });
  let kind = part(first(tags, if root { "K" } else { "k" })?, 1)?;
  Some(CommentAddressPointer {
    id: e.and_then(|t| t.get(1)).cloned(),
    kind: if a.kind == 0 {
      parse_unsigned_integer_prefix(kind)?
    } else {
      a.kind
    },
    pubkey: a.pubkey,
    identifier: a.identifier,
    relay: a
      .relays
      .into_iter()
      .next()
      .or_else(|| e.and_then(relay_hint)),
  })
}
pub fn get_comment_external_pointer(tags: &[Vec<String>], root: bool) -> Option<ExternalPointer> {
  get_external_pointer_from_tag(first(tags, if root { "I" } else { "i" })?)
}
fn comment_pointer(event: &Event, root: bool) -> Option<CommentPointer> {
  if event.kind != COMMENT_KIND {
    return None;
  }
  get_comment_address_pointer(&event.tags, root)
    .map(CommentPointer::Address)
    .or_else(|| get_comment_event_pointer(&event.tags, root).map(CommentPointer::Event))
    .or_else(|| get_comment_external_pointer(&event.tags, root).map(CommentPointer::External))
}

pub fn get_comment_root_pointer(event: &Event) -> Option<CommentPointer> {
  comment_pointer(event, true)
}
pub fn get_comment_reply_pointer(event: &Event) -> Option<CommentPointer> {
  comment_pointer(event, false)
}
pub fn is_comment_address_pointer(p: &CommentPointer) -> bool {
  matches!(p, CommentPointer::Address(_))
}
pub fn is_comment_event_pointer(p: &CommentPointer) -> bool {
  matches!(p, CommentPointer::Event(_))
}
pub fn is_comment_external_pointer(p: &CommentPointer) -> bool {
  matches!(p, CommentPointer::External(_))
}
pub fn is_valid_comment(event: &Event) -> bool {
  get_comment_root_pointer(event).is_some() && get_comment_reply_pointer(event).is_some()
}

pub fn create_comment_tags_from_comment_pointer(
  pointer: &CommentPointer,
  root: bool,
) -> Vec<Vec<String>> {
  let [a, e, k, p, i] = if root {
    ["A", "E", "K", "P", "I"]
  } else {
    ["a", "e", "k", "p", "i"]
  };
  let mut tags = Vec::new();
  let (id, kind, author, relay) = match pointer {
    CommentPointer::External(ptr) => {
      return vec![
        vec![i.into(), ptr.identifier.clone()],
        vec![k.into(), ptr.kind.clone()],
      ];
    }
    CommentPointer::Event(ptr) => (
      Some(&ptr.id),
      ptr.kind,
      ptr.pubkey.as_ref(),
      ptr.relay.as_ref(),
    ),
    CommentPointer::Address(ptr) => {
      let mut tag = vec![
        a.into(),
        create_replaceable_address(ptr.kind, &ptr.pubkey, Some(&ptr.identifier)),
      ];
      tag.extend(ptr.relay.iter().filter(|s| !s.is_empty()).cloned());
      tags.push(tag);
      (
        ptr.id.as_ref(),
        ptr.kind,
        Some(&ptr.pubkey),
        ptr.relay.as_ref(),
      )
    }
  };
  let author = author.filter(|s| !s.is_empty());
  if let Some(id) = id {
    let mut tag = vec![e.into(), id.clone()];
    if author.is_some() || relay.is_some_and(|s| !s.is_empty()) {
      tag.push(relay.cloned().unwrap_or_default());
    }
    tag.extend(author.cloned());
    tags.push(tag);
  }
  tags.push(vec![k.into(), kind.to_string()]);
  if let Some(pk) = author {
    tags.push(vec![p.into(), pk.clone()]);
  }
  tags
}

#[derive(thiserror::Error, Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommentError {
  #[error("Missing parent identifier")]
  MissingIdentifier,
  #[error("Missing root comment pointer")]
  MissingRoot,
}

pub fn create_comment_tags_for_event(
  parent: &Event,
  relay_hint: Option<&str>,
) -> Result<Vec<Vec<String>>, CommentError> {
  let relay = relay_hint.map(str::to_owned);
  let pointer = if is_addressable_kind(parent.kind) {
    CommentPointer::Address(CommentAddressPointer {
      kind: parent.kind,
      pubkey: parent.pubkey.clone(),
      relay,
      id: Some(parent.id.clone()),
      identifier: text(parent, "d")
        .ok_or(CommentError::MissingIdentifier)?
        .to_owned(),
    })
  } else {
    CommentPointer::Event(CommentEventPointer {
      id: parent.id.clone(),
      kind: parent.kind,
      pubkey: Some(parent.pubkey.clone()),
      relay,
    })
  };
  let root = if parent.kind == COMMENT_KIND {
    get_comment_root_pointer(parent).ok_or(CommentError::MissingRoot)?
  } else {
    pointer.clone()
  };
  let mut tags = create_comment_tags_from_comment_pointer(&root, true);
  tags.extend(create_comment_tags_from_comment_pointer(&pointer, false));
  Ok(tags)
}

fn first_pointer<'a>(event: &'a Event, name: &'a str) -> Option<&'a [String]> {
  named(&event.tags, name).find(|tag| tag.len() >= 2)
}

pub fn get_reaction_event_pointer(event: &Event) -> Option<EventPointer> {
  let mut pointer = get_event_pointer_from_e_tag(first_pointer(event, "e")?)?;
  pointer.kind = text(event, "k").and_then(|k| k.parse().ok());
  if pointer.author.is_none()
    && let Some(p) = first_pointer(event, "p").and_then(get_profile_pointer_from_p_tag)
  {
    pointer.author = Some(p.pubkey);
    pointer.relays = merge_relay_sets(p.relays.into_iter().chain(pointer.relays));
  }
  Some(pointer)
}

pub fn get_reaction_address_pointer(event: &Event) -> Option<AddressPointer> {
  let mut pointer = get_address_pointer_from_a_tag(first_pointer(event, "a")?)?;
  if let Some(p) = first_pointer(event, "p").and_then(get_profile_pointer_from_p_tag)
    && pointer.pubkey == p.pubkey
  {
    pointer.relays = merge_relay_sets(p.relays.into_iter().chain(pointer.relays));
  }
  Some(pointer)
}

#[cfg(test)]
mod tests {
  use super::super::event;
  use super::*;

  #[test]
  fn nip10_prefers_first_markers_and_treats_positions_as_fallback() {
    let ignored = event(
      1,
      &[
        &[],
        &["e"],
        &["a", ""],
        &["p", "pubkey"],
        &["e", "mention", "", "mention"],
        &["e", "unknown", "", "other"],
        &["a", "unmarked"],
      ],
    );
    assert_eq!(interpret_thread_tags(&ignored.tags), ThreadTags::default());
    let a = "f".repeat(64);
    let addr = format!("30023:{a}:article");
    let e = event(
      1,
      &[
        &[],
        &["e", "", "", "root"],
        &["e", "legacy"],
        &["e", "top", "wss://relay.io", "root", &a],
        &["e", "parent", "", "reply"],
        &["a", "invalid", "", "root"],
        &["a", &addr, "", "reply"],
        &["e", "ignored", "", "root"],
        &["a", "ignored", "", "reply"],
      ],
    );
    let raw = interpret_thread_tags(&e.tags);
    let root = raw.root.unwrap();
    assert_eq!(root.e.unwrap()[1], "top");
    assert_eq!(root.a.unwrap()[1], "invalid");
    assert_eq!(raw.reply.unwrap().a.unwrap()[1], addr);
    let refs = get_nip10_references(&e);
    let top = refs.root.unwrap();
    assert_eq!(top.a, None);
    let pointer = top.e.unwrap();
    assert_eq!(pointer.author.as_deref(), Some(a.as_str()));
    assert_eq!(pointer.relays, ["wss://relay.io"]);
    let parent = refs.reply.unwrap();
    assert_eq!(parent.e.unwrap().id, "parent");
    assert_eq!(parent.a.unwrap().identifier, "article");
    for marker in ["root", "reply"] {
      let e = event(
        1,
        &[&["e", "first"], &["e", "mid", "", marker], &["e", "last"]],
      );
      let refs = interpret_thread_tags(&e.tags);
      assert_eq!(refs.root, refs.reply);
      assert_eq!(refs.root.unwrap().e.unwrap()[1], "mid");
    }
    let e = event(
      1,
      &[
        &["e", "mention", "", "mention"],
        &["a", &addr, "", "root"],
        &["e", "first"],
        &["e", "last", "", ""],
      ],
    );
    let refs = get_nip10_references(&e);
    let (root, reply) = (refs.root.unwrap(), refs.reply.unwrap());
    assert_eq!(root.e.unwrap().id, "first");
    assert_eq!(reply.e.unwrap().id, "last");
    assert_eq!(root.a, reply.a);
    let e = event(1, &[&["e", "single"]]);
    let refs = interpret_thread_tags(&e.tags);
    assert_eq!(refs.root, refs.reply);
    assert_eq!(interpret_thread_tags(&[]), ThreadTags::default());
    assert_eq!(get_event_pointer_from_thread_tag(&[]), None);
    assert_eq!(
      get_event_pointer_from_thread_tag(&["q".into(), "id".into()])
        .unwrap()
        .id,
      "id"
    );
  }

  #[test]
  fn nip73_explicit_identifiers_precede_urls_and_chains_omit_numeric_networks() {
    for (input, expected) in [
      ("http://example.com/path", "http://example.com/path"),
      ("https://example.com/path", "https://example.com/path"),
      (
        "https://example.com/path#section",
        "https://example.com/path",
      ),
      (
        "https://example.com/path?param=value",
        "https://example.com/path?param=value",
      ),
      (
        "https://example.com/path?param=value#section",
        "https://example.com/path?param=value",
      ),
      (
        "https://myblog.example.com/post/2012-03-27/hello-world",
        "https://myblog.example.com/post/2012-03-27/hello-world",
      ),
      (
        "https://EXAMPLE.com:443/a//b?q=//#fragment",
        "https://example.com/a//b?q=//",
      ),
      (
        "https:example.com/a//b#fragment",
        "https://example.com/a//b",
      ),
      (
        "https://bücher.example/a//b#fragment",
        "https://xn--bcher-kva.example/a//b",
      ),
      ("ftp://example.com/a//b#fragment", "ftp://example.com/a//b"),
      (
        "mailto:user@example.com #fragment",
        "mailto:user@example.com%20",
      ),
      ("data:text/plain,a  #fragment", "data:text/plain,a %20"),
      ("custom:a  ?q=1#fragment", "custom:a %20?q=1"),
    ] {
      let pointer = parse_external_pointer(input).unwrap();
      assert_eq!(pointer.kind, "web");
      assert_eq!(pointer.identifier, expected);
      assert!(is_valid_external_pointer(input));
      assert_eq!(
        get_external_pointer_from_tag(&["i".into(), input.into()]),
        Some(pointer)
      );
    }
    for k in [
      "geo",
      "iso3166",
      "isbn",
      "podcast:guid",
      "podcast:item:guid",
      "podcast:publisher:guid",
      "isan",
      "doi",
      "bitcoin:address",
      "solana:tx",
    ] {
      let id = format!("{k}:foo");
      let pointer: ParseResult = parse_external_pointer(&id).unwrap();
      assert_eq!(pointer.kind, k);
      assert_eq!(pointer.identifier, id);
      assert!(pointer.typed_identifier().is_some());
      assert!(is_valid_external_pointer(&id));
    }
    for (id, kind) in [
      ("#nostr", "#"),
      ("#bitcoin", "#"),
      ("#http://example.com", "#"),
      ("geo:http://example.com", "geo"),
      ("geo:9q5h", "geo"),
      ("geo:9q5h7x", "geo"),
      ("iso3166:VE", "iso3166"),
      ("iso3166:US-CA", "iso3166"),
      ("isbn:9780765382030", "isbn"),
      (
        "podcast:item:guid:d98d189b-dc7b-45b1-8720-d4b98690f31f",
        "podcast:item:guid",
      ),
      ("isan:0000-0000-401A-0000-7", "isan"),
      ("doi:10.1000/182", "doi"),
      (
        "bitcoin:address:1HQ3Go3ggs8pFnXuHVHRytPCq5fGG8Hbhx",
        "bitcoin:address",
      ),
      (
        "bitcoin:address:bc1qxy2kgdygjrsqtzq2n0yrf2493p83kkfjhx0wlh",
        "bitcoin:address",
      ),
      ("bitcoin:tx:http://example.com", "bitcoin:tx"),
      ("ethereum:100:tx:0xabc", "ethereum:tx"),
      ("ethereum:1:address:0xabc", "ethereum:address"),
      ("solana:tx:5VERv8", "solana:tx"),
      ("solana:address:9WzD", "solana:address"),
      ("polygon:137:tx:0xabc123", "polygon:tx"),
      ("#Rust", "#"),
      ("ethereum:1:tx:abc", "ethereum:tx"),
      ("ethereum:100:address:abc", "ethereum:address"),
      ("bitcoin:tx:abc", "bitcoin:tx"),
    ] {
      let pointer = parse_external_pointer(id).unwrap();
      assert_eq!(pointer.kind, kind);
      assert_eq!(pointer.identifier, id);
      assert!(is_valid_external_pointer(id));
      assert_eq!(
        get_external_pointer_from_tag(&["i".into(), id.into()]),
        Some(pointer.clone())
      );
      assert!(pointer.typed_identifier().is_some());
    }
    let pointer = parse_external_pointer("ethereum:1:tx:abc").unwrap();
    assert_eq!(
      pointer.typed_identifier(),
      Some(ExternalIdentifiers::Transaction {
        chain: "ethereum",
        identifier: "ethereum:1:tx:abc"
      })
    );
    assert_eq!(
      ExternalPointer {
        kind: "bitcoin:block".into(),
        identifier: "invalid".into()
      }
      .typed_identifier(),
      None
    );
    let tag = ["i".into(), "https://EXAMPLE.COM?x=3#anchor".into()];
    assert_eq!(
      get_external_pointer_from_tag(&tag)
        .unwrap()
        .typed_identifier(),
      Some(ExternalIdentifiers::Web("https://example.com/?x=3"))
    );
    assert_eq!(
      get_external_pointer_from_tag(&tag).unwrap(),
      ExternalPointer {
        kind: "web".into(),
        identifier: "https://example.com/?x=3".into()
      }
    );
    assert_eq!(get_external_pointer_from_tag(&[]), None);
    assert_eq!(
      get_external_pointer_from_tag(&["i".into(), "not-a-valid-identifier".into()]),
      None
    );
    assert_eq!(parse_external_pointer("not-a-url"), None);
    assert_eq!(parse_external_pointer(""), None);
    assert!(!is_valid_external_pointer(""));
    assert!(!is_valid_external_pointer("bad url"));
  }

  #[test]
  fn nip22_resolution_checks_kinds_and_safe_hints_independently() {
    assert_eq!(COMMENT_KIND, 1111);
    assert_eq!(get_comment_address_pointer(&[], true), None);
    let mut c = event(
      COMMENT_KIND,
      &[
        &["E", "id", "wss://relay.io"],
        &["K", "1"],
        &["P", "p"],
        &["e", "parent"],
        &["k", "1"],
        &["p", "mention"],
      ],
    );
    let root = get_comment_event_pointer(&c.tags, true).unwrap();
    assert_eq!(root.pubkey.as_deref(), Some("p"));
    assert_eq!(root.relay.as_deref(), Some("wss://relay.io"));
    assert_eq!(
      get_comment_event_pointer(&c.tags, false).unwrap().pubkey,
      None
    );
    c.tags[0].push("direct".into());
    assert_eq!(
      get_comment_event_pointer(&c.tags, true)
        .unwrap()
        .pubkey
        .as_deref(),
      Some("direct")
    );
    let key = "a".repeat(64);
    c.tags.push(vec!["A".into(), format!("30023:{key}:test")]);
    let addr = get_comment_address_pointer(&c.tags, true).unwrap();
    assert_eq!(addr.kind, 30023);
    assert_eq!(addr.id.as_deref(), Some("id"));
    assert_eq!(addr.relay.as_deref(), Some("wss://relay.io"));
    c.tags[0][2] = "http://evil.org".into();
    assert_eq!(
      get_comment_address_pointer(&c.tags, true).unwrap().relay,
      None
    );
    c.tags[6].push("wss://primary.io".into());
    assert_eq!(
      get_comment_address_pointer(&c.tags, true)
        .unwrap()
        .relay
        .as_deref(),
      Some("wss://primary.io/")
    );
    c.tags[6][1] = format!("0:{key}:");
    assert_eq!(get_comment_address_pointer(&c.tags, true).unwrap().kind, 1);
    c.tags[1][1] = "+0x11".into();
    assert_eq!(get_comment_address_pointer(&c.tags, true).unwrap().kind, 17);
    assert_eq!(get_comment_event_pointer(&c.tags, true).unwrap().kind, 17);
    c.tags.remove(1);
    assert_eq!(get_comment_event_pointer(&c.tags, true), None);
    assert_eq!(get_comment_address_pointer(&c.tags, true), None);
    assert_eq!(get_comment_event_pointer(&[], true), None);
    assert_eq!(get_comment_reply_pointer(&event(1, &[])), None);
    assert_eq!(get_comment_root_pointer(&event(1, &[])), None);
    let e = event(
      COMMENT_KIND,
      &[&["I", "podcast:item:guid:xyz"], &["i", "#tag"]],
    );
    assert!(is_valid_comment(&e));
    assert_eq!(
      get_comment_external_pointer(&e.tags, true).unwrap().kind,
      "podcast:item:guid"
    );
    let ptr = get_comment_reply_pointer(&e).unwrap();
    assert!(is_comment_external_pointer(&ptr));
    assert_eq!(
      create_comment_tags_from_comment_pointer(&ptr, false),
      [vec!["i", "#tag"], vec!["k", "#"]]
    );
  }

  #[test]
  fn nested_comments_keep_the_original_root_and_target_the_immediate_parent() {
    let origin = event(30023, &[&["d", "article"]]);
    let mut c = event(COMMENT_KIND, &[]);
    c.id = "c".repeat(64);
    c.tags = create_comment_tags_for_event(&origin, Some("wss://host.io/")).unwrap();
    let mut nested = event(COMMENT_KIND, &[]);
    nested.tags = create_comment_tags_for_event(&c, None).unwrap();
    assert!(is_valid_comment(&nested));
    assert!(is_comment_address_pointer(
      &get_comment_root_pointer(&nested).unwrap()
    ));
    assert_eq!(
      get_comment_root_pointer(&nested),
      get_comment_root_pointer(&c)
    );
    assert!(is_comment_event_pointer(
      &get_comment_reply_pointer(&nested).unwrap()
    ));
    assert_eq!(
      get_comment_event_pointer(&nested.tags, false).unwrap().id,
      c.id
    );
    let bare = CommentPointer::Event(CommentEventPointer {
      id: "id".into(),
      kind: 1,
      ..Default::default()
    });
    assert_eq!(
      create_comment_tags_from_comment_pointer(&bare, true),
      [vec!["E", "id"], vec!["K", "1"]]
    );
    assert_eq!(
      create_comment_tags_for_event(&event(COMMENT_KIND, &[]), None),
      Err(CommentError::MissingRoot)
    );
    assert_eq!(
      create_comment_tags_for_event(&event(30023, &[]), None),
      Err(CommentError::MissingIdentifier)
    );
  }

  #[test]
  fn reactions_merge_matching_author_hints_and_ignore_unrelated_hints() {
    let key = "a".repeat(64);
    let id = "b".repeat(64);
    let mut e = event(
      7,
      &[
        &["e", &id, "wss://e.io"],
        &["a", &format!("30023:{key}:a")],
        &["p", &key, "wss://p.io"],
        &["k", "1"],
      ],
    );
    let p = get_reaction_event_pointer(&e).unwrap();
    assert_eq!(p.author, Some(key));
    assert_eq!(p.kind, Some(1));
    assert_eq!(p.relays, ["wss://p.io/", "wss://e.io/"]);
    assert_eq!(
      get_reaction_address_pointer(&e).unwrap().relays,
      ["wss://p.io/"]
    );
    e.tags[2][1] = id;
    assert!(get_reaction_address_pointer(&e).unwrap().relays.is_empty());
    assert!(get_reaction_event_pointer(&event(7, &[&["e"]])).is_none());
  }

  #[test]
  fn optional_comment_authors_and_relay_hints_round_trip_independently() {
    let id = "c".repeat(64);
    for relay in [None, Some("wss://relay.test".to_owned())] {
      let target = CommentPointer::Event(CommentEventPointer {
        id: id.clone(),
        kind: 1,
        relay,
        pubkey: None,
      });
      let tags = create_comment_tags_from_comment_pointer(&target, false);
      assert_eq!(
        get_comment_event_pointer(&tags, false).map(CommentPointer::Event),
        Some(target.clone())
      );
      assert!(!is_comment_address_pointer(&target));
      assert!(!is_comment_external_pointer(&target));
    }
    let target = CommentPointer::Address(CommentAddressPointer {
      kind: 30023,
      pubkey: id.clone(),
      identifier: "note".into(),
      ..Default::default()
    });
    let tags = create_comment_tags_from_comment_pointer(&target, false);
    assert_eq!(
      get_comment_address_pointer(&tags, false).map(CommentPointer::Address),
      Some(target.clone())
    );
    assert!(!is_comment_event_pointer(&target));
    assert_eq!(tags.len(), 3);
    assert_eq!(tags[0], ["a", &format!("30023:{id}:note")]);
    let zero = format!("0:{id}:");
    assert_eq!(
      get_comment_address_pointer(&event(1111, &[&["a", &zero], &["k", "1"]]).tags, false)
        .unwrap()
        .kind,
      1
    );
    let mention = event(1, &[&["e", &id, "", "mention", &id]]);
    assert_eq!(
      get_event_pointer_from_thread_tag(&mention.tags[0])
        .unwrap()
        .author,
      Some(id)
    );
  }

  #[test]
  fn incomplete_thread_hints_are_never_promoted_to_targets() {
    let id = "e".repeat(64);
    let addr = format!("0:{id}:");
    for invalid in [
      event(1111, &[&["e", &id], &["a", &addr], &["k"]]),
      event(1111, &[&["e", &id], &["a", &addr], &["k", "bad"]]),
      event(1111, &[&["e", ""], &["a", "invalid"], &["k", "1"]]),
    ] {
      assert_eq!(get_comment_reply_pointer(&invalid), None);
    }
    assert!(ExternalPointer::default().typed_identifier().is_none());
    for e in [
      event(7, &[]),
      event(7, &[&["a", "invalid"], &["e", "invalid"]]),
    ] {
      assert_eq!(get_reaction_address_pointer(&e), None);
      assert_eq!(get_reaction_event_pointer(&e), None);
    }
    let e = event(7, &[&["e", &id]]);
    let pointer = get_reaction_event_pointer(&e).unwrap();
    assert_eq!(pointer.author, None);
    assert!(pointer.relays.is_empty());
  }
}
