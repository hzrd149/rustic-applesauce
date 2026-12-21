use super::{first, is_sha256, named, part, value, values};
use crate::Event;
use crate::helpers::{
  AddressPointer, AsTags, DecodeResult, EventPointer, decode_pointer,
  get_address_pointer_from_a_tag, is_addressable_kind, npub_encode,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use url::Url;

pub const NSITE_SNAPSHOT_KIND: u64 = 5128;
pub const NSITE_ROOT_KIND: u64 = 15128;
pub const NSITE_KIND: u64 = 35128;
pub const NSITE_KINDS: [u64; 3] = [NSITE_SNAPSHOT_KIND, NSITE_ROOT_KIND, NSITE_KIND];

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NsiteFile {
  pub path: String,
  pub sha256: String,
}

pub fn is_valid_nsite_identifier(id: &str) -> bool {
  (1..=13).contains(&id.len())
    && !id.ends_with('-')
    && id
      .bytes()
      .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

pub fn is_valid_nsite_path(path: &str) -> bool {
  let Some(relative) = path.strip_prefix('/') else {
    return false;
  };
  if relative.contains(['\r', '\n', '?', '#', '\\'])
    || relative.split('/').any(|p| matches!(p, "" | "." | ".."))
  {
    return false;
  }
  relative
    .rsplit('/')
    .next()
    .and_then(|file| file.rsplit_once('.'))
    .is_some_and(|(stem, ext)| !stem.is_empty() && !ext.is_empty())
}

pub fn is_nsite_address_pointer(p: &AddressPointer) -> bool {
  is_sha256(&p.pubkey)
    && match p.kind {
      NSITE_ROOT_KIND => p.identifier.is_empty(),
      NSITE_KIND => is_valid_nsite_identifier(&p.identifier),
      _ => false,
    }
}

pub fn is_root_nsite(e: &Event) -> bool {
  e.kind == NSITE_ROOT_KIND
}
pub fn is_named_nsite(e: &Event) -> bool {
  e.kind == NSITE_KIND
}
pub fn is_nsite_snapshot(e: &Event) -> bool {
  e.kind == NSITE_SNAPSHOT_KIND
}

fn lineage(event: &Event, name: &str) -> Option<AddressPointer> {
  let tag = first(&event.tags, name)?;
  let raw = part(tag, 1)?;
  let mut parts = raw.splitn(3, ':');
  if !matches!(parts.next(), Some("15128" | "35128"))
    || !is_sha256(parts.next()?)
    || parts.next().is_none()
  {
    return None;
  }
  get_address_pointer_from_a_tag(tag).filter(is_nsite_address_pointer)
}

fn valid_file(tag: &[String]) -> bool {
  tag.len() == 3 && is_valid_nsite_path(&tag[1]) && is_sha256(&tag[2])
}

pub fn is_valid_nsite(event: &Event) -> bool {
  if !NSITE_KINDS.contains(&event.kind) {
    return false;
  }
  let mut paths = named(&event.tags, "path").peekable();
  if paths.peek().is_none() || !paths.all(valid_file) {
    return false;
  }
  let count = |name| named(&event.tags, name).count();
  if is_named_nsite(event) {
    if count("d") != 1 || !get_nsite_identifier(event).is_some_and(is_valid_nsite_identifier) {
      return false;
    }
  } else if count("d") != 0 {
    return false;
  }
  let hashes = count("x");
  if hashes > 1
    || named(&event.tags, "x").any(|t| t.len() != 3 || !is_sha256(&t[1]) || t[2] != "aggregate")
  {
    return false;
  }
  let (parents, roots) = (count("a"), count("A"));
  if parents > 1
    || roots > 1
    || (parents != 0 && get_nsite_parent_pointer(event).is_none())
    || (roots != 0 && get_nsite_root_pointer(event).is_none())
  {
    return false;
  }
  if is_nsite_snapshot(event) {
    hashes == 1 && parents == 1
  } else {
    parents == roots
  }
}

pub fn is_valid_root_nsite(e: &Event) -> bool {
  is_root_nsite(e) && is_valid_nsite(e)
}
pub fn is_valid_named_nsite(e: &Event) -> bool {
  is_named_nsite(e) && is_valid_nsite(e)
}
pub fn is_valid_nsite_snapshot(e: &Event) -> bool {
  is_nsite_snapshot(e) && is_valid_nsite(e)
}
pub fn get_nsite_identifier(e: &Event) -> Option<&str> {
  value(e, "d").filter(|_| is_named_nsite(e))
}
pub fn get_nsite_title(e: &Event) -> Option<&str> {
  value(e, "title")
}
pub fn get_nsite_description(e: &Event) -> Option<&str> {
  value(e, "description")
}
pub fn get_nsite_source(e: &Event) -> Option<&str> {
  value(e, "source")
}
pub fn get_nsite_files(e: &Event) -> Vec<NsiteFile> {
  named(&e.tags, "path")
    .filter(|t| valid_file(t))
    .map(|t| NsiteFile {
      path: t[1].clone(),
      sha256: t[2].clone(),
    })
    .collect()
}
pub fn get_nsite_servers(e: &Event) -> Vec<String> {
  values(e, "server")
}
pub fn get_nsite_app_pointers(e: &Event) -> Vec<AddressPointer> {
  named(&e.tags, "app")
    .filter_map(get_address_pointer_from_a_tag)
    .filter(|p| is_addressable_kind(p.kind))
    .collect()
}
pub fn get_nsite_parent_pointer(e: &Event) -> Option<AddressPointer> {
  lineage(e, "a")
}
pub fn get_nsite_root_pointer(e: &Event) -> Option<AddressPointer> {
  lineage(e, "A")
}
pub fn get_nsite_aggregate_hash(e: &Event) -> Option<&str> {
  let tag = named(&e.tags, "x").find(|t| part(t, 2) == Some("aggregate"))?;
  part(tag, 1).filter(|hash| is_sha256(hash))
}

pub fn compute_nsite_aggregate_hash(tags: &(impl AsTags + ?Sized)) -> String {
  let mut lines: Vec<_> = named(tags.as_tags(), "path")
    .map(|t| {
      format!(
        "{} {}\n",
        t.get(2).map_or("undefined", String::as_str),
        t.get(1).map_or("undefined", String::as_str)
      )
    })
    .collect();
  // JavaScript sorts strings by UTF-16 code unit. Preserve duplicates and the final newline.
  lines.sort_unstable_by(|a, b| a.encode_utf16().cmp(b.encode_utf16()));
  let mut hash = Sha256::new();
  for line in lines {
    hash.update(line);
  }
  hex::encode(hash.finalize())
}
pub fn get_computed_nsite_aggregate_hash(e: &Event) -> String {
  compute_nsite_aggregate_hash(e)
}
pub fn verify_nsite_aggregate_hash(e: &Event) -> bool {
  get_nsite_aggregate_hash(e).is_some_and(|hash| hash == get_computed_nsite_aggregate_hash(e))
}

pub fn resolve_nsite_path(event: &Event, path: &str) -> Option<NsiteFile> {
  if !path.starts_with('/') {
    return None;
  }
  let index;
  let resolved = if path
    .rsplit('/')
    .next()
    .is_some_and(|file| file.contains('.'))
  {
    path
  } else {
    index = format!("{}/index.html", path.strip_suffix('/').unwrap_or(path));
    &index
  };
  let files = get_nsite_files(event);
  files
    .iter()
    .find(|f| f.path == resolved)
    .or_else(|| files.iter().find(|f| f.path == "/404.html"))
    .cloned()
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum NsitePointer {
  Event(EventPointer),
  Address(AddressPointer),
}

// Host labels use a fixed-width 50-digit base-36 encoding, including leading zeroes.
fn base36(hex: &str) -> Option<String> {
  let mut bytes = [0u8; 32];
  hex::decode_to_slice(hex, &mut bytes).ok()?;
  let mut output = [0u8; 50];
  for digit in output.iter_mut().rev() {
    let mut remainder = 0u16;
    for byte in &mut bytes {
      let n = (remainder << 8) + u16::from(*byte);
      *byte = (n / 36) as u8;
      remainder = n % 36;
    }
    *digit = b"0123456789abcdefghijklmnopqrstuvwxyz"[remainder as usize];
  }
  String::from_utf8(output.to_vec()).ok()
}

fn decode_base36(input: &str) -> Option<String> {
  let mut bytes = [0u8; 32];
  for digit in input.bytes() {
    let mut carry = match digit {
      b'0'..=b'9' => u16::from(digit - b'0'),
      b'a'..=b'z' => u16::from(digit - b'a') + 10,
      _ => return None,
    };
    for byte in bytes.iter_mut().rev() {
      let n = u16::from(*byte) * 36 + carry;
      *byte = n as u8;
      carry = n >> 8;
    }
    if carry != 0 {
      return None;
    }
  }
  Some(hex::encode(bytes))
}

pub fn get_nsite_host_label(e: &Event) -> Option<String> {
  if !is_valid_nsite(e) {
    return None;
  }
  if is_root_nsite(e) {
    npub_encode(&e.pubkey)
  } else if is_nsite_snapshot(e) {
    Some(format!("v{}", base36(&e.id)?))
  } else {
    base36(&e.pubkey)
      .zip(get_nsite_identifier(e))
      .map(|(author, identifier)| format!("{author}{identifier}"))
  }
}

pub fn parse_nsite_host_label(label: &str) -> Option<NsitePointer> {
  if label.starts_with("npub1") {
    return match decode_pointer(label) {
      Some(DecodeResult::Npub(pubkey)) => Some(NsitePointer::Address(AddressPointer {
        kind: NSITE_ROOT_KIND,
        pubkey,
        ..Default::default()
      })),
      _ => None,
    };
  }
  if label.starts_with('v') && label.len() == 51 {
    return Some(NsitePointer::Event(EventPointer {
      id: decode_base36(&label[1..])?,
      ..Default::default()
    }));
  }
  let (prefix, identifier) = label.split_at_checked(50)?;
  if !is_valid_nsite_identifier(identifier) {
    return None;
  }
  Some(NsitePointer::Address(AddressPointer {
    kind: NSITE_KIND,
    pubkey: decode_base36(prefix)?,
    identifier: identifier.to_owned(),
    relays: vec![],
  }))
}

pub fn get_nsite_url(event: &Event, host: &str) -> Option<Url> {
  let mut url = if host.contains("://") {
    Url::parse(host)
  } else {
    Url::parse(&format!("https://{host}"))
  }
  .ok()?;
  let new_host = format!("{}.{}", get_nsite_host_label(event)?, url.host_str()?);
  url.set_host(Some(&new_host)).ok()?;
  url.set_path("/");
  url.set_query(None);
  url.set_fragment(None);
  Some(url)
}

#[cfg(test)]
mod tests {
  use super::super::event;
  use super::*;
  const HASH: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
  const OTHER: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
  fn manifest(kind: u64) -> Event {
    event(
      kind,
      &[
        &["path", "/blog/post.html", OTHER],
        &["path", "/index.html", HASH],
      ],
    )
  }

  #[test]
  fn nsite_validation_checks_identifiers_paths_and_lineage() {
    assert_eq!(NSITE_KINDS, [5128, 15128, 35128]);
    assert!(is_root_nsite(&manifest(15128)));
    assert!(is_named_nsite(&manifest(35128)));
    assert!(is_nsite_snapshot(&manifest(5128)));
    for malformed in [
      event(1, &[]),
      event(1, &[&["a"]]),
      event(1, &[&["a", "15128"]]),
    ] {
      assert_eq!(get_nsite_parent_pointer(&malformed), None);
    }
    let coordinate = format!("15128:{HASH}:");
    let named_coordinate = format!("35128:{OTHER}:blog");
    assert!(!is_valid_nsite(&event(1, &[])));
    assert!(!is_valid_nsite(&event(NSITE_ROOT_KIND, &[])));
    assert!(is_valid_root_nsite(&manifest(NSITE_ROOT_KIND)));
    assert!(!is_valid_named_nsite(&manifest(NSITE_KIND)));
    for path in [
      "index.html",
      "/../file.js",
      "/foo/./x.png",
      "/file",
      "/bare.",
      "/.json",
      "/x//b.js",
      "/a?x.html",
      "/a#x.css",
      "/a\\x.css",
    ] {
      assert!(!is_valid_nsite_path(path));
    }
    for t in [
      vec!["path", "/foo", "invalid"],
      vec!["path", "/foo.html", HASH, "extra"],
      vec!["d", "bad"],
      vec!["x", HASH],
      vec!["x", "bad", "aggregate"],
      vec!["x", HASH, "wrong"],
      vec!["a", &coordinate],
      vec!["A", &coordinate],
      vec!["a", "1:bad:"],
      vec!["A", "invalid"],
    ] {
      let mut e = manifest(NSITE_ROOT_KIND);
      e.tags.push(t.into_iter().map(str::to_owned).collect());
      assert!(!is_valid_nsite(&e));
    }
    for id in ["", "Bad", "blog-", "this-is-too-long", "foo.bar"] {
      assert!(!is_valid_nsite_identifier(id));
    }
    let mut copy = manifest(NSITE_KIND);
    copy.tags.extend([
      vec!["d".into(), "copy".into()],
      vec!["a".into(), named_coordinate, "wss://relay.io".into()],
      vec!["A".into(), coordinate.clone()],
    ]);
    assert!(is_valid_named_nsite(&copy));
    assert_eq!(get_nsite_root_pointer(&copy).unwrap().kind, NSITE_ROOT_KIND);
    assert_eq!(
      get_nsite_parent_pointer(&copy).unwrap().relays,
      ["wss://relay.io/"]
    );
    assert!(!is_nsite_address_pointer(&AddressPointer {
      pubkey: HASH.into(),
      kind: 1,
      ..Default::default()
    }));
    let mut snap = manifest(NSITE_SNAPSHOT_KIND);
    assert!(!is_valid_nsite_snapshot(&snap));
    snap.tags.push(vec!["a".into(), coordinate]);
    assert!(!is_valid_nsite_snapshot(&snap));
    snap
      .tags
      .push(vec!["x".into(), HASH.into(), "aggregate".into()]);
    assert!(is_valid_nsite_snapshot(&snap));
    snap.tags.push(snap.tags.last().unwrap().clone());
    assert!(!is_valid_nsite_snapshot(&snap));
  }

  #[test]
  fn nsite_aggregate_hash_matches_node_and_route_uses_index_or_not_found() {
    let mut e = manifest(NSITE_ROOT_KIND);
    let digest = "3509aab2f47399016f96752c05f050961c8a1807d3fae7907a5eac4c5fbc9762";
    assert_eq!(compute_nsite_aggregate_hash(&e.tags), digest);
    assert!(!verify_nsite_aggregate_hash(&e));
    assert_eq!(resolve_nsite_path(&e, "/missing"), None);
    e.tags.extend(
      event(
        1,
        &[
          &["x", digest, "aggregate"],
          &["server", "https://cdn.io"],
          &["server"],
          &["app", &format!("31990:{HASH}:app")],
          &["app", "bad"],
          &["description", "desc"],
          &["source", "src"],
          &["title", "Site"],
        ],
      )
      .tags,
    );
    assert_eq!(get_nsite_files(&e).len(), 2);
    assert!(verify_nsite_aggregate_hash(&e));
    assert_eq!(get_nsite_aggregate_hash(&e), Some(digest));
    assert_eq!(get_computed_nsite_aggregate_hash(&e), digest);
    let mut cached = crate::helpers::CachedEvent::new(e.clone());
    let files = cached.get_nsite_files().as_ptr();
    assert_eq!(cached.get_nsite_files(), get_nsite_files(&e));
    assert_eq!(files, cached.get_nsite_files().as_ptr());
    let apps = cached.get_nsite_app_pointers().as_ptr();
    assert_eq!(apps, cached.get_nsite_app_pointers().as_ptr());
    assert_eq!(cached.get_nsite_servers(), get_nsite_servers(&e));
    assert_eq!(cached.get_computed_nsite_aggregate_hash(), digest);
    let mut duplicate = e.tags.clone();
    duplicate.push(duplicate[0].clone());
    assert_ne!(compute_nsite_aggregate_hash(&duplicate), digest);
    assert_eq!(get_nsite_title(&e), Some("Site"));
    assert_eq!(get_nsite_description(&e), Some("desc"));
    assert_eq!(get_nsite_source(&e), Some("src"));
    assert_eq!(get_nsite_servers(&e), ["https://cdn.io"]);
    assert_eq!(get_nsite_app_pointers(&e).len(), 1);
    e.tags.extend(
      event(
        1,
        &[
          &["path", "/blog/index.html", HASH],
          &["path", "/404.html", OTHER],
        ],
      )
      .tags,
    );
    assert!(!verify_nsite_aggregate_hash(&e));
    assert_eq!(resolve_nsite_path(&e, "missing"), None);
    for (path, expected) in [
      ("/", "/index.html"),
      ("/blog/", "/blog/index.html"),
      ("/blog", "/blog/index.html"),
      ("/missing", "/404.html"),
      ("/blog/post.html", "/blog/post.html"),
    ] {
      assert_eq!(resolve_nsite_path(&e, path).unwrap().path, expected);
    }
  }

  #[test]
  fn nsite_host_labels_preserve_boundaries_and_detect_overflow() {
    let root = manifest(NSITE_ROOT_KIND);
    let mut named = manifest(NSITE_KIND);
    named.pubkey = format!("{:064x}", 1);
    named.tags.push(vec!["d".into(), "blog".into()]);
    assert_eq!(
      get_nsite_host_label(&named).unwrap(),
      format!("{:050}blog", 1)
    );
    let mut snap = manifest(NSITE_SNAPSHOT_KIND);
    snap.tags.extend(
      event(
        1,
        &[
          &["x", HASH, "aggregate"],
          &["a", &format!("15128:{OTHER}:")],
        ],
      )
      .tags,
    );
    for host in ["bad host", "file:///local", "https://[::1]/"] {
      assert_eq!(get_nsite_url(&root, host), None);
    }
    assert_eq!(get_nsite_url(&event(1, &[]), "nsite.example"), None);
    assert_eq!(
      get_nsite_host_label(&Event {
        id: "invalid".into(),
        ..snap.clone()
      }),
      None
    );
    assert_eq!(
      get_nsite_host_label(&Event {
        pubkey: "invalid".into(),
        ..named.clone()
      }),
      None
    );
    for e in [root, named, snap] {
      let label = get_nsite_host_label(&e).unwrap();
      let expected = if is_nsite_snapshot(&e) {
        NsitePointer::Event(EventPointer::from(e.id.as_str()))
      } else {
        NsitePointer::Address(AddressPointer {
          kind: e.kind,
          pubkey: e.pubkey.clone(),
          identifier: get_nsite_identifier(&e).unwrap_or_default().into(),
          relays: vec![],
        })
      };
      assert_eq!(parse_nsite_host_label(&label), Some(expected));
      let url = get_nsite_url(&e, "https://nsite.example/path?query#fragment").unwrap();
      assert_eq!(url.as_str(), format!("https://{label}.nsite.example/"));
      assert_eq!(get_nsite_url(&e, "nsite.example"), Some(url));
    }
    assert!(get_nsite_host_label(&event(1, &[])).is_none());
    for label in [
      "invalid",
      "npub1bad",
      &format!("v{}", "z".repeat(50)),
      &format!("{}blog", "z".repeat(50)),
      &format!("{}bad-", "0".repeat(50)),
      &format!("{}blog", "X".repeat(50)),
    ] {
      assert!(parse_nsite_host_label(label).is_none());
    }
  }
}
