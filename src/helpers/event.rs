use crate::Event;
use regex::Regex;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::sync::LazyLock;
use std::time::{SystemTime, UNIX_EPOCH};

pub use crate::Event as NostrEvent;
pub use crate::event::{EventPayload, SignableEvent, StoreEvent};
pub use hex::{decode as hex_to_bytes, encode as bytes_to_hex};

const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;

pub fn unix_now() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .unwrap_or_default()
    .as_secs()
}

pub fn safe_parse<T: serde::de::DeserializeOwned>(input: &str) -> Option<T> {
  serde_json::from_str(input).ok()
}

pub fn is_hex(s: &str) -> bool {
  !s.is_empty() && s.bytes().all(|b| b.is_ascii_hexdigit())
}

pub fn is_hex_key(s: &str) -> bool {
  s.len() == 64 && is_hex(s)
}

// Tags and coordinates that use JavaScript parseInt without an explicit
// radix accept a numeric prefix and recognize 0x after a leading sign.
pub(crate) fn parse_unsigned_integer_prefix(input: &str) -> Option<u64> {
  let trimmed = input.trim_start_matches(|c: char| c.is_whitespace() || c == '\u{feff}');
  let number = trimmed.strip_prefix('+').unwrap_or(trimmed);
  if let Some(hex) = number
    .strip_prefix("0x")
    .or_else(|| number.strip_prefix("0X"))
  {
    let end = hex.bytes().take_while(u8::is_ascii_hexdigit).count();
    u64::from_str_radix(&hex[..end], 16).ok()
  } else {
    let end = number.bytes().take_while(u8::is_ascii_digit).count();
    number[..end].parse().ok()
  }
}

pub fn strip_invisible_char(s: &str) -> String {
  static INVISIBLE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"[\p{Cf}\p{Zs}]").expect("Unicode character classes"));
  INVISIBLE.replace_all(s, "").into_owned()
}

pub fn is_replaceable_kind(kind: u64) -> bool {
  matches!(kind, 0 | 3 | 10_000..20_000)
}

pub fn is_addressable_kind(kind: u64) -> bool {
  (30_000..40_000).contains(&kind)
}

pub fn is_replaceable(kind: u64) -> bool {
  is_replaceable_kind(kind) || is_addressable_kind(kind)
}

pub fn is_regular_kind(kind: u64) -> bool {
  kind < 10_000 && kind != 0 && kind != 3
}

pub fn is_ephemeral_kind(kind: u64) -> bool {
  (20_000..30_000).contains(&kind)
}

pub fn is_kind(event: &Event, kinds: &[u64]) -> bool {
  lowercase_hex(&event.pubkey, 64) && kinds.contains(&event.kind)
}

pub fn get_tag_value<'a, E: super::AsTags + ?Sized>(event: &'a E, name: &str) -> Option<&'a str> {
  event
    .as_tags()
    .iter()
    .find(|t| t.first().is_some_and(|s| s == name))?
    .get(1)
    .map(String::as_str)
}

pub fn has_name_value_tag<E: super::AsTags + ?Sized>(event: &E, name: &str, value: &str) -> bool {
  crate::event::tags_have_value(event.as_tags(), name, value)
}

pub fn is_protected_event<E: super::AsTags + ?Sized>(event: &E) -> bool {
  event
    .as_tags()
    .iter()
    .any(|tag| tag.first().is_some_and(|name| name == "-"))
}

pub fn get_expiration_timestamp<E: StoreEvent + ?Sized>(event: &E) -> Option<u64> {
  let value = get_tag_value(event.signing_payload().tags, "expiration")?;
  if !value.bytes().all(|b| b.is_ascii_digit()) {
    return None;
  }
  value.parse::<u64>().ok().filter(|n| *n <= MAX_SAFE_INTEGER)
}

pub fn is_expired(event: &Event) -> bool {
  is_expired_at(event, unix_now())
}

pub fn is_expired_at(event: &Event, now: u64) -> bool {
  get_expiration_timestamp(event).is_some_and(|expires| now > expires)
}

pub fn get_replaceable_identifier<E: StoreEvent + ?Sized>(event: &E) -> &str {
  get_tag_value(event.signing_payload().tags, "d").unwrap_or_default()
}

pub fn create_replaceable_address(kind: u64, pubkey: &str, identifier: Option<&str>) -> String {
  format!("{kind}:{pubkey}:{}", identifier.unwrap_or_default())
}

pub use create_replaceable_address as get_replaceable_uid;

pub fn get_replaceable_address<E: StoreEvent + ?Sized>(event: &E) -> Option<String> {
  let payload = event.signing_payload();
  is_replaceable(payload.kind).then(|| {
    create_replaceable_address(
      payload.kind,
      payload.pubkey,
      Some(get_replaceable_identifier(event)),
    )
  })
}

pub use get_replaceable_address as get_replaceable_address_for_event;

pub fn get_event_uid<E: StoreEvent + ?Sized>(event: &E) -> String {
  get_replaceable_address(event).unwrap_or_else(|| event.event_id().clone())
}

fn lowercase_hex(value: &str, len: usize) -> bool {
  value.len() == len
    && value
      .bytes()
      .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn has_event_fields(value: &Value) -> bool {
  value["id"].as_str().is_some_and(|id| lowercase_hex(id, 64))
    && value["pubkey"]
      .as_str()
      .is_some_and(|pk| lowercase_hex(pk, 64))
    && value["content"].is_string()
    && value["tags"].as_array().is_some_and(|tags| {
      tags.iter().all(|tag| {
        tag
          .as_array()
          .is_some_and(|values| values.iter().all(Value::is_string))
      })
    })
    // JS guards see JSON numbers after parsing, so 1, 1.0 and 1e0 are
    // interchangeable. Check integrality before applying the safe bounds.
    && value["created_at"]
      .as_f64()
      .is_some_and(|v| v.fract() == 0.0 && (1.0..=MAX_SAFE_INTEGER as f64).contains(&v))
    && value["kind"]
      .as_f64()
      .is_some_and(|kind| kind.fract() == 0.0 && (0.0..=u16::MAX as f64).contains(&kind))
}

pub fn is_event(value: &Value) -> bool {
  has_event_fields(value)
    && value["sig"]
      .as_str()
      .is_some_and(|sig| lowercase_hex(sig, 128))
}

pub fn is_rumor(value: &Value) -> bool {
  has_event_fields(value) && value.get("sig").is_none()
}

pub fn serialize_event<E: SignableEvent + ?Sized>(event: &E) -> String {
  // All fields are fixed JSON-compatible scalars and arrays. id and sig are
  // intentionally excluded from the NIP-01 signing payload.
  let event = event.signing_payload();
  serde_json::to_string(&(
    0,
    event.pubkey,
    event.created_at,
    event.kind,
    event.tags,
    event.content,
  ))
  .expect("NIP-01 payload consists only of strings, unsigned integers, and arrays")
}

pub fn get_event_hash<E: SignableEvent + ?Sized>(event: &E) -> String {
  hex::encode(Sha256::digest(serialize_event(event)))
}

pub fn verify_rumor<E: StoreEvent + ?Sized>(event: &E) -> bool {
  get_event_hash(event) == *event.event_id()
}

pub use crate::factory::{EventTemplate, UnsignedEvent};
pub use crate::signers::verify_event;
// The defining path keeps this re-export visible in rustdoc's public API data.
pub use nostr::event::kind::Kind;

#[derive(Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Rumor {
  pub id: String,
  pub pubkey: String,
  #[serde(flatten)]
  pub template: EventTemplate,
}

fn template_payload<'a>(pubkey: &'a String, template: &'a EventTemplate) -> EventPayload<'a> {
  EventPayload {
    pubkey,
    created_at: template.created_at,
    kind: template.kind,
    tags: &template.tags,
    content: &template.content,
  }
}

impl SignableEvent for UnsignedEvent {
  fn signing_payload(&self) -> EventPayload<'_> {
    template_payload(&self.pubkey, &self.template)
  }
}

impl SignableEvent for Rumor {
  fn signing_payload(&self) -> EventPayload<'_> {
    template_payload(&self.pubkey, &self.template)
  }
}

impl StoreEvent for Rumor {
  fn event_id(&self) -> &String {
    &self.id
  }
}

impl From<Rumor> for Event {
  fn from(rumor: Rumor) -> Self {
    Self {
      id: rumor.id,
      pubkey: rumor.pubkey,
      sig: String::new(),
      kind: rumor.template.kind,
      created_at: rumor.template.created_at,
      content: rumor.template.content,
      tags: rumor.template.tags,
    }
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("Expected kind {expected}, got {actual}")]
pub struct KindMismatch {
  pub expected: u64,
  pub actual: u64,
}

// Rust's immutable wrappers carry the evidence established by the TS kind
// guards, including when a known-kind value is read from the wire.
macro_rules! known_kind {
  ($name:ident, $base:ident, $($field:ident).+) => {
    #[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
    #[serde(transparent)]
    pub struct $name<const KIND: u64>($base);

    impl<const KIND: u64> TryFrom<$base> for $name<KIND> {
      type Error = KindMismatch;
      fn try_from(value: $base) -> Result<Self, KindMismatch> {
        let actual = value.$($field).+;
        if actual == KIND {
          Ok(Self(value))
        } else {
          Err(KindMismatch { expected: KIND, actual })
        }
      }
    }

    impl<'de, const KIND: u64> serde::Deserialize<'de> for $name<KIND> {
      fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        $base::deserialize(deserializer)
          .and_then(|value| Self::try_from(value).map_err(serde::de::Error::custom))
      }
    }

    impl<const KIND: u64> std::ops::Deref for $name<KIND> {
      type Target = $base;
      fn deref(&self) -> &$base {
        &self.0
      }
    }

    impl<const KIND: u64> super::AsTags for $name<KIND> {
      fn as_tags(&self) -> &[super::Tag] {
        super::AsTags::as_tags(&self.0)
      }
    }

    impl<const KIND: u64> $name<KIND> {
      pub fn into_inner(self) -> $base {
        self.0
      }
    }

    impl<const KIND: u64> From<$name<KIND>> for $base {
      fn from(value: $name<KIND>) -> $base {
        value.into_inner()
      }
    }
  };
}

known_kind!(KnownEvent, Event, kind);
known_kind!(KnownEventTemplate, EventTemplate, kind);
known_kind!(KnownUnsignedEvent, UnsignedEvent, template.kind);

pub type ProfileEvent = KnownEvent<0>;
pub type MailboxesEvent = KnownEvent<10002>;

// Keep the signed fields immutable for as long as verification is witnessed.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(transparent)]
pub struct VerifiedEvent(Event);

impl TryFrom<Event> for VerifiedEvent {
  type Error = crate::signers::SignerError;
  fn try_from(event: Event) -> Result<Self, Self::Error> {
    if verify_event(&event) {
      Ok(Self(event))
    } else {
      Err(Self::Error::InvalidEvent)
    }
  }
}

impl std::ops::Deref for VerifiedEvent {
  type Target = Event;
  fn deref(&self) -> &Event {
    &self.0
  }
}

impl From<VerifiedEvent> for Event {
  fn from(event: VerifiedEvent) -> Self {
    event.0
  }
}

pub fn binary_search<T>(
  list: &[T],
  mut compare: impl FnMut(&T) -> std::cmp::Ordering,
) -> (usize, bool) {
  use std::cmp::Ordering;
  let (mut lo, mut hi) = (0, list.len());
  while lo < hi {
    let mid = lo + (hi - lo - 1) / 2;
    match compare(&list[mid]) {
      Ordering::Equal => return (mid, true),
      Ordering::Less => hi = mid,
      Ordering::Greater => lo = mid + 1,
    }
  }
  (lo, false)
}

fn insert_sorted(list: &mut Vec<Event>, event: Event, ascending: bool) {
  use std::cmp::Ordering;
  let (pos, found) = binary_search(list, |item| {
    if event.id == item.id {
      Ordering::Equal
    } else if event.created_at == item.created_at {
      Ordering::Less
    } else if ascending {
      event.created_at.cmp(&item.created_at)
    } else {
      item.created_at.cmp(&event.created_at)
    }
  });
  if !found {
    list.insert(pos, event);
  }
}

pub fn insert_event_into_ascending_list(list: &mut Vec<Event>, event: Event) -> &mut Vec<Event> {
  insert_sorted(list, event, true);
  list
}
pub fn insert_event_into_descending_list(list: &mut Vec<Event>, event: Event) -> &mut Vec<Event> {
  insert_sorted(list, event, false);
  list
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Nip05Address {
  pub name: String,
  pub domain: String,
}

pub static NIP05_REGEX: LazyLock<Regex> = LazyLock::new(|| {
  Regex::new(r"^(?:([A-Za-z0-9_.+-]+)@)?([A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)+)$")
    .expect("NIP-05 expression")
});

pub fn is_nip05(address: &str) -> bool {
  NIP05_REGEX.is_match(address)
}
pub fn parse_nip05_address(address: &str) -> Option<Nip05Address> {
  let lowercase = address.to_lowercase();
  let matches = NIP05_REGEX.captures(&lowercase)?;
  Some(Nip05Address {
    name: matches.get(1).map_or("_", |m| m.as_str()).to_owned(),
    domain: matches[2].to_owned(),
  })
}

#[derive(Clone)]
pub struct WrappedEventVerifier(std::sync::Arc<dyn Fn(&Event) -> bool + Send + Sync>);

impl Default for WrappedEventVerifier {
  fn default() -> Self {
    Self(std::sync::Arc::new(verify_event))
  }
}

impl WrappedEventVerifier {
  pub fn set_verify_wrapped_event_method(
    &mut self,
    method: impl Fn(&Event) -> bool + Send + Sync + 'static,
  ) {
    self.0 = std::sync::Arc::new(method);
  }

  pub fn verify_wrapped_event(&self, event: &Event) -> bool {
    (self.0)(event)
  }
}
