use super::{
  create_replaceable_address, get_replaceable_identifier, is_hex_key, is_replaceable,
  is_safe_relay_url, merge_relay_sets, normalize_url, nostr_links,
};
use crate::{Event, Filter};
use bech32::{Bech32, Checksum, Hrp, primitives::decode::CheckedHrpstring};
use nostr::{Keys, SecretKey};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProfilePointer {
  pub pubkey: String,
  #[serde(default, skip_serializing_if = "Vec::is_empty")]
  pub relays: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventPointer {
  pub id: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub author: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub kind: Option<u64>,
  #[serde(default, skip_serializing_if = "Vec::is_empty")]
  pub relays: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AddressPointer {
  pub kind: u64,
  pub pubkey: String,
  #[serde(default)]
  pub identifier: String,
  #[serde(default, skip_serializing_if = "Vec::is_empty")]
  pub relays: Vec<String>,
}

impl From<String> for ProfilePointer {
  fn from(pubkey: String) -> Self {
    Self {
      pubkey,
      ..Self::default()
    }
  }
}
impl From<&str> for ProfilePointer {
  fn from(pubkey: &str) -> Self {
    Self::from(pubkey.to_owned())
  }
}
impl From<&String> for ProfilePointer {
  fn from(pubkey: &String) -> Self {
    Self::from(pubkey.clone())
  }
}
impl From<&ProfilePointer> for ProfilePointer {
  fn from(pointer: &ProfilePointer) -> Self {
    pointer.clone()
  }
}
impl From<String> for EventPointer {
  fn from(id: String) -> Self {
    Self {
      id,
      ..Self::default()
    }
  }
}
impl From<&str> for EventPointer {
  fn from(id: &str) -> Self {
    Self::from(id.to_owned())
  }
}
impl From<&Event> for EventPointer {
  fn from(event: &Event) -> Self {
    get_event_pointer_for_event(event, Vec::new())
  }
}
impl From<&super::Rumor> for EventPointer {
  fn from(event: &super::Rumor) -> Self {
    get_event_pointer_for_event(event, Vec::new())
  }
}

pub fn parse_replaceable_address(input: &str, require_identifier: bool) -> Option<AddressPointer> {
  let (kind, remainder) = input.split_once(':')?;
  let kind = super::parse_unsigned_integer_prefix(kind)?;
  let (pubkey, identifier) = remainder.split_once(':').unwrap_or((remainder, ""));
  if !is_hex_key(pubkey) || (require_identifier && identifier.is_empty()) {
    return None;
  }
  Some(AddressPointer {
    kind,
    pubkey: pubkey.into(),
    identifier: identifier.into(),
    relays: vec![],
  })
}

pub fn get_replaceable_address_from_pointer(pointer: &AddressPointer) -> String {
  create_replaceable_address(pointer.kind, &pointer.pubkey, Some(&pointer.identifier))
}

fn hint(tag: &[String]) -> Vec<String> {
  tag
    .get(2)
    .filter(|s| is_safe_relay_url(s))
    .and_then(|s| normalize_url(s).ok())
    .into_iter()
    .collect()
}

pub fn get_event_pointer_from_e_tag(tag: &[String]) -> Option<EventPointer> {
  let id = tag.get(1).filter(|s| is_hex_key(s))?;
  Some(EventPointer {
    id: id.clone(),
    relays: hint(tag),
    ..Default::default()
  })
}

pub fn get_event_pointer_from_q_tag(tag: &[String]) -> Option<EventPointer> {
  let mut pointer = get_event_pointer_from_e_tag(tag)?;
  pointer.author = tag.get(3).filter(|s| s.len() == 64).cloned();
  Some(pointer)
}

pub fn get_profile_pointer_from_p_tag(tag: &[String]) -> Option<ProfilePointer> {
  let pubkey = tag.get(1).filter(|s| is_hex_key(s))?;
  Some(ProfilePointer {
    pubkey: pubkey.clone(),
    relays: hint(tag),
  })
}

pub fn get_address_pointer_from_a_tag(tag: &[String]) -> Option<AddressPointer> {
  let mut pointer = parse_replaceable_address(tag.get(1)?, false)?;
  pointer.relays = hint(tag);
  Some(pointer)
}

pub fn get_event_pointer_for_event<E: super::StoreEvent + ?Sized>(
  event: &E,
  relays: Vec<String>,
) -> EventPointer {
  let payload = event.signing_payload();
  EventPointer {
    id: event.event_id().clone(),
    kind: Some(payload.kind),
    author: Some(payload.pubkey.clone()),
    relays,
  }
}

pub fn get_address_pointer_for_event<E: super::StoreEvent + ?Sized>(
  event: &E,
  relays: Vec<String>,
) -> Option<AddressPointer> {
  let payload = event.signing_payload();
  is_replaceable(payload.kind).then(|| AddressPointer {
    pubkey: payload.pubkey.clone(),
    kind: payload.kind,
    identifier: get_replaceable_identifier(event).to_owned(),
    relays,
  })
}

pub fn get_pointer_for_event<E: super::StoreEvent + ?Sized>(
  event: &E,
  relays: Vec<String>,
) -> DecodeResult {
  match get_address_pointer_for_event(event, relays.clone()) {
    Some(pointer) => DecodeResult::Naddr(pointer),
    None => DecodeResult::Nevent(get_event_pointer_for_event(event, relays)),
  }
}

pub fn is_address_pointer(value: &Value) -> bool {
  value["pubkey"].is_string() && value["kind"].is_number() && value["identifier"].is_string()
}

pub fn is_event_pointer(value: &Value) -> bool {
  value["id"].is_string()
}

pub fn is_profile_pointer(value: &Value) -> bool {
  value["pubkey"].is_string() && !is_event_pointer(value) && !is_address_pointer(value)
}

pub fn is_address_pointer_same(a: &AddressPointer, b: &AddressPointer) -> bool {
  a.pubkey == b.pubkey && a.kind == b.kind && a.identifier == b.identifier
}

pub fn is_event_pointer_same(a: &EventPointer, b: &EventPointer) -> bool {
  a.id == b.id
    && a.kind.zip(b.kind).is_none_or(|(a, b)| a == b)
    && a
      .author
      .as_ref()
      .zip(b.author.as_ref())
      .is_none_or(|(a, b)| a == b)
}

pub trait RelayHints: Clone {
  fn relays(&self) -> &[String];
  fn relays_mut(&mut self) -> &mut Vec<String>;
}

impl RelayHints for ProfilePointer {
  fn relays(&self) -> &[String] {
    &self.relays
  }
  fn relays_mut(&mut self) -> &mut Vec<String> {
    &mut self.relays
  }
}
impl RelayHints for EventPointer {
  fn relays(&self) -> &[String] {
    &self.relays
  }
  fn relays_mut(&mut self) -> &mut Vec<String> {
    &mut self.relays
  }
}
impl RelayHints for AddressPointer {
  fn relays(&self) -> &[String] {
    &self.relays
  }
  fn relays_mut(&mut self) -> &mut Vec<String> {
    &mut self.relays
  }
}

pub fn add_relay_hints_to_pointer<P: RelayHints>(pointer: &P, relays: &[String]) -> P {
  let mut result = pointer.clone();
  let current = result.relays_mut();
  *current = merge_relay_sets(relays.iter().chain(current.iter()));
  result
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("Cannot merge pointers with different identities")]
pub struct PointerMismatch;

pub fn merge_event_pointers(
  a: &EventPointer,
  b: &EventPointer,
) -> Result<EventPointer, PointerMismatch> {
  if a.id != b.id {
    return Err(PointerMismatch);
  }
  Ok(EventPointer {
    id: a.id.clone(),
    author: a.author.clone().or_else(|| b.author.clone()),
    kind: a.kind.or(b.kind),
    relays: merge_relay_sets(a.relays.iter().chain(&b.relays)),
  })
}

pub fn merge_profile_pointers(
  a: &ProfilePointer,
  b: &ProfilePointer,
) -> Result<ProfilePointer, PointerMismatch> {
  if a.pubkey != b.pubkey {
    return Err(PointerMismatch);
  }
  Ok(add_relay_hints_to_pointer(b, &a.relays))
}

pub fn merge_address_pointers(
  a: &AddressPointer,
  b: &AddressPointer,
) -> Result<AddressPointer, PointerMismatch> {
  if !is_address_pointer_same(a, b) {
    return Err(PointerMismatch);
  }
  Ok(add_relay_hints_to_pointer(b, &a.relays))
}

#[derive(Clone, Copy, Debug)]
pub enum RelationTarget<'a> {
  Id(&'a str),
  Event(&'a Event),
  EventPointer(&'a EventPointer),
  AddressPointer(&'a AddressPointer),
}

impl<'a> From<&'a str> for RelationTarget<'a> {
  fn from(v: &'a str) -> Self {
    Self::Id(v)
  }
}
impl<'a> From<&'a String> for RelationTarget<'a> {
  fn from(v: &'a String) -> Self {
    Self::Id(v)
  }
}
impl<'a> From<&'a Event> for RelationTarget<'a> {
  fn from(v: &'a Event) -> Self {
    Self::Event(v)
  }
}
impl<'a> From<&'a EventPointer> for RelationTarget<'a> {
  fn from(v: &'a EventPointer) -> Self {
    Self::EventPointer(v)
  }
}
impl<'a> From<&'a AddressPointer> for RelationTarget<'a> {
  fn from(v: &'a AddressPointer) -> Self {
    Self::AddressPointer(v)
  }
}

pub fn event_matches_pointer<'a, E: super::StoreEvent + ?Sized>(
  event: &E,
  pointer: impl Into<RelationTarget<'a>>,
) -> bool {
  let data = event.signing_payload();
  match pointer.into() {
    RelationTarget::Id(id) => event.event_id() == id,
    RelationTarget::Event(e) => *event.event_id() == e.id && *data.pubkey == e.pubkey,
    RelationTarget::EventPointer(p) => {
      *event.event_id() == p.id
        && p
          .author
          .as_ref()
          .is_none_or(|a| a.is_empty() || data.pubkey == a)
    }
    RelationTarget::AddressPointer(p) => {
      data.kind == p.kind
        && *data.pubkey == p.pubkey
        && get_replaceable_identifier(event) == p.identifier
    }
  }
}

pub fn build_common_event_relation_filters<'a>(
  base: &Filter,
  target: impl Into<RelationTarget<'a>>,
) -> Vec<Filter> {
  let (id, addr) = match target.into() {
    RelationTarget::Id(id) => (Some(id), None),
    RelationTarget::Event(e) => (Some(e.id.as_str()), super::get_replaceable_address(e)),
    RelationTarget::EventPointer(p) => (Some(p.id.as_str()), None),
    RelationTarget::AddressPointer(p) => (None, Some(get_replaceable_address_from_pointer(p))),
  };
  let make = |key: &str, value: String| {
    let mut filter = base.clone();
    filter.tags.insert(key.into(), vec![value]);
    filter
  };
  let mut result = Vec::new();
  if let Some(id) = id.filter(|s| !s.is_empty()) {
    result.push(make("#e", id.into()));
  }
  if let Some(address) = addr {
    result.push(make("#a", address));
  }
  result
}

fn deleted_tags<'a>(event: &'a Event, name: &'a str) -> impl Iterator<Item = &'a [String]> {
  event
    .tags
    .iter()
    .filter(move |t| t.len() >= 2 && t[0] == name)
    .map(Vec::as_slice)
}

pub fn get_delete_ids(event: &Event) -> Vec<String> {
  deleted_tags(event, "e").map(|t| t[1].clone()).collect()
}

pub fn get_delete_address_strings(event: &Event) -> Vec<String> {
  deleted_tags(event, "a").map(|t| t[1].clone()).collect()
}

pub fn get_delete_event_pointers(event: &Event) -> Vec<EventPointer> {
  deleted_tags(event, "e")
    .filter_map(get_event_pointer_from_e_tag)
    .map(|mut p| {
      p.author = Some(event.pubkey.clone());
      p
    })
    .collect()
}

pub fn get_delete_address_pointers(event: &Event) -> Vec<AddressPointer> {
  deleted_tags(event, "a")
    .filter_map(get_address_pointer_from_a_tag)
    .filter(|p| p.pubkey == event.pubkey)
    .collect()
}

impl From<&Event> for ProfilePointer {
  fn from(event: &Event) -> Self {
    Self::from(event.pubkey.clone())
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "type", content = "data", rename_all = "lowercase")]
pub enum DecodeResult {
  Npub(String),
  Note(String),
  Nprofile(#[serde(serialize_with = "serialize_decoded")] ProfilePointer),
  Nevent(#[serde(serialize_with = "serialize_decoded")] EventPointer),
  Naddr(#[serde(serialize_with = "serialize_decoded")] AddressPointer),
  Nsec(#[serde(serialize_with = "redact_key")] SecretKey),
}

// Decoded NIP-19 pointers always expose a relay array, including empty arrays.
// In a standalone pointer a missing relay hint remains optional.
fn serialize_decoded<T: Serialize + RelayHints, S: serde::Serializer>(
  pointer: &T,
  serializer: S,
) -> Result<S::Ok, S::Error> {
  #[derive(Serialize)]
  struct Decoded<'a, T> {
    #[serde(flatten)]
    pointer: &'a T,
    #[serde(skip_serializing_if = "Option::is_none")]
    relays: Option<&'a [String]>,
  }
  Decoded {
    pointer,
    relays: pointer.relays().is_empty().then_some(&[]),
  }
  .serialize(serializer)
}

fn redact_key<S: serde::Serializer>(_key: &SecretKey, serializer: S) -> Result<S::Ok, S::Error> {
  serializer.serialize_str("[REDACTED]")
}

fn decode_tlv(prefix: &str, mut bytes: &[u8]) -> Option<DecodeResult> {
  let mut special = None;
  let mut relays = Vec::new();
  let mut author = None;
  let mut kind = None;
  while let Some((&ty, rest)) = bytes.split_first() {
    let (&len, rest) = rest.split_first()?;
    let (value, remaining) = rest.split_at_checked(len as usize)?;
    bytes = remaining;
    match ty {
      0 if special.is_none() => special = Some(value),
      1 => relays.push(String::from_utf8_lossy(value).into_owned()),
      2 if author.is_none() && prefix != "nprofile" => {
        if value.len() != 32 {
          return None;
        }
        author = Some(hex::encode(value));
      }
      3 if kind.is_none() && prefix != "nprofile" => {
        kind = Some(u32::from_be_bytes(value.try_into().ok()?) as u64)
      }
      _ => {}
    }
  }
  let special = special?;
  match prefix {
    "naddr" => Some(DecodeResult::Naddr(AddressPointer {
      kind: kind?,
      pubkey: author?,
      identifier: String::from_utf8_lossy(special).into_owned(),
      relays,
    })),
    "nevent" if special.len() == 32 => Some(DecodeResult::Nevent(EventPointer {
      id: hex::encode(special),
      author,
      kind,
      relays,
    })),
    "nprofile" if special.len() == 32 => Some(DecodeResult::Nprofile(ProfilePointer {
      pubkey: hex::encode(special),
      relays,
    })),
    _ => None,
  }
}

// Match nostr-tools' 5000-character bound for relay-rich NIP-19 pointers.
pub(crate) enum Nip19Bech32 {}
impl Checksum for Nip19Bech32 {
  type MidstateRepr = <Bech32 as Checksum>::MidstateRepr;
  const CODE_LENGTH: usize = 5000;
  const CHECKSUM_LENGTH: usize = Bech32::CHECKSUM_LENGTH;
  const GENERATOR_SH: [Self::MidstateRepr; 5] = Bech32::GENERATOR_SH;
  const TARGET_RESIDUE: Self::MidstateRepr = Bech32::TARGET_RESIDUE;
}

pub fn decode_pointer(input: &str) -> Option<DecodeResult> {
  let parsed = CheckedHrpstring::new::<Nip19Bech32>(input).ok()?;
  parsed.validate_segwit_padding().ok()?;
  let bytes = zeroize::Zeroizing::new(parsed.byte_iter().collect::<Vec<_>>());
  match parsed.hrp().as_str().to_ascii_lowercase().as_str() {
    "nsec" => SecretKey::from_slice(&bytes).ok().map(DecodeResult::Nsec),
    "note" if bytes.len() == 32 => Some(DecodeResult::Note(hex::encode(&bytes))),
    "npub" if bytes.len() == 32 => Some(DecodeResult::Npub(hex::encode(&bytes))),
    prefix @ ("naddr" | "nevent" | "nprofile") => decode_tlv(prefix, &bytes),
    _ => None,
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("Expected a valid {0} pointer")]
pub struct InvalidNip19(&'static str);

// Typed NIP-19 strings keep independently encoded references distinct.
// Check the complete payload on input, including checksum and TLV lengths.
macro_rules! encoded_pointer {
  ($name:ident, $payload:ty, $variant:ident, $encode:ident, $prefix:literal) => {
    #[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
    #[serde(try_from = "String")]
    pub struct $name(String);

    impl $name {
      pub fn encode(value: &$payload) -> Option<Self> {
        $encode(value).map(Self)
      }
    }

    impl TryFrom<String> for $name {
      type Error = InvalidNip19;
      fn try_from(mut input: String) -> Result<Self, Self::Error> {
        if matches!(decode_pointer(&input), Some(DecodeResult::$variant(_))) {
          input.make_ascii_lowercase();
          Ok(Self(input))
        } else {
          Err(InvalidNip19($prefix))
        }
      }
    }

    impl std::str::FromStr for $name {
      type Err = InvalidNip19;
      fn from_str(input: &str) -> Result<Self, Self::Err> {
        Self::try_from(input.to_owned())
      }
    }

    impl std::ops::Deref for $name {
      type Target = str;
      fn deref(&self) -> &str {
        &self.0
      }
    }

    impl From<$name> for String {
      fn from(value: $name) -> String {
        value.0
      }
    }
  };
}

encoded_pointer!(NAddr, AddressPointer, Naddr, naddr_encode, "naddr");
encoded_pointer!(NEvent, EventPointer, Nevent, nevent_encode, "nevent");
encoded_pointer!(
  NProfile,
  ProfilePointer,
  Nprofile,
  nprofile_encode,
  "nprofile"
);
encoded_pointer!(NPub, str, Npub, npub_encode, "npub");

fn encode_bytes(hrp: &str, bytes: &[u8]) -> Option<String> {
  let prefix = Hrp::parse(hrp).expect("fixed NIP-19 prefix");
  bech32::encode::<Nip19Bech32>(prefix, bytes).ok()
}

fn key_bytes(key: &str) -> Option<[u8; 32]> {
  let mut bytes = [0u8; 32];
  hex::decode_to_slice(key, &mut bytes).ok()?;
  Some(bytes)
}

pub fn npub_encode(pubkey: &str) -> Option<String> {
  encode_bytes("npub", &key_bytes(pubkey)?)
}
pub fn note_encode(id: &str) -> Option<String> {
  encode_bytes("note", &key_bytes(id)?)
}
pub fn nsec_encode(key: &SecretKey) -> Option<String> {
  encode_bytes("nsec", key.as_secret_bytes())
}

// Nostr-tools serializes TLV keys in descending order. Preserve relay spelling,
// order, and duplicates for interoperability, even when a hint is not dialable.
fn encode_tlv(
  prefix: &str,
  special: &[u8],
  relays: &[String],
  author: Option<&str>,
  kind: Option<u64>,
) -> Option<String> {
  let mut bytes = Vec::new();
  if let Some(kind) = kind {
    bytes.extend([3, 4]);
    bytes.extend(u32::try_from(kind).ok()?.to_be_bytes());
  }
  if let Some(author) = author {
    bytes.extend([2, 32]);
    bytes.extend(key_bytes(author)?);
  }
  let mut push = |ty: u8, value: &[u8]| {
    let len = u8::try_from(value.len()).ok()?;
    if bytes.len() + 2 + value.len() > Nip19Bech32::CODE_LENGTH * 5 / 8 {
      return None;
    }
    bytes.extend([ty, len]);
    bytes.extend(value);
    Some(())
  };
  for hint in relays {
    push(1, hint.as_bytes())?;
  }
  push(0, special)?;
  encode_bytes(prefix, &bytes)
}

pub fn naddr_encode(p: &AddressPointer) -> Option<String> {
  encode_tlv(
    "naddr",
    p.identifier.as_bytes(),
    &p.relays,
    Some(&p.pubkey),
    Some(p.kind),
  )
}

pub fn nevent_encode(p: &EventPointer) -> Option<String> {
  encode_tlv(
    "nevent",
    &key_bytes(&p.id)?,
    &p.relays,
    p.author.as_deref(),
    p.kind,
  )
}

pub fn nprofile_encode(p: &ProfilePointer) -> Option<String> {
  encode_tlv("nprofile", &key_bytes(&p.pubkey)?, &p.relays, None, None)
}

pub fn encode_decode_result(result: &DecodeResult) -> Option<String> {
  match result {
    DecodeResult::Note(id) => note_encode(id),
    DecodeResult::Npub(key) => npub_encode(key),
    DecodeResult::Nsec(key) => nsec_encode(key),
    DecodeResult::Naddr(pointer) => naddr_encode(pointer),
    DecodeResult::Nevent(pointer) => nevent_encode(pointer),
    DecodeResult::Nprofile(pointer) => nprofile_encode(pointer),
  }
}

pub trait EncodePointer {
  fn encode_pointer(&self) -> Option<String>;
}

impl EncodePointer for EventPointer {
  fn encode_pointer(&self) -> Option<String> {
    nevent_encode(self)
  }
}
impl EncodePointer for AddressPointer {
  fn encode_pointer(&self) -> Option<String> {
    naddr_encode(self)
  }
}
impl EncodePointer for ProfilePointer {
  fn encode_pointer(&self) -> Option<String> {
    nprofile_encode(self)
  }
}

pub fn encode_pointer(pointer: &impl EncodePointer) -> Option<String> {
  pointer.encode_pointer()
}

pub fn get_pubkey_from_decode_result(result: &DecodeResult) -> Option<String> {
  match result {
    DecodeResult::Nprofile(pointer) => Some(pointer.pubkey.clone()),
    DecodeResult::Npub(key) => Some(key.clone()),
    DecodeResult::Naddr(pointer) => Some(pointer.pubkey.clone()),
    DecodeResult::Nsec(key) => Some(Keys::new(key.clone()).public_key().to_hex()),
    _ => None,
  }
}

pub fn get_relays_from_decode_result(result: &DecodeResult) -> Option<&[String]> {
  match result {
    DecodeResult::Nprofile(pointer) => Some(&pointer.relays),
    DecodeResult::Nevent(pointer) => Some(&pointer.relays),
    DecodeResult::Naddr(pointer) => Some(&pointer.relays),
    _ => None,
  }
}

pub fn decode_profile_pointer(input: &str) -> Option<ProfilePointer> {
  let result = decode_pointer(input)?;
  Some(ProfilePointer {
    pubkey: get_pubkey_from_decode_result(&result)?,
    relays: get_relays_from_decode_result(&result)
      .unwrap_or_default()
      .into(),
  })
}

pub fn decode_event_pointer(input: &str) -> Option<EventPointer> {
  match decode_pointer(input)? {
    DecodeResult::Nevent(p) => Some(p),
    DecodeResult::Note(id) => Some(id.into()),
    _ => None,
  }
}

pub fn decode_address_pointer(input: &str) -> Option<AddressPointer> {
  match decode_pointer(input)? {
    DecodeResult::Naddr(p) => Some(p),
    _ => None,
  }
}

pub fn normalize_to_profile_pointer(input: &str) -> Option<ProfilePointer> {
  if is_hex_key(input) {
    Some(input.to_ascii_lowercase().into())
  } else {
    decode_profile_pointer(input)
  }
}
pub fn normalize_to_pubkey(input: &str) -> Option<String> {
  Some(normalize_to_profile_pointer(input)?.pubkey)
}
pub fn normalize_to_event_pointer(input: &str) -> Option<EventPointer> {
  if is_hex_key(input) {
    Some(input.to_ascii_lowercase().into())
  } else {
    decode_event_pointer(input)
  }
}
pub fn normalize_to_address_pointer(input: &str) -> Option<AddressPointer> {
  if input.contains(':') {
    parse_replaceable_address(input, false)
  } else {
    decode_address_pointer(input)
  }
}
pub fn get_content_pointers(content: &str) -> Vec<DecodeResult> {
  nostr_links(content).filter_map(decode_pointer).collect()
}
