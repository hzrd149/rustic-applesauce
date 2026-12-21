use super::{first, named, part, text};
use crate::Event;
use crate::event::StoreEvent;
use crate::helpers::{
  AddressPointer, AsTags, ensure_protocol, parse_replaceable_address,
  parse_unsigned_integer_prefix, strip_invisible_char,
};
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::sync::LazyLock;
use url::Url;

pub const BLOSSOM_SERVER_LIST_KIND: u64 = 10063;
pub const FILE_MESSAGE_KIND: u64 = 15;
pub const PICTURE_POST_KIND: u64 = 20;
pub const MEDIA_ATTACHMENTS_SYMBOL: &str = "media-attachments";

pub fn normalize_blossom_server(
  server: &(impl AsRef<str> + ?Sized),
) -> Result<Url, url::ParseError> {
  Url::parse(&ensure_protocol(server.as_ref(), "https:"))?.join("/")
}

pub fn are_blossom_servers_equal(
  a: &(impl AsRef<str> + ?Sized),
  b: &(impl AsRef<str> + ?Sized),
) -> bool {
  normalize_blossom_server(a).is_ok_and(|left| normalize_blossom_server(b) == Ok(left))
}

pub fn is_sha256(input: &str) -> bool {
  input.len() == 64
    && input
      .bytes()
      .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}

pub fn get_blossom_servers_from_list(event: &(impl AsTags + ?Sized)) -> Vec<Url> {
  named(event.as_tags(), "server")
    .filter_map(|t| Url::parse(part(t, 1)?).ok()?.join("/").ok())
    .collect()
}

// When mixing URLs and strings, keep the first occurrence's representation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BlossomEndpoint {
  Text(String),
  Url(Url),
}
impl AsRef<str> for BlossomEndpoint {
  fn as_ref(&self) -> &str {
    match self {
      Self::Text(text) => text,
      Self::Url(url) => url.as_str(),
    }
  }
}

pub trait BlossomServer {
  type Output: AsRef<str>;
  fn normalized(&self) -> Result<Option<Self::Output>, url::ParseError>;
}
impl BlossomServer for BlossomEndpoint {
  type Output = Self;
  fn normalized(&self) -> Result<Option<Self>, url::ParseError> {
    match self {
      Self::Text(text) => Ok(text.normalized()?.map(Self::Text)),
      Self::Url(url) => Ok(url.normalized()?.map(Self::Url)),
    }
  }
}
impl BlossomServer for str {
  type Output = String;
  fn normalized(&self) -> Result<Option<String>, url::ParseError> {
    Ok(Some(normalize_blossom_server(self)?.into()))
  }
}
impl BlossomServer for String {
  type Output = String;
  fn normalized(&self) -> Result<Option<String>, url::ParseError> {
    self.as_str().normalized()
  }
}
impl BlossomServer for Url {
  type Output = Url;
  fn normalized(&self) -> Result<Option<Url>, url::ParseError> {
    self.join("/").map(Some)
  }
}
impl<T: BlossomServer + ?Sized> BlossomServer for &T {
  type Output = T::Output;
  fn normalized(&self) -> Result<Option<Self::Output>, url::ParseError> {
    T::normalized(*self)
  }
}
impl<T: BlossomServer> BlossomServer for Option<T> {
  type Output = T::Output;
  fn normalized(&self) -> Result<Option<Self::Output>, url::ParseError> {
    Ok(
      self
        .as_ref()
        .map(BlossomServer::normalized)
        .transpose()?
        .flatten(),
    )
  }
}
pub fn merge_blossom_servers<S: BlossomServer>(
  servers: impl IntoIterator<Item = S>,
) -> Result<Vec<S::Output>, url::ParseError> {
  let mut seen = HashSet::new();
  let mut merged = Vec::new();
  for server in servers {
    let Some(root) = server.normalized()? else {
      continue;
    };
    if seen.insert(root.as_ref().to_owned()) {
      merged.push(root);
    }
  }
  Ok(merged)
}

pub use merge_blossom_servers as blossom_servers;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParsedBlossomUri {
  pub sha256: String,
  pub ext: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub size: Option<u64>,
  pub servers: Vec<String>,
  pub authors: Vec<String>,
}

pub fn parse_blossom_uri(uri: &(impl AsRef<str> + ?Sized)) -> Option<ParsedBlossomUri> {
  parse_blossom_reference(uri.as_ref())
}

fn parse_blossom_reference(uri: &str) -> Option<ParsedBlossomUri> {
  let url = Url::parse(uri).ok()?;
  let (hash, ext) = url.path().split_once('.')?;
  if url.scheme() != "blossom" || !is_sha256(hash) || ext.is_empty() {
    return None;
  }
  let mut parsed = ParsedBlossomUri {
    sha256: hash.into(),
    ext: ext.into(),
    ..Default::default()
  };
  let mut saw_size = false;
  for (name, value) in url.query_pairs() {
    match name.as_ref() {
      "xs" => parsed.servers.push(value.into_owned()),
      "as" => parsed.authors.push(value.into_owned()),
      "sz" if !saw_size => {
        saw_size = true;
        parsed.size = blob_size(&value);
      }
      _ => {}
    }
  }
  Some(parsed)
}

fn blob_size(input: &str) -> Option<u64> {
  // BUD-10 sizes use Number(), not parseInt(). Reject numeric prefixes
  // with trailing junk and allow integral values in exponential notation.
  let text = input.trim_matches(|c: char| c.is_whitespace() || c == '\u{feff}');
  let radix = match text.as_bytes() {
    [b'0', b'x' | b'X', ..] => 16,
    [b'0', b'o' | b'O', ..] => 8,
    [b'0', b'b' | b'B', ..] => 2,
    _ => {
      let n: f64 = text.parse().ok()?;
      return (n > 0.0 && n < u64::MAX as f64 && n.fract() == 0.0).then_some(n as u64);
    }
  };
  let digits = &text[2..];
  if digits.starts_with('+') {
    return None;
  }
  u64::from_str_radix(digits, radix).ok().filter(|n| *n > 0)
}

pub fn encode_blossom_uri(data: &ParsedBlossomUri) -> Result<String, url::ParseError> {
  let ext = if data.ext.is_empty() {
    "bin"
  } else {
    &data.ext
  };
  let mut uri = Url::parse(&format!("blossom:{}.{}", data.sha256, ext))?;
  if !data.servers.is_empty() || !data.authors.is_empty() || data.size.is_some() {
    let mut query = uri.query_pairs_mut();
    for server in &data.servers {
      query.append_pair("xs", server);
    }
    for author in &data.authors {
      query.append_pair("as", author);
    }
    if let Some(size) = data.size {
      query.append_pair("sz", &size.to_string());
    }
  }
  Ok(uri.into())
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Emoji {
  pub shortcode: String,
  pub url: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub address: Option<AddressPointer>,
}

pub fn get_emoji_tag<'a>(tags: &'a (impl AsTags + ?Sized), code: &str) -> Option<&'a [String]> {
  let code = code.strip_prefix(':').unwrap_or(code);
  let code = code.strip_suffix(':').unwrap_or(code).to_lowercase();
  named(tags.as_tags(), "emoji").find(|t| t.len() >= 3 && t[1].to_lowercase() == code)
}

pub fn get_emoji_from_tags(tags: &(impl AsTags + ?Sized), code: &str) -> Option<Emoji> {
  let tag = get_emoji_tag(tags, code)?;
  Some(Emoji {
    shortcode: tag[1].clone(),
    url: tag[2].clone(),
    address: part(tag, 3).and_then(|a| parse_replaceable_address(a, false)),
  })
}

pub fn get_reaction_emoji(event: &Event) -> Option<Emoji> {
  let inner = event.content.trim().strip_prefix(':')?.strip_suffix(':')?;
  if inner.is_empty() || inner.contains(['\n', '\r', '\u{2028}', '\u{2029}']) {
    return None;
  }
  // The TS matcher captures one colon from ":::" and getEmojiTag strips it.
  get_emoji_from_tags(event, inner.trim_matches(':'))
}

pub fn get_hashtag_tag<'a>(
  tags: &'a (impl AsTags + ?Sized),
  hashtag: &str,
) -> Option<&'a [String]> {
  let key = strip_invisible_char(&hashtag.strip_prefix('#').unwrap_or(hashtag).to_lowercase());
  named(tags.as_tags(), "t")
    .find(|t| part(t, 1).is_some_and(|s| strip_invisible_char(&s.to_lowercase()) == key))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContentWarning<'a> {
  Unspecified,
  Reason(&'a str),
}

pub fn get_content_warning(event: &Event) -> Option<ContentWarning<'_>> {
  let tag = first(&event.tags, "content-warning")?;
  Some(part(tag, 1).map_or(ContentWarning::Unspecified, ContentWarning::Reason))
}

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct FileMetadataFields {
  #[serde(skip_serializing_if = "Option::is_none")]
  pub url: Option<String>,
  #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
  pub mime_type: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub sha256: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub original_sha256: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub size: Option<u64>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub dimensions: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub magnet: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub infohash: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub thumbnail: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub image: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub summary: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub alt: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub blurhash: Option<String>,
  #[serde(skip_serializing_if = "Vec::is_empty")]
  pub fallback: Vec<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub encryption_algorithm: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub decryption_key: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub decryption_nonce: Option<String>,
}

impl std::fmt::Debug for FileMetadataFields {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    f.debug_struct("FileMetadataFields")
      .field("mime_type", &self.mime_type)
      .field("size", &self.size)
      .field("encrypted", &is_encrypted_file(self))
      .finish_non_exhaustive()
  }
}

pub type MediaAttachment = FileMetadataFields;
pub type FileDecryptionFields = FileMetadataFields;

pub fn is_encrypted_file(file: &FileMetadataFields) -> bool {
  file.decryption_key.as_ref().is_some_and(|s| !s.is_empty())
    && file
      .decryption_nonce
      .as_ref()
      .is_some_and(|s| !s.is_empty())
}

pub fn is_valid_file_metadata(event: &Event) -> bool {
  event.kind == 1063 && text(event, "url").is_some()
}

fn parse_fields<'a>(fields: impl IntoIterator<Item = (&'a str, &'a str)>) -> FileMetadataFields {
  let mut meta = FileMetadataFields::default();
  for (name, value) in fields {
    let string = || (!value.is_empty()).then(|| value.to_owned());
    match name {
      "url" => meta.url = Some(value.into()),
      "m" => meta.mime_type = string(),
      "x" => meta.sha256 = string(),
      "ox" => meta.original_sha256 = string(),
      "size" => meta.size = parse_unsigned_integer_prefix(value),
      "dim" => meta.dimensions = string(),
      "magnet" => meta.magnet = string(),
      "i" => meta.infohash = string(),
      "thumb" => meta.thumbnail = string(),
      "image" => meta.image = string(),
      "summary" => meta.summary = string(),
      "alt" => meta.alt = string(),
      "blurhash" => meta.blurhash = string(),
      "fallback" => meta.fallback.push(value.into()),
      "encryption-algorithm" => meta.encryption_algorithm = string(),
      "decryption-key" => meta.decryption_key = string(),
      "decryption-nonce" => meta.decryption_nonce = string(),
      _ => {}
    }
  }
  meta
}

fn pairs(tags: &[Vec<String>]) -> impl Iterator<Item = (&str, &str)> {
  tags
    .iter()
    .filter_map(|t| Some((t.first()?.as_str(), t.get(1)?.as_str())))
}

pub fn parse_file_metadata_tags(tags: &[Vec<String>]) -> FileMetadataFields {
  parse_fields(pairs(tags))
}

pub fn get_file_metadata_from_imeta_tag(tag: &[String]) -> FileMetadataFields {
  parse_fields(tag.iter().skip(1).filter_map(|s| {
    let (name, value) = s.split_once(char::is_whitespace)?;
    (!name.is_empty() && !value.is_empty()).then_some((name, value))
  }))
}

pub fn get_media_attachments_from_tags(tags: &[Vec<String>]) -> Vec<FileMetadataFields> {
  named(tags, "imeta")
    .map(get_file_metadata_from_imeta_tag)
    .collect()
}

pub fn get_media_attachments(event: &Event) -> Vec<FileMetadataFields> {
  get_media_attachments_from_tags(&event.tags)
}

pub use get_media_attachments as get_picture_post_attachments;

pub fn get_file_metadata(file: &Event) -> Option<FileMetadataFields> {
  is_valid_file_metadata(file).then(|| parse_file_metadata_tags(&file.tags))
}

pub fn get_sha256_from_url(url: &(impl AsRef<str> + ?Sized)) -> Option<String> {
  get_sha256_from_parsed_url(&Url::parse(url.as_ref()).ok()?)
}

pub fn get_sha256_from_parsed_url(url: &Url) -> Option<String> {
  static HASH: LazyLock<Regex> =
    LazyLock::new(|| Regex::new("[[:xdigit:]]{64}").expect("fixed hash pattern"));
  HASH.find_iter(url.path()).last().map(|m| m.as_str().into())
}

pub fn create_file_metadata_tags(file: &FileMetadataFields) -> Vec<Vec<String>> {
  let mut tags = Vec::new();
  let size = file.size.map(|n| n.to_string());
  for (name, val) in [
    ("url", &file.url),
    ("m", &file.mime_type),
    ("x", &file.sha256),
    ("ox", &file.original_sha256),
    ("size", &size),
    ("dim", &file.dimensions),
    ("magnet", &file.magnet),
    ("i", &file.infohash),
    ("blurhash", &file.blurhash),
    ("thumb", &file.thumbnail),
    ("image", &file.image),
    ("summary", &file.summary),
    ("alt", &file.alt),
  ] {
    if let Some(s) = val.as_ref().filter(|s| !s.is_empty()) {
      tags.push(vec![name.into(), s.clone()]);
    }
  }
  tags.extend(
    file
      .fallback
      .iter()
      .map(|s| vec!["fallback".into(), s.clone()]),
  );
  for (name, val) in [
    ("encryption-algorithm", &file.encryption_algorithm),
    ("decryption-key", &file.decryption_key),
    ("decryption-nonce", &file.decryption_nonce),
  ] {
    if let Some(s) = val.as_ref().filter(|s| !s.is_empty()) {
      tags.push(vec![name.into(), s.clone()]);
    }
  }
  tags
}

pub fn create_imeta_tag_for_attachment(file: &FileMetadataFields) -> Vec<String> {
  let mut tags = vec!["imeta".to_owned()];
  tags.extend(create_file_metadata_tags(file).iter().map(|t| t.join(" ")));
  tags
}

pub fn is_valid_file_message(message: &impl StoreEvent) -> bool {
  let message = message.signing_payload();
  message.kind == FILE_MESSAGE_KIND
    && Url::parse(message.content.trim()).is_ok_and(|u| matches!(u.scheme(), "http" | "https"))
    && message
      .tags
      .iter()
      .any(|t| matches!(part(t, 0), Some("file-type" | "decryption-key")) && part(t, 1).is_some())
}

pub fn get_file_message_metadata(message: &impl StoreEvent) -> Option<FileMetadataFields> {
  if !is_valid_file_message(message) {
    return None;
  }
  let message = message.signing_payload();
  let mut meta = parse_fields(
    pairs(message.tags).map(|(key, value)| (if key == "file-type" { "m" } else { key }, value)),
  );
  meta.url = Some(message.content.trim().to_owned());
  Some(meta)
}

pub fn get_message_attachments(message: &impl StoreEvent) -> Vec<FileMetadataFields> {
  let payload = message.signing_payload();
  if payload.kind == FILE_MESSAGE_KIND {
    get_file_message_metadata(message).into_iter().collect()
  } else {
    get_media_attachments_from_tags(payload.tags)
      .into_iter()
      .filter(|m| m.url.as_ref().is_some_and(|s| !s.is_empty()))
      .collect()
  }
}

#[cfg(test)]
mod tests {
  use super::super::event;
  use super::*;

  #[test]
  fn blossom_normalizes_servers_without_collapsing_ports_or_protocols() {
    assert!(normalize_blossom_server("bad host").is_err());
    assert!(normalize_blossom_server("mailto:abc").is_err());
    assert!(normalize_blossom_server("cdn.example:8080").is_err());
    assert_eq!(
      normalize_blossom_server("127.0.0.1:8080").unwrap().as_str(),
      "https://127.0.0.1:8080/"
    );
    assert_eq!(
      normalize_blossom_server("cdn.example/path?next=https://other.example")
        .unwrap()
        .as_str(),
      "https://cdn.example/"
    );
    assert!(merge_blossom_servers(["valid.test", "bad host"]).is_err());
    assert!(
      merge_blossom_servers([None, Some("a.test"), Some("a.test/path"), Some("bad host")]).is_err()
    );
    assert_eq!(
      merge_blossom_servers([None, Some("a.test"), Some("a.test/path"), Some("b.test")]).unwrap(),
      ["https://a.test/", "https://b.test/"]
    );
    assert!(are_blossom_servers_equal(
      "https://cdn.example/a?b",
      "cdn.example"
    ));
    assert!(!are_blossom_servers_equal(
      "http://cdn.example",
      "https://cdn.example"
    ));
    assert!(!are_blossom_servers_equal(
      "https://cdn.example:8080",
      "cdn.example"
    ));
    let servers = blossom_servers([
      "cdn.example/p",
      "https://cdn.example",
      "http://cdn.example",
      "https://cdn.example:8443/q",
    ])
    .unwrap();
    assert_eq!(
      servers,
      [
        "https://cdn.example/",
        "http://cdn.example/",
        "https://cdn.example:8443/"
      ]
    );
    assert!(blossom_servers(Vec::<Url>::new()).unwrap().is_empty());
    let url = Url::parse("https://cdn.example/path").unwrap();
    assert!(are_blossom_servers_equal(&url, "cdn.example"));
    let normalized_urls: Vec<Url> = merge_blossom_servers([None, Some(url)]).unwrap();
    let raw = [
      "cdn.example/path".to_owned(),
      "https://cdn.example/".to_owned(),
    ];
    let normalized_names: Vec<String> = merge_blossom_servers(&raw).unwrap();
    assert_eq!(normalized_urls[0].as_str(), normalized_names[0]);
    assert_eq!(normalized_names.len(), 1);
    let first = BlossomEndpoint::Text("cdn1.example".into());
    let more = [
      BlossomEndpoint::Text("cdn2.example/path".into()),
      BlossomEndpoint::Url(Url::parse("https://cdn1.example/other").unwrap()),
    ];
    let last = BlossomEndpoint::Url(Url::parse("https://cdn3.example").unwrap());
    for bad in [
      BlossomEndpoint::Text("bad host".into()),
      BlossomEndpoint::Url(Url::parse("mailto:alice@example.com").unwrap()),
    ] {
      assert!(merge_blossom_servers([last.clone(), bad]).is_err());
    }
    assert_eq!(
      blossom_servers(std::iter::once(first).chain(more).chain([last.clone()])).unwrap(),
      [
        BlossomEndpoint::Text("https://cdn1.example/".into()),
        BlossomEndpoint::Text("https://cdn2.example/".into()),
        last,
      ]
    );
    assert_eq!(BLOSSOM_SERVER_LIST_KIND, 10063);
    assert!(blossom_servers(["http://"]).is_err());
    let list = event(
      BLOSSOM_SERVER_LIST_KIND,
      &[
        &["server", "https://cdn.example/p"],
        &["server", "invalid"],
        &["server"],
        &["other"],
      ],
    );
    assert_eq!(get_blossom_servers_from_list(&list), normalized_urls);
    assert_eq!(get_blossom_servers_from_list(&list.tags), normalized_urls);
  }

  #[test]
  fn bud10_preserves_repeated_hints_order_and_sizes() {
    let hash = "a".repeat(64);
    assert!(is_sha256(&hash));
    assert!(!is_sha256(&hash.to_uppercase()));
    let mut expected = ParsedBlossomUri {
      sha256: hash.clone(),
      ext: "tar.gz".into(),
      size: Some(12),
      servers: vec!["cdn".into(), "https://host/".into()],
      authors: vec!["bob".into(), "alice".into()],
    };
    let encoded =
      format!("blossom:{hash}.tar.gz?xs=cdn&xs=https%3A%2F%2Fhost%2F&as=bob&as=alice&sz=12");
    assert_eq!(encode_blossom_uri(&expected).unwrap(), encoded);
    assert_eq!(parse_blossom_uri(&encoded), Some(expected.clone()));
    let single =
      parse_blossom_uri(&format!("blossom:{hash}.pdf?xs=cdn.example.com&as=alice")).unwrap();
    assert_eq!(single.servers, ["cdn.example.com"]);
    assert_eq!(single.authors, ["alice"]);
    expected.ext.clear();
    expected.size = None;
    expected.servers.clear();
    expected.authors.clear();
    assert_eq!(
      encode_blossom_uri(&expected).unwrap(),
      format!("blossom:{hash}.bin")
    );
    for ext in ["pdf", "bin"] {
      expected.ext = ext.into();
      let uri = Url::parse(&format!("blossom:{hash}.{ext}")).unwrap();
      assert_eq!(parse_blossom_uri(&uri), Some(expected.clone()));
      assert_eq!(encode_blossom_uri(&expected).unwrap(), uri.as_str());
    }
    for input in [
      "a",
      "https://example.net/f.png",
      "blossom:abc.png",
      &format!("blossom:{}", hash),
      &format!("blossom:{hash}."),
      &format!("blossom:{}.bin", hash.to_uppercase()),
    ] {
      assert_eq!(parse_blossom_uri(input), None);
    }
    for size in ["0", "-3", "1.5", "bad", "0x0", "0x+1", "0x%2B1", "0x1junk"] {
      assert_eq!(
        parse_blossom_uri(&format!("blossom:{hash}.bin?sz={size}&sz=7"))
          .unwrap()
          .size,
        None
      );
    }
    for (size, bytes) in [("0x20", 32), ("0O20", 16), ("0b1010", 10), ("1e2", 100)] {
      assert_eq!(
        parse_blossom_uri(&format!("blossom:{hash}.bin?sz={size}"))
          .unwrap()
          .size,
        Some(bytes)
      );
    }
    expected.ext = "图#preview".into();
    expected.servers.push("cdn".into());
    assert_eq!(
      encode_blossom_uri(&expected).unwrap(),
      format!("blossom:{hash}.%E5%9B%BE?xs=cdn#preview")
    );
    expected.sha256 = "//[".into();
    assert!(encode_blossom_uri(&expected).is_err());
  }

  #[test]
  fn emoji_and_hashtag_matching_preserve_tag_text_and_addresses() {
    assert_eq!(
      get_reaction_emoji(&Event {
        content: ":open".into(),
        ..event(7, &[])
      }),
      None
    );
    let key = "f".repeat(64);
    let mut reaction = event(
      7,
      &[
        &["emoji", "foo"],
        &[
          "emoji",
          "Foo",
          "https://cdn.example/foo",
          &format!("30030:{key}:smiles"),
        ],
        &["emoji", "no-pack", "x", "bogus"],
        &["t"],
        &["t", "N\u{200b}ostr"],
        &["content-warning"],
      ],
    );
    assert_eq!(get_emoji_tag(&reaction.tags, ":foo:").unwrap()[1], "Foo");
    assert_eq!(
      get_emoji_from_tags(&reaction.tags, "no-pack")
        .unwrap()
        .address,
      None
    );
    assert_eq!(get_emoji_from_tags(&reaction.tags, "other"), None);
    assert_eq!(get_reaction_emoji(&reaction), None);
    reaction.content = "::".into();
    assert_eq!(get_reaction_emoji(&reaction), None);
    reaction.content = "  ::Foo:: ".into();
    let emoji = get_reaction_emoji(&reaction).unwrap();
    assert_eq!(emoji.address.unwrap().identifier, "smiles");
    assert_eq!(
      get_hashtag_tag(&reaction.tags, "#nostr").unwrap()[1],
      "N\u{200b}ostr"
    );
    assert_eq!(
      get_content_warning(&reaction),
      Some(ContentWarning::Unspecified)
    );
    let reason = event(
      1,
      &[&["content-warning", "loud"], &["content-warning", "quiet"]],
    );
    assert_eq!(
      get_content_warning(&reason),
      Some(ContentWarning::Reason("loud"))
    );
    assert_eq!(get_content_warning(&event(1, &[])), None);
    assert_eq!(
      get_content_warning(&event(1, &[&["content-warning", ""]])),
      Some(ContentWarning::Unspecified)
    );
    reaction
      .tags
      .push(vec!["emoji".into(), "".into(), "empty.png".into()]);
    for input in ["", "+", "-", "👍", "🔥", ":", "::", " a", ":foo\nbar:"] {
      reaction.content = input.into();
      assert!(get_reaction_emoji(&reaction).is_none());
    }
    reaction.content = ":::".into();
    assert_eq!(get_reaction_emoji(&reaction).unwrap().url, "empty.png");
    for tags in [vec![], vec![vec!["emoji".into(), "foo".into()]]] {
      let missing = Event {
        content: ":foo:".into(),
        tags,
        ..event(7, &[])
      };
      assert_eq!(get_reaction_emoji(&missing), None);
    }
    for input in [":foo:", " :FOO: ", "::foo::", "\n:foo:\r\n"] {
      reaction.content = input.into();
      assert_eq!(
        get_reaction_emoji(&reaction),
        get_emoji_from_tags(&reaction, "foo")
      );
    }
  }

  #[test]
  fn file_metadata_uses_last_value_and_preserves_every_fallback() {
    let hash = "b".repeat(64);
    let mut file = event(
      1063,
      &[
        &["url", "https://example.net/file"],
        &["m", "image/gif"],
        &["x", &hash],
        &["ox", "original"],
        &["size", "0 bytes"],
        &["dim", "12x18"],
        &["magnet", "url"],
        &["i", "infohash"],
        &["blurhash", "blur"],
        &["thumb", "old"],
        &["thumb", "new"],
        &["image", "big"],
        &["summary", "a long summary"],
        &["alt", "image description"],
        &["fallback", "first"],
        &["fallback", "second"],
        &["encryption-algorithm", "aes-gcm"],
        &["decryption-key", "sensitive"],
        &["decryption-nonce", "nonce"],
        &["unknown", "tag"],
        &["url-only"],
        &[],
      ],
    );
    let meta = get_file_metadata(&file).unwrap();
    assert!(is_valid_file_metadata(&file));
    assert_eq!(meta.size, Some(0));
    assert_eq!(
      parse_file_metadata_tags(&[vec!["size".into(), "0x100 bytes".into()]]).size,
      Some(256)
    );
    assert_eq!(meta.thumbnail.as_deref(), Some("new"));
    assert_eq!(meta.fallback, ["first", "second"]);
    assert!(is_encrypted_file(&meta));
    assert!(!format!("{meta:?}").contains("sensitive"));
    let serialized = serde_json::to_value(&meta).unwrap();
    assert_eq!(serialized["type"], "image/gif");
    assert_eq!(serialized["decryptionNonce"], "nonce");
    assert_eq!(
      parse_file_metadata_tags(&create_file_metadata_tags(&meta)),
      meta
    );
    let imeta = create_imeta_tag_for_attachment(&meta);
    assert!(imeta.contains(&"decryption-key sensitive".into()));
    assert_eq!(get_file_metadata_from_imeta_tag(&imeta), meta);
    file.tags = vec![
      imeta,
      vec!["imeta".into(), "orphan".into(), "x ".into(), " k".into()],
    ];
    assert!(!is_valid_file_metadata(&file));
    assert!(get_file_metadata(&file).is_none());
    assert_eq!(
      get_picture_post_attachments(&file),
      [meta.clone(), FileMetadataFields::default()]
    );
    assert_eq!(PICTURE_POST_KIND, 20);
    file.kind = PICTURE_POST_KIND;
    assert_eq!(
      get_media_attachments(&file),
      get_picture_post_attachments(&file)
    );
    file.kind = 14;
    assert_eq!(get_message_attachments(&file), [meta]);
    assert_eq!(
      get_sha256_from_url(&format!(
        "https://example.net/{hash}/{}.jpg?ignore={hash}",
        hash.to_uppercase()
      )),
      Some(hash.to_uppercase())
    );
    let parsed = Url::parse(&format!(
      "https://example.net/{hash}/a?ignore={}",
      "a".repeat(64)
    ))
    .unwrap();
    assert_eq!(get_sha256_from_url(&parsed), Some(hash.clone()));
    assert_eq!(get_sha256_from_url(parsed.as_str()), Some(hash.clone()));
    assert_eq!(get_sha256_from_url("invalid"), None);
    assert_eq!(get_sha256_from_parsed_url(&parsed), Some(hash));
  }

  #[test]
  fn distinguishes_kind_15_file_messages_and_receipts() {
    assert_eq!(FILE_MESSAGE_KIND, 15);
    let mut message = event(
      FILE_MESSAGE_KIND,
      &[&["x", "hex"], &["file-type", "text/plain"]],
    );
    message.content = "  https://example.net/file  ".into();
    let file = get_message_attachments(&message).pop().unwrap();
    let rumor: crate::helpers::Rumor =
      serde_json::from_value(serde_json::to_value(&message).unwrap()).unwrap();
    assert!(is_valid_file_message(&rumor));
    assert_eq!(get_message_attachments(&rumor), std::slice::from_ref(&file));
    assert_eq!(get_file_message_metadata(&message), Some(file.clone()));
    assert_eq!(file.url.as_deref(), Some("https://example.net/file"));
    assert_eq!(file.mime_type.as_deref(), Some("text/plain"));
    assert!(!is_encrypted_file(&file));
    assert_eq!(create_file_metadata_tags(&file).len(), 3);
    message.tags.pop();
    assert!(get_message_attachments(&message).is_empty());
    message
      .tags
      .push(vec!["decryption-key".into(), "ab".into()]);
    assert!(is_valid_file_message(&message));
    message.content = "ftp://example.net/p".into();
    assert!(!is_valid_file_message(&message));
    message.content = "seen".into();
    message.tags = vec![vec!["e".into(), "f".repeat(64)]];
    assert!(!is_valid_file_message(&message));
    assert!(!super::super::is_wrapped_message(&message));
    assert!(get_message_attachments(&message).is_empty());
  }
}
