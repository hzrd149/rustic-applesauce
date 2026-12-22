use ::url::{ParseError, Position, Url};
use indexmap::IndexSet;
use regex::Regex;
use std::{cell::RefCell, sync::LazyLock};

pub const IMAGE_EXT: &[&str] = &[".svg", ".gif", ".png", ".jpg", ".jpeg", ".webp", ".avif"];
pub const VIDEO_EXT: &[&str] = &[".mp4", ".mkv", ".webm", ".mov"];
pub const STREAM_EXT: &[&str] = &[".m3u8"];
pub const AUDIO_EXT: &[&str] = &[".mp3", ".wav", ".ogg", ".aac", ".m4a"];

pub fn convert_to_url(input: &str) -> Result<Url, ParseError> {
  Url::parse(input)
}

// Keep only bare relay origins. Credentials, invite paths, query strings,
// fragments and oversized inputs never become retained keys. Worker-local
// ownership avoids a shared lock in the relay selection and hint hot paths.
thread_local! {
  static RELAY_ORIGINS: RefCell<super::Lru<Url>> = RefCell::new(super::Lru::new(1024));
}

fn parse_url(input: &str) -> Result<Url, ParseError> {
  let bare_origin = input.len() <= 4096
    && input.split_once("://").is_some_and(|(scheme, rest)| {
      (scheme.eq_ignore_ascii_case("ws") || scheme.eq_ignore_ascii_case("wss"))
        && !rest
          .strip_suffix('/')
          .unwrap_or(rest)
          .contains(['@', '/', '\\', '?', '#'])
    });
  if !bare_origin {
    return convert_to_url(input);
  }
  RELAY_ORIGINS.with_borrow_mut(|cache| {
    if let Some(origin) = cache.get(input) {
      return Ok(origin.clone());
    }
    let origin = convert_to_url(input)?;
    cache.set(input, origin.clone());
    Ok(origin)
  })
}

// Node's URL parser preserves ASCII xn-- labels without validating their
// decoded Unicode. The url crate checks IDNA even for those labels. Keep that
// difference local to string operations. A typed Url still needs to pass the
// caller's native host checks, and must never carry a substitute hostname.
struct ParsedUrl {
  parts: Url,
  ascii_host: Option<String>,
}

impl ParsedUrl {
  fn parse(input: &str) -> Result<Self, ParseError> {
    let parts = match parse_url(input) {
      Err(ParseError::IdnaError) => return Self::parse_ascii_host(input),
      result => result?,
    };
    Ok(Self {
      parts,
      ascii_host: None,
    })
  }

  fn parse_ascii_host(input: &str) -> Result<Self, ParseError> {
    static ASCII_HOST: LazyLock<Regex> = LazyLock::new(|| {
      Regex::new(r"(?i)^[\x00- ]*[a-z]+://(?:[^/?#\\]*@)?((?-u:(?:[a-z0-9_-]*\.)*xn--[a-z0-9._-]*))(?:[:/?#\\]|$)")
        .expect("ASCII URL host")
    });
    let host = ASCII_HOST
      .captures(input)
      .and_then(|m| m.get(1))
      .ok_or(ParseError::IdnaError)?;
    let ascii_host = host.as_str().to_ascii_lowercase();
    let mut masked = input.to_owned();
    // Let the same parser handle the credentials, numeric final labels,
    // port, dot segments, escaping and default path in both cases.
    masked.replace_range(host.range(), &ascii_host.replace("xn--", "xn__"));
    Ok(Self {
      parts: Url::parse(&masked)?,
      ascii_host: Some(ascii_host),
    })
  }

  fn serialize(self) -> String {
    match self.ascii_host {
      Some(host) => format!(
        "{}{host}{}",
        &self.parts[..Position::BeforeHost],
        &self.parts[Position::AfterHost..]
      ),
      None => self.parts.into(),
    }
  }
}

pub fn serialize_url(input: &str) -> Result<String, ParseError> {
  ParsedUrl::parse(input).map(ParsedUrl::serialize)
}

pub fn get_url_hostname(input: &str) -> Result<String, ParseError> {
  let url = ParsedUrl::parse(input)?;
  Ok(
    url
      .ascii_host
      .unwrap_or_else(|| url.parts.host_str().unwrap_or_default().into()),
  )
}

pub fn get_url_pathname(input: &str) -> Result<String, ParseError> {
  Ok(ParsedUrl::parse(input)?.parts.path().into())
}

pub fn get_url_filename(input: &str) -> Option<String> {
  try_get_url_filename(input).ok().flatten()
}

pub fn try_get_url_filename(input: &str) -> Result<Option<String>, ParseError> {
  Ok(ParsedUrl::parse(input)?.parts.get_url_filename())
}

fn has_extension(input: &str, ext: &[&str]) -> bool {
  get_url_filename(input).is_some_and(|s| ext.iter().any(|e| s.ends_with(e)))
}

pub fn is_image_url(input: &str) -> bool {
  has_extension(input, IMAGE_EXT)
}
pub fn is_video_url(input: &str) -> bool {
  has_extension(input, VIDEO_EXT)
}
pub fn is_audio_url(input: &str) -> bool {
  has_extension(input, AUDIO_EXT)
}
pub fn is_stream_url(input: &str) -> bool {
  has_extension(input, STREAM_EXT)
}

pub fn is_same_url(a: &str, b: &str) -> bool {
  matches!((normalize_url(a),normalize_url(b)), (Ok(a),Ok(b)) if a==b)
}

pub fn ensure_protocol(input: &str, protocol: &str) -> String {
  static SCHEME: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[A-Za-z][A-Za-z0-9+.-]+:").expect("scheme expression"));
  if SCHEME.is_match(input) {
    input.into()
  } else {
    format!("{protocol}//{input}")
  }
}

fn protocol_url(input: &str, websocket: bool) -> Result<ParsedUrl, ParseError> {
  let mut url = ParsedUrl::parse(&ensure_protocol(
    input,
    if websocket { "wss:" } else { "http:" },
  ))?;
  change_protocol(&mut url.parts, websocket);
  Ok(url)
}

fn change_protocol(url: &mut Url, websocket: bool) {
  let scheme = match (websocket, url.scheme()) {
    (true, "ws" | "http") => "ws",
    (true, _) => "wss",
    (false, "ws" | "http") => "http",
    (false, _) => "https",
  };
  // Like the URL protocol setter, leave non-special schemes unchanged.
  let _ = url.set_scheme(scheme);
}

pub fn ensure_web_socket_url(input: &str) -> Result<String, ParseError> {
  protocol_url(input, true).map(ParsedUrl::serialize)
}

pub use ensure_web_socket_url as ensure_websocket_url;

pub fn ensure_http_url(input: &str) -> Result<String, ParseError> {
  protocol_url(input, false).map(ParsedUrl::serialize)
}

fn normalize(mut parsed: ParsedUrl) -> String {
  normalize_path(&mut parsed.parts);
  parsed.serialize()
}

fn normalize_path(url: &mut Url) {
  if !url.cannot_be_a_base() && (url.path().is_empty() || url.path().contains("//")) {
    let mut path = String::with_capacity(url.path().len());
    for c in url.path().chars() {
      if c != '/' || !path.ends_with('/') {
        path.push(c);
      }
    }
    url.set_path(&path);
  }
}

pub fn normalize_url(input: &str) -> Result<String, ParseError> {
  ParsedUrl::parse(input).map(normalize)
}

// For pre-parsed URLs, conversions operate on a fresh object, preserving the
// caller's original path, scheme and subsequent mutations.
pub trait UrlExt: Sized {
  fn normalize_url(&self) -> Self;
  fn ensure_web_socket_url(&self) -> Self;
  fn ensure_http_url(&self) -> Self;
  fn get_url_filename(&self) -> Option<String>;
}

impl UrlExt for Url {
  fn normalize_url(&self) -> Self {
    let mut url = self.clone();
    normalize_path(&mut url);
    url
  }

  fn ensure_web_socket_url(&self) -> Self {
    let mut url = self.clone();
    change_protocol(&mut url, true);
    url
  }

  fn ensure_http_url(&self) -> Self {
    let mut url = self.clone();
    change_protocol(&mut url, false);
    url
  }

  fn get_url_filename(&self) -> Option<String> {
    match self.path().rsplit('/').next().unwrap_or_default() {
      "" => self
        .query_pairs()
        .find(|(k, _)| k == "filename")
        .map(|(_, v)| v.to_lowercase()),
      name => Some(name.to_lowercase()),
    }
  }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum RelayUrlError {
  #[error("Relay URL contains whitespace or control characters")]
  Whitespace,
  #[error("Not a WebSocket URL")]
  Scheme,
  #[error(transparent)]
  Parse(#[from] ParseError),
}

pub fn normalize_relay_url(input: &str) -> Result<String, RelayUrlError> {
  let input = input.trim_matches(|c: char| c.is_whitespace() || c == '\u{feff}');
  if input
    .chars()
    .any(|c| c.is_ascii_control() || c.is_whitespace() || c == '\u{feff}')
  {
    return Err(RelayUrlError::Whitespace);
  }
  let url = protocol_url(input, true)?;
  if !matches!(url.parts.scheme(), "ws" | "wss") || !url.parts.has_host() {
    return Err(RelayUrlError::Scheme);
  }
  Ok(normalize(url))
}

// The upstream relay-hint predicate is intentionally narrower than URL parsing.
pub fn is_safe_relay_url(hint: &str) -> bool {
  static HINT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
      r"^wss?://([-a-zA-Z0-9@:%._+~#=]{1,256}\.[a-zA-Z0-9()]{1,6}|localhost)\b([-a-zA-Z0-9()@:%_+.~#?&/=]*)$"
    ).expect("relay hint expression")
  });
  hint.len() >= 8 && HINT.is_match(hint)
}

pub fn merge_relay_sets(relays: impl IntoIterator<Item = impl AsRef<str>>) -> Vec<String> {
  let mut attempted = std::collections::HashSet::new();
  let mut unique = IndexSet::new();
  for hint in relays {
    let url = hint.as_ref();
    if !unique.contains(url) && !attempted.contains(url) {
      attempted.insert(url.to_owned());
      if let Ok(normalized) = normalize_relay_url(url) {
        unique.insert(normalized);
      }
    }
  }
  unique.into_iter().collect()
}

pub use merge_relay_sets as relay_set;

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn public_relay_origins_reuse_parsed_values_and_evict_cold_entries() {
    RELAY_ORIGINS.with_borrow_mut(|cache| {
      cache.clear();
    });
    let hot = "wss://bücher.lru-hot.example";
    let cold = "ws://lru-cold.example/";
    assert_eq!(
      normalize_relay_url(hot).unwrap(),
      "wss://xn--bcher-kva.lru-hot.example/"
    );
    assert_eq!(ensure_http_url(cold).unwrap(), "http://lru-cold.example/");
    let original = RELAY_ORIGINS.with_borrow_mut(|cache| cache.get(hot).unwrap().as_str().as_ptr());
    for i in 0..1100 {
      serialize_url(&format!("wss://lru-churn-{i}.example")).unwrap();
      assert_eq!(
        get_url_hostname(hot).unwrap(),
        "xn--bcher-kva.lru-hot.example"
      );
    }
    RELAY_ORIGINS.with_borrow_mut(|cache| {
      assert_eq!(cache.size(), 1024);
      assert!(!cache.has(cold));
      assert_eq!(cache.get(hot).unwrap().as_str().as_ptr(), original);
    });
    assert_eq!(
      ensure_http_url(hot).unwrap(),
      "https://xn--bcher-kva.lru-hot.example/"
    );
    assert_eq!(
      serialize_url(hot).unwrap(),
      "wss://xn--bcher-kva.lru-hot.example/"
    );
    for input in [
      "wss://user:pass@relay.example",
      "wss://relay.example/private",
      "wss://relay.example?token=abc",
      "wss://relay.example#invite",
      "https://relay.example/",
      &format!("ws://{}.example", "a".repeat(4096)),
    ] {
      assert!(serialize_url(input).is_ok());
      RELAY_ORIGINS.with_borrow(|cache| assert!(!cache.has(input)));
    }
  }

  #[test]
  fn full_urls_are_reparsed_without_retaining_paths_or_queries_in_the_origin_cache() {
    let input = "wss://cache-regression.example/a//b?x=1#two";
    let normalized = "wss://cache-regression.example/a/b?x=1#two";
    let fallback = "https://bücher.lru-conversion.example/a//b";
    for _ in 0..100 {
      assert_eq!(normalize_url(input).unwrap(), normalized);
      assert_eq!(serialize_url(input).unwrap(), input);
      assert_eq!(get_url_pathname(input).unwrap(), "/a//b");
      assert_eq!(get_url_hostname(input).unwrap(), "cache-regression.example");
      assert_eq!(get_url_filename(input).as_deref(), Some("b"));
      assert_eq!(
        normalize_relay_url(fallback).unwrap(),
        "wss://xn--bcher-kva.lru-conversion.example/a/b"
      );
    }
    let large = format!("https://example.com/{}", "a".repeat(5000));
    assert_eq!(serialize_url(&large).unwrap(), large);
    RELAY_ORIGINS.with_borrow(|cache| {
      for key in [input, fallback, &large] {
        assert!(!cache.has(key));
      }
    });
  }
}
