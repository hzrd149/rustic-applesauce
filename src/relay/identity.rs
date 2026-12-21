//! Validated, conservative WebSocket relay identities.

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;
use std::str::FromStr;
use url::{Position, Url};

/// An immutable canonical identity for a single WebSocket relay.
///
/// The value is intentionally narrower than a generic URL normalizer. It
/// folds only scheme/host case, default ports, empty roots, and literal dot
/// path segments; meaningful path and query bytes remain identity-bearing.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RelayIdentity(String);

/// Why a relay identity could not be constructed without performing I/O.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RelayIdentityError {
  /// The supplied text is not an absolute URL accepted by `url`.
  InvalidUrl(String),
  /// The URL scheme is not `ws` or `wss`.
  UnsupportedScheme(String),
  /// The URL does not name a relay host.
  MissingHost,
  /// The URL embeds a username or password.
  Credentials,
  /// The URL includes a fragment, which is not sent to a relay.
  Fragment,
}

impl fmt::Display for RelayIdentityError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::InvalidUrl(error) => write!(f, "invalid relay URL: {error}"),
      Self::UnsupportedScheme(scheme) => write!(f, "unsupported relay URL scheme: {scheme}"),
      Self::MissingHost => f.write_str("relay URL must include a host"),
      Self::Credentials => f.write_str("relay URL must not include credentials"),
      Self::Fragment => f.write_str("relay URL must not include a fragment"),
    }
  }
}

impl std::error::Error for RelayIdentityError {}

impl RelayIdentity {
  /// Parses and selectively canonicalizes a WebSocket relay URL.
  pub fn try_new(input: impl AsRef<str>) -> Result<Self, RelayIdentityError> {
    let input = input.as_ref();
    let (_, authority_and_suffix) = input
      .split_once("://")
      .ok_or_else(|| RelayIdentityError::InvalidUrl("missing authority separator".into()))?;
    if authority_and_suffix.starts_with(['/', '?', '#']) || authority_and_suffix.is_empty() {
      return Err(RelayIdentityError::MissingHost);
    }
    // URL parsers treat backslashes as separators and silently discard some
    // control characters. Reject these before taking any raw path bytes.
    if input.contains('\\') || input.chars().any(|c| c.is_ascii_control() || c == ' ') {
      return Err(RelayIdentityError::InvalidUrl(
        "invalid URL character".into(),
      ));
    }
    let parsed = match Url::parse(input) {
      Ok(parsed) => parsed,
      Err(url::ParseError::EmptyHost) => return Err(RelayIdentityError::MissingHost),
      Err(error) => return Err(RelayIdentityError::InvalidUrl(error.to_string())),
    };
    let scheme = parsed.scheme().to_ascii_lowercase();
    if scheme != "ws" && scheme != "wss" {
      return Err(RelayIdentityError::UnsupportedScheme(scheme));
    }
    // URL normalizers discard an empty userinfo prefix. Detect it in the
    // original authority while allowing literal '@' in paths and queries.
    let authority = authority_and_suffix
      .split(['/', '?', '#'])
      .next()
      .unwrap_or_default();
    if authority.contains('@') {
      return Err(RelayIdentityError::Credentials);
    }
    if parsed.fragment().is_some() {
      return Err(RelayIdentityError::Fragment);
    }
    // url already normalizes the host, IPv6 brackets and default ports.
    let (path, query) = raw_path_and_query(authority_and_suffix);
    let mut canonical = parsed[..Position::BeforePath].to_owned();
    canonical.push_str(&normalize_path(path));
    if let Some(query) = query {
      canonical.push('?');
      canonical.push_str(query);
    }
    Ok(Self(canonical))
  }

  /// Returns the canonical WebSocket URL used for equality and hashing.
  pub fn as_str(&self) -> &str {
    &self.0
  }
}

fn raw_path_and_query(after_authority: &str) -> (&str, Option<&str>) {
  let suffix_start = after_authority
    .char_indices()
    .find_map(|(index, character)| matches!(character, '/' | '?' | '#').then_some(index))
    .unwrap_or(after_authority.len());
  let suffix = &after_authority[suffix_start..];
  match suffix.split_once('?') {
    Some((path, query)) => (path, Some(query)),
    None => (suffix, None),
  }
}

fn normalize_path(raw_path: &str) -> String {
  if raw_path.is_empty() || raw_path == "/" {
    return "/".into();
  }

  let mut segments = Vec::new();
  for segment in raw_path.split('/') {
    match segment {
      "" if segments.is_empty() => {}
      "." => {}
      ".." => {
        segments.pop();
      }
      segment => segments.push(segment),
    }
  }
  let mut normalized = String::from("/");
  normalized.push_str(&segments.join("/"));
  normalized
}

impl AsRef<str> for RelayIdentity {
  fn as_ref(&self) -> &str {
    self.as_str()
  }
}

impl std::borrow::Borrow<str> for RelayIdentity {
  fn borrow(&self) -> &str {
    self.as_str()
  }
}

impl fmt::Display for RelayIdentity {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.as_str())
  }
}

impl FromStr for RelayIdentity {
  type Err = RelayIdentityError;

  fn from_str(input: &str) -> Result<Self, Self::Err> {
    Self::try_new(input)
  }
}

impl TryFrom<&str> for RelayIdentity {
  type Error = RelayIdentityError;

  fn try_from(input: &str) -> Result<Self, Self::Error> {
    Self::try_new(input)
  }
}

impl Serialize for RelayIdentity {
  fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(self.as_str())
  }
}

impl<'de> Deserialize<'de> for RelayIdentity {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    let value = String::deserialize(deserializer)?;
    Self::try_new(value).map_err(serde::de::Error::custom)
  }
}

#[cfg(test)]
mod tests {
  use super::{RelayIdentity, RelayIdentityError};

  #[test]
  fn canonicalization_contract_table() {
    let equivalent = [
      "WSS://Relay.EXAMPLE",
      "wss://relay.example/",
      "wss://relay.example:443/",
      "wss://relay.example/a/./b/../c",
    ];
    let identity = RelayIdentity::try_new(equivalent[0]).unwrap();
    assert_eq!(identity.to_string(), "wss://relay.example/");
    for input in &equivalent[1..3] {
      assert_eq!(RelayIdentity::try_new(input).unwrap(), identity);
    }
    assert_eq!(
      RelayIdentity::try_new(equivalent[3]).unwrap().to_string(),
      "wss://relay.example/a/c"
    );

    let distinct = [
      "ws://relay.example/",
      "wss://relay.example/path",
      "wss://relay.example/Path",
      "wss://relay.example/%70ath",
      "wss://relay.example/?a=1&b=2",
      "wss://relay.example/?b=2&a=1",
      "wss://relay.example/?a=1&a=2",
    ];
    let root = RelayIdentity::try_new("wss://relay.example/").unwrap();
    for input in distinct {
      assert_ne!(RelayIdentity::try_new(input).unwrap(), root, "{input}");
    }

    let serialized = serde_json::to_string(&identity).unwrap();
    assert_eq!(serialized, "\"wss://relay.example/\"");
    assert_eq!(
      serde_json::from_str::<RelayIdentity>(&serialized).unwrap(),
      identity
    );
  }

  #[test]
  fn invalid_identity_contract_table() {
    for (url, failure) in [
      (
        "relay.example",
        RelayIdentityError::InvalidUrl("missing authority separator".into()),
      ),
      (
        "https://relay.example",
        RelayIdentityError::UnsupportedScheme("https".into()),
      ),
      ("wss:///path", RelayIdentityError::MissingHost),
      (
        "wss://user:pass@relay.example",
        RelayIdentityError::Credentials,
      ),
      (
        "wss://relay.example/#fragment",
        RelayIdentityError::Fragment,
      ),
    ] {
      assert_eq!(RelayIdentity::try_new(url), Err(failure));
    }
  }

  #[test]
  fn canonical_identity_preserves_network_addresses_ports_and_suffixes() {
    for (input, expected) in [
      ("ws://127.0.0.1:8080/a/", "ws://127.0.0.1:8080/a/"),
      ("wss://[::1]:444?x=?/", "wss://[::1]:444/?x=?/"),
      ("ws://[::1]:80", "ws://[::1]/"),
      (
        "wss://host/@channel?tag=@team",
        "wss://host/@channel?tag=@team",
      ),
      (
        "WSS://Relay.Example/a/./../b/?x=%2f",
        "wss://relay.example/b/?x=%2f",
      ),
      (
        "wss://relay.example/a/%2E%2E/b",
        "wss://relay.example/a/%2E%2E/b",
      ),
    ] {
      let parsed: RelayIdentity = input.parse().unwrap();
      assert_eq!(parsed.as_ref(), expected);
      assert_eq!(parsed, RelayIdentity::try_from(expected).unwrap());
      let keys = std::collections::BTreeSet::from([parsed]);
      assert!(keys.contains(expected));
    }
  }

  #[test]
  fn invalid_inputs_never_round_trip_as_a_different_identity() {
    for (input, detail) in [
      ("wss://", "host"),
      ("wss://:123", "host"),
      ("wss://host:99999", "invalid relay URL"),
      ("wss:/host", "authority separator"),
      ("file://host", "unsupported relay URL scheme"),
      ("ws://user@host", "credentials"),
      ("ws://@host", "credentials"),
      ("ws://:@host", "credentials"),
      ("ws://:pass@host", "credentials"),
      ("ws://host/#x", "fragment"),
      ("ws://host\\other", "character"),
      ("ws://host/line\nbreak", "character"),
      ("ws://host/a b", "character"),
    ] {
      let error = RelayIdentity::try_new(input).unwrap_err();
      assert!(error.to_string().contains(detail), "{error}");
      assert!(serde_json::from_value::<RelayIdentity>(input.into()).is_err());
    }
    assert!(serde_json::from_str::<RelayIdentity>("42").is_err());
  }
}
