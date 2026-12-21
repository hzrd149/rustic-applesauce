use std::fmt;

use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use url::{Url, form_urlencoded};
use zeroize::Zeroize;

use crate::helpers::{is_hex_key, merge_relay_sets, unix_now};

use super::super::WalletConnectError::{self, Invalid};

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WalletConnectUri {
  pub service: String,
  pub relays: Vec<String>,
  pub secret: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub lud16: Option<String>,
}

impl fmt::Debug for WalletConnectUri {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("WalletConnectUri")
      .field("service", &self.service)
      .finish_non_exhaustive()
  }
}

impl Drop for WalletConnectUri {
  fn drop(&mut self) {
    self.secret.zeroize();
  }
}

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct WalletAuthUri {
  pub client: String,
  pub relays: Vec<String>,
  pub state: Option<String>,
  pub name: Option<String>,
  pub icon: Option<String>,
  pub return_to: Option<String>,
  pub expires_at: Option<u64>,
  pub max_amount: Option<i64>,
  pub budget_renewal: Option<String>,
  pub methods: Vec<String>,
  pub optional_methods: Vec<String>,
  pub notifications: Vec<String>,
  pub isolated: Option<bool>,
  pub metadata: Option<Value>,
  pub wallet_name: Option<String>,
}

impl fmt::Debug for WalletAuthUri {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("WalletAuthUri")
      .field("client", &self.client)
      .finish_non_exhaustive()
  }
}

pub type SerializedWalletConnect = WalletConnectUri;

fn parameter(url: &Url, name: &str) -> Option<String> {
  url
    .query_pairs()
    .find(|(k, _)| k == name)
    .map(|(_, v)| v.into_owned())
}

fn key(url: &Url) -> &str {
  if url.path().is_empty() {
    url.host_str().unwrap_or_default()
  } else {
    url.path()
  }
}

fn relays(url: &Url) -> Vec<String> {
  merge_relay_sets(
    url
      .query_pairs()
      .filter(|(k, _)| k == "relay")
      .map(|(_, v)| v),
  )
}

pub fn parse_wallet_connect_uri(input: &str) -> Result<WalletConnectUri, WalletConnectError> {
  let url = Url::parse(input).map_err(|_| Invalid("invalid connection string"))?;
  if url.scheme() != "nostr+walletconnect" {
    return Err(Invalid("invalid wallet connect uri protocol"));
  }
  let service = key(&url);
  let relays = relays(&url);
  let secret = parameter(&url, "secret").unwrap_or_default();
  if !is_hex_key(service) || relays.is_empty() || !is_hex_key(&secret) {
    return Err(Invalid("invalid connection string"));
  }
  Ok(WalletConnectUri {
    service: service.to_owned(),
    relays,
    secret,
    lud16: parameter(&url, "lud16"),
  })
}

pub fn create_wallet_connect_uri(parts: &WalletConnectUri) -> Result<String, WalletConnectError> {
  if !is_hex_key(&parts.service) || !is_hex_key(&parts.secret) || parts.relays.is_empty() {
    return Err(Invalid("invalid connection string"));
  }
  let mut pairs = form_urlencoded::Serializer::new(String::new());
  for relay in &parts.relays {
    pairs.append_pair("relay", relay);
  }
  pairs.append_pair("secret", &parts.secret);
  if let Some(lud16) = &parts.lud16 {
    pairs.append_pair("lud16", lud16);
  }
  Ok(format!(
    "nostr+walletconnect://{}?{}",
    parts.service,
    pairs.finish()
  ))
}

pub fn parse_wallet_auth_uri(input: &str) -> Result<WalletAuthUri, WalletConnectError> {
  let url = Url::parse(input).map_err(|_| Invalid("invalid wallet auth uri"))?;
  let wallet_name = match url.scheme().strip_prefix("nostr+walletauth") {
    Some("") => None,
    Some(suffix) if suffix.starts_with('+') && suffix.len() > 1 => Some(suffix[1..].to_owned()),
    _ => return Err(Invalid("invalid wallet auth uri protocol")),
  };
  let client = key(&url);
  if !is_hex_key(client) {
    return Err(Invalid("missing client public key in authorization URI"));
  }
  let relays = relays(&url);
  if relays.is_empty() {
    return Err(Invalid(
      "missing required relay parameter in authorization URI",
    ));
  }

  let param = |name| parameter(&url, name);
  let list = |name| {
    param(name)
      .unwrap_or_default()
      .split_whitespace()
      .map(str::to_owned)
      .collect()
  };
  let metadata = param("metadata")
    .map(|encoded| {
      let decoded = percent_decode_str(&encoded).collect::<Vec<_>>();
      serde_json::from_slice(&decoded)
        .map_err(|_| Invalid("invalid metadata parameter in authorization URI"))
    })
    .transpose()?;
  Ok(WalletAuthUri {
    client: client.to_owned(),
    relays,
    state: param("state"),
    name: param("name"),
    icon: param("icon"),
    return_to: param("return_to"),
    expires_at: param("expires_at")
      .map(|s| s.parse())
      .transpose()
      .map_err(|_| Invalid("invalid expires_at"))?,
    max_amount: param("max_amount")
      .map(|s| s.parse())
      .transpose()
      .map_err(|_| Invalid("invalid max_amount"))?,
    budget_renewal: param("budget_renewal").or_else(|| param("renewal_period")),
    methods: list("request_methods"),
    optional_methods: list("optional_request_methods"),
    notifications: list("notification_types"),
    isolated: param("isolated").map(|v| v == "true"),
    metadata,
    wallet_name,
  })
}

pub fn validate_wallet_auth_uri(parts: &WalletAuthUri) -> Result<(), WalletConnectError> {
  if !is_hex_key(&parts.client) {
    return Err(Invalid("client public key is required"));
  }
  if parts.relays.is_empty() {
    return Err(Invalid("at least one relay is required"));
  }
  if parts.expires_at.is_some_and(|ts| ts <= unix_now()) {
    return Err(Invalid("expires_at must be in the future"));
  }
  if parts.max_amount.is_some_and(|amount| amount <= 0) {
    return Err(Invalid("max_amount must be positive"));
  }
  if !matches!(
    parts.budget_renewal.as_deref(),
    None | Some("never" | "daily" | "weekly" | "monthly" | "yearly")
  ) {
    return Err(Invalid("invalid budget_renewal value"));
  }
  if parts.wallet_name.as_ref().is_some_and(|name| {
    name.is_empty()
      || !name
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.'))
  }) {
    return Err(Invalid("invalid wallet name"));
  }
  Ok(())
}

// The TS encoder applies encodeURIComponent before inserting metadata in URLSearchParams.
const URI_COMPONENT: &AsciiSet = &NON_ALPHANUMERIC
  .remove(b'-')
  .remove(b'_')
  .remove(b'.')
  .remove(b'!')
  .remove(b'~')
  .remove(b'*')
  .remove(b'\'')
  .remove(b'(')
  .remove(b')');

pub fn create_wallet_auth_uri(parts: &WalletAuthUri) -> Result<String, WalletConnectError> {
  validate_wallet_auth_uri(parts)?;
  let mut pairs = form_urlencoded::Serializer::new(String::new());
  for relay in &parts.relays {
    pairs.append_pair("relay", relay);
  }
  for (key, value) in [
    ("state", &parts.state),
    ("name", &parts.name),
    ("icon", &parts.icon),
    ("return_to", &parts.return_to),
  ] {
    if let Some(v) = value {
      pairs.append_pair(key, v);
    }
  }
  if let Some(ts) = parts.expires_at {
    pairs.append_pair("expires_at", &ts.to_string());
  }
  if let Some(amount) = parts.max_amount {
    pairs.append_pair("max_amount", &amount.to_string());
  }
  if let Some(value) = &parts.budget_renewal
    && value != "never"
  {
    pairs.append_pair("budget_renewal", value);
  }
  for (key, list) in [
    ("request_methods", &parts.methods),
    ("optional_request_methods", &parts.optional_methods),
    ("notification_types", &parts.notifications),
  ] {
    if !list.is_empty() {
      pairs.append_pair(key, &list.join(" "));
    }
  }
  if let Some(value) = parts.isolated {
    pairs.append_pair("isolated", &value.to_string());
  }
  if let Some(value) = &parts.metadata {
    let encoded = utf8_percent_encode(&value.to_string(), URI_COMPONENT).to_string();
    pairs.append_pair("metadata", &encoded);
  }
  let suffix = parts
    .wallet_name
    .as_ref()
    .map(|name| format!("+{name}"))
    .unwrap_or_default();
  Ok(format!(
    "nostr+walletauth{suffix}://{}?{}",
    parts.client,
    pairs.finish()
  ))
}
