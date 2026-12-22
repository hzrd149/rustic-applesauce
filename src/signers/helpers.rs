//! NIP-46 wire values, connection URIs and portable session encoding.

use bech32::{Bech32, Hrp, primitives::decode::CheckedHrpstring};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use url::{Url, form_urlencoded};
use zeroize::Zeroizing;

use super::{SignerError, public_key};

pub use crate::helpers::is_nip04_encrypted as is_nip04;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Permission {
  GetPublicKey,
  SignEvent,
  Ping,
  Nip04Encrypt,
  Nip04Decrypt,
  Nip44Encrypt,
  Nip44Decrypt,
  SwitchRelays,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NostrConnectMethod {
  Connect,
  CreateAccount,
  GetPublicKey,
  SignEvent,
  Ping,
  Nip04Encrypt,
  Nip04Decrypt,
  Nip44Encrypt,
  Nip44Decrypt,
  SwitchRelays,
  Logout,
  #[serde(other)]
  Unknown,
}

#[derive(Serialize, Deserialize)]
pub struct NostrConnectRequest {
  pub id: String,
  pub method: NostrConnectMethod,
  pub params: Vec<String>,
}

// Keep the raw JSON array for interop, but expose a checked view of each
// method's positional parameters before dispatching to an application.
pub enum ConnectRequestParams<'a> {
  Connect {
    remote: &'a str,
    secret: Option<&'a str>,
    permissions: Option<&'a str>,
    metadata: Option<&'a str>,
  },
  CreateAccount {
    username: &'a str,
    domain: &'a str,
    email: Option<&'a str>,
    permissions: Option<&'a str>,
  },
  Ping,
  GetPublicKey,
  SignEvent(&'a str),
  Cipher {
    method: NostrConnectMethod,
    key: &'a str,
    input: &'a str,
  },
  SwitchRelays,
  Logout,
}

impl NostrConnectRequest {
  pub fn parameters(&self) -> Result<ConnectRequestParams<'_>, SignerError> {
    use ConnectRequestParams as Params;
    use NostrConnectMethod as Method;
    Ok(match (self.method, self.params.as_slice()) {
      (Method::Connect, [remote, rest @ ..]) if rest.len() <= 3 => Params::Connect {
        remote,
        secret: rest.first().map(String::as_str),
        permissions: rest.get(1).map(String::as_str),
        metadata: rest.get(2).map(String::as_str),
      },
      (Method::CreateAccount, [username, domain, rest @ ..]) if rest.len() <= 2 => {
        Params::CreateAccount {
          username,
          domain,
          email: rest.first().map(String::as_str),
          permissions: rest.get(1).map(String::as_str),
        }
      }
      (Method::GetPublicKey, []) => Params::GetPublicKey,
      (Method::Ping, []) => Params::Ping,
      (Method::SignEvent, [draft]) => Params::SignEvent(draft),
      (
        method @ (Method::Nip04Encrypt
        | Method::Nip04Decrypt
        | Method::Nip44Encrypt
        | Method::Nip44Decrypt),
        [key, input],
      ) => Params::Cipher { method, key, input },
      (Method::SwitchRelays, []) => Params::SwitchRelays,
      (Method::Logout, []) => Params::Logout,
      (Method::Unknown, _) => return Err(SignerError::Unsupported),
      _ => return Err(SignerError::InvalidData),
    })
  }
}

#[derive(Serialize, Deserialize)]
#[serde(untagged)]
pub enum ConnectResponseResults {
  Text(String),
  Relays(Option<Vec<String>>),
}

impl From<ConnectResponseResults> for Value {
  fn from(result: ConnectResponseResults) -> Self {
    match result {
      ConnectResponseResults::Text(value) => Value::String(value),
      ConnectResponseResults::Relays(relays) => Value::from(relays),
    }
  }
}

#[derive(Serialize, Deserialize)]
pub struct NostrConnectErrorResponse {
  pub id: String,
  pub result: String,
  pub error: String,
}

impl From<NostrConnectErrorResponse> for NostrConnectResponse {
  fn from(value: NostrConnectErrorResponse) -> Self {
    Self {
      id: value.id,
      result: Value::String(value.result),
      error: Some(value.error),
    }
  }
}

#[derive(Serialize, Deserialize)]
pub struct NostrConnectResponse {
  pub id: String,
  #[serde(default)]
  pub result: Value,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub error: Option<String>,
}

pub fn is_error_response(response: &NostrConnectResponse) -> bool {
  response
    .error
    .as_ref()
    .is_some_and(|error| !error.is_empty())
}

pub fn build_signing_permissions(kinds: &[u64]) -> Vec<String> {
  std::iter::once("get_public_key".to_owned())
    .chain(kinds.iter().map(|kind| format!("sign_event:{kind}")))
    .collect()
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", from = "BunkerUriFields")]
pub struct BunkerUri {
  pub remote: String,
  pub relays: Vec<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub bunker_secret: Option<String>,
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", from = "NbunksecFields")]
pub struct Nbunksec {
  pub remote: String,
  pub relays: Vec<String>,
  pub client_key: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub bunker_secret: Option<String>,
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct BunkerInfo {
  pub pubkey: String,
  pub local_key: String,
  pub relays: Vec<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub secret: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NostrConnectAppMetadata {
  #[serde(skip_serializing_if = "Option::is_none")]
  pub name: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub url: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub image: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub permissions: Option<Vec<String>>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", try_from = "NostrConnectUriFields")]
pub struct NostrConnectUri {
  pub client: String,
  pub relays: Vec<String>,
  pub connect_secret: String,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub metadata: Option<NostrConnectAppMetadata>,
}

// Objects returned by the TS parser have both the new field and the
// deprecated secret alias. A serde alias alone rejects that wire format.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BunkerUriFields {
  remote: String,
  relays: Vec<String>,
  bunker_secret: Option<String>,
  secret: Option<String>,
}

impl From<BunkerUriFields> for BunkerUri {
  fn from(value: BunkerUriFields) -> Self {
    Self {
      remote: value.remote,
      relays: value.relays,
      bunker_secret: value.bunker_secret.or(value.secret),
    }
  }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct NbunksecFields {
  #[serde(flatten)]
  bunker: BunkerUri,
  client_key: String,
}

impl From<NbunksecFields> for Nbunksec {
  fn from(value: NbunksecFields) -> Self {
    Self {
      remote: value.bunker.remote,
      relays: value.bunker.relays,
      bunker_secret: value.bunker.bunker_secret,
      client_key: value.client_key,
    }
  }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct NostrConnectUriFields {
  client: String,
  relays: Vec<String>,
  metadata: Option<NostrConnectAppMetadata>,
  secret: Option<String>,
  connect_secret: Option<String>,
}

impl TryFrom<NostrConnectUriFields> for NostrConnectUri {
  type Error = SignerError;
  fn try_from(value: NostrConnectUriFields) -> Result<Self, Self::Error> {
    let connect_secret = value
      .connect_secret
      .or(value.secret)
      .filter(|s| !s.is_empty())
      .ok_or(SignerError::InvalidData)?;
    Ok(Self {
      client: value.client,
      relays: value.relays,
      metadata: value.metadata,
      connect_secret,
    })
  }
}

// Never expose bearer tokens, private keys or account metadata through Debug.
macro_rules! redacted {
  ($($name:ident),+) => {$(
    impl std::fmt::Debug for $name {
      fn fmt(&self, f:&mut std::fmt::Formatter<'_>)->std::fmt::Result {
        f.debug_struct(stringify!($name)).finish_non_exhaustive()
      }
    }
  )+};
}
redacted!(NostrConnectUri, Nbunksec, BunkerUri, BunkerInfo);

pub(super) fn validate_relays(relays: &[String]) -> Result<(), SignerError> {
  if relays.is_empty()
    || relays.iter().any(|relay| {
      !Url::parse(relay).is_ok_and(|url| {
        matches!(url.scheme(), "ws" | "wss")
          && url.has_host()
          && url.username().is_empty()
          && url.password().is_none()
      })
    })
  {
    return Err(SignerError::InvalidData);
  }
  Ok(())
}

pub fn create_connect_metadata(metadata: Option<&NostrConnectAppMetadata>) -> Option<String> {
  let metadata = metadata?;
  let nonempty = |value: &Option<String>| value.clone().filter(|v| !v.is_empty());
  let result = NostrConnectAppMetadata {
    name: nonempty(&metadata.name),
    url: nonempty(&metadata.url),
    image: nonempty(&metadata.image),
    permissions: None,
  };
  if result == NostrConnectAppMetadata::default() {
    return None;
  }
  serde_json::to_string(&result).ok()
}

fn parse_uri(uri: &str, scheme: &str) -> Result<(String, Vec<String>, Url), SignerError> {
  let url = Url::parse(uri).map_err(|_| SignerError::InvalidData)?;
  if url.scheme() != scheme
    || !url.username().is_empty()
    || url.password().is_some()
    || url.port().is_some()
  {
    return Err(SignerError::InvalidData);
  }
  let key = public_key(
    url
      .host_str()
      .unwrap_or_else(|| url.path().trim_start_matches('/')),
  )?
  .to_hex();
  let relays: Vec<_> = url
    .query_pairs()
    .filter(|(k, _)| k == "relay")
    .map(|(_, v)| v.into_owned())
    .collect();
  validate_relays(&relays)?;
  Ok((key, relays, url))
}

fn param(url: &Url, key: &str) -> Option<String> {
  url
    .query_pairs()
    .find(|(k, _)| k == key)
    .map(|(_, v)| v.into_owned())
}

pub fn parse_bunker_uri(uri: &str) -> Result<BunkerUri, SignerError> {
  let (remote, relays, url) = parse_uri(uri, "bunker")?;
  Ok(BunkerUri {
    remote,
    relays,
    bunker_secret: param(&url, "secret"),
  })
}

pub fn create_bunker_uri(data: &BunkerUri) -> Result<String, SignerError> {
  public_key(&data.remote)?;
  validate_relays(&data.relays)?;
  let mut params = form_urlencoded::Serializer::new(String::new());
  for relay in &data.relays {
    params.append_pair("relay", relay);
  }
  if let Some(secret) = data.bunker_secret.as_ref().filter(|v| !v.is_empty()) {
    params.append_pair("secret", secret);
  }
  Ok(format!("bunker://{}?{}", data.remote, params.finish()))
}

pub fn parse_nostr_connect_uri(uri: &str) -> Result<NostrConnectUri, SignerError> {
  let (client, relays, url) = parse_uri(uri, "nostrconnect")?;
  let connect_secret = param(&url, "secret")
    .filter(|secret| !secret.is_empty())
    .ok_or(SignerError::InvalidData)?;
  let metadata = NostrConnectAppMetadata {
    name: param(&url, "name"),
    url: param(&url, "url"),
    image: param(&url, "image"),
    permissions: param(&url, "perms").map(|s| s.split(',').map(String::from).collect()),
  };
  let metadata = (metadata != NostrConnectAppMetadata::default()).then_some(metadata);
  Ok(NostrConnectUri {
    client,
    relays,
    connect_secret,
    metadata,
  })
}

pub fn create_nostr_connect_uri(data: &NostrConnectUri) -> Result<String, SignerError> {
  public_key(&data.client)?;
  validate_relays(&data.relays)?;
  if data.connect_secret.is_empty() {
    return Err(SignerError::InvalidData);
  }
  let mut params = form_urlencoded::Serializer::new(String::new());
  params.append_pair("secret", &data.connect_secret);
  if let Some(metadata) = &data.metadata {
    for (name, value) in [
      ("name", &metadata.name),
      ("url", &metadata.url),
      ("image", &metadata.image),
    ] {
      if let Some(value) = value.as_ref().filter(|v| !v.is_empty()) {
        params.append_pair(name, value);
      }
    }
    if let Some(permissions) = &metadata.permissions {
      params.append_pair("perms", &permissions.join(","));
    }
  }
  for relay in &data.relays {
    params.append_pair("relay", relay);
  }
  Ok(format!(
    "nostrconnect://{}?{}",
    data.client,
    params.finish()
  ))
}

const NBUNKSEC: Hrp = Hrp::parse_unchecked("nbunksec");

fn field(buffer: &mut Vec<u8>, kind: u8, value: &[u8]) -> Result<(), SignerError> {
  let len = u8::try_from(value.len()).map_err(|_| SignerError::InvalidData)?;
  buffer.extend_from_slice(&[kind, len]);
  buffer.extend_from_slice(value);
  Ok(())
}

fn encode_session(
  remote: &str,
  client_key: &str,
  relays: &[String],
  secret: Option<&str>,
) -> Result<String, SignerError> {
  let key = public_key(remote)?;
  let local = Zeroizing::new(
    <[u8; 32] as hex::FromHex>::from_hex(client_key).map_err(|_| SignerError::InvalidPrivateKey)?,
  );
  let mut buf = Zeroizing::new(Vec::new());
  // Both key fields have a fixed 32-byte width in the session TLV.
  buf.extend_from_slice(&[0, 32]);
  buf.extend_from_slice(key.as_bytes());
  buf.extend_from_slice(&[1, 32]);
  buf.extend_from_slice(&*local);
  for relay in relays {
    field(&mut buf, 2, relay.as_bytes())?;
  }
  if let Some(secret) = secret.filter(|s| !s.is_empty()) {
    field(&mut buf, 3, secret.as_bytes())?;
  }
  bech32::encode::<Bech32>(NBUNKSEC, &buf).map_err(|_| SignerError::InvalidData)
}

pub fn encode_nbunksec(info: &BunkerInfo) -> Result<String, SignerError> {
  encode_session(
    &info.pubkey,
    &info.local_key,
    &info.relays,
    info.secret.as_deref(),
  )
}

pub fn decode_nbunksec(encoded: &str) -> Result<BunkerInfo, SignerError> {
  let bech = CheckedHrpstring::new::<Bech32>(encoded).map_err(|_| SignerError::InvalidData)?;
  if bech.hrp() != NBUNKSEC {
    return Err(SignerError::InvalidData);
  }
  let data = Zeroizing::new(bech.byte_iter().collect::<Vec<_>>());
  let mut rest = data.as_slice();
  let (mut pubkey, mut local_key, mut relays, mut secret) = (None, None, vec![], None);
  while !rest.is_empty() {
    let [kind, len, value @ ..] = rest else {
      return Err(SignerError::InvalidData);
    };
    let (value, next) = value
      .split_at_checked(*len as usize)
      .ok_or(SignerError::InvalidData)?;
    rest = next;
    let read = || {
      std::str::from_utf8(value)
        .map(str::to_owned)
        .map_err(|_| SignerError::InvalidData)
    };
    match *kind {
      0 if pubkey.is_none() && value.len() == 32 => pubkey = Some(hex::encode(value)),
      1 if local_key.is_none() && value.len() == 32 => local_key = Some(hex::encode(value)),
      2 => relays.push(read()?),
      3 if secret.is_none() => secret = Some(read()?),
      _ => return Err(SignerError::InvalidData),
    }
  }
  Ok(BunkerInfo {
    pubkey: pubkey.ok_or(SignerError::InvalidPublicKey)?,
    local_key: local_key.ok_or(SignerError::InvalidPrivateKey)?,
    relays,
    secret,
  })
}

pub fn create_nbunksec(data: &Nbunksec) -> Result<String, SignerError> {
  validate_relays(&data.relays)?;
  encode_session(
    &data.remote,
    &data.client_key,
    &data.relays,
    data.bunker_secret.as_deref(),
  )
}

pub fn parse_nbunksec(encoded: &str) -> Result<Nbunksec, SignerError> {
  let info = decode_nbunksec(encoded)?;
  validate_relays(&info.relays)?;
  Ok(Nbunksec {
    remote: info.pubkey,
    client_key: info.local_key,
    relays: info.relays,
    bunker_secret: info.secret,
  })
}

#[cfg(test)]
mod tests;
