use super::*;
use crate::{
  common::helpers::{get_blossom_servers_from_list, normalize_blossom_server},
  helpers::DecodeResult,
  store::EventLookup,
  streams::BoxStream,
};
use base64::{
  Engine as _,
  engine::general_purpose::{STANDARD, STANDARD_NO_PAD},
};
use indexmap::{IndexMap, IndexSet};
use percent_encoding::percent_decode_str;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::net::IpAddr;
use url::{Host, Url};

#[derive(Debug, Clone, PartialEq, Eq, Error, Serialize)]
#[serde(tag = "code", content = "reason", rename_all = "kebab-case")]
pub enum ResourceServiceError {
  #[error("private host or denied by host policy")]
  BlockedByPolicy,
  #[error("network authorization denied")]
  Authorization,
  #[error("invalid request")]
  InvalidRequest,
  #[error("unsupported scheme")]
  UnsupportedScheme,
  #[error("{0} bytes exceed resource limit")]
  TooLarge(u64),
  #[error("resource not found")]
  NotFound,
  #[error("request cancelled")]
  Cancelled,
  #[error("{0}")]
  Failed(String),
}

pub type ResourceResult<T> = Result<T, ResourceServiceError>;
pub type ResourceHostPolicy = Arc<dyn Fn(Url) -> BoxFuture<'static, bool> + Send + Sync>;
pub type ResourceAuthorization =
  Arc<dyn Fn(Url) -> BoxFuture<'static, ResourceResult<ApprovalSignal>> + Send + Sync>;
pub type ResourceProtocol = Arc<
  dyn Fn(String, ResourceFetchInit) -> BoxFuture<'static, ResourceResult<ResourceResponse>>
    + Send
    + Sync,
>;

#[derive(Clone, Default)]
pub struct ResourceFetchInit {
  pub signal: ApprovalSignal,
  pub authorize_network: Option<ResourceAuthorization>,
}

pub struct ResourceResponse {
  pub status: u16,
  pub mime_type: String,
  pub content_length: Option<u64>,
  pub body: BoxStream<ResourceResult<Vec<u8>>>,
}

impl ResourceResponse {
  pub fn new(bytes: Vec<u8>, mime_type: impl Into<String>) -> Self {
    Self {
      status: 200,
      mime_type: mime_type.into(),
      content_length: Some(bytes.len() as u64),
      body: Box::pin(futures_util::stream::iter([Ok(bytes)])),
    }
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ResourceData {
  pub bytes: Vec<u8>,
  #[serde(rename = "type")]
  pub mime_type: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ResourceScheme {
  pub scheme: String,
  pub enabled: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResourceInfo {
  pub schemes: Vec<ResourceScheme>,
  pub max_bytes: usize,
}

#[derive(Clone)]
pub struct KehtoResourceService {
  ctx: KehtoContext,
  pub pubkey: Rx<Option<String>>,
  pub fallback_servers: Rx<Vec<String>>,
  pub max_server_hints: usize,
  pub max_bytes: usize,
  pub allow_host: Option<ResourceHostPolicy>,
  pub protocols: IndexMap<String, ResourceProtocol>,
  pub fetcher: Option<ResourceProtocol>,
}

pub fn create_resource_options(ctx: &KehtoContext) -> KehtoResourceService {
  KehtoResourceService {
    ctx: ctx.clone(),
    pubkey: ctx
      .account
      .clone()
      .map(|account| account.map(|acc| acc.pubkey))
      .into_cloneable_boxed(),
    fallback_servers: ctx.fallback_blossom_servers.clone(),
    max_server_hints: 10,
    max_bytes: 10 * 1024 * 1024,
    allow_host: None,
    protocols: Default::default(),
    fetcher: None,
  }
}
pub use create_resource_options as create_kehto_resource_service;

fn fetch_error(err: impl std::fmt::Display) -> ResourceServiceError {
  ResourceServiceError::Failed(err.to_string())
}

fn allowed_address(address: IpAddr) -> bool {
  match address {
    IpAddr::V4(ip) => {
      let [a, b, ..] = ip.octets();
      !(ip.is_private()
        || ip.is_loopback()
        || ip.is_link_local()
        || a == 0
        || (a == 100 && (64..=127).contains(&b))
        || a >= 224)
    }
    IpAddr::V6(ip) => {
      !ip.is_loopback()
        && !ip.is_unspecified()
        && !ip.is_unique_local()
        && !ip.is_unicast_link_local()
        && !ip.is_multicast()
        && ip
          .to_ipv4_mapped()
          .is_none_or(|ip| allowed_address(ip.into()))
    }
  }
}

fn allowed_host(url: &Url) -> bool {
  match url.host() {
    Some(Host::Domain(host)) => !matches!(
      host.trim_end_matches('.').rsplit('.').next(),
      Some("localhost" | "local")
    ),
    Some(Host::Ipv4(ip)) => allowed_address(ip.into()),
    _ => false,
  }
}

async fn resolve_allowed(
  host: &str,
  port: u16,
  policy_overridden: bool,
) -> ResourceResult<Vec<std::net::SocketAddr>> {
  let addresses: Vec<_> = tokio::net::lookup_host((host, port))
    .await
    .map_err(fetch_error)?
    .filter(|address| policy_overridden || allowed_address(address.ip()))
    .collect();
  if addresses.is_empty() {
    return Err(ResourceServiceError::BlockedByPolicy);
  }
  Ok(addresses)
}

pub(super) fn blossom_endpoint(server: &Url, path: &str) -> Url {
  // Blossom server lists are normalized to their origin before selection.
  let mut endpoint = server.clone();
  endpoint.set_path(path);
  endpoint
}

pub(super) async fn server_client(
  url: &Url,
  policy_overridden: bool,
) -> ResourceResult<reqwest::Client> {
  let host = url.host_str().ok_or(ResourceServiceError::InvalidRequest)?;
  let port = url
    .port_or_known_default()
    .ok_or(ResourceServiceError::InvalidRequest)?;
  let host = host.trim_matches(['[', ']']);
  let addresses = resolve_allowed(host, port, policy_overridden).await?;
  // Pin checked answers for the request. Redirects and ambient proxies must not bypass origin approval.
  reqwest::Client::builder()
    .no_proxy()
    .referer(false)
    .redirect(reqwest::redirect::Policy::none())
    .resolve_to_addrs(host, &addresses)
    .build()
    .map_err(fetch_error)
}

async fn native_fetch(url: Url, policy_overridden: bool) -> ResourceResult<ResourceResponse> {
  let response = server_client(&url, policy_overridden)
    .await?
    .get(url)
    .send()
    .await
    .map_err(fetch_error)?;
  let mime_type = response
    .headers()
    .get(reqwest::header::CONTENT_TYPE)
    .and_then(|v| v.to_str().ok())
    .unwrap_or_default()
    .into();
  Ok(ResourceResponse {
    status: response.status().as_u16(),
    mime_type,
    content_length: response.content_length(),
    body: Box::pin(
      response
        .bytes_stream()
        .map(|r| r.map(|bytes| bytes.to_vec()).map_err(fetch_error)),
    ),
  })
}

fn data_response(input: &str, limit: usize) -> ResourceResult<ResourceResponse> {
  let data = input
    .split_once(':')
    .ok_or(ResourceServiceError::InvalidRequest)?
    .1;
  let (header, bytes) = data
    .split('#')
    .next()
    .unwrap_or_default()
    .split_once(',')
    .ok_or(ResourceServiceError::InvalidRequest)?;
  let base64 = header.to_ascii_lowercase().ends_with(";base64");
  let header = if base64 {
    &header[..header.len() - 7]
  } else {
    header
  };
  let mime_type = if header.is_empty() {
    "text/plain;charset=US-ASCII".to_string()
  } else if header.starts_with(';') {
    format!("text/plain{header}")
  } else {
    header.into()
  };
  let decoded = percent_decode_str(bytes);
  let bytes = if base64 {
    let len = limit
      .saturating_div(3)
      .saturating_add(1)
      .saturating_mul(4)
      .saturating_add(1);
    let b64: Vec<_> = decoded
      .filter(|b| !b.is_ascii_whitespace())
      .take(len)
      .collect();
    if b64.len() == len {
      return Err(ResourceServiceError::TooLarge(
        limit.saturating_add(1) as u64
      ));
    }
    STANDARD
      .decode(&b64)
      .or_else(|_| STANDARD_NO_PAD.decode(&b64))
      .map_err(|_| ResourceServiceError::InvalidRequest)?
  } else {
    decoded.take(limit.saturating_add(1)).collect()
  };
  Ok(ResourceResponse::new(bytes, mime_type))
}

impl KehtoResourceService {
  pub fn resource_info(&self) -> ResourceInfo {
    let schemes = ["https", "data", "blossom", "nostr"]
      .into_iter()
      .chain(self.protocols.keys().map(String::as_str))
      .collect::<IndexSet<_>>()
      .into_iter()
      .map(|name| ResourceScheme {
        scheme: name.into(),
        enabled: true,
      })
      .collect();
    ResourceInfo {
      schemes,
      max_bytes: self.max_bytes,
    }
  }

  fn limit(&self, length: u64) -> ResourceResult<()> {
    if length > self.max_bytes as u64 {
      return Err(ResourceServiceError::TooLarge(length));
    }
    Ok(())
  }

  async fn read_bytes(&self, mut response: ResourceResponse) -> ResourceResult<ResourceData> {
    if let Some(size) = response.content_length {
      self.limit(size)?;
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.body.next().await {
      let chunk = chunk?;
      self.limit(bytes.len().saturating_add(chunk.len()) as u64)?;
      bytes.extend_from_slice(&chunk);
    }
    let mime_type = if response.mime_type.is_empty() {
      "application/octet-stream".into()
    } else {
      response.mime_type
    };
    Ok(ResourceData { bytes, mime_type })
  }

  async fn fetch_server(&self, url: Url, init: &ResourceFetchInit) -> ResourceResult<ResourceData> {
    if url.scheme() != "https" || !url.username().is_empty() || url.password().is_some() {
      return Err(ResourceServiceError::BlockedByPolicy);
    }
    let allowed = if let Some(policy) = &self.allow_host {
      policy(url.clone()).await
    } else {
      allowed_host(&url)
    };
    if !allowed {
      return Err(ResourceServiceError::BlockedByPolicy);
    }
    if init.signal.is_cancelled() {
      return Err(ResourceServiceError::Cancelled);
    }
    let signal = if let Some(authorize) = &init.authorize_network {
      authorize(url.clone()).await?
    } else {
      init.signal.clone()
    };
    let request = async {
      let response = if let Some(fetch) = &self.fetcher {
        fetch(
          url.into(),
          ResourceFetchInit {
            signal: signal.clone(),
            authorize_network: None,
          },
        )
        .await?
      } else {
        native_fetch(url, self.allow_host.is_some()).await?
      };
      if !(200..300).contains(&response.status) {
        return Err(ResourceServiceError::NotFound);
      }
      self.read_bytes(response).await
    };
    tokio::select! {
      biased;
      _=signal.cancelled()=>Err(ResourceServiceError::Authorization),
      result=request=>result,
    }
  }

  async fn fetch_blossom(
    &self,
    url: &Url,
    init: &ResourceFetchInit,
  ) -> ResourceResult<ResourceData> {
    let raw = url.path();
    let raw = if raw
      .get(..7)
      .is_some_and(|s| s.eq_ignore_ascii_case("sha256:"))
    {
      &raw[7..]
    } else {
      raw
    };
    let hash = match raw.split_once('.') {
      Some((hash, extension)) if !extension.is_empty() && !extension.contains('/') => hash,
      _ => raw,
    };
    if !helpers::is_hex_key(hash) {
      return Err(ResourceServiceError::InvalidRequest);
    }
    let hash = hash.to_ascii_lowercase();
    let mut hints = IndexSet::new();
    for (key, value) in url.query_pairs() {
      if hints.len() >= self.max_server_hints {
        break;
      }
      if key == "xs"
        && let Ok(server) = normalize_blossom_server(&value)
      {
        hints.insert(server);
      }
    }
    let mut attempted = IndexSet::new();
    let mut denied = false;
    // Keep discovery lazy. Successful hints don't depend on a signer or a store loader.
    for source in 0..3 {
      let servers: Vec<Url> = match source {
        0 => hints.drain(..).collect(),
        1 => {
          let Some(key) = first(self.pubkey.clone(), self.ctx.timeout)
            .await
            .map_err(fetch_error)?
          else {
            continue;
          };
          self
            .ctx
            .lookup(10063, &key, None)
            .await
            .as_ref()
            .map(get_blossom_servers_from_list)
            .unwrap_or_default()
        }
        _ => first(self.fallback_servers.clone(), self.ctx.timeout)
          .await
          .map_err(fetch_error)?
          .iter()
          .filter_map(|input| normalize_blossom_server(input).ok())
          .collect(),
      };
      for server in servers {
        if !attempted.insert(server.clone()) {
          continue;
        }
        let endpoint = blossom_endpoint(&server, &hash);
        match self.fetch_server(endpoint, init).await {
          Ok(data) if hex::encode(Sha256::digest(&data.bytes)) == hash => return Ok(data),
          Err(err @ (ResourceServiceError::TooLarge(_) | ResourceServiceError::Cancelled)) => {
            return Err(err);
          }
          Err(ResourceServiceError::Authorization) => denied = true,
          _ => {}
        }
      }
    }
    Err(if denied {
      ResourceServiceError::Authorization
    } else {
      ResourceServiceError::NotFound
    })
  }

  async fn fetch_nostr(&self, url: &Url) -> ResourceResult<ResourceData> {
    let store = &self.ctx.event_store;
    let lookup = match helpers::decode_pointer(url.path()) {
      Some(DecodeResult::Note(id)) => store.event(&id),
      Some(DecodeResult::Nevent(pointer)) => store.event_by_pointer(EventLookup::Event(pointer)),
      Some(DecodeResult::Naddr(pointer)) => store.addressable(&pointer),
      Some(DecodeResult::Npub(key)) => store.replaceable(0, &key, None),
      Some(DecodeResult::Nprofile(profile)) => store.replaceable(0, &profile.pubkey, None),
      _ => return Err(ResourceServiceError::InvalidRequest),
    };
    let event = settle(lookup, self.ctx.timeout)
      .await
      .ok_or(ResourceServiceError::NotFound)?;
    let bytes = serde_json::to_vec(&event).expect("an event is JSON");
    self.limit(bytes.len() as u64)?;
    Ok(ResourceData {
      bytes,
      mime_type: "application/json".into(),
    })
  }

  pub async fn fetch(&self, input: &str, init: &ResourceFetchInit) -> ResourceResult<ResourceData> {
    let url = Url::parse(input).map_err(|_| ResourceServiceError::InvalidRequest)?;
    let request = async {
      if let Some(protocol) = self.protocols.get(url.scheme()) {
        return self
          .read_bytes(protocol(input.to_owned(), init.clone()).await?)
          .await;
      }
      match url.scheme() {
        "blossom" => self.fetch_blossom(&url, init).await,
        "nostr" => self.fetch_nostr(&url).await,
        "https" => self.fetch_server(url, init).await,
        "data" => {
          let response = if let Some(fetch) = &self.fetcher {
            fetch(input.to_owned(), init.clone()).await?
          } else {
            data_response(input, self.max_bytes)?
          };
          self.read_bytes(response).await
        }
        _ => Err(ResourceServiceError::UnsupportedScheme),
      }
    };
    tokio::select! {
      biased;
      _=init.signal.cancelled()=>Err(ResourceServiceError::Cancelled),
      result=request=>result,
    }
  }
}

#[cfg(test)]
mod native_tests {
  use super::*;
  use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
  };

  #[tokio::test]
  async fn kehto_native_resource_client_pins_allowed_addresses_and_never_redirects() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
    assert_eq!(
      server_client(&url, false).await.err(),
      Some(ResourceServiceError::BlockedByPolicy)
    );
    assert_eq!(
      native_fetch(url.clone(), false).await.err(),
      Some(ResourceServiceError::BlockedByPolicy)
    );
    for malformed in ["custom://server.test", "data:,raw"] {
      assert_eq!(
        server_client(&Url::parse(malformed).unwrap(), false)
          .await
          .err(),
        Some(ResourceServiceError::InvalidRequest)
      );
    }
    assert!(resolve_allowed("invalid\0host", 443, false).await.is_err());
    assert_eq!(
      data_response("malformed", 4).err(),
      Some(ResourceServiceError::InvalidRequest)
    );
    let server = tokio::spawn(async move {
      let (mut client, _) = listener.accept().await.unwrap();
      let mut headers = [0; 1024];
      assert!(client.read(&mut headers).await.unwrap() > 0);
      client.write_all(b"HTTP/1.1 302 Found\r\nLocation: /next\r\nContent-Length: 2\r\nContent-Type: text/plain\r\nConnection: close\r\n\r\nhi").await.unwrap();
    });
    let mut response = native_fetch(url.clone(), true).await.unwrap();
    assert_eq!(response.status, 302);
    assert_eq!(response.content_length, Some(2));
    assert_eq!(response.mime_type, "text/plain");
    assert_eq!(response.body.next().await.unwrap().unwrap(), b"hi");
    server.await.unwrap();
    assert!(native_fetch(url, true).await.is_err());
    assert!(!allowed_address("::ffff:127.0.0.1".parse().unwrap()));
    assert!(allowed_address("2606:4700:4700::1111".parse().unwrap()));
  }
}
