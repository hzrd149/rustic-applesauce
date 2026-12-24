use super::{Relay, TypedRelaySocket};
use async_trait::async_trait;
use futures_util::StreamExt;
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;
use url::Url;

pub const DEFAULT_INFORMATION_CACHE_MS: u64 = 86_400_000;
const INFORMATION_TIMEOUT: Duration = Duration::from_secs(10);
pub type RelayInformation = Value;

#[async_trait]
pub trait RelayInformationCache: Send + Sync {
  async fn get(&self, key: &str) -> Result<Option<RelayInformation>, String>;
  async fn set(&self, key: &str, value: &RelayInformation, ttl: Duration) -> Result<(), String>;
}

pub(super) fn http_url(url: &str) -> Option<Url> {
  let mut parsed = Url::parse(url).ok()?;
  let scheme = match parsed.scheme() {
    "ws" | "http" => "http",
    "wss" | "https" => "https",
    _ => return None,
  };
  if !parsed.username().is_empty() || parsed.password().is_some() {
    return None;
  }
  parsed.set_scheme(scheme).ok().map(|()| parsed)
}

fn supported_nips(info: &RelayInformation) -> Option<Vec<u64>> {
  Some(
    info
      .get("supported_nips")?
      .as_array()?
      .iter()
      .filter_map(Value::as_u64)
      .collect(),
  )
}

impl<S: TypedRelaySocket> Relay<S> {
  pub fn with_information_cache(self, cache: Arc<dyn RelayInformationCache>) -> Self {
    // Pooled handles share both the NIP-11 lookup and its cache provider.
    let previous = self.runtime.information_cache.lock().replace(cache);
    drop(previous);
    self
  }

  pub fn information(&self) -> Option<RelayInformation> {
    self.runtime.information.get().cloned().flatten()
  }

  pub fn supported(&self) -> Option<Vec<u64>> {
    self
      .runtime
      .information
      .get()?
      .as_ref()
      .and_then(supported_nips)
  }

  pub async fn get_information(&self) -> Option<RelayInformation> {
    self
      .runtime
      .information
      .get_or_init(|| async {
        let key = Url::parse(self.url()).ok()?.to_string();
        let ttl = Duration::from_millis(self.options().information_cache_ms);
        let cache = self
          .runtime
          .information_cache
          .lock()
          .clone()
          .filter(|_| !ttl.is_zero());
        if let Some(cache) = &cache
          && let Ok(Some(value)) = cache.get(&key).await
        {
          return Some(value);
        }
        let info = self.fetch_information(&key).await?;
        if let Some(cache) = cache {
          // A failed persistence layer must never invalidate a usable NIP-11
          // response. Failed fetches are never copied into the shared cache.
          let _ = cache.set(&key, &info, ttl).await;
        }
        Some(info)
      })
      .await
      .clone()
  }

  pub async fn get_limitations(&self) -> Option<Value> {
    self.get_information().await?.get("limitation").cloned()
  }

  pub async fn get_supported(&self) -> Option<Vec<u64>> {
    supported_nips(&self.get_information().await?)
  }

  async fn fetch_information(&self, url: &str) -> Option<RelayInformation> {
    let options = self.options();
    let client = match &options.connector {
      // Never fall back to a direct request when the connector refuses.
      Some(connector) => connector.http_client().ok()?,
      None => reqwest::Client::builder(),
    };
    let timeout = options.connect_timeout.unwrap_or_default();
    fetch(url, client, timeout.max(INFORMATION_TIMEOUT)).await
  }

  /// Fetches a document over a direct connection.
  ///
  /// This has no relay options, so it ignores any configured connector. Use
  /// [`get_information`](Self::get_information) on a relay, or
  /// [`fetch_information_using`](Self::fetch_information_using) with
  /// [`TransportConnector::http_client`](crate::transport::TransportConnector::http_client).
  pub async fn fetch_information_document(url: &str) -> Option<RelayInformation> {
    Self::fetch_information_using(url, reqwest::Client::builder()).await
  }

  pub async fn fetch_information_using(
    url: &str,
    client: reqwest::ClientBuilder,
  ) -> Option<RelayInformation> {
    fetch(url, client, INFORMATION_TIMEOUT).await
  }
}

async fn fetch(
  url: &str,
  client: reqwest::ClientBuilder,
  timeout: Duration,
) -> Option<RelayInformation> {
  let url = http_url(url)?;
  let response = client
    .timeout(timeout)
    .build()
    .ok()?
    .get(url)
    .header(reqwest::header::ACCEPT, "application/nostr+json")
    .send()
    .await
    .ok()?
    .error_for_status()
    .ok()?;
  // Content-Length is optional and cannot be trusted to enforce this bound.
  let mut body = Vec::new();
  let mut chunks = response.bytes_stream();
  while let Some(chunk) = chunks.next().await {
    let chunk = chunk.ok()?;
    if body.len().saturating_add(chunk.len()) > 1024 * 1024 {
      return None;
    }
    body.extend_from_slice(&chunk);
  }
  serde_json::from_slice::<Value>(&body)
    .ok()
    .filter(Value::is_object)
}
