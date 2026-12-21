use std::{
  collections::HashMap,
  num::NonZeroUsize,
  sync::{Arc, Weak},
  time::Duration,
};

use futures_util::{StreamExt, future::BoxFuture};
use lru::LruCache;
use parking_lot::Mutex;
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use serde::{Deserialize, Serialize};
use tokio::sync::OnceCell;
use url::Url;

use crate::helpers::unix_now;

mod typed;
pub use typed::*;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DomainIdentityJson {
  #[serde(default)]
  pub names: HashMap<String, String>,
  #[serde(default)]
  pub relays: HashMap<String, Vec<String>>,
  pub nip46: Option<HashMap<String, Vec<String>>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum IdentityStatus {
  Error,
  Missing,
  Found,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Identity {
  pub name: String,
  pub domain: String,
  pub checked: u64,
  pub status: IdentityStatus,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub pubkey: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub relays: Option<Vec<String>>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub has_nip46: Option<bool>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub nip46_relays: Option<Vec<String>>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub error: Option<String>,
}

fn absent(name: &str, domain: &str, checked: u64, error: Option<String>) -> Identity {
  Identity {
    name: name.into(),
    domain: domain.into(),
    checked,
    status: if error.is_some() {
      IdentityStatus::Error
    } else {
      IdentityStatus::Missing
    },
    pubkey: None,
    relays: None,
    has_nip46: None,
    nip46_relays: None,
    error,
  }
}

pub fn get_identity_from_json(
  name: &str,
  domain: &str,
  json: &DomainIdentityJson,
  checked: u64,
) -> Identity {
  let Some(public_key) = json.names.get(name).filter(|key| !key.is_empty()) else {
    return absent(name, domain, checked, None);
  };
  Identity {
    name: name.to_owned(),
    domain: domain.to_owned(),
    checked,
    status: IdentityStatus::Found,
    pubkey: Some(public_key.clone()),
    relays: json.relays.get(public_key).cloned(),
    has_nip46: Some(json.nip46.is_some()),
    nip46_relays: json
      .nip46
      .as_ref()
      .and_then(|map| map.get(public_key).cloned()),
    error: None,
  }
}

pub fn get_identities_from_json(
  domain: &str,
  json: &DomainIdentityJson,
  checked: u64,
) -> HashMap<String, Identity> {
  json
    .names
    .keys()
    .map(|name| {
      (
        format!("{name}@{domain}"),
        get_identity_from_json(name, domain, json, checked),
      )
    })
    .collect()
}

pub fn normalize_identity_json(mut json: DomainIdentityJson) -> DomainIdentityJson {
  json.names = json
    .names
    .into_iter()
    .map(|(k, v)| (k.to_lowercase(), v))
    .collect();
  json.relays = json
    .relays
    .into_iter()
    .map(|(k, v)| (k.to_lowercase(), v))
    .collect();
  json
}

#[async_trait::async_trait]
pub trait AsyncIdentityCache: Send + Sync {
  async fn load(&self, address: &str) -> Option<Identity>;
  async fn save(&self, identities: HashMap<String, Identity>);
}

pub type IdentityFetch =
  Arc<dyn Fn(Url) -> BoxFuture<'static, Result<DomainIdentityJson, String>> + Send + Sync>;
type Requests = HashMap<String, Weak<OnceCell<Identity>>>;

#[derive(Clone)]
pub struct DnsIdentityLoader {
  pub identities: Arc<Mutex<LruCache<String, Identity>>>,
  pub cache: Option<Arc<dyn AsyncIdentityCache>>,
  pub fetch: IdentityFetch,
  pub expiration: i64,
  pub error_expiration: i64,
  failures: Arc<Mutex<LruCache<String, Identity>>>,
  requesting: Arc<Mutex<Requests>>,
}

fn identity_url(name: &str, domain: &str) -> Result<Url, String> {
  if domain.is_empty()
    || domain.contains(['/', '\\', '@', '#', '?'])
    || domain.chars().any(char::is_whitespace)
  {
    return Err("invalid NIP-05 domain".into());
  }
  let mut url =
    Url::parse(&format!("https://{domain}/.well-known/nostr.json")).map_err(|e| e.to_string())?;
  const COMPONENT: &percent_encoding::AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~')
    .remove(b'!')
    .remove(b'*')
    .remove(b'\'')
    .remove(b'(')
    .remove(b')');
  url.set_query(Some(&format!(
    "name={}",
    utf8_percent_encode(name, COMPONENT)
  )));
  Ok(url)
}

pub(super) async fn fetch_json(
  builder: reqwest::ClientBuilder,
  url: Url,
) -> Result<DomainIdentityJson, String> {
  let client = builder
    .redirect(reqwest::redirect::Policy::none())
    .timeout(Duration::from_secs(10))
    .build()
    .map_err(|e| e.to_string())?;
  let response = client.get(url).send().await.map_err(|e| e.to_string())?;
  if response.status() != reqwest::StatusCode::OK {
    return Err("Wrong response code".into());
  }
  let mut body = Vec::new();
  let mut chunks = response.bytes_stream();
  while let Some(chunk) = chunks.next().await {
    let bytes = chunk.map_err(|e| e.to_string())?;
    if bytes.len() + body.len() > 1024 * 1024 {
      return Err("NIP-05 document exceeds 1 MiB".into());
    }
    body.extend_from_slice(&bytes);
  }
  serde_json::from_slice(&body).map_err(|e| e.to_string())
}

impl Default for DnsIdentityLoader {
  fn default() -> Self {
    let size = NonZeroUsize::new(4096).expect("positive identity capacity");
    Self {
      identities: Arc::new(Mutex::new(LruCache::new(size))),
      cache: None,
      fetch: Arc::new(move |url| Box::pin(fetch_json(reqwest::Client::builder(), url))),
      expiration: 604_800,
      error_expiration: 300,
      failures: Arc::new(Mutex::new(LruCache::new(size))),
      requesting: Arc::default(),
    }
  }
}

impl DnsIdentityLoader {
  pub fn new() -> Self {
    Self::default()
  }

  fn fresh(&self, value: &Identity) -> bool {
    let lifetime = if value.status == IdentityStatus::Error {
      self.error_expiration
    } else {
      self.expiration
    };
    i128::from(unix_now()) - i128::from(value.checked) <= i128::from(lifetime)
  }

  pub async fn fetch_identity(&self, name: &str, domain: &str) -> Identity {
    let checked = unix_now();
    let result = match identity_url(name, domain) {
      Ok(url) => (self.fetch)(url).await,
      Err(error) => Err(error),
    };
    let document = match result {
      Ok(json) => normalize_identity_json(json),
      Err(error) => return absent(name, domain, checked, Some(error)),
    };
    let records = get_identities_from_json(domain, &document, checked);
    if !records.is_empty()
      && let Some(cache) = &self.cache
    {
      cache.save(records.clone()).await;
    }
    let identity = records
      .get(&format!("{name}@{domain}"))
      .cloned()
      .unwrap_or_else(|| absent(name, domain, checked, None));
    let mut identities = self.identities.lock();
    for (address, record) in records {
      identities.put(address, record);
    }
    identity
  }

  pub async fn load_identity(&self, name: &str, domain: &str) -> Identity {
    if let Some(cache) = &self.cache
      && let Some(value) = cache.load(&format!("{name}@{domain}")).await
      && self.fresh(&value)
    {
      return value;
    }
    self.fetch_identity(name, domain).await
  }

  pub fn get_identity(&self, name: &str, domain: &str) -> Option<Identity> {
    self
      .identities
      .lock()
      .get(&format!("{name}@{domain}"))
      .cloned()
  }

  pub async fn request_identity(&self, name: &str, domain: &str) -> Identity {
    let key = format!("{name}@{domain}");
    // Join the ongoing future for this address without retaining the future
    // or a network task after its last waiter is cancelled.
    let cell = {
      let mut requests = self.requesting.lock();
      for cache in [&self.identities, &self.failures] {
        if let Some(value) = cache.lock().get(&key).filter(|v| self.fresh(v)) {
          return value.clone();
        }
      }
      requests.retain(|_, entry| entry.strong_count() > 0);
      if let Some(cell) = requests.get(&key).and_then(Weak::upgrade) {
        cell
      } else {
        let cell = Arc::new(OnceCell::new());
        requests.insert(key.clone(), Arc::downgrade(&cell));
        cell
      }
    };
    cell
      .get_or_init(|| async {
        let identity = self.load_identity(name, domain).await;
        if identity.status == IdentityStatus::Found {
          self.identities.lock().put(key.clone(), identity.clone());
          self.failures.lock().pop(&key);
        } else {
          self.failures.lock().put(key, identity.clone());
        }
        identity
      })
      .await
      .clone()
  }
}
