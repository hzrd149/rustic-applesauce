use crate::common::helpers::{NOSTR_WEB_TOKEN_KIND, create_nostr_web_token_authorization_header};
use crate::factory::EventTemplate;
use crate::helpers::unix_now;
use crate::signers::{Signer, SignerError};
use lru::LruCache;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::OnceCell;
use tokio::time::Instant;

pub const DEFAULT_OPEN_RANKING_PROVIDER: &str = "https://staging.brainstorm.world";
const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenRankingAlgorithm {
  pub id: String,
  pub name: String,
  pub pov: bool,
  pub description: String,
}

pub type OpenRankingCapabilities = BTreeMap<String, Vec<OpenRankingAlgorithm>>;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct OpenRankingSearchResult {
  pub pubkey: String,
  pub rank: f64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct OpenRankingStats {
  pub pubkey: String,
  pub rank: f64,
  pub hops: Option<u64>,
  pub followers: Option<u64>,
  pub muters: Option<u64>,
  pub reporters: Option<u64>,
  pub follows: Option<u64>,
  pub mutes: Option<u64>,
  pub reporting: Option<u64>,
  pub pagerank: Option<f64>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct OpenRankingRequestOptions {
  #[serde(skip_serializing_if = "Option::is_none")]
  pub algorithm: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub pov: Option<String>,
}

impl OpenRankingRequestOptions {
  fn normalized(self) -> Self {
    Self {
      algorithm: self.algorithm.filter(|s| !s.is_empty()),
      pov: self.pov.filter(|s| !s.is_empty()),
    }
  }
}

#[derive(Clone, Default)]
pub struct OpenRankingOptions {
  pub signer: Option<Arc<dyn Signer>>,
  pub token_expiration: Option<u64>,
  pub http: Option<reqwest::Client>,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum OpenRankingError {
  #[error("Open Ranking request failed ({status}): {reason}")]
  Request { status: u16, reason: String },
  #[error("Open Ranking connection failed")]
  Transport,
  #[error("Open Ranking response exceeded the size limit")]
  ResponseTooLarge,
  #[error("invalid Open Ranking response")]
  InvalidResponse,
  #[error(transparent)]
  Signer(#[from] SignerError),
}

impl From<reqwest::Error> for OpenRankingError {
  fn from(_: reqwest::Error) -> Self {
    Self::Transport
  }
}
impl From<serde_json::Error> for OpenRankingError {
  fn from(_: serde_json::Error) -> Self {
    Self::InvalidResponse
  }
}

struct Authorization {
  expires: u64,
  header: OnceCell<Result<String, OpenRankingError>>,
}

struct Account {
  signer: Option<Arc<dyn Signer>>,
  authorization: Option<Arc<Authorization>>,
}

#[derive(Deserialize)]
struct SearchResponse {
  results: Vec<OpenRankingSearchResult>,
}
type SearchKey = (String, usize, OpenRankingRequestOptions);
type SearchCache = LruCache<SearchKey, (Instant, Vec<OpenRankingSearchResult>)>;

pub struct OpenRanking {
  provider: String,
  http: reqwest::Client,
  token_expiration: u64,
  account: Mutex<Account>,
  capabilities: OnceCell<Result<OpenRankingCapabilities, OpenRankingError>>,
  search_cache: Mutex<SearchCache>,
}

impl Default for OpenRanking {
  fn default() -> Self {
    Self::new(DEFAULT_OPEN_RANKING_PROVIDER, OpenRankingOptions::default())
  }
}

impl OpenRanking {
  pub fn new(provider: &str, options: OpenRankingOptions) -> Self {
    Self {
      provider: provider.trim_end_matches('/').into(),
      http: options.http.unwrap_or_default(),
      token_expiration: options.token_expiration.unwrap_or(300),
      account: Mutex::new(Account {
        signer: options.signer,
        authorization: None,
      }),
      capabilities: OnceCell::new(),
      search_cache: Mutex::new(LruCache::new(
        NonZeroUsize::new(1000).expect("positive capacity"),
      )),
    }
  }

  pub fn provider(&self) -> &str {
    &self.provider
  }

  pub fn set_signer(&self, signer: Option<Arc<dyn Signer>>) {
    *self.account.lock() = Account {
      signer,
      authorization: None,
    };
  }

  pub async fn discover(&self) -> Result<OpenRankingCapabilities, OpenRankingError> {
    self
      .capabilities
      .get_or_init(|| async {
        let request = self
          .http
          .get(format!("{}/.well-known/open-ranking.json", self.provider));
        let body = send(request, MAX_RESPONSE_BYTES).await?;
        serde_json::from_slice(&body).map_err(OpenRankingError::from)
      })
      .await
      .clone()
  }

  async fn authorization(&self, now: u64) -> Result<Option<String>, OpenRankingError> {
    let (signer, token) = {
      let mut account = self.account.lock();
      let Some(signer) = account.signer.clone() else {
        return Ok(None);
      };
      let token = account
        .authorization
        .as_ref()
        .filter(|known| known.expires > now.saturating_add(10))
        .cloned()
        .unwrap_or_else(|| {
          Arc::new(Authorization {
            expires: now.saturating_add(self.token_expiration),
            header: OnceCell::new(),
          })
        });
      account.authorization = Some(token.clone());
      (signer, token)
    };
    let result = token
      .header
      .get_or_init(|| async {
        let request = EventTemplate {
          kind: NOSTR_WEB_TOKEN_KIND,
          content: "Open Ranking request".into(),
          created_at: now,
          tags: vec![
            vec!["aud".into(), self.provider.clone()],
            vec!["iat".into(), now.to_string()],
            vec!["exp".into(), token.expires.to_string()],
          ],
        };
        let event = signer.sign_event(request).await?;
        Ok(create_nostr_web_token_authorization_header(&event))
      })
      .await;
    if result.is_err() {
      // A late refusal cannot invalidate an authorization issued by a new account.
      let mut account = self.account.lock();
      if account
        .authorization
        .as_ref()
        .is_some_and(|cached| Arc::ptr_eq(cached, &token))
      {
        account.authorization = None;
      }
    }
    result.clone().map(Some)
  }

  async fn post(&self, path: &str, body: &serde_json::Value) -> Result<Vec<u8>, OpenRankingError> {
    let mut request = self
      .http
      .post(format!("{}{path}", self.provider))
      .json(body);
    if let Some(header) = self.authorization(unix_now()).await? {
      request = request.header(reqwest::header::AUTHORIZATION, header);
    }
    send(request, MAX_RESPONSE_BYTES).await
  }

  pub async fn user_search(
    &self,
    query: &str,
    limit: Option<usize>,
    options: OpenRankingRequestOptions,
  ) -> Result<Vec<OpenRankingSearchResult>, OpenRankingError> {
    let key = (query.to_owned(), limit.unwrap_or(10), options.normalized());
    if let Some((expires, results)) = self.search_cache.lock().get(&key)
      && Instant::now() < *expires
    {
      return Ok(results.clone());
    }
    let mut request = serde_json::json!(&key.2);
    request["query"] = query.into();
    request["limit"] = key.1.into();
    let bytes = self.post("/search/pubkeys", &request).await?;
    let SearchResponse { mut results } = serde_json::from_slice(&bytes)?;
    results.sort_by(|a, b| b.rank.total_cmp(&a.rank));
    self.search_cache.lock().put(
      key,
      (Instant::now() + Duration::from_secs(300), results.clone()),
    );
    Ok(results)
  }

  pub async fn stats(
    &self,
    pubkey: &str,
    options: OpenRankingRequestOptions,
  ) -> Result<OpenRankingStats, OpenRankingError> {
    let mut request = serde_json::json!(options.normalized());
    request["pubkey"] = pubkey.into();
    let bytes = self.post("/stats/pubkey", &request).await?;
    serde_json::from_slice(&bytes).map_err(OpenRankingError::from)
  }
}

async fn send(request: reqwest::RequestBuilder, limit: usize) -> Result<Vec<u8>, OpenRankingError> {
  let mut response = request.send().await?;
  if !response.status().is_success() {
    let reason = response
      .headers()
      .get("X-Reason")
      .and_then(|v| v.to_str().ok())
      .unwrap_or_default();
    return Err(OpenRankingError::Request {
      status: response.status().as_u16(),
      reason: reason.into(),
    });
  }
  let mut bytes = Vec::new();
  while let Some(chunk) = response.chunk().await? {
    if chunk.len() > limit - bytes.len() {
      return Err(OpenRankingError::ResponseTooLarge);
    }
    bytes.extend_from_slice(&chunk);
  }
  Ok(bytes)
}

#[cfg(test)]
mod tests;
