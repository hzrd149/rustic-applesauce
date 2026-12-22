use std::{ops::Deref, sync::Arc, time::Duration};

use futures_util::{StreamExt, future::BoxFuture};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio_util::task::AbortOnDropHandle;

use crate::{
  Event, Filter,
  factory::EventTemplate,
  helpers::{Lru, ProfilePointer, get_tag_value, unix_now},
  relay::{Nip01Codec, Relay, RelayClientFailure, RelayOptions, only_events},
  rx::{ObservableExt, ValueError, first_value_from},
  signers::{Signer, SignerError, verify_event},
  transport::{ConnectionDriverError, ManagedSocket, ManagedSocketEvent, ManagedSocketSetupError},
};

pub const VERTEX_RELAY: &str = "wss://relay.vertexlab.io";
pub const VERTEX_SEARCH_KIND: u64 = 5315;
pub const VERTEX_VERIFY_REPUTATION_KIND: u64 = 5312;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SortMethod {
  #[default]
  GlobalPagerank,
  PersonalizedPagerank,
  FollowerCount,
}

impl SortMethod {
  pub fn as_str(self) -> &'static str {
    match self {
      Self::GlobalPagerank => "globalPagerank",
      Self::PersonalizedPagerank => "personalizedPagerank",
      Self::FollowerCount => "followerCount",
    }
  }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SearchProfileResult {
  pub pubkey: String,
  pub rank: f64,
  #[serde(default, skip_serializing_if = "Vec::is_empty")]
  pub relays: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct VerifyReputationResult {
  pub pubkey: String,
  pub rank: f64,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub follows: Option<u64>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub followers: Option<u64>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerifyReputationOptions {
  pub target: String,
  #[serde(default)]
  pub sort: SortMethod,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub source: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub limit: Option<usize>,
}

#[derive(Debug, thiserror::Error)]
pub enum VertexError {
  #[error(transparent)]
  Signer(#[from] SignerError),
  #[error(transparent)]
  Relay(#[from] ValueError<RelayClientFailure<ManagedSocketEvent>>),
  #[error("{0}")]
  Provider(String),
  #[error("No credits tag found")]
  MissingCredits,
  #[error("Invalid Vertex response: {0}")]
  InvalidResponse(#[from] serde_json::Error),
}

pub type VertexDriver = BoxFuture<'static, Result<(), ConnectionDriverError>>;
type VertexRelay = Relay<Nip01Codec<ManagedSocket>>;

pub struct Vertex {
  relay: VertexRelay,
  signer: Arc<dyn Signer>,
  searches: Mutex<Lru<Vec<ProfilePointer>>>,
  auth_error: Arc<Mutex<Option<String>>>,
}

impl Deref for Vertex {
  type Target = VertexRelay;

  fn deref(&self) -> &Self::Target {
    &self.relay
  }
}

impl Vertex {
  pub fn new(signer: Arc<dyn Signer>) -> Result<(Self, VertexDriver), ManagedSocketSetupError> {
    Self::with_options(signer, VERTEX_RELAY, RelayOptions::default())
  }

  pub fn with_options(
    signer: Arc<dyn Signer>,
    url: impl Into<Arc<str>>,
    options: RelayOptions,
  ) -> Result<(Self, VertexDriver), ManagedSocketSetupError> {
    let (relay, driver) = Relay::websocket(url, options)?;
    let vertex = Self {
      relay: relay.clone(),
      signer: signer.clone(),
      searches: Mutex::new(Lru::with_ttl(1000, Duration::from_secs(3600), false)),
      auth_error: Arc::default(),
    };
    let error = vertex.auth_error.clone();
    // Observing status is passive. Only an operation on this relay should
    // cause a socket to open, and dropping its driver must stop signing.
    let driver = Box::pin(async move {
      let _auth = AbortOnDropHandle::new(tokio::spawn(auto_authenticate(relay, signer, error)));
      driver.await
    });
    Ok((vertex, driver))
  }

  pub fn last_auth_error(&self) -> Option<String> {
    self.auth_error.lock().clone()
  }

  async fn query(&self, kind: u64, tags: Vec<Vec<String>>) -> Result<String, VertexError> {
    let request = self
      .signer
      .sign_event(EventTemplate {
        kind,
        created_at: unix_now(),
        content: String::new(),
        tags,
      })
      .await?;
    let filter = Filter {
      kinds: Some(vec![kind + 1000, 7000]),
      tags: [
        ("#e".to_owned(), vec![request.id.clone()]),
        ("#p".to_owned(), vec![request.pubkey.clone()]),
      ]
      .into(),
      ..Default::default()
    };
    first_value_from(self.publish_observable(request, None)).await?;
    // The wire subscription ID alone does not authenticate a job reply.
    let replies = only_events(self.subscription_observable(vec![filter.clone()], None))
      .filter(move |event| is_response(event, &filter))
      .into_cloneable_boxed();
    let response = first_value_from(replies).await?;
    if response.kind == 7000
      && let Some(message) = response
        .tags
        .iter()
        .find(|tag| {
          tag.first().is_some_and(|s| s == "status") && tag.get(1).is_some_and(|s| s == "error")
        })
        .and_then(|tag| tag.get(2))
        .filter(|message| !message.is_empty())
    {
      return Err(VertexError::Provider(message.clone()));
    }
    Ok(response.content)
  }

  pub async fn user_search(&self, query: &str) -> Result<Vec<ProfilePointer>, VertexError> {
    self
      .user_search_with_options(query, SortMethod::default(), 10)
      .await
  }

  pub async fn user_search_with_options(
    &self,
    query: &str,
    sort: SortMethod,
    limit: usize,
  ) -> Result<Vec<ProfilePointer>, VertexError> {
    let sort = sort.as_str();
    let key = format!("{query}:{sort}:{limit}");
    if let Some(hit) = self.searches.lock().get(&key) {
      return Ok(hit.clone());
    }
    let source = self.signer.get_public_key().await?;
    let content = self
      .query(
        VERTEX_SEARCH_KIND,
        vec![
          param("search", query),
          param("limit", limit),
          param("source", source),
          param("sort", sort),
        ],
      )
      .await?;
    let mut results: Vec<SearchProfileResult> = serde_json::from_str(&content)?;
    // JS considers -0 and 0 equal and preserves ties in the provider's order.
    results.sort_by(|a, b| {
      b.rank
        .partial_cmp(&a.rank)
        .unwrap_or(std::cmp::Ordering::Equal)
    });
    let pointers: Vec<_> = results
      .into_iter()
      .map(|result| ProfilePointer {
        pubkey: result.pubkey,
        // The service's public hint is fixed even for alternate request relays.
        relays: vec![VERTEX_RELAY.to_owned()],
      })
      .collect();
    self.searches.lock().set(key, pointers.clone());
    Ok(pointers)
  }

  pub async fn verify_reputation(
    &self,
    options: VerifyReputationOptions,
  ) -> Result<Vec<VerifyReputationResult>, VertexError> {
    let mut tags = vec![
      param("target", options.target),
      param("sort", options.sort.as_str()),
      param("limit", options.limit.unwrap_or(5)),
    ];
    if let Some(source) = options.source.filter(|s| !s.is_empty()) {
      tags.push(param("source", source));
    }
    let content = self.query(VERTEX_VERIFY_REPUTATION_KIND, tags).await?;
    Ok(serde_json::from_str(&content)?)
  }

  pub async fn get_credit_balance(&self) -> Result<f64, VertexError> {
    let filter = Filter {
      kinds: Some(vec![22243]),
      ..Default::default()
    };
    let replies = self
      .request_observable(vec![filter.clone()], None)
      .filter(move |event| is_response(event, &filter))
      .into_cloneable_boxed();
    let response = first_value_from(replies).await?;
    let tag = response
      .tags
      .iter()
      .find(|tag| tag.first().is_some_and(|s| s == "credits"))
      .ok_or(VertexError::MissingCredits)?;
    Ok(parse_credits(tag.get(1).map_or("", String::as_str)))
  }

  pub fn close(&self) {
    self.relay.close();
  }
}

impl Drop for Vertex {
  fn drop(&mut self) {
    self.close();
  }
}

fn param(name: &str, value: impl ToString) -> Vec<String> {
  vec!["param".to_owned(), name.to_owned(), value.to_string()]
}

fn is_response(event: &Event, filter: &Filter) -> bool {
  filter.matches(event)
    && (event.kind != 7000 || get_tag_value(event, "status") == Some("error"))
    && verify_event(event)
}

// The credits tag uses JS parseInt semantics, including signed hex, trailing
// units and NaN for non-numeric text. An omitted or empty value means zero.
fn parse_credits(text: &str) -> f64 {
  if text.is_empty() {
    return 0.;
  }
  let text =
    text.trim_start_matches(|c: char| c.is_whitespace() && c != '\u{85}' || c == '\u{feff}');
  let (sign, text) = match text.as_bytes().first() {
    Some(b'-') => (-1., &text[1..]),
    Some(b'+') => (1., &text[1..]),
    _ => (1., text),
  };
  let value = if let Some(hex) = text.strip_prefix("0x").or_else(|| text.strip_prefix("0X")) {
    hex
      .chars()
      .map_while(|c| c.to_digit(16))
      .map(f64::from)
      .reduce(|n, d| n * 16. + d)
      .unwrap_or(f64::NAN)
  } else {
    let len = text.bytes().take_while(u8::is_ascii_digit).count();
    text[..len].parse().unwrap_or(f64::NAN)
  };
  sign * value
}

async fn auto_authenticate(
  relay: VertexRelay,
  signer: Arc<dyn Signer>,
  error: Arc<Mutex<Option<String>>>,
) {
  let mut statuses = relay.status();
  let mut previous = None;
  while let Some(status) = statuses.next().await {
    let challenge = status
      .challenge
      .filter(|v| !v.is_empty() && !status.authenticated);
    if previous == challenge {
      continue;
    }
    previous = challenge;
    if previous.is_some() {
      // Await one challenge at a time. Status also changes on unrelated wire
      // messages, which must not resubmit a rejected challenge.
      let result = relay
        .authenticate_with_signer(signer.as_ref(), Default::default())
        .await;
      *error.lock() = match result {
        Ok(ack) => (!ack.accepted).then_some(ack.message),
        Err(failure) => Some(failure.to_string()),
      };
    }
  }
}

#[cfg(test)]
mod tests;
