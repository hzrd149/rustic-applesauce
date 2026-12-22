mod methods;
pub use methods::*;

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::{StreamExt, stream};
use reqwest::{Client, ClientBuilder, StatusCode, Url};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::factory::EventTemplate;
use crate::relay::{AuthSigner, Relay, TypedRelaySocket};
use crate::rx::{self, BehaviorSubject, ObservableExt, Observer, Rx};
use crate::signers::{Signer, verify_event};

const MAX_RESPONSE: usize = 1024 * 1024;
type Result<T> = std::result::Result<T, RelayManagementError>;
type List<T> = Rx<Vec<T>, RelayManagementError>;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct RelayManagementError {
  pub message: String,
  pub method: Option<String>,
  pub status_code: Option<u16>,
}

impl RelayManagementError {
  pub fn new(message: impl Into<String>, method: Option<String>, status_code: Option<u16>) -> Self {
    Self {
      message: message.into(),
      method,
      status_code,
    }
  }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct ManagedPubkey {
  pub pubkey: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub reason: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct ManagedEvent {
  pub id: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub reason: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct ManagedIp {
  pub ip: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub reason: Option<String>,
}

struct Rpc {
  url: Url,
  client: Client,
  signer: Arc<dyn AuthSigner>,
}

impl Rpc {
  fn new(relay: &str, signer: Arc<dyn AuthSigner>, builder: ClientBuilder) -> Result<Self> {
    let invalid = || RelayManagementError::new("Invalid relay management URL", None, None);
    let (scheme, address) = relay.split_once(':').ok_or_else(invalid)?;
    let scheme = match scheme.to_ascii_lowercase().as_str() {
      "ws" | "http" => "http",
      "wss" | "https" => "https",
      _ => return Err(invalid()),
    };
    let url = Url::parse(&format!("{scheme}:{address}")).map_err(|_| invalid())?;
    if !url.username().is_empty() || url.password().is_some() || url.fragment().is_some() {
      return Err(invalid());
    }
    // NIP-98 signs a specific URL. Never follow a redirect with that token.
    let client = builder
      .redirect(reqwest::redirect::Policy::none())
      .timeout(Duration::from_secs(30))
      .build()
      .map_err(|e| RelayManagementError::new(e.to_string(), None, None))?;
    Ok(Self {
      url,
      client,
      signer,
    })
  }

  async fn request<T: DeserializeOwned>(&self, method: &str, params: &[Value]) -> Result<T> {
    let failed = |msg: String| RelayManagementError::new(msg, Some(method.to_owned()), None);
    let body = serde_json::to_vec(&RelayRpcRequest { method, params })
      .expect("RPC arguments contain only strings and JSON values");
    let template = EventTemplate {
      kind: 27235,
      created_at: SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs(),
      tags: vec![
        vec!["u".into(), self.url.to_string()],
        vec!["method".into(), "POST".into()],
        vec!["payload".into(), hex::encode(Sha256::digest(&body))],
      ],
      content: String::new(),
    };
    let signed = self
      .signer
      .sign_auth(template.clone())
      .await
      .map_err(failed)?;
    if signed.kind != template.kind
      || signed.tags != template.tags
      || signed.created_at != template.created_at
      || signed.content != template.content
      || !verify_event(&signed)
    {
      return Err(failed("Invalid NIP-98 authorization event".into()));
    }
    let token = STANDARD.encode(
      serde_json::to_vec(&signed).expect("a signed event contains only JSON-compatible fields"),
    );
    let response = self
      .client
      .post(self.url.clone())
      .header(reqwest::header::CONTENT_TYPE, "application/nostr+json+rpc")
      .header(reqwest::header::AUTHORIZATION, format!("Nostr {token}"))
      .body(body)
      .send()
      .await
      .map_err(|e| failed(e.to_string()))?;
    let status = response.status();
    let failure =
      |msg: String| RelayManagementError::new(msg, Some(method.to_owned()), Some(status.as_u16()));
    if status == StatusCode::UNAUTHORIZED {
      return Err(failure(
        "Unauthorized: Invalid or missing NIP-98 authentication".into(),
      ));
    }
    let mut chunks = response.bytes_stream();
    let mut bytes = Vec::new();
    while let Some(chunk) = chunks.next().await {
      let chunk = chunk.map_err(|e| failure(e.to_string()))?;
      if bytes.len().saturating_add(chunk.len()) > MAX_RESPONSE {
        return Err(failure("Relay management response too large".into()));
      }
      bytes.extend_from_slice(&chunk);
    }
    if !status.is_success() {
      return Err(failure(format!(
        "HTTP {}: {}",
        status.as_u16(),
        String::from_utf8_lossy(&bytes)
      )));
    }
    let data: Value = serde_json::from_slice(&bytes).map_err(|e| failure(e.to_string()))?;
    match RelayRpcResponse::from_value(data).map_err(failure)? {
      RelayRpcResponse::Success(reply) => Ok(reply.result),
      RelayRpcResponse::Failure(reply) => Err(failure(format!("RPC error: {}", reply.error))),
    }
  }
}

struct Query<T> {
  refresh: BehaviorSubject<()>,
  data: List<T>,
}

impl<T: DeserializeOwned + Send + Clone + 'static> Query<T> {
  fn new(rpc: &Arc<Rpc>, method: &'static str) -> Self {
    let refresh = BehaviorSubject::shared(());
    let rpc = rpc.clone();
    let source = refresh
      .clone()
      .with_error_type::<RelayManagementError>()
      .switch_map(move |_| {
        let rpc = rpc.clone();
        rx::try_cold(move || {
          let rpc = rpc.clone();
          stream::once(async move { rpc.request(method, &[]).await })
        })
      })
      .into_cloneable_boxed();
    Self {
      refresh,
      data: rx::share_replay(source, 1, false),
    }
  }

  fn refresh(&self) {
    let _ = self.refresh.clone().on_next(());
  }
}

struct Queries {
  methods: Query<String>,
  banned: Query<ManagedPubkey>,
  allowed: Query<ManagedPubkey>,
  moderation: Query<ManagedEvent>,
  events: Query<ManagedEvent>,
  kinds: Query<u64>,
  ips: Query<ManagedIp>,
}

#[derive(Clone)]
pub struct RelayManagement<S: TypedRelaySocket> {
  relay: Relay<S>,
  rpc: Arc<Rpc>,
  lists: Arc<Queries>,
}

impl<S: TypedRelaySocket> RelayManagement<S> {
  pub fn new(relay: Relay<S>, signer: Arc<dyn AuthSigner>) -> Result<Self> {
    Self::with_client_builder(relay, signer, Client::builder())
  }

  pub fn with_signer(relay: Relay<S>, signer: Arc<dyn Signer>) -> Result<Self> {
    Self::new(
      relay,
      Arc::new(move |template| {
        let signer = signer.clone();
        async move {
          signer
            .sign_event(template)
            .await
            .map_err(|error| error.to_string())
        }
      }),
    )
  }

  pub fn with_client_builder(
    relay: Relay<S>,
    signer: Arc<dyn AuthSigner>,
    builder: ClientBuilder,
  ) -> Result<Self> {
    let rpc = Arc::new(Rpc::new(relay.url(), signer, builder)?);
    let lists = Arc::new(Queries {
      methods: Query::new(&rpc, SupportedMethodsMethod::NAME),
      banned: Query::new(&rpc, ListBannedPubkeysMethod::NAME),
      allowed: Query::new(&rpc, ListAllowedPubkeysMethod::NAME),
      moderation: Query::new(&rpc, ListEventsNeedingModerationMethod::NAME),
      events: Query::new(&rpc, ListBannedEventsMethod::NAME),
      kinds: Query::new(&rpc, ListAllowedKindsMethod::NAME),
      ips: Query::new(&rpc, ListBlockedIpsMethod::NAME),
    });
    Ok(Self { relay, rpc, lists })
  }

  pub fn relay(&self) -> &Relay<S> {
    &self.relay
  }
  pub fn signer(&self) -> &Arc<dyn AuthSigner> {
    &self.rpc.signer
  }
  pub async fn request<T: DeserializeOwned>(&self, method: &str, params: &[Value]) -> Result<T> {
    self.rpc.request(method, params).await
  }

  pub async fn execute<M: RelayManagementMethod>(&self, method: M) -> Result<M::Response> {
    self.request(M::NAME, &method.params()).await
  }

  pub async fn supported_methods(&self) -> Result<Vec<String>> {
    self.execute(SupportedMethodsMethod).await
  }
  pub async fn list_banned_pubkeys(&self) -> Result<Vec<ManagedPubkey>> {
    self.execute(ListBannedPubkeysMethod).await
  }
  pub async fn list_allowed_pubkeys(&self) -> Result<Vec<ManagedPubkey>> {
    self.execute(ListAllowedPubkeysMethod).await
  }
  pub async fn list_events_needing_moderation(&self) -> Result<Vec<ManagedEvent>> {
    self.execute(ListEventsNeedingModerationMethod).await
  }
  pub async fn list_banned_events(&self) -> Result<Vec<ManagedEvent>> {
    self.execute(ListBannedEventsMethod).await
  }
  pub async fn list_allowed_kinds(&self) -> Result<Vec<u64>> {
    self.execute(ListAllowedKindsMethod).await
  }
  pub async fn list_blocked_ips(&self) -> Result<Vec<ManagedIp>> {
    self.execute(ListBlockedIpsMethod).await
  }

  pub async fn ban_pubkey(&self, pubkey: &str, reason: Option<&str>) -> Result<bool> {
    let result = self.execute(BanPubkeyMethod { pubkey, reason }).await?;
    self.lists.banned.refresh();
    Ok(result)
  }
  pub async fn allow_pubkey(&self, pubkey: &str, reason: Option<&str>) -> Result<bool> {
    let result = self.execute(AllowPubkeyMethod { pubkey, reason }).await?;
    self.lists.allowed.refresh();
    self.lists.banned.refresh();
    Ok(result)
  }
  pub async fn allow_event(&self, id: &str, reason: Option<&str>) -> Result<bool> {
    let result = self.execute(AllowEventMethod { id, reason }).await?;
    self.lists.events.refresh();
    self.lists.moderation.refresh();
    Ok(result)
  }
  pub async fn ban_event(&self, id: &str, reason: Option<&str>) -> Result<bool> {
    let result = self.execute(BanEventMethod { id, reason }).await?;
    self.lists.events.refresh();
    self.lists.moderation.refresh();
    Ok(result)
  }
  pub async fn change_relay_name(&self, name: &str) -> Result<bool> {
    self.execute(ChangeRelayNameMethod(name)).await
  }
  pub async fn change_relay_description(&self, description: &str) -> Result<bool> {
    self
      .execute(ChangeRelayDescriptionMethod(description))
      .await
  }
  pub async fn change_relay_icon(&self, icon_url: &str) -> Result<bool> {
    self.execute(ChangeRelayIconMethod(icon_url)).await
  }
  pub async fn allow_kind(&self, kind: u64) -> Result<bool> {
    let result = self.execute(AllowKindMethod(kind)).await?;
    self.lists.kinds.refresh();
    Ok(result)
  }
  pub async fn disallow_kind(&self, kind: u64) -> Result<bool> {
    let result = self.execute(DisallowKindMethod(kind)).await?;
    self.lists.kinds.refresh();
    Ok(result)
  }
  pub async fn block_ip(&self, ip: &str, reason: Option<&str>) -> Result<bool> {
    let result = self.execute(BlockIpMethod { ip, reason }).await?;
    self.lists.ips.refresh();
    Ok(result)
  }
  pub async fn unblock_ip(&self, ip: &str) -> Result<bool> {
    let result = self.execute(UnblockIpMethod(ip)).await?;
    self.lists.ips.refresh();
    Ok(result)
  }
  pub fn support_methods_observable(&self) -> List<String> {
    self.lists.methods.data.clone()
  }
  pub fn banned_pubkeys_observable(&self) -> List<ManagedPubkey> {
    self.lists.banned.data.clone()
  }
  pub fn allowed_pubkeys_observable(&self) -> List<ManagedPubkey> {
    self.lists.allowed.data.clone()
  }
  pub fn events_needing_moderation_observable(&self) -> List<ManagedEvent> {
    self.lists.moderation.data.clone()
  }
  pub fn banned_events_observable(&self) -> List<ManagedEvent> {
    self.lists.events.data.clone()
  }
  pub fn allowed_kinds_observable(&self) -> List<u64> {
    self.lists.kinds.data.clone()
  }
  pub fn blocked_ips_observable(&self) -> List<ManagedIp> {
    self.lists.ips.data.clone()
  }
}

#[cfg(test)]
mod tests;
