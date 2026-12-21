use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use indexmap::IndexMap;
use serde::{Deserialize, Serialize, de::Error as _};
use tokio_util::sync::CancellationToken;

use crate::{
  Event, Filter,
  extra::messages::{MessageError, MessageOperationOptions, MessagePool},
  helpers::EncryptedContentCache,
  loaders::CacheRequest,
  relay::protocol::RelayAuthOptions,
  rx::Rx,
  signers::Signer,
  store::{AsyncRumorStore, EventStore, RumorStore},
  streams::BoxStream,
};

#[derive(Clone)]
pub struct GiftWrapReceiverOptions {
  pub pubkey: String,
  pub event_store: EventStore,
  pub pool: Arc<dyn MessagePool>,
  pub signer: Option<Arc<dyn Signer>>,
  pub rumor_store: Option<RumorStore>,
  pub async_rumor_store: Option<AsyncRumorStore>,
  pub processing_store: Option<Arc<dyn GiftWrapProcessingStore>>,
  pub relays: Option<Vec<String>>,
  pub relay_stream: Option<Rx<Vec<String>>>,
  pub fallback_relays: Vec<String>,
  pub fallback_stream: Option<Rx<Vec<String>>>,
  pub extra_relays: Vec<String>,
  pub extra_stream: Option<Rx<Vec<String>>>,
  pub filter: Filter,
  pub cache_request: Option<CacheRequest>,
  pub decryption_cache: Option<Arc<dyn EncryptedContentCache>>,
  pub auto_unlock: bool,
  pub auto_auth: bool,
  pub auth_options: RelayAuthOptions,
  pub decryption_concurrency: usize,
  pub processing_concurrency: Option<usize>,
  pub timeout: Duration,
  pub decryption_timeout: Duration,
  pub max_queued: usize,
  pub history_span: u64,
  pub retry_policy: GiftWrapRetryPolicy,
}

impl GiftWrapReceiverOptions {
  pub fn new(pubkey: String, event_store: EventStore, pool: Arc<dyn MessagePool>) -> Self {
    Self {
      pubkey,
      event_store,
      pool,
      signer: None,
      rumor_store: None,
      async_rumor_store: None,
      processing_store: None,
      relays: None,
      relay_stream: None,
      fallback_relays: Vec::new(),
      fallback_stream: None,
      extra_relays: Vec::new(),
      extra_stream: None,
      filter: Filter::default(),
      cache_request: None,
      decryption_cache: None,
      auto_unlock: false,
      auto_auth: false,
      auth_options: RelayAuthOptions {
        auth_timeout: None,
        ..Default::default()
      },
      decryption_concurrency: 4,
      processing_concurrency: None,
      timeout: Duration::from_secs(10),
      decryption_timeout: Duration::from_secs(60),
      max_queued: 64,
      history_span: 30 * 86400,
      retry_policy: GiftWrapRetryPolicy::default(),
    }
  }
}

pub type GiftWrapOperationOptions = MessageOperationOptions;

#[derive(Clone, Debug)]
pub struct GiftWrapHistoryOptions {
  pub signal: CancellationToken,
  pub since: Option<u64>,
  pub until: Option<u64>,
  pub follow_relays: bool,
}

impl Default for GiftWrapHistoryOptions {
  fn default() -> Self {
    Self {
      signal: CancellationToken::new(),
      since: None,
      until: None,
      follow_relays: true,
    }
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GiftWrapOperation {
  Read,
  Cache,
  Decrypt,
  Storage,
  Persistence,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GiftWrapReceiverError {
  pub operation: GiftWrapOperation,
  pub error: MessageError,
  pub event_id: Option<String>,
  pub failure: Option<GiftWrapFailure>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum GiftWrapFailureCode {
  InvalidEnvelope,
  InvalidSeal,
  InvalidRumor,
  SignerUnavailable,
  SignerMismatch,
  SignerRejected,
  DecryptionFailed,
  Timeout,
  StorageFailed,
  PersistenceFailed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GiftWrapStage {
  Envelope,
  Wrap,
  Seal,
  Rumor,
  Storage,
  Checkpoint,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GiftWrapRetry {
  Never,
  Manual,
  Automatic,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GiftWrapFailure {
  pub event_id: String,
  pub stage: GiftWrapStage,
  pub code: GiftWrapFailureCode,
  pub cause: MessageError,
  pub attempts: u64,
  pub retry: GiftWrapRetry,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GiftWrapReadResult {
  Success {
    event: Event,
    rumor: Event,
  },
  Failed {
    event: Event,
    failure: GiftWrapFailure,
  },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GiftWrapSignerFailure {
  Rejected,
  DecryptionFailed(GiftWrapRetry),
}

pub type GiftWrapClassifier = Arc<dyn Fn(&MessageError) -> GiftWrapSignerFailure + Send + Sync>;

#[derive(Clone)]
pub struct GiftWrapRetryPolicy {
  pub max_attempts: u64,
  pub delay: Duration,
  pub max_delay: Duration,
  pub classify: Option<GiftWrapClassifier>,
}

impl Default for GiftWrapRetryPolicy {
  fn default() -> Self {
    Self {
      max_attempts: 1,
      delay: Duration::from_secs(1),
      max_delay: Duration::from_secs(30),
      classify: None,
    }
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GiftWrapProcessingStatus {
  Processing,
  Failed,
  Completed,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GiftWrapSavedFailure {
  pub event_id: String,
  pub stage: GiftWrapStage,
  pub code: GiftWrapFailureCode,
  pub message: String,
  pub attempts: u64,
  pub retry: GiftWrapRetry,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GiftWrapProcessingRecord {
  pub version: u8,
  pub event_id: String,
  pub status: GiftWrapProcessingStatus,
  pub attempts: u64,
  pub stage: GiftWrapStage,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub rumor_id: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub failure: Option<GiftWrapSavedFailure>,
  #[serde(
    default,
    deserialize_with = "retry_time",
    skip_serializing_if = "Option::is_none"
  )]
  pub retry_at: Option<u64>,
}

fn retry_time<'de, D: serde::Deserializer<'de>>(input: D) -> Result<Option<u64>, D::Error> {
  // JS permits fractional millisecond delays. Rounding up prevents a retry
  // from firing before the recorded time. Only an absent field means no timer.
  let time = serde_json::Number::deserialize(input)?;
  if let Some(whole) = time.as_u64() {
    return Ok(Some(whole));
  }
  let millis = time
    .as_f64()
    .filter(|millis| millis.is_finite() && *millis >= 0.0)
    .ok_or_else(|| D::Error::custom("invalid gift wrap retry time"))?;
  Ok(Some(millis.ceil() as u64))
}

#[async_trait]
pub trait GiftWrapProcessingStore: Send + Sync {
  // Restore raw rows independently so a malformed checkpoint never poisons a whole page.
  fn list(&self) -> BoxStream<Result<serde_json::Value, MessageError>>;
  async fn set(&self, record: GiftWrapProcessingRecord) -> Result<(), MessageError>;
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GiftWrapDecryptionState {
  pub total: usize,
  pub unlocked: usize,
  pub locked: usize,
  pub pending: usize,
  pub errors: IndexMap<String, GiftWrapFailure>,
}
