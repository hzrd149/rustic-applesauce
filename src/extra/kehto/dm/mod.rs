use super::*;
use async_trait::async_trait;
use futures_util::future::join_all;
use indexmap::{IndexMap, IndexSet};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use tokio::sync::{OnceCell, watch};

pub use crate::extra::messages::ndr::{
  NdrTransport as KehtoNdrTransport, NdrTransportOptions as KehtoNdrTransportOptions,
  create_ndr_transport,
};
mod router;
mod service;
pub use service::*;
mod ndr;
mod nostr;
pub use ndr::*;
pub use nostr::*;
mod cordn;
pub use cordn::*;
mod adapter;
mod multi;
pub use adapter::*;
pub use multi::*;
pub use router::*;

#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DmSendRequest {
  pub recipients: Vec<String>,
  pub content: String,
  pub client_message_id: Option<String>,
  pub conversation_id: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DmProtocolSupport {
  Supported,
  Unsupported,
  #[default]
  Unknown,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct DmRecipientSupport {
  pub recipient: String,
  pub support: DmProtocolSupport,
  pub relays: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct DmProtocolAvailability {
  pub can_send: bool,
  pub support: DmProtocolSupport,
  pub recipients: Vec<DmRecipientSupport>,
  pub has_fallback: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DmConversationKind {
  #[default]
  Direct,
  Group,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DmProtocolConversation {
  pub id: String,
  pub kind: DmConversationKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DmMessageStatus {
  Sending,
  Sent,
  Delivered,
  Failed,
  #[default]
  Received,
}

#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DmProtocolMessage {
  pub participants: Vec<String>,
  pub conversation: Option<DmProtocolConversation>,
  pub id: String,
  pub sender_pubkey: String,
  pub created_at: u64,
  pub content: String,
  pub status: DmMessageStatus,
}

#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DmMessage {
  pub conversation_id: String,
  pub id: String,
  pub sender_pubkey: String,
  pub created_at: u64,
  pub content: String,
  pub status: DmMessageStatus,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DmPublicationResult {
  pub recipient: String,
  pub event_id: String,
  pub accepted: bool,
  pub error: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DmPublicationError {
  pub protocol_message: DmProtocolMessage,
  pub publications: Vec<DmPublicationResult>,
}

impl DmPublicationError {
  pub fn new(protocol_message: DmProtocolMessage, publications: Vec<DmPublicationResult>) -> Self {
    Self {
      protocol_message,
      publications,
    }
  }
}

impl std::fmt::Display for DmPublicationError {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    let count = self
      .publications
      .iter()
      .filter(|result| result.accepted)
      .count();
    write!(
      f,
      "DM publication incomplete: {count}/{} envelopes accepted",
      self.publications.len()
    )
  }
}
impl std::error::Error for DmPublicationError {}

#[derive(Clone, Default)]
pub struct DmOperationContext {
  pub window_id: Option<String>,
  pub signal: ApprovalSignal,
}

#[derive(Clone)]
pub struct DmReadContext {
  pub operation: DmOperationContext,
  pub history: bool,
}

impl std::ops::Deref for DmReadContext {
  type Target = DmOperationContext;
  fn deref(&self) -> &Self::Target {
    &self.operation
  }
}

type Publish = Arc<dyn Fn() -> BoxFuture<'static, KehtoResult<DmProtocolMessage>> + Send + Sync>;

#[derive(Clone)]
pub struct DmPreparedSend {
  pub message: Option<DmProtocolMessage>,
  publish: Publish,
}

impl DmPreparedSend {
  pub fn new<F, Fut>(message: Option<DmProtocolMessage>, publish: F) -> Self
  where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = KehtoResult<DmProtocolMessage>> + Send + 'static,
  {
    Self {
      message,
      publish: Arc::new(move || Box::pin(publish())),
    }
  }
  pub async fn publish(&self) -> KehtoResult<DmProtocolMessage> {
    (self.publish)().await
  }
}

#[async_trait]
pub trait DmProtocolSession: Send + Sync + 'static {
  fn owner_pubkey(&self) -> &str;
  async fn discover(
    &self,
    request: &DmSendRequest,
    context: &DmOperationContext,
  ) -> KehtoResult<DmProtocolAvailability>;
  fn messages(&self, context: DmReadContext) -> Rx<DmProtocolMessage, KehtoError>;
  async fn prepare_send(
    &self,
    request: &DmSendRequest,
    context: &DmOperationContext,
  ) -> KehtoResult<DmPreparedSend>;
  fn dispose(&self) {}
}

pub type DmSession = Arc<dyn DmProtocolSession>;

#[derive(Clone)]
pub struct DmProtocolAdapter {
  pub id: String,
  pub session: Rx<Option<DmSession>>,
  closed: Arc<AtomicBool>,
  on_close: Option<Arc<dyn Fn() + Send + Sync>>,
  invalidate: Arc<dyn Fn() + Send + Sync>,
}

fn until_closed<T: Clone + Send + Sync + 'static>(
  source: Rx<Option<T>>,
) -> (Rx<Option<T>>, impl Fn() + Send + Sync) {
  use crate::rx::{Observer, ReplaySubject, Termination};
  // Closing before the first subscriber must not activate a stale client later.
  let mut closed = ReplaySubject::<bool>::shared(Some(1));
  let _ = closed.on_next(false);
  let stream = rx::switch_map(closed.clone().into_cloneable_boxed(), move |finished| {
    if finished {
      rx::of(None)
    } else {
      source.clone()
    }
  });
  (stream, move || {
    let mut sender = closed.clone();
    let _ = sender.on_next(true);
    sender.on_termination(Termination::Completed);
  })
}

impl DmProtocolAdapter {
  pub fn new(id: impl Into<String>, session: Rx<Option<DmSession>>) -> Self {
    let (source, invalidate) = until_closed(session.default_if_empty(None).into_cloneable_boxed());
    Self {
      id: id.into(),
      session: rx::share_replay(source, 1, true),
      closed: Arc::default(),
      on_close: None,
      invalidate: Arc::new(invalidate),
    }
  }

  pub fn with_close(mut self, callback: impl Fn() + Send + Sync + 'static) -> Self {
    self.on_close = Some(Arc::new(callback));
    self
  }

  pub fn close(&self) {
    if self.closed.swap(true, Ordering::AcqRel) {
      return;
    }
    (self.invalidate)();
    if let Some(close) = &self.on_close {
      close();
    }
  }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DmStatus {
  pub available: bool,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub owner_pubkey: Option<String>,
  pub implementations: Vec<String>,
  pub capabilities: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DmParticipant {
  pub pubkey: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DmConversation {
  pub id: String,
  pub kind: DmConversationKind,
  pub participants: Vec<DmParticipant>,
  pub unread: usize,
  pub updated_at: u64,
}

#[derive(Clone, Default, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct DmQuery {
  pub conversation_id: Option<String>,
  pub cursor: Option<String>,
  pub limit: Option<usize>,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DmConversations {
  pub conversations: Vec<DmConversation>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub cursor: Option<String>,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DmMessages {
  pub messages: Vec<DmMessage>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub cursor: Option<String>,
}

pub type DmReceiver = Arc<dyn Fn(DmMessage) + Send + Sync>;

#[async_trait]
pub trait DmAdapter: Send + Sync + 'static {
  async fn status(&self) -> KehtoResult<DmStatus>;
  async fn conversations(&self, query: DmQuery) -> KehtoResult<DmConversations>;
  async fn messages(&self, query: DmQuery) -> KehtoResult<DmMessages>;
  async fn send(&self, request: DmSendRequest) -> KehtoResult<DmMessage>;
  async fn subscribe(&self, query: DmQuery, receive: DmReceiver) -> KehtoResult<String>;
  fn unsubscribe(&self, id: &str);
  fn close(&self) {}
}

struct Preparation<T> {
  recipients: BTreeSet<String>,
  content: String,
  value: OnceCell<KehtoResult<T>>,
}

type PreparationKey = (Option<String>, String);
pub struct DmPreparationCache<T>(Mutex<IndexMap<PreparationKey, Arc<Preparation<T>>>>);
impl<T> Default for DmPreparationCache<T> {
  fn default() -> Self {
    Self(Mutex::new(IndexMap::new()))
  }
}
impl<T: Clone> DmPreparationCache<T> {
  pub async fn prepare<F, Fut>(
    &self,
    request: &DmSendRequest,
    window_id: Option<&str>,
    create: F,
  ) -> KehtoResult<T>
  where
    F: FnOnce() -> Fut,
    Fut: Future<Output = KehtoResult<T>>,
  {
    let Some(id) = request
      .client_message_id
      .as_ref()
      .filter(|id| !id.is_empty())
    else {
      return create().await;
    };
    let key = (window_id.map(str::to_owned), id.clone());
    let recipients = request.recipients.iter().cloned().collect();
    let preparation = {
      let mut entries = self.0.lock();
      if let Some(previous) = entries.get(&key) {
        if previous.content != request.content || previous.recipients != recipients {
          return Err(KehtoError::Invalid(
            "DM clientMessageId belongs to another message",
          ));
        }
        previous.clone()
      } else {
        if entries.len() >= 100 {
          entries.shift_remove_index(0);
        }
        let next = Arc::new(Preparation {
          recipients,
          content: request.content.clone(),
          value: OnceCell::new(),
        });
        entries.insert(key.clone(), next.clone());
        next
      }
    };
    let value = preparation.value.get_or_init(create).await;
    if value.is_err() {
      let mut entries = self.0.lock();
      if entries
        .get(&key)
        .is_some_and(|p| Arc::ptr_eq(p, &preparation))
      {
        entries.shift_remove(&key);
      }
    }
    value.clone()
  }

  pub fn clear(&self) {
    self.0.lock().clear();
  }
}
