use std::{sync::Arc, time::Duration};

use futures_util::{StreamExt, future::BoxFuture};
use rx_rust::operators::creating::just::Just;
use thiserror::Error;
use tokio_util::sync::CancellationToken;

use crate::{
  Event, Filter,
  factory::EventTemplate,
  helpers::{self, EncryptedContentCache},
  rx::{self, ObservableExt, Rx},
  signers::{Signer, SignerError},
  store::EventStore,
  streams::Capacity,
};

mod account;
mod common;
mod count;
pub mod cvm;
pub mod dm;
mod identity;
mod lists;
mod outbox;
mod pool;
mod relay;
mod resource;
mod upload;
pub use dm::*;
pub mod host;
pub use host::*;
#[cfg(test)]
mod tests;
pub use account::*;
pub use common::*;
pub use count::*;
pub use cvm::*;
pub use identity::*;
pub use lists::*;
pub use outbox::*;
pub use pool::*;
pub use resource::*;
pub use upload::*;

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum KehtoError {
  #[error("No signer configured")]
  NoSigner,
  #[error("No approval callback configured")]
  NoApproval,
  #[error("User denied")]
  Denied,
  #[error("policy denied")]
  Revoked,
  #[error("signing identity changed")]
  IdentityChanged,
  #[error("operation timed out")]
  Timeout,
  #[error("relay list unavailable")]
  NoRelays,
  #[error(transparent)]
  DmPublication(Arc<dm::DmPublicationError>),
  #[error("not found")]
  NotFound,
  #[error("operation closed")]
  Closed,
  #[error("subscriber missed {0} events")]
  Lagged(u64),
  #[error("too many pending operations")]
  Saturated,
  #[error("{0}")]
  Invalid(&'static str),
  #[error("{0}")]
  Failure(String),
  #[error(transparent)]
  Signer(#[from] SignerError),
}

impl From<crate::StreamError> for KehtoError {
  fn from(crate::StreamError::Lagged { missed }: crate::StreamError) -> Self {
    Self::Lagged(missed)
  }
}

impl From<rx::DeliveryError<KehtoError>> for KehtoError {
  fn from(error: rx::DeliveryError<KehtoError>) -> Self {
    match error {
      rx::DeliveryError::Lagged { missed } => Self::Lagged(missed),
      rx::DeliveryError::Source(error) => error,
    }
  }
}

pub type KehtoResult<T> = Result<T, KehtoError>;
pub type ApprovalSignal = CancellationToken;
pub type KehtoApproval = Arc<dyn Fn(KehtoSignRequest) -> BoxFuture<'static, bool> + Send + Sync>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KehtoSignRequest {
  pub window_id: Option<String>,
  pub template: EventTemplate,
}

#[derive(Clone)]
pub struct KehtoContext {
  pub pool: Arc<dyn KehtoPool>,
  pub event_store: EventStore,
  pub account: Rx<Option<KehtoAccount>>,
  pub fallback_relays: Rx<Vec<String>>,
  pub fallback_blossom_servers: Rx<Vec<String>>,
  pub relay_selection: KehtoRelaySelectionOptions,
  pub decrypt: bool,
  pub allow_relay_hints: bool,
  pub decryption_cache: Rx<Option<Arc<dyn EncryptedContentCache>>>,
  pub approve: Option<KehtoApproval>,
  pub timeout: Duration,
  pub action_timeout: Duration,
  pub capacity: Capacity,
  pending: PendingDecryptions,
}

impl KehtoContext {
  pub fn new(pool: Arc<dyn KehtoPool>, event_store: EventStore) -> Self {
    Self {
      pool,
      event_store,
      account: configured(None),
      fallback_relays: configured(vec![]),
      fallback_blossom_servers: configured(vec![]),
      relay_selection: KehtoRelaySelectionOptions::default(),
      decrypt: false,
      allow_relay_hints: false,
      decryption_cache: configured(None),
      approve: None,
      timeout: Duration::from_secs(4),
      action_timeout: Duration::from_secs(60),
      capacity: Capacity::new(1024).expect("positive event capacity"),
      pending: PendingDecryptions::default(),
    }
  }

  pub fn with_signer(self, signer: Arc<dyn Signer>) -> Self {
    self.with_signer_stream(configured(Some(signer)))
  }

  pub fn with_signer_stream(mut self, signer: Rx<Option<Arc<dyn Signer>>>) -> Self {
    self.account = create_kehto_account(signer);
    self
  }

  pub fn with_approval<F, Fut>(mut self, approve: F) -> Self
  where
    F: Fn(KehtoSignRequest) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = bool> + Send + 'static,
  {
    self.approve = Some(Arc::new(move |request| Box::pin(approve(request))));
    self
  }

  async fn current(&self) -> KehtoResult<Option<KehtoAccount>> {
    first(self.account.clone(), self.timeout).await
  }

  async fn fallback(&self) -> KehtoResult<Vec<String>> {
    first(self.fallback_relays.clone(), self.timeout).await
  }

  async fn selection(&self) -> KehtoResult<KehtoRelaySelection> {
    first(relay_selection(self), self.timeout).await
  }

  async fn lookup(&self, kind: u64, pubkey: &str, identifier: Option<&str>) -> Option<Event> {
    settle(
      self.event_store.replaceable(kind, pubkey, identifier),
      self.timeout,
    )
    .await
  }
}

pub fn configured<T: Clone + Send + Sync + 'static>(value: T) -> Rx<T> {
  Just::new(value).into_shared().into_cloneable_boxed()
}

async fn first<T: Send + 'static>(source: Rx<T>, wait: Duration) -> KehtoResult<T> {
  tokio::time::timeout(wait, rx::first_value_from(source))
    .await
    .map_err(|_| KehtoError::Timeout)?
    .map_err(|_| KehtoError::Closed)
}

async fn settle<T: Send + 'static>(source: Rx<Option<T>>, wait: Duration) -> Option<T> {
  first(rx::defined(source), wait).await.ok()
}

async fn approved<T>(
  signal: &ApprovalSignal,
  f: impl Future<Output = KehtoResult<T>>,
) -> KehtoResult<T> {
  tokio::select! {
    biased;
    _ = signal.cancelled() => Err(KehtoError::Revoked),
    result = f => result,
  }
}

fn tag<'a>(event: &'a Event, kind: &str) -> Option<&'a str> {
  helpers::get_tag_value(event, kind)
}

fn tags<'a>(event: &'a Event, kind: &'a str) -> impl Iterator<Item = &'a str> {
  event
    .tags
    .iter()
    .filter(move |t| t.first().is_some_and(|k| k == kind))
    .filter_map(|t| t.get(1))
    .filter(|value| !value.is_empty())
    .map(String::as_str)
}

fn failed(error: impl std::fmt::Display) -> KehtoError {
  KehtoError::Failure(error.to_string())
}
