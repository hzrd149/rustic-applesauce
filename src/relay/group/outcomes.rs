use crate::relay::identity::{RelayIdentity, RelayIdentityError};
use crate::relay::pool::PooledRelayError;
use crate::relay::protocol::{
  ParentSignal, RelayClientError, RelayCountResponse, RelayReqMessage, is_req_progress,
};
use crate::relay::support::negentropy::SyncError;
use crate::relay::support::{LivenessFailure, RequestFailure};
use crate::streams::StreamError;
use indexmap::IndexMap;
use std::error::Error;
use std::sync::Arc;
use std::time::Duration;

/// An attributed original failure, retained for inspection and downcasting.
#[derive(Clone, Debug)]
pub struct RelayFailure(pub Arc<dyn Error + Send + Sync>, Option<LivenessFailure>);

impl std::fmt::Display for RelayFailure {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    std::fmt::Display::fmt(self.0.as_ref(), f)
  }
}

impl Error for RelayFailure {
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    Some(self.0.as_ref())
  }
}

impl RelayFailure {
  pub fn new(cause: impl Error + Send + Sync + 'static) -> Self {
    Self(Arc::new(cause), None)
  }

  pub(crate) fn liveness(&self) -> Option<LivenessFailure> {
    self.1
  }
}

impl<P: ParentSignal + std::fmt::Debug + Send + Sync + 'static>
  From<PooledRelayError<RelayClientError<P>>> for RelayFailure
{
  fn from(error: PooledRelayError<RelayClientError<P>>) -> Self {
    // Capture transport-specific evidence before erasing the socket type.
    // The client classifier is local to this relay and never inspects a URL.
    let evidence = match &error {
      PooledRelayError::Relay(cause) => Some(cause.classify("")),
      _ => None,
    };
    Self(Arc::new(error), evidence)
  }
}

impl<P: std::fmt::Debug + Send + Sync + 'static> From<PooledRelayError<SyncError<P>>>
  for RelayFailure
{
  fn from(error: PooledRelayError<SyncError<P>>) -> Self {
    Self::new(error)
  }
}

/// Failure of a group operation. Individual failed relays do not fail a
/// request while another member is still pending or has reached EOSE.
#[derive(Clone, Debug, thiserror::Error)]
pub enum RelayGroupError {
  #[error("All relays failed")]
  AllFailed {
    outcomes: IndexMap<RelayIdentity, RelayFailure>,
  },
  #[error(transparent)]
  Identity(#[from] RelayIdentityError),
  #[error(transparent)]
  Config(#[from] super::GroupConfigError),
  #[error("group membership is controlled by an observable")]
  Controlled,
  #[error(transparent)]
  Membership(#[from] StreamError),
  #[error("group subscriber lagged and missed {missed} values")]
  Lagged { missed: u64 },
  #[error("group request timed out after {0:?}")]
  Timeout(Duration),
  #[error(transparent)]
  Source(#[from] RelayFailure),
}

impl From<crate::rx::DeliveryError<RelayGroupError>> for RelayGroupError {
  fn from(error: crate::rx::DeliveryError<Self>) -> Self {
    match error {
      crate::rx::DeliveryError::Source(cause) => cause,
      crate::rx::DeliveryError::Lagged { missed } => Self::Lagged { missed },
    }
  }
}

impl RelayGroupError {
  pub fn new(entries: impl IntoIterator<Item = (RelayIdentity, RelayFailure)>) -> Self {
    Self::AllFailed {
      outcomes: entries.into_iter().collect(),
    }
  }

  pub fn errors(&self) -> impl Iterator<Item = &RelayFailure> {
    self.outcomes().into_iter().flat_map(IndexMap::values)
  }

  pub fn outcomes(&self) -> Option<&IndexMap<RelayIdentity, RelayFailure>> {
    match self {
      Self::AllFailed { outcomes } => Some(outcomes),
      _ => None,
    }
  }
}

#[derive(Clone, Debug)]
pub enum GroupReqMessage {
  Message(RelayReqMessage),
  Error {
    from: RelayIdentity,
    error: RelayFailure,
  },
}

pub fn is_group_req_progress(value: &GroupReqMessage) -> bool {
  match value {
    GroupReqMessage::Message(message) => is_req_progress(message),
    GroupReqMessage::Error { .. } => false,
  }
}

#[derive(Clone, Debug)]
pub struct PublishResponse {
  pub ok: bool,
  pub from: RelayIdentity,
  pub message: String,
  pub error: Option<RelayFailure>,
}

pub type RelayOutcome<T> = Result<T, RelayFailure>;
pub type RelayCountOutcomes = IndexMap<RelayIdentity, RelayOutcome<RelayCountResponse>>;
