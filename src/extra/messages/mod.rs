mod attachments;
mod authentication;
mod cache;
mod client;
mod control;
mod drafts;
mod helpers;
mod index;
pub mod legacy;
pub mod ndr;
mod pool;
mod storage;
pub mod wrapped;

pub use attachments::*;
pub use authentication::*;
pub(crate) use cache::*;
pub use control::*;
pub use drafts::*;
pub use helpers::*;
pub use index::*;
pub use legacy::*;
pub use pool::*;
pub use storage::*;
pub use wrapped::*;

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum MessageError {
  #[error(transparent)]
  Incomplete(std::sync::Arc<WrappedMessagePublicationError>),
  #[error("NDR operation failed: {0}")]
  Ndr(String),
  #[error("NDR deadlines must be positive finite numbers")]
  InvalidDeadline,
  #[error("NDR signer changed the owner event")]
  SignerChangedEvent,
  #[error(transparent)]
  Factory(#[from] crate::factory::FactoryError),
  #[error("invalid configuration: {0}")]
  InvalidConfiguration(&'static str),
  #[error("invalid gift wrap: {0}")]
  InvalidGiftWrap(&'static str),
  #[error("persisted failure: {0}")]
  Persisted(String),
  #[error("conversation draft is empty")]
  NoDraft,
  #[error("publication was discarded")]
  Discarded,
  #[error("publication belongs to another conversation")]
  ForeignPublication,
  #[error("message client has been disposed")]
  Disposed,
  #[error("operation was cancelled")]
  Cancelled,
  #[error("request timed out")]
  Timeout,
  #[error("no message uploader is configured")]
  MissingUploader,
  #[error("attachment has no URL")]
  NoAttachmentUrl,
  #[error("attachment exceeded the {0} byte limit")]
  AttachmentLimit(u64),
  #[error("could not load the requested attachment")]
  AttachmentFetch,
  #[error("attachment server responded {0}")]
  AttachmentStatus(u16),
  #[error("attachment encryption failed")]
  AttachmentEncryption,
  #[error("attachment authentication or decryption failed")]
  AttachmentDecryption,
  #[error("message storage failed")]
  Storage,
  #[error("malformed persisted message data")]
  InvalidData,
  #[error("unsupported draft version")]
  DraftVersion,
  #[error("a matching signer is required")]
  SignerUnavailable,
  #[error("signer does not match message client owner")]
  SignerMismatch,
  #[error("message is invalid for this conversation")]
  InvalidMessage,
  #[error("invalid message public key")]
  InvalidPubkey,
  #[error("message is not loaded")]
  NotLoaded,
  #[error("no delivery relay available")]
  NoRelays,
  #[error("no relay accepted this event")]
  Rejected,
  #[error("authentication is required for {url}")]
  AuthRequired {
    url: String,
    challenge: Option<String>,
  },
  #[error("no pending authentication request")]
  NoAuthRequest,
  #[error("message delivery lagged by {0} events")]
  Lagged(u64),
  #[error("message queue is at capacity")]
  Busy,
  #[error("relay operation failed")]
  Relay,
  #[error(transparent)]
  RelayCause(#[from] MessageRelayError),
  #[error(transparent)]
  Signer(#[from] crate::signers::SignerError),
  #[error(transparent)]
  Content(#[from] crate::helpers::ContentError),
  #[error(transparent)]
  Message(#[from] crate::common::helpers::MessageError),
  #[error(transparent)]
  Loader(#[from] crate::loaders::LoaderError),
  #[error(transparent)]
  Cache(#[from] crate::extra::helpers::IdleTimeoutError<crate::loaders::LoaderError>),
}
impl From<nostr_double_ratchet::Error> for MessageError {
  fn from(error: nostr_double_ratchet::Error) -> Self {
    Self::Ndr(error.to_string())
  }
}

impl From<crate::rx::ValueError<MessageError>> for MessageError {
  fn from(error: crate::rx::ValueError<MessageError>) -> Self {
    match error {
      crate::rx::ValueError::Empty => Self::Cancelled,
      crate::rx::ValueError::Source(cause) => cause,
    }
  }
}

impl From<serde_json::Error> for MessageError {
  fn from(_: serde_json::Error) -> Self {
    Self::InvalidData
  }
}

impl From<rusqlite::Error> for MessageError {
  fn from(_: rusqlite::Error) -> Self {
    Self::Storage
  }
}
#[cfg(test)]
pub(crate) mod tests;
