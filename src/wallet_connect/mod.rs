//! NIP-47 client and service over a caller-provided relay pool.

mod client;
pub mod factories;
pub mod helpers;
pub mod interop;
mod service;
pub mod types {
  pub use super::interop::{NostrPool, NostrPublishMethod, NostrSubscriptionMethod};
}

pub use client::*;
pub use helpers::*;
pub use interop::*;
pub use service::*;

use std::sync::Arc;

use crate::{Event, factory::FactoryError, signers::SignerError};

pub type EventVerifier = Arc<dyn Fn(&Event) -> bool + Send + Sync>;

#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
pub enum WalletConnectError {
  #[error(transparent)]
  Signer(#[from] SignerError),
  #[error(transparent)]
  Factory(#[from] FactoryError),
  #[error(transparent)]
  Wallet(#[from] WalletBaseError),
  #[error("{0}")]
  Invalid(&'static str),
  #[error("wallet is not connected to a service")]
  Disconnected,
  #[error("wallet request timed out")]
  Timeout,
  #[error("wallet subscriber missed {0} events")]
  Lagged(u64),
  #[error("invoice expired")]
  InvoiceExpired,
  #[error("wallet wait was aborted")]
  Aborted,
  #[error("wallet event stream ended without a value")]
  Empty,
}

impl From<serde_json::Error> for WalletConnectError {
  fn from(_: serde_json::Error) -> Self {
    Self::Invalid("invalid wallet message")
  }
}

#[cfg(test)]
mod tests;
