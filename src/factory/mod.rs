use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct EventTemplate {
  pub kind: u64,
  pub created_at: u64,
  pub tags: Vec<Vec<String>>,
  pub content: String,
}

mod builder;
pub mod operations;
mod services;
mod specialized;
pub(crate) mod typed;

pub use crate::helpers::EncryptionMethod;
pub use crate::signers::Signer as EventSigner;
pub use builder::*;
pub use services::*;
pub use specialized::*;
pub use typed::{DeleteTemplate, MailboxesTemplate, ProfileTemplate};

#[cfg(test)]
mod tests;
