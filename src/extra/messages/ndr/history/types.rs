use std::fmt;

use crate::{common::helpers::FileMetadataFields, factory::Emoji};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

// The declaration order is the delivery progression. Incoming messages never advance.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NdrDeliveryState {
  Received,
  #[default]
  Queued,
  Published,
  Delivered,
  Seen,
}

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredNdrMessage {
  pub id: String,
  pub conversation_id: String,
  pub content: String,
  #[serde(default, skip_serializing_if = "Vec::is_empty")]
  pub emojis: Vec<Emoji>,
  pub sender: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub sender_device: Option<String>,
  pub created_at: u64,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub reply_to: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub expires_at: Option<u64>,
  pub delivery: NdrDeliveryState,
  #[serde(default, skip_serializing_if = "Vec::is_empty")]
  pub attachments: Vec<FileMetadataFields>,
}

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NdrMessage {
  pub id: String,
  pub conversation_id: String,
  pub content: String,
  #[serde(default, skip_serializing_if = "Vec::is_empty")]
  pub emojis: Vec<Emoji>,
  pub sender: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub sender_device: Option<String>,
  pub created_at: u64,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub reply_to: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub expires_at: Option<u64>,
  pub delivery: NdrDeliveryState,
  #[serde(default, skip_serializing_if = "Vec::is_empty")]
  pub attachments: Vec<FileMetadataFields>,
  pub reactions: IndexMap<String, Vec<String>>,
}

impl From<StoredNdrMessage> for NdrMessage {
  fn from(stored: StoredNdrMessage) -> Self {
    Self {
      id: stored.id,
      conversation_id: stored.conversation_id,
      content: stored.content,
      emojis: stored.emojis,
      sender: stored.sender,
      sender_device: stored.sender_device,
      created_at: stored.created_at,
      reply_to: stored.reply_to,
      expires_at: stored.expires_at,
      delivery: stored.delivery,
      attachments: stored.attachments,
      reactions: IndexMap::new(),
    }
  }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredNdrReaction {
  pub id: String,
  pub target: String,
  pub content: String,
  pub sender: String,
}

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NdrGroupData {
  pub id: String,
  pub name: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub description: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub picture: Option<String>,
  pub members: Vec<String>,
  pub admins: Vec<String>,
  pub created_at: u64,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub secret: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub accepted: Option<bool>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NdrGroupRecord {
  pub data: NdrGroupData,
  pub revision: u64,
  pub created_by: String,
  #[serde(default, skip_serializing_if = "std::ops::Not::not")]
  pub removed: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NdrConversationType {
  Direct,
  Group,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NdrConversationSummary {
  pub id: String,
  #[serde(rename = "type")]
  pub kind: NdrConversationType,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub group_id: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub last_message: Option<NdrMessage>,
  pub unread: usize,
}

// Keep plaintext, attachment keys and group secrets out of diagnostics.
impl fmt::Debug for StoredNdrMessage {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("StoredNdrMessage")
      .field("id", &self.id)
      .field("delivery", &self.delivery)
      .finish_non_exhaustive()
  }
}

impl fmt::Debug for StoredNdrReaction {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("StoredNdrReaction")
      .field("id", &self.id)
      .finish_non_exhaustive()
  }
}

impl fmt::Debug for NdrMessage {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("NdrMessage")
      .field("id", &self.id)
      .field("delivery", &self.delivery)
      .finish_non_exhaustive()
  }
}

impl fmt::Debug for NdrGroupData {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("NdrGroupData")
      .field("id", &self.id)
      .finish_non_exhaustive()
  }
}
