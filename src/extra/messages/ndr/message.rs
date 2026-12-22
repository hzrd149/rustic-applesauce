use super::{NdrDeliveryState, StoredNdrMessage};
use crate::Event;
use crate::common::helpers::{
  FileMetadataFields, create_imeta_tag_for_attachment, get_emoji_from_tags,
  get_message_attachments, is_valid_file_message,
};
use crate::extra::messages::MessageError;
use crate::factory::{Emoji, EventTemplate, operations::include_emojis};
use crate::helpers::{get_expiration_timestamp, get_tag_value, unix_now};
use nostr_double_ratchet::CHAT_MESSAGE_KIND;

#[derive(Clone, Default, PartialEq, Eq)]
pub struct NdrSendRequest {
  pub content: String,
  pub emojis: Option<Vec<Emoji>>,
  pub attachments: Vec<FileMetadataFields>,
  pub reply_to: Option<String>,
}

impl NdrSendRequest {
  pub(super) fn build(self, defaults: &[Emoji]) -> Result<EventTemplate, MessageError> {
    let mut draft = EventTemplate {
      kind: CHAT_MESSAGE_KIND.into(),
      content: self.content.trim().to_owned(),
      created_at: unix_now(),
      tags: vec![],
    };
    let mut urls = vec![];
    for file in &self.attachments {
      if let Some(url) = file.url.as_deref().filter(|url| !url.is_empty()) {
        urls.push(url);
        draft.tags.push(create_imeta_tag_for_attachment(file));
      }
    }
    if draft.content.is_empty() && urls.is_empty() {
      return Err(MessageError::InvalidMessage);
    }
    if let Some(parent) = self.reply_to.filter(|id| !id.is_empty()) {
      draft.tags.push(vec!["e".into(), parent]);
    }
    // Scan the text only. Shortcodes in attachment URLs are not emoji usage.
    include_emojis(&mut draft, self.emojis.as_deref().unwrap_or(defaults));
    for url in urls {
      if !draft.content.is_empty() {
        draft.content.push('\n');
      }
      draft.content.push_str(url);
    }
    Ok(draft)
  }
}

pub(super) fn is_chat(rumor: &Event) -> bool {
  rumor.kind == u64::from(CHAT_MESSAGE_KIND) || is_valid_file_message(rumor)
}

pub(super) fn stored_message(
  rumor: &Event,
  conversation_id: &str,
  sender: &str,
  sender_device: Option<String>,
  delivery: NdrDeliveryState,
) -> StoredNdrMessage {
  let emojis = rumor
    .tags
    .iter()
    .filter_map(|tag| {
      let [name, code, url, ..] = tag.as_slice() else {
        return None;
      };
      if name != "emoji" || code.is_empty() || url.is_empty() {
        return None;
      }
      get_emoji_from_tags(std::slice::from_ref(tag), code).map(|emoji| Emoji {
        shortcode: emoji.shortcode,
        url: emoji.url,
        address: emoji.address,
      })
    })
    .collect();

  StoredNdrMessage {
    id: rumor.id.clone(),
    conversation_id: conversation_id.into(),
    content: if is_valid_file_message(rumor) {
      String::new()
    } else {
      rumor.content.clone()
    },
    emojis,
    sender: sender.into(),
    sender_device,
    created_at: rumor.created_at,
    reply_to: get_tag_value(rumor, "e").map(str::to_owned),
    expires_at: get_expiration_timestamp(rumor),
    delivery,
    attachments: get_message_attachments(rumor),
  }
}
