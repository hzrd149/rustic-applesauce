use super::*;
use common::FileMetadataFields;

pub mod channel {
  use super::*;

  pub fn include_channel_pointer_tag(draft: &mut Draft, channel: &Event) {
    draft.tags =
      core::ensure_marked_event_pointer_tag(&draft.tags, &EventPointer::from(channel), "root");
  }
}

pub mod live_stream {
  use super::*;

  fn pointer(stream: &Event) -> Outcome<AddressPointer> {
    core::get_address_pointer_for_event(stream, vec![])
      .ok_or(FactoryError::Invalid("Expected an addressable live stream"))
  }

  fn attach(draft: &mut Draft, mut pointer: AddressPointer, hint: Option<&str>) {
    pointer
      .relays
      .extend(hint.filter(|s| !s.is_empty()).map(str::to_owned));
    draft.tags = core::ensure_marked_address_pointer_tag(&draft.tags, &pointer, "root");
  }

  pub fn include_live_stream_tag(draft: &mut Draft, stream: &Event, hint: Option<&str>) -> Outcome {
    attach(draft, pointer(stream)?, hint);
    Ok(())
  }

  pub async fn include_live_stream_tag_with(
    draft: &mut Draft,
    stream: &Event,
    resolve: impl AsyncFnOnce(&str) -> Outcome<Option<String>>,
  ) -> Outcome {
    let pointer = pointer(stream)?;
    let hint = resolve(&stream.id).await?;
    attach(draft, pointer, hint.as_deref());
    Ok(())
  }
}

pub mod note {
  use super::*;

  fn validate_parent(parent: &Event) -> Outcome {
    if parent.kind != 1 {
      return Err(FactoryError::Invalid(
        "Kind 1 replies require a kind 1 parent",
      ));
    }
    Ok(())
  }

  fn attach_parent(draft: &mut Draft, parent: &Event, relay_hint: Option<&str>) {
    let pointer = core::get_event_pointer_for_event(
      parent,
      relay_hint.map(str::to_owned).into_iter().collect(),
    );
    let root = common::get_nip10_references(parent).root.and_then(|r| r.e);
    draft.tags =
      core::ensure_marked_event_pointer_tag(&draft.tags, root.as_ref().unwrap_or(&pointer), "root");
    draft.tags = core::ensure_marked_event_pointer_tag(&draft.tags, &pointer, "reply");
  }

  pub fn set_thread_parent(draft: &mut Draft, parent: &Event, relay_hint: Option<&str>) -> Outcome {
    validate_parent(parent)?;
    attach_parent(draft, parent, relay_hint);
    Ok(())
  }

  pub async fn set_thread_parent_with(
    draft: &mut Draft,
    parent: &Event,
    resolve: impl AsyncFnOnce(&str) -> Outcome<Option<String>>,
  ) -> Outcome {
    validate_parent(parent)?;
    let hint = resolve(&parent.id).await?;
    attach_parent(draft, parent, hint.as_deref());
    Ok(())
  }

  pub fn include_pubkey_notification_tags(
    draft: &mut Draft,
    parent: &Event,
    relay_hint: Option<&str>,
  ) {
    draft.tags.extend(
      parent
        .tags
        .iter()
        .filter(|t| core::is_p_tag(t) && field(t, 3) != "mention")
        .cloned(),
    );
    let pointer = ProfilePointer {
      pubkey: parent.pubkey.clone(),
      relays: relay_hint.map(str::to_owned).into_iter().collect(),
    };
    draft.tags = core::ensure_profile_pointer_tag(&draft.tags, &pointer);
  }

  pub async fn include_pubkey_notification_tags_with(
    draft: &mut Draft,
    parent: &Event,
    resolve: impl AsyncFnOnce(&str) -> Outcome<Option<String>>,
  ) -> Outcome {
    let hint = resolve(&parent.pubkey).await?;
    include_pubkey_notification_tags(draft, parent, hint.as_deref());
    Ok(())
  }
}

pub mod chat_message {
  use super::*;

  pub fn include_chat_reply(draft: &mut Draft, pointer: &EventPointer) {
    draft.tags = core::ensure_quote_event_pointer_tag(&draft.tags, pointer);
  }
}

pub mod media_attachment {
  use super::*;

  pub fn add_media_attachments(draft: &mut Draft, attachments: &[FileMetadataFields]) {
    draft.tags.extend(
      attachments
        .iter()
        .map(common::create_imeta_tag_for_attachment),
    );
  }
}

pub mod forum_thread {
  use super::*;
  setters!(set_title:&str => "title");
}

pub mod comment {
  use super::*;
  use common::{CommentAddressPointer, CommentEventPointer, CommentPointer};

  #[derive(Clone, Debug)]
  pub enum CommentParent {
    Full(Event),
    Pointer(CommentPointer),
    Id(EventPointer),
  }

  impl From<&Event> for CommentParent {
    fn from(value: &Event) -> Self {
      Self::Full(value.clone())
    }
  }
  impl From<&core::Rumor> for CommentParent {
    fn from(value: &core::Rumor) -> Self {
      Self::Full(value.clone().into())
    }
  }
  impl From<CommentPointer> for CommentParent {
    fn from(pointer: CommentPointer) -> Self {
      Self::Pointer(pointer)
    }
  }
  impl From<EventPointer> for CommentParent {
    fn from(pointer: EventPointer) -> Self {
      Self::Id(pointer)
    }
  }
  impl From<AddressPointer> for CommentParent {
    fn from(pointer: AddressPointer) -> Self {
      Self::Pointer(CommentPointer::Address(CommentAddressPointer {
        id: None,
        kind: pointer.kind,
        pubkey: pointer.pubkey,
        identifier: pointer.identifier,
        relay: pointer.relays.into_iter().next(),
      }))
    }
  }

  pub fn set_parent(draft: &mut Draft, parent: &CommentParent, hint: Option<&str>) -> Outcome {
    let pointer = match parent {
      CommentParent::Full(event) => {
        draft.tags.extend(
          common::create_comment_tags_for_event(event, hint)
            .map_err(|_| FactoryError::Invalid("Invalid NIP-22 comment parent"))?,
        );
        return Ok(());
      }
      CommentParent::Id(p) => &CommentPointer::Event(CommentEventPointer {
        kind: p.kind.ok_or(FactoryError::Invalid(
          "Comment pointers require an event kind",
        ))?,
        id: p.id.clone(),
        pubkey: p.author.clone(),
        relay: p.relays.first().cloned(),
      }),
      CommentParent::Pointer(p) => p,
    };
    if matches!(pointer, CommentPointer::Event(p) if p.kind==1111)
      || matches!(pointer, CommentPointer::Address(p) if p.kind==1111)
    {
      return Err(FactoryError::Invalid(
        "A full comment is required to preserve its root",
      ));
    }
    for root in [true, false] {
      draft
        .tags
        .extend(common::create_comment_tags_from_comment_pointer(
          pointer, root,
        ));
    }
    Ok(())
  }

  pub async fn set_parent_with(
    draft: &mut Draft,
    parent: &CommentParent,
    resolve: impl AsyncFnOnce(&str) -> Outcome<Option<String>>,
  ) -> Outcome {
    let hint = match parent {
      CommentParent::Full(event) => resolve(&event.id).await?,
      _ => None,
    };
    set_parent(draft, parent, hint.as_deref())
  }
}

pub mod legacy_message {
  use super::*;

  pub fn set_message_address(draft: &mut Draft, recipient: &str) {
    include(&mut draft.tags, pair("p", recipient));
  }

  pub fn set_message_parent(draft: &mut Draft, parent: &EventPointer) -> Outcome {
    if parent.kind.is_some_and(|kind| kind != 4) {
      return Err(FactoryError::Invalid(
        "Legacy messages can only reply to other legacy messages",
      ));
    }
    include(&mut draft.tags, pair("e", &parent.id));
    Ok(())
  }
}

pub mod wrapped_message {
  use super::*;

  pub fn set_conversation<T: common::ConversationParticipants + ?Sized>(
    draft: &mut Draft,
    source: &T,
    sender: &str,
  ) -> Outcome {
    let participants = common::get_conversation_participants(source)
      .map_err(|_| FactoryError::Invalid("Invalid conversation participants"))?;
    for participant in participants.iter().filter(|p| p.as_str() != sender) {
      include(&mut draft.tags, pair("p", participant));
    }
    Ok(())
  }

  pub fn set_subject(draft: &mut Draft, subject: &str) {
    include(&mut draft.tags, pair("subject", subject));
  }

  pub fn set_parent(draft: &mut Draft, parent: &EventPointer) -> Outcome {
    if !matches!(parent.kind, None | Some(14 | 15)) {
      return Err(FactoryError::Invalid(
        "Expected a kind 14 or 15 private message",
      ));
    }
    include(&mut draft.tags, pair("e", &parent.id));
    Ok(())
  }
}

pub mod file_message {
  use super::*;

  pub fn set_file_message(draft: &mut Draft, file: &FileMetadataFields) -> Outcome {
    draft.content = file
      .url
      .as_ref()
      .filter(|s| !s.is_empty())
      .ok_or(FactoryError::Invalid("File message requires a URL"))?
      .clone();
    let size = file.size.map(|s| s.to_string());
    for (name, value) in [
      ("file-type", &file.mime_type),
      ("encryption-algorithm", &file.encryption_algorithm),
      ("decryption-key", &file.decryption_key),
      ("decryption-nonce", &file.decryption_nonce),
      ("x", &file.sha256),
      ("ox", &file.original_sha256),
      ("size", &size),
      ("dim", &file.dimensions),
      ("blurhash", &file.blurhash),
      ("thumb", &file.thumbnail),
      ("alt", &file.alt),
    ] {
      optional(draft, name, value.as_deref().filter(|s| !s.is_empty()));
    }
    for url in &file.fallback {
      include(&mut draft.tags, pair("fallback", url));
    }
    Ok(())
  }
}

pub mod zap_split {
  use super::*;

  #[derive(Debug, Clone, PartialEq, Eq)]
  pub struct ZapSplit {
    pub pubkey: String,
    pub weight: u64,
    pub relay: Option<String>,
  }

  #[derive(Debug, Default, Clone, PartialEq, Eq)]
  pub struct ZapOptions {
    pub splits: Option<Vec<ZapSplit>>,
  }

  pub fn set_zap_split_tags(draft: &mut Draft, splits: &[ZapSplit]) {
    clear(&mut draft.tags, "zap");
    draft.tags.extend(splits.iter().map(|s| {
      vec![
        "zap".into(),
        s.pubkey.clone(),
        s.relay.clone().unwrap_or_default(),
        s.weight.to_string(),
      ]
    }));
  }

  pub fn set_zap_split(draft: &mut Draft, opts: &ZapOptions) {
    if let Some(splits) = &opts.splits {
      set_zap_split_tags(draft, splits);
    }
  }

  pub async fn set_zap_split_tags_with(
    draft: &mut Draft,
    splits: &[ZapSplit],
    mut resolve: impl AsyncFnMut(&str) -> Outcome<Option<String>>,
  ) -> Outcome {
    // Resolve in order and commit only after every lookup succeeds.
    let mut resolved = splits.to_vec();
    for split in &mut resolved {
      split.relay = resolve(&split.pubkey).await?;
    }
    set_zap_split_tags(draft, &resolved);
    Ok(())
  }

  pub async fn set_zap_split_with(
    draft: &mut Draft,
    opts: &ZapOptions,
    resolve: impl AsyncFnMut(&str) -> Outcome<Option<String>>,
  ) -> Outcome {
    if let Some(splits) = &opts.splits {
      set_zap_split_tags_with(draft, splits, resolve).await?;
    }
    Ok(())
  }
}
