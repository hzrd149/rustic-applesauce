use super::*;
pub use crate::common::helpers::FileMetadataFields;
use crate::factory::{
  Emoji, EncryptionMethod, MetaTagOptions, TextContentOptions,
  operations::{include_emojis, set_content_warning},
};
use crate::helpers::{CachedEvent, KnownEvent, KnownEventTemplate, ensure_profile_pointer_tag};
use crate::signers::Signer;
use op::{
  chat_message, comment, file_message, forum_thread, gift_wrap, legacy_message, media_attachment,
  note, wrapped_message,
};
pub use op::{
  comment::CommentParent,
  gift_wrap::{GiftWrapOptions, Rumor, RumorInput},
  zap_split::{ZapOptions, ZapSplit},
};

pub type NoteFactory = EventFactory<Kind<1>>;
pub type ChatMessageFactory = EventFactory<Kind<9>>;
pub type ForumThreadFactory = EventFactory<Kind<11>>;
pub type CommentFactory = EventFactory<Kind<1111>>;
pub type LegacyMessageFactory = EventFactory<Kind<4>>;
pub type WrappedMessageFactory = EventFactory<Kind<14>>;
pub type FileMessageFactory = EventFactory<Kind<15>>;
pub type GiftWrapFactory = EventFactory<Kind<1059>>;

#[derive(Clone, Debug, Default)]
pub struct NoteFactoryOptions {
  pub text: TextContentOptions,
  pub meta: MetaTagOptions,
  pub zap: ZapOptions,
}

macro_rules! mention {
  () => {
    pub fn mention(self, pointer: impl Into<ProfilePointer>) -> Self {
      let pointer = pointer.into();
      self.modify_public_tags(move |tags| *tags = ensure_profile_pointer_tag(tags, &pointer))
    }
  };
}

macro_rules! emojis {
  () => {
    pub fn emojis(self, emojis: Vec<Emoji>) -> Self {
      self.transform(move |draft| include_emojis(draft, &emojis))
    }
  };
}

impl NoteFactory {
  pub fn create(content: impl Into<String>) -> Self {
    Self::blank().text(content, TextContentOptions::default())
  }
  pub fn with_options(content: impl Into<String>, options: NoteFactoryOptions) -> Self {
    Self::blank().note_content(content.into(), options)
  }
  pub fn reply(parent: &Event, content: impl Into<String>) -> Self {
    Self::reply_with_options(parent, content, Default::default())
  }
  pub fn reply_to(self, parent: &Event) -> Self {
    let parent = parent.clone();
    self.try_transform(move |draft| {
      note::set_thread_parent(draft, &parent, None)?;
      note::include_pubkey_notification_tags(draft, &parent, None);
      Ok(())
    })
  }
  text_methods!();
  mention!();
  hashtag_methods!();
  zap_method!();
  strings!(subject=>wrapped_message::set_subject);
}

impl ChatMessageFactory {
  pub fn create(content: impl Into<String>) -> Self {
    Self::blank().text(content, TextContentOptions::default())
  }
  pub fn reply(parent: impl Into<EventPointer>, content: impl Into<String>) -> Self {
    Self::blank()
      .reply_to(parent)
      .text(content, TextContentOptions::default())
  }
  pub fn reply_to(self, parent: impl Into<EventPointer>) -> Self {
    let parent = parent.into();
    self.transform(move |draft| chat_message::include_chat_reply(draft, &parent))
  }
  pub fn attachments(self, attachments: Vec<FileMetadataFields>) -> Self {
    self.transform(move |draft| media_attachment::add_media_attachments(draft, &attachments))
  }
  text_methods!();
  mention!();
  emojis!();
}

impl ForumThreadFactory {
  pub fn create(title: &str, content: impl Into<String>) -> Self {
    Self::blank()
      .title(title)
      .text(content, TextContentOptions::default())
  }
  strings!(title=>forum_thread::set_title);
  text_methods!();
  mention!();
  hashtag_methods!();
  emojis!();
}

impl CommentFactory {
  pub fn create(parent: impl Into<CommentParent>, content: impl Into<String>) -> Self {
    Self::blank()
      .parent(parent)
      .text(content, TextContentOptions::default())
  }
  pub fn reply(parent: impl Into<CommentParent>, content: impl Into<String>) -> Self {
    Self::create(parent, content)
  }
  pub fn parent(self, parent: impl Into<CommentParent>) -> Self {
    let parent = parent.into();
    self.try_transform(move |draft| comment::set_parent(draft, &parent, None))
  }
  text_methods!();
  hashtag_methods!();
}

impl LegacyMessageFactory {
  pub fn create(recipient: &str, message: &str, emojis: Vec<Emoji>) -> Self {
    Self::blank()
      .recipient(recipient)
      .content(message)
      .transform(move |draft| include_emojis(draft, &emojis))
      .encrypted_content(recipient, message, Some(EncryptionMethod::Nip04))
  }
  pub fn reply(parent: &Event, recipient: &str, message: &str, emojis: Vec<Emoji>) -> Self {
    Self::create(recipient, message, emojis).reply_to(parent)
  }
  strings!(recipient=>legacy_message::set_message_address);
  pub fn reply_to(self, parent: impl Into<EventPointer>) -> Self {
    let parent = parent.into();
    self.try_transform(move |draft| legacy_message::set_message_parent(draft, &parent))
  }
}

fn recipients<K>(factory: EventFactory<K>, values: Values) -> EventFactory<K> {
  factory.modify_public_tags(move |tags| {
    for key in &values.0 {
      op::include(tags, op::pair("p", key));
    }
  })
}

macro_rules! conversation {
  () => {
    pub fn reply_to(self,parent:impl Into<EventPointer>)->Self {
      let parent=parent.into();
      self.try_transform(move |draft| wrapped_message::set_parent(draft,&parent))
    }
    strings!(subject=>wrapped_message::set_subject);
  }
}

impl WrappedMessageFactory {
  pub fn create(participants: impl Into<Values>, message: &str) -> Self {
    recipients(Self::blank().content(message), participants.into())
  }
  pub fn reply(parent: impl Into<EventPointer>, recipient: &str, message: &str) -> Self {
    Self::create(recipient, message).reply_to(parent)
  }
  pub fn text(self, content: impl Into<String>, options: TextContentOptions) -> Self {
    // Every p tag is a recipient. Never infer one from a plaintext mention.
    self.content(content).transform(move |draft| {
      include_emojis(draft, &options.emojis);
      if let Some(warning) = &options.content_warning {
        set_content_warning(draft, warning);
      }
    })
  }
  conversation!();
}

impl FileMessageFactory {
  pub fn create(participants: impl Into<Values>, file: FileMetadataFields) -> Self {
    recipients(Self::blank().file(file), participants.into())
  }
  pub fn file(self, file: FileMetadataFields) -> Self {
    self.try_transform(move |draft| file_message::set_file_message(draft, &file))
  }
  conversation!();
}

impl<const KIND: u64> From<KnownEventTemplate<KIND>> for RumorInput {
  fn from(template: KnownEventTemplate<KIND>) -> Self {
    Self::Template(template.into_inner())
  }
}

impl GiftWrapFactory {
  pub async fn create(
    signer: &dyn Signer,
    recipient: &str,
    rumor: impl Into<RumorInput>,
    options: GiftWrapOptions,
  ) -> Outcome<Event> {
    Ok(
      Self::wrap_event(signer, recipient, rumor, options)
        .await?
        .into_event(),
    )
  }
  pub async fn create_typed(
    signer: &dyn Signer,
    recipient: &str,
    rumor: impl Into<RumorInput>,
    options: GiftWrapOptions,
  ) -> Outcome<KnownEvent<1059>> {
    let gift = Self::create(signer, recipient, rumor, options).await?;
    crate::factory::typed::checked_event(gift)
  }
  pub async fn wrap_event(
    signer: &dyn Signer,
    recipient: &str,
    rumor: impl Into<RumorInput>,
    mut options: GiftWrapOptions,
  ) -> Outcome<CachedEvent> {
    options
      .alt
      .get_or_insert_with(|| "A gift-wrapped event".into());
    gift_wrap::gift_wrap(rumor, recipient, signer, options).await
  }
}
