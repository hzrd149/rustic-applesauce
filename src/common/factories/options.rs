use super::*;
use crate::factory::{MetaTagOptions, TextContentOptions};

#[derive(Clone, Debug, Default)]
pub struct TextEventOptions {
  pub text: TextContentOptions,
  pub meta: MetaTagOptions,
}

impl NoteFactory {
  pub fn reply_with_options(
    parent: &Event,
    content: impl Into<String>,
    options: NoteFactoryOptions,
  ) -> Self {
    if !crate::helpers::is_kind(parent, &[1]) {
      return Self::blank().try_transform(|_| Err(FactoryError::Invalid("Invalid kind 1 parent")));
    }
    Self::blank()
      .reply_to(parent)
      .note_content(content.into(), options)
  }
  pub(super) fn note_content(self, content: String, options: NoteFactoryOptions) -> Self {
    let factory = if content.is_empty() {
      self
    } else {
      self.text(content, options.text)
    };
    factory.meta(options.meta).zap_split(options.zap)
  }
}

impl ChatMessageFactory {
  pub fn with_options(content: impl Into<String>, options: TextContentOptions) -> Self {
    Self::blank().text(content, options)
  }
  pub fn reply_with_options(
    parent: impl Into<EventPointer>,
    content: impl Into<String>,
    options: TextContentOptions,
  ) -> Self {
    Self::blank().reply_to(parent).text(content, options)
  }
}
impl ForumThreadFactory {
  pub fn with_options(
    title: &str,
    content: impl Into<String>,
    options: TextContentOptions,
  ) -> Self {
    Self::blank().title(title).text(content, options)
  }
}

impl CommentFactory {
  pub fn with_options(
    parent: impl Into<CommentParent>,
    content: impl Into<String>,
    options: TextEventOptions,
  ) -> Self {
    // The pinned CommentFactory discards the result of its meta call.
    // Preserve this behavior here. An explicit .meta(...) still applies metadata.
    Self::blank().parent(parent).text(content, options.text)
  }
  pub fn reply_with_options(
    parent: impl Into<CommentParent>,
    content: impl Into<String>,
    options: TextEventOptions,
  ) -> Self {
    Self::with_options(parent, content, options)
  }
}
impl GroupMessageFactory {
  pub fn with_options(
    group: GroupPointer,
    content: impl Into<String>,
    options: TextContentOptions,
  ) -> Self {
    Self::blank().group(group).text(content, options)
  }
  pub fn reply_with_options(
    group: GroupPointer,
    parent: &Event,
    content: impl Into<String>,
    options: TextContentOptions,
  ) -> Self {
    Self::blank()
      .group(group)
      .reply_to(parent)
      .text(content, options)
  }
}
impl GroupThreadFactory {
  pub fn with_options(
    group: GroupPointer,
    title: &str,
    content: impl Into<String>,
    options: TextContentOptions,
  ) -> Self {
    Self::blank()
      .group(group)
      .title(title)
      .text(content, options)
  }
}

#[derive(Clone, Debug, Default)]
pub struct GroupMembershipOptions {
  pub previous: Vec<Event>,
  pub reason: Option<String>,
}
macro_rules! membership {
  ($factory:ident) => {
    impl $factory {
      pub fn apply_options(self, options: GroupMembershipOptions) -> Self {
        let mut factory = self;
        if !options.previous.is_empty() {
          factory = factory.previous(options.previous);
        }
        if let Some(reason) = options.reason {
          factory = factory.reason(reason);
        }
        factory
      }
    }
  };
}
membership!(PutUserFactory);
membership!(RemoveUserFactory);

impl PollFactory {
  pub fn with_event_options(
    question: &str,
    choices: Vec<PollOption>,
    options: TextEventOptions,
  ) -> Self {
    Self::with_options(question, choices, options.text, options.meta)
  }
}

#[derive(Clone, Debug, Default)]
pub struct PollResponseBlueprintOptions {
  pub meta: MetaTagOptions,
  pub comment: Option<String>,
}
impl PollResponseFactory {
  pub fn apply_options(self, options: PollResponseBlueprintOptions) -> Self {
    let mut factory = self;
    if let Some(comment) = options.comment {
      factory = factory.comment(comment);
    }
    factory.meta(options.meta)
  }
}

#[derive(Clone, Debug, Default)]
pub struct ShareBlueprintOptions {
  pub meta: MetaTagOptions,
  pub zap: ZapOptions,
}
impl ShareFactory {
  pub fn apply_options(self, options: ShareBlueprintOptions) -> Self {
    self.meta(options.meta).zap_split(options.zap)
  }
}

#[derive(Clone, Debug, Default)]
pub struct TorrentBlueprintOptions {
  pub meta: MetaTagOptions,
  pub title: Option<String>,
  pub files: Vec<TorrentFile>,
  pub trackers: Vec<String>,
  pub category: Option<u64>,
  pub search_tags: Vec<String>,
  pub category_path: Option<String>,
  pub external_identifiers: Vec<TorrentExternalIdentifier>,
}
impl TorrentFactory {
  pub fn apply_options(self, options: TorrentBlueprintOptions) -> Self {
    let mut factory = self;
    if let Some(title) = options.title {
      factory = factory.title(title);
    }
    factory = factory.files(options.files).trackers(options.trackers);
    if let Some(category) = options.category {
      factory = factory.category(category);
    }
    factory = factory.search_tags(options.search_tags);
    if let Some(path) = options.category_path {
      factory = factory.category_path(path);
    }
    factory
      .external_ids(options.external_identifiers)
      .meta(options.meta)
  }
}

#[derive(Clone, Debug, Default)]
pub struct ZapGoalBlueprintOptions {
  pub meta: MetaTagOptions,
  pub zap: ZapOptions,
  pub closed_at: Option<u64>,
  pub image: Option<String>,
  pub summary: Option<String>,
}
impl ZapGoalFactory {
  pub fn apply_options(self, options: ZapGoalBlueprintOptions) -> Self {
    let mut factory = self;
    if let Some(closed_at) = options.closed_at {
      factory = factory.closed_at(closed_at);
    }
    if let Some(image) = options.image {
      factory = factory.image(image);
    }
    if let Some(summary) = options.summary {
      factory = factory.summary(summary);
    }
    factory.meta(options.meta).zap_split(options.zap)
  }
}
