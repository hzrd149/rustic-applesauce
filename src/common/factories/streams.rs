use super::*;
pub use crate::common::helpers::{StreamRole, StreamStatus};
use crate::factory::{TextContentOptions, operations::include_replaceable_identifier};
use op::{stream, stream_chat};
pub use stream::StreamTime;

checked_factories! {LiveStreamFactory=30311;}
pub type StreamChatMessageFactory = EventFactory<Kind<1311>>;

impl LiveStreamFactory {
  pub fn create(title: &str) -> Self {
    Self::blank().title(title)
  }
  pub fn identifier(self, value: impl Into<String>) -> Self {
    let value = value.into();
    self.transform(move |draft| include_replaceable_identifier(draft, Some(&value)))
  }
  strings!(title=>stream::set_title,summary=>stream::set_summary,image=>stream::set_image,
    remove_participant=>stream::remove_participant,pinned_message=>stream::set_pinned_message,
    add_hashtag=>stream::add_hashtag,remove_hashtag=>stream::remove_hashtag);
  resets!(remove_pinned_message=>stream::remove_pinned_message);
  try_strings!(streaming_url=>stream::set_streaming_url,recording_url=>stream::set_recording_url,
    add_relay=>stream::add_relay,remove_relay=>stream::remove_relay);
  pub fn start_time(self, value: impl Into<StreamTime>) -> Self {
    let time = value.into();
    self.transform(move |draft| stream::set_start_time(draft, time))
  }
  pub fn end_time(self, value: impl Into<StreamTime>) -> Self {
    let time = value.into();
    self.transform(move |draft| stream::set_end_time(draft, time))
  }
  pub fn status(self, value: StreamStatus) -> Self {
    self.transform(move |draft| stream::set_status(draft, &value))
  }
  pub fn host(self, user: impl Into<ProfilePointer>) -> Self {
    let user = user.into();
    self.transform(move |draft| stream::set_host(draft, &user))
  }
  pub fn add_participant(self, user: impl Into<ProfilePointer>, role: StreamRole) -> Self {
    let user = user.into();
    self.transform(move |draft| stream::add_participant(draft, &user, &role))
  }
}

impl StreamChatMessageFactory {
  pub fn create(stream: impl Into<Address>, content: &str, options: TextContentOptions) -> Self {
    Self::blank().stream(stream).message(content, options)
  }
  pub fn stream(self, stream: impl Into<Address>) -> Self {
    let stream = stream.into();
    self.try_transform(move |draft| stream_chat::set_stream(draft, &stream))
  }
  pub fn message(self, content: &str, options: TextContentOptions) -> Self {
    let content = content.to_owned();
    self.transform(move |draft| stream_chat::set_message(draft, &content, &options))
  }
}
