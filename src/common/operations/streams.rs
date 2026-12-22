use super::*;

pub mod stream {
  use super::*;
  use common::{StreamRole, StreamStatus};
  use time::OffsetDateTime;

  #[derive(Clone, Copy, Debug, PartialEq, Eq)]
  pub enum StreamTime {
    Seconds(u64),
    Date(OffsetDateTime),
  }
  impl From<u64> for StreamTime {
    fn from(value: u64) -> Self {
      Self::Seconds(value)
    }
  }
  impl From<OffsetDateTime> for StreamTime {
    fn from(value: OffsetDateTime) -> Self {
      Self::Date(value)
    }
  }
  impl StreamTime {
    pub(crate) fn encode(self) -> String {
      match self {
        Self::Seconds(n) => n.to_string(),
        // JS Date stores whole milliseconds and Math.round breaks ties toward +infinity.
        Self::Date(date) => (date.unix_timestamp_nanos() / 1_000_000 + 500)
          .div_euclid(1000)
          .to_string(),
      }
    }
  }

  setters!(set_title:&str=>"title",set_summary:&str=>"summary",set_image:&str=>"image",
    set_current_viewers:u64=>"current_participants",set_max_viewers:u64=>"total_participants",
    set_pinned_message:&str=>"pinned");
  pub fn set_streaming_url(draft: &mut Draft, url: &str) -> Outcome {
    set(draft, "streaming", core::serialize_url(url)?);
    Ok(())
  }
  pub fn set_recording_url(draft: &mut Draft, url: &str) -> Outcome {
    set(draft, "recording", core::serialize_url(url)?);
    Ok(())
  }
  pub fn set_start_time(draft: &mut Draft, time: impl Into<StreamTime>) {
    set(draft, "starts", time.into().encode());
  }
  pub fn set_end_time(draft: &mut Draft, time: impl Into<StreamTime>) {
    set(draft, "ends", time.into().encode());
  }
  pub fn set_status(draft: &mut Draft, status: &StreamStatus) {
    set(draft, "status", status.as_str());
  }
  pub fn set_host(draft: &mut Draft, user: &ProfilePointer) {
    add_participant(draft, user, &StreamRole::Host);
  }
  pub fn add_participant(draft: &mut Draft, user: &ProfilePointer, role: &StreamRole) {
    draft.tags = core::ensure_marked_profile_pointer_tag(&draft.tags, user, role.as_str());
  }
  pub fn remove_participant(draft: &mut Draft, pubkey: &str) {
    remove(&mut draft.tags, "p", pubkey);
  }
  pub fn add_relay(draft: &mut Draft, relay: &str) -> Outcome {
    include(&mut draft.tags, pair("relays", core::serialize_url(relay)?));
    Ok(())
  }
  pub fn remove_relay(draft: &mut Draft, relay: &str) -> Outcome {
    remove(&mut draft.tags, "relays", &core::serialize_url(relay)?);
    Ok(())
  }
  pub fn remove_pinned_message(draft: &mut Draft) {
    clear(&mut draft.tags, "pinned");
  }
  pub use hashtags::{add_hashtag, remove_hashtag};
}

pub mod stream_chat {
  use super::*;
  use crate::factory::{TextContentOptions, operations as text};

  pub fn set_message(draft: &mut Draft, content: &str, options: &TextContentOptions) {
    text::set_content(draft, content);
    text::repair_nostr_links(draft);
    text::tag_pubkey_mentions(draft);
    text::include_quote_tags(draft);
    text::include_emojis(draft, &options.emojis);
    if let Some(warning) = &options.content_warning {
      text::set_content_warning(draft, warning);
    }
  }
  pub fn set_stream(draft: &mut Draft, input: &Address) -> Outcome {
    draft.tags = core::ensure_address_pointer_tag(&draft.tags, &input.pointer()?);
    Ok(())
  }
}
