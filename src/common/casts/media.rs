use super::*;
use crate::helpers::{ProfilePointer, is_audio_url, is_stream_url, is_video_url};

metadata_cast!(FileMetadata, h::FileMetadataFields, h::get_file_metadata);
event_cast!(Torrent, h::is_valid_torrent);
event_cast!(Stream, |event: &Event| event.kind == 30311);
event_cast!(StreamChatMessage, h::is_valid_stream_chat_message);
event_cast!(CodeSnippet, h::is_valid_code_snippet);
event_cast!(EmojiPack, h::is_valid_emoji_pack);
event_cast!(ExternalIdentities, h::is_valid_external_identities);

macro_rules! metadata_fields {
  ($($name:ident),+ $(,)?) => {
    $(pub fn $name(&self) -> Option<&str> { self.metadata().$name.as_deref() })+
  };
}

impl FileMetadata {
  metadata_fields! {
    url, sha256, original_sha256, dimensions, magnet, infohash, thumbnail, image,
    summary, alt, blurhash,
  }

  pub fn r#type(&self) -> Option<&str> {
    self.metadata().mime_type.as_deref()
  }
  pub fn size(&self) -> Option<u64> {
    self.metadata().size
  }
  pub fn fallback(&self) -> &[String] {
    &self.metadata().fallback
  }
}

impl Torrent {
  fields! {
    info_hash: Option<&str> = h::get_torrent_info_hash,
    title: Option<&str> = h::get_torrent_title,
    files: Vec<h::TorrentFile> = h::get_torrent_files,
    trackers: Vec<String> = h::get_torrent_trackers,
    category: Option<u64> = h::get_torrent_category,
    search_tags: Vec<String> = h::get_torrent_search_tags,
    category_path: Option<&str> = h::get_torrent_category_path,
    category_path_parts: Vec<String> = h::get_torrent_category_path_parts,
    external_identifiers: Vec<h::TorrentExternalIdentifier> = h::get_torrent_external_identifiers,
    magnet_link: Option<String> = h::get_torrent_magnet_link,
  }

  timelines! {
    comments: Comment = comments_model,
    zaps: Zap = event_zaps_model,
    reactions: Reaction = reactions_model,
  }
}

impl Stream {
  fields! {
    title: Option<&str> = h::get_stream_title,
    summary: Option<&str> = h::get_stream_summary,
    image: Option<&str> = h::get_stream_image,
    status: h::StreamStatus = h::get_stream_status,
    goal_pointer: Option<EventPointer> = h::get_stream_goal_pointer,
    streaming_urls: Vec<String> = h::get_stream_streaming_urls,
    recording: Option<&str> = h::get_stream_recording,
    relays: Vec<String> = h::get_stream_relays,
    start_time: Option<u64> = h::get_stream_start_time,
    end_time: Option<u64> = h::get_stream_end_time,
    viewers: Option<u64> = h::get_stream_viewers,
    max_viewers: Option<u64> = h::get_stream_max_viewers,
    hashtags: Vec<String> = h::get_stream_hashtags,
  }

  pub fn host(&self) -> Result<User, CastError> {
    cast_user(h::get_stream_host(&self.event), &self.store)
  }

  pub fn participants(&self) -> Vec<User> {
    h::get_stream_participants(&self.event)
      .into_iter()
      .filter_map(|p| {
        cast_user(
          ProfilePointer {
            pubkey: p.pubkey,
            relays: p.relays,
          },
          &self.store,
        )
        .ok()
      })
      .collect()
  }

  pub fn streaming_videos(&self) -> Vec<String> {
    self
      .streaming_urls()
      .into_iter()
      .filter(|url| is_video_url(url) || is_stream_url(url))
      .collect()
  }

  pub fn streaming_audio(&self) -> Vec<String> {
    self
      .streaming_urls()
      .into_iter()
      .filter(|url| is_audio_url(url) || is_stream_url(url))
      .collect()
  }

  pub fn goal(&self) -> Rx<Option<Event>> {
    self.reference("goal", |store| {
      resolve(store, self.goal_pointer().map(EventLookup::Event))
    })
  }

  timelines! {
    chat: StreamChatMessage = stream_chat_messages_model,
    zaps: Zap = event_zaps_model,
    shares: Share = shares_model,
  }
}

impl StreamChatMessage {
  fields! { stream: Option<AddressPointer> = h::get_stream_chat_message_stream }
  pub fn stream_ref(&self) -> Rx<Option<Stream>> {
    self.reference("stream", |store| address_cast(store, self.stream()))
  }
  pub fn reactions(&self) -> Rx<Vec<Event>> {
    self.reference("reactions", |store| m::reactions_model(store, &self.event))
  }
  timelines! { zaps: Zap = event_zaps_model }
}

impl CodeSnippet {
  fields! {
    language: Option<&str> = h::get_code_snippet_language,
    name: Option<&str> = h::get_code_snippet_name,
    description: Option<&str> = h::get_code_snippet_description,
    runtime: Option<&str> = h::get_code_snippet_runtime,
    license: Vec<String> = h::get_code_snippet_license,
    repo: Option<&str> = h::get_code_snippet_repo,
    dependencies: Vec<String> = h::get_code_snippet_dependencies,
  }
  pub fn extension(&self) -> &str {
    h::get_code_snippet_extension(&self.event)
      .filter(|s| !s.is_empty())
      .unwrap_or("ts")
  }
}

impl EmojiPack {
  fields! {
    identifier: &str = get_replaceable_identifier,
    name: Option<&str> = h::get_emoji_pack_name,
    description: Option<&str> = h::get_emoji_pack_description,
    emojis: Vec<h::Emoji> = h::get_emoji_pack_emojis,
  }
  pub fn title(&self) -> Option<&str> {
    self.name()
  }
}

impl ExternalIdentities {
  fields! { identities: Vec<h::ExternalIdentity> = h::get_external_identities }
}
