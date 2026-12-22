use super::{decimal, first, named, part, text, value, values};
use crate::Event;
use crate::helpers::{
  AddressPointer, EventPointer, KnownEvent, ProfilePointer, add_relay_hints_to_pointer,
  get_address_pointer_from_a_tag, get_event_pointer_from_e_tag, get_profile_pointer_from_p_tag,
  is_a_tag, is_p_tag, merge_relay_sets, unix_now,
};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use serde::{Deserialize, Serialize};

pub const RELAY_DISCOVERY_KIND: u64 = 30166;
pub const RELAY_MONITOR_ANNOUNCEMENT_KIND: u64 = 10166;
pub type RelayDiscoveryEvent = KnownEvent<RELAY_DISCOVERY_KIND>;
pub type RelayMonitorAnnouncementEvent = KnownEvent<RELAY_MONITOR_ANNOUNCEMENT_KIND>;

pub fn get_relay_discovery_url(event: &Event) -> Option<&str> {
  value(event, "d")
}

pub fn get_relay_discovery_rtt(event: &Event, operation: &str) -> Option<u64> {
  decimal(value(event, &format!("rtt-{operation}"))?)
}

pub fn get_relay_discovery_network_type(event: &Event) -> Option<&str> {
  value(event, "n")
}

pub fn get_relay_discovery_types(event: &Event) -> Vec<String> {
  values(event, "T")
}

pub fn get_relay_discovery_attributes(event: &Event) -> Vec<String> {
  values(event, "W")
}

pub fn get_relay_discovery_supported_nips(event: &Event) -> Vec<String> {
  values(event, "N")
}

pub fn get_relay_discovery_requirements(event: &Event) -> Vec<String> {
  values(event, "R")
}

pub fn get_relay_discovery_topics(event: &Event) -> Vec<String> {
  values(event, "t")
}

pub fn get_relay_discovery_accepted_kinds(event: &Event) -> Vec<String> {
  values(event, "k")
}

pub fn get_relay_discovery_geohash(event: &Event) -> Option<&str> {
  value(event, "g")
}

pub fn get_relay_discovery_geohashes(event: &Event) -> Vec<String> {
  values(event, "g")
}

pub fn is_valid_relay_discovery(event: &Event) -> bool {
  event.kind == RELAY_DISCOVERY_KIND && text(event, "d").is_some()
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MonitorTimeout {
  #[serde(skip_serializing_if = "Option::is_none")]
  pub test: Option<String>,
  pub timeout: u64,
}

pub fn get_monitor_frequency(event: &Event) -> Option<u64> {
  decimal(value(event, "frequency")?)
}

pub fn get_monitor_timeouts(event: &Event) -> Vec<MonitorTimeout> {
  named(&event.tags, "timeout")
    .filter_map(|tag| {
      Some(MonitorTimeout {
        timeout: decimal(part(tag, 1)?)?,
        test: part(tag, 2).map(str::to_owned),
      })
    })
    .collect()
}

pub fn get_monitor_checks(event: &Event) -> Vec<String> {
  values(event, "c")
}

pub fn get_monitor_geohash(event: &Event) -> Option<&str> {
  value(event, "g")
}

pub fn is_valid_relay_monitor_announcement(event: &Event) -> bool {
  event.kind == RELAY_MONITOR_ANNOUNCEMENT_KIND
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StreamStatus {
  Live,
  Planned,
  #[default]
  Ended,
  #[serde(untagged)]
  Other(String),
}

impl StreamStatus {
  pub fn as_str(&self) -> &str {
    match self {
      Self::Live => "live",
      Self::Planned => "planned",
      Self::Ended => "ended",
      Self::Other(other) => other,
    }
  }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StreamRole {
  Host,
  Speaker,
  #[default]
  Participant,
  #[serde(untagged)]
  Other(String),
}

impl StreamRole {
  pub fn as_str(&self) -> &str {
    match self {
      Self::Host => "host",
      Self::Speaker => "speaker",
      Self::Participant => "participant",
      Self::Other(other) => other,
    }
  }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamParticipant {
  pub pubkey: String,
  #[serde(default, skip_serializing_if = "Vec::is_empty")]
  pub relays: Vec<String>,
  pub role: StreamRole,
}

pub fn get_stream_title(stream: &Event) -> Option<&str> {
  value(stream, "title")
}

pub fn get_stream_summary(stream: &Event) -> Option<&str> {
  value(stream, "summary")
}

pub fn get_stream_image(stream: &Event) -> Option<&str> {
  value(stream, "image")
}

const TWO_WEEKS: u64 = 14 * 24 * 60 * 60;

fn stream_status_at(stream: &Event, now: u64) -> StreamStatus {
  if now.saturating_sub(stream.created_at) > TWO_WEEKS {
    return StreamStatus::Ended;
  }
  match text(stream, "status") {
    Some("live") => StreamStatus::Live,
    Some("planned") => StreamStatus::Planned,
    Some("ended") | None => StreamStatus::Ended,
    Some(status) => StreamStatus::Other(status.into()),
  }
}

pub fn get_stream_status(stream: &Event) -> StreamStatus {
  stream_status_at(stream, unix_now())
}

pub fn get_stream_host(stream: &Event) -> ProfilePointer {
  let mut host = None;
  for tag in &stream.tags {
    // Keep the first valid person unless a later tag explicitly names a host.
    if is_p_tag(tag)
      && (host.is_none()
        || tag
          .get(3)
          .is_some_and(|role| role.eq_ignore_ascii_case("host")))
    {
      host = get_profile_pointer_from_p_tag(tag);
    }
  }
  host.unwrap_or_else(|| ProfilePointer {
    pubkey: stream.pubkey.clone(),
    relays: Vec::new(),
  })
}

pub fn get_stream_participants(stream: &Event) -> Vec<StreamParticipant> {
  named(&stream.tags, "p")
    .filter_map(|tag| {
      let raw_role = part(tag, 3)?.to_lowercase();
      let profile = get_profile_pointer_from_p_tag(tag)?;
      let role = match raw_role.as_str() {
        "host" => StreamRole::Host,
        "participant" => StreamRole::Participant,
        "speaker" => StreamRole::Speaker,
        _ => StreamRole::Other(raw_role),
      };
      Some(StreamParticipant {
        pubkey: profile.pubkey,
        relays: profile.relays,
        role,
      })
    })
    .collect()
}

pub fn get_stream_goal_pointer(stream: &Event) -> Option<EventPointer> {
  let goal = get_event_pointer_from_e_tag(first(&stream.tags, "goal")?)?;
  Some(add_relay_hints_to_pointer(
    &goal,
    &get_stream_relays(stream),
  ))
}

pub fn get_stream_streaming_urls(stream: &Event) -> Vec<String> {
  named(&stream.tags, "streaming")
    .filter_map(|tag| tag.get(1).cloned())
    .collect()
}

pub fn get_stream_recording(stream: &Event) -> Option<&str> {
  value(stream, "recording")
}

pub fn get_stream_relays(stream: &Event) -> Vec<String> {
  first(&stream.tags, "relays")
    .map(|tag| merge_relay_sets(&tag[1..]))
    .unwrap_or_default()
}

// Unlike the monitor tags, these use parseInt without an explicit radix.
fn stream_number(raw: &str) -> Option<u64> {
  let raw = raw.trim_start_matches(|c: char| c.is_whitespace() || c == '\u{feff}');
  let raw = raw.strip_prefix('+').unwrap_or(raw);
  if let Some(hex) = raw.strip_prefix("0x").or_else(|| raw.strip_prefix("0X")) {
    let end = hex.bytes().take_while(u8::is_ascii_hexdigit).count();
    return u64::from_str_radix(&hex[..end], 16).ok();
  }
  let end = raw.bytes().take_while(u8::is_ascii_digit).count();
  raw[..end].parse().ok()
}

pub fn get_stream_start_time(stream: &Event) -> Option<u64> {
  stream_number(value(stream, "starts")?)
}

pub fn get_stream_end_time(stream: &Event) -> Option<u64> {
  if let Some(ends) = text(stream, "ends") {
    return stream_number(ends);
  }
  (get_stream_status(stream) == StreamStatus::Ended).then_some(stream.created_at)
}

pub fn get_stream_viewers(stream: &Event) -> Option<u64> {
  stream_number(value(stream, "current_participants")?)
}

pub fn get_stream_max_viewers(stream: &Event) -> Option<u64> {
  stream_number(value(stream, "total_participants")?)
}

pub fn get_stream_hashtags(stream: &Event) -> Vec<String> {
  named(&stream.tags, "t")
    .filter_map(|tag| tag.get(1).cloned())
    .collect()
}

const LIVE_CHAT_MESSAGE_KIND: u64 = 1311;
pub type StreamChatMessageEvent = KnownEvent<LIVE_CHAT_MESSAGE_KIND>;

pub fn get_stream_chat_message_stream(message: &Event) -> Option<AddressPointer> {
  let tag = message.tags.iter().find(|tag| is_a_tag(tag))?;
  get_address_pointer_from_a_tag(tag)
}

pub fn is_valid_stream_chat_message(event: &Event) -> bool {
  event.kind == LIVE_CHAT_MESSAGE_KIND && get_stream_chat_message_stream(event).is_some()
}

pub const TORRENT_KIND: u64 = 2003;
pub type TorrentEvent = KnownEvent<TORRENT_KIND>;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TorrentFile {
  pub name: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub size: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TorrentExternalIdentifierPrefix {
  Tmdb,
  Ttvdb,
  Imdb,
  Mal,
  Anilist,
}

impl TorrentExternalIdentifierPrefix {
  pub fn as_str(&self) -> &'static str {
    match self {
      Self::Tmdb => "tmdb",
      Self::Ttvdb => "ttvdb",
      Self::Imdb => "imdb",
      Self::Mal => "mal",
      Self::Anilist => "anilist",
    }
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TorrentExternalIdentifier {
  pub prefix: TorrentExternalIdentifierPrefix,
  pub identifier: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub media_type: Option<String>,
  pub id: String,
}

fn torrent_tags(event: &Event) -> &[Vec<String>] {
  if event.kind == TORRENT_KIND {
    &event.tags
  } else {
    &[]
  }
}

pub fn get_torrent_info_hash(torrent: &Event) -> Option<&str> {
  first(torrent_tags(torrent), "x")?
    .get(1)
    .map(String::as_str)
}

pub fn get_torrent_title(torrent: &Event) -> Option<&str> {
  first(torrent_tags(torrent), "title")?
    .get(1)
    .map(String::as_str)
}

pub fn get_torrent_files(torrent: &Event) -> Vec<TorrentFile> {
  named(torrent_tags(torrent), "file")
    .filter_map(|tag| {
      Some(TorrentFile {
        name: part(tag, 1)?.to_owned(),
        size: part(tag, 2).and_then(decimal),
      })
    })
    .collect()
}

fn torrent_values<'a>(torrent: &'a Event, name: &'a str) -> impl Iterator<Item = &'a str> {
  named(torrent_tags(torrent), name).filter_map(|tag| part(tag, 1))
}

pub fn get_torrent_trackers(torrent: &Event) -> Vec<String> {
  torrent_values(torrent, "tracker")
    .map(str::to_owned)
    .collect()
}

pub fn get_torrent_category(torrent: &Event) -> Option<u64> {
  torrent_values(torrent, "i").find_map(|value| decimal(value.strip_prefix("newznab:")?))
}

pub fn get_torrent_search_tags(torrent: &Event) -> Vec<String> {
  torrent_values(torrent, "t").map(str::to_owned).collect()
}

pub fn get_torrent_category_path(torrent: &Event) -> Option<&str> {
  torrent_values(torrent, "i").find_map(|value| value.strip_prefix("tcat:"))
}

pub fn get_torrent_category_path_parts(torrent: &Event) -> Vec<String> {
  get_torrent_category_path(torrent)
    .unwrap_or_default()
    .split(',')
    .map(str::trim)
    .filter(|part| !part.is_empty())
    .map(str::to_owned)
    .collect()
}

fn parse_external_identifier(identifier: &str) -> Option<TorrentExternalIdentifier> {
  use TorrentExternalIdentifierPrefix::*;
  let (prefix, rest) = identifier.split_once(':')?;
  let prefix = match prefix {
    "tmdb" => Tmdb,
    "ttvdb" => Ttvdb,
    "imdb" => Imdb,
    "mal" => Mal,
    "anilist" => Anilist,
    _ => return None,
  };
  // Only these three namespaces recognize a single extra media-type segment.
  // Preserve the complete identifier when there are more segments.
  let (media_type, id) = match rest.split_once(':') {
    Some((media, id)) if matches!(prefix, Tmdb | Ttvdb | Mal) && !id.contains(':') => {
      (Some(media.to_owned()), id)
    }
    _ => (None, rest),
  };
  Some(TorrentExternalIdentifier {
    prefix,
    identifier: identifier.into(),
    media_type,
    id: id.into(),
  })
}

pub fn get_torrent_external_identifiers(torrent: &Event) -> Vec<TorrentExternalIdentifier> {
  torrent_values(torrent, "i")
    .filter_map(parse_external_identifier)
    .collect()
}

pub fn create_torrent_external_identifier(
  prefix: TorrentExternalIdentifierPrefix,
  id: &str,
  media_type: Option<&str>,
) -> TorrentExternalIdentifier {
  let identifier = match media_type {
    Some(media) if !media.is_empty() => format!("{}:{media}:{id}", prefix.as_str()),
    _ => format!("{}:{id}", prefix.as_str()),
  };
  TorrentExternalIdentifier {
    prefix,
    identifier,
    media_type: media_type.map(str::to_owned),
    id: id.into(),
  }
}

// encodeURIComponent leaves these characters alone and escapes spaces as %20.
const MAGNET_COMPONENT: &AsciiSet = &NON_ALPHANUMERIC
  .remove(b'-')
  .remove(b'_')
  .remove(b'.')
  .remove(b'!')
  .remove(b'~')
  .remove(b'*')
  .remove(b'\'')
  .remove(b'(')
  .remove(b')');

pub fn build_torrent_magnet_link(
  info_hash: &str,
  trackers: &[String],
  name: Option<&str>,
) -> String {
  let mut link = format!("magnet:?xt=urn:btih:{info_hash}");
  for tracker in trackers {
    link.push_str("&tr=");
    link.extend(utf8_percent_encode(tracker, MAGNET_COMPONENT));
  }
  if let Some(title) = name.filter(|s| !s.is_empty()) {
    link.push_str("&dn=");
    link.extend(utf8_percent_encode(title, MAGNET_COMPONENT));
  }
  link
}

pub fn get_torrent_magnet_link(torrent: &Event) -> Option<String> {
  let hash = get_torrent_info_hash(torrent).filter(|s| !s.is_empty())?;
  Some(build_torrent_magnet_link(
    hash,
    &get_torrent_trackers(torrent),
    get_torrent_title(torrent),
  ))
}

pub fn is_torrent_info_hash(hash: &str) -> bool {
  hash.len() == 40 && hash.bytes().all(|b| b.is_ascii_hexdigit())
}

pub fn is_valid_torrent(torrent: &Event) -> bool {
  get_torrent_info_hash(torrent).is_some_and(is_torrent_info_hash)
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::common::helpers::event;
  use serde_json::json;

  #[test]
  fn discovery_event_types_check_the_wire_kind_and_preserve_every_other_field() {
    fn check<T>(kind: u64)
    where
      T: serde::de::DeserializeOwned + Serialize + std::ops::Deref<Target = Event>,
    {
      let raw = event(kind, &[&["d", "key"]]);
      let wire = json!(raw);
      let typed: T = serde_json::from_value(wire.clone()).unwrap();
      assert_eq!(*typed, raw);
      assert_eq!(json!(typed), wire);
      assert!(serde_json::from_value::<T>(json!(event(1, &[]))).is_err());
    }
    check::<RelayDiscoveryEvent>(30166);
    check::<RelayMonitorAnnouncementEvent>(10166);
    check::<StreamChatMessageEvent>(1311);
    check::<TorrentEvent>(2003);
  }

  #[test]
  fn discovery_preserves_order_and_filters_missing_values_and_empty_tags() {
    let relay = event(
      30166,
      &[
        &["d", "wss://relay.example.com/"],
        &["n", "clearnet"],
        &["T", "PublicOutbox"],
        &["T", "Search"],
        &["T"],
        &["W", "archive"],
        &["W", ""],
        &["N", "01"],
        &["N", "66"],
        &["R", "!payment"],
        &["R", "auth"],
        &["t", "rust"],
        &["t", ""],
        &["k", "1"],
        &["k", "!4"],
        &["g", "u4pruy"],
        &["g", "u4pr"],
        &["rtt-open", "34ms"],
        &["rtt-read", "0"],
        &["rtt-write", " 12"],
      ],
    );
    assert_eq!(RELAY_DISCOVERY_KIND, relay.kind);
    assert!(is_valid_relay_discovery(&relay));
    assert_eq!(
      get_relay_discovery_url(&relay),
      Some("wss://relay.example.com/")
    );
    assert_eq!(get_relay_discovery_network_type(&relay), Some("clearnet"));
    assert_eq!(
      get_relay_discovery_types(&relay),
      ["PublicOutbox", "Search"]
    );
    assert_eq!(get_relay_discovery_attributes(&relay), ["archive"]);
    assert_eq!(get_relay_discovery_supported_nips(&relay), ["01", "66"]);
    assert_eq!(
      get_relay_discovery_requirements(&relay),
      ["!payment", "auth"]
    );
    assert_eq!(get_relay_discovery_topics(&relay), ["rust"]);
    assert_eq!(get_relay_discovery_accepted_kinds(&relay), ["1", "!4"]);
    assert_eq!(get_relay_discovery_geohash(&relay), Some("u4pruy"));
    assert_eq!(get_relay_discovery_geohashes(&relay), ["u4pruy", "u4pr"]);
    assert_eq!(get_relay_discovery_rtt(&relay, "open"), Some(34));
    assert_eq!(get_relay_discovery_rtt(&relay, "read"), Some(0));
    assert_eq!(get_relay_discovery_rtt(&relay, "write"), Some(12));

    let empty = event(30166, &[]);
    assert!(get_relay_discovery_types(&empty).is_empty());
    assert!(get_relay_discovery_geohashes(&empty).is_empty());
    assert_eq!(get_relay_discovery_geohash(&empty), None);
    assert_eq!(get_relay_discovery_rtt(&empty, "open"), None);
    assert!(!is_valid_relay_discovery(&empty));
    assert!(!is_valid_relay_discovery(&event(30166, &[&["d", ""]])));
    assert!(!is_valid_relay_discovery(&event(
      1,
      &[&["d", "wss://relay.com"]]
    )));
    assert!(is_valid_relay_discovery(&event(
      30166,
      &[&["d", &"f".repeat(64)]]
    )));
  }

  #[test]
  fn monitor_announcements_preserve_named_timeouts_and_omit_invalid_durations() {
    let monitor = event(
      10166,
      &[
        &["frequency", " +60s"],
        &["timeout", "1250", "read"],
        &["timeout", "0", ""],
        &["timeout", "120ms"],
        &["timeout", ""],
        &["timeout", "bad"],
        &["timeout"],
        &["c", "open"],
        &["c", ""],
        &["c", "geo"],
        &["g", "u4pr"],
        &["g", "u4"],
      ],
    );
    assert_eq!(RELAY_MONITOR_ANNOUNCEMENT_KIND, monitor.kind);
    assert!(is_valid_relay_monitor_announcement(&monitor));
    assert_eq!(get_monitor_frequency(&monitor), Some(60));
    assert_eq!(get_monitor_checks(&monitor), ["open", "geo"]);
    assert_eq!(get_monitor_geohash(&monitor), Some("u4pr"));
    let timeouts = get_monitor_timeouts(&monitor);
    assert_eq!(
      serde_json::to_value(&timeouts).unwrap(),
      json!([
        { "timeout": 1250, "test": "read" }, { "timeout": 0 }, { "timeout": 120 }
      ])
    );
    let empty = event(1, &[]);
    assert!(!is_valid_relay_monitor_announcement(&empty));
    assert_eq!(get_monitor_frequency(&empty), None);
    assert_eq!(get_monitor_geohash(&empty), None);
    assert!(get_monitor_checks(&empty).is_empty());
    assert!(get_monitor_timeouts(&empty).is_empty());
  }

  #[test]
  fn stream_metadata_distinguishes_empty_from_missing_and_keeps_mixed_case_hashtags() {
    let stream = event(
      30311,
      &[
        &["title", "You are the DJ!"],
        &["title", "later"],
        &["summary", "On the air\nlive"],
        &["image", "https://example.com/image.jpg?size=2"],
        &["streaming", "https://s.com/live.m3u8"],
        &["streaming", "https://s.com/live.mp3"],
        &["recording", "https://example.com/recording.mp4"],
        &["t", "Play"],
        &["t", "Music"],
        &["t", "DJ"],
      ],
    );
    assert_eq!(get_stream_title(&stream), Some("You are the DJ!"));
    assert_eq!(get_stream_summary(&stream), Some("On the air\nlive"));
    assert_eq!(
      get_stream_image(&stream),
      Some("https://example.com/image.jpg?size=2")
    );
    assert_eq!(
      get_stream_recording(&stream),
      Some("https://example.com/recording.mp4")
    );
    assert_eq!(
      get_stream_streaming_urls(&stream),
      ["https://s.com/live.m3u8", "https://s.com/live.mp3"]
    );
    assert_eq!(get_stream_hashtags(&stream), ["Play", "Music", "DJ"]);
    let blank = event(
      30311,
      &[
        &["image", ""],
        &["summary", ""],
        &["streaming", ""],
        &["t", ""],
      ],
    );
    assert_eq!(get_stream_summary(&blank), Some(""));
    assert_eq!(get_stream_image(&blank), Some(""));
    assert_eq!(get_stream_streaming_urls(&blank), [""]);
    assert_eq!(get_stream_hashtags(&blank), [""]);
    let empty = event(30311, &[]);
    assert_eq!(get_stream_title(&empty), None);
    assert_eq!(get_stream_summary(&empty), None);
    assert_eq!(get_stream_image(&empty), None);
    assert_eq!(get_stream_recording(&empty), None);
    assert!(get_stream_streaming_urls(&empty).is_empty());
    assert!(get_stream_hashtags(&empty).is_empty());
  }

  #[test]
  fn stream_status_expires_after_two_weeks_and_preserves_extension_values() {
    let mut stream = event(30311, &[&["status", "live"]]);
    stream.created_at = unix_now();
    assert_eq!(get_stream_status(&stream), StreamStatus::Live);
    assert_eq!(
      stream_status_at(&stream, stream.created_at + TWO_WEEKS).as_str(),
      "live"
    );
    assert_eq!(
      stream_status_at(&stream, stream.created_at + TWO_WEEKS + 1).as_str(),
      "ended"
    );
    assert_eq!(get_stream_end_time(&stream), None);
    stream.created_at -= TWO_WEEKS + 1;
    assert_eq!(get_stream_status(&stream), StreamStatus::Ended);
    assert_eq!(get_stream_end_time(&stream), Some(stream.created_at));
    stream.created_at = unix_now() + 100;
    for status in ["planned", "ended", "unexpected"] {
      stream.tags[0][1] = status.into();
      let actual = get_stream_status(&stream);
      assert_eq!(actual.as_str(), status);
      assert_eq!(serde_json::to_value(&actual).unwrap(), status);
      assert_eq!(
        serde_json::from_value::<StreamStatus>(json!(status)).unwrap(),
        actual
      );
    }
    stream.tags[0][1] = "ended".into();
    assert_eq!(get_stream_end_time(&stream), Some(stream.created_at));
    stream.tags.clear();
    assert_eq!(get_stream_status(&stream), StreamStatus::Ended);
  }

  #[test]
  fn stream_host_prefers_the_last_explicit_host_then_the_first_person_then_author() {
    let author = "b".repeat(64);
    let one = "1".repeat(64);
    let two = "2".repeat(64);
    let explicit = "3".repeat(64);
    let fallback = event(30311, &[&["p"], &["t", "topic"]]);
    assert_eq!(
      get_stream_host(&fallback),
      ProfilePointer {
        pubkey: author,
        relays: vec![]
      }
    );
    let no_host = event(
      30311,
      &[
        &["p", "bad"],
        &["p", &one, "wss://relay1.com"],
        &["p", &two],
      ],
    );
    assert_eq!(get_stream_host(&no_host).pubkey, one);
    let stream = event(
      30311,
      &[
        &["p", &one],
        &["p", &two, "", "host"],
        &["p", &explicit, "wss://relay.zap.stream", "HoSt"],
        &["p", &one, "", "Speaker"],
        &["p", &two, "", "Participant"],
        &["p", &one, "", "ViewEr"],
        &["p", "", "", "Speaker"],
        &["p", &one, "", ""],
      ],
    );
    let host = get_stream_host(&stream);
    assert_eq!(host.pubkey, explicit);
    assert_eq!(host.relays, ["wss://relay.zap.stream/"]);
    let participants = get_stream_participants(&stream);
    assert_eq!(
      participants
        .iter()
        .map(|p| p.role.as_str())
        .collect::<Vec<_>>(),
      ["host", "host", "speaker", "participant", "viewer"]
    );
    assert_eq!(participants[1].pubkey, host.pubkey);
    assert_eq!(participants[1].relays, host.relays);
    assert_eq!(
      serde_json::to_value(&participants[4]).unwrap(),
      json!({
        "pubkey":one, "role":"viewer"
      })
    );
    assert_eq!(
      serde_json::from_value::<Vec<StreamParticipant>>(json!(participants)).unwrap(),
      participants
    );
  }

  #[test]
  fn stream_goal_merges_normalized_hints_once_in_first_seen_order() {
    let id = "a".repeat(64);
    let stream = event(
      30311,
      &[
        &[
          "relays",
          "wss://relay1.com",
          "wss://relay2.com",
          "wss://relay1.com/",
        ],
        &["relays", "wss://ignored.com"],
        &["goal", &id, "wss://relay.example.com/"],
      ],
    );
    assert_eq!(
      get_stream_relays(&stream),
      ["wss://relay1.com/", "wss://relay2.com/"]
    );
    let goal = get_stream_goal_pointer(&stream).unwrap();
    assert_eq!(goal.id, id);
    assert_eq!(
      goal.relays,
      [
        "wss://relay1.com/",
        "wss://relay2.com/",
        "wss://relay.example.com/"
      ]
    );
    let empty = event(30311, &[]);
    assert!(get_stream_relays(&empty).is_empty());
    assert_eq!(get_stream_goal_pointer(&empty), None);
    assert_eq!(
      get_stream_goal_pointer(&event(30311, &[&["goal", "invalid"]])),
      None
    );
  }

  #[test]
  fn stream_timestamps_and_viewers_accept_integer_prefixes_and_reject_malformed_values() {
    let stream = event(
      30311,
      &[
        &["starts", "1749478022"],
        &["ends", "1751376408"],
        &["current_participants", "0"],
        &["total_participants", "42"],
      ],
    );
    assert_eq!(get_stream_start_time(&stream), Some(1749478022));
    assert_eq!(get_stream_end_time(&stream), Some(1751376408));
    assert_eq!(get_stream_viewers(&stream), Some(0));
    assert_eq!(get_stream_max_viewers(&stream), Some(42));
    let prefixes = event(
      30311,
      &[
        &["starts", "  +0x10zzz"],
        &["ends", "\u{feff}0X1Axyz"],
        &["current_participants", "123 viewers"],
        &["total_participants", "++1"],
      ],
    );
    assert_eq!(get_stream_start_time(&prefixes), Some(16));
    assert_eq!(get_stream_end_time(&prefixes), Some(26));
    assert_eq!(get_stream_viewers(&prefixes), Some(123));
    assert_eq!(get_stream_max_viewers(&prefixes), None);
    let bad = event(
      30311,
      &[
        &["starts", "invalid-number"],
        &["ends", "invalid-number"],
        &["current_participants", "invalid-number"],
        &["total_participants", "invalid-number"],
      ],
    );
    assert_eq!(get_stream_end_time(&bad), None);
    for event in [bad, event(30311, &[])] {
      assert_eq!(get_stream_start_time(&event), None);
      assert_eq!(get_stream_viewers(&event), None);
      assert_eq!(get_stream_max_viewers(&event), None);
    }
  }

  #[test]
  fn stream_chat_requires_kind_and_parses_only_the_first_address_tag() {
    let author = "c".repeat(64);
    let address = format!("30311:{author}:live");
    let chat = event(
      1311,
      &[&["a"], &["a", &address, "wss://r.net"], &["a", "invalid"]],
    );
    assert!(is_valid_stream_chat_message(&chat));
    assert_eq!(
      get_stream_chat_message_stream(&chat),
      Some(AddressPointer {
        kind: 30311,
        pubkey: author,
        identifier: "live".into(),
        relays: vec!["wss://r.net/".into()],
      })
    );
    assert!(!is_valid_stream_chat_message(&event(
      1,
      &[&["a", &address]]
    )));
    assert!(!is_valid_stream_chat_message(&event(1311, &[])));
    assert!(!is_valid_stream_chat_message(&event(
      1311,
      &[&["a", "invalid"], &["a", &address]]
    )));
  }

  fn torrent() -> Event {
    event(
      2003,
      &[
        &["title", "Dune: Part Two"],
        &["x", &"a".repeat(40)],
        &["file", "info/example.txt", "1024"],
        &["file", "movie.mkv"],
        &["file", "empty.txt", "0"],
        &["tracker", "udp://mytacker.com:1337"],
        &["tracker", "http://1337-tracker.net/announce"],
        &["i", "tcat:video,movie,4k"],
        &["i", "newznab:2045"],
        &["i", "imdb:tt15239678"],
        &["i", "tmdb:movie:693134"],
        &["i", "ttvdb:movie:290272"],
        &["i", "mal:anime:9253"],
        &["i", "anilist:12345"],
        &["t", "movie"],
        &["t", "4k"],
      ],
    )
  }

  #[test]
  fn torrent_metadata_preserves_tracker_order_file_sizes_and_category_paths() {
    let download = torrent();
    assert_eq!(
      get_torrent_info_hash(&download),
      Some("a".repeat(40).as_str())
    );
    assert_eq!(get_torrent_title(&download), Some("Dune: Part Two"));
    assert_eq!(
      get_torrent_trackers(&download),
      [
        "udp://mytacker.com:1337",
        "http://1337-tracker.net/announce"
      ]
    );
    assert_eq!(get_torrent_search_tags(&download), ["movie", "4k"]);
    assert_eq!(
      serde_json::to_value(get_torrent_files(&download)).unwrap(),
      json!([
        {"name":"info/example.txt","size":1024},
        {"name":"movie.mkv"},
        {"name":"empty.txt","size":0}
      ])
    );
    assert_eq!(get_torrent_category(&download), Some(2045));
    assert_eq!(get_torrent_category_path(&download), Some("video,movie,4k"));
    assert_eq!(
      get_torrent_category_path_parts(&download),
      ["video", "movie", "4k"]
    );
    let partial = event(
      2003,
      &[
        &["file", "bad.txt", "invalid"],
        &["file", ""],
        &["file"],
        &["tracker"],
        &["t", ""],
        &["i", "newznab:bad"],
        &["i", "newznab:123abc"],
        &["i", "tcat: video, , live , "],
      ],
    );
    assert_eq!(
      get_torrent_files(&partial),
      [TorrentFile {
        name: "bad.txt".into(),
        size: None
      }]
    );
    assert_eq!(get_torrent_category(&partial), Some(123));
    assert_eq!(get_torrent_category_path_parts(&partial), ["video", "live"]);
    assert!(get_torrent_trackers(&partial).is_empty());
    assert!(get_torrent_search_tags(&partial).is_empty());
  }

  #[test]
  fn torrent_identifiers_round_trip_prefixes_and_parse_only_recognized_media_segments() {
    use TorrentExternalIdentifierPrefix::*;
    let parsed = get_torrent_external_identifiers(&torrent());
    let expected = [
      (Imdb, "tt15239678", None, "imdb:tt15239678"),
      (Tmdb, "693134", Some("movie"), "tmdb:movie:693134"),
      (Ttvdb, "290272", Some("movie"), "ttvdb:movie:290272"),
      (Mal, "9253", Some("anime"), "mal:anime:9253"),
      (Anilist, "12345", None, "anilist:12345"),
    ];
    assert_eq!(parsed.len(), expected.len());
    for (item, (prefix, id, media, identifier)) in parsed.iter().zip(expected) {
      assert_eq!(item.prefix, prefix);
      assert_eq!(item.id, id);
      assert_eq!(item.media_type.as_deref(), media);
      assert_eq!(item.identifier, identifier);
      assert_eq!(item, &create_torrent_external_identifier(prefix, id, media));
    }
    assert_eq!(
      serde_json::to_value(&parsed[1]).unwrap(),
      json!({
        "prefix":"tmdb", "identifier":"tmdb:movie:693134", "mediaType":"movie", "id":"693134"
      })
    );
    let extras = event(
      TORRENT_KIND,
      &[
        &["i"],
        &["i", "no-prefix"],
        &["i", "other:123"],
        &["i", "tmdb::"],
        &["i", "mal:a:b:c"],
        &["i", "anilist:a:b"],
        &["i", "ttvdb:123"],
      ],
    );
    assert_eq!(
      serde_json::to_value(get_torrent_external_identifiers(&extras)).unwrap(),
      json!([
        {"prefix":"tmdb","identifier":"tmdb::","mediaType":"","id":""},
        {"prefix":"mal","identifier":"mal:a:b:c","id":"a:b:c"},
        {"prefix":"anilist","identifier":"anilist:a:b","id":"a:b"},
        {"prefix":"ttvdb","identifier":"ttvdb:123","id":"123"}
      ])
    );
    let empty_type = create_torrent_external_identifier(Tmdb, "1", Some(""));
    assert_eq!(empty_type.identifier, "tmdb:1");
    assert_eq!(empty_type.media_type.as_deref(), Some(""));
  }

  #[test]
  fn torrent_magnet_links_follow_encode_uri_component_and_retain_tracker_order() {
    let hash = "a".repeat(40);
    let base = format!("magnet:?xt=urn:btih:{hash}");
    assert_eq!(
      build_torrent_magnet_link(&hash, &["udp://t.com:1337".into()], Some("a b")),
      format!("{base}&tr=udp%3A%2F%2Ft.com%3A1337&dn=a%20b")
    );
    assert_eq!(
      build_torrent_magnet_link(
        "HASH",
        &["udp://t.com:1337?a & b=1#test".into()],
        Some("a b!~@_-.*'()/😀")
      ),
      "magnet:?xt=urn:btih:HASH&tr=udp%3A%2F%2Ft.com%3A1337%3Fa%20%26%20b%3D1%23test&dn=a%20b!~%40_-.*'()%2F%F0%9F%98%80"
    );
    assert_eq!(build_torrent_magnet_link(&hash, &[], Some("")), base);
    assert_eq!(
      get_torrent_magnet_link(&torrent()),
      Some(format!(
        "{base}&tr=udp%3A%2F%2Fmytacker.com%3A1337&tr=http%3A%2F%2F1337-tracker.net%2Fannounce&dn=Dune%3A%20Part%20Two"
      ))
    );
    assert_eq!(
      get_torrent_magnet_link(&event(2003, &[&["x", &hash]])),
      Some(base)
    );
    assert_eq!(get_torrent_magnet_link(&event(2003, &[&["x", ""]])), None);
  }

  #[test]
  fn torrent_validation_requires_kind_and_a_v1_hash_and_other_kinds_have_no_metadata() {
    let mut download = torrent();
    assert_eq!(TORRENT_KIND, download.kind);
    assert!(is_valid_torrent(&download));
    assert!(is_torrent_info_hash(&"a".repeat(40)));
    assert!(is_torrent_info_hash(&"A".repeat(40)));
    assert!(!is_torrent_info_hash(&"a".repeat(39)));
    assert!(!is_torrent_info_hash(&"z".repeat(40)));
    assert!(!is_valid_torrent(&event(
      TORRENT_KIND,
      &[&["x", "not-a-hash"]]
    )));
    assert!(!is_valid_torrent(&event(TORRENT_KIND, &[])));
    download.kind = 1;
    assert!(!is_valid_torrent(&download));
    assert_eq!(get_torrent_info_hash(&download), None);
    assert_eq!(get_torrent_title(&download), None);
    assert_eq!(get_torrent_category(&download), None);
    assert_eq!(get_torrent_category_path(&download), None);
    assert_eq!(get_torrent_magnet_link(&download), None);
    assert!(get_torrent_files(&download).is_empty());
    assert!(get_torrent_trackers(&download).is_empty());
    assert!(get_torrent_search_tags(&download).is_empty());
    assert!(get_torrent_category_path_parts(&download).is_empty());
    assert!(get_torrent_external_identifiers(&download).is_empty());
  }
}
