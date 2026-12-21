use super::*;
use crate::factory::ContentWarning;
use op::stream;

#[tokio::test]
async fn live_stream_fields_keep_identifier_and_round_date_timestamps() {
  let live = from_draft(
    LiveStreamFactory::create("Launch")
      .summary("Demo")
      .image("poster")
      .streaming_url("https://LIVE.example")
      .recording_url("https://archive.example/video")
      .start_time(8)
      .end_time(time::OffsetDateTime::from_unix_timestamp_nanos(9_500_000_000).unwrap())
      .status(StreamStatus::Live)
      .host("host")
      .add_participant("guest", StreamRole::Speaker)
      .add_relay("wss://one")
      .add_relay("wss://one/")
      .pinned_message("id")
      .add_hashtag("#Launch")
      .await
      .unwrap(),
  );
  assert_eq!(live.kind, 30311);
  assert_eq!(live.tags[0][0], "d");
  assert_eq!(live.tags[0][1].len(), 21);
  assert_eq!(
    live.tags[1..],
    tags![
      ["title", "Launch"],
      ["summary", "Demo"],
      ["image", "poster"],
      ["streaming", "https://live.example/"],
      ["recording", "https://archive.example/video"],
      ["starts", 8],
      ["ends", 10],
      ["status", "live"],
      ["p", "host", "", "host"],
      ["p", "guest", "", "speaker"],
      ["relays", "wss://one/"],
      ["pinned", "id"],
      ["t", "launch"]
    ]
  );
  let mut changed = LiveStreamFactory::modify(&live)
    .unwrap()
    .identifier("other")
    .remove_hashtag("launch")
    .remove_participant("guest")
    .remove_relay("wss://one")
    .remove_pinned_message()
    .await
    .unwrap();
  assert_eq!(changed.tags, live.tags[..10]);
  stream::set_current_viewers(&mut changed, 2);
  stream::set_max_viewers(&mut changed, 10);
  assert_eq!(
    changed.tags[10..],
    tags![["current_participants", 2], ["total_participants", 10]]
  );
  let fresh = LiveStreamFactory::modify(&event(30311))
    .unwrap()
    .identifier("custom")
    .await
    .unwrap();
  assert_eq!(fresh.tags, tags![["d", "custom"]]);
  assert!(LiveStreamFactory::modify(&event(1)).is_err());
  assert!(
    LiveStreamFactory::create("bad")
      .streaming_url("bad")
      .await
      .is_err()
  );
  assert!(
    LiveStreamFactory::create("bad")
      .recording_url("bad")
      .await
      .is_err()
  );
  assert!(
    LiveStreamFactory::create("bad")
      .add_relay("bad")
      .await
      .is_err()
  );
  assert!(
    LiveStreamFactory::create("bad")
      .remove_relay("bad")
      .await
      .is_err()
  );
}

#[tokio::test]
async fn stream_chat_links_stream_without_tagging_text_hashtags() {
  let mut live = event(30311);
  live.tags = tags![["d", "room"]];
  let chat = StreamChatMessageFactory::create(
    &live,
    "#raw :apple:",
    TextContentOptions {
      emojis: vec![emoji()],
      content_warning: Some(ContentWarning::Enabled(true)),
    },
  )
  .stream(address(30311, "room"))
  .await
  .unwrap();
  assert_eq!(chat.kind, 1311);
  assert_eq!(chat.content, "#raw :apple:");
  assert_eq!(
    chat.tags,
    tags![
      ["a", format!("30311:{}:room", live.pubkey)],
      ["emoji", "apple", "https://cdn/a.png"],
      ["content-warning"]
    ]
  );
  assert!(
    StreamChatMessageFactory::create(&event(1), "message", Default::default())
      .await
      .is_err()
  );
}

#[tokio::test]
async fn torrent_preserves_file_order_and_coalesces_only_prefixed_categories() {
  use crate::common::helpers::create_torrent_external_identifier;
  use TorrentExternalIdentifierPrefix::{Imdb, Tmdb};
  let hash = "a".repeat(40);
  let file = |s: &str, size| TorrentFile {
    name: s.into(),
    size,
  };
  let mut original = from_draft(
    TorrentFactory::create(&hash, Some("Description"))
      .title("Dune")
      .files(vec![file("movie.mkv", Some(100)), file("readme.txt", None)])
      .trackers(vec!["udp://a".into(), "http://b/announce".into()])
      .category_path("video,movie,4k")
      .category(2045)
      .external_ids(vec![create_torrent_external_identifier(
        Imdb,
        "tt15239678",
        None,
      )])
      .search_tags(vec!["movie".into(), "4k".into()])
      .await
      .unwrap(),
  );
  assert_eq!(original.kind, 2003);
  assert_eq!(original.content, "Description");
  assert_eq!(
    original.tags,
    tags![
      ["x", hash],
      ["title", "Dune"],
      ["file", "movie.mkv", 100],
      ["file", "readme.txt"],
      ["tracker", "udp://a"],
      ["tracker", "http://b/announce"],
      ["i", "tcat:video,movie,4k"],
      ["i", "newznab:2045"],
      ["i", "imdb:tt15239678"],
      ["t", "movie"],
      ["t", "4k"]
    ]
  );
  original
    .tags
    .extend(tags![["i", "newznab:2000"], ["i", "tcat:old"]]);
  let mut changed = TorrentFactory::modify(&original)
    .unwrap()
    .category(3000)
    .category_path("new")
    .add_file(file("new", Some(0)))
    .remove_file("readme.txt")
    .add_tracker("udp://c")
    .remove_tracker("udp://a")
    .add_search_tag("movie")
    .remove_search_tag("4k")
    .remove_external_id("imdb:tt15239678")
    .add_external_id(create_torrent_external_identifier(Imdb, "tt1", None))
    .await
    .unwrap();
  op::torrent::add_torrent_external_identifier_by_parts(&mut changed, Tmdb, "1", Some("movie"));
  assert_eq!(
    changed.tags[2..],
    tags![
      ["file", "movie.mkv", 100],
      ["tracker", "http://b/announce"],
      ["i", "tcat:new"],
      ["i", "newznab:3000"],
      ["t", "movie"],
      ["file", "new", 0],
      ["tracker", "udp://c"],
      ["t", "movie"],
      ["i", "imdb:tt1"],
      ["i", "tmdb:movie:1"]
    ]
  );
  let cleared = TorrentFactory::modify(&original)
    .unwrap()
    .clear_category()
    .clear_category_path()
    .await
    .unwrap();
  assert_eq!(
    cleared.tags[6..],
    tags![["i", "imdb:tt15239678"], ["t", "movie"], ["t", "4k"]]
  );
  assert!(TorrentFactory::modify(&event(1)).is_err());
}

#[test]
fn url_operations_keep_native_encoding_and_match_it_during_removal() {
  use op::{calendar_event as calendar, git_repository as repo, stream};
  for (input, expected) in [
    (
      "wss://EXAMPLE.com:443/a//b?q=//#x",
      "wss://example.com/a//b?q=//#x",
    ),
    (
      "https://bücher.example/a//b",
      "https://xn--bcher-kva.example/a//b",
    ),
    ("custom://host/a//b", "custom://host/a//b"),
  ] {
    let mut draft = EventTemplate::default();
    stream::set_streaming_url(&mut draft, input).unwrap();
    stream::set_recording_url(&mut draft, input).unwrap();
    assert_eq!(
      draft.tags,
      tags![["streaming", expected], ["recording", expected]]
    );
    draft.tags.clear();
    stream::add_relay(&mut draft, input).unwrap();
    assert_eq!(draft.tags, tags![["relays", expected]]);
    stream::remove_relay(&mut draft, input).unwrap();
    assert!(draft.tags.is_empty());
    calendar::add_reference_link(&mut draft, input).unwrap();
    assert_eq!(draft.tags, tags![["r", expected]]);
    calendar::remove_reference_link(&mut draft, input).unwrap();
    assert!(draft.tags.is_empty());
    repo::add_git_repository_relay(&mut draft, input).unwrap();
    assert_eq!(draft.tags, tags![["relays", expected]]);
    repo::remove_git_repository_relay(&mut draft, input).unwrap();
    assert!(draft.tags.is_empty());
    repo::set_git_repository_relays(&mut draft, &[input.into()]).unwrap();
    assert_eq!(draft.tags, tags![["relays", expected]]);
  }
}
