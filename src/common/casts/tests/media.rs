use super::*;

#[test]
fn file_metadata_cast_preserves_original_hash_display_fields_and_ordered_fallbacks() {
  let store = seeded(&[]);
  let file = event(
    1,
    1063,
    &[
      &["url", "https://example.com/file.png"],
      &["m", "image/png"],
      &["x", ALICE],
      &["size", "1234"],
      &["alt", "Example image"],
      &["fallback", "https://cdn.example.com/file.png"],
      &["ox", BOB],
      &["dim", "600x400"],
      &["magnet", "magnet:?xt=test"],
      &["i", "infohash"],
      &["thumb", "https://example.com/thumb.png"],
      &["image", "https://example.com/image.png"],
      &["summary", "Example summary"],
      &["blurhash", "abc"],
    ],
  );
  let view = cast_event::<FileMetadata>(file, &store).unwrap();
  assert_eq!(
    view.metadata().url.as_deref(),
    Some("https://example.com/file.png")
  );
  assert_eq!(view.url(), Some("https://example.com/file.png"));
  assert_eq!(view.r#type(), Some("image/png"));
  assert_eq!(view.sha256(), Some(ALICE));
  assert_eq!(view.size(), Some(1234));
  assert_eq!(view.alt(), Some("Example image"));
  assert_eq!(view.fallback(), ["https://cdn.example.com/file.png"]);
  assert_eq!(view.original_sha256(), Some(BOB));
  assert_eq!(view.dimensions(), Some("600x400"));
  assert_eq!(view.magnet(), Some("magnet:?xt=test"));
  assert_eq!(view.infohash(), Some("infohash"));
  assert_eq!(view.thumbnail(), Some("https://example.com/thumb.png"));
  assert_eq!(view.image(), Some("https://example.com/image.png"));
  assert_eq!(view.summary(), Some("Example summary"));
  assert_eq!(view.blurhash(), Some("abc"));
  assert!(FileMetadata::new(event(2, 1063, &[]), &store).is_err());
}

#[test]
fn torrent_cast_reads_metadata_composes_a_magnet_and_follows_comments_and_reactions() {
  let hash = "a".repeat(40);
  let file = event(
    1,
    2003,
    &[
      &["x", &hash],
      &["title", "Dune"],
      &["file", "movie.mkv", "100"],
      &["i", "tcat:video,movie"],
      &["i", "imdb:tt15239678"],
      &["i", "newznab:2000"],
      &["t", "video"],
    ],
  );
  let comment = comment(2, &file, &file);
  let reaction = event(3, 7, &[&["e", &file.id]]);
  let store = seeded(&[&file, &comment, &reaction]);
  let view = cast_event::<Torrent>(file.clone(), &store).unwrap();
  assert_eq!(view.info_hash(), Some(hash.as_str()));
  assert_eq!(view.title(), Some("Dune"));
  assert_eq!(
    view.files(),
    [h::TorrentFile {
      name: "movie.mkv".into(),
      size: Some(100)
    }]
  );
  assert_eq!(view.category_path(), Some("video,movie"));
  assert_eq!(view.category_path_parts(), ["video", "movie"]);
  assert_eq!(view.category(), Some(2000));
  assert_eq!(view.external_identifiers()[0].identifier, "imdb:tt15239678");
  assert_eq!(view.search_tags(), ["video"]);
  assert_eq!(
    view.magnet_link().unwrap(),
    format!("magnet:?xt=urn:btih:{hash}&dn=Dune")
  );
  assert!(view.trackers().is_empty());
  assert_eq!(snapshot(view.comments())[0].event, comment);
  assert_eq!(snapshot(view.reactions())[0].event, reaction);
  assert!(snapshot(view.zaps()).is_empty());
  let mut tracked = file;
  tracked
    .tags
    .extend(tags(&[&["tracker", "https://tracker.test"]]));
  assert_eq!(
    Torrent::new(tracked, &store).unwrap().trackers(),
    ["https://tracker.test"]
  );
  assert!(Torrent::new(event(4, 2003, &[&["x", "nope"]]), &store).is_err());
}

#[test]
fn live_stream_cast_connects_chat_participants_goal_and_playable_media() {
  let goal = event(1, 9041, &[&["amount", "100000"]]);
  let video = "https://a.example/video.mp4";
  let audio = "https://a.example/audio.mp3";
  let playlist = "https://a.example/all.m3u8";
  let mut stream = event(
    2,
    30311,
    &[
      &["d", "meet"],
      &["title", "Town hall"],
      &["summary", "Q&A"],
      &["image", "cover.png"],
      &["p", BOB, "", "Speaker"],
      &["p", CAROL, "", "Host"],
      &["status", "live"],
      &["goal", &goal.id],
      &["relays", "wss://live.test"],
      &["streaming", video],
      &["streaming", audio],
      &["streaming", playlist],
      &["recording", "https://a.example/rec"],
      &["starts", "1000"],
      &["ends", "1200"],
      &["current_participants", "21"],
      &["total_participants", "23"],
      &["t", "TownHall"],
    ],
  );
  stream.created_at = crate::helpers::unix_now();
  let address = format!("30311:{ALICE}:meet");
  let message = text(by(event(3, 1311, &[&["a", &address]]), BOB), "Hello");
  let reaction = event(4, 7, &[&["e", &message.id]]);
  let share = event(
    5,
    16,
    &[&["e", &stream.id], &["k", "30311"], &["a", &address]],
  );
  let store = seeded(&[&stream, &message, &reaction, &share]);
  let view = cast_event::<Stream>(stream, &store).unwrap();
  assert_eq!(view.title(), Some("Town hall"));
  assert_eq!(view.summary(), Some("Q&A"));
  assert_eq!(view.image(), Some("cover.png"));
  assert_eq!(view.status(), h::StreamStatus::Live);
  assert_eq!(view.host().unwrap().pubkey(), CAROL);
  let people = view.participants();
  assert_eq!(people[0].pubkey(), BOB);
  assert_eq!(people[1].pubkey(), CAROL);
  assert_eq!(view.streaming_urls(), [video, audio, playlist]);
  assert_eq!(view.streaming_audio(), [audio, playlist]);
  assert_eq!(view.streaming_videos(), [video, playlist]);
  assert_eq!(view.recording(), Some("https://a.example/rec"));
  assert_eq!(view.relays(), ["wss://live.test/"]);
  assert_eq!(view.start_time(), Some(1000));
  assert_eq!(view.end_time(), Some(1200));
  assert_eq!(view.viewers(), Some(21));
  assert_eq!(view.max_viewers(), Some(23));
  assert_eq!(view.hashtags(), ["TownHall"]);
  assert_eq!(view.goal_pointer().unwrap().id, goal.id);
  let current = probe(view.goal());
  assert_eq!(current.last(), None);
  store.add(goal.clone()).unwrap();
  assert_eq!(current.last(), Some(goal));
  assert!(snapshot(view.zaps()).is_empty());
  assert_eq!(snapshot(view.shares())[0].event, share);
  let chat = snapshot(view.chat());
  assert_eq!(chat.len(), 1);
  assert_eq!(chat[0].event, message);
  assert_eq!(chat[0].stream().unwrap().identifier, "meet");
  assert_eq!(snapshot(chat[0].stream_ref()), Some(view));
  assert_eq!(snapshot(chat[0].reactions()), [reaction]);
  assert!(snapshot(chat[0].zaps()).is_empty());
  let no_goal = Stream::new(event(6, 30311, &[]), &store).unwrap();
  assert_eq!(snapshot(no_goal.goal()), None);
}

#[test]
fn snippet_cast_preserves_tooling_fields_and_defaults_to_typescript_extension() {
  let store = seeded(&[]);
  let snippet = text(
    event(
      1,
      1337,
      &[
        &["l", "rust"],
        &["name", "hello"],
        &["description", "Greeting"],
        &["extension", "rs"],
        &["runtime", "native"],
        &["license", "MIT"],
        &["license", "Apache"],
        &["repo", "repo"],
        &["dep", "a"],
        &["dep", "b"],
      ],
    ),
    "fn main() {}",
  );
  let view = cast_event::<CodeSnippet>(snippet, &store).unwrap();
  assert_eq!(view.language(), Some("rust"));
  assert_eq!(view.name(), Some("hello"));
  assert_eq!(view.description(), Some("Greeting"));
  assert_eq!(view.extension(), "rs");
  assert_eq!(view.runtime(), Some("native"));
  assert_eq!(view.license(), ["MIT", "Apache"]);
  assert_eq!(view.repo(), Some("repo"));
  assert_eq!(view.dependencies(), ["a", "b"]);
  assert_eq!(
    CodeSnippet::new(text(event(2, 1337, &[]), "export {}"), &store)
      .unwrap()
      .extension(),
    "ts"
  );
}
