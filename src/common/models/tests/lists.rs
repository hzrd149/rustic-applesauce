use super::*;
use crate::{
  common::helpers::{BookmarkPointer, ReadListTags, UserStatusPointer},
  helpers::{ProfilePointer, lock_hidden_tags, set_hidden_tags_cache},
};

#[test]
fn calendar_waits_for_each_item_and_follows_replacements_in_pointer_order() {
  let first = event(1, 31922, &[&["d", "first"]]);
  let second = by(event(2, 31923, &[&["d", "second"]]), BOB);
  let link = format!("31922:{ALICE}:first");
  let calendar = event(
    3,
    31924,
    &[
      &["d", "calendar"],
      &["a", &format!("31923:{BOB}:second")],
      &["a", &link],
    ],
  );
  let store = seeded(&[&first, &calendar]);
  let events = probe(calendar_events_model(&store, &calendar));
  assert!(events.values().is_empty());
  store.add(second.clone()).unwrap();
  assert_eq!(events.last(), [second.clone(), first.clone()]);
  let replacement = event(4, 31922, &[&["d", "first"]]);
  store.add(replacement.clone()).unwrap();
  assert_eq!(events.last(), [second, replacement]);
  let rsvp = event(5, 31925, &[&["d", "answer"], &["a", &link]]);
  store.add(rsvp.clone()).unwrap();
  assert_eq!(snapshot(calendar_event_rsvps_model(&store, &first)), [rsvp]);
  let note = event(6, 1, &[]);
  assert!(
    probe(calendar_event_rsvps_model(&store, &note))
      .values()
      .is_empty()
  );
  assert!(
    probe(calendar_events_model(&store, &note))
      .values()
      .is_empty()
  );
}

#[test]
fn pins_bookmarks_and_blossom_servers_preserve_pointer_order_and_skip_malformed_tags() {
  let article = format!("30023:{BOB}:news");
  let pins = event(
    1,
    10001,
    &[
      &["e", CAROL, "wss://hint.test"],
      &["e", "bad"],
      &["p", BOB],
      &["e", BOB],
    ],
  );
  let bookmarks = event(
    2,
    10003,
    &[&["e", CAROL], &["a", &article], &["t", "ignored"]],
  );
  let servers = event(
    3,
    10063,
    &[&["server", "bad"], &["server", "https://media.test/path"]],
  );
  let store = seeded(&[&pins, &bookmarks, &servers]);
  let entries = snapshot(user_pinned_model(&store, ALICE)).unwrap();
  assert_eq!(entries.len(), 2);
  assert_eq!(entries[0].id, CAROL);
  assert_eq!(entries[0].relays, ["wss://hint.test/"]);
  assert_eq!(entries[1].id, BOB);
  let marks = snapshot(user_bookmark_model(&store, ALICE)).unwrap();
  assert_eq!(marks.len(), 2);
  assert!(matches!(&marks[0], BookmarkPointer::Event(p) if p.id == CAROL));
  assert!(matches!(&marks[1], BookmarkPointer::Address(p) if p.identifier == "news"));
  let user = ProfilePointer {
    pubkey: ALICE.into(),
    relays: vec!["wss://example.test/".into()],
  };
  let media = snapshot(store.blossom_servers(&user)).unwrap();
  assert_eq!(media.len(), 1);
  assert_eq!(media[0].as_str(), "https://media.test/");
  assert_eq!(
    snapshot(user_blossom_servers_model(&store, ALICE)),
    Some(media)
  );
  assert_eq!(snapshot(user_bookmark_model(&store, BOB)), None);
  assert_eq!(snapshot(user_pinned_model(&store, BOB)), None);
  assert_eq!(snapshot(store.blossom_servers(BOB)), None);
}

#[test]
fn private_mutes_and_bookmarks_follow_unlock_relock_and_removal() {
  let store = seeded(&[]);
  let all = probe(mute_model(&store, ProfilePointer::from(ALICE)));
  let hidden = probe(hidden_mute_model(&store, ALICE));
  let marks = probe(user_hidden_bookmark_model(&store, ALICE));
  assert_eq!(all.last(), None);
  assert_eq!(hidden.last(), None);
  assert_eq!(marks.last(), None);
  let mute = text(
    event(1, 10000, &[&["p", BOB], &["word", "spoiler"]]),
    "ciphertext",
  );
  store.add(mute.clone()).unwrap();
  let public = snapshot(public_mute_model(&store, ALICE)).unwrap();
  assert!(public.pubkeys.contains(BOB));
  assert_eq!(hidden.last(), Some(None));
  assert_eq!(marks.last(), Some(None));
  let mut cached = store.get_cached_event(&mute.id).unwrap();
  set_hidden_tags_cache(
    &mut cached,
    tags(&[&["p", CAROL], &["t", "rust"], &["e", BOB]]),
  )
  .unwrap();
  let combined = all.last().unwrap();
  assert!(combined.pubkeys.contains(CAROL));
  assert!(combined.pubkeys.contains(BOB));
  assert!(combined.threads.contains(BOB));
  assert!(combined.words.contains("spoiler"));
  assert!(combined.hashtags.contains("rust"));
  let private = hidden.last().unwrap().unwrap();
  assert!(!private.pubkeys.contains(BOB));
  assert!(private.pubkeys.contains(CAROL));
  assert_eq!(
    snapshot(public_mute_model(&store, ALICE)),
    Some(public.clone())
  );
  assert!(matches!(&marks.last().unwrap().unwrap()[0], BookmarkPointer::Event(e) if e.id == BOB));
  lock_hidden_tags(&mut cached);
  assert_eq!(all.last(), Some(public));
  assert_eq!(hidden.last(), Some(None));
  store.remove(&mute.id);
  assert_eq!(all.last(), None);
  assert_eq!(marks.last(), None);
}

#[test]
fn relay_models_distinguish_public_hidden_and_combined_list_updates() {
  let search = event(1, 10007, &[&["relay", "wss://search.test"]]);
  let blocked = event(2, 10006, &[&["relay", "wss://blocked.test"]]);
  let favorite = event(
    3,
    10012,
    &[
      &["relay", "wss://favorite.test"],
      &["a", &format!("30002:{ALICE}:news")],
    ],
  );
  let store = seeded(&[&search, &blocked, &favorite]);
  assert_eq!(
    snapshot(favorite_relays_model(&store, ALICE, ReadListTags::Public)).unwrap(),
    ["wss://favorite.test/"]
  );
  let sets = snapshot(favorite_relay_sets_model(&store, ALICE, ReadListTags::All)).unwrap();
  assert_eq!(sets[0].identifier, "news");
  assert_eq!(
    snapshot(favorite_relay_sets_model(
      &store,
      ALICE,
      ReadListTags::Public
    )),
    Some(sets)
  );
  assert_eq!(
    snapshot(blocked_relays_model(&store, ALICE, ReadListTags::Public)).unwrap(),
    ["wss://blocked.test/"]
  );
  let public = probe(search_relays_model(&store, ALICE, ReadListTags::Public));
  let hidden = probe(search_relays_model(&store, ALICE, ReadListTags::Hidden));
  let all = probe(search_relays_model(&store, ALICE, ReadListTags::All));
  assert_eq!(public.last().unwrap(), ["wss://search.test/"]);
  assert_eq!(hidden.last(), Some(vec![]));
  let mut cached = store.get_cached_event(&search.id).unwrap();
  set_hidden_tags_cache(&mut cached, tags(&[&["relay", "wss://private.test"]])).unwrap();
  assert_eq!(hidden.last().unwrap(), ["wss://private.test/"]);
  assert_eq!(
    all.last().unwrap(),
    ["wss://private.test/", "wss://search.test/"]
  );
  assert_eq!(public.values().len(), 1);
}

#[test]
fn user_status_models_track_links_and_suppress_cleared_categories() {
  let general = text(event(1, 30315, &[&["d", "general"]]), "Working");
  let cleared = event(2, 30315, &[&["d", "music"]]);
  let store = seeded(&[&general, &cleared]);
  let status = probe(user_status_model(&store, ALICE, None));
  let first = status.last().unwrap();
  assert_eq!(first.content, "Working");
  assert_eq!(first.event, general);
  assert_eq!(first.pointer, None);
  assert_eq!(
    snapshot(user_status_model(&store, ALICE, Some("music"))),
    None
  );
  assert_eq!(
    snapshot(user_statuses_model(&store, ALICE))
      .into_keys()
      .collect::<Vec<_>>(),
    ["general"]
  );
  let linked = text(
    event(
      3,
      30315,
      &[&["d", "general"], &["r", "https://nostr.world"]],
    ),
    "Sign up!",
  );
  store.add(linked).unwrap();
  assert_eq!(
    status.last().unwrap().pointer,
    Some(UserStatusPointer::Url("https://nostr.world".into()))
  );
  store
    .add(text(event(4, 30315, &[&["d", "music"]]), "Song"))
    .unwrap();
  assert_eq!(
    snapshot(user_statuses_model(&store, ALICE))
      .into_keys()
      .collect::<Vec<_>>(),
    ["music", "general"]
  );
  store.add(event(5, 30315, &[&["d", "general"]])).unwrap();
  assert_eq!(status.last(), None);
}
