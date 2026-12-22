use super::*;
use crate::helpers::{
  get_address_pointer_for_event, get_replaceable_address, get_replaceable_identifier,
};

fn info() -> ListMetadata {
  ListMetadata {
    title: Some("new title".into()),
    description: Some("about".into()),
    image: Some("https://media.test/cover".into()),
  }
}

#[tokio::test(start_paused = true)]
async fn follow_sets_add_and_remove_private_and_public_users_by_id_or_event() {
  let runner = runner();
  let bob = PrivateKeySigner::new().public_key();
  let alice = PrivateKeySigner::new().public_key();
  let carol = PrivateKeySigner::new().public_key();
  assert_eq!(
    collect(&runner, update_follow_set_information("missing", info())).await,
    Err(ActionError::Invalid("Follow set not found"))
  );
  let created = one(
    &runner,
    create_follow_set(
      "friends",
      SetOptions {
        public: vec![bob.clone().into()],
        hidden: vec![alice.clone().into()],
        ..Default::default()
      },
    ),
  )
  .await;
  let id = get_replaceable_identifier(&created);
  assert_eq!(created.kind, 30000);
  assert!(!id.is_empty());
  assert!(has(&created, "title", "friends"));
  assert!(has(&created, "p", &bob));
  assert_eq!(private_tags(&runner, &created), [["p", &alice]]);
  let public = one(&runner, add_user_to_follow_set(carol.clone(), id, false)).await;
  assert!(has(&public, "p", &carol));
  assert!(has(&public, "d", id));
  let private = one(&runner, add_user_to_follow_set(bob.clone(), &created, true)).await;
  assert_eq!(
    private_tags(&runner, &private),
    [["p", &alice], ["p", &bob]]
  );
  let removed = one(
    &runner,
    remove_user_from_follow_set(bob.clone(), id.to_owned(), false),
  )
  .await;
  assert!(!has(&removed, "p", &bob));
  assert!(has(&removed, "p", &carol));
  let removed = one(&runner, remove_user_from_follow_set(bob, &removed, true)).await;
  assert_eq!(private_tags(&runner, &removed), [["p", &alice]]);
  let updated = one(&runner, update_follow_set_information(id, info())).await;
  assert!(has(&updated, "title", "new title"));
  assert!(has(&updated, "description", "about"));
  assert!(has(&updated, "image", "https://media.test/cover"));
  assert!(has(&updated, "p", &carol));
}

#[tokio::test(start_paused = true)]
async fn relay_sets_keep_existing_metadata_on_partial_edits_and_clear_omitted_list_fields() {
  let runner = runner();
  let first = "wss://first.test/";
  let second = "wss://second.test/";
  let hidden = "wss://hidden.test/";
  assert_eq!(
    collect(&runner, update_relay_set_information("missing", info())).await,
    Err(ActionError::Invalid("Relay set not found"))
  );
  let initial = one(
    &runner,
    create_relay_set(
      "relays",
      SetOptions {
        description: Some("old".into()),
        image: Some("icon".into()),
        public: vec![first.into()],
        hidden: vec![hidden.into()],
      },
    ),
  )
  .await;
  let id = get_replaceable_identifier(&initial);
  let pointer = get_address_pointer_for_event(&initial, vec![]).unwrap();
  assert_eq!(initial.kind, 30002);
  assert!(has(&initial, "relay", first));
  assert!(has(&initial, "title", "relays"));
  assert_eq!(private_tags(&runner, &initial), [["relay", hidden]]);
  let added = one(&runner, add_relay_to_relay_set(second, &initial, false)).await;
  assert!(has(&added, "relay", second));
  let removed = one(&runner, remove_relay_from_relay_set(first, id, false)).await;
  assert!(!has(&removed, "relay", first));
  let updated = one(
    &runner,
    update_relay_set_information(
      id,
      ListMetadata {
        title: Some("new".into()),
        ..Default::default()
      },
    ),
  )
  .await;
  assert!(has(&updated, "title", "new"));
  assert!(has(&updated, "image", "icon"));
  assert!(has(&updated, "description", "old"));
  let (replaced, relays) = routed(
    &runner,
    set_list_metadata(
      pointer,
      ListMetadata {
        title: Some("only".into()),
        ..Default::default()
      },
    ),
  )
  .await;
  assert_eq!(relays, None);
  assert!(has(&replaced, "title", "only"));
  assert!(!has(&replaced, "description", "old"));
  assert!(!has(&replaced, "image", "icon"));
  let cleared = one(
    &runner,
    set_list_metadata(&replaced, ListMetadata::default()),
  )
  .await;
  assert!(!has(&cleared, "title", "only"));
  assert!(has(&cleared, "relay", second));
  assert_eq!(private_tags(&runner, &cleared), [["relay", hidden]]);
  assert_eq!(
    collect(
      &runner,
      set_list_metadata(address(30002, "missing"), info())
    )
    .await,
    Err(ActionError::Invalid("Can't find list"))
  );
}

#[tokio::test(start_paused = true)]
async fn bookmarks_distinguish_the_default_list_from_sets_and_reject_other_kinds() {
  let runner = runner();
  let first = signed(&runner, 1, vec![], "one").await;
  let second = signed(&runner, 1, vec![], "two").await;
  let third = signed(&runner, 1, vec![], "three").await;
  let outbox = "wss://relay.example.com/";
  one(&runner, create_mailboxes(vec![], vec![outbox.into()])).await;
  let (list, relays) = routed(&runner, create_bookmark_list(vec![first.clone()])).await;
  assert_eq!(list.kind, 10003);
  assert_eq!(list.tags, [["e", &first.id]]);
  assert_eq!(relays, Some(vec![outbox.into()]));
  assert_eq!(
    collect(&runner, create_bookmark_list(vec![])).await,
    Err(ActionError::Invalid("Bookmark list already exists"))
  );
  let added = one(&runner, bookmark_event(&second, None, false)).await;
  assert!(has(&added, "e", &second.id));
  let removed = one(
    &runner,
    unbookmark_event(&first, Some((&list).into()), false),
  )
  .await;
  assert_eq!(removed.tags, [["e", &second.id]]);
  let (set, relays) = routed(
    &runner,
    create_bookmark_set(
      "reading",
      "description",
      SetOptions {
        image: Some("icon".into()),
        public: vec![first.clone()],
        hidden: vec![second.clone()],
        ..Default::default()
      },
    ),
  )
  .await;
  assert_eq!(set.kind, 30003);
  assert_eq!(relays, Some(vec![outbox.into()]));
  assert!(has(&set, "title", "reading"));
  assert!(has(&set, "description", "description"));
  assert!(has(&set, "image", "icon"));
  assert!(has(&set, "e", &first.id));
  assert_eq!(private_tags(&runner, &set), [["e", &second.id]]);
  let id = get_replaceable_identifier(&set);
  let added = one(&runner, bookmark_event(&third, Some(id.into()), false)).await;
  assert!(has(&added, "e", &third.id));
  assert!(has(&added, "e", &first.id));
  let added = one(&runner, bookmark_event(&third, Some((&set).into()), true)).await;
  assert_eq!(
    private_tags(&runner, &added),
    [["e", &second.id], ["e", &third.id]]
  );
  let removed = one(&runner, unbookmark_event(&third, Some(id.into()), true)).await;
  assert_eq!(private_tags(&runner, &removed), [["e", &second.id]]);
  let wrong = collect(
    &runner,
    bookmark_event(&first, Some((&second).into()), false),
  )
  .await
  .unwrap_err();
  assert_eq!(
    wrong.to_string(),
    "Event kind 1 is not a bookmark list or bookmark set"
  );
  let another = super::runner();
  let list = one(&another, bookmark_event(&first, None, false)).await;
  assert_eq!(list.kind, 10003);
  assert_eq!(list.tags, [["e", &first.id]]);
  let set = one(
    &another,
    bookmark_event(&second, Some("missing".into()), false),
  )
  .await;
  assert_eq!(set.kind, 30003);
  assert!(has(&set, "e", &second.id));
}

#[tokio::test(start_paused = true)]
async fn mute_actions_scope_users_threads_and_case_folded_terms_independently() {
  let runner = runner();
  let note = signed(&runner, 1, vec![], "hello").await;
  let user = one(&runner, mute_user(note.pubkey.clone(), false)).await;
  assert_eq!(user.kind, 10000);
  assert!(has(&user, "p", &note.pubkey));
  let thread = one(&runner, mute_thread(&note, false)).await;
  assert!(has(&thread, "e", &note.id));
  let word = one(&runner, mute_word("Shout", true)).await;
  assert_eq!(private_tags(&runner, &word), [["word", "shout"]]);
  let hashtag = one(&runner, mute_hashtag("Sports", false)).await;
  assert!(has(&hashtag, "t", "sports"));
  let user = one(&runner, unmute_user(note.pubkey.clone(), false)).await;
  assert!(!has(&user, "p", &note.pubkey));
  let thread = one(&runner, unmute_thread(note.id.clone(), false)).await;
  assert!(!has(&thread, "e", &note.id));
  let word = one(&runner, unmute_word("SHOUT", true)).await;
  assert!(private_tags(&runner, &word).is_empty());
  assert!(has(&word, "t", "sports"));
  let hashtag = one(&runner, unmute_hashtag("SPORTS", false)).await;
  assert!(hashtag.tags.is_empty());
}

#[tokio::test(start_paused = true)]
async fn pins_accept_only_notes_and_articles_and_use_the_correct_reference_kind() {
  let runner = runner();
  let note = signed(&runner, 1, vec![], "hello").await;
  let article = signed(
    &runner,
    30023,
    vec![vec!["d".into(), "essay".into()]],
    "essay",
  )
  .await;
  let other = signed(&runner, 7, vec![], "+").await;
  assert_eq!(ALLOWED_PIN_KINDS, [1, 30023]);
  assert_eq!(
    collect(&runner, pin_note(&other)).await,
    Err(ActionError::InvalidPinKind(7))
  );
  let pins = one(&runner, pin_note(&note)).await;
  assert_eq!(pins.kind, 10001);
  assert!(has(&pins, "e", &note.id));
  let pins = one(&runner, pin_note(&article)).await;
  assert!(has(&pins, "a", &get_replaceable_address(&article).unwrap()));
  let pins = one(&runner, unpin_note(&note)).await;
  assert!(!has(&pins, "e", &note.id));
  assert!(one(&runner, unpin_note(&article)).await.tags.is_empty());
}

#[tokio::test(start_paused = true)]
async fn calendars_resolve_events_or_addresses_and_validate_calendar_event_kinds() {
  let runner = runner();
  let day = address(31922, "day");
  let talk = signed(&runner, 31923, vec![vec!["d".into(), "talk".into()]], "").await;
  let day_id = crate::helpers::get_replaceable_address_from_pointer(&day);
  let talk_id = get_replaceable_address(&talk).unwrap();
  let calendar = one(&runner, create_calendar("events", vec![day.clone().into()])).await;
  assert_eq!(calendar.kind, 31924);
  assert!(has(&calendar, "title", "events"));
  assert!(has(&calendar, "a", &day_id));
  let pointer = get_address_pointer_for_event(&calendar, vec![]).unwrap();
  let added = one(&runner, add_event_to_calendar(pointer, &talk)).await;
  assert!(has(&added, "a", &talk_id));
  let removed = one(&runner, remove_event_from_calendar(&added, day.clone())).await;
  assert!(!has(&removed, "a", &day_id));
  assert!(has(&removed, "a", &talk_id));
  assert_eq!(
    collect(
      &runner,
      add_event_to_calendar(&removed, address(30023, "invalid"))
    )
    .await,
    Err(ActionError::Invalid("Event is not a calendar event"))
  );
  assert_eq!(
    collect(
      &runner,
      remove_event_from_calendar(address(31924, "missing"), day)
    )
    .await,
    Err(ActionError::Invalid("Calendar event not found"))
  );
}

#[tokio::test(start_paused = true)]
async fn newly_named_empty_sets_have_no_private_data_or_optional_artwork() {
  let runner = runner();
  for (kind, action) in [
    (30000, create_follow_set("empty", Default::default())),
    (30002, create_relay_set("empty", Default::default())),
    (30003, create_bookmark_set("empty", "", Default::default())),
  ] {
    let event = one(&runner, action).await;
    assert_eq!(event.kind, kind);
    assert!(has(&event, "title", "empty"));
    assert!(event.content.is_empty());
    assert!(!event.tags.iter().any(|tag| tag[0] == "image"));
  }
}

#[tokio::test(start_paused = true)]
async fn calendar_edits_reject_invalid_addresses_and_non_calendar_targets() {
  let runner = runner();
  let note = signed(&runner, 1, vec![], "note").await;
  for action in [
    add_event_to_calendar(&note, "invalid"),
    add_event_to_calendar(&note, address(31922, "day")),
  ] {
    assert!(matches!(
      collect(&runner, action).await,
      Err(ActionError::Factory(_))
    ));
  }
}
