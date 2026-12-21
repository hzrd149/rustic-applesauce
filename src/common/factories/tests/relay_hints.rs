use super::*;
use op::{badge_award, comment, live_stream, note, reaction, share, zap_split};

const EVENT_RELAY: &str = "wss://events.example.com";
const AUTHOR_RELAY: &str = "wss://authors.example.com";

async fn resolve(key: &str) -> Outcome<Option<String>> {
  tokio::task::yield_now().await;
  if key == "a".repeat(64) {
    Ok(Some(EVENT_RELAY.into()))
  } else if key == "b".repeat(64) {
    Ok(Some(AUTHOR_RELAY.into()))
  } else if key == "unknown" {
    Ok(None)
  } else {
    Err(FactoryError::Invalid("Relay lookup failed"))
  }
}

#[tokio::test]
async fn relay_callbacks_use_event_ids_for_threads_and_pubkeys_for_notifications() {
  let parent = event(1);
  let mut draft = EventTemplate::default();
  note::set_thread_parent_with(&mut draft, &parent, resolve)
    .await
    .unwrap();
  note::include_pubkey_notification_tags_with(&mut draft, &parent, resolve)
    .await
    .unwrap();
  assert_eq!(
    draft.tags,
    tags![
      ["e", parent.id, EVENT_RELAY, "root", parent.pubkey],
      ["e", parent.id, EVENT_RELAY, "reply", parent.pubkey],
      ["p", parent.pubkey, AUTHOR_RELAY]
    ]
  );
  let mut stream = event(30311);
  stream.tags = tags![["d", "show"]];
  live_stream::include_live_stream_tag_with(&mut draft, &stream, resolve)
    .await
    .unwrap();
  assert_eq!(
    draft.tags[3],
    [
      "a",
      &format!("30311:{}:show", stream.pubkey),
      EVENT_RELAY,
      "root"
    ]
  );

  let mut comment = EventTemplate::default();
  comment::set_parent_with(&mut comment, &(&parent).into(), resolve)
    .await
    .unwrap();
  assert_eq!(
    comment.tags[0],
    ["E", &parent.id, EVENT_RELAY, &parent.pubkey]
  );
  let mut light = EventPointer::from(&parent);
  light.id = "c".repeat(64);
  light.relays = vec!["wss://supplied.example.com".into()];
  comment::set_parent_with(&mut comment, &light.clone().into(), resolve)
    .await
    .unwrap();
  assert_eq!(
    comment.tags[6],
    ["E", &light.id, &light.relays[0], &parent.pubkey]
  );

  let original = draft.clone();
  let mut invalid = event(7);
  invalid.id = "failure".into();
  invalid.pubkey = "failure".into();
  assert!(matches!(
    note::set_thread_parent_with(&mut draft, &invalid, resolve).await,
    Err(FactoryError::Invalid(
      "Kind 1 replies require a kind 1 parent"
    ))
  ));
  assert!(matches!(
    live_stream::include_live_stream_tag_with(&mut draft, &invalid, resolve).await,
    Err(FactoryError::Invalid("Expected an addressable live stream"))
  ));
  invalid.kind = 1;
  assert!(
    note::set_thread_parent_with(&mut draft, &invalid, resolve)
      .await
      .is_err()
  );
  assert!(
    note::include_pubkey_notification_tags_with(&mut draft, &invalid, resolve)
      .await
      .is_err()
  );
  assert!(
    comment::set_parent_with(&mut draft, &(&invalid).into(), resolve)
      .await
      .is_err()
  );
  invalid.kind = 30311;
  assert!(
    live_stream::include_live_stream_tag_with(&mut draft, &invalid, resolve)
      .await
      .is_err()
  );
  assert_eq!(draft, original);
}

#[tokio::test]
async fn reposts_and_reactions_apply_both_resolved_relays_or_neither() {
  let mut draft = EventTemplate::default();
  let mut article = event(30023);
  article.tags = tags![["d", "blog"]];
  let coordinate = format!("30023:{}:blog", article.pubkey);
  share::set_share_tags_with(&mut draft, &article, resolve, resolve)
    .await
    .unwrap();
  assert_eq!(
    draft.tags,
    tags![
      ["e", article.id, EVENT_RELAY],
      ["a", coordinate, EVENT_RELAY],
      ["p", article.pubkey, AUTHOR_RELAY],
      ["k", 30023]
    ]
  );
  draft.tags.clear();
  reaction::set_reaction_parent_with(&mut draft, &(&article).into(), resolve, resolve)
    .await
    .unwrap();
  assert_eq!(
    draft.tags,
    tags![
      ["e", article.id, EVENT_RELAY],
      ["p", article.pubkey, AUTHOR_RELAY],
      ["a", coordinate, EVENT_RELAY],
      ["k", 30023]
    ]
  );

  draft.tags = tags![["untouched"]];
  article.pubkey = "failure".into();
  for id in ["a".repeat(64), "failure".into()] {
    article.id = id;
    assert!(
      share::set_share_tags_with(&mut draft, &article, resolve, resolve)
        .await
        .is_err()
    );
    assert!(
      reaction::set_reaction_parent_with(&mut draft, &(&article).into(), resolve, resolve)
        .await
        .is_err()
    );
    assert_eq!(draft.tags, tags![["untouched"]]);
  }
}

#[tokio::test]
async fn zap_callbacks_preserve_split_order_and_commit_only_after_every_lookup() {
  let mut draft = EventTemplate {
    tags: tags![["untouched"], ["zap", "original"]],
    ..Default::default()
  };
  let split = |key: &str| ZapSplit {
    pubkey: key.to_owned(),
    weight: 3,
    relay: None,
  };
  let key = "b".repeat(64);
  let mut options = ZapOptions::default();
  zap_split::set_zap_split_with(&mut draft, &options, resolve)
    .await
    .unwrap();
  assert_eq!(draft.tags, tags![["untouched"], ["zap", "original"]]);
  options.splits = Some(vec![split(&key), split("failure")]);
  assert!(
    zap_split::set_zap_split_with(&mut draft, &options, resolve)
      .await
      .is_err()
  );
  assert_eq!(draft.tags, tags![["untouched"], ["zap", "original"]]);
  options.splits = Some(vec![split(&key), split("unknown")]);
  zap_split::set_zap_split_with(&mut draft, &options, resolve)
    .await
    .unwrap();
  assert_eq!(
    draft.tags,
    tags![
      ["untouched"],
      ["zap", key, AUTHOR_RELAY, 3],
      ["zap", "unknown", "", 3]
    ]
  );
  zap_split::set_zap_split_tags_with(&mut draft, &[], resolve)
    .await
    .unwrap();
  assert_eq!(draft.tags, tags![["untouched"]]);
}

#[tokio::test]
async fn award_callbacks_prefer_supplied_relays_and_leave_badges_intact_on_failure() {
  let mut draft = EventTemplate {
    tags: tags![["a", "old"], ["p", "keep"]],
    ..Default::default()
  };
  let mut badge = address(30009, "badge");
  badge_award::set_badge_pointer_with(&mut draft, &badge.clone().into(), resolve)
    .await
    .unwrap();
  assert_eq!(
    draft.tags,
    tags![
      ["p", "keep"],
      ["a", format!("30009:{}:badge", badge.pubkey), AUTHOR_RELAY]
    ]
  );
  badge.pubkey = "c".repeat(64);
  assert!(
    badge_award::set_badge_pointer_with(&mut draft, &badge.clone().into(), resolve)
      .await
      .is_err()
  );
  assert!(
    badge_award::set_badge_pointer_with(&mut draft, &"invalid".into(), resolve)
      .await
      .is_err()
  );
  assert_eq!(draft.tags[1][2], AUTHOR_RELAY);

  badge.relays.push("wss://prefilled.example.com".into());
  badge_award::set_badge_pointer_with(&mut draft, &badge.clone().into(), resolve)
    .await
    .unwrap();
  assert_eq!(
    draft.tags,
    tags![
      ["p", "keep"],
      [
        "a",
        format!("30009:{}:badge", badge.pubkey),
        badge.relays[0]
      ]
    ]
  );
}
