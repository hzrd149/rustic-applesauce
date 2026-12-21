use super::*;
use crate::common::helpers::ProfileBadgeSlot;

#[tokio::test]
async fn badge_images_use_optional_dimension_forms_and_replace_thumbnails_by_url() {
  let badge = from_draft(
    BadgeFactory::create()
      .identifier("alpha")
      .name("Alpha")
      .description("Award")
      .image(
        "hero",
        ImageDimensions {
          width: Some(300),
          height: Some(150),
        },
      )
      .thumbnail("one", Default::default())
      .thumbnail(
        "two",
        ImageDimensions {
          width: None,
          height: Some(16),
        },
      )
      .thumbnail(
        "one",
        ImageDimensions {
          width: Some(32),
          height: None,
        },
      )
      .await
      .unwrap(),
  );
  assert_eq!(badge.kind, 30009);
  assert_eq!(
    badge.tags,
    tags![
      ["d", "alpha"],
      ["name", "Alpha"],
      ["description", "Award"],
      ["image", "hero", "300x150"],
      ["thumb", "one", "32"],
      ["thumb", "two", "x16"]
    ]
  );
  let edited = BadgeFactory::modify(&badge)
    .unwrap()
    .name(None)
    .description(None)
    .clear_image()
    .remove_thumbnail("one");
  assert_eq!(
    edited.clone().await.unwrap().tags,
    tags![["d", "alpha"], ["thumb", "two", "x16"]]
  );
  assert_eq!(
    edited.clear_thumbnails().await.unwrap().tags,
    tags![["d", "alpha"]]
  );
  assert!(BadgeFactory::modify(&event(8)).is_err());
}

#[tokio::test]
async fn badge_awards_replace_pointers_and_order_recipients() {
  let (first, second) = ("c".repeat(64), "d".repeat(64));
  let beta = address(30009, "beta");
  let mut recipient = ProfilePointer::from(first.clone());
  recipient.relays.push("wss://hint.example/".into());
  let award = from_draft(
    BadgeAwardFactory::create()
      .badge(address(30009, "alpha"), None)
      .badge(beta.clone(), Some("wss://badge.example/".into()))
      .recipients(vec![first.clone().into(), second.clone().into()])
      .add_recipient(recipient, Some("wss://other.example/".into()))
      .await
      .unwrap(),
  );
  assert_eq!(award.kind, 8);
  assert_eq!(
    award.tags,
    tags![
      [
        "a",
        format!("30009:{}:beta", beta.pubkey),
        "wss://badge.example/"
      ],
      ["p", second],
      ["p", first, "wss://hint.example/"]
    ]
  );
  let changed = BadgeAwardFactory::modify(&award)
    .unwrap()
    .remove_recipient(first)
    .clear_badge();
  assert_eq!(changed.clone().await.unwrap().tags, tags![["p", second]]);
  assert!(changed.clear_recipients().await.unwrap().tags.is_empty());
  assert!(BadgeAwardFactory::modify(&event(30009)).is_err());
  assert!(
    BadgeAwardFactory::create()
      .badge("bad", None)
      .await
      .is_err()
  );
}

fn slot(id: &str, ch: &str) -> ProfileBadgeSlotInput {
  ProfileBadgeSlot {
    badge: address(30009, id),
    award: EventPointer::from(ch.repeat(64)),
  }
  .into()
}

#[tokio::test]
async fn profile_badges_keep_adjacent_awards_in_slot_order() {
  let (a, b, c) = (slot("a", "a"), slot("b", "b"), slot("c", "c"));
  let factory = ProfileBadgesFactory::create()
    .slots(vec![a.clone()])
    .add_slot(b.clone());
  let initial = from_draft(factory.clone().await.unwrap());
  let coord = |id: &str| format!("30009:{}:{id}", initial.pubkey);
  assert_eq!(initial.kind, 10008);
  assert_eq!(
    initial.tags,
    tags![
      ["a", coord("a")],
      ["e", "a".repeat(64)],
      ["a", coord("b")],
      ["e", "b".repeat(64)]
    ]
  );
  let edited = ProfileBadgesFactory::modify(&initial)
    .unwrap()
    .remove_by_badge(coord("a"))
    .remove_by_award("b".repeat(64))
    .await
    .unwrap();
  assert!(edited.tags.is_empty());
  let changed = factory.clone().add_slot(slot("a", "d")).await.unwrap();
  assert_eq!(
    changed.tags,
    tags![
      ["a", coord("b")],
      ["e", "b".repeat(64)],
      ["a", coord("a")],
      ["e", "d".repeat(64)]
    ]
  );
  let reordered = ProfileBadgesFactory::create()
    .append_slot(c.clone())
    .prepend_slot(a.clone())
    .insert_slot(1, b.clone())
    .insert_slot(100, slot("d", "d"))
    .set_slot(2, slot("x", "e"))
    .await
    .unwrap();
  assert_eq!(reordered.tags[..4], initial.tags);
  assert_eq!(
    reordered.tags[4..],
    tags![
      ["a", coord("x")],
      ["e", "e".repeat(64)],
      ["a", coord("d")],
      ["e", "d".repeat(64)]
    ]
  );
  assert!(factory.clone().set_slot(2, a).await.is_err());
  assert!(factory.set_slot(-1, b).await.is_err());
  let mut legacy = event(30008);
  legacy.tags = tags![
    ["d", "profile_badges"],
    ["a", "no"],
    ["e", "invalid"],
    ["a", coord("a")],
    ["e"],
    ["a", "orphan"],
    ["t", "unrelated"]
  ];
  let kept = ProfileBadgesFactory::modify(&legacy)
    .unwrap()
    .insert_slot(-1, c)
    .remove_by_award("c".repeat(64))
    .await
    .unwrap();
  assert_eq!(kept.kind, 30008);
  assert_eq!(kept.tags, legacy.tags);
  let cleared = ProfileBadgesFactory::modify(&legacy)
    .unwrap()
    .clear_slots()
    .await
    .unwrap();
  assert_eq!(
    cleared.tags,
    tags![["d", "profile_badges"], ["a", "orphan"], ["t", "unrelated"]]
  );
  assert!(ProfileBadgesFactory::modify(&event(1)).is_err());
}

#[tokio::test]
async fn profile_badges_normalize_valid_events_and_reject_invalid_bindings() {
  let badge = from_draft(BadgeFactory::create().identifier("gold").await.unwrap());
  let award = from_draft(
    BadgeAwardFactory::create()
      .badge(&badge, None)
      .add_recipient("d".repeat(64), None)
      .await
      .unwrap(),
  );
  let current = ProfileBadgeSlotInput {
    badge: (&badge).into(),
    award: (&award).into(),
  };
  let draft = ProfileBadgesFactory::create()
    .slots(vec![current])
    .await
    .unwrap();
  assert_eq!(
    draft.tags,
    tags![
      ["a", format!("30009:{}:gold", badge.pubkey)],
      ["e", award.id]
    ]
  );
  let fresh = ProfileBadgesFactory::create;
  assert!(fresh().remove_by_badge(&award).await.is_err());
  assert!(fresh().remove_by_award(&badge).await.is_err());
  assert!(fresh().remove_by_award("bad").await.is_err());
  assert!(
    fresh()
      .add_slot(ProfileBadgeSlotInput {
        badge: "bad".into(),
        award: (&award).into()
      })
      .await
      .is_err()
  );
}

#[tokio::test]
async fn malformed_award_never_partially_replaces_a_profile_slot() {
  let bad = ProfileBadgeSlotInput {
    badge: address(30009, "badge").into(),
    award: "invalid".into(),
  };
  let mut draft = ProfileBadgesFactory::create()
    .add_slot(slot("a", "a"))
    .await
    .unwrap();
  let existing = draft.tags.clone();
  use op::profile_badges as profile;
  assert!(profile::set_slots(&mut draft, &[slot("b", "b"), bad.clone()]).is_err());
  assert!(profile::insert_slot(&mut draft, 0, &bad).is_err());
  assert!(profile::append_slot(&mut draft, &bad).is_err());
  assert!(profile::set_slot(&mut draft, 0, &bad).is_err());
  assert_eq!(draft.tags, existing);
}
