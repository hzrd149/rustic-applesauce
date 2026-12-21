use super::*;

#[test]
fn profile_badge_slots_preserve_missing_halves_follow_updates_and_choose_newest_list_version() {
  let coordinate = format!("30009:{ALICE}:rust");
  let badge = event(
    2,
    30009,
    &[
      &["d", "rust"],
      &["name", "Contributor"],
      &["description", "Rust contribution"],
      &["image", "https://badge.test/big", "512x512"],
      &["thumb", "https://badge.test/small", "64x64"],
    ],
  );
  let award = event(3, 8, &[&["a", &coordinate], &["p", BOB], &["p", CAROL]]);
  let legacy = by(
    event(
      1,
      30008,
      &[
        &["d", "profile_badges"],
        &["a", &coordinate],
        &["e", &award.id],
        &["a", &format!("30009:{CAROL}:go")],
        &["e", CAROL],
      ],
    ),
    BOB,
  );
  let store = seeded(&[&legacy]);
  let user = cast_user(BOB, &store).unwrap();
  let selected = probe(user.profile_badges());
  let profile = selected.last().unwrap();
  assert_eq!(profile.event, legacy);
  assert_eq!(profile.count(), 2);
  assert_eq!(profile.slots()[0].award.id, award.id);
  assert_eq!(profile.slots()[0].badge.identifier, "rust");
  assert!(profile.slot(2).is_none());
  let first = probe(profile.slot(0).unwrap());
  let all = probe(profile.badges());
  let received = probe(user.badge_awards());
  assert_eq!(first.last(), ProfileBadgesSlot::default());
  assert_eq!(all.last(), vec![ProfileBadgesSlot::default(); 2]);
  assert!(received.last().is_empty());
  store.add(award.clone()).unwrap();
  let award = cast_event::<BadgeAward>(award, &store).unwrap();
  assert_eq!(received.last(), std::slice::from_ref(&award));
  assert_eq!(first.last().award, Some(award.clone()));
  assert_eq!(first.last().badge, None);
  assert_eq!(award.issuer().unwrap().pubkey(), ALICE);
  assert_eq!(award.recipients()[0], user);
  assert_eq!(award.recipients()[1].pubkey(), CAROL);
  let linked = probe(award.badge());
  assert_eq!(linked.last(), None);
  store.add(badge.clone()).unwrap();
  let badge = cast_event::<Badge>(badge, &store).unwrap();
  assert_eq!(badge.identifier(), "rust");
  assert_eq!(badge.name(), Some("Contributor"));
  assert_eq!(badge.description(), Some("Rust contribution"));
  assert_eq!(badge.image().unwrap().width, Some(512));
  assert_eq!(badge.thumbnails()[0].height, Some(64));
  assert_eq!(award.pointer(), Some(badge.pointer()));
  assert_eq!(linked.last(), Some(badge.clone()));
  assert_eq!(snapshot(badge.awards()), [award]);
  assert_eq!(first.last().badge, Some(badge));
  assert_eq!(all.last(), [first.last(), ProfileBadgesSlot::default()]);
  let replacement = event(4, 30009, &[&["d", "rust"], &["name", "Maintainer"]]);
  store.add(replacement).unwrap();
  assert_eq!(first.last().badge.unwrap().name(), Some("Maintainer"));
  let modern = by(event(5, 10008, &[]), BOB);
  store.add(modern.clone()).unwrap();
  assert_eq!(selected.last().unwrap().event, modern);
  assert_eq!(selected.last().unwrap().count(), 0);
  assert!(store.remove(&modern.id));
  assert_eq!(selected.last(), Some(profile));
}
