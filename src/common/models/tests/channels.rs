use super::*;

#[test]
fn channel_metadata_accepts_only_newer_changes_by_the_creator() {
  let channel = text(
    event(10, 40, &[]),
    r#"{"name":"Rust","about":"news","picture":"1"}"#,
  );
  let store = seeded(&[&channel]);
  let history = probe(channel_metadata_model(&store, &channel));
  assert_eq!(history.last().unwrap().name, "Rust");
  let metadata = |n, user, json: &str| by(text(event(n, 41, &[&["e", &channel.id]]), json), user);
  store.add(metadata(11, BOB, "{}")).unwrap();
  store.add(metadata(9, ALICE, "bad")).unwrap();
  assert_eq!(history.last().unwrap().picture, "1");
  store.add(metadata(12, ALICE, "bad")).unwrap();
  assert_eq!(history.last(), None);
  store
    .add(metadata(
      13,
      ALICE,
      r#"{"name":"New","about":"updates","picture":"2","relays":["wss://test"]}"#,
    ))
    .unwrap();
  let changed = history.last().unwrap();
  assert_eq!(changed.name, "New");
  assert_eq!(changed.relays, ["wss://test"]);
  assert_eq!(
    snapshot(channel_metadata_model(&store, &channel)),
    Some(changed)
  );
}

#[test]
fn channel_moderation_accumulates_authorized_reasons_and_ignores_other_channels() {
  let channel = event(1, 40, &[]);
  let message = by(event(2, 42, &[&["e", &channel.id]]), BOB);
  let unrelated = event(3, 42, &[&["e", CAROL]]);
  let store = seeded(&[&channel, &message, &unrelated]);
  assert_eq!(
    snapshot(channel_messages_model(&store, &channel)),
    std::slice::from_ref(&message)
  );
  let hidden = probe(channel_hidden_model(&store, &channel, &[BOB.into()]));
  let muted = probe(channel_muted_model(&store, &channel, &[BOB.into()]));
  assert!(hidden.values().is_empty());
  assert!(muted.values().is_empty());
  let hide = text(
    event(
      4,
      43,
      &[
        &["e", &channel.id],
        &["e", &message.id],
        &["e", ""],
        &["e"],
        &["p", BOB],
      ],
    ),
    r#"{"reason":"spam"}"#,
  );
  store.add(hide).unwrap();
  assert_eq!(hidden.last()[&message.id], "spam");
  assert_eq!(hidden.last().len(), 2);
  store
    .add(by(event(5, 44, &[&["e", &channel.id], &["p", BOB]]), CAROL))
    .unwrap();
  assert!(muted.values().is_empty());
  store
    .add(by(
      text(
        event(6, 44, &[&["e", &channel.id], &["p", CAROL]]),
        "not json",
      ),
      BOB,
    ))
    .unwrap();
  assert_eq!(muted.last()[CAROL], "");
  store
    .add(text(
      event(7, 44, &[&["e", &channel.id], &["p", ALICE]]),
      r#"{"reason":"pause"}"#,
    ))
    .unwrap();
  assert_eq!(muted.last().len(), 2);
  assert_eq!(muted.last()[ALICE], "pause");
  assert_eq!(muted.last().into_keys().collect::<Vec<_>>(), [CAROL, ALICE]);
}
