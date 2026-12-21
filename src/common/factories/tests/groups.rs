use super::*;
use op::group;

fn room() -> GroupPointer {
  GroupPointer {
    id: "room".into(),
    relay: "groups.example".into(),
    name: None,
  }
}

#[tokio::test]
async fn group_chat_and_thread_builders_retain_the_relay_and_parent() {
  let first = GroupMessageFactory::create(room(), "intro").await.unwrap();
  assert_eq!(first.kind, 9);
  assert_eq!(first.tags, tags![["h", "room", "wss://groups.example/"]]);
  let parent = from_draft(first);
  let reply = GroupMessageFactory::reply(room(), &parent, "reply")
    .previous(vec![parent.clone()])
    .await
    .unwrap();
  assert_eq!(
    reply.tags,
    tags![
      ["h", "room", "wss://groups.example/"],
      ["e", parent.id],
      ["previous", "aaaaaaaa"]
    ]
  );
  let thread = GroupThreadFactory::create(room(), "ideas", "body")
    .add_hashtag("Fun")
    .hashtags(vec!["today".into()])
    .await
    .unwrap();
  assert_eq!(thread.kind, 11);
  assert_eq!(
    thread.tags,
    tags![
      ["h", "room", "wss://groups.example/"],
      ["title", "ideas"],
      ["t", "fun"],
      ["t", "today"]
    ]
  );
  let mut draft = EventTemplate::default();
  let events = (0..60)
    .map(|i| Event {
      id: format!("{i:08}abcdefgh"),
      created_at: i,
      ..event(9)
    })
    .collect::<Vec<_>>();
  group::add_previous_refs(&mut draft, &events, 100);
  assert_eq!(draft.tags.len(), 50);
  assert!(
    draft
      .tags
      .iter()
      .all(|t| t[1].len() == 8 && t[1].parse::<u64>().unwrap() >= 10)
  );
}

#[tokio::test]
async fn group_membership_management_and_invites_emit_distinct_kinds() {
  let joined = GroupJoinRequestFactory::create(room(), Some("hi"), Some("inv"))
    .await
    .unwrap();
  assert_eq!(joined.kind, 9021);
  assert_eq!(
    joined.tags,
    tags![["h", "room", "wss://groups.example/"], ["code", "inv"]]
  );
  assert_eq!(joined.content, "hi");
  let left = GroupLeaveRequestFactory::create(room(), None)
    .reason("bye")
    .await
    .unwrap();
  assert_eq!(left.kind, 9022);
  assert_eq!(left.content, "bye");
  let add = PutUserFactory::create(room(), "alice", vec!["admin".into()])
    .reason("promotion")
    .previous(vec![])
    .await
    .unwrap();
  assert_eq!(add.kind, 9000);
  assert_eq!(add.tags[1], ["p", "alice", "admin"]);
  let remove = RemoveUserFactory::create(room(), "bob")
    .previous(vec![])
    .reason("reason")
    .await
    .unwrap();
  assert_eq!(remove.kind, 9001);
  assert_eq!(remove.tags[1], ["p", "bob"]);
  let metadata = GroupMetadata {
    name: Some("Friends".into()),
    about: Some("People".into()),
    is_private: true,
    is_closed: true,
    ..Default::default()
  };
  assert!(
    CreateGroupFactory::create("room", metadata.clone())
      .await
      .is_err()
  );
  let created = CreateGroupFactory::create_at(room(), metadata.clone())
    .await
    .unwrap();
  assert_eq!(created.kind, 9007);
  assert_eq!(
    created.tags,
    tags![
      ["h", "room", "wss://groups.example/"],
      ["name", "Friends"],
      ["about", "People"],
      ["private"],
      ["closed"]
    ]
  );
  let edited = EditGroupMetadataFactory::create(room(), metadata)
    .previous(vec![])
    .await
    .unwrap();
  assert_eq!(edited.kind, 9002);
  assert_eq!(edited.tags[1..], created.tags[1..]);
  let delete_event = DeleteGroupEventFactory::create(room(), "evt")
    .previous(vec![])
    .await
    .unwrap();
  assert_eq!(delete_event.kind, 9005);
  assert_eq!(delete_event.tags[1], ["e", "evt"]);
  let deleted = DeleteGroupFactory::create(room())
    .previous(vec![])
    .await
    .unwrap();
  assert_eq!(deleted.kind, 9008);
  assert_eq!(
    CreateGroupInviteFactory::create(room()).await.unwrap().kind,
    9009
  );
  assert!(
    GroupJoinRequestFactory::create(room(), None, None)
      .await
      .unwrap()
      .tags
      .len()
      == 1
  );
}

#[test]
fn group_tag_compatibility_and_safe_removal_are_distinct() {
  let mut draft = EventTemplate {
    tags: tags![["unrelated", "keep"]],
    ..Default::default()
  };
  let mut group = room();
  group.name = Some(String::new());
  group::add_group_tag(&mut draft, &group).unwrap();
  assert_eq!(draft.tags[1], ["group", "room", "wss://groups.example/"]);
  group.relay = "wss://groups.example/".into();
  group.name = Some("room name".into());
  group::add_group_tag(&mut draft, &group).unwrap();
  assert_eq!(
    draft.tags,
    tags![
      ["unrelated", "keep"],
      ["group", "room", "wss://groups.example/", "room name"]
    ]
  );
  let mut original = draft.clone();
  group::remove_group_tag(&mut original, &group);
  assert_eq!(
    original.tags,
    tags![["group", "room", "wss://groups.example/", "room name"]]
  );
  group::remove_group_reference(&mut draft, &room()).unwrap();
  assert_eq!(draft.tags, tags![["unrelated", "keep"]]);
  group.relay = "wss://[".into();
  assert!(group::add_group_tag(&mut draft, &group).is_err());
  assert!(group::remove_group_reference(&mut draft, &group).is_err());
  assert!(group::set_group_pointer(&mut draft, &group).is_err());
  draft.tags.push(op::pair("h", "previous"));
  group::set_group_pointer(&mut draft, &room()).unwrap();
  assert_eq!(
    draft.tags,
    tags![
      ["unrelated", "keep"],
      ["h", "room", "wss://groups.example/"]
    ]
  );
}

#[test]
fn invalid_group_join_does_not_add_an_invite_code() {
  let mut draft = blank_event_template(9021);
  let bad = GroupPointer {
    relay: "://".into(),
    ..room()
  };
  assert!(group::set_join_request_tags(&mut draft, &bad, Some("secret")).is_err());
  assert!(draft.tags.is_empty());
}
