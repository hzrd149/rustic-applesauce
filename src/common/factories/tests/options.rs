use super::*;
use crate::factory::MetaTagOptions;

fn options() -> TextEventOptions {
  TextEventOptions {
    text: TextContentOptions {
      emojis: vec![emoji()],
      content_warning: Some("spoiler".into()),
    },
    meta: MetaTagOptions {
      alt: Some("alternative".into()),
      ..Default::default()
    },
  }
}

#[tokio::test]
async fn text_options_apply_during_construction_and_reply_before_meta() {
  let group = GroupPointer {
    id: "room".into(),
    relay: "groups.example".into(),
    ..Default::default()
  };
  let parent = event(1);
  let profile = options();
  let note_options = NoteFactoryOptions {
    text: profile.text,
    meta: profile.meta,
    ..Default::default()
  };
  let note = NoteFactory::reply_with_options(&parent, ":apple:", note_options.clone())
    .await
    .unwrap();
  assert!(note.tags.contains(&op::pair("alt", "alternative")));
  assert!(note.tags.iter().any(|t| op::matches(t, "e", &parent.id)));
  let no_text = NoteFactory::with_options("", note_options).await.unwrap();
  assert_eq!(no_text.tags, tags![["alt", "alternative"]]);
  let poll = PollFactory::with_event_options(":apple:", vec![], options())
    .await
    .unwrap();
  assert!(poll.tags.contains(&op::pair("alt", "alternative")));
  let comment = CommentFactory::reply_with_options(&parent, ":apple:", options())
    .await
    .unwrap();
  assert!(!comment.tags.iter().any(|t| op::named(t, "alt")));
  let explicit = CommentFactory::with_options(&parent, ":apple:", options())
    .meta(options().meta)
    .await
    .unwrap();
  assert!(explicit.tags.contains(&op::pair("alt", "alternative")));
  let chat = ChatMessageFactory::with_options(":apple:", options().text)
    .await
    .unwrap();
  let reply = ChatMessageFactory::reply_with_options(&parent, ":apple:", options().text)
    .await
    .unwrap();
  let forum = ForumThreadFactory::with_options("topic", ":apple:", options().text)
    .await
    .unwrap();
  let message = GroupMessageFactory::with_options(group.clone(), ":apple:", options().text)
    .await
    .unwrap();
  let answer =
    GroupMessageFactory::reply_with_options(group.clone(), &parent, ":apple:", options().text)
      .await
      .unwrap();
  let thread = GroupThreadFactory::with_options(group, "topic", ":apple:", options().text)
    .await
    .unwrap();
  for draft in [
    note, comment, poll, chat, reply, forum, message, answer, thread,
  ] {
    assert_eq!(draft.content, ":apple:");
    assert!(draft.tags.iter().any(|t| op::matches(t, "emoji", "apple")));
    assert!(draft.tags.contains(&op::pair("content-warning", "spoiler")));
  }
}

#[tokio::test]
async fn membership_and_blueprint_options_compose_existing_operations() {
  let group = GroupPointer {
    id: "room".into(),
    relay: "groups.example".into(),
    ..Default::default()
  };
  let membership = GroupMembershipOptions {
    previous: vec![event(9)],
    reason: Some("maintenance".into()),
  };
  let add = PutUserFactory::create(group.clone(), "user", vec![])
    .apply_options(membership.clone())
    .await
    .unwrap();
  let remove = RemoveUserFactory::create(group, "user")
    .apply_options(membership)
    .await
    .unwrap();
  for draft in [add, remove] {
    assert_eq!(draft.content, "maintenance");
    assert!(draft.tags.contains(&op::pair("previous", "aaaaaaaa")));
  }
  let meta = options().meta;
  let zap = ZapOptions {
    splits: Some(vec![ZapSplit {
      pubkey: "author".into(),
      weight: 1,
      relay: None,
    }]),
  };
  let vote = PollResponseFactory::single("id", "one")
    .apply_options(PollResponseBlueprintOptions {
      meta: meta.clone(),
      comment: Some("vote".into()),
    })
    .await
    .unwrap();
  assert_eq!(vote.content, "vote");
  assert!(vote.tags.contains(&op::pair("alt", "alternative")));
  let share = ShareFactory::create(&event(1))
    .apply_options(ShareBlueprintOptions {
      meta: meta.clone(),
      zap: zap.clone(),
    })
    .await
    .unwrap();
  let goal = ZapGoalFactory::create("Build", 500, vec![])
    .apply_options(ZapGoalBlueprintOptions {
      meta: meta.clone(),
      zap,
      closed_at: Some(12),
      image: Some("pic".into()),
      summary: Some("short".into()),
    })
    .await
    .unwrap();
  assert_eq!(
    goal.tags[1..4],
    tags![["closed_at", 12], ["image", "pic"], ["summary", "short"]]
  );
  for draft in [share, goal] {
    assert!(draft.tags.contains(&op::pair("alt", "alternative")));
    assert!(draft.tags.contains(&tags![["zap", "author", "", 1]][0]));
  }
  let torrent = TorrentFactory::create("hash", None)
    .apply_options(TorrentBlueprintOptions {
      meta,
      title: Some("title".into()),
      category: Some(25),
      category_path: Some("films".into()),
      files: vec![TorrentFile {
        name: "a".into(),
        size: None,
      }],
      trackers: vec!["udp://tracker".into()],
      search_tags: vec!["tag".into()],
      external_identifiers: vec![],
    })
    .await
    .unwrap();
  assert_eq!(
    torrent.tags,
    tags![
      ["x", "hash"],
      ["title", "title"],
      ["file", "a"],
      ["tracker", "udp://tracker"],
      ["i", "newznab:25"],
      ["t", "tag"],
      ["i", "tcat:films"],
      ["alt", "alternative"]
    ]
  );
}

#[tokio::test]
async fn default_blueprints_do_not_clear_existing_metadata() {
  let group = GroupPointer {
    id: "room".into(),
    relay: "groups.example".into(),
    ..Default::default()
  };
  let add = PutUserFactory::create(group, "person", vec![])
    .reason("retain")
    .apply_options(Default::default())
    .await
    .unwrap();
  assert_eq!(add.content, "retain");
  let poll = PollResponseFactory::single("id", "one")
    .comment("vote")
    .apply_options(Default::default())
    .await
    .unwrap();
  assert_eq!(poll.content, "vote");
  let torrent = TorrentFactory::create("hash", None)
    .title("name")
    .apply_options(Default::default())
    .await
    .unwrap();
  assert_eq!(torrent.tags, tags![["x", "hash"], ["title", "name"]]);
  let goal = ZapGoalFactory::create("goal", 3, vec![])
    .image("pic")
    .apply_options(Default::default())
    .await
    .unwrap();
  assert_eq!(goal.tags, tags![["amount", 3], ["image", "pic"]]);
}
