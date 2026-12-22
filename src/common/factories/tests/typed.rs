use super::*;
use crate::helpers::{KnownEvent, KnownEventTemplate, KnownUnsignedEvent};
use crate::signers::{SignerError, verify_event};
use std::sync::atomic::{AtomicUsize, Ordering};

macro_rules! materialize {
  ($factory:expr, $template:ty, $kind:literal, $signer:expr) => {{
    let factory = $factory;
    let template: $template = factory.clone().build_typed().await.unwrap();
    let _: &KnownEventTemplate<$kind> = &template;
    let stamped: KnownUnsignedEvent<$kind> = factory
      .clone()
      .stamp_typed_with($signer.clone())
      .await
      .unwrap();
    let signed: KnownEvent<$kind> = factory
      .clone()
      .sign_typed_with($signer.clone())
      .await
      .unwrap();
    let factory = factory.with_signer($signer.clone());
    let configured_stamp: KnownUnsignedEvent<$kind> = factory.clone().stamp_typed().await.unwrap();
    let configured: KnownEvent<$kind> = factory.sign_typed().await.unwrap();
    assert_eq!(template.kind, $kind);
    assert_eq!(stamped, configured_stamp);
    assert_eq!(stamped.template, *template);
    assert_eq!(stamped.pubkey, signed.pubkey);
    assert_eq!(signed.kind, $kind);
    assert_eq!(configured.id, signed.id);
    assert_eq!(template.content, signed.content);
    assert_eq!(template.tags, signed.tags);
    assert!(verify_event(&signed) && verify_event(&configured));
    signed.into_inner()
  }};
}

#[tokio::test]
async fn typed_git_factories_retain_each_thread_fetch_and_status_kind() {
  let signer = Arc::new(PrivateKeySigner::new());
  let repo = || address(30617, "repo");
  let tip = "a".repeat(40);
  let urls = || vec!["git@example.com:repo.git".into()];
  let issue = materialize!(
    GitIssueFactory::create(repo(), Some("Bug"), "Steps").add_label("bug"),
    GitIssueTemplate,
    1621,
    signer
  );
  materialize!(
    GitPatchFactory::create(repo(), "Patch").commit(tip.as_str()),
    GitPatchTemplate,
    1617,
    signer
  );
  let request = materialize!(
    GitPullRequestFactory::create(repo(), "Fix", &tip, urls(), "Description").branch_name("fix"),
    GitPullRequestTemplate,
    1618,
    signer
  );
  materialize!(
    GitPullRequestUpdateFactory::create(&request, &tip, urls()),
    GitPullRequestUpdateTemplate,
    1619,
    signer
  );
  materialize!(
    GitOpenStatusFactory::create(&issue, "Open"),
    GitOpenStatusTemplate,
    1630,
    signer
  );
  materialize!(
    GitAppliedStatusFactory::create(&issue, "Applied"),
    GitAppliedStatusTemplate,
    1631,
    signer
  );
  materialize!(
    GitClosedStatusFactory::create(&issue, "Closed"),
    GitClosedStatusTemplate,
    1632,
    signer
  );
  materialize!(
    GitDraftStatusFactory::create(&issue, "Draft"),
    GitDraftStatusTemplate,
    1633,
    signer
  );
}

#[tokio::test]
async fn typed_manifests_retain_root_named_and_snapshot_kinds() {
  let signer = Arc::new(PrivateKeySigner::new());
  let hash = "a".repeat(64);
  let root = materialize!(
    RootNsiteFactory::create(vec![NsiteFile {
      path: "/index.html".into(),
      sha256: hash.clone(),
    }])
    .file("/about.html", &hash)
    .aggregate(),
    RootNsiteTemplate,
    15128,
    signer
  );
  materialize!(
    NamedNsiteFactory::copy(&root, "blog")
      .unwrap()
      .title("Copy"),
    NamedNsiteTemplate,
    35128,
    signer
  );
  materialize!(
    NsiteSnapshotFactory::create(&root)
      .unwrap()
      .title("Snapshot"),
    NsiteSnapshotTemplate,
    5128,
    signer
  );
  let root = materialize!(
    RootNappletFactory::create(&hash, "Root"),
    RootNappletTemplate,
    15129,
    signer
  );
  materialize!(
    NamedNappletFactory::create("feed", &hash, "Feed"),
    NamedNappletTemplate,
    35129,
    signer
  );
  materialize!(
    NappletSnapshotFactory::create(&root)
      .unwrap()
      .title("Snapshot"),
    NappletSnapshotTemplate,
    5129,
    signer
  );
}

#[derive(Default)]
struct InvalidSigner(AtomicUsize);

#[async_trait::async_trait]
impl Signer for InvalidSigner {
  async fn get_public_key(&self) -> Result<String, SignerError> {
    Ok(event(0).pubkey)
  }

  async fn sign_event(&self, draft: EventTemplate) -> Result<Event, SignerError> {
    self.0.fetch_add(1, Ordering::Relaxed);
    Ok(from_draft(draft))
  }
}

#[tokio::test]
async fn typed_factories_reject_kind_changes_before_signing_and_invalid_responses_afterward() {
  let signer = Arc::new(InvalidSigner::default());
  let issue = GitIssueFactory::create(address(30617, "repo"), Some("Bug"), "Steps");
  let changed = issue.clone().transform(|draft| draft.kind = 1);
  let mismatch = FactoryError::Invalid("Unexpected event kind for this factory");
  assert_eq!(changed.clone().build_typed().await.unwrap_err(), mismatch);
  assert_eq!(
    changed
      .clone()
      .stamp_typed_with(signer.clone())
      .await
      .unwrap_err(),
    mismatch
  );
  assert_eq!(
    changed.sign_typed_with(signer.clone()).await.unwrap_err(),
    mismatch
  );
  assert_eq!(signer.0.load(Ordering::Relaxed), 0);
  assert_eq!(
    issue.clone().stamp_typed().await.unwrap_err(),
    FactoryError::MissingSigner
  );
  assert_eq!(
    issue.clone().sign_typed().await.unwrap_err(),
    FactoryError::MissingSigner
  );
  assert_eq!(
    issue.sign_typed_with(signer.clone()).await.unwrap_err(),
    FactoryError::Signer(SignerError::InvalidEvent)
  );
  assert_eq!(signer.0.load(Ordering::Relaxed), 1);
  let invalid = GitIssueFactory::create("not-an-address", None, "");
  assert!(invalid.build_typed().await.is_err());
}

macro_rules! template {
  ($name:ty, $kind:literal, $factory:expr $(,)?) => {{
    let template: $name = $factory.build_typed().await.unwrap();
    let _: &KnownEventTemplate<$kind> = &template;
    assert_eq!(template.kind, $kind);
    template
  }};
}

#[tokio::test]
async fn typed_notes_comments_and_messages_keep_their_distinct_kinds() {
  let signer = Arc::new(PrivateKeySigner::new());
  let recipient = PrivateKeySigner::new().public_key();
  let note = materialize!(
    NoteFactory::create("note").subject("topic"),
    NoteTemplate,
    1,
    signer
  );
  template!(ChatMessageTemplate, 9, ChatMessageFactory::create("hello"));
  template!(
    ForumThreadTemplate,
    11,
    ForumThreadFactory::create("subject", "topic")
  );
  template!(
    CommentTemplate,
    1111,
    CommentFactory::create(&note, "comment")
  );
  template!(ReactionTemplate, 7, ReactionFactory::like(&note));
  template!(
    HighlightTemplate,
    9802,
    HighlightFactory::create("note", &note)
  );
  let legacy = template!(
    LegacyMessageTemplate,
    4,
    LegacyMessageFactory::create(&recipient, "private", vec![]).with_signer(signer.clone())
  );
  assert_ne!(legacy.content, "private");
  let inner = template!(
    WrappedMessageTemplate,
    14,
    WrappedMessageFactory::create(recipient.clone(), "inner")
  );
  let gift: KnownEvent<1059> = GiftWrapFactory::create_typed(
    &*signer,
    &recipient,
    inner.clone(),
    GiftWrapOptions::default(),
  )
  .await
  .unwrap();
  assert!(verify_event(&gift));
  assert_ne!(gift.pubkey, signer.public_key());
  assert_eq!(gift.tags[0], ["p", &recipient]);
  assert!(
    GiftWrapFactory::create_typed(&*signer, "invalid", inner, GiftWrapOptions::default())
      .await
      .is_err()
  );
  let envelope = GiftWrapFactory::typed(to_event_template(&gift));
  let wrapped: KnownEventTemplate<1059> = envelope.build_typed().await.unwrap();
  assert_eq!(wrapped.content, gift.content);
  template!(
    FileMessageTemplate,
    15,
    FileMessageFactory::create(
      recipient,
      FileMetadataFields {
        url: Some("https://example.com/file".into()),
        ..Default::default()
      }
    )
  );
}

#[tokio::test]
async fn typed_apps_badges_and_profile_data_match_their_named_templates() {
  template!(
    AppDataTemplate,
    30078,
    AppDataFactory::create("app", serde_json::json!({"flag":true}), None)
  );
  template!(
    AppHandlerTemplate,
    31990,
    AppHandlerFactory::create(Some("editor"))
  );
  template!(
    AppRecommendationTemplate,
    31989,
    AppRecommendationFactory::create(1)
  );
  template!(
    NappletHandlersTemplate,
    31129,
    NappletHandlersFactory::create("profile")
  );
  template!(
    NostrWebTokenTemplate,
    27519,
    NostrWebTokenFactory::create(None).subject("user")
  );
  template!(
    ReportTemplate,
    1984,
    ReportFactory::create(ReportTarget::User(event(1).pubkey), "spam")
  );
  template!(
    BadgeTemplate,
    30009,
    BadgeFactory::create().identifier("community")
  );
  template!(
    BadgeAwardTemplate,
    8,
    BadgeAwardFactory::create().badge(address(30009, "community"), None)
  );
  template!(ProfileBadgesTemplate, 10008, ProfileBadgesFactory::create());
  template!(
    ExternalIdentitiesTemplate,
    10011,
    ExternalIdentitiesFactory::create(vec![])
  );
  template!(
    UserStatusTemplate,
    30315,
    UserStatusFactory::create("general", "away")
  );
  template!(
    GitRepositoryTemplate,
    30617,
    GitRepositoryFactory::create("blog")
  );
}

#[tokio::test]
async fn typed_nip51_builders_keep_each_list_kind_including_modifications() {
  let signer = Arc::new(PrivateKeySigner::new());
  let follow = materialize!(
    FollowSetFactory::create().add_user(event(1).pubkey, false),
    FollowSetTemplate,
    30000,
    signer
  );
  let edited = template!(
    FollowSetTemplate,
    30000,
    FollowSetFactory::modify(&follow).unwrap().title("work")
  );
  assert_eq!(edited.tags[0], follow.tags[0]);
  template!(BookmarkListTemplate, 10003, BookmarkListFactory::create());
  template!(BookmarkSetTemplate, 30003, BookmarkSetFactory::create());
  template!(PinListTemplate, 10001, PinListFactory::create());
  template!(MuteListTemplate, 10000, MuteListFactory::create());
  template!(ContactsTemplate, 3, ContactsFactory::create());
  template!(
    TrustedProviderListTemplate,
    10040,
    TrustedProviderListFactory::create()
  );
  template!(
    BlossomServerListTemplate,
    10063,
    BlossomServerListFactory::create()
  );
  template!(GitAuthorsTemplate, 10017, GitAuthorsFactory::create());
  template!(
    FavoriteGitReposTemplate,
    10018,
    FavoriteGitReposFactory::create()
  );
  template!(
    GitGraspListTemplate,
    10317,
    GitGraspListFactory::create(vec![])
  );
  template!(RelaySetTemplate, 30002, RelaySetFactory::create());
  template!(
    FavoriteRelaysTemplate,
    10012,
    FavoriteRelaysFactory::create()
  );
  template!(BlockedRelaysTemplate, 10006, BlockedRelaysFactory::create());
  template!(DmRelaysTemplate, 10050, DmRelaysFactory::create());
  template!(
    LookupRelayListTemplate,
    10086,
    LookupRelayListFactory::create()
  );
  template!(SearchRelaysTemplate, 10007, SearchRelaysFactory::create());
}

#[tokio::test]
async fn typed_streams_media_calendar_and_poll_templates_match_their_events() {
  let file = FileMetadataFields {
    url: Some("https://example.com/image.jpg".into()),
    ..Default::default()
  };
  template!(
    FileMetadataTemplate,
    1063,
    FileMetadataFactory::create(file.clone())
  );
  template!(
    PicturePostTemplate,
    20,
    PicturePostFactory::create(file, Some("image"), Default::default())
  );
  template!(
    CodeSnippetTemplate,
    1337,
    CodeSnippetFactory::create("fn main() {}", Default::default())
  );
  template!(TorrentTemplate, 2003, TorrentFactory::create("hash", None));
  template!(
    LiveStreamTemplate,
    30311,
    LiveStreamFactory::create("stream")
  );
  template!(
    StreamChatMessageTemplate,
    1311,
    StreamChatMessageFactory::create(address(30311, "stream"), "hi", Default::default())
  );
  template!(CalendarTemplate, 31924, CalendarFactory::create("calendar"));
  template!(
    DateBasedCalendarEventTemplate,
    31922,
    DateBasedCalendarEventFactory::create("meeting").start_date("2026-03-01")
  );
  template!(
    TimeBasedCalendarEventTemplate,
    31923,
    TimeBasedCalendarEventFactory::create("call").start_time(100, None)
  );
  template!(
    CalendarEventRSVPTemplate,
    31925,
    CalendarEventRSVPFactory::create(address(31922, "meeting"), "accepted", None)
  );
  template!(
    PollTemplate,
    1068,
    PollFactory::create("Ready?", vec![]).add_option("one", "Yes")
  );
  template!(
    PollResponseTemplate,
    1018,
    PollResponseFactory::single("a".repeat(64), "one")
  );
}

#[tokio::test]
async fn typed_zap_templates_distinguish_goals_requests_and_receipts() {
  let signer = Arc::new(PrivateKeySigner::new());
  let request = materialize!(
    ZapRequestFactory::create(&event(1), 100, vec!["wss://relay.example".into()]).message("thanks"),
    ZapRequestTemplate,
    9734,
    signer
  );
  let receipt = template!(ZapTemplate, 9735, ZapFactory::create(&request, "invoice"));
  assert_eq!(
    serde_json::from_str::<Event>(&receipt.tags[0][1]).unwrap(),
    request
  );
  template!(
    ZapGoalTemplate,
    9041,
    ZapGoalFactory::create("goal", 100, vec![])
  );
}

#[tokio::test]
async fn typed_group_templates_retain_the_chat_thread_and_management_kinds() {
  let room = || GroupPointer {
    id: "room".into(),
    relay: "groups.example".into(),
    name: None,
  };
  let message = template!(
    GroupMessageTemplate,
    9,
    GroupMessageFactory::create(room(), "chat")
  );
  assert_eq!(message.tags[0], ["h", "room", "wss://groups.example/"]);
  template!(
    GroupThreadTemplate,
    11,
    GroupThreadFactory::create(room(), "topic", "thread")
  );
  template!(
    KnownEventTemplate<9021>,
    9021,
    GroupJoinRequestFactory::create(room(), None, None)
  );
  template!(
    KnownEventTemplate<9022>,
    9022,
    GroupLeaveRequestFactory::create(room(), None)
  );
  template!(
    KnownEventTemplate<9000>,
    9000,
    PutUserFactory::create(room(), "person", vec![])
  );
  template!(
    KnownEventTemplate<9001>,
    9001,
    RemoveUserFactory::create(room(), "person")
  );
  template!(
    KnownEventTemplate<9002>,
    9002,
    EditGroupMetadataFactory::create(room(), Default::default())
  );
  template!(
    KnownEventTemplate<9005>,
    9005,
    DeleteGroupEventFactory::create(room(), &event(9))
  );
  template!(
    KnownEventTemplate<9007>,
    9007,
    CreateGroupFactory::create_at(room(), Default::default())
  );
  template!(
    KnownEventTemplate<9008>,
    9008,
    DeleteGroupFactory::create(room())
  );
  template!(
    KnownEventTemplate<9009>,
    9009,
    CreateGroupInviteFactory::create(room())
  );
}

#[tokio::test]
async fn dynamic_reposts_and_generic_lists_keep_the_kind_chosen_by_the_input() {
  for (source, expected) in [(1, 6), (9, 16)] {
    let output: EventTemplate = ShareFactory::create(&event(source)).build().await.unwrap();
    assert_eq!(output.kind, expected);
  }
  let source = event(30004);
  let draft: EventTemplate = ListFactory::modify(&source)
    .unwrap()
    .title("reading")
    .build()
    .await
    .unwrap();
  assert_eq!(draft.kind, source.kind);
}
