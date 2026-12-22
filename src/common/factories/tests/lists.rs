use super::*;

#[tokio::test]
async fn edits_validate_kinds_preserve_opaque_tags_and_clear_optional_metadata() {
  let mut source = event(30000);
  source.tags = tags![
    ["d", "friends"],
    ["unknown", "retained"],
    ["title", "first"],
    ["image", "icon"]
  ];
  let draft = ListFactory::modify(&source)
    .unwrap()
    .title("second")
    .image(None)
    .description("new")
    .build()
    .await
    .unwrap();
  assert_eq!(
    draft.tags,
    tags![
      ["d", "friends"],
      ["unknown", "retained"],
      ["title", "second"],
      ["description", "new"]
    ]
  );
  assert_eq!(source.tags[2][1], "first");
  let mut changed = draft.clone();
  op::list::set_description(&mut changed, Some("updated"));
  op::list::set_title(&mut changed, None);
  op::list::set_title(&mut changed, Some("again"));
  assert_eq!(
    changed.tags[2..],
    tags![["description", "updated"], ["title", "again"]]
  );
  let list = FollowSetFactory::modify(&from_draft(draft))
    .unwrap()
    .title(None)
    .description(None)
    .image("image")
    .build()
    .await
    .unwrap();
  assert_eq!(
    list.tags,
    tags![
      ["d", "friends"],
      ["unknown", "retained"],
      ["image", "image"]
    ]
  );
  assert!(BookmarkSetFactory::modify(&source).is_err());
  assert!(ContactsFactory::modify(&source).is_err());
  let mut tags = EventTemplate::default();
  op::hashtags::set_hashtags(&mut tags, &["B".into(), "B".into(), "A".into()]);
  op::hashtags::remove_hashtag(&mut tags, "#B");
  op::hashtags::include_hashtags(&mut tags, &["C".into(), "c".into()]);
  op::hashtags::add_hashtag(&mut tags, "#A");
  assert_eq!(tags.tags, tags![["t", "a"], ["t", "c"]]);
}

#[tokio::test]
async fn contacts_lists_and_mutes_keep_stable_position_and_tag_semantics() {
  let alice = ProfilePointer {
    pubkey: "alice".into(),
    relays: vec!["wss://hint".into()],
  };
  let contacts = ContactsFactory::create()
    .add_contact("a", Some("pet".into()))
    .add_contact(alice.clone(), None)
    .add_contact("gone", None)
    .remove_contact("gone")
    .build()
    .await
    .unwrap();
  assert_eq!(
    contacts.tags,
    tags![["p", "a", "", "pet"], ["p", "alice", "wss://hint"]]
  );
  let updated = ContactsFactory::modify(&from_draft(contacts))
    .unwrap()
    .add_contact(alice.clone(), Some("friend".into()))
    .build()
    .await
    .unwrap();
  assert_eq!(updated.tags[1], ["p", "alice", "wss://hint", "friend"]);
  let follows = FollowSetFactory::create()
    .identifier("friends")
    .add_user(vec![alice.clone(), "bob".into()], false)
    .remove_user("bob", false)
    .build()
    .await
    .unwrap();
  assert_eq!(follows.tags[0][1].len(), 21);
  assert_eq!(follows.tags[1..], tags![["p", "alice", "wss://hint"]]);
  let muted = MuteListFactory::create()
    .mute_pubkey("x".to_owned(), false)
    .mute_pubkey(alice, false)
    .unmute_pubkey("x", false)
    .mute_word("Spam", false)
    .unmute_word("spam", false)
    .mute_hashtag("SPAM", false)
    .mute_hashtag("Cat", false)
    .unmute_hashtag("cat", false)
    .mute_thread("t", false)
    .unmute_thread("t", false)
    .build()
    .await
    .unwrap();
  assert_eq!(
    muted.tags,
    tags![["p", "alice", "wss://hint"], ["t", "spam"]]
  );
  let authors = GitAuthorsFactory::create()
    .add_author("abc", false)
    .remove_author("abc", false)
    .build()
    .await
    .unwrap();
  assert!(authors.tags.is_empty());
}

#[tokio::test]
async fn encrypted_lists_require_a_signer_and_never_publish_the_hidden_set() {
  let signer = Arc::new(PrivateKeySigner::new());
  assert!(
    GitAuthorsFactory::create()
      .add_author("alice", true)
      .build()
      .await
      .is_err()
  );
  let signed = GitAuthorsFactory::create()
    .with_signer(signer.clone())
    .add_author("alice", true)
    .add_author("bob", true)
    .remove_author("alice", true)
    .sign()
    .await
    .unwrap();
  assert!(signed.tags.is_empty());
  assert_eq!(
    signer
      .nip44_decrypt(&signed.pubkey, &signed.content)
      .await
      .unwrap(),
    r#"[["p","bob"]]"#
  );
  let provider = TrustedProvider {
    kind: 30382,
    tag: "rank".into(),
    service_pubkey: "alice".into(),
    relay: None,
  };
  let private = TrustedProviderListFactory::create()
    .add_provider(provider, true)
    .sign_with(signer.clone())
    .await
    .unwrap();
  assert!(private.tags.is_empty());
  assert_eq!(
    signer
      .nip44_decrypt(&private.pubkey, &private.content)
      .await
      .unwrap(),
    r#"[["30382:rank","alice"]]"#
  );
  assert!(TrustedProviderListFactory::modify(&event(1)).is_err());
}

#[tokio::test]
async fn bookmark_and_pin_placements_follow_the_replacement_model() {
  let note = event(1);
  let mut article = event(30023);
  article.tags = tags![["d", "blue"]];
  let coord = format!("30023:{}:blue", article.pubkey);
  let bookmarks = BookmarkListFactory::create()
    .bookmark_event(&note, false)
    .bookmark_event(&article, false)
    .bookmark_event(EventPointer::from("m"), false)
    .unbookmark_event(EventPointer::from("m"), false)
    .bookmark_url("url", false)
    .unbookmark_url("url", false)
    .bookmark_hashtag("#RuSt", false)
    .unbookmark_hashtag("gone", false)
    .build()
    .await
    .unwrap();
  assert_eq!(
    bookmarks.tags,
    tags![["e", note.id], ["a", coord], ["t", "rust"]]
  );
  let set = BookmarkSetFactory::create()
    .identifier("i")
    .bookmark_event(address(30023, "blue"), false)
    .unbookmark_event(&article, false)
    .bookmark_url("url", false)
    .unbookmark_url("url", false)
    .bookmark_hashtag("One", false)
    .unbookmark_hashtag("#ONE", false)
    .add_event_item("x", false)
    .remove_event_item("x", false)
    .build()
    .await
    .unwrap();
  assert_eq!(set.tags.len(), 1);
  assert_eq!(set.tags[0][0], "d");
  assert_eq!(set.tags[0][1].len(), 21);
  assert!(
    BookmarkListFactory::create()
      .bookmark_event(&event(3), false)
      .build()
      .await
      .is_err()
  );
  let pins = PinListFactory::create()
    .pin_event(&note, false)
    .pin_event(&article, false)
    .unpin_event(&note, false)
    .unpin_event(&article, false)
    .build()
    .await
    .unwrap();
  assert!(pins.tags.is_empty());
  let repos = FavoriteGitReposFactory::create()
    .add_repository(address(30617, "repo"), false)
    .remove_repository(format!("30617:{}:repo", article.pubkey), false)
    .add_repository(format!("30617:{}:another", article.pubkey).as_str(), false)
    .build()
    .await
    .unwrap();
  assert_eq!(
    repos.tags,
    tags![["a", format!("30617:{}:another", article.pubkey)]]
  );
  assert!(
    FavoriteGitReposFactory::create()
      .add_repository(address(30023, "no"), false)
      .build()
      .await
      .is_err()
  );
  assert!(
    FavoriteGitReposFactory::create()
      .add_repository(format!("30617:{}:", note.pubkey), false)
      .build()
      .await
      .is_err()
  );
  assert!(
    FavoriteGitReposFactory::create()
      .add_repository("bad", false)
      .build()
      .await
      .is_err()
  );
}

#[tokio::test]
async fn relay_lists_normalize_urls_and_keep_the_requested_server_order() {
  let list = RelaySetFactory::create()
    .identifier("my")
    .add_relay(vec!["wss://A".to_owned(), "wss://b".to_owned()], false)
    .add_relay("wss://a/", false)
    .remove_relay("wss://B", false)
    .build()
    .await
    .unwrap();
  assert_eq!(list.tags[0][1].len(), 21);
  assert_eq!(list.tags[1..], tags![["relay", "wss://a/"]]);
  let favorites = FavoriteRelaysFactory::create()
    .add_relay_set(address(30002, "my"), false)
    .remove_relay_set(address(30002, "my"), false)
    .build()
    .await
    .unwrap();
  assert!(favorites.tags.is_empty());
  assert!(
    BlockedRelaysFactory::create()
      .add_relay("broken", false)
      .build()
      .await
      .is_err()
  );
  assert_eq!(DmRelaysFactory::create().build().await.unwrap().kind, 10050);
  assert_eq!(
    LookupRelayListFactory::create().build().await.unwrap().kind,
    10086
  );
  assert_eq!(
    SearchRelaysFactory::create().build().await.unwrap().kind,
    10007
  );
  let grasp = GitGraspListFactory::create(vec!["wss://a.example".into(), "wss://b.example".into()])
    .add_server("wss://b.example/")
    .add_server("wss://c.example")
    .remove_server("wss://a.example/")
    .build()
    .await
    .unwrap();
  assert_eq!(
    grasp.tags,
    tags![["g", "wss://b.example/"], ["g", "wss://c.example/"]]
  );
  assert!(
    GitGraspListFactory::modify(&from_draft(grasp))
      .unwrap()
      .add_server("://")
      .build()
      .await
      .is_err()
  );
  let blossom = BlossomServerListFactory::create()
    .servers(vec!["https://a/".into(), "https://b/".into()])
    .add_server("https://a/new")
    .remove_server("https://b")
    .set_default_server("https://c")
    .build()
    .await
    .unwrap();
  assert_eq!(
    blossom.tags,
    tags![["server", "https://c"], ["server", "https://a/new"]]
  );
  assert!(
    BlossomServerListFactory::modify(&from_draft(blossom))
      .unwrap()
      .add_server("broken")
      .build()
      .await
      .is_err()
  );
  let mut draft = EventTemplate::default();
  op::blossom::add_blossom_server(&mut draft, "https://a", true).unwrap();
  op::blossom::add_blossom_server(&mut draft, "https://a/path", false).unwrap();
  assert_eq!(
    draft.tags,
    tags![["server", "https://a/"], ["server", "https://a/path"]]
  );
}

#[tokio::test]
async fn identity_and_provider_updates_are_scoped_by_platform_and_slot() {
  let mut identity = ExternalIdentity {
    platform: "github".into(),
    identity: "me".into(),
    proof: "old".into(),
  };
  let initial = ExternalIdentitiesFactory::create(vec![identity.clone()])
    .build()
    .await
    .unwrap();
  identity.proof = "new".into();
  let changed = ExternalIdentitiesFactory::modify(&from_draft(initial))
    .unwrap()
    .add_identity(identity)
    .remove_identity("github", "other")
    .build()
    .await
    .unwrap();
  assert_eq!(changed.tags, tags![["i", "github:me", "new"]]);
  let p = TrustedProvider {
    kind: 30382,
    tag: "rank".into(),
    service_pubkey: "a".into(),
    relay: None,
  };
  let q = TrustedProvider {
    service_pubkey: "b".into(),
    ..p.clone()
  };
  let draft = TrustedProviderListFactory::create()
    .add_provider(p.clone(), false)
    .add_provider(q.clone(), false)
    .add_provider(
      TrustedProvider {
        relay: Some("wss://hint".into()),
        ..p.clone()
      },
      false,
    )
    .build()
    .await
    .unwrap();
  assert_eq!(
    draft.tags,
    tags![["30382:rank", "a", "wss://hint"], ["30382:rank", "b"]]
  );
  let cleared = TrustedProviderListFactory::modify(&from_draft(draft))
    .unwrap()
    .set_provider(p, false)
    .add_provider(q, false)
    .remove_provider(
      TrustedProviderSelector {
        kind: 30382,
        tag: "rank".into(),
        service_pubkey: Some("a".into()),
      },
      false,
    )
    .remove_service("b", false)
    .build()
    .await
    .unwrap();
  assert!(cleared.tags.is_empty());
}

#[tokio::test]
async fn changing_status_replaces_emoji_and_links_without_removing_unknown_tags() {
  let music = UserStatusFactory::music(":apple:", Some(100), Some("https://music/".into()))
    .status(":apple:", vec![emoji()])
    .build()
    .await
    .unwrap();
  assert_eq!(
    music.tags,
    tags![
      ["d", "music"],
      ["expiration", "100"],
      ["r", "https://music/"],
      ["emoji", "apple", "https://cdn/a.png"]
    ]
  );
  let cleared = UserStatusFactory::modify(&from_draft(music))
    .unwrap()
    .link(ProfilePointer::from("p"))
    .link(EventPointer::from("e"))
    .link(address(30023, "a"))
    .link("https://a".to_owned())
    .clear()
    .build()
    .await
    .unwrap();
  assert_eq!(cleared.tags, tags![["d", "music"]]);
  assert!(cleared.content.is_empty());
  assert_eq!(
    UserStatusFactory::music("now", None, None)
      .build()
      .await
      .unwrap()
      .content,
    "now"
  );
}

#[tokio::test]
async fn each_list_factory_accepts_only_its_own_kind_and_preserves_extension_tags() {
  macro_rules! list_kinds {
    ($($factory:ident=>$kind:literal),+ $(,)?)=>{
      $(
        let mut original=from_draft($factory::create().await.unwrap());
        assert_eq!(original.kind,$kind);
        original.tags.extend(tags![["extension","preserve"]]);
        let updated=$factory::modify(&original).unwrap().title("changed").await.unwrap();
        assert_eq!(updated.kind,$kind);
        assert!(updated.tags.starts_with(&original.tags));
        assert_eq!(updated.tags.last().unwrap(),&["title","changed"]);
        assert!($factory::modify(&event(1)).is_err());
      )+
    };
  }
  list_kinds!(
    FollowSetFactory=>30000,MuteListFactory=>10000,GitAuthorsFactory=>10017,
    FavoriteGitReposFactory=>10018,PinListFactory=>10001,BookmarkListFactory=>10003,BookmarkSetFactory=>30003,
    BlockedRelaysFactory=>10006,DmRelaysFactory=>10050,FavoriteRelaysFactory=>10012,LookupRelayListFactory=>10086,
    SearchRelaysFactory=>10007,RelaySetFactory=>30002,
  );
}

#[tokio::test]
async fn nip51_item_tags_round_trip_each_distinct_reference() {
  let target = address(30023, "article");
  let list = BookmarkListFactory::create()
    .add_event_item("note", false)
    .add_address_item(target.clone(), false)
    .add_hashtag_item("#Topic", false)
    .add_url_item("https://example.com", false)
    .await
    .unwrap();
  assert_eq!(
    list.tags,
    tags![
      ["e", "note"],
      ["a", format!("30023:{}:article", target.pubkey)],
      ["t", "topic"],
      ["r", "https://example.com"]
    ]
  );
  let clear = BookmarkListFactory::modify(&from_draft(list))
    .unwrap()
    .remove_event_item("note", false)
    .remove_address_item(target, false)
    .remove_hashtag_item("Topic", false)
    .remove_url_item("https://example.com", false)
    .await
    .unwrap();
  assert!(clear.tags.is_empty());
}

#[tokio::test]
async fn list_replacements_clear_only_selected_identity_status_and_server_tags() {
  let status = UserStatusFactory::create("general", "here")
    .r#type("music")
    .link("https://example.com")
    .expiration(123)
    .clear_expiration()
    .clear_link()
    .await
    .unwrap();
  assert_eq!(status.content, "here");
  assert_eq!(status.tags, tags![["d", "music"]]);
  let identity = ExternalIdentity {
    platform: "github".into(),
    identity: "example".into(),
    proof: "proof".into(),
  };
  let identities = ExternalIdentitiesFactory::create(vec![])
    .set_identities(vec![identity])
    .await
    .unwrap();
  assert_eq!(identities.tags, tags![["i", "github:example", "proof"]]);
  let remaining = ExternalIdentitiesFactory::modify(&from_draft(identities))
    .unwrap()
    .remove_identity("github", "example")
    .await
    .unwrap();
  assert!(remaining.tags.is_empty());
  let relays = GitGraspListFactory::create(vec!["wss://old.example.com".into()])
    .set_servers(vec!["wss://new.example.com".into()])
    .await
    .unwrap();
  assert_eq!(relays.tags, tags![["g", "wss://new.example.com/"]]);
}

#[tokio::test]
async fn relay_removal_ignores_invalid_urls_while_legacy_bookmarks_can_be_removed() {
  let mut relays = event(30002);
  relays.tags = tags![["relay", "bad"], ["relay", "wss://valid/"]];
  let unchanged = RelaySetFactory::modify(&relays)
    .unwrap()
    .remove_relay("bad", false)
    .await
    .unwrap();
  assert_eq!(unchanged.tags, relays.tags);
  assert!(
    RelaySetFactory::create()
      .add_relay("bad", false)
      .await
      .is_err()
  );
  assert!(
    GitGraspListFactory::create(vec![])
      .remove_server("bad url")
      .await
      .is_err()
  );
  let mut list = event(10003);
  list.tags = tags![["a", "malformed"], ["a", ""]];
  let changed = BookmarkListFactory::modify(&list)
    .unwrap()
    .remove_address_item("malformed", false)
    .remove_address_item("", false)
    .await
    .unwrap();
  assert_eq!(changed.tags, tags![["a", ""]]);
  list.kind = 10018;
  let repositories = FavoriteGitReposFactory::modify(&list).unwrap();
  assert!(
    repositories
      .clone()
      .remove_repository("malformed", false)
      .await
      .is_err()
  );
  assert_eq!(
    repositories
      .remove_address_item("malformed", false)
      .await
      .unwrap()
      .tags,
    tags![["a", ""]]
  );
  list.kind = 10003;
  list.tags = tags![["a", format!("3:{}:", list.pubkey)]];
  assert!(
    BookmarkListFactory::modify(&list)
      .unwrap()
      .unbookmark_event(&event(3), false)
      .await
      .unwrap()
      .tags
      .is_empty()
  );
}

#[test]
fn blossom_replaces_by_host_and_preserves_extension_tags_and_normalized_paths() {
  use op::blossom::{add_blossom_server, remove_blossom_server};
  let mut draft = EventTemplate::default();
  remove_blossom_server(&mut draft, "https://a.example.com");
  assert!(draft.tags.is_empty());
  draft.tags = tags![["custom", "x"]];
  let a = url::Url::parse("https://a.example.com").unwrap();
  add_blossom_server(&mut draft, a.as_str(), true).unwrap();
  add_blossom_server(&mut draft, "https://b.example.com", true).unwrap();
  add_blossom_server(&mut draft, "https://a.example.com/path?query=1", true).unwrap();
  assert_eq!(
    draft.tags,
    tags![
      ["custom", "x"],
      ["server", "https://a.example.com/path?query=1"],
      ["server", "https://b.example.com/"]
    ]
  );
  remove_blossom_server(&mut draft, a.as_str());
  remove_blossom_server(&mut draft, "https://missing.example.com");
  assert_eq!(
    draft.tags,
    tags![["custom", "x"], ["server", "https://b.example.com/"]]
  );
}

#[test]
fn trusted_provider_removal_distinguishes_slots_from_services() {
  use op::trusted_providers::{remove_provider_tag, remove_service_tags, set_provider_tag};
  let mut tags = tags![
    ["30382:rank", "a"],
    ["30382:rank", "b"],
    ["30383:rank", "a"]
  ];
  let mut slots = tags.clone();
  remove_provider_tag(
    &mut slots,
    &TrustedProviderSelector {
      kind: 30382,
      tag: "rank".into(),
      service_pubkey: None,
    },
  );
  assert_eq!(slots, tags![["30383:rank", "a"]]);
  let mut services = tags.clone();
  remove_service_tags(&mut services, "a");
  assert_eq!(services, tags![["30382:rank", "b"]]);
  set_provider_tag(
    &mut tags,
    &TrustedProvider {
      kind: 30382,
      tag: "rank".into(),
      service_pubkey: "c".into(),
      relay: None,
    },
  );
  assert_eq!(tags, tags![["30383:rank", "a"], ["30382:rank", "c"]]);
}

#[tokio::test]
async fn inclusion_keeps_existing_identifiers_and_fills_empty_or_missing_slots() {
  macro_rules! check_identifier {
    ($factory:ident, $kind:literal) => {{
      let mut source = event($kind);
      for (tags, expected) in [
        (tags![["d", "existing"]], "existing"),
        (tags![["d", ""]], "requested"),
        (Vec::new(), "requested"),
      ] {
        source.tags = tags;
        let modified = $factory::modify(&source)
          .unwrap()
          .identifier("requested")
          .await
          .unwrap();
        assert_eq!(modified.tags, tags![["d", expected]]);
      }
    }};
  }
  check_identifier!(FollowSetFactory, 30000);
  check_identifier!(BookmarkSetFactory, 30003);
  check_identifier!(RelaySetFactory, 30002);
  check_identifier!(DateBasedCalendarEventFactory, 31922);
  check_identifier!(TimeBasedCalendarEventFactory, 31923);
  check_identifier!(LiveStreamFactory, 30311);
}

#[test]
fn modifying_events_checks_pubkey_shape_only_for_factories_using_is_kind() {
  macro_rules! check_kind {
    ($factory:ident, $kind:literal, $strict:literal) => {{
      let mut original = event($kind);
      original.id = "anything".into();
      assert!($factory::modify(&original).is_ok());
      for invalid in ["alice".to_owned(), "A".repeat(64)] {
        original.pubkey = invalid;
        assert_eq!($factory::modify(&original).is_err(), $strict);
      }
    }};
  }
  check_kind!(ContactsFactory, 3, true);
  check_kind!(MuteListFactory, 10000, true);
  check_kind!(PinListFactory, 10001, true);
  check_kind!(BookmarkListFactory, 10003, true);
  check_kind!(BlockedRelaysFactory, 10006, true);
  check_kind!(SearchRelaysFactory, 10007, true);
  check_kind!(DmRelaysFactory, 10050, true);
  check_kind!(FollowSetFactory, 30000, true);
  check_kind!(RelaySetFactory, 30002, true);
  check_kind!(BookmarkSetFactory, 30003, true);
  check_kind!(AppDataFactory, 30078, true);
  check_kind!(LiveStreamFactory, 30311, true);
  check_kind!(DateBasedCalendarEventFactory, 31922, true);
  check_kind!(TimeBasedCalendarEventFactory, 31923, true);
  check_kind!(CalendarFactory, 31924, true);
  check_kind!(CalendarEventRSVPFactory, 31925, true);
  check_kind!(GitAuthorsFactory, 10017, false);
  check_kind!(FavoriteGitReposFactory, 10018, false);
  check_kind!(FavoriteRelaysFactory, 10012, false);
  check_kind!(LookupRelayListFactory, 10086, false);
}
