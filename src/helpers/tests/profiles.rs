use super::*;

fn user(pubkey: &str, relays: &[&str]) -> ProfilePointer {
  ProfilePointer {
    pubkey: pubkey.into(),
    relays: strings(relays),
  }
}

#[test]
fn typed_profile_round_trips_current_and_legacy_fields_and_extensions() {
  let wire = json!({
    "name": "alice", "username": "old-handle",
    "display_name": "Alice", "displayName": "Old Alice",
    "about": "Hi", "picture": "portrait", "image": "old-portrait", "banner": "cover",
    "website": "https://example.org", "nip05": "_@example.org",
    "lud06": "lnurlp://example.org/alice", "lud16": "alice@example.org",
    "bot": false, "languages": ["ja", "en-GB"],
    "birthday": {"year": 2000, "month": 2, "day": 29, "calendar": "gregorian"},
    "private": {"custom": [true, null]}, "lud": "other", "_local": 1
  });
  let profile: TypedProfileContent = serde_json::from_str(&wire.to_string()).unwrap();
  assert_eq!(profile.name.as_deref(), Some("alice"));
  assert_eq!(profile.username.as_deref(), Some("old-handle"));
  assert_eq!(profile.display_name.as_deref(), Some("Alice"));
  assert_eq!(profile.legacy_display_name.as_deref(), Some("Old Alice"));
  assert_eq!(profile.about.as_deref(), Some("Hi"));
  assert_eq!(profile.picture.as_deref(), Some("portrait"));
  assert_eq!(profile.image.as_deref(), Some("old-portrait"));
  assert_eq!(profile.banner.as_deref(), Some("cover"));
  assert_eq!(profile.website.as_deref(), Some("https://example.org"));
  assert_eq!(profile.nip05.as_deref(), Some("_@example.org"));
  assert_eq!(profile.lud06.as_deref(), Some("lnurlp://example.org/alice"));
  assert_eq!(profile.lud16.as_deref(), Some("alice@example.org"));
  assert_eq!(profile.bot, Some(false));
  assert_eq!(profile.languages.as_ref().unwrap(), &["ja", "en-GB"]);
  let birthday: &ProfileBirthday = profile.birthday.as_ref().unwrap();
  assert_eq!(birthday.year, Some(2000.into()));
  assert_eq!(birthday.month, Some(2.into()));
  assert_eq!(birthday.day, Some(29.into()));
  assert_eq!(birthday.extensions["calendar"], "gregorian");
  assert_eq!(profile.extensions["private"], wire["private"]);
  assert_eq!(profile.extensions["lud"], "other");
  assert_eq!(profile.extensions["_local"], 1);
  assert_eq!(get_display_name(&profile, None).as_deref(), Some("Alice"));
  assert_eq!(
    get_profile_picture(&profile, None).as_deref(),
    Some("portrait")
  );
  assert_eq!(serde_json::to_value(&profile).unwrap(), wire);
}

#[test]
fn typed_profile_projection_preserves_normalization_and_partial_birthdays() -> serde_json::Result<()>
{
  let mut e = event(0);
  e.content = json!({
    "displayName": "  Alice ", "image": "portrait", "nip05": 42, "website": "example.org",
    "birthday": {"day": 1}, "languages": [], "custom": {"nested": ["value"]}
  })
  .to_string();
  let profile: TypedProfileContent = get_typed_profile_content(&e)?.unwrap();
  assert_eq!(profile.nip05.as_deref(), Some("42"));
  assert_eq!(profile.website.as_deref(), Some("https://example.org"));
  assert_eq!(profile.languages, Some(vec![]));
  assert_eq!(profile.bot, None);
  assert_eq!(
    profile.birthday,
    Some(ProfileBirthday {
      day: Some(1.into()),
      ..Default::default()
    })
  );
  assert_eq!(get_display_name(&profile, None).as_deref(), Some("Alice"));
  assert_eq!(
    get_profile_picture(&profile, None).as_deref(),
    Some("portrait")
  );
  let mut cached = CachedEvent::from(e);
  let raw: &ProfileContent = cached.get_profile_content().unwrap();
  assert_eq!(profile, TypedProfileContent::try_from(raw)?);
  assert_eq!(serde_json::to_value(&profile)?, *raw);
  assert_eq!(
    serde_json::to_value(TypedProfileContent::default())?,
    json!({})
  );
  Ok(())
}

#[test]
fn typed_profile_errors_leave_untrusted_raw_profiles_available() {
  let mut e = event(0);
  for value in [
    json!(true),
    json!([]),
    json!({"bot":"false"}),
    json!({"name":42}),
    json!({"birthday":{"year":"2000"}}),
    json!({"languages":["en", 3]}),
  ] {
    e.content = value.to_string();
    assert!(get_typed_profile_content(&e).is_err());
    assert!(is_valid_profile(&e));
    assert_eq!(get_profile_content(&e), Some(value));
  }
  for content in ["invalid JSON", "null", "false", "0"] {
    e.content = content.into();
    assert_eq!(get_typed_profile_content(&e).unwrap(), None);
  }
}

#[test]
fn display_names_and_pictures_use_legacy_fields_then_explicit_or_npub_fallbacks() {
  assert_eq!(None::<ProfileContent>.metadata(), None);
  assert_eq!(get_display_name(&None::<Value>, None), None);
  assert_eq!(
    get_display_name(&None::<Value>, Some("  absent  ")).as_deref(),
    Some("  absent  ")
  );
  assert_eq!(
    get_profile_picture(&None::<Value>, Some("  absent  ")).as_deref(),
    Some("  absent  ")
  );
  assert_eq!(get_display_name(&json!({}), Some("")).as_deref(), Some(""));
  assert_eq!(
    get_display_name(&Value::Null, Some("  absent  ")).as_deref(),
    Some("  absent  ")
  );
  assert_eq!(
    get_display_name(&None::<Value>, Some("fallback")).as_deref(),
    Some("fallback")
  );
  for (input, name) in [
    (
      json!({"display_name":"Display Name","name":"Name"}),
      "Display Name",
    ),
    (
      json!({"displayName":"Display Name","name":"Name"}),
      "Display Name",
    ),
    (json!({"name":"Name"}), "Name"),
    (json!({"about":"About me"}), "fallback"),
    (json!({"name":" Name with spaces "}), "Name with spaces"),
  ] {
    assert_eq!(get_display_name(&input, Some("fallback")).unwrap(), name);
  }
  let mut metadata = event(0);
  metadata.content=r#"{"display_name":"Test User","website":"example.org","nip05":123,"picture":" a ","image":"b"}"#.into();
  let profile = get_profile_content(&metadata).unwrap();
  assert_eq!(profile["website"], "https://example.org");
  assert_eq!(profile["nip05"], "123");
  assert!(is_valid_profile(&metadata));
  assert_eq!(get_display_name(&metadata, None).unwrap(), "Test User");
  assert_eq!(get_profile_picture(&metadata, None).unwrap(), "a");
  assert_eq!(
    get_profile_picture(&json!({"image":"b"}), None).unwrap(),
    "b"
  );
  assert_eq!(
    get_profile_picture(&Some(json!({})), Some(" c ")).unwrap(),
    "c"
  );
  metadata.kind = 31990;
  metadata.content = r#"{"nip05":[1,2],"website":"http://x"}"#.into();
  assert!(is_valid_profile(&metadata));
  assert_eq!(
    get_profile_content(&metadata).unwrap(),
    json!({"nip05":"1,2","website":"http://x"})
  );
  metadata.content = "{}".into();
  let encoded = npub_encode(&metadata.pubkey).unwrap();
  let fallback = format!("{}…{}", &encoded[..9], &encoded[encoded.len() - 4..]);
  assert_eq!(get_display_name(&metadata, None), Some(fallback.clone()));
  assert_eq!(
    get_display_name(&CachedEvent::from(metadata.clone()), None),
    Some(fallback)
  );
  metadata.kind = 1;
  assert!(!is_valid_profile(&metadata));
  assert_eq!(get_profile_picture(&metadata, None), None);
  metadata.kind = 0;
  for content in ["invalid JSON", "null", "false", "0", r#""""#] {
    metadata.content = content.into();
    assert!(!is_valid_profile(&metadata));
    assert_eq!(
      get_display_name(&metadata, Some("Custom Fallback")).unwrap(),
      "Custom Fallback"
    );
  }
}

#[test]
fn public_and_hidden_contacts_merge_in_first_seen_order_with_latest_hints() {
  let a = "a".repeat(64);
  let b = "b".repeat(64);
  let mut e = event(3);
  e.tags = vec![
    strings(&["p", &a]),
    strings(&["p", "abc"]),
    strings(&["t", &b]),
  ];
  let mut cached = CachedEvent::from(e);
  assert_eq!(get_public_contacts(&cached), [user(&a, &[])]);
  assert!(!is_hidden_contacts_unlocked(&cached));
  assert_eq!(get_hidden_contacts(&cached), None);
  assert_eq!(cached.get_hidden_contacts(), None);
  assert_eq!(get_contacts(&cached), [user(&a, &[])]);
  assert_eq!(
    set_hidden_tags_cache(&mut cached, vec![]),
    Err(ContentError::Unsupported)
  );
  enable_hidden_contacts(&mut cached);
  set_hidden_tags_cache(
    &mut cached,
    vec![strings(&["p", &b]), strings(&["p", &a, "wss://relay.com"])],
  )
  .unwrap();
  assert!(is_hidden_contacts_unlocked(&cached));
  assert!(cached.cache().contains(HIDDEN_CONTACTS_SYMBOL));
  assert_eq!(
    get_hidden_contacts(&cached).unwrap(),
    [user(&b, &[]), user(&a, &["wss://relay.com/"])]
  );
  assert_eq!(cached.get_hidden_contacts().unwrap().len(), 2);
  assert!(cached.cache().contains(HIDDEN_CONTACTS_SYMBOL));
  assert_eq!(
    get_contacts(&cached),
    [user(&a, &["wss://relay.com/"]), user(&b, &[])]
  );
  let merged = merge_contacts([user(&a, &["old"]), user(&b, &[]), user(&a, &["new"])]);
  assert_eq!(merged, [user(&a, &["new"]), user(&b, &[])]);
  let wire_copy = CachedEvent::from(cached.clone().into_event());
  assert!(!wire_copy.cache().contains(HIDDEN_CONTACTS_SYMBOL));
  lock_hidden_tags(&mut cached);
  assert!(!is_hidden_contacts_unlocked(&cached));
  assert!(!cached.cache().contains(HIDDEN_CONTACTS_SYMBOL));
}

#[test]
fn contact_relay_json_honors_flags_and_skips_inactive_or_unsafe_relays() {
  let mut e = event(3);
  e.content=r#"{"wss://a.com":{"read":true,"write":true},"wss://b.com":{"read":true},"wss://c.com":{"write":true},"wss://d.com":{"read":false,"write":false},"bad":{"read":true}}"#.into();
  let relays = get_relays_from_contacts_event(&e).unwrap();
  assert_eq!(relays.len(), 3);
  assert_eq!(relays["wss://a.com"], "all");
  assert_eq!(relays["wss://b.com"], "inbox");
  assert_eq!(relays["wss://c.com"], "outbox");
  e.content = "{}".into();
  assert!(get_relays_from_contacts_event(&e).unwrap().is_empty());
  for valid in ["[]", "false", "42", r#""text""#] {
    e.content = valid.into();
    assert!(get_relays_from_contacts_event(&e).unwrap().is_empty());
  }
  for invalid in ["", "broken", "null", "{broken", r#"{"wss://a.com":null}"#] {
    e.content = invalid.into();
    assert!(get_relays_from_contacts_event(&e).is_none());
  }
}

#[test]
fn mailbox_modes_filter_inbox_and_outbox_then_normalize_and_deduplicate() {
  let mut e = event(10002);
  e.tags = vec![
    strings(&["r", "wss://both.com"]),
    strings(&["r", "wss://both.com/"]),
    strings(&["r", "wss://inbox.com", "read"]),
    strings(&["r", "wss://inbox.com/", "read"]),
    strings(&["r", "wss://outbox.com", "write"]),
    strings(&["r", "wss://outbox.com", "write"]),
    strings(&["r", "bad://inbox.com"]),
    strings(&["r", "not a URL"]),
    strings(&["r", "wss://inbox.com,wss://inbox.org"]),
    strings(&["r", "wss://invalid.com", "bad"]),
    strings(&["t", "wss://wrong.com"]),
    strings(&["r"]),
  ];
  assert!(is_mailboxes_event(&e));
  assert_eq!(get_inboxes(&e), ["wss://both.com/", "wss://inbox.com/"]);
  assert_eq!(get_outboxes(&e), ["wss://both.com/", "wss://outbox.com/"]);
  assert!(!is_mailboxes_event(&event(1)));
}

#[test]
fn relay_selection_caps_each_profile_and_recomputes_order_after_removing_users() {
  let mut options = SelectOptimalRelaysOptions {
    max_connections: 3,
    max_relays_per_user: Some(2),
    score: None,
  };
  let users = [
    user("a", &["r1", "r2", "r3"]),
    user("b", &["r1", "r2", "r3"]),
    user("c", &["r4"]),
  ];
  assert_eq!(
    select_optimal_relays(&users, &options),
    [
      user("a", &["r1", "r2"]),
      user("b", &["r1", "r2"]),
      user("c", &["r4"])
    ]
  );
  options.max_connections = 10;
  options.max_relays_per_user = Some(1);
  let users = [
    user("a", &["r1", "r2"]),
    user("b", &["r2"]),
    user("c", &["r1"]),
    user("d", &[]),
  ];
  assert_eq!(
    select_optimal_relays(&users, &options),
    [
      user("a", &["r1"]),
      user("b", &["r2"]),
      user("c", &["r1"]),
      user("d", &[])
    ]
  );
  options.max_connections = 2;
  let users = [
    user("a", &["common", "late"]),
    user("b", &["common"]),
    user("c", &["early"]),
    user("d", &["late"]),
  ];
  let selected = select_optimal_relays(&users, &options);
  assert_eq!(selected[2].relays, ["early"]);
  assert!(selected[3].relays.is_empty());
  options.score = Some(|relay, coverage, popularity| {
    if relay == "late" && popularity == 2 {
      10.0
    } else {
      coverage
    }
  });
  assert_eq!(select_optimal_relays(&users, &options)[0].relays, ["late"]);
  options.score = Some(|_, _, _| f64::NAN);
  assert!(
    select_optimal_relays(&users, &options)
      .iter()
      .all(|u| u.relays.is_empty())
  );
  options.score = None;
  options.max_relays_per_user = Some(0);
  options.max_connections = 10;
  assert_eq!(
    select_optimal_relays(&users, &options)[0].relays,
    ["common", "late"]
  );
}

#[test]
fn relay_filter_maps_group_profile_hints_without_mutating_the_inputs() {
  let users = [user("a", &["r1", "r2"]), user("b", &["r1"]), user("c", &[])];
  let allowed = remove_blacklisted_relays(&users, &strings(&["r2"]));
  assert_eq!(allowed[0].relays, ["r1"]);
  assert_eq!(users[0].relays, ["r1", "r2"]);
  let fallback = set_fallback_relays(&allowed, &strings(&["r2", "r3"]));
  assert_eq!(fallback[2].relays, ["r2", "r3"]);
  assert_eq!(fallback[1].relays, ["r1"]);
  let groups = group_pubkeys_by_relay(&fallback);
  assert_eq!(create_outbox_map(&fallback), groups);
  assert_eq!(groups["r1"], fallback[..2]);
  let filters = create_filter_map(&groups, &filter(json!({"kinds":[1],"#p":["user"]})));
  assert_eq!(
    filters["r1"],
    filter(json!({"kinds":[1],"#p":["user"],"authors":["a","b"]}))
  );
  assert_eq!(filters["r3"].authors.as_ref().unwrap(), &["c"]);
  let first = filters["r1"].clone();
  let others = vec![first.clone(), filters["r3"].clone()];
  let mixed = FilterMap::<FilterSet>::from([
    ("r1".into(), first.clone().into()),
    ("r3".into(), others.clone().into()),
  ]);
  let wire = json!({"r1":first,"r3":others});
  assert_eq!(json!(mixed), wire);
  assert_eq!(
    serde_json::from_value::<FilterMap<FilterSet>>(wire).unwrap(),
    mixed
  );
  assert_eq!(Vec::from(mixed["r1"].clone()), [first]);
  assert_eq!(Vec::from(mixed["r3"].clone()), others);
}

#[test]
fn absent_names_use_the_optional_metadata_fallback_and_invalid_pubkeys_are_skipped() {
  assert_eq!(get_display_name(&json!({}), None), None);
  assert_eq!(get_display_name(&Some(json!({})), None), None);
  let invalid = Event {
    pubkey: "invalid".into(),
    ..event(0)
  };
  assert_eq!(get_display_name(&invalid, None), None);
}

#[test]
fn relay_selection_counts_duplicate_hints_without_consuming_multiple_user_slots() {
  let users = [user("a", &["r1", "r1", "r2"]), user("b", &["r2"])];
  let options = SelectOptimalRelaysOptions {
    max_connections: 2,
    max_relays_per_user: Some(1),
    score: None,
  };
  let selected = select_optimal_relays(&users, &options);
  assert_eq!(selected, [user("a", &["r1"]), user("b", &["r2"])]);
}
