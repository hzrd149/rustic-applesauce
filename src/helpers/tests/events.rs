use super::*;
use crate::event::{candidate_wins, compare_events_newest_first};
use std::cmp::Ordering;

#[test]
fn signed_events_and_unsigned_rumors_validate_wire_fields_independently() {
  let signed = json!(event(1));
  assert!(is_event(&signed));
  assert!(!is_rumor(&signed));
  let mut bare = signed.clone();
  bare.as_object_mut().unwrap().remove("sig");
  assert!(is_rumor(&bare));
  assert!(!is_event(&bare));
  for kind in [0.0, -0.0, 1.0, 65535.0] {
    let mut numeric = signed.clone();
    numeric["kind"] = json!(kind);
    numeric["created_at"] = json!(9_007_199_254_740_991.0);
    assert!(is_event(&numeric));
    numeric.as_object_mut().unwrap().remove("sig");
    assert!(is_rumor(&numeric));
  }
  for (field, invalid) in [
    ("id", json!(vec![0; 64])),
    ("id", json!("g".repeat(64))),
    ("id", json!("A".repeat(64))),
    ("id", json!("a".repeat(63))),
    ("pubkey", json!("g".repeat(64))),
    ("pubkey", json!("A".repeat(64))),
    ("content", json!(false)),
    ("created_at", json!(0.5)),
    ("created_at", json!(0)),
    ("created_at", json!(9_007_199_254_740_992u64)),
    ("kind", json!(-1)),
    ("kind", json!(65536)),
    ("kind", json!(1.5)),
    ("kind", Value::Null),
    ("tags", json!(["tag"])),
    ("tags", json!([["p", 123]])),
  ] {
    let (mut event, mut rumor) = (signed.clone(), bare.clone());
    event[field] = invalid.clone();
    rumor[field] = invalid;
    assert!(!is_event(&event), "{event}");
    assert!(!is_rumor(&rumor), "{rumor}");
  }
  for primitive in [Value::Null, json!(false), json!(1), json!("event")] {
    assert!(!is_event(&primitive) && !is_rumor(&primitive));
  }
  for signature in [
    Value::Null,
    json!("not-a-signature"),
    json!("A".repeat(128)),
    json!("g".repeat(128)),
    json!("a".repeat(127)),
  ] {
    let mut invalid = signed.clone();
    invalid["sig"] = signature;
    assert!(!is_event(&invalid));
    assert!(!is_rumor(&invalid));
  }
}

#[test]
fn rumor_hash_uses_only_the_canonical_nip01_payload() {
  let mut note = event(1);
  assert_eq!(
    serialize_event(&note),
    format!(r#"[0,"{}",1732999999,1,[],"hello rumor"]"#, note.pubkey)
  );
  note.id = "0069c03285c15df5187e8791f9f38ae317727f9caa41a1b70172a0e8258779b9".to_string();
  assert_eq!(get_event_hash(&note), note.id);
  note.sig.clear();
  assert!(verify_rumor(&note));
  note.id = "f".repeat(64);
  assert!(!verify_rumor(&note));
  let mut verifier = WrappedEventVerifier::default();
  assert!(!verifier.verify_wrapped_event(&note));
  verifier.set_verify_wrapped_event_method(|e| e.content == "hello rumor");
  assert!(verifier.verify_wrapped_event(&note));
  assert!(!WrappedEventVerifier::default().verify_wrapped_event(&note));
}

#[test]
fn event_kinds_and_coordinates_use_inclusive_lower_and_exclusive_upper_bounds() {
  for (kind, category) in [
    (0, "replaceable"),
    (1, "regular"),
    (3, "replaceable"),
    (9999, "regular"),
    (10000, "replaceable"),
    (19999, "replaceable"),
    (20000, "ephemeral"),
    (29999, "ephemeral"),
    (30000, "addressable"),
    (39999, "addressable"),
    (40000, "other"),
  ] {
    let mut e = event(kind);
    assert_eq!(is_regular_kind(kind), category == "regular");
    assert_eq!(is_replaceable_kind(kind), category == "replaceable");
    assert_eq!(is_ephemeral_kind(kind), category == "ephemeral");
    assert_eq!(is_addressable_kind(kind), category == "addressable");
    assert!(is_kind(&e, &[kind, 42]));
    assert!(!is_kind(&e, &[]));
    assert_eq!(
      is_replaceable(kind),
      matches!(category, "replaceable" | "addressable")
    );
    assert_eq!(get_replaceable_identifier(&e), "");
    let expected = is_replaceable(kind).then(|| format!("{}:{}:", kind, e.pubkey));
    assert_eq!(get_replaceable_address(&e), expected);
    assert_eq!(get_replaceable_address_for_event(&e), expected);
    assert_eq!(
      get_event_uid(&e),
      expected.clone().unwrap_or_else(|| e.id.clone())
    );
    assert_eq!(
      e.replace_key(),
      expected.map(|_| (kind, e.pubkey.clone(), String::new()))
    );
    e.pubkey = "A".repeat(64);
    assert!(!is_kind(&e, &[kind]));
  }
  let mut post = event(30023);
  post.tags = vec![
    vec![],
    strings(&["-"]),
    strings(&["d", "first:part"]),
    strings(&["d", "second"]),
  ];
  assert!(is_protected_event(&post));
  assert!(has_name_value_tag(&post, "d", "second"));
  assert!(post.has_tag_value("d", "second"));
  assert!(!post.has_tag_value("d", "third"));
  assert_eq!(get_tag_value(&post, "d"), Some("first:part"));
  assert_eq!(get_replaceable_identifier(&post), "first:part");
  assert_eq!(
    post.replace_key(),
    Some((30023, post.pubkey.clone(), "first:part".into()))
  );
  let address = format!("30023:{}:first:part", post.pubkey);
  assert_eq!(get_replaceable_address(&post), Some(address.clone()));
  assert_eq!(get_event_uid(&post), address);
  assert_eq!(
    create_replaceable_address(post.kind, &post.pubkey, Some("first:part")),
    address
  );
  assert_eq!(
    get_replaceable_uid(0, &post.pubkey, None),
    format!("0:{}:", post.pubkey)
  );
}

#[test]
fn expiration_accepts_only_safe_nonnegative_integer_seconds_and_expires_strictly_later() {
  let mut note = event(1);
  assert!(unix_now() > 0);
  assert_eq!(get_expiration_timestamp(&note), None);
  assert!(!is_expired(&note));
  note.tags.push(strings(&["expiration"]));
  assert_eq!(get_expiration_timestamp(&note), None);
  for malformed in [
    "",
    "invalid",
    "17942512502592076",
    "9007199254740992",
    "123junk",
    "1.5",
    "-1",
    "+1",
    "NaN",
    "Infinity",
    "1e3",
    "0x10",
    " ",
    " 123",
    "123 ",
    "123\n",
  ] {
    note.tags[0] = strings(&["expiration", malformed]);
    assert_eq!(get_expiration_timestamp(&note), None);
    assert!(!is_expired(&note));
  }
  for (seconds, expected) in [
    ("0", 0),
    ("1", 1),
    ("00123", 123),
    ("8640000000001", 8640000000001),
    ("9007199254740991", 9_007_199_254_740_991),
  ] {
    note.tags = vec![
      strings(&["t", "topic"]),
      strings(&["expiration", seconds, "extra"]),
    ];
    assert_eq!(get_expiration_timestamp(&note), Some(expected));
    assert!(!is_expired_at(&note, expected));
    assert!(is_expired_at(&note, expected + 1));
    assert_eq!(is_expired(&note), expected < 1000);
  }
  for kind in [0, 30000] {
    note.kind = kind;
    note.tags = vec![strings(&["expiration", "1000"])];
    assert!(!is_expired_at(&note, 999));
    assert!(is_expired_at(&note, 1001));
  }
}

#[test]
fn sorted_event_insertion_handles_duplicates_and_equal_time_ties() {
  let one = Event {
    id: "1".into(),
    created_at: 1,
    ..event(1)
  };
  let two = Event {
    id: "2".into(),
    created_at: 2,
    ..event(1)
  };
  let tie = Event {
    id: "0".into(),
    created_at: 2,
    ..event(1)
  };
  assert_eq!(compare_events_newest_first(&two, &one), Ordering::Less);
  assert_eq!(compare_events_newest_first(&one, &two), Ordering::Greater);
  assert!(candidate_wins(&tie, &two));
  assert!(!candidate_wins(&two, &tie));
  assert_eq!(compare_events_newest_first(&two, &two), Ordering::Equal);
  for (needle, position) in [
    (0, (0, false)),
    (1, (0, true)),
    (2, (1, false)),
    (9, (3, false)),
  ] {
    assert_eq!(binary_search(&[1, 3, 7], |n| needle.cmp(n)), position);
  }
  let mut asc = vec![];
  let mut desc = vec![];
  for e in [&one, &two, &one, &tie] {
    insert_event_into_ascending_list(&mut asc, e.clone());
    insert_event_into_descending_list(&mut desc, e.clone());
  }
  assert_eq!(asc, [one.clone(), tie.clone(), two.clone()]);
  assert_eq!(desc, [tie, two, one]);
  let mut note = event(1);
  note.content = "🦀\n世界".into();
  assert_eq!(note.snippet(3), "🦀 世");
}

#[test]
fn parse_helpers_preserve_scalars_case_and_text_boundaries() {
  assert_eq!(bytes_to_hex([1, 0xAB]), "01ab");
  assert_eq!(hex_to_bytes("01ab").unwrap(), [1, 0xab]);
  assert!(is_hex("1aF"));
  assert!(!is_hex("") && !is_hex("0g"));
  assert!(is_hex_key(&"B".repeat(64)));
  assert!(!is_hex_key("ff") && !is_hex_key(&"g".repeat(64)));
  assert_eq!(safe_parse::<Value>(r#"{"a":[1]}"#), Some(json!({"a":[1]})));
  assert_eq!(safe_parse::<Value>("broken"), None);
  assert_eq!(strip_invisible_char("x\u{200b}\u{a0} y\nz"), "xy\nz");
  assert!(is_nip05("Name+tag@Ex-Ample.org"));
  assert!(NIP05_REGEX.is_match("example.net"));
  assert_eq!(&NIP05_REGEX.captures("x@example.org.uk").unwrap()[3], ".uk");
  assert!(!is_nip05("K@example.org"));
  assert_eq!(parse_nip05_address("K@example.org").unwrap().name, "k");
  assert_eq!(
    parse_nip05_address("ExAmple.Org").unwrap(),
    Nip05Address {
      name: "_".into(),
      domain: "example.org".into()
    }
  );
  assert_eq!(
    parse_nip05_address("Name+tag@Ex-Ample.org").unwrap(),
    Nip05Address {
      name: "name+tag".into(),
      domain: "ex-ample.org".into()
    }
  );
  assert_eq!(parse_nip05_address("bad@localhost"), None);
}

#[test]
fn kind_witnesses_validate_wire_and_in_memory_events_and_templates() {
  let profile = event(0);
  let validated = ProfileEvent::try_from(profile.clone()).unwrap();
  assert_eq!(validated.kind, 0);
  assert_eq!(json!(validated), json!(profile));
  assert_eq!(Event::from(validated), profile);
  assert_eq!(
    KnownEvent::<1>::try_from(event(3)),
    Err(KindMismatch {
      expected: 1,
      actual: 3
    })
  );
  assert_eq!(
    serde_json::from_value::<MailboxesEvent>(json!(event(10002)))
      .unwrap()
      .into_inner(),
    event(10002)
  );
  assert!(serde_json::from_value::<MailboxesEvent>(json!(event(3))).is_err());
  let template = EventTemplate {
    kind: 3,
    created_at: 1234,
    tags: vec![],
    content: "contacts".into(),
  };
  let draft = KnownEventTemplate::<3>::try_from(template.clone()).unwrap();
  assert_eq!(draft.kind, 3);
  assert_eq!(
    serde_json::from_value::<KnownEventTemplate<3>>(json!(draft)).unwrap(),
    draft
  );
  assert_eq!(EventTemplate::from(draft), template);
  assert!(serde_json::from_value::<KnownEventTemplate<1>>(json!(template)).is_err());
  let unsigned = UnsignedEvent {
    pubkey: profile.pubkey.clone(),
    template,
  };
  let checked = KnownUnsignedEvent::<3>::try_from(unsigned.clone()).unwrap();
  assert_eq!(checked.template.kind, 3);
  assert_eq!(
    serde_json::from_value::<KnownUnsignedEvent<3>>(json!(checked)).unwrap(),
    checked
  );
  assert_eq!(UnsignedEvent::from(checked), unsigned);
  assert!(serde_json::from_value::<KnownUnsignedEvent<1>>(json!(unsigned)).is_err());
  let rumor = Rumor {
    id: profile.id,
    pubkey: unsigned.pubkey,
    template: unsigned.template,
  };
  assert!(is_rumor(&json!(rumor)));
  let wire = Event::from(rumor);
  assert_eq!(wire.kind, 3);
  assert!(wire.sig.is_empty());
}

#[test]
fn signed_unsigned_and_rumor_payloads_share_hash_filter_and_address_semantics() {
  let unsigned = UnsignedEvent {
    pubkey: "a".repeat(64),
    template: EventTemplate {
      kind: 30023,
      tags: vec![strings(&["d", "part:1"]), strings(&["t", "rust"])],
      created_at: 1234,
      content: "text".into(),
    },
  };
  let id = get_event_hash(&unsigned);
  let rumor = Rumor {
    id: id.clone(),
    pubkey: unsigned.pubkey.clone(),
    template: unsigned.template.clone(),
  };
  let wire = Event::from(rumor.clone());
  let pointer = EventPointer::from(&rumor);
  assert_eq!(pointer, EventPointer::from(&wire));
  assert_eq!(pointer.id, id);
  assert_eq!(pointer.author.as_ref(), Some(&unsigned.pubkey));
  assert_eq!(pointer.kind, Some(unsigned.template.kind));
  assert!(pointer.relays.is_empty());
  assert_eq!(
    get_pointer_for_event(&rumor, vec![]),
    get_pointer_for_event(&wire, vec![])
  );
  let cached = CachedEvent::from(wire.clone());
  let checked = KnownEvent::<30023>::try_from(wire.clone()).unwrap();
  let query = filter(json!({"ids":[id],"authors":[unsigned.pubkey],"kinds":[30023],"#t":["rust"]}));
  let address = get_address_pointer_for_event(&wire, vec![]).unwrap();
  let matches: Box<dyn FilterMatcher<dyn StoreEvent>> = Box::new(compile_filter(&query));
  for e in [&rumor as &dyn StoreEvent, &wire, &cached, &checked] {
    assert_eq!(serialize_event(e), serialize_event(&unsigned));
    assert_eq!(e.event_id(), &id);
    assert!(verify_rumor(e));
    assert!(event_matches_pointer(e, &address));
    assert!(get_indexable_tags(e).contains("t:rust"));
    assert_eq!(
      get_event_uid(e),
      format!("30023:{}:part:1", unsigned.pubkey)
    );
    assert!(matches(e));
    assert!(match_filters(std::slice::from_ref(&query), e));
  }
  let mut other = rumor;
  other.template.content.push('!');
  assert!(!verify_rumor(&other));
  other.template.tags.clear();
  assert!(!matches(&other));
  assert!(!match_filter(&query, &other));
  assert!(!event_matches_pointer(&other, &address));
}
