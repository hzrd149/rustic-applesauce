use super::*;
use bech32::{Bech32, Checksum, Hrp};

const KEY: &str = "266815e0c9210dfa324c6cba3573b14bee49da4209a9456f9484e5106cd408a5";
const ID: &str = "abc123def4567890123456789012345678901234567890123456789012345678";
const NPUB: &str = "npub1ye5ptcxfyyxl5vjvdjar2ua3f0hynkjzpx552mu5snj3qmx5pzjscpknpr";
const NOTE: &str = "note140qj8hh52eufqy352eufqy352eufqy352eufqy352eufqy352euqfvylxs";
const NPROFILE: &str = "nprofile1qy9hwumn8ghj7cfwvdhk6qgtwaehxw309a3zucm0d5qzqfngzhsvjggdlgeycm96x4emzjlwf8dyyzdfg4hefp89zpkdgz999sae7m";
const NADDR: &str = "naddr1qvzqqqr4gupzqfngzhsvjggdlgeycm96x4emzjlwf8dyyzdfg4hefp89zpkdgz99qy9hwumn8ghj7cfwvdhk6qgtwaehxw309a3zucm0d5qqjar9wd6r5urpwf6q8tjgpt";
const NEVENT: &str = "nevent1qvzqqqqqqypzqfngzhsvjggdlgeycm96x4emzjlwf8dyyzdfg4hefp89zpkdgz99qy9hwumn8ghj7cfwvdhk6qgtwaehxw309a3zucm0d5qzp27py000g4ncjqfrg4ncjqfrg4ncjqfrg4ncjqfrg4ncjqfrg4ncnuwjgh";

fn hints() -> Vec<String> {
  strings(&["wss://a.com", "wss://b.com"])
}
fn address() -> AddressPointer {
  AddressPointer {
    pubkey: KEY.into(),
    kind: 30023,
    identifier: "test:part".into(),
    relays: hints(),
  }
}
fn profile() -> ProfilePointer {
  ProfilePointer {
    pubkey: KEY.into(),
    relays: hints(),
  }
}
fn reference() -> EventPointer {
  EventPointer {
    id: ID.into(),
    author: Some(KEY.into()),
    kind: Some(1),
    relays: hints(),
  }
}

#[test]
fn nip19_round_trips_nostr_tools_wire_vectors_and_preserves_input_order() {
  assert_eq!(npub_encode(KEY).unwrap(), NPUB);
  assert_eq!(note_encode(ID).unwrap(), NOTE);
  assert_eq!(nprofile_encode(&profile()).unwrap(), NPROFILE);
  assert_eq!(nevent_encode(&reference()).unwrap(), NEVENT);
  assert_eq!(naddr_encode(&address()).unwrap(), NADDR);
  assert_eq!(encode_pointer(&address()).unwrap(), NADDR);
  assert_eq!(encode_pointer(&profile()).unwrap(), NPROFILE);
  assert_eq!(encode_pointer(&reference()).unwrap(), NEVENT);
  for (input, expected) in [
    (NPUB, DecodeResult::Npub(KEY.into())),
    (NOTE, DecodeResult::Note(ID.into())),
    (NPROFILE, DecodeResult::Nprofile(profile())),
    (NADDR, DecodeResult::Naddr(address())),
    (NEVENT, DecodeResult::Nevent(reference())),
  ] {
    assert_eq!(decode_pointer(input), Some(expected.clone()));
    assert_eq!(
      decode_pointer(&input.to_uppercase()),
      Some(expected.clone())
    );
    assert_eq!(encode_decode_result(&expected).unwrap(), input);
    assert_eq!(json!(expected)["type"], input.split_once('1').unwrap().0);
    if [NPROFILE, NADDR, NEVENT].contains(&input) {
      assert_eq!(get_relays_from_decode_result(&expected).unwrap(), hints());
      assert_eq!(json!(expected)["data"]["relays"], json!(hints()));
    } else {
      assert!(get_relays_from_decode_result(&expected).is_none());
    }
    let public = [NPROFILE, NADDR, NPUB].contains(&input).then_some(KEY);
    assert_eq!(get_pubkey_from_decode_result(&expected).as_deref(), public);
  }
  let text = format!("hi nostr:{NPUB}, nostr:{NEVENT} and nostr:npub1bad! nostr:{NPUB}");
  assert_eq!(
    get_content_pointers(&text),
    [
      DecodeResult::Npub(KEY.into()),
      DecodeResult::Nevent(reference()),
      DecodeResult::Npub(KEY.into())
    ]
  );
}

#[test]
fn normalized_pointers_enforce_target_types_and_lowercase_hex_inputs() {
  for value in [
    KEY,
    &KEY.to_uppercase(),
    NPUB,
    NPROFILE,
    NADDR,
    "nprofile1qyw8wumn8ghj7umpw3jkcmrfw3jju6r6wfjrzdpe9e3k7mf0qyf8wumn8ghj7mn0wd68yat99e3k7mf0qqszv6q4uryjzr06xfxxew34wwc5hmjfmfpqn229d72gfegsdn2q3fg5g7lja",
  ] {
    assert_eq!(normalize_to_pubkey(value).as_deref(), Some(KEY));
    assert_eq!(normalize_to_profile_pointer(value).unwrap().pubkey, KEY);
  }
  assert_eq!(decode_profile_pointer(NPROFILE), Some(profile()));
  assert_eq!(normalize_to_profile_pointer(NADDR), Some(profile()));
  assert_eq!(decode_event_pointer(NEVENT), Some(reference()));
  assert_eq!(normalize_to_event_pointer(NEVENT), Some(reference()));
  assert_eq!(decode_address_pointer(NADDR), Some(address()));
  assert_eq!(normalize_to_address_pointer(NADDR), Some(address()));
  for input in [NOTE, ID, &ID.to_uppercase()] {
    assert_eq!(normalize_to_event_pointer(input), Some(ID.into()));
  }
  let blank = EventPointer::from(ID);
  let simple = nevent_encode(&blank).unwrap();
  for input in [NOTE, &simple, NEVENT, "", "invalid-string", "5028372"] {
    assert!(normalize_to_profile_pointer(input).is_none());
    assert!(normalize_to_pubkey(input).is_none());
  }
  for input in [
    NPUB,
    NPROFILE,
    NADDR,
    "",
    "invalid-string",
    "abc123",
    &format!("30023:{KEY}:topic"),
  ] {
    assert!(normalize_to_event_pointer(input).is_none());
  }
  for input in [NPUB, NPROFILE, NOTE, NEVENT, "", "invalid-string", KEY] {
    assert!(normalize_to_address_pointer(input).is_none());
  }
  for candidate in [
    blank.clone(),
    EventPointer {
      kind: Some(1),
      ..blank.clone()
    },
    EventPointer {
      author: Some(KEY.into()),
      ..blank.clone()
    },
    EventPointer {
      relays: hints(),
      ..blank
    },
  ] {
    let encoded = nevent_encode(&candidate).unwrap();
    assert_eq!(normalize_to_event_pointer(&encoded), Some(candidate));
  }
  let no_relays = AddressPointer {
    relays: vec![],
    ..address()
  };
  let bare_profile = ProfilePointer::from(KEY);
  assert_eq!(json!(bare_profile), json!({"pubkey":KEY}));
  for encoded in [
    nprofile_encode(&bare_profile).unwrap(),
    naddr_encode(&no_relays).unwrap(),
    simple,
  ] {
    let pointer = decode_pointer(&encoded).unwrap();
    assert_eq!(json!(pointer)["data"]["relays"], json!([]));
    if encoded.starts_with("naddr") {
      assert_eq!(
        normalize_to_address_pointer(&encoded),
        Some(no_relays.clone())
      );
    }
    if !encoded.starts_with("nevent") {
      assert_eq!(
        normalize_to_profile_pointer(&encoded),
        Some(bare_profile.clone())
      );
    }
  }
}

#[test]
fn malformed_tlv_and_oversized_hints_are_rejected_without_truncating_data() {
  crate::helpers::pointers::Nip19Bech32::sanity_check();
  for (prefix, bytes) in [
    ("note", vec![0; 31]),
    ("npub", vec![0; 33]),
    ("nsec", vec![0; 32]),
    ("unsupported", vec![]),
    ("nevent", vec![0]),
    ("nevent", vec![0, 2, 1]),
    ("nevent", vec![0, 1, 1]),
    ("naddr", vec![0, 0]),
    ("nevent", vec![2, 1, 0]),
    ("nevent", vec![3, 1, 0]),
    ("nprofile", vec![1, 0]),
    ("naddr", vec![3, 4, 0, 0, 0, 1, 0, 0]),
  ] {
    let malformed = bech32::encode::<Bech32>(Hrp::parse(prefix).unwrap(), &bytes).unwrap();
    assert_eq!(decode_pointer(&malformed), None);
  }
  let mut bytes = vec![42, 1, 99, 0, 32];
  bytes.extend(hex::decode(KEY).unwrap());
  let profile_with_extension =
    bech32::encode::<Bech32>(Hrp::parse("nprofile").unwrap(), &bytes).unwrap();
  assert_eq!(
    decode_profile_pointer(&profile_with_extension),
    Some(KEY.into())
  );
  assert!(npub_encode("bad").is_none());
  assert!(note_encode("bad").is_none());
  assert!(
    nevent_encode(&EventPointer {
      kind: Some(u64::MAX),
      ..reference()
    })
    .is_none()
  );
  assert!(
    naddr_encode(&AddressPointer {
      identifier: "a".repeat(256),
      ..address()
    })
    .is_none()
  );
  let mut rich = profile();
  rich.relays = vec!["x".repeat(200); 5];
  let encoded = nprofile_encode(&rich).unwrap();
  assert!(encoded.len() > 1023);
  assert_eq!(decode_profile_pointer(&encoded), Some(rich.clone()));
  rich.relays = vec!["x".repeat(200); 20];
  assert!(nprofile_encode(&rich).is_none());
}

#[test]
fn coordinates_preserve_case_and_identifiers_and_require_unsigned_numeric_kinds() {
  let no_identifier: AddressPointer =
    serde_json::from_value(json!({"kind":0,"pubkey":KEY})).unwrap();
  assert_eq!(no_identifier.identifier, "");
  assert_eq!(
    get_replaceable_address_from_pointer(&no_identifier),
    format!("0:{KEY}:")
  );
  for valid in [KEY, &KEY.to_uppercase()] {
    for kind in [0, 1, 30023, 99999] {
      for identifier in [
        "part1:part2:part3",
        "test_identifier-123",
        "https://identifier.org/",
      ] {
        let coordinate = format!("{kind}:{valid}:{identifier}");
        let expected = AddressPointer {
          kind,
          identifier: identifier.into(),
          pubkey: valid.into(),
          relays: vec![],
        };
        assert_eq!(
          parse_replaceable_address(&coordinate, true),
          Some(expected.clone())
        );
        assert_eq!(get_replaceable_address_from_pointer(&expected), coordinate);
        assert_eq!(normalize_to_address_pointer(&coordinate), Some(expected));
      }
    }
  }
  for input in [format!("30023:{KEY}:"), format!("30023:{KEY}")] {
    let expected = AddressPointer {
      kind: 30023,
      pubkey: KEY.into(),
      ..Default::default()
    };
    assert_eq!(
      parse_replaceable_address(&input, false),
      Some(expected.clone())
    );
    assert_eq!(normalize_to_address_pointer(&input), Some(expected));
    assert_eq!(parse_replaceable_address(&input, true), None);
  }
  for bad in [
    "30023:",
    "30023::id",
    "30023:abc123:id",
    &format!("30023:{KEY}123:id"),
    &format!("30023:{}:id", "g".repeat(64)),
    &format!(":{KEY}:id"),
    &format!("wrong:{KEY}:id"),
    &format!("-1:{KEY}:id"),
  ] {
    assert_eq!(parse_replaceable_address(bad, false), None);
  }
}

#[test]
fn merging_event_pointers_preserves_first_metadata_and_rejects_mismatched_ids() {
  let a = EventPointer {
    id: "abc".into(),
    kind: Some(1),
    relays: strings(&["wss://1.com/"]),
    ..Default::default()
  };
  let b = EventPointer {
    id: "abc".into(),
    kind: Some(2),
    author: Some("123".into()),
    relays: strings(&["wss://2.com/"]),
  };
  let merged = merge_event_pointers(&a, &b).unwrap();
  assert_eq!(merged.kind, Some(1));
  assert_eq!(merged.author, b.author);
  assert_eq!(merged.relays, ["wss://1.com/", "wss://2.com/"]);
  assert_eq!(merge_event_pointers(&b, &a).unwrap().author, b.author);
  let id_only = EventPointer::from("abc");
  assert_eq!(merge_event_pointers(&id_only, &b).unwrap(), b);
  assert!(is_event_pointer_same(&a, &id_only));
  assert!(is_event_pointer_same(&id_only, &b));
  assert!(!is_event_pointer_same(&a, &b));
  assert!(!is_event_pointer_same(
    &b,
    &EventPointer {
      author: Some("other".into()),
      ..b.clone()
    }
  ));
  let other = EventPointer {
    id: "def".into(),
    ..a.clone()
  };
  assert!(!is_event_pointer_same(&a, &other));
  assert_eq!(merge_event_pointers(&a, &other), Err(PointerMismatch));
  let hints = add_relay_hints_to_pointer(&b, &a.relays);
  assert_eq!(hints.relays, merged.relays);
  assert_eq!(hints.author, b.author);
  assert_eq!(b.relays, ["wss://2.com/"]);
}

#[test]
fn merging_profiles_and_addresses_requires_matching_keys_and_coordinates() {
  let mut a = address();
  a.relays = vec!["wss://a.com/".into()];
  let mut b = a.clone();
  b.relays = vec!["wss://b.com/".into()];
  let merged = merge_address_pointers(&a, &b).unwrap();
  assert_eq!(merged.relays, ["wss://a.com/", "wss://b.com/"]);
  assert!(is_address_pointer_same(&a, &b));
  for wrong in [
    AddressPointer {
      kind: 1,
      ..b.clone()
    },
    AddressPointer {
      identifier: "other".into(),
      ..b.clone()
    },
    AddressPointer {
      pubkey: ID.into(),
      ..b.clone()
    },
  ] {
    assert_eq!(merge_address_pointers(&a, &wrong), Err(PointerMismatch));
  }
  let first = ProfilePointer {
    pubkey: KEY.into(),
    relays: a.relays.clone(),
  };
  let second = ProfilePointer {
    pubkey: KEY.into(),
    relays: b.relays.clone(),
  };
  let joined = merge_profile_pointers(&first, &second).unwrap();
  assert_eq!(joined.relays, merged.relays);
  assert_eq!(
    merge_profile_pointers(&first, &ID.into()),
    Err(PointerMismatch)
  );
  assert_eq!(ProfilePointer::from(&first), first);
  let from_string = ProfilePointer::from(&first.pubkey);
  assert_eq!(
    add_relay_hints_to_pointer(&from_string, &first.relays),
    first
  );
  assert!(is_profile_pointer(&json!(first)));
  assert!(is_address_pointer(&json!(a)));
  assert!(is_event_pointer(&json!(reference())));
  assert!(!is_profile_pointer(&json!(a)));
  assert!(!is_profile_pointer(&json!(event(1))));
  assert!(!is_event_pointer(&Value::Null));
}

#[test]
fn relation_filters_and_pointer_matching_distinguish_id_author_and_coordinates() {
  let mut post = event(30023);
  post.tags.push(strings(&["d", "part:1"]));
  assert_eq!(ProfilePointer::from(&post).pubkey, post.pubkey);
  let reference = EventPointer::from(&post);
  assert_eq!(get_event_pointer_for_event(&post, vec![]), reference);
  let address = get_address_pointer_for_event(&post, hints()).unwrap();
  assert_eq!(address.identifier, "part:1");
  assert_eq!(
    get_pointer_for_event(&post, hints()),
    DecodeResult::Naddr(address.clone())
  );
  let note = event(1);
  assert!(get_address_pointer_for_event(&note, hints()).is_none());
  assert_eq!(
    get_pointer_for_event(&note, hints()),
    DecodeResult::Nevent(get_event_pointer_for_event(&note, hints()))
  );
  assert!(event_matches_pointer(&post, &post.id));
  assert!(event_matches_pointer(&post, &post));
  assert!(event_matches_pointer(&post, &reference));
  assert!(event_matches_pointer(&post, &address));
  assert!(!event_matches_pointer(
    &post,
    &EventPointer {
      author: Some("other".into()),
      ..reference.clone()
    }
  ));
  assert!(!event_matches_pointer(
    &post,
    &AddressPointer {
      identifier: "different".into(),
      ..address.clone()
    }
  ));
  let base = filter(json!({"kinds":[7],"#p":["mention"]}));
  let by_id = filter(json!({"kinds":[7],"#p":["mention"],"#e":[post.id]}));
  let by_address =
    filter(json!({"kinds":[7],"#p":["mention"],"#a":[get_replaceable_address(&post).unwrap()]}));
  assert_eq!(
    build_common_event_relation_filters(&base, &post),
    [by_id.clone(), by_address.clone()]
  );
  assert_eq!(
    build_common_event_relation_filters(&base, post.id.as_str()),
    std::slice::from_ref(&by_id)
  );
  assert_eq!(
    build_common_event_relation_filters(&base, &reference),
    [by_id]
  );
  assert_eq!(
    build_common_event_relation_filters(&base, &address),
    [by_address]
  );
  assert!(build_common_event_relation_filters(&base, "").is_empty());
}

#[test]
fn pointer_validation_rejects_bad_padding_wrong_lengths_and_missing_fields() {
  assert_eq!(parse_replaceable_address("30023", false), None);
  assert_eq!(get_event_pointer_from_q_tag(&strings(&["q", "bad"])), None);
  assert_eq!(decode_pointer("npub1q98xxwe"), None);
  assert_eq!(
    decode_pointer("npub1ppppppppppppppppppppppppppppppppppppppppppppppppppppah6tk7"),
    None
  );
  assert_eq!(nprofile_encode(&ProfilePointer::from("bad")), None);
  assert_eq!(nevent_encode(&EventPointer::from("bad")), None);
  assert_eq!(
    nevent_encode(&EventPointer {
      author: Some("bad".into()),
      ..reference()
    }),
    None
  );
}

#[test]
fn heterogeneous_relation_targets_support_direct_and_coordinate_lookups() {
  let post = event(30023);
  let reference = EventPointer::from(&post);
  let address = get_address_pointer_for_event(&post, vec![]).unwrap();
  let targets = [
    RelationTarget::Id(&post.id),
    RelationTarget::Event(&post),
    RelationTarget::EventPointer(&reference),
    RelationTarget::AddressPointer(&address),
  ];
  for (target, expected) in targets.into_iter().zip([1, 2, 1, 1]) {
    assert!(event_matches_pointer(&post, target));
    assert_eq!(
      build_common_event_relation_filters(&Filter::default(), target).len(),
      expected
    );
  }
}

#[test]
fn typed_nip19_references_validate_kind_checksum_and_wire_round_trips() {
  macro_rules! reference {
    ($ty:ty,$payload:expr,$wire:expr) => {{
      let encoded = <$ty>::encode($payload).unwrap();
      assert_eq!(&*encoded, $wire);
      assert_eq!(encoded, $wire.to_ascii_uppercase().parse().unwrap());
      assert_eq!(json!(encoded), $wire);
      assert_eq!(
        serde_json::from_value::<$ty>(json!($wire)).unwrap(),
        encoded
      );
      assert!(serde_json::from_value::<$ty>(json!(NOTE)).is_err());
      assert!(format!("{}x", $wire).parse::<$ty>().is_err());
      assert_eq!(String::from(encoded), $wire);
    }};
  }
  reference!(NPub, KEY, NPUB);
  reference!(NProfile, &profile(), NPROFILE);
  reference!(NEvent, &reference(), NEVENT);
  reference!(NAddr, &address(), NADDR);
  let profile_ref = NPub::encode(KEY).unwrap();
  assert_eq!(normalize_to_pubkey(&profile_ref).as_deref(), Some(KEY));
  assert!(NEvent::encode(&EventPointer::from("unknown")).is_none());
}

#[test]
fn address_kind_rejects_negative_and_nonnumeric_values_outside_the_wire_type() {
  for kind in ["-1", "not-a-number"] {
    let address = format!("{kind}:{KEY}:identifier");
    assert_eq!(parse_replaceable_address(&address, false), None);
    assert_eq!(parse_replaceable_address(&address, true), None);
  }
  assert_eq!(
    parse_replaceable_address(&format!("0:{KEY}:identifier"), true)
      .unwrap()
      .kind,
    0
  );
}

#[test]
fn address_kind_accepts_javascript_integer_prefixes_before_the_first_colon() {
  for (input, expected) in [
    ("  +30023trailing", 30023),
    ("\u{feff}0X1f", 31),
    ("+0x10tail", 16),
    ("0123.99", 123),
    ("1e3", 1),
  ] {
    let coordinate = format!("{input}:{KEY}:first:second");
    let parsed = parse_replaceable_address(&coordinate, true).unwrap();
    assert_eq!(parsed.kind, expected, "{input}");
    assert_eq!(parsed.identifier, "first:second");
  }
  for input in ["0x", "++23", "+-3", "0xZZ", ""] {
    assert!(parse_replaceable_address(&format!("{input}:{KEY}:slug"), true).is_none());
  }
}
