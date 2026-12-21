use super::*;

#[test]
fn named_tag_checks_require_two_fields_and_processing_skips_failed_parses() {
  let checks = [
    ("e", is_e_tag as fn(&[String]) -> bool),
    ("p", is_p_tag),
    ("r", is_r_tag),
    ("d", is_d_tag),
    ("a", is_a_tag),
    ("t", is_t_tag),
    ("q", is_q_tag),
  ];
  for (name, check) in checks {
    assert!(check(&strings(&[name, ""])));
    assert!(!check(&strings(&[name])));
    assert!(!check(&strings(&["other", "value"])));
  }
  assert!(is_name_value_tag(
    &strings(&["title", "article", "other"]),
    None
  ));
  assert!(!is_name_value_tag(&strings(&["title"]), None));
  let pubkey = "a".repeat(64);
  let tags = vec![
    strings(&["a", "bad coordinate"]),
    strings(&["e"]),
    strings(&["a", &format!("30000:{pubkey}:https://identifier.org/")]),
  ];
  assert_eq!(
    process_tags(&tags, get_address_pointer_from_a_tag),
    [AddressPointer {
      pubkey,
      identifier: "https://identifier.org/".into(),
      kind: 30000,
      relays: vec![]
    }]
  );
  assert_eq!(
    process_tags(&tags, |tag| is_a_tag(tag).then_some(tag)),
    [tags[0].as_slice(), tags[2].as_slice()]
  );
}

#[test]
fn tag_replacement_preserves_order_and_minimum_field_width() {
  assert_eq!(
    fill_and_trim_tag(&[Some("e"), None, None, Some("root"), None, Some("")], 2),
    ["e", "", "", "root"]
  );
  assert_eq!(fill_and_trim_tag(&[Some("d"), None, None], 2), ["d", ""]);
  let original = vec![strings(&["t", "Topic"]), strings(&["d", "1"])];
  let replacement = strings(&["t", "new"]);
  assert_eq!(
    ensure_singleton_tag(&original, replacement.clone(), false),
    original
  );
  assert_eq!(
    ensure_singleton_tag(&original, replacement.clone(), true),
    [replacement.clone(), original[1].clone()]
  );
  assert_eq!(
    ensure_singleton_tag(&[], replacement.clone(), true),
    std::slice::from_ref(&replacement)
  );
  assert_eq!(
    ensure_named_value_tag(&original, replacement.clone(), true).last(),
    Some(&replacement)
  );
  let extended = strings(&["t", "Topic", "more"]);
  assert_eq!(
    ensure_named_value_tag(&original, extended.clone(), false),
    original
  );
  assert_eq!(
    ensure_named_value_tag(&original, extended.clone(), true)[0],
    extended
  );
  assert_eq!(
    ensure_named_value_tag_by(
      &original,
      strings(&["t", "topic"]),
      true,
      str::eq_ignore_ascii_case
    )[0],
    ["t", "topic"]
  );
  assert_eq!(
    ensure_k_tag(&ensure_k_tag(&[], 42), 42),
    [strings(&["k", "42"])]
  );
}

#[test]
fn tags_round_trip_pointers_and_safely_drop_invalid_hints() {
  let note = event(30000);
  let relay = "wss://example.org/";
  let event_pointer = EventPointer {
    id: note.id.clone(),
    relays: vec![relay.into()],
    ..Default::default()
  };
  let profile = ProfilePointer {
    pubkey: note.pubkey.clone(),
    relays: vec![relay.into()],
  };
  let address = get_address_pointer_for_event(&note, vec![relay.into()]).unwrap();
  let reference = create_e_tag_from_event_pointer(&event_pointer);
  assert_eq!(
    get_event_pointer_from_e_tag(&reference),
    Some(event_pointer.clone())
  );
  assert_eq!(
    get_profile_pointer_from_p_tag(&create_p_tag_from_profile_pointer(&profile)),
    Some(profile.clone())
  );
  assert_eq!(
    get_address_pointer_from_a_tag(&create_a_tag_from_address_pointer(&address)),
    Some(address.clone())
  );
  let quote = EventPointer {
    author: Some(note.pubkey.clone()),
    ..event_pointer.clone()
  };
  assert_eq!(
    get_event_pointer_from_q_tag(&create_q_tag_from_event_pointer(&quote)),
    Some(quote.clone())
  );
  assert_eq!(
    get_event_pointer_from_q_tag(&strings(&["q", &note.id, "https://wrong.com", "bad"])),
    Some(note.id.clone().into())
  );
  assert_eq!(
    get_profile_pointer_from_p_tag(&strings(&["p", "bad"])),
    None
  );
  assert_eq!(get_event_pointer_from_e_tag(&[]), None);
  let bare = EventPointer::from(note.id.as_str());
  assert_eq!(
    create_e_tag_with_marker_from_event_pointer(&quote, "reply"),
    ["e", &note.id, relay, "reply", &note.pubkey]
  );
  let marked = ensure_marked_event_pointer_tag(&[], &quote, "root");
  assert_eq!(
    ensure_marked_event_pointer_tag(&marked, &bare, "root"),
    marked
  );
  assert_eq!(
    ensure_marked_event_pointer_tag(&marked, &bare, "reply").len(),
    2
  );
  assert_eq!(
    ensure_event_pointer_tag(&ensure_event_pointer_tag(&[], &bare), &event_pointer),
    [reference]
  );
  let quoted = ensure_quote_event_pointer_tag(&[], &quote);
  assert_eq!(ensure_quote_event_pointer_tag(&quoted, &bare), quoted);
  let public = ensure_profile_pointer_tag(&[], &profile);
  assert_eq!(public, [create_p_tag_from_profile_pointer(&profile)]);
  assert_eq!(
    ensure_marked_profile_pointer_tag(&public, &profile, "mention")[1],
    ["p", &note.pubkey, relay, "mention"]
  );
  let addresses = ensure_address_pointer_tag(&[], &address);
  assert_eq!(addresses, [create_a_tag_from_address_pointer(&address)]);
  assert_eq!(
    ensure_marked_address_pointer_tag(&addresses, &address, "root")[1][3],
    "root"
  );
}

#[test]
fn deletion_pointers_are_constrained_to_the_deleting_author() {
  let mut deletion = event(5);
  let own = format!("30000:{}:id", deletion.pubkey);
  let foreign = format!("30000:{}:id", "c".repeat(64));
  let id = "d".repeat(64);
  deletion.tags = vec![
    vec![],
    strings(&["e"]),
    strings(&["e", &id, "wss://relay.com"]),
    strings(&["e", "bad"]),
    strings(&["a", &own]),
    strings(&["a", &foreign]),
    strings(&["a", "malformed"]),
  ];
  assert_eq!(get_delete_ids(&deletion), [&id, "bad"]);
  assert_eq!(
    get_delete_address_strings(&deletion),
    [&own, &foreign, "malformed"]
  );
  assert_eq!(
    get_delete_event_pointers(&deletion),
    [EventPointer {
      id,
      author: Some(deletion.pubkey.clone()),
      relays: vec!["wss://relay.com/".into()],
      kind: None
    }]
  );
  assert_eq!(
    get_delete_address_pointers(&deletion),
    [parse_replaceable_address(&own, true).unwrap()]
  );
}

#[test]
fn nip10_markers_serialize_and_fill_the_fourth_field_when_present() {
  let event = event(30023);
  let pointer = EventPointer::from(event.id.as_str());
  let address = get_address_pointer_for_event(&event, vec![]).unwrap();
  for (marker, wire) in [
    (Nip10TagMarker::default(), ""),
    (Nip10TagMarker::Root, "root"),
    (Nip10TagMarker::Reply, "reply"),
    (Nip10TagMarker::Mention, "mention"),
  ] {
    assert_eq!(json!(marker), wire);
    assert_eq!(
      serde_json::from_value::<Nip10TagMarker>(json!(wire)).unwrap(),
      marker
    );
    let from_event = ensure_marked_event_pointer_tag(&[], &pointer, marker);
    assert_eq!(
      from_event[0],
      create_e_tag_with_marker_from_event_pointer(&pointer, marker)
    );
    let from_address = ensure_marked_address_pointer_tag(&[], &address, marker);
    for tag in [&from_event[0], &from_address[0]] {
      assert_eq!(tag.get(3).map_or("", String::as_str), wire);
      assert_eq!(tag.len(), if wire.is_empty() { 2 } else { 4 });
    }
  }
  assert!(serde_json::from_value::<Nip10TagMarker>(json!("invalid")).is_err());
}

#[test]
fn tag_inputs_borrow_the_same_fields_from_events_templates_and_lists() {
  let tag = strings(&["t", "rust"]);
  let mut event = event(1);
  event.tags.push(tag.clone());
  let template = EventTemplate {
    kind: 1,
    created_at: event.created_at,
    content: event.content.clone(),
    tags: event.tags.clone(),
  };
  let unsigned = UnsignedEvent {
    pubkey: event.pubkey.clone(),
    template: template.clone(),
  };
  let rumor = Rumor {
    id: event.id.clone(),
    pubkey: event.pubkey.clone(),
    template: template.clone(),
  };
  let owned = CachedEvent::from(event.clone());
  let wrapped = std::sync::Arc::new(owned.clone());
  let mut tags = vec![tag.clone()];
  let list = [tag.clone()];
  let checked = KnownEvent::<1>::try_from(event.clone()).unwrap();
  let checked_template = KnownEventTemplate::<1>::try_from(template.clone()).unwrap();
  let checked_unsigned = KnownUnsignedEvent::<1>::try_from(unsigned.clone()).unwrap();
  for source in [
    &event as &dyn AsTags,
    &template,
    &unsigned,
    &rumor,
    &owned,
    &wrapped,
    &tags,
    &list,
    &checked,
    &checked_template,
    &checked_unsigned,
  ] {
    assert_eq!(source.as_tags(), std::slice::from_ref(&tag));
    assert_eq!(get_tag_value(source, "t"), Some("rust"));
    assert!(has_name_value_tag(source, "t", "rust"));
    assert!(!is_protected_event(source));
  }
  assert_eq!(AsTags::as_tags(tags.as_slice()), list);
  assert_eq!(AsTags::as_tags(&&mut tags), list);
  assert_eq!(AsTags::as_tags(&&tags), list);
}
