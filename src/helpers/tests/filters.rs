use super::*;

#[test]
fn compiled_and_direct_checks_match_for_scalar_tag_and_time_constraints() {
  let mut note = event(1);
  note.tags = vec![
    vec![],
    strings(&["t"]),
    strings(&["t", "meme"]),
    strings(&["t", "cat"]),
    strings(&["t", "cat"]),
    strings(&["t", "black"]),
    strings(&["p", "alice"]),
    strings(&["E", "thread"]),
    strings(&["long", "extra"]),
  ];
  let full = json!({"ids":[note.id],"kinds":[1,2],"authors":[note.pubkey],"since":note.created_at,"until":note.created_at,"limit":0,"search":"ignored","order":"asc","&t":["meme","cat"],"#t":["meme","cat","white","black"],"&p":["alice"],"#E":["thread"]});
  let original = filter(full.clone());
  assert_eq!(json!(original), full);
  assert!(match_filter(&original, &note));
  assert!(compile_filter(&original)(&note));
  for (field, values) in [
    ("ids", json!([])),
    ("ids", json!(["bad"])),
    ("authors", json!(["bad"])),
    ("kinds", json!([0])),
    ("since", json!(note.created_at + 1)),
    ("until", json!(note.created_at - 1)),
    ("until", json!(0)),
    ("&t", json!([])),
    ("#t", json!([])),
    ("&t", json!(["cat", "missing"])),
    ("&t", json!(["missing"])),
    ("#t", json!(["cat", "white"])),
    ("&p", json!(["bob"])),
    ("#e", json!(["thread"])),
    ("&long", json!(["extra"])),
    ("#long", json!(["extra"])),
  ] {
    let mut modified = full.clone();
    modified[field] = values;
    let rejected = filter(modified);
    assert!(!match_filter(&rejected, &note), "{field}");
    assert!(!compile_filter(&rejected)(&note), "{field}");
  }
  for accepted in [
    full,
    json!({}),
    json!({"&t":["meme"],"#t":["meme"]}),
    json!({"#p":["bob","alice"]}),
    json!({"other":["unknown"]}),
    json!({"&t":["meme","cat"],"#t":["black"]}),
    json!({"&p":["alice"],"#t":["black","white"]}),
  ] {
    let f = filter(accepted);
    assert!(match_filter(&f, &note));
    assert!(compile_filter(&f)(&note));
  }
  let empty = event(1);
  assert!(!match_filter(&original, &empty));
  assert!(!compile_filter(&original)(&empty));
  let mut filters = vec![filter(json!({"kinds":[0]})), original];
  assert!(match_filters(&filters, &note));
  assert!(!match_filters(&filters, &empty));
  assert!(!match_filters(&[], &note));
  assert!(!compile_filters(&[])(&note));
  let snapshot = compile_filters(&filters);
  filters[1].tags.clear();
  filters[1].authors = Some(vec![]);
  assert!(!match_filters(&filters, &note));
  assert!(snapshot(&note));
  assert!(!snapshot(&empty));
}

#[test]
fn indexable_tag_sets_are_ascii_distinct_and_specific_to_the_event() {
  let mut note = event(1);
  note.tags = vec![
    vec![],
    strings(&["t"]),
    strings(&["a", ""]),
    strings(&["a", ""]),
    strings(&["A", "id:foo"]),
    strings(&["é", "name"]),
    strings(&["1", "digit"]),
    strings(&["ab", "long"]),
  ];
  assert_eq!(
    INDEXABLE_TAGS,
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
  );
  assert_eq!(
    get_indexable_tags(&note).into_iter().collect::<Vec<_>>(),
    ["a:", "A:id:foo"]
  );
  let mut copy = note.clone();
  copy.tags = vec![strings(&["t", "new"])];
  assert_eq!(
    get_indexable_tags(&copy).into_iter().collect::<Vec<_>>(),
    ["t:new"]
  );
  assert!(!match_filter(&filter(json!({"#A":["id:foo"]})), &copy));
}

#[test]
fn compiled_broad_filters_capture_all_memberships_by_value() {
  let mut note = event(1);
  note.tags.push(strings(&["t", "16"]));
  let mut f = Filter {
    kinds: Some((0..17).collect()),
    authors: Some(vec![note.pubkey.clone(); 17]),
    ids: Some(vec![note.id.clone(); 17]),
    ..Filter::default()
  };
  f.tags
    .insert("#t".into(), (0..17).map(|i| i.to_string()).collect());
  let matches = compile_filter(&f);
  assert!(matches(&note));
  f.tags.get_mut("#t").unwrap().clear();
  assert!(matches(&note));
  note.tags.clear();
  assert!(!matches(&note));
  note.tags = (17..100)
    .map(|v| vec!["t".to_string(), v.to_string()])
    .collect();
  assert!(!matches(&note));
  note.tags.push(strings(&["t", "4"]));
  assert!(matches(&note));
}

#[test]
fn and_tag_expansion_is_idempotent_and_preserves_or_requirements() {
  for unchanged in [json!({"kinds":[1],"#t":["meme"]}), json!({"&t":[]})] {
    let f = filter(unchanged);
    assert!(!has_and_tags(&f));
    assert!(is_filter_equal(&f, &add_and_tags_to_or_tags(&f)));
  }
  let original = filter(json!({"&t":["meme","cat","meme"],"#t":["black","meme"],"&p":["alice"]}));
  let expanded = add_and_tags_to_or_tags(&original);
  assert!(has_and_tags(&original));
  assert_eq!(original.tags["#t"], ["black", "meme"]);
  assert_eq!(expanded.tags["#t"], ["black", "meme", "cat"]);
  assert_eq!(expanded.tags["#p"], ["alice"]);
  assert_eq!(add_and_tags_to_or_tags(&expanded), expanded);
  assert!(!is_filter_equal(&original, &expanded));
  assert!(is_filter_equal(
    std::slice::from_ref(&expanded),
    &[add_and_tags_to_or_tags(&original)]
  ));
  let mut note = event(1);
  note.tags.push(strings(&["p", "alice"]));
  for value in ["meme", "cat", "black"] {
    note.tags.push(strings(&["t", value]));
    assert_eq!(match_filter(&original, &note), value == "black");
    assert_eq!(match_filter(&expanded, &note), value == "black");
    assert_eq!(compile_filter(&expanded)(&note), value == "black");
  }
}

#[test]
fn merging_filters_keeps_first_seen_memberships_and_truthy_time_bounds() {
  assert_eq!(merge_filters(&[]), Filter::default());
  let empty =
    filter(json!({"kinds":[],"#t":[],"search":"ignored","limit":0,"since":0,"until":0,"other":[]}));
  assert_eq!(json!(merge_filters(&[empty])), json!({"kinds":[],"#t":[]}));
  let bounds = [
    filter(json!({"limit":10,"since":100,"until":200})),
    filter(json!({"limit":20,"since":50,"until":150})),
    filter(json!({"limit":0,"since":0,"until":300})),
  ];
  assert_eq!(
    json!(merge_filters(&bounds)),
    json!({"limit":20,"since":50,"until":300})
  );
  for n in [0usize, 1, 8, 31, 32, 33, 64, 1000] {
    let values: Vec<_> = (0..n).map(|i| format!("value-{i}")).collect();
    let first: Vec<_> = values[..n.div_ceil(2)].iter().rev().collect();
    let expected: Vec<_> = first
      .iter()
      .copied()
      .chain(&values[n.div_ceil(2)..])
      .collect();
    for property in ["authors", "ids", "#t", "&t", "#long", "&long"] {
      let left = filter(json!({(property):([&first[..],&first[..]].concat())}));
      let right = filter(json!({(property):values}));
      let original = left.clone();
      let mut merged = merge_filters(&[left.clone(), right, left.clone()]);
      assert_eq!(json!(merged), json!({(property):expected}));
      merged.tags.clear();
      assert_eq!(left, original);
    }
  }
  let many:Vec<_>=(0..80).map(|i|filter(json!({"authors":[(i%40).to_string()],"ids":[((i+1)%40).to_string()],"#t":[(i%40).to_string()],"&t":[((i+2)%40).to_string()],"kinds":[i%40]}))).collect();
  let merged = merge_filters(&many);
  let ordered: Vec<_> = (0..40).map(|n| n.to_string()).collect();
  assert_eq!(merged.kinds.unwrap(), (0..40).collect::<Vec<u64>>());
  assert_eq!(merged.authors.unwrap(), ordered);
  assert_eq!(merged.tags["#t"], ordered);
  assert_eq!(merged.ids.unwrap(), [&ordered[1..], &ordered[..1]].concat());
  assert_eq!(merged.tags["&t"], [&ordered[2..], &ordered[..2]].concat());
}

#[test]
fn filter_kinds_preserve_first_zero_and_reject_unrepresentable_numbers() {
  for length in [8, 64] {
    let kinds = (0..=length).collect::<Vec<u64>>();
    let merged = merge_filters(&[
      filter(json!({"kinds": kinds})),
      filter(json!({"kinds": [0, 1]})),
    ]);
    assert_eq!(merged.kinds, Some(kinds));
  }
  for invalid in ["NaN", "null", "-0", "-1", "3.5"] {
    let wire = format!(r#"{{"kinds":[{invalid}]}}"#);
    assert!(serde_json::from_str::<Filter>(&wire).is_err(), "{wire}");
  }
}

#[test]
fn never_matching_filters_detect_only_explicitly_empty_selector_lists() {
  for fields in [
    json!({"ids":[]}),
    json!({"authors":[]}),
    json!({"kinds":[]}),
    json!({"#t":[]}),
    json!({"&t":[]}),
    json!({"kinds":[1],"#p":["alice"],"&t":[]}),
    json!({"#long":[]}),
    json!({"&":[]}),
  ] {
    let f = filter(fields);
    assert!(is_never_matching_filter(&f), "{f:?}");
  }
  for fields in [
    json!({}),
    json!({"since":0}),
    json!({"until":0}),
    json!({"#t":["a"]}),
    json!({"&t":["a"],"#t":["a"]}),
    json!({"kinds":[1],"authors":["alice"],"ids":["id"]}),
    json!({"other":[]}),
    json!({"#long":["ignored"]}),
  ] {
    let f = filter(fields);
    assert!(!is_never_matching_filter(&f), "{f:?}");
  }
}

#[test]
fn explicit_empty_lists_match_nothing_even_when_other_constraints_match() {
  let mut tagged = event(1);
  tagged.tags = vec![strings(&["t", "meme"])];
  let plain = event(1);
  for fields in [
    json!({"#t":[]}),
    json!({"&t":[]}),
    json!({"&t":["meme"],"#t":[]}),
    json!({"&t":[],"#t":[]}),
    json!({"&t":[],"#t":["meme"]}),
    json!({"&t":["meme"],"&p":[]}),
    json!({"ids":[]}),
    json!({"authors":[]}),
    json!({"kinds":[]}),
  ] {
    let mut f = filter(fields);
    let compiled = compile_filter(&f);
    for note in [&tagged, &plain] {
      assert!(!f.matches(note));
      assert!(!match_filter(&f, note));
      assert!(!compiled(note));
    }
    let filters = [f.clone(), filter(json!({"#t":["meme"]}))];
    assert!(match_filters(&filters, &tagged));
    assert!(compile_filters(&filters)(&tagged));
    assert!(!match_filters(&filters, &plain));
    assert!(!compile_filters(&filters)(&plain));
    f = Filter::default();
    assert!(match_filter(&f, &tagged));
    assert!(compile_filter(&f)(&tagged));
    assert!(!compiled(&tagged));
  }
  let unrelated = filter(json!({"#t":["cat"]}));
  assert!(!match_filter(&unrelated, &tagged));
  assert!(!compile_filter(&unrelated)(&tagged));
}

#[test]
fn an_or_selector_covered_by_and_values_still_matches_those_values() {
  let f = filter(json!({"&t":["a"],"#t":["a"]}));
  assert!(!is_never_matching_filter(&f));
  let mut note = event(1);
  let compiled = compile_filter(&f);
  assert!(!match_filter(&f, &note));
  assert!(!compiled(&note));
  note.tags.push(strings(&["t", "a"]));
  assert!(match_filter(&f, &note));
  assert!(compiled(&note));
}

#[test]
fn explicit_zero_time_bounds_are_inclusive_at_the_epoch() {
  for (fields, epoch_matches, later_matches) in [
    (json!({}), true, true),
    (json!({"until":0}), true, false),
    (json!({"since":0,"until":0}), true, false),
    (json!({"since":1}), false, true),
    (json!({"since":0}), true, true),
    (json!({"since":42,"until":42}), false, true),
    (json!({"since":43}), false, false),
    (json!({"until":41}), true, false),
  ] {
    let f = filter(fields);
    let compiled = compile_filter(&f);
    for (timestamp, expected) in [(0, epoch_matches), (42, later_matches)] {
      let mut note = event(1);
      note.created_at = timestamp;
      assert_eq!(match_filter(&f, &note), expected, "{f:?} at {timestamp}");
      assert_eq!(compiled(&note), expected, "{f:?} at {timestamp}");
    }
  }
}

#[test]
fn expanding_an_empty_or_selector_can_broaden_the_relay_filter_only() {
  let original = filter(json!({"&t":["meme"],"#t":[]}));
  let expanded = add_and_tags_to_or_tags(&original);
  assert_eq!(json!(expanded), json!({"&t":["meme"],"#t":["meme"]}));
  assert_eq!(json!(original), json!({"&t":["meme"],"#t":[]}));
  let mut note = event(1);
  note.tags.push(strings(&["t", "meme"]));
  assert!(!match_filter(&original, &note));
  assert!(!compile_filter(&original)(&note));
  assert!(match_filter(&expanded, &note));
  assert!(compile_filter(&expanded)(&note));
}
