use std::sync::Arc;

use regex::Regex;
use serde_json::{Value, json};

use super::{
  helpers::get_media_attachment_urls_from_content,
  markdown::{
    BlossomMdastLink, parse, remark_blossom_uris, remark_cashu_tokens, remark_nostr_mentions,
  },
  nast::{
    Content, Node, Replacement, Root, Rule, eol_metadata, find_and_replace, truncate_content,
  },
  text::*,
};
use crate::{
  Event,
  factory::{CachedTemplate, EventTemplate},
  helpers::{CachedEvent, IMAGE_EXT},
};

const HASH: &str = "b1674191a88ec5cdd733e4240a81803105dc412d6c6708d53ab94fc248f4f553";
const PUBKEY: &str = "ec4425ff5e9446080d2f70440188e3ca5d6da8713db7bdeef73d0ed54d9093f0";
const NPUB: &str = "npub180cvv07tjdrrgpa0j7j7tmnyl2yr6yr7l8j4s3evf6u64th6gkwsyjh6w6";
const INVOICE: &str = "lnbc100n1p5pjxjk9qypqqqdqqxqrrsssp54ttukd5xxy2nmdzf864yjereuf9v3pyzl66hpqgxa0e8fvlzf6aspp5z6twjtwde82ec7wfcqw2m63v48r6fyw78753wxh7zjlvuru7tapsp6c9lq6m4d55u9jkxuqpepdknnzznfu05wl73swyn52z3pnkzyxrlkqf3t5jkw2hq7ukasuh5wgazvfwkkzrf0aqk4k0zluzu4rx8wqq8sut0l";
const TOKEN: &str = "cashuAeyJ0b2tlbiI6W3sibWludCI6Imh0dHBzOi8vdGVzdG51dC5jYXNodS5zcGFjZSIsInByb29mcyI6W3sic2VjcmV0IjoiMTFhYmQxZjY1OWI1MzE5MjhjYTEwMmEyYjgxYzQ2MTQxYzY3NTg1MjU2ZmZmZGNlNzRiMWY4NWFmZWRkM2M2NiIsIkMiOiIwM2FmYjZiMzE5YjAyYzkyODc3ZjkxY2VjMjM4NmNiZjcwMzVhZDRkMWFiNWUzNmRjY2VkNDdjZWY4NDRjYzNiMWUiLCJhbW91bnQiOjgsImlkIjoiMDA5YTFmMjkzMjUzZTQxZSJ9XX1dLCJ1bml0Ijoic2F0In0";
const FIXTURES: &str = include_str!(concat!(
  env!("CARGO_MANIFEST_DIR"),
  "/tests/parity/content.json"
));

fn note(content: &str, tags: &[&[&str]]) -> Event {
  Event {
    content: content.into(),
    tags: tags
      .iter()
      .map(|t| t.iter().map(|s| s.to_string()).collect())
      .collect(),
    kind: 1,
    pubkey: PUBKEY.into(),
    created_at: 1700000000,
    id: HASH.into(),
    sig: String::new(),
  }
}

fn tree(values: &[&str]) -> Root {
  Root::new(values.iter().map(|s| Node::text(*s)).collect())
}

fn parsed(input: &str, steps: &[fn(&mut Root)]) -> Value {
  let root = get_parsed_content_with(input, None, &Transformers::new(steps), CacheKey::Default);
  json!(root.children)
}

#[test]
fn content_tree_preserves_event_or_template_and_uses_the_override() {
  let event = note("hello", &[&["t", "rust"]]);
  let root = create_event_content_tree(&event, Some("override"));
  assert_eq!(
    json!(root),
    json!({
      "type":"root","event":event,"children":[{"type":"text","value":"override"}]
    })
  );
  assert_eq!(create_text_note_ats("hello", Some("")), tree(&["hello"]));
  assert_eq!(
    create_event_content_tree(&event, None).children,
    [Node::text("hello")]
  );
  let template = EventTemplate {
    content: "#rust".into(),
    tags: event.tags,
    ..Default::default()
  };
  let root = get_parsed_content(&template);
  assert_eq!(json!(root.event), json!(template));
  assert_eq!(
    json!(root.children[0]),
    json!({"type":"hashtag","name":"rust","hashtag":"rust","tag":["t","rust"],"data":{"eol":true}})
  );
  let mut cached = CachedTemplate::new(template);
  let first = get_parsed_content(&mut cached);
  assert_eq!(first, root);
  assert!(Arc::ptr_eq(&first, &get_parsed_content(&mut cached)));
  assert!(remove_parsed_text_content(&mut cached));
  assert!(!Arc::ptr_eq(&first, &get_parsed_content(&mut cached)));
}

#[test]
fn content_cache_is_scoped_to_the_event_and_transformer_identity() {
  let mut event = CachedEvent::new(note("Hello #nostr", &[&["t", "nostr"]]));
  let first = get_parsed_content(&mut event);
  assert!(Arc::ptr_eq(
    &first,
    event.cache().get(TEXT_NOTE_CONTENT_SYMBOL).unwrap()
  ));
  assert!(Arc::ptr_eq(&first, &get_parsed_content(&mut event)));
  let custom = Transformers::new(&[hashtags]);
  let parse_custom = |event: &mut CachedEvent, steps: &Transformers| {
    get_parsed_content_with(event, None, steps, CacheKey::Default)
  };
  let other = parse_custom(&mut event, &custom);
  assert!(!Arc::ptr_eq(&first, &other));
  assert!(Arc::ptr_eq(
    &other,
    &parse_custom(&mut event, &custom.clone())
  ));
  assert!(!Arc::ptr_eq(
    &other,
    &parse_custom(&mut event, &Transformers::new(&[hashtags]))
  ));
  let override_root = get_parsed_content_with(
    &mut event,
    Some("Another note"),
    &TEXT_NOTE_TRANSFORMERS,
    CacheKey::Default,
  );
  assert_eq!(json!(override_root.children[0])["value"], "Another note");
  assert!(Arc::ptr_eq(&first, &get_parsed_content(&mut event)));
  let named = get_parsed_content_with(
    &mut event,
    Some("custom"),
    &custom,
    CacheKey::Named("my-key"),
  );
  assert!(Arc::ptr_eq(&named, event.cache().get("my-key").unwrap()));
  assert!(Arc::ptr_eq(
    &named,
    &get_parsed_content_with(&mut event, None, &custom, CacheKey::Named("my-key"))
  ));
  assert!(!Arc::ptr_eq(
    &first,
    &get_parsed_content_with(
      &mut event,
      None,
      &TEXT_NOTE_TRANSFORMERS,
      CacheKey::Disabled
    )
  ));
  assert!(remove_parsed_text_content(&mut event));
  assert!(!remove_parsed_text_content(&mut event));
  assert!(Arc::ptr_eq(&other, &parse_custom(&mut event, &custom)));
  assert!(!Arc::ptr_eq(&first, &get_parsed_content(&mut event)));
  assert!(!remove_parsed_text_content("text"));

  let many: Vec<_> = (0..64).map(|_| Transformers::default()).collect();
  for t in &many {
    parse_custom(&mut event, t);
  }
  assert!(Arc::ptr_eq(&other, &parse_custom(&mut event, &custom)));
  let weak_tree = Arc::downgrade(&parse_custom(&mut event, &many[0]));
  drop(many);
  parse_custom(&mut event, &Transformers::default());
  assert!(weak_tree.upgrade().is_none());
}

#[test]
fn hashtags_and_emojis_preserve_the_written_form_and_matching_tags() {
  assert_eq!(
    parsed("Hello #HaShTag", &[hashtags]),
    json!([
      {"type":"text","value":"Hello "},
      {"type":"hashtag","name":"HaShTag","hashtag":"hashtag"}
    ])
  );
  for (tags, expected) in [
    (vec![], Value::Null),
    (vec![&["t", "nostr"][..]], json!(["t", "nostr"])),
    (vec![&["t", "other"][..]], Value::Null),
  ] {
    let event = note("Hello (#Nostr).", &tags);
    let mut root = create_event_content_tree(&event, None);
    hashtags(&mut root);
    assert_eq!(root.children[0], Node::text("Hello ("));
    assert_eq!(json!(root.children[1])["tag"], expected);
    assert_eq!(root.children[2], Node::text(")."));
  }
  let event = note(
    "Hi :Smile: :unknown:",
    &[&["emoji", "smILE", "https://cdn.example/icon.jpg", "pack"]],
  );
  let mut root = create_event_content_tree(&event, None);
  emojis(&mut root);
  assert_eq!(
    json!(root.children),
    json!([
      {"type":"text","value":"Hi "},
      {"type":"emoji","tag":event.tags[0],"raw":":Smile:","url":"https://cdn.example/icon.jpg","code":"smile"},
      {"type":"text","value":" :unknown:"}
    ])
  );
  assert_eq!(truncate_content(&root, 4).children[..2], root.children[..2]);
  assert_eq!(
    parsed(":smile:", &[emojis]),
    json!([{"type":"text","value":":smile:"}])
  );
}

#[test]
fn blossom_uris_keep_raw_values_and_ordered_hints() {
  let uri =
    format!("blossom:{HASH}.png?xs=cdn.example.com&xs=blossom.primal.net&as={PUBKEY}&sz=184292");
  assert_eq!(
    parsed(&format!("here {uri} after"), &[blossom_uris]),
    json!([
      {"type":"text","value":"here "},
      {"type":"blossom","raw":uri,"sha256":HASH,"size":184292,"ext":"png",
      "servers":["cdn.example.com","blossom.primal.net"],"authors":[PUBKEY]},
      {"type":"text","value":" after"}
    ])
  );
  for ext in ["pdf", "bin"] {
    let raw = format!("blossom:{HASH}.{ext}");
    assert_eq!(
      parsed(&raw, &[blossom_uris]),
      json!([{
        "type":"blossom","raw":raw,"sha256":HASH,"ext":ext,"servers":[],"authors":[]
      }])
    );
    let root = get_parsed_content(&raw);
    assert!(truncate_content(&root, raw.len() - 1).children.is_empty());
  }
  for text in ["blossom:abc.pdf".to_string(), format!("blossom:{HASH}")] {
    assert_eq!(
      parsed(&text, &[blossom_uris]),
      json!([{"type":"text","value":text}])
    );
  }
}

#[test]
fn links_extract_ordered_media_and_preserve_double_slashes() {
  let hash = "a".repeat(64);
  let url = format!("https://example.com/a//{hash}.jpg");
  let urls = [
    format!("https://EXAMPLE.com:443/a//{hash}.jpg"),
    format!("https://bücher.example/{hash}.jpg"),
    format!("https://example.com/{hash}/../none.jpg"),
    format!("https://example.com/photo.jpg?hash={hash}"),
    format!("https://example.com:99999/{hash}.jpg"),
    url.clone(),
  ];
  assert_eq!(
    json!(get_media_attachment_urls_from_content(&urls.join(" "))),
    json!([
      {"url":url,"sha256":hash},{"url":url,"sha256":hash}
    ])
  );
  assert_eq!(
    parsed(&urls[0], &[links]),
    json!([{"type":"link","value":urls[0],"href":url}])
  );
  assert_eq!(
    parsed(&urls[4], &[links]),
    json!([{"type":"text","value":urls[4]}])
  );
  let input = format!("https://cdn.example/{HASH}/{hash}.JPG?unused={HASH}");
  assert_eq!(
    get_media_attachment_urls_from_content(&input)[0]
      .sha256
      .as_ref(),
    Some(&hash)
  );
}

#[test]
fn imeta_hydrates_only_matching_serialized_urls() {
  let cat = "https://example.com/cat.jpg";
  let dog = "https://example.com/dog.jpg";
  let event = note(
    &format!("{cat} and {dog}"),
    &[
      &[
        "imeta",
        "url https://EXAMPLE.com:443/cat.jpg",
        "blurhash old",
      ],
      &[
        "imeta",
        "url https://example.com/cat.jpg",
        "m image/jpeg",
        "dim 800x600",
        "blurhash LEHV6nWB2yk8pyo0adR*.7kCMdnj",
        "x abc123",
      ],
      &["imeta", "url malformed", "blurhash invalid"],
      &["imeta", "m image/gif"],
    ],
  );
  let mut root = create_event_content_tree(&event, None);
  links(&mut root);
  imeta_links(&mut root);
  assert_eq!(
    json!(root.children[0]),
    json!({
      "type":"link","value":cat,"href":cat,"metadata":{
        "url":cat,"type":"image/jpeg","dimensions":"800x600",
        "blurhash":"LEHV6nWB2yk8pyo0adR*.7kCMdnj","sha256":"abc123"
      }
    })
  );
  assert_eq!(
    json!(root.children[2]),
    json!({"type":"link","value":dog,"href":dog})
  );
  let normalized = note(
    cat,
    &[&[
      "imeta",
      "url https://EXAMPLE.com:443/cat.jpg",
      "blurhash normalized",
    ]],
  );
  assert_eq!(
    json!(get_parsed_content(&normalized).children[0])["metadata"]["blurhash"],
    "normalized"
  );
  let no_tags = note(cat, &[]);
  for mut value in [
    create_event_content_tree(&no_tags, None),
    create_event_content_tree(cat, None),
  ] {
    links(&mut value);
    let before = value.clone();
    imeta_links(&mut value);
    assert_eq!(value, before);
  }
  assert!(truncate_content(&root, 1).children.is_empty());
}

#[test]
fn galleries_keep_text_boundaries_and_accept_local_or_mixed_protocol_images() {
  let a = "https://example.com/image.png";
  let b = "http://example.com/image2.jpg";
  let c = "http://localhost:3000/asdf.jpeg";
  let d = "http://192.168.1.1/image.png";
  let e = "https://192.168.1.2/?filename=IMAGE.JPEG";
  let gallery_steps: &[fn(&mut Root)] = &[links, galleries];
  assert_eq!(
    parsed(&format!("Hello {a} {b}"), gallery_steps),
    json!([
      {"type":"text","value":"Hello "},{"type":"gallery","links":[a,b]}
    ])
  );
  assert_eq!(parsed(a, gallery_steps)[0]["type"], "link");
  assert_eq!(
    parsed(&format!("{a}\n{b}\n\nand\n{d} {e}"), gallery_steps),
    json!([
      {"type":"gallery","links":[a,b]},{"type":"text","value":"\n\nand\n"},{"type":"gallery","links":[d,e]}
    ])
  );
  assert_eq!(
    parsed(&format!("{c} {c}\n{c}\n{c}"), gallery_steps),
    json!([{"type":"gallery","links":[c,c,c,c]}])
  );
  let single = format!("{a} https://example.com {b}");
  assert_eq!(parsed(&single, gallery_steps), parsed(&single, &[links]));
  let root = get_parsed_content(&format!("{a} {b}"));
  assert!(
    truncate_content(&root, a.len() + b.len() - 1)
      .children
      .is_empty()
  );
  assert_eq!(truncate_content(&root, a.len() + b.len()), *root);
}

#[test]
fn blossom_galleries_are_optional_and_obey_custom_image_extensions() {
  let a = format!("blossom:{HASH}.png");
  let b = format!("blossom:{PUBKEY}.JPG");
  let c = "https://example.com/image.jpg";
  let mut tree = create_event_content_tree(&format!("{a} {b}"), None);
  blossom_uris(&mut tree);
  galleries(&mut tree);
  assert_eq!(tree.children.len(), 3);
  let options = GalleriesOptions {
    include_blossom: true,
  };
  galleries_with(&mut tree, IMAGE_EXT, options);
  assert_eq!(
    json!(tree.children),
    json!([{"type":"gallery","links":[a,b]}])
  );
  let steps = Transformers::new(&[blossom_uris, links])
    .with(move |tree| galleries_with(tree, IMAGE_EXT, options));
  let mixed = get_parsed_content_with(&format!("{a} {c}"), None, &steps, CacheKey::Disabled);
  assert_eq!(
    json!(mixed.children),
    json!([{"type":"gallery","links":[a,c]}])
  );
  let pdf = format!("blossom:{HASH}.pdf");
  let mut other = create_event_content_tree(&format!("{pdf} {pdf}"), None);
  steps.apply(&mut other);
  assert_eq!(other.children.len(), 3);
  galleries_with(&mut other, &[".pdf"], options);
  assert_eq!(other.children.len(), 1);
}

#[test]
fn nostr_mentions_decode_pointers_but_leave_urls_and_invalid_checksums_alone() {
  let invalid = format!("npub1{}", "q".repeat(58));
  let input = format!("nostr:{NPUB} {invalid} https://example.com/{NPUB}");
  let root = get_parsed_content(&input);
  assert_eq!(
    json!(root.children[0]),
    json!({
      "type":"mention","encoded":NPUB,"decoded":{
        "type":"npub","data":"3bf0c63fcb93463407af97a5e5ee64fa883d107ef9e558472c4eb9aaaefa459d"
      }
    })
  );
  assert_eq!(root.children[1], Node::text(format!(" {invalid} ")));
  assert!(matches!(root.children[2].content, Content::Link(_)));
  assert!(truncate_content(&root, 9).children.is_empty());
  assert_eq!(truncate_content(&root, 10).children[0], root.children[0]);
}

#[test]
fn optional_cashu_and_lightning_transformers_reject_malformed_input() {
  let input = format!("cashu:{TOKEN} lightning:{INVOICE}");
  let root = get_parsed_content(&input);
  assert!(matches!(root.children[0].content, Content::Text(_)));
  let mut root = create_event_content_tree(&input, None);
  cashu_tokens(&mut root);
  lightning_invoices(&mut root);
  let Content::Cashu(token) = &root.children[0].content else {
    panic!("Cashu token missing")
  };
  assert_eq!(token.raw, TOKEN);
  assert_eq!(token.token.unit, "sat");
  assert_eq!(token.token.proofs[0].amount, 8);
  assert!(!format!("{token:?}").contains(TOKEN));
  assert_eq!(root.children[1], Node::text(" "));
  let Content::Lightning(invoice) = &root.children[2].content else {
    panic!("invoice missing")
  };
  assert_eq!(invoice.invoice, INVOICE);
  assert_eq!(invoice.parsed.amount, 10000);
  assert!(truncate_content(&root, TOKEN.len() - 1).children.is_empty());
  assert_eq!(truncate_content(&root, TOKEN.len() + 1), root);
  let invalid = format!("cashuA{} lnbcinvalid", "x".repeat(100));
  assert_eq!(
    parsed(&invalid, &[cashu_tokens, lightning_invoices]),
    json!([{"type":"text","value":invalid}])
  );
}

#[test]
fn markdown_links_preserve_adjacent_text_positions_and_non_text_nodes() {
  assert!(BlossomMdastLink::from_uri("blossom:not-a-hash.png").is_none());
  assert!(BlossomMdastLink::from_uri(&format!("blossom:{HASH}")).is_none());
  let plain = parse("nothing here").unwrap();
  let mut tree = plain.clone();
  remark_blossom_uris(&mut tree);
  assert_eq!(tree, plain);
  assert!(tree["children"][0]["children"][0]["position"].is_object());
  let raw = format!("blossom:{HASH}.pdf");
  let mut tree = parse(&raw).unwrap();
  remark_blossom_uris(&mut tree);
  let link = BlossomMdastLink::from_uri(&raw).unwrap();
  assert_eq!(json!(link), tree["children"][0]["children"][0]);
  assert_eq!(
    tree["children"][0]["children"][0],
    json!({
      "type":"link","url":raw,
      "data":{"sha256":HASH,"ext":"pdf","servers":[],"authors":[]},
      "children":[{"type":"text","value":raw}]
    })
  );
  let uri = format!("blossom:{HASH}.png?xs=cdn.example.com&as={PUBKEY}&sz=184292");
  let mut tree = parse(&format!("see {uri} after")).unwrap();
  remark_blossom_uris(&mut tree);
  let children = &tree["children"][0]["children"];
  assert_eq!(children[0], json!({"type":"text","value":"see "}));
  assert_eq!(
    children[1]["data"],
    json!({
      "sha256":HASH,"ext":"png","size":184292,"servers":["cdn.example.com"],"authors":[PUBKEY]
    })
  );
  assert_eq!(children[2], json!({"type":"text","value":" after"}));

  let mut tree = parse(&format!("**nostr:{NPUB}** `{NPUB}`")).unwrap();
  remark_nostr_mentions(&mut tree);
  let children = &tree["children"][0]["children"];
  assert_eq!(children[0]["children"][0]["url"], format!("nostr:{NPUB}"));
  assert_eq!(children[0]["children"][0]["data"]["type"], "npub");
  assert_eq!(children[0]["children"][0]["children"], json!([]));
  assert_eq!(children[2]["type"], "inlineCode");
  let mut invalid = parse(&format!("npub1{}", "q".repeat(58))).unwrap();
  let original = invalid.clone();
  remark_nostr_mentions(&mut invalid);
  assert_eq!(invalid, original);
}

#[test]
fn markdown_cashu_links_decode_valid_tokens_and_skip_invalid_tokens() {
  let mut tree = parse(TOKEN).unwrap();
  remark_cashu_tokens(&mut tree);
  let link = &tree["children"][0]["children"][0];
  assert_eq!(link["type"], "link");
  assert_eq!(link["url"], format!("cashu:{TOKEN}"));
  assert_eq!(link["data"]["raw"], TOKEN);
  assert_eq!(link["data"]["token"]["unit"], "sat");
  assert_eq!(link["children"][0]["value"], TOKEN);
  let mut invalid = parse("cashuAinvalid").unwrap();
  let before = invalid.clone();
  remark_cashu_tokens(&mut invalid);
  assert_eq!(invalid, before);
  let mut malformed = parse(&format!("cashuA{}", "x".repeat(100))).unwrap();
  let before = malformed.clone();
  remark_cashu_tokens(&mut malformed);
  assert_eq!(malformed, before);
}

#[test]
fn eol_marks_line_endings_and_truncation_respects_utf16_and_newlines() {
  let mut root = tree(&["a", "\nb", "ok\n", "line", "last"]);
  eol_metadata(&mut root);
  assert_eq!(
    root
      .children
      .iter()
      .map(|n| n.data.is_some())
      .collect::<Vec<_>>(),
    [true, false, true, false, true]
  );
  assert_eq!(
    truncate_content(&tree(&["abcde\nxyz"]), 2).children,
    [Node::text("abcde")]
  );
  assert_eq!(
    truncate_content(&tree(&["abcde\nxyz"]), 5).children,
    [Node::text("abcde")]
  );
  assert_eq!(
    truncate_content(&tree(&["x💜yz"]), 3).children,
    [Node::text("x💜")]
  );
  assert_eq!(
    truncate_content(&tree(&["x💜yz"]), 2).children,
    [Node::text("x")]
  );
  let mut root = tree(&["#nostr next"]);
  hashtags(&mut root);
  let cut = truncate_content(&root, 7);
  assert_eq!(cut.children, [root.children[0].clone(), Node::text(" ")]);
  assert!(cut.truncated);
  assert!(!root.truncated);
  let nested = Root::new(vec![Node::nested(Vec::new())]);
  assert_eq!(truncate_content(&nested, 0), nested);
}

#[test]
fn nast_replacements_preserve_untouched_nodes_and_skip_insertions() {
  let mut root = tree(&["unmatched", "unmatched", "target"]);
  let first = if let Content::Text(t) = &root.children[0].content {
    t.value.as_ptr()
  } else {
    unreachable!()
  };
  find_and_replace(
    &mut root,
    &mut [Rule::new(&Regex::new("target").unwrap(), |_| {
      Replacement::Text("changed".into())
    })],
  );
  assert_eq!(root, tree(&["unmatched", "unmatched", "changed"]));
  assert!(matches!(&root.children[0].content,Content::Text(t) if t.value.as_ptr()==first));

  let mut root = tree(&["a", "a", "untouched", "a"]);
  let mut calls = 0;
  find_and_replace(
    &mut root,
    &mut [Rule::new(&Regex::new("a").unwrap(), |_| {
      calls += 1;
      Replacement::Many(vec![Node::text("a!"), Node::text("tag")])
    })],
  );
  assert_eq!(calls, 3);
  assert_eq!(
    root,
    tree(&["a!", "tag", "a!", "tag", "untouched", "a!", "tag"])
  );

  let mut root = tree(&["skip", "keep", "skip"]);
  find_and_replace(
    &mut root,
    &mut [Rule::new(&Regex::new("skip|keep").unwrap(), |caps| {
      if &caps[0] == "skip" {
        Replacement::Reject
      } else {
        Replacement::Text("changed".into())
      }
    })],
  );
  assert_eq!(root, tree(&["skip", "changed", "skip"]));
  let mut root = tree(&["remove", "aba", "remaining", "bb"]);
  find_and_replace(
    &mut root,
    &mut [
      Rule::new(&Regex::new("^remove$").unwrap(), |_| Replacement::Remove),
      Rule::new(&Regex::new("a").unwrap(), |_| Replacement::Text("A".into())),
      Rule::new(&Regex::new("b").unwrap(), |_| Replacement::Text("B".into())).first(),
    ],
  );
  assert_eq!(root, tree(&["A", "B", "A", "rem", "A", "ining", "B", "b"]));
}

#[test]
fn nast_replacements_visit_nested_and_mutated_siblings_in_order() {
  let mut root = Root::new(vec![
    Node::text("before"),
    Node::nested(tree(&["a", "untouched", "a"]).children),
    Node::text("a"),
  ]);
  find_and_replace(
    &mut root,
    &mut [Rule::new(&Regex::new("a").unwrap(), |_| {
      Replacement::Text("A".into())
    })],
  );
  assert_eq!(
    root.children[1].children,
    tree(&["A", "untouched", "A"]).children
  );
  assert_eq!(root.children[2], Node::text("A"));

  let mut root = tree(&["outer", "after"]);
  let mut visited = Vec::new();
  find_and_replace(
    &mut root,
    &mut [Rule::with_context(
      &Regex::new("outer|inner|after").unwrap(),
      |caps, siblings, index| {
        visited.push(caps[0].to_owned());
        if &caps[0] == "outer" {
          siblings[index].children = vec![Node::text("inner")];
        }
        Replacement::Text(caps[0].to_uppercase())
      },
    )],
  );
  assert_eq!(visited, ["outer", "inner", "after"]);
  assert_eq!(root, tree(&["OUTER", "AFTER"]));

  let mut root = tree(&["first", "later"]);
  find_and_replace(
    &mut root,
    &mut [Rule::with_context(
      &Regex::new("first|nested").unwrap(),
      |caps, siblings, _| {
        if &caps[0] == "first" {
          siblings[1].children = vec![Node::text("nested")];
        }
        Replacement::Text(caps[0].to_uppercase())
      },
    )],
  );
  assert_eq!(root.children[1].children, [Node::text("NESTED")]);
  let mut root = tree(&["first", "discarded"]);
  find_and_replace(
    &mut root,
    &mut [Rule::with_context(
      &Regex::new("first|next").unwrap(),
      |caps, siblings, _| {
        if &caps[0] == "first" {
          *siblings = vec![siblings[0].clone(), Node::text("next")];
        }
        Replacement::Text(caps[0].to_uppercase())
      },
    )],
  );
  assert_eq!(root, tree(&["FIRST", "NEXT"]));
  find_and_replace(
    &mut root,
    &mut [Rule::with_context(
      &Regex::new("FIRST").unwrap(),
      |_, siblings, _| {
        siblings.clear();
        Replacement::Remove
      },
    )],
  );
  assert!(root.children.is_empty());

  let mut root = tree(&["a"]);
  find_and_replace(
    &mut root,
    &mut [
      Rule::new(&Regex::new("a").unwrap(), |_| {
        Replacement::Node(Node::nested(vec![Node::text("b")]))
      }),
      Rule::new(&Regex::new("b").unwrap(), |_| Replacement::Text("B".into())),
    ],
  );
  assert_eq!(root.children[0].children, [Node::text("B")]);
  let original = root.clone();
  find_and_replace(
    &mut root,
    &mut [Rule::new(&Regex::new("B").unwrap(), |_| {
      Replacement::Reject
    })],
  );
  assert_eq!(root, original);
}

#[test]
fn nast_rejections_allow_overlaps_and_empty_matches_advance_safely() {
  let mut root = tree(&["ababa", "💜"]);
  find_and_replace(
    &mut root,
    &mut [Rule::new(&Regex::new("aba").unwrap(), |caps| {
      if caps.get(0).unwrap().start() == 0 {
        Replacement::Reject
      } else {
        Replacement::Text("hit".into())
      }
    })],
  );
  assert_eq!(root, tree(&["ab", "hit", "💜"]));
  let mut root = tree(&["💜"]);
  find_and_replace(
    &mut root,
    &mut [Rule::new(&Regex::new("").unwrap(), |_| {
      Replacement::Text("!".into())
    })],
  );
  assert_eq!(root, tree(&["!", "💜", "!"]));
  find_and_replace(
    &mut root,
    &mut [Rule::new(&Regex::new("!").unwrap(), |_| {
      Replacement::Text(String::new())
    })],
  );
  assert_eq!(root, tree(&["💜"]));
}

#[test]
fn content_matches_pinned_applesauce_trees_and_markdown_extensions() {
  let fixtures: Value = serde_json::from_str(FIXTURES).unwrap();
  assert_eq!(
    fixtures["revision"],
    "40060f5bc374c90fc6cba60fed01029f4f24b78a"
  );
  for case in fixtures["notes"].as_array().unwrap() {
    let output = if let Some(text) = case["input"].as_str() {
      get_parsed_content(text)
    } else {
      let template: EventTemplate = serde_json::from_value(case["input"].clone()).unwrap();
      get_parsed_content(&template)
    };
    assert_eq!(json!(*output), case["output"], "note {}", case["input"]);
  }
  for case in fixtures["optional"].as_array().unwrap() {
    let input = case["input"].as_str().unwrap();
    let mut root = create_event_content_tree(input, None);
    cashu_tokens(&mut root);
    lightning_invoices(&mut root);
    assert_eq!(json!(root), case["output"], "optional {input}");
  }
  // Rust opts in through the pipeline. Importing the optional JS modules
  // appends these same transformers to the runtime's default list.
  let extended = TEXT_NOTE_TRANSFORMERS
    .clone()
    .with(cashu_tokens)
    .with(lightning_invoices);
  for case in fixtures["extended"].as_array().unwrap() {
    let input = case["input"].as_str().unwrap();
    let root = get_parsed_content_with(input, None, &extended, CacheKey::Disabled);
    assert_eq!(json!(*root), case["output"], "extended {input}");
  }
  for case in fixtures["markdown"].as_array().unwrap() {
    let input = case["input"].as_str().unwrap();
    let mut root = parse(input).unwrap();
    remark_blossom_uris(&mut root);
    remark_nostr_mentions(&mut root);
    remark_cashu_tokens(&mut root);
    assert_eq!(root, case["output"], "markdown {input}");
  }
  for case in fixtures["truncate"].as_array().unwrap() {
    let input = case["input"].as_str().unwrap();
    let limit = case["limit"].as_u64().unwrap() as usize;
    let root = get_parsed_content(input);
    assert_eq!(
      json!(truncate_content(&root, limit)),
      case["output"],
      "truncate {input}"
    );
  }
  for case in fixtures["media"].as_array().unwrap() {
    let input = case["input"].as_str().unwrap();
    assert_eq!(
      json!(get_media_attachment_urls_from_content(input)),
      case["output"]
    );
  }
}

#[test]
fn seeded_tokens_and_note_trees_match_the_pinned_typescript_batches() {
  use crate::helpers::Tokens;
  use serde::Deserialize;
  use sha2::{Digest, Sha256};

  #[derive(Deserialize)]
  struct Batch {
    seed: u64,
    sha256: String,
  }

  #[derive(Deserialize)]
  #[serde(rename_all = "camelCase")]
  struct Samples {
    marks: Vec<String>,
    words: Vec<String>,
    event: EventTemplate,
    batch_size: usize,
    batches: Vec<Batch>,
  }

  fn draw<'a>(pool: &'a [String], state: &mut u64) -> &'a str {
    *state = (*state * 16807) % 2147483647;
    &pool[*state as usize % pool.len()]
  }

  let mut fixtures: Value = serde_json::from_str(FIXTURES).unwrap();
  let Samples {
    marks,
    words,
    mut event,
    batch_size,
    batches,
  } = serde_json::from_value(fixtures["samples"].take()).unwrap();
  assert_eq!(batch_size * batches.len(), 12_000);
  for Batch { seed, sha256 } in batches {
    let mut state = seed;
    let mut hash = Sha256::new();
    for i in 0..batch_size {
      let parts = (0..=i % 5)
        .map(|_| {
          [
            draw(&marks, &mut state),
            draw(&words, &mut state),
            draw(&marks, &mut state),
          ]
          .concat()
        })
        .collect::<Vec<_>>();
      event.content = parts.join(draw(&marks, &mut state));
      let mut captures = json!({});
      for (key, pattern) in [
        ("url", Tokens::URL),
        ("link", Tokens::LINK),
        ("hashtag", Tokens::HASHTAG),
        ("nostrLink", Tokens::NOSTR_LINK),
        ("emoji", Tokens::EMOJI),
        ("lightning", Tokens::LIGHTNING),
        ("cashu", Tokens::CASHU),
        ("blossom", Tokens::BLOSSOM),
      ] {
        let matches = pattern
          .find_iter(&event.content)
          .map(|m| m.as_str())
          .collect::<Vec<_>>();
        if !matches.is_empty() {
          captures[key] = json!(matches);
        }
      }
      let mut row = json!([event.content, captures, get_parsed_content(&event).children]);
      row.sort_all_objects();
      hash.update(serde_json::to_vec(&row).unwrap());
      hash.update(b"\n");
    }
    assert_eq!(hex::encode(hash.finalize()), sha256, "batch seed {seed}");
  }
}

#[test]
fn nast_repeated_node_references_replace_the_first_occurrence() {
  let shared = Node::text("a");
  let mut root = Root::new(vec![shared.clone(), shared]);
  let mut calls = 0;
  find_and_replace(
    &mut root,
    &mut [Rule::new(&Regex::new("a").unwrap(), |_| {
      calls += 1;
      if calls == 1 {
        Replacement::Reject
      } else {
        Replacement::Text("A".into())
      }
    })],
  );
  assert_eq!(calls, 3);
  assert_eq!(root, tree(&["A", "A"]));
}

#[test]
fn nast_kind_keys_match_serialization_for_every_public_node_type() {
  let input = format!(
    "text #tag :icon: {NPUB} https://site.test/a https://site.test/1.jpg https://site.test/2.png blossom:{HASH}.png"
  );
  let event = note(
    &input,
    &[&["emoji", "icon", "https://example.com/icon.png"]],
  );
  let mut children = get_parsed_content(&event).children.clone();
  let mut extra = create_event_content_tree(&format!("{TOKEN} {INVOICE}"), None);
  cashu_tokens(&mut extra);
  lightning_invoices(&mut extra);
  children.extend(extra.children);
  children.push(Node::nested(vec![]));
  let mut kinds = std::collections::BTreeSet::new();
  for node in children {
    assert_eq!(json!(node)["type"], node.kind());
    kinds.insert(node.kind());
  }
  assert_eq!(
    kinds.into_iter().collect::<Vec<_>>(),
    [
      "blossom",
      "cashu",
      "emoji",
      "gallery",
      "hashtag",
      "lightning",
      "link",
      "mention",
      "root",
      "text"
    ]
  );
}

#[test]
fn markdown_leaves_synthetic_nodes_without_source_positions_intact() {
  use ::markdown::mdast::{Node, Text};
  let synthetic = Node::Text(Text {
    value: "💡".to_owned(),
    position: None,
  });
  let before = json!(synthetic);
  assert_eq!(super::markdown::from_mdast("💡", synthetic), before);
}

#[test]
fn markdown_walks_existing_links_and_unknown_parent_nodes_without_losing_plugin_data() {
  let mut root = json!({
    "type": "root",
    "data": {"original": true},
    "children": [
      {"type":"link", "url":"https://site.test", "children":[{"type":"text","value":NPUB}]},
      {"type":"code", "value":NPUB},
      {"type":"extension", "data":{"x":1}, "children":[{"type":"text","value":format!("nostr:{NPUB}")}]}
    ]
  });
  remark_nostr_mentions(&mut root);
  let mention = json!({
    "type":"link", "url":format!("nostr:{NPUB}"), "children":[],
    "data":{"type":"npub","data":"3bf0c63fcb93463407af97a5e5ee64fa883d107ef9e558472c4eb9aaaefa459d"},
  });
  assert_eq!(
    root,
    json!({
      "type":"root",
      "data":{"original":true},
      "children":[
        {"type":"link","url":"https://site.test","children":[mention]},
        {"type":"code","value":NPUB},
        {"type":"extension", "data":{"x":1}, "children":[mention]}
      ]
    })
  );
}

#[test]
fn public_content_entry_points_cover_the_upstream_export_lists() {
  use crate::content::{helpers, markdown, nast, text};

  // Each upstream name must still resolve to an actual public Rust item.
  macro_rules! names {
    ($($name:literal => $item:expr),+ $(,)?) => {
      [$({ let _ = &$item; $name }),+]
    };
  }
  let fixtures: Value = serde_json::from_str(FIXTURES).unwrap();
  assert_eq!(
    fixtures["exports"],
    json!({
      "Helpers": names!("getMediaAttachmentURLsFromContent" => helpers::get_media_attachment_urls_from_content),
      "Markdown": names!(
        "remarkBlossomURIs" => markdown::remark_blossom_uris,
        "remarkNostrMentions" => markdown::remark_nostr_mentions,
      ),
      "Nast": names!(
        "eolMetadata" => nast::eol_metadata,
        "findAndReplace" => nast::find_and_replace,
        "truncateContent" => nast::truncate_content,
      ),
      "Text": names!(
        "TextNoteContentSymbol" => text::TEXT_NOTE_CONTENT_SYMBOL,
        "blossomURIs" => text::blossom_uris,
        "createEventContentTree" => text::create_event_content_tree("",None),
        "createTextNoteATS" => text::create_text_note_ats("",None),
        "emojis" => text::emojis,
        "galleries" => text::galleries,
        "getParsedContent" => text::get_parsed_content(""),
        "hashtags" => text::hashtags,
        "imetaLinks" => text::imeta_links,
        "links" => text::links,
        "nostrMentions" => text::nostr_mentions,
        "removeParsedTextContent" => text::remove_parsed_text_content(""),
        "textNoteTransformers" => text::TEXT_NOTE_TRANSFORMERS,
      ),
    })
  );
}
