use super::*;
use crate::{
  Event,
  content::nast::{Content, Link, Node},
  factory::{CachedTemplate, EventTemplate},
  helpers::CachedEvent,
  react::helpers::ExtraProps,
};
use parking_lot::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

fn text(ExtraProps { node }: ExtraProps<'_>) -> Option<String> {
  if let Content::Text(value) = &node.content {
    return Some(format!("<span>{}</span>", value.value));
  }
  None
}

fn components() -> ComponentMap<String> {
  ComponentMap::default().with("text", text)
}

fn link(value: &str, href: &str) -> Node {
  Node::new(Content::Link(Link {
    value: value.to_owned(),
    href: href.to_owned(),
    metadata: None,
  }))
}

#[test]
fn link_renderers_try_matching_urls_in_order_skip_failures_and_fall_back_to_original_text() {
  let calls = Arc::new(Mutex::new(Vec::new()));
  let failed = calls.clone();
  let decline = calls.clone();
  let accept = calls.clone();
  let fallback = calls.clone();
  let renderers: Vec<LinkRenderer<String>> = vec![
    Arc::new(move |_, _| {
      failed.lock().push("error");
      Err("unsupported".into())
    }),
    Arc::new(move |_, _| {
      decline.lock().push("skip");
      Ok(None)
    }),
    Arc::new(move |url, link| {
      accept.lock().push("preview");
      Ok((url.host_str() == Some("example.com")).then(|| format!("preview:{}", link.value)))
    }),
    Arc::new(move |_, _| {
      fallback.lock().push("decline");
      Ok(None)
    }),
  ];
  let renderer = build_link_renderer(renderers);
  let render = |node: &Node| renderer(ExtraProps { node });
  assert_eq!(render(&Node::text("plain")), None);
  assert_eq!(
    render(&link("invalid", "not a URL")).as_deref(),
    Some("invalid")
  );
  assert!(calls.lock().is_empty());
  assert_eq!(
    render(&link("link", "https://example.com")).as_deref(),
    Some("preview:link")
  );
  assert_eq!(*calls.lock(), ["error", "skip", "preview"]);
  calls.lock().clear();
  assert_eq!(
    render(&link("other", "https://other.example")).as_deref(),
    Some("other")
  );
  assert_eq!(*calls.lock(), ["error", "skip", "preview", "decline"]);
}

#[test]
fn nast_render_keys_count_each_kind_separately_and_skip_absent_or_empty_components() {
  let root = Root::new(vec![
    Node::text("A"),
    Node::nested(vec![]),
    Node::text("B"),
    link("first", "https://example.com"),
    Node::text("C"),
  ]);
  assert_eq!(
    text(ExtraProps {
      node: &root.children[1]
    }),
    None
  );
  let link_handlers: Vec<LinkRenderer<String>> = vec![];
  let map = components().with("link", build_link_renderer(link_handlers));
  let rendered = render_nast(&root, &map);
  assert_eq!(
    rendered.iter().map(|r| r.key.as_str()).collect::<Vec<_>>(),
    ["text-0", "text-1", "link-0", "text-2"]
  );
  assert_eq!(rendered[1].value, "<span>B</span>");
  assert_eq!(rendered[2].value, "first");
  let hidden = map.with("text", |node| text(node).filter(|s| s != "<span>B</span>"));
  let rendered = render_nast(&root, &hidden);
  assert_eq!(
    rendered.iter().map(|r| r.key.as_str()).collect::<Vec<_>>(),
    ["text-0", "link-0", "text-2"]
  );
}

#[test]
fn render_hook_memoizes_tree_identity_and_ordered_component_names_and_clears_on_absence() {
  let root = Arc::new(Root::new(vec![Node::text("A")]));
  let map = components();
  let mut memo = RenderMemo::default();
  let first = use_render_nast(&mut memo, Some(root.clone()), &map).unwrap();
  let again = use_render_nast(&mut memo, Some(root.clone()), &components()).unwrap();
  assert!(Arc::ptr_eq(&again, &first));
  let replacement = use_render_nast(&mut memo, Some(Arc::new((*root).clone())), &map).unwrap();
  assert!(!Arc::ptr_eq(&replacement, &first));
  let prior = use_render_nast(&mut memo, Some(root.clone()), &map).unwrap();
  let changed = use_render_nast(
    &mut memo,
    Some(root.clone()),
    &ComponentMap::<String>::default(),
  )
  .unwrap();
  assert!(changed.is_empty());
  assert!(!Arc::ptr_eq(&prior, &changed));
  assert!(use_render_nast(&mut memo, None, &map).is_none());
  let restored = use_render_nast(&mut memo, Some(root), &map).unwrap();
  assert_eq!(restored, prior);
  assert!(!Arc::ptr_eq(&restored, &prior));
}

#[test]
fn rendered_content_reuses_truncated_output_and_updates_for_content_and_length_changes() {
  let map = components();
  let mut memo = RenderedContent::default();
  let mut render = |text: &str, max_length| {
    let opts = RenderOptions {
      cache_key: CacheKey::Disabled,
      max_length: Some(max_length),
      ..Default::default()
    };
    use_rendered_content(&mut memo, Some(text.into()), &map, &opts).unwrap()
  };
  let first = render("hello world", 5);
  assert_eq!(first[0].value, "<span>hello</span>");
  assert!(Arc::ptr_eq(&first, &render("hello world", 5)));
  assert_eq!(render("hello world", 3)[0].value, "<span>hel</span>");
  assert_eq!(render("other words", 3)[0].value, "<span>oth</span>");
  let full = render("other words", 0);
  assert_eq!(full[0].value, "<span>other words</span>");
  assert!(Arc::ptr_eq(&full, &render("other words", 64)));
  let opts = RenderOptions::default();
  assert!(use_rendered_content(&mut memo, Some("".into()), &map, &opts).is_none());
  assert!(use_rendered_content(&mut memo, None, &map, &opts).is_none());
}

#[test]
fn content_hook_uses_event_and_template_caches_and_reparses_changed_options() {
  let mut memo = RenderedContent::default();
  let map = components();
  let counter = Arc::new(AtomicUsize::new(0));
  let parsing = counter.clone();
  let transformers = Transformers::default().with(move |_| {
    parsing.fetch_add(1, Ordering::SeqCst);
  });
  let mut opts = RenderOptions {
    cache_key: CacheKey::Disabled,
    transformers: Some(Arc::new(transformers)),
    ..Default::default()
  };
  let template = EventTemplate {
    content: "template".into(),
    ..Default::default()
  };
  let event = Event {
    id: "event".into(),
    pubkey: "key".into(),
    kind: 1,
    tags: vec![],
    content: "event".into(),
    created_at: 1,
    sig: String::new(),
  };
  let mut cached_event = CachedEvent::new(event.clone());
  let mut cached_template = CachedTemplate::new(template.clone());

  let t = use_rendered_content(&mut memo, Some((&template).into()), &map, &opts).unwrap();
  assert_eq!(t[0].value, "<span>template</span>");
  let again = use_rendered_content(&mut memo, Some((&template).into()), &map, &opts).unwrap();
  assert!(Arc::ptr_eq(&t, &again));
  let same =
    use_rendered_content(&mut memo, Some((&mut cached_template).into()), &map, &opts).unwrap();
  assert!(Arc::ptr_eq(&t, &same));
  let e = use_rendered_content(&mut memo, Some((&event).into()), &map, &opts).unwrap();
  assert_eq!(e[0].value, "<span>event</span>");
  let again = use_rendered_content(&mut memo, Some((&event).into()), &map, &opts).unwrap();
  assert!(Arc::ptr_eq(&e, &again));
  let same =
    use_rendered_content(&mut memo, Some((&mut cached_event).into()), &map, &opts).unwrap();
  assert!(Arc::ptr_eq(&e, &same));
  assert_eq!(counter.load(Ordering::SeqCst), 2);

  opts.content = Some("override".into());
  opts.cache_key = CacheKey::Named("react-override");
  let overridden =
    use_rendered_content(&mut memo, Some((&mut cached_event).into()), &map, &opts).unwrap();
  assert_eq!(overridden[0].value, "<span>override</span>");
  assert_eq!(counter.load(Ordering::SeqCst), 3);
  let mut other = RenderedContent::default();
  let restored =
    use_rendered_content(&mut other, Some((&mut cached_event).into()), &map, &opts).unwrap();
  assert_eq!(restored, overridden);
  assert_eq!(counter.load(Ordering::SeqCst), 3);
  opts.cache_key = CacheKey::Disabled;
  let fresh =
    use_rendered_content(&mut memo, Some((&mut cached_event).into()), &map, &opts).unwrap();
  assert_eq!(fresh, overridden);
  assert_eq!(counter.load(Ordering::SeqCst), 4);
  opts.transformers = Some(Arc::new(Transformers::default().with(|root| {
    root.children = vec![Node::text("changed")];
  })));
  let changed = use_rendered_content(&mut memo, Some((&event).into()), &map, &opts).unwrap();
  assert_eq!(changed[0].value, "<span>changed</span>");
}

#[test]
fn rendered_content_keeps_equal_wire_templates_with_separate_private_caches_isolated() {
  let wire = EventTemplate {
    content: "wire".into(),
    ..Default::default()
  };
  let mut first = CachedTemplate::new(wire.clone());
  let mut second = CachedTemplate::new(wire.clone());
  let mut options = RenderOptions {
    cache_key: CacheKey::Named("account-view"),
    max_length: Some(3),
    ..Default::default()
  };
  for (template, text) in [(&mut first, "first"), (&mut second, "second")] {
    get_parsed_content_with(
      template,
      Some(text),
      &TEXT_NOTE_TRANSFORMERS,
      options.cache_key,
    );
  }
  let mut memo = RenderedContent::default();
  let map = components();
  let a = use_rendered_content(&mut memo, Some((&mut first).into()), &map, &options).unwrap();
  assert_eq!(a[0].value, "<span>fir</span>");
  let again = use_rendered_content(&mut memo, Some((&mut first).into()), &map, &options).unwrap();
  assert!(Arc::ptr_eq(&a, &again));
  let b = use_rendered_content(&mut memo, Some((&mut second).into()), &map, &options).unwrap();
  assert_eq!(b[0].value, "<span>sec</span>");
  let plain = use_rendered_content(&mut memo, Some((&wire).into()), &map, &options).unwrap();
  assert_eq!(plain[0].value, "<span>wir</span>");
  let restored =
    use_rendered_content(&mut memo, Some((&mut first).into()), &map, &options).unwrap();
  assert_eq!(restored, a);
  options.cache_key = CacheKey::Default;
  let default = use_rendered_content(&mut memo, Some((&mut first).into()), &map, &options).unwrap();
  assert_eq!(default, plain);
  options.content = Some("custom".into());
  let custom = use_rendered_content(&mut memo, Some((&mut first).into()), &map, &options).unwrap();
  assert_eq!(custom[0].value, "<span>cus</span>");
  options.content = Some("replacement".into());
  let replacement =
    use_rendered_content(&mut memo, Some((&mut first).into()), &map, &options).unwrap();
  assert_eq!(replacement[0].value, "<span>rep</span>");
}

#[test]
fn rendered_content_overrides_the_link_component_with_custom_handlers() {
  let handlers: Vec<LinkRenderer<String>> = vec![Arc::new(|url, _| {
    Ok(Some(format!("host={}", url.host_str().unwrap())))
  })];
  let opts = RenderOptions {
    link_renderers: Some(handlers.into()),
    ..Default::default()
  };
  let map = components().with("link", text);
  let mut memo = RenderedContent::default();
  let rendered =
    use_rendered_content(&mut memo, Some("https://example.com".into()), &map, &opts).unwrap();
  assert_eq!(rendered.len(), 1);
  assert_eq!(rendered[0].key, "link-0");
  assert_eq!(rendered[0].value, "host=example.com");
}
