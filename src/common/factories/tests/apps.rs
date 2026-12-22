use super::*;
use crate::{
  common::helpers::{self as common, ReportTargetType},
  helpers::{self as core, EncryptionMethod},
};
use op::napplet_handlers as handlers;

#[tokio::test]
async fn app_data_round_trips_public_and_private_json() {
  let data = serde_json::json!({"page":"grid"});
  let public = AppDataFactory::create("ui", data.clone(), None)
    .await
    .unwrap();
  assert_eq!(public.tags, tags![["d", "ui"]]);
  assert_eq!(public.content, data.to_string());
  let signer = Arc::new(PrivateKeySigner::new());
  let private = AppDataFactory::modify(&from_draft(public))
    .unwrap()
    .data(data.clone(), Some(EncryptionMethod::Nip44))
    .sign_with(signer.clone())
    .await
    .unwrap();
  assert_ne!(private.content, data.to_string());
  assert_eq!(
    signer
      .nip44_decrypt(&private.pubkey, &private.content)
      .await
      .unwrap(),
    data.to_string()
  );
}

#[tokio::test]
async fn app_handlers_replace_links_per_platform_and_restrict_sites() {
  let p = address(35128, "site");
  let handler = AppHandlerFactory::create(Some("app"))
    .metadata(Some(serde_json::json!({"name":"App"})))
    .kind(1)
    .kind(1)
    .kind(2)
    .remove_kind(2)
    .link("web", "old", Some("nevent"))
    .link("web", "new", Some("nevent"))
    .link("web", "generic", None)
    .latest(Some(p.clone()))
    .next(Some(p.clone()))
    .await
    .unwrap();
  let coord = core::get_replaceable_address_from_pointer(&p);
  assert_eq!(
    handler.tags,
    tags![
      ["d", "app"],
      ["k", "1"],
      ["web", "new", "nevent"],
      ["web", "generic"],
      ["latest", coord],
      ["next", coord]
    ]
  );
  assert_eq!(handler.content, r#"{"name":"App"}"#);
  let updated = AppHandlerFactory::modify(&from_draft(handler))
    .unwrap()
    .metadata(None)
    .remove_link("web", None)
    .latest(None)
    .next(None)
    .await
    .unwrap();
  assert_eq!(
    updated.tags,
    tags![["d", "app"], ["k", "1"], ["web", "new", "nevent"]]
  );
  assert!(updated.content.is_empty());
  assert!(!AppHandlerFactory::create(None).await.unwrap().tags[0][1].is_empty());
  assert!(
    AppHandlerFactory::create(Some("x"))
      .next(Some(address(15128, "")))
      .await
      .is_err()
  );
  assert!(AppHandlerFactory::modify(&event(31990)).is_err());
}

#[tokio::test]
async fn recommendations_distinguish_all_platforms_from_only_the_default() {
  let handler = address(31990, "app");
  let id = core::get_replaceable_address_from_pointer(&handler);
  let initial = AppRecommendationFactory::create(1)
    .handler(handler.clone(), None)
    .handler(handler.clone(), Some("web".into()))
    .handler(handler.clone(), Some("ios".into()))
    .handler(handler.clone(), Some("web".into()))
    .await
    .unwrap();
  assert_eq!(
    initial.tags,
    tags![
      ["d", "1"],
      ["a", id],
      ["a", id, "", "ios"],
      ["a", id, "", "web"]
    ]
  );
  let source = from_draft(initial);
  let removed = AppRecommendationFactory::modify(&source)
    .unwrap()
    .remove_default_handler(handler.clone())
    .remove_handler(handler.clone(), Some("web".into()))
    .await
    .unwrap();
  assert_eq!(removed.tags, tags![["d", "1"], ["a", id, "", "ios"]]);
  let empty = AppRecommendationFactory::modify(&source)
    .unwrap()
    .remove_handler(handler, None)
    .await
    .unwrap();
  assert_eq!(empty.tags, tags![["d", "1"]]);
  assert!(
    AppRecommendationFactory::create(0)
      .handler(address(30023, "x"), None)
      .await
      .is_err()
  );
}

#[test]
fn handler_inputs_cover_nip19_pins_manifests_and_invalid_references() {
  let mut named = address(35129, "editor");
  let coord = core::get_replaceable_address_from_pointer(&named);
  let root = address(15129, "");
  let pin = event(5129);
  let mut manifest = event(35129);
  manifest.tags = tags![["d", "editor"]];
  assert_eq!(
    handlers::create_napplet_handler_tag(&(&manifest).into()).unwrap(),
    ["a", &coord]
  );
  assert_eq!(
    handlers::create_napplet_handler_tag(&(&pin).into()).unwrap(),
    ["e", &pin.id, "", &pin.pubkey]
  );
  assert_eq!(
    handlers::create_napplet_handler_tag(&coord.clone().into()).unwrap(),
    ["a", &coord]
  );
  assert_eq!(
    handlers::create_napplet_handler_tag(&root.into()).unwrap(),
    ["a", &format!("15129:{}:", pin.pubkey)]
  );
  named.relays = vec!["wss://relay.example.com".into()];
  assert_eq!(
    handlers::create_napplet_handler_tag(&core::naddr_encode(&named).unwrap().into()).unwrap(),
    ["a", &coord, "wss://relay.example.com/"]
  );
  let p = EventPointer::from(&pin);
  assert_eq!(
    handlers::create_napplet_handler_tag(&core::nevent_encode(&p).unwrap().into()).unwrap(),
    ["e", &pin.id, "", &pin.pubkey]
  );
  assert_eq!(
    handlers::create_napplet_handler_tag(&pin.id.as_str().into()).unwrap(),
    ["e", &pin.id]
  );
  for input in [
    EventPointer::from(&manifest).into(),
    address(30023, "article").into(),
    address(35129, "").into(),
    (&event(1)).into(),
    "invalid".into(),
    EventPointer::from("bad").into(),
  ] {
    assert!(handlers::create_napplet_handler_tag(&input).is_err());
  }
}

#[tokio::test]
async fn napplet_preferences_preserve_fallback_order_and_unknown_tags() {
  assert!(NappletHandlersFactory::modify(&event(1)).is_err());
  let editor = address(35129, "editor");
  let mut viewer = address(35129, "viewer");
  let pin = event(5129);
  let e = core::get_replaceable_address_from_pointer(&editor);
  let v = core::get_replaceable_address_from_pointer(&viewer);
  let first = NappletHandlersFactory::create("profile")
    .handler(viewer.clone(), false)
    .prefer_handler(editor.clone(), false)
    .handler(pin.id.clone(), false)
    .intent_handler("edit", viewer.clone(), false)
    .intent_handler("edit", viewer.clone(), false)
    .prefer_intent_handler("napplet:profile/edit", editor.clone(), false)
    .modify_public_tags(|tags| tags.push(vec!["unknown".into()]))
    .await
    .unwrap();
  assert_eq!(
    first.tags,
    tags![
      ["d", "profile"],
      ["a", e],
      ["a", v],
      ["e", pin.id],
      ["i", "napplet:profile/edit", e],
      ["i", "napplet:profile/edit", v],
      ["unknown"]
    ]
  );
  let source = from_draft(first);
  viewer.relays = vec!["wss://relay.example.com".into()];
  let second = NappletHandlersFactory::modify(&source)
    .unwrap()
    .handler(viewer.clone(), false)
    .remove_handler(editor.clone(), false)
    .remove_intent_handler("edit", Some(viewer.clone().into()), false)
    .await
    .unwrap();
  assert_eq!(
    second.tags,
    tags![
      ["d", "profile"],
      ["a", v, "wss://relay.example.com/"],
      ["e", pin.id],
      ["i", "napplet:profile/edit", e],
      ["unknown"]
    ]
  );
  let cleared = NappletHandlersFactory::modify(&source)
    .unwrap()
    .remove_intent_handler("edit", None, false)
    .clear()
    .await
    .unwrap();
  assert_eq!(cleared.tags, tags![["d", "profile"], ["unknown"]]);
  assert!(cleared.content.is_empty());
  assert!(
    NappletHandlersFactory::create("profile")
      .intent_handler("napplet:other/edit", editor.clone(), false)
      .await
      .is_err()
  );
  let mut tags = vec![];
  assert!(
    handlers::add_napplet_intent_handler_tag(
      &mut tags,
      "napplet:profile/edit?q",
      &editor.clone().into()
    )
    .is_err()
  );
  assert!(
    handlers::prefer_napplet_intent_handler_tag(
      &mut tags,
      "napplet:profile/edit#q",
      &editor.clone().into()
    )
    .is_err()
  );
  let signer = Arc::new(PrivateKeySigner::new());
  let signed = NappletHandlersFactory::create("profile")
    .handler(viewer, false)
    .prefer_handler(&pin, true)
    .intent_handler("edit", editor, true)
    .sign_cached_with(signer.clone())
    .await
    .unwrap();
  assert_eq!(
    signed.tags,
    tags![["d", "profile"], ["a", v, "wss://relay.example.com/"]]
  );
  let private = signer
    .nip44_decrypt(&signed.pubkey, &signed.content)
    .await
    .unwrap();
  assert_eq!(
    serde_json::from_str::<Tags>(&private).unwrap(),
    tags![
      ["e", pin.id, "", pin.pubkey],
      ["i", "napplet:profile/edit", e]
    ]
  );
  let candidates = common::get_napplet_handler_candidates(&signed, "napplet:profile/edit");
  assert_eq!(
    candidates
      .iter()
      .map(|candidate| (candidate.hidden, candidate.intent))
      .collect::<Vec<_>>(),
    [(true, true), (true, false), (false, false)]
  );
}

#[tokio::test]
async fn report_reasons_survive_context_and_server_paths_are_literal() {
  let media = event(1);
  let hash = "c".repeat(64);
  let url = "https://site.com/file.jpg";
  let user = ReportFactory::create(media.pubkey.clone(), "spam")
    .content("spam account")
    .await
    .unwrap();
  assert_eq!(user.tags, tags![["p", media.pubkey, "spam"]]);
  let mut original = from_draft(user);
  original.tags.push(vec!["L".into(), "custom".into()]);
  let updated = ReportFactory::modify(&original)
    .unwrap()
    .report_event(&media, "illegal")
    .report_blob(&hash, &media, "malware")
    .report_user(media.pubkey.clone(), "other")
    .server(url)
    .server(url)
    .await
    .unwrap();
  assert_eq!(
    updated.tags,
    tags![
      ["L", "custom"],
      ["e", media.id, "illegal"],
      ["x", hash, "malware"],
      ["p", media.pubkey, "other"],
      ["server", url]
    ]
  );
  assert_eq!(original.tags[0][2], "spam");
  let removed = ReportFactory::modify(&from_draft(updated))
    .unwrap()
    .remove_server(url)
    .remove_target(ReportTargetType::Event, &media.id)
    .remove_target(ReportTargetType::User, &media.pubkey)
    .remove_target(ReportTargetType::Blob, &hash)
    .await
    .unwrap();
  assert_eq!(removed.tags, tags![["L", "custom"]]);
  let blob = ReportFactory::blob(&hash, &media, "spam").await.unwrap();
  assert_eq!(
    blob.tags,
    tags![["p", media.pubkey], ["e", media.id], ["x", hash, "spam"]]
  );
  let target = ReportEventTarget::from(&media);
  for input in [
    ReportTarget::from(&media),
    EventPointer::from(&media).into(),
    target.into(),
  ] {
    assert_eq!(
      ReportFactory::create(input, "other").await.unwrap().tags[1],
      ["e", &media.id, "other"]
    );
  }
  assert!(ReportFactory::create("bad", "spam").await.is_err());
  assert!(ReportFactory::create(&media, "invalid").await.is_err());
  assert!(
    ReportFactory::create(EventPointer::from(media.id.clone()), "spam")
      .await
      .is_err()
  );
  assert!(ReportFactory::blob("bad", &media, "spam").await.is_err());
  assert!(
    ReportFactory::create(&media, "other")
      .server("javascript:alert(1)")
      .await
      .is_err()
  );
  assert!(
    ReportFactory::create(&media, "other")
      .server("invalid")
      .await
      .is_err()
  );
}

#[tokio::test]
async fn nostr_web_token_claims_preserve_order_and_expiration_override() {
  let options = NostrWebTokenOptions {
    issuer: Some("issuer".into()),
    subject: Some("subject".into()),
    audiences: vec!["api.example.com".into()],
    issued_at: Some(100),
    expiration: Some(200),
    claims: [("scope".into(), vec!["upload".into(), "delete".into()])].into(),
    ..Default::default()
  };
  let draft = NostrWebTokenFactory::create(Some(options.clone()))
    .message("authorize upload")
    .await
    .unwrap();
  assert_eq!(draft.kind, 27519);
  assert_eq!(draft.content, "authorize upload");
  assert_eq!(
    draft.tags,
    tags![
      ["iss", "issuer"],
      ["sub", "subject"],
      ["aud", "api.example.com"],
      ["iat", 100],
      ["exp", 200],
      ["scope", "upload"],
      ["scope", "delete"]
    ]
  );
  let original = from_draft(draft);
  assert_eq!(
    NostrWebTokenOptions::from(common::parse_nostr_web_token_claims(&original).unwrap()),
    options
  );
  let mut changed = NostrWebTokenFactory::modify(&original)
    .unwrap()
    .audiences(vec!["cdn".into()])
    .issuer(None)
    .subject(None)
    .issued_at(None)
    .expiration(None)
    .remove_claim("scope", None)
    .message("new")
    .await
    .unwrap();
  assert_eq!(changed.content, "new");
  assert_eq!(changed.tags, tags![["aud", "cdn"]]);
  op::nostr_web_token::set_expiration(&mut changed, Some(300));
  assert_eq!(changed.tags[1], ["exp", "300"]);
  op::nostr_web_token::set_expiration(&mut changed, None);
  assert_eq!(changed.tags.len(), 1);
  assert!(NostrWebTokenFactory::modify(&event(1)).is_err());
}

#[tokio::test]
async fn nostr_web_token_audiences_and_custom_claims_can_repeat_or_clear() {
  let factory = NostrWebTokenFactory::create(None)
    .audiences(vec!["api".into()])
    .add_audience("api", true)
    .add_audience("cdn", false)
    .expiration(200)
    .not_before(90)
    .claim("scope", "upload")
    .add_claim("scope", "upload", true)
    .add_claim("scope", "delete", false)
    .add_claim("level", 3, true);
  assert_eq!(
    factory.clone().await.unwrap().tags,
    tags![
      ["aud", "api"],
      ["aud", "cdn"],
      ["exp", 200],
      ["nbf", 90],
      ["scope", "upload"],
      ["scope", "delete"],
      ["level", 3]
    ]
  );
  let filtered = factory
    .remove_audience("api")
    .remove_claim("scope", Some("upload"))
    .clear_claim("level");
  assert_eq!(
    filtered.clone().await.unwrap().tags,
    tags![
      ["aud", "cdn"],
      ["exp", 200],
      ["nbf", 90],
      ["scope", "delete"]
    ]
  );
  assert!(
    filtered
      .clear_audiences()
      .expiration(None)
      .not_before(None)
      .claim("scope", None)
      .await
      .unwrap()
      .tags
      .is_empty()
  );
}

#[tokio::test]
async fn invalid_handler_edits_leave_existing_public_and_hidden_entries_unchanged() {
  let mut tags = tags![["d", "profile"], ["unknown", "keep"]];
  let before = tags.clone();
  let bad = NappletHandlerInput::from("invalid");
  let identity = "napplet:profile/view";
  assert!(handlers::add_napplet_handler_tag(&mut tags, &bad).is_err());
  assert!(handlers::prefer_napplet_handler_tag(&mut tags, &bad).is_err());
  assert!(handlers::remove_napplet_handler_tag(&mut tags, &bad).is_err());
  assert!(handlers::add_napplet_intent_handler_tag(&mut tags, identity, &bad).is_err());
  assert!(handlers::prefer_napplet_intent_handler_tag(&mut tags, identity, &bad).is_err());
  assert!(handlers::remove_napplet_intent_handler_tag(&mut tags, identity, Some(&bad)).is_err());
  assert_eq!(tags, before);
  assert!(
    NappletHandlersFactory::create("profile")
      .intent_handler("napplet:other/view", address(35129, "viewer"), true)
      .with_signer(Arc::new(PrivateKeySigner::new()))
      .await
      .is_err()
  );
  assert!(
    AppRecommendationFactory::create(1)
      .remove_handler(address(30023, "x"), None)
      .await
      .is_err()
  );
}

#[tokio::test]
async fn report_targets_validate_blob_context_and_dispatch_explicit_variants() {
  let source = event(1);
  let hash = "c".repeat(64);
  let user = ReportFactory::create(ReportTarget::User(source.pubkey.clone()), "spam")
    .await
    .unwrap();
  assert_eq!(user.tags, tags![["p", source.pubkey, "spam"]]);
  let note = ReportFactory::create(ReportTarget::Event((&source).into()), "spam")
    .await
    .unwrap();
  assert_eq!(
    note.tags,
    tags![["p", source.pubkey], ["e", source.id, "spam"]]
  );
  for invalid in [
    ReportEventTarget {
      id: "bad".into(),
      pubkey: source.pubkey.clone(),
    },
    ReportEventTarget {
      id: source.id.clone(),
      pubkey: "bad".into(),
    },
  ] {
    assert!(
      ReportFactory::blob(&hash, invalid, "malware")
        .await
        .is_err()
    );
  }
}

#[tokio::test]
async fn optional_bulk_claims_and_audience_list_are_independent() {
  let opts = NostrWebTokenOptions {
    not_before: Some(3),
    ..Default::default()
  };
  let draft = NostrWebTokenFactory::create(Some(opts)).await.unwrap();
  assert_eq!(draft.tags, tags![["nbf", 3]]);
}

#[tokio::test]
async fn token_claims_accept_string_and_numeric_values_and_match_them_as_text() {
  let factory = NostrWebTokenFactory::create(None)
    .claim("level", 2)
    .claim("delta", -3_i64)
    .claim("count", 42_u32)
    .claim("limit", 9000_u64)
    .claim("ratio", 0.75)
    .claim("scope", "post".to_owned());
  assert_eq!(
    factory.clone().await.unwrap().tags,
    tags![
      ["level", "2"],
      ["delta", "-3"],
      ["count", "42"],
      ["limit", "9000"],
      ["ratio", "0.75"],
      ["scope", "post"]
    ]
  );
  let kept = factory
    .remove_claim("level", 2)
    .remove_claim("delta", Some("-3"))
    .remove_claim("count", None)
    .claim("limit", None)
    .remove_claim("ratio", "0.75")
    .remove_claim("scope", "other")
    .await
    .unwrap();
  assert_eq!(kept.tags, tags![["scope", "post"]]);

  let literal = "1e-8".to_owned();
  let numbers = NostrWebTokenFactory::create(None)
    .claim("zero", -0.0)
    .claim("max", 1e21)
    .add_claim("tiny", 1e-8, true)
    .add_claim("tiny", &literal, true)
    .add_claim("infinity", f64::INFINITY, true)
    .add_claim("ninf", f64::NEG_INFINITY, true)
    .claim("nan", f64::NAN)
    .claim("large", 9_007_199_254_740_993_u64);
  assert_eq!(
    numbers.clone().await.unwrap().tags,
    tags![
      ["zero", "0"],
      ["max", "1e+21"],
      ["tiny", "1e-8"],
      ["infinity", "Infinity"],
      ["ninf", "-Infinity"],
      ["nan", "NaN"],
      ["large", "9007199254740992"]
    ]
  );
  let removed = numbers.remove_claim("tiny", 1e-8).await.unwrap();
  assert!(!removed.tags.iter().any(|tag| tag[0] == "tiny"));
}
