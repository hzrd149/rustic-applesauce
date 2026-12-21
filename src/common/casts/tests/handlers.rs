use super::manifests::site;
use super::*;
use crate::helpers::{
  ProfilePointer, get_address_pointer_for_event, lock_hidden_tags, set_hidden_tags_cache,
};

#[test]
fn app_rankings_count_one_vote_per_author_and_only_resolve_loaded_handlers() {
  let a = event(1, 31990, &[&["d", "a"], &["k", "30023"]]);
  let b = event(2, 31990, &[&["d", "b"], &["k", "30023"]]);
  let note = event(3, 31990, &[&["d", "note"], &["k", "1"]]);
  let addr_a = format!("31990:{ALICE}:a");
  let addr_b = format!("31990:{ALICE}:b");
  let bob = by(
    event(
      4,
      31989,
      &[
        &["d", "30023"],
        &["a", &addr_a, "", "web"],
        &["a", &addr_a, "", "ios"],
        &["a", &addr_b],
      ],
    ),
    BOB,
  );
  let carol = by(event(5, 31989, &[&["d", "30023"], &["a", &addr_b]]), CAROL);
  let missing = by(
    event(
      6,
      31989,
      &[&["d", "1"], &["a", &format!("31990:{ALICE}:unknown")]],
    ),
    BOB,
  );
  let store = seeded(&[&a, &b, &note, &bob, &missing]);
  assert_eq!(snapshot(m::app_handlers_model(&store, 1)), [note]);
  assert_eq!(
    snapshot(m::app_recommendations_model(
      &store,
      30023,
      Some(&[BOB.into()])
    )),
    std::slice::from_ref(&bob)
  );
  assert!(
    snapshot(m::app_recommendations_model(
      &store,
      30023,
      Some(&[CAROL.into()])
    ))
    .is_empty()
  );
  assert!(snapshot(m::recommended_app_handlers_model(&store, 42, None)).is_empty());
  assert!(snapshot(m::recommended_app_handlers_model(&store, 1, None)).is_empty());
  let ranked = probe(m::recommended_app_handlers_model(
    &store,
    30023,
    Some(&[BOB.into(), CAROL.into()]),
  ));
  assert_eq!(ranked.last()[0].handler, a);
  store.add(carol).unwrap();
  let ranked = ranked.last();
  assert_eq!(ranked.len(), 2);
  assert_eq!(ranked[0].handler, b);
  assert_eq!(ranked[1].handler, a);
  assert_eq!(ranked[0].recommenders, [CAROL, BOB]);
  assert_eq!(ranked[1].recommenders, [BOB]);
  assert_eq!(
    snapshot(m::user_app_handlers_model(
      &store,
      ProfilePointer::from(ALICE)
    ))
    .len(),
    3
  );
  assert_eq!(
    snapshot(m::user_app_recommendations_model(&store, BOB)),
    [missing, bob]
  );
}

#[test]
fn app_handlers_link_notes_profiles_and_sites_preserving_empty_recommendation_slots() {
  let site_address = format!("35128:{ALICE}:app");
  let app_address = format!("31990:{ALICE}:app");
  let handler = event(
    1,
    31990,
    &[&["d", "app"], &["k", "1"], &["latest", &site_address]],
  );
  let named = site(2, 35128, &[&["d", "app"], &["app", &app_address]]);
  let rec = event(
    3,
    31989,
    &[
      &["d", "1"],
      &["a", &app_address, "", "web"],
      &["a", &format!("31990:{ALICE}:missing")],
    ],
  );
  let profile = text(event(4, 0, &[]), r#"{"name":"Author"}"#);
  let store = seeded(&[&handler, &named, &rec, &profile]);
  assert!(AppHandler::new(event(5, 1, &[]), &store).is_err());
  let cast = AppHandler::new(handler.clone(), &store).unwrap();
  assert_eq!(cast.identifier(), "app");
  assert_eq!(
    cast.pointer(),
    get_address_pointer_for_event(&handler, vec![]).unwrap()
  );
  assert_eq!(cast.supported_kinds(), [1]);
  assert_eq!(cast.latest_pointer().unwrap().identifier, "app");
  assert_eq!(cast.next_pointer(), None);
  assert_eq!(snapshot(cast.latest()).unwrap().event, named);
  assert_eq!(snapshot(cast.next()), None);
  assert_eq!(snapshot(cast.nsites())[0].event, named);
  assert_eq!(snapshot(m::app_nsites_model(&store, &handler)), [named]);
  assert!(cast.platforms().is_empty());
  assert_eq!(cast.metadata(), None);
  assert_eq!(snapshot(cast.metadata_stream()).unwrap()["name"], "Author");
  let template = "https://app.test/<bech32>";
  let rich = text(
    event(6, 31990, &[&["d", "rich"], &["web", template, "npub"]]),
    r#"{"name":"App","picture":"https://app.test/icon","about":"Read"}"#,
  );
  let rich = AppHandler::new(rich, &store).unwrap();
  assert_eq!(snapshot(rich.metadata_stream()).unwrap()["name"], "App");
  assert_eq!(rich.name(), "App");
  assert_eq!(rich.description().as_deref(), Some("Read"));
  assert_eq!(rich.picture().as_deref(), Some("https://app.test/icon"));
  assert_eq!(rich.platforms(), ["web"]);
  assert_eq!(rich.links(None)[0].url, template);
  assert_eq!(rich.link_template(None, Some("npub")), Some(template));
  assert!(
    rich
      .link(ProfilePointer::from(ALICE), Some("ios"))
      .unwrap()
      .starts_with("https://app.test/npub1")
  );
  let author = cast_user(ALICE, &store).unwrap();
  assert_eq!(snapshot(author.app_handlers())[0].event, handler);
  assert_eq!(snapshot(author.app_recommendations())[0].event, rec);
  let note = Note::new(event(7, 1, &[&["client", "App", &app_address]]), &store).unwrap();
  assert_eq!(note.client().unwrap().name, "App");
  assert_eq!(snapshot(note.client_stream()).unwrap().event, handler);
  assert_eq!(
    snapshot(Note::new(event(8, 1, &[]), &store).unwrap().client_stream()),
    None
  );
  let rec = AppRecommendation::new(rec, &store).unwrap();
  assert_eq!(rec.supported_kind(), Some(1));
  assert_eq!(rec.handlers()[0].platform.as_deref(), Some("web"));
  let handlers = snapshot(rec.handlers_stream());
  assert_eq!(handlers[0].as_ref().unwrap().event, handler);
  assert_eq!(handlers[1], None);
  let empty = AppRecommendation::new(event(9, 31989, &[&["d", "1"]]), &store).unwrap();
  assert!(snapshot(empty.handlers_stream()).is_empty());
}

const EDIT: &str = "napplet:profile/edit";
fn target(n: u64, name: &str, edit: bool) -> Event {
  let mut app = text(
    event(n, 35129, &[&["d", name], &["x", ALICE], &["z", "profile"]]),
    name,
  );
  if edit {
    app.tags.extend(tags(&[&["i", EDIT]]));
  }
  app
}

#[test]
fn napplet_rankings_exclude_private_preferences_and_unsupported_conventions() {
  let editor = target(1, "editor", true);
  let viewer = target(2, "viewer", false);
  let hidden = target(3, "hidden", true);
  let addr_edit = format!("35129:{ALICE}:editor");
  let addr_view = format!("35129:{ALICE}:viewer");
  let bob = by(
    event(
      4,
      31129,
      &[
        &["d", "profile"],
        &["a", &addr_edit],
        &["a", &addr_view],
        &["i", EDIT, &addr_edit],
      ],
    ),
    BOB,
  );
  let other = by(event(5, 31129, &[&["d", "feed"], &["a", &addr_view]]), BOB);
  let carol = by(
    event(6, 31129, &[&["d", "profile"], &["a", &addr_view]]),
    CAROL,
  );
  let store = seeded(&[&editor, &viewer, &hidden, &bob, &other]);
  assert_eq!(
    snapshot(m::napplet_handlers_model(&store, "profile", None)),
    std::slice::from_ref(&bob)
  );
  assert!(
    snapshot(m::napplet_handlers_model(
      &store,
      "profile",
      Some(&[CAROL.into()])
    ))
    .is_empty()
  );
  assert!(
    snapshot(m::recommended_napplet_handlers_model(
      &store, "text", None, None
    ))
    .is_empty()
  );
  store.add(carol).unwrap();
  let mut cached = store.get_cached_event(&bob.id).unwrap();
  set_hidden_tags_cache(
    &mut cached,
    tags(&[&["a", &format!("35129:{ALICE}:hidden")]]),
  )
  .unwrap();
  let ranked = snapshot(m::recommended_napplet_handlers_model(
    &store, "profile", None, None,
  ));
  assert_eq!(ranked.len(), 2);
  assert_eq!(ranked[0].napplet, viewer);
  assert_eq!(ranked[0].recommenders, [CAROL, BOB]);
  assert_eq!(ranked[1].napplet, editor);
  let ranked = snapshot(m::recommended_napplet_handlers_model(
    &store,
    "profile",
    None,
    Some(EDIT),
  ));
  assert_eq!(ranked.len(), 1);
  assert_eq!(ranked[0].recommenders, [BOB]);
  assert_eq!(ranked[0].napplet, editor);
}

#[tokio::test]
async fn napplet_preferences_switch_private_intents_and_preserve_pinned_snapshot_types() {
  let editor = target(1, "editor", true);
  let viewer = target(2, "viewer", true);
  let saved = text(event(3, 5129, &[&["x", ALICE]]), "v1");
  let (preferences, signer) = private_list(
    4,
    31129,
    &[
      &["d", "profile"],
      &["e", &saved.id],
      &["a", &format!("35129:{ALICE}:viewer")],
    ],
    &[&["i", EDIT, &format!("35129:{ALICE}:editor")]],
  )
  .await;
  let store = seeded(&[&editor, &viewer, &saved, &preferences]);
  assert!(NappletHandlers::new(event(5, 1, &[]), &store).is_err());
  let handlers = NappletHandlers::new(preferences.clone(), &store).unwrap();
  assert_eq!(handlers.archetype(), "profile");
  assert!(matches!(
    &handlers.public_entries().handlers[..],
    [
      h::NappletHandlerRef::Snapshot(_),
      h::NappletHandlerRef::Address(_)
    ]
  ));
  assert!(handlers.has_hidden());
  assert!(!handlers.unlocked());
  assert!(handlers.hidden_entries().is_none());
  let private = probe(handlers.hidden_entries_stream());
  assert_eq!(private.last(), None);
  let resolved = snapshot(handlers.handlers());
  assert_eq!(resolved[0].as_ref().unwrap().event, saved);
  assert_eq!(resolved[1].as_ref().unwrap().event, viewer);
  let active = probe(handlers.candidates_stream("edit").unwrap());
  assert_eq!(active.last(), resolved);
  assert!(handlers.candidates("").is_err());
  assert!(handlers.candidates_stream("?").is_err());
  let unlocked = handlers.unlock(&signer).await.unwrap();
  assert!(handlers.unlocked());
  assert_eq!(private.last(), Some(unlocked));
  let candidates = handlers.candidates(EDIT).unwrap();
  assert_eq!(
    candidates.iter().map(|c| c.hidden).collect::<Vec<_>>(),
    [true, false, false]
  );
  let updated = active.last();
  assert_eq!(updated[0].as_ref().unwrap().event, editor);
  assert_eq!(&updated[1..], resolved.as_slice());
  let mut cached = store.get_cached_event(&preferences.id).unwrap();
  lock_hidden_tags(&mut cached);
  assert_eq!(active.last(), resolved);
  let malformed = NappletHandlers::new(
    event(6, 31129, &[&["d", "profile"], &["e", &viewer.id]]),
    &store,
  )
  .unwrap();
  assert_eq!(snapshot(malformed.handlers()), [None]);
  let empty = NappletHandlers::new(event(7, 31129, &[&["d", "feed"]]), &store).unwrap();
  assert!(snapshot(empty.handlers()).is_empty());
  let owner = cast_user(&preferences, &store).unwrap();
  assert_eq!(
    snapshot(owner.napplet_handlers_stream())[0].event,
    preferences
  );
  assert_eq!(
    snapshot(owner.napplet_handlers("profile")).unwrap().event,
    preferences
  );
  assert_eq!(snapshot(owner.napplet_handlers("feed")), None);
}
