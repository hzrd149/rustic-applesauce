use super::*;
use serde_json::json;

#[test]
fn profiles_link_picture_and_banner_metadata_lowercase_tags_and_resolve_contact_fields() {
  let picture = "https://a.example/p.png";
  let banner = "https://a.example/b.png";
  let profile = text(
    event(
      1,
      0,
      &[
        &[
          "imeta",
          "url https://a.example/b.png",
          "dim 1024x768",
          "blurhash abc",
        ],
        &["imeta", "url https://a.example/p.png", "m image/png"],
        &["t", "Nostr"],
        &["t", "bitcoin"],
        &["T", "Ignored"],
      ],
    ),
    &json!({
      "name":"John Doe","display_name":" John ","about":"Bio","banner":banner,"picture":picture,
      "website":"a.example","nip05":"john@a.example","lud16":"pay@a.example","lud06":"LNURL",
      "birthday":{"year":1980},"bot":true,"languages":["en","es"]
    })
    .to_string(),
  );
  let store = seeded(&[&profile]);
  let view = Profile::new(profile, &store).unwrap();
  assert_eq!(view.metadata()["name"], "John Doe");
  assert_eq!(view.name(), Some("John Doe"));
  assert_eq!(view.display_name(), Some("John"));
  assert_eq!(view.about(), Some("Bio"));
  assert_eq!(view.banner(), Some(banner));
  assert_eq!(view.picture(), Some(picture));
  assert_eq!(view.dns_identity(), Some("john@a.example"));
  assert_eq!(view.website(), Some("https://a.example"));
  assert_eq!(view.lud16(), Some("pay@a.example"));
  assert_eq!(view.lud06(), Some("LNURL"));
  assert_eq!(view.lightning_address(), view.lud16());
  assert_eq!(view.bot(), Some(true));
  assert_eq!(view.birthday().unwrap()["year"], 1980);
  assert_eq!(view.languages().unwrap(), [json!("en"), json!("es")]);
  assert_eq!(view.hashtags(), ["nostr", "bitcoin"]);
  let banner = view.banner_metadata().unwrap();
  assert_eq!(banner.dimensions.as_deref(), Some("1024x768"));
  assert_eq!(banner.blurhash.as_deref(), Some("abc"));
  assert_eq!(
    view.picture_metadata().unwrap().mime_type.as_deref(),
    Some("image/png")
  );
  let user = cast_user(ALICE, &store).unwrap();
  let current = probe(user.profile());
  assert_eq!(current.last(), Some(view));
  assert_eq!(current.last().unwrap().name(), Some("John Doe"));
  store
    .add(text(
      event(2, 0, &[]),
      r#"{"displayName":"Alias","image":"fallback","lud06":"LNURL"}"#,
    ))
    .unwrap();
  let fallback = current.last().unwrap();
  assert_eq!(fallback.display_name(), Some("Alias"));
  assert_eq!(fallback.picture(), Some("fallback"));
  assert_eq!(fallback.lightning_address(), Some("LNURL"));
  assert!(fallback.picture_metadata().is_none());
  assert!(fallback.banner_metadata().is_none());
  let empty = Profile::new(text(event(3, 31990, &[]), "{}"), &store).unwrap();
  assert_eq!(empty.display_name(), None);
  assert!(empty.picture_metadata().is_none());
  assert!(Profile::new(event(4, 0, &[]), &store).is_err());
}

#[test]
fn status_casts_follow_profile_event_address_and_url_links_and_suppress_cleared_updates() {
  let note = event(1, 1, &[]);
  let article = event(2, 30023, &[&["d", "blog"]]);
  let general = text(event(3, 30315, &[&["d", "general"], &["p", BOB]]), "Hiking");
  let music = text(
    event(
      4,
      30315,
      &[
        &["d", "music"],
        &["r", "spotify:search:Intergalatic"],
        &["expiration", "4000000000"],
      ],
    ),
    "Intergalatic - Beastie Boys",
  );
  let store = seeded(&[&note, &article, &general, &music]);
  let status = cast_event::<UserStatus>(music, &store).unwrap();
  assert_eq!(status.r#type(), "music");
  assert_eq!(status.content(), "Intergalatic - Beastie Boys");
  assert_eq!(status.expiration(), Some(4_000_000_000));
  assert!(!status.cleared());
  assert_eq!(status.url().as_deref(), Some("spotify:search:Intergalatic"));
  assert!(status.user().is_none());
  assert_eq!(snapshot(status.linked_event()), None);
  let profile = UserStatus::new(general, &store).unwrap();
  assert_eq!(profile.user().unwrap().pubkey(), BOB);
  assert_eq!(profile.url(), None);
  let account = cast_user(ALICE, &store).unwrap();
  let active = probe(account.status());
  let all = probe(account.statuses());
  assert_eq!(active.last(), Some(profile.clone()));
  assert_eq!(all.last(), [status, profile.clone()]);
  store.add(event(5, 30315, &[&["d", "music"]])).unwrap();
  assert_eq!(all.last(), [profile]);
  store
    .add(text(
      event(6, 30315, &[&["d", "general"], &["e", &note.id]]),
      "Read",
    ))
    .unwrap();
  let linked = active.last().unwrap();
  assert!(matches!(
    linked.link(),
    Some(h::UserStatusPointer::Event(_))
  ));
  assert_eq!(snapshot(linked.linked_event()), Some(note));
  store
    .add(text(
      event(
        7,
        30315,
        &[&["d", "general"], &["a", &format!("30023:{ALICE}:blog")]],
      ),
      "Writing",
    ))
    .unwrap();
  assert_eq!(
    snapshot(active.last().unwrap().linked_event()),
    Some(article)
  );
  store
    .add(text(event(8, 30315, &[&["d", "general"]]), " "))
    .unwrap();
  assert_eq!(active.last(), None);
  assert!(all.last().is_empty());
}
