use serde_json::json;

use super::*;
use crate::{
  common::{
    factories::{
      AppDataFactory, NappletHandlersFactory, StatusLink, TrustedProvider, TrustedProviderSelector,
    },
    helpers::{get_app_data_content, get_app_data_encryption},
  },
  factory::EncryptionMethod,
  helpers::get_replaceable_address_from_pointer,
};

const OUTBOX: &str = "wss://relay.example.com/";

async fn with_outbox() -> ActionRunner {
  let runner = runner();
  one(&runner, create_mailboxes(vec![], vec![OUTBOX.into()])).await;
  runner
}

#[tokio::test(start_paused = true)]
async fn app_data_updates_keep_existing_encryption_and_start_as_json() {
  let runner = runner();
  let plain = one(&runner, update_app_data("settings", json!({"n":1}))).await;
  assert_eq!(plain.kind, 30078);
  assert_eq!(plain.tags, [["d", "settings"]]);
  assert_eq!(get_app_data_content(&plain), Some(json!({"n":1})));
  let updated = one(&runner, update_app_data("settings", json!({"n":2}))).await;
  assert_eq!(get_app_data_content(&updated), Some(json!({"n":2})));
  for (name, method) in [
    ("legacy", EncryptionMethod::Nip04),
    ("modern", EncryptionMethod::Nip44),
  ] {
    let old = AppDataFactory::create(name, json!({"secret":"old"}), Some(method))
      .sign_with(runner.signer.clone())
      .await
      .unwrap();
    runner.events.add(old);
    let next = one(&runner, update_app_data(name, json!({"secret":"updated"}))).await;
    assert_eq!(get_app_data_encryption(&next), Some(method));
    assert!(!next.content.contains("updated"));
    let cached = runner.events.get_cached_event(&next.id).unwrap();
    assert_eq!(
      get_app_data_content(&cached),
      Some(json!({"secret":"updated"}))
    );
  }
}

#[tokio::test(start_paused = true)]
async fn handler_recommendations_distinguish_all_default_and_named_platforms() {
  let runner = with_outbox().await;
  let a = address(31990, "a");
  let b = address(31990, "b");
  let a_id = get_replaceable_address_from_pointer(&a);
  let b_id = get_replaceable_address_from_pointer(&b);
  assert!(
    collect(
      &runner,
      remove_app_handler_recommendation(30023, a_id.as_str(), HandlerPlatform::All)
    )
    .await
    .unwrap()
    .is_empty()
  );
  let (web, relays) = routed(
    &runner,
    recommend_app_handler(30023, a_id.clone(), Some("web".into())),
  )
  .await;
  assert_eq!(relays, Some(vec![OUTBOX.into()]));
  assert_eq!(web.kind, 31989);
  assert_eq!(web.tags[0], ["d", "30023"]);
  assert_eq!(web.tags[1], ["a", &a_id, "", "web"]);
  let both = one(&runner, recommend_app_handler(30023, b, None)).await;
  assert!(has(&both, "a", &a_id));
  assert!(has(&both, "a", &b_id));
  one(&runner, recommend_app_handler(30023, a, None)).await;
  let named = one(
    &runner,
    remove_app_handler_recommendation(30023, a_id.as_str(), HandlerPlatform::Default),
  )
  .await;
  assert_eq!(named.tags[1], ["a", &a_id, "", "web"]);
  assert_eq!(named.tags.len(), 3);
  let other = one(
    &runner,
    remove_app_handler_recommendation(30023, a_id.as_str(), HandlerPlatform::Named("web".into())),
  )
  .await;
  assert_eq!(other.tags, [["d", "30023"], ["a", &b_id]]);
  let empty = one(
    &runner,
    remove_app_handler_recommendation(30023, b_id.as_str(), HandlerPlatform::All),
  )
  .await;
  assert_eq!(empty.tags, [["d", "30023"]]);
}

#[tokio::test(start_paused = true)]
async fn general_and_music_statuses_include_links_emoji_expiry_and_clear_events() {
  let runner = with_outbox().await;
  let (general, relays) = routed(
    &runner,
    set_user_status(
      "Working",
      SetUserStatusOptions {
        link: Some(StatusLink::Url("https://nostr.world".into())),
        ..Default::default()
      },
    ),
  )
  .await;
  assert_eq!(relays, Some(vec![OUTBOX.into()]));
  assert_eq!(general.kind, 30315);
  assert_eq!(general.content, "Working");
  assert_eq!(
    general.tags,
    [["d", "general"], ["r", "https://nostr.world"]]
  );
  let music = one(
    &runner,
    set_user_status(
      "song :wave:",
      SetUserStatusOptions {
        r#type: Some("music".into()),
        expiration: Some(1692845589),
        emojis: vec![emoji()],
        ..Default::default()
      },
    ),
  )
  .await;
  assert!(has(&music, "d", "music"));
  assert!(has(&music, "emoji", "wave"));
  assert!(has(&music, "expiration", "1692845589"));
  let clear = one(&runner, clear_user_status(Some("music"))).await;
  assert_eq!(clear.kind, 30315);
  assert!(clear.content.is_empty());
  assert_eq!(clear.tags, [["d", "music"]]);
  assert_eq!(
    one(&runner, clear_user_status(None)).await.tags,
    [["d", "general"]]
  );
}

fn service(key: &str, tag: &str) -> TrustedProvider {
  TrustedProvider {
    kind: 30382,
    tag: tag.into(),
    service_pubkey: key.into(),
    relay: None,
  }
}

#[tokio::test(start_paused = true)]
async fn trusted_provider_slot_changes_cover_both_public_and_private_entries() {
  let runner = with_outbox().await;
  let a = "a".repeat(64);
  let b = "b".repeat(64);
  let rank_a = service(&a, "rank");
  let rank_b = service(&b, "rank");
  let relay = "wss://wot.example.com";
  let (list, relays) = routed(
    &runner,
    add_trusted_provider(
      TrustedProvider {
        relay: Some(relay.into()),
        ..rank_a.clone()
      },
      false,
    ),
  )
  .await;
  assert_eq!(list.kind, 10040);
  assert_eq!(relays, Some(vec![OUTBOX.into()]));
  assert_eq!(list.tags, [["30382:rank", &a, relay]]);
  let both = one(
    &runner,
    add_trusted_provider(vec![rank_a.clone(), service(&a, "followers")], false),
  )
  .await;
  assert_eq!(both.tags, [["30382:rank", &a], ["30382:followers", &a]]);
  let removed = one(
    &runner,
    remove_trusted_provider(
      TrustedProviderSelector {
        kind: 30382,
        tag: "rank".into(),
        service_pubkey: Some(a.clone()),
      },
      false,
    ),
  )
  .await;
  assert_eq!(removed.tags, [["30382:followers", &a]]);
  one(&runner, add_trusted_provider(rank_a.clone(), false)).await;
  let replaced = one(&runner, set_trusted_provider(rank_b.clone(), false)).await;
  assert_eq!(replaced.tags, [["30382:followers", &a], ["30382:rank", &b]]);
  let moved = one(&runner, move_trusted_provider(rank_b.clone(), true)).await;
  assert_eq!(moved.tags, [["30382:followers", &a]]);
  assert_eq!(private_tags(&runner, &moved), [["30382:rank", &b]]);
  let private = one(&runner, set_trusted_provider(rank_a.clone(), true)).await;
  assert_eq!(private_tags(&runner, &private), [["30382:rank", &a]]);
  let public = one(&runner, set_trusted_provider(rank_b, false)).await;
  assert!(private_tags(&runner, &public).is_empty());
  assert!(has(&public, "30382:rank", &b));
  let private = one(
    &runner,
    add_trusted_provider(
      TrustedProvider {
        kind: 30383,
        ..rank_a
      },
      true,
    ),
  )
  .await;
  assert_eq!(private_tags(&runner, &private), [["30383:rank", &a]]);
  let removed = one(&runner, remove_trusted_service(a)).await;
  assert_eq!(removed.tags, [["30382:rank", &b]]);
  assert!(private_tags(&runner, &removed).is_empty());
}

fn napplet(name: &str) -> String {
  format!("35129:{}:{name}", "d".repeat(64))
}

#[tokio::test(start_paused = true)]
async fn napplet_preferences_publish_in_fallback_order_and_move_between_visibility_groups() {
  let runner = with_outbox().await;
  let viewer = napplet("viewer");
  let editor = napplet("editor");
  let (first, relays) = routed(
    &runner,
    add_napplet_handler("profile", viewer.clone(), false),
  )
  .await;
  assert_eq!(relays, Some(vec![OUTBOX.into()]));
  assert_eq!(first.kind, 31129);
  assert_eq!(first.tags, [["d", "profile"], ["a", &viewer]]);
  let appended = one(
    &runner,
    add_napplet_handler("profile", editor.clone(), false),
  )
  .await;
  assert_eq!(
    appended.tags,
    [["d", "profile"], ["a", &viewer], ["a", &editor]]
  );
  let hidden = one(
    &runner,
    set_napplet_handler("profile", editor.clone(), true),
  )
  .await;
  assert_eq!(hidden.tags, [["d", "profile"], ["a", &viewer]]);
  assert_eq!(private_tags(&runner, &hidden), [["a", &editor]]);
  let preferred = one(
    &runner,
    set_napplet_handler("profile", editor.clone(), false),
  )
  .await;
  assert_eq!(
    preferred.tags,
    [["d", "profile"], ["a", &editor], ["a", &viewer]]
  );
  assert!(private_tags(&runner, &preferred).is_empty());
  one(
    &runner,
    add_napplet_handler("profile", viewer.clone(), true),
  )
  .await;
  let removed = one(&runner, remove_napplet_handler("profile", viewer.clone())).await;
  assert_eq!(removed.tags, [["d", "profile"], ["a", &editor]]);
  assert!(private_tags(&runner, &removed).is_empty());
  one(&runner, add_napplet_handler("feed", viewer.clone(), false)).await;
  let no_private = one(&runner, remove_napplet_handler("feed", viewer)).await;
  assert!(no_private.content.is_empty());
}

#[tokio::test(start_paused = true)]
async fn napplet_intents_override_fallbacks_and_clear_locked_private_entries() {
  let runner = runner();
  let viewer = napplet("viewer");
  let editor = napplet("editor");
  let edit = "napplet:profile/edit";
  assert!(
    collect(&runner, clear_napplet_handlers("profile"))
      .await
      .unwrap()
      .is_empty()
  );
  assert_eq!(
    collect(
      &runner,
      set_napplet_intent_handler("profile/edit", editor.clone(), false)
    )
    .await,
    Err(ActionError::Invalid("Invalid napplet convention identity"))
  );
  one(
    &runner,
    set_napplet_handler("profile", viewer.clone(), false),
  )
  .await;
  let preferred = one(
    &runner,
    set_napplet_intent_handler(edit, editor.clone(), false),
  )
  .await;
  assert_eq!(preferred.tags[1], ["a", &viewer]);
  assert_eq!(preferred.tags[2], ["i", edit, &editor]);
  let fallback = one(
    &runner,
    add_napplet_intent_handler(edit, viewer.clone(), false),
  )
  .await;
  assert_eq!(fallback.tags[3], ["i", edit, &viewer]);
  let hidden = one(
    &runner,
    set_napplet_intent_handler(edit, editor.clone(), true),
  )
  .await;
  assert_eq!(hidden.tags.len(), 3);
  assert_eq!(hidden.tags[2], ["i", edit, &viewer]);
  assert_eq!(private_tags(&runner, &hidden), [["i", edit, &editor]]);
  let locked = NappletHandlersFactory::create("profile")
    .handler(viewer.clone(), false)
    .intent_handler(edit, viewer.clone(), false)
    .intent_handler(edit, editor, true)
    .created(hidden.created_at + 1)
    .sign_with(runner.signer.clone())
    .await
    .unwrap();
  runner.events.add(locked);
  let removed = one(&runner, remove_napplet_intent_handler(edit, None)).await;
  assert_eq!(removed.tags, [["d", "profile"], ["a", &viewer]]);
  assert!(private_tags(&runner, &removed).is_empty());
  one(&runner, add_napplet_handler("profile", viewer, true)).await;
  let empty = one(&runner, clear_napplet_handlers("profile")).await;
  assert_eq!(empty.tags, [["d", "profile"]]);
  assert!(empty.content.is_empty());
}

#[tokio::test(start_paused = true)]
async fn invalid_application_addresses_and_empty_handler_archetypes_fail_before_changes() {
  let runner = runner();
  let valid = get_replaceable_address_from_pointer(&address(31990, "handler"));
  one(&runner, recommend_app_handler(1, valid.clone(), None)).await;
  one(&runner, recommend_app_handler(1, valid, Some("web".into()))).await;
  for action in [
    recommend_app_handler(1, String::from("invalid"), None),
    remove_app_handler_recommendation(1, "invalid", HandlerPlatform::All),
  ] {
    assert!(matches!(
      collect(&runner, action).await,
      Err(ActionError::Factory(_))
    ));
  }
  let empty = signed(&runner, 31129, vec![vec!["d".into(), String::new()]], "").await;
  runner.events.add(empty);
  for action in [
    add_napplet_handler("", napplet("reader"), false),
    clear_napplet_handlers(""),
  ] {
    assert!(matches!(
      collect(&runner, action).await,
      Err(ActionError::Factory(_))
    ));
  }
}

#[tokio::test(start_paused = true)]
async fn clearing_public_preferences_leaves_an_unencrypted_empty_list() {
  let runner = runner();
  let service_key = "a".repeat(64);
  one(
    &runner,
    add_trusted_provider(service(&service_key, "rank"), false),
  )
  .await;
  let cleared = one(&runner, remove_trusted_service(service_key)).await;
  assert!(cleared.tags.is_empty());
  assert!(cleared.content.is_empty());
  let identity = "napplet:profile/view";
  one(
    &runner,
    add_napplet_intent_handler(identity, napplet("reader"), false),
  )
  .await;
  let cleared = one(&runner, remove_napplet_intent_handler(identity, None)).await;
  assert_eq!(cleared.tags, [["d", "profile"]]);
  assert!(cleared.content.is_empty());
}
