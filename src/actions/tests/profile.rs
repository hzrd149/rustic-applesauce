use serde_json::{Value, json};

use super::*;
use crate::{
  factory::FactoryError,
  helpers::{get_inboxes, get_outboxes},
};

#[tokio::test(start_paused = true)]
async fn pinned_typescript_actions_match_replacement_ids_and_outbox_switches() {
  let signer = Arc::new(PrivateKeySigner::from_bytes(&[1; 32]).unwrap());
  let runner = ActionRunner::new(EventStore::new(), signer.clone());
  let old = "wss://old.test/";
  let next = "wss://new.test/";
  for (kind, tags, content) in [
    (3, vec![vec!["p".into(), "a".repeat(64)]], ""),
    (
      10002,
      vec![vec!["r".into(), old.into(), "write".into()]],
      "",
    ),
    (0, vec![], r#"{"name":"alice","extra":42}"#),
  ] {
    let event = signer
      .sign_event(EventTemplate {
        kind,
        created_at: 4_000_000_000,
        tags,
        content: content.to_owned(),
      })
      .await
      .unwrap();
    runner.events.add(event);
  }

  // Captured from Applesauce 040025bb ActionRunner.run with the same initial
  // events. Future timestamps keep replacement IDs independent of wall time.
  for (action, expected_id, relays) in [
    (
      follow_user("b".repeat(64)),
      "e6fa9638239e6375c816abd640c6ed325653159b60a5aa9ede5615013f145507",
      vec![old],
    ),
    (
      add_outbox_relay(next),
      "433f2524c06dbc6402c4ca75c5a37434dad4220c37eb2bed2ecd83d07ca6f572",
      vec![old, next],
    ),
    (
      add_inbox_relay(next),
      "a489f30f02e7915a5f88b66a71c516b565bab5294f2f8f7190573b3b8bd8d44c",
      vec![old, next],
    ),
    (
      unfollow_user("a".repeat(64)),
      "aee06ebd3f0aeb98683019e44194656ea42e7fecd8fb3c5ed78623a40e7065a2",
      vec![old, next],
    ),
    (
      remove_outbox_relay(old),
      "01501aec9a8cfc8a17920c01eca439f64d62089f59c5ea6435cc50dfc7798421",
      vec![next],
    ),
    (
      update_profile(json!({"name":"alice 2"})),
      "5b91238dcc37335561169b4a08e7457d0343b4367ecbdf6bb9483e4434d5765c",
      vec![next],
    ),
    (
      remove_inbox_relay(next),
      "b3227e8d78134c9665dbcfc9d55e6c935232435ed7691b28959c4c959485a5a9",
      vec![next],
    ),
  ] {
    let (signed, targets) = routed(&runner, action).await;
    assert_eq!(signed.id, expected_id);
    assert!(crate::signers::verify_event(&signed));
    assert_eq!(targets.unwrap(), relays);
  }
}

#[tokio::test(start_paused = true)]
async fn profile_creation_starts_without_relays_and_updates_preserve_other_fields() {
  let runner = runner();
  assert_eq!(
    collect(&runner, update_profile(json!({"name":"bob"}))).await,
    Err(ActionError::Invalid("Unable to find profile metadata"))
  );
  one(
    &runner,
    create_mailboxes(vec![], vec!["wss://out.test".into()]),
  )
  .await;
  let create: ActionBuilder<Value> = Arc::new(create_profile);
  let (profile, relays) = routed(&runner, create(json!({"name":"fiatjaf"}))).await;
  assert_eq!(relays, None);
  assert_eq!(profile.kind, 0);
  assert_eq!(profile.content, r#"{"name":"fiatjaf"}"#);
  assert!(runner.events.has_event(&profile.id));
  assert_eq!(
    collect(&runner, create_profile(json!({}))).await,
    Err(ActionError::Invalid("Profile already exists"))
  );
  let (updated, relays) = routed(
    &runner,
    update_profile(json!({"about":"building software"})),
  )
  .await;
  assert_eq!(relays, Some(vec!["wss://out.test/".into()]));
  assert_eq!(
    serde_json::from_str::<Value>(&updated.content).unwrap(),
    json!({"name":"fiatjaf","about":"building software"})
  );
  assert!(updated.created_at > profile.created_at);
}

#[tokio::test(start_paused = true)]
async fn mailbox_actions_publish_to_new_outboxes_and_drop_removed_relays() {
  let runner = runner();
  assert!(
    collect(&runner, remove_inbox_relay("wss://missing.test"))
      .await
      .unwrap()
      .is_empty()
  );
  assert!(
    collect(&runner, remove_outbox_relay("wss://missing.test"))
      .await
      .unwrap()
      .is_empty()
  );
  let old = "wss://old.test/";
  let new = "wss://new.test/";
  let (fresh, relays) = routed(&super::runner(), add_outbox_relay(old)).await;
  assert_eq!(fresh.tags, [["r", old, "write"]]);
  assert_eq!(relays, Some(vec![old.into()]));
  let (first, relays) = routed(
    &runner,
    create_mailboxes(vec![old.into()], vec![old.into(), old.into()]),
  )
  .await;
  assert_eq!(first.tags, [["r", old]]);
  assert_eq!(relays, Some(vec![old.into()]));
  assert_eq!(
    collect(&runner, create_mailboxes(vec![], vec![])).await,
    Err(ActionError::Invalid("Mailbox event already exists"))
  );
  let (updated, relays) = routed(&runner, add_outbox_relay(new)).await;
  assert_eq!(get_inboxes(&updated), [old]);
  assert_eq!(relays, Some(vec![old.into(), new.into()]));
  let both = one(
    &runner,
    add_inbox_relay(vec![new.to_owned(), new.to_owned()]),
  )
  .await;
  assert_eq!(get_inboxes(&both), [old, new]);
  let inbox = one(&runner, remove_inbox_relay(old)).await;
  assert_eq!(get_inboxes(&inbox), [new]);
  assert_eq!(get_outboxes(&inbox), [old, new]);
  let (outbox, relays) = routed(&runner, remove_outbox_relay(old)).await;
  assert_eq!(outbox.tags, [["r", new]]);
  assert_eq!(relays, Some(vec![new.into()]));
}

#[tokio::test(start_paused = true)]
async fn contacts_are_upserted_with_hints_and_removed_by_public_key() {
  let runner = runner();
  let bob = PrivateKeySigner::new().public_key();
  let carol = PrivateKeySigner::new().public_key();
  let created = one(&runner, new_contacts(vec![bob.clone().into()])).await;
  assert_eq!(created.kind, 3);
  assert!(has(&created, "p", &bob));
  assert_eq!(
    collect(&runner, new_contacts(vec![])).await,
    Err(ActionError::Invalid("Contact list already exists"))
  );
  let pointer = crate::helpers::ProfilePointer {
    pubkey: carol.clone(),
    relays: vec!["wss://carol.test/".into()],
  };
  let followed = one(&runner, follow_user(pointer)).await;
  assert_eq!(followed.tags[1], ["p", &carol, "wss://carol.test/"]);
  let unfollowed = one(&runner, unfollow_user(bob.clone())).await;
  assert!(!has(&unfollowed, "p", &bob));
  assert!(has(&unfollowed, "p", &carol));
}

#[tokio::test(start_paused = true)]
async fn blossom_servers_are_prioritized_and_can_be_removed_in_batches() {
  let runner = runner();
  let first = "https://one.test/";
  let second = "https://two.test/";
  let created = one(&runner, new_blossom_servers(vec![first.into()])).await;
  assert_eq!(created.kind, 10063);
  assert!(has(&created, "server", first));
  assert_eq!(
    collect(&runner, new_blossom_servers(vec![])).await,
    Err(ActionError::Invalid("Blossom servers event already exists"))
  );
  let added = one(&runner, add_blossom_server(second)).await;
  assert!(has(&added, "server", second));
  let default = one(&runner, set_default_blossom_server(first)).await;
  assert_eq!(default.tags, [["server", first], ["server", second]]);
  let removed = one(
    &runner,
    remove_blossom_server(vec![first.to_owned(), second.to_owned()]),
  )
  .await;
  assert!(removed.tags.is_empty());
}

#[tokio::test(start_paused = true)]
async fn direct_message_and_blocked_relay_lists_follow_their_kind_constraints() {
  let runner = runner();
  let first = "wss://first.test/";
  let second = "wss://second.test/";
  let dm = one(&runner, new_direct_message_relays(vec![first.into()])).await;
  assert_eq!(dm.kind, 10050);
  assert_eq!(dm.tags, [["relay", first]]);
  assert_eq!(
    collect(&runner, new_direct_message_relays(vec![])).await,
    Err(ActionError::Invalid("DM relays event already exists"))
  );
  let dm = one(&runner, add_direct_message_relay(second)).await;
  assert_eq!(dm.tags, [["relay", first], ["relay", second]]);
  let dm = one(&runner, remove_direct_message_relay(first)).await;
  assert_eq!(dm.tags, [["relay", second]]);
  let blocked = one(&runner, add_blocked_relay(first, false)).await;
  assert_eq!(blocked.kind, 10006);
  assert_eq!(blocked.tags, [["relay", first]]);
  let cleared = one(&runner, remove_blocked_relay(first, false)).await;
  assert!(cleared.tags.is_empty());
  assert_eq!(
    collect(&runner, add_blocked_relay(first, true)).await,
    Err(ActionError::Factory(FactoryError::UnsupportedHiddenTags(
      10006
    )))
  );
}

#[tokio::test(start_paused = true)]
async fn search_relays_keep_hidden_entries_across_public_edits() {
  let runner = runner();
  let first = "wss://first.test/";
  let second = "wss://second.test/";
  let hidden = "wss://private.test/";
  let created = one(
    &runner,
    new_search_relays(RelayEntries {
      public: vec![first.into()],
      hidden: vec![hidden.into()],
    }),
  )
  .await;
  assert_eq!(created.kind, 10007);
  assert_eq!(created.tags, [["relay", first]]);
  assert!(!created.content.contains(hidden));
  assert_eq!(private_tags(&runner, &created), [["relay", hidden]]);
  assert_eq!(
    collect(&runner, new_search_relays(vec![])).await,
    Err(ActionError::Invalid("Search relays event already exists"))
  );
  let added = one(&runner, add_search_relay(second, false)).await;
  assert!(has(&added, "relay", second));
  assert_eq!(private_tags(&runner, &added), [["relay", hidden]]);
  let cleared = one(&runner, remove_search_relay(hidden, true)).await;
  assert!(private_tags(&runner, &cleared).is_empty());
  assert!(has(&cleared, "relay", first));
}

#[tokio::test(start_paused = true)]
async fn favorite_relay_entries_support_relays_and_set_addresses() {
  let runner = runner();
  let first = "wss://first.test/";
  let second = "wss://second.test/";
  let set = address(30002, "art");
  let set_b = address(30002, "code");
  let first_set = crate::helpers::get_replaceable_address_from_pointer(&set);
  let second_set = crate::helpers::get_replaceable_address_from_pointer(&set_b);
  let created = one(
    &runner,
    new_favorite_relays(vec![first.into()], vec![set.clone()]),
  )
  .await;
  assert_eq!(created.kind, 10012);
  assert!(has(&created, "relay", first));
  assert!(has(&created, "a", &first_set));
  assert_eq!(
    collect(&runner, new_favorite_relays(vec![], vec![])).await,
    Err(ActionError::Invalid("Favorite relays event already exists"))
  );
  let added = one(&runner, add_favorite_relay(second, false)).await;
  assert!(has(&added, "relay", second));
  let removed = one(&runner, remove_favorite_relay(first, false)).await;
  assert!(!has(&removed, "relay", first));
  let added = one(&runner, add_favorite_relay_set(set_b, false)).await;
  assert!(has(&added, "a", &second_set));
  let removed = one(&runner, remove_favorite_relay_set(set, false)).await;
  assert!(!has(&removed, "a", &first_set));
  assert!(has(&removed, "a", &second_set));
  let private = super::runner();
  let hidden_relays = RelayEntries {
    public: vec![],
    hidden: vec![first.into()],
  };
  let hidden_sets = RelayEntries {
    public: vec![],
    hidden: vec![address(30002, "private")],
  };
  assert_eq!(
    collect(&private, new_favorite_relays(hidden_relays, hidden_sets)).await,
    Err(ActionError::Factory(FactoryError::UnsupportedHiddenTags(
      10012
    )))
  );
}

#[tokio::test(start_paused = true)]
async fn empty_relay_preferences_can_be_created_only_once() {
  let runner = runner();
  for (kind, action, error) in [
    (
      10007,
      new_search_relays(RelayEntries::default()),
      "Search relays event already exists",
    ),
    (
      10012,
      new_favorite_relays(RelayEntries::default(), RelayEntries::default()),
      "Favorite relays event already exists",
    ),
  ] {
    let empty = one(&runner, action.clone()).await;
    assert_eq!(empty.kind, kind);
    assert!(empty.content.is_empty());
    assert!(empty.tags.is_empty());
    assert_eq!(
      collect(&runner, action).await,
      Err(ActionError::Invalid(error))
    );
  }
}

#[tokio::test(start_paused = true)]
async fn exported_action_builders_work_with_both_runner_names() {
  use crate::actions::{self, ActionBuilder, ActionHub, ActionRunner};
  let profile: ActionBuilder<Value> = Arc::new(actions::create_profile);
  let update: ActionBuilder<Value> = Arc::new(actions::update_profile);
  let runner: ActionRunner = ActionHub::new(EventStore::new(), Arc::new(PrivateKeySigner::new()));
  let created = one(&runner, profile(json!({"name":"alice"}))).await;
  let updated = one(&runner, update(json!({"name":"bob"}))).await;
  assert_eq!(created.kind, 0);
  assert_eq!(updated.kind, 0);
  assert_eq!(updated.content, r#"{"name":"bob"}"#);
  assert!(updated.created_at > created.created_at);
}

#[tokio::test(start_paused = true)]
async fn opt_in_encryption_for_relay_lists_is_local_to_the_runner() {
  use crate::helpers::{EncryptionMethod, EncryptionRegistry, get_hidden_tags};
  let mut registry = EncryptionRegistry::default();
  for kind in [10006, 10012] {
    registry.set_hidden_tags_encryption_method(kind, EncryptionMethod::Nip44);
  }
  let original = runner();
  let configured = original.clone().with_encryption_registry(registry);
  let private = "wss://private.test/";
  let blocked = one(&configured, add_blocked_relay(private, true)).await;
  assert!(blocked.tags.is_empty());
  assert!(!blocked.content.contains(private));
  assert_eq!(
    get_hidden_tags(&configured.events.get_cached_event(&blocked.id).unwrap()).unwrap(),
    [["relay", private]]
  );
  let set = address(30002, "preferred");
  let coordinate = crate::helpers::get_replaceable_address_from_pointer(&set);
  let favorites = one(
    &configured,
    new_favorite_relays(
      RelayEntries {
        public: vec![],
        hidden: vec![private.into()],
      },
      RelayEntries {
        public: vec![],
        hidden: vec![set.clone()],
      },
    ),
  )
  .await;
  assert!(favorites.tags.is_empty());
  assert_eq!(
    private_tags(&configured, &favorites),
    [["relay", private], ["a", &coordinate]]
  );
  let removed = one(&configured, remove_favorite_relay_set(set, true)).await;
  assert_eq!(private_tags(&configured, &removed), [["relay", private]]);
  assert_eq!(
    collect(&original, remove_blocked_relay(private, true)).await,
    Err(ActionError::Factory(FactoryError::UnsupportedHiddenTags(
      10006
    )))
  );
}

#[tokio::test(start_paused = true)]
async fn late_store_updates_resolve_parallel_action_lookups_before_the_deadline() {
  use std::time::Duration;
  use tokio::time::{Instant, sleep};

  let runner = runner();
  let bob = PrivateKeySigner::new().public_key();
  let alice = PrivateKeySigner::new().public_key();
  let previous = signed(&runner, 3, vec![vec!["p".into(), alice.clone()]], "").await;
  let previous_time = previous.created_at;
  let outbox = "wss://out.test/";
  let routing = signed(
    &runner,
    10002,
    vec![vec!["r".into(), outbox.into(), "write".into()]],
    "",
  )
  .await;
  let start = Instant::now();
  let ((updated, relays), ()) = tokio::join!(routed(&runner, follow_user(bob.clone())), async {
    sleep(Duration::from_millis(200)).await;
    runner.events.add(previous);
    sleep(Duration::from_millis(300)).await;
    runner.events.add(routing);
  });
  assert!(start.elapsed() < Duration::from_secs(1));
  assert_eq!(relays, Some(vec![outbox.into()]));
  assert!(has(&updated, "p", &bob));
  assert!(has(&updated, "p", &alice));
  assert!(updated.created_at > previous_time);

  let empty = super::runner();
  let start = Instant::now();
  let (created, relays) = routed(&empty, follow_user(bob.clone())).await;
  assert_eq!(relays, None);
  assert_eq!(created.tags, [["p", &bob]]);
  assert!((Duration::from_secs(1)..Duration::from_secs(2)).contains(&start.elapsed()));
}

#[tokio::test(start_paused = true)]
async fn list_creation_gives_outboxes_a_fresh_deadline_after_the_duplicate_check() {
  use std::time::Duration;
  use tokio::time::{Instant, sleep};

  let runner = runner();
  let outbox = "wss://after-sign.test/";
  let routing = signed(
    &runner,
    10002,
    vec![vec!["r".into(), outbox.into(), "write".into()]],
    "",
  )
  .await;
  let start = Instant::now();
  let ((created, relays), ()) = tokio::join!(routed(&runner, new_contacts(vec![])), async {
    sleep(Duration::from_millis(1500)).await;
    runner.events.add(routing);
  });
  assert_eq!(created.kind, 3);
  assert_eq!(relays, Some(vec![outbox.into()]));
  assert!(start.elapsed() < Duration::from_secs(2));

  let start = Instant::now();
  assert_eq!(
    runner.run(new_contacts(vec![])).await,
    Err(ActionError::Invalid("Contact list already exists"))
  );
  assert_eq!(start.elapsed(), Duration::ZERO);
}
