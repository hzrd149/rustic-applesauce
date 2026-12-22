use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use crate::{
  common::{
    factories::{GiftWrapOptions, WrappedMessageFactory},
    helpers::{
      CommentEventPointer, CommentPointer, get_gift_wrap_rumor, get_gift_wrap_seal,
      is_gift_wrap_unlocked, is_valid_report, parse_external_pointer, unlock_gift_wrap,
    },
  },
  helpers::{CachedEvent, EventPointer, get_encrypted_content, get_tag_value},
};

async fn seed_relays(runner: &ActionRunner, signer: &dyn Signer, kind: u64, relays: &[&str]) {
  let name = if kind == 10002 { "r" } else { "relay" };
  let tags = relays
    .iter()
    .map(|r| vec![name.to_owned(), (*r).to_owned()])
    .collect();
  let event = signer
    .sign_event(EventTemplate {
      tags,
      ..blank_event_template(kind)
    })
    .await
    .unwrap();
  runner.events.add(event);
}

#[tokio::test(start_paused = true)]
async fn user_reports_route_to_outboxes_and_surface_publisher_failure_without_routing() {
  let runner = runner();
  let key = PrivateKeySigner::new().public_key();
  let no_relays = runner.clone().with_publisher(|_, relays| async move {
    assert!(relays.is_none());
    Err(ActionError::Publish("publish failed".into()))
  });
  assert_eq!(
    no_relays.run(report_user(&key, "spam", "")).await,
    Err(ActionError::Publish("publish failed".into()))
  );
  let reporter = runner.signer.get_public_key().await.unwrap();
  seed_relays(&runner, &*runner.signer, 10002, &["wss://reporter.test"]).await;
  let (event, relays) = routed(&runner, report_user(&key, "spam", "spam account")).await;
  assert_eq!(event.kind, 1984);
  assert_eq!(event.pubkey, reporter);
  assert_eq!(event.content, "spam account");
  assert_eq!(event.tags, [["p", &key, "spam"]]);
  assert_eq!(relays, Some(vec!["wss://reporter.test/".into()]));
  assert!(runner.events.has_event(&event.id));
  assert!(is_valid_report(&event));
}

#[tokio::test(start_paused = true)]
async fn event_and_blob_reports_separate_target_reasons_from_context() {
  let runner = runner();
  let target = signed(&runner, 1, vec![], "target").await;
  let hash = "c".repeat(64);
  let event = one(&runner, report_event(&target, "illegal", "")).await;
  assert_eq!(event.tags[0], ["p", &target.pubkey]);
  assert_eq!(event.tags[1], ["e", &target.id, "illegal"]);
  let server = "https://example.com/file";
  let blob = one(
    &runner,
    report_blob(&hash, &target, "malware", "unsafe", vec![server.into()]),
  )
  .await;
  assert_eq!(blob.content, "unsafe");
  assert_eq!(blob.tags[0], ["p", &target.pubkey]);
  assert_eq!(blob.tags[1], ["e", &target.id]);
  assert_eq!(blob.tags[2], ["x", &hash, "malware"]);
  assert_eq!(blob.tags[3], ["server", server]);
  assert!(is_valid_report(&blob));
  assert!(
    collect(&runner, report_blob("bad", &target, "malware", "", vec![]))
      .await
      .is_err()
  );
}

#[tokio::test(start_paused = true)]
async fn comments_route_to_parent_inboxes_then_distinct_author_outboxes() {
  let runner = runner();
  let parent_key = PrivateKeySigner::new();
  let parent = parent_key
    .sign_event(blank_event_template(1))
    .await
    .unwrap();
  let inbox = "wss://parent.test/";
  let outbox = "wss://author.test/";
  let shared = "wss://shared.test/";
  seed_relays(&runner, &parent_key, 10002, &[inbox, shared]).await;
  seed_relays(&runner, &*runner.signer, 10002, &[outbox, shared]).await;
  let pointer = CommentPointer::Event(CommentEventPointer {
    kind: parent.kind,
    id: parent.id.clone(),
    pubkey: Some(parent.pubkey.clone()),
    relay: None,
  });
  for reference in [
    crate::common::factories::CommentParent::from(&parent),
    pointer.into(),
    EventPointer::from(&parent).into(),
  ] {
    let (comment, relays) = routed(
      &runner,
      create_comment(reference, "looks good #rust", Default::default()),
    )
    .await;
    assert_eq!(comment.kind, 1111);
    assert_eq!(comment.content, "looks good #rust");
    assert!(has(&comment, "e", &parent.id));
    assert!(has(&comment, "E", &parent.id));
    assert!(has(&comment, "p", &parent.pubkey));
    assert!(has(&comment, "t", "rust"));
    assert_eq!(
      relays,
      Some(vec![inbox.into(), shared.into(), outbox.into()])
    );
  }
  let mut article = address(30023, "article");
  article.pubkey = parent_key.public_key();
  let (comment, relays) = routed(
    &runner,
    create_comment(article, "article", Default::default()),
  )
  .await;
  assert!(has(&comment, "k", "30023"));
  assert_eq!(
    relays,
    Some(vec![inbox.into(), shared.into(), outbox.into()])
  );
  let external = CommentPointer::External(parse_external_pointer("https://example.test/").unwrap());
  let (comment, relays) = routed(
    &super::runner(),
    create_comment(external, "external", Default::default()),
  )
  .await;
  assert!(has(&comment, "i", "https://example.test/"));
  assert_eq!(relays, None);
}

#[tokio::test(start_paused = true)]
async fn legacy_replies_target_the_correspondent_and_expose_only_requested_emojis() {
  let runner = runner();
  let bob = runner.signer.get_public_key().await.unwrap();
  let alice = PrivateKeySigner::new();
  let key = alice.public_key();
  let relay = "wss://alice-relay.com/";
  seed_relays(&runner, &alice, 10002, &["wss://alice-inbox.test/"]).await;
  seed_relays(&runner, &alice, 10050, &[relay]).await;
  let incoming = alice
    .sign_event(EventTemplate {
      tags: vec![vec!["p".into(), bob.clone()]],
      ..blank_event_template(4)
    })
    .await
    .unwrap();
  let outgoing = signed(&runner, 4, vec![vec!["p".into(), key.clone()]], "").await;
  let options = LegacyMessageOptions {
    expiration: Some(4102444800),
    emojis: vec![emoji()],
  };
  for (action, parent) in [
    (send_legacy_message(&key, ":wave:", options.clone()), None),
    (
      reply_to_legacy_message(&incoming, ":wave:", options.clone()),
      Some(&incoming),
    ),
    (
      reply_to_legacy_message(&outgoing, ":wave:", options),
      Some(&outgoing),
    ),
  ] {
    let (event, relays) = routed(&runner, action).await;
    assert_eq!(event.kind, 4);
    assert_eq!(relays, Some(vec![relay.into()]));
    assert!(has(&event, "p", &key));
    assert_eq!(get_tag_value(&event, "e"), parent.map(|p| p.id.as_str()));
    assert!(has(&event, "expiration", "4102444800"));
    assert!(
      event
        .tags
        .contains(&vec!["emoji".into(), "wave".into(), emoji().url])
    );
    assert_ne!(event.content, ":wave:");
    assert_eq!(
      alice.nip04_decrypt(&bob, &event.content).await.unwrap(),
      ":wave:"
    );
    assert_eq!(
      get_encrypted_content(&runner.events.get_cached_event(&event.id).unwrap()),
      Some(":wave:")
    );
  }
  let no_tag = signed(&runner, 4, vec![], "").await;
  assert_eq!(
    collect(
      &runner,
      reply_to_legacy_message(&no_tag, "x", Default::default())
    )
    .await,
    Err(ActionError::Invalid("Could not determine reply recipient"))
  );
  let wrong = signed(&runner, 1, vec![], "").await;
  assert_eq!(
    collect(
      &runner,
      reply_to_legacy_message(&wrong, "x", Default::default())
    )
    .await,
    Err(ActionError::Invalid(
      "Legacy messages can only reply to other legacy messages"
    ))
  );
}

#[tokio::test(start_paused = true)]
async fn wrapped_messages_keep_emoji_and_reply_references_inside_the_rumor() {
  let mut runner = runner();
  runner.save_to_store = false;
  let alice = PrivateKeySigner::new();
  let key = alice.public_key();
  let bob = runner.signer.get_public_key().await.unwrap();
  let parent = signed(&runner, 14, vec![vec!["p".into(), key.clone()]], "parent").await;
  let options = WrappedMessageOptions {
    emojis: vec![emoji()],
    ..Default::default()
  };
  let text = "hello :wave: :unknown:";
  for (action, reply) in [
    (
      send_wrapped_message(key.clone(), text, options.clone()),
      false,
    ),
    (
      reply_to_wrapped_message(parent.clone(), text, options),
      true,
    ),
  ] {
    let mut gifts = rx::try_bounded(runner.exec_cached(action), Capacity::new(4).unwrap());
    let mut recipients = Vec::new();
    while let Some(gift) = gifts.next().await {
      let gift = gift.unwrap();
      let recipient = get_tag_value(&gift, "p").unwrap().to_owned();
      assert_eq!(gift.kind, 1059);
      assert!(is_gift_wrap_unlocked(&gift));
      let seal = get_gift_wrap_seal(&gift).unwrap();
      assert_eq!(seal.kind, 13);
      let rumor = get_gift_wrap_rumor(&gift).unwrap();
      assert_eq!(rumor.kind, 14);
      assert_eq!(rumor.pubkey, bob);
      assert_eq!(rumor.content, text);
      assert!(
        rumor
          .tags
          .contains(&vec!["emoji".into(), "wave".into(), emoji().url])
      );
      assert_eq!(has(&rumor, "e", &parent.id), reply);
      assert!(!has(&gift, "emoji", "wave"));
      assert!(!has(&seal, "emoji", "wave"));
      let wire = gift.into_event();
      assert!(!serde_json::to_string(&wire).unwrap().contains(text));
      let mut received = CachedEvent::new(wire);
      let signer: &dyn Signer = if recipient == key {
        &alice
      } else {
        &*runner.signer
      };
      let opened = unlock_gift_wrap(&mut received, signer).await.unwrap();
      assert_eq!(opened.into_event(), rumor);
      recipients.push(recipient);
    }
    recipients.sort();
    let mut expected = vec![bob.clone(), key.clone()];
    expected.sort();
    assert_eq!(recipients, expected);
    assert_eq!(runner.events.size(), 0);
  }
}

#[tokio::test(start_paused = true)]
async fn gift_wraps_deduplicate_recipients_and_use_nonempty_dm_relays_or_inboxes() {
  let runner = runner();
  let bob = runner.signer.get_public_key().await.unwrap();
  let alice = PrivateKeySigner::new();
  let carol = PrivateKeySigner::new();
  let alice_key = alice.public_key();
  let carol_key = carol.public_key();
  let bob_relay = "wss://bob.test/";
  let alice_relay = "wss://alice.test/";
  let carol_relay = "wss://carol.test/";
  seed_relays(&runner, &*runner.signer, 10050, &[bob_relay]).await;
  seed_relays(&runner, &alice, 10050, &[alice_relay]).await;
  seed_relays(&runner, &carol, 10050, &[]).await;
  seed_relays(&runner, &carol, 10002, &[carol_relay]).await;
  let participants = vec![
    bob.clone(),
    alice_key.clone(),
    carol_key.clone(),
    alice_key.clone(),
  ];
  let rumor = WrappedMessageFactory::create(participants.clone(), "hello")
    .stamp_with(runner.signer.clone())
    .await
    .unwrap();
  let gifts = published(
    &runner,
    gift_wrap_message_to_participants(rumor, GiftWrapOptions::default()),
  )
  .await;
  assert_eq!(gifts.len(), 3);
  for (key, relay) in [
    (&bob, bob_relay),
    (&alice_key, alice_relay),
    (&carol_key, carol_relay),
  ] {
    let (gift, relays) = gifts.iter().find(|(gift, _)| has(gift, "p", key)).unwrap();
    assert_eq!(gift.kind, 1059);
    assert_eq!(*relays, Some(vec![relay.into()]));
    assert!(is_gift_wrap_unlocked(
      &runner.events.get_cached_event(&gift.id).unwrap()
    ));
  }
  let calls = Arc::new(AtomicUsize::new(0));
  let sender = runner.clone().with_publisher({
    let calls = calls.clone();
    move |_, _| {
      calls.fetch_add(1, Ordering::SeqCst);
      async { Err(ActionError::Publish("relay rejected".into())) }
    }
  });
  sender
    .run(send_wrapped_message(participants, "hi", Default::default()))
    .await
    .unwrap();
  assert_eq!(calls.load(Ordering::SeqCst), 3);
  let wrong = gift_wrap_message_to_participants(blank_event_template(1), Default::default());
  assert_eq!(
    collect(&runner, wrong).await,
    Err(ActionError::Invalid("Expected a direct message rumor"))
  );
  let invalid = send_wrapped_message("invalid", "stop", Default::default());
  assert!(collect(&runner, invalid).await.is_err());
}

#[tokio::test(start_paused = true)]
async fn invalid_parent_and_recipient_references_never_reach_a_publisher() {
  let runner = runner();
  let note = signed(&runner, 1, vec![], "note").await;
  let comment = |kind, author| {
    create_comment(
      CommentPointer::Event(CommentEventPointer {
        kind,
        id: note.id.clone(),
        pubkey: Some(author),
        relay: None,
      }),
      "reply",
      Default::default(),
    )
  };
  assert_eq!(
    collect(&runner, comment(1, "bad".into())).await,
    Err(ActionError::Cast(crate::casts::CastError::InvalidPubkey))
  );
  assert!(matches!(
    collect(&runner, comment(1111, note.pubkey.clone())).await,
    Err(ActionError::Factory(_))
  ));
  assert_eq!(
    collect(
      &runner,
      send_legacy_message("bad", "hello", Default::default())
    )
    .await,
    Err(ActionError::Cast(crate::casts::CastError::InvalidPubkey))
  );
  assert!(matches!(
    collect(
      &runner,
      reply_to_wrapped_message(note, "reply", Default::default())
    )
    .await,
    Err(ActionError::Factory(_))
  ));
  assert_eq!(runner.events.size(), 0);
}
