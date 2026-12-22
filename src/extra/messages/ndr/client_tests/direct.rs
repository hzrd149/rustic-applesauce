use super::*;

#[tokio::test]
async fn ndr_direct_conversations_round_trip_custom_emojis_receipts_replies_and_reactions() {
  let relay = Arc::new(TestRelay::default());
  let defaults = BehaviorSubject::shared(vec![wave("wave.png")]);
  let mut config = options(&relay, 1);
  config.emoji_stream = Some(defaults.clone().into_cloneable_boxed());
  let alice = NdrMessagesClient::new(config).unwrap();
  let bob = new_client(&relay, 2);
  tokio::join!(register(&alice), register(&bob));
  let outgoing = alice.conversation(bob.pubkey());
  let incoming = NdrConversation::new(bob.clone(), alice.pubkey());
  assert_eq!(outgoing.client().pubkey(), alice.pubkey());
  assert_eq!(incoming.peer(), alice.pubkey());
  assert_eq!(incoming.id(), alice.pubkey());
  assert!(!value(outgoing.sending()).await);
  assert!(value(incoming.last_message()).await.is_none());
  assert!(value(outgoing.peer_devices()).await.is_none());
  assert!(until(outgoing.can_send(), |enabled| *enabled).await);
  let mut changes = rx::latest(incoming.messages());
  assert!(changes.next().await.unwrap().is_empty());
  let sent = outgoing.send(chat("  Hello :wave:  ")).await.unwrap();
  assert_eq!(sent.content, "Hello :wave:");
  assert!([NdrDeliveryState::Published, NdrDeliveryState::Queued].contains(&sent.delivery));
  assert_eq!(sent.emojis, alice.emojis());
  assert_eq!(sent.emojis, vec![wave("wave.png")]);
  assert_eq!(sent.sender, alice.pubkey());
  assert_eq!(
    sent.sender_device,
    alice.runtime().get_state().current_device_pubkey
  );
  let message = wait_message(incoming.messages(), &sent.id, NdrDeliveryState::Received).await;
  assert_eq!(message.emojis, sent.emojis);
  assert_eq!(message.sender, alice.pubkey());
  assert_eq!(message.conversation_id, alice.pubkey());
  assert_eq!(value(incoming.last_message()).await.unwrap().id, sent.id);
  let summary = value(bob.conversations()).await.pop().unwrap();
  assert_eq!(summary.unread, 1);
  assert_eq!(
    summary.last_message.unwrap().delivery,
    NdrDeliveryState::Received
  );
  wait_message(outgoing.messages(), &sent.id, NdrDeliveryState::Delivered).await;
  assert_eq!(value(alice.pending_publications()).await, 0);

  incoming.react(&message.id, "+").await.unwrap();
  incoming.mark_seen().await.unwrap();
  incoming.mark_seen().await.unwrap();
  let seen = wait_message(outgoing.messages(), &message.id, NdrDeliveryState::Seen).await;
  assert_eq!(seen.reactions["+"], [bob.pubkey()]);
  assert_eq!(value(bob.conversations()).await[0].unread, 0);

  let reply = incoming
    .send(NdrSendRequest {
      reply_to: Some(message.id.clone()),
      emojis: Some(vec![wave("reply.png")]),
      ..chat("reply :wave:")
    })
    .await
    .unwrap();
  let received = wait_message(outgoing.messages(), &reply.id, NdrDeliveryState::Received).await;
  assert_eq!(received.reply_to, Some(message.id));
  assert_eq!(received.emojis, reply.emojis);
  let _ = defaults.clone().on_next(vec![wave("new.png")]);
  let snapshot = MessageDraft {
    content: "edited :wave:".into(),
    ..Default::default()
  };
  outgoing.set_draft(snapshot.clone()).await.unwrap();
  assert!(outgoing.load_draft().await.unwrap().as_deref() == Some(&snapshot));
  let current = rx::first_value_from(outgoing.draft()).await.unwrap();
  assert_eq!(current.unwrap().content, "edited :wave:");
  outgoing.send_draft(vec![]).await.unwrap();
  assert!(outgoing.load_draft().await.unwrap().is_none());
  let updated = until(incoming.messages(), |all| {
    all.iter().any(|m| m.content == "edited :wave:")
  })
  .await;
  assert_eq!(
    updated
      .iter()
      .find(|m| m.content == "edited :wave:")
      .unwrap()
      .emojis,
    [wave("new.png")]
  );
  let disabled = outgoing
    .send(NdrSendRequest {
      emojis: Some(vec![]),
      ..chat("disabled :wave:")
    })
    .await
    .unwrap();
  assert!(disabled.emojis.is_empty());
  assert!(outgoing.clear_draft().await.is_ok());
  assert!(
    relay
      .events
      .lock()
      .iter()
      .all(|event| !event.content.contains("Hello"))
  );
  alice.dispose();
  bob.dispose();
}

#[tokio::test]
async fn ndr_files_survive_imeta_and_kind_fifteen_receipts_remain_distinct() {
  let relay = Arc::new(TestRelay::default());
  let alice = new_client(&relay, 1);
  let bob = new_client(&relay, 2);
  tokio::join!(register(&alice), register(&bob));
  let outgoing = alice.conversation(bob.pubkey());
  let incoming = bob.conversation(alice.pubkey());
  let attachment = outgoing
    .upload_file(&blob(), Default::default())
    .await
    .unwrap();
  let url = attachment.url.as_ref().unwrap();
  let uploaded = outgoing
    .send(NdrSendRequest {
      attachments: vec![attachment.clone()],
      ..chat("look")
    })
    .await
    .unwrap();
  assert_eq!(uploaded.content, format!("look\n{url}"));
  let message = wait_message(
    incoming.messages(),
    &uploaded.id,
    NdrDeliveryState::Received,
  )
  .await;
  assert_eq!(message.attachments.len(), 1);
  let received = &message.attachments[0];
  assert_eq!(received.url, attachment.url);
  assert_eq!(received.mime_type.as_deref(), Some("image/png"));
  assert_eq!(received.decryption_key, attachment.decryption_key);
  wait_message(
    outgoing.messages(),
    &uploaded.id,
    NdrDeliveryState::Delivered,
  )
  .await;
  assert_eq!(value(outgoing.messages()).await.len(), 1);
  assert_eq!(
    outgoing.send(chat(" ")).await.unwrap_err(),
    MessageError::InvalidMessage
  );

  let file = alice
    .runtime()
    .send_message(
      bob.pubkey(),
      EventTemplate {
        kind: 15,
        content: url.clone(),
        tags: vec![
          vec!["file-type".into(), "image/jpeg".into()],
          vec!["encryption-algorithm".into(), "aes-gcm".into()],
          vec!["decryption-key".into(), "11".repeat(32)],
          vec!["decryption-nonce".into(), "22".repeat(12)],
        ],
        ..Default::default()
      },
    )
    .await
    .unwrap();
  let received = wait_message(incoming.messages(), &file.id, NdrDeliveryState::Received).await;
  assert!(received.content.is_empty());
  assert_eq!(received.attachments[0].url.as_ref(), Some(url));
  assert_eq!(
    received.attachments[0].mime_type.as_deref(),
    Some("image/jpeg")
  );
  alice.dispose();
  bob.dispose();
}

#[tokio::test]
async fn ndr_typing_settings_and_deletion_follow_the_lifetime_of_the_chat() {
  let relay = Arc::new(TestRelay::default());
  let alice = new_client(&relay, 1);
  let bob = new_client(&relay, 2);
  tokio::join!(register(&alice), register(&bob));
  let outgoing = alice.conversation(bob.pubkey());
  let incoming = bob.conversation(alice.pubkey());
  assert!(!value(incoming.typing()).await);
  outgoing.send_typing();
  outgoing.send_typing();
  assert!(until(incoming.typing(), |typing| *typing).await);
  assert_eq!(value(bob.typing_deadlines()).await.len(), 1);
  outgoing.set_ttl(Some(90)).await.unwrap();
  assert_eq!(value(outgoing.ttl()).await, Some(90));
  assert_eq!(until(incoming.ttl(), Option::is_some).await, Some(90));
  let timed = outgoing.send(chat("later")).await.unwrap();
  assert_eq!(timed.expires_at, Some(timed.created_at + 90));
  wait_message(incoming.messages(), &timed.id, NdrDeliveryState::Received).await;
  assert!(!value(incoming.typing()).await);
  outgoing.set_ttl(None).await.unwrap();
  assert_eq!(until(incoming.ttl(), Option::is_none).await, None);
  outgoing
    .set_draft(MessageDraft {
      content: "temporary".into(),
      ..Default::default()
    })
    .await
    .unwrap();
  outgoing.delete().await.unwrap();
  assert!(value(outgoing.messages()).await.is_empty());
  assert!(outgoing.load_draft().await.unwrap().is_none());
  assert!(
    alice
      .runtime()
      .get_known_device_identity_pubkeys_for_owner(bob.pubkey())
      .unwrap()
      .is_empty()
  );
  let mut sending = rx::latest(outgoing.sending());
  assert_eq!(sending.next().await, Some(false));
  outgoing.dispose();
  assert_eq!(sending.next().await, None);
  alice.dispose();
  bob.dispose();
}

#[tokio::test(start_paused = true)]
async fn ndr_typing_replaces_deadlines_without_repeating_unchanged_states() {
  let deadlines = BehaviorSubject::shared(None);
  let mut states = rx::latest(typing_until(deadlines.clone().into_cloneable_boxed()));
  assert_eq!(states.next().await, Some(false));
  let now = conversation::millis();
  let _ = deadlines.clone().on_next(Some(now + 1_000));
  assert_eq!(states.next().await, Some(true));
  let _ = deadlines.clone().on_next(Some(now + 10_000));
  tokio::task::yield_now().await;
  tokio::time::advance(Duration::from_secs(2)).await;
  assert!(
    tokio::time::timeout(Duration::from_millis(100), states.next())
      .await
      .is_err()
  );
  tokio::time::advance(Duration::from_secs(10)).await;
  assert_eq!(states.next().await, Some(false));
}
