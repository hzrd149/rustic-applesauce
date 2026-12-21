use super::*;

#[tokio::test]
async fn ndr_group_invites_round_trip_sender_key_messages_attachments_and_renames() {
  let relay = Arc::new(TestRelay::default());
  let defaults = BehaviorSubject::shared(vec![wave("wave.png")]);
  let mut config = options(&relay, 1);
  config.emoji_stream = Some(defaults.clone().into_cloneable_boxed());
  let alice = NdrMessagesClient::new(config).unwrap();
  let bob = new_client(&relay, 2);
  tokio::join!(register(&alice), register(&bob));
  let outgoing = alice
    .create_group(
      "Team",
      &[
        bob.pubkey().into(),
        alice.pubkey().into(),
        bob.pubkey().into(),
      ],
    )
    .await
    .unwrap();
  let id = outgoing.group_id();
  assert_eq!(outgoing.client().pubkey(), alice.pubkey());
  assert_eq!(outgoing.id(), format!("group:{id}"));
  let incoming = NdrGroupConversation::new(bob.clone(), id);
  let invited = until(bob.groups(), |groups| {
    groups.iter().any(|g| g.data.id == id)
  })
  .await;
  assert_eq!(invited.len(), 1);
  assert_eq!(invited[0].data.name, "Team");
  assert_eq!(invited[0].data.accepted, Some(false));
  assert_eq!(invited[0].data.members.len(), 2);
  assert!(value(incoming.pending()).await);
  assert!(!value(incoming.can_send()).await);
  assert!(!value(incoming.admin()).await);
  assert!(value(outgoing.admin()).await);
  assert!(outgoing.is_admin(&invited[0]));
  assert!(!value(outgoing.sending()).await);
  assert!(value(incoming.last_message()).await.is_none());
  assert!(incoming.mark_seen().await.is_ok());
  let summaries = value(bob.conversations()).await;
  assert!(
    summaries
      .iter()
      .any(|summary| summary.id == incoming.id() && summary.group_id.as_deref() == Some(id))
  );
  incoming.accept().await.unwrap();
  assert!(!value(incoming.pending()).await);
  assert!(value(incoming.can_send()).await);
  assert!(incoming.rename("unauthorized").await.is_err());
  let sent = outgoing.send(chat("welcome :wave:")).await.unwrap();
  assert_eq!(sent.conversation_id, outgoing.id());
  assert_eq!(sent.content, "welcome :wave:");
  assert_eq!(sent.sender, alice.pubkey());
  assert_eq!(sent.emojis, alice.emojis());
  let received = wait_message(incoming.messages(), &sent.id, NdrDeliveryState::Received).await;
  assert_eq!(received.emojis, sent.emojis);
  assert_eq!(value(incoming.last_message()).await, Some(received.clone()));
  incoming.mark_seen().await.unwrap();
  assert_eq!(bob.history().last_read(incoming.id()), received.created_at);
  incoming.react(&received.id, "+").await.unwrap();
  let reacted = until(outgoing.messages(), |messages| {
    messages.iter().any(|m| m.reactions.contains_key("+"))
  })
  .await;
  assert_eq!(reacted[0].reactions["+"], [bob.pubkey()]);
  let _ = defaults.clone().on_next(vec![wave("updated.png")]);
  outgoing
    .set_draft(MessageDraft {
      content: "updated :wave:".into(),
      ..Default::default()
    })
    .await
    .unwrap();
  assert_eq!(
    rx::first_value_from(outgoing.draft())
      .await
      .unwrap()
      .unwrap()
      .content,
    "updated :wave:"
  );
  outgoing.send_draft(vec![]).await.unwrap();
  let messages = until(incoming.messages(), |messages| {
    messages.iter().any(|m| m.content == "updated :wave:")
  })
  .await;
  assert_eq!(
    messages
      .iter()
      .find(|m| m.content == "updated :wave:")
      .unwrap()
      .emojis,
    [wave("updated.png")]
  );
  assert!(
    rx::first_value_from(outgoing.draft())
      .await
      .unwrap()
      .is_none()
  );
  let thanks = incoming.send(chat("thanks")).await.unwrap();
  let delivered = wait_message(outgoing.messages(), &thanks.id, NdrDeliveryState::Received).await;
  assert_eq!(delivered.content, "thanks");
  assert_eq!(delivered.sender, bob.pubkey());
  let file = outgoing
    .upload_file(&blob(), Default::default())
    .await
    .unwrap();
  let attached = outgoing
    .send(NdrSendRequest {
      attachments: vec![file.clone()],
      ..Default::default()
    })
    .await
    .unwrap();
  let received = wait_message(
    incoming.messages(),
    &attached.id,
    NdrDeliveryState::Received,
  )
  .await;
  assert_eq!(received.attachments[0].url, file.url);
  assert_eq!(received.attachments[0].decryption_key, file.decryption_key);
  outgoing.rename(" Core team ").await.unwrap();
  let replacement = until(incoming.group(), |record| {
    record.as_ref().is_some_and(|g| g.data.name == "Core team")
  })
  .await
  .unwrap();
  assert_eq!(replacement.revision, 2);
  assert_eq!(replacement.data.accepted, Some(true));
  incoming.leave().await.unwrap();
  assert!(value(incoming.group()).await.is_none());
  assert!(value(incoming.messages()).await.is_empty());
  assert!(incoming.send(chat("after leaving")).await.is_err());
  let mut sending = rx::latest(incoming.sending());
  assert_eq!(sending.next().await, Some(false));
  incoming.dispose();
  assert_eq!(sending.next().await, None);
  bob.dispose();
  alice.dispose();
}

#[tokio::test]
async fn ndr_group_removal_updates_every_member_and_rotates_the_sender_key() {
  let relay = Arc::new(TestRelay::default());
  let alice = new_client(&relay, 1);
  let bob = new_client(&relay, 2);
  let charlie = new_client(&relay, 3);
  tokio::join!(register(&alice), register(&bob), register(&charlie));
  let team = alice
    .create_group("Team", &[bob.pubkey().into()])
    .await
    .unwrap();
  let guest = charlie.group(team.group_id());
  let member = bob.group(team.group_id());
  assert!(until(member.pending(), |pending| *pending).await);
  member.accept().await.unwrap();
  assert!(value(guest.group()).await.is_none());
  team.add_member(charlie.pubkey()).await.unwrap();
  assert!(until(guest.pending(), |pending| *pending).await);
  guest.accept().await.unwrap();
  let before = team.send(chat("before")).await.unwrap();
  wait_message(guest.messages(), &before.id, NdrDeliveryState::Received).await;
  team.remove_member(charlie.pubkey()).await.unwrap();
  let removed = until(guest.group(), |group| {
    group.as_ref().is_some_and(|g| g.removed)
  })
  .await
  .unwrap();
  assert_eq!(removed.revision, 3);
  assert!(!value(guest.can_send()).await);
  assert!(guest.react(&before.id, "!").await.is_err());
  let after = team.send(chat("after")).await.unwrap();
  wait_message(member.messages(), &after.id, NdrDeliveryState::Received).await;
  assert!(
    value(guest.messages())
      .await
      .iter()
      .all(|message| message.id != after.id)
  );
  charlie.dispose();
  bob.dispose();
  alice.dispose();
}

#[tokio::test]
async fn ndr_private_group_delivery_hands_every_member_a_pairwise_envelope_only() {
  let relay = Arc::new(TestRelay::default());
  let mut config = options(&relay, 1);
  config.private_group_delivery = true;
  let alice = NdrMessagesClient::new(config).unwrap();
  let bob = new_client(&relay, 2);
  tokio::join!(register(&alice), register(&bob));
  let group = alice
    .create_group("private", &[bob.pubkey().into()])
    .await
    .unwrap();
  let inbox = bob.group(group.group_id());
  until(inbox.pending(), |pending| *pending).await;
  inbox.accept().await.unwrap();

  let sent = group.send(chat("private group message")).await.unwrap();
  let message = wait_message(inbox.messages(), &sent.id, NdrDeliveryState::Received).await;
  assert_eq!(message.sender, alice.pubkey());
  assert_eq!(message.content, sent.content);
  wait_message(group.messages(), &sent.id, NdrDeliveryState::Published).await;
  group.react(&sent.id, "+").await.unwrap();
  until(inbox.messages(), |items| {
    items
      .iter()
      .any(|message| message.reactions.contains_key("+"))
  })
  .await;
  assert!(relay.events.lock().iter().all(|event| event.kind != 21113));
  let unavailable = alice
    .create_group("unavailable", &[signer(7).public_key()])
    .await
    .unwrap();
  let queued = unavailable
    .send(chat("awaiting device discovery"))
    .await
    .unwrap();
  assert_eq!(queued.delivery, NdrDeliveryState::Queued);
  unavailable.leave().await.unwrap();

  let reply = inbox.send(chat("standard delivery")).await.unwrap();
  wait_message(group.messages(), &reply.id, NdrDeliveryState::Received).await;
  alice.dispose();
  bob.dispose();
}
