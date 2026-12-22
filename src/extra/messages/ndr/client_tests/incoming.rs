use super::*;

async fn inner(kind: u64, content: &str, tags: Vec<Vec<String>>) -> Event {
  let mut event = signed(2, kind, unix_now(), content, tags).await;
  event.sig.clear();
  event
}

#[tokio::test]
async fn ndr_received_rumors_handle_sibling_copies_group_labels_and_malformed_settings() {
  let relay = Arc::new(TestRelay::default());
  let mut config = options(&relay, 1);
  config.delivered_receipts = false;
  let client = NdrMessagesClient::new(config).unwrap();
  let me = client.pubkey();
  let peer = signer(2).public_key();
  let history = client.history();
  let direct = inner(14, "incoming", vec![]).await;
  assert_eq!(
    client.receive_direct(&direct, &peer, None).await.unwrap(),
    None
  );
  assert_eq!(
    history.messages(&peer)[0].delivery,
    NdrDeliveryState::Received
  );
  assert_eq!(history.conversations()[0].unread, 1);

  let copy = inner(
    14,
    "outgoing",
    vec![vec!["p".into(), me.into()], vec!["p".into(), peer.clone()]],
  )
  .await;
  let device = Some(signer(4).public_key());
  client
    .receive_direct(&copy, me, device.clone())
    .await
    .unwrap();
  let stored = history
    .messages(&peer)
    .into_iter()
    .find(|msg| msg.id == copy.id)
    .unwrap();
  assert_eq!(stored.delivery, NdrDeliveryState::Published);
  assert_eq!(stored.sender_device, device);
  let typing = inner(u64::from(ndr::TYPING_KIND), "", vec![]).await;
  client.receive_direct(&typing, me, None).await.unwrap();
  assert!(!value(client.conversation(me).typing()).await);
  client.receive_direct(&direct, me, None).await.unwrap();
  assert_eq!(history.messages(&peer).len(), 2);
  let seen = inner(
    15,
    "seen",
    vec![
      vec!["p".into(), peer.clone()],
      vec!["e".into(), direct.id.clone()],
    ],
  )
  .await;
  client.receive_direct(&seen, me, None).await.unwrap();
  assert_eq!(history.last_read(&peer), seen.created_at);
  assert_eq!(history.conversations()[0].unread, 0);
  let junk = inner(15, "receipt?", vec![]).await;
  client.receive_direct(&junk, &peer, None).await.unwrap();
  let mut errors = watch_errors(&client);
  let settings = inner(10448, "{", vec![]).await;
  client.receive_direct(&settings, &peer, None).await.unwrap();
  assert_eq!(
    errors.next().await,
    Some(NdrClientError {
      operation: NdrOperation::Receive,
      error: MessageError::InvalidData
    })
  );
  let unsupported = inner(0, "unknown", vec![]).await;
  client
    .receive_direct(&unsupported, &peer, None)
    .await
    .unwrap();
  assert_eq!(history.messages(&peer).len(), 2);

  let group = inner(14, "labeled", vec![vec!["l".into(), "group".into()]]).await;
  client.receive_direct(&group, &peer, None).await.unwrap();
  assert!(history.messages("group:group").is_empty());
  history
    .put_group(NdrGroupRecord {
      data: NdrGroupData {
        id: "group".into(),
        members: vec![me.into(), peer.clone()],
        ..Default::default()
      },
      ..Default::default()
    })
    .await
    .unwrap();
  client.receive_direct(&group, &peer, None).await.unwrap();
  assert_eq!(history.messages("group:group")[0].content, "labeled");
  let unlinked = inner(7, "+", vec![]).await;
  client.receive_direct(&unlinked, &peer, None).await.unwrap();
  let unknown = inner(0, "ignored", vec![vec!["l".into(), "group".into()]]).await;
  client.receive_direct(&unknown, &peer, None).await.unwrap();
  let reaction = inner(
    7,
    "+",
    vec![
      vec!["l".into(), "group".into()],
      vec!["e".into(), group.id.clone()],
    ],
  )
  .await;
  client.receive_direct(&reaction, &peer, None).await.unwrap();
  assert_eq!(history.messages("group:group")[0].reactions["+"], [peer]);
}

#[tokio::test]
async fn ndr_a_missing_or_malformed_device_roster_does_not_authorize_sending() {
  let relay = Arc::new(TestRelay::default());
  let alice = new_client(&relay, 1);
  register(&alice).await;
  let bob = new_client(&relay, 2);
  let outgoing = alice.conversation(bob.pubkey());
  let mut discovered = rx::latest(outgoing.peer_devices());
  assert!(discovered.next().await.unwrap().is_none());
  relay
    .publish(vec![], signed(2, 37368, unix_now(), "other", vec![]).await)
    .await
    .unwrap();
  let queued = outgoing.send(chat("no devices")).await.unwrap();
  assert_eq!(queued.delivery, NdrDeliveryState::Queued);
  let group = alice
    .create_group("unavailable", &[bob.pubkey().into()])
    .await
    .unwrap();
  assert_eq!(value(alice.pending_publications()).await, 0);
  assert!(
    !relay
      .events
      .lock()
      .iter()
      .any(|e| e.kind == u64::from(ndr::MESSAGE_EVENT_KIND))
  );
  assert!(
    alice
      .conversation("invalid")
      .send(chat("bad"))
      .await
      .is_err()
  );
  register(&bob).await;
  let peer_devices = tokio::time::timeout(Duration::from_secs(3), discovered.next())
    .await
    .unwrap()
    .unwrap()
    .unwrap();
  assert_eq!(peer_devices.len(), 1);
  wait_message(
    bob.conversation(alice.pubkey()).messages(),
    &queued.id,
    NdrDeliveryState::Received,
  )
  .await;
  until(bob.groups(), |groups| {
    groups.iter().any(|entry| entry.data.id == group.group_id())
  })
  .await;
  let mut errors = watch_errors(&alice);
  let roster = relay
    .events
    .lock()
    .iter()
    .find(|event| event.pubkey == bob.pubkey() && runtime::parse_roster(event).is_some())
    .unwrap()
    .clone();
  let older = signed(
    2,
    37368,
    roster.created_at.saturating_sub(1),
    "",
    roster.tags,
  )
  .await;
  assert!(runtime::parse_roster(&older).is_some());
  relay.publish(vec![], older).await.unwrap();
  assert!(
    tokio::time::timeout(Duration::from_millis(5), discovered.next())
      .await
      .is_err()
  );
  for (content, tags) in [
    ("", vec![vec!["d".into(), "other-app".into()]]),
    (
      "not empty",
      vec![
        vec!["d".into(), "x".into()],
        vec!["type".into(), "app_keys_roster_snapshot".into()],
      ],
    ),
  ] {
    let invalid = signed(2, 37368, unix_now() + 10, content, tags).await;
    relay.publish(vec![], invalid).await.unwrap();
  }
  assert!(
    tokio::time::timeout(Duration::from_millis(5), errors.next())
      .await
      .is_err()
  );
  assert_eq!(
    alice
      .runtime()
      .get_known_device_identity_pubkeys_for_owner(bob.pubkey())
      .unwrap()
      .len(),
    1
  );
  assert!(
    tokio::time::timeout(Duration::from_millis(5), discovered.next())
      .await
      .is_err()
  );
  alice.dispose();
  bob.dispose();
}

#[tokio::test]
async fn ndr_direct_delivery_retries_signed_wire_data_and_restores_the_session() {
  let relay = Arc::new(TestRelay::default());
  let config = options(&relay, 1);
  let alice = NdrMessagesClient::new(config.clone()).unwrap();
  let bob = new_client(&relay, 2);
  tokio::join!(register(&alice), register(&bob));
  relay.offline.store(true, Ordering::SeqCst);
  let message = alice
    .conversation(bob.pubkey())
    .send(chat("queued"))
    .await
    .unwrap();
  assert_eq!(message.delivery, NdrDeliveryState::Queued);
  assert!(value(alice.pending_publications()).await > 0);
  assert!(bob.history().messages(alice.pubkey()).is_empty());
  alice.retry_publications().await.unwrap();
  let signed = relay.rejected.lock().clone();
  assert!(!signed.is_empty());
  alice.dispose();
  let replacement = NdrMessagesClient::new(config).unwrap();
  let mut failures = watch_errors(&replacement);
  replacement.start().await.unwrap();
  assert_eq!(
    failures.next().await.unwrap().operation,
    NdrOperation::Publish
  );
  assert!(value(replacement.pending_publications()).await > 0);
  relay.offline.store(false, Ordering::SeqCst);
  replacement.retry_publications().await.unwrap();
  assert_eq!(value(replacement.pending_publications()).await, 0);
  assert!(signed.iter().all(|wire| relay.events.lock().contains(wire)));
  let incoming = bob.conversation(replacement.pubkey());
  wait_message(incoming.messages(), &message.id, NdrDeliveryState::Received).await;
  wait_message(
    replacement.conversation(bob.pubkey()).messages(),
    &message.id,
    NdrDeliveryState::Delivered,
  )
  .await;
  let followup = incoming.send(chat("reply")).await.unwrap();
  wait_message(
    replacement.conversation(bob.pubkey()).messages(),
    &followup.id,
    NdrDeliveryState::Received,
  )
  .await;
}

#[tokio::test]
async fn ndr_unknown_wire_kinds_are_ignored_and_foreign_envelopes_do_not_create_messages() {
  let relay = Arc::new(TestRelay::default());
  let client = new_client(&relay, 1);
  register(&client).await;
  let runtime = client.runtime();
  runtime
    .receive(signed(2, 1, 1, "ignored", vec![]).await)
    .await
    .unwrap();
  runtime
    .receive(signed(2, 37368, 2, "other", vec![]).await)
    .await
    .unwrap();
  assert!(
    runtime
      .receive(signed(2, 1060, 3, "invalid", vec![]).await)
      .await
      .is_err()
  );
  assert!(client.history().conversations().is_empty());
  let mut errors = watch_errors(&client);
  client
    .0
    .inbox
    .send(signed(2, 1060, 4, "bad", vec![]).await)
    .await
    .unwrap();
  assert_eq!(
    errors.next().await.unwrap().operation,
    NdrOperation::Receive
  );
  client.dispose();
}

#[tokio::test]
async fn ndr_messages_finish_handoff_before_ack_and_preserve_concurrent_work() {
  let relay = Arc::new(TestRelay::default());
  let alice = new_client(&relay, 1);
  let bob = new_client(&relay, 2);
  tokio::join!(register(&alice), register(&bob));
  let outgoing = alice.conversation(bob.pubkey());
  relay.hold.store(true, Ordering::SeqCst);
  let first = tokio::time::timeout(Duration::from_secs(2), outgoing.send(chat("first")))
    .await
    .unwrap()
    .unwrap();
  assert_eq!(first.delivery, NdrDeliveryState::Queued);
  tokio::time::timeout(Duration::from_secs(2), relay.started.notified())
    .await
    .unwrap();
  let before = value(alice.pending_publications()).await;
  assert!(before > 0);
  let next = tokio::time::timeout(Duration::from_secs(2), outgoing.send(chat("second")))
    .await
    .unwrap()
    .unwrap();
  assert_eq!(next.delivery, NdrDeliveryState::Queued);
  assert!(value(alice.pending_publications()).await > before);
  relay.resume.notify_one();
  until(alice.pending_publications(), |count| *count == 0).await;
  let received = bob.conversation(alice.pubkey());
  for message in [first, next] {
    wait_message(received.messages(), &message.id, NdrDeliveryState::Received).await;
  }
  alice.dispose();
  bob.dispose();
}

#[tokio::test(start_paused = true)]
async fn ndr_outbox_wakes_for_periodic_retry_and_skips_empty_receipts() {
  let relay = Arc::new(TestRelay::default());
  let client = new_client(&relay, 1);
  client.start().await.unwrap();
  let runtime = client.runtime();
  runtime.send_receipt("unused", "seen", &[]).await.unwrap();
  let event = signed(2, 30078, 123, "invite", vec![]).await;
  runtime
    .enqueue_publication(event.clone(), None)
    .await
    .unwrap();
  tokio::time::advance(Duration::from_secs(29)).await;
  assert!(relay.events.lock().is_empty());
  tokio::time::advance(Duration::from_secs(1)).await;
  until(client.pending_publications(), |count| *count == 0).await;
  assert_eq!(*relay.events.lock(), [event]);
  client.dispose();
}
