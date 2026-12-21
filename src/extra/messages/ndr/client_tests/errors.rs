use super::*;

#[tokio::test(start_paused = true)]
async fn ndr_missing_relays_subscription_failures_and_discovery_deadlines_are_observable() {
  let relay = Arc::new(TestRelay::default());
  let mut config = options(&relay, 1);
  config.relays.clear();
  assert_eq!(
    NdrMessagesClient::new(config).err(),
    Some(MessageError::NoRelays)
  );

  let mut config = options(&relay, 1);
  config.app_keys_timeout = Duration::from_secs(1);
  config.fetch_timeout = Some(Duration::from_secs(5));
  relay.pending_fetch.store(true, Ordering::SeqCst);
  let client = NdrMessagesClient::new(config).unwrap();
  assert_eq!(client.start().await, Err(MessageError::Timeout));
  relay.pending_fetch.store(false, Ordering::SeqCst);

  relay.fail_fetch.store(true, Ordering::SeqCst);
  let client = new_client(&relay, 2);
  assert_eq!(client.start().await, Err(MessageError::Relay));
  relay.fail_fetch.store(false, Ordering::SeqCst);

  relay.fail_subscribe.store(true, Ordering::SeqCst);
  let client = new_client(&relay, 3);
  let mut errors = watch_errors(&client);
  client.start().await.unwrap();
  assert_eq!(
    errors.next().await,
    Some(NdrClientError {
      operation: NdrOperation::Subscribe,
      error: MessageError::Relay
    })
  );
  assert_eq!(value(client.lifecycle()).await, NdrClientLifecycle::Ready);
  client.0.closed.cancel();
  let _subscription = client
    .transport()
    .nostr_subscribe(Filter::default(), drop)
    .unwrap();
  assert!(
    tokio::time::timeout(Duration::from_secs(1), errors.next())
      .await
      .is_err()
  );
  client.dispose();
  assert_eq!(
    client.upload_file(&blob(), Default::default()).await.err(),
    Some(MessageError::Disposed)
  );
}

#[tokio::test]
async fn ndr_unloaded_runtime_missing_signer_and_bad_identifiers_do_not_mutate_storage() {
  let relay = Arc::new(TestRelay::default());
  let config = options(&relay, 1);
  let mut unsigned = config.clone();
  unsigned.signer = None;
  let template = signed(2, 30078, 123, "test", vec![]).await;
  let client = NdrMessagesClient::new(config).unwrap();
  let guarded = client.runtime();
  assert_eq!(
    guarded.enqueue_publication(template, None).await,
    Err(MessageError::NotLoaded)
  );
  assert_eq!(
    guarded.get_known_device_identity_pubkeys_for_owner("bad"),
    Err(MessageError::NotLoaded)
  );
  assert!(client.create_group("bad", &[]).await.is_err());
  assert!(client.prepare_registration(None).await.is_err());
  assert_eq!(client.rotate_invite().await, Err(MessageError::NotLoaded));
  assert_eq!(
    guarded
      .update_roster("missing", runtime::RosterChange::Rename("new"))
      .await,
    Err(MessageError::NotLoaded)
  );
  assert!(client.republish_invite().await.is_err());
  assert!(client.revoke_device("device").await.is_err());
  assert!(client.create_link_invite(None).await.is_err());
  assert!(
    guarded
      .register_device_identity("device", None)
      .await
      .is_err()
  );
  let group = client.group("group");
  let direct = client.conversation("invalid");
  assert!(group.rename("bad").await.is_err());
  assert!(group.leave().await.is_err());
  assert!(group.send(chat("")).await.is_err());
  assert!(direct.set_ttl(Some(30)).await.is_err());
  assert!(direct.delete().await.is_err());
  assert!(direct.react("missing", "!").await.is_err());
  assert!(
    guarded
      .send_group_event("unknown", Default::default())
      .await
      .is_err()
  );

  register(&client).await;
  assert_eq!(
    guarded
      .update_roster("missing", runtime::RosterChange::Rename("new"))
      .await,
    Err(MessageError::NotLoaded)
  );
  assert_eq!(
    guarded.get_known_device_identity_pubkeys_for_owner("bad"),
    Err(MessageError::InvalidPubkey)
  );
  assert_eq!(direct.delete().await, Err(MessageError::InvalidPubkey));
  assert_eq!(
    client.revoke_device("invalid").await,
    Err(MessageError::InvalidPubkey)
  );
  assert!(
    client
      .create_group("invalid", &["bad".into()])
      .await
      .is_err()
  );
  assert!(
    guarded
      .send_group_event("unknown", Default::default())
      .await
      .is_err()
  );
  assert_eq!(
    guarded.register_device_identity("bad", None).await,
    Err(MessageError::InvalidPubkey)
  );
  let actual = client
    .create_group("members", &[signer(2).public_key()])
    .await
    .unwrap();
  assert!(actual.add_member("invalid").await.is_err());
  assert!(actual.remove_member(client.pubkey()).await.is_err());
  assert!(actual.remove_member("invalid").await.is_err());
  let invalid = EventTemplate {
    kind: u64::MAX,
    ..Default::default()
  };
  assert!(
    guarded
      .send_group_event(actual.group_id(), invalid.clone())
      .await
      .is_err()
  );
  assert!(
    guarded
      .send_message(&signer(2).public_key(), invalid)
      .await
      .is_err()
  );
  assert_eq!(value(client.pending_publications()).await, 0);

  let prepared = client.prepare_registration(None).await.unwrap();
  let remote = NdrMessagesClient::new(unsigned).unwrap();
  assert_eq!(
    remote.publish_registration(prepared, None).await,
    Err(MessageError::SignerUnavailable)
  );
  assert_eq!(
    remote.approve_link("bad", None).await,
    Err(MessageError::SignerUnavailable)
  );
  assert_eq!(
    remote.revoke_device("bad").await,
    Err(MessageError::SignerUnavailable)
  );
  assert_eq!(
    remote.runtime().register_device_identity("bad", None).await,
    Err(MessageError::SignerUnavailable)
  );
  client.dispose();
}

#[tokio::test]
async fn ndr_runtime_propagates_relay_failures_for_roster_and_send_operations() {
  let relay = Arc::new(TestRelay::default());
  let alice = new_client(&relay, 1);
  alice.start().await.unwrap();
  let first = alice.prepare_registration(None).await.unwrap();
  relay.offline.store(true, Ordering::SeqCst);
  assert_eq!(
    alice.publish_registration(first.clone(), None).await,
    Err(MessageError::Rejected)
  );
  relay.offline.store(false, Ordering::SeqCst);
  alice.publish_registration(first, None).await.unwrap();

  let peer = signer(2).public_key();
  let team = alice
    .create_group("Team", std::slice::from_ref(&peer))
    .await
    .unwrap();
  let device = signer(3).public_key();
  alice
    .runtime()
    .register_device_identity(&device, None)
    .await
    .unwrap();
  let prepared = alice.prepare_registration(None).await.unwrap();
  let laptop = new_client(&relay, 1);
  laptop.start().await.unwrap();
  let url = laptop
    .create_link_invite(Some("https://example.test/"))
    .await
    .unwrap();
  relay.fail_fetch.store(true, Ordering::SeqCst);
  let runtime = alice.runtime();
  assert_eq!(
    runtime.register_device_identity(&device, None).await,
    Err(MessageError::Relay)
  );
  assert_eq!(
    alice.prepare_registration(None).await.unwrap_err(),
    MessageError::Relay
  );
  assert_eq!(alice.revoke_device(&device).await, Err(MessageError::Relay));
  assert_eq!(
    alice.publish_registration(prepared, None).await,
    Err(MessageError::Relay)
  );
  assert_eq!(
    alice.approve_link(&url, None).await,
    Err(MessageError::Relay)
  );
  relay.fail_store.store(true, Ordering::SeqCst);
  assert_eq!(
    alice.create_group("test", &[]).await.err(),
    Some(MessageError::Storage)
  );
  assert_eq!(team.rename("unpublished").await, Err(MessageError::Storage));
  assert_eq!(
    team.send(chat("unpublished")).await.err(),
    Some(MessageError::Storage)
  );
  assert_eq!(team.react("unknown", "!").await, Err(MessageError::Storage));
  assert_eq!(
    alice.conversation(&peer).send(chat("test")).await.err(),
    Some(MessageError::Storage)
  );
  relay.fail_store.store(false, Ordering::SeqCst);
  relay.fail_fetch.store(false, Ordering::SeqCst);

  relay.offline.store(true, Ordering::SeqCst);
  assert_eq!(
    alice.revoke_device(&device).await,
    Err(MessageError::Rejected)
  );
  assert_eq!(
    runtime.register_device_identity(&device, None).await,
    Err(MessageError::Rejected)
  );
  assert_eq!(
    alice.approve_link(&url, None).await,
    Err(MessageError::Rejected)
  );
  assert_eq!(alice.republish_invite().await, Err(MessageError::Rejected));
  assert_eq!(alice.rotate_invite().await, Err(MessageError::Rejected));
  alice.dispose();
  laptop.dispose();
}

#[tokio::test(start_paused = true)]
async fn ndr_temporary_discovery_failures_keep_a_send_queued_for_future_authorization() {
  let relay = Arc::new(TestRelay::default());
  let alice = new_client(&relay, 1);
  register(&alice).await;
  let bob = new_client(&relay, 2);
  let mut errors = watch_errors(&alice);
  let outgoing = alice.conversation(bob.pubkey());
  relay.fail_fetch.store(true, Ordering::SeqCst);
  relay.fail_subscribe.store(true, Ordering::SeqCst);
  let queued = outgoing.send(chat("offline")).await.unwrap();
  assert_eq!(queued.delivery, NdrDeliveryState::Queued);
  assert_eq!(
    errors.next().await.unwrap().operation,
    NdrOperation::Subscribe
  );
  relay.fail_fetch.store(false, Ordering::SeqCst);
  relay.fail_subscribe.store(false, Ordering::SeqCst);
  relay.pending_fetch.store(true, Ordering::SeqCst);
  let second = outgoing.send(chat("slow")).await.unwrap();
  assert_eq!(second.delivery, NdrDeliveryState::Queued);
  relay.pending_fetch.store(false, Ordering::SeqCst);
  register(&bob).await;
  let incoming = bob.conversation(alice.pubkey());
  // A failed subscription cannot announce Bob's registration. The timer
  // should still hand off the queued messages without another user send.
  tokio::time::advance(Duration::from_secs(30)).await;
  for message in [queued, second] {
    wait_message(incoming.messages(), &message.id, NdrDeliveryState::Received).await;
  }
  let third = outgoing.send(chat("online")).await.unwrap();
  wait_message(incoming.messages(), &third.id, NdrDeliveryState::Received).await;
  alice.dispose();
  bob.dispose();
}
