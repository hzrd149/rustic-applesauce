use super::*;

#[tokio::test]
async fn ndr_queued_envelopes_survive_rejection_and_retry_without_owner_signing() {
  let relay = Arc::new(TestRelay::default());
  let mut config = options(&relay, 1);
  config.signer = None;
  let storage = config.storage.clone();
  let client = NdrMessagesClient::new(config.clone()).unwrap();
  client.start().await.unwrap();
  assert_eq!(
    client.runtime().get_state().owner_pubkey.as_deref(),
    Some(client.pubkey())
  );
  assert!(client.runtime().get_state().current_device_pubkey.is_some());
  assert!(client.signer().is_none());
  let envelope = signed(2, 30078, 100, "invite", vec![]).await;
  let mut unsigned = envelope.clone();
  unsigned.sig.clear();
  assert_eq!(
    client.runtime().enqueue_publication(unsigned, None).await,
    Err(MessageError::InvalidMessage)
  );
  for _ in 0..2 {
    client
      .runtime()
      .enqueue_publication(envelope.clone(), None)
      .await
      .unwrap();
  }
  assert!(relay.events.lock().is_empty());
  assert_eq!(value(client.pending_publications()).await, 1);
  assert_eq!(storage.list("v1/").await.unwrap().len(), 1);
  let mut errors = watch_errors(&client);
  relay.offline.store(true, Ordering::SeqCst);
  client.retry_publications().await.unwrap();
  assert_eq!(
    errors.next().await,
    Some(NdrClientError {
      operation: NdrOperation::Publish,
      error: MessageError::Rejected
    })
  );
  assert_eq!(value(client.pending_publications()).await, 1);
  assert_eq!(
    relay.rejected.lock().as_slice(),
    std::slice::from_ref(&envelope)
  );
  client.dispose();
  relay.offline.store(false, Ordering::SeqCst);
  let replacement = NdrMessagesClient::new(config).unwrap();
  replacement.start().await.unwrap();
  until(replacement.pending_publications(), |count| *count == 0).await;
  assert_eq!(
    relay.events.lock().as_slice(),
    std::slice::from_ref(&envelope)
  );
  replacement.retry_publications().await.unwrap();
  assert_eq!(relay.events.lock().len(), 1);
}

#[tokio::test]
async fn ndr_device_approval_updates_live_peer_rosters_and_fans_out_to_signerless_devices() {
  let relay = Arc::new(TestRelay::default());
  let phone = new_client(&relay, 1);
  let bob = new_client(&relay, 2);
  tokio::join!(register(&phone), register(&bob));
  let first = phone
    .conversation(bob.pubkey())
    .send(chat("first"))
    .await
    .unwrap();
  wait_message(
    bob.conversation(phone.pubkey()).messages(),
    &first.id,
    NdrDeliveryState::Received,
  )
  .await;

  let mut config = options(&relay, 1);
  config.signer = None;
  let laptop = NdrMessagesClient::new(config).unwrap();
  laptop.start().await.unwrap();
  assert!(!value(laptop.state()).await.is_current_device_registered);
  assert_eq!(
    laptop.prepare_registration(None).await.unwrap_err(),
    MessageError::SignerUnavailable
  );
  let url = laptop.create_link_invite(None).await.unwrap();
  assert!(url.starts_with("https://chat.iris.to#"));
  assert_eq!(
    bob.approve_link(&url, None).await.unwrap_err(),
    MessageError::SignerMismatch
  );
  assert!(laptop.approve_link(&url, None).await.is_err());
  let identity = phone.approve_link(&url, Some("Laptop")).await.unwrap();
  let state = until(laptop.state(), |state| state.is_current_device_registered).await;
  assert_eq!(state.current_device_pubkey.as_ref(), Some(&identity));
  assert!(state.can_send_private_messages);
  let devices = value(phone.devices()).await;
  assert_eq!(devices.len(), 2);
  let other = devices
    .iter()
    .find(|device| device.identity_pubkey == identity)
    .unwrap();
  assert_eq!(other.label.as_deref(), Some("Laptop"));
  assert!(!other.current);
  tokio::time::timeout(Duration::from_secs(3), async {
    let mut known = Vec::new();
    while known.len() != 2 {
      tokio::task::yield_now().await;
      known = bob
        .runtime()
        .get_known_device_identity_pubkeys_for_owner(phone.pubkey())
        .unwrap();
    }
    assert!(known.contains(&identity));
  })
  .await
  .unwrap();
  let sent = bob
    .conversation(phone.pubkey())
    .send(chat("late device"))
    .await
    .unwrap();
  for recipient in [&phone, &laptop] {
    wait_message(
      recipient.conversation(bob.pubkey()).messages(),
      &sent.id,
      NdrDeliveryState::Received,
    )
    .await;
  }

  let mut errors = watch_errors(&bob);
  for (content, tags) in [
    ("", vec![vec!["d".into(), "other-app".into()]]),
    (
      "not empty",
      vec![vec!["type".into(), "app_keys_roster_snapshot".into()]],
    ),
  ] {
    relay
      .publish(
        vec![],
        signed(1, 37368, unix_now() + 10, content, tags).await,
      )
      .await
      .unwrap();
  }
  phone.revoke_device(&identity).await.unwrap();
  let revoked = until(laptop.state(), |state| !state.is_current_device_registered).await;
  assert!(!revoked.can_send_private_messages);
  assert!(
    laptop
      .conversation(bob.pubkey())
      .send(chat("revoked"))
      .await
      .is_err()
  );
  assert!(
    tokio::time::timeout(Duration::from_millis(10), errors.next())
      .await
      .is_err()
  );
  phone.dispose();
  bob.dispose();
  laptop.dispose();
}

#[tokio::test]
async fn ndr_disposal_releases_default_emojis_and_blocks_late_storage_writes() {
  let relay = Arc::new(TestRelay::default());
  let mut config = options(&relay, 1);
  let detached = Arc::new(AtomicUsize::new(0));
  let count = detached.clone();
  let events = Subject::<Vec<Emoji>>::shared();
  config.emoji_stream = Some(
    events
      .clone()
      .do_finally(move || {
        count.fetch_add(1, Ordering::SeqCst);
      })
      .into_cloneable_boxed(),
  );
  let client = NdrMessagesClient::new(config).unwrap();
  let drafts = client.draft_storage();
  assert_eq!(drafts.get_item("draft:peer").await.unwrap(), None);
  drafts
    .set_item("draft:peer", "value".to_owned())
    .await
    .unwrap();
  assert_eq!(
    drafts.get_item("draft:peer").await.unwrap().as_deref(),
    Some("value")
  );
  drafts.remove_item("draft:peer").await.unwrap();
  assert!(client.draft_file_storage().is_none());
  client.start().await.unwrap();
  assert_eq!(detached.load(Ordering::SeqCst), 0);
  client.dispose();
  assert_eq!(detached.load(Ordering::SeqCst), 1);
  assert_eq!(
    drafts.get_item("draft:peer").await.unwrap_err(),
    MessageError::Disposed
  );
  assert_eq!(
    drafts
      .set_item("draft:peer", "late".to_owned())
      .await
      .unwrap_err(),
    MessageError::Disposed
  );
  assert_eq!(
    drafts.remove_item("draft:peer").await.unwrap_err(),
    MessageError::Disposed
  );
  assert_eq!(
    client.history().restore().await.unwrap_err(),
    MessageError::Disposed
  );
  assert_eq!(
    client
      .conversation("closed")
      .set_draft(Default::default())
      .await
      .unwrap_err(),
    MessageError::Disposed
  );
}

#[tokio::test]
async fn ndr_start_protects_the_writer_lease_and_rejects_another_accounts_checkpoint() {
  let relay = Arc::new(TestRelay::default());
  let mut config = options(&relay, 5);
  config.lock_name = Some(format!("ndr:unit:{}", config.pubkey));
  let account = NdrMessagesClient::new(config.clone()).unwrap();
  let conflicting = NdrMessagesClient::new(config.clone()).unwrap();
  account.start().await.unwrap();
  let mut errors = watch_errors(&conflicting);
  let error = conflicting.start().await.unwrap_err();
  assert_eq!(
    value(conflicting.lifecycle()).await,
    NdrClientLifecycle::Locked
  );
  assert_eq!(
    errors.next().await,
    Some(NdrClientError {
      operation: NdrOperation::Start,
      error
    })
  );
  assert!(conflicting.is_disposed());
  account.dispose();
  let replacement = NdrMessagesClient::new(config.clone()).unwrap();
  replacement.start().await.unwrap();
  assert_eq!(
    account.runtime().get_state().current_device_pubkey,
    replacement.runtime().get_state().current_device_pubkey
  );
  replacement.dispose();
  config.pubkey = signer(7).public_key();
  let wrong = NdrMessagesClient::new(config).unwrap();
  assert_eq!(
    wrong.start().await.unwrap_err(),
    MessageError::SignerMismatch
  );
  assert_eq!(value(wrong.lifecycle()).await, NdrClientLifecycle::Error);
}

#[tokio::test]
async fn ndr_options_validate_owner_and_deadlines_and_reject_an_absent_uploader() {
  let relay = Arc::new(TestRelay::default());
  let mut config = options(&relay, 1);
  config.app_keys_timeout = Duration::ZERO;
  assert_eq!(
    NdrMessagesClient::new(config.clone()).err(),
    Some(MessageError::InvalidDeadline)
  );
  config.pubkey = "invalid".into();
  assert_eq!(
    NdrMessagesClient::new(config).err(),
    Some(MessageError::InvalidPubkey)
  );
  let mut config = options(&relay, 2);
  config.upload = None;
  let client = NdrMessagesClient::new(config).unwrap();
  assert_eq!(
    client.upload_file(&blob(), Default::default()).await.err(),
    Some(MessageError::MissingUploader)
  );
  assert_eq!(
    client.rotate_invite().await.unwrap_err(),
    MessageError::NotLoaded
  );
  client.start().await.unwrap();
  assert!(client.approve_link("not a link", None).await.is_err());
  let invite = ndr::Invite::create_new(nostr::Keys::generate().public_key(), None, None).unwrap();
  let url = ndr::invite_url(&invite, "https://example.test/").unwrap();
  assert!(client.approve_link(&url, None).await.is_err());
}

#[tokio::test]
async fn ndr_outbox_rejects_plaintext_controls_and_public_delivery_metadata() {
  let relay = Arc::new(TestRelay::default());
  let client = new_client(&relay, 1);
  client.start().await.unwrap();
  let runtime = client.runtime();
  let recipient = vec!["p".into(), signer(1).public_key()];
  for (kind, tags) in [
    (10445, vec![]),
    (10446, vec![]),
    (10447, vec![]),
    (21113, vec![]),
    (37368, vec![vec!["type".into(), "group_roster".into()]]),
    (1060, vec![recipient.clone()]),
    (1059, vec![]),
    (1059, vec![vec!["p".into()]]),
    (1059, vec![vec!["p".into(), "invalid".into()]]),
    (1059, vec![recipient.clone(), recipient.clone()]),
  ] {
    let event = signed(2, kind, 100, "never public", tags).await;
    assert_eq!(
      runtime.enqueue_publication(event, None).await,
      Err(MessageError::InvalidMessage)
    );
  }
  assert_eq!(value(client.pending_publications()).await, 0);
  for (kind, tags) in [
    (1059, vec![recipient]),
    (1060, vec![]),
    (37368, vec![vec!["d".into(), "chat".into()]]),
  ] {
    let event = signed(2, kind, 100, "ciphertext", tags).await;
    runtime.enqueue_publication(event, None).await.unwrap();
  }
  assert_eq!(value(client.pending_publications()).await, 3);
  assert!(relay.events.lock().is_empty());
  client.dispose();
}

#[tokio::test]
async fn ndr_link_approval_without_a_label_requires_an_authorized_owner_device() {
  let relay = Arc::new(TestRelay::default());
  let phone = new_client(&relay, 1);
  let desktop = new_client(&relay, 1);
  register(&phone).await;
  desktop.start().await.unwrap();
  let link = desktop.create_link_invite(None).await.unwrap();
  assert!(desktop.approve_link(&link, None).await.is_err());
  let identity = phone.approve_link(&link, None).await.unwrap();
  let state = until(desktop.state(), |state| state.is_current_device_registered).await;
  assert_eq!(state.current_device_pubkey, Some(identity.clone()));
  assert!(phone.history().label(&identity).is_none());
  desktop.dispose();
  phone.dispose();
}
