use super::wire::{read_rumor, signed_event, signed_wire};
use super::*;
use crate::extra::messages::{
  MessagePool,
  ndr::client_tests::{TestRelay, chat, new_client, register, until, wait_message, watch_errors},
  tests::{signed, signer},
};
use futures_util::StreamExt;
use ndr::GroupPayloadCodec;
use std::sync::atomic::Ordering;
use std::time::Duration;

#[tokio::test]
async fn ndr_restore_rejects_malformed_snapshots_and_refuses_to_persist_over_capacity() {
  let relay = Arc::new(TestRelay::default());
  let client = new_client(&relay, 1);
  register(&client).await;
  client
    .create_group("v1", &[signer(2).public_key()])
    .await
    .unwrap();
  let runtime = client.runtime();
  let mut machine = runtime.machine().unwrap();
  let owner = machine.owner;
  let saved = serde_json::to_value(machine.checkpoint()).unwrap();
  assert!(Machine::open(owner, Some(serde_json::Value::Null)).is_err());

  let mut bad = saved.clone();
  bad["device_key"] = "incorrect".into();
  assert_eq!(
    Machine::open(owner, Some(bad)).err(),
    Some(MessageError::InvalidData)
  );
  let mut bad = saved.clone();
  bad["device_key"] = Keys::generate().secret_key().to_secret_hex().into();
  assert!(Machine::open(owner, Some(bad)).is_err());
  let mut bad = saved;
  let duplicate = bad["groups"]["groups"][0].clone();
  bad["groups"]["groups"]
    .as_array_mut()
    .unwrap()
    .push(duplicate);
  assert!(Machine::open(owner, Some(bad)).is_err());

  let event = signed(2, 10447, 1, "not public", vec![]).await;
  let publication = Publication {
    event,
    inner_id: None,
  };
  machine.pending.push(publication.clone());
  assert_eq!(
    Machine::open(
      owner,
      Some(serde_json::to_value(machine.checkpoint()).unwrap())
    )
    .err(),
    Some(MessageError::InvalidMessage)
  );
  machine.pending = vec![publication; MAX_PENDING + 1];
  assert_eq!(
    runtime.commit(machine.clone()).await,
    Err(MessageError::Busy)
  );
  assert_eq!(runtime.enqueue(machine).await, Err(MessageError::Busy));
  assert!(runtime.machine().unwrap().pending.is_empty());
  client.dispose();
  assert_eq!(runtime.follow(vec![]), Err(MessageError::Disposed));
  assert_eq!(
    runtime.follow(vec![Filter::default()]),
    Err(MessageError::Disposed)
  );
}

#[tokio::test]
async fn ndr_busy_inbox_is_reported_instead_of_silently_discarding_an_event() {
  let relay = Arc::new(TestRelay::default());
  let client = new_client(&relay, 1);
  let mut errors = watch_errors(&client);
  let event = signed(2, 1, 1, "queued", vec![]).await;
  for _ in 0..client.0.inbox.max_capacity() {
    client.0.inbox.try_send(event.clone()).unwrap();
  }
  client.runtime().follow(vec![Filter::default()]).unwrap();
  relay.publish(vec![], event).await.unwrap();
  let failure = tokio::time::timeout(Duration::from_secs(2), errors.next())
    .await
    .unwrap()
    .unwrap();
  assert_eq!(failure.operation, NdrOperation::Subscribe);
  assert_eq!(failure.error, MessageError::Busy);
  client.dispose();
}

#[tokio::test]
async fn ndr_invalid_device_invites_are_never_used_for_later_group_or_sibling_work() {
  let relay = Arc::new(TestRelay::default());
  let client = new_client(&relay, 1);
  register(&client).await;
  let runtime = client.runtime();
  let peer = signer(2).public_key();
  let sibling = Keys::generate();
  let device = sibling.public_key().to_hex();
  runtime
    .register_device_identity(&device, None)
    .await
    .unwrap();
  let chatroom = client.conversation(&peer);
  let queued = chatroom.send(chat("not sent yet")).await.unwrap();
  assert_eq!(queued.delivery, NdrDeliveryState::Queued);
  let group = client
    .create_group("test", std::slice::from_ref(&peer))
    .await
    .unwrap();
  let mut machine = runtime.machine().unwrap();
  assert!(machine.waiting.len() >= 4);
  let other = signed(4, u64::from(ndr::INVITE_EVENT_KIND), 1, "invalid", vec![]).await;
  assert!(!machine.observe_invite(&other).unwrap());
  runtime.receive(other.clone()).await.unwrap();
  let mut malformed = other.clone();
  malformed.pubkey = device.clone();
  assert!(!machine.observe_invite(&malformed).unwrap());
  malformed.sig.clear();
  assert!(machine.observe_invite(&malformed).is_err());
  assert!(runtime.receive(malformed.clone()).await.is_err());
  relay.fail_invite.store(true, Ordering::SeqCst);
  assert_eq!(
    runtime.refresh_targets(&mut machine, &[]).await,
    Err(MessageError::Storage)
  );
  relay.fail_invite.store(false, Ordering::SeqCst);
  assert!(parse_roster(&malformed).is_none());
  let mut invite = ndr::Invite::create_new(sibling.public_key(), None, None).unwrap();
  invite.inviter_owner_pubkey = Some(owner(&peer).unwrap());
  let unsigned = ndr::invite_unsigned_event(&invite).unwrap();
  let mismatch = signed_event(unsigned.sign_with_keys(&sibling).unwrap());
  assert!(!machine.observe_invite(&mismatch).unwrap());
  let invalid = ndr::AppKeys::new(vec![]).get_event_at(sibling.public_key(), 1);
  let invalid = signed_event(invalid.sign_with_keys(&sibling).unwrap());
  relay
    .reply
    .lock()
    .extend([vec![other.clone()], vec![mismatch, other, invalid]]);
  runtime.refresh_targets(&mut machine, &[]).await.unwrap();
  assert!(machine.pending.is_empty());

  let mut abandoned = machine.clone();
  abandoned.groups = ndr::GroupManager::new(abandoned.owner);
  abandoned.resolve_waiting().unwrap();
  assert!(abandoned.waiting.len() < machine.waiting.len());
  let mut revoked = machine.clone();
  let devices = revoked
    .sessions
    .roster(revoked.owner)
    .unwrap()
    .devices
    .iter()
    .filter(|entry| entry.device_pubkey.to_hex() != device)
    .cloned()
    .collect();
  revoked
    .sessions
    .replace_local_roster(ndr::DeviceRoster::new(
      UnixSeconds(unix_now() + 10),
      devices,
    ));
  revoked.resolve_waiting().unwrap();
  assert!(revoked.waiting_invites().is_empty());
  assert!(revoked.waiting.len() < machine.waiting.len());

  group.leave().await.unwrap();
  chatroom.delete().await.unwrap();
  assert!(runtime.machine().unwrap().waiting.is_empty());
  runtime
    .send_message(
      &peer,
      EventTemplate {
        kind: 14,
        content: "expired".into(),
        tags: vec![vec!["expiration".into(), "1".into()]],
        ..Default::default()
      },
    )
    .await
    .unwrap();
  assert!(runtime.machine().unwrap().waiting.is_empty());
  client.dispose();
}

#[tokio::test]
async fn ndr_claimed_owner_of_a_link_response_must_match_the_local_account() {
  let relay = Arc::new(TestRelay::default());
  let client = new_client(&relay, 1);
  client.start().await.unwrap();
  let url = client.create_link_invite(None).await.unwrap();
  let link = ndr::parse_invite_url(&url).unwrap();
  let other = Keys::generate();
  let (_, response) = link
    .accept_with_owner(
      other.public_key(),
      other.secret_key().to_secret_bytes(),
      None,
      Some(other.public_key()),
    )
    .unwrap();
  let signed = signed_event(ndr::invite_response_event(&response).unwrap());
  assert_eq!(
    client.runtime().receive(signed).await,
    Err(MessageError::SignerMismatch)
  );
  assert!(!client.runtime().get_state().can_send_private_messages);
  client.dispose();
}

#[tokio::test]
async fn ndr_registration_from_another_client_reports_invite_errors_and_bounds_the_seen_cache() {
  let relay = Arc::new(TestRelay::default());
  let client = new_client(&relay, 1);
  client.start().await.unwrap();
  let runtime = client.runtime();
  let mut errors = watch_errors(&client);
  let registration = client.prepare_registration(None).await.unwrap();
  let roster = registration.event;
  let event = signed(
    1,
    roster.kind,
    roster.created_at,
    &roster.content,
    roster.tags,
  )
  .await;
  client.0.machine.write().as_mut().unwrap().recent =
    (0..RECENT_EVENTS).map(|id| id.to_string()).collect();
  relay.offline.store(true, Ordering::SeqCst);
  runtime.receive(event.clone()).await.unwrap();
  let failure = errors.next().await.unwrap();
  assert_eq!(failure.operation, NdrOperation::Publish);
  assert_eq!(failure.error, MessageError::Rejected);
  let mut state = runtime.machine().unwrap();
  assert_eq!(state.recent.len(), RECENT_EVENTS);
  assert_eq!(state.recent.front().unwrap(), "1");
  assert_eq!(state.recent.back(), Some(&event.id));
  state
    .sessions
    .replace_local_roster(ndr::DeviceRoster::new(UnixSeconds(unix_now() + 20), vec![]));
  assert_eq!(
    runtime.refresh_targets(&mut state, &[]).await,
    Err(MessageError::SignerUnavailable)
  );
  client.dispose();
}

#[tokio::test]
async fn ndr_receipt_failure_is_reported_after_the_incoming_message_is_safely_stored() {
  let relay = Arc::new(TestRelay::default());
  let alice = new_client(&relay, 1);
  let bob = new_client(&relay, 2);
  tokio::join!(register(&alice), register(&bob));
  let outgoing = alice.conversation(bob.pubkey());
  let incoming = bob.conversation(alice.pubkey());
  let first = outgoing.send(chat("handshake")).await.unwrap();
  wait_message(outgoing.messages(), &first.id, NdrDeliveryState::Delivered).await;
  until(bob.pending_publications(), |count| *count == 0).await;
  let mut errors = watch_errors(&bob);
  relay.hold.store(true, Ordering::SeqCst);
  let next = outgoing.send(chat("has no receipt")).await.unwrap();
  tokio::time::timeout(Duration::from_secs(3), relay.started.notified())
    .await
    .unwrap();
  relay.fail_store.store(true, Ordering::SeqCst);
  relay.resume.notify_one();
  let error = tokio::time::timeout(Duration::from_secs(3), errors.next())
    .await
    .unwrap()
    .unwrap();
  assert_eq!(error.operation, NdrOperation::Receipt);
  assert_eq!(error.error, MessageError::Storage);
  wait_message(incoming.messages(), &next.id, NdrDeliveryState::Received).await;

  let foreign = new_client(&Arc::new(TestRelay::default()), 3);
  foreign.start().await.unwrap();
  let found = relay
    .events
    .lock()
    .iter()
    .find(|row| row.kind == u64::from(ndr::MESSAGE_EVENT_KIND))
    .unwrap()
    .clone();
  foreign.runtime().receive(found).await.unwrap();
  assert!(foreign.history().conversations().is_empty());
  foreign.dispose();
  alice.dispose();
  bob.dispose();
}

#[test]
fn ndr_group_rumors_validate_id_label_and_kind_before_delivery() {
  let local = Keys::generate().public_key();
  let context = ndr::GroupSenderKeyPlaintextDecodeContext {
    group_id: "this group",
    current_revision: 2,
  };
  let draft = EventTemplate {
    kind: 14,
    tags: vec![vec!["l".into(), "another group".into()]],
    ..Default::default()
  };
  let event = build_rumor(local, None, draft, None).unwrap();
  let payload = serde_json::to_vec(&event).unwrap();
  assert_eq!(
    GroupRumors
      .decode_sender_key_plaintext(context, &payload)
      .unwrap(),
    None
  );
  assert!(
    GroupRumors
      .decode_sender_key_plaintext(
        ndr::GroupSenderKeyPlaintextDecodeContext {
          group_id: "this group",
          current_revision: 2,
        },
        &[]
      )
      .is_err()
  );
  let mut value = serde_json::to_value(event).unwrap();
  value["content"] = "changed".into();
  assert!(read_rumor(&serde_json::to_vec(&value).unwrap()).is_err());
  let empty = EventTemplate {
    tags: vec![vec![]],
    ..Default::default()
  };
  assert!(build_rumor(local, None, empty, None).is_err());
  assert!(build_rumor(local, None, EventTemplate::default(), Some(u64::MAX)).is_err());
  assert!(
    signed_wire(&Event {
      id: String::new(),
      pubkey: String::new(),
      created_at: 0,
      kind: 0,
      tags: vec![],
      content: String::new(),
      sig: String::new()
    })
    .is_err()
  );
}

#[tokio::test]
async fn ndr_pairwise_group_messages_require_membership_and_an_authenticated_inner_rumor() {
  let relay = Arc::new(TestRelay::default());
  let alice = new_client(&relay, 1);
  let bob = new_client(&relay, 2);
  tokio::join!(register(&alice), register(&bob));
  let team = alice
    .create_group("team", &[bob.pubkey().into()])
    .await
    .unwrap();
  let inbox = bob.group(team.group_id());
  until(inbox.pending(), |pending| *pending).await;
  inbox.accept().await.unwrap();
  let handshake = team.send(chat("setup")).await.unwrap();
  wait_message(inbox.messages(), &handshake.id, NdrDeliveryState::Received).await;

  let runtime = bob.runtime();
  let mut sending = alice.runtime().machine().unwrap();
  let mut receiving = runtime.machine().unwrap();
  let recipient = receiving.owner;
  let id = team.group_id();
  let context = ndr::GroupPayloadEncodeContext {
    local_device_pubkey: sending.sessions.local_device_pubkey(),
    created_at: UnixSeconds(unix_now()),
  };
  let draft = EventTemplate {
    kind: 14,
    content: "pairwise group message".into(),
    tags: vec![vec!["l".into(), id.into()]],
    ..Default::default()
  };
  let event = build_rumor(sending.device.public_key(), None, draft, None).unwrap();
  let body = serde_json::to_vec(&event).unwrap();
  let message = |id: &str, revision: u64, body: Vec<u8>| {
    GroupRumors
      .encode_pairwise_command(
        context,
        &ndr::GroupPairwiseCommand::GroupMessage {
          group_id: id.into(),
          revision,
          body,
        },
      )
      .unwrap()
  };
  let mut deliver = |payload: Vec<u8>| {
    let prepared = sending
      .sessions
      .prepare_remote_send(
        &mut ProtocolContext::new(UnixSeconds(unix_now()), &mut OsRng),
        recipient,
        payload,
      )
      .unwrap();
    ndr::message_event(&prepared.deliveries[0].envelope).unwrap()
  };
  let wire = deliver(message(id, 1, body.clone()));
  let mut stale = receiving.clone();
  let mut snapshot = stale.sessions.snapshot();
  // Restoring cached device rows without signed roster evidence must not
  // authorize the sender, even when a previously active session exists.
  snapshot.verified_peer_app_keys_events.clear();
  stale.sessions =
    ndr::SessionManager::from_snapshot(snapshot, stale.device.secret_key().to_secret_bytes())
      .unwrap();
  assert_eq!(runtime.decrypt(&mut stale, &wire).await.unwrap(), None);
  assert_eq!(bob.history().messages(inbox.id()).len(), 1);
  assert_eq!(runtime.decrypt(&mut receiving, &wire).await.unwrap(), None);
  assert_eq!(bob.history().messages(inbox.id()).len(), 2);
  assert!(runtime.decrypt(&mut receiving, &wire).await.is_err());
  for invalid in [
    message("missing", 1, body.clone()),
    message(id, 1, vec![]),
    b"not a rumor".to_vec(),
  ] {
    assert!(
      runtime
        .decrypt(&mut receiving, &deliver(invalid))
        .await
        .is_err()
    );
  }
  let bad_wrapper = build_rumor(
    sending.device.public_key(),
    None,
    EventTemplate {
      kind: 21113,
      content: "{}".into(),
      tags: vec![vec!["l".into(), id.into()]],
      ..Default::default()
    },
    None,
  )
  .unwrap();
  let invalid_delivery = deliver(serde_json::to_vec(&bad_wrapper).unwrap());
  assert_eq!(
    runtime
      .decrypt(&mut receiving, &invalid_delivery)
      .await
      .unwrap(),
    None
  );
  let outdated = deliver(message(id, 0, body));
  assert_eq!(
    runtime.decrypt(&mut receiving, &outdated).await.unwrap(),
    None
  );
  assert_eq!(bob.history().messages(inbox.id()).len(), 2);
  alice.dispose();
  bob.dispose();
}

#[tokio::test]
async fn ndr_ill_formed_or_unrelated_invites_and_missing_signatures_are_handled_without_publication()
 {
  let relay = Arc::new(TestRelay::default());
  let client = new_client(&relay, 1);
  let runtime = client.runtime();
  let broken = signed(2, 1059, unix_now(), "invalid", vec![]).await;
  assert_eq!(
    runtime.receive(broken.clone()).await,
    Err(MessageError::NotLoaded)
  );
  let missing = Machine::open(owner(client.pubkey()).unwrap(), None).unwrap();
  assert_eq!(
    runtime.publish_invite(&missing).await,
    Err(MessageError::NotLoaded)
  );
  client.start().await.unwrap();
  assert!(runtime.receive(broken).await.is_err());
  for kind in [1059, 1060] {
    let mut invalid = signed(2, kind, unix_now(), "bad", vec![]).await;
    invalid.sig.clear();
    assert!(runtime.receive(invalid).await.is_err());
  }

  let other = Keys::generate();
  let invite = ndr::Invite::create_new(other.public_key(), None, None).unwrap();
  let sender = Keys::generate();
  let (_, response) = invite
    .accept_with_owner(
      sender.public_key(),
      sender.secret_key().to_secret_bytes(),
      None,
      Some(sender.public_key()),
    )
    .unwrap();
  let wire = signed_event(ndr::invite_response_event(&response).unwrap());
  assert!(runtime.receive(wire.clone()).await.is_err());
  let public =
    ndr::parse_invite_url(&ndr::invite_url(&invite, "https://test.example").unwrap()).unwrap();
  let mut without_private = missing.clone();
  without_private.link = Some(public);
  *client.0.machine.write() = Some(without_private);
  assert!(runtime.receive(wire.clone()).await.is_err());
  *client.0.machine.write() = Some(missing);
  runtime.receive(wire).await.unwrap();
  assert!(!runtime.get_state().can_send_private_messages);
  assert!(client.history().conversations().is_empty());
  client.dispose();
}

#[tokio::test]
async fn ndr_future_peer_rosters_and_failed_discovery_do_not_advance_the_session() {
  let relay = Arc::new(TestRelay::default());
  let client = new_client(&relay, 1);
  register(&client).await;
  let runtime = client.runtime();
  let bob = signer(2).public_key();
  let author = owner(&bob).unwrap();
  let peer = nostr::PublicKey::from_byte_array(author.to_bytes());
  let app = ndr::AppKeys::new(vec![]);
  let candidate = super::wire::rumor(app.get_event_at(peer, unix_now() + 86_400));
  let future = signed(
    2,
    candidate.kind,
    candidate.created_at,
    &candidate.content,
    candidate.tags,
  )
  .await;
  assert!(runtime.receive(future.clone()).await.is_err());
  let mut machine = runtime.machine().unwrap();
  relay.reply.lock().push_back(vec![future]);
  assert!(
    runtime
      .refresh_targets(&mut machine, &[author])
      .await
      .is_err()
  );
  assert!(machine.sessions.roster(author).is_none());
  client.dispose();

  let relay = Arc::new(TestRelay::default());
  let client = new_client(&relay, 1);
  register(&client).await;
  let runtime = client.runtime();
  client.conversation(&bob).send(chat("wait")).await.unwrap();
  relay.fail_store.store(true, Ordering::SeqCst);
  assert_eq!(
    client.retry_publications().await,
    Err(MessageError::Storage)
  );
  assert_eq!(runtime.machine().unwrap().waiting.len(), 1);
  client.dispose();
}

#[tokio::test]
async fn ndr_disposal_between_an_ack_and_a_state_lock_aborts_the_checkpoint() {
  use futures_util::FutureExt;
  for waiting in [false, true] {
    let relay = Arc::new(TestRelay::default());
    let client = new_client(&relay, 1);
    register(&client).await;
    if waiting {
      client
        .conversation(&signer(2).public_key())
        .send(chat("queued"))
        .await
        .unwrap();
    } else {
      client
        .runtime()
        .enqueue_publication(signed(2, 30078, 123, "pending", vec![]).await, None)
        .await
        .unwrap();
    }
    let guard = client.0.transaction.lock().await;
    let mut retry = Box::pin(client.retry_publications());
    assert!(retry.as_mut().now_or_never().is_none());
    client.dispose();
    drop(guard);
    assert_eq!(retry.await, Err(MessageError::Disposed));
  }

  let relay = Arc::new(TestRelay::default());
  let client = new_client(&relay, 1);
  client.start().await.unwrap();
  let runtime = client.runtime();
  client.0.subscriptions.lock().clear();
  client.transport().dispose();
  assert_eq!(
    runtime.commit(runtime.machine().unwrap()).await,
    Err(MessageError::Disposed)
  );
  client.dispose();
}

#[tokio::test]
async fn ndr_late_device_history_updates_do_not_republish_after_a_listener_disposes() {
  use crate::rx::ObservableExt;
  let relay = Arc::new(TestRelay::default());
  let client = new_client(&relay, 1);
  client.start().await.unwrap();
  let prepared = client.prepare_registration(None).await.unwrap().event;
  let roster = signed(
    1,
    prepared.kind,
    prepared.created_at,
    &prepared.content,
    prepared.tags,
  )
  .await;
  let cancel = client.clone();
  let _subscription = client.state().subscribe_with_callback(
    move |state| {
      if state.can_send_private_messages {
        cancel.dispose();
      }
    },
    drop,
  );
  assert_eq!(
    client.runtime().receive(roster).await,
    Err(MessageError::Disposed)
  );
  assert!(relay.events.lock().is_empty());
}

#[tokio::test]
async fn ndr_javascript_group_clients_deliver_authenticated_messages_and_reactions() {
  // Captured with JS Session.init(bob, [1;32], true, [3;32]), GroupManager.createGroup
  // and sendEvent at t=1760000000. Only signed relay traffic is stored. The owners
  // and device identities are the same synthetic keys in both runtimes.
  #[derive(Deserialize)]
  struct Transcript {
    group: String,
    direct: String,
    inner: String,
    events: Vec<Event>,
  }
  for json in [
    include_str!("../client_tests/fixtures/group-0.0.185.json"),
    include_str!("../client_tests/fixtures/group-0.0.190.json"),
  ] {
    let capture: Transcript = serde_json::from_str(json).unwrap();
    let relay = Arc::new(TestRelay::default());
    let bob = new_client(&relay, 2);
    let alice = signer(1).public_key();
    let sender = owner(&alice).unwrap();
    let mut machine = Machine::open(owner(bob.pubkey()).unwrap(), None).unwrap();
    machine.device = Keys::new(SecretKey::from_hex(&"02".repeat(32)).unwrap());
    machine.sessions = ndr::SessionManager::new(machine.owner, [2; 32]);
    let first = signed_wire(&capture.events[0]).unwrap();
    let session = ndr::Session::init(first.pubkey, [2; 32], false, [3; 32], None).unwrap();
    machine.sessions.import_session_state(
      sender,
      ndr::DevicePubkey::from_bytes(sender.to_bytes()),
      session.state,
      UnixSeconds(1760000000),
    );
    for event in capture.events {
      assert!(crate::signers::verify_event(&event));
      bob
        .runtime()
        .decrypt(&mut machine, &signed_wire(&event).unwrap())
        .await
        .unwrap();
    }
    let history = bob.history();
    let direct = history.messages(&alice);
    assert_eq!(direct.len(), 1);
    assert_eq!(direct[0].id, capture.direct);
    assert_eq!(direct[0].content, "hello from JS");
    let membership = history.group(&capture.group).unwrap();
    assert_eq!(membership.data.name, "interop");
    let messages = history.messages(&super::super::get_ndr_group_conversation_id(&capture.group));
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].id, capture.inner);
    assert_eq!(messages[0].content, "group from JS");
    assert_eq!(messages[0].sender, alice);
    assert_eq!(messages[0].reactions["+"], [alice]);
    bob.dispose();
  }
}
