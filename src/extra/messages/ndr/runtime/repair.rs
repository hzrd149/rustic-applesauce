use super::{Machine, NdrRuntime};
use crate::extra::messages::MessageError;
use crate::helpers::unix_now;
use nostr_double_ratchet::{self as ndr, ProtocolContext, UnixSeconds};
use rand::rngs::OsRng;
use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Deferred {
  pub message: ndr::GroupSenderKeyMessage,
  #[serde(default)]
  pub(super) pairwise_owner: Option<ndr::OwnerPubkey>,
  attempts: u32,
  retry_at: UnixSeconds,
}

impl Deferred {
  pub fn new(
    message: ndr::GroupSenderKeyMessage,
    pairwise_owner: Option<ndr::OwnerPubkey>,
  ) -> Self {
    Self {
      message,
      pairwise_owner,
      attempts: 0,
      retry_at: UnixSeconds(0),
    }
  }
}

impl NdrRuntime {
  pub(in crate::extra::messages::ndr) fn repair_due(&self) -> bool {
    self.0.0.machine.read().as_ref().is_some_and(|machine| {
      !machine.waiting.is_empty()
        || machine
          .deferred
          .iter()
          .any(|row| row.retry_at.get() <= unix_now())
    })
  }

  pub(super) async fn receive_sender_key_message(
    &self,
    machine: &mut Machine,
    mut row: Deferred,
  ) -> Result<(), MessageError> {
    match row.authorized(machine) {
      Some(false) => return Ok(()),
      None => {
        // A sender mapping is distributed over a separate authenticated
        // channel. Preserve the message until that mapping is available.
        row.retry_at = UnixSeconds(u64::MAX);
        machine.deferred.push(row);
        return Ok(());
      }
      Some(true) => {}
    }
    if row.retry_at == UnixSeconds(u64::MAX) {
      row.retry_at = UnixSeconds(0);
    }
    let now = UnixSeconds(unix_now());
    let result = machine
      .groups
      .handle_sender_key_message(row.message.clone())?;
    if let ndr::GroupSenderKeyHandleResult::Event(group) = result {
      return self.receive_group(machine, group).await;
    } else if let Some(request) =
      ndr::SenderKeyRepairRequest::from_pending_sender_key_message(&row.message, &result, now)
    {
      // The relay can deliver a message before its roster revision or key.
      // Keep that ciphertext, and use the library's pairwise repair request
      // and backoff instead of publishing any group identifiers in the clear.
      if row.retry_at <= now {
        machine
          .groups
          .request_sender_key_repair(
            &mut machine.sessions,
            &mut ProtocolContext::new(now, &mut OsRng),
            &request,
          )
          .map_err(MessageError::from)
          .and_then(|prepared| machine.queue_group(prepared, None))?;
        row.attempts = row.attempts.saturating_add(1);
        row.retry_at = ndr::sender_key_repair_default_next_retry_at(now, row.attempts);
      }
      machine.deferred.push(row);
    }
    Ok(())
  }

  pub(super) async fn retry_group_messages(
    &self,
    machine: &mut Machine,
    updated_group: Option<&str>,
  ) -> Result<(), MessageError> {
    for row in std::mem::take(&mut machine.deferred) {
      let id = &row.message.group_id;
      if row.pairwise_owner.is_none()
        && machine.groups.group_has_member(id, machine.owner) != Some(true)
      {
        continue;
      }
      if updated_group == Some(id) || row.retry_at.get() <= unix_now() {
        self.receive_sender_key_message(machine, row).await?;
      } else {
        machine.deferred.push(row);
      }
    }
    Ok(())
  }
}

#[cfg(test)]
mod tests {
  use super::super::{NdrDeliveryState, wire::build_rumor};
  use super::*;
  use crate::extra::messages::ndr::client_tests::{
    TestRelay, chat, new_client, register, until, wait_message,
  };
  use crate::factory::EventTemplate;
  use std::sync::Arc;

  #[tokio::test]
  async fn ndr_group_ciphertext_waits_for_the_required_revision_and_repairs_privately() {
    let relay = Arc::new(TestRelay::default());
    let alice = new_client(&relay, 1);
    let bob = new_client(&relay, 2);
    tokio::join!(register(&alice), register(&bob));
    let team = alice
      .create_group("v1", &[bob.pubkey().into()])
      .await
      .unwrap();
    let id = team.group_id();
    let inbox = bob.group(id);
    assert!(until(inbox.pending(), |pending| *pending).await);
    inbox.accept().await.unwrap();
    let first = team.send(chat("first")).await.unwrap();
    wait_message(inbox.messages(), &first.id, NdrDeliveryState::Received).await;

    // Replay a reordered delivery to an isolated copy of the receiving state.
    let mut sending = alice.runtime().machine().unwrap();
    let mut receiving = bob.runtime().machine().unwrap();
    let runtime = bob.runtime();
    let draft = EventTemplate {
      kind: 14,
      content: "after rename".into(),
      tags: vec![
        vec!["l".into(), id.into()],
        vec!["revision".into(), "2".into()],
      ],
      ..Default::default()
    };
    let event = build_rumor(sending.device.public_key(), None, draft, None).unwrap();
    let prepared = sending
      .groups
      .send_message(
        &mut sending.sessions,
        &mut ProtocolContext::new(UnixSeconds(unix_now()), &mut OsRng),
        id,
        serde_json::to_vec(&event).unwrap(),
      )
      .unwrap();
    let envelope = &prepared.remote.sender_key_messages[0];
    let wire = ndr::group_sender_key_message_event(envelope).unwrap();
    let mut oversized = envelope.clone();
    oversized.ciphertext.resize(262_144, 0);
    let group = sending.groups.group(id).unwrap();
    let before = sending.pending.len();
    assert_eq!(
      sending.queue_private(&group, &oversized, "too large"),
      Err(MessageError::InvalidMessage)
    );
    assert_eq!(sending.pending.len(), before);
    let mut echo = sending.clone();
    assert_eq!(runtime.decrypt(&mut echo, &wire).await.unwrap(), None);
    let mut unknown = receiving.clone();
    unknown.groups = ndr::GroupManager::new(unknown.owner);
    let orphan = Deferred::from_wire(id.into(), &wire, None).unwrap();
    assert!(
      runtime
        .receive_sender_key_message(&mut unknown, orphan)
        .await
        .is_err()
    );

    // A valid envelope with malformed application data must not advance a saved checkpoint.
    let mut bad_sender = sending.clone();
    let malformed = bad_sender
      .groups
      .send_message(
        &mut bad_sender.sessions,
        &mut ProtocolContext::new(UnixSeconds(unix_now()), &mut OsRng),
        id,
        b"not a Nostr rumor".to_vec(),
      )
      .unwrap();
    let malformed =
      ndr::group_sender_key_message_event(&malformed.remote.sender_key_messages[0]).unwrap();
    let rejected = new_client(&Arc::new(TestRelay::default()), 2);
    let mut waiting = receiving.clone();
    waiting
      .deferred
      .push(Deferred::from_wire(id.into(), &malformed, None).unwrap());
    *rejected.0.machine.write() = Some(waiting);
    assert!(rejected.retry_publications().await.is_err());
    assert_eq!(rejected.runtime().machine().unwrap().deferred.len(), 1);
    rejected.dispose();

    let invalid = {
      let mut event = wire.clone();
      event.content.clear();
      event
    };
    assert!(runtime.decrypt(&mut receiving, &invalid).await.is_err());
    let mut unrelated = receiving.clone();
    let mut private = Deferred::from_wire(id.into(), &wire, Some(receiving.owner)).unwrap();
    runtime
      .receive_sender_key_message(&mut unrelated, private.clone())
      .await
      .unwrap();
    assert!(unrelated.deferred.is_empty());
    let outsider = crate::extra::messages::tests::signer(7).public_key();
    private.pairwise_owner = Some(super::super::wire::owner(&outsider).unwrap());
    assert_eq!(private.authorized(&unrelated), Some(false));
    runtime
      .receive_sender_key_message(&mut unrelated, private.clone())
      .await
      .unwrap();
    assert!(unrelated.deferred.is_empty());
    assert_eq!(bob.history().messages(inbox.id()).len(), 1);
    private.pairwise_owner = Some(sending.owner);
    let known = unrelated.groups.clone();
    unrelated.groups = ndr::GroupManager::new(unrelated.owner);
    runtime
      .receive_sender_key_message(&mut unrelated, private)
      .await
      .unwrap();
    assert_eq!(unrelated.deferred.len(), 1);
    unrelated.groups = known;
    runtime
      .retry_group_messages(&mut unrelated, Some(id))
      .await
      .unwrap();
    assert_eq!(unrelated.deferred[0].attempts, 1);
    runtime.decrypt(&mut receiving, &wire).await.unwrap();
    assert_eq!(receiving.deferred.len(), 1);
    assert_eq!(receiving.deferred[0].attempts, 1);
    assert!(!receiving.pending.is_empty());
    assert!(receiving.pending.iter().all(|row| row.permitted()));
    assert_eq!(bob.history().messages(inbox.id()).len(), 1);
    let saved = serde_json::to_value(receiving.checkpoint()).unwrap();
    let mut receiving = Machine::open(receiving.owner, Some(saved)).unwrap();
    runtime
      .retry_group_messages(&mut receiving, None)
      .await
      .unwrap();
    runtime
      .retry_group_messages(&mut receiving, Some(id))
      .await
      .unwrap();
    assert_eq!(receiving.deferred.len(), 1);
    assert_eq!(receiving.deferred[0].attempts, 1);
    receiving.deferred[0].retry_at = UnixSeconds(0);
    let recovery = new_client(&Arc::new(TestRelay::default()), 2);
    *recovery.0.machine.write() = Some(receiving);
    assert!(recovery.runtime().repair_due());
    recovery.retry_publications().await.unwrap();
    let mut receiving = recovery.runtime().machine().unwrap();
    assert_eq!(receiving.deferred[0].attempts, 2);
    let repair = ndr::GroupSenderKeyRepairRequestEvent {
      requester_owner: receiving.owner,
      requester_device: Some(receiving.sessions.local_device_pubkey()),
      request: ndr::SenderKeyRepairRequest {
        group_id: id.into(),
        sender_event_pubkey: envelope.sender_event_pubkey,
        key_id: Some(envelope.key_id),
        message_number: Some(envelope.message_number),
        required_revision: Some(2),
        created_at: UnixSeconds(unix_now()),
      },
    };
    alice
      .runtime()
      .receive_group(
        &mut sending,
        ndr::GroupIncomingEvent::SenderKeyRepairRequested(repair),
      )
      .await
      .unwrap();

    recovery.runtime().remove_group(id).await.unwrap();
    assert!(recovery.runtime().machine().unwrap().deferred.is_empty());

    let mut abandoned = receiving.clone();
    abandoned.groups = ndr::GroupManager::new(abandoned.owner);
    runtime
      .retry_group_messages(&mut abandoned, Some(id))
      .await
      .unwrap();
    assert!(abandoned.deferred.is_empty());

    let mut snapshot = receiving.groups.snapshot();
    snapshot.groups[0].name = "v2".into();
    snapshot.groups[0].revision = 2;
    receiving.groups = ndr::GroupManager::from_snapshot(snapshot).unwrap();
    runtime
      .retry_group_messages(&mut receiving, Some(id))
      .await
      .unwrap();
    assert!(receiving.deferred.is_empty());
    assert!(
      bob
        .history()
        .messages(inbox.id())
        .iter()
        .any(|message| message.content == "after rename")
    );
    alice.dispose();
    bob.dispose();
    recovery.dispose();
  }
}
