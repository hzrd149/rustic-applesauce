use super::super::{
  NdrDeliveryState, NdrMessagesClient, NdrOperation, StoredNdrReaction,
  get_ndr_group_conversation_id,
  message::{is_chat, stored_message},
};
use super::wire::{group_record, read_rumor, signed_wire};
use super::{Machine, NdrRuntime, RECENT_EVENTS};
use crate::Event;
use crate::extra::messages::MessageError;
use crate::helpers::{get_tag_value, unix_now};
use crate::rx::Observer;
use nostr_double_ratchet::{self as ndr, GroupIncomingEvent, ProtocolContext, UnixSeconds};
use rand::rngs::OsRng;
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ChatSettings {
  message_ttl_seconds: Option<u64>,
}

type Receipt = Option<(String, String)>;

impl NdrMessagesClient {
  fn set_typing(&self, peer: &str, typing: bool) {
    let mut deadlines = self.0.typing.value();
    if typing {
      deadlines.insert(peer.into(), super::super::conversation::millis() + 6_000);
    } else {
      deadlines.remove(peer);
    }
    let _ = self.0.typing.clone().on_next(deadlines);
  }

  async fn save_chat(
    &self,
    conversation: &str,
    rumor: &Event,
    sender: &str,
    device: Option<String>,
  ) -> Result<bool, MessageError> {
    let delivery = if sender == self.pubkey() {
      NdrDeliveryState::Published
    } else {
      NdrDeliveryState::Received
    };
    let message = stored_message(rumor, conversation, sender, device, delivery);
    self.history().add_message(message).await
  }

  async fn save_reaction(
    &self,
    conversation: &str,
    rumor: &Event,
    sender: &str,
  ) -> Result<(), MessageError> {
    if let Some(target) = get_tag_value(rumor, "e").filter(|target| !target.is_empty()) {
      self
        .history()
        .add_reaction(
          conversation,
          StoredNdrReaction {
            id: rumor.id.clone(),
            target: target.into(),
            content: rumor.content.clone(),
            sender: sender.into(),
          },
        )
        .await?;
    }
    Ok(())
  }

  async fn save_group_rumor(
    &self,
    id: &str,
    rumor: &Event,
    sender: &str,
    device: Option<String>,
  ) -> Result<(), MessageError> {
    let conversation = get_ndr_group_conversation_id(id);
    if is_chat(rumor) {
      self.save_chat(&conversation, rumor, sender, device).await?;
    } else if rumor.kind == u64::from(ndr::REACTION_KIND) {
      self.save_reaction(&conversation, rumor, sender).await?;
    }
    Ok(())
  }

  pub(in crate::extra::messages::ndr) async fn receive_direct(
    &self,
    rumor: &Event,
    sender: &str,
    device: Option<String>,
  ) -> Result<Receipt, MessageError> {
    self.active()?;
    let incoming = sender != self.pubkey();
    if rumor.kind == u64::from(ndr::TYPING_KIND) {
      if incoming {
        self.set_typing(sender, true);
      }
      return Ok(None);
    }
    if let Some(id) = get_tag_value(rumor, "l") {
      if let Some(record) = self.history().group(id)
        && !record.removed
        && record.data.members.iter().any(|member| member == sender)
      {
        self.save_group_rumor(id, rumor, sender, device).await?;
      }
      return Ok(None);
    }
    let peer = if incoming {
      sender
    } else {
      let Some(peer) = rumor.tags.iter().find_map(|tag| match tag.as_slice() {
        [name, peer, ..] if name == "p" && peer != self.pubkey() => Some(peer.as_str()),
        _ => None,
      }) else {
        return Ok(None);
      };
      peer
    };

    // NIP-17 files and NDR receipts both use kind 15.
    if is_chat(rumor) {
      let added = self.save_chat(peer, rumor, sender, device).await?;
      if incoming {
        self.set_typing(peer, false);
      }
      return Ok(
        (added && incoming && self.0.options.delivered_receipts)
          .then(|| (peer.into(), rumor.id.clone())),
      );
    }
    match rumor.kind as u32 {
      ndr::REACTION_KIND => self.save_reaction(peer, rumor, sender).await?,
      ndr::RECEIPT_KIND => {
        let delivery = match rumor.content.as_str() {
          "seen" => NdrDeliveryState::Seen,
          "delivered" => NdrDeliveryState::Delivered,
          _ => return Ok(None),
        };
        if incoming {
          let ids = rumor
            .tags
            .iter()
            .filter_map(|tag| match tag.as_slice() {
              [name, id, ..] if name == "e" => Some(id.clone()),
              _ => None,
            })
            .collect::<Vec<_>>();
          self.history().add_receipt(peer, &ids, delivery).await?;
        } else if delivery == NdrDeliveryState::Seen {
          self.history().mark_read(peer, rumor.created_at).await?;
        }
      }
      ndr::CHAT_SETTINGS_KIND => {
        let settings = serde_json::from_str::<ChatSettings>(&rumor.content);
        let result = match settings {
          Ok(settings) => {
            self
              .history()
              .set_ttl(peer, settings.message_ttl_seconds.filter(|ttl| *ttl > 0))
              .await
          }
          Err(error) => Err(error.into()),
        };
        if let Err(error) = result {
          self.report(NdrOperation::Receive, error);
        }
      }
      _ => {}
    }
    Ok(None)
  }
}

impl NdrRuntime {
  async fn receive_invite(
    &self,
    machine: &mut Machine,
    event: &nostr::Event,
  ) -> Result<(), MessageError> {
    let envelope = ndr::parse_invite_response_event(event)?;
    let mut rng = OsRng;
    let mut ctx = ProtocolContext::new(UnixSeconds(unix_now()), &mut rng);
    if let Some(link) = &mut machine.link
      && envelope.recipient == link.inviter_ephemeral_public_key
    {
      let response = link.process_response(
        &mut ctx,
        &envelope,
        machine.device.secret_key().to_secret_bytes(),
      )?;
      if response.invitee_owner_pubkey != Some(machine.owner) {
        return Err(MessageError::SignerMismatch);
      }
      machine.sessions.import_session_state(
        machine.owner,
        response.invitee_device_pubkey,
        response.session.state,
        ctx.now,
      );
      machine.link = None;
    } else if let Some(response) = machine
      .sessions
      .observe_invite_response(&mut ctx, &envelope)?
    {
      let claimed = response
        .claimed_owner_pubkey
        .unwrap_or(response.owner_pubkey);
      return self.refresh_roster(machine, &claimed.to_hex()).await;
    }
    Ok(())
  }

  pub(super) async fn receive_group(
    &self,
    machine: &mut Machine,
    group: GroupIncomingEvent,
  ) -> Result<(), MessageError> {
    match group {
      GroupIncomingEvent::MetadataUpdated(snapshot) => {
        let existing = self.0.history().group(&snapshot.group_id);
        let record = group_record(snapshot, self.0.pubkey(), existing);
        self.0.history().put_group(record).await
      }
      GroupIncomingEvent::Message(message) => {
        let rumor = read_rumor(&message.body)?;
        self
          .0
          .save_group_rumor(
            &message.group_id,
            &rumor,
            &message.sender_owner.to_hex(),
            message.sender_device.map(ndr::DevicePubkey::to_hex),
          )
          .await
      }
      GroupIncomingEvent::SenderKeyRepairRequested(repair) => machine
        .groups
        .respond_to_sender_key_repair_request(
          &mut machine.sessions,
          &mut ProtocolContext::new(UnixSeconds(unix_now()), &mut OsRng),
          repair.requester_owner,
          &repair.request,
        )
        .map_err(Into::into)
        .and_then(|prepared| machine.queue_group(prepared, None)),
    }
  }

  pub(super) async fn decrypt(
    &self,
    machine: &mut Machine,
    event: &nostr::Event,
  ) -> Result<Receipt, MessageError> {
    let author = ndr::DevicePubkey::from_bytes(event.pubkey.to_bytes());
    if let Some(group_id) = machine.groups.group_id_for_sender_event_pubkey(author) {
      let row = super::Deferred::from_wire(group_id, event, None)?;
      return self
        .receive_sender_key_message(machine, row)
        .await
        .map(|()| None);
    }
    let envelope = ndr::parse_message_event(event)?;
    let Some(sender) = machine.sessions.message_sender_record(envelope.sender) else {
      return Ok(None);
    };
    let received = machine.sessions.receive(
      &mut ProtocolContext::new(UnixSeconds(unix_now()), &mut OsRng),
      sender.owner_pubkey,
      &envelope,
    )?;
    let Some(received) = received else {
      return Ok(None);
    };
    if machine.groups.is_pairwise_payload(&received.payload) {
      if let Some(group) = machine.groups.handle_pairwise_payload(
        received.owner_pubkey,
        received.device_pubkey,
        &received.payload,
      )? {
        let updated = match &group {
          GroupIncomingEvent::MetadataUpdated(record) => Some(record.group_id.clone()),
          _ => None,
        };
        self.receive_group(machine, group).await?;
        if let Some(id) = updated {
          return self
            .retry_group_messages(machine, Some(&id))
            .await
            .map(|()| None);
        }
      }
      return Ok(None);
    }
    let rumor = read_rumor(&received.payload)?;
    if rumor.kind == super::private::PRIVATE_GROUP_DELIVERY_KIND {
      let Some(row) = super::Deferred::from_private(&rumor, received.owner_pubkey) else {
        return Ok(None);
      };
      return self
        .receive_sender_key_message(machine, row)
        .await
        .map(|()| None);
    }
    self
      .0
      .receive_direct(
        &rumor,
        &received.owner_pubkey.to_hex(),
        Some(received.device_pubkey.to_hex()),
      )
      .await
  }

  pub(in crate::extra::messages::ndr) async fn receive(
    &self,
    event: Event,
  ) -> Result<(), MessageError> {
    let receipt = {
      let _transaction = self.0.0.transaction.lock().await;
      let mut machine = self.machine()?;
      if machine.recent.contains(&event.id) {
        return Ok(());
      }
      let registered = machine.state().is_current_device_registered;
      let mut receipt = None;
      match event.kind as u32 {
        ndr::APP_KEYS_EVENT_KIND => {
          if !machine.apply_roster(&event)? {
            return Ok(());
          }
        }
        ndr::INVITE_EVENT_KIND => {
          if !machine.observe_invite(&event)? {
            return Ok(());
          }
        }
        ndr::INVITE_RESPONSE_KIND => {
          self
            .receive_invite(&mut machine, &signed_wire(&event)?)
            .await?
        }
        ndr::MESSAGE_EVENT_KIND => {
          receipt = self.decrypt(&mut machine, &signed_wire(&event)?).await?
        }
        _ => return Ok(()),
      }
      let needs_invite = !registered && machine.state().is_current_device_registered;
      if machine.recent.len() >= RECENT_EVENTS {
        machine.recent.pop_front();
      }
      machine.recent.push_back(event.id);
      // Commit only after the history handler has persisted its changes.
      self.enqueue(machine).await?;
      if needs_invite && let Err(error) = self.publish_invite(&self.machine()?).await {
        self.0.report(NdrOperation::Publish, error);
      }
      receipt
    };
    if let Some((peer, id)) = receipt
      && let Err(error) = self.send_receipt(&peer, "delivered", &[id]).await
    {
      self.0.report(NdrOperation::Receipt, error);
    }
    Ok(())
  }
}
