use super::Machine;
use super::wire::{Publication, signed_wire};
use crate::extra::messages::MessageError;
use crate::helpers::unix_now;
use crate::{Event, Filter};
use nostr_double_ratchet::{self as ndr, OwnerPubkey, ProtocolContext, RelayGap, UnixSeconds};
use rand::rngs::OsRng;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

// Waiting for discovery is distinct from retrying a signed envelope. Only a
// device authorized by the current roster may consume one of these rows.
#[derive(Clone, Serialize, Deserialize)]
pub(super) struct WaitingDelivery {
  gap: RelayGap,
  route: Route,
  payload: Vec<u8>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) enum Route {
  Direct {
    peer: OwnerPubkey,
    inner_id: String,
    expires_at: Option<u64>,
  },
  Group(String),
  GroupMessage {
    group: String,
    inner_id: String,
  },
}

fn recipient(gap: &RelayGap) -> OwnerPubkey {
  match gap {
    RelayGap::MissingRoster { owner_pubkey }
    | RelayGap::MissingDeviceInvite { owner_pubkey, .. } => *owner_pubkey,
  }
}

pub(super) fn invite_filter(authors: Vec<String>) -> Filter {
  Filter {
    authors: Some(authors),
    kinds: Some(vec![ndr::INVITE_EVENT_KIND.into()]),
    tags: [("#l".into(), vec![ndr::INVITE_LIST_LABEL.into()])].into(),
    ..Default::default()
  }
}

impl Machine {
  pub(super) fn waiting_owners(&self) -> impl Iterator<Item = OwnerPubkey> + '_ {
    self.waiting.iter().map(|row| recipient(&row.gap))
  }

  pub(super) fn waiting_invites(&self) -> BTreeSet<String> {
    self
      .waiting
      .iter()
      .filter_map(|row| match row.gap {
        RelayGap::MissingDeviceInvite { device_pubkey, .. } => Some(device_pubkey.to_hex()),
        RelayGap::MissingRoster { .. } => None,
      })
      .collect()
  }

  pub(super) fn discard_peer(&mut self, peer: OwnerPubkey) {
    self
      .waiting
      .retain(|row| !matches!(&row.route, Route::Direct { peer:owner,.. } if *owner==peer));
  }

  pub(super) fn discard_group(&mut self, id: &str) {
    self
      .waiting
      .retain(|row| !matches!(&row.route, Route::Group(group) | Route::GroupMessage {group, ..} if group==id));
  }

  pub(super) fn observe_invite(&mut self, event: &Event) -> Result<bool, MessageError> {
    let Some((owner, device)) = self.waiting.iter().find_map(|row| match row.gap {
      RelayGap::MissingDeviceInvite {
        owner_pubkey,
        device_pubkey,
      } if device_pubkey.to_hex() == event.pubkey => Some((owner_pubkey, device_pubkey)),
      _ => None,
    }) else {
      return Ok(false);
    };
    self.bind_invite(owner, device, event)
  }

  pub(super) fn bind_invite(
    &mut self,
    owner: OwnerPubkey,
    device: ndr::DevicePubkey,
    event: &Event,
  ) -> Result<bool, MessageError> {
    let Ok(invite) = ndr::parse_invite_event(&signed_wire(event)?) else {
      return Ok(false);
    };
    if invite.inviter_device_pubkey != device
      || invite
        .inviter_owner_pubkey
        .is_some_and(|claim| claim != owner)
    {
      return Ok(false);
    }
    self
      .sessions
      .observe_device_invite(owner, invite)
      .map(|()| true)
      .map_err(Into::into)
  }

  pub(super) fn queue_direct(
    &mut self,
    prepared: ndr::PreparedSend,
    route: Route,
  ) -> Result<(), MessageError> {
    for gap in prepared.relay_gaps {
      self.waiting.push(WaitingDelivery {
        gap,
        route: route.clone(),
        payload: prepared.payload.clone(),
      });
    }
    let inner_id = match &route {
      Route::Direct { inner_id, .. } | Route::GroupMessage { inner_id, .. } => {
        Some(inner_id.as_str())
      }
      Route::Group(_) => None,
    };
    Publication::pairwise(
      &mut self.pending,
      prepared.invite_responses,
      prepared.deliveries,
      inner_id,
    )
  }

  pub(super) fn queue_group(
    &mut self,
    prepared: ndr::GroupPreparedSend,
    inner_id: Option<&str>,
  ) -> Result<(), MessageError> {
    [prepared.remote, prepared.local_sibling]
      .into_iter()
      .try_for_each(|part| {
        for fanout in part.pending_fanouts {
          let (owner, payload) = match fanout {
            ndr::GroupPendingFanout::Remote {
              recipient_owner,
              payload,
            } => (recipient_owner, payload),
            ndr::GroupPendingFanout::LocalSiblings { payload } => (self.owner, payload),
          };
          let matching = part.relay_gaps.iter().filter(|gap| recipient(gap) == owner);
          self.waiting.extend(matching.map(|gap| WaitingDelivery {
            gap: gap.clone(),
            route: Route::Group(prepared.group_id.clone()),
            payload: payload.clone(),
          }));
        }
        Publication::pairwise(
          &mut self.pending,
          part.invite_responses,
          part.deliveries,
          None,
        )
        .and_then(|()| {
          part.sender_key_messages.iter().try_for_each(|envelope| {
            ndr::group_sender_key_message_event(envelope)
              .map(|event| self.pending.push(Publication::from_signed(event, inner_id)))
              .map_err(Into::into)
          })
        })
      })
  }

  pub(super) fn resolve_waiting(&mut self) -> Result<(), MessageError> {
    if self.over_capacity() {
      return Err(MessageError::Busy);
    }
    if self.waiting.is_empty() || !self.state().can_send_private_messages {
      return Ok(());
    }
    let mut rng = OsRng;
    let mut context = ProtocolContext::new(UnixSeconds(unix_now()), &mut rng);
    std::mem::take(&mut self.waiting)
      .into_iter()
      .try_for_each(|row| {
        let owner = recipient(&row.gap);
        let permitted = match &row.route {
          Route::Direct { expires_at, .. } => {
            expires_at.is_none_or(|expires| expires > context.now.get())
          }
          Route::Group(group) | Route::GroupMessage { group, .. } => {
            self.groups.group_has_member(group, self.owner) == Some(true)
              && self.groups.group_has_member(group, owner) == Some(true)
          }
        };
        if !permitted {
          return Ok(());
        }
        let prepared = match row.gap {
          RelayGap::MissingRoster { .. } => {
            self
              .sessions
              .prepare_remote_send(&mut context, owner, row.payload)
          }
          RelayGap::MissingDeviceInvite { device_pubkey, .. } => {
            if !self.sessions.roster(owner).is_some_and(|roster| {
              roster
                .devices
                .iter()
                .any(|entry| entry.device_pubkey == device_pubkey)
            }) {
              return Ok(());
            }
            if owner == self.owner {
              self.sessions.prepare_local_sibling_send_to_devices(
                &mut context,
                [device_pubkey],
                row.payload,
              )
            } else {
              self.sessions.prepare_remote_send_to_devices(
                &mut context,
                owner,
                [device_pubkey],
                row.payload,
              )
            }
          }
        };
        prepared
          .map_err(Into::into)
          .and_then(|prepared| self.queue_direct(prepared, row.route))
      })
  }
}
