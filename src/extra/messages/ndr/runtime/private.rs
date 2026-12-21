use super::discovery::Route;
use super::wire::signed_event;
use super::{Deferred, Machine};
use crate::Event;
use crate::extra::messages::MessageError;
use crate::helpers::{get_tag_value, unix_now};
use nostr_double_ratchet::{self as ndr, OwnerPubkey, ProtocolContext, UnixSeconds};
use rand::rngs::OsRng;
use serde::{Deserialize, Serialize};

pub(super) const PRIVATE_GROUP_DELIVERY_KIND: u64 = 21113;
const MAX_DELIVERY_LENGTH: usize = 262_144;

// NDR 0.0.185 hands the signed sender-key event to each pairwise session.
// NDR 0.0.190 can also publish the same signed event directly.
#[derive(Serialize, Deserialize)]
struct Wake {
  v: u8,
  #[serde(rename = "type")]
  kind: String,
  event: Event,
}

impl Wake {
  fn encode(&self) -> Result<String, MessageError> {
    serde_json::to_string(self)
      .map_err(Into::into)
      .and_then(|encoded| {
        if encoded.len() > MAX_DELIVERY_LENGTH {
          Err(MessageError::InvalidMessage)
        } else {
          Ok(encoded)
        }
      })
  }

  fn from_rumor(rumor: &Event) -> Option<Self> {
    if rumor.content.len() > MAX_DELIVERY_LENGTH {
      return None;
    }
    let body: Self = serde_json::from_str(&rumor.content).ok()?;
    let names_recipient = body
      .event
      .tags
      .iter()
      .any(|tag| tag.first().is_some_and(|name| name == "p"));
    (body.v == 1 && body.kind == "group-wake" && !names_recipient).then_some(body)
  }
}

impl Machine {
  pub(super) fn queue_private(
    &mut self,
    group: &ndr::GroupSnapshot,
    envelope: &ndr::GroupSenderKeyMessageEnvelope,
    inner_id: &str,
  ) -> Result<(), MessageError> {
    let outer = ndr::group_sender_key_message_event(envelope)
      .map(signed_event)
      .map_err(MessageError::from)
      .and_then(|event| {
        Wake {
          v: 1,
          kind: "group-wake".into(),
          event,
        }
        .encode()
      })?;
    let mut rng = OsRng;
    let mut ctx = ProtocolContext::new(UnixSeconds(unix_now()), &mut rng);
    group.members.iter().try_for_each(|recipient| {
      let recipient_hex = recipient.to_hex();
      let tags = [
        nostr::Tag::parse(["l", &group.group_id]),
        nostr::Tag::parse(["p", &recipient_hex]),
        nostr::Tag::parse(["e", inner_id, "", "group-message"]),
      ];
      tags
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| MessageError::InvalidMessage)
        .and_then(|tags| {
          ndr::build_inner_event(
            self.device.public_key(),
            PRIVATE_GROUP_DELIVERY_KIND as u32,
            outer.clone(),
            tags,
            ndr::InnerEventBuildOptions {
              created_at_seconds: Some(envelope.created_at.get()),
              ..Default::default()
            },
          )
          .map_err(Into::into)
        })
        .and_then(|rumor| serde_json::to_vec(&rumor).map_err(Into::into))
        .and_then(|payload| {
          if recipient == &self.owner {
            self.sessions.prepare_local_sibling_send(&mut ctx, payload)
          } else {
            self
              .sessions
              .prepare_remote_send(&mut ctx, *recipient, payload)
          }
          .map_err(Into::into)
        })
        .and_then(|prepared| {
          self.queue_direct(
            prepared,
            Route::GroupMessage {
              group: group.group_id.clone(),
              inner_id: inner_id.into(),
            },
          )
        })
    })
  }
}

impl Deferred {
  pub(super) fn from_wire(
    id: String,
    event: &nostr::Event,
    owner: Option<OwnerPubkey>,
  ) -> Result<Self, MessageError> {
    ndr::parse_group_sender_key_message_event_unchecked(event)
      .map(|wire| {
        Self::new(
          ndr::GroupSenderKeyMessage {
            group_id: id,
            sender_event_pubkey: wire.sender_event_pubkey,
            key_id: wire.key_id,
            message_number: wire.message_number,
            encrypted_header: wire.encrypted_header,
            created_at: wire.created_at,
            ciphertext: wire.ciphertext,
          },
          owner,
        )
      })
      .map_err(Into::into)
  }

  pub(super) fn from_private(rumor: &Event, owner: OwnerPubkey) -> Option<Self> {
    let id = get_tag_value(rumor, "l")?;
    let wake = Wake::from_rumor(rumor)?;
    let wire = super::wire::signed_wire(&wake.event).ok()?;
    Self::from_wire(id.into(), &wire, Some(owner)).ok()
  }

  pub(super) fn authorized(&self, machine: &Machine) -> Option<bool> {
    let Some(owner) = self.pairwise_owner else {
      return Some(true);
    };
    let id = &self.message.group_id;
    if !machine.groups.group_has_member(id, machine.owner)?
      || machine.groups.group_has_member(id, owner) != Some(true)
    {
      return Some(false);
    }
    machine
      .groups
      .snapshot()
      .sender_keys
      .iter()
      .find(|key| {
        key.group_id == *id && key.sender_event_pubkey == self.message.sender_event_pubkey
      })
      .map(|key| key.sender_owner == owner)
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::extra::messages::tests::{signed, signer};

  #[tokio::test]
  async fn ndr_private_delivery_ignores_invalid_wrappers_claims_and_oversized_content() {
    let owner = super::super::wire::owner(&signer(2).public_key()).unwrap();
    let mut rumor = signed(2, PRIVATE_GROUP_DELIVERY_KIND, 123, "{}", vec![]).await;
    assert!(Deferred::from_private(&rumor, owner).is_none());
    rumor.tags.push(vec!["l".into(), "group".into()]);
    assert!(Deferred::from_private(&rumor, owner).is_none());

    let mut body = Wake {
      v: 1,
      kind: "group-wake".into(),
      event: signed(3, 14, 123, "plaintext", vec![]).await,
    };
    rumor.content = body.encode().unwrap();
    assert!(Deferred::from_private(&rumor, owner).is_none());
    body.event.sig.clear();
    rumor.content = body.encode().unwrap();
    assert!(Deferred::from_private(&rumor, owner).is_none());
    body.event.tags.push(vec!["p".into(), owner.to_hex()]);
    rumor.content = body.encode().unwrap();
    assert!(Wake::from_rumor(&rumor).is_none());
    body.event.tags = vec![vec!["p".into()]];
    rumor.content = body.encode().unwrap();
    assert!(Wake::from_rumor(&rumor).is_none());
    body.v = 2;
    rumor.content = body.encode().unwrap();
    assert!(Wake::from_rumor(&rumor).is_none());
    body.event.content = "x".repeat(MAX_DELIVERY_LENGTH);
    assert_eq!(body.encode(), Err(MessageError::InvalidMessage));
    rumor.content = serde_json::to_string(&body).unwrap();
    assert!(Wake::from_rumor(&rumor).is_none());
  }
}
