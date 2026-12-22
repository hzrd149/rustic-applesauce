use super::super::{NdrGroupData, NdrGroupRecord};
use crate::Event;
use crate::extra::messages::MessageError;
use crate::factory::EventTemplate;
use crate::helpers::{get_tag_value, is_hex_key, unix_now};
use nostr::{PublicKey, Tag, UnsignedEvent};
use nostr_double_ratchet::{self as ndr, GroupPayloadCodec, JsonGroupPayloadCodecV1};
use serde::{Deserialize, Serialize};

impl From<ndr::wire::Error> for MessageError {
  fn from(error: ndr::wire::Error) -> Self {
    ndr::Error::from(error).into()
  }
}

pub(super) fn key(value: &str) -> Result<PublicKey, MessageError> {
  PublicKey::from_hex(value).map_err(|_| MessageError::InvalidPubkey)
}

pub(super) fn owner(value: &str) -> Result<ndr::OwnerPubkey, MessageError> {
  Ok(ndr::OwnerPubkey::from_bytes(key(value)?.to_bytes()))
}

pub(super) fn signed_event(event: nostr::Event) -> Event {
  Event {
    id: event.id.to_hex(),
    pubkey: event.pubkey.to_hex(),
    created_at: event.created_at.as_secs(),
    kind: event.kind.as_u16().into(),
    tags: event.tags.into_iter().map(Tag::to_vec).collect(),
    content: event.content,
    sig: event.sig.to_string(),
  }
}

pub(super) fn signed_wire(event: &Event) -> Result<nostr::Event, MessageError> {
  serde_json::to_value(event)
    .and_then(serde_json::from_value)
    .map_err(Into::into)
}

pub(super) fn rumor(mut event: UnsignedEvent) -> Event {
  Event {
    id: event.id().to_hex(),
    pubkey: event.pubkey.to_hex(),
    created_at: event.created_at.as_secs(),
    kind: event.kind.as_u16().into(),
    tags: event.tags.into_iter().map(Tag::to_vec).collect(),
    content: event.content,
    sig: String::new(),
  }
}

pub(super) fn encode_rumor(event: UnsignedEvent) -> Result<(Event, Vec<u8>), MessageError> {
  serde_json::to_vec(&event)
    .map(|payload| (rumor(event), payload))
    .map_err(Into::into)
}

pub(super) fn read_rumor(payload: &[u8]) -> ndr::Result<Event> {
  let event: UnsignedEvent = serde_json::from_slice(payload)?;
  event.verify_id()?;
  Ok(rumor(event))
}

pub(super) fn build_rumor(
  author: PublicKey,
  recipient: Option<PublicKey>,
  draft: EventTemplate,
  ttl: Option<u64>,
) -> Result<UnsignedEvent, MessageError> {
  let mut tags = draft
    .tags
    .iter()
    .map(|tag| Tag::parse(tag).map_err(|_| MessageError::InvalidMessage))
    .collect::<Result<Vec<_>, _>>()?;
  if let Some(ttl_seconds) = ttl {
    ndr::append_expiration_tag(
      &mut tags,
      &ndr::SendOptions {
        expires_at: None,
        ttl_seconds: Some(ttl_seconds),
      },
      unix_now(),
    )?;
  }
  let kind = draft
    .kind
    .try_into()
    .map_err(|_| MessageError::InvalidMessage)?;
  match recipient {
    Some(peer) => ndr::build_direct_inner_event(author, peer, kind, draft.content, tags),
    None => ndr::build_inner_event(
      author,
      kind,
      draft.content,
      tags,
      ndr::InnerEventBuildOptions::with_ms_tag(),
    ),
  }
  .map_err(Into::into)
}

// The stock body codec converts every group payload to a plain text kind 14.
// Keep the full Nostr rumor so reactions, replies, files and IDs survive.
#[derive(Clone, Copy, Default)]
pub(super) struct GroupRumors;

impl GroupPayloadCodec for GroupRumors {
  fn is_pairwise_payload(&self, payload: &[u8]) -> bool {
    JsonGroupPayloadCodecV1.is_pairwise_payload(payload)
  }

  fn encode_pairwise_command(
    &self,
    ctx: ndr::GroupPayloadEncodeContext,
    command: &ndr::GroupPairwiseCommand,
  ) -> ndr::Result<Vec<u8>> {
    JsonGroupPayloadCodecV1.encode_pairwise_command(ctx, command)
  }

  fn decode_pairwise_command(
    &self,
    payload: &[u8],
  ) -> ndr::Result<Option<ndr::GroupPairwiseCommand>> {
    JsonGroupPayloadCodecV1.decode_pairwise_command(payload)
  }

  fn encode_sender_key_plaintext(
    &self,
    _: ndr::GroupPayloadEncodeContext,
    plaintext: &ndr::GroupSenderKeyPlaintext,
  ) -> ndr::Result<Vec<u8>> {
    Ok(plaintext.body.clone())
  }

  fn decode_sender_key_plaintext(
    &self,
    ctx: ndr::GroupSenderKeyPlaintextDecodeContext<'_>,
    payload: &[u8],
  ) -> ndr::Result<Option<ndr::GroupSenderKeyPlaintext>> {
    let event = read_rumor(payload)?;
    if get_tag_value(&event, "l") != Some(ctx.group_id) {
      return Ok(None);
    }
    let revision = get_tag_value(&event, "revision")
      .and_then(|value| value.parse().ok())
      .unwrap_or(ctx.current_revision);
    Ok(Some(ndr::GroupSenderKeyPlaintext {
      group_id: ctx.group_id.to_owned(),
      revision,
      body: payload.to_vec(),
    }))
  }
}

pub(super) fn group_record(
  snapshot: ndr::GroupSnapshot,
  owner: &str,
  existing: Option<NdrGroupRecord>,
) -> NdrGroupRecord {
  let members: Vec<_> = snapshot
    .members
    .into_iter()
    .map(ndr::OwnerPubkey::to_hex)
    .collect();
  let admins: Vec<_> = snapshot
    .admins
    .into_iter()
    .map(ndr::OwnerPubkey::to_hex)
    .collect();
  let accepted = existing
    .as_ref()
    .and_then(|old| old.data.accepted)
    .unwrap_or_else(|| admins.iter().any(|key| key == owner));
  NdrGroupRecord {
    removed: !members.iter().any(|key| key == owner),
    data: NdrGroupData {
      id: snapshot.group_id,
      name: snapshot.name,
      description: snapshot.about,
      picture: snapshot.picture,
      members,
      admins,
      created_at: snapshot.created_at.get().saturating_mul(1000),
      secret: None,
      accepted: Some(accepted),
    },
    revision: snapshot.revision,
    created_by: snapshot.created_by.to_hex(),
  }
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Publication {
  pub event: Event,
  pub inner_id: Option<String>,
}

impl Publication {
  pub fn permitted(&self) -> bool {
    let event = &self.event;
    if !crate::signers::verify_event(event) {
      return false;
    }
    // Sender-key control messages are strictly pairwise. Never reveal
    // group membership or the recipient of a private envelope to a relay.
    let mut recipients = event
      .tags
      .iter()
      .filter(|tag| tag.first().is_some_and(|key| key == "p"));
    match event.kind {
      10445..=10447 | 21113 => false,
      37368 => !event.tags.iter().any(
        |tag| matches!(tag.as_slice(), [name,kind,..] if name=="type" && kind=="group_roster"),
      ),
      1060 => recipients.next().is_none(),
      1059 => {
        recipients
          .next()
          .and_then(|tag| tag.get(1))
          .is_some_and(|key| is_hex_key(key))
          && recipients.next().is_none()
      }
      _ => true,
    }
  }

  pub fn from_signed(event: nostr::Event, inner_id: Option<&str>) -> Self {
    Self {
      event: signed_event(event),
      inner_id: inner_id.map(str::to_owned),
    }
  }

  pub fn pairwise(
    pending: &mut Vec<Self>,
    responses: Vec<ndr::InviteResponseEnvelope>,
    deliveries: Vec<ndr::Delivery>,
    inner_id: Option<&str>,
  ) -> Result<(), MessageError> {
    let invites = responses.iter().map(|response| {
      ndr::invite_response_event(response).map(|event| Self::from_signed(event, None))
    });
    let envelopes = deliveries.iter().map(|delivery| {
      ndr::message_event(&delivery.envelope).map(|event| Self::from_signed(event, inner_id))
    });
    invites
      .chain(envelopes)
      .try_for_each(|result| result.map(|row| pending.push(row)))
      .map_err(Into::into)
  }
}
