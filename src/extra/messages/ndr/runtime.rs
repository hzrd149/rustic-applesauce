mod account;
mod discovery;
mod groups;
mod incoming;
mod private;
mod repair;
mod wire;

pub use account::PreparedRegistration;
pub(super) use account::roster as parse_roster;
pub(super) use groups::RosterChange;

use super::{
  NdrDeliveryState, NdrDevice, NdrMessagesClient, NdrOperation, NdrRuntimeState, NdrStorage,
};
use crate::extra::messages::MessageError;
use crate::factory::EventTemplate;
use crate::helpers::unix_now;
use crate::rx::Observer;
use crate::{Event, Filter};
use discovery::{WaitingDelivery, invite_filter};
use nostr::{Keys, SecretKey};
use nostr_double_ratchet::{self as ndr, ProtocolContext, UnixSeconds};
use rand::rngs::OsRng;
use repair::Deferred;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, VecDeque};
use std::sync::Arc;
use wire::{GroupRumors, Publication, build_rumor, owner};

const CHECKPOINT: &str = "v1/rust/runtime";
const MAX_PENDING: usize = 1024;
const RECENT_EVENTS: usize = 4096;

// Send and receive state are advanced in the same durable record as the signed
// envelopes. A restart can resend an envelope without encrypting it again.
#[derive(Serialize, Deserialize)]
struct Checkpoint {
  device_key: String,
  sessions: ndr::SessionManagerSnapshot,
  groups: ndr::GroupManagerSnapshot,
  pending: Vec<Publication>,
  #[serde(default)]
  waiting: Vec<WaitingDelivery>,
  #[serde(default)]
  deferred: Vec<Deferred>,
  link: Option<ndr::Invite>,
  recent: VecDeque<String>,
}

#[derive(Clone)]
pub(super) struct Machine {
  device: Keys,
  owner: ndr::OwnerPubkey,
  sessions: ndr::SessionManager,
  groups: ndr::GroupManager<GroupRumors>,
  pending: Vec<Publication>,
  waiting: Vec<WaitingDelivery>,
  deferred: Vec<Deferred>,
  link: Option<ndr::Invite>,
  recent: VecDeque<String>,
}

impl Machine {
  fn open(owner: ndr::OwnerPubkey, value: Option<serde_json::Value>) -> Result<Self, MessageError> {
    if let Some(value) = value {
      let checkpoint: Checkpoint = serde_json::from_value(value)?;
      if checkpoint.pending.iter().any(|entry| !entry.permitted()) {
        return Err(MessageError::InvalidMessage);
      }
      if checkpoint.sessions.local_owner_pubkey != owner
        || checkpoint.groups.local_owner_pubkey != owner
      {
        return Err(MessageError::SignerMismatch);
      }
      let secret =
        SecretKey::from_hex(&checkpoint.device_key).map_err(|_| MessageError::InvalidData)?;
      let sessions =
        ndr::SessionManager::from_snapshot(checkpoint.sessions, secret.to_secret_bytes())?;
      Ok(Self {
        device: Keys::new(secret),
        owner,
        sessions,
        groups: ndr::GroupManager::from_snapshot(checkpoint.groups)?,
        link: checkpoint.link,
        pending: checkpoint.pending,
        waiting: checkpoint.waiting,
        deferred: checkpoint.deferred,
        recent: checkpoint.recent,
      })
    } else {
      let device = Keys::generate();
      let sessions = ndr::SessionManager::new(owner, device.secret_key().to_secret_bytes());
      Ok(Self {
        owner,
        device,
        sessions,
        groups: ndr::GroupManager::new(owner),
        link: None,
        pending: vec![],
        waiting: vec![],
        deferred: vec![],
        recent: VecDeque::new(),
      })
    }
  }

  fn checkpoint(&self) -> Checkpoint {
    Checkpoint {
      device_key: self.device.secret_key().to_secret_hex(),
      sessions: self.sessions.snapshot(),
      groups: self.groups.snapshot(),
      link: self.link.clone(),
      pending: self.pending.clone(),
      waiting: self.waiting.clone(),
      deferred: self.deferred.clone(),
      recent: self.recent.clone(),
    }
  }

  fn over_capacity(&self) -> bool {
    self.pending.len().saturating_add(self.waiting.len()) > MAX_PENDING
      || self.deferred.len() > MAX_PENDING
  }

  fn prepare_commit(&self) -> Result<(serde_json::Value, Vec<Filter>), MessageError> {
    if self.over_capacity() {
      return Err(MessageError::Busy);
    }
    let checkpoint = self.checkpoint();
    let filters = self.filters(&checkpoint.sessions);
    serde_json::to_value(checkpoint)
      .map(|encoded| (encoded, filters))
      .map_err(Into::into)
  }

  fn state(&self) -> NdrRuntimeState {
    let identity = self.sessions.local_device_pubkey();
    let registered_devices: Vec<_> = self
      .sessions
      .roster(self.owner)
      .into_iter()
      .flat_map(|roster| &roster.devices)
      .map(|device| NdrDevice {
        identity_pubkey: device.device_pubkey.to_hex(),
        created_at: device.created_at.get(),
        current: device.device_pubkey == identity,
        label: None,
      })
      .collect();
    let registered = registered_devices.iter().any(|device| device.current);
    NdrRuntimeState {
      owner_pubkey: Some(self.owner.to_hex()),
      current_device_pubkey: Some(identity.to_hex()),
      registered_devices,
      is_current_device_registered: registered,
      session_manager_ready: true,
      can_send_private_messages: registered,
    }
  }

  fn prepare_message(
    &mut self,
    recipient: ndr::OwnerPubkey,
    draft: EventTemplate,
    ttl: Option<u64>,
  ) -> Result<Event, MessageError> {
    let (inner, payload) = build_rumor(
      self.device.public_key(),
      Some(nostr::PublicKey::from_byte_array(recipient.to_bytes())),
      draft,
      ttl,
    )
    .and_then(wire::encode_rumor)?;
    let route = discovery::Route::Direct {
      peer: recipient,
      inner_id: inner.id.clone(),
      expires_at: crate::helpers::get_expiration_timestamp(&inner),
    };
    self
      .sessions
      .prepare_send(
        &mut ProtocolContext::new(UnixSeconds(unix_now()), &mut OsRng),
        recipient,
        payload,
      )
      .map_err(Into::into)
      .and_then(|prepared| self.queue_direct(prepared, route))
      .map(|()| inner)
  }

  fn local_invite(&mut self) -> Result<ndr::Invite, MessageError> {
    let mut rng = OsRng;
    let mut ctx = ProtocolContext::new(UnixSeconds(unix_now()), &mut rng);
    self
      .sessions
      .ensure_local_invite(&mut ctx)
      .cloned()
      .map_err(Into::into)
  }

  fn filters(&self, snapshot: &ndr::SessionManagerSnapshot) -> Vec<Filter> {
    let mut owners = BTreeSet::from([self.owner.to_hex()]);
    owners.extend(
      snapshot
        .users
        .iter()
        .filter(|user| user.roster.is_some())
        .map(|user| user.owner_pubkey.to_hex()),
    );
    for group in self.groups.groups() {
      owners.extend(group.members.into_iter().map(ndr::OwnerPubkey::to_hex));
    }
    owners.extend(self.waiting_owners().map(ndr::OwnerPubkey::to_hex));
    let mut filters = vec![roster_filter(owners.into_iter().collect())];
    let invites: Vec<_> = self.waiting_invites().into_iter().collect();
    for chunk in invites.chunks(ndr::MESSAGE_AUTHOR_FILTER_CHUNK_SIZE) {
      filters.push(invite_filter(chunk.to_vec()));
    }
    for invite in snapshot.local_invite.iter().chain(&self.link) {
      filters.push(Filter {
        kinds: Some(vec![ndr::INVITE_RESPONSE_KIND.into()]),
        tags: [(
          "#p".into(),
          vec![invite.inviter_ephemeral_public_key.to_hex()],
        )]
        .into(),
        ..Default::default()
      });
    }
    let sessions = snapshot
      .users
      .iter()
      .flat_map(|user| &user.devices)
      .filter(|device| device.authorized && !device.is_stale)
      .flat_map(|device| {
        device
          .active_session
          .iter()
          .chain(&device.inactive_sessions)
      });
    let mut authors = ndr::prioritized_message_authors(sessions)
      .into_iter()
      .map(|author| author.to_hex())
      .collect::<BTreeSet<_>>();
    authors.extend(
      self
        .groups
        .subscribable_sender_event_pubkeys()
        .into_iter()
        .map(ndr::DevicePubkey::to_hex),
    );
    for chunk in Vec::from_iter(authors).chunks(ndr::MESSAGE_AUTHOR_FILTER_CHUNK_SIZE) {
      filters.push(Filter {
        kinds: Some(vec![ndr::MESSAGE_EVENT_KIND.into()]),
        authors: Some(chunk.to_vec()),
        ..Default::default()
      });
    }
    filters
  }
}

pub(super) fn roster_filter(authors: Vec<String>) -> Filter {
  Filter {
    authors: Some(authors),
    kinds: Some(vec![ndr::APP_KEYS_EVENT_KIND.into()]),
    ..Default::default()
  }
}

#[derive(Clone)]
pub struct NdrRuntime(pub(super) NdrMessagesClient);

impl NdrRuntime {
  fn machine(&self) -> Result<Machine, MessageError> {
    self.0.active()?;
    self
      .0
      .0
      .machine
      .read()
      .clone()
      .ok_or(MessageError::NotLoaded)
  }

  fn sending(&self) -> Result<Machine, MessageError> {
    let machine = self.machine()?;
    if !machine.state().can_send_private_messages {
      return Err(MessageError::Ndr("This device is not registered".into()));
    }
    Ok(machine)
  }

  pub fn get_state(&self) -> NdrRuntimeState {
    self.0.0.state.value()
  }

  pub async fn enqueue_publication(
    &self,
    event: Event,
    inner_id: Option<String>,
  ) -> Result<(), MessageError> {
    let _transaction = self.0.0.transaction.lock().await;
    let mut machine = self.machine()?;
    let publication = Publication { event, inner_id };
    if !publication.permitted() {
      return Err(MessageError::InvalidMessage);
    }
    if !machine
      .pending
      .iter()
      .any(|entry| entry.event.id == publication.event.id)
    {
      machine.pending.push(publication);
      self.commit(machine).await?;
    }
    Ok(())
  }

  pub fn get_known_device_identity_pubkeys_for_owner(
    &self,
    pubkey: &str,
  ) -> Result<Vec<String>, MessageError> {
    Ok(
      self
        .machine()?
        .sessions
        .roster(owner(pubkey)?)
        .into_iter()
        .flat_map(|r| &r.devices)
        .map(|d| d.device_pubkey.to_hex())
        .collect(),
    )
  }

  pub(super) async fn initialize(&self) -> Result<(), MessageError> {
    let _transaction = self.0.0.transaction.lock().await;
    let saved = self.0.0.storage.get(CHECKPOINT).await?;
    let mut machine = owner(self.0.pubkey())
      .and_then(|owner| Machine::open(owner, saved))
      .and_then(|mut machine| machine.local_invite().map(|_| machine))?;
    self.refresh_roster(&mut machine, self.0.pubkey()).await?;
    let registered = machine.state().is_current_device_registered;
    self.enqueue(machine).await?;
    if registered && let Err(error) = self.publish_invite(&self.machine()?).await {
      self.0.report(NdrOperation::Publish, error);
    }
    Ok(())
  }

  fn follow(&self, filters: Vec<Filter>) -> Result<(), MessageError> {
    let mut current = std::mem::take(&mut *self.0.0.subscriptions.lock());
    let mut subscriptions = Vec::with_capacity(filters.len());
    for filter in filters {
      if let Some(index) = current.iter().position(|(existing, _)| existing == &filter) {
        subscriptions.push(current.swap_remove(index));
        continue;
      }
      let weak = Arc::downgrade(&self.0.0);
      let subscription = self
        .0
        .transport()
        .nostr_subscribe(filter.clone(), move |event| {
          if let Some(client) = weak.upgrade()
            && client.inbox.try_send(event).is_err()
          {
            NdrMessagesClient(client).report(NdrOperation::Subscribe, MessageError::Busy);
          }
        })?;
      subscriptions.push((filter, subscription));
    }
    let mut active = self.0.0.subscriptions.lock();
    self.0.active()?;
    *active = subscriptions;
    Ok(())
  }

  async fn commit(&self, machine: Machine) -> Result<(), MessageError> {
    let pending = machine.pending.len();
    let (checkpoint, filters) = machine.prepare_commit()?;
    let state = machine.state();
    self.0.0.storage.put(CHECKPOINT, checkpoint).await?;
    {
      let mut current = self.0.0.machine.write();
      self.0.active()?;
      *current = Some(machine);
    }
    self.follow(filters)?;
    if state != self.get_state() {
      let _ = self.0.0.state.clone().on_next(state);
    }
    if pending != self.0.0.pending.value() {
      let _ = self.0.0.pending.clone().on_next(pending);
    }
    Ok(())
  }

  pub(super) async fn flush(&self) -> Result<(), MessageError> {
    // Only publication is serialized here. A relay waiting for an ACK must
    // never block the next send or an incoming message on the state lock.
    let _outbound = self.0.0.outbound.lock().await;
    let pending = self.machine()?.pending;
    let mut accepted = BTreeSet::new();
    for row in pending {
      match self.0.transport().nostr_publish(row.event.clone()).await {
        Ok(_) => {
          if let Some(id) = &row.inner_id {
            self.0.0.published.lock().put(id.clone(), ());
            self
              .0
              .history()
              .advance_delivery(id, NdrDeliveryState::Published)
              .await?;
          }
          accepted.insert(row.event.id.clone());
        }
        Err(error) => self.0.report(NdrOperation::Publish, error),
      }
    }
    if !accepted.is_empty() {
      let _transaction = self.0.0.transaction.lock().await;
      let mut machine = self.machine()?;
      machine
        .pending
        .retain(|row| !accepted.contains(&row.event.id));
      self.commit(machine).await?;
    }
    Ok(())
  }

  async fn enqueue(&self, mut machine: Machine) -> Result<(), MessageError> {
    machine.resolve_waiting()?;
    let added = machine.pending.len() > self.0.0.pending.value();
    self.commit(machine).await?;
    if added {
      self.0.0.publish.notify_one();
    }
    Ok(())
  }

  pub async fn send_message(
    &self,
    peer: &str,
    draft: EventTemplate,
  ) -> Result<Event, MessageError> {
    let _transaction = self.0.0.transaction.lock().await;
    let mut machine = self.sending()?;
    let recipient = owner(peer)?;
    self.refresh_targets(&mut machine, &[recipient]).await?;
    let ttl = self
      .0
      .history()
      .ttl(peer)
      .filter(|ttl| *ttl > 0 && draft.kind != u64::from(ndr::CHAT_SETTINGS_KIND));
    let inner = machine.prepare_message(recipient, draft, ttl)?;
    self.enqueue(machine).await?;
    Ok(inner)
  }

  pub async fn send_receipt(
    &self,
    peer: &str,
    receipt: &str,
    ids: &[String],
  ) -> Result<(), MessageError> {
    if ids.is_empty() {
      return Ok(());
    }
    self
      .send_message(
        peer,
        EventTemplate {
          kind: ndr::RECEIPT_KIND.into(),
          content: receipt.into(),
          tags: ids.iter().map(|id| vec!["e".into(), id.clone()]).collect(),
          ..Default::default()
        },
      )
      .await?;
    Ok(())
  }

  pub async fn delete_chat(&self, peer: &str) -> Result<(), MessageError> {
    let _transaction = self.0.0.transaction.lock().await;
    let mut machine = self.machine()?;
    let peer = owner(peer)?;
    machine.sessions.delete_user(peer);
    machine.discard_peer(peer);
    self.commit(machine).await
  }
}

impl NdrMessagesClient {
  pub async fn retry_publications(&self) -> Result<(), MessageError> {
    let runtime = self.runtime();
    if runtime.repair_due() {
      let _transaction = self.0.transaction.lock().await;
      let mut machine = runtime.machine()?;
      if !machine.waiting.is_empty() && machine.state().can_send_private_messages {
        let owners = machine.waiting_owners().collect::<Vec<_>>();
        runtime.refresh_targets(&mut machine, &owners).await?;
      }
      runtime.retry_group_messages(&mut machine, None).await?;
      runtime.commit(machine).await?;
    }
    runtime.flush().await
  }
}
#[cfg(test)]
mod tests;
