use super::NdrOperation;
use super::wire::{key, rumor, signed_event, signed_wire};
use super::{Machine, NdrMessagesClient, NdrRuntime, Publication, invite_filter, roster_filter};
use crate::extra::messages::MessageError;
use crate::helpers::{get_event_hash, unix_now};
use crate::{Event, Filter};
use nostr_double_ratchet::{
  self as ndr, AppKeys, DeviceEntry, DevicePubkey, OwnerPubkey, UnixSeconds,
};
use std::collections::BTreeSet;
use std::time::Duration;

#[derive(Clone, Debug)]
pub struct PreparedRegistration {
  pub new_device_identity: String,
  pub device_label: Option<String>,
  pub event: Event,
  expected_id: String,
  previous: Option<ndr::DeviceRoster>,
}

pub(in crate::extra::messages::ndr) fn roster(event: &Event) -> Option<(nostr::Event, AppKeys)> {
  let event = signed_wire(event).ok()?;
  let keys = AppKeys::from_event(&event).ok()?;
  Some((event, keys))
}

impl Machine {
  pub(super) fn apply_roster(&mut self, event: &Event) -> Result<bool, MessageError> {
    let Some((event, keys)) = roster(event) else {
      return Ok(false);
    };
    if event.pubkey.to_bytes() != self.owner.to_bytes() {
      return self
        .sessions
        .observe_peer_app_keys_event(event, UnixSeconds(unix_now()))
        .map_err(Into::into);
    }
    let devices = keys
      .get_all_devices()
      .into_iter()
      .map(|device| {
        ndr::AuthorizedDevice::new(
          DevicePubkey::from_bytes(device.identity_pubkey.to_bytes()),
          UnixSeconds(device.created_at),
        )
      })
      .collect();
    let updated = ndr::DeviceRoster::new(UnixSeconds(event.created_at.as_secs()), devices);
    if self
      .sessions
      .roster(self.owner)
      .is_some_and(|current| current.created_at >= updated.created_at)
    {
      return Ok(false);
    }
    self.sessions.replace_local_roster(updated);
    Ok(true)
  }

  fn prepare(
    &self,
    public: nostr::PublicKey,
    remove: bool,
    label: Option<&str>,
  ) -> PreparedRegistration {
    let previous = self.sessions.roster(self.owner).cloned();
    let devices = previous
      .iter()
      .flat_map(|roster| &roster.devices)
      .map(|device| {
        DeviceEntry::new(
          nostr::PublicKey::from_byte_array(device.device_pubkey.to_bytes()),
          device.created_at.get(),
        )
      })
      .collect();
    let mut keys = AppKeys::new(devices);
    let timestamp = previous
      .as_ref()
      .map_or(0, |roster| roster.created_at.get().saturating_add(1))
      .max(unix_now());
    if remove {
      keys.remove_device(&public);
    } else {
      keys.add_device(DeviceEntry::new(public, unix_now()));
    }
    let mut event = rumor(keys.get_event_at(
      nostr::PublicKey::from_byte_array(self.owner.to_bytes()),
      timestamp,
    ));
    let expected_id = std::mem::take(&mut event.id);
    PreparedRegistration {
      new_device_identity: public.to_hex(),
      device_label: label.map(str::to_owned),
      event,
      expected_id,
      previous,
    }
  }

  fn signed_invite(&self) -> Result<Event, MessageError> {
    self
      .sessions
      .snapshot()
      .local_invite
      .ok_or(MessageError::NotLoaded)
      .and_then(|invite| ndr::invite_unsigned_event(&invite).map_err(Into::into))
      .and_then(|event| {
        event
          .sign_with_keys(&self.device)
          .map_err(ndr::Error::from)
          .map_err(Into::into)
      })
      .map(signed_event)
  }

  fn rotate(mut self) -> Result<Self, MessageError> {
    self.local_invite().and_then(|prior| {
      ndr::Invite::create_new(self.device.public_key(), None, None)
        .map_err(Into::into)
        .map(|mut invite| {
          invite.created_at = UnixSeconds(
            invite
              .created_at
              .get()
              .max(prior.created_at.get().saturating_add(1)),
          );
          invite.inviter_owner_pubkey = Some(self.owner);
          self.sessions.replace_local_invite(invite);
          self
        })
    })
  }

  fn link_invite(mut self, root: &str) -> Result<(Self, String), MessageError> {
    ndr::Invite::create_new(self.device.public_key(), None, Some(1))
      .map_err(Into::into)
      .and_then(|mut invite| {
        invite.purpose = Some("link".into());
        invite.inviter_owner_pubkey = Some(self.owner);
        ndr::invite_url(&invite, root)
          .map(|url| {
            self.link = Some(invite);
            (self, url)
          })
          .map_err(Into::into)
      })
  }

  fn accept_link(&self, invite: &ndr::Invite) -> Result<(ndr::Session, Publication), MessageError> {
    if invite
      .inviter_owner_pubkey
      .is_some_and(|claim| claim != self.owner)
    {
      return Err(MessageError::SignerMismatch);
    }
    invite
      .accept_with_owner(
        self.device.public_key(),
        self.device.secret_key().to_secret_bytes(),
        None,
        Some(nostr::PublicKey::from_byte_array(self.owner.to_bytes())),
      )
      .map_err(MessageError::from)
      .and_then(|(session, response)| {
        ndr::invite_response_event(&response)
          .map(|event| (session, Publication::from_signed(event, None)))
          .map_err(Into::into)
      })
  }
}

impl NdrRuntime {
  pub(super) async fn refresh_roster(
    &self,
    machine: &mut Machine,
    pubkey: &str,
  ) -> Result<(), MessageError> {
    let fetch = self
      .0
      .transport()
      .nostr_fetch(roster_filter(vec![pubkey.to_owned()]));
    let events = tokio::time::timeout(self.0.0.options.app_keys_timeout, fetch)
      .await
      .map_err(|_| MessageError::Timeout)??;
    events
      .iter()
      .filter(|event| event.pubkey == pubkey)
      .try_for_each(|event| machine.apply_roster(event).map(drop))
  }

  // Session discovery is opportunistic. A relay outage must not prevent
  // persisting a send to a known session or waiting on a missing roster.
  async fn discover(&self, filter: Filter) -> Result<Vec<Event>, MessageError> {
    let deadline = self
      .0
      .0
      .options
      .app_keys_timeout
      .min(Duration::from_millis(50));
    match tokio::time::timeout(deadline, self.0.transport().nostr_fetch(filter)).await {
      Err(_) => Ok(Vec::new()),
      Ok(Err(
        error @ (MessageError::Relay
        | MessageError::RelayCause(_)
        | MessageError::Timeout
        | MessageError::NoRelays),
      )) => {
        self.0.report(NdrOperation::Subscribe, error);
        Ok(Vec::new())
      }
      Ok(result) => result,
    }
  }

  pub(super) async fn refresh_targets(
    &self,
    machine: &mut Machine,
    targets: &[OwnerPubkey],
  ) -> Result<(), MessageError> {
    let mut owners = BTreeSet::from_iter(targets.iter().copied());
    owners.insert(machine.owner);
    let authors: Vec<_> = owners.iter().map(|key| key.to_hex()).collect();
    self
      .discover(roster_filter(authors.clone()))
      .await?
      .iter()
      .filter(|event| authors.contains(&event.pubkey))
      .try_for_each(|event| machine.apply_roster(event).map(drop))?;
    if !machine.state().can_send_private_messages {
      self.commit(machine.clone()).await?;
      return Err(MessageError::SignerUnavailable);
    }
    let mut devices = vec![];
    for target in owners {
      if let Some(roster) = machine.sessions.roster(target) {
        for device in &roster.devices {
          if device.device_pubkey != machine.sessions.local_device_pubkey() {
            devices.push((target, device.device_pubkey));
          }
        }
      }
    }
    if devices.is_empty() {
      return machine.resolve_waiting();
    }
    let filter = invite_filter(devices.iter().map(|(_, device)| device.to_hex()).collect());
    self.discover(filter).await.and_then(|events| {
      events.into_iter().try_for_each(|event| {
        let Some((target, device)) = devices
          .iter()
          .find(|(_, device)| device.to_hex() == event.pubkey)
        else {
          return Ok(());
        };
        machine.bind_invite(*target, *device, &event).map(drop)
      })
    })?;
    // Advance older sends before preparing a new send with newly learned devices.
    machine.resolve_waiting()
  }

  pub(super) async fn publish_invite(&self, machine: &Machine) -> Result<(), MessageError> {
    self
      .0
      .transport()
      .nostr_publish(machine.signed_invite()?)
      .await
      .map(drop)
  }

  async fn publish_roster(
    &self,
    machine: &mut Machine,
    prepared: PreparedRegistration,
  ) -> Result<(), MessageError> {
    if prepared.previous.as_ref() != machine.sessions.roster(machine.owner)
      || get_event_hash(&prepared.event) != prepared.expected_id
      || prepared.event.pubkey != self.0.pubkey()
    {
      return Err(MessageError::InvalidData);
    }
    let unsigned = crate::factory::operations::strip_signature(&prepared.event);
    let signed = self.0.transport().nostr_publish(unsigned).await?;
    machine.apply_roster(&signed).map(drop)
  }

  pub async fn register_device_identity(
    &self,
    identity: &str,
    label: Option<&str>,
  ) -> Result<(), MessageError> {
    self.0.require_signer()?;
    let _transaction = self.0.0.transaction.lock().await;
    let mut machine = self.machine()?;
    self.refresh_roster(&mut machine, self.0.pubkey()).await?;
    let prepared = machine.prepare(key(identity)?, false, label);
    self.publish_roster(&mut machine, prepared).await?;
    self.commit(machine).await?;
    if label.is_some() {
      self.0.set_device_label(identity, label).await?;
    }
    Ok(())
  }
}

impl NdrMessagesClient {
  fn require_signer(&self) -> Result<(), MessageError> {
    self.active()?;
    self
      .signer()
      .map(drop)
      .ok_or(MessageError::SignerUnavailable)
  }

  pub async fn prepare_registration(
    &self,
    label: Option<&str>,
  ) -> Result<PreparedRegistration, MessageError> {
    self.require_signer()?;
    let _transaction = self.0.transaction.lock().await;
    let runtime = self.runtime();
    let mut machine = runtime.machine()?;
    runtime.refresh_roster(&mut machine, self.pubkey()).await?;
    Ok(machine.prepare(machine.device.public_key(), false, label))
  }

  pub async fn publish_registration(
    &self,
    prepared: PreparedRegistration,
    label: Option<&str>,
  ) -> Result<(), MessageError> {
    self.require_signer()?;
    let _transaction = self.0.transaction.lock().await;
    let runtime = self.runtime();
    let mut machine = runtime.machine()?;
    let identity = machine.sessions.local_device_pubkey().to_hex();
    if prepared.new_device_identity != identity {
      return Err(MessageError::InvalidData);
    }
    runtime.refresh_roster(&mut machine, self.pubkey()).await?;
    let label = label
      .map(str::to_owned)
      .or_else(|| prepared.device_label.clone());
    runtime.publish_roster(&mut machine, prepared).await?;
    runtime.commit(machine.clone()).await?;
    if label.is_some() {
      self.set_device_label(&identity, label.as_deref()).await?;
    }
    runtime.publish_invite(&machine).await
  }

  pub async fn revoke_device(&self, identity: &str) -> Result<(), MessageError> {
    self.require_signer()?;
    let _transaction = self.0.transaction.lock().await;
    let runtime = self.runtime();
    let mut machine = runtime.machine()?;
    runtime.refresh_roster(&mut machine, self.pubkey()).await?;
    let prepared = machine.prepare(key(identity)?, true, None);
    runtime.publish_roster(&mut machine, prepared).await?;
    runtime.commit(machine).await
  }

  pub async fn republish_invite(&self) -> Result<(), MessageError> {
    let _transaction = self.0.transaction.lock().await;
    let runtime = self.runtime();
    runtime.publish_invite(&runtime.machine()?).await
  }

  pub async fn rotate_invite(&self) -> Result<(), MessageError> {
    let _transaction = self.0.transaction.lock().await;
    let runtime = self.runtime();
    let machine = runtime.machine().and_then(Machine::rotate)?;
    runtime.commit(machine.clone()).await?;
    runtime.publish_invite(&machine).await
  }

  pub async fn create_link_invite(&self, root: Option<&str>) -> Result<String, MessageError> {
    let _transaction = self.0.transaction.lock().await;
    let runtime = self.runtime();
    let root = root.unwrap_or("https://chat.iris.to");
    let (machine, url) = runtime
      .machine()
      .and_then(|machine| machine.link_invite(root))?;
    runtime.commit(machine).await?;
    Ok(url)
  }

  pub async fn approve_link(&self, url: &str, label: Option<&str>) -> Result<String, MessageError> {
    self.require_signer()?;
    let invite = ndr::parse_invite_url(url)?;
    if invite.purpose.as_deref() != Some("link") {
      return Err(MessageError::Ndr("Not a device link invite".into()));
    }
    let _transaction = self.0.transaction.lock().await;
    let runtime = self.runtime();
    let mut machine = runtime.sending()?;
    let (session, response) = machine.accept_link(&invite)?;
    let device = nostr::PublicKey::from_byte_array(invite.inviter_device_pubkey.to_bytes());
    let identity = device.to_hex();
    runtime.refresh_roster(&mut machine, self.pubkey()).await?;
    let prepared = machine.prepare(device, false, label);
    runtime.publish_roster(&mut machine, prepared).await?;
    machine.sessions.import_session_state(
      machine.owner,
      invite.inviter_device_pubkey,
      session.state,
      UnixSeconds(unix_now()),
    );
    machine.pending.push(response);
    runtime.enqueue(machine).await?;
    if label.is_some() {
      self.set_device_label(&identity, label).await?;
    }
    Ok(identity)
  }
}
