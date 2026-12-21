use super::wire::{build_rumor, encode_rumor, group_record, owner};
use super::{Machine, NdrMessagesClient, NdrRuntime};
use crate::Event;
use crate::extra::messages::{MessageError, ndr::NdrGroupConversation};
use crate::factory::EventTemplate;
use crate::helpers::unix_now;
use nostr_double_ratchet::{self as ndr, ProtocolContext, UnixSeconds};
use rand::rngs::OsRng;
use std::collections::BTreeSet;

pub(in crate::extra::messages::ndr) enum RosterChange<'a> {
  Rename(&'a str),
  Add(&'a str),
  Remove(&'a str),
}

impl NdrMessagesClient {
  pub async fn create_group(
    &self,
    name: &str,
    members: &[String],
  ) -> Result<NdrGroupConversation, MessageError> {
    let _transaction = self.0.transaction.lock().await;
    let runtime = self.runtime();
    let mut machine = runtime.sending()?;
    let members = members
      .iter()
      .filter(|member| member.as_str() != self.pubkey())
      .map(|member| owner(member))
      .collect::<Result<BTreeSet<_>, _>>()?;
    let members = members.into_iter().collect::<Vec<_>>();
    runtime.refresh_targets(&mut machine, &members).await?;
    let created = machine.groups.create_group_with_protocol(
      &mut machine.sessions,
      &mut ProtocolContext::new(UnixSeconds(unix_now()), &mut OsRng),
      name.into(),
      members,
      ndr::GroupProtocol::sender_key_v1(),
    );
    let id = runtime
      .save_group(machine, created.map(|created| created.prepared))
      .await?;
    Ok(self.group(&id))
  }
}

impl Machine {
  fn prepare_group_message(
    &mut self,
    group: &ndr::GroupSnapshot,
    draft: EventTemplate,
    private_delivery: bool,
  ) -> Result<Event, MessageError> {
    let (inner, payload) =
      build_rumor(self.device.public_key(), None, draft, None).and_then(encode_rumor)?;
    self
      .groups
      .send_message(
        &mut self.sessions,
        &mut ProtocolContext::new(UnixSeconds(unix_now()), &mut OsRng),
        &group.group_id,
        payload,
      )
      .map_err(Into::into)
      .and_then(|mut prepared| {
        let private = if private_delivery {
          std::mem::take(&mut prepared.remote.sender_key_messages)
        } else {
          Vec::new()
        };
        self.queue_group(prepared, Some(&inner.id)).and_then(|()| {
          private
            .iter()
            .try_for_each(|envelope| self.queue_private(group, envelope, &inner.id))
        })
      })
      .map(|()| inner)
  }

  fn without_group(mut self, id: &str) -> Result<Self, MessageError> {
    let mut snapshot = self.groups.snapshot();
    self.discard_group(id);
    self.deferred.retain(|row| row.message.group_id != id);
    snapshot.groups.retain(|group| group.group_id != id);
    snapshot.sender_keys.retain(|key| key.group_id != id);
    ndr::GroupManager::from_snapshot(snapshot)
      .map(|groups| Self { groups, ..self })
      .map_err(Into::into)
  }
}

impl NdrRuntime {
  async fn save_group(
    &self,
    mut machine: Machine,
    change: ndr::Result<ndr::GroupPreparedSend>,
  ) -> Result<String, MessageError> {
    let snapshot = change.map_err(MessageError::from).and_then(|prepared| {
      let snapshot = machine.groups.group(&prepared.group_id);
      machine
        .queue_group(prepared, None)
        .and_then(|()| snapshot.ok_or(MessageError::NotLoaded))
    })?;
    let id = snapshot.group_id.clone();
    let previous = self.0.history().group(&id);
    let next = group_record(snapshot, self.0.pubkey(), previous);
    self.enqueue(machine).await?;
    self.0.history().put_group(next).await.map(|()| id)
  }

  pub(in crate::extra::messages::ndr) async fn update_roster(
    &self,
    id: &str,
    change: RosterChange<'_>,
  ) -> Result<(), MessageError> {
    let _transaction = self.0.0.transaction.lock().await;
    let mut machine = self.sending()?;
    let current = machine.groups.group(id).ok_or(MessageError::NotLoaded)?;
    if !current.admins.contains(&machine.owner) {
      return Err(MessageError::Ndr(
        "Only group admins can change the roster".into(),
      ));
    }
    let mut targets = current.members;
    let members = match change {
      RosterChange::Add(member) | RosterChange::Remove(member) => vec![owner(member)?],
      RosterChange::Rename(_) => Vec::new(),
    };
    if matches!(change, RosterChange::Add(_)) {
      targets.extend_from_slice(&members);
    }
    self.refresh_targets(&mut machine, &targets).await?;
    let mut rng = OsRng;
    let mut context = ProtocolContext::new(UnixSeconds(unix_now()), &mut rng);
    let prepared = match change {
      RosterChange::Rename(name) => {
        machine
          .groups
          .update_name(&mut machine.sessions, &mut context, id, name.trim().into())
      }
      RosterChange::Add(_) => {
        machine
          .groups
          .add_members(&mut machine.sessions, &mut context, id, members)
      }
      // GroupManager includes removed members in the final roster update and
      // distributes a rotated sender key only to the remaining members.
      RosterChange::Remove(_) => {
        machine
          .groups
          .remove_members(&mut machine.sessions, &mut context, id, members)
      }
    };
    self.save_group(machine, prepared).await.map(drop)
  }

  pub async fn send_group_event(
    &self,
    id: &str,
    mut draft: EventTemplate,
  ) -> Result<Event, MessageError> {
    let _transaction = self.0.0.transaction.lock().await;
    let mut machine = self.sending()?;
    let group = machine.groups.group(id).ok_or(MessageError::NotLoaded)?;
    self.refresh_targets(&mut machine, &group.members).await?;
    draft.tags.push(vec!["l".into(), id.into()]);
    draft
      .tags
      .push(vec!["revision".into(), group.revision.to_string()]);
    let inner =
      machine.prepare_group_message(&group, draft, self.0.0.options.private_group_delivery)?;
    self.enqueue(machine).await?;
    Ok(inner)
  }

  pub async fn remove_group(&self, id: &str) -> Result<(), MessageError> {
    let _transaction = self.0.0.transaction.lock().await;
    let machine = self
      .machine()
      .and_then(|machine| machine.without_group(id))?;
    self.commit(machine).await
  }
}
