use super::conversation::{ConversationState, common_conversation, reaction};
use super::runtime::RosterChange;
use super::{
  NdrGroupRecord, NdrMessage, NdrMessagesClient, NdrSendRequest, get_ndr_group_conversation_id,
};
use crate::common::helpers::FileMetadataFields;
use crate::extra::messages::{MessageBlob, MessageDraft, MessageError, UploadEncryptedFileOptions};
use crate::rx::{ObservableExt, Rx};
use std::sync::Arc;

#[derive(Clone)]
pub struct NdrGroupConversation {
  client: NdrMessagesClient,
  state: Arc<ConversationState>,
  group_id: String,
}

impl NdrGroupConversation {
  pub fn new(client: NdrMessagesClient, id: &str) -> Self {
    let state = client.chat_state(true, &get_ndr_group_conversation_id(id));
    Self {
      client,
      state,
      group_id: id.into(),
    }
  }

  common_conversation!();

  pub fn group_id(&self) -> &str {
    &self.group_id
  }

  pub fn group(&self) -> Rx<Option<NdrGroupRecord>> {
    self
      .state
      .group
      .get_or_init(|| {
        let history = self.client.history().clone();
        let id = self.group_id.clone();
        let source = history
          .changes()
          .map(move |_| history.group(&id))
          .distinct_until_changed()
          .into_cloneable_boxed();
        crate::rx::share_replay(source, 1, true)
      })
      .clone()
  }

  pub fn pending(&self) -> Rx<bool> {
    self
      .group()
      .map(|record| record.is_some_and(|group| group.data.accepted == Some(false)))
      .distinct_until_changed()
      .into_cloneable_boxed()
  }

  pub fn is_admin(&self, record: &NdrGroupRecord) -> bool {
    record
      .data
      .admins
      .iter()
      .any(|key| key == self.client.pubkey())
  }

  pub fn admin(&self) -> Rx<bool> {
    let group = self.clone();
    self
      .group()
      .map(move |record| record.is_some_and(|value| group.is_admin(&value)))
      .distinct_until_changed()
      .into_cloneable_boxed()
  }

  pub fn can_send(&self) -> Rx<bool> {
    self
      .client
      .state()
      .combine_latest(self.group())
      .map(|(state, record)| {
        state.can_send_private_messages
          && record.is_some_and(|group| !group.removed && group.data.accepted != Some(false))
      })
      .distinct_until_changed()
      .into_cloneable_boxed()
  }

  fn record(&self) -> Result<NdrGroupRecord, MessageError> {
    self
      .client
      .history()
      .group(&self.group_id)
      .filter(|record| !record.removed)
      .ok_or_else(|| MessageError::Ndr("Not a member of this group".into()))
  }

  pub async fn send(&self, request: NdrSendRequest) -> Result<NdrMessage, MessageError> {
    let draft = request.build(&self.client.emojis())?;
    self.record()?;
    let _sending = self.state.track();
    let inner = self
      .client
      .runtime()
      .send_group_event(&self.group_id, draft)
      .await?;
    self.state.sent(&self.client, &inner).await
  }

  pub async fn react(&self, id: &str, content: &str) -> Result<(), MessageError> {
    self.record()?;
    let inner = self
      .client
      .runtime()
      .send_group_event(&self.group_id, reaction(id, content))
      .await?;
    self.state.reaction(&self.client, id, inner).await
  }

  pub async fn mark_seen(&self) -> Result<(), MessageError> {
    let history = self.client.history();
    if let Some(latest) = history.messages(self.id()).first() {
      history.mark_read(self.id(), latest.created_at).await?;
    }
    Ok(())
  }

  pub async fn accept(&self) -> Result<(), MessageError> {
    let _transaction = self.client.0.transaction.lock().await;
    let mut group = self.record()?;
    group.data.accepted = Some(true);
    self.client.history().put_group(group).await
  }

  pub async fn leave(&self) -> Result<(), MessageError> {
    self.client.runtime().remove_group(&self.group_id).await?;
    self.client.history().remove_group(&self.group_id).await?;
    self.state.drafts.clear().await
  }

  async fn change(&self, change: RosterChange<'_>) -> Result<(), MessageError> {
    self.record()?;
    let _sending = self.state.track();
    self
      .client
      .runtime()
      .update_roster(&self.group_id, change)
      .await
  }

  pub async fn add_member(&self, member: &str) -> Result<(), MessageError> {
    self.change(RosterChange::Add(member)).await
  }

  pub async fn remove_member(&self, member: &str) -> Result<(), MessageError> {
    self.change(RosterChange::Remove(member)).await
  }

  pub async fn rename(&self, name: &str) -> Result<(), MessageError> {
    self.change(RosterChange::Rename(name)).await
  }
}
