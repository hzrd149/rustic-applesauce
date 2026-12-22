use super::super::{
  ConversationDraftState, MessageBlob, MessageDraft, MessageError, MessageOperationOptions,
  UploadEncryptedFileOptions,
};
use super::{PreparedWrappedMessage, WrappedMessageSendRequest, WrappedMessagesClient};
use crate::common::helpers::{
  ConversationParticipants, FileMetadataFields, create_conversation_identifier,
  get_conversation_identifier_from_message, get_conversation_participants,
  get_wrapped_message_parent, is_wrapped_message,
};
use crate::rx::{self, ObservableExt, Rx};
use crate::store::EventStore;
use crate::{Event, Filter};
use std::sync::Arc;

pub type WrappedConversationSendRequest = WrappedMessageSendRequest;

#[derive(Clone)]
pub struct WrappedConversation {
  client: WrappedMessagesClient,
  drafts: ConversationDraftState,
  pub id: String,
  pub participants: Vec<String>,
  pub filter: Filter,
}
impl WrappedConversation {
  pub fn new(
    client: WrappedMessagesClient,
    participants: &(impl ConversationParticipants + ?Sized),
    drafts: ConversationDraftState,
  ) -> Result<Self, MessageError> {
    let id = identifier(
      client.pubkey(),
      get_conversation_participants(participants)?,
    );
    Ok(Self::from_id(client, id, drafts))
  }
  fn from_id(client: WrappedMessagesClient, id: String, drafts: ConversationDraftState) -> Self {
    let participants = id.split(':').map(str::to_owned).collect::<Vec<_>>();
    let mut filter = Filter {
      kinds: Some(vec![14, 15]),
      authors: Some(participants.clone()),
      ..Default::default()
    };
    if participants.len() > 1 {
      filter.tags.insert("#p".into(), participants.clone());
    }
    Self {
      client,
      drafts,
      id,
      participants,
      filter,
    }
  }
  pub fn client(&self) -> &WrappedMessagesClient {
    &self.client
  }
  pub fn rumor_store(&self) -> &EventStore {
    self.client.rumor_store()
  }
  pub fn draft(&self) -> Rx<Option<Arc<MessageDraft>>, MessageError> {
    self.drafts.draft()
  }
  pub async fn load_draft(&self) -> Result<Option<Arc<MessageDraft>>, MessageError> {
    self.drafts.load().await
  }
  pub async fn set_draft(&self, draft: MessageDraft) -> Result<(), MessageError> {
    self.drafts.set(draft).await
  }
  pub async fn clear_draft(&self) -> Result<(), MessageError> {
    self.drafts.clear().await
  }
  pub fn matches(&self, message: &Event) -> bool {
    is_wrapped_message(message)
      && get_conversation_identifier_from_message(message).is_ok_and(|id| id == self.id)
  }
  fn scoped(&self, mut filter: Filter) -> Filter {
    filter.kinds = filter.kinds.or_else(|| self.filter.kinds.clone());
    filter.authors = filter.authors.or_else(|| self.filter.authors.clone());
    for (key, values) in &self.filter.tags {
      filter
        .tags
        .entry(key.clone())
        .or_insert_with(|| values.clone());
    }
    filter
  }
  pub fn timeline(&self, filter: Filter) -> Rx<Vec<Event>> {
    let this = self.clone();
    let source = self
      .rumor_store()
      .timeline(&[self.scoped(filter)])
      .map(move |mut events| {
        events.retain(|event| this.matches(event));
        events
      })
      .into_cloneable_boxed();
    rx::share_replay(source, 1, true)
  }
  pub fn replies(&self, id: &str, mut filter: Filter) -> Rx<Vec<Event>> {
    let id = id.to_owned();
    filter.tags.insert("#e".into(), vec![id.clone()]);
    self
      .timeline(filter)
      .map(move |mut events| {
        events.retain(|e| get_wrapped_message_parent(e) == Some(id.as_str()));
        events
      })
      .into_cloneable_boxed()
  }
  pub async fn get_messages(
    &self,
    filter: Filter,
    options: MessageOperationOptions,
  ) -> Result<Vec<Event>, MessageError> {
    if options.signal.is_cancelled() {
      return Err(MessageError::Cancelled);
    }
    let mut messages = self
      .client
      .receiver()
      .get_rumors(&[self.scoped(filter)])
      .await?;
    if options.signal.is_cancelled() {
      return Err(MessageError::Cancelled);
    }
    messages.retain(|event| self.matches(event));
    Ok(messages)
  }
  pub async fn prepare_send(
    &self,
    mut request: WrappedConversationSendRequest,
    options: MessageOperationOptions,
  ) -> Result<PreparedWrappedMessage, MessageError> {
    request.recipients = self.participants.clone();
    self
      .client
      .prepare_send_with_options(request, options)
      .await
  }
  pub async fn send(
    &self,
    request: WrappedConversationSendRequest,
    options: MessageOperationOptions,
  ) -> Result<Event, MessageError> {
    self
      .prepare_send(request, options.clone())
      .await?
      .publish_with_options(options)
      .await
  }
  pub async fn reply(
    &self,
    parent: &Event,
    mut request: WrappedConversationSendRequest,
    options: MessageOperationOptions,
  ) -> Result<Event, MessageError> {
    if !self.matches(parent) {
      return Err(MessageError::InvalidMessage);
    }
    request.reply_to = Some(parent.id.clone());
    self.send(request, options).await
  }
  pub async fn upload_file(
    &self,
    file: &MessageBlob,
    options: UploadEncryptedFileOptions,
  ) -> Result<FileMetadataFields, MessageError> {
    self.client.upload_file(file, options).await
  }
}

fn identifier(owner: &str, mut participants: Vec<String>) -> String {
  participants.push(owner.to_owned());
  create_conversation_identifier(&participants)
}

impl WrappedMessagesClient {
  pub fn conversation(
    &self,
    participants: &(impl ConversationParticipants + ?Sized),
  ) -> Result<WrappedConversation, MessageError> {
    self.context()?;
    let id = identifier(self.pubkey(), get_conversation_participants(participants)?);
    let drafts = self
      .0
      .drafts
      .lock()
      .entry(id.clone())
      .or_insert_with(|| {
        ConversationDraftState::new(
          format!("draft:{id}"),
          self.0.options.draft_storage.clone(),
          self.0.options.draft_file_storage.clone(),
        )
      })
      .clone();
    Ok(WrappedConversation::from_id(self.clone(), id, drafts))
  }
  pub async fn reply(
    &self,
    parent: &Event,
    content: String,
    mut options: WrappedMessageSendRequest,
  ) -> Result<Event, MessageError> {
    options.recipients = get_conversation_participants(parent)?;
    options.reply_to = Some(parent.id.clone());
    options.content = content;
    self.send(options).await
  }
}
