use super::runtime::{parse_roster, roster_filter};
use super::{
  NdrDeliveryState, NdrMessage, NdrMessagesClient, NdrOperation, NdrSendRequest, StoredNdrReaction,
};
use crate::Event;
use crate::common::helpers::FileMetadataFields;
use crate::extra::messages::{
  ConversationDraftState, MessageBlob, MessageDraft, MessageError, UploadEncryptedFileOptions,
};
use crate::factory::EventTemplate;
use crate::rx::{self, BehaviorSubject, ObservableExt, Observer, Rx, Termination};
use nostr_double_ratchet::{self as ndr, DeviceEntry};
use parking_lot::Mutex;
use std::sync::{
  Arc, OnceLock,
  atomic::{AtomicUsize, Ordering},
};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::Instant;

pub(super) fn millis() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .unwrap_or_default()
    .as_millis() as u64
}

pub fn typing_until(deadline: Rx<Option<u64>>) -> Rx<bool> {
  rx::switch_map(
    deadline.distinct_until_changed().into_cloneable_boxed(),
    |deadline| {
      let remaining = deadline.unwrap_or_default().saturating_sub(millis());
      if remaining == 0 {
        return rx::of(false);
      }
      rx::cold(move || {
        futures_util::stream::once(async move {
          tokio::time::sleep(Duration::from_millis(remaining)).await;
          false
        })
      })
      .start_with([true])
      .into_cloneable_boxed()
    },
  )
  .distinct_until_changed()
  .into_cloneable_boxed()
}

pub(super) struct ConversationState {
  pub id: String,
  pub drafts: ConversationDraftState,
  pub messages: Rx<Vec<NdrMessage>>,
  pub sending: BehaviorSubject<bool>,
  active: AtomicUsize,
  last_typing: Mutex<Option<Instant>>,
  peer_devices: OnceLock<Rx<Option<Vec<DeviceEntry>>>>,
  pub group: OnceLock<Rx<Option<super::NdrGroupRecord>>>,
}

impl ConversationState {
  pub fn new(client: &NdrMessagesClient, id: &str) -> Self {
    let history = client.history().clone();
    let conversation = id.to_owned();
    let source = history
      .changes()
      .map(move |_| history.messages(&conversation))
      .into_cloneable_boxed();
    Self {
      id: id.into(),
      drafts: ConversationDraftState::new(
        format!("draft:{id}"),
        Some(client.draft_storage()),
        client.draft_file_storage(),
      ),
      messages: rx::share_replay(source, 1, true),
      sending: BehaviorSubject::shared(false),
      active: AtomicUsize::new(0),
      last_typing: Mutex::default(),
      peer_devices: OnceLock::new(),
      group: OnceLock::new(),
    }
  }

  pub fn track(&self) -> Sending<'_> {
    if self.active.fetch_add(1, Ordering::AcqRel) == 0 {
      let _ = self.sending.clone().on_next(true);
    }
    Sending(self)
  }

  pub async fn sent(
    &self,
    client: &NdrMessagesClient,
    inner: &Event,
  ) -> Result<NdrMessage, MessageError> {
    client.store_sent(&self.id, inner).await?;
    client
      .history()
      .messages(&self.id)
      .into_iter()
      .find(|msg| msg.id == inner.id)
      .ok_or(MessageError::NotLoaded)
  }

  pub async fn reaction(
    &self,
    client: &NdrMessagesClient,
    target: &str,
    inner: Event,
  ) -> Result<(), MessageError> {
    client
      .history()
      .add_reaction(
        &self.id,
        StoredNdrReaction {
          id: inner.id,
          target: target.into(),
          content: inner.content,
          sender: client.pubkey().into(),
        },
      )
      .await
  }

  pub fn dispose(&self) {
    self.drafts.dispose();
    self.sending.clone().on_termination(Termination::Completed);
  }
}

pub(super) struct Sending<'a>(&'a ConversationState);
impl Drop for Sending<'_> {
  fn drop(&mut self) {
    if self.0.active.fetch_sub(1, Ordering::AcqRel) == 1 {
      let _ = self.0.sending.clone().on_next(false);
    }
  }
}

pub(super) fn reaction(target: &str, content: &str) -> EventTemplate {
  EventTemplate {
    kind: ndr::REACTION_KIND.into(),
    tags: vec![vec!["e".into(), target.into()]],
    content: content.into(),
    ..Default::default()
  }
}

macro_rules! common_conversation {
  () => {
    pub fn id(&self) -> &str {
      &self.state.id
    }
    pub fn client(&self) -> &NdrMessagesClient {
      &self.client
    }
    pub fn messages(&self) -> Rx<Vec<NdrMessage>> {
      self.state.messages.clone()
    }
    pub fn last_message(&self) -> Rx<Option<NdrMessage>> {
      self
        .messages()
        .map(|messages| messages.into_iter().next())
        .distinct_until_changed()
        .into_cloneable_boxed()
    }
    pub fn sending(&self) -> Rx<bool> {
      self.state.sending.clone().into_cloneable_boxed()
    }
    pub fn draft(&self) -> Rx<Option<Arc<MessageDraft>>, MessageError> {
      self.state.drafts.draft()
    }
    pub async fn set_draft(&self, draft: MessageDraft) -> Result<(), MessageError> {
      self.state.drafts.set(draft).await
    }
    pub async fn send_draft(
      &self,
      attachments: Vec<FileMetadataFields>,
    ) -> Result<(), MessageError> {
      let draft = self.state.drafts.load().await?;
      self
        .send(NdrSendRequest {
          content: draft
            .as_ref()
            .map(|current| current.content.clone())
            .unwrap_or_default(),
          reply_to: draft.as_ref().and_then(|current| current.reply_to.clone()),
          attachments,
          ..Default::default()
        })
        .await?;
      if let Some(snapshot) = draft {
        self.state.drafts.clear_if_current(&snapshot).await?;
      }
      Ok(())
    }
    pub async fn upload_file(
      &self,
      file: &MessageBlob,
      options: UploadEncryptedFileOptions,
    ) -> Result<FileMetadataFields, MessageError> {
      self.client.upload_file(file, options).await
    }
    pub fn dispose(&self) {
      self.state.dispose()
    }
  };
}
pub(super) use common_conversation;

#[derive(Clone)]
pub struct NdrConversation {
  client: NdrMessagesClient,
  state: Arc<ConversationState>,
}

impl NdrConversation {
  pub fn new(client: NdrMessagesClient, peer: &str) -> Self {
    Self {
      state: client.chat_state(false, peer),
      client,
    }
  }

  common_conversation!();

  pub fn peer(&self) -> &str {
    self.id()
  }

  pub fn typing(&self) -> Rx<bool> {
    let peer = self.peer().to_owned();
    typing_until(
      self
        .client
        .typing_deadlines()
        .map(move |map| map.get(&peer).copied())
        .into_cloneable_boxed(),
    )
  }

  pub fn ttl(&self) -> Rx<Option<u64>> {
    let history = self.client.history().clone();
    let peer = self.peer().to_owned();
    history
      .changes()
      .map(move |_| history.ttl(&peer))
      .distinct_until_changed()
      .into_cloneable_boxed()
  }

  pub fn peer_devices(&self) -> Rx<Option<Vec<DeviceEntry>>> {
    self.state.peer_devices.get_or_init(|| {
      let transport = self.client.transport().clone();
      let peer = self.peer().to_owned();
      let updates = rx::cold(move || {
        let transport = transport.clone();
        let peer = peer.clone();
        async_stream::stream! {
          yield None;
          let (sender, mut receiver) = tokio::sync::watch::channel(None);
          let subscription = transport.nostr_subscribe(roster_filter(vec![peer.clone()]), move |event| {
            if event.pubkey == peer && let Some((_, keys)) = parse_roster(&event) {
              sender.send_if_modified(|previous: &mut Option<(u64, Vec<DeviceEntry>)>| {
                if previous.as_ref().is_some_and(|(time, _)| *time >= event.created_at) {
                  return false;
                }
                *previous = Some((event.created_at, keys.get_all_devices()));
                true
              });
            }
          });
          let Ok(_subscription) = subscription else { return };
          while receiver.changed().await.is_ok() {
            let latest = receiver.borrow_and_update().clone();
            yield latest.map(|(_, devices)| devices);
          }
        }
      });
      rx::share_replay(updates, 1, true)
    }).clone()
  }

  pub fn can_send(&self) -> Rx<bool> {
    self
      .client
      .state()
      .combine_latest(self.peer_devices())
      .map(|(state, devices)| {
        state.can_send_private_messages && devices.is_some_and(|list| !list.is_empty())
      })
      .distinct_until_changed()
      .into_cloneable_boxed()
  }

  pub async fn load_draft(&self) -> Result<Option<Arc<MessageDraft>>, MessageError> {
    self.state.drafts.load().await
  }
  pub async fn clear_draft(&self) -> Result<(), MessageError> {
    self.state.drafts.clear().await
  }

  pub async fn send(&self, request: NdrSendRequest) -> Result<NdrMessage, MessageError> {
    let draft = request.build(&self.client.emojis())?;
    let _sending = self.state.track();
    let inner = self
      .client
      .runtime()
      .send_message(self.peer(), draft)
      .await?;
    self.state.sent(&self.client, &inner).await
  }

  pub async fn react(&self, id: &str, content: &str) -> Result<(), MessageError> {
    let inner = self
      .client
      .runtime()
      .send_message(self.peer(), reaction(id, content))
      .await?;
    self.state.reaction(&self.client, id, inner).await
  }

  pub async fn mark_seen(&self) -> Result<(), MessageError> {
    let history = self.client.history();
    let last_read = history.last_read(self.id());
    let unseen: Vec<_> = history
      .messages(self.id())
      .into_iter()
      .filter(|message| {
        message.delivery == NdrDeliveryState::Received && message.created_at > last_read
      })
      .collect();
    if let Some(latest) = unseen.first() {
      history.mark_read(self.id(), latest.created_at).await?;
      let ids = unseen
        .into_iter()
        .map(|message| message.id)
        .collect::<Vec<_>>();
      self
        .client
        .runtime()
        .send_receipt(self.peer(), "seen", &ids)
        .await?;
    }
    Ok(())
  }

  pub fn send_typing(&self) {
    let mut last = self.state.last_typing.lock();
    if last.is_some_and(|time| time.elapsed() < Duration::from_secs(3)) {
      return;
    }
    *last = Some(Instant::now());
    let conversation = self.clone();
    tokio::spawn(async move {
      let draft = EventTemplate {
        kind: ndr::TYPING_KIND.into(),
        content: "typing".into(),
        ..Default::default()
      };
      if let Err(error) = conversation
        .client
        .runtime()
        .send_message(conversation.peer(), draft)
        .await
      {
        conversation.client.report(NdrOperation::Publish, error);
      }
    });
  }

  pub async fn set_ttl(&self, ttl: Option<u64>) -> Result<(), MessageError> {
    let content =
      serde_json::json!({"type":"chat-settings","v":1,"messageTtlSeconds":ttl}).to_string();
    let draft = EventTemplate {
      kind: ndr::CHAT_SETTINGS_KIND.into(),
      content,
      ..Default::default()
    };
    self
      .client
      .runtime()
      .send_message(self.peer(), draft)
      .await?;
    self.client.history().set_ttl(self.peer(), ttl).await
  }

  pub async fn delete(&self) -> Result<(), MessageError> {
    self.client.runtime().delete_chat(self.peer()).await?;
    self.client.history().clear_conversation(self.id()).await?;
    self.clear_draft().await
  }
}
