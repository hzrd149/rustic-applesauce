use super::super::{
  ConversationDraftState, MessageActivity, MessageClientError, MessageClientOperation,
  MessageDraft, MessageError, MessageLifecycle, MessageOperationOptions, RecipientSupport,
  bounded_work, until_cancelled, with_fallback,
};
use super::client::LegacyAccount;
use super::{
  LegacyConversationReceiver, LegacyConversationReceiverOptions, LegacyMessagesClient,
  LegacyReceiverOperation, LegacyReplyOptions, advertised, direct_message_relays,
};
use crate::Event;
use crate::common::factories::LegacyMessageFactory;
use crate::common::helpers::{create_conversation_identifier, get_legacy_message_correspondent};
use crate::factory::Emoji;
use crate::helpers::{
  CachedEvent, get_inboxes, get_outboxes, merge_relay_sets, normalize_relay_url,
  save_encrypted_content, set_encrypted_content_cache, unix_now,
};
use crate::rx::{self, BehaviorSubject, ObservableExt, Observer, Rx, Subject, Termination};
use indexmap::IndexMap;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::ops::Deref;
use std::sync::Arc;
use tokio::sync::{Mutex as Queue, watch};
use tokio_util::sync::CancellationToken;

type AdvertisedRelays = Rx<Option<Vec<String>>>;

#[derive(Clone, Debug, Default)]
pub struct LegacyMessageSendRequest {
  pub recipient: String,
  pub content: String,
  pub emojis: Vec<Emoji>,
  pub reply_to: Option<String>,
  pub expiration: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LegacyMessageAvailability {
  pub recipient: String,
  pub support: RecipientSupport,
  pub relays: Vec<String>,
  pub can_send: bool,
  pub has_fallback: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LegacyPublicationState {
  Prepared,
  Publishing,
  Accepted,
  Discarded,
  Failed(MessageError),
}

#[derive(Clone)]
pub struct PreparedLegacyMessage {
  pub message: Event,
  conversation: LegacyConversation,
  delivery: Arc<Delivery>,
  generation: CancellationToken,
}
impl PreparedLegacyMessage {
  pub fn state(&self) -> Rx<LegacyPublicationState, MessageError> {
    self.conversation.publication_state(self)
  }
  pub async fn publish(&self) -> Result<Event, MessageError> {
    self.publish_with_options(Default::default()).await
  }
  pub async fn publish_with_options(
    &self,
    options: MessageOperationOptions,
  ) -> Result<Event, MessageError> {
    self.conversation.publish(self, options).await
  }
}

#[derive(Clone)]
pub enum LegacyPublicationReference {
  EventId(String),
  Handle(PreparedLegacyMessage),
}
impl From<&PreparedLegacyMessage> for LegacyPublicationReference {
  fn from(value: &PreparedLegacyMessage) -> Self {
    Self::Handle(value.clone())
  }
}
impl From<&str> for LegacyPublicationReference {
  fn from(value: &str) -> Self {
    Self::EventId(value.to_owned())
  }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StoredLegacyPublication {
  event: Event,
  relays: Vec<String>,
  prepared_at: u64,
}
#[derive(Deserialize)]
struct StoredPublications {
  version: u32,
  messages: Vec<StoredLegacyPublication>,
}

struct Delivery {
  record: StoredLegacyPublication,
  state: BehaviorSubject<LegacyPublicationState>,
  gate: Mutex<bool>,
  durable: Mutex<bool>,
}
impl Delivery {
  fn new(record: StoredLegacyPublication) -> Arc<Self> {
    Arc::new(Self {
      record,
      state: BehaviorSubject::shared(LegacyPublicationState::Prepared),
      gate: Mutex::new(false),
      durable: Mutex::new(true),
    })
  }
  fn current(&self) -> LegacyPublicationState {
    self.state.value()
  }
  fn transition(&self, state: LegacyPublicationState) {
    let _ = self.state.clone().on_next(state);
  }
  fn pending(&self) -> bool {
    !matches!(
      self.current(),
      LegacyPublicationState::Accepted | LegacyPublicationState::Discarded
    )
  }
  fn reserve(self: &Arc<Self>) -> Result<Reservation, MessageError> {
    let mut busy = self.gate.lock();
    if *busy {
      return Err(MessageError::Busy);
    }
    *busy = true;
    Ok(Reservation {
      delivery: self.clone(),
      previous: self.current(),
    })
  }
}
struct Reservation {
  delivery: Arc<Delivery>,
  previous: LegacyPublicationState,
}
impl Drop for Reservation {
  fn drop(&mut self) {
    // Dropping the publish future is cancellation, including when a task is aborted.
    if self.delivery.current() == LegacyPublicationState::Publishing {
      self.delivery.transition(self.previous.clone());
    }
    *self.delivery.gate.lock() = false;
  }
}

struct Conversation {
  account: Arc<LegacyAccount>,
  client: std::sync::Weak<super::client::Client>,
  receiver: LegacyConversationReceiver,
  id: String,
  drafts: ConversationDraftState,
  lifecycle: BehaviorSubject<MessageLifecycle>,
  errors: Subject<MessageClientError>,
  sending: MessageActivity,
  // Persistence is serialized. Looking up an existing delivery must stay
  // synchronous even when a write in the same conversation is blocked.
  queue: Queue<bool>,
  entries: Mutex<IndexMap<String, Arc<Delivery>>>,
  pending: watch::Sender<Vec<Arc<Delivery>>>,
  closed: CancellationToken,
  generation: Mutex<CancellationToken>,
  fallback: Rx<Vec<String>>,
}
#[derive(Clone)]
pub struct LegacyConversation(Arc<Conversation>);
impl Deref for LegacyConversation {
  type Target = LegacyConversationReceiver;
  fn deref(&self) -> &Self::Target {
    &self.0.receiver
  }
}
impl LegacyConversation {
  pub fn new(client: &LegacyMessagesClient, correspondent: &str) -> Result<Self, MessageError> {
    let account = client.account();
    let options = &account.options;
    let id = create_conversation_identifier(&[options.pubkey.clone(), correspondent.to_owned()]);
    let drafts =
      ConversationDraftState::new(format!("draft:{id}"), options.draft_storage.clone(), None);
    let mut inbox = options.inbox.clone();
    inbox.decryptor = Some(account.receiver.decryptor().clone());
    inbox.auth_options = account.receiver.auth_options();
    inbox.auto_unlock = account.receiver.auto_unlock_enabled();
    let receiver = LegacyConversationReceiver::new(LegacyConversationReceiverOptions {
      correspondent: correspondent.to_owned(),
      inbox,
    })?;
    let fallback = with_fallback(
      options.fallback().map(Some).into_cloneable_boxed(),
      vec![],
      options.timeout,
    );
    Ok(Self(Arc::new(Conversation {
      account,
      client: Arc::downgrade(&client.0),
      receiver,
      id,
      drafts,
      lifecycle: BehaviorSubject::shared(MessageLifecycle::Idle),
      errors: Subject::shared(),
      sending: MessageActivity::new(),
      queue: Queue::default(),
      entries: Mutex::default(),
      pending: watch::channel(vec![]).0,
      closed: CancellationToken::new(),
      generation: Mutex::default(),
      fallback: rx::share_replay(fallback, 1, true),
    })))
  }
  pub fn id(&self) -> &str {
    &self.0.id
  }
  pub fn client(&self) -> Option<LegacyMessagesClient> {
    self.0.client.upgrade().map(LegacyMessagesClient)
  }
  pub fn receiver(&self) -> &LegacyConversationReceiver {
    &self.0.receiver
  }
  pub fn same_instance(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.0, &other.0)
  }
  pub fn draft(&self) -> Rx<Option<Arc<MessageDraft>>, MessageError> {
    self.0.drafts.draft()
  }
  pub async fn load_draft(&self) -> Result<Option<Arc<MessageDraft>>, MessageError> {
    self.0.drafts.load().await
  }
  pub async fn set_draft(&self, draft: MessageDraft) -> Result<(), MessageError> {
    self.0.drafts.set(draft).await
  }
  pub async fn clear_draft(&self) -> Result<(), MessageError> {
    self.0.drafts.clear().await
  }
  pub fn sending(&self) -> Rx<bool> {
    self
      .0
      .sending
      .busy()
      .distinct_until_changed()
      .into_cloneable_boxed()
  }
  fn context(&self) -> Result<CancellationToken, MessageError> {
    if self.0.closed.is_cancelled() {
      Err(MessageError::Disposed)
    } else {
      Ok(self.0.generation.lock().clone())
    }
  }
  fn storage_error(&self, event: &Event, error: MessageError) {
    let _ = self.0.errors.clone().on_next(MessageClientError {
      operation: MessageClientOperation::Storage,
      event_id: Some(event.id.clone()),
      error,
    });
  }
  pub fn errors(&self) -> Rx<MessageClientError> {
    let receiver = self.0.receiver.errors().filter_map(|cause| {
      Some(MessageClientError {
        operation: match cause.operation {
          LegacyReceiverOperation::Read => MessageClientOperation::Read,
          LegacyReceiverOperation::Cache => MessageClientOperation::Restore,
          // Decryption errors are already keyed by event in decryption_state.
          LegacyReceiverOperation::Decrypt => return None,
        },
        event_id: cause.event_id,
        error: cause.error,
      })
    });
    self.0.errors.clone().merge(receiver).into_cloneable_boxed()
  }
  pub fn watch(&self) -> Rx<(), MessageError> {
    self
      .0
      .receiver
      .watch()
      .filter_map(|_| None)
      .into_cloneable_boxed()
  }
  pub fn lifecycle(&self) -> Rx<MessageLifecycle> {
    self.0.lifecycle.clone().into_cloneable_boxed()
  }
  pub fn is_disposed(&self) -> bool {
    self.0.closed.is_cancelled()
  }
  pub fn start(&self) -> Result<(), MessageError> {
    let generation = self.context()?;
    if self.0.lifecycle.value() == MessageLifecycle::Running {
      return Ok(());
    }
    let _ = self.0.lifecycle.clone().on_next(MessageLifecycle::Running);
    if generation.is_cancelled() {
      return Ok(());
    }
    self.0.receiver.start()
  }
  pub fn stop(&self) {
    std::mem::take(&mut *self.0.generation.lock()).cancel();
    self.0.pending.send_modify(|_| {});
    self.0.receiver.stop();
    if !self.0.closed.is_cancelled() && self.0.lifecycle.value() != MessageLifecycle::Idle {
      let _ = self.0.lifecycle.clone().on_next(MessageLifecycle::Idle);
    }
  }
  pub fn dispose(&self) {
    if self.0.closed.is_cancelled() {
      return;
    }
    self.0.closed.cancel();
    self.0.drafts.dispose();
    self.stop();
    self.0.receiver.dispose();
    self.0.errors.clone().on_termination(Termination::Completed);
    self.0.pending.send_replace(vec![]);
    let _ = self.0.lifecycle.clone().on_next(MessageLifecycle::Disposed);
    // A publish can settle after disposal. Its storage cleanup still needs
    // the other pending deliveries, which live until the last handle drops.
  }
  pub fn get_expiration(&self, created_at: u64) -> Option<u64> {
    if !self.0.account.options.mirror_expiration {
      return None;
    }
    let latest = self
      .event_store()
      .get_by_filters(&self.filters())
      .into_iter()
      .max_by(|a, b| {
        a.created_at
          .cmp(&b.created_at)
          .then_with(|| b.id.cmp(&a.id))
      })?;
    let expiration = latest
      .tags
      .iter()
      .find(|t| t.first().is_some_and(|s| s == "expiration"))?
      .get(1)?;
    if !expiration.bytes().all(|b| b.is_ascii_digit()) {
      return None;
    }
    let value = expiration.parse::<u64>().ok()?;
    if value > 9_007_199_254_740_991 || value <= latest.created_at {
      return None;
    }
    created_at.checked_add(value - latest.created_at)
  }

  fn user_relays(
    &self,
    peer: &str,
    kind: u64,
    extract: fn(&Event) -> Vec<String>,
  ) -> AdvertisedRelays {
    let source = advertised(self.event_store(), peer, kind, extract)
      .map(|value| value.map(Some))
      .into_cloneable_boxed();
    with_fallback(source, None, self.0.account.options.timeout)
  }
  fn recipient_relays(&self) -> (AdvertisedRelays, AdvertisedRelays) {
    (
      self.user_relays(&self.correspondent, 10002, get_inboxes),
      self.user_relays(&self.correspondent, 10050, direct_message_relays),
    )
  }
  pub fn discover_observable(
    &self,
    options: MessageOperationOptions,
  ) -> Rx<LegacyMessageAvailability, MessageError> {
    let this = self.clone();
    rx::defer(move || {
      let generation = match this.context() {
        Ok(token) => token,
        Err(error) => return rx::throw_error(error),
      };
      if options.signal.is_cancelled() {
        return rx::throw_error(MessageError::Cancelled);
      }
      let (inboxes, direct) = this.recipient_relays();
      let recipient = this.correspondent.clone();
      let source = inboxes
        .combine_latest(direct)
        .combine_latest(this.0.fallback.clone())
        .map(move |((inboxes, direct), fallback)| {
          let support = match &inboxes {
            None => RecipientSupport::Unknown,
            Some(urls) if urls.is_empty() => RecipientSupport::Unsupported,
            Some(_) => RecipientSupport::Supported,
          };
          let relays = merge_relay_sets(inboxes.into_iter().chain(direct).flatten());
          let has_fallback = !fallback.is_empty();
          LegacyMessageAvailability {
            recipient: recipient.clone(),
            support,
            can_send: !relays.is_empty() || has_fallback,
            relays,
            has_fallback,
          }
        })
        .with_error_type()
        .into_cloneable_boxed();
      until_cancelled(until_cancelled(source, generation), options.signal.clone())
    })
  }
  pub async fn discover(&self) -> Result<LegacyMessageAvailability, MessageError> {
    rx::first_value_from(self.discover_observable(Default::default()))
      .await
      .map_err(MessageError::from)
  }
  fn delivery_relays(&self) -> Rx<Vec<String>> {
    let (inboxes, direct) = self.recipient_relays();
    let fallback = self.0.fallback.clone();
    let recipients = rx::switch_map(
      direct.combine_latest(inboxes).into_cloneable_boxed(),
      move |(direct, inboxes)| {
        let relays = merge_relay_sets(direct.into_iter().chain(inboxes).flatten());
        if relays.is_empty() {
          fallback.clone()
        } else {
          rx::of(relays)
        }
      },
    );
    let outboxes = self.user_relays(self.pubkey(), 10002, get_outboxes);
    recipients
      .combine_latest(outboxes)
      .map(|(urls, outboxes)| {
        merge_relay_sets(urls.into_iter().chain(outboxes.into_iter().flatten()))
      })
      .into_cloneable_boxed()
  }

  fn storage_key(&self) -> String {
    format!("publication:{}", self.id())
  }
  fn parse(&self, serialized: &str) -> Result<Vec<StoredLegacyPublication>, MessageError> {
    let record: StoredPublications = serde_json::from_str(serialized)?;
    if record.version != 1 {
      return Err(MessageError::InvalidData);
    }
    let mut ids = HashSet::new();
    for entry in &record.messages {
      let event = &entry.event;
      if entry.prepared_at > 9_007_199_254_740_991
        || entry.relays.is_empty()
        || entry
          .relays
          .iter()
          .any(|url| !url.starts_with("ws") || normalize_relay_url(url).is_err())
        || event.kind != 4
        || event.pubkey != self.pubkey()
        || get_legacy_message_correspondent(event, self.pubkey())
          != Some(self.correspondent.as_str())
        || !self.event_store().accepts(&event.clone().into())
        || !ids.insert(&event.id)
      {
        return Err(MessageError::InvalidData);
      }
    }
    Ok(record.messages)
  }
  async fn restore(&self, loaded: &mut bool) -> Result<(), MessageError> {
    if *loaded {
      return Ok(());
    }
    if let Some(storage) = &self.0.account.options.publication_storage
      && let Some(data) = storage.get_item(&self.storage_key()).await?
    {
      let messages = self.parse(&data)?;
      for item in &messages {
        self.decryptor().restore(&item.event).await;
      }
      self.context()?;
      let mut entries = self.0.entries.lock();
      for item in messages {
        entries.insert(item.event.id.clone(), Delivery::new(item));
      }
    }
    *loaded = true;
    Ok(())
  }
  async fn write(
    &self,
    addition: Option<&StoredLegacyPublication>,
    remove: Option<&str>,
  ) -> Result<(), MessageError> {
    let Some(storage) = self.0.account.options.publication_storage.as_ref() else {
      return Ok(());
    };
    let entries: Vec<_> = self
      .0
      .entries
      .lock()
      .values()
      .filter(|entry| *entry.durable.lock() && Some(entry.record.event.id.as_str()) != remove)
      .cloned()
      .collect();
    let messages: Vec<_> = entries
      .iter()
      .map(|entry| &entry.record)
      .chain(addition)
      .collect();
    if messages.is_empty() {
      storage.remove_item(&self.storage_key()).await
    } else {
      storage
        .set_item(
          &self.storage_key(),
          serde_json::json!({"version":1,"messages":messages}).to_string(),
        )
        .await
    }
  }
  fn emit_pending(&self) {
    self.0.pending.send_replace(
      self
        .0
        .entries
        .lock()
        .values()
        .filter(|d| d.pending())
        .cloned()
        .collect(),
    );
  }
  fn handle(&self, delivery: Arc<Delivery>) -> PreparedLegacyMessage {
    PreparedLegacyMessage {
      message: delivery.record.event.clone(),
      conversation: self.clone(),
      delivery,
      generation: self.0.generation.lock().clone(),
    }
  }
  pub async fn load_publications(&self) -> Result<Vec<PreparedLegacyMessage>, MessageError> {
    let mut loaded = self.0.queue.lock().await;
    self.context()?;
    self.restore(&mut loaded).await?;
    self.emit_pending();
    Ok(
      self
        .0
        .pending
        .borrow()
        .iter()
        .map(|d| self.handle(d.clone()))
        .collect(),
    )
  }
  pub fn pending_publications(&self) -> Rx<Vec<PreparedLegacyMessage>, MessageError> {
    let this = self.clone();
    rx::try_cold(move || {
      let this = this.clone();
      async_stream::try_stream! {
        let mut pending = this.0.pending.subscribe();
        this.load_publications().await?;
        while tokio::select! {
          biased;
          _ = this.0.closed.cancelled() => false,
          changed = pending.changed() => changed.is_ok()
        } {
          let entries = pending.borrow_and_update().clone();
          yield entries.into_iter().map(|entry| this.handle(entry)).collect();
        }
      }
    })
  }
  async fn resolve(
    &self,
    reference: LegacyPublicationReference,
  ) -> Result<Arc<Delivery>, MessageError> {
    match reference {
      LegacyPublicationReference::Handle(handle) => {
        if !self.same_instance(&handle.conversation)
          || handle.message != handle.delivery.record.event
        {
          return Err(MessageError::ForeignPublication);
        }
        if handle.generation.is_cancelled() {
          return Err(MessageError::Cancelled);
        }
        Ok(handle.delivery)
      }
      LegacyPublicationReference::EventId(id) => {
        if let Some(delivery) = self.0.entries.lock().get(&id).cloned() {
          return Ok(delivery);
        }
        let mut loaded = self.0.queue.lock().await;
        self.restore(&mut loaded).await?;
        self
          .0
          .entries
          .lock()
          .get(&id)
          .cloned()
          .ok_or(MessageError::NotLoaded)
      }
    }
  }
  pub fn publication_state(
    &self,
    reference: impl Into<LegacyPublicationReference>,
  ) -> Rx<LegacyPublicationState, MessageError> {
    let this = self.clone();
    let reference = reference.into();
    rx::defer(move || {
      let signal = match this.context() {
        Ok(generation) => generation,
        Err(error) => return rx::throw_error(error),
      };
      let this = this.clone();
      let reference = reference.clone();
      let delivery = rx::try_cold(move || {
        let this = this.clone();
        let reference = reference.clone();
        futures_util::stream::once(async move { this.resolve(reference).await })
      });
      until_cancelled(
        rx::switch_map(delivery, |entry| {
          entry.state.clone().with_error_type().into_cloneable_boxed()
        }),
        signal,
      )
    })
  }
  pub async fn discard_publication(
    &self,
    reference: impl Into<LegacyPublicationReference>,
  ) -> Result<(), MessageError> {
    self.discard(reference.into()).await
  }
  async fn discard(&self, reference: LegacyPublicationReference) -> Result<(), MessageError> {
    self.context()?;
    let delivery = self.resolve(reference).await?;
    let _reservation = delivery.reserve()?;
    if !delivery.pending() {
      return Ok(());
    }
    let _queue = self.0.queue.lock().await;
    self.write(None, Some(&delivery.record.event.id)).await?;
    *delivery.durable.lock() = false;
    delivery.transition(LegacyPublicationState::Discarded);
    self.emit_pending();
    Ok(())
  }
  async fn cleanup(&self, delivery: &Delivery) {
    if !*delivery.durable.lock() {
      return;
    }
    let _queue = self.0.queue.lock().await;
    self.emit_pending();
    let event = &delivery.record.event;
    match self.write(None, Some(&event.id)).await {
      Ok(()) => *delivery.durable.lock() = false,
      Err(error) => self.storage_error(event, error),
    }
  }
  async fn prepare(
    &self,
    request: LegacyMessageSendRequest,
  ) -> Result<PreparedLegacyMessage, MessageError> {
    let account = &self.0.account;
    if !request.recipient.is_empty() && request.recipient != self.correspondent {
      return Err(MessageError::InvalidPubkey);
    }
    let signer = account
      .options
      .signer
      .as_ref()
      .filter(|s| s.supports_nip04())
      .ok_or(MessageError::SignerUnavailable)?;
    if signer.get_public_key().await? != self.pubkey() {
      return Err(MessageError::SignerMismatch);
    }
    self.load_publications().await?;
    let now = unix_now();
    let expiration = request.expiration.or_else(|| self.get_expiration(now));
    let emojis = if request.emojis.is_empty() {
      account.emojis.current()
    } else {
      request.emojis
    };
    let mut factory =
      LegacyMessageFactory::create(&self.correspondent, &request.content, emojis).created(now);
    if let Some(parent) = request.reply_to {
      factory = factory.reply_to(parent);
    }
    let event = factory
      .expiration(expiration)
      .sign_with(signer.clone())
      .await?;
    let mut cached = CachedEvent::from(event.clone());
    set_encrypted_content_cache(&mut cached, request.content);
    if let Some(cache) = &account.options.decryption_cache
      && let Err(error) = save_encrypted_content(&cached, cache.as_ref()).await
    {
      self.storage_error(&event, error.into());
    }
    self.decryptor().remember(cached);
    let relays = rx::first_value_from(self.delivery_relays())
      .await
      .unwrap_or_default();
    if relays.is_empty() {
      return Err(MessageError::NoRelays);
    }
    let delivery = Delivery::new(StoredLegacyPublication {
      event,
      relays,
      prepared_at: unix_now(),
    });
    // Once storage has accepted a write, finish committing the same snapshot
    // in memory even if the caller stops awaiting the preparation.
    let conversation = self.clone();
    tokio::spawn(async move { conversation.commit(delivery).await })
      .await
      .unwrap_or(Err(MessageError::Cancelled))
  }
  async fn commit(&self, delivery: Arc<Delivery>) -> Result<PreparedLegacyMessage, MessageError> {
    let _queue = self.0.queue.lock().await;
    self.write(Some(&delivery.record), None).await?;
    self
      .0
      .entries
      .lock()
      .insert(delivery.record.event.id.clone(), delivery.clone());
    self.emit_pending();
    Ok(self.handle(delivery))
  }
  pub async fn prepare_send(
    &self,
    request: LegacyMessageSendRequest,
  ) -> Result<PreparedLegacyMessage, MessageError> {
    self
      .prepare_send_with_options(request, Default::default())
      .await
  }
  pub async fn prepare_send_with_options(
    &self,
    request: LegacyMessageSendRequest,
    options: MessageOperationOptions,
  ) -> Result<PreparedLegacyMessage, MessageError> {
    let generation = self.context()?;
    let _sending = self.0.sending.begin();
    bounded_work(
      &generation,
      &options.signal,
      Some(self.0.account.options.action_timeout),
      self.prepare(request),
    )
    .await
  }
  pub async fn prepare_draft(
    &self,
    options: MessageOperationOptions,
  ) -> Result<PreparedLegacyMessage, MessageError> {
    let generation = self.context()?;
    let _sending = self.0.sending.begin();
    let draft = bounded_work(&generation, &options.signal, None, self.load_draft())
      .await?
      .ok_or(MessageError::NoDraft)?;
    let request = LegacyMessageSendRequest {
      content: draft.content.clone(),
      reply_to: draft.reply_to.clone(),
      expiration: draft.expiration,
      ..Default::default()
    };
    let prepared = self
      .prepare_send_with_options(request, options.clone())
      .await?;
    Ok(
      self
        .finish_draft(&draft, prepared, &generation, &options.signal)
        .await,
    )
  }
  async fn finish_draft(
    &self,
    draft: &Arc<MessageDraft>,
    prepared: PreparedLegacyMessage,
    generation: &CancellationToken,
    signal: &CancellationToken,
  ) -> PreparedLegacyMessage {
    // The signed delivery must remain recoverable even if removing its source
    // draft fails or the caller cancels after retention.
    if !generation.is_cancelled()
      && !signal.is_cancelled()
      && let Err(error) = self
        .0
        .drafts
        .clear_after_preparation(draft, generation, signal)
        .await
      && !self.0.closed.is_cancelled()
      && error != MessageError::Cancelled
    {
      self.storage_error(&prepared.message, error);
    }
    prepared
  }
  async fn publish_delivery(
    &self,
    reference: LegacyPublicationReference,
    cancelled: CancellationToken,
  ) -> Result<Event, MessageError> {
    let loading = matches!(&reference, LegacyPublicationReference::EventId(id) if !self.0.entries.lock().contains_key(id))
      .then(|| self.0.sending.begin());
    let delivery = self.resolve(reference).await?;
    let reservation = delivery.reserve()?;
    if reservation.previous == LegacyPublicationState::Discarded {
      return Err(MessageError::Discarded);
    }
    let _sending = loading.unwrap_or_else(|| self.0.sending.begin());
    let event = &delivery.record.event;
    if reservation.previous == LegacyPublicationState::Accepted {
      self.cleanup(&delivery).await;
      return Ok(event.clone());
    }
    delivery.transition(LegacyPublicationState::Publishing);
    // A publish that reached a relay may succeed after cancellation. Keep its
    // reservation until settlement so retries cannot publish the event twice.
    let conversation = self.clone();
    tokio::spawn(async move { conversation.settle(reservation, cancelled).await })
      .await
      .unwrap_or(Err(MessageError::Cancelled))
  }
  async fn settle(
    &self,
    reservation: Reservation,
    cancelled: CancellationToken,
  ) -> Result<Event, MessageError> {
    let delivery = &reservation.delivery;
    let event = &delivery.record.event;
    let account = &self.0.account;
    let publish = account.options.pool.publish_observed(
      delivery.record.relays.clone(),
      event.clone(),
      account.auth.options.clone(),
    );
    let urls = match tokio::time::timeout(account.options.action_timeout, publish)
      .await
      .unwrap_or(Err(MessageError::Timeout))
    {
      Ok(urls) => urls,
      Err(error) => {
        if !cancelled.is_cancelled() {
          delivery.transition(LegacyPublicationState::Failed(error.clone()));
        }
        return Err(error);
      }
    };
    let mut cached = self.decryptor().current(event);
    for url in urls {
      crate::helpers::add_seen_relay(&mut cached, &url);
    }
    account.options.event_store.add_cached(cached);
    delivery.transition(LegacyPublicationState::Accepted);
    self.cleanup(delivery).await;
    Ok(event.clone())
  }
  pub async fn publish(
    &self,
    reference: impl Into<LegacyPublicationReference>,
    options: MessageOperationOptions,
  ) -> Result<Event, MessageError> {
    let generation = self.context()?;
    let cancelled = CancellationToken::new();
    let _cancel_on_drop = cancelled.clone().drop_guard();
    bounded_work(
      &generation,
      &options.signal,
      None,
      self.publish_delivery(reference.into(), cancelled),
    )
    .await
  }
  pub async fn send(&self, request: LegacyMessageSendRequest) -> Result<Event, MessageError> {
    self.send_with_options(request, Default::default()).await
  }
  pub async fn send_with_options(
    &self,
    request: LegacyMessageSendRequest,
    options: MessageOperationOptions,
  ) -> Result<Event, MessageError> {
    let _sending = self.0.sending.begin();
    let prepared = self
      .prepare_send_with_options(request, options.clone())
      .await?;
    prepared.publish_with_options(options).await
  }
  pub async fn reply(
    &self,
    parent: &Event,
    content: String,
    options: LegacyReplyOptions,
  ) -> Result<Event, MessageError> {
    if get_legacy_message_correspondent(parent, self.pubkey()) != Some(self.correspondent.as_str())
    {
      return Err(MessageError::InvalidMessage);
    }
    self
      .send_with_options(
        LegacyMessageSendRequest {
          recipient: self.correspondent.clone(),
          content,
          reply_to: Some(parent.id.clone()),
          expiration: options.expiration,
          emojis: options.emojis,
        },
        options.operation,
      )
      .await
  }
}

#[cfg(test)]
mod tests;
