use super::super::client::{ClientAuth, ClientEmojis, ClientIndex};
use super::super::{
  ConversationIndexEntry, ConversationIndexStore, ConversationIndexingOptions, MessageAuthRequest,
  MessageAuthenticationResult, MessageError, MessageLifecycle, MessageOperationOptions,
  MessagePool, MessageStorage, ReceiverControl, TimelinePageOptions, bounded_work, cache_events,
  incoming, page_timeline, until_cancelled,
};
use super::{
  LegacyConversation, LegacyDecryptionState, LegacyInboxReceiver, LegacyInboxReceiverOptions,
  LegacyMailbox, LegacyMessageAvailability, LegacyMessageHistoryOptions, LegacyMessageSendRequest,
  LegacyMessagesSyncStatus, LegacyReceiverOperation, PreparedLegacyMessage,
};
use crate::Event;
use crate::common::helpers::{
  create_conversation_identifier, get_legacy_message_correspondent, is_valid_legacy_message,
};
use crate::factory::Emoji;
use crate::helpers::is_hex_key;
use crate::rx::{self, ObservableExt, Rx, Subscription};
use crate::signers::Signer;
use crate::store::EventStore;
use crate::streams::BoxStream;
use futures_util::StreamExt;
use lru::LruCache;
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub struct LegacyMessagesClientOptions {
  pub inbox: LegacyInboxReceiverOptions,
  pub receiver: Option<LegacyInboxReceiver>,
  pub receiver_options: Option<LegacyInboxReceiverOptions>,
  pub emojis: Vec<Emoji>,
  pub emoji_stream: Option<Rx<Vec<Emoji>>>,
  pub draft_storage: Option<Arc<dyn MessageStorage>>,
  pub publication_storage: Option<Arc<dyn MessageStorage>>,
  pub conversation_index: Option<Arc<dyn ConversationIndexStore>>,
  pub action_timeout: Duration,
  pub mirror_expiration: bool,
}
impl LegacyMessagesClientOptions {
  pub fn new(pubkey: String, event_store: EventStore, pool: Arc<dyn MessagePool>) -> Self {
    Self {
      inbox: LegacyInboxReceiverOptions::new(pubkey, event_store, pool),
      receiver: None,
      receiver_options: None,
      emojis: vec![],
      emoji_stream: None,
      draft_storage: None,
      publication_storage: None,
      conversation_index: None,
      action_timeout: Duration::from_secs(120),
      mirror_expiration: false,
    }
  }
}
impl Deref for LegacyMessagesClientOptions {
  type Target = LegacyInboxReceiverOptions;
  fn deref(&self) -> &Self::Target {
    &self.inbox
  }
}
impl DerefMut for LegacyMessagesClientOptions {
  fn deref_mut(&mut self) -> &mut Self::Target {
    &mut self.inbox
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LegacyConversationSummary {
  pub id: String,
  pub correspondent: String,
  pub participants: Vec<String>,
  pub last_message: Option<Event>,
  pub last_activity: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LegacyMailboxError {
  pub mailbox: LegacyMailbox,
  pub relays: Vec<String>,
  pub error: MessageError,
}

#[derive(Clone, Debug, Default)]
pub struct LegacyReadMessagesOptions {
  pub history: bool,
  pub signal: CancellationToken,
}

pub(super) struct LegacyAccount {
  pub options: LegacyMessagesClientOptions,
  pub receiver: LegacyInboxReceiver,
  pub auth: ClientAuth,
  pub emojis: ClientEmojis,
  index: ClientIndex,
  control: ReceiverControl,
}
impl LegacyAccount {
  fn record(&self, event: &Event) -> Result<(), MessageError> {
    if is_valid_legacy_message(event)
      && let Some(peer) =
        get_legacy_message_correspondent(event, &self.options.pubkey).filter(|s| is_hex_key(s))
    {
      let id = create_conversation_identifier(&[self.options.pubkey.clone(), peer.to_owned()]);
      self.index.record(&id, event)?;
    }
    Ok(())
  }
  fn summary(
    &self,
    entry: ConversationIndexEntry,
    event: Option<Event>,
  ) -> LegacyConversationSummary {
    let participants: Vec<_> = entry.id.split(':').map(str::to_owned).collect();
    let correspondent = participants
      .iter()
      .find(|peer| **peer != self.options.pubkey)
      .unwrap_or(&self.options.pubkey)
      .clone();
    LegacyConversationSummary {
      id: entry.id,
      correspondent,
      participants,
      last_activity: entry.last_activity,
      last_message: event.or_else(|| self.options.event_store.get_event(&entry.last_message_id)),
    }
  }
}

pub(super) struct Client {
  account: Arc<LegacyAccount>,
  conversations: Mutex<BTreeMap<String, LegacyConversation>>,
  lifetime: Mutex<Vec<Subscription>>,
}

#[derive(Clone)]
pub struct LegacyMessagesClient(pub(super) Arc<Client>);
impl PartialEq for LegacyMessagesClient {
  fn eq(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.0, &other.0)
  }
}
impl Eq for LegacyMessagesClient {}

impl LegacyMessagesClient {
  pub fn new(options: LegacyMessagesClientOptions) -> Result<Self, MessageError> {
    let auth_options = options.auth_options.clone();
    let receiver = match (&options.receiver, &options.receiver_options) {
      (Some(_), Some(_)) => {
        return Err(MessageError::InvalidConfiguration(
          "receiver and receiver_options are mutually exclusive",
        ));
      }
      (Some(receiver), None) => {
        if receiver.pubkey() != options.pubkey
          || !receiver.event_store().ptr_eq(&options.event_store)
          || !Arc::ptr_eq(&receiver.pool(), &options.pool)
        {
          return Err(MessageError::InvalidConfiguration(
            "receiver must match owner, event store and pool",
          ));
        }
        receiver.clone()
      }
      (None, configured) => {
        let mut inbox = configured.clone().unwrap_or_else(|| options.inbox.clone());
        inbox.pubkey = options.pubkey.clone();
        inbox.event_store = options.event_store.clone();
        inbox.pool = options.pool.clone();
        LegacyInboxReceiver::new(inbox)?
      }
    };
    let auth = ClientAuth::new(
      options.pool.clone(),
      options.pubkey.clone(),
      options.signer.clone(),
      auth_options,
      receiver.authentication(),
    );
    let index = ClientIndex::new(options.conversation_index.clone());
    let emojis = ClientEmojis::default();
    let updates = emojis.observe(
      options
        .emoji_stream
        .clone()
        .unwrap_or_else(|| rx::of(options.emojis.clone())),
    );
    let account = Arc::new(LegacyAccount {
      options,
      receiver,
      auth,
      emojis,
      index,
      control: ReceiverControl::for_client(),
    });
    let indexer = account.clone();
    let records = account
      .options
      .event_store
      .filters(&account.receiver.filters(), false)
      .subscribe_with_callback(
        move |event| {
          let _ = indexer.record(&event);
        },
        drop,
      );
    Ok(Self(Arc::new(Client {
      account,
      conversations: Mutex::default(),
      lifetime: Mutex::new(vec![updates, records]),
    })))
  }
  pub(super) fn account(&self) -> Arc<LegacyAccount> {
    self.0.account.clone()
  }
  pub fn pubkey(&self) -> &str {
    &self.0.account.options.pubkey
  }
  pub fn pool(&self) -> Arc<dyn MessagePool> {
    self.0.account.options.pool.clone()
  }
  pub fn event_store(&self) -> &EventStore {
    &self.0.account.options.event_store
  }
  pub fn signer(&self) -> Option<Arc<dyn Signer>> {
    self.0.account.options.signer.clone()
  }
  pub fn receiver(&self) -> &LegacyInboxReceiver {
    &self.0.account.receiver
  }
  pub fn emojis(&self) -> Vec<Emoji> {
    self.0.account.emojis.current()
  }
  pub fn lifecycle(&self) -> Rx<MessageLifecycle> {
    self.0.account.control.lifecycle()
  }
  pub fn cache_error(&self) -> Rx<Option<MessageError>> {
    self.receiver().cache_error()
  }
  pub fn messages(&self) -> Rx<Vec<Event>> {
    self.receiver().messages()
  }
  pub fn timeline(&self, limit: usize) -> Vec<Event> {
    let mut messages = self.event_store().get_timeline(&self.receiver().filters());
    messages.truncate(limit);
    messages
  }
  pub fn incoming_messages(&self) -> Rx<Event> {
    until_cancelled(
      self.event_store().filters(&self.receiver().filters(), true),
      self.0.account.control.destroyed.clone(),
    )
  }
  pub fn plaintext(&self, id: &str) -> Option<String> {
    self.receiver().decryptor().plaintext(id)
  }
  pub fn relays(&self) -> Rx<Vec<String>> {
    self.receiver().relays()
  }
  pub fn decryption_state(&self) -> Rx<LegacyDecryptionState> {
    self.receiver().decryption_state()
  }
  pub fn auto_unlock(&self) -> Rx<bool> {
    self.receiver().auto_unlock()
  }
  pub fn mailbox_errors(&self) -> Rx<LegacyMailboxError> {
    let source = self
      .receiver()
      .errors()
      .filter_map(|error| {
        if error.operation != LegacyReceiverOperation::Read {
          return None;
        }
        Some(LegacyMailboxError {
          mailbox: error.mailbox?,
          relays: error.relays,
          error: error.error,
        })
      })
      .into_cloneable_boxed();
    until_cancelled(source, self.0.account.control.destroyed.clone())
  }
  pub fn auth_requests(&self) -> Rx<Vec<MessageAuthRequest>> {
    self
      .0
      .account
      .auth
      .requests(self.0.account.control.destroyed.clone())
  }
  pub async fn authenticate(&self, url: &str) -> Result<(), MessageError> {
    self.0.account.control.context()?;
    self.0.account.auth.authenticate(url).await
  }
  pub async fn authenticate_all(&self) -> Result<Vec<MessageAuthenticationResult>, MessageError> {
    self
      .0
      .account
      .auth
      .authenticate_all(self.0.account.control.context()?)
      .await
  }
  pub fn conversation_index_error(&self) -> Rx<Option<MessageError>> {
    self.0.account.index.errors()
  }
  fn changes(&self, inserts: bool) -> Rx<LegacyConversationSummary> {
    let account = self.account();
    account
      .index
      .changes(inserts)
      .map(move |(entry, event)| account.summary(entry, Some(event)))
      .into_cloneable_boxed()
  }
  pub fn conversation_inserts(&self) -> Rx<LegacyConversationSummary> {
    self.changes(true)
  }
  pub fn conversation_updates(&self) -> Rx<LegacyConversationSummary> {
    self.changes(false)
  }
  pub fn conversations(
    &self,
    options: MessageOperationOptions,
  ) -> BoxStream<Result<LegacyConversationSummary, MessageError>> {
    let account = self.account();
    Box::pin(async_stream::try_stream! {
      account.control.context()?;
      if options.signal.is_cancelled() { Err(MessageError::Cancelled)?; }
      for entry in account.index.store.list()? {
        account.control.context()?;
        if options.signal.is_cancelled() { Err(MessageError::Cancelled)?; }
        yield account.summary(entry, None);
      }
    })
  }
  pub async fn index_conversations(
    &self,
    options: ConversationIndexingOptions,
  ) -> Result<usize, MessageError> {
    let account = &self.0.account;
    let generation = account.control.context()?;
    bounded_work(&generation, &options.signal, None, async {
      let Some(cache) = account.options.cache_request.clone() else {
        return Ok(0);
      };
      let timeout = account.options.timeout;
      let mut pages = page_timeline(
        account.receiver.filters(),
        move |filters| {
          // A complete boundary second can be larger than the normal page.
          let events = cache_events(&cache, filters, timeout);
          async move {
            events
              .collect::<Vec<_>>()
              .into_try_future()
              .await
              .map(Option::unwrap_or_default)
          }
        },
        TimelinePageOptions {
          since: options.since,
          until: options.until,
          page_size: 500,
        },
      );
      let mut scanned = 0;
      while let Some(event) = pages.next().await {
        account.record(&event?)?;
        scanned += 1;
      }
      Ok(scanned)
    })
    .await
  }
  pub fn conversation(&self, correspondent: &str) -> Result<LegacyConversation, MessageError> {
    self.0.account.control.context()?;
    let mut instances = self.0.conversations.lock();
    instances.retain(|_, conversation| !conversation.is_disposed());
    if let Some(conversation) = instances.get(correspondent) {
      return Ok(conversation.clone());
    }
    let conversation = LegacyConversation::new(self, correspondent)?;
    instances.insert(correspondent.to_owned(), conversation.clone());
    Ok(conversation)
  }
  pub fn conversation_messages(&self, peer: &str) -> Result<Rx<Vec<Event>>, MessageError> {
    Ok(self.conversation(peer)?.messages())
  }
  fn instances(&self) -> Vec<LegacyConversation> {
    self
      .0
      .conversations
      .lock()
      .values()
      .filter(|c| !c.is_disposed())
      .cloned()
      .collect()
  }
  pub fn start(&self) -> Result<(), MessageError> {
    let account = &self.0.account;
    if account.control.begin()?.is_some()
      && account.options.receiver.is_none()
      && let Err(error) = account.receiver.start()
    {
      self.stop();
      return Err(error);
    }
    Ok(())
  }
  pub fn stop(&self) {
    let account = &self.0.account;
    account.auth.clear();
    for c in self.instances() {
      c.stop()
    }
    if account.options.receiver.is_none() {
      account.receiver.stop()
    }
    account.control.end();
  }
  pub fn dispose(&self) {
    let account = &self.0.account;
    if account.control.destroyed.is_cancelled() {
      return;
    }
    account.control.destroyed.cancel();
    self.stop();
    for (_, c) in std::mem::take(&mut *self.0.conversations.lock()) {
      c.dispose();
    }
    self.0.lifetime.lock().clear();
    account.index.dispose();
    if account.options.receiver.is_none() {
      account.receiver.dispose();
    }
  }
  pub fn set_auto_unlock(&self, enabled: bool) -> Result<(), MessageError> {
    self.0.account.control.context()?;
    self.receiver().set_auto_unlock(enabled)?;
    for c in self.instances() {
      // Disposing one conversation concurrently must leave all other
      // conversations on the account's updated policy.
      c.receiver().apply_auto_unlock(enabled);
    }
    Ok(())
  }
  pub async fn unlock(
    &self,
    event: Option<&Event>,
    options: MessageOperationOptions,
  ) -> Result<(), MessageError> {
    let generation = self.0.account.control.context()?;
    bounded_work(
      &generation,
      &options.signal,
      None,
      self.receiver().unlock(event),
    )
    .await
  }
  pub async fn retry_decryption(&self, event: &Event) -> Result<(), MessageError> {
    self.unlock(Some(event), Default::default()).await
  }
  pub fn sync(
    &self,
    options: LegacyMessageHistoryOptions,
  ) -> Rx<LegacyMessagesSyncStatus, MessageError> {
    let this = self.clone();
    rx::defer(move || {
      let signal = match this.0.account.control.context() {
        Ok(token) => token,
        Err(error) => return rx::throw_error(error),
      };
      let source = match options.correspondent.as_deref() {
        Some(peer) => match this.conversation(peer) {
          Ok(c) => c.sync(options.clone()),
          Err(error) => return rx::throw_error(error),
        },
        None => this.receiver().sync(options.clone()),
      };
      until_cancelled(source, signal)
    })
  }
  pub async fn load_history_status(
    &self,
    mut options: LegacyMessageHistoryOptions,
  ) -> Result<LegacyMessagesSyncStatus, MessageError> {
    options.follow_relays = Some(false);
    rx::last_value_from(self.sync(options))
      .await
      .map_err(MessageError::from)
  }
  pub async fn load_history(
    &self,
    options: LegacyMessageHistoryOptions,
  ) -> Result<usize, MessageError> {
    Ok(self.load_history_status(options).await?.loaded)
  }
  pub fn read_messages(&self, options: LegacyReadMessagesOptions) -> Rx<Event, MessageError> {
    let account = self.account();
    rx::try_cold(move || {
      let this = account.clone();
      let options = options.clone();
      let prepared = this.control.context().and_then(|generation| {
        if options.signal.is_cancelled() {
          return Err(MessageError::Cancelled);
        }
        let store = &this.options.event_store;
        let filters = this.receiver.filters();
        let source: BoxStream<_> = if options.history {
          futures_util::stream::iter(store.get_by_filters(&filters).into_iter().map(Ok)).boxed()
        } else {
          rx::primed(incoming(
            store
              .filters(&filters, false)
              .with_error_type()
              .into_cloneable_boxed(),
          ))
        };
        Ok((generation, source))
      });
      async_stream::try_stream! {
        let (generation, mut source) = prepared?;
        let limit = NonZeroUsize::new(8192).expect("positive event deduplication limit");
        let mut ids = LruCache::new(limit);
        let reader = this.receiver.decryptor();
        while let Some(item) = tokio::select! {
          biased;
          _ = generation.cancelled() => None,
          _ = options.signal.cancelled() => None,
          value = source.next() => value
        } {
          let event = item?;
          if ids.put(event.id.clone(), ()).is_none() {
            let unlock = reader.unlock(&event, &generation);
            match bounded_work(&generation, &options.signal, None, unlock).await {
              Ok(Some(event)) => yield event,
              Err(MessageError::Cancelled) => break,
              _ => {}
            }
          }
        }
      }
    })
  }
  pub fn discover_observable(
    &self,
    recipient: &str,
    options: MessageOperationOptions,
  ) -> Rx<LegacyMessageAvailability, MessageError> {
    let this = self.clone();
    let recipient = recipient.to_owned();
    rx::defer(move || match this.conversation(&recipient) {
      Ok(conversation) => conversation.discover_observable(options.clone()),
      Err(error) => rx::throw_error(error),
    })
  }
  pub async fn discover(&self, recipient: &str) -> Result<LegacyMessageAvailability, MessageError> {
    rx::first_value_from(self.discover_observable(recipient, Default::default()))
      .await
      .map_err(MessageError::from)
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
    self
      .conversation(&request.recipient)?
      .prepare_send_with_options(request, options)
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
    self
      .conversation(&request.recipient)?
      .send_with_options(request, options)
      .await
  }
  pub async fn reply(
    &self,
    parent: &Event,
    content: String,
    options: LegacyReplyOptions,
  ) -> Result<Event, MessageError> {
    let peer = get_legacy_message_correspondent(parent, self.pubkey())
      .ok_or(MessageError::InvalidMessage)?;
    self
      .conversation(peer)?
      .reply(parent, content, options)
      .await
  }
}

#[derive(Clone, Default)]
pub struct LegacyReplyOptions {
  pub operation: MessageOperationOptions,
  pub expiration: Option<u64>,
  pub emojis: Vec<Emoji>,
}
