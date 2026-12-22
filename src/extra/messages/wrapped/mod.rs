mod conversation;
mod session;
pub use conversation::*;
pub use session::*;

use super::client::{ClientAuth, ClientEmojis, ClientIndex};
use super::{
  ConversationDraftState, ConversationIndexEntry, ConversationIndexStore,
  ConversationIndexingOptions, MessageActivity, MessageAuthRequest, MessageAuthenticationResult,
  MessageBlob, MessageClientError, MessageClientOperation, MessageError, MessageFileStorage,
  MessageFileUploader, MessageLifecycle, MessageOperationOptions, MessagePool, MessageStorage,
  MessagesRelayStatus, TimelinePageOptions, UploadEncryptedFileOptions, bounded_work,
  page_timeline, until_cancelled, upload_encrypted_file,
};
use crate::common::helpers::{
  FileMetadataFields, get_conversation_identifier_from_message, is_wrapped_message,
};
use crate::extra::gift_wrap::{
  GiftWrapHistoryOptions, GiftWrapOperation, GiftWrapReceiver, GiftWrapReceiverOptions,
};
use crate::factory::Emoji;
use crate::helpers::unix_now;
use crate::loaders::SyncLoaderStatus;
use crate::rx::{
  self, BehaviorSubject, ObservableExt, Observer, Rx, Subject, Subscription, Termination,
};
use crate::signers::Signer;
use crate::store::EventStore;
use crate::streams::BoxStream;
use crate::{Event, Filter};
use futures_util::StreamExt;
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

const TWO_DAYS: u64 = 2 * 86400;

#[derive(Clone)]
pub struct WrappedMessagesClientOptions {
  pub inbox: GiftWrapReceiverOptions,
  pub receiver: Option<GiftWrapReceiver>,
  pub receiver_options: Option<GiftWrapReceiverOptions>,
  pub emojis: Vec<Emoji>,
  pub emoji_stream: Option<Rx<Vec<Emoji>>>,
  pub draft_storage: Option<Arc<dyn MessageStorage>>,
  pub draft_file_storage: Option<Arc<MessageFileStorage>>,
  pub conversation_index: Option<Arc<dyn ConversationIndexStore>>,
  pub action_timeout: Duration,
  pub upload: Option<Arc<dyn MessageFileUploader>>,
}
impl WrappedMessagesClientOptions {
  pub fn new(pubkey: String, event_store: EventStore, pool: Arc<dyn MessagePool>) -> Self {
    let mut inbox = GiftWrapReceiverOptions::new(pubkey, event_store, pool);
    inbox.history_span = 30 * 86400;
    inbox.timeout = Duration::from_secs(4);
    Self {
      inbox,
      receiver: None,
      receiver_options: None,
      emojis: vec![],
      emoji_stream: None,
      draft_storage: None,
      draft_file_storage: None,
      conversation_index: None,
      action_timeout: Duration::from_secs(120),
      upload: None,
    }
  }
}
impl Deref for WrappedMessagesClientOptions {
  type Target = GiftWrapReceiverOptions;
  fn deref(&self) -> &Self::Target {
    &self.inbox
  }
}
impl DerefMut for WrappedMessagesClientOptions {
  fn deref_mut(&mut self) -> &mut Self::Target {
    &mut self.inbox
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WrappedConversationSummary {
  pub id: String,
  pub participants: Vec<String>,
  pub last_message: Option<Event>,
  pub last_activity: u64,
}
impl WrappedConversationSummary {
  fn from_entry(entry: ConversationIndexEntry, message: Option<Event>) -> Self {
    Self {
      participants: entry.id.split(':').map(str::to_owned).collect(),
      id: entry.id,
      last_message: message,
      last_activity: entry.last_activity,
    }
  }
}

#[derive(Clone, Debug, Default)]
pub struct WrappedMessageHistoryOptions {
  pub signal: CancellationToken,
  pub since: Option<u64>,
  pub until: Option<u64>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WrappedMessagesSyncStatus {
  pub mailboxes: Vec<SyncLoaderStatus>,
  pub done: bool,
  pub loaded: usize,
}
impl From<SyncLoaderStatus> for WrappedMessagesSyncStatus {
  fn from(mailbox: SyncLoaderStatus) -> Self {
    Self {
      done: mailbox.done,
      loaded: mailbox.loaded,
      mailboxes: vec![mailbox],
    }
  }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WrappedDecryptionState {
  pub total: usize,
  pub unlocked: usize,
  pub locked: usize,
  pub pending: usize,
  pub failed: Vec<String>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WrappedMessagesStatus {
  Idle,
  Loading,
  Ready,
  Disposed,
}

// Mutating the current snapshot must be atomic, but notifying observers under
// the same lock would deadlock when a subscriber calls stop or dispose.
#[derive(Clone)]
struct Snapshot<T> {
  current: Arc<Mutex<T>>,
  changed: BehaviorSubject<()>,
}

impl<T: Clone + Send + 'static> Snapshot<T> {
  fn new(current: T) -> Self {
    Self {
      current: Arc::new(Mutex::new(current)),
      changed: BehaviorSubject::shared(()),
    }
  }

  fn values(&self) -> Rx<T> {
    let current = self.current.clone();
    self
      .changed
      .clone()
      .map(move |()| current.lock().clone())
      .into_cloneable_boxed()
  }

  fn update(&self, edit: impl FnOnce(&mut T) -> bool) -> bool {
    let changed = edit(&mut self.current.lock());
    if changed {
      let _ = self.changed.clone().on_next(());
    }
    changed
  }

  fn set(&self, next: T) {
    self.update(|current| {
      *current = next;
      true
    });
  }
}

struct Client {
  options: WrappedMessagesClientOptions,
  receiver: GiftWrapReceiver,
  auth: ClientAuth,
  emojis: ClientEmojis,
  index: Arc<ClientIndex>,
  filters: Vec<Filter>,
  drafts: Mutex<BTreeMap<String, ConversationDraftState>>,
  status: Snapshot<WrappedMessagesStatus>,
  errors: Subject<MessageClientError>,
  sync: BehaviorSubject<Option<WrappedMessagesSyncStatus>>,
  sending: MessageActivity,
  publications: Snapshot<BTreeMap<String, WrappedPublicationState>>,
  generation: Mutex<CancellationToken>,
  closed: CancellationToken,
  background: Mutex<Vec<Subscription>>,
  lifetime: Mutex<Vec<Subscription>>,
}
#[derive(Clone)]
pub struct WrappedMessagesClient(Arc<Client>);
impl PartialEq for WrappedMessagesClient {
  fn eq(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.0, &other.0)
  }
}
impl Eq for WrappedMessagesClient {}

fn message_filters(owner: &str) -> Vec<Filter> {
  let mut received = Filter {
    kinds: Some(vec![14, 15]),
    ..Default::default()
  };
  let sent = Filter {
    authors: Some(vec![owner.into()]),
    ..received.clone()
  };
  received.tags.insert("#p".into(), vec![owner.into()]);
  vec![sent, received]
}

impl WrappedMessagesClient {
  pub fn new(options: WrappedMessagesClientOptions) -> Result<Self, MessageError> {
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
        if options
          .rumor_store
          .as_ref()
          .is_some_and(|s| !receiver.rumor_store().ptr_eq(s))
          || options
            .async_rumor_store
            .as_ref()
            .is_some_and(|s| !receiver.rumor_store().ptr_eq(s))
        {
          return Err(MessageError::InvalidConfiguration(
            "receiver must use the client rumor store",
          ));
        }
        receiver.clone()
      }
      (None, configured) => {
        let mut inbox = configured.clone().unwrap_or_else(|| {
          let mut inbox = options.inbox.clone();
          inbox.history_span = inbox.history_span.saturating_add(TWO_DAYS);
          inbox
        });
        inbox.pubkey = options.pubkey.clone();
        inbox.event_store = options.event_store.clone();
        inbox.pool = options.pool.clone();
        inbox.rumor_store = options.rumor_store.clone();
        inbox.async_rumor_store = options.async_rumor_store.clone();
        GiftWrapReceiver::new(inbox)?
      }
    };
    let auth = ClientAuth::new(
      options.pool.clone(),
      options.pubkey.clone(),
      options.signer.clone(),
      options.auth_options.clone(),
      receiver.authentication(),
    );
    let index = Arc::new(ClientIndex::new(options.conversation_index.clone()));
    let emojis = ClientEmojis::default();
    let updates = emojis.observe(
      options
        .emoji_stream
        .clone()
        .unwrap_or_else(|| rx::of(options.emojis.clone())),
    );
    let filters = message_filters(&options.pubkey);
    let this = Self(Arc::new(Client {
      options,
      receiver,
      auth,
      emojis,
      index,
      filters,
      drafts: Mutex::default(),
      status: Snapshot::new(WrappedMessagesStatus::Idle),
      errors: Subject::shared(),
      sync: BehaviorSubject::shared(None),
      sending: MessageActivity::new(),
      publications: Snapshot::new(BTreeMap::new()),
      generation: Mutex::default(),
      closed: CancellationToken::new(),
      background: Mutex::default(),
      lifetime: Mutex::new(vec![updates]),
    }));
    // Keep callbacks independent of the client that owns their subscriptions.
    let index = this.0.index.clone();
    let mut errors = this.0.errors.clone();
    let indexer = this.incoming_messages().subscribe_with_callback(
      move |event| {
        if let Err(error) = Self::record(&index, &event) {
          let _ = errors.on_next(MessageClientError {
            operation: MessageClientOperation::Storage,
            error,
            event_id: Some(event.id),
          });
        }
      },
      drop,
    );
    this.0.lifetime.lock().push(indexer);
    Ok(this)
  }
  fn context(&self) -> Result<CancellationToken, MessageError> {
    if self.0.closed.is_cancelled() {
      Err(MessageError::Disposed)
    } else {
      Ok(self.0.generation.lock().clone())
    }
  }
  fn record(index: &ClientIndex, event: &Event) -> Result<(), MessageError> {
    if is_wrapped_message(event)
      && let Ok(id) = get_conversation_identifier_from_message(event)
    {
      index.record(&id, event)?;
    }
    Ok(())
  }
  fn report(
    &self,
    operation: MessageClientOperation,
    error: MessageError,
    event_id: Option<String>,
  ) {
    let _ = self.0.errors.clone().on_next(MessageClientError {
      operation,
      error,
      event_id,
    });
  }
  fn set_state(&self, id: &str, state: WrappedPublicationState) {
    self.0.publications.update(|map| {
      if self.0.closed.is_cancelled() {
        return false;
      }
      map.insert(id.to_owned(), state);
      true
    });
  }
  pub fn pubkey(&self) -> &str {
    &self.0.options.pubkey
  }
  pub fn pool(&self) -> Arc<dyn MessagePool> {
    self.0.options.pool.clone()
  }
  pub fn signer(&self) -> Option<Arc<dyn Signer>> {
    self.0.options.signer.clone()
  }
  pub fn receiver(&self) -> &GiftWrapReceiver {
    &self.0.receiver
  }
  pub fn emojis(&self) -> Vec<Emoji> {
    self.0.emojis.current()
  }
  pub fn event_store(&self) -> &EventStore {
    &self.0.options.event_store
  }
  pub fn rumor_store(&self) -> &EventStore {
    self.receiver().rumor_store()
  }
  pub fn message_filters(&self) -> Vec<Filter> {
    self.0.filters.clone()
  }
  pub fn relays(&self) -> Rx<Vec<String>> {
    self.receiver().relays()
  }
  pub fn relay_status(&self) -> Rx<Vec<MessagesRelayStatus>> {
    let pool = self.pool();
    rx::switch_map(self.receiver().read_relays(), move |relays| {
      if relays.is_empty() {
        return rx::of(vec![]);
      }
      rx::combine_latest(relays.into_iter().map(|url| {
        let source = pool
          .relay_status(&url)
          .map(|status| status.map(Some).into_cloneable_boxed())
          .unwrap_or_else(|| rx::of(None));
        source
          .map(move |connection| MessagesRelayStatus {
            url: url.clone(),
            connection,
            error: None,
          })
          .into_cloneable_boxed()
      }))
    })
  }
  pub fn gift_wraps(&self) -> Rx<Vec<Event>> {
    self.receiver().gift_wraps()
  }
  pub fn incoming_messages(&self) -> Rx<Event> {
    until_cancelled(
      self.rumor_store().filters(&self.0.filters, true),
      self.0.closed.clone(),
    )
  }
  pub fn timeline(&self, limit: usize) -> Vec<Event> {
    let mut loaded = self.rumor_store().get_timeline(&self.0.filters);
    loaded.truncate(limit);
    loaded
  }
  pub fn status(&self) -> Rx<WrappedMessagesStatus> {
    self.0.status.values()
  }
  pub fn sync_status(&self) -> Rx<Option<WrappedMessagesSyncStatus>> {
    self.0.sync.clone().into_cloneable_boxed()
  }
  pub fn busy(&self) -> Rx<bool> {
    self.0.sending.busy()
  }
  pub fn publications(&self) -> Rx<BTreeMap<String, WrappedPublicationState>> {
    self.0.publications.values()
  }
  pub fn errors(&self) -> Rx<MessageClientError> {
    let errors = self.receiver().errors().map(|error| {
      let operation = match error.operation {
        GiftWrapOperation::Cache => MessageClientOperation::Restore,
        GiftWrapOperation::Read => MessageClientOperation::Read,
        GiftWrapOperation::Decrypt => MessageClientOperation::Decrypt,
        GiftWrapOperation::Storage | GiftWrapOperation::Persistence => {
          MessageClientOperation::Storage
        }
      };
      MessageClientError {
        operation,
        event_id: error.event_id,
        error: error.error,
      }
    });
    until_cancelled(
      self.0.errors.clone().merge(errors).into_cloneable_boxed(),
      self.0.closed.clone(),
    )
  }
  pub fn decryption_state(&self) -> Rx<WrappedDecryptionState> {
    let store = self.event_store().clone();
    self
      .gift_wraps()
      .combine_latest(self.receiver().decryption_state())
      .map(move |(events, state)| WrappedDecryptionState {
        total: state.total,
        unlocked: state.unlocked,
        locked: events
          .iter()
          .filter(|event| {
            !state.errors.contains_key(&event.id)
              && !store
                .get_cached_event(&event.id)
                .as_ref()
                .is_some_and(crate::common::helpers::is_gift_wrap_unlocked)
          })
          .count(),
        pending: state.pending,
        failed: state.errors.into_keys().collect(),
      })
      .into_cloneable_boxed()
  }
  pub fn auth_requests(&self) -> Rx<Vec<MessageAuthRequest>> {
    self.0.auth.requests(self.0.closed.clone())
  }
  pub async fn authenticate(&self, url: &str) -> Result<(), MessageError> {
    self.context()?;
    self.0.auth.authenticate(url).await
  }
  pub async fn authenticate_all(&self) -> Result<Vec<MessageAuthenticationResult>, MessageError> {
    self.0.auth.authenticate_all(self.context()?).await
  }
  pub async fn start(&self) -> Result<(), MessageError> {
    let signal = self.context()?;
    let starting = self.0.status.update(|status| {
      if *status != WrappedMessagesStatus::Idle {
        return false;
      }
      *status = WrappedMessagesStatus::Loading;
      true
    });
    if !starting || signal.is_cancelled() {
      return Ok(());
    }
    if self.0.options.receiver.is_some() {
      self.0.status.set(WrappedMessagesStatus::Ready);
      return Ok(());
    }
    let started = self.receiver().start().await;
    if signal.is_cancelled() {
      return Ok(());
    }
    if let Err(error) = started {
      self.stop();
      self.report(MessageClientOperation::Read, error.clone(), None);
      return Err(error);
    }
    let weak = Arc::downgrade(&self.0);
    let active = signal.clone();
    let lifecycle = self.receiver().lifecycle().subscribe_with_callback(
      move |state| {
        if state != MessageLifecycle::Running
          && !active.is_cancelled()
          && let Some(client) = weak.upgrade()
        {
          Self(client).stop();
        }
      },
      drop,
    );
    let since = unix_now()
      .saturating_sub(self.0.options.history_span)
      .saturating_sub(TWO_DAYS);
    let progress = self.receiver().sync(GiftWrapHistoryOptions {
      since: Some(since),
      signal: signal.clone(),
      ..Default::default()
    });
    let status = self.0.status.clone();
    let mut current = self.0.sync.clone();
    let active = signal.clone();
    let mut errors = self.0.errors.clone();
    let sync = until_cancelled(progress, signal.clone()).subscribe_with_callback(
      move |mailbox| {
        let done = mailbox.done;
        let _ = current.on_next(Some(mailbox.into()));
        if done && !active.is_cancelled() {
          status.set(WrappedMessagesStatus::Ready);
        }
      },
      move |termination| {
        if let Termination::Error(error) = termination {
          let _ = errors.on_next(MessageClientError {
            operation: MessageClientOperation::Sync,
            error,
            event_id: None,
          });
        }
      },
    );
    // A synchronous cache callback may have disposed the owned receiver
    // before the lifecycle observer could subscribe.
    if self.receiver().is_disposed() {
      self.stop();
      return Ok(());
    }
    let mut background = self.0.background.lock();
    if !signal.is_cancelled() {
      background.extend([lifecycle, sync]);
    }
    Ok(())
  }
  pub fn stop(&self) {
    self.0.auth.clear();
    std::mem::take(&mut *self.0.generation.lock()).cancel();
    let background = std::mem::take(&mut *self.0.background.lock());
    drop(background);
    if self.0.options.receiver.is_none() {
      self.receiver().stop();
    }
    if !self.0.closed.is_cancelled() {
      self.0.status.set(WrappedMessagesStatus::Idle);
    }
  }
  pub fn dispose(&self) {
    if self.0.closed.is_cancelled() {
      return;
    }
    self.0.closed.cancel();
    self.stop();
    self.0.lifetime.lock().clear();
    self.0.index.dispose();
    if self.0.options.receiver.is_none() {
      self.receiver().dispose();
    }
    for (_, drafts) in std::mem::take(&mut *self.0.drafts.lock()) {
      drafts.dispose()
    }
    self.0.status.set(WrappedMessagesStatus::Disposed);
    self.0.publications.set(BTreeMap::new());
  }
  pub fn set_auto_unlock(&self, enabled: bool) -> Result<(), MessageError> {
    self.context()?;
    self.receiver().set_auto_unlock(enabled)
  }
  pub async fn unlock(
    &self,
    event: Option<&Event>,
    options: MessageOperationOptions,
  ) -> Result<(), MessageError> {
    let generation = self.context()?;
    bounded_work(&generation, &options.signal, None, async {
      self
        .receiver()
        .unlock(
          event,
          MessageOperationOptions {
            signal: generation.clone(),
          },
        )
        .await
        .map(drop)
    })
    .await
  }
  pub async fn retry_decryption(&self, event: &Event) -> Result<(), MessageError> {
    self.unlock(Some(event), Default::default()).await
  }
  pub fn sync(
    &self,
    options: WrappedMessageHistoryOptions,
  ) -> Rx<WrappedMessagesSyncStatus, MessageError> {
    let this = self.clone();
    rx::defer(move || {
      let token = match this.context() {
        Ok(token) => token,
        Err(error) => return rx::throw_error(error),
      };
      let history = GiftWrapHistoryOptions {
        since: Some(options.since.unwrap_or(0).saturating_sub(TWO_DAYS)),
        until: options.until,
        signal: options.signal.clone(),
        follow_relays: false,
      };
      until_cancelled(
        this
          .receiver()
          .sync(history)
          .map(WrappedMessagesSyncStatus::from)
          .into_cloneable_boxed(),
        token,
      )
    })
  }
  pub async fn load_history_status(
    &self,
    options: WrappedMessageHistoryOptions,
  ) -> Result<WrappedMessagesSyncStatus, MessageError> {
    rx::last_value_from(self.sync(options))
      .await
      .map_err(MessageError::from)
  }
  pub async fn load_history(
    &self,
    options: WrappedMessageHistoryOptions,
  ) -> Result<usize, MessageError> {
    Ok(self.load_history_status(options).await?.loaded)
  }
  fn changes(&self, inserts: bool) -> Rx<WrappedConversationSummary> {
    self
      .0
      .index
      .changes(inserts)
      .map(|(entry, event)| WrappedConversationSummary::from_entry(entry, Some(event)))
      .into_cloneable_boxed()
  }
  pub fn conversation_inserts(&self) -> Rx<WrappedConversationSummary> {
    self.changes(true)
  }
  pub fn conversation_updates(&self) -> Rx<WrappedConversationSummary> {
    self.changes(false)
  }
  pub fn conversations(
    &self,
    options: MessageOperationOptions,
  ) -> BoxStream<Result<WrappedConversationSummary, MessageError>> {
    let this = self.clone();
    Box::pin(async_stream::try_stream! {
      this.context()?;
      if options.signal.is_cancelled() { Err(MessageError::Cancelled)?; }
      for entry in this.0.index.store.list()? {
        let last = this.receiver().get_rumor(&entry.last_message_id).await?;
        this.context()?;
        if options.signal.is_cancelled() { Err(MessageError::Cancelled)?; }
        yield WrappedConversationSummary::from_entry(entry, last);
      }
    })
  }
  pub async fn index_conversations(
    &self,
    options: ConversationIndexingOptions,
  ) -> Result<usize, MessageError> {
    let signal = self.context()?;
    bounded_work(&signal, &options.signal, None, async {
      let receiver = self.receiver().clone();
      let mut pages = page_timeline(
        self.message_filters(),
        move |filters| {
          let receiver = receiver.clone();
          async move { receiver.get_rumors(&filters).await }
        },
        TimelinePageOptions {
          since: options.since,
          until: options.until,
          page_size: 500,
        },
      );
      let mut scanned = 0;
      while let Some(event) = pages.next().await {
        Self::record(&self.0.index, &event?)?;
        scanned += 1;
      }
      Ok(scanned)
    })
    .await
  }
  pub async fn upload_file(
    &self,
    file: &MessageBlob,
    options: UploadEncryptedFileOptions,
  ) -> Result<FileMetadataFields, MessageError> {
    let uploader = self
      .0
      .options
      .upload
      .as_ref()
      .ok_or(MessageError::MissingUploader)?;
    let generation = self.context()?;
    bounded_work(
      &generation,
      &options.signal,
      None,
      upload_encrypted_file(file, uploader.as_ref(), options.clone()),
    )
    .await
  }
}

#[cfg(test)]
mod tests;
