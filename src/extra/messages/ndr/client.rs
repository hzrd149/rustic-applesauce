use super::conversation::ConversationState;
use super::runtime::{Machine, NdrRuntime};
use super::storage::GuardedStorage;
use super::{
  NdrConversation, NdrConversationSummary, NdrDeliveryState, NdrGroupConversation, NdrGroupRecord,
  NdrHistory, NdrStorage, NdrSubscription, NdrTransport, NdrTransportContext, NdrTransportOptions,
  create_ndr_transport, message::stored_message,
};
use crate::common::helpers::FileMetadataFields;
use crate::extra::messages::{
  MessageBlob, MessageError, MessageFileStorage, MessageFileUploader, MessagePool, MessageStorage,
  UploadEncryptedFileOptions, client::ClientEmojis, upload_encrypted_file,
};
use crate::factory::Emoji;
use crate::helpers::is_hex_key;
use crate::rx::{
  self, BehaviorSubject, ObservableExt, Observer, Rx, Subject, Subscription, Termination,
};
use crate::signers::Signer;
use crate::store::EventStore;
use crate::{Event, Filter};
use lru::LruCache;
use parking_lot::{Mutex, RwLock};
use std::collections::{BTreeMap, HashMap};
use std::num::NonZeroUsize;
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::sync::{Mutex as AsyncMutex, Notify, OnceCell, mpsc};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum NdrClientLifecycle {
  #[default]
  Idle,
  Starting,
  Ready,
  Locked,
  Error,
  Disposed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NdrOperation {
  Start,
  Subscribe,
  Publish,
  Receive,
  Receipt,
  Storage,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NdrClientError {
  pub operation: NdrOperation,
  pub error: MessageError,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NdrDevice {
  pub identity_pubkey: String,
  pub created_at: u64,
  pub current: bool,
  pub label: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NdrRuntimeState {
  pub owner_pubkey: Option<String>,
  pub current_device_pubkey: Option<String>,
  pub registered_devices: Vec<NdrDevice>,
  pub is_current_device_registered: bool,
  pub session_manager_ready: bool,
  pub can_send_private_messages: bool,
}

#[derive(Clone)]
pub struct NdrMessagesClientOptions {
  pub pubkey: String,
  pub signer: Option<Arc<dyn Signer>>,
  pub event_store: EventStore,
  pub pool: Arc<dyn MessagePool>,
  pub relays: Vec<String>,
  pub storage: Arc<dyn NdrStorage>,
  pub fetch_timeout: Option<Duration>,
  pub action_timeout: Option<Duration>,
  pub app_keys_timeout: Duration,
  pub lock_name: Option<String>,
  pub delivered_receipts: bool,
  pub private_group_delivery: bool,
  pub upload: Option<Arc<dyn MessageFileUploader>>,
  pub draft_file_storage: Option<Arc<MessageFileStorage>>,
  pub emojis: Vec<Emoji>,
  pub emoji_stream: Option<Rx<Vec<Emoji>>>,
}

impl NdrMessagesClientOptions {
  pub fn new(
    pubkey: String,
    event_store: EventStore,
    pool: Arc<dyn MessagePool>,
    relays: Vec<String>,
    storage: Arc<dyn NdrStorage>,
  ) -> Self {
    Self {
      lock_name: Some(format!("ndr:{pubkey}")),
      pubkey,
      signer: None,
      event_store,
      pool,
      relays,
      storage,
      fetch_timeout: None,
      action_timeout: None,
      app_keys_timeout: Duration::from_secs(10),
      delivered_receipts: true,
      private_group_delivery: false,
      upload: None,
      draft_file_storage: None,
      emojis: vec![],
      emoji_stream: None,
    }
  }
}

pub(super) struct Client {
  pub options: NdrMessagesClientOptions,
  pub storage: Arc<GuardedStorage>,
  pub transport: NdrTransport,
  pub history: NdrHistory,
  pub closed: CancellationToken,
  pub state: BehaviorSubject<NdrRuntimeState>,
  devices: Rx<Vec<NdrDevice>>,
  summaries: Rx<Vec<NdrConversationSummary>>,
  groups: Rx<Vec<NdrGroupRecord>>,
  pub typing: BehaviorSubject<BTreeMap<String, u64>>,
  pub pending: BehaviorSubject<usize>,
  pub published: Mutex<LruCache<String, ()>>,
  pub machine: RwLock<Option<Machine>>,
  pub transaction: AsyncMutex<()>,
  pub outbound: AsyncMutex<()>,
  pub publish: Arc<Notify>,
  pub subscriptions: Mutex<Vec<(Filter, NdrSubscription)>>,
  pub inbox: mpsc::Sender<Event>,
  receiver: Mutex<Option<mpsc::Receiver<Event>>>,
  lifecycle: BehaviorSubject<NdrClientLifecycle>,
  errors: Subject<NdrClientError>,
  starting: OnceCell<Result<(), MessageError>>,
  emojis: ClientEmojis,
  emoji_subscription: Mutex<Option<Subscription>>,
  conversations: Mutex<HashMap<(bool, String), Arc<ConversationState>>>,
}

impl Client {
  fn teardown(&self) {
    self.storage.release();
    self.emoji_subscription.lock().take();
    let conversations = std::mem::take(&mut *self.conversations.lock());
    for state in conversations.into_values() {
      state.dispose();
    }
    self.subscriptions.lock().clear();
    self.transport.dispose();
    *self.machine.write() = None;
  }
}

impl Drop for Client {
  fn drop(&mut self) {
    self.teardown();
  }
}

#[derive(Clone)]
pub struct NdrMessagesClient(pub(super) Arc<Client>);

impl PartialEq for NdrMessagesClient {
  fn eq(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.0, &other.0)
  }
}

impl Eq for NdrMessagesClient {}

impl NdrMessagesClient {
  pub fn new(mut options: NdrMessagesClientOptions) -> Result<Self, MessageError> {
    if !is_hex_key(&options.pubkey) {
      return Err(MessageError::InvalidPubkey);
    }
    if options.app_keys_timeout.is_zero()
      || tokio::time::Instant::now()
        .checked_add(options.app_keys_timeout)
        .is_none()
    {
      return Err(MessageError::InvalidDeadline);
    }
    let closed = CancellationToken::new();
    let storage = Arc::new(GuardedStorage::new(options.storage.clone(), closed.clone()));
    let errors = Subject::shared();
    let listener = errors.clone();
    let lifetime = closed.clone();
    let transport = create_ndr_transport(
      NdrTransportContext {
        event_store: options.event_store.clone(),
        pool: options.pool.clone(),
        timeout: None,
      },
      NdrTransportOptions {
        owner_pubkey: options.pubkey.clone(),
        signer: options.signer.clone(),
        relays: options.relays.clone(),
        fetch_timeout: options.fetch_timeout,
        action_timeout: options.action_timeout,
        verify_event: None,
        on_subscription_error: Arc::new(move |error| {
          if !lifetime.is_cancelled() {
            let _ = listener.clone().on_next(NdrClientError {
              operation: NdrOperation::Subscribe,
              error,
            });
          }
        }),
      },
    )?;
    let history = NdrHistory::new(storage.clone());
    let state = BehaviorSubject::shared(NdrRuntimeState::default());
    let labels = history.clone();
    let devices = state
      .clone()
      .into_cloneable_boxed()
      .combine_latest(history.changes())
      .map(move |(state, _)| {
        let mut devices = state.registered_devices;
        for device in &mut devices {
          device.label = labels.label(&device.identity_pubkey);
        }
        devices.sort_by_key(|device| device.created_at);
        devices
      })
      .into_cloneable_boxed();
    let chats = history.clone();
    let summaries = history
      .changes()
      .map(move |_| chats.conversations())
      .into_cloneable_boxed();
    let records = history.clone();
    let groups = history
      .changes()
      .map(move |_| records.groups())
      .into_cloneable_boxed();
    let emojis = ClientEmojis::default();
    let emoji_stream = options
      .emoji_stream
      .take()
      .unwrap_or_else(|| rx::of(std::mem::take(&mut options.emojis)));
    let emoji_subscription = Mutex::new(Some(emojis.observe(emoji_stream)));
    let (inbox, receiver) = mpsc::channel(1024);
    Ok(Self(Arc::new(Client {
      options,
      storage,
      transport,
      history,
      closed,
      errors,
      emojis,
      emoji_subscription,
      lifecycle: BehaviorSubject::shared(NdrClientLifecycle::Idle),
      state,
      devices: rx::share_replay(devices, 1, true),
      summaries: rx::share_replay(summaries, 1, true),
      groups: rx::share_replay(groups, 1, true),
      typing: BehaviorSubject::shared(BTreeMap::new()),
      pending: BehaviorSubject::shared(0),
      published: Mutex::new(LruCache::new(
        NonZeroUsize::new(500).expect("positive cache size"),
      )),
      machine: RwLock::default(),
      transaction: AsyncMutex::new(()),
      outbound: AsyncMutex::new(()),
      publish: Arc::new(Notify::new()),
      subscriptions: Mutex::default(),
      inbox,
      receiver: Mutex::new(Some(receiver)),
      starting: OnceCell::new(),
      conversations: Mutex::default(),
    })))
  }

  pub fn pubkey(&self) -> &str {
    &self.0.options.pubkey
  }
  pub fn signer(&self) -> Option<&Arc<dyn Signer>> {
    self.0.options.signer.as_ref()
  }
  pub fn relays(&self) -> &[String] {
    &self.0.options.relays
  }
  pub fn runtime(&self) -> NdrRuntime {
    NdrRuntime(self.clone())
  }
  pub fn transport(&self) -> &NdrTransport {
    &self.0.transport
  }
  pub fn history(&self) -> &NdrHistory {
    &self.0.history
  }
  pub fn emojis(&self) -> Vec<Emoji> {
    self.0.emojis.current()
  }
  pub fn lifecycle(&self) -> Rx<NdrClientLifecycle> {
    self.0.lifecycle.clone().into_cloneable_boxed()
  }
  pub fn state(&self) -> Rx<NdrRuntimeState> {
    self.0.state.clone().into_cloneable_boxed()
  }
  pub fn errors(&self) -> Rx<NdrClientError> {
    self.0.errors.clone().into_cloneable_boxed()
  }
  pub fn pending_publications(&self) -> Rx<usize> {
    self.0.pending.clone().into_cloneable_boxed()
  }
  pub fn typing_deadlines(&self) -> Rx<BTreeMap<String, u64>> {
    self.0.typing.clone().into_cloneable_boxed()
  }

  pub fn devices(&self) -> Rx<Vec<NdrDevice>> {
    self.0.devices.clone()
  }

  pub fn conversations(&self) -> Rx<Vec<NdrConversationSummary>> {
    self.0.summaries.clone()
  }

  pub fn groups(&self) -> Rx<Vec<NdrGroupRecord>> {
    self.0.groups.clone()
  }

  pub fn is_disposed(&self) -> bool {
    self.0.closed.is_cancelled()
  }

  pub(super) fn active(&self) -> Result<(), MessageError> {
    if self.is_disposed() {
      Err(MessageError::Disposed)
    } else {
      Ok(())
    }
  }

  pub fn report(&self, operation: NdrOperation, error: MessageError) {
    if !self.is_disposed() {
      let _ = self
        .0
        .errors
        .clone()
        .on_next(NdrClientError { operation, error });
    }
  }

  pub fn draft_storage(&self) -> Arc<dyn MessageStorage> {
    self.0.storage.clone()
  }

  pub fn draft_file_storage(&self) -> Option<Arc<MessageFileStorage>> {
    self.0.options.draft_file_storage.clone()
  }

  pub async fn store_sent(&self, conversation_id: &str, rumor: &Event) -> Result<(), MessageError> {
    let published = self.0.published.lock().contains(&rumor.id);
    let delivery = if published {
      NdrDeliveryState::Published
    } else {
      NdrDeliveryState::Queued
    };
    let message = stored_message(
      rumor,
      conversation_id,
      self.pubkey(),
      self.0.state.value().current_device_pubkey,
      delivery,
    );
    self.history().add_message(message).await?;
    // A concurrent retry may have crossed the storage write.
    if !published && self.0.published.lock().contains(&rumor.id) {
      self
        .history()
        .advance_delivery(&rumor.id, NdrDeliveryState::Published)
        .await?;
    }
    Ok(())
  }

  pub async fn upload_file(
    &self,
    file: &MessageBlob,
    options: UploadEncryptedFileOptions,
  ) -> Result<FileMetadataFields, MessageError> {
    self.active()?;
    let uploader = self
      .0
      .options
      .upload
      .as_deref()
      .ok_or(MessageError::MissingUploader)?;
    upload_encrypted_file(file, uploader, options).await
  }

  pub async fn set_device_label(
    &self,
    identity: &str,
    label: Option<&str>,
  ) -> Result<(), MessageError> {
    self
      .history()
      .set_label(
        identity,
        label
          .map(str::trim)
          .filter(|label| !label.is_empty())
          .map(str::to_owned),
      )
      .await
  }

  pub(super) fn chat_state(&self, group: bool, id: &str) -> Arc<ConversationState> {
    let mut conversations = self.0.conversations.lock();
    if self.is_disposed() {
      let state = Arc::new(ConversationState::new(self, id));
      state.dispose();
      return state;
    }
    conversations
      .entry((group, id.to_owned()))
      .or_insert_with(|| Arc::new(ConversationState::new(self, id)))
      .clone()
  }

  pub fn conversation(&self, peer: &str) -> NdrConversation {
    NdrConversation::new(self.clone(), peer)
  }
  pub fn group(&self, id: &str) -> NdrGroupConversation {
    NdrGroupConversation::new(self.clone(), id)
  }

  pub async fn start(&self) -> Result<(), MessageError> {
    self.active()?;
    self
      .0
      .starting
      .get_or_init(|| async {
        let result = self.initialize().await;
        if let Err(error) = &result {
          if !self.is_disposed() {
            if self.0.lifecycle.value() != NdrClientLifecycle::Locked {
              let _ = self.0.lifecycle.clone().on_next(NdrClientLifecycle::Error);
            }
            self.report(NdrOperation::Start, error.clone());
          }
          self.0.teardown();
        }
        result
      })
      .await
      .clone()
  }

  async fn initialize(&self) -> Result<(), MessageError> {
    let _ = self
      .0
      .lifecycle
      .clone()
      .on_next(NdrClientLifecycle::Starting);
    if let Some(name) = &self.0.options.lock_name
      && !self.0.storage.acquire(name).await?
    {
      let _ = self.0.lifecycle.clone().on_next(NdrClientLifecycle::Locked);
      return Err(MessageError::Ndr(
        "NDR for this account is open in another client".into(),
      ));
    }
    self.history().restore().await?;
    self.active()?;
    self.runtime().initialize().await?;
    self.active()?;
    let weak = Arc::downgrade(&self.0);
    let closed = self.0.closed.clone();
    let inbox = self
      .0
      .receiver
      .lock()
      .take()
      .expect("single initialization");
    let period = Duration::from_secs(30);
    let retry = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
    tokio::spawn(Self::publisher(
      weak.clone(),
      closed.clone(),
      self.0.publish.clone(),
      retry,
    ));
    tokio::spawn(Self::background(weak, closed, inbox));
    let _ = self.0.lifecycle.clone().on_next(NdrClientLifecycle::Ready);
    Ok(())
  }

  async fn publisher(
    weak: Weak<Client>,
    closed: CancellationToken,
    publish: Arc<Notify>,
    mut retry: tokio::time::Interval,
  ) {
    retry.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
      let refresh = tokio::select! {
        biased;
        _ = closed.cancelled() => break,
        _ = publish.notified() => false,
        _ = retry.tick() => true,
      };
      let Some(inner) = weak.upgrade() else { break };
      let client = Self(inner);
      let result = if refresh && client.runtime().repair_due() {
        client.retry_publications().await
      } else if client.0.pending.value() > 0 {
        client.runtime().flush().await
      } else {
        continue;
      };
      if let Err(error) = result {
        client.report(NdrOperation::Storage, error);
      }
    }
  }

  async fn background(
    weak: Weak<Client>,
    closed: CancellationToken,
    mut inbox: mpsc::Receiver<Event>,
  ) {
    let mut expiry = tokio::time::interval(Duration::from_secs(60));
    expiry.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    expiry.tick().await;
    loop {
      let input = tokio::select! {
        biased;
        _=closed.cancelled()=>break,
        _=expiry.tick()=>None,
        Some(event)=inbox.recv()=>Some(event),
      };
      let Some(inner) = weak.upgrade() else { break };
      let client = Self(inner);
      if let Some(event) = input {
        if let Err(error) = client.runtime().receive(event).await {
          client.report(NdrOperation::Receive, error);
        }
      } else if let Err(error) = client.history().purge_expired().await {
        client.report(NdrOperation::Storage, error);
      }
    }
  }

  pub fn dispose(&self) {
    if self.0.lifecycle.value() != NdrClientLifecycle::Disposed {
      self.0.teardown();
      let _ = self
        .0
        .lifecycle
        .clone()
        .on_next(NdrClientLifecycle::Disposed);
      self.0.errors.clone().on_termination(Termination::Completed);
    }
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::extra::messages::tests::signed;

  #[tokio::test]
  async fn ndr_workers_exit_if_the_client_vanishes_before_the_cancellation_signal() {
    let wake = Arc::new(Notify::new());
    wake.notify_one();
    let closed = CancellationToken::new();
    let retry = tokio::time::interval(Duration::from_secs(30));
    let (sender, inbox) = mpsc::channel(1);
    sender
      .try_send(signed(1, 1, 1, "late", vec![]).await)
      .unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
      tokio::join!(
        NdrMessagesClient::publisher(Weak::new(), closed.clone(), wake, retry),
        NdrMessagesClient::background(Weak::new(), closed.clone(), inbox)
      );
    })
    .await
    .unwrap();
    assert!(sender.is_closed());
    assert!(!closed.is_cancelled());
  }
}
