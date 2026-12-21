use super::*;
use crate::extra::messages::{
  MessageBlob, MessageError, MessagePool,
  tests::{signed, signer},
};
use crate::factory::{Emoji, EventTemplate};
use crate::helpers::{get_tag_value, unix_now};
use crate::rx::{self, BehaviorSubject, ObservableExt, Observer, Rx, Subject};
use crate::signers::verify_event;
use crate::store::EventStore;
use crate::{Event, Filter};
use async_trait::async_trait;
use futures_util::StreamExt;
use nostr_double_ratchet as ndr;
use parking_lot::Mutex;
use std::sync::{
  Arc,
  atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::Duration;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

pub(super) struct TestRelay {
  pub(super) events: Mutex<Vec<Event>>,
  updates: Subject<Event, MessageError>,
  rejected: Mutex<Vec<Event>>,
  pub(super) offline: AtomicBool,
  pub(super) fail_fetch: AtomicBool,
  pub(super) fail_store: AtomicBool,
  pub(super) fail_invite: AtomicBool,
  pending_fetch: AtomicBool,
  fail_subscribe: AtomicBool,
  pub(super) reply: Mutex<std::collections::VecDeque<Vec<Event>>>,
  pub(super) hold: AtomicBool,
  pub(super) started: Notify,
  pub(super) resume: Notify,
}

impl Default for TestRelay {
  fn default() -> Self {
    Self {
      events: Mutex::default(),
      updates: Subject::shared(),
      rejected: Mutex::default(),
      offline: AtomicBool::new(false),
      fail_fetch: AtomicBool::new(false),
      fail_store: AtomicBool::new(false),
      fail_invite: AtomicBool::new(false),
      pending_fetch: AtomicBool::new(false),
      fail_subscribe: AtomicBool::new(false),
      reply: Mutex::default(),
      hold: AtomicBool::new(false),
      started: Notify::new(),
      resume: Notify::new(),
    }
  }
}

#[async_trait]
impl MessagePool for TestRelay {
  fn request(&self, _: Vec<String>, filters: Vec<Filter>) -> Rx<Event, MessageError> {
    if self.fail_store.load(Ordering::SeqCst)
      || (self.fail_invite.load(Ordering::SeqCst)
        && filters
          .iter()
          .any(|filter| filter.kinds.as_deref() == Some(&[30078])))
    {
      return rx::throw_error(MessageError::Storage);
    }
    if self.fail_fetch.load(Ordering::SeqCst) {
      return rx::throw_error(MessageError::Relay);
    }
    if self.pending_fetch.load(Ordering::SeqCst) {
      return rx::never().with_error_type().into_cloneable_boxed();
    }
    if let Some(events) = self.reply.lock().pop_front() {
      return rx::from_iter(events)
        .with_error_type()
        .into_cloneable_boxed();
    }
    let events = self
      .events
      .lock()
      .iter()
      .filter(|e| filters.iter().any(|f| f.matches(*e)))
      .cloned()
      .collect::<Vec<_>>();
    rx::from_iter(events)
      .with_error_type()
      .into_cloneable_boxed()
  }

  fn subscription(&self, relays: Vec<String>, filters: Vec<Filter>) -> Rx<Event, MessageError> {
    if self.fail_subscribe.load(Ordering::SeqCst) {
      return rx::throw_error(MessageError::Relay);
    }
    let stored = self.request(relays, filters.clone());
    let live = self
      .updates
      .clone()
      .filter(move |event| filters.iter().any(|filter| filter.matches(event)));
    stored.merge(live).into_cloneable_boxed()
  }

  async fn publish(&self, _: Vec<String>, event: Event) -> Result<(), MessageError> {
    assert!(verify_event(&event));
    if self.hold.swap(false, Ordering::SeqCst) {
      self.started.notify_one();
      self.resume.notified().await;
    }
    if self.offline.load(Ordering::SeqCst) {
      self.rejected.lock().push(event);
      return Err(MessageError::Rejected);
    }
    {
      let mut stored = self.events.lock();
      if (30000..40000).contains(&event.kind) {
        stored.retain(|prior| {
          prior.pubkey != event.pubkey
            || prior.kind != event.kind
            || get_tag_value(prior, "d") != get_tag_value(&event, "d")
            || prior.created_at > event.created_at
        });
      }
      stored.push(event.clone());
    }
    let _ = self.updates.clone().on_next(event);
    Ok(())
  }
}

struct Upload;
#[async_trait]
impl MessageFileUploader for Upload {
  async fn upload(
    &self,
    blob: MessageBlob,
    _: CancellationToken,
  ) -> Result<UploadedFile, MessageError> {
    assert_ne!(&*blob.bytes, b"image contents");
    Ok(UploadedFile {
      url: "https://files.example.com/image".into(),
      fallback: vec![],
    })
  }
}

fn blob() -> MessageBlob {
  MessageBlob {
    bytes: Arc::from(&b"image contents"[..]),
    mime_type: "image/png".into(),
  }
}

fn options(relay: &Arc<TestRelay>, id: u8) -> NdrMessagesClientOptions {
  let signer = signer(id);
  let mut options = NdrMessagesClientOptions::new(
    signer.public_key(),
    EventStore::new(),
    relay.clone(),
    vec!["wss://ndr.example.com/".into()],
    Arc::new(MemoryNdrStorage::default()),
  );
  options.signer = Some(signer);
  options.upload = Some(Arc::new(Upload));
  options.lock_name = None;
  options
}

pub(super) fn new_client(relay: &Arc<TestRelay>, id: u8) -> NdrMessagesClient {
  NdrMessagesClient::new(options(relay, id)).unwrap()
}

pub(super) fn chat(content: &str) -> NdrSendRequest {
  NdrSendRequest {
    content: content.into(),
    ..Default::default()
  }
}

fn wave(path: &str) -> Emoji {
  Emoji {
    shortcode: "wave".into(),
    url: format!("https://example.com/{path}"),
    address: None,
  }
}

async fn value<T: Send + 'static>(source: Rx<T>) -> T {
  tokio::time::timeout(Duration::from_secs(3), rx::first_value_from(source))
    .await
    .unwrap()
    .unwrap()
}

pub(super) async fn until<T: Send + 'static>(source: Rx<T>, predicate: impl Fn(&T) -> bool) -> T {
  let mut values = rx::latest(source);
  tokio::time::timeout(Duration::from_secs(3), async {
    loop {
      let current = values
        .next()
        .await
        .expect("observable ended before expected state");
      if predicate(&current) {
        return current;
      }
    }
  })
  .await
  .unwrap()
}

pub(super) async fn wait_message(
  source: Rx<Vec<NdrMessage>>,
  id: &str,
  delivery: NdrDeliveryState,
) -> NdrMessage {
  let messages = until(source, |items| {
    items
      .iter()
      .any(|msg| msg.id == id && msg.delivery == delivery)
  })
  .await;
  messages.into_iter().find(|msg| msg.id == id).unwrap()
}

pub(super) async fn register(client: &NdrMessagesClient) {
  client.start().await.unwrap();
  let prepared = client.prepare_registration(None).await.unwrap();
  client
    .publish_registration(prepared, Some("Test device"))
    .await
    .unwrap();
}

#[tokio::test]
async fn ndr_registration_updates_roster_observers_labels_and_lifecycle() {
  let relay = Arc::new(TestRelay::default());
  let client = new_client(&relay, 1);
  assert!(client == client.clone());
  assert!(client != new_client(&relay, 1));
  assert_eq!(client.pubkey(), signer(1).public_key());
  assert!(client.signer().is_some());
  assert_eq!(client.relays(), ["wss://ndr.example.com/"]);
  assert_eq!(value(client.lifecycle()).await, NdrClientLifecycle::Idle);
  assert!(!value(client.state()).await.session_manager_ready);
  assert!(value(client.devices()).await.is_empty());
  assert!(value(client.groups()).await.is_empty());
  assert!(value(client.conversations()).await.is_empty());
  assert!(value(client.typing_deadlines()).await.is_empty());
  assert_eq!(value(client.pending_publications()).await, 0);
  assert_eq!(client.start().await, Ok(()));
  assert_eq!(client.start().await, Ok(()));
  assert_eq!(value(client.lifecycle()).await, NdrClientLifecycle::Ready);
  assert_eq!(
    client.runtime().get_state().owner_pubkey.as_deref(),
    Some(client.pubkey())
  );
  assert!(client.runtime().get_state().current_device_pubkey.is_some());
  let prepared = client.prepare_registration(Some("Preview")).await.unwrap();
  let device = prepared.new_device_identity.clone();
  assert_eq!(prepared.event.kind, u64::from(ndr::APP_KEYS_EVENT_KIND));
  assert_eq!(prepared.event.pubkey, client.pubkey());
  assert!(prepared.event.sig.is_empty());
  assert_eq!(prepared.device_label.as_deref(), Some("Preview"));
  let mut changed = prepared.clone();
  changed.event.content = "other".into();
  assert_eq!(
    client.publish_registration(changed, None).await,
    Err(MessageError::InvalidData)
  );
  let mut changed = prepared.clone();
  changed.new_device_identity = signer(3).public_key();
  assert_eq!(
    client.publish_registration(changed, None).await,
    Err(MessageError::InvalidData)
  );
  client
    .publish_registration(prepared.clone(), Some(" Test device "))
    .await
    .unwrap();
  assert_eq!(
    client.publish_registration(prepared, None).await,
    Err(MessageError::InvalidData)
  );
  let devices = value(client.devices()).await;
  assert_eq!(devices.len(), 1);
  assert!(devices[0].current);
  assert_eq!(devices[0].identity_pubkey, device);
  assert_eq!(devices[0].label.as_deref(), Some("Test device"));
  assert_eq!(
    client.history().label(&device).as_deref(),
    Some("Test device")
  );
  let roster = client
    .transport()
    .nostr_fetch(runtime::roster_filter(vec![client.pubkey().to_owned()]))
    .await
    .unwrap();
  assert_eq!(roster.len(), 1);
  assert_eq!(roster[0].pubkey, client.pubkey());
  assert!(value(client.state()).await.is_current_device_registered);
  assert!(client.runtime().get_state().can_send_private_messages);
  client.set_device_label(&device, Some("  ")).await.unwrap();
  assert_eq!(value(client.devices()).await[0].label, None);
  let extra = signer(4).public_key();
  client
    .runtime()
    .register_device_identity(&extra, Some("other device"))
    .await
    .unwrap();
  assert_eq!(value(client.devices()).await.len(), 2);
  client.revoke_device(&extra).await.unwrap();
  assert_eq!(value(client.devices()).await.len(), 1);
  let invites = || {
    relay
      .events
      .lock()
      .iter()
      .find(|event| event.kind == u64::from(ndr::INVITE_EVENT_KIND))
      .unwrap()
      .id
      .clone()
  };
  let original = invites();
  client.republish_invite().await.unwrap();
  assert_eq!(invites(), original);
  client.rotate_invite().await.unwrap();
  assert_ne!(invites(), original);
  let mut errors = watch_errors(&client);
  client.report(NdrOperation::Storage, MessageError::Storage);
  assert_eq!(
    errors.next().await,
    Some(NdrClientError {
      operation: NdrOperation::Storage,
      error: MessageError::Storage
    })
  );
  client.dispose();
  client.dispose();
  client.report(NdrOperation::Publish, MessageError::Relay);
  assert!(errors.next().await.is_none());
  assert!(client.is_disposed());
  assert_eq!(
    value(client.lifecycle()).await,
    NdrClientLifecycle::Disposed
  );
  assert_eq!(
    client.set_device_label(&device, Some("late")).await,
    Err(MessageError::Disposed)
  );
  assert_eq!(client.start().await, Err(MessageError::Disposed));
  assert_eq!(
    client.retry_publications().await,
    Err(MessageError::Disposed)
  );
}
mod account;
mod direct;
mod drafts;
mod errors;
mod group;
mod storage;
pub(super) fn watch_errors(
  client: &NdrMessagesClient,
) -> crate::streams::BoxStream<NdrClientError> {
  use futures_util::FutureExt;
  let mut errors = rx::latest(client.errors());
  assert!(errors.next().now_or_never().is_none());
  errors
}
mod incoming;
