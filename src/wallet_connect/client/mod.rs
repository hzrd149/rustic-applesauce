use std::{sync::Arc, time::Duration};

use async_stream::try_stream;
use futures_util::StreamExt;
use parking_lot::Mutex;
use tokio::sync::watch;
use tokio_stream::wrappers::WatchStream;
use tokio_util::sync::CancellationToken;

use super::{
  EventVerifier, NostrPool, WalletConnectError, WalletConnectError::Invalid, helpers::*,
  interop::live_events,
};
use crate::{
  Event, Filter,
  helpers::{CachedEvent, is_hex_key},
  rx::{self, ObservableExt, Rx},
  signers::{PrivateKeySigner, SignerError, verify_event},
  streams::{BoxStream, ShareConfig, Shared},
};

mod calls;
mod payments;

pub use payments::{WaitForPaidInvoice, WaitForPaidOptions};

#[derive(Clone)]
pub struct WalletConnectOptions {
  pub secret: PrivateKeySigner,
  pub relays: Vec<String>,
  pub service: Option<String>,
  pub timeout: Duration,
  pub accept_relay_hint: bool,
  pub auth_state: Option<String>,
  pub verify_event: EventVerifier,
  pub pool: Arc<dyn NostrPool>,
}

impl WalletConnectOptions {
  pub fn new(secret: PrivateKeySigner, relays: Vec<String>, pool: Arc<dyn NostrPool>) -> Self {
    Self {
      secret,
      relays,
      service: None,
      timeout: Duration::from_secs(30),
      accept_relay_hint: true,
      auth_state: None,
      verify_event: Arc::new(verify_event),
      pool,
    }
  }

  pub fn from_json(
    json: &SerializedWalletConnect,
    pool: Arc<dyn NostrPool>,
  ) -> Result<Self, WalletConnectError> {
    let signer = PrivateKeySigner::from_key(&json.secret)?;
    let mut options = Self::new(signer, json.relays.clone(), pool);
    options.service = Some(json.service.clone());
    Ok(options)
  }

  pub fn from_connect_uri(uri: &str, pool: Arc<dyn NostrPool>) -> Result<Self, WalletConnectError> {
    Self::from_json(&parse_wallet_connect_uri(uri)?, pool)
  }
}

#[derive(Clone)]
struct Endpoint {
  service: Option<String>,
  relays: Vec<String>,
}

#[derive(Default)]
struct Announcements {
  // Promote the authenticated announcement only after the new relay read
  // side is attached. Until then an immediate reply could be lost.
  pending: Option<Event>,
  latest: Option<Event>,
}

impl Endpoint {
  fn filters(&self, client: &str) -> Vec<Filter> {
    let addressed = |kinds, authors| Filter {
      kinds: Some(kinds),
      authors,
      tags: [("#p".into(), vec![client.to_owned()])].into(),
      ..Default::default()
    };
    if let Some(service) = &self.service {
      vec![
        addressed(
          vec![
            WALLET_RESPONSE_KIND,
            WALLET_NOTIFICATION_KIND,
            WALLET_LEGACY_NOTIFICATION_KIND,
          ],
          Some(vec![service.clone()]),
        ),
        Filter {
          kinds: Some(vec![WALLET_INFO_KIND]),
          authors: Some(vec![service.clone()]),
          ..Default::default()
        },
      ]
    } else {
      vec![addressed(vec![WALLET_INFO_KIND], None)]
    }
  }
}

#[derive(Clone)]
pub struct WalletConnect {
  signer: Arc<PrivateKeySigner>,
  pool: Arc<dyn NostrPool>,
  verify_event: EventVerifier,
  endpoint: watch::Sender<Endpoint>,
  auth_state: Arc<Mutex<Option<String>>>,
  pub accept_relay_hint: bool,
  pub default_timeout: Duration,
  announcements: Arc<Mutex<Announcements>>,
  events: Shared<Event, SignerError>,
  support: Shared<Option<WalletSupport>, WalletConnectError>,
}

fn event_source(
  pool: Arc<dyn NostrPool>,
  client: String,
  mut endpoint: watch::Receiver<Endpoint>,
  verify: EventVerifier,
  announcements: Arc<Mutex<Announcements>>,
) -> BoxStream<Result<Event, SignerError>> {
  // Capabilities are replayable for this generation only. Payment events
  // must never be replayed to a new subscriber.
  announcements.lock().latest = None;
  Box::pin(try_stream! {
    loop {
      let target = endpoint.borrow_and_update().clone();
      let filters = target.filters(&client);
      let mut source = live_events(pool.clone(), target.relays, filters)?;
      if target.service.is_some() {
        let pending = announcements.lock().pending.take();
        if let Some(info) = pending {
          announcements.lock().latest = Some(info.clone());
          yield info;
        }
      }
      loop {
        let event = tokio::select! {
          biased;
          changed = endpoint.changed() => {
            if changed.is_err() { return; }
            break;
          }
          Some(event) = source.next() => event,
        };
        let event = event?;
        if event.kind == WALLET_INFO_KIND {
          if !verify(&event) {
            continue;
          }
          if target.service.is_some() {
            announcements.lock().latest = Some(event.clone());
          }
        }
        yield event;
      }
    }
  })
}

fn relay_hints(event: &Event) -> Vec<String> {
  let mut hints = event
    .tags
    .iter()
    .filter(|t| t.first().is_some_and(|name| name == "relay"))
    .filter_map(|t| t.get(1))
    .filter(|s| !s.is_empty())
    .cloned()
    .collect::<Vec<_>>();
  if hints.is_empty()
    && let Some(relay) = event
      .tags
      .iter()
      .filter(|t| t.first().is_some_and(|name| name == "p"))
      .filter_map(|tag| tag.get(2))
      .find(|hint| !hint.is_empty())
  {
    hints.push(relay.clone());
  }
  hints.retain(|hint| {
    url::Url::parse(hint).is_ok_and(|url| {
      matches!(url.scheme(), "ws" | "wss") && url.username().is_empty() && url.password().is_none()
    })
  });
  hints
}

impl WalletConnect {
  pub fn new(options: WalletConnectOptions) -> Result<Self, WalletConnectError> {
    if options.service.as_ref().is_some_and(|key| !is_hex_key(key)) {
      return Err(Invalid("invalid wallet service public key"));
    }
    let (endpoint, changes) = watch::channel(Endpoint {
      service: options.service,
      relays: options.relays,
    });
    let announcements = Arc::new(Mutex::new(Announcements::default()));
    let events = Shared::new(
      {
        let pool = options.pool.clone();
        let client = options.secret.public_key();
        let changes = changes.clone();
        let verify = options.verify_event.clone();
        let announcements = announcements.clone();
        move || {
          event_source(
            pool.clone(),
            client.clone(),
            changes.clone(),
            verify.clone(),
            announcements.clone(),
          )
        }
      },
      ShareConfig::default(),
    )
    .expect("validated share config");
    let support = Shared::new(
      {
        let events = events.clone();
        let announcements = announcements.clone();
        move || {
          let mut source = events.events();
          source.activate();
          let announcements = announcements.clone();
          let previous = announcements.lock().latest.clone();
          let changes = changes.clone();
          Box::pin(try_stream! {
            let mut last = None;
            if let Some(event) = previous {
              yield get_wallet_support(&event);
              last = Some(event.id);
            }
            while let Some(item) = source.next().await {
              let event = item?;
              if event.kind == WALLET_INFO_KIND
                && changes.borrow().service.as_ref() == Some(&event.pubkey)
                && announcements.lock().latest.is_some()
                && last.as_ref() != Some(&event.id)
              {
                yield get_wallet_support(&event);
                last = Some(event.id);
              }
            }
          })
        }
      },
      ShareConfig::default().with_replay_latest(),
    )
    .expect("validated share config");

    Ok(Self {
      signer: Arc::new(options.secret),
      pool: options.pool,
      verify_event: options.verify_event,
      endpoint,
      auth_state: Arc::new(Mutex::new(options.auth_state)),
      accept_relay_hint: options.accept_relay_hint,
      default_timeout: if options.timeout.is_zero() {
        Duration::from_secs(30)
      } else {
        options.timeout
      },
      events,
      announcements,
      support,
    })
  }

  pub fn from_json(
    json: &SerializedWalletConnect,
    pool: Arc<dyn NostrPool>,
  ) -> Result<Self, WalletConnectError> {
    Self::new(WalletConnectOptions::from_json(json, pool)?)
  }

  pub fn from_connect_uri(uri: &str, pool: Arc<dyn NostrPool>) -> Result<Self, WalletConnectError> {
    Self::new(WalletConnectOptions::from_connect_uri(uri, pool)?)
  }

  pub fn to_json(&self) -> Result<SerializedWalletConnect, WalletConnectError> {
    let current = self.endpoint.borrow();
    Ok(WalletConnectUri {
      service: current
        .service
        .clone()
        .ok_or(WalletConnectError::Disconnected)?,
      relays: current.relays.clone(),
      secret: self.signer.secret_key_hex(),
      lud16: None,
    })
  }

  pub fn connect_uri(&self) -> Option<String> {
    create_wallet_connect_uri(&self.to_json().ok()?).ok()
  }

  pub fn relays(&self) -> Vec<String> {
    self.endpoint.borrow().relays.clone()
  }

  pub fn secret(&self) -> &PrivateKeySigner {
    &self.signer
  }

  pub fn verify_event(&self, event: &Event) -> bool {
    (self.verify_event)(event)
  }

  pub fn service(&self) -> Option<String> {
    self.endpoint.borrow().service.clone()
  }

  pub fn service_updates(&self) -> Rx<Option<String>> {
    let endpoint = self.endpoint.clone();
    rx::cold(move || WatchStream::new(endpoint.subscribe()).map(|value| value.service))
  }

  pub fn auth_state(&self) -> Option<String> {
    self.auth_state.lock().clone()
  }

  pub fn get_auth_uri(&self, mut parts: WalletAuthUri) -> Result<String, WalletConnectError> {
    let mut state = self.auth_state.lock();
    parts.state = Some(
      state
        .get_or_insert_with(|| hex::encode(rand::random::<[u8; 16]>()))
        .clone(),
    );
    parts.client = self.signer.public_key();
    parts.relays = self.relays();
    create_wallet_auth_uri(&parts)
  }

  pub async fn wait_for_service(&self) -> Result<String, WalletConnectError> {
    self.wait_for_service_until(&CancellationToken::new()).await
  }

  pub async fn wait_for_service_until(
    &self,
    abort: &CancellationToken,
  ) -> Result<String, WalletConnectError> {
    let mut changes = self.endpoint.subscribe();
    if let Some(key) = self.service() {
      return Ok(key);
    }
    if abort.is_cancelled() {
      return Err(WalletConnectError::Aborted);
    }
    let mut events = self.events.events();
    loop {
      tokio::select! {
        biased;
        _ = abort.cancelled() => return Err(WalletConnectError::Empty),
        Some(value) = events.next() => {
          let info = value?;
          if info.kind != WALLET_INFO_KIND
            || self.auth_state().is_some_and(|s| !info.has_tag_value("state", &s))
          {
            continue;
          }
          let hints = relay_hints(&info);
          // All waiters observe one atomic switch. A later announcement cannot
          // overwrite the authenticated service or redirect it to another relay.
          self.endpoint.send_if_modified(|endpoint| {
            if endpoint.service.is_some() {
              return false;
            }
            endpoint.service = Some(info.pubkey.clone());
            self.announcements.lock().pending = Some(info);
            if self.accept_relay_hint && !hints.is_empty() {
              endpoint.relays = hints;
            }
            true
          });
        }
        _ = changes.changed() => {}
      }
      return self.service().ok_or(WalletConnectError::Empty);
    }
  }

  pub fn support(&self) -> Rx<Option<WalletSupport>, WalletConnectError> {
    let shared = self.support.clone();
    rx::try_cold(move || shared.events().map(|item| item.map_err(Into::into)))
  }

  pub fn encryption(&self) -> Rx<WalletConnectEncryptionMethod, WalletConnectError> {
    self.support().map(preferred).into_cloneable_boxed()
  }

  pub async fn get_support(&self) -> Result<Option<WalletSupport>, WalletConnectError> {
    self
      .support
      .events()
      .next()
      .await
      .transpose()?
      .ok_or(WalletConnectError::Empty)
  }

  pub async fn supports_method(&self, method: &str) -> Result<bool, WalletConnectError> {
    Ok(
      self
        .get_support()
        .await?
        .is_some_and(|support| supports_method(&support, method)),
    )
  }

  pub async fn supports_notifications(&self) -> Result<bool, WalletConnectError> {
    Ok(
      self
        .get_support()
        .await?
        .as_ref()
        .is_some_and(supports_notifications),
    )
  }

  pub async fn supports_notification_type(
    &self,
    kind: NotificationType,
  ) -> Result<bool, WalletConnectError> {
    Ok(
      self
        .get_support()
        .await?
        .is_some_and(|support| supports_notification_type(&support, kind)),
    )
  }

  fn notification_stream(&self) -> BoxStream<Result<WalletNotification, WalletConnectError>> {
    let client = self.clone();
    let mut events = self.events.events();
    events.activate();
    Box::pin(try_stream! {
      while let Some(item) = events.next().await {
        let event = item?;
        if !is_valid_wallet_notification(&event) {
          continue;
        }
        if !client.verify_event(&event) {
          Err(Invalid("invalid notification event signature"))?;
        }
        let mut cached = CachedEvent::new(event);
        let notification = unlock_wallet_notification(&mut cached, &*client.signer).await?;
        yield notification.clone();
      }
    })
  }

  pub fn notifications(&self) -> Rx<WalletNotification, WalletConnectError> {
    let client = self.clone();
    rx::try_cold(move || client.notification_stream())
  }

  pub fn notification(&self, kind: NotificationType) -> Rx<Transaction, WalletConnectError> {
    self
      .notifications()
      .filter(move |value| value.notification_type == kind)
      .map(|value| value.notification)
      .into_cloneable_boxed()
  }
}

fn preferred(info: Option<WalletSupport>) -> WalletConnectEncryptionMethod {
  info
    .as_ref()
    .map(get_preferred_encryption)
    .unwrap_or(WalletConnectEncryptionMethod::Nip04)
}
