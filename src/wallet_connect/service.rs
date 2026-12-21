use std::{collections::HashMap, future::Future, sync::Arc};

use futures_util::{StreamExt, future::BoxFuture};
use indexmap::IndexMap;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::task::JoinHandle;

use super::{
  EventVerifier, NostrPool, WalletConnectError, WalletConnectError::Invalid, factories::*,
  helpers::*, interop::live_events,
};
use crate::{
  Event, Filter,
  helpers::{CachedEvent, get_tag_value, is_hex_key, unix_now},
  rx::{ObservableExt, Observer, Rx, Subject},
  signers::{PrivateKeySigner, Signer, verify_event},
};

pub type WalletMethodHandler =
  Arc<dyn Fn(Value) -> BoxFuture<'static, Result<Value, WalletBaseError>> + Send + Sync>;
pub type WalletServiceHandlers = IndexMap<String, WalletMethodHandler>;
pub type WalletServiceInfo = WalletInfo;
pub type WalletInfoHandler =
  Arc<dyn Fn() -> BoxFuture<'static, Result<WalletServiceInfo, WalletBaseError>> + Send + Sync>;
pub type WalletAuthPolicy =
  Arc<dyn Fn(&WalletAuthUri) -> Result<(), WalletBaseError> + Send + Sync>;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SerializedWalletService {
  pub client: String,
  pub relays: Vec<String>,
}

pub struct WalletServiceOptions {
  pub relays: Vec<String>,
  pub signer: Arc<dyn Signer>,
  pub secret: Option<PrivateKeySigner>,
  pub client: Option<String>,
  pub state: Option<String>,
  pub verify_event: EventVerifier,
  pub get_info: Option<WalletInfoHandler>,
  pub handlers: WalletServiceHandlers,
  pub notifications: Option<Vec<NotificationType>>,
  pub pool: Arc<dyn NostrPool>,
  // Application wallets must provision budget and isolation rules in their
  // payment backend before accepting a connection that asks for either.
  pub apply_policy: Option<WalletAuthPolicy>,
}

impl WalletServiceOptions {
  pub fn new(signer: Arc<dyn Signer>, relays: Vec<String>, pool: Arc<dyn NostrPool>) -> Self {
    Self {
      signer,
      relays,
      pool,
      secret: None,
      client: None,
      state: None,
      verify_event: Arc::new(verify_event),
      get_info: None,
      handlers: IndexMap::new(),
      notifications: None,
      apply_policy: None,
    }
  }

  pub fn with_handler<F, Fut>(mut self, method: impl Into<String>, handler: F) -> Self
  where
    F: Fn(Value) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Value, WalletBaseError>> + Send + 'static,
  {
    self.handlers.insert(
      method.into(),
      Arc::new(move |params| Box::pin(handler(params))),
    );
    self
  }

  pub fn with_method<M, F, Fut>(self, handler: F) -> Self
  where
    M: WalletMethod + serde::de::DeserializeOwned,
    M::Response: Serialize,
    F: Fn(M) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<M::Response, WalletBaseError>> + Send + 'static,
  {
    let handler = Arc::new(handler);
    self.with_handler(M::NAME, move |params| {
      let handler = handler.clone();
      async move {
        let params = serde_json::from_value(params)
          .map_err(|_| create_wallet_error(WalletErrorCode::Other, "Invalid wallet parameters"))?;
        serde_json::to_value(handler(params).await?)
          .map_err(|_| create_wallet_error(WalletErrorCode::Internal, "Invalid wallet result"))
      }
    })
  }
}

struct Service {
  relays: Vec<String>,
  signer: Arc<dyn Signer>,
  client: String,
  state: Option<String>,
  expires_at: Option<u64>,
  pool: Arc<dyn NostrPool>,
  verify: EventVerifier,
  handlers: WalletServiceHandlers,
  get_info: Option<WalletInfoHandler>,
  support: WalletSupport,
  errors: Subject<WalletConnectError>,
  seen: Mutex<HashMap<String, u64>>,
}

pub struct WalletService {
  inner: Arc<Service>,
  secret: Option<PrivateKeySigner>,
  pubkey: Option<String>,
  task: Option<JoinHandle<()>>,
}

impl WalletService {
  pub fn new(options: WalletServiceOptions) -> Result<Self, WalletConnectError> {
    Self::build(options, None)
  }

  fn build(
    options: WalletServiceOptions,
    expires_at: Option<u64>,
  ) -> Result<Self, WalletConnectError> {
    let mut encryption = Vec::new();
    if options.signer.supports_nip04() {
      encryption.push(WalletConnectEncryptionMethod::Nip04);
    }
    if options.signer.supports_nip44() {
      encryption.push(WalletConnectEncryptionMethod::Nip44V2);
    }
    if encryption.is_empty() {
      return Err(Invalid("no encryption methods supported by signer"));
    }
    let (secret, client) = match (options.secret, options.client) {
      (Some(secret), _) => {
        let client = secret.public_key();
        (Some(secret), client)
      }
      (None, Some(client)) => (None, client),
      (None, None) => {
        let secret = PrivateKeySigner::new();
        let client = secret.public_key();
        (Some(secret), client)
      }
    };
    if !is_hex_key(&client) {
      return Err(Invalid("invalid wallet client public key"));
    }

    let mut methods: Vec<_> = options.handlers.keys().cloned().collect();
    if !options.handlers.contains_key("get_info") {
      methods.push("get_info".to_owned());
    }
    let support = WalletSupport {
      methods,
      encryption,
      notifications: options.notifications,
    };
    Ok(Self {
      inner: Arc::new(Service {
        relays: options.relays,
        signer: options.signer,
        client,
        state: options.state,
        expires_at,
        pool: options.pool,
        verify: options.verify_event,
        handlers: options.handlers,
        get_info: options.get_info,
        support,
        errors: Subject::shared(),
        seen: Mutex::new(HashMap::new()),
      }),
      secret,
      pubkey: None,
      task: None,
    })
  }

  pub fn from_auth_uri(
    uri: &str,
    options: WalletServiceOptions,
    override_relay: Option<String>,
  ) -> Result<Self, WalletConnectError> {
    Self::from_auth_parts(parse_wallet_auth_uri(uri)?, options, override_relay)
  }

  pub fn from_auth_uri_with_selector(
    uri: &str,
    options: WalletServiceOptions,
    select: impl FnOnce(&[String]) -> String,
  ) -> Result<Self, WalletConnectError> {
    let parts = parse_wallet_auth_uri(uri)?;
    let selected = select(&parts.relays);
    Self::from_auth_parts(parts, options, Some(selected))
  }

  pub fn from_auth_parts(
    parts: WalletAuthUri,
    mut options: WalletServiceOptions,
    override_relay: Option<String>,
  ) -> Result<Self, WalletConnectError> {
    validate_wallet_auth_uri(&parts)?;
    if parts
      .methods
      .iter()
      .any(|name| name != "get_info" && !options.handlers.contains_key(name))
    {
      return Err(Invalid("requested wallet method is unavailable"));
    }
    if let Some(apply) = &options.apply_policy {
      apply(&parts)?;
    } else if parts.max_amount.is_some() || parts.isolated == Some(true) {
      return Err(Invalid(
        "wallet backend must enforce the requested authorization policy",
      ));
    }
    options.handlers.retain(|name, _| {
      name == "get_info" || parts.methods.contains(name) || parts.optional_methods.contains(name)
    });
    if let Some(notifications) = &mut options.notifications {
      notifications.retain(|kind| parts.notifications.iter().any(|s| s == kind.as_str()));
    }
    options.secret = None;
    options.client = Some(parts.client);
    options.state = parts.state;
    options.relays = override_relay
      .map(|relay| vec![relay])
      .unwrap_or(parts.relays);
    Self::build(options, parts.expires_at)
  }

  pub fn client(&self) -> &str {
    &self.inner.client
  }

  pub fn verify_event(&self, event: &Event) -> bool {
    (self.inner.verify)(event)
  }

  pub fn get_info(&self) -> Option<&WalletInfoHandler> {
    self.inner.get_info.as_ref()
  }

  pub fn state(&self) -> Option<&str> {
    self.inner.state.as_deref()
  }

  pub fn pubkey(&self) -> Option<&str> {
    self.pubkey.as_deref()
  }

  pub fn relays(&self) -> &[String] {
    &self.inner.relays
  }

  pub fn errors(&self) -> Rx<WalletConnectError> {
    self.inner.errors.clone().into_cloneable_boxed()
  }

  pub fn is_running(&self) -> bool {
    self.task.as_ref().is_some_and(|task| !task.is_finished())
  }

  pub fn get_connect_uri(&self) -> Result<String, WalletConnectError> {
    let secret = self
      .secret
      .as_ref()
      .ok_or(Invalid("service was not created with a secret"))?;
    let pubkey = self.pubkey().ok_or(Invalid("service is not running"))?;
    create_wallet_connect_uri(&WalletConnectUri {
      service: pubkey.to_owned(),
      relays: self.relays().to_vec(),
      secret: secret.secret_key_hex(),
      lud16: None,
    })
  }

  pub async fn start(&mut self) -> Result<(), WalletConnectError> {
    if self.is_running() {
      return Ok(());
    }
    let service = self.inner.clone();
    let pubkey = service.signer.get_public_key().await?;
    let filter = Filter {
      kinds: Some(vec![WALLET_REQUEST_KIND]),
      authors: Some(vec![service.client.clone()]),
      tags: [("#p".into(), vec![pubkey.clone()])].into(),
      ..Default::default()
    };
    let events = live_events(service.pool.clone(), service.relays.clone(), vec![filter])?;
    let hint = match service.relays.as_slice() {
      [relay] => Some(relay.as_str()),
      _ => None,
    };
    let info = WalletInfoFactory::create(
      &service.support,
      Some(&service.client),
      hint,
      service.state.as_deref(),
    )
    .sign_with(service.signer.clone())
    .await?;
    // Advertise only after acquiring the read side. On failure the local
    // stream drops and the service can be started again.
    service.pool.publish(&service.relays, info).await?;
    self.pubkey = Some(pubkey.clone());
    self.task = Some(tokio::spawn(events.for_each_concurrent(16, move |item| {
      let service = service.clone();
      let pubkey = pubkey.clone();
      async move {
        let result = match item {
          Ok(event) => service.handle(event, &pubkey).await,
          Err(error) => Err(error.into()),
        };
        if let Err(error) = result {
          let _ = service.errors.clone().on_next(error);
        }
      }
    })));
    Ok(())
  }

  pub fn stop(&mut self) {
    if let Some(task) = self.task.take() {
      task.abort();
    }
    self.pubkey = None;
  }

  pub async fn notify(
    &self,
    kind: NotificationType,
    notification: Transaction,
    legacy: bool,
  ) -> Result<(), WalletConnectError> {
    let service = &self.inner;
    if !supports_notification_type(&service.support, kind) || service.expired() {
      return Err(Invalid("notification is not authorized"));
    }
    let payload = WalletNotification {
      notification_type: kind,
      notification,
    };
    let factory = if legacy {
      WalletLegacyNotificationFactory::create(&service.client, payload).into_factory()
    } else {
      WalletNotificationFactory::create(&service.client, payload).into_factory()
    };
    let event = factory.sign_with(service.signer.clone()).await?;
    service.pool.publish(&service.relays, event).await?;
    Ok(())
  }
}

impl Drop for WalletService {
  fn drop(&mut self) {
    self.stop();
  }
}

impl Service {
  fn expired(&self) -> bool {
    self.expires_at.is_some_and(|ts| ts <= unix_now())
  }

  // Signed requests can arrive over multiple relays and after reconnects.
  // Never evict an unexpired ID to admit more work. This guard also survives
  // stop/start on the same service instance.
  fn admit(&self, event: &Event) -> Result<bool, WalletConnectError> {
    let now = unix_now();
    let until = event.created_at.saturating_add(300);
    if until < now
      || event.created_at > now.saturating_add(60)
      || is_wallet_request_expired(event)
      || self.expired()
    {
      return Ok(false);
    }
    let mut seen = self.seen.lock();
    if seen.contains_key(&event.id) {
      return Ok(false);
    }
    if seen.len() >= 4096 {
      seen.retain(|_, expiry| *expiry >= now);
      if seen.len() >= 4096 {
        return Err(Invalid("wallet request replay cache full"));
      }
    }
    seen.insert(event.id.clone(), until);
    Ok(true)
  }

  async fn run_method(&self, request: WalletRequest) -> Result<Value, WalletBaseError> {
    if let Some(handler) = self.handlers.get(&request.method) {
      return handler(request.params).await;
    }
    if request.method == "get_info" {
      let mut info = match &self.get_info {
        Some(get) => get().await?,
        None => WalletInfo::default(),
      };
      info.methods.clone_from(&self.support.methods);
      info.notifications.clone_from(&self.support.notifications);
      info.encryption.clone_from(&self.support.encryption);
      return Ok(serde_json::to_value(info).expect("wallet info contains only JSON-native fields"));
    }
    Err(create_wallet_error(
      WalletErrorCode::NotImplemented,
      format!("Method {} not supported", request.method),
    ))
  }

  async fn handle(&self, event: Event, pubkey: &str) -> Result<(), WalletConnectError> {
    if !is_valid_wallet_request(&event)
      || get_wallet_request_service_pubkey(&event) != Some(pubkey)
      || event.pubkey != self.client
      || !(self.verify)(&event)
      || !self.admit(&event)?
    {
      return Ok(());
    }
    if get_tag_value(&event, "expiration").is_some()
      && get_wallet_request_expiration(&event).is_none()
    {
      return Err(Invalid("malformed wallet request expiration"));
    }
    let method = get_wallet_request_encryption(&event);
    if !supports_encryption(&self.support, method)
      || get_tag_value(&event, "encryption").is_some_and(|value| value != method.as_str())
    {
      return Err(Invalid("unsupported wallet request encryption"));
    }
    let mut event = CachedEvent::new(event);
    let request = unlock_wallet_request(&mut event, &*self.signer, None)
      .await?
      .clone();
    let kind = request.method.clone();
    match self.run_method(request).await {
      Ok(Value::Array(values))
        if matches!(kind.as_str(), "multi_pay_invoice" | "multi_pay_keysend") =>
      {
        for value in values {
          self.reply(&event, &kind, Ok(value)).await?;
        }
        Ok(())
      }
      result => self.reply(&event, &kind, result).await,
    }
  }

  async fn reply(
    &self,
    request: &Event,
    method: &str,
    result: Result<Value, WalletBaseError>,
  ) -> Result<(), WalletConnectError> {
    let (result, error) = match result {
      Ok(result) => (Some(result), None),
      Err(error) => (None, Some(error)),
    };
    let response = WalletResponse {
      result_type: method.to_owned(),
      result,
      error,
    };
    let event = WalletResponseFactory::create(request, response)
      .sign_with(self.signer.clone())
      .await?;
    self.pool.publish(&self.relays, event).await?;
    Ok(())
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::{
    signers::SignerError,
    wallet_connect::tests::{TestPool, key, service_options, signed_request},
  };

  struct FailingSigner {
    locked: bool,
  }

  #[async_trait::async_trait]
  impl Signer for FailingSigner {
    fn supports_nip44(&self) -> bool {
      true
    }
    async fn get_public_key(&self) -> Result<String, SignerError> {
      if self.locked {
        Err(SignerError::Locked)
      } else {
        Ok(key(2).public_key())
      }
    }
  }

  #[tokio::test]
  async fn wallet_signer_failure_does_not_leave_half_started_service_or_send_plaintext() {
    let pool = TestPool::new();
    for locked in [true, false] {
      let mut options = service_options(&pool);
      options.signer = Arc::new(FailingSigner { locked });
      options.notifications = Some(vec![NotificationType::PaymentSent]);
      let mut service = WalletService::new(options).unwrap();
      assert!(service.start().await.is_err());
      assert!(!service.is_running());
      assert!(service.pubkey().is_none());
      assert!(
        service
          .notify(NotificationType::PaymentSent, Transaction::default(), false)
          .await
          .is_err()
      );
      let request = signed_request().await;
      assert!(
        service
          .inner
          .reply(
            &request,
            "get_balance",
            Ok(serde_json::json!({"balance":1}))
          )
          .await
          .is_err()
      );
      assert!(
        service
          .inner
          .handle(request, &key(2).public_key())
          .await
          .is_err()
      );
    }
  }

  #[tokio::test]
  async fn wallet_replay_cache_keeps_live_ids_and_reclaims_expired_entries_only() {
    let pool = TestPool::new();
    let wallet = WalletService::new(service_options(&pool)).unwrap();
    let service = &wallet.inner;
    let request = signed_request().await;
    let now = unix_now();
    service
      .seen
      .lock()
      .extend((0..4096).map(|i| (i.to_string(), now + 300)));
    assert_eq!(
      service.admit(&request),
      Err(Invalid("wallet request replay cache full"))
    );
    assert_eq!(
      service.handle(request.clone(), &key(2).public_key()).await,
      Err(Invalid("wallet request replay cache full"))
    );
    service.seen.lock().insert("0".to_owned(), now - 1);
    assert_eq!(service.admit(&request), Ok(true));
    assert_eq!(service.admit(&request), Ok(false));
    assert_eq!(service.seen.lock().len(), 4096);
    for created_at in [now - 301, now + 600] {
      let mut expired = request.clone();
      expired.created_at = created_at;
      expired.id.clear();
      assert_eq!(service.admit(&expired), Ok(false));
    }
    let expired = WalletService::build(service_options(&pool), Some(now - 1)).unwrap();
    assert!(expired.inner.expired());
    assert!(!expired.inner.admit(&request).unwrap());
    assert!(
      service
        .handle(request.clone(), &key(3).public_key())
        .await
        .is_ok()
    );
    let mut invalid = request;
    invalid.tags.clear();
    assert!(service.handle(invalid, &key(2).public_key()).await.is_ok());
  }
}
