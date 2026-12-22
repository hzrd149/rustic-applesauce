use std::sync::Arc;

use serde::Serialize;

use super::helpers::*;
use crate::{
  Event,
  factory::{
    EventFactory, EventTemplate, FactoryError, blank_event_template, typed::typed_methods,
  },
  helpers::{EncryptionMethod, KnownEvent, KnownEventTemplate},
  signers::Signer,
};

pub type WalletInfoFactory = EventFactory<WalletSupport>;
pub type WalletInfoTemplate = KnownEventTemplate<WALLET_INFO_KIND>;
pub type WalletRequestTemplate = KnownEventTemplate<WALLET_REQUEST_KIND>;
pub type WalletResponseTemplate = KnownEventTemplate<WALLET_RESPONSE_KIND>;
pub type WalletNotificationTemplate = KnownEventTemplate<WALLET_NOTIFICATION_KIND>;
pub type WalletLegacyNotificationTemplate = KnownEventTemplate<WALLET_LEGACY_NOTIFICATION_KIND>;

fn set_tag<K>(factory: EventFactory<K>, tag: Vec<String>) -> EventFactory<K> {
  factory.modify_public_tags(move |tags| {
    tags.retain(|t| t.first() != tag.first());
    tags.push(tag.clone());
  })
}

impl WalletInfoFactory {
  typed_methods!(WALLET_INFO_KIND);

  pub fn create(
    info: &WalletSupport,
    client: Option<&str>,
    override_relay: Option<&str>,
    state: Option<&str>,
  ) -> Self {
    let mut factory = Self::typed(blank_event_template(WALLET_INFO_KIND))
      .methods(&info.methods)
      .encryption(&info.encryption);
    if let Some(notifications) = &info.notifications {
      factory = factory.notifications(notifications);
    }
    if let Some(client) = client {
      factory = factory.client(client, override_relay);
    }
    if let Some(state) = state {
      factory = factory.state(state);
    }
    factory
  }

  pub fn methods(self, methods: &[String]) -> Self {
    self.content(methods.join(" "))
  }

  pub fn encryption(self, methods: &[WalletConnectEncryptionMethod]) -> Self {
    let value = methods
      .iter()
      .map(|m| m.as_str())
      .collect::<Vec<_>>()
      .join(" ");
    set_tag(self, vec!["encryption".into(), value])
  }

  pub fn notifications(self, types: &[NotificationType]) -> Self {
    let value = types
      .iter()
      .map(|t| t.as_str())
      .collect::<Vec<_>>()
      .join(" ");
    set_tag(self, vec!["notifications".into(), value])
  }

  pub fn client(self, pubkey: &str, relay: Option<&str>) -> Self {
    let mut tag = vec!["p".into(), pubkey.into()];
    if let Some(relay) = relay {
      tag.push(relay.into());
    }
    set_tag(self, tag)
  }

  pub fn state(self, state: &str) -> Self {
    set_tag(self, vec!["state".into(), state.into()])
  }
}

// Keep the target and payload together until the builder is finalized. Changing
// the p tag before signing also changes the recipient of the ciphertext.
#[derive(Clone)]
pub struct EncryptedFactory<T, const KIND: u64> {
  recipient: String,
  request_id: Option<String>,
  message: T,
  method: EncryptionMethod,
}

fn encrypted_template(
  kind: u64,
  recipient: &str,
  request_id: Option<String>,
  method: EncryptionMethod,
) -> EventTemplate {
  let mut template = blank_event_template(kind);
  if let Some(id) = request_id {
    template.tags.push(vec!["e".into(), id]);
  }
  template.tags.push(vec!["p".into(), recipient.to_owned()]);
  if kind == WALLET_REQUEST_KIND {
    let encryption = match method {
      EncryptionMethod::Nip04 => WalletConnectEncryptionMethod::Nip04,
      EncryptionMethod::Nip44 => WalletConnectEncryptionMethod::Nip44V2,
    };
    template
      .tags
      .push(vec!["encryption".into(), encryption.as_str().into()]);
  }
  template
}

impl<T, const KIND: u64> EventFactory<EncryptedFactory<T, KIND>> {
  typed_methods!(KIND);
}

impl<T: Serialize, const KIND: u64> EncryptedFactory<T, KIND> {
  pub fn into_typed_factory(self) -> EventFactory<Self> {
    let template = encrypted_template(KIND, &self.recipient, self.request_id, self.method);
    // These envelope types contain only JSON-native fields.
    let plaintext =
      serde_json::to_string(&self.message).expect("wallet envelope serializes as JSON");
    EventFactory::typed(template).encrypted_content(self.recipient, plaintext, Some(self.method))
  }

  pub fn into_factory(self) -> EventFactory {
    self.into_typed_factory().erase_marker()
  }

  pub fn with_signer(self, signer: Arc<dyn Signer>) -> EventFactory<Self> {
    self.into_typed_factory().with_signer(signer)
  }

  pub async fn sign_typed_with(
    self,
    signer: Arc<dyn Signer>,
  ) -> Result<KnownEvent<KIND>, FactoryError> {
    self.into_typed_factory().sign_typed_with(signer).await
  }

  pub async fn sign_with(self, signer: Arc<dyn Signer>) -> Result<Event, FactoryError> {
    self.with_signer(signer).sign().await
  }
}

pub type WalletRequestFactory = EncryptedFactory<WalletRequest, WALLET_REQUEST_KIND>;
pub type WalletResponseFactory = EncryptedFactory<WalletResponse, WALLET_RESPONSE_KIND>;
pub type WalletNotificationFactory = EncryptedFactory<WalletNotification, WALLET_NOTIFICATION_KIND>;
pub type WalletLegacyNotificationFactory =
  EncryptedFactory<WalletNotification, WALLET_LEGACY_NOTIFICATION_KIND>;

impl WalletRequestFactory {
  pub fn create(
    service: impl Into<String>,
    request: WalletRequest,
    encryption: WalletConnectEncryptionMethod,
  ) -> Self {
    Self {
      recipient: service.into(),
      request_id: None,
      message: request,
      method: nip47_encryption_method_to_nip07_encryption_method(encryption),
    }
  }

  pub fn service(mut self, pubkey: impl Into<String>) -> Self {
    self.recipient = pubkey.into();
    self
  }

  pub fn request(
    mut self,
    request: WalletRequest,
    encryption: WalletConnectEncryptionMethod,
  ) -> Self {
    self.message = request;
    self.method = nip47_encryption_method_to_nip07_encryption_method(encryption);
    self
  }
}

impl WalletResponseFactory {
  pub fn create(request: &Event, response: WalletResponse) -> Self {
    Self {
      recipient: request.pubkey.clone(),
      request_id: Some(request.id.clone()),
      message: response,
      method: nip47_encryption_method_to_nip07_encryption_method(get_wallet_request_encryption(
        request,
      )),
    }
  }

  pub fn request_event(mut self, id: impl Into<String>) -> Self {
    self.request_id = Some(id.into());
    self
  }

  pub fn client(mut self, pubkey: impl Into<String>) -> Self {
    self.recipient = pubkey.into();
    self
  }

  pub fn response(
    mut self,
    response: WalletResponse,
    recipient: impl Into<String>,
    encryption: EncryptionMethod,
  ) -> Self {
    self.message = response;
    self.method = encryption;
    self.client(recipient)
  }
}

impl<const KIND: u64> EncryptedFactory<WalletNotification, KIND> {
  pub fn create(client: impl Into<String>, notification: WalletNotification) -> Self {
    Self {
      recipient: client.into(),
      request_id: None,
      message: notification,
      method: notification_encryption(KIND),
    }
  }

  pub fn client(mut self, pubkey: impl Into<String>) -> Self {
    self.recipient = pubkey.into();
    self
  }

  pub fn notification(
    mut self,
    notification: WalletNotification,
    client: impl Into<String>,
  ) -> Self {
    self.message = notification;
    self.client(client)
  }
}
