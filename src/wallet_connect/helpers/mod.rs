pub mod methods;
mod typed;
mod uri;

pub use methods::*;
pub use typed::*;
pub use uri::*;

use serde::{Deserialize, Serialize, de::DeserializeOwned};

use super::WalletConnectError;
use crate::{
  Event,
  helpers::{
    CachedEvent, EncryptionMethod, get_cached_value, get_encrypted_content,
    get_expiration_timestamp, get_tag_value, notify_event_update, set_cached_value,
    set_encrypted_content_cache, unix_now,
  },
  signers::Signer,
};

pub const WALLET_INFO_KIND: u64 = 13194;
pub const WALLET_REQUEST_KIND: u64 = 23194;
pub const WALLET_RESPONSE_KIND: u64 = 23195;
pub const WALLET_LEGACY_NOTIFICATION_KIND: u64 = 23196;
pub const WALLET_NOTIFICATION_KIND: u64 = 23197;

pub const WALLET_INFO_SYMBOL: &str = "wallet-info";
pub const WALLET_REQUEST_SYMBOL: &str = "wallet-request";
pub const WALLET_RESPONSE_SYMBOL: &str = "wallet-response";
pub const WALLET_NOTIFICATION_SYMBOL: &str = "wallet-notification";

#[derive(Clone, Copy, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WalletConnectEncryptionMethod {
  Nip04,
  #[default]
  Nip44V2,
}

impl WalletConnectEncryptionMethod {
  pub fn as_str(self) -> &'static str {
    match self {
      Self::Nip04 => "nip04",
      Self::Nip44V2 => "nip44_v2",
    }
  }
}

pub fn nip47_encryption_method_to_nip07_encryption_method(
  method: WalletConnectEncryptionMethod,
) -> EncryptionMethod {
  match method {
    WalletConnectEncryptionMethod::Nip04 => EncryptionMethod::Nip04,
    WalletConnectEncryptionMethod::Nip44V2 => EncryptionMethod::Nip44,
  }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NotificationType {
  PaymentReceived,
  PaymentSent,
}

impl NotificationType {
  pub fn as_str(self) -> &'static str {
    match self {
      Self::PaymentReceived => "payment_received",
      Self::PaymentSent => "payment_sent",
    }
  }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WalletNotification {
  pub notification_type: NotificationType,
  pub notification: Transaction,
}

#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct WalletSupport {
  pub methods: Vec<String>,
  pub encryption: Vec<WalletConnectEncryptionMethod>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub notifications: Option<Vec<NotificationType>>,
}

pub fn get_wallet_support(event: &Event) -> Option<WalletSupport> {
  if event.kind != WALLET_INFO_KIND || event.content.trim().is_empty() {
    return None;
  }
  let methods = event
    .content
    .split_whitespace()
    .filter(|part| *part != "notifications")
    .map(str::to_owned)
    .collect();
  let encryption = get_tag_value(event, "encryption")
    .filter(|v| !v.is_empty())
    .unwrap_or("nip04")
    .split_whitespace()
    .filter_map(|method| match method {
      "nip04" => Some(WalletConnectEncryptionMethod::Nip04),
      "nip44_v2" => Some(WalletConnectEncryptionMethod::Nip44V2),
      _ => None,
    })
    .collect();
  let notifications = get_tag_value(event, "notifications")
    .filter(|v| !v.is_empty())
    .map(|value| {
      value
        .split_whitespace()
        .filter_map(|name| match name {
          "payment_received" => Some(NotificationType::PaymentReceived),
          "payment_sent" => Some(NotificationType::PaymentSent),
          _ => None,
        })
        .collect()
    });
  Some(WalletSupport {
    methods,
    encryption,
    notifications,
  })
}

pub fn get_cached_wallet_support(event: &mut CachedEvent) -> Option<&WalletSupport> {
  if get_cached_value::<WalletSupport>(event, WALLET_INFO_SYMBOL).is_none() {
    let support = get_wallet_support(event)?;
    set_cached_value(event, WALLET_INFO_SYMBOL, support);
  }
  get_cached_value(event, WALLET_INFO_SYMBOL)
}

pub trait WalletSupportSource {
  fn wallet_support(&self) -> Option<WalletSupport>;
}

impl WalletSupportSource for Event {
  fn wallet_support(&self) -> Option<WalletSupport> {
    get_wallet_support(self)
  }
}

impl WalletSupportSource for WalletSupport {
  fn wallet_support(&self) -> Option<WalletSupport> {
    Some(self.clone())
  }
}

pub fn get_encryption_methods(
  info: &impl WalletSupportSource,
) -> Vec<WalletConnectEncryptionMethod> {
  info.wallet_support().unwrap_or_default().encryption
}

pub fn supports_encryption(
  info: &impl WalletSupportSource,
  method: WalletConnectEncryptionMethod,
) -> bool {
  get_encryption_methods(info).contains(&method)
}

pub fn get_preferred_encryption(info: &impl WalletSupportSource) -> WalletConnectEncryptionMethod {
  if supports_encryption(info, WalletConnectEncryptionMethod::Nip44V2) {
    WalletConnectEncryptionMethod::Nip44V2
  } else {
    WalletConnectEncryptionMethod::Nip04
  }
}

pub fn get_supported_methods(info: &impl WalletSupportSource) -> Vec<String> {
  info.wallet_support().unwrap_or_default().methods
}

pub fn supports_method(info: &impl WalletSupportSource, method: &str) -> bool {
  get_supported_methods(info)
    .iter()
    .any(|name| name == method)
}

pub fn get_supported_notifications(info: &impl WalletSupportSource) -> Vec<NotificationType> {
  info
    .wallet_support()
    .and_then(|v| v.notifications)
    .unwrap_or_default()
}

pub fn supports_notifications(info: &impl WalletSupportSource) -> bool {
  !get_supported_notifications(info).is_empty()
}

pub fn supports_notification_type(info: &impl WalletSupportSource, kind: NotificationType) -> bool {
  get_supported_notifications(info).contains(&kind)
}

pub fn get_wallet_request_service_pubkey(event: &Event) -> Option<&str> {
  get_tag_value(event, "p")
}

pub fn get_wallet_request_expiration(event: &Event) -> Option<u64> {
  get_expiration_timestamp(event)
}

pub fn is_wallet_request_expired(event: &Event) -> bool {
  get_wallet_request_expiration(event).is_some_and(|ts| unix_now() > ts)
}

fn detect_encryption(event: &Event) -> WalletConnectEncryptionMethod {
  if crate::helpers::is_nip04_encrypted(&event.content) {
    WalletConnectEncryptionMethod::Nip04
  } else {
    WalletConnectEncryptionMethod::Nip44V2
  }
}

pub fn get_wallet_request_encryption(event: &Event) -> WalletConnectEncryptionMethod {
  match get_tag_value(event, "encryption") {
    Some("nip04") => WalletConnectEncryptionMethod::Nip04,
    Some("nip44_v2") => WalletConnectEncryptionMethod::Nip44V2,
    _ => detect_encryption(event),
  }
}

pub fn is_valid_wallet_request(event: &Event) -> bool {
  event.kind == WALLET_REQUEST_KIND && get_wallet_request_service_pubkey(event).is_some()
}

pub fn get_wallet_response_client_pubkey(event: &Event) -> Option<&str> {
  get_tag_value(event, "p")
}

pub fn get_wallet_response_request_id(event: &Event) -> Option<&str> {
  get_tag_value(event, "e")
}

pub fn is_valid_wallet_response(event: &Event) -> bool {
  event.kind == WALLET_RESPONSE_KIND
    && get_wallet_response_request_id(event).is_some()
    && get_wallet_response_client_pubkey(event).is_some()
}

pub fn is_valid_wallet_notification(event: &Event) -> bool {
  matches!(
    event.kind,
    WALLET_LEGACY_NOTIFICATION_KIND | WALLET_NOTIFICATION_KIND
  )
}

// The wire Event stays immutable. No failed parse is ever memoized.
fn parsed<'a, T: DeserializeOwned + Send + Sync + 'static>(
  event: &'a mut CachedEvent,
  symbol: &'static str,
) -> Option<&'a T> {
  let plaintext = get_encrypted_content(event)?;
  if get_cached_value::<T>(event, symbol).is_none() {
    let message: T = serde_json::from_str(plaintext).ok()?;
    set_cached_value(event, symbol, message);
    notify_event_update(event);
  }
  get_cached_value(event, symbol)
}

pub fn get_wallet_request(event: &mut CachedEvent) -> Option<&WalletRequest> {
  parsed(event, WALLET_REQUEST_SYMBOL)
}

pub fn get_wallet_response(event: &mut CachedEvent) -> Option<&WalletResponse> {
  parsed(event, WALLET_RESPONSE_SYMBOL)
}

pub fn get_wallet_notification(event: &mut CachedEvent) -> Option<&WalletNotification> {
  parsed(event, WALLET_NOTIFICATION_SYMBOL)
}

pub fn is_wallet_request_unlocked(event: &mut CachedEvent) -> bool {
  get_wallet_request(event).is_some()
}

pub fn is_wallet_response_unlocked(event: &mut CachedEvent) -> bool {
  get_wallet_response(event).is_some()
}

pub fn is_wallet_notification_unlocked(event: &mut CachedEvent) -> bool {
  get_wallet_notification(event).is_some()
}

async fn decrypt(
  event: &mut CachedEvent,
  signer: &dyn Signer,
  encryption: EncryptionMethod,
) -> Result<(), WalletConnectError> {
  if get_encrypted_content(event).is_none() {
    let plaintext = match encryption {
      EncryptionMethod::Nip04 => signer.nip04_decrypt(&event.pubkey, &event.content).await?,
      EncryptionMethod::Nip44 => signer.nip44_decrypt(&event.pubkey, &event.content).await?,
    };
    set_encrypted_content_cache(event, plaintext);
  }
  Ok(())
}

pub async fn unlock_wallet_request<'a>(
  event: &'a mut CachedEvent,
  signer: &dyn Signer,
  encryption: Option<EncryptionMethod>,
) -> Result<&'a WalletRequest, WalletConnectError> {
  let method = encryption.unwrap_or_else(|| {
    nip47_encryption_method_to_nip07_encryption_method(get_wallet_request_encryption(event))
  });
  decrypt(event, signer, method).await?;
  get_wallet_request(event).ok_or(WalletConnectError::Invalid("invalid wallet request"))
}

pub async fn unlock_wallet_response<'a>(
  event: &'a mut CachedEvent,
  signer: &dyn Signer,
  encryption: Option<EncryptionMethod>,
) -> Result<&'a WalletResponse, WalletConnectError> {
  let method = encryption.unwrap_or_else(|| {
    nip47_encryption_method_to_nip07_encryption_method(detect_encryption(event))
  });
  decrypt(event, signer, method).await?;
  get_wallet_response(event).ok_or(WalletConnectError::Invalid("invalid wallet response"))
}

pub(super) fn notification_encryption(kind: u64) -> EncryptionMethod {
  if kind == WALLET_LEGACY_NOTIFICATION_KIND {
    EncryptionMethod::Nip04
  } else {
    EncryptionMethod::Nip44
  }
}

pub async fn unlock_wallet_notification<'a>(
  event: &'a mut CachedEvent,
  signer: &dyn Signer,
) -> Result<&'a WalletNotification, WalletConnectError> {
  let method = notification_encryption(event.kind);
  decrypt(event, signer, method).await?;
  get_wallet_notification(event).ok_or(WalletConnectError::Invalid("invalid wallet notification"))
}
