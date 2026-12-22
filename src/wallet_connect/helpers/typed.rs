use super::{
  WALLET_LEGACY_NOTIFICATION_KIND, WALLET_NOTIFICATION_KIND, WALLET_NOTIFICATION_SYMBOL,
  WALLET_REQUEST_KIND, WALLET_REQUEST_SYMBOL, WALLET_RESPONSE_KIND, WALLET_RESPONSE_SYMBOL,
  WalletConnectError, WalletNotification, WalletRequest, WalletResponse,
  is_valid_wallet_notification, is_valid_wallet_request, is_valid_wallet_response,
};
use crate::{
  Event,
  helpers::{CachedEvent, KindMismatch, KnownEvent, get_cached_value, get_encrypted_content},
};
use serde::{Deserialize, Serialize};
use std::ops::Deref;

pub type WalletRequestEvent = KnownEvent<WALLET_REQUEST_KIND>;
pub type WalletResponseEvent = KnownEvent<WALLET_RESPONSE_KIND>;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum WalletNotificationEvent {
  Current(KnownEvent<WALLET_NOTIFICATION_KIND>),
  Legacy(KnownEvent<WALLET_LEGACY_NOTIFICATION_KIND>),
}

impl TryFrom<Event> for WalletNotificationEvent {
  type Error = KindMismatch;

  fn try_from(event: Event) -> Result<Self, KindMismatch> {
    if event.kind == WALLET_LEGACY_NOTIFICATION_KIND {
      KnownEvent::try_from(event).map(Self::Legacy)
    } else {
      KnownEvent::try_from(event).map(Self::Current)
    }
  }
}

impl Deref for WalletNotificationEvent {
  type Target = Event;

  fn deref(&self) -> &Event {
    match self {
      Self::Current(event) => event,
      Self::Legacy(event) => event,
    }
  }
}

impl From<WalletNotificationEvent> for Event {
  fn from(event: WalletNotificationEvent) -> Self {
    match event {
      WalletNotificationEvent::Current(event) => event.into_inner(),
      WalletNotificationEvent::Legacy(event) => event.into_inner(),
    }
  }
}

// Borrow the memo and its owner together. Locking or replacing the ciphertext
// requires a mutable borrow, so an unlocked view cannot outlive the memo.
#[non_exhaustive]
pub struct UnlockedWalletMessage<'a, T> {
  pub event: &'a CachedEvent,
  pub message: &'a T,
}

impl<'a, T: 'static> UnlockedWalletMessage<'a, T> {
  fn read(event: &'a CachedEvent, symbol: &str, valid: bool) -> Result<Self, WalletConnectError> {
    if !valid || get_encrypted_content(event).is_none() {
      return Err(WalletConnectError::Invalid(
        "invalid or locked wallet event",
      ));
    }
    let message = get_cached_value(event, symbol).ok_or(WalletConnectError::Invalid(
      "wallet message has not been decoded",
    ))?;
    Ok(Self { event, message })
  }
}

macro_rules! unlocked_message {
  ($name:ident, $payload:ty, $symbol:ident, $validate:ident) => {
    pub type $name<'a> = UnlockedWalletMessage<'a, $payload>;
    impl<'a> TryFrom<&'a CachedEvent> for $name<'a> {
      type Error = WalletConnectError;
      fn try_from(event: &'a CachedEvent) -> Result<Self, Self::Error> {
        Self::read(event, $symbol, $validate(event))
      }
    }
  };
}

unlocked_message!(
  UnlockedWalletRequest,
  WalletRequest,
  WALLET_REQUEST_SYMBOL,
  is_valid_wallet_request
);
unlocked_message!(
  UnlockedWalletResponse,
  WalletResponse,
  WALLET_RESPONSE_SYMBOL,
  is_valid_wallet_response
);
unlocked_message!(
  UnlockedWalletNotification,
  WalletNotification,
  WALLET_NOTIFICATION_SYMBOL,
  is_valid_wallet_notification
);
