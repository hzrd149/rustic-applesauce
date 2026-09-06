//! NIP-01 client protocol composition.
//!
//! Operation factories are inert until an activated operation is first polled.
//! Live subscriptions keep running after EOSE; finite requests complete at EOSE.
//!
//! ```no_run
//! use futures_util::StreamExt;
//! use rustic_applesauce::Filter;
//! use rustic_applesauce::relay::{Nip01Codec, Relay, RequestEvent, SubscriptionEvent};
//! use rustic_applesauce::transport::{ConnectionConfig, managed_socket};
//! use std::time::Duration;
//!
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let (socket, driver) = managed_socket("wss://relay.example.com", ConnectionConfig::default())?;
//! let _driver = tokio::spawn(driver);
//! let relay = Relay::new(Nip01Codec::new(socket));
//! let mut live = relay.subscribe(vec![Filter::default()]).activate();
//! let mut finite = relay
//!   .request_with_timeout(vec![Filter::default()], Duration::from_secs(5))
//!   .activate();
//! let _live_value: Option<Result<SubscriptionEvent, _>> = live.next().await;
//! while let Some(value) = finite.next().await {
//!   if matches!(value, Ok(RequestEvent::Eose | RequestEvent::Closed { .. })) { break; }
//! }
//! # Ok(())
//! # }
//! ```
//!
//! Convenience publishing performs one attempt. Explicit generic retry remains
//! possible, but an indeterminate post-admission loss may replay an EVENT that
//! the relay already stored.
//!
//! ```no_run
//! use futures_util::StreamExt;
//! use rustic_applesauce::Event;
//! use rustic_applesauce::relay::{Nip01Codec, PublishAck, PublishError, Relay};
//! use rustic_applesauce::streams::OperationSpec;
//! use rustic_applesauce::transport::{ConnectionConfig, ManagedSocketEvent, managed_socket};
//! use std::time::Duration;
//!
//! # async fn example(event: Event) -> Result<(), Box<dyn std::error::Error>> {
//! let (socket, driver) = managed_socket("wss://relay.example.com", ConnectionConfig::default())?;
//! let _driver = tokio::spawn(driver);
//! let relay = Relay::new(Nip01Codec::new(socket));
//! let safe: OperationSpec<PublishAck, PublishError<ManagedSocketEvent>, ()> =
//!   relay.publish_with_timeout(event.clone(), Duration::from_secs(10));
//! let _ = safe.activate().next().await;
//!
//! // Advanced opt-in: retry preserves emitted values and may duplicate work.
//! let risky = relay.publish_attempt(event).retry(1, |error| {
//!   matches!(error, PublishError::Indeterminate { .. })
//! });
//! let _ = risky.activate().next().await;
//! # Ok(())
//! # }
//! ```

pub mod group;
pub mod identity;
pub mod pool;
pub mod protocol;

pub use group::{
  DynamicRelayGroup, GroupConfig, GroupConfigError, GroupOperationError, GroupRelayError,
  GroupRequestCondition, GroupRequestOptions, RelayGroup, RelayTagged, WebSocketRelayGroup,
  all_conditions, all_current_relays_settled, any_condition, complete_after_first_eose,
};
pub use identity::{RelayIdentity, RelayIdentityError};
pub use pool::{
  PoolConfig, PoolConfigError, PoolDriver, PoolDriverError, PoolRemoval, PoolTermination,
  PooledRelay, PooledRelayError, RelayFactory, RelayPool, RelayPoolError, WebSocketPool,
  WebSocketRelayFactory, WebSocketRelayFactoryError,
};

pub use protocol::{
  ClientMessage, CloseReqOnDrop, Nip01Codec, Nip01DecodeError, Nip01EncodeError, ParentSignal,
  PublishAck, PublishError, PublishIndeterminateCause, RawRelaySocket, Relay, RelayCapabilities,
  RelayCapability, RelayConfig, RelayDiagnostic, RelayDiagnosticSource, RelayEvent, RelayMessage,
  RelayMessageSource, RelayOperationError, ReqAdmissionError, ReqEvent, ReqMode, RequestEvent,
  SubscriptionEvent, TypedRelaySocket, decode_client_message, decode_relay_message,
};
