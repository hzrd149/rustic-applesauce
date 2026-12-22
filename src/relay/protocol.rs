//! Typed NIP-01 messages, client codec, and operation streams.

use crate::event::{Event, Filter};
use crate::streams::{
  BoxStream, Duplex, Multiplex, MultiplexParent, OperationSpec, SendError, Source, StreamError,
};
use crate::transport::connection::{
  ConnectionEvent, ManagedSocket, ManagedSocketEvent, SocketFrame,
};
use async_stream::stream;
use futures_util::StreamExt;
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

mod auth;
mod client;
mod completion;
mod count;
mod delivery;
mod information;
mod liveness;
mod log;
mod observable;
mod policy;
mod request;
mod router;
mod state;
pub use auth::*;
pub use client::*;
pub use completion::*;
pub use count::*;
pub use delivery::RequestRouter;
pub use information::*;
pub use liveness::*;
pub use observable::*;
pub use policy::*;
pub use request::*;
pub use router::*;
use state::RelayRuntime;
pub use state::*;

static NEXT_SUBSCRIPTION_ID: AtomicU64 = AtomicU64::new(1);

pub fn next_subscription_id() -> String {
  format!(
    "rust-streams:{}",
    NEXT_SUBSCRIPTION_ID.fetch_add(1, Ordering::Relaxed)
  )
}

pub fn build_wire_filter(filter: &Filter) -> Filter {
  let mut wire = filter.clone();
  for (key, values) in &filter.tags {
    if let (Some(name), Some(first)) = (key.strip_prefix('&'), values.first()) {
      // Preserve an existing OR predicate, especially when limit would let
      // weaker matches crowd genuine results out of a legacy relay's prefix.
      let or_values = wire.tags.entry(format!("#{name}")).or_default();
      if or_values.is_empty() {
        or_values.push(first.clone());
      }
    }
  }
  wire
}

/// Introspection exposed by a transport parent event to protocol operations.
pub trait ParentSignal {
  fn connection_failure(&self) -> Option<crate::transport::connection::ConnectionError> {
    None
  }

  fn disconnected(&self) -> bool {
    false
  }

  fn opened(&self) -> bool {
    false
  }

  fn reconnectable(&self) -> bool {
    self.disconnected() && !self.cancelled()
  }

  fn operation_finished(&self, _operation: &str) -> bool {
    false
  }

  /// Returns bounded delivery loss carried by this parent value, if any.
  fn stream_error(&self) -> Option<StreamError> {
    None
  }

  /// Whether this parent value terminates the owning operation tree.
  fn terminal(&self) -> bool {
    self.disconnected()
  }

  /// Whether this value reports explicit cancellation of the owning tree.
  fn cancelled(&self) -> bool {
    false
  }
}

impl<P: ParentSignal> ParentSignal for MultiplexParent<P> {
  fn connection_failure(&self) -> Option<crate::transport::connection::ConnectionError> {
    let Self::Inner(parent) = self;
    parent.connection_failure()
  }

  fn disconnected(&self) -> bool {
    match self {
      Self::Inner(parent) => parent.disconnected(),
    }
  }

  fn opened(&self) -> bool {
    let Self::Inner(parent) = self;
    parent.opened()
  }

  fn reconnectable(&self) -> bool {
    let Self::Inner(parent) = self;
    parent.reconnectable()
  }

  fn operation_finished(&self, operation: &str) -> bool {
    match self {
      Self::Inner(parent) => parent.operation_finished(operation),
    }
  }

  fn stream_error(&self) -> Option<StreamError> {
    match self {
      Self::Inner(parent) => parent.stream_error(),
    }
  }

  fn terminal(&self) -> bool {
    match self {
      Self::Inner(parent) => parent.terminal(),
    }
  }

  fn cancelled(&self) -> bool {
    match self {
      Self::Inner(parent) => parent.cancelled(),
    }
  }
}

/// Frame-bearing client socket accepted by the NIP-01 codec.
pub trait RawRelaySocket: Duplex<Outbound = SocketFrame> {
  type ParentEvent: Clone + Send + ParentSignal + 'static;

  fn split_event(event: Self::Event) -> Result<SocketFrame, Self::ParentEvent>;

  /// Optional session-local routing. The default retains the raw event view.
  fn request_router(&self) -> Option<RequestRouter<'_, Self::ParentEvent>> {
    None
  }

  // Register before writing the request, even if the public Source view is
  // first-poll lazy. A fast peer can answer during the write acknowledgement.
  fn open_events(&self) -> BoxStream<Self::Event> {
    self.events()
  }

  fn observe_frames(&self) -> Option<BoxStream<Self::Event>> {
    None
  }

  /// Demand-free typed observation, shared with the request decoder when
  /// the backend provides one.
  fn observe_replies(&self) -> Option<BoxStream<RelayEvent<Self::ParentEvent>>> {
    self.observe_frames().map(decode_frames::<Self>)
  }

  fn relay_url(&self) -> &str {
    ""
  }

  fn reconnect(&self) {}

  fn advertised_capabilities(&self) -> RelayCapabilities {
    RelayCapabilities::WIRE
  }
}

impl ParentSignal for ManagedSocketEvent {
  fn connection_failure(&self) -> Option<crate::transport::connection::ConnectionError> {
    match self {
      Self::Connection(ConnectionEvent::Disconnected { cause, .. }) => Some(cause.as_ref().clone()),
      _ => None,
    }
  }

  fn opened(&self) -> bool {
    matches!(self, Self::Connection(ConnectionEvent::Opened))
  }

  fn reconnectable(&self) -> bool {
    use crate::transport::connection::ConnectionError;
    matches!(self, Self::Connection(ConnectionEvent::Disconnected { cause, .. })
      if !matches!(cause.as_ref(), ConnectionError::RemoteClose {code:1000, ..}))
  }

  fn disconnected(&self) -> bool {
    matches!(self, Self::Connection(ConnectionEvent::Disconnected { .. }))
  }

  fn stream_error(&self) -> Option<StreamError> {
    match self {
      Self::Delivery(error) => Some(error.clone()),
      Self::Connection(_) => None,
    }
  }

  fn terminal(&self) -> bool {
    matches!(
      self,
      Self::Connection(ConnectionEvent::Disconnected { .. } | ConnectionEvent::Cancelled)
    )
  }

  fn cancelled(&self) -> bool {
    matches!(self, Self::Connection(ConnectionEvent::Cancelled))
  }
}

impl RawRelaySocket for ManagedSocket {
  type ParentEvent = ManagedSocketEvent;

  fn request_router(&self) -> Option<RequestRouter<'_, Self::ParentEvent>> {
    Some(Box::new(|ids, mode| delivery::open(self, ids, mode)))
  }

  fn relay_url(&self) -> &str {
    self.url()
  }

  fn reconnect(&self) {
    ManagedSocket::reconnect(self)
  }

  fn observe_frames(&self) -> Option<BoxStream<Self::Event>> {
    Some(Box::pin(self.observe().map(managed_event)))
  }

  fn observe_replies(&self) -> Option<BoxStream<RelayEvent<Self::ParentEvent>>> {
    Some(delivery::observe(self))
  }

  fn open_events(&self) -> BoxStream<Self::Event> {
    Box::pin(self.subscribe().map(managed_event))
  }

  fn split_event(event: Self::Event) -> Result<SocketFrame, Self::ParentEvent> {
    match event {
      ManagedSocketEvent::Connection(ConnectionEvent::Frame { frame }) => {
        Ok(frame.as_ref().clone())
      }
      parent => Err(parent),
    }
  }
}

fn managed_event(event: Result<ConnectionEvent, StreamError>) -> ManagedSocketEvent {
  match event {
    Ok(value) => ManagedSocketEvent::Connection(value),
    Err(error) => ManagedSocketEvent::Delivery(error),
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// Typed NIP-01 message sent from a client to a relay.
pub enum ClientMessage {
  Req {
    id: String,
    filters: Vec<Filter>,
  },
  Close {
    id: String,
  },
  Event(Event),
  Auth(Event),
  Count {
    id: String,
    filters: Vec<Filter>,
  },
  NegOpen {
    id: String,
    filter: Filter,
    message: String,
  },
  NegMsg {
    id: String,
    message: String,
  },
  NegClose {
    id: String,
  },
  Custom(Vec<Value>),
}

impl ClientMessage {
  /// Serializes this message as a compact NIP-01 JSON array.
  pub fn to_json(&self) -> Result<String, Nip01EncodeError> {
    match self {
      Self::Req { id, .. }
      | Self::Count { id, .. }
      | Self::Close { id }
      | Self::NegOpen { id, .. }
      | Self::NegMsg { id, .. }
      | Self::NegClose { id } => validate_id(id)?,
      _ => {}
    }
    let value = match self {
      Self::Req { id, filters } | Self::Count { id, filters } => {
        validate_req_filters(filters)?;
        let verb = if matches!(self, Self::Req { .. }) {
          "REQ"
        } else {
          "COUNT"
        };
        let mut values = vec![json!(verb), json!(id)];
        values.extend(filters.iter().map(|filter| json!(filter)));
        Value::Array(values)
      }
      Self::Close { id } => json!(["CLOSE", id]),
      Self::Event(event) => json!(["EVENT", event]),
      Self::Auth(event) => json!(["AUTH", event]),
      Self::NegOpen {
        id,
        filter,
        message,
      } => json!(["NEG-OPEN", id, filter, message]),
      Self::NegMsg { id, message } => json!(["NEG-MSG", id, message]),
      Self::NegClose { id } => json!(["NEG-CLOSE", id]),
      Self::Custom(values) => Value::Array(values.clone()),
    };
    Ok(value.to_string())
  }
}

fn validate_id(id: &str) -> Result<(), Nip01EncodeError> {
  if id.is_empty() || id.chars().count() > 64 {
    return Err(Nip01EncodeError(
      "subscription id must contain between 1 and 64 characters".into(),
    ));
  }
  Ok(())
}

fn validate_req_filters(filters: &[Filter]) -> Result<(), Nip01EncodeError> {
  if filters.is_empty() {
    Err(Nip01EncodeError("REQ requires at least one filter".into()))
  } else {
    Ok(())
  }
}

/// Parses and structurally validates one client-to-relay JSON message.
pub fn decode_client_message(raw: &str) -> Result<ClientMessage, Nip01DecodeError> {
  fn failure(raw: &str, error: impl Into<String>) -> Nip01DecodeError {
    Nip01DecodeError {
      raw: raw.to_owned(),
      error: error.into(),
    }
  }

  let value: Value = serde_json::from_str(raw).map_err(|error| failure(raw, error.to_string()))?;
  let values = value
    .as_array()
    .ok_or_else(|| failure(raw, "client message is not a JSON array"))?;
  let label = values
    .first()
    .and_then(Value::as_str)
    .ok_or_else(|| failure(raw, "client message has no string label"))?;
  let string_at = |index: usize| {
    values
      .get(index)
      .and_then(Value::as_str)
      .map(str::to_owned)
      .ok_or_else(|| failure(raw, format!("{label} field {index} is not a string")))
  };
  let id = || {
    let id = string_at(1)?;
    validate_id(&id).map_err(|error| failure(raw, error.0))?;
    Ok::<_, Nip01DecodeError>(id)
  };
  let invalid = |error: serde_json::Error| failure(raw, error.to_string());
  let filter = |value: &Value| serde_json::from_value::<Filter>(value.clone()).map_err(invalid);
  match (label, values.len()) {
    ("REQ" | "COUNT", 3..) => {
      let id = id()?;
      let filters = values[2..]
        .iter()
        .map(filter)
        .collect::<Result<Vec<_>, _>>()?;
      Ok(if label == "REQ" {
        ClientMessage::Req { id, filters }
      } else {
        ClientMessage::Count { id, filters }
      })
    }
    ("CLOSE", 2) => Ok(ClientMessage::Close { id: id()? }),
    ("EVENT" | "AUTH", 2) => {
      let event = serde_json::from_value(values[1].clone()).map_err(invalid)?;
      Ok(if label == "EVENT" {
        ClientMessage::Event(event)
      } else {
        ClientMessage::Auth(event)
      })
    }
    ("NEG-OPEN", 4) => Ok(ClientMessage::NegOpen {
      id: id()?,
      filter: filter(&values[2])?,
      message: string_at(3)?,
    }),
    ("NEG-MSG", 3) => Ok(ClientMessage::NegMsg {
      id: id()?,
      message: string_at(2)?,
    }),
    ("NEG-CLOSE", 2) => Ok(ClientMessage::NegClose { id: id()? }),
    ("REQ" | "COUNT" | "CLOSE" | "EVENT" | "AUTH" | "NEG-OPEN" | "NEG-MSG" | "NEG-CLOSE", _) => {
      Err(failure(
        raw,
        format!("{label} has an invalid number of fields"),
      ))
    }
    _ => Err(failure(raw, format!("unsupported client message {label}"))),
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// Typed NIP-01 message sent from a relay to a client.
pub enum RelayMessage {
  Event {
    id: String,
    event: Event,
  },
  Ok {
    event_id: String,
    accepted: bool,
    message: String,
  },
  Eose {
    id: String,
  },
  Closed {
    id: String,
    message: String,
  },
  Notice(String),
  Auth(String),
  Count {
    id: String,
    response: Value,
  },
  NegMsg {
    id: String,
    message: String,
  },
  NegErr {
    id: String,
    message: String,
  },
  Custom(Vec<Value>),
}

impl RelayMessage {
  /// Serializes this message as a compact NIP-01 JSON array.
  pub fn to_json(&self) -> Result<String, Nip01EncodeError> {
    let value = match self {
      Self::Event { id, event } => json!(["EVENT", id, event]),
      Self::Ok {
        event_id,
        accepted,
        message,
      } => json!(["OK", event_id, accepted, message]),
      Self::Eose { id } => json!(["EOSE", id]),
      Self::Closed { id, message } => json!(["CLOSED", id, message]),
      Self::Notice(message) => json!(["NOTICE", message]),
      Self::Auth(challenge) => json!(["AUTH", challenge]),
      Self::Count { id, response } => json!(["COUNT", id, response]),
      Self::NegMsg { id, message } => json!(["NEG-MSG", id, message]),
      Self::NegErr { id, message } => json!(["NEG-ERR", id, message]),
      Self::Custom(values) => Value::Array(values.clone()),
    };
    serde_json::to_string(&value).map_err(Nip01EncodeError::from)
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// Failure to serialize a typed NIP-01 message.
pub struct Nip01EncodeError(pub String);

impl From<serde_json::Error> for Nip01EncodeError {
  fn from(error: serde_json::Error) -> Self {
    Self(error.to_string())
  }
}

impl fmt::Display for Nip01EncodeError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.0)
  }
}

impl std::error::Error for Nip01EncodeError {}

#[derive(Clone, Debug, PartialEq, Eq)]
/// Failed NIP-01 parse together with the original unconsumed text.
pub struct Nip01DecodeError {
  /// Original frame contents.
  pub raw: String,
  /// Human-readable structural or JSON error.
  pub error: String,
}

impl fmt::Display for Nip01DecodeError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "failed to decode NIP-01 message: {}", self.error)
  }
}

impl std::error::Error for Nip01DecodeError {}

/// Parses one relay-to-client NIP-01 JSON message.
pub fn decode_relay_message(raw: &str) -> Result<RelayMessage, Nip01DecodeError> {
  decode_incoming(raw, false)
}

fn decode_incoming(raw: &str, extensions: bool) -> Result<RelayMessage, Nip01DecodeError> {
  fn failure(raw: &str, error: impl Into<String>) -> Nip01DecodeError {
    Nip01DecodeError {
      raw: raw.to_owned(),
      error: error.into(),
    }
  }

  let value: Value = serde_json::from_str(raw).map_err(|error| failure(raw, error.to_string()))?;
  let values = value
    .as_array()
    .ok_or_else(|| failure(raw, "relay message is not a JSON array"))?;
  let label = values
    .first()
    .and_then(Value::as_str)
    .ok_or_else(|| failure(raw, "relay message has no string label"))?;
  let string_at = |index: usize| {
    values
      .get(index)
      .and_then(Value::as_str)
      .map(str::to_owned)
      .ok_or_else(|| failure(raw, format!("{label} field {index} is not a string")))
  };
  let subscription_id_at = |index: usize| {
    let id = string_at(index)?;
    validate_id(&id).map_err(|error| failure(raw, error.0))?;
    Ok(id)
  };

  match label {
    "EVENT" => {
      if values.len() != 3 {
        return Err(failure(
          raw,
          "EVENT requires exactly a subscription id and event",
        ));
      }
      let id = subscription_id_at(1)?;
      let event = serde_json::from_value(values[2].clone())
        .map_err(|error| failure(raw, error.to_string()))?;
      Ok(RelayMessage::Event { id, event })
    }
    "OK" if values.len() == 4 => Ok(RelayMessage::Ok {
      event_id: string_at(1)?,
      accepted: values
        .get(2)
        .and_then(Value::as_bool)
        .ok_or_else(|| failure(raw, "OK field 2 is not a boolean"))?,
      message: string_at(3)?,
    }),
    "EOSE" if values.len() == 2 => Ok(RelayMessage::Eose {
      id: subscription_id_at(1)?,
    }),
    // The high-level client accepts the same omitted CLOSED reason as
    // Applesauce. The public NIP-01 decoder remains strict about shape.
    "CLOSED" if extensions && (values.len() == 2 || values.len() == 3 && values[2].is_null()) => {
      Ok(RelayMessage::Closed {
        id: subscription_id_at(1)?,
        message: String::new(),
      })
    }
    "CLOSED" if values.len() == 3 => Ok(RelayMessage::Closed {
      id: subscription_id_at(1)?,
      message: string_at(2)?,
    }),
    "NOTICE" if values.len() == 2 => Ok(RelayMessage::Notice(string_at(1)?)),
    "AUTH" if values.len() == 2 => Ok(RelayMessage::Auth(string_at(1)?)),
    // Preserve malformed COUNT bodies so only the operation identified by
    // this frame fails validation. A bad payload must not become a timeout.
    "COUNT" if extensions && values.len() == 2 => Ok(RelayMessage::Count {
      id: subscription_id_at(1)?,
      response: Value::Null,
    }),
    "COUNT" if values.len() == 3 => Ok(RelayMessage::Count {
      id: subscription_id_at(1)?,
      response: values[2].clone(),
    }),
    "NEG-MSG" if values.len() == 3 => Ok(RelayMessage::NegMsg {
      id: subscription_id_at(1)?,
      message: string_at(2)?,
    }),
    "NEG-ERR" if values.len() == 3 => Ok(RelayMessage::NegErr {
      id: subscription_id_at(1)?,
      message: string_at(2)?,
    }),
    "OK" | "EOSE" | "CLOSED" | "NOTICE" | "AUTH" | "COUNT" | "NEG-MSG" | "NEG-ERR" => Err(failure(
      raw,
      format!("{label} has an invalid number of fields"),
    )),
    // Multiplexed clients may speak additional verbs. Keep unknown arrays
    // intact, without treating malformed standard verbs as extensions.
    _ if extensions => Ok(RelayMessage::Custom(values.clone())),
    other => Err(failure(raw, format!("unsupported relay message {other}"))),
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// A decoded relay message or a retained parent-layer value.
pub enum RelayEvent<P> {
  Message(RelayMessage),
  Parent(P),
  DecodeError(Nip01DecodeError),
}

/// Values emitted by one live subscription activation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SubscriptionEvent {
  /// An event correlated to this activation's subscription identifier.
  Event(Event),
  /// The relay has finished its stored-event prefix; the subscription stays live.
  Eose,
  /// The relay closed this subscription. The operation completes after this value.
  Closed { message: String },
}

/// Values emitted by one finite request activation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RequestEvent {
  /// An event correlated to this activation's subscription identifier.
  Event(Event),
  /// The relay completed the stored-event result set.
  Eose,
  /// The relay closed the request with its reason.
  Closed { message: String },
}

impl From<SubscriptionEvent> for RequestEvent {
  fn from(message: SubscriptionEvent) -> Self {
    match message {
      SubscriptionEvent::Event(event) => Self::Event(event),
      SubscriptionEvent::Eose => Self::Eose,
      SubscriptionEvent::Closed { message } => Self::Closed { message },
    }
  }
}

/// The relay's acknowledgement for one immutable event identifier.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishAck {
  /// Whether the relay reports accepting the event.
  pub accepted: bool,
  /// The relay-controlled acknowledgement message, retained verbatim.
  pub message: String,
}

/// Concrete failure terminating one publish attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PublishError<P> {
  /// The outbound EVENT could not be admitted by the socket.
  Admission(SendError),
  /// The backend cannot provide correlated NIP-01 acknowledgements.
  CapabilityMissing(RelayCapability),
  /// The bounded reply view lost values after EVENT admission.
  Lagged { missed: u64 },
  /// The owning transport explicitly cancelled the admitted attempt.
  Cancelled(P),
  /// The transport definitively ended this operation before acknowledgement.
  Transport(P),
  /// The admitted EVENT may have been persisted before transport loss.
  Indeterminate { cause: PublishIndeterminateCause<P> },
  /// No correlated acknowledgement arrived before the deadline.
  Timeout { duration: Duration },
}

/// Concrete reason an admitted publish has an indeterminate outcome.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PublishIndeterminateCause<P> {
  /// The transport reported disconnection after admission.
  Transport(P),
  /// The bounded reply source ended without a terminal value.
  ReplyViewExhausted,
}

impl<P: fmt::Debug> fmt::Display for PublishError<P> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Admission(error) => write!(f, "publish admission failed: {error}"),
      Self::CapabilityMissing(capability) => {
        write!(f, "relay capability is missing: {capability:?}")
      }
      Self::Lagged { missed } => write!(f, "publish missed {missed} relay values"),
      Self::Cancelled(parent) => write!(f, "publish was cancelled: {parent:?}"),
      Self::Transport(parent) => write!(f, "publish transport terminated: {parent:?}"),
      Self::Indeterminate { cause } => {
        write!(
          f,
          "publish outcome is indeterminate after admission: {cause:?}"
        )
      }
      Self::Timeout { duration } => write!(f, "publish timed out after {duration:?}"),
    }
  }
}

impl<P: fmt::Debug> std::error::Error for PublishError<P> {}

/// Concrete failure terminating one relay operation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RelayOperationError<P> {
  /// The typed request was rejected before transport admission.
  InvalidInput(Nip01EncodeError),
  /// The outbound request could not be admitted by the socket.
  Admission(SendError),
  /// The backend cannot provide a required protocol capability.
  CapabilityMissing(RelayCapability),
  /// The bounded operation view lost relay values.
  Lagged { missed: u64 },
  /// The owning transport emitted a terminal parent value.
  Transport(P),
  /// The operation did not reach its protocol terminal before its deadline.
  Timeout { duration: Duration },
  /// The admitted operation's bounded reply source ended unexpectedly.
  ReplyViewExhausted,
}

/// A nonfatal relay-wide diagnostic emitted independently of operations.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RelayDiagnostic {
  /// An uncorrelated NIP-01 notice from the relay.
  Notice { message: String },
  /// A malformed or structurally invalid relay frame.
  Decode(Nip01DecodeError),
}

/// Cloneable source of decoded, non-diagnostic relay messages.
#[derive(Clone)]
pub struct RelayMessageSource<S> {
  relay: Relay<S>,
}

impl<S: TypedRelaySocket> Source for RelayMessageSource<S> {
  type Event = RelayMessage;

  fn events(&self) -> BoxStream<Self::Event> {
    Box::pin(self.relay.observed_events().filter_map(|event| async move {
      match event {
        RelayEvent::Message(RelayMessage::Notice(_)) => None,
        RelayEvent::Message(message) => Some(message),
        RelayEvent::Parent(_) | RelayEvent::DecodeError(_) => None,
      }
    }))
  }
}

/// Cloneable source of relay-wide notices and decode failures.
#[derive(Clone)]
pub struct RelayDiagnosticSource<S> {
  relay: Relay<S>,
}

impl<S: TypedRelaySocket> Source for RelayDiagnosticSource<S> {
  type Event = RelayDiagnostic;

  fn events(&self) -> BoxStream<Self::Event> {
    Box::pin(self.relay.observed_events().filter_map(|event| async move {
      match event {
        RelayEvent::Message(RelayMessage::Notice(message)) => {
          Some(RelayDiagnostic::Notice { message })
        }
        RelayEvent::DecodeError(error) => Some(RelayDiagnostic::Decode(error)),
        RelayEvent::Message(_) | RelayEvent::Parent(_) => None,
      }
    }))
  }
}

impl<P: fmt::Debug> fmt::Display for RelayOperationError<P> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::InvalidInput(error) => write!(f, "invalid request input: {error}"),
      Self::Admission(error) => write!(f, "request admission failed: {error}"),
      Self::CapabilityMissing(capability) => {
        write!(f, "relay capability is missing: {capability:?}")
      }
      Self::Lagged { missed } => write!(f, "subscription missed {missed} relay values"),
      Self::Transport(parent) => write!(f, "transport terminated: {parent:?}"),
      Self::Timeout { duration } => write!(f, "operation timed out after {duration:?}"),
      Self::ReplyViewExhausted => write!(f, "admitted operation reply view was exhausted"),
    }
  }
}

impl<P: fmt::Debug> std::error::Error for RelayOperationError<P> {}

/// Failure to admit a typed NIP-01 `REQ`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReqAdmissionError {
  /// The request was invalid and no transport send was attempted.
  InvalidInput(Nip01EncodeError),
  /// The encoded request could not be admitted by the transport.
  Transport(SendError),
}

impl fmt::Display for ReqAdmissionError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::InvalidInput(error) => write!(f, "invalid REQ input: {error}"),
      Self::Transport(error) => write!(f, "REQ transport admission failed: {error}"),
    }
  }
}

impl std::error::Error for ReqAdmissionError {}

#[derive(Clone)]
/// Client-side NIP-01 codec layered over a raw frame socket.
pub struct Nip01Codec<S> {
  inner: S,
}

impl<S> Nip01Codec<S> {
  /// Wraps a raw socket without starting any work.
  pub fn new(inner: S) -> Self {
    Self { inner }
  }

  /// Returns the raw socket beneath this codec.
  pub fn inner(&self) -> &S {
    &self.inner
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Whether an operation ends at EOSE or continues with live events.
pub enum ReqMode {
  Subscribe,
  Request,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Individual protocol behavior that a typed backend may or may not provide.
pub enum RelayCapability {
  Eose,
  ClosedReason,
  PublishAck,
  MultipleFilters,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Capability declaration used by operation and serving adapters.
pub struct RelayCapabilities {
  pub eose: bool,
  pub closed_reason: bool,
  pub publish_ack: bool,
  pub multiple_filters: bool,
}

impl RelayCapabilities {
  fn check_req(self, filters: &[Filter]) -> Result<(), RelayCapability> {
    if filters.len() > 1 && !self.multiple_filters {
      return Err(RelayCapability::MultipleFilters);
    }
    if !self.eose {
      return Err(RelayCapability::Eose);
    }
    if !self.closed_reason {
      return Err(RelayCapability::ClosedReason);
    }
    Ok(())
  }

  /// Capabilities provided by a normal NIP-01 wire connection.
  pub const WIRE: Self = Self {
    eose: true,
    closed_reason: true,
    publish_ack: true,
    multiple_filters: true,
  };
}

/// A socket that already exchanges typed NIP-01 messages.
pub trait TypedRelaySocket: Clone + Send + Sync + 'static {
  /// Backend-specific values retained beside decoded relay replies.
  type ParentEvent: Clone + Send + ParentSignal + 'static;

  /// A passive view must never acquire connection demand.
  fn observe_relay(&self) -> Option<BoxStream<RelayEvent<Self::ParentEvent>>> {
    None
  }

  // Broadcast adapters without a passive view can share one extra cursor
  // for peer state while an operation is alive. Independent reply queues
  // cannot safely provide that additional cursor.
  fn observe_while_active(&self) -> Option<BoxStream<RelayEvent<Self::ParentEvent>>> {
    None
  }

  fn relay_url(&self) -> &str {
    ""
  }

  fn reconnect(&self) {}

  /// Opens a new view over typed replies and parent values.
  fn relay_events(&self) -> BoxStream<RelayEvent<Self::ParentEvent>>;

  /// An optional, pre-admission reply view for a set of wire IDs. A routed
  /// socket must preserve finite request ordering and report terminal loss.
  fn request_router(&self) -> Option<RequestRouter<'_, Self::ParentEvent>> {
    None
  }
  /// Starts a subscription or finite request under an explicit operation ID.
  fn send_req(
    &self,
    id: String,
    filters: Vec<Filter>,
    mode: ReqMode,
  ) -> BoxFuture<'static, Result<(), ReqAdmissionError>>;
  /// Cancels the named subscription without waiting.
  fn close_req(&self, id: String) -> Result<(), SendError>;
  /// Publishes an event to the backend.
  fn send_event(&self, event: Event) -> BoxFuture<'static, Result<(), SendError>>;
  /// Sends one extension frame. Legacy sockets can still handle standard NIP-01.
  fn send_message(&self, message: ClientMessage) -> BoxFuture<'static, Result<(), SendError>> {
    let socket = self.clone();
    Box::pin(async move {
      match message {
        ClientMessage::Event(event) => socket.send_event(event).await,
        ClientMessage::Req { id, filters } => socket
          .send_req(id, filters, ReqMode::Subscribe)
          .await
          .map_err(|error| SendError::Failed(error.to_string())),
        message => socket.try_send_message(message),
      }
    })
  }
  fn try_send_message(&self, message: ClientMessage) -> Result<(), SendError> {
    match message {
      ClientMessage::Close { id } => self.close_req(id),
      _ => Err(SendError::Failed("unsupported relay message".into())),
    }
  }
  /// Describes which NIP-01 terminal signals this backend can prove.
  fn capabilities(&self) -> RelayCapabilities;
  /// Permanently stops this backend.
  fn shutdown(&self);
}

impl<S: RawRelaySocket> TypedRelaySocket for Nip01Codec<S> {
  type ParentEvent = S::ParentEvent;

  fn relay_url(&self) -> &str {
    self.inner.relay_url()
  }

  fn reconnect(&self) {
    self.inner.reconnect()
  }

  fn observe_relay(&self) -> Option<BoxStream<RelayEvent<Self::ParentEvent>>> {
    self.inner.observe_replies()
  }

  fn observe_while_active(&self) -> Option<BoxStream<RelayEvent<Self::ParentEvent>>> {
    Some(self.relay_events())
  }

  fn relay_events(&self) -> BoxStream<RelayEvent<Self::ParentEvent>> {
    decode_frames::<S>(self.inner.open_events())
  }

  fn request_router(&self) -> Option<RequestRouter<'_, Self::ParentEvent>> {
    self.inner.request_router()
  }

  fn send_req(
    &self,
    id: String,
    filters: Vec<Filter>,
    _mode: ReqMode,
  ) -> BoxFuture<'static, Result<(), ReqAdmissionError>> {
    let socket = self.inner.clone();
    Box::pin(async move {
      let raw = ClientMessage::Req { id, filters }
        .to_json()
        .map_err(ReqAdmissionError::InvalidInput)?;
      socket
        .send(SocketFrame::Text(raw))
        .await
        .map_err(ReqAdmissionError::Transport)
    })
  }

  fn close_req(&self, id: String) -> Result<(), SendError> {
    self.try_send_message(ClientMessage::Close { id })
  }

  fn send_event(&self, event: Event) -> BoxFuture<'static, Result<(), SendError>> {
    self.send_message(ClientMessage::Event(event))
  }

  fn send_message(&self, message: ClientMessage) -> BoxFuture<'static, Result<(), SendError>> {
    encode_and_send(&self.inner, message)
  }

  fn try_send_message(&self, message: ClientMessage) -> Result<(), SendError> {
    let raw = message
      .to_json()
      .map_err(|error| SendError::Failed(error.0))?;
    self.inner.try_send(SocketFrame::Text(raw))
  }

  fn capabilities(&self) -> RelayCapabilities {
    self.inner.advertised_capabilities()
  }

  fn shutdown(&self) {
    self.inner.shutdown();
  }
}

fn decode_frames<S: RawRelaySocket>(
  events: BoxStream<S::Event>,
) -> BoxStream<RelayEvent<S::ParentEvent>> {
  Box::pin(events.map(|event| match S::split_event(event) {
    Ok(frame) => decode_frame(&frame),
    Err(parent) => RelayEvent::Parent(parent),
  }))
}

fn decode_frame<P>(frame: &SocketFrame) -> RelayEvent<P> {
  let raw = match frame {
    SocketFrame::Text(raw) => raw.as_str(),
    SocketFrame::Binary(bytes) => match std::str::from_utf8(bytes) {
      Ok(raw) => raw,
      Err(_) => {
        return RelayEvent::DecodeError(Nip01DecodeError {
          raw: String::from_utf8_lossy(bytes).into_owned(),
          error: "binary relay frame is not UTF-8".into(),
        });
      }
    },
  };
  match decode_incoming(raw, true) {
    Ok(message) => RelayEvent::Message(message),
    Err(error) => RelayEvent::DecodeError(error),
  }
}

fn encode_and_send<S: Duplex<Outbound = SocketFrame>>(
  socket: &S,
  message: ClientMessage,
) -> BoxFuture<'static, Result<(), SendError>> {
  let socket = socket.clone();
  Box::pin(async move {
    let raw = message
      .to_json()
      .map_err(|error| SendError::Failed(error.to_string()))?;
    socket.send(SocketFrame::Text(raw)).await
  })
}

fn wrap_events<P: Send + 'static>(
  events: BoxStream<RelayEvent<P>>,
) -> BoxStream<RelayEvent<MultiplexParent<P>>> {
  Box::pin(events.map(|event| match event {
    RelayEvent::Message(message) => RelayEvent::Message(message),
    RelayEvent::Parent(parent) => RelayEvent::Parent(MultiplexParent::Inner(parent)),
    RelayEvent::DecodeError(error) => RelayEvent::DecodeError(error),
  }))
}

impl<S: TypedRelaySocket> TypedRelaySocket for Multiplex<S> {
  type ParentEvent = MultiplexParent<S::ParentEvent>;

  fn relay_url(&self) -> &str {
    self.inner().relay_url()
  }

  fn reconnect(&self) {
    self.inner().reconnect()
  }

  fn observe_relay(&self) -> Option<BoxStream<RelayEvent<Self::ParentEvent>>> {
    self.inner().observe_relay().map(wrap_events)
  }

  fn observe_while_active(&self) -> Option<BoxStream<RelayEvent<Self::ParentEvent>>> {
    self.inner().observe_while_active().map(wrap_events)
  }

  fn relay_events(&self) -> BoxStream<RelayEvent<Self::ParentEvent>> {
    wrap_events(self.inner().relay_events())
  }

  fn request_router(&self) -> Option<RequestRouter<'_, Self::ParentEvent>> {
    let route = self.inner().request_router()?;
    Some(Box::new(move |ids, mode| wrap_events(route(ids, mode))))
  }

  fn send_req(
    &self,
    id: String,
    filters: Vec<Filter>,
    mode: ReqMode,
  ) -> BoxFuture<'static, Result<(), ReqAdmissionError>> {
    self.inner().send_req(id, filters, mode)
  }

  fn close_req(&self, id: String) -> Result<(), SendError> {
    self.inner().close_req(id)
  }

  fn send_event(&self, event: Event) -> BoxFuture<'static, Result<(), SendError>> {
    self.inner().send_event(event)
  }

  fn send_message(&self, message: ClientMessage) -> BoxFuture<'static, Result<(), SendError>> {
    self.inner().send_message(message)
  }

  fn try_send_message(&self, message: ClientMessage) -> Result<(), SendError> {
    self.inner().try_send_message(message)
  }

  fn capabilities(&self) -> RelayCapabilities {
    self.inner().capabilities()
  }

  fn shutdown(&self) {
    TypedRelaySocket::shutdown(self.inner());
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// Values produced by [`Relay::req`] and [`Relay::request`].
pub enum ReqEvent<P> {
  /// The request was invalid and no activation resources were allocated.
  InvalidInput(Nip01EncodeError),
  Parent(P),
  Opened {
    id: String,
  },
  Event(Event),
  Eose,
  Closed(String),
  Notice(String),
  DecodeError(Nip01DecodeError),
  CapabilityMissing(RelayCapability),
  Error(String),
  Completed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// Values produced by [`Relay::publish`].
pub enum PublishEvent<P> {
  Parent(P),
  Sent { event_id: String },
  Ok { accepted: bool, message: String },
  Notice(String),
  DecodeError(Nip01DecodeError),
  CapabilityMissing(RelayCapability),
  Error(String),
  Completed,
}

#[derive(Clone)]
/// Functional NIP-01 operation layer over a typed relay socket.
pub struct Relay<S> {
  socket: S,
  config: RelayConfig,
  runtime: Arc<RelayRuntime>,
  pub(super) group_entry: super::pool::GroupEntry<S>,
}

/// Default deadlines applied by the relay convenience operations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RelayConfig {
  /// Whole-operation deadline for a finite request.
  pub request_timeout: Duration,
  /// Deadline for a publish acknowledgement.
  pub publish_timeout: Duration,
}

impl Default for RelayConfig {
  fn default() -> Self {
    Self {
      request_timeout: Duration::from_secs(30),
      publish_timeout: Duration::from_secs(15),
    }
  }
}

impl RelayConfig {
  /// Replaces the finite request deadline.
  pub fn with_request_timeout(mut self, timeout: Duration) -> Self {
    assert!(!timeout.is_zero(), "request timeout must be non-zero");
    self.request_timeout = timeout;
    self
  }

  /// Replaces the publish acknowledgement deadline.
  pub fn with_publish_timeout(mut self, timeout: Duration) -> Self {
    assert!(!timeout.is_zero(), "publish timeout must be non-zero");
    self.publish_timeout = timeout;
    self
  }
}

impl<S: TypedRelaySocket> Relay<S> {
  pub fn same_instance(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.runtime, &other.runtime)
  }

  /// Creates a relay over the supplied typed socket stack.
  pub fn new(socket: S) -> Self {
    Self::with_options(socket, RelayOptions::default())
  }

  /// Creates a relay with explicit operation defaults.
  pub fn with_config(socket: S, config: RelayConfig) -> Self {
    assert!(
      !config.request_timeout.is_zero(),
      "request timeout must be non-zero"
    );
    assert!(
      !config.publish_timeout.is_zero(),
      "publish timeout must be non-zero"
    );
    let mut relay = Self::new(socket);
    relay.config = config;
    relay
  }

  /// Returns the typed socket beneath this operation layer.
  pub fn socket(&self) -> &S {
    &self.socket
  }
}

impl<S: TypedRelaySocket> Relay<S> {
  /// Returns the capabilities declared by the backend.
  pub fn capabilities(&self) -> RelayCapabilities {
    self.socket.capabilities()
  }

  /// Returns an inert, cloneable source of decoded correlated relay messages.
  pub fn messages(&self) -> RelayMessageSource<S> {
    RelayMessageSource {
      relay: self.clone(),
    }
  }

  /// Returns an inert, cloneable source of relay-wide diagnostics.
  pub fn diagnostics(&self) -> RelayDiagnosticSource<S> {
    RelayDiagnosticSource {
      relay: self.clone(),
    }
  }

  /// Creates an inert, reusable live-subscription factory.
  ///
  /// Each activation opens its own bounded routing view and allocates a fresh
  /// subscription identifier on first poll. It sends one `REQ` and remains
  /// atomic to the transport session that admitted that request.
  pub fn subscribe(
    &self,
    filters: Vec<Filter>,
  ) -> OperationSpec<SubscriptionEvent, RelayOperationError<S::ParentEvent>, CloseReqOnDrop<S>> {
    self.checked_req(filters, ReqMode::Subscribe)
  }

  /// Legacy raw subscription view retaining transport events.
  pub fn req(&self, filters: Vec<Filter>) -> BoxStream<ReqEvent<S::ParentEvent>> {
    self.req_with_mode(filters, ReqMode::Subscribe)
  }

  /// Creates an inert finite request using the relay's default deadline.
  pub fn request(
    &self,
    filters: Vec<Filter>,
  ) -> OperationSpec<RequestEvent, RelayOperationError<S::ParentEvent>, ()> {
    self.request_with_timeout(filters, self.config.request_timeout)
  }

  /// Creates an inert finite request with a per-operation deadline override.
  pub fn request_with_timeout(
    &self,
    filters: Vec<Filter>,
    timeout: Duration,
  ) -> OperationSpec<RequestEvent, RelayOperationError<S::ParentEvent>, ()> {
    assert!(!timeout.is_zero(), "request timeout must be non-zero");
    let source = self
      .checked_req(filters, ReqMode::Request)
      .timeout(timeout, RelayOperationError::Timeout { duration: timeout });
    OperationSpec::new(move || {
      let events = source.activate().map(|item| item.map(RequestEvent::from));
      Ok(((), Box::pin(events)))
    })
  }

  fn checked_req(
    &self,
    filters: Vec<Filter>,
    mode: ReqMode,
  ) -> OperationSpec<SubscriptionEvent, RelayOperationError<S::ParentEvent>, CloseReqOnDrop<S>> {
    let relay = self.clone();
    let socket = self.socket.clone();
    OperationSpec::new(move || {
      validate_req_filters(&filters).map_err(RelayOperationError::InvalidInput)?;
      socket
        .capabilities()
        .check_req(&filters)
        .map_err(RelayOperationError::CapabilityMissing)?;
      let id = next_subscription_id();
      // Subscribe before admission so an immediate response is already routed.
      let mut events = relay.request_events(std::slice::from_ref(&id), mode);
      let close = CloseReqOnDrop::new(socket.clone(), id.clone());
      let cleanup = close.state.clone();
      let socket = socket.clone();
      let filters = filters.clone();
      let values = stream! {
        socket.send_req(id.clone(), filters, mode)
          .await
          .map_err(|error| match error {
            ReqAdmissionError::InvalidInput(error) => RelayOperationError::InvalidInput(error),
            ReqAdmissionError::Transport(error) => RelayOperationError::Admission(error),
          })?;
        cleanup.lock().unwrap().armed = true;
        while let Some(incoming) = events.next().await {
          match incoming {
            RelayEvent::Parent(parent) => {
              if let Some(StreamError::Lagged { missed }) = parent.stream_error() {
                yield Err(RelayOperationError::Lagged { missed });
                return;
              }
              if parent.terminal() || parent.operation_finished(&id) {
                cleanup.lock().unwrap().armed = false;
                yield Err(RelayOperationError::Transport(parent));
                return;
              }
            }
            RelayEvent::Message(RelayMessage::Event { id: incoming, event }) if incoming == id => {
              yield Ok(SubscriptionEvent::Event(event));
            }
            RelayEvent::Message(RelayMessage::Eose { id: incoming }) if incoming == id => {
              if mode == ReqMode::Request {
                attempt_close(&socket, &id, &cleanup);
                drop(events);
                yield Ok(SubscriptionEvent::Eose);
                return;
              }
              yield Ok(SubscriptionEvent::Eose);
            }
            RelayEvent::Message(RelayMessage::Closed { id: incoming, message }) if incoming == id => {
              cleanup.lock().unwrap().armed = false;
              yield Ok(SubscriptionEvent::Closed { message });
              return;
            }
            RelayEvent::DecodeError(_) | RelayEvent::Message(_) => {}
          }
        }
        attempt_close(&socket, &id, &cleanup);
        yield Err(RelayOperationError::ReplyViewExhausted);
      };
      Ok((close, Box::pin(values)))
    })
  }

  fn req_with_mode(
    &self,
    filters: Vec<Filter>,
    mode: ReqMode,
  ) -> BoxStream<ReqEvent<S::ParentEvent>> {
    let relay = self.clone();
    let socket = self.socket.clone();
    let capabilities = socket.capabilities();
    Box::pin(stream! {
      if let Err(error) = validate_req_filters(&filters) {
        yield ReqEvent::InvalidInput(error);
        return;
      }
      let id = next_subscription_id();
      if filters.len() > 1 && !capabilities.multiple_filters {
        yield ReqEvent::CapabilityMissing(RelayCapability::MultipleFilters);
        return;
      }
      let mut close = CloseReqOnDrop::new(socket.clone(), id.clone());
      if !capabilities.eose {
        yield ReqEvent::CapabilityMissing(RelayCapability::Eose);
      }
      if !capabilities.closed_reason {
        yield ReqEvent::CapabilityMissing(RelayCapability::ClosedReason);
      }

      let mut events = relay.observed_events();
      match socket.send_req(id.clone(), filters.clone(), mode).await {
        Ok(()) => {
          close.state.lock().unwrap().armed = true;
          yield ReqEvent::Opened { id: id.clone() };
        }
        Err(ReqAdmissionError::InvalidInput(error)) => {
          yield ReqEvent::InvalidInput(error);
          return;
        }
        Err(ReqAdmissionError::Transport(error)) => {
          yield ReqEvent::Error(error.to_string());
          return;
        }
      }

      while let Some(event) = events.next().await {
        match event {
          RelayEvent::Parent(parent) => {
            let finished = parent.operation_finished(&id);
            let disconnected = parent.disconnected();
            let armed = close.state.lock().unwrap().armed;
            if finished || (armed && disconnected) {
              close.state.lock().unwrap().armed = false;
            }
            yield ReqEvent::Parent(parent);
            if finished || disconnected {
              yield ReqEvent::Completed;
              return;
            }
          }
          RelayEvent::DecodeError(error) => yield ReqEvent::DecodeError(error),
          RelayEvent::Message(RelayMessage::Event { id: message_id, event }) if message_id == id => {
            yield ReqEvent::Event(event);
          }
          RelayEvent::Message(RelayMessage::Eose { id: message_id }) if message_id == id => {
            if mode == ReqMode::Request {
              close.attempt();
            }
            yield ReqEvent::Eose;
            if mode == ReqMode::Request {
              yield ReqEvent::Completed;
              return;
            }
          }
          RelayEvent::Message(RelayMessage::Closed { id: message_id, message }) if message_id == id => {
            close.state.lock().unwrap().armed = false;
            yield ReqEvent::Closed(message);
            yield ReqEvent::Completed;
            return;
          }
          RelayEvent::Message(RelayMessage::Notice(message)) => yield ReqEvent::Notice(message),
          RelayEvent::Message(_) => {}
        }
      }
      yield ReqEvent::Error("admitted operation reply view was exhausted".into());
    })
  }

  #[cfg(test)]
  fn legacy_request(&self, filters: Vec<Filter>) -> BoxStream<ReqEvent<S::ParentEvent>> {
    self.req_with_mode(filters, ReqMode::Request)
  }

  /// Creates a one-attempt publication factory using the default deadline.
  ///
  /// This convenience never retries. A transport loss after admission is
  /// indeterminate because the relay may already have persisted the event.
  pub fn publish(
    &self,
    event: Event,
  ) -> OperationSpec<PublishAck, PublishError<S::ParentEvent>, ()> {
    self.publish_with_timeout(event, self.config.publish_timeout)
  }

  /// Creates a one-attempt publication factory with a deadline override.
  pub fn publish_with_timeout(
    &self,
    event: Event,
    timeout: Duration,
  ) -> OperationSpec<PublishAck, PublishError<S::ParentEvent>, ()> {
    assert!(!timeout.is_zero(), "publish timeout must be non-zero");
    self
      .publish_attempt(event)
      .timeout(timeout, PublishError::Timeout { duration: timeout })
  }

  /// Creates the atomic, deadline-free publish attempt used for explicit composition.
  ///
  /// Applying generic retry to this factory is intentionally possible, but may
  /// replay an EVENT whose prior admitted attempt has an indeterminate outcome.
  pub fn publish_attempt(
    &self,
    event: Event,
  ) -> OperationSpec<PublishAck, PublishError<S::ParentEvent>, ()> {
    let relay = self.clone();
    let socket = self.socket.clone();
    OperationSpec::new(move || {
      if !socket.capabilities().publish_ack {
        return Err(PublishError::CapabilityMissing(RelayCapability::PublishAck));
      }
      let event = event.clone();
      let event_id = event.id.clone();
      // Open the view before admission so an immediate OK cannot race past it.
      let mut events = relay.request_events(std::slice::from_ref(&event_id), ReqMode::Request);
      let operation_socket = socket.clone();
      let values = stream! {
        operation_socket
          .send_event(event)
          .await
          .map_err(PublishError::Admission)?;

        while let Some(incoming) = events.next().await {
          match incoming {
            RelayEvent::Parent(parent) => {
              let error = if let Some(StreamError::Lagged { missed }) = parent.stream_error() {
                PublishError::Lagged { missed }
              } else if parent.cancelled() {
                PublishError::Cancelled(parent)
              } else if parent.disconnected() {
                PublishError::Indeterminate {
                  cause: PublishIndeterminateCause::Transport(parent),
                }
              } else if parent.terminal() || parent.operation_finished(&event_id) {
                PublishError::Transport(parent)
              } else {
                continue;
              };
              yield Err(error);
              return;
            }
            RelayEvent::Message(RelayMessage::Ok {
              event_id: incoming_id,
              accepted,
              message,
            }) if incoming_id == event_id => {
              yield Ok(PublishAck { accepted, message });
              return;
            }
            RelayEvent::DecodeError(_) | RelayEvent::Message(_) => {}
          }
        }
        yield Err(PublishError::Indeterminate {
          cause: PublishIndeterminateCause::ReplyViewExhausted,
        });
      };
      Ok(((), Box::pin(values)))
    })
  }

  /// Opens the legacy publication event stream.
  #[cfg(test)]
  fn legacy_publish(&self, event: Event) -> BoxStream<PublishEvent<S::ParentEvent>> {
    let relay = self.clone();
    let socket = self.socket.clone();
    let capabilities = socket.capabilities();
    let event_id = event.id.clone();
    Box::pin(stream! {
      if !capabilities.publish_ack {
        yield PublishEvent::CapabilityMissing(RelayCapability::PublishAck);
      }
      let mut events = relay.observed_events();
      match socket.send_event(event.clone()).await {
        Ok(()) => yield PublishEvent::Sent { event_id: event_id.clone() },
        Err(error) => { yield PublishEvent::Error(error.to_string()); return; }
      }

      while let Some(incoming) = events.next().await {
        match incoming {
          RelayEvent::Parent(parent) => {
            let disconnected = parent.disconnected();
            let finished = parent.operation_finished(&event_id);
            yield PublishEvent::Parent(parent);
            if disconnected {
              yield PublishEvent::Error("connection lost before publish acknowledgement".into());
              return;
            }
            if finished {
              yield PublishEvent::Completed;
              return;
            }
          }
          RelayEvent::DecodeError(error) => yield PublishEvent::DecodeError(error),
          RelayEvent::Message(RelayMessage::Ok { event_id: incoming_id, accepted, message }) if incoming_id == event_id => {
            yield PublishEvent::Ok { accepted, message };
            yield PublishEvent::Completed;
            return;
          }
          RelayEvent::Message(RelayMessage::Notice(message)) => yield PublishEvent::Notice(message),
          RelayEvent::Message(_) => {}
        }
      }
    })
  }

  /// Permanently stops the underlying backend.
  pub fn shutdown(&self) {
    self.runtime.close();
    self.socket.shutdown();
  }
}

struct CloseReqState {
  armed: bool,
  attempted: bool,
}

/// Admission-scoped, operation-local best-effort `CLOSE` guard.
pub struct CloseReqOnDrop<S: TypedRelaySocket> {
  socket: S,
  id: String,
  state: Arc<Mutex<CloseReqState>>,
}

impl<S: TypedRelaySocket> CloseReqOnDrop<S> {
  fn new(socket: S, id: String) -> Self {
    Self {
      socket,
      id,
      state: Arc::new(Mutex::new(CloseReqState {
        armed: false,
        attempted: false,
      })),
    }
  }

  fn attempt(&mut self) {
    attempt_close(&self.socket, &self.id, &self.state);
  }
}

fn attempt_close<S: TypedRelaySocket>(socket: &S, id: &str, state: &Arc<Mutex<CloseReqState>>) {
  {
    let mut state = state.lock().unwrap();
    if !state.armed || state.attempted {
      return;
    }
    state.armed = false;
    state.attempted = true;
  }
  // Cleanup is bounded and best-effort. Failure belongs to this completed
  // operation and must never turn into shutdown of the shared relay socket.
  let _ = socket.close_req(id.to_owned());
}

impl<S: TypedRelaySocket> Drop for CloseReqOnDrop<S> {
  fn drop(&mut self) {
    self.attempt();
  }
}

#[cfg(test)]
mod parity;

#[cfg(test)]
mod tests {
  mod contracts;

  use super::*;
  use futures_util::{FutureExt, Stream, StreamExt};
  use std::collections::VecDeque;
  use std::pin::Pin;
  use std::sync::atomic::AtomicBool;
  use std::sync::{Arc, Mutex};
  use tokio::sync::mpsc;

  #[derive(Clone, Debug, PartialEq, Eq)]
  enum TreeEvent {
    Opened,
    Disconnected,
    Cancelled,
    Finished(String),
  }

  impl ParentSignal for TreeEvent {
    fn disconnected(&self) -> bool {
      matches!(self, Self::Disconnected)
    }

    fn opened(&self) -> bool {
      matches!(self, Self::Opened)
    }

    fn operation_finished(&self, operation: &str) -> bool {
      matches!(self, Self::Finished(id) if id == operation)
    }

    fn terminal(&self) -> bool {
      matches!(self, Self::Disconnected | Self::Cancelled)
    }

    fn cancelled(&self) -> bool {
      matches!(self, Self::Cancelled)
    }
  }

  #[derive(Clone)]
  struct FiniteSocket {
    events: Arc<Mutex<VecDeque<mpsc::Receiver<RelayEvent<TreeEvent>>>>>,
    sends: Arc<Mutex<Vec<String>>>,
    close_ids: Arc<Mutex<Vec<String>>>,
    fail_req: Arc<AtomicBool>,
    invalid_req: bool,
    capabilities: RelayCapabilities,
    fail_publish: Arc<AtomicBool>,
    published: Arc<Mutex<Vec<String>>>,
    close_failure: Arc<AtomicU64>,
    shutdown_calls: Arc<AtomicU64>,
    view_calls: Arc<AtomicU64>,
  }

  impl TypedRelaySocket for FiniteSocket {
    type ParentEvent = TreeEvent;

    fn relay_events(&self) -> BoxStream<RelayEvent<Self::ParentEvent>> {
      self.view_calls.fetch_add(1, Ordering::Relaxed);
      let mut receiver = self.events.lock().unwrap().pop_front().unwrap();
      Box::pin(stream! {
        while let Some(event) = receiver.recv().await {
          yield event;
        }
      })
    }

    fn send_req(
      &self,
      id: String,
      filters: Vec<Filter>,
      _mode: ReqMode,
    ) -> BoxFuture<'static, Result<(), ReqAdmissionError>> {
      let sends = self.sends.clone();
      let fail_req = self.fail_req.clone();
      let invalid_req = self.invalid_req;
      Box::pin(async move {
        validate_req_filters(&filters).map_err(ReqAdmissionError::InvalidInput)?;
        if invalid_req {
          return Err(ReqAdmissionError::InvalidInput(Nip01EncodeError(
            "unsupported filter".into(),
          )));
        }
        if fail_req.load(Ordering::Relaxed) {
          return Err(ReqAdmissionError::Transport(SendError::Stopped));
        }
        sends.lock().unwrap().push(id);
        Ok(())
      })
    }

    fn close_req(&self, id: String) -> Result<(), SendError> {
      self.close_ids.lock().unwrap().push(id);
      match self.close_failure.load(Ordering::Relaxed) {
        1 => Err(SendError::Failed("outbound queue saturated".into())),
        2 => Err(SendError::Stopped),
        _ => Ok(()),
      }
    }
    fn send_event(&self, event: Event) -> BoxFuture<'static, Result<(), SendError>> {
      let fail_publish = self.fail_publish.clone();
      let published = self.published.clone();
      Box::pin(async move {
        if fail_publish.load(Ordering::Relaxed) {
          return Err(SendError::Stopped);
        }
        published.lock().unwrap().push(event.id);
        Ok(())
      })
    }
    fn capabilities(&self) -> RelayCapabilities {
      self.capabilities
    }
    fn shutdown(&self) {
      self.shutdown_calls.fetch_add(1, Ordering::Relaxed);
    }
  }

  fn finite_socket() -> (FiniteSocket, mpsc::Sender<RelayEvent<TreeEvent>>) {
    let (socket, mut senders) = finite_socket_with_streams(1);
    (socket, senders.pop().unwrap())
  }

  fn finite_socket_with_streams(
    count: usize,
  ) -> (FiniteSocket, Vec<mpsc::Sender<RelayEvent<TreeEvent>>>) {
    let mut senders = Vec::with_capacity(count);
    let mut receivers = VecDeque::with_capacity(count);
    for _ in 0..count {
      let (tx, rx) = mpsc::channel(8);
      senders.push(tx);
      receivers.push_back(rx);
    }
    (
      FiniteSocket {
        events: Arc::new(Mutex::new(receivers)),
        sends: Arc::new(Mutex::new(Vec::new())),
        close_ids: Arc::new(Mutex::new(Vec::new())),
        fail_req: Arc::new(AtomicBool::new(false)),
        invalid_req: false,
        capabilities: RelayCapabilities::WIRE,
        fail_publish: Arc::new(AtomicBool::new(false)),
        published: Arc::new(Mutex::new(Vec::new())),
        close_failure: Arc::new(AtomicU64::new(0)),
        shutdown_calls: Arc::new(AtomicU64::new(0)),
        view_calls: Arc::new(AtomicU64::new(0)),
      },
      senders,
    )
  }

  fn event(id: &str) -> Event {
    Event {
      id: id.into(),
      pubkey: "author".into(),
      created_at: 1,
      kind: 1,
      tags: Vec::new(),
      content: String::new(),
      sig: "signature".into(),
    }
  }

  async fn admitted_id(
    request: &mut BoxStream<ReqEvent<TreeEvent>>,
    socket: &FiniteSocket,
  ) -> String {
    let open = request.next().await;
    let id = socket.sends.lock().unwrap().last().unwrap().clone();
    assert_eq!(open, Some(ReqEvent::Opened { id: id.clone() }));
    id
  }

  async fn activate_until_pending<T: Unpin, E: Unpin, L: Unpin>(
    operation: &mut crate::streams::Operation<T, E, L>,
  ) {
    futures_util::future::poll_fn(|cx| {
      assert!(Pin::new(&mut *operation).poll_next(cx).is_pending());
      std::task::Poll::Ready(())
    })
    .await;
  }

  #[tokio::test]
  async fn live_subscription_traces_inert_factory_to_exact_cleanup() {
    let (socket, events) = finite_socket();
    let relay = Relay::new(socket.clone());
    let spec = relay.subscribe(vec![Filter::default()]);
    let clone = spec.clone();
    drop(spec.clone().activate());
    assert!(socket.sends.lock().unwrap().is_empty());
    assert_eq!(socket.view_calls.load(Ordering::Relaxed), 0);

    let mut subscription = clone.activate();
    activate_until_pending(&mut subscription).await;
    let id = socket.sends.lock().unwrap()[0].clone();
    assert_eq!(socket.view_calls.load(Ordering::Relaxed), 1);

    events
      .send(RelayEvent::Message(RelayMessage::Eose { id: id.clone() }))
      .await
      .unwrap();
    assert_eq!(subscription.next().await, Some(Ok(SubscriptionEvent::Eose)));
    events
      .send(RelayEvent::Message(RelayMessage::Closed {
        id: id.clone(),
        message: "blocked".into(),
      }))
      .await
      .unwrap();
    assert!(matches!(
      subscription.next().await,
      Some(Ok(SubscriptionEvent::Closed { message })) if message == "blocked"
    ));
    assert!(subscription.next().await.is_none());
    assert!(socket.close_ids.lock().unwrap().is_empty());
  }

  #[tokio::test]
  async fn concurrent_subscription_activations_route_independently() {
    let (socket, senders) = finite_socket_with_streams(2);
    let spec = Relay::new(socket.clone()).subscribe(vec![Filter::default()]);
    let mut first = spec.activate();
    let mut second = spec.activate();
    activate_until_pending(&mut first).await;
    activate_until_pending(&mut second).await;
    let ids = socket.sends.lock().unwrap().clone();
    assert_eq!(ids.len(), 2);
    assert_ne!(ids[0], ids[1]);

    senders[0]
      .send(RelayEvent::Message(RelayMessage::Event {
        id: ids[1].clone(),
        event: event("wrong"),
      }))
      .await
      .unwrap();
    senders[0]
      .send(RelayEvent::Message(RelayMessage::Event {
        id: ids[0].clone(),
        event: event("first"),
      }))
      .await
      .unwrap();
    senders[1]
      .send(RelayEvent::Message(RelayMessage::Event {
        id: ids[1].clone(),
        event: event("second"),
      }))
      .await
      .unwrap();

    assert!(matches!(
      first.next().await,
      Some(Ok(SubscriptionEvent::Event(Event { id, .. }))) if id == "first"
    ));
    assert!(matches!(
      second.next().await,
      Some(Ok(SubscriptionEvent::Event(Event { id, .. }))) if id == "second"
    ));
    drop(first);
    drop(second);
    let close_ids = socket.close_ids.lock().unwrap().clone();
    assert_eq!(close_ids.len(), 2);
    assert!(close_ids.contains(&ids[0]));
    assert!(close_ids.contains(&ids[1]));
    assert_eq!(socket.shutdown_calls.load(Ordering::Relaxed), 0);
  }

  #[tokio::test]
  async fn finite_request_eose_closes_and_completes() {
    let (socket, events) = finite_socket();
    let mut request = Relay::new(socket.clone())
      .request(vec![Filter::default()])
      .activate();
    activate_until_pending(&mut request).await;
    let id = socket.sends.lock().unwrap()[0].clone();
    events
      .send(RelayEvent::Message(RelayMessage::Event {
        id: id.clone(),
        event: event("match"),
      }))
      .await
      .unwrap();
    events
      .send(RelayEvent::Message(RelayMessage::Eose { id: id.clone() }))
      .await
      .unwrap();

    assert!(matches!(
      request.next().await,
      Some(Ok(RequestEvent::Event(Event { id, .. }))) if id == "match"
    ));
    assert_eq!(request.next().await, Some(Ok(RequestEvent::Eose)));
    assert!(request.next().await.is_none());
    assert_eq!(socket.close_ids.lock().unwrap().as_slice(), &[id]);
  }

  #[tokio::test(start_paused = true)]
  async fn request_deadline_covers_events_until_eose() {
    assert_eq!(
      RelayConfig::default().request_timeout,
      Duration::from_secs(30)
    );
    let (socket, events) = finite_socket();
    let mut request = Relay::new(socket.clone())
      .request_with_timeout(vec![Filter::default()], Duration::from_secs(10))
      .activate();
    activate_until_pending(&mut request).await;
    let id = socket.sends.lock().unwrap()[0].clone();
    tokio::time::advance(Duration::from_secs(7)).await;
    events
      .send(RelayEvent::Message(RelayMessage::Event {
        id,
        event: event("late"),
      }))
      .await
      .unwrap();
    assert_eq!(
      request.next().await,
      Some(Ok(RequestEvent::Event(event("late"))))
    );
    assert!(request.next().now_or_never().is_none());
    tokio::time::advance(Duration::from_secs(3)).await;
    assert!(matches!(
      request.next().await,
      Some(Err(RelayOperationError::Timeout { duration })) if duration == Duration::from_secs(10)
    ));
    assert!(request.next().await.is_none());
    assert_eq!(socket.close_ids.lock().unwrap().len(), 1);
  }

  #[tokio::test(start_paused = true)]
  async fn retried_request_gets_fresh_complete_state() {
    let (socket, senders) = finite_socket_with_streams(2);
    let relay = Relay::with_config(
      socket.clone(),
      RelayConfig::default().with_request_timeout(Duration::from_secs(5)),
    );
    let spec = relay.request(vec![Filter::default()]).retry(1, |error| {
      *error
        == RelayOperationError::Timeout {
          duration: Duration::from_secs(5),
        }
    });
    let mut request = spec.activate();
    activate_until_pending(&mut request).await;
    let first_id = socket.sends.lock().unwrap()[0].clone();
    senders[0]
      .send(RelayEvent::Message(RelayMessage::Event {
        id: first_id.clone(),
        event: event("first"),
      }))
      .await
      .unwrap();
    assert!(matches!(
      request.next().await,
      Some(Ok(RequestEvent::Event(Event { id, .. }))) if id == "first"
    ));
    assert!(request.next().now_or_never().is_none());
    tokio::time::advance(Duration::from_secs(5)).await;
    assert!(request.next().now_or_never().is_none());
    tokio::task::yield_now().await;
    let ids = socket.sends.lock().unwrap().clone();
    assert_eq!(ids.len(), 2);
    assert_ne!(ids[0], ids[1]);
    assert_eq!(socket.view_calls.load(Ordering::Relaxed), 2);
    senders[1]
      .send(RelayEvent::Message(RelayMessage::Event {
        id: ids[1].clone(),
        event: event("second"),
      }))
      .await
      .unwrap();
    senders[1]
      .send(RelayEvent::Message(RelayMessage::Eose {
        id: ids[1].clone(),
      }))
      .await
      .unwrap();
    assert!(matches!(
      request.next().await,
      Some(Ok(RequestEvent::Event(Event { id, .. }))) if id == "second"
    ));
    assert_eq!(request.next().await, Some(Ok(RequestEvent::Eose)));
    assert!(request.next().await.is_none());
    assert_eq!(socket.close_ids.lock().unwrap().len(), 2);
  }

  #[tokio::test]
  async fn concurrent_publish_acknowledgements_route_by_event_id() {
    let (socket, senders) = finite_socket_with_streams(2);
    let relay = Relay::new(socket.clone());
    let mut first = relay.publish(event("first-id")).activate();
    let mut second = relay.publish(event("second-id")).activate();
    activate_until_pending(&mut first).await;
    activate_until_pending(&mut second).await;

    senders[0]
      .send(RelayEvent::Message(RelayMessage::Ok {
        event_id: "second-id".into(),
        accepted: false,
        message: "belongs elsewhere".into(),
      }))
      .await
      .unwrap();
    senders[0]
      .send(RelayEvent::Message(RelayMessage::Ok {
        event_id: "first-id".into(),
        accepted: true,
        message: "stored".into(),
      }))
      .await
      .unwrap();
    senders[1]
      .send(RelayEvent::Message(RelayMessage::Ok {
        event_id: "second-id".into(),
        accepted: false,
        message: "blocked".into(),
      }))
      .await
      .unwrap();

    assert!(matches!(
      first.next().await,
      Some(Ok(PublishAck { accepted: true, message })) if message == "stored"
    ));
    assert!(first.next().await.is_none());
    assert!(matches!(
      second.next().await,
      Some(Ok(PublishAck { accepted: false, message })) if message == "blocked"
    ));
    assert!(second.next().await.is_none());
    assert_eq!(
      socket.published.lock().unwrap().as_slice(),
      &["first-id", "second-id"]
    );
  }

  #[tokio::test(start_paused = true)]
  async fn publish_failure_phase_is_typed_and_indeterminate_after_admission() {
    assert_eq!(
      RelayConfig::default().publish_timeout,
      Duration::from_secs(15)
    );

    let (admission_socket, _events) = finite_socket();
    admission_socket.fail_publish.store(true, Ordering::Relaxed);
    let mut admission = Relay::new(admission_socket)
      .publish(event("admission"))
      .activate();
    assert_eq!(
      admission.next().await,
      Some(Err(PublishError::Admission(SendError::Stopped)))
    );

    let (timeout_socket, _events) = finite_socket();
    let mut timeout = Relay::new(timeout_socket)
      .publish_with_timeout(event("timeout"), Duration::from_secs(3))
      .activate();
    activate_until_pending(&mut timeout).await;
    tokio::time::advance(Duration::from_secs(3)).await;
    assert!(matches!(
      timeout.next().await,
      Some(Err(PublishError::Timeout { duration })) if duration == Duration::from_secs(3)
    ));

    let (cancel_socket, cancel_events) = finite_socket();
    let mut cancelled = Relay::new(cancel_socket)
      .publish(event("cancelled"))
      .activate();
    activate_until_pending(&mut cancelled).await;
    cancel_events
      .send(RelayEvent::Parent(TreeEvent::Cancelled))
      .await
      .unwrap();
    assert_eq!(
      cancelled.next().await,
      Some(Err(PublishError::Cancelled(TreeEvent::Cancelled)))
    );

    let (finished_socket, finished_events) = finite_socket();
    let mut finished = Relay::new(finished_socket)
      .publish(event("finished"))
      .activate();
    activate_until_pending(&mut finished).await;
    finished_events
      .send(RelayEvent::Parent(TreeEvent::Finished("finished".into())))
      .await
      .unwrap();
    assert!(matches!(
      finished.next().await,
      Some(Err(PublishError::Transport(TreeEvent::Finished(id)))) if id == "finished"
    ));

    let (lost_socket, lost_events) = finite_socket();
    let mut lost = Relay::new(lost_socket).publish(event("lost")).activate();
    activate_until_pending(&mut lost).await;
    lost_events
      .send(RelayEvent::Parent(TreeEvent::Disconnected))
      .await
      .unwrap();
    assert_eq!(
      lost.next().await,
      Some(Err(PublishError::Indeterminate {
        cause: PublishIndeterminateCause::Transport(TreeEvent::Disconnected)
      }))
    );
  }

  #[tokio::test]
  async fn convenience_publish_never_replays_but_explicit_retry_can() {
    let (single_socket, single_events) = finite_socket();
    let mut single = Relay::new(single_socket.clone())
      .publish(event("single"))
      .activate();
    activate_until_pending(&mut single).await;
    single_events
      .send(RelayEvent::Parent(TreeEvent::Disconnected))
      .await
      .unwrap();
    assert_eq!(
      single.next().await,
      Some(Err(PublishError::Indeterminate {
        cause: PublishIndeterminateCause::Transport(TreeEvent::Disconnected)
      }))
    );
    assert!(single.next().await.is_none());
    assert_eq!(single_socket.published.lock().unwrap().len(), 1);

    let (retry_socket, retry_events) = finite_socket_with_streams(2);
    let retry_spec = Relay::new(retry_socket.clone())
      .publish_attempt(event("explicit"))
      .retry(1, |error| {
        *error
          == PublishError::Indeterminate {
            cause: PublishIndeterminateCause::Transport(TreeEvent::Disconnected),
          }
      });
    let mut retried = retry_spec.activate();
    activate_until_pending(&mut retried).await;
    retry_events[0]
      .send(RelayEvent::Parent(TreeEvent::Disconnected))
      .await
      .unwrap();
    assert!(retried.next().now_or_never().is_none());
    tokio::task::yield_now().await;
    assert_eq!(retry_socket.published.lock().unwrap().len(), 2);
    retry_events[1]
      .send(RelayEvent::Message(RelayMessage::Ok {
        event_id: "explicit".into(),
        accepted: true,
        message: "stored, perhaps twice".into(),
      }))
      .await
      .unwrap();
    assert_eq!(
      retried.next().await,
      Some(Ok(PublishAck {
        accepted: true,
        message: "stored, perhaps twice".into()
      }))
    );
    assert!(retried.next().await.is_none());
  }

  #[tokio::test]
  async fn retry_rebuilds_disposed_session_tree_without_generation_ids() {
    let (first, first_events) = finite_socket();
    let mut request = Relay::new(first.clone()).legacy_request(vec![Filter::default()]);
    admitted_id(&mut request, &first).await;
    first_events
      .send(RelayEvent::Parent(TreeEvent::Opened))
      .await
      .unwrap();
    first_events
      .send(RelayEvent::Message(RelayMessage::Notice("frame".into())))
      .await
      .unwrap();
    first_events
      .send(RelayEvent::Parent(TreeEvent::Disconnected))
      .await
      .unwrap();
    assert_eq!(
      request.next().await,
      Some(ReqEvent::Parent(TreeEvent::Opened))
    );
    assert_eq!(request.next().await, Some(ReqEvent::Notice("frame".into())));
    assert_eq!(
      request.next().await,
      Some(ReqEvent::Parent(TreeEvent::Disconnected))
    );
    assert_eq!(request.next().await, Some(ReqEvent::Completed));
    assert_eq!(first.sends.lock().unwrap().len(), 1);

    let (replacement, replacement_events) = finite_socket();
    let mut retried = Relay::new(replacement.clone()).legacy_request(vec![Filter::default()]);
    admitted_id(&mut retried, &replacement).await;
    let sent_id = replacement.sends.lock().unwrap()[0].clone();
    replacement_events
      .send(RelayEvent::Message(RelayMessage::Eose {
        id: sent_id.clone(),
      }))
      .await
      .unwrap();
    assert_eq!(retried.next().await, Some(ReqEvent::Eose));
    assert_eq!(retried.next().await, Some(ReqEvent::Completed));
    assert_eq!(replacement.sends.lock().unwrap().len(), 1);
    assert!(first.close_ids.lock().unwrap().is_empty());
    assert_eq!(replacement.close_ids.lock().unwrap().as_slice(), &[sent_id]);
  }

  #[tokio::test]
  async fn finite_request_eose_sends_close_before_completion() {
    let (socket, events) = finite_socket();
    let mut request = Relay::new(socket.clone()).legacy_request(vec![Filter::default()]);
    let id = admitted_id(&mut request, &socket).await;
    events
      .send(RelayEvent::Message(RelayMessage::Eose { id: id.clone() }))
      .await
      .unwrap();

    assert_eq!(request.next().await, Some(ReqEvent::Eose));
    assert_eq!(socket.close_ids.lock().unwrap().as_slice(), &[id]);
    assert_eq!(request.next().await, Some(ReqEvent::Completed));
    assert!(request.next().await.is_none());
    assert_eq!(socket.close_ids.lock().unwrap().len(), 1);
  }

  #[tokio::test]
  async fn admitted_request_drop_sends_one_close() {
    let (socket, _events) = finite_socket();
    let mut request = Relay::new(socket.clone()).req(vec![Filter::default()]);
    let id = admitted_id(&mut request, &socket).await;
    drop(request);
    assert_eq!(socket.close_ids.lock().unwrap().as_slice(), &[id]);
  }

  #[tokio::test]
  async fn pre_admission_request_drop_sends_no_close() {
    let (socket, _events) = finite_socket();
    socket.fail_req.store(true, Ordering::Relaxed);
    let mut request = Relay::new(socket.clone()).legacy_request(vec![Filter::default()]);
    assert_eq!(
      request.next().await,
      Some(ReqEvent::Error(SendError::Stopped.to_string()))
    );
    drop(request);
    assert!(socket.close_ids.lock().unwrap().is_empty());
  }

  #[tokio::test]
  async fn live_request_eose_remains_open_until_drop() {
    let (socket, events) = finite_socket();
    let mut request = Relay::new(socket.clone()).req(vec![Filter::default()]);
    let id = admitted_id(&mut request, &socket).await;
    events
      .send(RelayEvent::Message(RelayMessage::Eose { id: id.clone() }))
      .await
      .unwrap();
    assert_eq!(request.next().await, Some(ReqEvent::Eose));
    assert!(socket.close_ids.lock().unwrap().is_empty());
    drop(request);
    assert_eq!(socket.close_ids.lock().unwrap().as_slice(), &[id]);
  }

  #[tokio::test]
  async fn saturated_request_cleanup_never_shuts_down_shared_socket() {
    let (socket, mut event_senders) = finite_socket_with_streams(2);
    let publication_events = event_senders.pop().unwrap();
    let _request_events = event_senders.pop().unwrap();
    let relay = Relay::new(socket.clone());
    let mut request = relay.legacy_request(vec![Filter::default()]);
    let request_id = admitted_id(&mut request, &socket).await;
    let event = event("unrelated");
    let mut publication = relay.legacy_publish(event);
    assert_eq!(
      publication.next().await,
      Some(PublishEvent::Sent {
        event_id: "unrelated".to_owned()
      })
    );

    socket.close_failure.store(1, Ordering::Relaxed);
    drop(request);
    assert_eq!(socket.close_ids.lock().unwrap().as_slice(), &[request_id]);
    assert_eq!(socket.shutdown_calls.load(Ordering::Relaxed), 0);

    publication_events
      .send(RelayEvent::Message(RelayMessage::Ok {
        event_id: "unrelated".into(),
        accepted: true,
        message: "saved".into(),
      }))
      .await
      .unwrap();
    assert_eq!(
      publication.next().await,
      Some(PublishEvent::Ok {
        accepted: true,
        message: "saved".into()
      })
    );
    assert_eq!(publication.next().await, Some(PublishEvent::Completed));
  }

  #[tokio::test]
  async fn saturated_eose_cleanup_completes_without_socket_shutdown() {
    let (socket, events) = finite_socket();
    let mut request = Relay::new(socket.clone()).legacy_request(vec![Filter::default()]);
    let id = admitted_id(&mut request, &socket).await;
    socket.close_failure.store(1, Ordering::Relaxed);
    events
      .send(RelayEvent::Message(RelayMessage::Eose { id: id.clone() }))
      .await
      .unwrap();
    assert_eq!(request.next().await, Some(ReqEvent::Eose));
    assert_eq!(socket.close_ids.lock().unwrap().as_slice(), &[id]);
    assert_eq!(request.next().await, Some(ReqEvent::Completed));
    assert!(request.next().await.is_none());
    assert_eq!(socket.shutdown_calls.load(Ordering::Relaxed), 0);
  }

  #[tokio::test]
  async fn stopped_driver_cleanup_is_local_and_non_panicking() {
    let (socket, _events) = finite_socket_with_streams(2);
    let mut request = Relay::new(socket.clone()).legacy_request(vec![Filter::default()]);
    let id = admitted_id(&mut request, &socket).await;
    socket.close_failure.store(2, Ordering::Relaxed);
    drop(request);
    assert_eq!(socket.close_ids.lock().unwrap().as_slice(), &[id]);
    assert_eq!(socket.shutdown_calls.load(Ordering::Relaxed), 0);

    socket.close_failure.store(0, Ordering::Relaxed);
    let mut unrelated = Relay::new(socket.clone()).legacy_request(vec![Filter::default()]);
    admitted_id(&mut unrelated, &socket).await;
    assert_eq!(socket.shutdown_calls.load(Ordering::Relaxed), 0);
  }

  #[tokio::test]
  async fn terminal_publication_cannot_consume_replacement_acknowledgement() {
    let (first, first_events) = finite_socket();
    let mut publication = Relay::new(first).legacy_publish(event("shared-id"));
    assert_eq!(
      publication.next().await,
      Some(PublishEvent::Sent {
        event_id: "shared-id".into()
      })
    );
    first_events
      .send(RelayEvent::Parent(TreeEvent::Disconnected))
      .await
      .unwrap();
    assert_eq!(
      publication.next().await,
      Some(PublishEvent::Parent(TreeEvent::Disconnected))
    );
    assert_eq!(
      publication.next().await,
      Some(PublishEvent::Error(
        "connection lost before publish acknowledgement".into()
      ))
    );
    assert!(publication.next().await.is_none());

    let (replacement, replacement_events) = finite_socket();
    let mut retried = Relay::new(replacement).legacy_publish(event("shared-id"));
    assert_eq!(
      retried.next().await,
      Some(PublishEvent::Sent {
        event_id: "shared-id".into()
      })
    );
    replacement_events
      .send(RelayEvent::Message(RelayMessage::Ok {
        event_id: "shared-id".into(),
        accepted: true,
        message: "saved".into(),
      }))
      .await
      .unwrap();
    assert_eq!(
      retried.next().await,
      Some(PublishEvent::Ok {
        accepted: true,
        message: "saved".into()
      })
    );
    assert_eq!(retried.next().await, Some(PublishEvent::Completed));
  }

  #[test]
  fn malformed_frames_and_routing_shapes_remain_typed() {
    let malformed = decode_relay_message("not-json").unwrap_err();
    assert_eq!(malformed.raw, "not-json");

    let event = Event {
      id: "event-id".into(),
      pubkey: "author".into(),
      created_at: 1,
      kind: 1,
      tags: Vec::new(),
      content: String::new(),
      sig: "signature".into(),
    };
    let routed = decode_relay_message(&json!(["EVENT", "wanted", event]).to_string()).unwrap();
    assert!(matches!(routed, RelayMessage::Event { id, .. } if id == "wanted"));
    let acknowledgement = decode_relay_message(r#"["OK","event-id",true,"saved"]"#).unwrap();
    assert!(matches!(
      acknowledgement,
      RelayMessage::Ok { event_id, accepted: true, .. } if event_id == "event-id"
    ));
  }

  #[test]
  fn codec_rejects_every_invalid_phase_three_shape() {
    let too_long = "x".repeat(65);
    for raw in [
      "null".to_owned(),
      "[]".to_owned(),
      r#"[1]"#.to_owned(),
      r#"["REQ","id"]"#.to_owned(),
      r#"["REQ","id",false]"#.to_owned(),
      r#"["CLOSE","id","extra"]"#.to_owned(),
      r#"["EVENT",false]"#.to_owned(),
      r#"["REQ","",{}]"#.to_owned(),
      json!(["REQ", too_long, {}]).to_string(),
    ] {
      assert!(
        decode_client_message(&raw).is_err(),
        "accepted client: {raw}"
      );
    }

    let too_long = "x".repeat(65);
    for raw in [
      "null".to_owned(),
      "[]".to_owned(),
      r#"[1]"#.to_owned(),
      r#"["EVENT","id"]"#.to_owned(),
      r#"["EVENT","id",false]"#.to_owned(),
      r#"["OK","event",1,"saved"]"#.to_owned(),
      r#"["EOSE",1]"#.to_owned(),
      r#"["CLOSED","id"]"#.to_owned(),
      r#"["NOTICE",false]"#.to_owned(),
      r#"["EOSE",""]"#.to_owned(),
      json!(["CLOSED", too_long, "reason"]).to_string(),
    ] {
      assert!(decode_relay_message(&raw).is_err(), "accepted relay: {raw}");
    }

    assert!(decode_client_message(r#"["REQ","x",{}]"#).is_ok());
    assert!(decode_client_message(&json!(["CLOSE", "x".repeat(64)]).to_string()).is_ok());
    assert!(decode_relay_message(r#"["EOSE","x"]"#).is_ok());
    assert!(decode_relay_message(&json!(["EOSE", "x".repeat(64)]).to_string()).is_ok());
  }

  #[tokio::test]
  async fn relay_diagnostics_are_emitted_once_not_per_operation() {
    let (socket, senders) = finite_socket_with_streams(2);
    let relay = Relay::new(socket.clone());
    let mut diagnostics = relay.diagnostics().events();
    let mut subscription = relay.subscribe(vec![Filter::default()]).activate();
    activate_until_pending(&mut subscription).await;

    for sender in &senders {
      sender
        .send(RelayEvent::Message(RelayMessage::Notice(
          "maintenance".into(),
        )))
        .await
        .unwrap();
      sender
        .send(RelayEvent::DecodeError(Nip01DecodeError {
          raw: "broken".into(),
          error: "invalid JSON".into(),
        }))
        .await
        .unwrap();
    }

    assert_eq!(
      diagnostics.next().await,
      Some(RelayDiagnostic::Notice {
        message: "maintenance".into()
      })
    );
    assert!(matches!(
      diagnostics.next().await,
      Some(RelayDiagnostic::Decode(Nip01DecodeError { raw, .. })) if raw == "broken"
    ));
    assert!(
      futures_util::future::poll_fn(|cx| {
        assert!(Pin::new(&mut subscription).poll_next(cx).is_pending());
        std::task::Poll::Ready(true)
      })
      .await
    );
  }

  #[tokio::test]
  async fn public_empty_filter_operations_fail_before_activation() {
    let (socket, _events) = finite_socket();
    let relay = Relay::new(socket.clone());

    let mut subscription = relay.subscribe(Vec::new()).activate();
    assert_eq!(
      subscription.next().await,
      Some(Err(RelayOperationError::InvalidInput(Nip01EncodeError(
        "REQ requires at least one filter".into()
      ))))
    );
    assert!(subscription.next().await.is_none());

    let mut request = relay.request(Vec::new()).activate();
    assert_eq!(
      request.next().await,
      Some(Err(RelayOperationError::InvalidInput(Nip01EncodeError(
        "REQ requires at least one filter".into()
      ))))
    );
    assert!(request.next().await.is_none());
    assert_eq!(socket.view_calls.load(Ordering::Relaxed), 0);
    assert!(socket.sends.lock().unwrap().is_empty());
    assert!(socket.close_ids.lock().unwrap().is_empty());
  }

  #[tokio::test]
  async fn legacy_req_empty_filters_is_typed_and_inert() {
    let (socket, _events) = finite_socket();
    let mut request = Relay::new(socket.clone()).req(Vec::new());
    assert_eq!(
      request.next().await,
      Some(ReqEvent::InvalidInput(Nip01EncodeError(
        "REQ requires at least one filter".into()
      )))
    );
    assert!(request.next().await.is_none());
    assert_eq!(socket.view_calls.load(Ordering::Relaxed), 0);
    assert!(socket.sends.lock().unwrap().is_empty());
    assert!(socket.close_ids.lock().unwrap().is_empty());
  }

  #[tokio::test]
  async fn typed_socket_send_req_rejects_zero_filters_before_transport() {
    let (socket, _events) = finite_socket();
    let direct = socket
      .send_req("direct".into(), Vec::new(), ReqMode::Request)
      .await;
    assert_eq!(
      direct,
      Err(ReqAdmissionError::InvalidInput(Nip01EncodeError(
        "REQ requires at least one filter".into()
      )))
    );
    let multiplex = Multiplex::new(socket.clone())
      .send_req("multiplex".into(), Vec::new(), ReqMode::Request)
      .await;
    assert_eq!(
      multiplex,
      Err(ReqAdmissionError::InvalidInput(Nip01EncodeError(
        "REQ requires at least one filter".into()
      )))
    );
    assert!(socket.sends.lock().unwrap().is_empty());
  }

  #[test]
  fn client_req_rejects_zero_filters() {
    let result = (ClientMessage::Req {
      id: "empty".into(),
      filters: Vec::new(),
    })
    .to_json();
    assert_eq!(
      result,
      Err(Nip01EncodeError("REQ requires at least one filter".into()))
    );
    assert_eq!(
      ClientMessage::Req {
        id: "valid".into(),
        filters: vec![Filter::default()],
      }
      .to_json()
      .unwrap(),
      r#"["REQ","valid",{}]"#
    );
  }

  #[tokio::test]
  async fn public_request_cleans_up_before_eose_is_observed() {
    let (socket, events) = finite_socket();
    let mut request = Relay::new(socket.clone())
      .request(vec![Filter::default()])
      .activate();
    activate_until_pending(&mut request).await;
    let id = socket.sends.lock().unwrap()[0].clone();
    events
      .send(RelayEvent::Message(RelayMessage::Eose { id: id.clone() }))
      .await
      .unwrap();
    assert_eq!(request.next().await, Some(Ok(RequestEvent::Eose)));
    assert_eq!(socket.close_ids.lock().unwrap().as_slice(), &[id]);
    assert!(events.is_closed());
  }

  #[tokio::test]
  async fn admitted_subscribe_exhaustion_is_typed_terminal() {
    let (socket, events) = finite_socket();
    let mut subscription = Relay::new(socket)
      .subscribe(vec![Filter::default()])
      .activate();
    activate_until_pending(&mut subscription).await;
    drop(events);
    assert_eq!(
      subscription.next().await,
      Some(Err(RelayOperationError::ReplyViewExhausted))
    );
    assert!(subscription.next().await.is_none());
  }

  #[tokio::test]
  async fn admitted_request_exhaustion_is_typed_terminal() {
    let (socket, events) = finite_socket();
    let mut request = Relay::new(socket.clone())
      .request(vec![Filter::default()])
      .activate();
    activate_until_pending(&mut request).await;
    drop(events);
    assert_eq!(
      request.next().await,
      Some(Err(RelayOperationError::ReplyViewExhausted))
    );
    assert_eq!(socket.close_ids.lock().unwrap().len(), 1);
    assert!(request.next().await.is_none());
  }

  #[tokio::test]
  async fn admitted_publish_exhaustion_is_indeterminate() {
    let (socket, events) = finite_socket();
    let mut publish = Relay::new(socket)
      .publish_attempt(event("exhausted"))
      .activate();
    activate_until_pending(&mut publish).await;
    drop(events);
    assert_eq!(
      publish.next().await,
      Some(Err(PublishError::Indeterminate {
        cause: PublishIndeterminateCause::ReplyViewExhausted
      }))
    );
    assert!(publish.next().await.is_none());
  }

  #[test]
  fn production_public_surface_has_no_lifecycle_correlation_identifiers() {
    for (name, source) in [
      ("relay", include_str!("protocol.rs")),
      ("transport", include_str!("../transport/connection.rs")),
      ("exports", include_str!("../transport/mod.rs")),
    ] {
      let production = source.split("#[cfg(test)]").next().unwrap();
      assert!(
        !production.contains(&["#[cfg(", "any())]"].concat()),
        "always-false core test gate remains in {name}"
      );
      for forbidden in [
        &["Session", "Id"].concat(),
        &["session", "_id"].concat(),
        &["ep", "och"].concat(),
        &["gener", "ation"].concat(),
        &["send", "_at_"].concat(),
        &["send_req", "_for_"].concat(),
        &["send_event", "_for_"].concat(),
        &["events_with", "_open_"].concat(),
      ] {
        assert!(
          !production.contains(forbidden.as_str()),
          "legacy lifecycle API remains in {name}: {forbidden}"
        );
      }
    }
  }
}
