//! Typed NIP-01 messages, client codec, and operation streams.

use crate::event::{Event, Filter};
use crate::streams::{BoxStream, Duplex, Multiplex, MultiplexParent, SendError};
use crate::transport::connection::{
  ConnectionEvent, ManagedSocket, ManagedSocketEvent, SocketFrame,
};
use async_stream::stream;
use futures_util::StreamExt;
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_SUBSCRIPTION_ID: AtomicU64 = AtomicU64::new(1);

/// Introspection exposed by a transport parent event to protocol operations.
pub trait ParentSignal {
  fn open_session_id(&self) -> Option<u64> {
    None
  }

  fn disconnected(&self) -> bool {
    false
  }

  fn disconnected_session_id(&self) -> Option<u64> {
    None
  }

  fn operation_finished(&self, _operation: &str) -> bool {
    false
  }
}

impl<P: ParentSignal> ParentSignal for MultiplexParent<P> {
  fn open_session_id(&self) -> Option<u64> {
    match self {
      Self::Inner(parent) => parent.open_session_id(),
    }
  }

  fn disconnected(&self) -> bool {
    match self {
      Self::Inner(parent) => parent.disconnected(),
    }
  }

  fn disconnected_session_id(&self) -> Option<u64> {
    match self {
      Self::Inner(parent) => parent.disconnected_session_id(),
    }
  }

  fn operation_finished(&self, operation: &str) -> bool {
    match self {
      Self::Inner(parent) => parent.operation_finished(operation),
    }
  }
}

/// Frame-bearing client socket accepted by the NIP-01 codec.
pub trait RawRelaySocket: Duplex<Outbound = SocketFrame> {
  type ParentEvent: Clone + Send + ParentSignal + 'static;

  fn split_event(event: Self::Event) -> Result<(SocketFrame, Option<u64>), Self::ParentEvent>;

  /// Atomically subscribes to parent events before sampling an open session_id.
  fn events_with_open_session_id(&self) -> (BoxStream<Self::Event>, Option<u64>) {
    (self.events(), None)
  }

  /// Sends only on the named connection session_id when the transport supports it.
  fn send_at_session_id(
    &self,
    _expected_session_id: u64,
    _frame: SocketFrame,
  ) -> BoxFuture<'static, Result<(), SendError>> {
    Box::pin(async { Err(SendError::Stale) })
  }
}

impl ParentSignal for ManagedSocketEvent {
  fn open_session_id(&self) -> Option<u64> {
    match self {
      Self::Connection(ConnectionEvent::Opened { session_id }) => Some(*session_id),
      _ => None,
    }
  }

  fn disconnected(&self) -> bool {
    matches!(self, Self::Connection(ConnectionEvent::Disconnected { .. }))
  }

  fn disconnected_session_id(&self) -> Option<u64> {
    match self {
      Self::Connection(ConnectionEvent::Disconnected { session_id, .. }) => *session_id,
      _ => None,
    }
  }
}

impl RawRelaySocket for ManagedSocket {
  type ParentEvent = ManagedSocketEvent;

  fn split_event(event: Self::Event) -> Result<(SocketFrame, Option<u64>), Self::ParentEvent> {
    match event {
      ManagedSocketEvent::Connection(ConnectionEvent::Frame { session_id, frame }) => {
        Ok((frame.as_ref().clone(), Some(session_id)))
      }
      parent => Err(parent),
    }
  }

  fn events_with_open_session_id(&self) -> (BoxStream<Self::Event>, Option<u64>) {
    let (events, state) = self.subscribe_with_state();
    let events = Box::pin(events.map(|event| {
      event.map_or_else(ManagedSocketEvent::Delivery, |event| {
        ManagedSocketEvent::Connection(event)
      })
    }));
    (events, state.session_id())
  }

  fn send_at_session_id(
    &self,
    expected_session_id: u64,
    frame: SocketFrame,
  ) -> BoxFuture<'static, Result<(), SendError>> {
    ManagedSocket::send_at_session_id(self, expected_session_id, frame)
  }
}

#[derive(Clone, Debug)]
/// Typed NIP-01 message sent from a client to a relay.
pub enum ClientMessage {
  Req { id: String, filters: Vec<Filter> },
  Close { id: String },
  Event(Event),
}

impl ClientMessage {
  /// Serializes this message as a compact NIP-01 JSON array.
  pub fn to_json(&self) -> Result<String, Nip01EncodeError> {
    let value = match self {
      Self::Req { id, filters } => {
        let mut values = vec![json!("REQ"), json!(id)];
        for filter in filters {
          values.push(serde_json::to_value(filter).map_err(Nip01EncodeError::from)?);
        }
        Value::Array(values)
      }
      Self::Close { id } => json!(["CLOSE", id]),
      Self::Event(event) => json!(["EVENT", event]),
    };
    serde_json::to_string(&value).map_err(Nip01EncodeError::from)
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
  let id_at = |index: usize| {
    let id = values
      .get(index)
      .and_then(Value::as_str)
      .ok_or_else(|| failure(raw, format!("{label} field {index} is not a string")))?;
    if id.is_empty() || id.chars().count() > 64 {
      return Err(failure(
        raw,
        "subscription id must contain between 1 and 64 characters",
      ));
    }
    Ok(id.to_owned())
  };

  match label {
    "REQ" => {
      let id = id_at(1)?;
      if values.len() < 3 {
        return Err(failure(raw, "REQ requires at least one filter"));
      }
      let filters = values[2..]
        .iter()
        .cloned()
        .map(|value| serde_json::from_value(value).map_err(|error| failure(raw, error.to_string())))
        .collect::<Result<Vec<_>, _>>()?;
      Ok(ClientMessage::Req { id, filters })
    }
    "CLOSE" => {
      if values.len() != 2 {
        return Err(failure(raw, "CLOSE requires exactly one subscription id"));
      }
      Ok(ClientMessage::Close { id: id_at(1)? })
    }
    "EVENT" => {
      if values.len() != 2 {
        return Err(failure(raw, "EVENT requires exactly one event object"));
      }
      let event = serde_json::from_value(values[1].clone())
        .map_err(|error| failure(raw, error.to_string()))?;
      Ok(ClientMessage::Event(event))
    }
    other => Err(failure(raw, format!("unsupported client message {other}"))),
  }
}

#[derive(Clone, Debug)]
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

  match label {
    "EVENT" => {
      if values.len() != 3 {
        return Err(failure(
          raw,
          "EVENT requires exactly a subscription id and event",
        ));
      }
      let id = string_at(1)?;
      let event = values
        .get(2)
        .cloned()
        .ok_or_else(|| failure(raw, "EVENT has no event object"))?;
      let event = serde_json::from_value(event).map_err(|error| failure(raw, error.to_string()))?;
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
    "EOSE" if values.len() == 2 => Ok(RelayMessage::Eose { id: string_at(1)? }),
    "CLOSED" if values.len() == 3 => Ok(RelayMessage::Closed {
      id: string_at(1)?,
      message: string_at(2)?,
    }),
    "NOTICE" if values.len() == 2 => Ok(RelayMessage::Notice(string_at(1)?)),
    "OK" | "EOSE" | "CLOSED" | "NOTICE" => Err(failure(
      raw,
      format!("{label} has an invalid number of fields"),
    )),
    other => Err(failure(raw, format!("unsupported relay message {other}"))),
  }
}

#[derive(Clone, Debug)]
/// A decoded relay message or a retained parent-layer value.
pub enum RelayEvent<P> {
  Message {
    message: RelayMessage,
    session_id: Option<u64>,
  },
  Parent(P),
  DecodeError(Nip01DecodeError),
}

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
  pub session_ids: bool,
  pub eose: bool,
  pub closed_reason: bool,
  pub publish_ack: bool,
  pub multiple_filters: bool,
}

impl RelayCapabilities {
  /// Capabilities provided by a normal NIP-01 wire connection.
  pub const WIRE: Self = Self {
    session_ids: true,
    eose: true,
    closed_reason: true,
    publish_ack: true,
    multiple_filters: true,
  };
}

/// A socket which already sends and receives typed NIP-01 messages.
/// A socket that already exchanges typed NIP-01 messages.
pub trait TypedRelaySocket: Clone + Send + Sync + 'static {
  /// Backend-specific values retained beside decoded relay replies.
  type ParentEvent: Clone + Send + ParentSignal + 'static;

  /// Opens a new view over typed replies and parent values.
  fn relay_events(&self) -> BoxStream<RelayEvent<Self::ParentEvent>>;
  /// Subscribes before sampling the currently open connection session_id.
  fn relay_events_with_open_session_id(
    &self,
  ) -> (BoxStream<RelayEvent<Self::ParentEvent>>, Option<u64>) {
    (self.relay_events(), None)
  }
  /// Starts a subscription or finite request under an explicit operation ID.
  fn send_req(
    &self,
    id: String,
    filters: Vec<Filter>,
    mode: ReqMode,
  ) -> BoxFuture<'static, Result<(), SendError>>;
  /// Starts a request only on `expected_session_id`, returning the carrying session_id.
  fn send_req_for_session(
    &self,
    _expected_session_id: u64,
    _id: String,
    _filters: Vec<Filter>,
    _mode: ReqMode,
  ) -> BoxFuture<'static, Result<u64, SendError>> {
    Box::pin(async { Err(SendError::Stale) })
  }
  /// Cancels the named subscription without waiting.
  fn close_req(&self, id: String) -> Result<(), SendError>;
  /// Publishes an event to the backend.
  fn send_event(&self, event: Event) -> BoxFuture<'static, Result<(), SendError>>;
  /// Publishes only on `expected_session_id`, returning the carrying session_id.
  fn send_event_for_session(
    &self,
    _expected_session_id: u64,
    _event: Event,
  ) -> BoxFuture<'static, Result<u64, SendError>> {
    Box::pin(async { Err(SendError::Stale) })
  }
  /// Describes which NIP-01 terminal signals this backend can prove.
  fn capabilities(&self) -> RelayCapabilities;
  /// Permanently stops this backend.
  fn shutdown(&self);
}

impl<S: RawRelaySocket> TypedRelaySocket for Nip01Codec<S> {
  type ParentEvent = S::ParentEvent;

  fn relay_events(&self) -> BoxStream<RelayEvent<Self::ParentEvent>> {
    self.relay_events_with_open_session_id().0
  }

  fn relay_events_with_open_session_id(
    &self,
  ) -> (BoxStream<RelayEvent<Self::ParentEvent>>, Option<u64>) {
    let (events, session_id) = self.inner.events_with_open_session_id();
    let events = Box::pin(events.map(|event| match S::split_event(event) {
      Ok((SocketFrame::Text(raw), session_id)) => match decode_relay_message(&raw) {
        Ok(message) => RelayEvent::Message {
          message,
          session_id,
        },
        Err(error) => RelayEvent::DecodeError(error),
      },
      Ok((SocketFrame::Binary(bytes), session_id)) => match String::from_utf8(bytes) {
        Ok(raw) => match decode_relay_message(&raw) {
          Ok(message) => RelayEvent::Message {
            message,
            session_id,
          },
          Err(error) => RelayEvent::DecodeError(error),
        },
        Err(error) => RelayEvent::DecodeError(Nip01DecodeError {
          raw: String::from_utf8_lossy(error.as_bytes()).into_owned(),
          error: "binary relay frame is not UTF-8".into(),
        }),
      },
      Err(parent) => RelayEvent::Parent(parent),
    }));
    (events, session_id)
  }

  fn send_req(
    &self,
    id: String,
    filters: Vec<Filter>,
    _mode: ReqMode,
  ) -> BoxFuture<'static, Result<(), SendError>> {
    encode_and_send(&self.inner, ClientMessage::Req { id, filters })
  }

  fn send_req_for_session(
    &self,
    expected_session_id: u64,
    id: String,
    filters: Vec<Filter>,
    _mode: ReqMode,
  ) -> BoxFuture<'static, Result<u64, SendError>> {
    let socket = self.inner.clone();
    Box::pin(async move {
      let raw = ClientMessage::Req { id, filters }
        .to_json()
        .map_err(|error| SendError::Failed(error.to_string()))?;
      socket
        .send_at_session_id(expected_session_id, SocketFrame::Text(raw))
        .await?;
      Ok(expected_session_id)
    })
  }

  fn close_req(&self, id: String) -> Result<(), SendError> {
    let raw = ClientMessage::Close { id }
      .to_json()
      .map_err(|error| SendError::Failed(error.to_string()))?;
    self.inner.try_send(SocketFrame::Text(raw))
  }

  fn send_event(&self, event: Event) -> BoxFuture<'static, Result<(), SendError>> {
    encode_and_send(&self.inner, ClientMessage::Event(event))
  }

  fn send_event_for_session(
    &self,
    expected_session_id: u64,
    event: Event,
  ) -> BoxFuture<'static, Result<u64, SendError>> {
    let socket = self.inner.clone();
    Box::pin(async move {
      let raw = ClientMessage::Event(event)
        .to_json()
        .map_err(|error| SendError::Failed(error.to_string()))?;
      socket
        .send_at_session_id(expected_session_id, SocketFrame::Text(raw))
        .await?;
      Ok(expected_session_id)
    })
  }

  fn capabilities(&self) -> RelayCapabilities {
    RelayCapabilities::WIRE
  }

  fn shutdown(&self) {
    self.inner.shutdown();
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

impl<S: TypedRelaySocket> TypedRelaySocket for Multiplex<S> {
  type ParentEvent = MultiplexParent<S::ParentEvent>;

  fn relay_events(&self) -> BoxStream<RelayEvent<Self::ParentEvent>> {
    self.relay_events_with_open_session_id().0
  }

  fn relay_events_with_open_session_id(
    &self,
  ) -> (BoxStream<RelayEvent<Self::ParentEvent>>, Option<u64>) {
    let (events, session_id) = self.inner().relay_events_with_open_session_id();
    let events = Box::pin(events.map(|event| match event {
      RelayEvent::Message {
        message,
        session_id,
      } => RelayEvent::Message {
        message,
        session_id,
      },
      RelayEvent::Parent(parent) => RelayEvent::Parent(MultiplexParent::Inner(parent)),
      RelayEvent::DecodeError(error) => RelayEvent::DecodeError(error),
    }));
    (events, session_id)
  }

  fn send_req(
    &self,
    id: String,
    filters: Vec<Filter>,
    mode: ReqMode,
  ) -> BoxFuture<'static, Result<(), SendError>> {
    self.inner().send_req(id, filters, mode)
  }

  fn send_req_for_session(
    &self,
    expected_session_id: u64,
    id: String,
    filters: Vec<Filter>,
    mode: ReqMode,
  ) -> BoxFuture<'static, Result<u64, SendError>> {
    self
      .inner()
      .send_req_for_session(expected_session_id, id, filters, mode)
  }

  fn close_req(&self, id: String) -> Result<(), SendError> {
    self.inner().close_req(id)
  }

  fn send_event(&self, event: Event) -> BoxFuture<'static, Result<(), SendError>> {
    self.inner().send_event(event)
  }

  fn send_event_for_session(
    &self,
    expected_session_id: u64,
    event: Event,
  ) -> BoxFuture<'static, Result<u64, SendError>> {
    self
      .inner()
      .send_event_for_session(expected_session_id, event)
  }

  fn capabilities(&self) -> RelayCapabilities {
    self.inner().capabilities()
  }

  fn shutdown(&self) {
    TypedRelaySocket::shutdown(self.inner());
  }
}

#[derive(Clone, Debug)]
/// Values produced by [`Relay::req`] and [`Relay::request`].
pub enum ReqEvent<P> {
  Parent(P),
  Opened { id: String, session_id: Option<u64> },
  Event(Event),
  Eose,
  Closed(String),
  Notice(String),
  DecodeError(Nip01DecodeError),
  CapabilityMissing(RelayCapability),
  Error(String),
  Completed,
}

#[derive(Clone, Debug)]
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
}

impl<S> Relay<S> {
  /// Creates a relay over the supplied typed socket stack.
  pub fn new(socket: S) -> Self {
    Self { socket }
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

  /// Opens a live subscription stream.
  pub fn req(&self, filters: Vec<Filter>) -> BoxStream<ReqEvent<S::ParentEvent>> {
    self.req_with_mode(filters, ReqMode::Subscribe)
  }

  /// Opens a finite stream that completes immediately after EOSE.
  pub fn request(&self, filters: Vec<Filter>) -> BoxStream<ReqEvent<S::ParentEvent>> {
    self.req_with_mode(filters, ReqMode::Request)
  }

  fn req_with_mode(
    &self,
    filters: Vec<Filter>,
    mode: ReqMode,
  ) -> BoxStream<ReqEvent<S::ParentEvent>> {
    let socket = self.socket.clone();
    let capabilities = socket.capabilities();
    let id = format!(
      "rust-streams:{}",
      NEXT_SUBSCRIPTION_ID.fetch_add(1, Ordering::Relaxed)
    );
    Box::pin(stream! {
      if filters.len() > 1 && !capabilities.multiple_filters {
        yield ReqEvent::CapabilityMissing(RelayCapability::MultipleFilters);
        return;
      }
      let mut close = CloseReqOnDrop {
        socket: socket.clone(),
        id: id.clone(),
        armed: false,
      };
      if !capabilities.eose {
        yield ReqEvent::CapabilityMissing(RelayCapability::Eose);
      }
      if !capabilities.closed_reason {
        yield ReqEvent::CapabilityMissing(RelayCapability::ClosedReason);
      }

      let (mut events, current_session_id) = socket.relay_events_with_open_session_id();
      let mut opened_session_id = None;
      if !capabilities.session_ids {
        match socket.send_req(id.clone(), filters.clone(), mode).await {
          Ok(()) => {
            close.armed = true;
            yield ReqEvent::Opened { id: id.clone(), session_id: None };
          }
          Err(error) => { yield ReqEvent::Error(error.to_string()); return; }
        }
      }
      if capabilities.session_ids && let Some(session_id) = current_session_id {
        match socket.send_req_for_session(session_id, id.clone(), filters.clone(), mode).await {
          Ok(carrying_session_id) => {
            close.armed = true;
            opened_session_id = Some(carrying_session_id);
            yield ReqEvent::Opened { id: id.clone(), session_id: Some(carrying_session_id) };
          }
          Err(SendError::Stale | SendError::NotOpen) => {}
          Err(error) => { yield ReqEvent::Error(error.to_string()); return; }
        }
      }

      while let Some(event) = events.next().await {
        match event {
          RelayEvent::Parent(parent) => {
            let session_id = parent.open_session_id();
            let finished = parent.operation_finished(&id);
            let disconnected = parent.disconnected();
            let disconnected_session_id = parent.disconnected_session_id();
            if finished
              || (close.armed
                && disconnected
                && (!capabilities.session_ids || disconnected_session_id == opened_session_id))
            {
              close.armed = false;
              opened_session_id = None;
            }
            yield ReqEvent::Parent(parent);
            if capabilities.session_ids
              && let Some(expected_session_id) = session_id
              && Some(expected_session_id) != opened_session_id
            {
              match socket.send_req_for_session(expected_session_id, id.clone(), filters.clone(), mode).await {
                Ok(carrying_session_id) => {
                  close.armed = true;
                  opened_session_id = Some(carrying_session_id);
                  yield ReqEvent::Opened { id: id.clone(), session_id: Some(carrying_session_id) };
                }
                Err(SendError::Stale | SendError::NotOpen) => {}
                Err(error) => { yield ReqEvent::Error(error.to_string()); return; }
              }
            }
            if finished {
              yield ReqEvent::Completed;
              break;
            }
          }
          RelayEvent::DecodeError(error) => yield ReqEvent::DecodeError(error),
          RelayEvent::Message { message: RelayMessage::Event { id: message_id, event }, .. } if message_id == id => {
            yield ReqEvent::Event(event);
          }
          RelayEvent::Message { message: RelayMessage::Eose { id: message_id }, session_id }
            if message_id == id
              && (!capabilities.session_ids || session_id == opened_session_id) => {
            if mode == ReqMode::Request {
              close.armed = false;
            }
            yield ReqEvent::Eose;
            if mode == ReqMode::Request {
              yield ReqEvent::Completed;
              break;
            }
          }
          RelayEvent::Message { message: RelayMessage::Closed { id: message_id, message }, session_id }
            if message_id == id
              && (!capabilities.session_ids || session_id == opened_session_id) => {
            close.armed = false;
            yield ReqEvent::Closed(message);
            yield ReqEvent::Completed;
            break;
          }
          RelayEvent::Message { message: RelayMessage::Notice(message), .. } => yield ReqEvent::Notice(message),
          RelayEvent::Message { .. } => {}
        }
      }
    })
  }

  /// Opens a publication stream correlated by event ID.
  pub fn publish(&self, event: Event) -> BoxStream<PublishEvent<S::ParentEvent>> {
    let socket = self.socket.clone();
    let capabilities = socket.capabilities();
    let event_id = event.id.clone();
    Box::pin(stream! {
      if !capabilities.publish_ack {
        yield PublishEvent::CapabilityMissing(RelayCapability::PublishAck);
      }
      let (mut events, current_session_id) = socket.relay_events_with_open_session_id();
      let mut sent_session_id = None;
      let mut admitted = false;
      if !capabilities.session_ids {
        match socket.send_event(event.clone()).await {
          Ok(()) => {
            admitted = true;
            yield PublishEvent::Sent { event_id: event_id.clone() };
          }
          Err(error) => { yield PublishEvent::Error(error.to_string()); return; }
        }
      }
      if capabilities.session_ids && let Some(session_id) = current_session_id {
        match socket.send_event_for_session(session_id, event.clone()).await {
          Ok(carrying_session_id) => {
            admitted = true;
            sent_session_id = Some(carrying_session_id);
            yield PublishEvent::Sent { event_id: event_id.clone() };
          }
          Err(SendError::Stale | SendError::NotOpen) => {}
          Err(error) => { yield PublishEvent::Error(error.to_string()); return; }
        }
      }

      while let Some(incoming) = events.next().await {
        match incoming {
          RelayEvent::Parent(parent) => {
            let session_id = parent.open_session_id();
            let disconnected_session_id = parent.disconnected_session_id();
            let finished = parent.operation_finished(&event_id);
            yield PublishEvent::Parent(parent);
            if capabilities.session_ids
              && sent_session_id.is_none()
              && let Some(expected_session_id) = session_id
            {
              match socket.send_event_for_session(expected_session_id, event.clone()).await {
                Ok(carrying_session_id) => {
                  admitted = true;
                  sent_session_id = Some(carrying_session_id);
                  yield PublishEvent::Sent { event_id: event_id.clone() };
                }
                Err(SendError::Stale | SendError::NotOpen) => {}
                Err(error) => { yield PublishEvent::Error(error.to_string()); return; }
              }
            }
            if sent_session_id.is_some() && disconnected_session_id == sent_session_id {
              yield PublishEvent::Error("connection lost before publish acknowledgement".into());
              return;
            }
            if finished {
              yield PublishEvent::Completed;
              return;
            }
          }
          RelayEvent::DecodeError(error) => yield PublishEvent::DecodeError(error),
          RelayEvent::Message {
            message: RelayMessage::Ok { event_id: incoming_id, accepted, message },
            session_id,
          } if incoming_id == event_id
            && admitted
            && (!capabilities.session_ids || session_id == sent_session_id) => {
            yield PublishEvent::Ok { accepted, message };
            yield PublishEvent::Completed;
            return;
          }
          RelayEvent::Message { message: RelayMessage::Notice(message), .. } => yield PublishEvent::Notice(message),
          RelayEvent::Message { .. } => {}
        }
      }
    })
  }

  /// Permanently stops the underlying backend.
  pub fn shutdown(&self) {
    self.socket.shutdown();
  }
}

struct CloseReqOnDrop<S: TypedRelaySocket> {
  socket: S,
  id: String,
  armed: bool,
}

impl<S: TypedRelaySocket> Drop for CloseReqOnDrop<S> {
  fn drop(&mut self) {
    if !self.armed {
      return;
    }
    if self.socket.close_req(self.id.clone()).is_err() {
      // Drop cannot wait for capacity. If bounded cleanup cannot be queued,
      // transfer ownership to the driver shutdown path so surviving observers
      // receive its typed cancellation event and no stale REQ remains active.
      self.socket.shutdown();
    }
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::streams::StreamError;
  use crate::transport::connection::{ConnectionConfig, managed_socket};
  use futures_util::{SinkExt, StreamExt};

  #[test]
  fn retained_wire_protocol_is_session_id_free() {
    let source = include_str!("protocol.rs");
    assert!(!source.contains(&["connection", "_epochs"].concat()));
    assert!(!source.contains(&["send_req_at", "_epoch"].concat()));
    assert!(!source.contains(&["send_event_at", "_epoch"].concat()));
  }
  use std::sync::atomic::AtomicUsize;
  use std::sync::{Arc, Mutex};
  use tokio::net::TcpListener;
  use tokio::sync::{Notify, mpsc};
  use tokio_tungstenite::accept_async;
  use tokio_tungstenite::tungstenite::Message;

  #[derive(Clone, Debug)]
  enum CleanupParent {
    Cancelled,
  }

  impl ParentSignal for CleanupParent {}

  #[derive(Clone, Debug)]
  enum SessionParent {
    Opened(u64),
    Disconnected(u64),
  }

  impl ParentSignal for SessionParent {
    fn open_session_id(&self) -> Option<u64> {
      match self {
        Self::Opened(session_id) => Some(*session_id),
        Self::Disconnected(_) => None,
      }
    }

    fn disconnected(&self) -> bool {
      matches!(self, Self::Disconnected(_))
    }

    fn disconnected_session_id(&self) -> Option<u64> {
      match self {
        Self::Disconnected(session_id) => Some(*session_id),
        Self::Opened(_) => None,
      }
    }
  }

  #[derive(Clone)]
  struct SessionRaceSocket {
    events: Arc<Mutex<Option<mpsc::Receiver<RelayEvent<SessionParent>>>>>,
    sampled: Arc<Notify>,
    admit: Arc<Notify>,
    sends: Arc<Mutex<Vec<u64>>>,
    event_sends: Arc<Mutex<Vec<u64>>>,
    stale_first_event: bool,
    current_session_id: Option<u64>,
  }

  impl TypedRelaySocket for SessionRaceSocket {
    type ParentEvent = SessionParent;

    fn relay_events(&self) -> BoxStream<RelayEvent<Self::ParentEvent>> {
      self.relay_events_with_open_session_id().0
    }

    fn relay_events_with_open_session_id(
      &self,
    ) -> (BoxStream<RelayEvent<Self::ParentEvent>>, Option<u64>) {
      let mut receiver = self.events.lock().unwrap().take().unwrap();
      (
        Box::pin(stream! {
          while let Some(event) = receiver.recv().await {
            yield event;
          }
        }),
        self.current_session_id,
      )
    }

    fn send_req(
      &self,
      _id: String,
      _filters: Vec<Filter>,
      _mode: ReqMode,
    ) -> BoxFuture<'static, Result<(), SendError>> {
      Box::pin(async { panic!("session_id-aware backend used session_id-agnostic send") })
    }

    fn send_req_for_session(
      &self,
      expected_session_id: u64,
      _id: String,
      _filters: Vec<Filter>,
      _mode: ReqMode,
    ) -> BoxFuture<'static, Result<u64, SendError>> {
      let socket = self.clone();
      Box::pin(async move {
        if expected_session_id == 1 {
          socket.sampled.notify_one();
          socket.admit.notified().await;
          return Err(SendError::Stale);
        }
        socket.sends.lock().unwrap().push(expected_session_id);
        Ok(expected_session_id)
      })
    }

    fn close_req(&self, _id: String) -> Result<(), SendError> {
      Ok(())
    }

    fn send_event(&self, _event: Event) -> BoxFuture<'static, Result<(), SendError>> {
      Box::pin(async { panic!("session_id-aware backend used session_id-agnostic send") })
    }

    fn send_event_for_session(
      &self,
      expected_session_id: u64,
      _event: Event,
    ) -> BoxFuture<'static, Result<u64, SendError>> {
      let socket = self.clone();
      Box::pin(async move {
        if expected_session_id == 1 {
          socket.sampled.notify_one();
          socket.admit.notified().await;
          if socket.stale_first_event {
            return Err(SendError::Stale);
          }
        }
        socket.event_sends.lock().unwrap().push(expected_session_id);
        Ok(expected_session_id)
      })
    }

    fn capabilities(&self) -> RelayCapabilities {
      RelayCapabilities::WIRE
    }

    fn shutdown(&self) {}
  }

  #[derive(Clone)]
  struct SaturatedCleanupSocket {
    cancelled: tokio::sync::watch::Sender<bool>,
  }

  #[derive(Clone, Debug)]
  struct AdmissionParent;

  impl ParentSignal for AdmissionParent {}

  #[derive(Clone, Debug)]
  enum CleanupLifecycleParent {
    Disconnected(u64),
    Finished,
  }

  impl ParentSignal for CleanupLifecycleParent {
    fn disconnected(&self) -> bool {
      matches!(self, Self::Disconnected(_))
    }

    fn disconnected_session_id(&self) -> Option<u64> {
      match self {
        Self::Disconnected(session_id) => Some(*session_id),
        Self::Finished => None,
      }
    }

    fn operation_finished(&self, _operation: &str) -> bool {
      matches!(self, Self::Finished)
    }
  }

  #[derive(Clone)]
  struct LifecycleCleanupSocket {
    events: Arc<Mutex<Option<mpsc::Receiver<RelayEvent<CleanupLifecycleParent>>>>>,
    close_calls: Arc<AtomicUsize>,
    shutdown_calls: Arc<AtomicUsize>,
  }

  impl TypedRelaySocket for LifecycleCleanupSocket {
    type ParentEvent = CleanupLifecycleParent;

    fn relay_events(&self) -> BoxStream<RelayEvent<Self::ParentEvent>> {
      self.relay_events_with_open_session_id().0
    }

    fn relay_events_with_open_session_id(
      &self,
    ) -> (BoxStream<RelayEvent<Self::ParentEvent>>, Option<u64>) {
      let mut receiver = self.events.lock().unwrap().take().unwrap();
      (
        Box::pin(stream! {
          while let Some(event) = receiver.recv().await {
            yield event;
          }
        }),
        Some(1),
      )
    }

    fn send_req(
      &self,
      _id: String,
      _filters: Vec<Filter>,
      _mode: ReqMode,
    ) -> BoxFuture<'static, Result<(), SendError>> {
      Box::pin(async { panic!("session_id-aware backend used session_id-agnostic send") })
    }

    fn send_req_for_session(
      &self,
      expected_session_id: u64,
      _id: String,
      _filters: Vec<Filter>,
      _mode: ReqMode,
    ) -> BoxFuture<'static, Result<u64, SendError>> {
      Box::pin(async move { Ok(expected_session_id) })
    }

    fn close_req(&self, _id: String) -> Result<(), SendError> {
      self.close_calls.fetch_add(1, Ordering::Relaxed);
      Ok(())
    }

    fn send_event(&self, _event: Event) -> BoxFuture<'static, Result<(), SendError>> {
      Box::pin(async { Ok(()) })
    }

    fn capabilities(&self) -> RelayCapabilities {
      RelayCapabilities::WIRE
    }

    fn shutdown(&self) {
      self.shutdown_calls.fetch_add(1, Ordering::Relaxed);
    }
  }

  fn lifecycle_cleanup_socket() -> (
    LifecycleCleanupSocket,
    mpsc::Sender<RelayEvent<CleanupLifecycleParent>>,
  ) {
    let (events_tx, events_rx) = mpsc::channel(4);
    (
      LifecycleCleanupSocket {
        events: Arc::new(Mutex::new(Some(events_rx))),
        close_calls: Arc::new(AtomicUsize::new(0)),
        shutdown_calls: Arc::new(AtomicUsize::new(0)),
      },
      events_tx,
    )
  }

  #[derive(Clone)]
  struct AdmissionCleanupSocket {
    capabilities: RelayCapabilities,
    current_session_id: Option<u64>,
    send_result: Result<(), SendError>,
    session_send_result: Result<u64, SendError>,
    close_result: Result<(), SendError>,
    req_attempts: Arc<AtomicUsize>,
    close_calls: Arc<AtomicUsize>,
    shutdown_calls: Arc<AtomicUsize>,
  }

  impl TypedRelaySocket for AdmissionCleanupSocket {
    type ParentEvent = AdmissionParent;

    fn relay_events(&self) -> BoxStream<RelayEvent<Self::ParentEvent>> {
      self.relay_events_with_open_session_id().0
    }

    fn relay_events_with_open_session_id(
      &self,
    ) -> (BoxStream<RelayEvent<Self::ParentEvent>>, Option<u64>) {
      (
        Box::pin(futures_util::stream::pending()),
        self.current_session_id,
      )
    }

    fn send_req(
      &self,
      _id: String,
      _filters: Vec<Filter>,
      _mode: ReqMode,
    ) -> BoxFuture<'static, Result<(), SendError>> {
      self.req_attempts.fetch_add(1, Ordering::Relaxed);
      let result = self.send_result.clone();
      Box::pin(async move { result })
    }

    fn send_req_for_session(
      &self,
      _expected_session_id: u64,
      _id: String,
      _filters: Vec<Filter>,
      _mode: ReqMode,
    ) -> BoxFuture<'static, Result<u64, SendError>> {
      self.req_attempts.fetch_add(1, Ordering::Relaxed);
      let result = self.session_send_result.clone();
      Box::pin(async move { result })
    }

    fn close_req(&self, _id: String) -> Result<(), SendError> {
      self.close_calls.fetch_add(1, Ordering::Relaxed);
      self.close_result.clone()
    }

    fn send_event(&self, _event: Event) -> BoxFuture<'static, Result<(), SendError>> {
      Box::pin(async { Ok(()) })
    }

    fn capabilities(&self) -> RelayCapabilities {
      self.capabilities
    }

    fn shutdown(&self) {
      self.shutdown_calls.fetch_add(1, Ordering::Relaxed);
    }
  }

  fn admission_cleanup_socket(
    capabilities: RelayCapabilities,
    current_session_id: Option<u64>,
  ) -> AdmissionCleanupSocket {
    AdmissionCleanupSocket {
      capabilities,
      current_session_id,
      send_result: Ok(()),
      session_send_result: Ok(current_session_id.unwrap_or_default()),
      close_result: Ok(()),
      req_attempts: Arc::new(AtomicUsize::new(0)),
      close_calls: Arc::new(AtomicUsize::new(0)),
      shutdown_calls: Arc::new(AtomicUsize::new(0)),
    }
  }

  impl TypedRelaySocket for SaturatedCleanupSocket {
    type ParentEvent = CleanupParent;

    fn relay_events(&self) -> BoxStream<RelayEvent<Self::ParentEvent>> {
      let mut cancelled = self.cancelled.subscribe();
      Box::pin(stream! {
        if !*cancelled.borrow() && cancelled.changed().await.is_err() {
          return;
        }
        if *cancelled.borrow() {
          yield RelayEvent::Parent(CleanupParent::Cancelled);
        }
      })
    }

    fn send_req(
      &self,
      _id: String,
      _filters: Vec<Filter>,
      _mode: ReqMode,
    ) -> BoxFuture<'static, Result<(), SendError>> {
      Box::pin(async { Ok(()) })
    }

    fn close_req(&self, _id: String) -> Result<(), SendError> {
      Err(SendError::Failed(
        "connection command queue is saturated".into(),
      ))
    }

    fn send_event(&self, _event: Event) -> BoxFuture<'static, Result<(), SendError>> {
      Box::pin(async { Ok(()) })
    }

    fn capabilities(&self) -> RelayCapabilities {
      RelayCapabilities {
        session_ids: false,
        eose: true,
        closed_reason: true,
        publish_ack: true,
        multiple_filters: true,
      }
    }

    fn shutdown(&self) {
      self.cancelled.send_replace(true);
    }
  }

  fn event(id: &str) -> Event {
    Event {
      id: id.into(),
      pubkey: "author".into(),
      created_at: 1,
      kind: 1,
      tags: vec![],
      content: "hello".into(),
      sig: "signature".into(),
    }
  }

  #[test]
  fn fixed_shape_messages_reject_trailing_fields() {
    for raw in [
      r#"["EVENT","sub",{},"extra"]"#,
      r#"["EOSE","sub","extra"]"#,
      r#"["CLOSED","sub","reason","extra"]"#,
      r#"["NOTICE","hello","extra"]"#,
      r#"["OK","event",true,"saved","extra"]"#,
    ] {
      assert!(decode_relay_message(raw).is_err(), "accepted {raw}");
    }
  }

  #[test]
  fn managed_parent_values_preserve_lifecycle_and_delivery_loss() {
    let opened = ManagedSocketEvent::Connection(ConnectionEvent::Opened { session_id: 7 });
    assert_eq!(opened.open_session_id(), Some(7));
    assert!(ManagedSocket::split_event(opened).is_err());

    let lag = ManagedSocketEvent::Delivery(StreamError::Lagged { missed: 3 });
    assert!(matches!(
      ManagedSocket::split_event(lag),
      Err(ManagedSocketEvent::Delivery(StreamError::Lagged {
        missed: 3
      }))
    ));
  }

  #[tokio::test]
  async fn managed_websocket_request_composes_end_to_end() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
      let (stream, _) = listener.accept().await.unwrap();
      let mut websocket = accept_async(stream).await.unwrap();
      let request = match websocket.next().await.unwrap().unwrap() {
        Message::Text(text) => text.to_string(),
        other => panic!("unexpected request: {other:?}"),
      };
      let value: Value = serde_json::from_str(&request).unwrap();
      assert_eq!(value[0], "REQ");
      let id = value[1].as_str().unwrap();
      websocket
        .send(Message::Text(json!(["EOSE", id]).to_string().into()))
        .await
        .unwrap();
    });

    let (socket, driver) =
      managed_socket(format!("ws://{address}"), ConnectionConfig::default()).unwrap();
    let relay = Relay::new(Nip01Codec::new(socket));
    let mut request = relay.request(vec![Filter::default()]);
    let driver = tokio::spawn(driver);
    let mut opened = false;
    let mut eose = false;
    while let Some(item) = request.next().await {
      match item {
        ReqEvent::Opened { .. } => opened = true,
        ReqEvent::Eose => eose = true,
        ReqEvent::Completed => break,
        _ => {}
      }
    }
    assert!(opened && eose);
    relay.shutdown();
    driver.await.unwrap().unwrap();
    server.await.unwrap();
  }

  #[tokio::test]
  async fn multiplex_request_started_on_open_session_id_sends_without_renew() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
      let (stream, _) = listener.accept().await.unwrap();
      let mut websocket = accept_async(stream).await.unwrap();
      let first = websocket
        .next()
        .await
        .unwrap()
        .unwrap()
        .into_text()
        .unwrap();
      assert_eq!(serde_json::from_str::<Value>(&first).unwrap()[0], "REQ");
      let second = websocket
        .next()
        .await
        .unwrap()
        .unwrap()
        .into_text()
        .unwrap();
      let second: Value = serde_json::from_str(&second).unwrap();
      assert_eq!(second[0], "REQ");
      websocket
        .send(Message::Text(
          json!(["EOSE", second[1].as_str().unwrap()])
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
      assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), listener.accept())
          .await
          .is_err()
      );
    });

    let (socket, driver) =
      managed_socket(format!("ws://{address}"), ConnectionConfig::default()).unwrap();
    let relay = Relay::new(Multiplex::new(Nip01Codec::new(socket)));
    let driver = tokio::spawn(driver);
    let mut holder = relay.req(vec![Filter::default()]);
    while !matches!(holder.next().await, Some(ReqEvent::Opened { .. })) {}
    let mut request = relay.request(vec![Filter::default()]);
    let mut opened = false;
    let mut eose = false;
    while let Some(item) = request.next().await {
      opened |= matches!(item, ReqEvent::Opened { .. });
      eose |= matches!(item, ReqEvent::Eose);
      if matches!(item, ReqEvent::Completed) {
        break;
      }
    }
    assert!(opened && eose);
    drop(holder);
    server.await.unwrap();
    relay.shutdown();
    driver.await.unwrap().unwrap();
  }

  #[tokio::test]
  async fn multiplex_publish_started_on_open_session_id_sends_without_renew() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
      let (stream, _) = listener.accept().await.unwrap();
      let mut websocket = accept_async(stream).await.unwrap();
      let first = websocket
        .next()
        .await
        .unwrap()
        .unwrap()
        .into_text()
        .unwrap();
      assert_eq!(serde_json::from_str::<Value>(&first).unwrap()[0], "REQ");
      let publication = websocket
        .next()
        .await
        .unwrap()
        .unwrap()
        .into_text()
        .unwrap();
      let publication: Value = serde_json::from_str(&publication).unwrap();
      assert_eq!(publication[0], "EVENT");
      let event_id = publication[1]["id"].as_str().unwrap();
      websocket
        .send(Message::Text(
          json!(["OK", event_id, true, "saved"]).to_string().into(),
        ))
        .await
        .unwrap();
      assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), listener.accept())
          .await
          .is_err()
      );
    });

    let (socket, driver) =
      managed_socket(format!("ws://{address}"), ConnectionConfig::default()).unwrap();
    let relay = Relay::new(Multiplex::new(Nip01Codec::new(socket)));
    let driver = tokio::spawn(driver);
    let mut holder = relay.req(vec![Filter::default()]);
    while !matches!(holder.next().await, Some(ReqEvent::Opened { .. })) {}
    let mut publication = relay.publish(event("published"));
    let mut sent = false;
    let mut accepted = false;
    while let Some(item) = publication.next().await {
      sent |= matches!(item, PublishEvent::Sent { .. });
      accepted |= matches!(item, PublishEvent::Ok { accepted: true, .. });
      if matches!(item, PublishEvent::Completed) {
        break;
      }
    }
    assert!(sent && accepted);
    drop(holder);
    server.await.unwrap();
    relay.shutdown();
    driver.await.unwrap().unwrap();
  }

  #[tokio::test]
  async fn request_renew_between_session_id_sample_and_send_admission_sends_once_on_matching_session_id()
   {
    let (events_tx, events_rx) = mpsc::channel(2);
    let sampled = Arc::new(Notify::new());
    let admit = Arc::new(Notify::new());
    let sends = Arc::new(Mutex::new(Vec::new()));
    let socket = SessionRaceSocket {
      events: Arc::new(Mutex::new(Some(events_rx))),
      sampled: sampled.clone(),
      admit: admit.clone(),
      sends: sends.clone(),
      event_sends: Arc::new(Mutex::new(Vec::new())),
      stale_first_event: false,
      current_session_id: Some(1),
    };
    let relay = Relay::new(socket);
    let request = relay.request(vec![Filter::default()]);
    let consumer = tokio::spawn(async move {
      let mut request = request;
      let mut opened = Vec::new();
      while let Some(item) = request.next().await {
        if let ReqEvent::Opened { session_id, .. } = item {
          opened.push(session_id);
          break;
        }
      }
      opened
    });

    sampled.notified().await;
    events_tx
      .send(RelayEvent::Parent(SessionParent::Opened(2)))
      .await
      .unwrap();
    admit.notify_one();

    assert_eq!(consumer.await.unwrap(), vec![Some(2)]);
    assert_eq!(*sends.lock().unwrap(), vec![2]);
  }

  #[tokio::test]
  async fn publish_renew_between_session_id_sample_and_send_admission_sends_once_on_matching_session_id()
   {
    let (events_tx, events_rx) = mpsc::channel(4);
    let sampled = Arc::new(Notify::new());
    let admit = Arc::new(Notify::new());
    let event_sends = Arc::new(Mutex::new(Vec::new()));
    let socket = SessionRaceSocket {
      events: Arc::new(Mutex::new(Some(events_rx))),
      sampled: sampled.clone(),
      admit: admit.clone(),
      sends: Arc::new(Mutex::new(Vec::new())),
      event_sends: event_sends.clone(),
      stale_first_event: true,
      current_session_id: Some(1),
    };
    let publication = Relay::new(socket).publish(event("replacement"));
    let consumer = tokio::spawn(async move {
      let mut publication = publication;
      let mut sent = 0;
      let mut accepted = 0;
      let mut completed = 0;
      let mut errors = 0;
      while let Some(item) = publication.next().await {
        match item {
          PublishEvent::Sent { .. } => sent += 1,
          PublishEvent::Ok { accepted: true, .. } => accepted += 1,
          PublishEvent::Completed => {
            completed += 1;
            break;
          }
          PublishEvent::Error(_) => errors += 1,
          _ => {}
        }
      }
      (sent, accepted, completed, errors)
    });

    sampled.notified().await;
    events_tx
      .send(RelayEvent::Parent(SessionParent::Disconnected(1)))
      .await
      .unwrap();
    events_tx
      .send(RelayEvent::Parent(SessionParent::Opened(2)))
      .await
      .unwrap();
    events_tx
      .send(RelayEvent::Message {
        message: RelayMessage::Ok {
          event_id: "replacement".into(),
          accepted: true,
          message: "saved".into(),
        },
        session_id: Some(2),
      })
      .await
      .unwrap();
    admit.notify_one();

    assert_eq!(consumer.await.unwrap(), (1, 1, 1, 0));
    assert_eq!(*event_sends.lock().unwrap(), vec![2]);
  }

  #[tokio::test]
  async fn publish_disconnect_of_carrying_session_id_is_terminal_without_replay() {
    let (events_tx, events_rx) = mpsc::channel(2);
    let sampled = Arc::new(Notify::new());
    let admit = Arc::new(Notify::new());
    let event_sends = Arc::new(Mutex::new(Vec::new()));
    let socket = SessionRaceSocket {
      events: Arc::new(Mutex::new(Some(events_rx))),
      sampled: sampled.clone(),
      admit: admit.clone(),
      sends: Arc::new(Mutex::new(Vec::new())),
      event_sends: event_sends.clone(),
      stale_first_event: false,
      current_session_id: Some(1),
    };
    let mut publication = Relay::new(socket).publish(event("disconnect"));
    let next = tokio::spawn(async move {
      let mut errors = 0;
      while let Some(item) = publication.next().await {
        if matches!(item, PublishEvent::Error(_)) {
          errors += 1;
        }
      }
      errors
    });

    sampled.notified().await;
    admit.notify_one();
    events_tx
      .send(RelayEvent::Parent(SessionParent::Disconnected(1)))
      .await
      .unwrap();
    drop(events_tx);

    assert_eq!(next.await.unwrap(), 1);
    assert_eq!(*event_sends.lock().unwrap(), vec![1]);
  }

  #[tokio::test]
  async fn publish_ignores_acknowledgement_from_an_old_session_id() {
    let (events_tx, events_rx) = mpsc::channel(4);
    let sampled = Arc::new(Notify::new());
    let admit = Arc::new(Notify::new());
    let socket = SessionRaceSocket {
      events: Arc::new(Mutex::new(Some(events_rx))),
      sampled: sampled.clone(),
      admit: admit.clone(),
      sends: Arc::new(Mutex::new(Vec::new())),
      event_sends: Arc::new(Mutex::new(Vec::new())),
      stale_first_event: false,
      current_session_id: Some(1),
    };
    let mut publication = Relay::new(socket).publish(event("session_id-bound"));
    let next = tokio::spawn(async move {
      let mut accepted = 0;
      while let Some(item) = publication.next().await {
        if matches!(item, PublishEvent::Ok { accepted: true, .. }) {
          accepted += 1;
        }
        if matches!(item, PublishEvent::Completed) {
          break;
        }
      }
      accepted
    });

    sampled.notified().await;
    admit.notify_one();
    events_tx
      .send(RelayEvent::Message {
        message: RelayMessage::Ok {
          event_id: "session_id-bound".into(),
          accepted: true,
          message: "old".into(),
        },
        session_id: Some(0),
      })
      .await
      .unwrap();
    events_tx
      .send(RelayEvent::Message {
        message: RelayMessage::Ok {
          event_id: "session_id-bound".into(),
          accepted: true,
          message: "current".into(),
        },
        session_id: Some(1),
      })
      .await
      .unwrap();

    assert_eq!(next.await.unwrap(), 1);
  }

  #[tokio::test]
  async fn publish_ignores_same_id_acknowledgement_before_admission() {
    let (events_tx, events_rx) = mpsc::channel(4);
    let sampled = Arc::new(Notify::new());
    let admit = Arc::new(Notify::new());
    let event_sends = Arc::new(Mutex::new(Vec::new()));
    let socket = SessionRaceSocket {
      events: Arc::new(Mutex::new(Some(events_rx))),
      sampled,
      admit,
      sends: Arc::new(Mutex::new(Vec::new())),
      event_sends: event_sends.clone(),
      stale_first_event: false,
      current_session_id: None,
    };
    let mut publication = Relay::new(socket).publish(event("not-yet-sent"));

    events_tx
      .send(RelayEvent::Message {
        message: RelayMessage::Ok {
          event_id: "not-yet-sent".into(),
          accepted: true,
          message: "unrelated".into(),
        },
        session_id: Some(2),
      })
      .await
      .unwrap();
    events_tx
      .send(RelayEvent::Parent(SessionParent::Opened(2)))
      .await
      .unwrap();

    assert!(matches!(
      publication.next().await,
      Some(PublishEvent::Parent(SessionParent::Opened(2)))
    ));
    assert!(matches!(
      publication.next().await,
      Some(PublishEvent::Sent { .. })
    ));
    events_tx
      .send(RelayEvent::Message {
        message: RelayMessage::Ok {
          event_id: "not-yet-sent".into(),
          accepted: true,
          message: "current".into(),
        },
        session_id: Some(2),
      })
      .await
      .unwrap();
    assert!(matches!(
      publication.next().await,
      Some(PublishEvent::Ok { accepted: true, .. })
    ));
    assert_eq!(*event_sends.lock().unwrap(), vec![2]);
  }

  #[tokio::test]
  async fn malformed_frame_does_not_stop_later_valid_reply() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
      let (stream, _) = listener.accept().await.unwrap();
      let mut websocket = accept_async(stream).await.unwrap();
      let request = websocket
        .next()
        .await
        .unwrap()
        .unwrap()
        .into_text()
        .unwrap();
      let value: Value = serde_json::from_str(request.as_ref()).unwrap();
      let id = value[1].as_str().unwrap();
      websocket
        .send(Message::Text("not-json".into()))
        .await
        .unwrap();
      websocket
        .send(Message::Text(json!(["EOSE", id]).to_string().into()))
        .await
        .unwrap();
    });
    let (socket, driver) =
      managed_socket(format!("ws://{address}"), ConnectionConfig::default()).unwrap();
    let relay = Relay::new(Nip01Codec::new(socket));
    let mut request = relay.request(vec![Filter::default()]);
    let driver = tokio::spawn(driver);
    let mut decode_error = false;
    while let Some(item) = request.next().await {
      match item {
        ReqEvent::DecodeError(_) => decode_error = true,
        ReqEvent::Completed => break,
        _ => {}
      }
    }
    assert!(decode_error);
    relay.shutdown();
    driver.await.unwrap().unwrap();
    server.await.unwrap();
  }

  #[tokio::test]
  async fn dropping_request_sends_one_best_effort_close() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
      let (stream, _) = listener.accept().await.unwrap();
      let mut websocket = accept_async(stream).await.unwrap();
      let request = websocket
        .next()
        .await
        .unwrap()
        .unwrap()
        .into_text()
        .unwrap();
      let request: Value = serde_json::from_str(request.as_ref()).unwrap();
      let id = request[1].as_str().unwrap().to_owned();
      let close = websocket
        .next()
        .await
        .unwrap()
        .unwrap()
        .into_text()
        .unwrap();
      let close: Value = serde_json::from_str(close.as_ref()).unwrap();
      assert_eq!(close, json!(["CLOSE", id]));
    });

    let (socket, driver) =
      managed_socket(format!("ws://{address}"), ConnectionConfig::default()).unwrap();
    let relay = Relay::new(Nip01Codec::new(socket));
    let driver = tokio::spawn(driver);
    let mut request = relay.req(vec![Filter::default()]);
    while let Some(item) = request.next().await {
      if matches!(item, ReqEvent::Opened { .. }) {
        break;
      }
    }
    drop(request);
    server.await.unwrap();
    relay.shutdown();
    driver.await.unwrap().unwrap();
  }

  #[tokio::test]
  async fn unsupported_request_does_not_close_or_shutdown_before_admission() {
    let socket = admission_cleanup_socket(
      RelayCapabilities {
        multiple_filters: false,
        ..RelayCapabilities::WIRE
      },
      Some(1),
    );
    let mut request = Relay::new(socket.clone()).request(vec![Filter::default(); 2]);

    assert!(matches!(
      request.next().await,
      Some(ReqEvent::CapabilityMissing(
        RelayCapability::MultipleFilters
      ))
    ));
    assert!(request.next().await.is_none());
    drop(request);

    assert_eq!(socket.req_attempts.load(Ordering::Relaxed), 0);
    assert_eq!(socket.close_calls.load(Ordering::Relaxed), 0);
    assert_eq!(socket.shutdown_calls.load(Ordering::Relaxed), 0);
  }

  #[tokio::test]
  async fn failed_request_admission_does_not_close_or_shutdown() {
    let mut socket = admission_cleanup_socket(
      RelayCapabilities {
        session_ids: false,
        ..RelayCapabilities::WIRE
      },
      None,
    );
    socket.send_result = Err(SendError::Failed("rejected".into()));
    let mut request = Relay::new(socket.clone()).request(vec![Filter::default()]);
    assert!(matches!(request.next().await, Some(ReqEvent::Error(_))));
    assert!(request.next().await.is_none());
    drop(request);
    assert_eq!(socket.close_calls.load(Ordering::Relaxed), 0);
    assert_eq!(socket.shutdown_calls.load(Ordering::Relaxed), 0);

    let mut socket = admission_cleanup_socket(RelayCapabilities::WIRE, Some(7));
    socket.session_send_result = Err(SendError::Failed("rejected".into()));
    let mut request = Relay::new(socket.clone()).request(vec![Filter::default()]);
    assert!(matches!(request.next().await, Some(ReqEvent::Error(_))));
    assert!(request.next().await.is_none());
    drop(request);
    assert_eq!(socket.close_calls.load(Ordering::Relaxed), 0);
    assert_eq!(socket.shutdown_calls.load(Ordering::Relaxed), 0);
  }

  #[tokio::test]
  async fn admitted_request_drop_closes_exactly_once() {
    let socket = admission_cleanup_socket(
      RelayCapabilities {
        session_ids: false,
        ..RelayCapabilities::WIRE
      },
      None,
    );
    let mut request = Relay::new(socket.clone()).request(vec![Filter::default()]);
    assert!(matches!(
      request.next().await,
      Some(ReqEvent::Opened { .. })
    ));
    drop(request);

    assert_eq!(socket.close_calls.load(Ordering::Relaxed), 1);
    assert_eq!(socket.shutdown_calls.load(Ordering::Relaxed), 0);
  }

  #[tokio::test]
  async fn terminal_request_states_disarm_cleanup_before_they_are_yielded() {
    let (socket, events) = lifecycle_cleanup_socket();
    let mut request = Relay::new(socket.clone()).request(vec![Filter::default()]);
    let id = match request.next().await {
      Some(ReqEvent::Opened { id, .. }) => id,
      other => panic!("expected opened request, got {other:?}"),
    };
    events
      .send(RelayEvent::Message {
        message: RelayMessage::Eose { id },
        session_id: Some(1),
      })
      .await
      .unwrap();
    assert!(matches!(request.next().await, Some(ReqEvent::Eose)));
    drop(request);
    assert_eq!(socket.close_calls.load(Ordering::Relaxed), 0);
    assert_eq!(socket.shutdown_calls.load(Ordering::Relaxed), 0);

    let (socket, events) = lifecycle_cleanup_socket();
    let mut request = Relay::new(socket.clone()).req(vec![Filter::default()]);
    let id = match request.next().await {
      Some(ReqEvent::Opened { id, .. }) => id,
      other => panic!("expected opened request, got {other:?}"),
    };
    events
      .send(RelayEvent::Message {
        message: RelayMessage::Closed {
          id,
          message: "done".into(),
        },
        session_id: Some(1),
      })
      .await
      .unwrap();
    assert!(matches!(request.next().await, Some(ReqEvent::Closed(_))));
    drop(request);
    assert_eq!(socket.close_calls.load(Ordering::Relaxed), 0);
    assert_eq!(socket.shutdown_calls.load(Ordering::Relaxed), 0);

    for parent in [
      CleanupLifecycleParent::Disconnected(1),
      CleanupLifecycleParent::Finished,
    ] {
      let (socket, events) = lifecycle_cleanup_socket();
      let mut request = Relay::new(socket.clone()).req(vec![Filter::default()]);
      assert!(matches!(
        request.next().await,
        Some(ReqEvent::Opened { .. })
      ));
      events.send(RelayEvent::Parent(parent)).await.unwrap();
      assert!(matches!(request.next().await, Some(ReqEvent::Parent(_))));
      drop(request);
      assert_eq!(socket.close_calls.load(Ordering::Relaxed), 0);
      assert_eq!(socket.shutdown_calls.load(Ordering::Relaxed), 0);
    }
  }

  #[tokio::test]
  async fn dropping_request_with_saturated_command_queue_is_observable() {
    let (cancelled, _) = tokio::sync::watch::channel(false);
    let socket = SaturatedCleanupSocket { cancelled };
    let relay = Relay::new(socket.clone());
    let mut observer = socket.relay_events();
    let mut request = relay.req(vec![Filter::default()]);
    assert!(matches!(
      request.next().await,
      Some(ReqEvent::Opened {
        session_id: None,
        ..
      })
    ));

    drop(request);

    assert!(matches!(
      observer.next().await,
      Some(RelayEvent::Parent(CleanupParent::Cancelled))
    ));
  }

  #[test]
  fn event_id_routing_shape_is_distinct() {
    let message =
      decode_relay_message(&json!(["EVENT", "wanted", event("event-id")]).to_string()).unwrap();
    assert!(matches!(message, RelayMessage::Event { id, .. } if id == "wanted"));
    let ok = decode_relay_message(r#"["OK","event-id",true,"saved"]"#).unwrap();
    assert!(matches!(ok, RelayMessage::Ok { event_id, .. } if event_id == "event-id"));
  }
}
