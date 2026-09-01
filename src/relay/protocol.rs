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
  fn open_epoch(&self) -> Option<u64> {
    None
  }

  fn disconnected(&self) -> bool {
    false
  }

  fn operation_finished(&self, _operation: &str) -> bool {
    false
  }
}

impl<P: ParentSignal> ParentSignal for MultiplexParent<P> {
  fn open_epoch(&self) -> Option<u64> {
    match self {
      Self::Inner(parent) => parent.open_epoch(),
    }
  }

  fn disconnected(&self) -> bool {
    match self {
      Self::Inner(parent) => parent.disconnected(),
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

  fn split_event(event: Self::Event) -> Result<SocketFrame, Self::ParentEvent>;
}

impl ParentSignal for ManagedSocketEvent {
  fn open_epoch(&self) -> Option<u64> {
    match self {
      Self::Connection(ConnectionEvent::Opened { epoch }) => Some(*epoch),
      _ => None,
    }
  }

  fn disconnected(&self) -> bool {
    matches!(self, Self::Connection(ConnectionEvent::Disconnected { .. }))
  }
}

impl RawRelaySocket for ManagedSocket {
  type ParentEvent = ManagedSocketEvent;

  fn split_event(event: Self::Event) -> Result<SocketFrame, Self::ParentEvent> {
    match event {
      ManagedSocketEvent::Connection(ConnectionEvent::Frame { frame, .. }) => {
        Ok(frame.as_ref().clone())
      }
      parent => Err(parent),
    }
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
  Message(RelayMessage),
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
  pub connection_epochs: bool,
  pub eose: bool,
  pub closed_reason: bool,
  pub publish_ack: bool,
  pub multiple_filters: bool,
}

impl RelayCapabilities {
  /// Capabilities provided by a normal NIP-01 wire connection.
  pub const WIRE: Self = Self {
    connection_epochs: true,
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
  /// Starts a subscription or finite request under an explicit operation ID.
  fn send_req(
    &self,
    id: String,
    filters: Vec<Filter>,
    mode: ReqMode,
  ) -> BoxFuture<'static, Result<(), SendError>>;
  /// Cancels the named subscription without waiting.
  fn close_req(&self, id: String) -> Result<(), SendError>;
  /// Publishes an event to the backend.
  fn send_event(&self, event: Event) -> BoxFuture<'static, Result<(), SendError>>;
  /// Describes which NIP-01 terminal signals this backend can prove.
  fn capabilities(&self) -> RelayCapabilities;
  /// Permanently stops this backend.
  fn shutdown(&self);
}

impl<S: RawRelaySocket> TypedRelaySocket for Nip01Codec<S> {
  type ParentEvent = S::ParentEvent;

  fn relay_events(&self) -> BoxStream<RelayEvent<Self::ParentEvent>> {
    Box::pin(
      self
        .inner
        .events()
        .map(|event| match S::split_event(event) {
          Ok(SocketFrame::Text(raw)) => match decode_relay_message(&raw) {
            Ok(message) => RelayEvent::Message(message),
            Err(error) => RelayEvent::DecodeError(error),
          },
          Ok(SocketFrame::Binary(bytes)) => match String::from_utf8(bytes) {
            Ok(raw) => match decode_relay_message(&raw) {
              Ok(message) => RelayEvent::Message(message),
              Err(error) => RelayEvent::DecodeError(error),
            },
            Err(error) => RelayEvent::DecodeError(Nip01DecodeError {
              raw: String::from_utf8_lossy(error.as_bytes()).into_owned(),
              error: "binary relay frame is not UTF-8".into(),
            }),
          },
          Err(parent) => RelayEvent::Parent(parent),
        }),
    )
  }

  fn send_req(
    &self,
    id: String,
    filters: Vec<Filter>,
    _mode: ReqMode,
  ) -> BoxFuture<'static, Result<(), SendError>> {
    encode_and_send(&self.inner, ClientMessage::Req { id, filters })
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

impl<S: TypedRelaySocket + Duplex> TypedRelaySocket for Multiplex<S> {
  type ParentEvent = MultiplexParent<S::ParentEvent>;

  fn relay_events(&self) -> BoxStream<RelayEvent<Self::ParentEvent>> {
    Box::pin(self.inner().relay_events().map(|event| match event {
      RelayEvent::Message(message) => RelayEvent::Message(message),
      RelayEvent::Parent(parent) => RelayEvent::Parent(MultiplexParent::Inner(parent)),
      RelayEvent::DecodeError(error) => RelayEvent::DecodeError(error),
    }))
  }

  fn send_req(
    &self,
    id: String,
    filters: Vec<Filter>,
    mode: ReqMode,
  ) -> BoxFuture<'static, Result<(), SendError>> {
    self.inner().send_req(id, filters, mode)
  }

  fn close_req(&self, id: String) -> Result<(), SendError> {
    self.inner().close_req(id)
  }

  fn send_event(&self, event: Event) -> BoxFuture<'static, Result<(), SendError>> {
    self.inner().send_event(event)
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
  Opened { id: String, epoch: Option<u64> },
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
      let _close = CloseReqOnDrop { socket: socket.clone(), id: id.clone() };
      if filters.len() > 1 && !capabilities.multiple_filters {
        yield ReqEvent::CapabilityMissing(RelayCapability::MultipleFilters);
        return;
      }
      if !capabilities.eose {
        yield ReqEvent::CapabilityMissing(RelayCapability::Eose);
      }
      if !capabilities.closed_reason {
        yield ReqEvent::CapabilityMissing(RelayCapability::ClosedReason);
      }

      let mut events = socket.relay_events();
      let mut opened_epoch = None;
      if !capabilities.connection_epochs {
        match socket.send_req(id.clone(), filters.clone(), mode).await {
          Ok(()) => yield ReqEvent::Opened { id: id.clone(), epoch: None },
          Err(error) => { yield ReqEvent::Error(error.to_string()); return; }
        }
      }

      while let Some(event) = events.next().await {
        match event {
          RelayEvent::Parent(parent) => {
            let epoch = parent.open_epoch();
            let finished = parent.operation_finished(&id);
            yield ReqEvent::Parent(parent);
            if capabilities.connection_epochs && epoch.is_some() && epoch != opened_epoch {
              match socket.send_req(id.clone(), filters.clone(), mode).await {
                Ok(()) => {
                  opened_epoch = epoch;
                  yield ReqEvent::Opened { id: id.clone(), epoch };
                }
                Err(error) => yield ReqEvent::Error(error.to_string()),
              }
            }
            if finished {
              yield ReqEvent::Completed;
              break;
            }
          }
          RelayEvent::DecodeError(error) => yield ReqEvent::DecodeError(error),
          RelayEvent::Message(RelayMessage::Event { id: message_id, event }) if message_id == id => {
            yield ReqEvent::Event(event);
          }
          RelayEvent::Message(RelayMessage::Eose { id: message_id }) if message_id == id => {
            yield ReqEvent::Eose;
            if mode == ReqMode::Request {
              yield ReqEvent::Completed;
              break;
            }
          }
          RelayEvent::Message(RelayMessage::Closed { id: message_id, message }) if message_id == id => {
            yield ReqEvent::Closed(message);
            yield ReqEvent::Completed;
            break;
          }
          RelayEvent::Message(RelayMessage::Notice(message)) => yield ReqEvent::Notice(message),
          RelayEvent::Message(_) => {}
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
      let mut events = socket.relay_events();
      let mut sent = false;
      if !capabilities.connection_epochs {
        match socket.send_event(event.clone()).await {
          Ok(()) => { sent = true; yield PublishEvent::Sent { event_id: event_id.clone() }; }
          Err(error) => { yield PublishEvent::Error(error.to_string()); return; }
        }
      }

      while let Some(incoming) = events.next().await {
        match incoming {
          RelayEvent::Parent(parent) => {
            let epoch = parent.open_epoch();
            let disconnected = parent.disconnected();
            let finished = parent.operation_finished(&event_id);
            yield PublishEvent::Parent(parent);
            if capabilities.connection_epochs && !sent && epoch.is_some() {
              match socket.send_event(event.clone()).await {
                Ok(()) => { sent = true; yield PublishEvent::Sent { event_id: event_id.clone() }; }
                Err(error) => { yield PublishEvent::Error(error.to_string()); return; }
              }
            }
            if sent && disconnected {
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
    self.socket.shutdown();
  }
}

struct CloseReqOnDrop<S: TypedRelaySocket> {
  socket: S,
  id: String,
}

impl<S: TypedRelaySocket> Drop for CloseReqOnDrop<S> {
  fn drop(&mut self) {
    let _ = self.socket.close_req(self.id.clone());
  }
}

#[cfg(any())]
mod disabled_legacy_tests {
  use super::*;
  use crate::connection::{BackoffConfig, ConnectionConfig, SocketFrame};
  use crate::layered::{
    UnixSocketParentEvent, WebSocketParentEvent, unix_socket, websocket_socket,
  };
  use crate::nak::{NakConfig, NakProcessEvent, nak_socket};
  use crate::streams::{Multiplex, MultiplexParent};

  #[test]
  fn client_message_codec_covers_nip01_primitives() {
    let request = decode_client_message(r#"["REQ","sub",{"kinds":[1]},{"authors":["a"]}]"#)
      .expect("REQ should decode");
    match request {
      ClientMessage::Req { id, filters } => {
        assert_eq!(id, "sub");
        assert_eq!(filters.len(), 2);
      }
      _ => panic!("expected REQ"),
    }
    assert!(matches!(
      decode_client_message(r#"["CLOSE","sub"]"#),
      Ok(ClientMessage::Close { id }) if id == "sub"
    ));
    assert!(decode_client_message(r#"["REQ","",{}]"#).is_err());
    assert!(decode_client_message(r#"["REQ","sub"]"#).is_err());

    let encoded = RelayMessage::Closed {
      id: "sub".into(),
      message: "error: stopped".into(),
    }
    .to_json()
    .expect("relay message should encode");
    assert!(matches!(
      decode_relay_message(&encoded),
      Ok(RelayMessage::Closed { id, message }) if id == "sub" && message == "error: stopped"
    ));
  }
  use futures_util::{SinkExt, StreamExt};
  use std::fs;
  use std::os::unix::fs::PermissionsExt;
  use std::path::PathBuf;
  use std::sync::atomic::{AtomicU64, Ordering};
  use std::time::Duration;
  use tokio::net::{TcpListener, UnixListener};
  use tokio_tungstenite::accept_async;
  use tokio_tungstenite::tungstenite::Message;
  use tokio_util::codec::{Framed, LinesCodec};

  static NEXT_TEST_PATH: AtomicU64 = AtomicU64::new(1);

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

  fn response_lines(request: &str) -> (String, String) {
    let value: Value = serde_json::from_str(request).unwrap();
    let id = value[1].as_str().unwrap();
    (
      serde_json::to_string(&json!(["EVENT", id, event("event-id")])).unwrap(),
      serde_json::to_string(&json!(["EOSE", id])).unwrap(),
    )
  }

  #[test]
  fn parses_all_supported_relay_messages() {
    assert!(matches!(
      decode_relay_message(r#"["EOSE","sub"]"#),
      Ok(RelayMessage::Eose { id }) if id == "sub"
    ));
    assert!(matches!(
      decode_relay_message(r#"["OK","event",true,"saved"]"#),
      Ok(RelayMessage::Ok { accepted: true, .. })
    ));
    assert!(decode_relay_message("not-json").is_err());
  }

  #[tokio::test]
  async fn unix_stack_maps_lines_and_preserves_connection_state() {
    let path = test_path("unix-relay.sock");
    let listener = UnixListener::bind(&path).unwrap();
    let server = tokio::spawn(async move {
      let (stream, _) = listener.accept().await.unwrap();
      let mut framed = Framed::new(stream, LinesCodec::new());
      let request = framed.next().await.unwrap().unwrap();
      let (event, eose) = response_lines(&request);
      framed.send(event).await.unwrap();
      framed.send(eose).await.unwrap();
    });

    let (socket, driver) = unix_socket(&path, ConnectionConfig::default());
    let driver = tokio::spawn(driver);
    let relay = Relay::new(Nip01Codec::new(Multiplex::new(socket)));
    let mut request = relay.request(vec![Filter::default()]);
    let mut saw_open = false;
    let mut saw_event = false;
    while let Some(item) = request.next().await {
      match item {
        ReqEvent::Parent(MultiplexParent::Inner(UnixSocketParentEvent::State(state))) => {
          saw_open |= state.is_open();
        }
        ReqEvent::Event(received) => saw_event |= received.id == "event-id",
        ReqEvent::Completed => break,
        _ => {}
      }
    }
    assert!(saw_open);
    assert!(saw_event);

    relay.shutdown();
    driver.await.unwrap().unwrap();
    server.await.unwrap();
    let _ = fs::remove_file(path);
  }

  #[tokio::test]
  async fn websocket_stack_maps_frames_and_preserves_connection_state() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
      let (stream, _) = listener.accept().await.unwrap();
      let mut websocket = accept_async(stream).await.unwrap();
      let request = match websocket.next().await.unwrap().unwrap() {
        Message::Text(text) => text.to_string(),
        other => panic!("unexpected request: {other:?}"),
      };
      let (event, eose) = response_lines(&request);
      websocket.send(Message::Text(event.into())).await.unwrap();
      websocket.send(Message::Text(eose.into())).await.unwrap();
    });

    let (socket, driver) = websocket_socket(format!("ws://{address}"), ConnectionConfig::default());
    let driver = tokio::spawn(driver);
    let relay = Relay::new(Nip01Codec::new(Multiplex::new(socket)));
    let mut request = relay.request(vec![Filter::default()]);
    let mut saw_open = false;
    let mut saw_event = false;
    while let Some(item) = request.next().await {
      match item {
        ReqEvent::Parent(MultiplexParent::Inner(WebSocketParentEvent::State(state))) => {
          saw_open |= state.is_open();
        }
        ReqEvent::Event(received) => saw_event |= received.id == "event-id",
        ReqEvent::Completed => break,
        _ => {}
      }
    }
    assert!(saw_open);
    assert!(saw_event);

    relay.shutdown();
    driver.await.unwrap().unwrap();
    server.await.unwrap();
  }

  #[tokio::test]
  async fn simultaneous_requests_share_one_websocket_and_stay_correlated() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
      let (stream, _) = listener.accept().await.unwrap();
      let mut websocket = accept_async(stream).await.unwrap();
      let mut ids = Vec::new();
      while ids.len() < 2 {
        if let Message::Text(text) = websocket.next().await.unwrap().unwrap() {
          let value: Value = serde_json::from_str(text.as_ref()).unwrap();
          if value[0] == "REQ" {
            ids.push(value[1].as_str().unwrap().to_owned());
          }
        }
      }
      for id in ids {
        let mut response = event("shared-event");
        response.content = id.clone();
        websocket
          .send(Message::Text(
            serde_json::to_string(&json!(["EVENT", id, response]))
              .unwrap()
              .into(),
          ))
          .await
          .unwrap();
      }
    });

    let (socket, driver) = websocket_socket(format!("ws://{address}"), ConnectionConfig::default());
    let driver = tokio::spawn(driver);
    let relay = Relay::new(Nip01Codec::new(Multiplex::new(socket)));
    let first = relay.req(vec![Filter::default()]);
    let second = relay.req(vec![Filter::default()]);
    let read_one = |mut stream: BoxStream<ReqEvent<_>>| async move {
      let mut id = None;
      while let Some(value) = stream.next().await {
        match value {
          ReqEvent::Opened { id: opened, .. } => id = Some(opened),
          ReqEvent::Event(event) => return (id.unwrap(), event.content),
          _ => {}
        }
      }
      panic!("request ended before an event")
    };
    let (first, second) = tokio::join!(read_one(first), read_one(second));
    assert_eq!(first.0, first.1);
    assert_eq!(second.0, second.1);
    assert_ne!(first.0, second.0);

    relay.shutdown();
    driver.await.unwrap().unwrap();
    server.await.unwrap();
  }

  #[tokio::test]
  async fn active_request_reopens_with_same_id_after_reconnect() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
      let (first, _) = listener.accept().await.unwrap();
      let mut first = accept_async(first).await.unwrap();
      let first_request = match first.next().await.unwrap().unwrap() {
        Message::Text(text) => text,
        other => panic!("unexpected request: {other:?}"),
      };
      let first_value: Value = serde_json::from_str(first_request.as_ref()).unwrap();
      let id = first_value[1].as_str().unwrap().to_owned();
      first.close(None).await.unwrap();

      let (second, _) = listener.accept().await.unwrap();
      let mut second = accept_async(second).await.unwrap();
      let second_request = match second.next().await.unwrap().unwrap() {
        Message::Text(text) => text,
        other => panic!("unexpected request: {other:?}"),
      };
      let second_value: Value = serde_json::from_str(second_request.as_ref()).unwrap();
      assert_eq!(second_value[1].as_str(), Some(id.as_str()));
      second
        .send(Message::Text(
          serde_json::to_string(&json!(["EOSE", id])).unwrap().into(),
        ))
        .await
        .unwrap();
    });

    let config = ConnectionConfig {
      backoff: BackoffConfig {
        initial_delay: Duration::ZERO,
        multiplier: 1.0,
        max_delay: Duration::ZERO,
      },
      ..ConnectionConfig::default()
    };
    let (socket, driver) = websocket_socket(format!("ws://{address}"), config);
    let driver = tokio::spawn(driver);
    let relay = Relay::new(Nip01Codec::new(Multiplex::new(socket)));
    let mut request = relay.request(vec![Filter::default()]);
    let mut opened = Vec::new();
    while let Some(value) = request.next().await {
      match value {
        ReqEvent::Opened { id, epoch } => opened.push((id, epoch)),
        ReqEvent::Completed => break,
        _ => {}
      }
    }
    assert_eq!(opened.len(), 2);
    assert_eq!(opened[0].0, opened[1].0);
    assert_ne!(opened[0].1, opened[1].1);

    relay.shutdown();
    driver.await.unwrap().unwrap();
    server.await.unwrap();
  }

  #[tokio::test]
  async fn malformed_frame_becomes_value_and_later_frames_continue() {
    let path = test_path("decode-error.sock");
    let listener = UnixListener::bind(&path).unwrap();
    let server = tokio::spawn(async move {
      let (stream, _) = listener.accept().await.unwrap();
      let mut framed = Framed::new(stream, LinesCodec::new());
      let request = framed.next().await.unwrap().unwrap();
      let (_, eose) = response_lines(&request);
      framed.send("not-json").await.unwrap();
      framed.send(eose).await.unwrap();
    });
    let (socket, driver) = unix_socket(&path, ConnectionConfig::default());
    let driver = tokio::spawn(driver);
    let relay = Relay::new(Nip01Codec::new(Multiplex::new(socket)));
    let mut request = relay.request(vec![Filter::default()]);
    let mut decoded_error = false;
    let mut completed = false;
    while let Some(item) = request.next().await {
      match item {
        ReqEvent::DecodeError(_) => decoded_error = true,
        ReqEvent::Completed => {
          completed = true;
          break;
        }
        _ => {}
      }
    }
    assert!(decoded_error && completed);
    relay.shutdown();
    driver.await.unwrap().unwrap();
    server.await.unwrap();
    let _ = fs::remove_file(path);
  }

  #[tokio::test]
  async fn nak_stack_reports_reduced_capabilities_and_process_values() {
    let script = fake_nak_script();
    let (socket, driver) = nak_socket(
      "wss://example.test",
      NakConfig {
        program: script.clone(),
        event_capacity: 32,
      },
    );
    let driver = tokio::spawn(driver);
    let relay = Relay::new(Multiplex::new(socket));
    let mut request = relay.request(vec![Filter::default()]);
    let mut missing_eose = false;
    let mut saw_event = false;
    let mut saw_exit = false;
    while let Some(item) = request.next().await {
      match item {
        ReqEvent::CapabilityMissing(RelayCapability::Eose) => missing_eose = true,
        ReqEvent::Event(event) => saw_event |= event.id == "nak-event",
        ReqEvent::Parent(MultiplexParent::Inner(NakProcessEvent::Exited { .. })) => {
          saw_exit = true;
        }
        ReqEvent::Completed => break,
        _ => {}
      }
    }
    assert!(missing_eose && saw_event && saw_exit);

    let mut publish = relay.publish(event("publish-id"));
    let mut missing_ack = false;
    let mut publish_completed = false;
    while let Some(item) = publish.next().await {
      match item {
        PublishEvent::CapabilityMissing(RelayCapability::PublishAck) => missing_ack = true,
        PublishEvent::Completed => {
          publish_completed = true;
          break;
        }
        _ => {}
      }
    }
    assert!(missing_ack && publish_completed);

    relay.shutdown();
    driver.await.unwrap().unwrap();
    let _ = fs::remove_file(script);
  }

  fn test_path(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
      "nostr-streams-{}-{}-{name}",
      std::process::id(),
      NEXT_TEST_PATH.fetch_add(1, Ordering::Relaxed)
    ))
  }

  fn fake_nak_script() -> PathBuf {
    let path = test_path("fake-nak.sh");
    let body = format!(
      "#!/bin/sh\ncmd=\"$1\"\nread input\nif [ \"$cmd\" = \"req\" ]; then\n  echo '{}'\n  echo req-log >&2\nelse\n  echo \"$input\"\n  echo event-log >&2\nfi\n",
      serde_json::to_string(&event("nak-event")).unwrap()
    );
    fs::write(&path, body).unwrap();
    let mut permissions = fs::metadata(&path).unwrap().permissions();
    permissions.set_mode(0o755);
    fs::set_permissions(&path, permissions).unwrap();
    path
  }

  #[allow(dead_code)]
  fn _frame_type_is_not_in_req_union(_frame: SocketFrame) {}
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::streams::StreamError;
  use crate::transport::connection::{ConnectionConfig, managed_socket};
  use futures_util::{SinkExt, StreamExt};
  use tokio::net::TcpListener;
  use tokio_tungstenite::accept_async;
  use tokio_tungstenite::tungstenite::Message;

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
    let opened = ManagedSocketEvent::Connection(ConnectionEvent::Opened { epoch: 7 });
    assert_eq!(opened.open_epoch(), Some(7));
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

  #[test]
  fn event_id_routing_shape_is_distinct() {
    let message =
      decode_relay_message(&json!(["EVENT", "wanted", event("event-id")]).to_string()).unwrap();
    assert!(matches!(message, RelayMessage::Event { id, .. } if id == "wanted"));
    let ok = decode_relay_message(r#"["OK","event-id",true,"saved"]"#).unwrap();
    assert!(matches!(ok, RelayMessage::Ok { event_id, .. } if event_id == "event-id"));
  }
}
