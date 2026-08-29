//! Transport-independent NIP-01 relay serving layers.

use crate::event::{Event, Filter};
use crate::layered::{BoxEventStream, ParentSignal, RawRelaySocket, SocketSendError};
use crate::nip01::{
  ClientMessage, Nip01DecodeError, PublishEvent, Relay, RelayCapability, RelayMessage, ReqEvent,
  TypedRelaySocket, decode_client_message,
};
use async_stream::stream;
use futures_util::future::BoxFuture;
use futures_util::{Stream, StreamExt};
use std::collections::HashSet;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio_stream::StreamMap;

#[derive(Clone, Debug)]
/// A decoded client message or a value retained from the underlying socket.
pub enum ClientRelayEvent<P> {
  Message(ClientMessage),
  Parent(P),
  DecodeError(Nip01DecodeError),
}

/// A socket that receives typed NIP-01 client messages and sends relay replies.
pub trait TypedRelayServerSocket: Clone + Send + Sync + 'static {
  /// Transport-specific values retained beside decoded client messages.
  type ParentEvent: Clone + Send + ParentSignal + 'static;

  /// Opens a new view of incoming client messages and parent values.
  fn client_events(&self) -> BoxEventStream<ClientRelayEvent<Self::ParentEvent>>;
  /// Sends one typed NIP-01 response to the connected client.
  fn send_message(&self, message: RelayMessage) -> BoxFuture<'static, Result<(), SocketSendError>>;
  /// Stops the underlying connection.
  fn shutdown(&self);
}

#[derive(Clone)]
/// Server-side NIP-01 codec layered over any raw frame socket.
pub struct Nip01ServerCodec<S> {
  inner: S,
}

impl<S> Nip01ServerCodec<S> {
  /// Wraps a raw socket without starting any work.
  pub fn new(inner: S) -> Self {
    Self { inner }
  }

  /// Returns the raw socket beneath this codec.
  pub fn inner(&self) -> &S {
    &self.inner
  }
}

impl<S: RawRelaySocket> TypedRelayServerSocket for Nip01ServerCodec<S> {
  type ParentEvent = S::ParentEvent;

  fn client_events(&self) -> BoxEventStream<ClientRelayEvent<Self::ParentEvent>> {
    Box::pin(self.inner.events().map(|event| {
      match S::split_event(event) {
        Ok(crate::connection::SocketFrame::Text(raw)) => decode_client_message(&raw)
          .map(ClientRelayEvent::Message)
          .unwrap_or_else(ClientRelayEvent::DecodeError),
        Ok(crate::connection::SocketFrame::Binary(bytes)) => match String::from_utf8(bytes) {
          Ok(raw) => decode_client_message(&raw)
            .map(ClientRelayEvent::Message)
            .unwrap_or_else(ClientRelayEvent::DecodeError),
          Err(error) => ClientRelayEvent::DecodeError(Nip01DecodeError {
            raw: String::from_utf8_lossy(error.as_bytes()).into_owned(),
            error: "binary client frame is not UTF-8".into(),
          }),
        },
        Err(parent) => ClientRelayEvent::Parent(parent),
      }
    }))
  }

  fn send_message(&self, message: RelayMessage) -> BoxFuture<'static, Result<(), SocketSendError>> {
    let socket = self.inner.clone();
    Box::pin(async move {
      let raw = message
        .to_json()
        .map_err(|error| SocketSendError::Failed(error.to_string()))?;
      socket.send(crate::connection::SocketFrame::Text(raw)).await
    })
  }

  fn shutdown(&self) {
    self.inner.shutdown();
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// A policy rejection formatted for a NIP-01 `CLOSED` or negative `OK` reply.
pub struct RelayRejection {
  /// Machine-readable prefix and human-readable explanation.
  pub reason: String,
}

impl RelayRejection {
  /// Creates a rejection, adding an `error:` prefix when one is absent.
  pub fn new(reason: impl Into<String>) -> Self {
    Self {
      reason: normalize_reason(reason.into()),
    }
  }
}

fn normalize_reason(reason: String) -> String {
  if reason.split_once(':').is_some_and(|(prefix, _)| {
    !prefix.is_empty()
      && prefix
        .chars()
        .all(|character| character.is_ascii_alphabetic() || character == '-')
  }) {
    reason
  } else {
    format!("error: {reason}")
  }
}

/// Asynchronous per-connection policy hooks run before backend operations.
pub trait RelayAdmission: Clone + Send + Sync + 'static {
  /// Accepts, rejects, or rewrites a subscription's filters.
  fn admit_req(
    &self,
    filters: Vec<Filter>,
  ) -> BoxFuture<'static, Result<Vec<Filter>, RelayRejection>>;
  /// Accepts, rejects, or rewrites a published event.
  fn admit_event(&self, event: Event) -> BoxFuture<'static, Result<Event, RelayRejection>>;
}

#[derive(Clone, Copy, Debug, Default)]
/// Admission policy that forwards every structurally decoded request and event.
pub struct AllowAll;

impl RelayAdmission for AllowAll {
  fn admit_req(
    &self,
    filters: Vec<Filter>,
  ) -> BoxFuture<'static, Result<Vec<Filter>, RelayRejection>> {
    Box::pin(async move { Ok(filters) })
  }

  fn admit_event(&self, event: Event) -> BoxFuture<'static, Result<Event, RelayRejection>> {
    Box::pin(async move { Ok(event) })
  }
}

#[derive(Clone, Debug)]
/// Values a subscription handler can return to the serving session.
pub enum ServeReqEvent<P> {
  Event(Event),
  Eose,
  Closed(String),
  Notice(String),
  Parent(P),
}

#[derive(Clone, Debug)]
/// Values a publication handler can return to the serving session.
pub enum ServePublishEvent<P> {
  Ok { accepted: bool, message: String },
  Notice(String),
  Parent(P),
}

/// Transport-independent source of subscription and publication streams.
pub trait RelayServerHandler: Clone + Send + Sync + 'static {
  /// Handler-specific diagnostic or backend value retained in the session.
  type ParentEvent: Clone + Send + 'static;

  /// Opens a live NIP-01 subscription for the supplied OR filters.
  fn subscribe(&self, filters: Vec<Filter>) -> BoxEventStream<ServeReqEvent<Self::ParentEvent>>;
  /// Attempts to publish one event and eventually reports its acknowledgement.
  fn publish(&self, event: Event) -> BoxEventStream<ServePublishEvent<Self::ParentEvent>>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Strategy used when adapting a backend's historical/live boundary.
pub enum RelayEosePolicy {
  Preserve,
  SnapshotThenFollow,
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// Backend-specific terminal result inferred from a retained parent value.
pub enum TerminalOutcome {
  Succeeded(String),
  Failed(String),
}

type TerminalMapper<P> = Arc<dyn Fn(&P) -> Option<TerminalOutcome> + Send + Sync>;

/// Controls capability adaptation when serving an existing [`Relay`].
pub struct RelayAdapterConfig<P> {
  /// Whether to preserve EOSE or synthesize it from snapshot plus live streams.
  pub eose_policy: RelayEosePolicy,
  /// Splits OR filters when the backend accepts only one filter per operation.
  pub split_unsupported_filters: bool,
  /// Interprets backend parent values as successful or failed completion.
  pub terminal_mapper: Option<TerminalMapper<P>>,
}

impl<P> Clone for RelayAdapterConfig<P> {
  fn clone(&self) -> Self {
    Self {
      eose_policy: self.eose_policy,
      split_unsupported_filters: self.split_unsupported_filters,
      terminal_mapper: self.terminal_mapper.clone(),
    }
  }
}

impl<P> Default for RelayAdapterConfig<P> {
  fn default() -> Self {
    Self {
      eose_policy: RelayEosePolicy::Preserve,
      split_unsupported_filters: false,
      terminal_mapper: None,
    }
  }
}

impl<P> RelayAdapterConfig<P> {
  /// Enables a gap-free synthetic EOSE using a buffered live stream and snapshot.
  pub fn snapshot_then_follow(mut self) -> Self {
    self.eose_policy = RelayEosePolicy::SnapshotThenFollow;
    self
  }

  /// Enables or disables splitting filters into independent backend operations.
  pub fn split_unsupported_filters(mut self, enabled: bool) -> Self {
    self.split_unsupported_filters = enabled;
    self
  }

  /// Installs a function that recognizes terminal backend parent values.
  pub fn with_terminal_mapper(
    mut self,
    mapper: impl Fn(&P) -> Option<TerminalOutcome> + Send + Sync + 'static,
  ) -> Self {
    self.terminal_mapper = Some(Arc::new(mapper));
    self
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Identifies which adapted operation produced a retained parent value.
pub enum RelayAdapterPhase {
  Snapshot,
  Live,
  Publish,
}

#[derive(Clone, Debug)]
/// Diagnostics retained while an existing client-side relay is served.
pub enum RelayAdapterEvent<P> {
  Parent {
    phase: RelayAdapterPhase,
    value: P,
  },
  Opened {
    phase: RelayAdapterPhase,
    id: String,
  },
  Sent {
    event_id: String,
  },
  CapabilityMissing(RelayCapability),
  DecodeError(Nip01DecodeError),
  Error(String),
}

#[derive(Clone)]
/// Adapts an existing client-side [`Relay`] into a [`RelayServerHandler`].
pub struct RelayHandler<S: TypedRelaySocket> {
  relay: Relay<S>,
  config: RelayAdapterConfig<S::ParentEvent>,
}

impl<S: TypedRelaySocket> RelayHandler<S> {
  /// Creates a strict adapter that refuses capabilities the backend cannot prove.
  pub fn new(relay: Relay<S>) -> Self {
    Self {
      relay,
      config: RelayAdapterConfig::default(),
    }
  }

  /// Creates an adapter with explicit compatibility behavior.
  pub fn with_config(relay: Relay<S>, config: RelayAdapterConfig<S::ParentEvent>) -> Self {
    Self { relay, config }
  }

  /// Returns the client-side relay being adapted.
  pub fn relay(&self) -> &Relay<S> {
    &self.relay
  }
}

impl<S: TypedRelaySocket> RelayServerHandler for RelayHandler<S> {
  type ParentEvent = RelayAdapterEvent<S::ParentEvent>;

  fn subscribe(&self, filters: Vec<Filter>) -> BoxEventStream<ServeReqEvent<Self::ParentEvent>> {
    let relay = self.relay.clone();
    let config = self.config.clone();
    let capabilities = relay.capabilities();
    if !capabilities.eose && config.eose_policy == RelayEosePolicy::Preserve {
      return one_closed("unsupported: backend cannot provide an EOSE boundary");
    }
    if filters.len() > 1 && !capabilities.multiple_filters && !config.split_unsupported_filters {
      return one_closed("unsupported: backend does not support multiple filters");
    }
    if config.eose_policy == RelayEosePolicy::SnapshotThenFollow {
      snapshot_then_follow(relay, filters, capabilities.multiple_filters, config)
    } else {
      direct_subscription(relay, filters)
    }
  }

  fn publish(&self, event: Event) -> BoxEventStream<ServePublishEvent<Self::ParentEvent>> {
    let relay = self.relay.clone();
    let config = self.config.clone();
    if !relay.capabilities().publish_ack && config.terminal_mapper.is_none() {
      return Box::pin(futures_util::stream::once(async {
        ServePublishEvent::Ok {
          accepted: false,
          message: "unsupported: backend cannot confirm publication".into(),
        }
      }));
    }
    Box::pin(stream! {
      let mut publish = relay.publish(event);
      let mut answered = false;
      while let Some(value) = publish.next().await {
        match value {
          PublishEvent::Parent(parent) => {
            let outcome = config.terminal_mapper.as_ref().and_then(|mapper| mapper(&parent));
            yield ServePublishEvent::Parent(RelayAdapterEvent::Parent {
              phase: RelayAdapterPhase::Publish,
              value: parent,
            });
            if !answered && let Some(outcome) = outcome {
              answered = true;
              match outcome {
                TerminalOutcome::Succeeded(message) => yield ServePublishEvent::Ok { accepted: true, message },
                TerminalOutcome::Failed(message) => yield ServePublishEvent::Ok { accepted: false, message: normalize_reason(message) },
              }
            }
          }
          PublishEvent::Sent { event_id } => {
            yield ServePublishEvent::Parent(RelayAdapterEvent::Sent { event_id });
          }
          PublishEvent::Ok { accepted, message } => {
            answered = true;
            yield ServePublishEvent::Ok { accepted, message };
          }
          PublishEvent::Notice(message) => yield ServePublishEvent::Notice(message),
          PublishEvent::DecodeError(error) => {
            yield ServePublishEvent::Parent(RelayAdapterEvent::DecodeError(error));
          }
          PublishEvent::CapabilityMissing(capability) => {
            yield ServePublishEvent::Parent(RelayAdapterEvent::CapabilityMissing(capability));
          }
          PublishEvent::Error(error) => {
            yield ServePublishEvent::Parent(RelayAdapterEvent::Error(error.clone()));
            if !answered {
              answered = true;
              yield ServePublishEvent::Ok { accepted: false, message: normalize_reason(error) };
            }
          }
          PublishEvent::Completed => break,
        }
      }
      if !answered {
        yield ServePublishEvent::Ok {
          accepted: false,
          message: "error: backend ended without a publication result".into(),
        };
      }
    })
  }
}

fn one_closed<P: Send + 'static>(message: &'static str) -> BoxEventStream<ServeReqEvent<P>> {
  Box::pin(futures_util::stream::once(async move {
    ServeReqEvent::Closed(message.into())
  }))
}

fn direct_subscription<S: TypedRelaySocket>(
  relay: Relay<S>,
  filters: Vec<Filter>,
) -> BoxEventStream<ServeReqEvent<RelayAdapterEvent<S::ParentEvent>>> {
  Box::pin(stream! {
    let mut request = relay.req(filters);
    while let Some(value) = request.next().await {
      match value {
        ReqEvent::Parent(value) => yield ServeReqEvent::Parent(RelayAdapterEvent::Parent {
          phase: RelayAdapterPhase::Live,
          value,
        }),
        ReqEvent::Opened { id, .. } => yield ServeReqEvent::Parent(RelayAdapterEvent::Opened {
          phase: RelayAdapterPhase::Live,
          id,
        }),
        ReqEvent::Event(event) => yield ServeReqEvent::Event(event),
        ReqEvent::Eose => yield ServeReqEvent::Eose,
        ReqEvent::Closed(message) => { yield ServeReqEvent::Closed(message); return; }
        ReqEvent::Notice(message) => yield ServeReqEvent::Notice(message),
        ReqEvent::DecodeError(error) => yield ServeReqEvent::Parent(RelayAdapterEvent::DecodeError(error)),
        ReqEvent::CapabilityMissing(capability) => {
          yield ServeReqEvent::Parent(RelayAdapterEvent::CapabilityMissing(capability));
        }
        ReqEvent::Error(error) => { yield ServeReqEvent::Closed(normalize_reason(error)); return; }
        ReqEvent::Completed => return,
      }
    }
  })
}

#[derive(Clone, Copy)]
enum RequestSide {
  Snapshot,
  Live,
}

fn snapshot_then_follow<S: TypedRelaySocket>(
  relay: Relay<S>,
  filters: Vec<Filter>,
  multiple_filters: bool,
  config: RelayAdapterConfig<S::ParentEvent>,
) -> BoxEventStream<ServeReqEvent<RelayAdapterEvent<S::ParentEvent>>> {
  Box::pin(stream! {
    let groups = if multiple_filters {
      vec![filters]
    } else {
      filters.into_iter().map(|filter| vec![filter]).collect()
    };
    let mut streams = futures_util::stream::SelectAll::new();
    for filters in &groups {
      streams.push(tag_req(relay.req(filters.clone()), RequestSide::Live));
      streams.push(tag_req(relay.request(filters.clone()), RequestSide::Snapshot));
    }
    let mut snapshots_left = groups.len();
    let mut snapshot_ids = HashSet::new();
    let mut buffered_ids = HashSet::new();
    let mut buffered = Vec::new();
    let mut eose = false;

    while let Some((side, value)) = streams.next().await {
      let phase = match side {
        RequestSide::Snapshot => RelayAdapterPhase::Snapshot,
        RequestSide::Live => RelayAdapterPhase::Live,
      };
      match value {
        ReqEvent::Parent(parent) => {
          let outcome = config.terminal_mapper.as_ref().and_then(|mapper| mapper(&parent));
          yield ServeReqEvent::Parent(RelayAdapterEvent::Parent { phase, value: parent });
          if matches!(outcome, Some(TerminalOutcome::Failed(_))) {
            let Some(TerminalOutcome::Failed(message)) = outcome else { unreachable!() };
            yield ServeReqEvent::Closed(normalize_reason(message));
            return;
          }
        }
        ReqEvent::Opened { id, .. } => yield ServeReqEvent::Parent(RelayAdapterEvent::Opened { phase, id }),
        ReqEvent::Event(event) if matches!(side, RequestSide::Snapshot) => {
          if snapshot_ids.insert(event.id.clone()) {
            yield ServeReqEvent::Event(event);
          }
        }
        ReqEvent::Event(event) if !eose => {
          if buffered_ids.insert(event.id.clone()) {
            buffered.push(event);
          }
        }
        ReqEvent::Event(event) => yield ServeReqEvent::Event(event),
        ReqEvent::Eose if matches!(side, RequestSide::Snapshot) => {}
        ReqEvent::Eose => {}
        ReqEvent::Closed(message) => { yield ServeReqEvent::Closed(normalize_reason(message)); return; }
        ReqEvent::Notice(message) => yield ServeReqEvent::Notice(message),
        ReqEvent::DecodeError(error) => yield ServeReqEvent::Parent(RelayAdapterEvent::DecodeError(error)),
        ReqEvent::CapabilityMissing(capability) => {
          yield ServeReqEvent::Parent(RelayAdapterEvent::CapabilityMissing(capability));
        }
        ReqEvent::Error(error) => { yield ServeReqEvent::Closed(normalize_reason(error)); return; }
        ReqEvent::Completed if matches!(side, RequestSide::Snapshot) => {
          snapshots_left = snapshots_left.saturating_sub(1);
          if snapshots_left == 0 && !eose {
            eose = true;
            yield ServeReqEvent::Eose;
            for event in buffered.drain(..) {
              if !snapshot_ids.contains(&event.id) {
                yield ServeReqEvent::Event(event);
              }
            }
          }
        }
        ReqEvent::Completed => {
          yield ServeReqEvent::Closed("error: live backend subscription ended".into());
          return;
        }
      }
    }
  })
}

fn tag_req<P: Clone + Send + 'static>(
  stream: BoxEventStream<ReqEvent<P>>,
  side: RequestSide,
) -> BoxEventStream<(RequestSide, ReqEvent<P>)> {
  Box::pin(stream.map(move |event| (side, event)))
}

#[derive(Clone, Debug)]
/// Observable values emitted while one client connection is being served.
pub enum RelayServerEvent<SP, HP> {
  Transport(SP),
  Client(ClientMessage),
  DecodeError(Nip01DecodeError),
  Handler(HP),
  Sent(RelayMessage),
  AdmissionRejected(String),
  SubscriptionStarted(String),
  SubscriptionReplaced(String),
  SubscriptionClosed(String),
  SendError(String),
  Stopped,
}

/// Stream that drives one connection's messages and concurrent operations.
pub struct RelayServerSession<SP, HP> {
  inner: BoxEventStream<RelayServerEvent<SP, HP>>,
}

impl<SP, HP> Stream for RelayServerSession<SP, HP> {
  type Item = RelayServerEvent<SP, HP>;

  fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
    self.inner.as_mut().poll_next(cx)
  }
}

/// Connects a typed server socket, handler, and admission policy into one session stream.
///
/// Polling the returned stream drives all work. Dropping it cancels every active
/// subscription and publication associated with this client connection.
pub fn serve_relay<S, H, A>(
  socket: S,
  handler: H,
  admission: A,
) -> RelayServerSession<S::ParentEvent, H::ParentEvent>
where
  S: TypedRelayServerSocket,
  H: RelayServerHandler,
  A: RelayAdmission,
{
  let inner = stream! {
    let mut clients = socket.client_events();
    let mut subscriptions: StreamMap<String, BoxEventStream<ServeReqEvent<H::ParentEvent>>> = StreamMap::new();
    let mut publications: StreamMap<(u64, String), BoxEventStream<ServePublishEvent<H::ParentEvent>>> = StreamMap::new();
    let mut next_publication = 1u64;
    loop {
      tokio::select! {
        incoming = clients.next() => match incoming {
          Some(ClientRelayEvent::Parent(parent)) => {
            let disconnected = parent.disconnected();
            yield RelayServerEvent::Transport(parent);
            if disconnected { break; }
          }
          Some(ClientRelayEvent::DecodeError(error)) => {
            yield RelayServerEvent::DecodeError(error.clone());
            let response = RelayMessage::Notice(format!("error: {}", error.error));
            if let Err(send_error) = socket.send_message(response.clone()).await {
              yield RelayServerEvent::SendError(send_error.to_string());
              break;
            }
            yield RelayServerEvent::Sent(response);
          }
          Some(ClientRelayEvent::Message(message)) => {
            yield RelayServerEvent::Client(message.clone());
            match message {
              ClientMessage::Req { id, filters } => match admission.admit_req(filters).await {
                Ok(filters) => {
                  let replaced = subscriptions.insert(id.clone(), handler.subscribe(filters)).is_some();
                  if replaced {
                    yield RelayServerEvent::SubscriptionReplaced(id);
                  } else {
                    yield RelayServerEvent::SubscriptionStarted(id);
                  }
                }
                Err(rejection) => {
                  yield RelayServerEvent::AdmissionRejected(rejection.reason.clone());
                  let response = RelayMessage::Closed { id, message: rejection.reason };
                  if let Err(error) = socket.send_message(response.clone()).await {
                    yield RelayServerEvent::SendError(error.to_string());
                    break;
                  }
                  yield RelayServerEvent::Sent(response);
                }
              },
              ClientMessage::Close { id } => {
                subscriptions.remove(&id);
                yield RelayServerEvent::SubscriptionClosed(id);
              }
              ClientMessage::Event(event) => {
                let rejected_event_id = event.id.clone();
                match admission.admit_event(event).await {
                Ok(event) => {
                  let key = next_publication;
                  next_publication = next_publication.wrapping_add(1);
                  publications.insert((key, event.id.clone()), handler.publish(event));
                }
                Err(rejection) => {
                  yield RelayServerEvent::AdmissionRejected(rejection.reason.clone());
                  let response = RelayMessage::Ok {
                    event_id: rejected_event_id,
                    accepted: false,
                    message: rejection.reason,
                  };
                  if let Err(error) = socket.send_message(response.clone()).await {
                    yield RelayServerEvent::SendError(error.to_string());
                    break;
                  }
                  yield RelayServerEvent::Sent(response);
                }
                }
              }
            }
          }
          None => break,
        },
        subscription = subscriptions.next(), if !subscriptions.is_empty() => {
          if let Some((id, event)) = subscription {
            let response = match event {
              ServeReqEvent::Event(event) => Some(RelayMessage::Event { id: id.clone(), event }),
              ServeReqEvent::Eose => Some(RelayMessage::Eose { id: id.clone() }),
              ServeReqEvent::Closed(message) => Some(RelayMessage::Closed { id: id.clone(), message }),
              ServeReqEvent::Notice(message) => Some(RelayMessage::Notice(message)),
              ServeReqEvent::Parent(parent) => { yield RelayServerEvent::Handler(parent); None }
            };
            if let Some(response) = response {
              let terminal = matches!(response, RelayMessage::Closed { .. });
              if let Err(error) = socket.send_message(response.clone()).await {
                yield RelayServerEvent::SendError(error.to_string());
                break;
              }
              yield RelayServerEvent::Sent(response);
              if terminal { subscriptions.remove(&id); }
            }
          }
        },
        publication = publications.next(), if !publications.is_empty() => {
          if let Some(((_key, event_id), event)) = publication {
            let response = match event {
              ServePublishEvent::Ok { accepted, message } => {
                Some(RelayMessage::Ok { event_id, accepted, message })
              }
              ServePublishEvent::Notice(message) => Some(RelayMessage::Notice(message)),
              ServePublishEvent::Parent(parent) => { yield RelayServerEvent::Handler(parent); None }
            };
            if let Some(response) = response {
              if let Err(error) = socket.send_message(response.clone()).await {
                yield RelayServerEvent::SendError(error.to_string());
                break;
              }
              yield RelayServerEvent::Sent(response);
            }
          }
        },
      }
    }
    subscriptions.clear();
    publications.clear();
    socket.shutdown();
    yield RelayServerEvent::Stopped;
  };
  RelayServerSession {
    inner: Box::pin(inner),
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::jsonl::{JsonlConfig, jsonl_socket};
  use crate::layered::{MultiplexParent, MultiplexSocket, Socket};
  use crate::nak::{NakConfig, NakProcessEvent, nak_socket};
  use crate::nip01::decode_relay_message;
  use crate::server_transport::{WebSocketAcceptEvent, WebSocketServerConfig, websocket_server};
  use futures_util::{SinkExt, StreamExt};
  use tokio_tungstenite::tungstenite::Message;

  static NEXT_TEST_FILE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

  #[tokio::test]
  async fn websocket_session_publishes_and_requests_jsonl_events() {
    let path = std::env::temp_dir().join(format!(
      "nostr-streams-server-test-{}-{}.jsonl",
      std::process::id(),
      NEXT_TEST_FILE.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
    ));
    let _ = tokio::fs::remove_file(&path).await;
    let (backend, backend_driver) = jsonl_socket(&path, JsonlConfig::default());
    let relay = Relay::new(MultiplexSocket::new(backend));
    let backend_driver = tokio::spawn(backend_driver);
    let mut server = websocket_server("127.0.0.1:0", WebSocketServerConfig::default())
      .await
      .expect("server should bind");
    let address = server.local_addr();
    let handler = RelayHandler::new(relay.clone());
    let server_task = tokio::spawn(async move {
      let Some(WebSocketAcceptEvent::Accepted(accepted)) = server.next().await else {
        panic!("expected accepted WebSocket");
      };
      let socket = accepted.socket;
      let driver = tokio::spawn(accepted.driver);
      let mut session = serve_relay(Nip01ServerCodec::new(socket.clone()), handler, AllowAll);
      while session.next().await.is_some() {}
      socket.shutdown();
      let _ = driver.await;
    });

    let (mut client, _) = tokio_tungstenite::connect_async(format!("ws://{address}"))
      .await
      .expect("client should connect");
    let event = Event {
      id: "server-jsonl-event".into(),
      pubkey: "author".into(),
      created_at: 10,
      kind: 1,
      tags: vec![],
      content: "served from JSONL".into(),
      sig: "signature".into(),
    };
    client
      .send(Message::Text(
        ClientMessage::Event(event.clone())
          .to_json()
          .unwrap()
          .into(),
      ))
      .await
      .unwrap();
    let message = next_relay_message(&mut client).await;
    assert!(matches!(
      message,
      RelayMessage::Ok { event_id, accepted: true, .. } if event_id == event.id
    ));

    client
      .send(Message::Text(
        ClientMessage::Req {
          id: "client-sub".into(),
          filters: vec![Filter::default()],
        }
        .to_json()
        .unwrap()
        .into(),
      ))
      .await
      .unwrap();
    let first = next_relay_message(&mut client).await;
    assert!(matches!(
      first,
      RelayMessage::Event { id, event: returned } if id == "client-sub" && returned.id == event.id
    ));
    assert!(matches!(
      next_relay_message(&mut client).await,
      RelayMessage::Eose { id } if id == "client-sub"
    ));

    client.close(None).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(2), server_task)
      .await
      .expect("server session should stop")
      .unwrap();
    relay.shutdown();
    backend_driver.await.unwrap().unwrap();
    let _ = tokio::fs::remove_file(path).await;
  }

  #[tokio::test]
  async fn nak_compatibility_synthesizes_eose_and_publish_ok() {
    use std::os::unix::fs::PermissionsExt;

    let script = std::env::temp_dir().join(format!(
      "nostr-streams-server-nak-{}-{}",
      std::process::id(),
      NEXT_TEST_FILE.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
    ));
    let event_json = r#"{"id":"nak-event","pubkey":"author","created_at":1,"kind":1,"tags":[],"content":"from nak","sig":"signature"}"#;
    tokio::fs::write(
      &script,
      format!(
        "#!/bin/sh\nread input\ncase \"$*\" in\n  *--stream*) printf '%s\\n' '{event_json}'; while :; do sleep 1; done ;;\n  *req*) printf '%s\\n' '{event_json}' ;;\n  *event*) exit 0 ;;\nesac\n"
      ),
    )
    .await
    .unwrap();
    let mut permissions = tokio::fs::metadata(&script).await.unwrap().permissions();
    permissions.set_mode(0o755);
    tokio::fs::set_permissions(&script, permissions)
      .await
      .unwrap();

    let (backend, driver) = nak_socket(
      "ws://unused",
      NakConfig {
        program: script.clone(),
        ..NakConfig::default()
      },
    );
    let relay = Relay::new(MultiplexSocket::new(backend));
    let driver = tokio::spawn(driver);
    let config = RelayAdapterConfig::default()
      .snapshot_then_follow()
      .split_unsupported_filters(true)
      .with_terminal_mapper(|parent: &MultiplexParent<NakProcessEvent>| match parent {
        MultiplexParent::Source(NakProcessEvent::Exited { success: true, .. }) => {
          Some(TerminalOutcome::Succeeded(String::new()))
        }
        MultiplexParent::Source(NakProcessEvent::Exited { .. }) => {
          Some(TerminalOutcome::Failed("error: nak failed".into()))
        }
        _ => None,
      });
    let handler = RelayHandler::with_config(relay.clone(), config);

    let mut subscription = handler.subscribe(vec![Filter::default(), Filter::default()]);
    let mut events = 0;
    loop {
      let value = tokio::time::timeout(std::time::Duration::from_secs(2), subscription.next())
        .await
        .expect("compatibility subscription timed out")
        .expect("compatibility subscription ended");
      match value {
        ServeReqEvent::Event(_) => events += 1,
        ServeReqEvent::Eose => break,
        ServeReqEvent::Closed(message) => panic!("subscription closed: {message}"),
        _ => {}
      }
    }
    assert_eq!(events, 1, "overlapping snapshot results should deduplicate");
    drop(subscription);

    let mut publication = handler.publish(Event {
      id: "publish-through-nak".into(),
      pubkey: "author".into(),
      created_at: 2,
      kind: 1,
      tags: vec![],
      content: "publish".into(),
      sig: "signature".into(),
    });
    loop {
      let value = tokio::time::timeout(std::time::Duration::from_secs(2), publication.next())
        .await
        .expect("compatibility publication timed out")
        .expect("compatibility publication ended");
      if let ServePublishEvent::Ok { accepted, .. } = value {
        assert!(accepted);
        break;
      }
    }

    relay.shutdown();
    driver.await.unwrap().unwrap();
    let _ = tokio::fs::remove_file(script).await;
  }

  async fn next_relay_message(
    client: &mut tokio_tungstenite::WebSocketStream<
      tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
  ) -> RelayMessage {
    loop {
      let message = tokio::time::timeout(std::time::Duration::from_secs(2), client.next())
        .await
        .expect("relay response timed out")
        .expect("relay closed")
        .expect("WebSocket read failed");
      if let Message::Text(raw) = message {
        return decode_relay_message(&raw).expect("valid relay message");
      }
    }
  }
}
