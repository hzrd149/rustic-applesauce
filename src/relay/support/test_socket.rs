use std::collections::VecDeque;
use std::sync::Arc;

use futures_util::{StreamExt, future::BoxFuture};
use parking_lot::Mutex;
use tokio::sync::broadcast;
use tokio_stream::wrappers::BroadcastStream;

use crate::relay::{
  ClientMessage, ParentSignal, Relay, RelayCapabilities, RelayEvent, RelayMessage,
  ReqAdmissionError, ReqMode, TypedRelaySocket,
};
use crate::streams::{BoxStream, SendError, StreamError};
use crate::{Event, Filter};

#[derive(Debug, Clone)]
pub enum Signal {
  Open,
  Lost,
  Lagged,
  End,
}

impl ParentSignal for Signal {
  fn disconnected(&self) -> bool {
    matches!(self, Self::Lost)
  }
  fn opened(&self) -> bool {
    matches!(self, Self::Open)
  }
  fn stream_error(&self) -> Option<StreamError> {
    matches!(self, Self::Lagged).then_some(StreamError::Lagged { missed: 4 })
  }
}

#[derive(Clone)]
pub struct FakeSocket {
  pub sent: Arc<Mutex<VecDeque<ClientMessage>>>,
  pub fail: Arc<Mutex<Option<SendError>>>,
  replies: broadcast::Sender<RelayEvent<Signal>>,
  observation: Observation,
}

#[derive(Clone, Copy)]
pub enum Observation {
  Passive,
  WhileActive,
  RepliesOnly,
}

impl FakeSocket {
  pub fn new() -> (Self, Relay<Self>) {
    Self::with_observation(Observation::Passive)
  }
  pub fn with_observation(observation: Observation) -> (Self, Relay<Self>) {
    let socket = Self {
      sent: Default::default(),
      fail: Default::default(),
      replies: broadcast::channel(2048).0,
      observation,
    };
    (socket.clone(), Relay::new(socket))
  }
  pub fn observers(&self) -> usize {
    self.replies.receiver_count()
  }
  pub fn message(&self, message: RelayMessage) {
    self.replies.send(RelayEvent::Message(message)).unwrap();
  }
  pub fn signal(&self, signal: Signal) {
    self.replies.send(RelayEvent::Parent(signal)).unwrap();
  }
  pub fn take(&self) -> ClientMessage {
    self
      .sent
      .lock()
      .pop_front()
      .expect("expected outgoing frame")
  }
  pub fn empty(&self) -> bool {
    self.sent.lock().is_empty()
  }
  pub fn close(&self, expected: &str) {
    assert!(matches!(self.take(),ClientMessage::NegClose{id} if id==expected));
  }
  // Only consume the expected frame. Tests with concurrent transfers can
  // check the next kind without losing another lane's work.
  fn take_if<T>(&self, read: impl FnOnce(&ClientMessage) -> Option<T>) -> Option<T> {
    let mut sent = self.sent.lock();
    let value = read(sent.front()?)?;
    sent.pop_front();
    Some(value)
  }
  pub fn open(&self) -> Option<(String, Filter, String)> {
    self.take_if(|message| match message {
      ClientMessage::NegOpen {
        id,
        filter,
        message,
      } => Some((id.clone(), filter.clone(), message.clone())),
      _ => None,
    })
  }
  pub fn req(&self) -> Option<(String, Filter)> {
    self.take_if(|message| match message {
      ClientMessage::Req { id, filters } => {
        assert_eq!(filters.len(), 1);
        Some((id.clone(), filters[0].clone()))
      }
      _ => None,
    })
  }
  pub fn event(&self) -> Option<Event> {
    self.take_if(|message| match message {
      ClientMessage::Event(event) => Some(event.clone()),
      _ => None,
    })
  }
  pub fn ack(&self, event: &Event, accepted: bool, message: &str) {
    self.message(RelayMessage::Ok {
      event_id: event.id.clone(),
      accepted,
      message: message.to_owned(),
    });
  }
  pub fn eose(&self, id: &str) {
    self.message(RelayMessage::Eose { id: id.to_owned() });
  }
  pub fn emit(&self, id: &str, event: Event) {
    self.message(RelayMessage::Event {
      id: id.to_owned(),
      event,
    });
  }
}

impl TypedRelaySocket for FakeSocket {
  type ParentEvent = Signal;

  fn relay_events(&self) -> BoxStream<RelayEvent<Signal>> {
    Box::pin(
      BroadcastStream::new(self.replies.subscribe())
        .map(Result::unwrap)
        .take_while(|item| {
          futures_util::future::ready(!matches!(item, RelayEvent::Parent(Signal::End)))
        }),
    )
  }

  fn observe_relay(&self) -> Option<BoxStream<RelayEvent<Signal>>> {
    matches!(self.observation, Observation::Passive).then(|| self.relay_events())
  }
  fn observe_while_active(&self) -> Option<BoxStream<RelayEvent<Signal>>> {
    matches!(self.observation, Observation::WhileActive).then(|| self.relay_events())
  }
  fn send_req(
    &self,
    id: String,
    filters: Vec<Filter>,
    _mode: ReqMode,
  ) -> BoxFuture<'static, Result<(), ReqAdmissionError>> {
    let result = self
      .try_send_message(ClientMessage::Req { id, filters })
      .map_err(ReqAdmissionError::Transport);
    Box::pin(std::future::ready(result))
  }
  fn close_req(&self, id: String) -> Result<(), SendError> {
    self.try_send_message(ClientMessage::Close { id })
  }
  fn send_event(&self, event: Event) -> BoxFuture<'static, Result<(), SendError>> {
    Box::pin(std::future::ready(
      self.try_send_message(ClientMessage::Event(event)),
    ))
  }
  fn try_send_message(&self, message: ClientMessage) -> Result<(), SendError> {
    if let Some(error) = self.fail.lock().take() {
      return Err(error);
    }
    self.sent.lock().push_back(message);
    Ok(())
  }
  fn capabilities(&self) -> RelayCapabilities {
    RelayCapabilities::WIRE
  }
  fn shutdown(&self) {
    let _ = self.replies.send(RelayEvent::Parent(Signal::End));
  }
}

pub fn item(n: u64) -> Event {
  Event {
    id: format!("{n:064x}"),
    created_at: n,
    kind: 1,
    pubkey: "fc".repeat(32),
    tags: Vec::new(),
    content: format!("event {n}"),
    sig: String::new(),
  }
}
