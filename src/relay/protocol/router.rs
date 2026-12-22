use super::{
  Relay, RelayClientError, RelayClientFailure, RelayMessage, RelayObservable, TypedRelaySocket,
  client::next_message,
};
use crate::rx::{self, KeyedRouter};
use async_stream::stream;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SocketRouteKind {
  Subscription,
  Ok,
}

impl SocketRouteKind {
  fn key(self, id: &str) -> String {
    match self {
      Self::Subscription => format!("sub:{id}"),
      Self::Ok => format!("ok:{id}"),
    }
  }
}

#[derive(Clone)]
pub struct SocketRouter<P>(KeyedRouter<RelayMessage, RelayClientFailure<P>>);

impl<P: Clone + Send + 'static> SocketRouter<P> {
  pub fn new(source: RelayObservable<RelayMessage, P>) -> Self {
    Self(KeyedRouter::new(source, |message| match message {
      RelayMessage::Count { id, .. }
      | RelayMessage::Closed { id, .. }
      | RelayMessage::Eose { id }
      | RelayMessage::Event { id, .. } => SocketRouteKind::Subscription.key(id),
      RelayMessage::Ok { event_id, .. } => SocketRouteKind::Ok.key(event_id),
      _ => String::new(),
    }))
  }

  pub fn route(&self, kind: SocketRouteKind, id: &str) -> RelayObservable<RelayMessage, P> {
    self.0.route(kind.key(id))
  }
}

impl<S: TypedRelaySocket> Relay<S> {
  pub fn socket_router(&self) -> SocketRouter<S::ParentEvent> {
    let owner = self.clone();
    SocketRouter::new(rx::try_cold(move || {
      let relay = owner.clone();
      // KeyedRouter attaches once when its first route opens. Register the
      // socket listener here, before returning control to a caller sending
      // the initial frame.
      let mut events = relay.observed_events();
      stream! {
        loop {
          match next_message(&mut events, "").await {
            Ok(message) => yield Ok(message),
            Err(RelayClientError::ReplyViewExhausted) => return,
            Err(error) if relay.clean_completion(&error) => return,
            Err(error) => {
              yield Err(error.at(relay.url()));
              return;
            }
          }
        }
      }
    }))
  }
}
