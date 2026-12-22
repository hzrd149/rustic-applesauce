use std::{
  sync::Arc,
  task::{Context, Waker},
};

use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_stream::StreamMap;
use tokio_tungstenite::{
  WebSocketStream,
  tungstenite::{self, Message},
};

use super::{AsyncSqliteEventDatabase, NativeSqliteEventDatabase};
use crate::{
  Event, Filter, StreamError,
  helpers::compile_filters,
  relay::{ClientMessage, RelayMessage, decode_client_message},
  rx::{self, ObservableExt},
  store::{EventStore, EventStoreOptions, StoreError},
  streams::{BoxStream, Capacity},
};

type Live = BoxStream<Result<Event, StreamError>>;

#[derive(Clone)]
pub struct SqliteRelay {
  store: EventStore,
  database: AsyncSqliteEventDatabase,
  capacity: Capacity,
  max_subscriptions: Capacity,
}

pub struct SqliteRelaySession {
  relay: SqliteRelay,
  subscriptions: StreamMap<String, Live>,
}

impl SqliteRelay {
  pub fn new(database: NativeSqliteEventDatabase) -> Result<Self, StoreError> {
    let options = EventStoreOptions::default();
    let max_subscriptions = options.change_capacity;
    Self::with_options(database, options, max_subscriptions)
  }

  pub fn with_options(
    database: NativeSqliteEventDatabase,
    options: EventStoreOptions,
    max_subscriptions: Capacity,
  ) -> Result<Self, StoreError> {
    let capacity = options.change_capacity;
    EventStore::with_database(options, database.clone()).map(|store| Self {
      store,
      database: database.into(),
      capacity,
      max_subscriptions,
    })
  }

  pub fn session(&self) -> SqliteRelaySession {
    SqliteRelaySession {
      relay: self.clone(),
      subscriptions: StreamMap::new(),
    }
  }

  pub async fn serve<S: AsyncRead + AsyncWrite + Unpin>(
    &self,
    mut socket: WebSocketStream<S>,
  ) -> Result<(), tungstenite::Error> {
    let mut session = self.session();
    loop {
      let replies = tokio::select! {
        incoming = socket.next() => match incoming.transpose()? {
          Some(Message::Text(raw)) => session.handle_text(&raw).await,
          Some(Message::Binary(data)) => session.handle_text(&String::from_utf8_lossy(&data)).await,
          Some(Message::Close(_)) => return socket.flush().await,
          Some(_) => continue,
          None => return Ok(()),
        },
        Some(message) = session.next_message() => vec![message],
      };
      for reply in replies {
        // This session only constructs arrays of JSON primitives and wire events.
        let text = reply
          .to_json()
          .expect("SQLite relay replies are serializable");
        socket.send(Message::Text(text.into())).await?;
      }
    }
  }
}

impl SqliteRelaySession {
  pub async fn handle_text(&mut self, raw: &str) -> Vec<RelayMessage> {
    if let Ok(message) = decode_client_message(raw) {
      return self.handle(message).await;
    }
    // On decode failure, keep the verb or event id so clients can correlate the error.
    let response = match serde_json::from_str::<Value>(raw) {
      Err(_) => RelayMessage::Notice("Error processing message".into()),
      Ok(Value::Array(values)) if values.len() >= 2 => match values[0].as_str() {
        Some("EVENT") if values[1].is_object() => RelayMessage::Ok {
          event_id: values[1]["id"].as_str().unwrap_or_default().into(),
          accepted: false,
          message: "error: rejected event".into(),
        },
        Some("REQ") => RelayMessage::Notice("Error processing subscription".into()),
        Some("CLOSE" | "EVENT") | None => RelayMessage::Notice("Invalid message format".into()),
        Some(verb) => unknown(verb),
      },
      _ => RelayMessage::Notice("Invalid message format".into()),
    };
    vec![response]
  }

  pub async fn handle(&mut self, message: ClientMessage) -> Vec<RelayMessage> {
    match message {
      ClientMessage::Req { id, filters } => self.subscribe(id, filters).await,
      ClientMessage::Close { id } => {
        self.subscriptions.remove(&id);
        Vec::new()
      }
      ClientMessage::Event(event) => vec![self.publish(event).await],
      ClientMessage::Count { .. } => vec![unknown("COUNT")],
      ClientMessage::Auth(_) => vec![unknown("AUTH")],
      ClientMessage::NegOpen { .. } => vec![unknown("NEG-OPEN")],
      ClientMessage::NegMsg { .. } => vec![unknown("NEG-MSG")],
      ClientMessage::NegClose { .. } => vec![unknown("NEG-CLOSE")],
      ClientMessage::Custom(values) => vec![unknown(
        values.first().and_then(Value::as_str).unwrap_or_default(),
      )],
    }
  }

  async fn publish(&mut self, event: Event) -> RelayMessage {
    let event_id = event.id.clone();
    let store = self.relay.store.clone();
    let result = self
      .relay
      .database
      .dispatch(move |db| {
        let duplicate = db.has_event(&event.id)?;
        let id = event.id.clone();
        Ok(match store.try_add(event) {
          Ok(Some(saved)) if duplicate || saved.id != id => {
            (true, "duplicate: event already exists")
          }
          Ok(Some(_)) => (true, ""),
          Ok(None) => (false, "error: rejected event"),
          Err(_) => (false, "error: failed to validate event"),
        })
      })
      .await;
    let (accepted, message) = result.unwrap_or((false, "error: failed to process event"));
    RelayMessage::Ok {
      event_id,
      accepted,
      message: message.into(),
    }
  }

  async fn subscribe(&mut self, id: String, filters: Vec<Filter>) -> Vec<RelayMessage> {
    self.subscriptions.remove(&id);
    let search = filters
      .iter()
      .any(|f| f.search.as_ref().is_some_and(|s| !s.is_empty()));
    if !search && self.subscriptions.len() >= self.relay.max_subscriptions.get() {
      return vec![RelayMessage::Closed {
        id,
        message: "restricted: too many subscriptions".into(),
      }];
    }
    let store = self.relay.store.clone();
    let capacity = self.relay.capacity;
    let snapshot = self
      .relay
      .database
      .dispatch(move |db| {
        // The serialized database job spans both the snapshot and live registration.
        // No concurrent publication can slip through while EOSE is being delivered.
        let events = db.get_by_filters(&filters)?;
        let live = if search {
          None
        } else {
          let matches = Arc::new(compile_filters(&filters));
          let source = store
            .inserts()
            .filter(move |event| matches(event))
            .into_cloneable_boxed();
          let mut live = Box::pin(rx::bounded(source, capacity).peekable());
          // rx-rust subscribes on first poll. Peek retains any immediately available item.
          let _ = live
            .as_mut()
            .poll_peek(&mut Context::from_waker(Waker::noop()));
          Some(live as Live)
        };
        Ok((events, live))
      })
      .await;
    let Ok((events, live)) = snapshot else {
      return vec![RelayMessage::Notice("Error processing subscription".into())];
    };
    if let Some(live) = live {
      self.subscriptions.insert(id.clone(), live);
    }
    let mut replies = Vec::with_capacity(events.len() + 1);
    replies.extend(events.into_iter().map(|event| RelayMessage::Event {
      id: id.clone(),
      event,
    }));
    replies.push(RelayMessage::Eose { id });
    replies
  }

  pub async fn next_message(&mut self) -> Option<RelayMessage> {
    let (id, value) = self.subscriptions.next().await?;
    Some(match value {
      Ok(event) => RelayMessage::Event { id, event },
      Err(error) => {
        self.subscriptions.remove(&id);
        RelayMessage::Closed {
          id,
          message: format!("error: {error}"),
        }
      }
    })
  }
}

fn unknown(verb: &str) -> RelayMessage {
  RelayMessage::Notice(format!("Unknown message type: {verb}"))
}
