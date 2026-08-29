use super::{
  AsyncEventStore, AsyncEventStoreWrite, StoreInsertOutcome, SyncEventStore, SyncEventStoreWrite,
};
use crate::{Event, Filter};
use std::fmt;
use std::sync::Arc;
use std::thread;
use tokio::sync::{mpsc, oneshot};

enum Command<S>
where
  S: SyncEventStore,
{
  Get {
    id: String,
    reply: oneshot::Sender<Result<Option<Arc<Event>>, S::Error>>,
  },
  Query {
    filters: Vec<Filter>,
    reply: oneshot::Sender<Result<Vec<Arc<Event>>, S::Error>>,
  },
  Len {
    reply: oneshot::Sender<Result<usize, S::Error>>,
  },
  Subscribe {
    reply: oneshot::Sender<S::Changes>,
  },
  Insert {
    event: Arc<Event>,
    reply: oneshot::Sender<Result<StoreInsertOutcome, S::Error>>,
  },
  Remove {
    id: String,
    reply: oneshot::Sender<Result<Option<Arc<Event>>, S::Error>>,
  },
}

/// An error returned by a synchronous store adapted to asynchronous access.
#[derive(Debug)]
pub enum AsyncStoreError<E> {
  Store(E),
  Closed,
}

impl<E: fmt::Display> fmt::Display for AsyncStoreError<E> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Store(error) => write!(formatter, "event store error: {error}"),
      Self::Closed => formatter.write_str("event store worker is closed"),
    }
  }
}

impl<E> std::error::Error for AsyncStoreError<E> where E: std::error::Error + 'static {}

/// Adapts any synchronous observable store using one dedicated worker thread.
pub struct AsyncStore<S>
where
  S: SyncEventStore,
{
  commands: mpsc::Sender<Command<S>>,
}

impl<S> Clone for AsyncStore<S>
where
  S: SyncEventStore,
{
  fn clone(&self) -> Self {
    Self {
      commands: self.commands.clone(),
    }
  }
}

impl<S> AsyncStore<S>
where
  S: SyncEventStoreWrite + Send + 'static,
  S::Changes: Send,
  S::Error: Send,
{
  pub fn new(store: S) -> Self {
    Self::with_command_capacity(store, 256)
  }

  pub fn with_command_capacity(mut store: S, command_capacity: usize) -> Self {
    assert!(command_capacity > 0, "command capacity must be non-zero");
    let (commands, mut receiver) = mpsc::channel(command_capacity);
    thread::Builder::new()
      .name("event-store".into())
      .spawn(move || {
        while let Some(command) = receiver.blocking_recv() {
          match command {
            Command::Get { id, reply } => {
              let _ = reply.send(store.get(&id));
            }
            Command::Query { filters, reply } => {
              let _ = reply.send(store.query(&filters));
            }
            Command::Len { reply } => {
              let _ = reply.send(store.len());
            }
            Command::Subscribe { reply } => {
              let _ = reply.send(store.subscribe());
            }
            Command::Insert { event, reply } => {
              let _ = reply.send(store.insert(event));
            }
            Command::Remove { id, reply } => {
              let _ = reply.send(store.remove(&id));
            }
          }
        }
      })
      .expect("failed to spawn event-store worker");
    Self { commands }
  }

  async fn request<T>(
    &self,
    command: impl FnOnce(oneshot::Sender<T>) -> Command<S>,
  ) -> Result<T, AsyncStoreError<S::Error>> {
    let (reply, receiver) = oneshot::channel();
    self
      .commands
      .send(command(reply))
      .await
      .map_err(|_| AsyncStoreError::Closed)?;
    receiver.await.map_err(|_| AsyncStoreError::Closed)
  }
}

impl<S> AsyncEventStore for AsyncStore<S>
where
  S: SyncEventStoreWrite + Send + 'static,
  S::Changes: Send,
  S::Error: Send,
  S::StreamError: Send,
{
  type Error = AsyncStoreError<S::Error>;
  type StreamError = S::StreamError;
  type Changes = S::Changes;

  async fn get(&self, id: &str) -> Result<Option<Arc<Event>>, Self::Error> {
    let id = id.to_owned();
    self
      .request(|reply| Command::Get { id, reply })
      .await?
      .map_err(AsyncStoreError::Store)
  }

  async fn query(&self, filters: &[Filter]) -> Result<Vec<Arc<Event>>, Self::Error> {
    let filters = filters.to_vec();
    self
      .request(|reply| Command::Query { filters, reply })
      .await?
      .map_err(AsyncStoreError::Store)
  }

  async fn len(&self) -> Result<usize, Self::Error> {
    self
      .request(|reply| Command::Len { reply })
      .await?
      .map_err(AsyncStoreError::Store)
  }

  async fn subscribe(&self) -> Result<Self::Changes, Self::Error> {
    self.request(|reply| Command::Subscribe { reply }).await
  }
}

impl<S> AsyncEventStoreWrite for AsyncStore<S>
where
  S: SyncEventStoreWrite + Send + 'static,
  S::Changes: Send,
  S::Error: Send,
  S::StreamError: Send,
{
  async fn insert(&self, event: Arc<Event>) -> Result<StoreInsertOutcome, Self::Error> {
    self
      .request(|reply| Command::Insert { event, reply })
      .await?
      .map_err(AsyncStoreError::Store)
  }

  async fn remove(&self, id: &str) -> Result<Option<Arc<Event>>, Self::Error> {
    let id = id.to_owned();
    self
      .request(|reply| Command::Remove { id, reply })
      .await?
      .map_err(AsyncStoreError::Store)
  }
}

#[cfg(test)]
mod tests {
  use super::AsyncStore;
  use crate::{AsyncEventStore, AsyncEventStoreWrite, Event, EventMemory, StoreChange, SyncStore};
  use futures_util::StreamExt;
  use std::num::NonZeroUsize;
  use std::sync::Arc;

  fn event(id: &str) -> Arc<Event> {
    Arc::new(Event {
      id: id.into(),
      pubkey: "author".into(),
      created_at: 1,
      kind: 1,
      tags: Vec::new(),
      content: String::new(),
      sig: String::new(),
    })
  }

  #[tokio::test]
  async fn completed_insert_is_visible_and_published() {
    let memory = EventMemory::new(NonZeroUsize::new(2).unwrap(), NonZeroUsize::new(1).unwrap());
    let store = AsyncStore::new(SyncStore::new(memory, 8));
    let mut changes = store.subscribe().await.unwrap();

    store.insert(event("stored")).await.unwrap();

    assert_eq!(store.get("stored").await.unwrap().unwrap().id, "stored");
    assert!(matches!(
      changes.next().await,
      Some(Ok(StoreChange::Inserted(event))) if event.id == "stored"
    ));
  }
}
