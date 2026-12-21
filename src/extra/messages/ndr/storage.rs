use super::NdrStorage;
use crate::extra::messages::{MessageError, MessageStorage};
use async_trait::async_trait;
use parking_lot::Mutex;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Weak};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

struct Writer {
  closed: CancellationToken,
  // Closing this channel releases any successor waiting for in-flight writes.
  released: watch::Sender<()>,
}

static WRITERS: LazyLock<Mutex<HashMap<String, Weak<Writer>>>> = LazyLock::new(Mutex::default);

pub(super) struct GuardedStorage {
  storage: Arc<dyn NdrStorage>,
  closed: CancellationToken,
  writer: Mutex<Option<Arc<Writer>>>,
}

impl GuardedStorage {
  pub fn new(storage: Arc<dyn NdrStorage>, closed: CancellationToken) -> Self {
    Self {
      storage,
      closed,
      writer: Mutex::default(),
    }
  }

  pub async fn acquire(&self, name: &str) -> Result<bool, MessageError> {
    if self.writer.lock().is_some() {
      return Ok(true);
    }
    loop {
      let mut previous = {
        let mut writers = WRITERS.lock();
        writers.retain(|_, writer| writer.strong_count() > 0);
        if let Some(writer) = writers.get(name).and_then(Weak::upgrade) {
          if !writer.closed.is_cancelled() {
            return Ok(false);
          }
          writer.released.subscribe()
        } else {
          let mut guard = self.writer.lock();
          self.active()?;
          let writer = Arc::new(Writer {
            closed: self.closed.clone(),
            released: watch::channel(()).0,
          });
          writers.insert(name.into(), Arc::downgrade(&writer));
          *guard = Some(writer);
          return Ok(true);
        }
      };
      let _ = previous.changed().await;
    }
  }

  pub fn release(&self) {
    self.closed.cancel();
    self.writer.lock().take();
  }

  fn active(&self) -> Result<(), MessageError> {
    if self.closed.is_cancelled() {
      Err(MessageError::Disposed)
    } else {
      Ok(())
    }
  }

  fn writing(&self) -> Result<Option<Arc<Writer>>, MessageError> {
    let guard = self.writer.lock().clone();
    self.active()?;
    Ok(guard)
  }
}

#[async_trait]
impl NdrStorage for GuardedStorage {
  async fn get(&self, key: &str) -> Result<Option<Value>, MessageError> {
    self.active()?;
    self.storage.get(key).await
  }
  async fn put(&self, key: &str, value: Value) -> Result<(), MessageError> {
    let _writer = self.writing()?;
    self.storage.put(key, value).await
  }
  async fn del(&self, key: &str) -> Result<(), MessageError> {
    let _writer = self.writing()?;
    self.storage.del(key).await
  }
  async fn list(&self, prefix: &str) -> Result<Vec<String>, MessageError> {
    self.active()?;
    self.storage.list(prefix).await
  }
}

#[async_trait]
impl MessageStorage for GuardedStorage {
  async fn get_item(&self, key: &str) -> Result<Option<String>, MessageError> {
    self
      .get(&format!("app-drafts/{key}"))
      .await?
      .map(serde_json::from_value)
      .transpose()
      .map_err(Into::into)
  }
  async fn set_item(&self, key: &str, value: String) -> Result<(), MessageError> {
    self
      .put(&format!("app-drafts/{key}"), Value::String(value))
      .await
  }
  async fn remove_item(&self, key: &str) -> Result<(), MessageError> {
    self.del(&format!("app-drafts/{key}")).await
  }
}
