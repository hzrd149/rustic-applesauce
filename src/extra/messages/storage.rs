use super::MessageError;
use async_trait::async_trait;
use parking_lot::Mutex;
use std::collections::BTreeMap;

#[async_trait]
pub trait MessageStorage<T = String>: Send + Sync + 'static {
  async fn get_item(&self, key: &str) -> Result<Option<T>, MessageError>;
  async fn set_item(&self, key: &str, value: T) -> Result<(), MessageError>;
  async fn remove_item(&self, key: &str) -> Result<(), MessageError>;
}

pub type MessageFileStorage = dyn MessageStorage<Vec<u8>>;

#[derive(Default)]
pub struct MemoryMessageStorage<T = String>(Mutex<BTreeMap<String, T>>);

#[async_trait]
impl<T: Clone + Send + 'static> MessageStorage<T> for MemoryMessageStorage<T> {
  async fn get_item(&self, key: &str) -> Result<Option<T>, MessageError> {
    Ok(self.0.lock().get(key).cloned())
  }

  async fn set_item(&self, key: &str, value: T) -> Result<(), MessageError> {
    self.0.lock().insert(key.to_owned(), value);
    Ok(())
  }

  async fn remove_item(&self, key: &str) -> Result<(), MessageError> {
    self.0.lock().remove(key);
    Ok(())
  }
}
