use super::MessageError;
use async_trait::async_trait;
use indexmap::IndexMap;
use parking_lot::RwLock;
use serde_json::Value;

#[async_trait]
pub trait NdrStorage: Send + Sync + 'static {
  async fn get(&self, key: &str) -> Result<Option<Value>, MessageError>;
  async fn put(&self, key: &str, value: Value) -> Result<(), MessageError>;
  async fn del(&self, key: &str) -> Result<(), MessageError>;
  async fn list(&self, prefix: &str) -> Result<Vec<String>, MessageError>;
}

#[derive(Default)]
pub struct MemoryNdrStorage(RwLock<IndexMap<String, Value>>);

#[async_trait]
impl NdrStorage for MemoryNdrStorage {
  async fn get(&self, key: &str) -> Result<Option<Value>, MessageError> {
    Ok(self.0.read().get(key).cloned())
  }

  async fn put(&self, key: &str, value: Value) -> Result<(), MessageError> {
    self.0.write().insert(key.into(), value);
    Ok(())
  }

  async fn del(&self, key: &str) -> Result<(), MessageError> {
    self.0.write().shift_remove(key);
    Ok(())
  }

  async fn list(&self, prefix: &str) -> Result<Vec<String>, MessageError> {
    Ok(
      self
        .0
        .read()
        .keys()
        .filter(|key| key.starts_with(prefix))
        .cloned()
        .collect(),
    )
  }
}
