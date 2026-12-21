use std::{
  collections::{BTreeMap, HashMap, HashSet},
  future::Future,
  marker::PhantomData,
  ops::Deref,
  sync::{Arc, Weak},
};

use async_trait::async_trait;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};
use zeroize::Zeroizing;

use super::{
  StoredProof, Token, WalletError, WalletResult, decode_token_with_keysets, encode_token,
  token_identity,
};

const BAD_COUCH: WalletError = WalletError::Invalid("couch record");
const SAME_COUCH: WalletError = WalletError::Invalid("source and target couch overlap");

#[async_trait]
pub trait RecoveryStorage<Receipt = ()>: Send + Sync {
  async fn get_item(&self, key: &str) -> WalletResult<Option<String>>;
  async fn set_item(&self, key: &str, value: &str) -> WalletResult<Receipt>;
  async fn remove_item(&self, key: &str) -> WalletResult<()>;
  async fn keys(&self) -> WalletResult<Vec<String>>;

  // Durable adapters can additionally hold a cross-process lease until drop.
  async fn acquire(&self, _key: &str) -> WalletResult<Box<dyn Send + Sync>> {
    Ok(Box::new(()))
  }
}

// Some stores acknowledge a write with the saved value or an object key.
// The journal only needs to know whether the write actually succeeded.
struct StorageAdapter<S, R>(S, PhantomData<fn() -> R>);

#[async_trait]
impl<S: RecoveryStorage<R>, R: Send + 'static> RecoveryStorage for StorageAdapter<S, R> {
  async fn get_item(&self, key: &str) -> WalletResult<Option<String>> {
    self.0.get_item(key).await
  }
  async fn set_item(&self, key: &str, value: &str) -> WalletResult<()> {
    self.0.set_item(key, value).await.map(drop)
  }
  async fn remove_item(&self, key: &str) -> WalletResult<()> {
    self.0.remove_item(key).await
  }
  async fn keys(&self) -> WalletResult<Vec<String>> {
    self.0.keys().await
  }
  async fn acquire(&self, key: &str) -> WalletResult<Box<dyn Send + Sync>> {
    self.0.acquire(key).await
  }
}

#[derive(Default)]
pub struct MemoryRecoveryStorage(Mutex<BTreeMap<String, Zeroizing<String>>>);

#[async_trait]
impl RecoveryStorage for MemoryRecoveryStorage {
  async fn get_item(&self, key: &str) -> WalletResult<Option<String>> {
    Ok(self.0.lock().get(key).map(|s| s.to_string()))
  }
  async fn set_item(&self, key: &str, value: &str) -> WalletResult<()> {
    self
      .0
      .lock()
      .insert(key.into(), Zeroizing::new(value.into()));
    Ok(())
  }
  async fn remove_item(&self, key: &str) -> WalletResult<()> {
    self.0.lock().remove(key);
    Ok(())
  }
  async fn keys(&self) -> WalletResult<Vec<String>> {
    Ok(self.0.lock().keys().cloned().collect())
  }
}

struct Scope {
  storage: Arc<dyn RecoveryStorage>,
  locks: Mutex<HashMap<String, Weak<AsyncMutex<()>>>>,
}

#[derive(Clone)]
pub struct RecoveryStore(Arc<Scope>);

impl Deref for RecoveryStore {
  type Target = dyn RecoveryStorage;
  fn deref(&self) -> &Self::Target {
    self.0.storage.as_ref()
  }
}

impl RecoveryStore {
  pub fn new<R: Send + 'static>(storage: impl RecoveryStorage<R> + 'static) -> Self {
    Self(Arc::new(Scope {
      storage: Arc::new(StorageAdapter(storage, PhantomData)),
      locks: Default::default(),
    }))
  }

  pub fn memory() -> Self {
    Self::new(MemoryRecoveryStorage::default())
  }

  fn gate(&self, key: &str) -> Arc<AsyncMutex<()>> {
    let mut locks = self.0.locks.lock();
    locks.retain(|_, lock| lock.strong_count() > 0);
    if let Some(lock) = locks.get(key).and_then(Weak::upgrade) {
      return lock;
    }
    let lock = Arc::new(AsyncMutex::new(()));
    locks.insert(key.into(), Arc::downgrade(&lock));
    lock
  }

  pub(super) fn same_scope(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.0, &other.0)
  }
}

pub async fn with_recovery_lock<T>(
  storage: &RecoveryStore,
  key: &str,
  operation: impl Future<Output = WalletResult<T>>,
) -> WalletResult<T> {
  let _local = storage
    .gate(key)
    .try_lock_owned()
    .map_err(|_| WalletError::Busy)?;
  let _backend = storage.acquire(key).await?;
  operation.await
}

pub async fn save_recovery<S: Serialize>(
  storage: &RecoveryStore,
  key: &str,
  value: &S,
) -> WalletResult<()> {
  let encoded = Zeroizing::new(serde_json::to_string(value).map_err(|_| WalletError::Storage)?);
  storage.set_item(key, &encoded).await
}

#[derive(Serialize, Deserialize)]
pub(super) struct StoredToken {
  pub mint: String,
  #[serde(default = "sat_unit")]
  pub unit: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub memo: Option<String>,
  #[serde(with = "proof_strings")]
  pub proofs: Vec<StoredProof>,
}

// The JS recovery journal stores each proof as its own JSON string. Decode
// once at the storage boundary so malformed proof records cannot be signed.
mod proof_strings {
  use super::StoredProof;
  use serde::{Deserialize, Deserializer, Serialize, Serializer};

  pub fn serialize<S: Serializer>(
    proofs: &[StoredProof],
    serializer: S,
  ) -> Result<S::Ok, S::Error> {
    proofs
      .iter()
      .map(serde_json::to_string)
      .collect::<Result<Vec<_>, _>>()
      .map_err(serde::ser::Error::custom)
      .and_then(|strings| strings.serialize(serializer))
  }

  pub fn deserialize<'de, D: Deserializer<'de>>(
    deserializer: D,
  ) -> Result<Vec<StoredProof>, D::Error> {
    Vec::<String>::deserialize(deserializer).and_then(|strings| {
      strings
        .iter()
        .map(|text| serde_json::from_str(text).map_err(serde::de::Error::custom))
        .collect()
    })
  }
}

fn sat_unit() -> String {
  "sat".into()
}

impl From<&Token> for StoredToken {
  fn from(t: &Token) -> Self {
    Self {
      mint: t.mint.clone(),
      unit: t.unit.clone(),
      memo: t.memo.clone(),
      proofs: t.proofs.clone(),
    }
  }
}

impl From<&StoredToken> for Token {
  fn from(value: &StoredToken) -> Self {
    Self {
      mint: value.mint.clone(),
      unit: value.unit.clone(),
      memo: value.memo.clone(),
      proofs: value.proofs.clone(),
    }
  }
}

#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum Stored {
  Json {
    id: String,
    token: StoredToken,
  },
  Encoded {
    id: String,
    #[serde(rename = "encodedToken")]
    encoded_token: String,
    #[serde(rename = "keysetIds", default)]
    keyset_ids: Vec<String>,
  },
}

impl Stored {
  fn id(&self) -> &str {
    match self {
      Self::Json { id, .. } | Self::Encoded { id, .. } => id,
    }
  }
  fn token(&self) -> WalletResult<Token> {
    match self {
      Self::Json { token, .. } => Ok(token.into()),
      Self::Encoded {
        encoded_token,
        keyset_ids,
        ..
      } => decode_token_with_keysets(encoded_token, keyset_ids),
    }
  }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Format {
  Json,
  Encoded,
  ObjectStore,
}

#[derive(Clone)]
struct Binding {
  storage: RecoveryStore,
  key: String,
  format: Format,
}

impl Binding {
  async fn lock(&self) -> WalletResult<(OwnedMutexGuard<()>, Box<dyn Send + Sync>)> {
    let key = format!("applesauce-couch:{}", self.key);
    let local = self.storage.gate(&key).lock_owned().await;
    let backend = self.storage.acquire(&key).await?;
    Ok((local, backend))
  }

  async fn object_keys(&self) -> WalletResult<Vec<String>> {
    let mut keys = self.storage.keys().await?;
    keys.retain(|key| key.starts_with(&self.key));
    keys.sort();
    Ok(keys)
  }

  fn object_key(&self, id: &str) -> String {
    format!("{}{id}", self.key)
  }

  async fn read(&self) -> WalletResult<Vec<Stored>> {
    if self.format == Format::ObjectStore {
      let mut records = Vec::new();
      for key in self.object_keys().await? {
        let value = self.storage.get_item(&key).await?.ok_or(BAD_COUCH)?;
        let record: Stored = serde_json::from_str(&value).map_err(|_| BAD_COUCH)?;
        if self.object_key(record.id()) != key {
          return Err(BAD_COUCH);
        }
        records.push(record);
      }
      return Ok(records);
    }
    let Some(value) = self.storage.get_item(&self.key).await? else {
      return Ok(Vec::new());
    };
    let records: Vec<Stored> = serde_json::from_str(&value).map_err(|_| BAD_COUCH)?;
    let mut seen = HashSet::new();
    for record in &records {
      if record.id().is_empty()
        || !seen.insert(record.id())
        || matches!(record,Stored::Json{token,..} if token.mint.is_empty())
      {
        return Err(BAD_COUCH);
      }
    }
    Ok(records)
  }

  fn encode(&self, token: &Token) -> WalletResult<Stored> {
    let id = hex::encode(rand::random::<[u8; 16]>());
    let row = if self.format != Format::Json {
      Stored::Encoded {
        id,
        encoded_token: encode_token(token)?,
        keyset_ids: token
          .proofs
          .iter()
          .map(|p| p.id.clone())
          .collect::<indexmap::IndexSet<_>>()
          .into_iter()
          .collect(),
      }
    } else {
      Stored::Json {
        id,
        token: StoredToken::from(token),
      }
    };
    Ok(row)
  }

  async fn append(&self, added: Vec<Stored>) -> WalletResult<()> {
    if self.format == Format::ObjectStore {
      for row in &added {
        save_recovery(&self.storage, &self.object_key(row.id()), row).await?;
      }
      Ok(())
    } else {
      let mut records = self.read().await?;
      records.extend(added);
      save_recovery(&self.storage, &self.key, &records).await
    }
  }

  async fn remove_id(&self, id: &str) -> WalletResult<()> {
    if self.format == Format::ObjectStore {
      return self.storage.remove_item(&self.object_key(id)).await;
    }
    let mut records = self.read().await?;
    records.retain(|row| row.id() != id);
    save_recovery(&self.storage, &self.key, &records).await
  }

  async fn clear(&self) -> WalletResult<()> {
    match self.format {
      Format::Json => save_recovery(&self.storage, &self.key, &Vec::<Stored>::new()).await,
      Format::Encoded => self.storage.remove_item(&self.key).await,
      Format::ObjectStore => {
        for key in self.object_keys().await? {
          self.storage.remove_item(&key).await?;
        }
        Ok(())
      }
    }
  }

  fn into_couch(self) -> Couch {
    Couch {
      key: self.key,
      format: self.format,
      ..Couch::new(self.storage)
    }
  }

  fn overlaps(&self, other: &Self) -> bool {
    self.storage.same_scope(&other.storage) && self.key == other.key
  }
}

// A receipt stays bound to the account that stored the token, even when the
// application switches accounts between the mint response and publication.
pub struct CouchCleanup {
  binding: Binding,
  id: String,
}

impl CouchCleanup {
  pub async fn clear(&self) -> WalletResult<()> {
    let _lease = self.binding.lock().await?;
    self.binding.remove_id(&self.id).await
  }
}

#[derive(Clone)]
pub struct KeyValueCouch {
  storage: Arc<dyn Fn() -> Option<RecoveryStore> + Send + Sync>,
  key: String,
  format: Format,
}

pub type Couch = KeyValueCouch;

impl KeyValueCouch {
  pub fn new(storage: RecoveryStore) -> Self {
    Self::with_storage(move || Some(storage.clone()))
  }
  pub fn with_storage(storage: impl Fn() -> Option<RecoveryStore> + Send + Sync + 'static) -> Self {
    Self {
      storage: Arc::new(storage),
      key: "tokens".into(),
      format: Format::Json,
    }
  }

  fn encoded(storage: RecoveryStore, key: String, format: Format) -> Self {
    Self {
      key,
      format,
      ..Self::new(storage)
    }
  }

  fn binding(&self) -> WalletResult<Binding> {
    Ok(Binding {
      storage: (self.storage)().ok_or(WalletError::Locked)?,
      key: self.key.clone(),
      format: self.format,
    })
  }

  pub(super) fn pinned(&self) -> WalletResult<Self> {
    self.binding().map(Binding::into_couch)
  }

  pub async fn store(&self, token: &Token) -> WalletResult<CouchCleanup> {
    let binding = self.binding()?;
    let _lease = binding.lock().await?;
    if token.mint.is_empty() {
      return Err(BAD_COUCH);
    }
    let row = binding.encode(token)?;
    let id = row.id().to_owned();
    binding.append(vec![row]).await?;
    Ok(CouchCleanup { binding, id })
  }

  pub async fn get_all(&self) -> WalletResult<Vec<Token>> {
    let binding = self.binding()?;
    let _lease = binding.lock().await?;
    let records = binding.read().await?;
    if binding.format != Format::Json {
      Ok(records.iter().filter_map(|row| row.token().ok()).collect())
    } else {
      records.iter().map(Stored::token).collect()
    }
  }

  pub async fn remove(&self, token: &Token) -> WalletResult<()> {
    let binding = self.binding()?;
    let _lease = binding.lock().await?;
    let records = binding.read().await?;
    let encoded = if binding.format == Format::Json {
      None
    } else {
      Some(encode_token(token)?)
    };
    for row in &records {
      let matches = match (row, &encoded) {
        (Stored::Encoded { encoded_token, .. }, Some(encoded)) => encoded_token == encoded,
        _ => token_identity(&row.token()?) == token_identity(token),
      };
      if matches {
        binding.remove_id(row.id()).await?;
        break;
      }
    }
    Ok(())
  }

  pub async fn clear(&self) -> WalletResult<()> {
    let binding = self.binding()?;
    let _lease = binding.lock().await?;
    binding.clear().await
  }

  pub async fn import_legacy(&self, source: &RecoveryStore, key: &str) -> WalletResult<usize> {
    let target = self.binding()?;
    let old = Binding {
      storage: source.clone(),
      key: key.into(),
      format: Format::Json,
    };
    if old.overlaps(&target) {
      return Err(SAME_COUCH);
    }
    // Acquire both scopes without waiting for a competing reverse import.
    // Keep the source until the destination acknowledges the complete set.
    let old_key = format!("applesauce-couch:{key}");
    let target_key = format!("applesauce-couch:{}", target.key);
    with_recovery_lock(source, &old_key, async {
      if source.get_item(key).await?.is_none() {
        return Ok(0);
      }
      let records = old.read().await?;
      with_recovery_lock(&target.storage, &target_key, async {
        let mut seen = target
          .read()
          .await?
          .iter()
          .map(|record| record.token().map(|token| token_identity(&token)))
          .collect::<WalletResult<HashSet<_>>>()?;
        let mut added = Vec::new();
        for row in &records {
          let token = row.token()?;
          if seen.insert(token_identity(&token)) {
            added.push(target.encode(&token)?);
          }
        }
        if !added.is_empty() {
          target.append(added).await?;
        }
        source.remove_item(key).await?;
        Ok(records.len())
      })
      .await
    })
    .await
  }
}

pub struct LocalStorageCouch(KeyValueCouch);
impl LocalStorageCouch {
  pub fn new(storage: RecoveryStore, key: Option<&str>) -> Self {
    Self(KeyValueCouch::encoded(
      storage,
      key.unwrap_or("applesauce:couch:tokens").into(),
      Format::Encoded,
    ))
  }

  // The browser view tolerates corrupt localStorage and skips individual bad
  // tokens. Mutation and migration still use the strict journal reader so
  // this fallback can never overwrite or delete the original recovery data.
  pub async fn get_all(&self) -> WalletResult<Vec<Token>> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Encoded {
      encoded_token: String,
      keyset_ids: Option<Vec<String>>,
    }

    let binding = self.0.binding()?;
    let _lease = binding.lock().await?;
    let Ok(Some(value)) = binding.storage.get_item(&binding.key).await else {
      return Ok(Vec::new());
    };
    let rows: Vec<serde_json::Value> = serde_json::from_str(&value).unwrap_or_default();
    Ok(
      rows
        .into_iter()
        .filter_map(|value| {
          let row: Encoded = serde_json::from_value(value).ok()?;
          decode_token_with_keysets(
            &row.encoded_token,
            row.keyset_ids.as_deref().unwrap_or_default(),
          )
          .ok()
        })
        .collect(),
    )
  }
}
impl Deref for LocalStorageCouch {
  type Target = KeyValueCouch;
  fn deref(&self) -> &Self::Target {
    &self.0
  }
}

pub struct IndexedDbCouch(KeyValueCouch);
impl IndexedDbCouch {
  pub fn with_storage(storage: RecoveryStore) -> Self {
    Self::new(storage, "applesauce-wallet-couch", "tokens")
  }

  pub fn new(storage: RecoveryStore, database: &str, object_store: &str) -> Self {
    Self(KeyValueCouch::encoded(
      storage,
      format!("{}/", serde_json::json!([database, object_store])),
      Format::ObjectStore,
    ))
  }
}
impl Deref for IndexedDbCouch {
  type Target = KeyValueCouch;
  fn deref(&self) -> &Self::Target {
    &self.0
  }
}

pub async fn migrate_couch(source: &Couch, target: &Couch) -> WalletResult<usize> {
  let source = source.binding()?;
  let target = target.binding()?;
  if source.overlaps(&target) {
    return Err(SAME_COUCH);
  }
  let source = source.into_couch();
  let target = target.into_couch();
  let mut seen = target
    .get_all()
    .await?
    .iter()
    .map(token_identity)
    .collect::<HashSet<_>>();
  let tokens = source.get_all().await?;
  for token in &tokens {
    if seen.insert(token_identity(token)) {
      target.store(token).await?;
    }
    source.remove(token).await?;
  }
  Ok(tokens.len())
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::wallet::tests::token;
  use serde_json::json;
  use std::sync::atomic::{AtomicBool, Ordering};

  #[derive(Clone, Copy, PartialEq, Eq)]
  enum Fault {
    Lease,
    Read,
    Enumerate,
    Vanished,
  }

  #[derive(Clone, Default)]
  struct FailingStorage {
    data: Arc<MemoryRecoveryStorage>,
    fail_write: Arc<AtomicBool>,
    fail_cleanup: Arc<AtomicBool>,
    fault: Arc<Mutex<Option<Fault>>>,
  }

  #[async_trait]
  impl RecoveryStorage<String> for FailingStorage {
    async fn get_item(&self, key: &str) -> WalletResult<Option<String>> {
      match *self.fault.lock() {
        Some(Fault::Read) => return Err(WalletError::Storage),
        Some(Fault::Vanished) => return Ok(None),
        _ => {}
      }
      self.data.get_item(key).await
    }
    async fn set_item(&self, key: &str, value: &str) -> WalletResult<String> {
      if self.fail_write.swap(false, Ordering::SeqCst) {
        return Err(WalletError::Storage);
      }
      self.data.set_item(key, value).await?;
      Ok(value.to_owned())
    }
    async fn remove_item(&self, key: &str) -> WalletResult<()> {
      if self.fail_cleanup.swap(false, Ordering::SeqCst) {
        return Err(WalletError::Storage);
      }
      self.data.remove_item(key).await
    }
    async fn keys(&self) -> WalletResult<Vec<String>> {
      if *self.fault.lock() == Some(Fault::Enumerate) {
        return Err(WalletError::Storage);
      }
      self.data.keys().await
    }
    async fn acquire(&self, _: &str) -> WalletResult<Box<dyn Send + Sync>> {
      if *self.fault.lock() == Some(Fault::Lease) {
        return Err(WalletError::Busy);
      }
      Ok(Box::new(()))
    }
  }

  #[tokio::test]
  async fn an_unserializable_recovery_value_never_overwrites_a_valid_record() {
    let storage = RecoveryStore::memory();
    let mut record = BTreeMap::new();
    save_recovery(&storage, "saved", &record).await.unwrap();
    record.insert((1, 2), "not a JSON key");
    assert_eq!(
      save_recovery(&storage, "saved", &record).await,
      Err(WalletError::Storage)
    );
    assert_eq!(
      storage.get_item("saved").await.unwrap().as_deref(),
      Some("{}")
    );
  }

  #[tokio::test]
  async fn invalid_encoded_couch_records_cannot_be_removed_or_migrated_as_valid_tokens() {
    let invalid = RecoveryStore::memory();
    let valid = RecoveryStore::memory();
    let bad = json!([{"id":"foreign","encodedToken":"broken","keysetIds":[]}]).to_string();
    invalid.set_item("tokens", &bad).await.unwrap();
    let corrupt = Couch::new(invalid.clone());
    let target = Couch::new(valid.clone());
    let token = token(2, "valid");
    target.store(&token).await.unwrap();
    assert!(corrupt.remove(&token).await.is_err());
    assert!(target.import_legacy(&invalid, "tokens").await.is_err());
    assert!(corrupt.import_legacy(&valid, "tokens").await.is_err());
    assert_eq!(target.get_all().await.unwrap(), [token]);
    assert_eq!(invalid.get_item("tokens").await.unwrap(), Some(bad));
  }

  #[tokio::test]
  async fn a_busy_storage_lease_or_failed_read_cannot_remove_a_pending_receipt() {
    let adapter = FailingStorage::default();
    let couch = Couch::new(RecoveryStore::new(adapter.clone()));
    let saved = token(1, "saved");
    let receipt = couch.store(&saved).await.unwrap();
    *adapter.fault.lock() = Some(Fault::Lease);
    assert_eq!(couch.store(&saved).await.err(), Some(WalletError::Busy));
    assert_eq!(couch.clear().await, Err(WalletError::Busy));
    for (fault, error) in [
      (Fault::Lease, WalletError::Busy),
      (Fault::Read, WalletError::Storage),
    ] {
      *adapter.fault.lock() = Some(fault);
      assert_eq!(receipt.clear().await, Err(error.clone()));
      assert_eq!(couch.remove(&saved).await, Err(error.clone()));
      assert_eq!(couch.get_all().await, Err(error));
    }
    *adapter.fault.lock() = None;
    assert_eq!(couch.get_all().await.unwrap(), [saved]);
    receipt.clear().await.unwrap();
    assert!(couch.get_all().await.unwrap().is_empty());
  }

  #[tokio::test]
  async fn indexed_storage_reports_missing_records_and_retries_failed_writes_and_deletes() {
    let adapter = FailingStorage::default();
    let storage = RecoveryStore::new(adapter.clone());
    let couch = IndexedDbCouch::with_storage(storage.clone());
    let saved = token(4, "indexed");
    adapter.fail_write.store(true, Ordering::SeqCst);
    assert_eq!(couch.store(&saved).await.err(), Some(WalletError::Storage));
    assert!(storage.keys().await.unwrap().is_empty());
    couch.store(&saved).await.unwrap();
    *adapter.fault.lock() = Some(Fault::Enumerate);
    assert_eq!(couch.get_all().await, Err(WalletError::Storage));
    assert_eq!(couch.clear().await, Err(WalletError::Storage));
    *adapter.fault.lock() = Some(Fault::Read);
    assert_eq!(couch.get_all().await, Err(WalletError::Storage));
    *adapter.fault.lock() = Some(Fault::Vanished);
    assert_eq!(couch.get_all().await, Err(BAD_COUCH));
    *adapter.fault.lock() = None;
    adapter.fail_cleanup.store(true, Ordering::SeqCst);
    assert_eq!(couch.clear().await, Err(WalletError::Storage));
    assert_eq!(couch.get_all().await.unwrap(), [saved]);
    let key = storage.keys().await.unwrap().pop().unwrap();
    storage.set_item(&key, "not json").await.unwrap();
    assert_eq!(couch.get_all().await, Err(BAD_COUCH));
    couch.clear().await.unwrap();
    assert!(storage.keys().await.unwrap().is_empty());
  }

  #[tokio::test]
  async fn couch_accepts_a_storage_adapter_that_returns_the_persisted_value() {
    let adapter = FailingStorage::default();
    assert_eq!(adapter.set_item("marker", "value").await.unwrap(), "value");
    let couch = Couch::new(RecoveryStore::new(adapter.clone()));
    let t = token(1, "proof");
    couch.store(&t).await.unwrap();
    assert_eq!(couch.get_all().await.unwrap(), [t]);
    assert!(adapter.data.get_item("tokens").await.unwrap().is_some());
  }

  #[tokio::test]
  async fn identical_keys_share_a_lease_until_success_failure_or_cancellation() {
    let store = RecoveryStore::memory();
    let held = store.gate("wallet").lock_owned().await;
    assert_eq!(
      with_recovery_lock(&store, "wallet", std::future::ready(Ok(()))).await,
      Err(WalletError::Busy)
    );
    with_recovery_lock(&store, "different", async { Ok(()) })
      .await
      .unwrap();
    drop(held);
    let mut op = Box::pin(with_recovery_lock(
      &store,
      "wallet",
      std::future::pending::<WalletResult<()>>(),
    ));
    assert!(futures_util::poll!(&mut op).is_pending());
    assert!(store.gate("wallet").try_lock_owned().is_err());
    drop(op);
    let result = with_recovery_lock(&store, "wallet", async {
      Err::<(), _>(WalletError::Storage)
    })
    .await;
    assert_eq!(result, Err(WalletError::Storage));
    with_recovery_lock(&store, "wallet", async { Ok(()) })
      .await
      .unwrap();
    let invalid = BTreeMap::from([(vec![1, 2], 3)]);
    assert_eq!(
      save_recovery(&store, "invalid", &invalid).await,
      Err(WalletError::Storage)
    );
  }

  #[tokio::test]
  async fn couch_serializes_shared_writes_and_binds_cleanup_to_the_original_account() {
    let first = RecoveryStore::memory();
    let second = RecoveryStore::memory();
    let account = Arc::new(Mutex::new(Some(first.clone())));
    let current = account.clone();
    let couch = KeyValueCouch::with_storage(move || current.lock().clone());
    let also_first = KeyValueCouch::new(first.clone());
    let a = token(1, "a");
    let b = token(2, "b");
    let (stored1, stored2) = tokio::join!(couch.store(&a), also_first.store(&b));
    let clear = stored1.unwrap();
    stored2.unwrap();
    let saved = couch.get_all().await.unwrap();
    assert_eq!(saved, vec![a.clone(), b.clone()]);
    *account.lock() = Some(second);
    couch.store(&a).await.unwrap();
    clear.clear().await.unwrap();
    clear.clear().await.unwrap();
    assert_eq!(couch.get_all().await.unwrap(), vec![a.clone()]);
    assert_eq!(also_first.get_all().await.unwrap(), vec![b]);
    couch.remove(&a).await.unwrap();
    couch.remove(&a).await.unwrap();
    assert!(couch.get_all().await.unwrap().is_empty());
    *account.lock() = None;
    assert_eq!(couch.get_all().await, Err(WalletError::Locked));
    assert!(couch.remove(&a).await.is_err());
    assert!(couch.store(&a).await.is_err());
    assert!(couch.clear().await.is_err());
    assert!(couch.import_legacy(&first, "legacy").await.is_err());
    assert!(migrate_couch(&couch, &also_first).await.is_err());
    assert!(migrate_couch(&also_first, &couch).await.is_err());
    assert!(also_first.store(&Token::new("", vec![])).await.is_err());
  }

  #[tokio::test]
  async fn blocked_couch_writes_never_block_a_separate_scope_or_deadlock_a_reverse_import() {
    let source = RecoveryStore::memory();
    let target = RecoveryStore::memory();
    let a = Couch::new(source.clone());
    let b = Couch::new(target.clone());
    a.store(&token(1, "a")).await.unwrap();
    let hold = source.gate("applesauce-couch:tokens").lock_owned().await;
    let more = token(1, "additional");
    let mut blocked = Box::pin(a.store(&more));
    assert!(futures_util::poll!(&mut blocked).is_pending());
    b.store(&token(2, "b")).await.unwrap();
    assert_eq!(b.get_all().await.unwrap(), [token(2, "b")]);
    assert_eq!(
      a.import_legacy(&target, "tokens").await,
      Err(WalletError::Busy)
    );
    assert_eq!(b.get_all().await.unwrap().len(), 1);
    drop(hold);
    blocked.await.unwrap();
    assert_eq!(a.import_legacy(&target, "tokens").await, Ok(1));
    assert_eq!(a.get_all().await.unwrap().len(), 3);
  }

  #[tokio::test]
  async fn failure_preserves_previous_data_and_does_not_poison_future_writes() {
    let backend = FailingStorage::default();
    let storage = RecoveryStore::new(backend.clone());
    let couch = Couch::new(storage.clone());
    let a = token(1, "a");
    couch.store(&a).await.unwrap();
    assert_eq!(storage.keys().await.unwrap(), vec!["tokens"]);
    couch.remove(&token(4, "not stored")).await.unwrap();
    backend.fail_write.store(true, Ordering::SeqCst);
    assert_eq!(couch.remove(&a).await, Err(WalletError::Storage));
    assert_eq!(couch.get_all().await.unwrap(), vec![a.clone()]);
    couch.clear().await.unwrap();
    assert!(couch.get_all().await.unwrap().is_empty());
    for corrupt in [
      "{}",
      r#"[{"id":"","token":{"mint":"m","proofs":[]}}]"#,
      r#"[{"id":"a","token":{"mint":"","proofs":[]}}]"#,
    ] {
      storage.set_item("tokens", corrupt).await.unwrap();
      assert!(couch.store(&a).await.is_err());
      assert_eq!(
        storage.get_item("tokens").await.unwrap().as_deref(),
        Some(corrupt)
      );
    }
    let record = json!([{"id":"a","token":{"mint":"m","proofs":["invalid proof"]}}]);
    save_recovery(&storage, "tokens", &record).await.unwrap();
    assert_eq!(couch.get_all().await, Err(BAD_COUCH));
    assert_eq!(couch.remove(&a).await, Err(BAD_COUCH));
    assert_eq!(
      Couch::new(RecoveryStore::memory())
        .import_legacy(&storage, "tokens")
        .await,
      Err(BAD_COUCH)
    );
    assert!(
      LocalStorageCouch::new(storage, None)
        .store(&Token::new(
          "mint",
          vec![StoredProof {
            id: "legacy".into(),
            amount: 1,
            c: "01".into(),
            secret: "x".into(),
            extra: Default::default()
          }]
        ))
        .await
        .is_err()
    );
  }

  #[tokio::test]
  async fn migration_preserves_its_source_when_reads_or_destination_writes_fail() {
    let from = FailingStorage::default();
    let to = FailingStorage::default();
    let old = RecoveryStore::new(from.clone());
    let new = RecoveryStore::new(to.clone());
    let source = Couch::new(old.clone());
    let target = Couch::new(new.clone());
    let saved = token(2, "migration");
    source.store(&saved).await.unwrap();
    for backend in [&from, &to] {
      *backend.fault.lock() = Some(Fault::Read);
      assert_eq!(
        migrate_couch(&source, &target).await,
        Err(WalletError::Storage)
      );
      assert_eq!(
        target.import_legacy(&old, "tokens").await,
        Err(WalletError::Storage)
      );
      *backend.fault.lock() = None;
    }
    to.fail_write.store(true, Ordering::SeqCst);
    assert_eq!(
      migrate_couch(&source, &target).await,
      Err(WalletError::Storage)
    );
    to.fail_write.store(true, Ordering::SeqCst);
    assert_eq!(
      target.import_legacy(&old, "tokens").await,
      Err(WalletError::Storage)
    );
    assert_eq!(
      source.get_all().await.unwrap(),
      std::slice::from_ref(&saved)
    );
    assert!(target.get_all().await.unwrap().is_empty());

    let broken = json!([{"id":"a","token":{"mint":"m","proofs":["invalid proof"]}}]);
    save_recovery(&new, "tokens", &broken).await.unwrap();
    assert_eq!(target.import_legacy(&old, "tokens").await, Err(BAD_COUCH));
    assert_eq!(source.get_all().await.unwrap(), [saved]);
    old.set_item("tokens", "not json").await.unwrap();
    assert_eq!(target.import_legacy(&old, "tokens").await, Err(BAD_COUCH));
    assert_eq!(
      old.get_item("tokens").await.unwrap().as_deref(),
      Some("not json")
    );
  }

  #[tokio::test]
  async fn an_unencodable_legacy_proof_stays_in_the_original_couch() {
    let old = RecoveryStore::memory();
    let source = Couch::new(old.clone());
    let target = LocalStorageCouch::new(RecoveryStore::memory(), None);
    let mut invalid = token(2, "legacy");
    invalid.proofs[0].id = "legacy".into();
    source.store(&invalid).await.unwrap();
    assert!(target.import_legacy(&old, "tokens").await.is_err());
    assert!(target.remove(&invalid).await.is_err());
    assert_eq!(source.get_all().await.unwrap(), [invalid]);
    assert!(target.get_all().await.unwrap().is_empty());
  }

  #[tokio::test]
  async fn migration_is_copy_before_delete_and_retryable_after_either_cleanup_fails() {
    let backend = FailingStorage::default();
    let storage = RecoveryStore::new(backend.clone());
    let source = Couch::new(storage.clone());
    let target = Couch::new(RecoveryStore::memory());
    let a = token(5, "a");
    let b = token(2, "b");
    source.store(&a).await.unwrap();
    target.store(&b).await.unwrap();
    assert_eq!(migrate_couch(&source, &source).await, Err(SAME_COUCH));
    assert_eq!(
      source.import_legacy(&storage, "tokens").await,
      Err(SAME_COUCH)
    );
    backend.fail_write.store(true, Ordering::SeqCst);
    assert_eq!(
      migrate_couch(&source, &target).await,
      Err(WalletError::Storage)
    );
    assert_eq!(source.get_all().await.unwrap(), vec![a.clone()]);
    assert_eq!(target.get_all().await.unwrap(), vec![b.clone(), a.clone()]);
    assert_eq!(migrate_couch(&source, &target).await, Ok(1));
    assert!(source.get_all().await.unwrap().is_empty());
    let c = token(3, "c");
    source.store(&c).await.unwrap();
    backend.fail_cleanup.store(true, Ordering::SeqCst);
    assert_eq!(
      target.import_legacy(&storage, "tokens").await,
      Err(WalletError::Storage)
    );
    assert_eq!(target.import_legacy(&storage, "tokens").await, Ok(1));
    assert_eq!(target.import_legacy(&storage, "tokens").await, Ok(0));
    assert_eq!(target.get_all().await.unwrap(), vec![b, a, c]);
    assert!(storage.keys().await.unwrap().is_empty());
  }

  #[tokio::test]
  async fn indexed_objects_are_independent_records_scoped_to_the_database_and_store() {
    let storage = RecoveryStore::memory();
    let default = IndexedDbCouch::with_storage(storage.clone());
    let alternate = IndexedDbCouch::new(storage.clone(), "applesauce-wallet-couch", "other");
    let mut t = token(1, "a");
    t.proofs.push(token(2, "b").proofs.remove(0));
    let receipt = default.store(&t).await.unwrap();
    default.store(&t).await.unwrap();
    alternate.store(&t).await.unwrap();
    let keys = default.binding().unwrap().object_keys().await.unwrap();
    assert_eq!(keys.len(), 2);
    assert_eq!(storage.keys().await.unwrap().len(), 3);
    for key in &keys {
      let raw = storage.get_item(key).await.unwrap().unwrap();
      let row: serde_json::Value = serde_json::from_str(&raw).unwrap();
      assert_eq!(row["keysetIds"], json!([t.proofs[0].id]));
      assert_eq!(row["encodedToken"], encode_token(&t).unwrap());
      assert!(key.ends_with(row["id"].as_str().unwrap()));
    }
    receipt.clear().await.unwrap();
    receipt.clear().await.unwrap();
    assert_eq!(default.get_all().await.unwrap(), [t.clone()]);
    default.clear().await.unwrap();
    assert_eq!(alternate.get_all().await.unwrap(), [t]);
    storage
      .set_item(&keys[0], r#"{"id":"other","encodedToken":"bad"}"#)
      .await
      .unwrap();
    assert_eq!(default.get_all().await, Err(BAD_COUCH));
    default.clear().await.unwrap();
    assert_eq!(storage.keys().await.unwrap().len(), 1);
  }

  #[tokio::test]
  async fn local_storage_reads_salvage_valid_tokens_without_overwriting_bad_journals() {
    let backend = FailingStorage::default();
    let storage = RecoveryStore::new(backend.clone());
    let couch = LocalStorageCouch::new(storage.clone(), Some("local"));
    let t = token(1, "restore");
    let locked = LocalStorageCouch(KeyValueCouch::with_storage(|| None));
    assert_eq!(locked.get_all().await, Err(WalletError::Locked));
    *backend.fault.lock() = Some(Fault::Lease);
    assert_eq!(couch.get_all().await, Err(WalletError::Busy));
    *backend.fault.lock() = Some(Fault::Read);
    assert!(couch.get_all().await.unwrap().is_empty());
    *backend.fault.lock() = None;
    storage.set_item("local", "{").await.unwrap();
    assert!(couch.get_all().await.unwrap().is_empty());
    assert_eq!(KeyValueCouch::get_all(&couch).await, Err(BAD_COUCH));
    assert_eq!(couch.remove(&t).await, Err(BAD_COUCH));
    assert!(couch.store(&t).await.is_err());
    assert_eq!(
      storage.get_item("local").await.unwrap().as_deref(),
      Some("{")
    );
    let rows =
      json!([null, {"encodedToken": "invalid"}, {"encodedToken": encode_token(&t).unwrap()}]);
    save_recovery(&storage, "local", &rows).await.unwrap();
    assert_eq!(couch.get_all().await.unwrap(), vec![t]);
    assert_eq!(
      storage.get_item("local").await.unwrap(),
      Some(rows.to_string())
    );
  }

  #[tokio::test]
  async fn encoded_storage_preserves_long_keyset_ids_and_skips_unreadable_tokens() {
    let storage = RecoveryStore::memory();
    let local = LocalStorageCouch::new(storage.clone(), None);
    let db = IndexedDbCouch::new(storage.clone(), "db", "tokens");
    let mut t = token(1, "a");
    t.proofs[0].id = format!("01{}", "ab".repeat(32));
    let first = local.store(&t).await.unwrap();
    local.store(&t).await.unwrap();
    first.clear().await.unwrap();
    assert_eq!(
      LocalStorageCouch::new(storage.clone(), None)
        .get_all()
        .await
        .unwrap(),
      vec![t.clone()]
    );
    assert_eq!(migrate_couch(&local, &db).await, Ok(1));
    assert_eq!(db.get_all().await.unwrap(), vec![t.clone()]);
    db.remove(&t).await.unwrap();
    assert!(db.get_all().await.unwrap().is_empty());
    db.store(&t).await.unwrap();
    db.clear().await.unwrap();
    assert!(db.get_all().await.unwrap().is_empty());
    local.store(&t).await.unwrap();
    local.clear().await.unwrap();
    assert!(local.get_all().await.unwrap().is_empty());
    storage
      .set_item("legacy", r#"[{"id":"a","encodedToken":"invalid"}]"#)
      .await
      .unwrap();
    assert!(
      LocalStorageCouch::new(storage, Some("legacy"))
        .get_all()
        .await
        .unwrap()
        .is_empty()
    );
  }
}
