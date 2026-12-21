use std::{
  fmt,
  future::Future,
  marker::PhantomData,
  sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
  },
};

use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use futures_util::future::BoxFuture;
use parking_lot::RwLock;
use rand::{RngCore, rngs::OsRng};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use tokio::sync::{Mutex, Semaphore, watch};
use zeroize::Zeroizing;

use crate::{
  Event,
  rx::{BehaviorSubject, ObservableExt, Observer, Rx},
  signers::{PasswordSigner, SignerError, verify_event},
};

pub use crate::factory::EventTemplate;
pub use crate::signers::SignerError::Mismatch as SignerMismatchError;
pub use crate::signers::{Signer, SignerExt};

mod families;
mod manager;
mod proxy;

pub use families::*;
pub use manager::*;
pub use proxy::{ProxyCipher, ProxySigner};

#[cfg(test)]
mod tests;

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum AccountError {
  #[error("account type must have a name")]
  MissingType,
  #[error("account type is already registered")]
  DuplicateType,
  #[error("account type is not registered")]
  UnknownType,
  #[error("account not found")]
  NotFound,
  #[error("account cannot be saved")]
  NotSerializable,
  #[error("invalid serialized account")]
  InvalidData,
  #[error(transparent)]
  Signer(#[from] SignerError),
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SerializedAccount {
  #[serde(default)]
  pub id: String,
  #[serde(rename = "type")]
  pub account_type: String,
  pub pubkey: String,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub signer: Option<Value>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub metadata: Option<Value>,
}

// Neither signer data nor arbitrary application metadata belongs in diagnostic output.
impl fmt::Debug for SerializedAccount {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("SerializedAccount")
      .field("id", &self.id)
      .field("account_type", &self.account_type)
      .field("pubkey", &self.pubkey)
      .finish_non_exhaustive()
  }
}

#[async_trait]
pub trait DecryptionCache: Send + Sync {
  async fn get_content(&self, event: &Event) -> Result<String, SignerError>;
  async fn set_content(&self, event: &Event, content: &str) -> Result<(), SignerError>;
}

pub type PasswordPrompt =
  Arc<dyn Fn(BaseAccount) -> BoxFuture<'static, Result<String, SignerError>> + Send + Sync>;

pub const ACCOUNT_QUEUE_CAPACITY: usize = 64;

struct Shared {
  pubkey: String,
  kind: String,
  name: RwLock<Option<String>>,
  plaintext_key: bool,
  save: Box<dyn Fn() -> Result<Option<Value>, AccountError> + Send + Sync>,
  metadata: BehaviorSubject<Option<Value>>,
  password: Option<PasswordSigner>,
  prompt: RwLock<Option<PasswordPrompt>>,
  disable_queue: AtomicBool,
  admission: Semaphore,
  serial: Mutex<()>,
  abort: RwLock<watch::Sender<SignerError>>,
}

// Clones and the type-erased handle used by the manager share one queue and metadata stream.
pub struct Account<S: ?Sized = dyn Signer, K = ()> {
  id: Arc<str>,
  shared: Arc<Shared>,
  signer: Arc<S>,
  family: PhantomData<K>,
}

pub type BaseAccount = Account<dyn Signer>;
pub type IAccount = BaseAccount;

impl<S: ?Sized, K, T: ?Sized, L> PartialEq<Account<T, L>> for Account<S, K> {
  fn eq(&self, other: &Account<T, L>) -> bool {
    self.id == other.id && Arc::ptr_eq(&self.shared, &other.shared)
  }
}

impl<S: ?Sized, K> Eq for Account<S, K> {}

impl<S: ?Sized, K> Clone for Account<S, K> {
  fn clone(&self) -> Self {
    Self {
      id: self.id.clone(),
      shared: self.shared.clone(),
      signer: self.signer.clone(),
      family: PhantomData,
    }
  }
}

impl<S: ?Sized, K> fmt::Debug for Account<S, K> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Account")
      .field("id", &self.id)
      .field("account_type", &self.shared.kind)
      .field("pubkey", &self.shared.pubkey)
      .finish_non_exhaustive()
  }
}

impl<S: ?Sized, K> AsRef<str> for Account<S, K> {
  fn as_ref(&self) -> &str {
    self.id()
  }
}

impl<S: Signer + 'static, K> From<Account<S, K>> for BaseAccount {
  fn from(account: Account<S, K>) -> Self {
    Self {
      id: account.id,
      shared: account.shared,
      signer: account.signer,
      family: PhantomData,
    }
  }
}

impl<S: ?Sized, K> From<&Account<S, K>> for BaseAccount
where
  Account<S, K>: Into<BaseAccount>,
{
  fn from(account: &Account<S, K>) -> Self {
    account.clone().into()
  }
}

impl BaseAccount {
  pub fn new(pubkey: impl Into<String>, signer: Arc<dyn Signer>) -> Self {
    Self::custom(pubkey, signer, "", false, || {
      Err(AccountError::NotSerializable)
    })
  }

  pub fn custom(
    pubkey: impl Into<String>,
    signer: Arc<dyn Signer>,
    kind: impl Into<String>,
    plaintext_key: bool,
    save: impl Fn() -> Result<Option<Value>, AccountError> + Send + Sync + 'static,
  ) -> Self {
    Self::bind(
      pubkey.into(),
      signer,
      kind.into(),
      plaintext_key,
      None,
      save,
    )
  }
}

impl<S: ?Sized, K> Account<S, K> {
  fn bind(
    pubkey: String,
    signer: Arc<S>,
    kind: String,
    plaintext_key: bool,
    password: Option<PasswordSigner>,
    save: impl Fn() -> Result<Option<Value>, AccountError> + Send + Sync + 'static,
  ) -> Self {
    let mut random = [0; 6];
    OsRng.fill_bytes(&mut random);
    Self {
      id: URL_SAFE_NO_PAD.encode(random).into(),
      signer,
      family: PhantomData,
      shared: Arc::new(Shared {
        pubkey,
        kind,
        name: RwLock::new(None),
        plaintext_key,
        save: Box::new(save),
        metadata: BehaviorSubject::shared(None),
        password,
        prompt: RwLock::new(None),
        disable_queue: AtomicBool::new(false),
        admission: Semaphore::new(ACCOUNT_QUEUE_CAPACITY),
        serial: Mutex::new(()),
        abort: RwLock::new(watch::Sender::new(SignerError::Aborted)),
      }),
    }
  }

  pub fn id(&self) -> &str {
    &self.id
  }

  pub fn with_id(mut self, id: impl Into<Arc<str>>) -> Self {
    self.id = id.into();
    self
  }

  pub fn pubkey(&self) -> &str {
    &self.shared.pubkey
  }

  pub fn signer(&self) -> &Arc<S> {
    &self.signer
  }

  pub fn account_type(&self) -> &str {
    &self.shared.kind
  }

  pub fn name(&self) -> Option<String> {
    self.shared.name.read().clone()
  }

  pub fn set_name(&self, name: Option<String>) {
    *self.shared.name.write() = name;
  }

  pub fn plaintext_key(&self) -> bool {
    self.shared.plaintext_key
  }

  pub fn metadata(&self) -> Option<Value> {
    self.shared.metadata.value()
  }

  pub fn metadata_as<T: DeserializeOwned>(&self) -> Result<Option<T>, AccountError> {
    self
      .metadata()
      .map(serde_json::from_value)
      .transpose()
      .or(Err(AccountError::InvalidData))
  }

  pub fn metadata_stream(&self) -> Rx<Option<Value>> {
    self.shared.metadata.clone().into_cloneable_boxed()
  }

  pub fn set_metadata(&self, value: Option<Value>) {
    let _ = self.shared.metadata.clone().on_next(value);
  }

  pub fn set_typed_metadata<T: Serialize>(&self, value: &T) -> Result<(), AccountError> {
    self.set_metadata(Some(
      serde_json::to_value(value).or(Err(AccountError::InvalidData))?,
    ));
    Ok(())
  }

  pub fn set_disable_queue(&self, disabled: bool) {
    self.shared.disable_queue.store(disabled, Ordering::Release);
  }

  pub fn disable_queue(&self) -> bool {
    self.shared.disable_queue.load(Ordering::Acquire)
  }

  pub fn queue_length(&self) -> usize {
    ACCOUNT_QUEUE_CAPACITY - self.shared.admission.available_permits()
  }

  pub fn abort_queue(&self) {
    self.abort_queue_with(SignerError::Aborted);
  }

  pub fn abort_queue_with(&self, reason: SignerError) {
    // A second abort must not overwrite the reason still owed to an unpolled
    // waiter. New operations subscribe to a fresh generation.
    let previous = std::mem::replace(
      &mut *self.shared.abort.write(),
      watch::Sender::new(SignerError::Aborted),
    );
    previous.send_replace(reason);
  }

  pub fn to_json(&self) -> Result<SerializedAccount, AccountError> {
    Ok(SerializedAccount {
      id: self.id.to_string(),
      account_type: self.account_type().to_owned(),
      pubkey: self.pubkey().to_owned(),
      signer: (self.shared.save)()?,
      metadata: self.metadata(),
    })
  }

  pub fn load_common_fields(mut self, data: &SerializedAccount) -> Result<Self, AccountError> {
    if data.account_type != self.account_type() || data.pubkey != self.pubkey() {
      return Err(AccountError::InvalidData);
    }
    if !data.id.is_empty() {
      self.id = Arc::from(data.id.as_str());
    }
    self.set_metadata(data.metadata.clone());
    Ok(self)
  }

  pub fn set_password_prompt(&self, prompt: Option<PasswordPrompt>) {
    let previous = std::mem::replace(&mut *self.shared.prompt.write(), prompt);
    drop(previous);
  }
}

impl<S: ?Sized, K> Account<S, K>
where
  Self: Into<BaseAccount>,
{
  async fn prompt_for_password(&self, signer: &PasswordSigner) -> Result<(), SignerError> {
    let prompt = self
      .shared
      .prompt
      .read()
      .clone()
      .ok_or(SignerError::Locked)?;
    let password = Zeroizing::new(prompt(self.clone().into()).await?);
    signer.unlock(&password).await
  }

  async fn operation<T>(
    &self,
    operation: impl Future<Output = Result<T, SignerError>>,
  ) -> Result<T, SignerError> {
    // All pending work stays in caller-owned futures. Aborting signals only the
    // waiters in this generation and leaves the operation holding the lock alone.
    let _turn = if self.disable_queue() {
      None
    } else {
      let mut aborted = self.shared.abort.read().subscribe();
      let permit = self
        .shared
        .admission
        .try_acquire()
        .map_err(|_| SignerError::QueueFull)?;
      let guard = tokio::select! {
        biased;
        _ = aborted.changed() => return Err(*aborted.borrow()),
        guard = self.shared.serial.lock() => guard,
      };
      Some((guard, permit))
    };
    if let Some(password) = &self.shared.password
      && !password.unlocked()
    {
      self.prompt_for_password(password).await?;
    }
    operation.await
  }
}

#[async_trait]
impl<S: Signer + ?Sized, K: Send + Sync> Signer for Account<S, K>
where
  Self: Into<BaseAccount>,
{
  fn get_known_public_key(&self) -> Option<String> {
    Some(self.pubkey().to_owned())
  }

  fn supports_nip04(&self) -> bool {
    self.signer.supports_nip04()
  }

  fn supports_nip44(&self) -> bool {
    self.signer.supports_nip44()
  }

  async fn get_public_key(&self) -> Result<String, SignerError> {
    let key = self.operation(self.signer.get_public_key()).await?;
    if key != self.pubkey() {
      return Err(SignerMismatchError);
    }
    Ok(key)
  }

  async fn sign_event(&self, template: EventTemplate) -> Result<Event, SignerError> {
    let event = self
      .operation(self.signer.sign_event(template.clone()))
      .await?;
    if event.pubkey != self.pubkey()
      || event.created_at != template.created_at
      || event.kind != template.kind
      || event.content != template.content
      || event.tags != template.tags
      || !verify_event(&event)
    {
      return Err(SignerMismatchError);
    }
    Ok(event)
  }

  async fn nip04_encrypt(&self, key: &str, plaintext: &str) -> Result<String, SignerError> {
    self
      .operation(self.signer.nip04_encrypt(key, plaintext))
      .await
  }

  async fn nip04_decrypt(&self, key: &str, ciphertext: &str) -> Result<String, SignerError> {
    self
      .operation(self.signer.nip04_decrypt(key, ciphertext))
      .await
  }

  async fn nip44_encrypt(&self, key: &str, plaintext: &str) -> Result<String, SignerError> {
    self
      .operation(self.signer.nip44_encrypt(key, plaintext))
      .await
  }

  async fn nip44_decrypt(&self, key: &str, ciphertext: &str) -> Result<String, SignerError> {
    self
      .operation(self.signer.nip44_decrypt(key, ciphertext))
      .await
  }
}
