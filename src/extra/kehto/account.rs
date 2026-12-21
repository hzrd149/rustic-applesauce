use super::*;
use crate::helpers::{
  EncryptionMethod, encryption_method, get_inboxes, get_outboxes, is_nip04_encrypted, unix_now,
};
use async_trait::async_trait;
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap};
use std::sync::Weak;
use tokio::sync::OnceCell;
use zeroize::Zeroizing;

#[derive(Clone)]
pub struct KehtoAccount {
  pub signer: Arc<dyn Signer>,
  pub pubkey: String,
}

impl PartialEq for KehtoAccount {
  fn eq(&self, other: &Self) -> bool {
    self.pubkey == other.pubkey && Arc::ptr_eq(&self.signer, &other.signer)
  }
}

#[derive(Clone)]
struct Identity(Arc<dyn Signer>);
impl PartialEq for Identity {
  fn eq(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.0, &other.0)
  }
}

pub fn create_kehto_account(source: Rx<Option<Arc<dyn Signer>>>) -> Rx<Option<KehtoAccount>> {
  let mut seen = false;
  let accounts = source
    .map(|signer| signer.map(Identity))
    .distinct_until_changed()
    .switch_map(move |signer| {
      let clear = std::mem::replace(&mut seen, true);
      let Some(Identity(signer)) = signer else {
        return configured(None);
      };
      // Invalidate the previous signer synchronously, before waiting for a key.
      rx::cold(move || {
        let signer = signer.clone();
        futures_util::stream::once(async move {
          let pubkey = signer.get_public_key().await.ok()?;
          Some(KehtoAccount { signer, pubkey })
        })
      })
      .start_with(clear.then_some(None))
      .into_cloneable_boxed()
    })
    .into_cloneable_boxed();
  rx::share_replay(accounts, 1, true)
}

pub fn kehto_account(context: &KehtoContext) -> Rx<Option<KehtoAccount>> {
  context.account.clone()
}

#[derive(Clone, Default)]
pub struct NappletSigningOptions {
  pub window_id: Option<String>,
  pub approve: Option<KehtoApproval>,
  pub minimum_timestamp: u64,
}

pub async fn sign_for_napplet(
  signer: Option<&dyn Signer>,
  mut template: EventTemplate,
  options: &NappletSigningOptions,
) -> KehtoResult<Event> {
  let signer = signer.ok_or(KehtoError::NoSigner)?;
  let approve = options.approve.as_ref().ok_or(KehtoError::NoApproval)?;
  if !approve(KehtoSignRequest {
    window_id: options.window_id.clone(),
    template: template.clone(),
  })
  .await
  {
    return Err(KehtoError::Denied);
  }
  template.created_at = unix_now().max(options.minimum_timestamp);
  Ok(signer.sign_event(template).await?)
}

#[derive(Clone)]
pub struct ApprovingSigner {
  signer: Arc<dyn Signer>,
  options: NappletSigningOptions,
}

pub fn create_approving_signer(
  signer: Option<Arc<dyn Signer>>,
  options: NappletSigningOptions,
) -> Option<ApprovingSigner> {
  signer.map(|signer| ApprovingSigner { signer, options })
}

#[async_trait]
impl Signer for ApprovingSigner {
  fn get_known_public_key(&self) -> Option<String> {
    self.signer.get_known_public_key()
  }
  fn supports_nip04(&self) -> bool {
    self.signer.supports_nip04()
  }
  fn supports_nip44(&self) -> bool {
    self.signer.supports_nip44()
  }
  async fn get_public_key(&self) -> Result<String, SignerError> {
    self.signer.get_public_key().await
  }
  async fn sign_event(&self, draft: EventTemplate) -> Result<Event, SignerError> {
    sign_for_napplet(Some(self.signer.as_ref()), draft, &self.options)
      .await
      .map_err(|err| match err {
        KehtoError::Signer(error) => error,
        _ => SignerError::Rejected,
      })
  }
  async fn nip04_encrypt(&self, peer: &str, data: &str) -> Result<String, SignerError> {
    self.signer.nip04_encrypt(peer, data).await
  }
  async fn nip04_decrypt(&self, peer: &str, data: &str) -> Result<String, SignerError> {
    self.signer.nip04_decrypt(peer, data).await
  }
  async fn nip44_encrypt(&self, peer: &str, data: &str) -> Result<String, SignerError> {
    self.signer.nip44_encrypt(peer, data).await
  }
  async fn nip44_decrypt(&self, peer: &str, data: &str) -> Result<String, SignerError> {
    self.signer.nip44_decrypt(peer, data).await
  }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct RelayPermissions {
  pub read: bool,
  pub write: bool,
}

#[derive(Clone)]
pub struct KehtoSigner {
  pub signer: ApprovingSigner,
  store: EventStore,
  timeout: Duration,
}

impl std::ops::Deref for KehtoSigner {
  type Target = ApprovingSigner;
  fn deref(&self) -> &Self::Target {
    &self.signer
  }
}

impl KehtoSigner {
  pub async fn get_relays(&self) -> KehtoResult<BTreeMap<String, RelayPermissions>> {
    let owner = self.signer.get_public_key().await?;
    let mut result = BTreeMap::<String, RelayPermissions>::new();
    if let Some(list) = settle(self.store.replaceable(10002, &owner, None), self.timeout).await {
      for relay in get_inboxes(&list) {
        result.entry(relay).or_default().read = true;
      }
      for relay in get_outboxes(&list) {
        result.entry(relay).or_default().write = true;
      }
    }
    Ok(result)
  }
}

pub fn create_kehto_signer(
  signer: Option<Arc<dyn Signer>>,
  context: &KehtoContext,
  window_id: Option<String>,
) -> Option<KehtoSigner> {
  let options = NappletSigningOptions {
    window_id,
    approve: context.approve.clone(),
    minimum_timestamp: 0,
  };
  Some(KehtoSigner {
    signer: create_approving_signer(signer, options)?,
    store: context.event_store.clone(),
    timeout: context.timeout,
  })
}

impl KehtoContext {
  pub(super) async fn with_account<T, F, Fut>(&self, work: F) -> KehtoResult<T>
  where
    F: FnOnce(KehtoAccount) -> Fut,
    Fut: Future<Output = KehtoResult<T>>,
  {
    let mut current = rx::bounded(self.account.clone(), self.capacity);
    let account = tokio::time::timeout(self.timeout, current.next())
      .await
      .map_err(|_| KehtoError::Timeout)?
      .transpose()?
      .flatten()
      .ok_or(KehtoError::NoSigner)?;
    let owner = account.clone();
    let changed = async {
      while let Some(next) = current.next().await {
        if next.as_ref().ok().and_then(Option::as_ref) != Some(&owner) {
          return;
        }
      }
      // A one-shot source completes with a valid signer. Completion is not revocation.
      std::future::pending::<()>().await
    };
    tokio::select! {
      biased;
      _ = changed => Err(KehtoError::IdentityChanged),
      result = tokio::time::timeout(self.action_timeout, work(account)) => result.map_err(|_| KehtoError::Timeout)?,
    }
  }

  pub(super) async fn sign(
    &self,
    account: &KehtoAccount,
    draft: EventTemplate,
    window_id: Option<String>,
    minimum_timestamp: u64,
  ) -> KehtoResult<Event> {
    let options = NappletSigningOptions {
      window_id,
      approve: self.approve.clone(),
      minimum_timestamp,
    };
    let event = sign_for_napplet(Some(account.signer.as_ref()), draft, &options).await?;
    if event.pubkey != account.pubkey {
      return Err(KehtoError::IdentityChanged);
    }
    Ok(event)
  }
}

type Plaintext = Option<Zeroizing<String>>;
type PendingKey = (usize, Option<usize>, String);
type PendingMap = HashMap<PendingKey, Weak<OnceCell<Plaintext>>>;

#[derive(Clone, Default)]
pub(super) struct PendingDecryptions(Arc<Mutex<PendingMap>>);

impl PendingDecryptions {
  fn request(&self, key: PendingKey, capacity: usize) -> KehtoResult<Arc<OnceCell<Plaintext>>> {
    let mut map = self.0.lock();
    map.retain(|_, entry| entry.strong_count() > 0);
    if let Some(cell) = map.get(&key).and_then(Weak::upgrade) {
      return Ok(cell);
    }
    if map.len() >= capacity {
      return Err(KehtoError::Saturated);
    }
    let fresh = Arc::new(OnceCell::new());
    map.insert(key, Arc::downgrade(&fresh));
    Ok(fresh)
  }
}

pub async fn decrypt_for_napplet(context: &KehtoContext, mut event: Event) -> Event {
  if !context.decrypt || event.content.is_empty() {
    return event;
  }
  let method = if is_nip04_encrypted(&event.content) {
    EncryptionMethod::Nip04
  } else if let Some(method) = encryption_method(event.kind) {
    method
  } else {
    return event;
  };

  let encrypted = &event;
  let plain = context
    .with_account(|account| async move {
      let event = encrypted;
      let recipient = tag(event, "p");
      let peer = if account.pubkey == event.pubkey {
        recipient.unwrap_or(&account.pubkey)
      } else if recipient == Some(&account.pubkey) {
        &event.pubkey
      } else {
        return Ok(None);
      };
      if !match method {
        EncryptionMethod::Nip04 => account.signer.supports_nip04(),
        EncryptionMethod::Nip44 => account.signer.supports_nip44(),
      } {
        return Ok(None);
      }
      let cache = first(context.decryption_cache.clone(), context.timeout).await?;
      let key = format!("{}:{}", account.pubkey, event.id);
      // Retain a weak reference only. Cancelling the last reader drops the pending plaintext.
      let scope = (
        Arc::as_ptr(&account.signer) as *const () as usize,
        cache
          .as_ref()
          .map(|cache| Arc::as_ptr(cache) as *const () as usize),
        key.clone(),
      );
      let request = context.pending.request(scope, context.capacity.get())?;
      let plaintext = request
        .get_or_init(|| async {
          if let Some(cache) = &cache
            && let Ok(Some(value)) = cache.get_item(&key).await
          {
            return Some(Zeroizing::new(value));
          }
          let plaintext = match method {
            EncryptionMethod::Nip04 => account.signer.nip04_decrypt(peer, &event.content).await,
            EncryptionMethod::Nip44 => account.signer.nip44_decrypt(peer, &event.content).await,
          }
          .ok()
          .map(Zeroizing::new)?;
          if let Some(cache) = &cache {
            let _ = cache.set_item(&key, &plaintext).await;
          }
          Some(plaintext)
        })
        .await;
      Ok(plaintext.clone())
    })
    .await;
  if let Ok(Some(value)) = plain {
    event.content.clone_from(&value);
  }
  event
}

pub fn decrypt_for_napplet_stream(context: &KehtoContext, event: Event) -> Rx<Event> {
  let context = context.clone();
  rx::cold(move || {
    let context = context.clone();
    let event = event.clone();
    futures_util::stream::once(async move { decrypt_for_napplet(&context, event).await })
  })
}
