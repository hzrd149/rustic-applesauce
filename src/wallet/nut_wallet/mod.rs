mod lifecycle;
mod payments;
mod pool;
mod state;

use super::{
  CashuWalletProvider, Couch, MintRecovery, MintRecoveryOptions, RecoveryStore, WalletError,
  WalletResult,
  actions::{self, ConsolidateOptions, CreateWalletOptions},
  casts::Wallet,
};
use crate::{
  actions::{Action, ActionError, ActionRunner},
  casts::{User, cast_user},
  helpers::{EncryptedContentCache, get_outboxes, merge_relay_sets},
  logger::{Debugger, logger},
  rx::{self, BehaviorSubject, ObservableExt, Observer, Rx},
  signers::Signer,
  store::EventStore,
};
use parking_lot::Mutex;
pub use payments::*;
pub use pool::*;
pub use state::*;
use std::{
  future::Future,
  sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
  },
};

use lifecycle::Session;
use pool::PublisherContext;
use state::{MintInstances, RuntimeState};

#[derive(Clone)]
pub enum WalletRelays {
  Static(Vec<String>),
  Observable(Rx<Vec<String>>),
}
impl From<Vec<String>> for WalletRelays {
  fn from(relays: Vec<String>) -> Self {
    Self::Static(relays)
  }
}
impl From<Rx<Vec<String>>> for WalletRelays {
  fn from(relays: Rx<Vec<String>>) -> Self {
    Self::Observable(relays)
  }
}

#[derive(Clone)]
pub struct NutWalletOptions {
  pub pubkey: String,
  pub signer: Arc<dyn Signer>,
  pub pool: WalletPool,
  pub event_store: EventStore,
  pub couch: Couch,
  pub recovery: Option<RecoveryStore>,
  pub relays: Option<WalletRelays>,
  pub auto_unlock: bool,
  pub decryption_cache: Option<Arc<dyn EncryptedContentCache>>,
  pub use_delete_events: bool,
  pub logger: Option<Debugger>,
  pub wallets: CashuWalletProvider,
}
impl NutWalletOptions {
  pub fn new(
    pubkey: impl Into<String>,
    signer: Arc<dyn Signer>,
    pool: impl Into<WalletPool>,
    event_store: EventStore,
    couch: Couch,
  ) -> Self {
    Self {
      pubkey: pubkey.into(),
      signer,
      pool: pool.into(),
      event_store,
      couch,
      recovery: None,
      relays: None,
      auto_unlock: false,
      decryption_cache: None,
      use_delete_events: false,
      logger: None,
      wallets: Default::default(),
    }
  }
}

struct Inner {
  user: User,
  signer: Arc<dyn Signer>,
  publisher: PublisherContext,
  actions: ActionRunner,
  couch: Couch,
  recovery: Option<MintRecovery>,
  relays: Rx<Vec<String>>,
  wallets: CashuWalletProvider,
  decryption_cache: Option<Arc<dyn EncryptedContentCache>>,
  logger: Debugger,
  auto_unlock: AtomicBool,
  use_delete_events: AtomicBool,
  state: Arc<Mutex<RuntimeState>>,
  changed: BehaviorSubject<()>,
  mints: MintInstances,
  // Spend selection and change publication must be atomic for one account.
  spending: tokio::sync::Mutex<()>,
  unlocking: tokio::sync::Mutex<()>,
}

#[derive(Clone)]
pub struct NutWallet {
  inner: Arc<Inner>,
  // Only application handles own the active session. A pending background
  // request must not keep its own abort handle alive after the last drop.
  session: Arc<Mutex<Option<Session>>>,
}

impl NutWallet {
  fn from_inner(inner: Arc<Inner>) -> Self {
    Self {
      inner,
      session: Default::default(),
    }
  }

  pub fn new(options: NutWalletOptions) -> WalletResult<Self> {
    let NutWalletOptions {
      pubkey,
      signer,
      pool,
      event_store,
      couch,
      recovery,
      relays,
      auto_unlock,
      decryption_cache,
      use_delete_events,
      logger: log,
      wallets,
    } = options;
    let user = cast_user(pubkey.as_str(), &event_store).map_err(ActionError::from)?;
    if signer
      .get_known_public_key()
      .is_some_and(|known| known != pubkey)
    {
      return Err(WalletError::Signer);
    }
    let logger = log.unwrap_or_else(|| logger().extend("nut-wallet").extend(&pubkey[..8]));
    let (relays, fallback) = match relays {
      Some(WalletRelays::Static(urls)) => (rx::of(urls.clone()), urls),
      Some(WalletRelays::Observable(source)) => (source, vec![]),
      None => {
        let wallet_relays = rx::switch_map(user.wallet(), |wallet| match wallet {
          Some(wallet) => wallet.relays_stream(),
          None => rx::of(None),
        });
        let outboxes = event_store
          .replaceable(10002, &pubkey, None)
          .map(|event| event.as_ref().map(get_outboxes).unwrap_or_default());
        let source = wallet_relays
          .start_with([None])
          .combine_latest(outboxes.start_with([vec![]]))
          .map(|(urls, outboxes)| merge_relay_sets(urls.into_iter().flatten().chain(outboxes)))
          .distinct_until_changed()
          .into_cloneable_boxed();
        (source, vec![])
      }
    };
    let publisher = PublisherContext {
      key: pubkey.clone(),
      store: event_store.clone(),
      pool,
      fallback,
    };
    let publish = publisher.clone();
    let actions = ActionRunner::new(event_store.clone(), signer.clone()).with_publisher(
      move |event, targets| {
        let publish = publish.clone();
        async move {
          publish
            .publish(event, targets)
            .await
            .map_err(|error| ActionError::Publish(error.to_string()))
        }
      },
    );
    let recovery = recovery.map(|storage| {
      let publish = publisher.clone();
      let mut options =
        MintRecoveryOptions::new(storage, pubkey, signer.clone(), move |event, targets| {
          let publish = publish.clone();
          async move { publish.publish(event, targets).await }
        });
      options.wallets = wallets.clone();
      options.on_accepted = Some(Arc::new(move |event| {
        event_store.add(event);
      }));
      MintRecovery::new(options)
    });
    Ok(Self::from_inner(Arc::new(Inner {
      user,
      signer,
      publisher,
      actions,
      couch,
      recovery,
      relays,
      wallets,
      decryption_cache,
      logger,
      auto_unlock: AtomicBool::new(auto_unlock),
      use_delete_events: AtomicBool::new(use_delete_events),
      state: Default::default(),
      changed: BehaviorSubject::shared(()),
      mints: Default::default(),
      spending: Default::default(),
      unlocking: Default::default(),
    })))
  }
  pub fn pubkey(&self) -> &str {
    self.inner.user.pubkey()
  }
  pub fn signer(&self) -> &Arc<dyn Signer> {
    &self.inner.signer
  }
  pub fn pool(&self) -> &WalletPool {
    &self.inner.publisher.pool
  }
  pub fn event_store(&self) -> &EventStore {
    &self.inner.publisher.store
  }
  pub fn couch(&self) -> &Couch {
    &self.inner.couch
  }
  pub fn relays(&self) -> Rx<Vec<String>> {
    self.inner.relays.clone()
  }
  pub fn wallet(&self) -> Rx<Option<Wallet>> {
    self.inner.user.wallet()
  }
  pub fn use_delete_events(&self) -> bool {
    self.inner.use_delete_events.load(Ordering::Acquire)
  }
  pub fn auto_unlock(&self) -> bool {
    self.inner.auto_unlock.load(Ordering::Acquire)
  }
  pub fn set_use_delete_events(&self, enabled: bool) {
    self
      .inner
      .use_delete_events
      .store(enabled, Ordering::Release)
  }
  pub fn set_auto_unlock(&self, enabled: bool) {
    self.inner.auto_unlock.store(enabled, Ordering::Release)
  }
  fn log(&self, message: &str) {
    crate::applesauce_log!(self.inner.logger, message);
  }
  pub async fn create(
    options: NutWalletOptions,
    wallet: CreateWalletOptions,
  ) -> WalletResult<Self> {
    let instance = Self::new(options)?;
    instance.create_wallet(wallet).await?;
    instance.start().await;
    Ok(instance)
  }
  async fn context(&self) -> WalletResult<crate::actions::ActionContext> {
    let ctx = self.inner.actions.context().await?;
    if ctx.pubkey != self.pubkey() {
      return Err(WalletError::Signer);
    }
    Ok(ctx)
  }
  async fn run(&self, action: Action) -> WalletResult<()> {
    self
      .context()
      .await?
      .run(action)
      .await
      .map_err(WalletError::from)
  }
  pub async fn create_wallet(&self, options: CreateWalletOptions) -> WalletResult<()> {
    self
      .track(
        NutWalletOperation::Create,
        self.run(actions::create_wallet(options)),
      )
      .await
  }
  pub async fn set_mints(&self, mints: Vec<String>) -> WalletResult<()> {
    self
      .track(
        NutWalletOperation::SetMints,
        self.run(actions::set_wallet_mints(mints)),
      )
      .await
  }
  pub async fn set_relays(&self, relays: Vec<String>) -> WalletResult<()> {
    self
      .track(
        NutWalletOperation::SetRelays,
        self.run(actions::set_wallet_relays(relays)),
      )
      .await
  }
  async fn run_and_refresh(&self, action: Action) -> WalletResult<()> {
    let result = self.run(action).await;
    self.refresh_couch().await;
    result
  }
  async fn manage_tokens(&self, op: NutWalletOperation, action: Action) -> WalletResult<()> {
    self
      .track(op, async {
        let _guard = self.inner.spending.lock().await;
        self.run_and_refresh(action).await
      })
      .await
  }
  fn repack(&self) -> ConsolidateOptions {
    ConsolidateOptions {
      unlock_tokens: true,
      provider: self.inner.wallets.clone(),
      create_delete_events: self.use_delete_events(),
      couch: Some(self.couch().clone()),
    }
  }
  pub async fn consolidate_tokens(&self) -> WalletResult<()> {
    self
      .manage_tokens(
        NutWalletOperation::Consolidate,
        actions::consolidate_tokens(self.repack()),
      )
      .await
  }
  pub async fn rollover(&self) -> WalletResult<()> {
    self
      .manage_tokens(
        NutWalletOperation::Rollover,
        actions::rollover_tokens(self.repack()),
      )
      .await
  }
  pub async fn cleanup_deleted_tokens(&self) -> WalletResult<()> {
    self
      .manage_tokens(
        NutWalletOperation::Cleanup,
        actions::cleanup_deleted_tokens(),
      )
      .await
  }
  pub async fn recover_from_couch(&self) -> WalletResult<()> {
    self
      .manage_tokens(
        NutWalletOperation::Recover,
        actions::recover_from_couch(self.couch().clone(), self.inner.wallets.clone()),
      )
      .await
  }
  pub async fn sync_tokens(&self) -> WalletResult<()> {
    self.track(NutWalletOperation::Sync, self.sync(false)).await
  }
  fn change(&self, update: impl FnOnce(&mut RuntimeState)) {
    update(&mut self.inner.state.lock());
    let _ = self.inner.changed.clone().on_next(());
  }
  async fn track<T>(
    &self,
    op: NutWalletOperation,
    operation: impl Future<Output = WalletResult<T>>,
  ) -> WalletResult<T> {
    self.change(|state| {
      *state.running.entry(op).or_default() += 1;
      state.error = None;
    });
    let _guard = OperationGuard(self, op);
    let result = operation.await;
    if let Err(error) = &result {
      self.change(|state| state.error = Some(error.clone()));
    }
    result
  }
}

struct OperationGuard<'a>(&'a NutWallet, NutWalletOperation);
impl Drop for OperationGuard<'_> {
  fn drop(&mut self) {
    self.0.change(|state| {
      state.running.entry(self.1).and_modify(|count| *count -= 1);
    });
  }
}

#[cfg(test)]
mod tests;
