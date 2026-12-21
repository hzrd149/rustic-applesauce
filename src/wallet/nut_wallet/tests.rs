use super::*;
use crate::{
  Event, Filter,
  helpers::ContentError,
  loaders::{LoaderError, SyncLoaderMethods, values},
  relay::{
    PoolConfig, PublishResponse, RelayIdentity, RelayPool, RelayStatus, WebSocketRelayFactory,
  },
  signers::{SignerError, verify_event},
  wallet::{
    fake_mint::{FakeMint, MINT},
    tests::*,
    *,
  },
};
use ::cashu::Id;
use async_trait::async_trait;
use futures_util::StreamExt;
use std::{collections::BTreeMap, time::Duration};
const A: &str = "wss://a.example.com/";
const B: &str = "wss://b.example.com/";
const OTHER: &str = "https://other.example";
fn latest<T: Send + 'static>(source: Rx<T>) -> T {
  let result = Arc::new(Mutex::new(None));
  let seen = result.clone();
  let _sub = source.subscribe_with_callback(
    move |value| {
      *seen.lock() = Some(value);
    },
    drop,
  );
  result.lock().take().expect("initial observable value")
}
fn record<T: Send + 'static>(source: Rx<T>) -> (Arc<Mutex<Vec<T>>>, impl Drop) {
  let result = Arc::new(Mutex::new(vec![]));
  let seen = result.clone();
  let sub = source.subscribe_with_callback(
    move |value| {
      seen.lock().push(value);
    },
    drop,
  );
  (result, sub)
}
async fn eventually(mut ready: impl FnMut() -> bool) {
  tokio::time::timeout(Duration::from_secs(3), async {
    while !ready() {
      tokio::task::yield_now().await;
    }
  })
  .await
  .unwrap()
}
#[derive(Default)]
struct Network {
  sent: Vec<(Vec<String>, Event)>,
  subscriptions: Vec<(Vec<String>, Vec<Filter>)>,
  reject: bool,
  fail: bool,
}
struct Setup {
  net: Arc<Mutex<Network>>,
  mint: Arc<FakeMint>,
  options: NutWalletOptions,
}
impl Setup {
  fn new() -> Self {
    let net = Arc::new(Mutex::new(Network::default()));
    let mint = FakeMint::new();
    let live = net.clone();
    let publish = net.clone();
    let pool = WalletPool::with_methods(
      SyncLoaderMethods::new(|_, _, _| values(vec![])),
      Arc::new(move |urls, filters| {
        live.lock().subscriptions.push((urls, filters));
        values(vec![])
      }),
      rx::of(
        [(
          RelayIdentity::try_new(A).unwrap(),
          RelayStatus {
            connected: true,
            ready: true,
            authenticated: true,
            ..Default::default()
          },
        )]
        .into(),
      ),
      move |urls, event| {
        assert!(verify_event(&event));
        let mut network = publish.lock();
        network.sent.push((urls.clone(), event));
        let reply = if network.fail {
          Err(WalletError::Publish)
        } else {
          Ok(
            urls
              .iter()
              .map(|url| PublishResponse {
                ok: !network.reject,
                from: RelayIdentity::try_new(url).unwrap(),
                message: String::new(),
                error: None,
              })
              .collect(),
          )
        };
        std::future::ready(reply)
      },
    );
    let mut options = NutWalletOptions::new(
      signer().get_known_public_key().unwrap(),
      signer(),
      pool,
      EventStore::new(),
      Couch::new(RecoveryStore::memory()),
    );
    options.relays = Some(vec![A.into()].into());
    options.wallets = mint.provider();
    Self { net, mint, options }
  }
  async fn ready(&self) -> NutWallet {
    let wallet = NutWallet::new(self.options.clone()).unwrap();
    wallet.create_wallet(config()).await.unwrap();
    self.take();
    wallet
  }
  fn take(&self) -> Vec<(Vec<String>, Event)> {
    std::mem::take(&mut self.net.lock().sent)
  }
  async fn issue(&self, amount: u64, locked: bool) -> Token {
    self.mint.state.lock().quote.state = MintQuoteState::Paid;
    let wallet = self.mint.wallet().await;
    let quote = wallet.create_mint_quote(amount, None).await.unwrap();
    let public = create_nutzap_info_pubkey_tag(&key());
    let proofs = wallet
      .mint_proofs(amount, &quote, locked.then_some(public[1].as_str()))
      .await
      .unwrap();
    Token::new(MINT, proofs)
  }
}
fn config() -> CreateWalletOptions {
  CreateWalletOptions {
    mints: vec![MINT.into()],
    private_key: None,
    relays: Some(vec![A.into()]),
  }
}
fn deposit(amount: u64) -> DepositOptions {
  DepositOptions {
    mint: MINT.into(),
    amount,
    description: Some("invoice".into()),
    ..Default::default()
  }
}

#[tokio::test]
async fn lifecycle_loads_once_restarts_and_changes_delete_filters_only_on_resync() {
  let f = Setup::new();
  let w = NutWallet::new(f.options.clone()).unwrap();
  assert_eq!(w.signer().get_public_key().await.unwrap(), w.pubkey());
  assert_eq!(latest(w.status()), WalletStatus::Idle);
  assert_eq!(latest(w.total_balance()), 0);
  assert_eq!(latest(w.token_count()), 0);
  assert!(latest(w.tokens()).is_none());
  assert!(latest(w.history()).is_none());
  assert!(latest(w.balance()).is_none());
  assert_eq!(latest(w.history_count()), 0);
  assert_eq!(latest(w.wallet_relays()), None);
  assert_eq!(latest(w.mint_urls()), None);
  assert!(!latest(w.unlocked()));
  assert!(!w.auto_unlock() && !w.use_delete_events());
  let (loading, _sub) = record(w.loading_state());
  let (syncing, _sync) = record(w.syncing_state());
  let (statuses, _status) = record(w.status());
  assert_eq!(*statuses.lock(), [WalletStatus::Idle, WalletStatus::Idle]);
  w.start().await;
  w.start().await;
  eventually(|| latest(w.status()) == WalletStatus::Missing).await;
  assert!(loading.lock().contains(&true));
  assert!(syncing.lock().contains(&true));
  assert!(statuses.lock().contains(&WalletStatus::Loading));
  assert_eq!(f.net.lock().subscriptions.len(), 1);
  assert_eq!(f.net.lock().subscriptions[0].1.len(), 1);
  w.set_auto_unlock(true);
  assert!(w.auto_unlock());
  w.set_use_delete_events(true);
  assert!(w.use_delete_events());
  assert_eq!(f.net.lock().subscriptions.len(), 1);
  w.resync().await;
  eventually(|| f.net.lock().subscriptions.len() == 2).await;
  assert_eq!(f.net.lock().subscriptions[1].1.len(), 2);
  assert_eq!(f.net.lock().subscriptions[1].1[1].kinds, Some(vec![5]));
  w.create_wallet(config()).await.unwrap();
  eventually(|| latest(w.status()) == WalletStatus::Ready).await;
  assert!(latest(w.tokens()).unwrap().is_empty());
  assert!(latest(w.history()).unwrap().is_empty());
  assert!(latest(w.balance()).unwrap().is_empty());
  let status = latest(w.relay_status());
  assert_eq!(status.len(), 1);
  assert!(status[0].connected && status[0].ready && status[0].authenticated);
  assert_eq!(status[0].negentropy, Some(false));
  assert!(!latest(w.negentropy_support())[A]);
  w.stop();
  assert_eq!(latest(w.status()), WalletStatus::Idle);
  w.resync().await;
  eventually(|| f.net.lock().subscriptions.len() == 3).await;
  w.dispose();
  assert_eq!(latest(w.status()), WalletStatus::Idle);
  assert!(!latest(w.syncing_state()) && !latest(w.loading_state()));
}

#[tokio::test]
async fn creation_and_settings_publish_with_the_current_wallet_outboxes_and_relay_override() {
  let mut f = Setup::new();
  f.options.relays = None;
  let w = NutWallet::create(f.options.clone(), config())
    .await
    .unwrap();
  eventually(|| latest(w.status()) == WalletStatus::Ready && !latest(w.busy())).await;
  let sent = f.take();
  assert_eq!(sent.len(), 1);
  assert_eq!(sent[0].0, [A]);
  assert_eq!(sent[0].1.kind, WALLET_KIND);
  assert_eq!(sent[0].1.pubkey, w.pubkey());
  assert!(w.event_store().has_event(&sent[0].1.id));
  assert_eq!(latest(w.relays()), [A]);
  assert!(!f.net.lock().subscriptions.is_empty());
  let (busy, _sub) = record(w.busy());
  let (active, _op) = record(w.operations_state());
  let (mints, _list) = record(w.mints());
  let mint = latest(w.mints()).pop().unwrap();
  assert_eq!(mint.url, MINT);
  assert!(Arc::ptr_eq(
    &mint.wallet().await.unwrap(),
    &mint.wallet().await.unwrap()
  ));
  w.set_mints(vec![MINT.into(), OTHER.into()]).await.unwrap();
  assert!(busy.lock().contains(&true));
  assert!(
    active
      .lock()
      .iter()
      .any(|ops| ops.get(&NutWalletOperation::SetMints) == Some(&true))
  );
  assert_eq!(busy.lock().last(), Some(&false));
  assert_eq!(latest(w.mint_urls()).unwrap(), [MINT, OTHER]);
  assert!(latest(w.wallet()).unwrap().unlocked());
  assert!(Arc::ptr_eq(&mint, &mints.lock().last().unwrap()[0]));
  assert_eq!(f.take()[0].1.kind, WALLET_KIND);
  w.set_mints(vec![OTHER.into()]).await.unwrap();
  assert_eq!(latest(w.mints()).len(), 1);
  let mailboxes = signer()
    .sign_event(crate::factory::EventTemplate {
      kind: 10002,
      created_at: 1,
      tags: vec![vec!["r".into(), B.into(), "write".into()]],
      ..Default::default()
    })
    .await
    .unwrap();
  w.event_store().add(mailboxes);
  assert_eq!(latest(w.relays()), [A, B]);
  w.set_relays(vec![B.into()]).await.unwrap();
  assert_eq!(latest(w.relays()), [B]);
  assert_eq!(latest(w.wallet_relays()).unwrap(), [B]);
  assert!(
    f.take()
      .iter()
      .any(|(urls, event)| event.kind == WALLET_KIND && urls.as_slice() == [B])
  );
  w.stop();
}

#[tokio::test]
async fn token_sync_and_backup_use_the_first_relay_list_in_a_synchronous_burst() {
  let mut f = Setup::new();
  let relays = rx::from_iter([vec![A.to_owned()], vec![B.to_owned()]]);
  f.options.relays = Some(relays.into());
  let w = f.ready().await;
  for backup in [false, true] {
    let token = signed_token(1, if backup { "backup" } else { "sync" }, 1, vec![]).await;
    w.event_store().add_cached(token.clone());
    w.sync(backup).await.unwrap();
    let sent = f.take();
    assert!(sent.iter().any(|(_, event)| event.id == token.id));
    assert!(sent.iter().all(|(targets, _)| targets.as_slice() == [A]));
  }
}

#[tokio::test]
async fn default_sync_snapshot_uses_wallet_relays_before_the_outbox_emission() {
  for relays in [vec![A.to_owned()], vec![]] {
    let mut f = Setup::new();
    f.options.relays = None;
    let w = NutWallet::new(f.options.clone()).unwrap();
    let wallet = WalletFactory::create(vec![MINT.into()], None, Some(relays.clone()))
      .with_signer(signer())
      .sign_cached()
      .await
      .unwrap();
    let outbox = signer()
      .sign_event(crate::factory::EventTemplate {
        kind: 10002,
        created_at: 1,
        tags: vec![vec!["r".into(), B.into(), "write".into()]],
        ..Default::default()
      })
      .await
      .unwrap();
    w.event_store().add_cached(wallet);
    w.event_store()
      .add_cached(signed_token(1, "test", 1, vec![]).await);
    w.event_store().add(outbox);
    let (emissions, _sub) = record(w.relays());
    let mut merged = relays.clone();
    merged.push(B.to_owned());
    assert_eq!(*emissions.lock(), [relays.clone(), merged]);
    assert_eq!(w.sync_tokens().await.is_err(), relays.is_empty());
    w.sync(true).await.unwrap();
    let sent = f.take();
    assert_eq!(sent.len(), relays.len() * 2);
    assert!(sent.iter().all(|(targets, _)| targets == &relays));
  }
}

#[tokio::test]
async fn relay_coverage_falls_back_to_seen_relays_and_backup_fills_only_missing_copies() {
  let mut f = Setup::new();
  f.options.relays = Some(rx::of(vec![A.into(), B.into()]).into());
  let w = f.ready().await;
  let a = signed_token(1, "a", 1, vec![]).await;
  let b = signed_token(2, "b", 2, vec![]).await;
  w.event_store().add_cached(a.clone());
  w.event_store().add_cached(b.clone());
  w.event_store().mark_seen(&a.id, A);
  w.event_store().mark_seen(&a.id, B);
  w.event_store().mark_seen(&b.id, A);
  let tokens = latest(w.tokens()).unwrap();
  let coverage = compute_token_relay_coverage(&tokens, &[]);
  let explicit = compute_token_relay_coverage(&tokens, &[A.into(), B.into()]);
  assert_eq!(coverage.per_relay, explicit.per_relay);
  assert_eq!(coverage.total, 2);
  assert_eq!(coverage.relays.len(), 2);
  assert_eq!(coverage.per_relay[A], 2);
  assert_eq!(coverage.per_relay[B], 1);
  let detail = coverage
    .tokens
    .iter()
    .find(|row| row.token.id() == b.id)
    .unwrap();
  assert_eq!(detail.stored, [A]);
  assert_eq!(detail.seen, [A]);
  assert_eq!(detail.missing, [B]);
  assert_eq!(latest(w.token_relay_coverage()).per_relay[A], 2);
  w.sync(true).await.unwrap();
  let sends = f.take();
  assert_eq!(sends.len(), 2);
  assert!(sends.iter().all(|(targets, _)| targets.as_slice() == [B]));
  assert!(sends.iter().any(|(_, event)| event.id == b.id));
  assert!(
    w.event_store()
      .get_seen_relays(&b.id)
      .contains(&B.to_owned())
  );
  w.sync(true).await.unwrap();
  assert!(f.take().is_empty());
  w.sync_tokens().await.unwrap();
  let sends = f.take();
  assert_eq!(sends.len(), 2);
  assert!(
    sends
      .iter()
      .all(|(targets, event)| targets.as_slice() == [A, B] && event.kind == WALLET_TOKEN_KIND)
  );
  f.net.lock().fail = true;
  w.sync_tokens().await.unwrap();
  assert_eq!(f.take().len(), 2);
}

#[derive(Default)]
struct Cache {
  values: Mutex<BTreeMap<String, String>>,
  unavailable: AtomicBool,
  evict_on_write: Mutex<Option<(EventStore, String)>>,
  stalled_read: Option<tokio::sync::Notify>,
}
#[async_trait]
impl EncryptedContentCache for Cache {
  async fn get_item(&self, key: &str) -> Result<Option<String>, ContentError> {
    if let Some(started) = &self.stalled_read {
      started.notify_one();
      return std::future::pending().await;
    }
    if self.unavailable.load(Ordering::Acquire) {
      return Err(ContentError::Storage("offline".into()));
    }
    Ok(self.values.lock().get(key).cloned())
  }
  async fn set_item(&self, key: &str, value: &str) -> Result<(), ContentError> {
    if self.unavailable.load(Ordering::Acquire) {
      return Err(ContentError::Storage("offline".into()));
    }
    if let Some((store, id)) = self.evict_on_write.lock().take() {
      assert!(store.remove(id.as_str()));
    }
    self.values.lock().insert(key.into(), value.into());
    Ok(())
  }
}
struct LockedSigner(String);
#[async_trait]
impl Signer for LockedSigner {
  async fn get_public_key(&self) -> Result<String, SignerError> {
    Ok(self.0.clone())
  }
}

#[tokio::test]
async fn dropping_the_last_handle_cancels_a_stalled_automatic_unlock() {
  let mut f = Setup::new();
  let cache = Arc::new(Cache {
    stalled_read: Some(tokio::sync::Notify::new()),
    ..Default::default()
  });
  f.options.decryption_cache = Some(cache.clone());
  f.options.auto_unlock = true;
  let w = f.ready().await;
  w.lock().await.unwrap();
  w.start().await;
  tokio::time::timeout(
    Duration::from_secs(3),
    cache.stalled_read.as_ref().unwrap().notified(),
  )
  .await
  .unwrap();
  let weak = Arc::downgrade(&w.inner);
  let other = w.clone();
  drop(w);
  assert!(latest(other.busy()));
  drop(other);
  eventually(|| weak.upgrade().is_none()).await;
}

#[tokio::test]
async fn cache_writes_cannot_restore_an_event_removed_while_unlocking() {
  let mut f = Setup::new();
  let cache = Arc::<Cache>::default();
  f.options.decryption_cache = Some(cache.clone());
  let w = f.ready().await;
  let token = signed_token(2, "gone", 1, vec![]).await;
  w.event_store().add_cached(token.clone()).unwrap();
  *cache.evict_on_write.lock() = Some((w.event_store().clone(), token.id.clone()));
  w.unlock().await.unwrap();
  assert!(!w.event_store().has_event(&token.id));
  assert!(!cache.values.lock().contains_key(&token.id));
  assert_eq!(latest(w.total_balance()), 0);
}

#[tokio::test]
async fn warm_cache_unlocks_every_token_and_history_without_asking_the_signer_again() {
  let mut f = Setup::new();
  let cache = Arc::<Cache>::default();
  f.options.decryption_cache = Some(cache.clone());
  let w = f.ready().await;
  let received = f.issue(5, false).await;
  w.receive_token(received).await.unwrap();
  let events = w.encrypted_events();
  assert_eq!(events.len(), 3);
  assert_eq!(latest(w.history_count()), 1);
  assert_eq!(latest(w.token_count()), 1);
  assert_eq!(latest(w.total_balance()), 5);
  assert!(latest(w.unlocked()));
  w.lock().await.unwrap();
  assert!(!latest(w.unlocked()));
  assert_eq!(latest(w.total_balance()), 0);
  w.unlock().await.unwrap();
  assert_eq!(cache.values.lock().len(), events.len());
  assert_eq!(latest(w.total_balance()), 5);
  w.unlock().await.unwrap();
  let guard = w.inner.unlocking.lock().await;
  w.unlock().await.unwrap();
  drop(guard);
  f.options.event_store = EventStore::new();
  f.options.signer = Arc::new(LockedSigner(w.pubkey().into()));
  f.options.auto_unlock = true;
  let warm = NutWallet::new(f.options.clone()).unwrap();
  for event in &events {
    warm.event_store().add(event.clone());
  }
  assert!(!latest(warm.unlocked()));
  warm.start().await;
  eventually(|| latest(warm.total_balance()) == 5).await;
  assert!(latest(warm.unlocked()));
  warm.lock().await.unwrap();
  assert!(!latest(warm.unlocked()));
  warm.unlock().await.unwrap();
  assert_eq!(latest(warm.total_balance()), 5);
  warm.stop();
  cache.unavailable.store(true, Ordering::Release);
  w.lock().await.unwrap();
  w.unlock().await.unwrap();
  assert_eq!(latest(w.total_balance()), 5);
}

#[tokio::test]
async fn configured_relay_names_are_normalized_before_negentropy_support_lookup() {
  let mut f = Setup::new();
  f.options.relays = Some(vec!["wss://A.example.com".into(), "invalid".into()].into());
  let w = f.ready().await;
  w.change(|state| {
    state.support.insert(A.into(), true);
  });
  let status = latest(w.relay_status());
  assert_eq!(status[0].negentropy, Some(true));
  assert!(status[0].connected);
  assert_eq!(status[1].negentropy, None);
  assert!(!status[1].connected);
  w.set_mints(vec!["malformed".into()]).await.unwrap();
  let mint = latest(w.mints()).pop().unwrap();
  assert_eq!(mint.url, "malformed");
  assert!(mint.wallet().await.is_err());
}

#[tokio::test]
async fn automatic_unlock_errors_reach_observers_without_a_retry_loop() {
  let mut f = Setup::new();
  let wallet = WalletFactory::create(vec![MINT.into()], None, None)
    .sign_with(signer())
    .await
    .unwrap();
  f.options.relays = None;
  f.options.signer = Arc::new(LockedSigner(wallet.pubkey.clone()));
  f.options.auto_unlock = true;
  let logger = crate::logger::Logger::with_writer(std::io::sink());
  logger.enable_namespaces("*");
  f.options.logger = Some(logger);
  let w = NutWallet::new(f.options).unwrap();
  assert!(latest(w.relays()).is_empty());
  let (errors, _sub) = record(w.error_state());
  w.event_store().add(wallet);
  w.start().await;
  eventually(|| errors.lock().iter().any(Option::is_some)).await;
  assert!(!latest(w.unlocked()));
  w.stop();
  assert!(!latest(w.busy()));
}

#[tokio::test(start_paused = true)]
async fn backup_waits_for_the_relays_while_explicit_sync_takes_both_snapshots_concurrently() {
  let mut f = Setup::new();
  let mut relays = rx::Subject::<Vec<String>>::shared();
  f.options.relays = Some(relays.clone().into_cloneable_boxed().into());
  let w = f.ready().await;
  let early = signed_token(1, "early", 1, vec![]).await;
  let late = signed_token(2, "late", 2, vec![]).await;
  w.event_store().add_cached(early.clone());
  let mut backup = Box::pin(w.sync(true));
  let mut sync = Box::pin(w.sync_tokens());
  assert!(futures_util::poll!(&mut backup).is_pending());
  assert!(futures_util::poll!(&mut sync).is_pending());
  w.event_store().add_cached(late.clone());
  let _ = relays.on_next(vec![B.into()]);
  sync.await.unwrap();
  assert_eq!(f.take(), [(vec![B.to_owned()], early.into_event())]);
  backup.await.unwrap();
  let sent = f.take();
  assert_eq!(sent.len(), 2);
  assert!(sent.iter().any(|(_, event)| event.id == late.id));
  assert!(sent.iter().any(|(_, event)| event.kind == WALLET_KIND));
}

#[tokio::test(start_paused = true)]
async fn missing_publish_targets_account_changes_and_loader_failures_surface_to_observers() {
  let mut f = Setup::new();
  f.options.relays = Some(Vec::<String>::new().into());
  let w = NutWallet::new(f.options.clone()).unwrap();
  w.event_store()
    .add_cached(signed_token(1, "stored", 1, vec![]).await);
  let start = tokio::time::Instant::now();
  w.sync_tokens().await.unwrap();
  assert_eq!(start.elapsed(), Duration::from_secs(5));
  assert!(f.take().is_empty());
  assert!(
    w.create_wallet(CreateWalletOptions {
      relays: None,
      ..config()
    })
    .await
    .is_err()
  );
  assert!(w.sync_tokens().await.is_err());
  assert!(latest(w.error_state()).is_some());
  assert!(!latest(w.busy()));
  let mut changed = event(WALLET_KIND);
  changed.pubkey = "aa".repeat(32);
  assert_eq!(
    w.inner.publisher.publish(changed, None).await,
    Err(WalletError::Signer)
  );
  f.options.pubkey = "bb".repeat(32);
  assert_eq!(
    NutWallet::new(f.options.clone()).err(),
    Some(WalletError::Signer)
  );
  f.options.signer = Arc::new(LockedSigner(w.pubkey().to_owned()));
  let switched = NutWallet::new(f.options.clone()).unwrap();
  assert_eq!(
    switched.create_wallet(config()).await,
    Err(WalletError::Signer)
  );
  f.options.couch = Couch::with_storage(|| None);
  f.options.relays = Some(vec![B.into()].into());
  let methods =
    SyncLoaderMethods::new(|_, _, _| rx::throw_error(LoaderError::Request("closed".into())));
  f.options.pool = WalletPool::with_methods(
    methods,
    Arc::new(|_, _| values(vec![])),
    rx::of(Default::default()),
    |_, _| std::future::ready(Err(WalletError::Publish)),
  );
  let failing = NutWallet::new(f.options).unwrap();
  assert_eq!(
    failing.pool().publish(vec![B.into()], event(1)).await.err(),
    Some(WalletError::Publish)
  );
  let (errors, _sub) = record(failing.error_state());
  failing.start().await;
  eventually(|| errors.lock().iter().any(Option::is_some)).await;
  failing.stop();
}

#[tokio::test]
async fn default_relay_pool_can_be_attached_without_creating_a_connection() {
  let mut f = Setup::new();
  let (pool, _driver) = RelayPool::new(WebSocketRelayFactory, PoolConfig::default()).unwrap();
  assert!(pool.shutdown());
  f.options.pool = pool.into();
  f.options.relays = Some(Vec::<String>::new().into());
  let w = NutWallet::new(f.options).unwrap();
  w.start().await;
  assert!(w.pool().publish(vec![], event(1)).await.unwrap().is_empty());
  let mut owned = event(1);
  owned.pubkey = w.pubkey().into();
  assert_eq!(
    w.inner.publisher.publish(owned, Some(vec![A.into()])).await,
    Err(WalletError::Publish)
  );
  assert!(
    w.pool()
      .publish(vec![String::new()], event(1))
      .await
      .is_err()
  );
  assert_eq!(latest(w.status()), WalletStatus::Missing);
  w.stop();
}

#[tokio::test]
async fn manual_and_automatic_deposits_can_run_without_storage_and_recovery_requires_it() {
  for manual in [true, false] {
    let f = Setup::new();
    let w = f.ready().await;
    assert!(w.get_pending_deposits().await.is_err());
    assert!(
      w.resume_deposit("missing", Default::default())
        .await
        .is_err()
    );
    assert!(w.import_legacy_deposit("old", None).await.is_err());
    if manual {
      let quote = w.create_mint_quote(MINT, 3, None).await.unwrap();
      let paid = w
        .wait_for_mint_quote(MINT, &quote.quote, Default::default())
        .await
        .unwrap();
      assert_eq!(paid.state, MintQuoteState::Paid);
      w.redeem_mint_quote(MINT, 3, quote.quote.as_str())
        .await
        .unwrap();
    } else {
      let mut request = deposit(3);
      request.resume = request.resume.with_on_quote(|quote| async move {
        assert_eq!(quote.request, "invoice");
        Ok(())
      });
      w.deposit(request).await.unwrap();
    }
    assert_eq!(f.mint.count("mint/quote/bolt11"), 1);
    assert_eq!(f.mint.count("mint/bolt11"), 1);
    assert_eq!(latest(w.total_balance()), 3);
    assert!(latest(w.couch_tokens()).is_empty());
  }
}
#[tokio::test]
async fn persisted_quotes_resume_after_rejection_with_no_second_invoice_or_proof_issuance() {
  let mut f = Setup::new();
  f.options.recovery = Some(RecoveryStore::memory());
  let w = f.ready().await;
  let invoice = w.create_mint_quote(MINT, 3, Some("demo")).await.unwrap();
  assert_eq!(w.get_pending_deposits().await.unwrap().len(), 1);
  assert!(w.redeem_mint_quote(MINT, 2, invoice.clone()).await.is_err());
  f.net.lock().reject = true;
  assert_eq!(
    w.redeem_mint_quote(MINT, 3, invoice).await,
    Err(WalletError::Publish)
  );
  let sent = f.take();
  assert_eq!(sent.len(), 1);
  assert_eq!(f.mint.count("mint/quote/bolt11"), 1);
  assert_eq!(f.mint.count("mint/bolt11"), 1);
  assert!(w.couch().get_all().await.unwrap().is_empty());
  let pending = w.get_pending_deposits().await.unwrap().pop().unwrap();
  assert_eq!(pending.stage, MintStage::Events);
  drop(w);
  let restarted = NutWallet::new(f.options.clone()).unwrap();
  f.net.lock().reject = false;
  restarted
    .resume_deposit(&pending.id, Default::default())
    .await
    .unwrap();
  let accepted = f.take();
  assert_eq!(accepted[0], sent[0]);
  assert_eq!(accepted[1].1.kind, WALLET_HISTORY_KIND);
  assert!(restarted.get_pending_deposits().await.unwrap().is_empty());
  assert_eq!(f.mint.count("mint/bolt11"), 1);
  assert!(
    restarted
      .import_legacy_deposit("missing", None)
      .await
      .unwrap()
      .is_none()
  );
  restarted.unlock().await.unwrap();
  assert_eq!(latest(restarted.total_balance()), 3);
}
#[tokio::test]
async fn automatic_deposit_and_adopted_invoice_use_the_same_durable_recovery_path() {
  for adopt in [false, true] {
    let mut f = Setup::new();
    f.options.recovery = Some(RecoveryStore::memory());
    let w = f.ready().await;
    if adopt {
      w.redeem_mint_quote(MINT, 3, "q1").await.unwrap();
      assert_eq!(f.mint.count("mint/quote/bolt11"), 0);
    } else {
      let cancelled = deposit(2);
      cancelled.resume.signal.cancel();
      assert_eq!(w.deposit(cancelled).await, Err(WalletError::Cancelled));
      assert_eq!(f.mint.count("mint/quote/bolt11"), 0);
      w.deposit(deposit(3)).await.unwrap();
      assert_eq!(f.mint.count("mint/quote/bolt11"), 1);
    }
    assert_eq!(f.mint.count("mint/bolt11"), 1);
    assert!(w.get_pending_deposits().await.unwrap().is_empty());
  }
}

#[tokio::test]
async fn send_and_withdraw_return_real_proofs_and_reconcile_change_without_delete_events() {
  let f = Setup::new();
  let w = f.ready().await;
  w.deposit(deposit(16)).await.unwrap();
  assert_eq!(latest(w.balance()).unwrap()[MINT], 16);
  let encoded = w.send_token(2, Some(MINT.into())).await.unwrap();
  let sent = decode_token(&encoded).unwrap();
  assert_eq!(sent.total().unwrap(), 2);
  f.mint.verify(sent.proofs);
  assert_eq!(latest(w.total_balance()), 14);
  assert_eq!(latest(w.stale_token_count()), 1);
  assert_eq!(latest(w.history_count()), 2);
  let result = w.pay_invoice(MINT, "invoice").await.unwrap();
  assert_eq!(result.quote.payment_preimage.as_deref(), Some("test"));
  assert_eq!(sum_proofs(&result.change).unwrap(), 1);
  assert_eq!(latest(w.total_balance()), 10);
  assert_eq!(latest(w.stale_token_count()), 2);
  assert!(f.take().iter().all(|(_, event)| event.kind != 5));
  w.rollover().await.unwrap();
  assert_eq!(latest(w.total_balance()), 10);
  assert_eq!(latest(w.stale_tokens()).len(), 3);
  assert!(w.send_token(11, None).await.is_err());
  assert_eq!(latest(w.total_balance()), 10);
  w.cleanup_deleted_tokens().await.unwrap();
  assert_eq!(latest(w.stale_token_count()), 0);
  assert!(f.take().iter().any(|(_, event)| event.kind == 5));
  let received = f.issue(3, false).await;
  w.receive_token(received).await.unwrap();
  w.consolidate_tokens().await.unwrap();
  assert_eq!(latest(w.history()).unwrap().len(), 4);
  assert_eq!(latest(w.total_balance()), 13);
  assert_eq!(latest(w.token_count()), 1);
  assert!(w.couch().get_all().await.unwrap().is_empty());
  assert!(latest(w.couch_tokens()).is_empty());
}

#[tokio::test]
async fn rejected_exact_send_recovers_bearer_proofs_only_once_the_mint_reports_them_unspent() {
  let f = Setup::new();
  let w = f.ready().await;
  w.deposit(deposit(8)).await.unwrap();
  f.net.lock().reject = true;
  assert!(w.send_token(8, None).await.is_err());
  assert_eq!(latest(w.total_balance()), 0);
  let receipts = latest(w.couch_tokens());
  assert!(!receipts.is_empty());
  let secret = &receipts[0].proofs[0].secret;
  let y = ::cashu::dhke::hash_to_curve(secret.as_bytes()).unwrap();
  f.mint.answer(
    "checkstate",
    Ok(serde_json::json!({"states":[{"Y":y,"state":"PENDING"}]})),
  );
  f.net.lock().reject = false;
  f.take();
  assert!(w.recover_from_couch().await.is_err());
  assert_eq!(latest(w.couch_tokens()), receipts);
  assert!(f.take().is_empty());
  w.recover_from_couch().await.unwrap();
  assert_eq!(latest(w.total_balance()), 8);
  assert_eq!(latest(w.token_count()), 1);
  assert!(latest(w.couch_tokens()).is_empty());
  assert_eq!(f.take().len(), 1);
}

#[tokio::test]
async fn rejected_spend_keeps_intermediate_proofs_and_rolls_back_busy_state() {
  let f = Setup::new();
  let w = f.ready().await;
  w.deposit(deposit(8)).await.unwrap();
  f.net.lock().reject = true;
  assert!(w.send_token(3, None).await.is_err());
  let backup = latest(w.couch_tokens());
  assert_eq!(backup.len(), 3);
  assert!(backup.iter().any(|t| t.total() == Ok(3)));
  assert!(latest(w.error_state()).is_some());
  assert!(!latest(w.busy()));
  f.net.lock().reject = false;
  w.recover_from_couch().await.unwrap();
  assert!(latest(w.couch_tokens()).is_empty());
  assert!(latest(w.error_state()).is_none());
  assert_eq!(latest(w.total_balance()), 8);
  f.mint
    .answer("melt/bolt11", Err(WalletError::Mint("offline")));
  assert!(
    w.withdraw(WithdrawOptions {
      mint: MINT.into(),
      invoice: "invoice".into()
    })
    .await
    .is_err()
  );
  let backup = latest(w.couch_tokens());
  assert_eq!(backup.len(), 2);
  assert_eq!(backup[0].total(), backup[1].total());
  assert!(backup[1].total().unwrap() >= 5);
  f.mint.verify(backup[1].proofs.clone());
  assert!(!latest(w.busy()));
}

#[tokio::test]
async fn receiving_rejects_non_sat_before_mint_contact_and_expands_shortened_v2_keysets() {
  let mut f = Setup::new();
  let mut mint = FakeMint::new();
  let keyset = &mut Arc::get_mut(&mut mint).unwrap().keyset;
  keyset.id = Id::v2_from_data(&keyset.keys, &keyset.unit, keyset.input_fee_ppk, None);
  f.mint = mint;
  f.options.wallets = f.mint.provider();
  let w = f.ready().await;
  let mut invalid = token(1, "invalid");
  invalid.unit = "usd".into();
  assert!(w.receive_token(invalid).await.is_err());
  assert_eq!(f.mint.count("info"), 0);
  let token = f.issue(5, false).await;
  let encoded = encode_token(&token).unwrap();
  assert!(matches!(
    decode_token(&encoded),
    Err(WalletError::Invalid("unknown keyset"))
  ));
  w.receive_token(encoded.clone()).await.unwrap();
  assert_eq!(latest(w.total_balance()), 5);
  assert_eq!(
    latest(w.tokens()).unwrap()[0].proofs().unwrap()[0].id,
    f.mint.keyset.id.to_string()
  );
  let mut mismatch = token;
  mismatch.proofs[0].id = format!("01{}", "ff".repeat(32));
  let malformed = encode_token(&mismatch).unwrap();
  assert!(w.receive_token(malformed.as_str()).await.is_err());
  assert!(w.receive_token("bad").await.is_err());
}

#[tokio::test]
async fn wallet_nutzap_receive_uses_the_configured_private_key_and_records_redeemed_ids() {
  let f = Setup::new();
  let w = NutWallet::new(f.options.clone()).unwrap();
  w.create_wallet(CreateWalletOptions {
    private_key: Some(key()),
    ..config()
  })
  .await
  .unwrap();
  let token = f.issue(4, true).await;
  let zap = NutzapFactory::for_profile(w.pubkey(), token, None)
    .sign_with(signer())
    .await
    .unwrap();
  w.receive_nutzaps(zap.clone()).await.unwrap();
  assert_eq!(latest(w.total_balance()), 4);
  assert_eq!(
    get_history_redeemed(&latest(w.history()).unwrap()[0].event),
    [zap.id]
  );
}

#[tokio::test]
async fn cancelling_overlapping_operations_keeps_busy_until_the_last_future_drops() {
  let f = Setup::new();
  let w = f.ready().await;
  let mut busy = rx::latest(w.busy());
  assert_eq!(busy.next().await, Some(false));
  let release = Arc::new(tokio::sync::Notify::new());
  let op = || {
    let w = w.clone();
    let release = release.clone();
    tokio::spawn(async move {
      w.track(NutWalletOperation::Mint, async move {
        release.notified().await;
        Ok(())
      })
      .await
    })
  };
  let first = op();
  let second = op();
  assert_eq!(busy.next().await, Some(true));
  eventually(|| w.inner.state.lock().running.get(&NutWalletOperation::Mint) == Some(&2)).await;
  first.abort();
  assert!(first.await.unwrap_err().is_cancelled());
  assert!(latest(w.busy()));
  release.notify_one();
  second.await.unwrap().unwrap();
  assert_eq!(busy.next().await, Some(false));
}

#[tokio::test]
async fn invalid_owners_locked_signers_and_empty_wallet_configuration_do_not_start_the_loader() {
  let mut f = Setup::new();
  let original = f.options.pubkey.clone();
  f.options.pubkey.clear();
  assert!(
    NutWallet::create(f.options.clone(), config())
      .await
      .is_err()
  );
  f.options.pubkey = original;
  assert!(
    NutWallet::create(f.options.clone(), Default::default())
      .await
      .is_err()
  );
  f.options.signer = Arc::new(RefusingSigner(None));
  let wallet = NutWallet::new(f.options).unwrap();
  assert!(wallet.create_wallet(config()).await.is_err());
  assert_eq!(latest(wallet.status()), WalletStatus::Idle);
  assert!(!latest(wallet.busy()));
  assert!(f.net.lock().subscriptions.is_empty());
}

#[tokio::test]
async fn stopping_during_synchronous_loader_notifications_discards_late_subscriptions() {
  let mut f = Setup::new();
  let active = Arc::new(Mutex::new(None::<NutWallet>));
  let stop = active.clone();
  f.options.relays = Some(
    rx::of(vec![A.to_owned()])
      .map(move |relays| {
        if let Some(wallet) = stop.lock().take() {
          wallet.stop();
        }
        relays
      })
      .into_cloneable_boxed()
      .into(),
  );
  let w = f.ready().await;
  assert_eq!(latest(w.relays()), [A]);
  *active.lock() = Some(w.clone());
  w.start().await;
  assert_eq!(latest(w.status()), WalletStatus::Idle);
  assert!(w.session.lock().is_none());
}

#[tokio::test]
async fn invalid_mints_invoice_overflow_and_missing_storage_stop_before_swap() {
  let mut f = Setup::new();
  let w = f.ready().await;
  assert!(w.send_token(4, Some("bad".into())).await.is_err());
  assert!(w.receive_token(Token::new("bad", vec![])).await.is_err());
  assert!(w.create_mint_quote("bad", 1, None).await.is_err());
  assert!(
    w.wait_for_mint_quote("bad", "q1", Default::default())
      .await
      .is_err()
  );
  assert!(w.pay_invoice("bad", "invoice").await.is_err());
  f.mint
    .answer("melt/quote/bolt11", Err(WalletError::Timeout));
  assert_eq!(
    w.pay_invoice(MINT, "invoice").await,
    Err(WalletError::Timeout)
  );
  f.mint.answer(
    "melt/quote/bolt11",
    Ok(serde_json::json!({"quote":"overflow","unit":"sat","amount":u64::MAX,"fee_reserve":1})),
  );
  assert_eq!(
    w.pay_invoice(MINT, "invoice").await,
    Err(WalletError::Mint("melt amount overflow"))
  );
  f.options.couch = Couch::with_storage(|| None);
  let w = NutWallet::new(f.options.clone()).unwrap();
  assert_eq!(w.send_token(4, None).await, Err(WalletError::Locked));
  assert_eq!(
    w.receive_token(token(1, "incoming")).await,
    Err(WalletError::Locked)
  );
  assert_eq!(
    w.pay_invoice(MINT, "invoice").await,
    Err(WalletError::Locked)
  );
  assert_eq!(f.mint.count("swap"), 0);
  assert_eq!(f.mint.count("melt/bolt11"), 0);
  assert!(f.take().is_empty());
}

#[tokio::test]
async fn deposit_failure_paths_do_not_request_issuance() {
  for recover in [true, false] {
    let mut f = Setup::new();
    if recover {
      f.options.recovery = Some(RecoveryStore::memory());
    }
    let wallet = f.ready().await;
    assert!(wallet.create_mint_quote(MINT, 0, None).await.is_err());
    assert!(wallet.deposit(deposit(0)).await.is_err());
    if recover {
      assert!(wallet.redeem_mint_quote("bad", 3, "q1").await.is_err());
      f.mint
        .answer("mint/quote/bolt11/q1", Err(WalletError::Timeout));
      assert_eq!(
        wallet.redeem_mint_quote(MINT, 3, "q1").await,
        Err(WalletError::Timeout)
      );
      assert!(wallet.redeem_mint_quote(MINT, 9, "q1").await.is_err());
      let pending = wallet.create_mint_quote(MINT, 3, None).await.unwrap();
      let storage = f.options.recovery.as_ref().unwrap();
      for item in storage.keys().await.unwrap() {
        storage.set_item(&item, "corrupt").await.unwrap();
      }
      assert!(wallet.get_pending_deposits().await.is_err());
      assert!(wallet.redeem_mint_quote(MINT, 3, pending).await.is_err());
    } else {
      let mut input = deposit(3);
      input.resume.on_quote = Some(Arc::new(|_| {
        Box::pin(async { Err(WalletError::Cancelled) })
      }));
      assert_eq!(wallet.deposit(input).await, Err(WalletError::Cancelled));
      f.mint
        .answer("mint/quote/bolt11/q1", Err(WalletError::Timeout));
      assert_eq!(wallet.deposit(deposit(3)).await, Err(WalletError::Timeout));
    }
    assert_eq!(f.mint.count("mint/bolt11"), 0);
    assert!(!latest(wallet.busy()));
    assert!(f.take().is_empty());
  }
}

#[tokio::test]
async fn account_switch_during_mint_load_cannot_split_a_payment_across_couches() {
  for operation in ["withdraw", "send", "receive"] {
    let mut f = Setup::new();
    let owner = RecoveryStore::memory();
    let switched = RecoveryStore::memory();
    let active = Arc::new(Mutex::new(owner.clone()));
    let read = active.clone();
    f.options.couch = Couch::with_storage(move || Some(read.lock().clone()));
    let mint = f.mint.clone();
    let next = switched.clone();
    f.options.wallets = CashuWalletProvider::new(move |_| {
      *active.lock() = next.clone();
      let mint = mint.clone();
      async move { Ok(mint.wallet().await) }
    });
    let wallet = f.ready().await;
    let token = f.issue(8, false).await;
    let event = WalletTokenFactory::create(token.clone(), vec![])
      .with_signer(signer())
      .sign_cached()
      .await
      .unwrap();
    if operation != "receive" {
      wallet.event_store().add_cached(event).unwrap();
    }
    f.net.lock().reject = true;
    if operation == "receive" {
      assert!(wallet.receive_token(token).await.is_err());
    } else if operation == "withdraw" {
      assert!(wallet.pay_invoice(MINT, "invoice").await.is_err());
    } else {
      assert!(wallet.send_token(3, Some(MINT.into())).await.is_err());
    }
    let saved = Couch::new(owner).get_all().await.unwrap();
    assert_eq!(saved.len(), if operation == "receive" { 1 } else { 3 });
    assert_eq!(saved[0].total(), Ok(8));
    assert!(switched.keys().await.unwrap().is_empty());
    assert!(latest(wallet.couch_tokens()).is_empty());
  }
}

#[tokio::test]
async fn spend_failures_keep_saved_inputs_and_release_the_wallet() {
  for withdraw in [false, true] {
    for fail in [1, 2, 3, 4, 5, 6, 7] {
      let mut f = Setup::new();
      f.options.couch = FailingWrite::couch(fail);
      let wallet = f.ready().await;
      let token = f.issue(8, false).await;
      let event = WalletTokenFactory::create(token, vec![])
        .with_signer(signer())
        .sign_cached()
        .await
        .unwrap();
      wallet.event_store().add_cached(event).unwrap();
      if fail == 7 {
        f.mint.answer("swap", Err(WalletError::Timeout));
      }
      let outcome = if withdraw {
        wallet.pay_invoice(MINT, "invoice").await.map(drop)
      } else {
        wallet.send_token(3, None).await.map(drop)
      };
      assert_eq!(
        outcome,
        Err(if fail == 7 {
          WalletError::Timeout
        } else {
          WalletError::Storage
        })
      );
      let saved = wallet.couch().get_all().await.unwrap();
      assert_eq!(latest(wallet.couch_tokens()), saved);
      assert_eq!(
        saved.len(),
        match fail {
          1 => 0,
          3 | 5 => 2,
          4 => 3,
          _ => 1,
        }
      );
      assert!(!latest(wallet.busy()));
      assert_eq!(f.mint.count("swap"), usize::from(fail != 1));
      if fail < 4 || fail == 7 {
        assert!(f.take().is_empty());
      }
    }
  }
}

#[tokio::test]
async fn locked_authorizations_never_begin_a_send_or_melt() {
  let mut f = Setup::new();
  f.options.signer = Arc::new(RefusingSigner(None));
  let wallet = NutWallet::new(f.options.clone()).unwrap();
  assert!(wallet.send_token(4, None).await.is_err());
  assert!(wallet.pay_invoice(MINT, "invoice").await.is_err());
  assert_eq!(f.mint.count("swap"), 0);
  assert_eq!(f.mint.count("melt/bolt11"), 0);
  assert!(wallet.couch().get_all().await.unwrap().is_empty());
}

#[tokio::test]
async fn malformed_bearer_metadata_is_rejected_before_delivery() {
  let f = Setup::new();
  let wallet = f.ready().await;
  let mut input = f.issue(4, false).await;
  input.proofs[0]
    .extra
    .insert("p2pk_e".into(), serde_json::json!("malformed"));
  let event = WalletTokenFactory::create(input, vec![])
    .with_signer(signer())
    .sign_cached()
    .await
    .unwrap();
  wallet.event_store().add_cached(event.clone()).unwrap();
  assert!(wallet.send_token(4, None).await.is_err());
  assert_eq!(latest(wallet.couch_tokens()).len(), 1);
  assert!(wallet.event_store().has_event(&event.id));
  assert!(f.take().is_empty());
}

#[tokio::test]
async fn indexed_storage_can_clean_up_after_a_failed_first_write() {
  let storage = FailingWrite::storage(1);
  let couch = IndexedDbCouch::with_storage(storage.clone());
  assert_eq!(
    couch.store(&token(1, "saved")).await.err(),
    Some(WalletError::Storage)
  );
  let receipt = couch.store(&token(1, "saved")).await.unwrap();
  assert_eq!(storage.keys().await.unwrap().len(), 1);
  receipt.clear().await.unwrap();
  assert!(storage.keys().await.unwrap().is_empty());
}
