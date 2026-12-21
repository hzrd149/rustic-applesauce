use super::{NutWallet, RelayStatusInfo, TokenRelayCoverage, compute_token_relay_coverage};
use crate::{
  helpers::CachedEvent,
  relay::{RelayIdentity, RelayStatuses},
  rx::{self, ObservableExt, Rx},
  wallet::{
    CashuWallet, CashuWalletProvider, Token, WalletError, WalletResult,
    casts::{Wallet, WalletHistory, WalletToken},
    models::{self, WalletBalance},
    normalize_mint_url,
  },
};
use indexmap::IndexMap;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::{
  collections::{BTreeMap, HashMap},
  sync::Arc,
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WalletStatus {
  #[default]
  Idle,
  Loading,
  Ready,
  Missing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum NutWalletOperation {
  Create,
  Unlock,
  Lock,
  Send,
  Receive,
  MintQuote,
  Mint,
  Melt,
  Consolidate,
  Rollover,
  Cleanup,
  Recover,
  Sync,
  SetMints,
  SetRelays,
}
#[derive(Default)]
pub(super) struct RuntimeState {
  pub started: bool,
  pub loaded: bool,
  pub loading: bool,
  pub syncing: bool,
  pub running: BTreeMap<NutWalletOperation, usize>,
  pub error: Option<WalletError>,
  pub support: IndexMap<String, bool>,
  pub couch_tokens: Vec<Token>,
}

#[derive(Clone)]
pub struct Mint {
  pub url: String,
  provider: CashuWalletProvider,
}
impl Mint {
  pub async fn wallet(&self) -> WalletResult<Arc<CashuWallet>> {
    self.provider.get(&self.url).await
  }
}
pub(super) type MintInstances = Arc<Mutex<HashMap<String, Arc<Mint>>>>;

impl NutWallet {
  fn observe<T>(&self, select: impl Fn(&RuntimeState) -> T + Clone + Send + Sync + 'static) -> Rx<T>
  where
    T: Clone + PartialEq + Send + 'static,
  {
    let state = self.inner.state.clone();
    self
      .inner
      .changed
      .clone()
      .map(move |()| select(&state.lock()))
      .distinct_until_changed()
      .into_cloneable_boxed()
  }

  pub fn status(&self) -> Rx<WalletStatus> {
    self
      .observe(|state| (state.started, state.loaded))
      .combine_latest(self.wallet().start_with([None]))
      .map(|((started, loaded), wallet)| {
        if !started {
          WalletStatus::Idle
        } else if !loaded {
          WalletStatus::Loading
        } else if wallet.is_some() {
          WalletStatus::Ready
        } else {
          WalletStatus::Missing
        }
      })
      .into_cloneable_boxed()
  }
  pub fn loading_state(&self) -> Rx<bool> {
    self.observe(|state| state.loading)
  }
  pub fn syncing_state(&self) -> Rx<bool> {
    self.observe(|state| state.syncing)
  }
  pub fn error_state(&self) -> Rx<Option<WalletError>> {
    self.observe(|state| state.error.clone())
  }
  pub fn operations_state(&self) -> Rx<BTreeMap<NutWalletOperation, bool>> {
    self.observe(|state| state.running.iter().map(|(op, n)| (*op, *n > 0)).collect())
  }
  pub fn busy(&self) -> Rx<bool> {
    self.observe(|state| state.running.values().any(|n| *n > 0))
  }
  pub fn negentropy_support(&self) -> Rx<IndexMap<String, bool>> {
    self.observe(|state| state.support.clone())
  }
  pub fn couch_tokens(&self) -> Rx<Vec<Token>> {
    self.observe(|state| state.couch_tokens.clone())
  }
  pub fn relay_status(&self) -> Rx<Vec<RelayStatusInfo>> {
    self
      .relays()
      .combine_latest(
        self
          .pool()
          .status
          .clone()
          .start_with([RelayStatuses::new()]),
      )
      .combine_latest(self.negentropy_support())
      .map(|((urls, status), support)| {
        urls
          .into_iter()
          .map(|url| {
            let id = RelayIdentity::try_new(&url).ok();
            let current = id.as_ref().and_then(|id| status.get(id));
            let negentropy = support
              .get(&url)
              .or_else(|| support.get(id.as_ref()?.as_str()))
              .copied();
            RelayStatusInfo {
              url,
              negentropy,
              connected: current.is_some_and(|s| s.connected),
              ready: current.is_some_and(|s| s.ready),
              authenticated: current.is_some_and(|s| s.authenticated),
            }
          })
          .collect()
      })
      .into_cloneable_boxed()
  }
  // The cast emits undefined until a wallet is available. Keep that
  // distinct from a loaded wallet with no history or spendable proofs.
  fn wallet_view<T: Clone + Send + Sync + 'static>(
    &self,
    project: fn(&Wallet) -> Rx<T>,
  ) -> Rx<Option<T>> {
    rx::switch_map(self.wallet(), move |wallet| match wallet {
      Some(wallet) => project(&wallet).map(Some).into_cloneable_boxed(),
      None => rx::of(None),
    })
  }
  pub fn balance(&self) -> Rx<Option<WalletBalance>> {
    self.wallet_view(Wallet::balance)
  }
  pub fn total_balance(&self) -> Rx<u128> {
    self
      .balance()
      .map(|balance| balance.into_iter().flat_map(BTreeMap::into_values).sum())
      .into_cloneable_boxed()
  }
  pub fn tokens(&self) -> Rx<Option<Vec<WalletToken>>> {
    self.wallet_view(Wallet::tokens)
  }
  pub fn token_count(&self) -> Rx<usize> {
    self
      .tokens()
      .map(|v| v.as_deref().map_or(0, <[_]>::len))
      .into_cloneable_boxed()
  }
  pub fn history(&self) -> Rx<Option<Vec<WalletHistory>>> {
    self.wallet_view(Wallet::history)
  }
  pub fn history_count(&self) -> Rx<usize> {
    self
      .history()
      .map(|v| v.as_deref().map_or(0, <[_]>::len))
      .into_cloneable_boxed()
  }
  pub fn stale_tokens(&self) -> Rx<Vec<CachedEvent>> {
    models::wallet_deleted_tokens_model(self.event_store(), self.pubkey())
  }
  pub fn stale_token_count(&self) -> Rx<usize> {
    self.stale_tokens().map(|v| v.len()).into_cloneable_boxed()
  }
  pub fn wallet_relays(&self) -> Rx<Option<Vec<String>>> {
    rx::switch_map(self.wallet(), |wallet| match wallet {
      Some(wallet) => wallet.relays_stream(),
      None => rx::of(None),
    })
  }
  pub fn token_relay_coverage(&self) -> Rx<TokenRelayCoverage> {
    self
      .tokens()
      .combine_latest(self.wallet_relays().start_with([None]))
      .map(|(tokens, relays)| {
        compute_token_relay_coverage(&tokens.unwrap_or_default(), &relays.unwrap_or_default())
      })
      .into_cloneable_boxed()
  }
  pub fn unlocked(&self) -> Rx<bool> {
    rx::switch_map(self.wallet(), |wallet| match wallet {
      Some(wallet) => wallet.unlocked_stream(),
      None => rx::of(false),
    })
    .distinct_until_changed()
    .into_cloneable_boxed()
  }
  pub fn mint_urls(&self) -> Rx<Option<Vec<String>>> {
    rx::switch_map(self.wallet(), |wallet| match wallet {
      Some(wallet) => wallet.mints_stream(),
      None => rx::of(None),
    })
  }
  pub fn mints(&self) -> Rx<Vec<Arc<Mint>>> {
    let wallets = self.inner.wallets.clone();
    let mints = self.inner.mints.clone();
    let source = self
      .mint_urls()
      .map(Option::unwrap_or_default)
      .distinct_until_changed()
      .map(move |urls| {
        let urls = urls
          .iter()
          .map(|url| normalize_mint_url(url).unwrap_or_else(|_| url.clone()))
          .collect::<Vec<_>>();
        wallets.retain(&urls);
        let mut map = mints.lock();
        map.retain(|url, _| urls.contains(url));
        urls
          .into_iter()
          .map(|url| {
            map
              .entry(url.clone())
              .or_insert_with(|| {
                Arc::new(Mint {
                  url,
                  provider: wallets.clone(),
                })
              })
              .clone()
          })
          .collect()
      })
      .into_cloneable_boxed();
    rx::share_replay(source, 1, true)
  }
}
