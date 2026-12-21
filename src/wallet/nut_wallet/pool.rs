use std::{fmt::Debug, future::Future, sync::Arc, time::Duration};

use super::NutWallet;
use crate::{
  Event,
  helpers::{get_outboxes, merge_relay_sets},
  loaders::{SyncLoaderMethods, SyncLoaderOptions},
  relay::{PublishResponse, RelayFactory, RelayPool, RelayStatuses, TypedRelaySocket},
  rx::{self, Rx},
  store::EventStore,
  wallet::{
    WALLET_HISTORY_KIND, WALLET_KIND, WALLET_TOKEN_KIND, WalletError, WalletLoaderOptions,
    WalletResult, WalletSubscription, casts::WalletToken, get_wallet_relays, models,
  },
};
use futures_util::future::BoxFuture;
use indexmap::IndexMap;

type Loader = Arc<dyn Fn(EventStore, String, Rx<Vec<String>>) -> WalletLoaderOptions + Send + Sync>;
type Publisher = Arc<
  dyn Fn(Vec<String>, Event) -> BoxFuture<'static, WalletResult<Vec<PublishResponse>>>
    + Send
    + Sync,
>;

#[derive(Clone)]
pub struct WalletPool {
  pub status: Rx<RelayStatuses>,
  pub(super) load: Loader,
  publish: Publisher,
}
impl WalletPool {
  pub fn with_methods<F, Fut>(
    methods: SyncLoaderMethods,
    subscription: WalletSubscription,
    status: Rx<RelayStatuses>,
    publish: F,
  ) -> Self
  where
    F: Fn(Vec<String>, Event) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = WalletResult<Vec<PublishResponse>>> + Send + 'static,
  {
    Self {
      status,
      load: Arc::new(move |store, key, relays| {
        WalletLoaderOptions::with_methods(
          SyncLoaderOptions::new(methods.clone(), store),
          subscription.clone(),
          key,
          relays,
        )
      }),
      publish: Arc::new(move |targets, event| Box::pin(publish(targets, event))),
    }
  }
  pub async fn publish(
    &self,
    targets: Vec<String>,
    event: Event,
  ) -> WalletResult<Vec<PublishResponse>> {
    (self.publish)(targets, event).await
  }
}
impl<F: RelayFactory> From<RelayPool<F>> for WalletPool
where
  <F::Socket as TypedRelaySocket>::ParentEvent: Debug + Sync,
{
  fn from(pool: RelayPool<F>) -> Self {
    let loader = pool.clone();
    Self {
      status: pool.status(),
      load: Arc::new(move |store, key, relays| {
        WalletLoaderOptions::new(loader.clone(), store, key, relays)
      }),
      publish: Arc::new(move |targets, event| {
        let pool = pool.clone();
        Box::pin(async move {
          pool
            .publish(targets, event)
            .await
            .map_err(|_| WalletError::Publish)
        })
      }),
    }
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RelayStatusInfo {
  pub url: String,
  pub connected: bool,
  pub ready: bool,
  pub authenticated: bool,
  pub negentropy: Option<bool>,
}
#[derive(Clone)]
pub struct TokenCoverage {
  pub token: WalletToken,
  pub seen: Vec<String>,
  pub stored: Vec<String>,
  pub missing: Vec<String>,
}
#[derive(Clone)]
pub struct TokenRelayCoverage {
  pub relays: Vec<String>,
  pub total: usize,
  pub per_relay: IndexMap<String, usize>,
  pub tokens: Vec<TokenCoverage>,
}
pub fn compute_token_relay_coverage(
  tokens: &[WalletToken],
  wallet_relays: &[String],
) -> TokenRelayCoverage {
  let mut relays = merge_relay_sets(wallet_relays);
  if relays.is_empty() {
    relays = merge_relay_sets(tokens.iter().flat_map(|token| token.seen()));
  }
  let mut per_relay: IndexMap<_, _> = relays.iter().map(|url| (url.clone(), 0)).collect();
  let tokens = tokens
    .iter()
    .map(|token| {
      let seen = merge_relay_sets(token.seen());
      let mut stored = vec![];
      let mut missing = vec![];
      for (url, count) in &mut per_relay {
        if seen.contains(url) {
          *count += 1;
          stored.push(url.clone());
        } else {
          missing.push(url.clone());
        }
      }
      TokenCoverage {
        token: token.clone(),
        seen,
        stored,
        missing,
      }
    })
    .collect::<Vec<_>>();
  TokenRelayCoverage {
    relays,
    total: tokens.len(),
    per_relay,
    tokens,
  }
}

#[derive(Clone)]
pub(super) struct PublisherContext {
  pub key: String,
  pub store: EventStore,
  pub pool: WalletPool,
  pub fallback: Vec<String>,
}
impl PublisherContext {
  fn resolve(&self, extra: Option<Vec<String>>) -> Vec<String> {
    let wallet = self
      .store
      .get_replaceable(WALLET_KIND, &self.key, None)
      .and_then(|event| {
        get_wallet_relays(&mut models::cached_event(&self.store, event)).map(<[_]>::to_vec)
      });
    let outboxes = self
      .store
      .get_replaceable(10002, &self.key, None)
      .as_ref()
      .map(get_outboxes);
    merge_relay_sets(
      [extra, wallet, outboxes, Some(self.fallback.clone())]
        .into_iter()
        .flatten()
        .flatten(),
    )
  }
  pub async fn publish(&self, event: Event, extra: Option<Vec<String>>) -> WalletResult<()> {
    if event.pubkey != self.key {
      return Err(WalletError::Signer);
    }
    let targets = self.resolve(extra);
    if targets.is_empty() {
      return Err(WalletError::Invalid("no relays to publish to"));
    }
    self.send(&event, targets).await
  }
  async fn send(&self, event: &Event, targets: Vec<String>) -> WalletResult<()> {
    let responses = self.pool.publish(targets, event.clone()).await?;
    let mut accepted = false;
    for response in responses.into_iter().filter(|reply| reply.ok) {
      accepted = true;
      self.store.mark_seen(&event.id, response.from.as_str());
    }
    if !accepted {
      return Err(WalletError::Publish);
    }
    Ok(())
  }
}
impl NutWallet {
  pub(super) fn encrypted_events(&self) -> Vec<Event> {
    let store = self.event_store();
    let mut events = store
      .get_replaceable(WALLET_KIND, self.pubkey(), None)
      .into_iter()
      .collect::<Vec<_>>();
    events.extend(store.get_by_filters(&[models::filter(
      self.pubkey(),
      vec![WALLET_TOKEN_KIND, WALLET_HISTORY_KIND],
    )]));
    events
  }
  fn backup_events(&self) -> Vec<Event> {
    let mut all = self.encrypted_events();
    let mut filter = models::filter(self.pubkey(), vec![5]);
    filter.tags.insert(
      "#k".into(),
      [WALLET_KIND, WALLET_TOKEN_KIND, WALLET_HISTORY_KIND]
        .map(|kind| kind.to_string())
        .to_vec(),
    );
    all.extend(self.event_store().get_by_filters(&[filter]));
    all
  }

  pub(super) async fn sync(&self, backup: bool) -> WalletResult<()> {
    let relays = first_list(self.relays());
    let (events, relays) = if backup {
      // The loader may deliver more events while the relay list resolves.
      let relays = relays.await;
      (self.backup_events(), relays)
    } else {
      let tokens = rx::defined(self.tokens());
      let (tokens, relays) = futures_util::future::join(first_list(tokens), relays).await;
      if tokens.is_empty() {
        return Ok(());
      }
      (
        tokens
          .into_iter()
          .map(|token| token.event.clone())
          .collect(),
        relays,
      )
    };
    let relays = merge_relay_sets(relays);
    if !backup && relays.is_empty() {
      return Err(WalletError::Invalid("no relays for token sync"));
    }
    for event in events {
      let seen = merge_relay_sets(self.event_store().get_seen_relays(&event.id));
      let missing = relays
        .iter()
        .filter(|url| !backup || !seen.contains(url))
        .cloned()
        .collect::<Vec<_>>();
      if !missing.is_empty() && self.inner.publisher.send(&event, missing).await.is_err() {
        self.log("wallet backup failed");
      }
    }
    Ok(())
  }
}

async fn first_list<T: Send + 'static>(source: Rx<Vec<T>>) -> Vec<T> {
  tokio::time::timeout(Duration::from_secs(5), rx::first_value_from(source))
    .await
    .ok()
    .and_then(Result::ok)
    .unwrap_or_default()
}
