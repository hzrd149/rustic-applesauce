use std::{ops::Deref, sync::Arc};

use indexmap::IndexSet;
use nostr::SecretKey;
use parking_lot::RwLock;
use serde_json::Value;

use super::{
  WalletResult,
  helpers::*,
  models::{self, WalletBalance},
};
use crate::{
  Event, Filter,
  casts::{Cast, CastError, EventCast, User, cast_event, cast_user},
  helpers::{AddressPointer, CachedEvent, set_parent_event_store},
  rx::{self, ObservableExt, Observer, Rx, Subject},
  signers::Signer,
  store::{EventLookup, EventStore},
};

#[derive(Clone)]
pub struct WalletCast<const K: u64> {
  base: EventCast,
  detached: Arc<RwLock<CachedEvent>>,
  changed: Subject<()>,
}
pub type Wallet = WalletCast<WALLET_KIND>;
pub type WalletHistory = WalletCast<WALLET_HISTORY_KIND>;
pub type WalletToken = WalletCast<WALLET_TOKEN_KIND>;
pub type NutzapInfo = WalletCast<NUTZAP_INFO_KIND>;
pub type Nutzap = WalletCast<NUTZAP_KIND>;
pub type MintInfo = WalletCast<CASHU_MINT_INFO_KIND>;
pub type MintRecommendation = WalletCast<MINT_RECOMMENDATION_KIND>;

impl<const K: u64> Deref for WalletCast<K> {
  type Target = EventCast;
  fn deref(&self) -> &Self::Target {
    &self.base
  }
}

impl<const K: u64> Cast for WalletCast<K> {
  fn new(event: Event, store: &EventStore) -> Result<Self, CastError> {
    Self::new(event, store)
  }
  fn base_mut(&mut self) -> &mut EventCast {
    &mut self.base
  }
}

fn valid_kind(kind: u64, event: &Event) -> bool {
  match kind {
    WALLET_KIND => is_valid_wallet(event),
    WALLET_TOKEN_KIND => is_valid_wallet_token(event),
    WALLET_HISTORY_KIND => is_valid_wallet_history(event),
    NUTZAP_INFO_KIND => is_valid_nutzap_info(event),
    NUTZAP_KIND => is_valid_nutzap(event),
    CASHU_MINT_INFO_KIND => is_valid_cashu_mint_info(event),
    MINT_RECOMMENDATION_KIND => is_valid_mint_recommendation(event),
    _ => false,
  }
}

impl<const K: u64> WalletCast<K> {
  pub fn new(event: Event, store: &EventStore) -> Result<Self, CastError> {
    if !valid_kind(K, &event) {
      return Err(CastError::InvalidEvent(format!(
        "invalid wallet event for kind {K}"
      )));
    }
    // Detached casts must stay usable without inserting an event into a
    // consumer's store. An attached cast reads the latest store metadata.
    let detached = Arc::new(RwLock::new(CachedEvent::new(event.clone())));
    let changed = Subject::<()>::shared();
    let notify = changed.clone();
    let local = Arc::downgrade(&detached);
    set_parent_event_store(&mut detached.write(), move |event| {
      if let Some(local) = local.upgrade() {
        *local.write() = event.clone();
        let _ = notify.clone().on_next(());
      }
    });
    Ok(Self {
      base: EventCast::new(event, store),
      detached,
      changed,
    })
  }
  fn cached(&self) -> CachedEvent {
    snapshot(&self.store, &self.detached)
  }
  fn watch<T: Clone + Send + Sync + 'static>(
    &self,
    key: &'static str,
    read: fn(&mut CachedEvent) -> T,
  ) -> Rx<T> {
    self.reference(key, |store| {
      let id = self.event.id.clone();
      let updates = store
        .updates()
        .filter(move |event| event.id == id)
        .map(|_| ())
        .into_cloneable_boxed();
      let store = store.clone();
      let local = self.detached.clone();
      rx::merge([updates, self.changed.clone().into_cloneable_boxed()])
        .start_with([()])
        .map(move |_| read(&mut snapshot(&store, &local)))
        .into_cloneable_boxed()
    })
  }
}
fn snapshot(store: &EventStore, local: &RwLock<CachedEvent>) -> CachedEvent {
  let detached = local.read().clone();
  store
    .get_cached_event(&detached.id)
    .filter(|event| **event == *detached)
    .unwrap_or(detached)
}
fn cast_timeline<C: Cast>(store: &EventStore, source: Rx<Vec<Event>>) -> Rx<Vec<C>> {
  let store = store.clone();
  source
    .map(move |events| {
      events
        .into_iter()
        .filter_map(|event| cast_event(event, &store).ok())
        .collect()
    })
    .into_cloneable_boxed()
}
fn cast_cached<C: Cast>(store: &EventStore, source: Rx<Vec<CachedEvent>>) -> Rx<Vec<C>> {
  cast_timeline(
    store,
    source
      .map(|events| events.into_iter().map(CachedEvent::into_event).collect())
      .into_cloneable_boxed(),
  )
}
impl Wallet {
  pub fn mints(&self) -> Option<Vec<String>> {
    get_wallet_mints(&mut self.cached()).map(<[_]>::to_vec)
  }
  pub fn relays(&self) -> Option<Vec<String>> {
    get_wallet_relays(&mut self.cached()).map(<[_]>::to_vec)
  }
  pub fn private_key(&self) -> Option<SecretKey> {
    get_wallet_private_key(&mut self.cached()).cloned()
  }
  pub fn unlocked(&self) -> bool {
    is_wallet_unlocked(&self.cached())
  }
  pub async fn unlock(&self, signer: &dyn Signer) -> WalletResult<UnlockedWallet> {
    unlock_wallet(&mut self.cached(), signer).await
  }
  pub fn lock(&self) {
    lock_wallet(&mut self.cached())
  }
  pub fn unlocked_stream(&self) -> Rx<bool> {
    self.watch("wallet:unlocked", |event| is_wallet_unlocked(event))
  }
  pub fn mints_stream(&self) -> Rx<Option<Vec<String>>> {
    self.watch("wallet:mints", |event| {
      get_wallet_mints(event).map(<[_]>::to_vec)
    })
  }
  pub fn relays_stream(&self) -> Rx<Option<Vec<String>>> {
    self.watch("wallet:relays", |event| {
      get_wallet_relays(event).map(<[_]>::to_vec)
    })
  }
  pub fn private_key_stream(&self) -> Rx<Option<SecretKey>> {
    self.watch("wallet:private-key", |event| {
      get_wallet_private_key(event).cloned()
    })
  }
  pub fn balance(&self) -> Rx<WalletBalance> {
    self.reference("wallet:balance", |store| {
      models::wallet_balance_model(store, &self.event.pubkey)
    })
  }
  pub fn tokens(&self) -> Rx<Vec<WalletToken>> {
    self.reference("wallet:tokens", |store| {
      cast_cached(
        store,
        models::wallet_tokens_model(store, &self.event.pubkey, None),
      )
    })
  }
  pub fn history(&self) -> Rx<Vec<WalletHistory>> {
    self.reference("wallet:history", |store| {
      cast_cached(
        store,
        models::wallet_history_model(store, &self.event.pubkey, None),
      )
    })
  }
  pub fn backups(&self) -> Rx<Vec<Event>> {
    self.reference("wallet:backups", |store| {
      models::timeline(
        store,
        &[models::filter(&self.event.pubkey, vec![WALLET_BACKUP_KIND])],
      )
    })
  }
  pub fn received(&self) -> Rx<Vec<String>> {
    self.reference("wallet:received", |store| {
      models::received_nutzaps_model(store, &self.event.pubkey)
    })
  }
}

fn deleted(event: &mut CachedEvent) -> Vec<String> {
  let mut ids: IndexSet<String> = get_token_deleted_ids(event).into_iter().collect();
  if let Some(details) = get_token_content(event) {
    ids.extend(details.del.iter().cloned());
  }
  ids.into_iter().collect()
}
impl WalletToken {
  pub fn meta(&self) -> Option<TokenContent> {
    get_token_content(&mut self.cached()).cloned()
  }
  pub fn proofs(&self) -> Option<Vec<StoredProof>> {
    self.meta().map(|details| details.proofs)
  }
  pub fn mint(&self) -> Option<String> {
    self.meta().map(|details| details.mint)
  }
  pub fn amount(&self) -> Option<u64> {
    get_token_proofs_total(&mut self.cached())
  }
  pub fn deleted(&self) -> Vec<String> {
    deleted(&mut self.cached())
  }
  pub fn unlocked(&self) -> bool {
    is_token_content_unlocked(&mut self.cached())
  }
  pub async fn unlock(&self, signer: &dyn Signer) -> WalletResult<TokenContent> {
    unlock_token_content(&mut self.cached(), signer)
      .await
      .cloned()
  }
  pub fn lock(&self) {
    lock_token_content(&mut self.cached())
  }
  pub fn meta_stream(&self) -> Rx<TokenContent> {
    rx::defined(self.watch("wallet-token:meta", |event| {
      get_token_content(event).cloned()
    }))
  }
  pub fn mint_stream(&self) -> Rx<String> {
    self
      .meta_stream()
      .map(|details| details.mint)
      .into_cloneable_boxed()
  }
  pub fn proofs_stream(&self) -> Rx<Vec<StoredProof>> {
    self
      .meta_stream()
      .map(|details| details.proofs)
      .into_cloneable_boxed()
  }
  pub fn amount_stream(&self) -> Rx<u128> {
    self
      .proofs_stream()
      .map(|proofs| proofs.iter().map(|p| u128::from(p.amount)).sum())
      .into_cloneable_boxed()
  }
  pub fn deleted_stream(&self) -> Rx<Vec<String>> {
    self.watch("wallet-token:deleted", deleted)
  }
}
impl WalletHistory {
  pub fn meta(&self) -> Option<HistoryContent> {
    get_history_content(&mut self.cached()).cloned()
  }
  pub fn direction(&self) -> Option<HistoryDirection> {
    self.meta().map(|details| details.direction)
  }
  pub fn amount(&self) -> Option<u64> {
    self.meta().map(|details| details.amount)
  }
  pub fn redeemed(&self) -> Vec<String> {
    get_history_redeemed(&self.event)
  }
  pub fn unlocked(&self) -> bool {
    is_history_content_unlocked(&mut self.cached())
  }
  pub async fn unlock(&self, signer: &dyn Signer) -> WalletResult<HistoryContent> {
    unlock_history_content(&mut self.cached(), signer)
      .await
      .cloned()
  }
  pub fn lock(&self) {
    lock_history_content(&mut self.cached())
  }
  pub fn meta_stream(&self) -> Rx<Option<HistoryContent>> {
    self.watch("wallet-history:meta", |event| {
      get_history_content(event).cloned()
    })
  }
  pub fn amount_stream(&self) -> Rx<Option<u64>> {
    self
      .meta_stream()
      .map(|meta| meta.map(|details| details.amount))
      .into_cloneable_boxed()
  }
}
impl NutzapInfo {
  pub fn relays(&self) -> Vec<String> {
    get_nutzap_info_relays(&self.event)
  }
  pub fn mints(&self) -> Vec<NutzapMint> {
    get_nutzap_info_mints(&self.event)
  }
  pub fn public_key(&self) -> Option<String> {
    get_nutzap_info_pubkey(&self.event)
  }
  pub fn p2pk(&self) -> Option<String> {
    self.public_key()
  }
}
impl Nutzap {
  pub fn proofs(&self) -> Vec<StoredProof> {
    get_nutzap_proofs(&self.event)
  }
  pub fn mint(&self) -> Option<&str> {
    get_nutzap_mint(&self.event)
  }
  pub fn amount(&self) -> Option<u64> {
    get_nutzap_amount(&self.event)
  }
  pub fn recipient(&self) -> Result<User, CastError> {
    cast_user(
      get_nutzap_recipient(&self.event).ok_or(CastError::InvalidPubkey)?,
      &self.store,
    )
  }
  pub fn sender(&self) -> Result<User, CastError> {
    self.author()
  }
  pub fn comment(&self) -> Option<&str> {
    get_nutzap_comment(&self.event)
  }
  pub fn zap_pointer(&self) -> Option<NutzapPointer> {
    get_nutzap_address_pointer(&self.event)
      .map(NutzapPointer::Address)
      .or_else(|| get_nutzap_event_pointer(&self.event).map(NutzapPointer::Event))
  }
  pub fn zapped(&self) -> Rx<Option<Event>> {
    self.reference("nutzap:zapped", |store| match self.zap_pointer() {
      Some(NutzapPointer::Address(address)) => {
        store.event_by_pointer(EventLookup::Address(address))
      }
      Some(NutzapPointer::Event(event)) => store.event_by_pointer(EventLookup::Event(event)),
      None => rx::of(None),
    })
  }
}
impl MintInfo {
  pub fn mint_pubkey(&self) -> Option<&str> {
    get_cashu_mint_pubkey(&self.event)
  }
  pub fn url(&self) -> Option<&str> {
    get_cashu_mint_url(&self.event)
  }
  pub fn nuts(&self) -> Vec<u64> {
    get_cashu_mint_nuts(&self.event)
  }
  pub fn network(&self) -> Option<&str> {
    get_cashu_mint_network(&self.event)
  }
  pub fn metadata(&self) -> Option<Value> {
    get_cashu_mint_metadata(&self.event)
  }
  pub fn recommendations(&self) -> Rx<Vec<MintRecommendation>> {
    self.reference("mint:recommendations", |store| {
      let filters = [("#u", self.url()), ("#d", self.mint_pubkey())]
        .into_iter()
        .filter_map(|(tag, value)| {
          Some(Filter {
            kinds: Some(vec![MINT_RECOMMENDATION_KIND]),
            tags: [(tag.to_owned(), vec![value?.into()])].into(),
            ..Default::default()
          })
        })
        .collect::<Vec<_>>();
      cast_timeline(store, models::timeline(store, &filters))
    })
  }
}
impl MintRecommendation {
  pub fn kind(&self) -> Option<u64> {
    get_recommendation_kind(&self.event)
  }
  pub fn mint_pubkey(&self) -> Option<&str> {
    get_recommendation_mint_pubkey(&self.event)
  }
  pub fn url(&self) -> Option<&str> {
    get_recommendation_url(&self.event)
  }
  pub fn address_pointer(&self) -> Option<AddressPointer> {
    get_recommendation_address_pointer(&self.event)
  }
  pub fn comment(&self) -> &str {
    &self.event.content
  }
}

impl User {
  fn wallet_view<C: Cast>(&self, key: &str, kind: u64) -> Rx<Option<C>> {
    self.reference(key, |store| {
      let store = store.clone();
      self
        .replaceable(kind, None)
        .map(move |event| cast_event(event?, &store).ok())
        .into_cloneable_boxed()
    })
  }
  pub fn wallet(&self) -> Rx<Option<Wallet>> {
    self.wallet_view("wallet", WALLET_KIND)
  }
  pub fn nutzap(&self) -> Rx<Option<NutzapInfo>> {
    self.wallet_view("nutzap-info", NUTZAP_INFO_KIND)
  }
  pub fn mint_recommendation(&self) -> Rx<Vec<MintRecommendation>> {
    self.reference("mint-recommendation", |store| {
      cast_timeline(
        store,
        models::timeline(
          store,
          &[models::filter(
            self.pubkey(),
            vec![MINT_RECOMMENDATION_KIND],
          )],
        ),
      )
    })
  }
}
impl EventCast {
  pub fn nutzaps(&self) -> Rx<Vec<Nutzap>> {
    self.reference("nutzaps", |store| {
      cast_timeline(store, models::event_nut_zapz_model(store, &self.event))
    })
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::wallet::tests::event;
  #[test]
  fn late_detached_updates_do_not_hold_the_wallet_open() {
    let cast = WalletToken::new(event(WALLET_TOKEN_KIND), &EventStore::new()).unwrap();
    let mut cached = cast.cached();
    drop(cast);
    lock_token_content(&mut cached);
  }
}
