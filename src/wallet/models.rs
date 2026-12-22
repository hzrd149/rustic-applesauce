use indexmap::IndexSet;
use std::collections::{BTreeMap, HashSet};

use super::{
  NUTZAP_KIND, WALLET_HISTORY_KIND, WALLET_TOKEN_KIND, get_history_redeemed, get_nutzap_pointer,
  get_token_content, get_token_deleted_ids, ignore_duplicate_proofs, is_history_content_unlocked,
  is_token_content_unlocked, is_valid_nutzap,
};
use crate::{
  Event, Filter,
  helpers::{
    CachedEvent, WALLET_SPENT_LOCALLY_SYMBOL, build_common_event_relation_filters,
    get_cached_value, set_cached_value,
  },
  rx::{self, ObservableExt, Rx},
  store::{EventStore, TimelineOptions},
};

pub type WalletBalance = BTreeMap<String, u128>;
pub type DeletedTokenIds = IndexSet<String>;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TokenProjection {
  Relayed,
  #[default]
  Spendable,
}

// Exact spends have no change event to carry a del tag. Keep their local
// provenance off the wire. A relay cannot manufacture this private cache type.
struct LocalSpend {
  owner: String,
  token_id: String,
}

pub(super) fn mark_spent(store: &EventStore, selected: &Event) {
  if selected.kind == WALLET_TOKEN_KIND
    && let Some(mut token) = store.get_cached_event(&selected.id)
    && token.as_ref() == selected
    && crate::signers::verify_event(selected)
  {
    let spent = LocalSpend {
      owner: selected.pubkey.clone(),
      token_id: selected.id.clone(),
    };
    set_cached_value(&mut token, WALLET_SPENT_LOCALLY_SYMBOL, spent);
    store.add_cached(token);
  }
}

pub(super) fn filter(pubkey: &str, kinds: Vec<u64>) -> Filter {
  Filter {
    authors: Some(vec![pubkey.into()]),
    kinds: Some(kinds),
    ..Default::default()
  }
}

pub(super) fn timeline(store: &EventStore, filters: &[Filter]) -> Rx<Vec<Event>> {
  store.timeline_with_options(
    filters,
    TimelineOptions {
      batch_window: None,
      ..Default::default()
    },
  )
}

pub(super) fn cached_event(store: &EventStore, event: Event) -> CachedEvent {
  store
    .get_cached_event(&event.id)
    .filter(|cached| **cached == event)
    .unwrap_or_else(|| CachedEvent::new(event))
}

fn cached_timeline(store: &EventStore, pubkey: &str, kind: u64) -> Rx<Vec<CachedEvent>> {
  store.model(format!("wallet:cached:{kind}:{pubkey}"), |store| {
    let filter = filter(pubkey, vec![kind]);
    let events = timeline(store, std::slice::from_ref(&filter));
    let updates = store
      .updates()
      .filter(move |event| filter.matches(event))
      .map(|_| Vec::<Event>::new())
      .start_with([vec![]])
      .into_cloneable_boxed();
    let store = store.clone();
    // Updates carry no wire changes. Subscribe to them before receiving the
    // timeline snapshot, then read the current metadata at every emission.
    rx::combine_latest([updates, events])
      .map(move |mut latest| {
        latest
          .pop()
          .unwrap_or_default()
          .into_iter()
          .map(|event| cached_event(&store, event))
          .collect()
      })
      .into_cloneable_boxed()
  })
}

pub fn collect_deleted_ids(tokens: &mut [CachedEvent]) -> DeletedTokenIds {
  TokenProjection::Spendable.ids(tokens)
}

impl TokenProjection {
  fn ids(self, tokens: &mut [CachedEvent]) -> DeletedTokenIds {
    let mut deleted = DeletedTokenIds::new();
    for token in tokens {
      if self == Self::Spendable
        && let Some(spent) = get_cached_value::<LocalSpend>(token, WALLET_SPENT_LOCALLY_SYMBOL)
        && token.pubkey == spent.owner
        && token.id == spent.token_id
      {
        deleted.insert(token.id.clone());
      }
      deleted.extend(get_token_deleted_ids(token));
      if let Some(details) = get_token_content(token) {
        deleted.extend(details.del.iter().cloned());
      }
    }
    deleted
  }

  fn filter(
    self,
    mut tokens: Vec<CachedEvent>,
    unlocked: Option<bool>,
    deleted: bool,
  ) -> Vec<CachedEvent> {
    // Derive both sets from one snapshot. A replacement must never momentarily
    // count alongside its predecessor, even before its content is decrypted.
    let ids = self.ids(&mut tokens);
    tokens.retain_mut(|event| {
      ids.contains(&event.id) == deleted
        && unlocked.is_none_or(|value| is_token_content_unlocked(event) == value)
    });
    tokens
  }

  pub fn deleted_ids(self, store: &EventStore, pubkey: &str) -> Rx<DeletedTokenIds> {
    cached_timeline(store, pubkey, WALLET_TOKEN_KIND)
      .map(move |mut tokens| self.ids(&mut tokens))
      .into_cloneable_boxed()
  }

  pub fn tokens(
    self,
    store: &EventStore,
    pubkey: &str,
    unlocked: Option<bool>,
  ) -> Rx<Vec<CachedEvent>> {
    cached_timeline(store, pubkey, WALLET_TOKEN_KIND)
      .map(move |tokens| self.filter(tokens, unlocked, false))
      .into_cloneable_boxed()
  }

  pub fn deleted_tokens(self, store: &EventStore, pubkey: &str) -> Rx<Vec<CachedEvent>> {
    cached_timeline(store, pubkey, WALLET_TOKEN_KIND)
      .map(move |tokens| self.filter(tokens, None, true))
      .into_cloneable_boxed()
  }

  pub fn balance(self, store: &EventStore, pubkey: &str) -> Rx<WalletBalance> {
    self
      .tokens(store, pubkey, Some(true))
      .map(balances)
      .into_cloneable_boxed()
  }
}

pub(super) fn filter_tokens(
  tokens: Vec<CachedEvent>,
  unlocked: Option<bool>,
  deleted: bool,
) -> Vec<CachedEvent> {
  TokenProjection::Spendable.filter(tokens, unlocked, deleted)
}

pub(super) fn known_tokens(store: &EventStore, pubkey: &str) -> Vec<CachedEvent> {
  store
    .get_timeline(&[filter(pubkey, vec![WALLET_TOKEN_KIND])])
    .into_iter()
    .map(|event| cached_event(store, event))
    .collect()
}

pub fn wallet_deleted_token_ids_model(store: &EventStore, pubkey: &str) -> Rx<DeletedTokenIds> {
  TokenProjection::Spendable.deleted_ids(store, pubkey)
}

pub fn wallet_tokens_model(
  store: &EventStore,
  pubkey: &str,
  unlocked: Option<bool>,
) -> Rx<Vec<CachedEvent>> {
  TokenProjection::Spendable.tokens(store, pubkey, unlocked)
}

pub fn wallet_deleted_tokens_model(store: &EventStore, pubkey: &str) -> Rx<Vec<CachedEvent>> {
  TokenProjection::Spendable.deleted_tokens(store, pubkey)
}

pub(super) fn balances(tokens: Vec<CachedEvent>) -> WalletBalance {
  let mut seen = HashSet::new();
  let mut balances = WalletBalance::new();
  for mut event in tokens {
    if let Some(details) = get_token_content(&mut event) {
      let total = balances.entry(details.mint.clone()).or_default();
      for proof in details
        .proofs
        .iter()
        .filter(ignore_duplicate_proofs(&mut seen))
      {
        *total += u128::from(proof.amount);
      }
    }
  }
  balances
}

pub fn wallet_balance_model(store: &EventStore, pubkey: &str) -> Rx<WalletBalance> {
  TokenProjection::Spendable.balance(store, pubkey)
}
pub fn wallet_history_model(
  store: &EventStore,
  pubkey: &str,
  unlocked: Option<bool>,
) -> Rx<Vec<CachedEvent>> {
  cached_timeline(store, pubkey, WALLET_HISTORY_KIND)
    .map(move |mut events| {
      if let Some(value) = unlocked {
        events.retain_mut(|event| is_history_content_unlocked(event) == value);
      }
      events
    })
    .into_cloneable_boxed()
}
pub fn wallet_redeemed_model(store: &EventStore, pubkey: &str) -> Rx<Vec<String>> {
  store
    .filters(&[filter(pubkey, vec![WALLET_HISTORY_KIND])], false)
    .scan(Vec::<String>::new(), |mut ids, event| {
      ids.extend(get_history_redeemed(&event));
      ids
    })
    .into_cloneable_boxed()
}
pub fn received_nutzaps_model(store: &EventStore, pubkey: &str) -> Rx<Vec<String>> {
  wallet_history_model(store, pubkey, Some(true))
    .map(|history| {
      history
        .iter()
        .flat_map(|event| get_history_redeemed(event))
        .collect::<IndexSet<_>>()
        .into_iter()
        .collect()
    })
    .into_cloneable_boxed()
}

pub fn event_nut_zapz_model(store: &EventStore, event: &Event) -> Rx<Vec<Event>> {
  let filters = build_common_event_relation_filters(
    &Filter {
      kinds: Some(vec![NUTZAP_KIND]),
      ..Default::default()
    },
    event,
  );
  timeline(store, &filters)
    .map(|mut events| {
      events.retain(is_valid_nutzap);
      events
    })
    .into_cloneable_boxed()
}
pub fn profile_nut_zapz_model(store: &EventStore, pubkey: &str) -> Rx<Vec<Event>> {
  let filter = Filter {
    kinds: Some(vec![NUTZAP_KIND]),
    tags: [("#p".into(), vec![pubkey.into()])].into(),
    ..Default::default()
  };
  timeline(store, &[filter])
    .map(|mut events| {
      events.retain(|event| is_valid_nutzap(event) && get_nutzap_pointer(event).is_none());
      events
    })
    .into_cloneable_boxed()
}
