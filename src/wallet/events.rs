use std::collections::HashSet;

use indexmap::IndexMap;
use nostr::SecretKey;
use serde::{Deserialize, Serialize};

use crate::{
  Event,
  helpers::{
    CachedEvent, get_cached_value, get_hidden_content, get_hidden_tags, has_hidden_tags, is_e_tag,
    is_hidden_tags_unlocked, is_name_value_tag, lock_encrypted_content, merge_relay_sets,
    set_cached_value, set_encrypted_content_cache,
  },
  signers::Signer,
};

use super::{StoredProof, Token, WalletError, WalletResult, ignore_duplicate_proofs, sum_proofs};

pub const WALLET_KIND: u64 = 17375;
pub const WALLET_BACKUP_KIND: u64 = 375;
pub const WALLET_TOKEN_KIND: u64 = 7375;
pub const WALLET_HISTORY_KIND: u64 = 7376;
pub const WALLET_PRIVATE_KEY_SYMBOL: &str = "wallet-private-key";
pub const WALLET_MINTS_SYMBOL: &str = "wallet-mints";
pub const WALLET_RELAYS_SYMBOL: &str = "wallet-relays";
pub const TOKEN_CONTENT_SYMBOL: &str = "token-content";
pub const HISTORY_CONTENT_SYMBOL: &str = "history-content";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TokenContent {
  pub mint: String,
  pub proofs: Vec<StoredProof>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub unit: Option<String>,
  #[serde(default)]
  pub del: Vec<String>,
}

impl TokenContent {
  pub fn from_token(token: Token, del: Vec<String>) -> Self {
    Self {
      mint: token.mint,
      proofs: token.proofs,
      unit: Some(token.unit),
      del,
    }
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HistoryDirection {
  In,
  Out,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryContent {
  pub direction: HistoryDirection,
  pub amount: u64,
  pub created: Vec<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub mint: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub fee: Option<u64>,
}

#[derive(Clone)]
pub struct UnlockedWallet {
  pub mints: Vec<String>,
  pub private_key: Option<SecretKey>,
  pub relays: Vec<String>,
}

pub fn is_valid_wallet(event: &Event) -> bool {
  event.kind == WALLET_KIND && has_hidden_tags(event)
}
pub fn is_valid_wallet_token(event: &Event) -> bool {
  event.kind == WALLET_TOKEN_KIND
}
pub fn is_valid_wallet_history(event: &Event) -> bool {
  event.kind == WALLET_HISTORY_KIND && has_hidden_tags(event)
}
pub fn is_wallet_unlocked(event: &CachedEvent) -> bool {
  is_hidden_tags_unlocked(event)
}

fn named<'a>(tags: &'a [Vec<String>], name: &'a str) -> impl Iterator<Item = &'a String> {
  tags
    .iter()
    .filter(move |tag| is_name_value_tag(tag, Some(name)))
    .map(|tag| &tag[1])
}

fn marked(tags: &[Vec<String>], marker: &str) -> Vec<String> {
  tags
    .iter()
    .filter(|tag| is_e_tag(tag) && tag.get(3).is_some_and(|s| s == marker))
    .map(|tag| tag[1].clone())
    .collect()
}

pub fn get_token_deleted_ids(event: &Event) -> Vec<String> {
  named(&event.tags, "del")
    .filter(|id| !id.is_empty())
    .cloned()
    .collect()
}
pub fn get_history_redeemed(event: &Event) -> Vec<String> {
  marked(&event.tags, "redeemed")
}
pub fn is_nutzap_redeemed(id: &str, history: &[Event]) -> bool {
  history.iter().any(|entry| {
    get_history_redeemed(entry)
      .iter()
      .any(|redeemed| redeemed == id)
  })
}

// Only successful parses are memoized. Bad relay data cannot poison a later
// decrypt, and the cache never becomes a field of the signed wire event.
fn cached<'a, T: Send + Sync + 'static>(
  event: &'a mut CachedEvent,
  key: &'static str,
  parse: impl FnOnce(&CachedEvent) -> Option<T>,
) -> Option<&'a T> {
  if get_cached_value::<T>(event, key).is_none() {
    let value = parse(event)?;
    set_cached_value(event, key, value);
  }
  get_cached_value(event, key)
}

pub fn get_wallet_mints(event: &mut CachedEvent) -> Option<&[String]> {
  cached::<Vec<String>>(event, WALLET_MINTS_SYMBOL, |e| {
    Some(named(get_hidden_tags(e)?, "mint").cloned().collect())
  })
  .map(Vec::as_slice)
}

pub fn get_wallet_relays(event: &mut CachedEvent) -> Option<&[String]> {
  cached(event, WALLET_RELAYS_SYMBOL, |e| {
    Some(merge_relay_sets(named(get_hidden_tags(e)?, "relay")))
  })
  .map(Vec::as_slice)
}

pub fn get_wallet_private_key(event: &mut CachedEvent) -> Option<&SecretKey> {
  cached(event, WALLET_PRIVATE_KEY_SYMBOL, |e| {
    let encoded = named(get_hidden_tags(e)?, "privkey").find(|s| !s.is_empty());
    Some(encoded.and_then(|key| SecretKey::from_hex(key).ok()))
  })?
  .as_ref()
}

pub fn get_token_content(event: &mut CachedEvent) -> Option<&TokenContent> {
  cached(event, TOKEN_CONTENT_SYMBOL, |e| {
    let details: TokenContent = serde_json::from_str(get_hidden_content(e)?).ok()?;
    (!details.mint.is_empty()).then_some(details)
  })
}

pub fn get_history_content(event: &mut CachedEvent) -> Option<&HistoryContent> {
  cached(event, HISTORY_CONTENT_SYMBOL, |e| {
    let tags = get_hidden_tags(e)?;
    let direction = match named(tags, "direction").next()?.as_str() {
      "in" => HistoryDirection::In,
      "out" => HistoryDirection::Out,
      _ => return None,
    };
    let amount = named(tags, "amount").next()?.parse().ok()?;
    let mint = named(tags, "mint").next().cloned();
    let fee = named(tags, "fee").next().and_then(|s| s.parse().ok());
    Some(HistoryContent {
      direction,
      amount,
      created: marked(tags, "created"),
      mint,
      fee,
    })
  })
}

pub fn is_token_content_unlocked(event: &mut CachedEvent) -> bool {
  get_token_content(event).is_some()
}
pub fn is_history_content_unlocked(event: &mut CachedEvent) -> bool {
  get_history_content(event).is_some()
}
pub fn get_token_proofs_total(event: &mut CachedEvent) -> Option<u64> {
  sum_proofs(&get_token_content(event)?.proofs).ok()
}

pub(super) async fn decrypt(event: &mut CachedEvent, signer: &dyn Signer) -> WalletResult<()> {
  if get_hidden_content(event).is_some() {
    return Ok(());
  }
  if signer
    .get_public_key()
    .await
    .map_err(|_| WalletError::Signer)?
    != event.pubkey
  {
    return Err(WalletError::Signer);
  }
  let clear = signer
    .nip44_decrypt(&event.pubkey, &event.content)
    .await
    .map_err(|_| WalletError::Signer)?;
  set_encrypted_content_cache(event, clear);
  Ok(())
}

pub async fn unlock_wallet(
  event: &mut CachedEvent,
  signer: &dyn Signer,
) -> WalletResult<UnlockedWallet> {
  if !matches!(event.kind, WALLET_KIND | WALLET_BACKUP_KIND) {
    return Err(WalletError::Invalid("wallet kind"));
  }
  decrypt(event, signer).await?;
  let mints = get_wallet_mints(event)
    .ok_or(WalletError::Invalid("wallet tags"))?
    .to_vec();
  let private_key = get_wallet_private_key(event).cloned();
  if private_key.is_none()
    && get_hidden_tags(event).is_some_and(|tags| named(tags, "privkey").any(|v| !v.is_empty()))
  {
    return Err(WalletError::Invalid("wallet private key"));
  }
  let relays = get_wallet_relays(event)
    .ok_or(WalletError::Invalid("wallet relays"))?
    .to_vec();
  Ok(UnlockedWallet {
    mints,
    private_key,
    relays,
  })
}

pub async fn unlock_token_content<'a>(
  event: &'a mut CachedEvent,
  signer: &dyn Signer,
) -> WalletResult<&'a TokenContent> {
  if !is_valid_wallet_token(event) {
    return Err(WalletError::Invalid("wallet token kind"));
  }
  decrypt(event, signer).await?;
  get_token_content(event).ok_or(WalletError::Invalid("wallet token"))
}

pub async fn unlock_history_content<'a>(
  event: &'a mut CachedEvent,
  signer: &dyn Signer,
) -> WalletResult<&'a HistoryContent> {
  if event.kind != WALLET_HISTORY_KIND {
    return Err(WalletError::Invalid("wallet history kind"));
  }
  decrypt(event, signer).await?;
  get_history_content(event).ok_or(WalletError::Invalid("wallet history"))
}

pub fn lock_wallet(event: &mut CachedEvent) {
  lock_encrypted_content(event);
}
pub fn lock_token_content(event: &mut CachedEvent) {
  lock_encrypted_content(event);
}
pub fn lock_history_content(event: &mut CachedEvent) {
  lock_encrypted_content(event);
}

#[derive(Clone, Debug, Default)]
pub struct TokenSelection {
  pub events: Vec<CachedEvent>,
  pub proofs: Vec<StoredProof>,
}

pub fn dumb_token_selection(
  tokens: &[CachedEvent],
  minimum: u64,
  mint: Option<&str>,
) -> WalletResult<TokenSelection> {
  let mint = mint.filter(|url| !url.is_empty());
  if minimum == 0 && mint.is_some() {
    return Ok(TokenSelection::default());
  }
  let mut by_mint: IndexMap<String, Vec<(CachedEvent, Vec<StoredProof>)>> = IndexMap::new();
  for token in tokens {
    let mut token = token.clone();
    if let Some(details) = get_token_content(&mut token)
      && mint.is_none_or(|url| url == details.mint)
    {
      let proofs = details.proofs.clone();
      by_mint
        .entry(details.mint.clone())
        .or_default()
        .push((token, proofs));
    }
  }
  for mut entries in by_mint.into_values() {
    // Stable sort and pop from the end matches the JS equal-time tie break.
    entries.sort_by_key(|(event, _)| std::cmp::Reverse(event.created_at));
    let mut result = TokenSelection::default();
    let mut seen = HashSet::new();
    let mut amount = 0u64;
    while amount < minimum {
      let Some((event, proofs)) = entries.pop() else {
        break;
      };
      for proof in proofs.iter().filter(ignore_duplicate_proofs(&mut seen)) {
        amount = amount
          .checked_add(proof.amount)
          .ok_or(WalletError::Invalid("amount overflow"))?;
        result.proofs.push(proof.clone());
      }
      result.events.push(event);
    }
    if amount >= minimum {
      return Ok(result);
    }
  }
  Err(WalletError::InsufficientFunds)
}
