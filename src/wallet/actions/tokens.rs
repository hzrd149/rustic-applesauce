use std::{
  collections::{HashMap, HashSet},
  future::Future,
  sync::Arc,
};

use super::{action, current, pending_publication, publish, signed};
use crate::wallet::{
  CashuWallet, CashuWalletProvider, Couch, CouchCleanup, HistoryContent, HistoryDirection,
  MintQuote, StoredProof, Token, TokenSelection, WalletError, WalletHistoryFactory, WalletResult,
  WalletTokenFactory, dumb_token_selection, get_proof_uid, get_token_content,
  ignore_duplicate_proofs, is_valid_wallet_token,
  models::{collect_deleted_ids, filter_tokens, known_tokens, mark_spent},
  normalize_mint_url, sum_proofs, unlock_token_content,
};
use crate::{
  actions::{Action, ActionContext},
  factory::DeleteFactory,
  helpers::CachedEvent,
};
use ::cashu::State;
use indexmap::IndexMap;

#[derive(Clone, Debug)]
pub struct AddTokenOptions {
  pub redeemed: Vec<String>,
  pub fee: Option<u64>,
  pub add_history: bool,
}
impl Default for AddTokenOptions {
  fn default() -> Self {
    Self {
      redeemed: vec![],
      fee: None,
      add_history: true,
    }
  }
}

#[derive(Clone, Default)]
pub struct MintOptions {
  pub couch: Option<Couch>,
  pub wallet: Option<Arc<CashuWallet>>,
  pub provider: CashuWalletProvider,
}

impl MintOptions {
  pub(in crate::wallet) fn pinned(mut self) -> WalletResult<Self> {
    self.couch = self.couch.as_ref().map(Couch::pinned).transpose()?;
    Ok(self)
  }

  pub(super) async fn load(&self, mint: &str) -> WalletResult<Arc<CashuWallet>> {
    match &self.wallet {
      Some(wallet) if wallet.mint == normalize_mint_url(mint)? => Ok(wallet.clone()),
      Some(_) => Err(WalletError::Invalid("wallet mint mismatch")),
      None => self.provider.get(mint).await,
    }
  }
}

pub(super) async fn backup(
  couch: Option<&Couch>,
  token: &Token,
) -> WalletResult<Option<CouchCleanup>> {
  if let Some(couch) = couch {
    Ok(Some(couch.store(token).await?))
  } else {
    Ok(None)
  }
}
pub(super) async fn cleanup(receipt: Option<CouchCleanup>) -> WalletResult<()> {
  if let Some(receipt) = receipt {
    receipt.clear().await?;
  }
  Ok(())
}
pub(super) async fn publish_received(
  ctx: &ActionContext,
  token: Token,
  options: AddTokenOptions,
) -> WalletResult<()> {
  let wallet = current(ctx).await?;
  let amount = token.total()?;
  let mint = token.mint.clone();
  let created = signed(ctx, WalletTokenFactory::create(token, vec![])).await?;
  let mut batch = vec![created];
  if options.add_history || !options.redeemed.is_empty() {
    let history = HistoryContent {
      direction: HistoryDirection::In,
      amount,
      created: vec![batch[0].id.clone()],
      mint: Some(mint),
      fee: options.fee,
    };
    let factory = WalletHistoryFactory::create(history).redeemed(options.redeemed);
    batch.push(signed(ctx, factory).await?);
  }
  publish(ctx, batch, wallet.relays()).await
}

pub fn add_token(token: Token, options: AddTokenOptions) -> Action {
  action((token, options), |ctx, (token, options)| async move {
    publish_received(&ctx, token, options).await
  })
}
pub fn receive_token(token: Token, add_history: bool, options: MintOptions) -> Action {
  action(
    (token, options),
    move |ctx, (mut token, options)| async move {
      let options = options.pinned()?;
      current(&ctx).await?;
      let wallet = options.load(&token.mint).await?;
      let (proofs, fee) = wallet.receive_with_fee(&token, None).await?;
      token.proofs = proofs;
      let receipt = backup(options.couch.as_ref(), &token).await?;
      publish_received(
        &ctx,
        token,
        AddTokenOptions {
          fee: Some(fee),
          add_history,
          ..Default::default()
        },
      )
      .await?;
      cleanup(receipt).await
    },
  )
}

pub fn mint_proofs<F, Fut>(mint: String, operation: F, options: MintOptions) -> Action
where
  F: Fn(Arc<CashuWallet>) -> Fut + Send + Sync + 'static,
  Fut: Future<Output = WalletResult<Vec<StoredProof>>> + Send + 'static,
{
  action(
    (mint, Arc::new(operation), options),
    |ctx, (mint, operation, options)| async move {
      let options = options.pinned()?;
      let wallet = options.load(&mint).await?;
      let token = Token::new(mint, operation(wallet).await?);
      let receipt = backup(options.couch.as_ref(), &token).await?;
      publish_received(&ctx, token, AddTokenOptions::default()).await?;
      cleanup(receipt).await
    },
  )
}

#[derive(Clone)]
pub enum QuoteInput {
  Id(String),
  Quote(MintQuote),
}
impl From<String> for QuoteInput {
  fn from(id: String) -> Self {
    Self::Id(id)
  }
}
impl From<&str> for QuoteInput {
  fn from(value: &str) -> Self {
    Self::Id(value.into())
  }
}
impl From<MintQuote> for QuoteInput {
  fn from(quote: MintQuote) -> Self {
    Self::Quote(quote)
  }
}

pub fn mint_tokens(
  mint: String,
  amount: u64,
  quote: impl Into<QuoteInput>,
  options: MintOptions,
) -> Action {
  issue_quote(mint, amount, quote.into(), options)
}

fn issue_quote(mint: String, amount: u64, quote: QuoteInput, options: MintOptions) -> Action {
  mint_proofs(
    mint,
    move |wallet| {
      let quote = quote.clone();
      async move {
        let quote = match quote {
          QuoteInput::Id(id) => wallet.check_mint_quote(&id).await?,
          QuoteInput::Quote(quote) => quote,
        };
        wallet.mint_proofs(amount, &quote, None).await
      }
    },
    options,
  )
}

#[derive(Clone)]
pub struct SpendOptions {
  pub couch: Option<Couch>,
  pub create_delete_events: bool,
}
impl Default for SpendOptions {
  fn default() -> Self {
    Self {
      couch: None,
      create_delete_events: true,
    }
  }
}

fn ids(tokens: &[CachedEvent]) -> Vec<String> {
  tokens.iter().map(|t| t.id.clone()).collect()
}

fn unique_proofs(
  tokens: &mut [CachedEvent],
  owner: &str,
  mint: &str,
) -> WalletResult<Vec<StoredProof>> {
  let mut seen = HashSet::new();
  let mut result = vec![];
  for event in tokens {
    if event.pubkey != owner
      || !is_valid_wallet_token(event)
      || !crate::signers::verify_event(event)
    {
      return Err(WalletError::Invalid("spent token owner, kind or signature"));
    }
    let content = get_token_content(event).ok_or(WalletError::Locked)?;
    if content.mint != mint || content.unit.as_deref().is_some_and(|unit| unit != "sat") {
      return Err(WalletError::Invalid("token mint or unit mismatch"));
    }
    result.extend(
      content
        .proofs
        .iter()
        .filter(ignore_duplicate_proofs(&mut seen))
        .cloned(),
    );
  }
  Ok(result)
}

async fn deletion(ctx: &ActionContext, events: &[CachedEvent]) -> WalletResult<CachedEvent> {
  // A local NIP-09 delete also removes the token that carried earlier del
  // references. Preserve those references before removing their source.
  for event in events {
    let mut source = event.clone();
    for id in crate::wallet::models::collect_deleted_ids(std::slice::from_mut(&mut source)) {
      if event.pubkey == ctx.pubkey
        && crate::signers::verify_event(event)
        && let Some(previous) = ctx.events.get_cached_event(&id)
        && previous.pubkey == event.pubkey
      {
        mark_spent(&ctx.events, &previous);
      }
    }
  }
  signed(
    ctx,
    DeleteFactory::from_events(events.iter().map(AsRef::as_ref)),
  )
  .await
}

async fn finish_spend(
  ctx: &ActionContext,
  mut spent: Vec<CachedEvent>,
  change: Token,
  options: SpendOptions,
) -> WalletResult<()> {
  if spent.is_empty() || change.unit != "sat" {
    return Err(WalletError::Invalid("spent token list or unit"));
  }
  let wallet = current(ctx).await?;
  let total = sum_proofs(&unique_proofs(&mut spent, &ctx.pubkey, &change.mint)?)?;
  let returned = change.total()?;
  let amount = total
    .checked_sub(returned)
    .ok_or(WalletError::Invalid("change exceeds selected amount"))?;
  let mut receipt = None;
  let mut batch = vec![];
  let mint = change.mint.clone();
  if returned > 0 {
    receipt = backup(options.couch.as_ref(), &change).await?;
    batch.push(signed(ctx, WalletTokenFactory::create(change, ids(&spent))).await?);
  }
  let created = ids(&batch);
  if options.create_delete_events {
    batch.push(deletion(ctx, &spent).await?);
  }
  let history = HistoryContent {
    direction: HistoryDirection::Out,
    amount,
    created,
    mint: Some(mint),
    fee: None,
  };
  let history = signed(ctx, WalletHistoryFactory::create(history)).await?;
  if returned == 0 && !options.create_delete_events {
    // History has no spent-id field. Bind the local exclusion to the exact
    // signed inputs of this operation, never infer it from a history amount.
    for token in &spent {
      mark_spent(&ctx.events, token);
    }
  }
  batch.push(history);
  publish(ctx, batch, wallet.relays()).await?;
  cleanup(receipt).await
}

pub fn complete_spend(spent: Vec<CachedEvent>, change: Token, options: SpendOptions) -> Action {
  action(
    (spent, change, options),
    |ctx, (spent, change, options)| async move { finish_spend(&ctx, spent, change, options).await },
  )
}

pub(super) async fn all_tokens(ctx: &ActionContext, unlock: bool) -> Vec<CachedEvent> {
  let mut tokens = known_tokens(&ctx.events, &ctx.pubkey);
  if unlock {
    for token in &mut tokens {
      // One corrupt relay entry must not make unrelated valid proofs unusable.
      let _ = unlock_token_content(token, &*ctx.signer).await;
    }
  }
  tokens
}

#[derive(Clone)]
pub struct ConsolidateOptions {
  pub unlock_tokens: bool,
  pub provider: CashuWalletProvider,
  pub create_delete_events: bool,
  pub couch: Option<Couch>,
}
impl Default for ConsolidateOptions {
  fn default() -> Self {
    Self {
      unlock_tokens: false,
      provider: Default::default(),
      create_delete_events: true,
      couch: None,
    }
  }
}

async fn unspent(wallet: &CashuWallet, proofs: Vec<StoredProof>) -> WalletResult<Vec<StoredProof>> {
  let states = wallet.check_proofs_states(&proofs).await?;
  // Pending melts have no final disposition. Keep all receipts until the
  // mint can say which inputs remain spendable.
  if states
    .iter()
    .any(|state| !matches!(state, State::Spent | State::Unspent))
  {
    return Err(WalletError::Busy);
  }
  Ok(
    proofs
      .into_iter()
      .zip(states)
      .filter_map(|(proof, state)| (state != State::Spent).then_some(proof))
      .collect(),
  )
}

fn repack(options: ConsolidateOptions, rollover: bool) -> Action {
  action(options, move |ctx, options| async move {
    let couch = options
      .couch
      .as_ref()
      .filter(|_| rollover)
      .map(Couch::pinned)
      .transpose()?;
    let wallet = current(&ctx).await?;
    let tokens = filter_tokens(all_tokens(&ctx, options.unlock_tokens).await, None, false);
    let mut groups = IndexMap::<String, Vec<CachedEvent>>::new();
    for mut token in tokens {
      if let Some(content) = get_token_content(&mut token) {
        groups.entry(content.mint.clone()).or_default().push(token);
      }
    }
    let mut deleted = vec![];
    let mut batch = vec![];
    for (mint, mut group) in groups {
      if !rollover && group.len() < 2 {
        continue;
      }
      let proofs = unique_proofs(&mut group, &ctx.pubkey, &mint)?;
      if proofs.is_empty() {
        if !rollover {
          deleted.extend(group);
        }
        continue;
      }
      let client = options.provider.get(&mint).await?;
      if rollover {
        let fresh = client.receive(&Token::new(&mint, proofs), None).await?;
        let token = Token::new(&mint, fresh);
        let receipt = backup(couch.as_ref(), &token).await?;
        let replacement = signed(&ctx, WalletTokenFactory::create(token, ids(&group))).await?;
        publish(&ctx, [replacement], wallet.relays()).await?;
        cleanup(receipt).await?;
      } else {
        let fresh = unspent(&client, proofs).await?;
        if !fresh.is_empty() {
          let factory = WalletTokenFactory::create(Token::new(&mint, fresh), ids(&group));
          batch.push(signed(&ctx, factory).await?);
        }
      }
      deleted.extend(group);
    }
    if options.create_delete_events && !deleted.is_empty() {
      batch.push(deletion(&ctx, &deleted).await?);
    }
    publish(&ctx, batch, wallet.relays()).await
  })
}
pub fn consolidate_tokens(options: ConsolidateOptions) -> Action {
  repack(options, false)
}
pub fn rollover_tokens(options: ConsolidateOptions) -> Action {
  repack(options, true)
}

pub fn cleanup_deleted_tokens() -> Action {
  action((), |ctx, ()| async move {
    let wallet = current(&ctx).await?;
    let stale = filter_tokens(all_tokens(&ctx, true).await, None, true);
    if !stale.is_empty() {
      publish(&ctx, [deletion(&ctx, &stale).await?], wallet.relays()).await?;
    }
    Ok(())
  })
}

pub fn recover_from_couch(couch: Couch, provider: CashuWalletProvider) -> Action {
  action((couch, provider), |ctx, (couch, provider)| async move {
    let couch = couch.pinned()?;
    let wallet = current(&ctx).await?;
    let tokens = couch.get_all().await?;
    if tokens.is_empty() {
      return Ok(());
    }
    let saved = tokens
      .iter()
      .flat_map(|t| t.proofs.iter().map(get_proof_uid))
      .collect::<HashSet<_>>();
    let mut existing = all_tokens(&ctx, true).await;
    let stale = collect_deleted_ids(&mut existing);
    let mut seen = HashSet::new();
    let mut failed = HashSet::new();
    for mut event in existing {
      // An unsuccessful exact send can leave a receipt whose only matching
      // token is stale. Ask the mint about it before discarding that receipt.
      if stale.contains(&event.id) {
        continue;
      }
      if let Some(content) = get_token_content(&mut event) {
        let uids = content.proofs.iter().map(get_proof_uid).collect::<Vec<_>>();
        if pending_publication(&event)
          && uids.iter().any(|uid| saved.contains(uid))
          && publish(&ctx, [event], wallet.relays()).await.is_err()
        {
          failed.extend(uids.iter().cloned());
        }
        seen.extend(uids);
      }
    }
    for token in tokens {
      if token
        .proofs
        .iter()
        .any(|p| failed.contains(&get_proof_uid(p)))
      {
        continue;
      }
      let proofs = token
        .proofs
        .iter()
        .filter(ignore_duplicate_proofs(&mut seen))
        .cloned()
        .collect::<Vec<_>>();
      if !proofs.is_empty() {
        let client = provider.get(&token.mint).await?;
        let available = unspent(&client, proofs).await?;
        if !available.is_empty() {
          let recovered = Token {
            proofs: available,
            ..token.clone()
          };
          let restored = signed(&ctx, WalletTokenFactory::create(recovered, vec![])).await?;
          if publish(&ctx, [restored], wallet.relays()).await.is_err() {
            continue;
          }
        }
      }
      // Remove only the processed entry. Another task may have backed up
      // new proofs while the mint and relays were being queried.
      couch.remove(&token).await?;
    }
    Ok(())
  })
}

pub type TokenSelectionFunction =
  Arc<dyn Fn(&[CachedEvent], u64, Option<&str>) -> WalletResult<TokenSelection> + Send + Sync>;

#[derive(Clone)]
pub struct TokensOperationOptions {
  pub mint: Option<String>,
  pub couch: Couch,
  pub provider: CashuWalletProvider,
  pub wallet: Option<Arc<CashuWallet>>,
  pub create_delete_events: bool,
  pub token_selection: TokenSelectionFunction,
}
impl TokensOperationOptions {
  pub fn new(couch: Couch) -> Self {
    Self {
      mint: None,
      couch,
      provider: Default::default(),
      wallet: None,
      create_delete_events: true,
      token_selection: Arc::new(dumb_token_selection),
    }
  }
}
pub struct SelectedTokens {
  pub mint: String,
  pub selected_proofs: Vec<StoredProof>,
  pub cashu_wallet: Arc<CashuWallet>,
}

async fn validate_selection(
  ctx: &ActionContext,
  minimum: u64,
  options: &TokensOperationOptions,
) -> WalletResult<(String, TokenSelection)> {
  current(ctx).await?;
  let active = filter_tokens(all_tokens(ctx, true).await, Some(true), false);
  let mut selected = (options.token_selection)(&active, minimum, options.mint.as_deref())?;
  if selected.proofs.is_empty() || selected.events.is_empty() {
    return Err(WalletError::InsufficientFunds);
  }
  // Selection callbacks can pick and order the inputs. Verify ownership and
  // read their proofs from our snapshot, since callbacks may replace metadata.
  let mut available = active
    .into_iter()
    .map(|event| (event.id.clone(), event))
    .collect::<HashMap<_, _>>();
  let mint = available
    .get_mut(&selected.events[0].id)
    .and_then(get_token_content)
    .ok_or(WalletError::Invalid("token is not an active input"))?
    .mint
    .clone();
  for input in &mut selected.events {
    let source = available
      .remove(&input.id)
      .filter(|event| event.as_ref() == input.as_ref())
      .ok_or(WalletError::Invalid("token is not an active input"))?;
    *input = source;
  }
  let expected = unique_proofs(&mut selected.events, &ctx.pubkey, &mint)?;
  let uids = |proofs: &[StoredProof]| proofs.iter().map(get_proof_uid).collect::<HashSet<_>>();
  if options.mint.as_ref().is_some_and(|m| m != &mint)
    || expected.len() != selected.proofs.len()
    || uids(&expected) != uids(&selected.proofs)
    || sum_proofs(&selected.proofs)? < minimum
  {
    return Err(WalletError::Invalid("invalid token selection"));
  }
  Ok((mint, selected))
}

pub(in crate::wallet) struct PendingSpend {
  ctx: ActionContext,
  spent: Vec<CachedEvent>,
  mint: String,
  options: SpendOptions,
  receipt: CouchCleanup,
}

impl PendingSpend {
  pub(in crate::wallet) async fn finish(self, change: Vec<StoredProof>) -> WalletResult<()> {
    let mut seen = HashSet::new();
    let change = Token::new(
      self.mint,
      change
        .iter()
        .filter(ignore_duplicate_proofs(&mut seen))
        .cloned()
        .collect(),
    );
    finish_spend(&self.ctx, self.spent, change, self.options).await?;
    self.receipt.clear().await
  }
}

pub(in crate::wallet) async fn prepare_spend(
  ctx: ActionContext,
  minimum: u64,
  options: TokensOperationOptions,
) -> WalletResult<(SelectedTokens, PendingSpend)> {
  let couch = options.couch.pinned()?;
  let (mint, selected) = validate_selection(&ctx, minimum, &options).await?;
  let token = Token::new(&mint, selected.proofs);
  let receipt = couch.store(&token).await?;
  let cashu_wallet = MintOptions {
    wallet: options.wallet,
    provider: options.provider,
    couch: None,
  }
  .load(&mint)
  .await?;
  let input = SelectedTokens {
    mint: mint.clone(),
    selected_proofs: token.proofs,
    cashu_wallet,
  };
  let pending = PendingSpend {
    ctx,
    mint,
    spent: selected.events,
    receipt,
    options: SpendOptions {
      couch: Some(couch),
      create_delete_events: options.create_delete_events,
    },
  };
  Ok((input, pending))
}

pub fn tokens_operation<F, Fut>(
  minimum: u64,
  operation: F,
  options: TokensOperationOptions,
) -> Action
where
  F: Fn(SelectedTokens) -> Fut + Send + Sync + 'static,
  Fut: Future<Output = WalletResult<Vec<StoredProof>>> + Send + 'static,
{
  action(
    (Arc::new(operation), options),
    move |ctx, (operation, options)| async move {
      let (input, pending) = prepare_spend(ctx, minimum, options).await?;
      pending.finish(operation(input).await?).await
    },
  )
}
