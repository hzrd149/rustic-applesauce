mod info;
mod nutzaps;
mod tokens;

use crate::{
  actions::{Action, ActionContext, ActionError},
  casts::User,
  factory::{EventFactory, FactoryError, to_event_template},
  helpers::{
    CachedEvent, WALLET_PENDING_PUBLISH_SYMBOL, get_cached_value, get_or_compute_cached_value,
  },
  rx::{self, Rx},
  signers::{Signer, verify_event},
};
use nostr::SecretKey;
use std::{
  future::Future,
  sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
  },
  time::Duration,
};

use super::{
  NUTZAP_INFO_KIND, NutzapInfoFactory, WALLET_HISTORY_KIND, WALLET_KIND, WALLET_TOKEN_KIND,
  WalletBackupFactory, WalletError, WalletFactory, WalletResult, casts::Wallet, models,
  unlock_history_content, unlock_token_content,
};

pub use info::*;
pub use nutzaps::*;
pub use tokens::*;

pub struct OneOrMany<T>(Vec<T>);

impl<T> From<T> for OneOrMany<T> {
  fn from(value: T) -> Self {
    Self(vec![value])
  }
}

impl<T> From<Vec<T>> for OneOrMany<T> {
  fn from(values: Vec<T>) -> Self {
    Self(values)
  }
}

impl<T, const N: usize> From<[T; N]> for OneOrMany<T> {
  fn from(values: [T; N]) -> Self {
    Self(values.into())
  }
}

impl From<&str> for OneOrMany<String> {
  fn from(value: &str) -> Self {
    Self(vec![value.to_owned()])
  }
}

impl From<FactoryError> for WalletError {
  fn from(error: FactoryError) -> Self {
    Self::Action(ActionError::Factory(error))
  }
}

fn action<T, Fut>(args: T, run: impl Fn(ActionContext, T) -> Fut + Send + Sync + 'static) -> Action
where
  T: Clone + Send + Sync + 'static,
  Fut: Future<Output = WalletResult<()>> + Send + 'static,
{
  Action::new(move |ctx| {
    let task = run(ctx, args.clone());
    async move {
      task.await.map_err(|error| match error {
        WalletError::Action(error) => error,
        other => ActionError::Operation(other.to_string()),
      })
    }
  })
}

async fn signed<K>(ctx: &ActionContext, factory: EventFactory<K>) -> WalletResult<CachedEvent> {
  let event = ctx.sign_factory(factory).await?;
  if !verify_event(&event) {
    return Err(WalletError::Signer);
  }
  Ok(event)
}

// The action runner inserts an optimistic event before awaiting its relay
// acknowledgement. A failed or cancelled write still needs its couch receipt.
#[derive(Clone)]
struct PendingToken(Arc<AtomicBool>);

fn pending_publication(event: &CachedEvent) -> bool {
  get_cached_value::<PendingToken>(event, WALLET_PENDING_PUBLISH_SYMBOL)
    .is_some_and(|pending| pending.0.load(Ordering::Acquire))
}

async fn publish(
  ctx: &ActionContext,
  events: impl IntoIterator<Item = CachedEvent>,
  relays: Option<Vec<String>>,
) -> WalletResult<()> {
  // Preserve order so a rejection of change cannot be followed by deletion
  // of the only events that still carry the original proofs.
  for mut event in events {
    let pending = (event.kind == WALLET_TOKEN_KIND).then(|| {
      get_or_compute_cached_value(&mut event, WALLET_PENDING_PUBLISH_SYMBOL, || {
        PendingToken(Arc::new(AtomicBool::new(true)))
      })
      .clone()
    });
    ctx.publish_cached(event, relays.clone()).await?;
    if let Some(pending) = pending {
      pending.0.store(false, Ordering::Release);
    }
  }
  Ok(())
}

async fn required<T: Clone + Send + 'static>(
  source: Rx<Option<T>>,
  reason: &'static str,
) -> WalletResult<T> {
  tokio::time::timeout(
    Duration::from_secs(5),
    rx::first_value_from(rx::defined(source)),
  )
  .await
  .ok()
  .and_then(Result::ok)
  .ok_or(WalletError::Invalid(reason))
}

pub async fn get_unlocked_wallet(user: &User, signer: Option<&dyn Signer>) -> WalletResult<Wallet> {
  let wallet = required(user.wallet(), "wallet not found").await?;
  if !wallet.unlocked() {
    wallet.unlock(signer.ok_or(WalletError::Locked)?).await?;
  }
  Ok(wallet)
}

async fn current(ctx: &ActionContext) -> WalletResult<Wallet> {
  get_unlocked_wallet(&ctx.user, Some(&*ctx.signer)).await
}

#[derive(Clone, Default)]
pub struct CreateWalletOptions {
  pub mints: Vec<String>,
  pub private_key: Option<SecretKey>,
  pub relays: Option<Vec<String>>,
}
#[derive(Clone, Copy, Debug, Default)]
pub struct UnlockWalletOptions {
  pub history: bool,
  pub tokens: bool,
}

fn info_factory(ctx: &ActionContext) -> Option<NutzapInfoFactory> {
  ctx
    .events
    .get_replaceable(NUTZAP_INFO_KIND, &ctx.pubkey, None)
    .map(|event| NutzapInfoFactory::typed(to_event_template(&event)))
}

fn modify_wallet(wallet: &Wallet) -> WalletFactory {
  WalletFactory::typed(to_event_template(&wallet.event))
}

async fn publish_wallet(
  ctx: &ActionContext,
  factory: WalletFactory,
  key: Option<SecretKey>,
  relays: Option<Vec<String>>,
) -> WalletResult<()> {
  let event = signed(ctx, factory).await?;
  let mut batch = vec![event];
  if let Some(key) = key {
    let backup = WalletBackupFactory::create(batch[0].as_ref().clone());
    batch.push(signed(ctx, backup).await?);
    let info = info_factory(ctx).unwrap_or_else(NutzapInfoFactory::create);
    batch.push(signed(ctx, info.set_pubkey(&key)).await?);
  }
  publish(ctx, batch, relays).await
}

pub fn create_wallet(options: CreateWalletOptions) -> Action {
  action(options, |ctx, options| async move {
    if options.mints.is_empty() {
      return Err(WalletError::Invalid("at least one mint is required"));
    }
    if ctx.events.has_replaceable(WALLET_KIND, &ctx.pubkey, None) {
      return Err(WalletError::Invalid("wallet already exists"));
    }
    let factory = WalletFactory::create(
      options.mints,
      options.private_key.clone(),
      options.relays.clone(),
    );
    publish_wallet(&ctx, factory, options.private_key, options.relays).await
  })
}

pub fn wallet_add_private_key(private_key: SecretKey, replace: bool) -> Action {
  action(private_key, move |ctx, key| async move {
    let wallet = current(&ctx).await?;
    if wallet.private_key().is_some() && !replace {
      return Err(WalletError::Invalid("wallet already has a private key"));
    }
    let factory = modify_wallet(&wallet).private_key(Some(key.clone()));
    publish_wallet(&ctx, factory, Some(key), wallet.relays()).await
  })
}

pub fn unlock_wallet(options: UnlockWalletOptions) -> Action {
  action(options, |ctx, options| async move {
    current(&ctx).await?;
    let filter = models::filter(&ctx.pubkey, vec![WALLET_TOKEN_KIND, WALLET_HISTORY_KIND]);
    for event in ctx.events.get_timeline(&[filter]) {
      let mut event = models::cached_event(&ctx.events, event);
      if event.kind == WALLET_TOKEN_KIND && options.tokens {
        unlock_token_content(&mut event, &*ctx.signer).await?;
      } else if event.kind == WALLET_HISTORY_KIND && options.history {
        unlock_history_content(&mut event, &*ctx.signer).await?;
      }
    }
    Ok(())
  })
}
pub fn set_wallet_mints(mints: Vec<String>) -> Action {
  action(mints, |ctx, mints| async move {
    let wallet = current(&ctx).await?;
    let factory = modify_wallet(&wallet).mints(mints);
    publish(&ctx, [signed(&ctx, factory).await?], wallet.relays()).await
  })
}
pub fn set_wallet_relays(relays: Vec<String>) -> Action {
  action(relays, |ctx, relays| async move {
    let wallet = current(&ctx).await?;
    let factory = modify_wallet(&wallet).relays(Some(relays.clone()));
    publish(&ctx, [signed(&ctx, factory).await?], Some(relays)).await
  })
}

#[cfg(test)]
mod tests;
