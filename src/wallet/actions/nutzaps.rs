use crate::{
  Event,
  actions::{Action, ActionError},
  casts::cast_user,
  helpers::ProfilePointer,
};
use indexmap::IndexMap;

use super::{
  OneOrMany, action, current, publish, required, signed,
  tokens::{AddTokenOptions, MintOptions, backup, cleanup, publish_received},
};
use crate::wallet::{
  Couch, NutzapFactory, Token, WalletError, get_nutzap_proofs, public::valid_nutzap_mint,
  verify_proofs_locked,
};

#[derive(Clone, Default)]
pub struct NutzapOptions {
  pub comment: Option<String>,
  pub couch: Option<Couch>,
}

fn send(
  profile: ProfilePointer,
  event: Option<Event>,
  token: Token,
  options: NutzapOptions,
) -> Action {
  action(
    (profile, event, token, options),
    |ctx, (profile, event, token, options)| async move {
      let receipt = backup(options.couch.as_ref(), &token).await?;
      let result = async {
        let recipient = cast_user(profile.clone(), &ctx.events).map_err(ActionError::from)?;
        let info = required(recipient.nutzap(), "nutzap info not found").await?;
        if event.is_some() {
          current(&ctx).await?;
        }
        if !info.mints().iter().any(|entry| entry.mint == token.mint) {
          return Err(WalletError::Invalid("mint not accepted by recipient"));
        }
        verify_proofs_locked(&token.proofs, &info.event)?;
        let comment = options
          .comment
          .filter(|value| !value.is_empty())
          .or_else(|| token.memo.clone());
        let factory = if let Some(event) = event {
          NutzapFactory::for_event(&event, token, comment)
        } else {
          NutzapFactory::for_profile(profile, token, comment)
        };
        publish(&ctx, [signed(&ctx, factory).await?], Some(info.relays())).await
      }
      .await;
      // Recipient-locked proofs must not enter the sender's spendable balance.
      cleanup(receipt).await?;
      result
    },
  )
}
pub fn nutzap_event(event: Event, token: Token, options: NutzapOptions) -> Action {
  send(event.pubkey.clone().into(), Some(event), token, options)
}
pub fn nutzap_profile(
  profile: impl Into<ProfilePointer>,
  token: Token,
  options: NutzapOptions,
) -> Action {
  send(profile.into(), None, token, options)
}

pub fn receive_nutzaps(nutzaps: impl Into<OneOrMany<Event>>, options: MintOptions) -> Action {
  let OneOrMany(nutzaps) = nutzaps.into();
  redeem(nutzaps, options)
}

fn redeem(nutzaps: Vec<Event>, options: MintOptions) -> Action {
  action((nutzaps, options), |ctx, (nutzaps, options)| async move {
    let mut groups = IndexMap::<String, Vec<Event>>::new();
    for nutzap in nutzaps {
      if let Some(mint) = valid_nutzap_mint(&nutzap) {
        groups.entry(mint.into()).or_default().push(nutzap);
      }
    }
    if groups.is_empty() {
      return Err(WalletError::Invalid("no valid nutzaps"));
    }
    let options = options.pinned()?;
    let wallet = current(&ctx).await?;
    let private = wallet
      .private_key()
      .ok_or(WalletError::Invalid("missing nutzap private key"))?;
    let mut receipts = Vec::new();
    for (mint, events) in groups {
      let proofs = events.iter().flat_map(get_nutzap_proofs).collect();
      let client = options.load(&mint).await?;
      let mut token = Token::new(mint, proofs);
      token.proofs = client.receive(&token, Some(&private)).await?;
      receipts.push(backup(options.couch.as_ref(), &token).await?);
      let redeemed = events.into_iter().map(|event| event.id).collect();
      publish_received(
        &ctx,
        token,
        AddTokenOptions {
          redeemed,
          ..Default::default()
        },
      )
      .await?;
    }
    for receipt in receipts {
      cleanup(receipt).await?;
    }
    Ok(())
  })
}
