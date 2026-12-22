use nostr::SecretKey;
use std::sync::Arc;

use super::{OneOrMany, action, info_factory, publish, signed};
use crate::wallet::{
  CashuMintInfo, CashuWallet, HttpMintTransport, MINT_RECOMMENDATION_KIND,
  MintRecommendationFactory, MintTransport, NutzapInfoFactory, NutzapMint, WalletError,
  WalletResult, get_cashu_mint_pubkey, get_cashu_mint_url, get_nutzap_info_relays,
  get_recommendation_mint_pubkey, is_valid_cashu_mint_info, is_valid_mint_recommendation,
};
use crate::{
  Event, Filter,
  actions::Action,
  helpers::{AddressPointer, get_address_pointer_for_event},
};

#[derive(Clone)]
enum EditInfo {
  AddRelays(Vec<String>),
  RemoveRelays(Vec<String>),
  AddMints(Vec<NutzapMint>),
  RemoveMints(Vec<String>),
  Update(Vec<String>, Vec<NutzapMint>),
  Mints(Vec<NutzapMint>),
  Relays(Vec<String>),
  Key(SecretKey),
}
fn edit_info(edit: EditInfo) -> Action {
  action(edit, |ctx, edit| async move {
    let mut factory = match (info_factory(&ctx), &edit) {
      (Some(factory), _) => factory,
      (None, EditInfo::RemoveRelays(_) | EditInfo::RemoveMints(_)) => return Ok(()),
      (None, EditInfo::Mints(_) | EditInfo::Relays(_) | EditInfo::Key(_)) => {
        return Err(WalletError::Invalid("missing nutzap info"));
      }
      _ => NutzapInfoFactory::create(),
    };
    let mut publish_to = None;
    match edit {
      EditInfo::AddRelays(relays) => {
        for relay in relays {
          factory = factory.add_relay(relay);
        }
      }
      EditInfo::RemoveRelays(relays) => {
        for relay in relays {
          factory = factory.remove_relay(relay);
        }
      }
      EditInfo::AddMints(mints) => {
        for mint in mints {
          factory = factory.add_mint(mint);
        }
      }
      EditInfo::RemoveMints(mints) => {
        for mint in mints {
          factory = factory.remove_mint(mint);
        }
      }
      EditInfo::Update(relays, mints) => {
        factory = factory.set_relays(relays.clone()).set_mints(mints);
        publish_to = Some(relays);
      }
      EditInfo::Mints(mints) => factory = factory.set_mints(mints),
      EditInfo::Relays(relays) => {
        factory = factory.set_relays(relays.clone());
        publish_to = Some(relays);
      }
      EditInfo::Key(key) => factory = factory.set_pubkey(&key),
    }
    let info = signed(&ctx, factory).await?;
    let relays = publish_to.unwrap_or_else(|| get_nutzap_info_relays(&info));
    publish(&ctx, [info], Some(relays)).await
  })
}
pub fn add_nutzap_info_relay(relays: impl Into<OneOrMany<String>>) -> Action {
  edit_info(EditInfo::AddRelays(relays.into().0))
}
pub fn remove_nutzap_info_relay(relays: impl Into<OneOrMany<String>>) -> Action {
  edit_info(EditInfo::RemoveRelays(relays.into().0))
}
pub fn add_nutzap_info_mint(mints: impl Into<OneOrMany<NutzapMint>>) -> Action {
  edit_info(EditInfo::AddMints(mints.into().0))
}
pub fn remove_nutzap_info_mint(mints: impl Into<OneOrMany<String>>) -> Action {
  edit_info(EditInfo::RemoveMints(mints.into().0))
}
pub fn update_nutzap_info(relays: Vec<String>, mints: Vec<NutzapMint>) -> Action {
  edit_info(EditInfo::Update(relays, mints))
}
pub fn set_nutzap_info_mints(mints: Vec<NutzapMint>) -> Action {
  edit_info(EditInfo::Mints(mints))
}
pub fn set_nutzap_info_relays(relays: Vec<String>) -> Action {
  edit_info(EditInfo::Relays(relays))
}
pub fn set_nutzap_info_pubkey(key: SecretKey) -> Action {
  edit_info(EditInfo::Key(key))
}

#[derive(Clone)]
pub enum MintInput {
  Url(String),
  Wallet(Arc<CashuWallet>),
  Event(Event),
}
#[derive(Clone, Default)]
pub struct ReviewMintOptions {
  pub comment: Option<String>,
  pub relays: Option<Vec<String>>,
}
#[derive(Clone, Default)]
pub struct UpdateMintRecommendationOptions {
  pub relays: Option<Vec<String>>,
}
#[derive(Clone)]
pub enum RecommendationInput {
  Pubkey(String),
  Event(Event),
}

async fn resolve(input: MintInput) -> WalletResult<(String, String, Option<AddressPointer>)> {
  let missing = WalletError::Invalid("missing mint public key");
  match input {
    MintInput::Url(url) => {
      let info = HttpMintTransport::new(&url)?.request("info", None).await?;
      let info: CashuMintInfo = serde_json::from_value(info).map_err(|_| missing.clone())?;
      Ok((url, info.pubkey.ok_or(missing)?, None))
    }
    MintInput::Wallet(wallet) => Ok((
      String::new(),
      wallet.info.pubkey.clone().ok_or(missing)?,
      None,
    )),
    MintInput::Event(event) => {
      if !is_valid_cashu_mint_info(&event) {
        return Err(WalletError::Invalid("mint info"));
      }
      let key = get_cashu_mint_pubkey(&event).ok_or(missing)?;
      Ok((
        get_cashu_mint_url(&event).unwrap_or_default().into(),
        key.into(),
        get_address_pointer_for_event(&event, vec![]),
      ))
    }
  }
}

pub fn recommend_mint(input: MintInput, options: ReviewMintOptions) -> Action {
  action((input, options), |ctx, (input, options)| async move {
    let (url, key, pointer) = resolve(input).await?;
    let factory = MintRecommendationFactory::create(url, key, pointer)
      .comment(options.comment.unwrap_or_default());
    publish(&ctx, [signed(&ctx, factory).await?], options.relays).await
  })
}
pub fn update_mint_recommendation(
  input: RecommendationInput,
  comment: String,
  options: UpdateMintRecommendationOptions,
) -> Action {
  action(
    (input, comment, options.relays),
    |ctx, (input, comment, relays)| async move {
      let event = match input {
        RecommendationInput::Event(event) => event,
        RecommendationInput::Pubkey(key) => {
          let filter = Filter {
            kinds: Some(vec![MINT_RECOMMENDATION_KIND]),
            authors: Some(vec![ctx.pubkey.clone()]),
            ..Default::default()
          };
          ctx
            .events
            .get_timeline(&[filter])
            .into_iter()
            .find(|event| {
              is_valid_mint_recommendation(event)
                && get_recommendation_mint_pubkey(event) == Some(key.as_str())
            })
            .ok_or(WalletError::Invalid("recommendation not found"))?
        }
      };
      let factory = MintRecommendationFactory::modify(&event)?;
      if event.pubkey != ctx.pubkey || !is_valid_mint_recommendation(&event) {
        return Err(WalletError::Invalid("recommendation or owner"));
      }
      let factory = factory.comment(comment);
      publish(&ctx, [signed(&ctx, factory).await?], relays).await
    },
  )
}
