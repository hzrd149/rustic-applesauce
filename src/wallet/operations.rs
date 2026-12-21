use nostr::SecretKey;
use url::Url;

use crate::{
  Event,
  factory::{EventFactory, FactoryError, Tags},
  helpers::{
    AddressPointer, EventPointer, ProfilePointer, ensure_address_pointer_tag,
    ensure_event_pointer_tag, ensure_marked_event_pointer_tag, ensure_named_value_tag,
    ensure_profile_pointer_tag, ensure_singleton_tag, normalize_url,
  },
};

use super::{
  HistoryContent, HistoryDirection, NutzapMint, NutzapPointer, StoredProof, Token, TokenContent,
  WALLET_KIND, create_nutzap_info_pubkey_tag,
};

fn replace(tags: &mut Tags, name: &str, values: impl IntoIterator<Item = String>) {
  tags.retain(|tag| tag.first().is_none_or(|key| key != name));
  tags.extend(values.into_iter().map(|value| vec![name.to_owned(), value]));
}

fn singleton(tags: &mut Tags, name: &str, value: impl Into<String>) {
  *tags = ensure_singleton_tag(tags, vec![name.into(), value.into()], true);
}

fn relay(tags: &mut Tags, url: &str, add: bool) -> Result<(), FactoryError> {
  let url = normalize_url(url)?;
  tags.retain(|tag| {
    !(tag.first().is_some_and(|s| s == "relay")
      && tag
        .get(1)
        .and_then(|value| normalize_url(value).ok())
        .as_ref()
        == Some(&url))
  });
  if add {
    *tags = ensure_named_value_tag(tags, vec!["relay".into(), url], true);
  }
  Ok(())
}

pub mod wallet {
  use super::*;

  pub fn set_backup_content<K>(factory: EventFactory<K>, wallet: Event) -> EventFactory<K> {
    factory.transform_async(move |draft, signer| {
      let event = wallet.clone();
      Box::pin(async move {
        if event.kind != WALLET_KIND || event.content.is_empty() {
          return Err(FactoryError::Invalid(
            "expected wallet with encrypted content",
          ));
        }
        let pubkey = signer
          .ok_or(FactoryError::MissingSigner)?
          .get_public_key()
          .await?;
        if event.pubkey != pubkey {
          return Err(FactoryError::ModifiedAuthor);
        }
        draft.content = event.content;
        Ok(())
      })
    })
  }
  pub fn set_mint_tags(tags: &mut Tags, mints: &[String]) {
    replace(tags, "mint", mints.iter().cloned());
  }
  pub fn set_mints<K>(factory: EventFactory<K>, mints: Vec<String>) -> EventFactory<K> {
    factory.modify_hidden_tags(move |tags| set_mint_tags(tags, &mints))
  }
  pub fn set_private_key_tag(tags: &mut Tags, key: &SecretKey) {
    singleton(tags, "privkey", key.to_secret_hex());
  }
  pub fn set_private_key<K>(factory: EventFactory<K>, key: SecretKey) -> EventFactory<K> {
    factory.modify_hidden_tags(move |tags| set_private_key_tag(tags, &key))
  }
  pub fn add_wallet_relay<K>(factory: EventFactory<K>, url: impl Into<String>) -> EventFactory<K> {
    let url = url.into();
    factory.try_modify_hidden_tags(move |tags| relay(tags, &url, true))
  }
  pub fn remove_wallet_relay<K>(
    factory: EventFactory<K>,
    url: impl Into<String>,
  ) -> EventFactory<K> {
    let url = url.into();
    factory.try_modify_hidden_tags(move |tags| relay(tags, &url, false))
  }
  pub fn set_relay_tags(tags: &mut Tags, relays: &[String]) -> Result<(), FactoryError> {
    let urls = relays
      .iter()
      .map(|url| normalize_url(url))
      .collect::<Result<Vec<_>, _>>()?;
    replace(tags, "relay", urls);
    Ok(())
  }
  pub fn set_relays<K>(factory: EventFactory<K>, relays: Vec<String>) -> EventFactory<K> {
    factory.try_modify_hidden_tags(move |tags| set_relay_tags(tags, &relays))
  }
}

pub mod history {
  use super::*;
  pub fn set_history_content<K>(
    factory: EventFactory<K>,
    content: HistoryContent,
  ) -> EventFactory<K> {
    factory.modify_hidden_tags(move |tags| {
      singleton(
        tags,
        "direction",
        match content.direction {
          HistoryDirection::In => "in",
          HistoryDirection::Out => "out",
        },
      );
      singleton(tags, "amount", content.amount.to_string());
      for id in &content.created {
        *tags = ensure_marked_event_pointer_tag(tags, &EventPointer::from(id.as_str()), "created");
      }
      if let Some(fee) = content.fee.filter(|value| *value > 0) {
        singleton(tags, "fee", fee.to_string());
      }
      if let Some(mint) = &content.mint {
        singleton(tags, "mint", mint);
      }
    })
  }
  pub fn set_history_redeemed<K>(
    factory: EventFactory<K>,
    redeemed: Vec<EventPointer>,
  ) -> EventFactory<K> {
    factory.modify_public_tags(move |tags| {
      for pointer in &redeemed {
        *tags = ensure_marked_event_pointer_tag(tags, pointer, "redeemed");
      }
    })
  }
}

pub mod tokens {
  use super::*;
  pub fn set_token<K>(
    factory: EventFactory<K>,
    token: Token,
    deleted: Vec<String>,
  ) -> EventFactory<K> {
    let content = TokenContent::from_token(token, deleted);
    let valid = !content.mint.is_empty() && !content.proofs.is_empty();
    let plaintext = serde_json::json!(content).to_string();
    let deleted = content.del;
    factory
      .try_transform(move |draft| {
        if !valid {
          return Err(FactoryError::Invalid("token requires a mint and proofs"));
        }
        draft
          .tags
          .extend(deleted.iter().map(|id| vec!["del".into(), id.clone()]));
        Ok(())
      })
      .hidden_content(plaintext, None)
  }
}

pub mod nutzap_info {
  use super::*;

  fn mint_tag(mint: &NutzapMint) -> Vec<String> {
    let mut tag = vec!["mint".into(), mint.mint.clone()];
    tag.extend_from_slice(&mint.units);
    tag
  }
  pub fn set_nutzap_info_relays<K>(
    factory: EventFactory<K>,
    relays: Vec<String>,
  ) -> EventFactory<K> {
    factory.modify_public_tags(move |tags| replace(tags, "relay", relays.iter().cloned()))
  }
  pub fn set_nutzap_info_mints<K>(
    factory: EventFactory<K>,
    mints: Vec<NutzapMint>,
  ) -> EventFactory<K> {
    factory.modify_public_tags(move |tags| {
      tags.retain(|t| t.first().is_none_or(|v| v != "mint"));
      tags.extend(mints.iter().map(mint_tag));
    })
  }
  pub fn add_nutzap_info_relay<K>(
    factory: EventFactory<K>,
    url: impl Into<String>,
  ) -> EventFactory<K> {
    let url = url.into();
    factory.try_transform(move |draft| relay(&mut draft.tags, &url, true))
  }
  pub fn remove_nutzap_info_relay<K>(
    factory: EventFactory<K>,
    url: impl Into<String>,
  ) -> EventFactory<K> {
    let url = url.into();
    factory.try_transform(move |draft| relay(&mut draft.tags, &url, false))
  }
  pub fn add_nutzap_info_mint<K>(factory: EventFactory<K>, mint: NutzapMint) -> EventFactory<K> {
    factory.modify_public_tags(move |tags| {
      if let Some(tag) = tags
        .iter_mut()
        .find(|t| t.first().is_some_and(|key| key == "mint") && t.get(1) == Some(&mint.mint))
      {
        for unit in &mint.units {
          if !tag[2..].contains(unit) {
            tag.push(unit.clone())
          }
        }
      } else {
        tags.push(mint_tag(&mint));
      }
    })
  }
  pub fn remove_nutzap_info_mint<K>(
    factory: EventFactory<K>,
    url: impl Into<String>,
  ) -> EventFactory<K> {
    let url = url.into();
    factory.modify_public_tags(move |tags| {
      tags.retain(|tag| !(tag.first().is_some_and(|key| key == "mint") && tag.get(1) == Some(&url)))
    })
  }
  pub fn set_nutzap_info_pubkey<K>(factory: EventFactory<K>, key: &SecretKey) -> EventFactory<K> {
    let tag = create_nutzap_info_pubkey_tag(key);
    factory.modify_public_tags(move |tags| *tags = ensure_singleton_tag(tags, tag.clone(), true))
  }
}

pub mod nutzap {
  use super::*;

  pub fn set_proofs<K>(factory: EventFactory<K>, proofs: Vec<StoredProof>) -> EventFactory<K> {
    factory.modify_public_tags(move |tags| {
      tags.extend(
        proofs
          .iter()
          .map(|proof| vec!["proof".into(), serde_json::json!(proof).to_string()]),
      );
    })
  }
  pub fn set_mint<K>(factory: EventFactory<K>, mint: impl Into<String>) -> EventFactory<K> {
    let mint = mint.into();
    factory.modify_public_tags(move |tags| singleton(tags, "u", &mint))
  }
  pub fn set_recipient<K>(
    factory: EventFactory<K>,
    profile: impl Into<ProfilePointer>,
  ) -> EventFactory<K> {
    let profile = profile.into();
    factory.modify_public_tags(move |tags| *tags = ensure_profile_pointer_tag(tags, &profile))
  }
  pub fn set_event<K>(factory: EventFactory<K>, event: NutzapPointer) -> EventFactory<K> {
    factory.modify_public_tags(move |tags| {
      *tags = match &event {
        NutzapPointer::Event(event) => ensure_event_pointer_tag(tags, event),
        NutzapPointer::Address(address) => ensure_address_pointer_tag(tags, address),
      }
    })
  }
  pub fn set_comment<K>(factory: EventFactory<K>, comment: impl Into<String>) -> EventFactory<K> {
    factory.content(comment)
  }
}

pub mod mint_recommendation {
  use super::*;

  pub fn set_kind<K>(factory: EventFactory<K>, kind: u64) -> EventFactory<K> {
    factory.modify_public_tags(move |tags| singleton(tags, "k", kind.to_string()))
  }
  pub fn set_mint_pubkey<K>(
    factory: EventFactory<K>,
    pubkey: impl Into<String>,
  ) -> EventFactory<K> {
    let pubkey = pubkey.into();
    factory.modify_public_tags(move |tags| singleton(tags, "d", &pubkey))
  }
  pub fn set_url<K>(factory: EventFactory<K>, url: impl Into<String>) -> EventFactory<K> {
    let url = url.into();
    factory.try_transform(move |draft| {
      if !url.is_empty() {
        Url::parse(&url)?;
      }
      singleton(&mut draft.tags, "u", &url);
      Ok(())
    })
  }
  pub fn set_address_pointer<K>(
    factory: EventFactory<K>,
    address: AddressPointer,
  ) -> EventFactory<K> {
    factory.modify_public_tags(move |tags| *tags = ensure_address_pointer_tag(tags, &address))
  }
  pub use super::nutzap::set_comment;
}
