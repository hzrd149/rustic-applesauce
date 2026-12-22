use nostr::{Keys, SecretKey};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use url::Url;

use crate::{
  Event,
  helpers::{
    AddressPointer, EventPointer, ProfilePointer, get_address_pointer_from_a_tag,
    get_event_pointer_from_e_tag, get_profile_pointer_from_p_tag, get_tag_value, is_a_tag, is_hex,
    is_name_value_tag, is_p_tag, merge_relay_sets,
  },
};

use super::{StoredProof, WalletError, WalletResult, get_proof_p2pk_pubkey, sum_proofs};

pub const CASHU_MINT_INFO_KIND: u64 = 38172;
pub const MINT_RECOMMENDATION_KIND: u64 = 38000;
pub const NUTZAP_INFO_KIND: u64 = 10019;
pub const NUTZAP_KIND: u64 = 9321;

pub const CASHU_MINT_PUBKEY_SYMBOL: &str = "cashu-mint-pubkey";
pub const CASHU_MINT_URL_SYMBOL: &str = "cashu-mint-url";
pub const CASHU_MINT_NUTS_SYMBOL: &str = "cashu-mint-nuts";
pub const CASHU_MINT_NETWORK_SYMBOL: &str = "cashu-mint-network";
pub const RECOMMENDATION_KIND_SYMBOL: &str = "mint-recommendation-kind";
pub const RECOMMENDATION_URL_SYMBOL: &str = "mint-recommendation-url";
pub const RECOMMENDATION_ADDRESS_POINTER_SYMBOL: &str = "mint-recommendation-address-pointer";
pub const NUTZAP_MINTS_SYMBOL: &str = "nutzap-mints";
pub const NUTZAP_RELAYS_SYMBOL: &str = "nutzap-relays";
pub const NUTZAP_PROOFS_SYMBOL: &str = "nutzap-proofs";
pub const NUTZAP_AMOUNT_SYMBOL: &str = "nutzap-amount";
pub const NUTZAP_MINT_SYMBOL: &str = "nutzap-mint";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NutzapMint {
  #[serde(alias = "url")]
  pub mint: String,
  #[serde(default)]
  pub units: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NutzapPointer {
  Event(EventPointer),
  Address(AddressPointer),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NetworkType {
  Mainnet,
  Testnet,
  Signet,
  Regtest,
}

impl std::str::FromStr for NetworkType {
  type Err = WalletError;

  fn from_str(network: &str) -> WalletResult<Self> {
    match network {
      "mainnet" => Ok(Self::Mainnet),
      "testnet" => Ok(Self::Testnet),
      "signet" => Ok(Self::Signet),
      "regtest" => Ok(Self::Regtest),
      _ => Err(WalletError::Invalid("mint network")),
    }
  }
}

pub fn get_cashu_mint_pubkey(event: &Event) -> Option<&str> {
  get_tag_value(event, "d").filter(|id| !id.is_empty() && is_hex(id))
}
pub fn get_cashu_mint_url(event: &Event) -> Option<&str> {
  get_tag_value(event, "u").filter(|url| Url::parse(url).is_ok())
}
pub fn get_cashu_mint_nuts(event: &Event) -> Vec<u64> {
  get_tag_value(event, "nuts")
    .into_iter()
    .flat_map(|s| s.split(','))
    .filter_map(|s| s.trim().parse().ok())
    .collect()
}
pub fn get_cashu_mint_network(event: &Event) -> Option<&str> {
  get_tag_value(event, "n").filter(|network| network.parse::<NetworkType>().is_ok())
}
pub fn get_cashu_mint_metadata(event: &Event) -> Option<Value> {
  serde_json::from_str(&event.content).ok()
}
pub fn is_valid_cashu_mint_info(event: &Event) -> bool {
  event.kind == CASHU_MINT_INFO_KIND && get_cashu_mint_url(event).is_some()
}
pub fn get_recommendation_kind(event: &Event) -> Option<u64> {
  get_tag_value(event, "k")?.parse().ok()
}
pub fn get_recommendation_mint_pubkey(event: &Event) -> Option<&str> {
  get_cashu_mint_pubkey(event)
}
pub fn get_recommendation_url(event: &Event) -> Option<&str> {
  get_tag_value(event, "u")
}
pub fn get_recommendation_address_pointer(event: &Event) -> Option<AddressPointer> {
  get_address_pointer_from_a_tag(event.tags.iter().find(|t| is_a_tag(t))?)
}
pub fn is_valid_mint_recommendation(event: &Event) -> bool {
  event.kind == MINT_RECOMMENDATION_KIND
    && get_recommendation_kind(event) == Some(CASHU_MINT_INFO_KIND)
}
pub fn is_valid_nutzap_info(event: &Event) -> bool {
  event.kind == NUTZAP_INFO_KIND
}
pub fn get_nutzap_info_relays(event: &Event) -> Vec<String> {
  merge_relay_sets(
    event
      .tags
      .iter()
      .filter(|t| is_name_value_tag(t, Some("relay")))
      .map(|t| &t[1]),
  )
}
pub fn get_nutzap_info_mints(event: &Event) -> Vec<NutzapMint> {
  event
    .tags
    .iter()
    .filter(|t| is_name_value_tag(t, Some("mint")))
    .map(|t| NutzapMint {
      mint: t[1].clone(),
      units: t[2..].iter().filter(|s| !s.is_empty()).cloned().collect(),
    })
    .collect()
}
pub fn get_nutzap_info_pubkey(event: &Event) -> Option<String> {
  let key = get_tag_value(event, "pubkey").filter(|s| !s.is_empty())?;
  Some(if key.len() == 64 {
    format!("02{key}")
  } else {
    key.into()
  })
}
pub fn get_nutzap_info_p2pk_pubkey(event: &Event) -> Option<String> {
  get_nutzap_info_pubkey(event)
}

pub fn verify_proofs_locked(proofs: &[StoredProof], info: &Event) -> WalletResult<()> {
  let target = get_nutzap_info_pubkey(info).ok_or(WalletError::Invalid("missing nutzap pubkey"))?;
  if proofs.is_empty()
    || proofs
      .iter()
      .any(|p| get_proof_p2pk_pubkey(p).as_ref() != Some(&target))
  {
    return Err(WalletError::Invalid(
      "nutzap proofs are not locked to recipient",
    ));
  }
  Ok(())
}

pub fn create_nutzap_info_pubkey_tag(key: &SecretKey) -> Vec<String> {
  vec![
    "pubkey".into(),
    format!("02{}", Keys::new(key.clone()).public_key().to_hex()),
  ]
}

pub fn get_nutzap_proofs(event: &Event) -> Vec<StoredProof> {
  event
    .tags
    .iter()
    .filter(|t| is_name_value_tag(t, Some("proof")))
    .filter_map(|t| serde_json::from_str(&t[1]).ok())
    .collect()
}
pub fn get_nutzap_mint(event: &Event) -> Option<&str> {
  get_cashu_mint_url(event)
}
pub fn get_nutzap_recipient(event: &Event) -> Option<ProfilePointer> {
  get_profile_pointer_from_p_tag(event.tags.iter().find(|t| is_p_tag(t))?)
}
pub fn get_nutzap_event_pointer(event: &Event) -> Option<EventPointer> {
  get_event_pointer_from_e_tag(
    event
      .tags
      .iter()
      .find(|t| is_name_value_tag(t, Some("e")))?,
  )
}
pub fn get_nutzap_address_pointer(event: &Event) -> Option<AddressPointer> {
  get_recommendation_address_pointer(event)
}
pub fn get_nutzap_pointer(event: &Event) -> Option<NutzapPointer> {
  get_nutzap_event_pointer(event)
    .map(NutzapPointer::Event)
    .or_else(|| get_nutzap_address_pointer(event).map(NutzapPointer::Address))
}
pub fn get_nutzap_comment(event: &Event) -> Option<&str> {
  (!event.content.is_empty()).then_some(event.content.as_str())
}
pub fn get_nutzap_amount(event: &Event) -> Option<u64> {
  sum_proofs(&get_nutzap_proofs(event)).ok()
}
pub fn is_valid_nutzap(event: &Event) -> bool {
  valid_nutzap_mint(event).is_some()
}
pub(super) fn valid_nutzap_mint(event: &Event) -> Option<&str> {
  get_nutzap_mint(event).filter(|_| {
    event.kind == NUTZAP_KIND
      && get_nutzap_recipient(event).is_some()
      && !get_nutzap_proofs(event).is_empty()
  })
}
pub fn get_nutzap_p2pk_pubkey(event: &Event) -> Option<String> {
  let proofs = get_nutzap_proofs(event);
  let (first, rest) = proofs.split_first()?;
  let key = get_proof_p2pk_pubkey(first)?;
  rest
    .iter()
    .all(|proof| get_proof_p2pk_pubkey(proof).as_ref() == Some(&key))
    .then_some(key)
}

pub fn find_matching_private_key_for_nutzap<'a>(
  event: &Event,
  keys: &'a [SecretKey],
) -> Option<&'a SecretKey> {
  let public = get_nutzap_p2pk_pubkey(event)?;
  let target = if public.len() == 66 {
    public.get(2..)?
  } else {
    public.as_str()
  };
  keys
    .iter()
    .find(|key| Keys::new((*key).clone()).public_key().to_hex() == target)
}
