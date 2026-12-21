use super::{
  CASHU_MINT_INFO_KIND, HistoryContent, MINT_RECOMMENDATION_KIND, NUTZAP_INFO_KIND, NUTZAP_KIND,
  NutzapMint, NutzapPointer, StoredProof, Token, WALLET_BACKUP_KIND, WALLET_HISTORY_KIND,
  WALLET_KIND, WALLET_TOKEN_KIND,
  operations::{history, mint_recommendation, nutzap, nutzap_info, tokens, wallet},
};
use crate::{
  Event,
  factory::{EventFactory, FactoryError, blank_event_template, to_event_template},
  helpers::{AddressPointer, EventPointer, KnownEventTemplate, ProfilePointer},
};
use nostr::SecretKey;

#[derive(Clone, Copy)]
pub struct Kind<const N: u64>;

pub type WalletTemplate = KnownEventTemplate<WALLET_KIND>;
pub type WalletBackupTemplate = KnownEventTemplate<WALLET_BACKUP_KIND>;
pub type WalletTokenTemplate = KnownEventTemplate<WALLET_TOKEN_KIND>;
pub type WalletHistoryTemplate = KnownEventTemplate<WALLET_HISTORY_KIND>;
pub type NutzapInfoTemplate = KnownEventTemplate<NUTZAP_INFO_KIND>;
pub type NutzapTemplate = KnownEventTemplate<NUTZAP_KIND>;
pub type MintRecommendationTemplate = KnownEventTemplate<MINT_RECOMMENDATION_KIND>;

pub type WalletFactory = EventFactory<Kind<WALLET_KIND>>;
pub type WalletBackupFactory = EventFactory<Kind<WALLET_BACKUP_KIND>>;
pub type WalletTokenFactory = EventFactory<Kind<WALLET_TOKEN_KIND>>;
pub type WalletHistoryFactory = EventFactory<Kind<WALLET_HISTORY_KIND>>;
pub type NutzapInfoFactory = EventFactory<Kind<NUTZAP_INFO_KIND>>;
pub type NutzapFactory = EventFactory<Kind<NUTZAP_KIND>>;
pub type MintRecommendationFactory = EventFactory<Kind<MINT_RECOMMENDATION_KIND>>;

fn modify<const N: u64>(event: &Event) -> Result<EventFactory<Kind<N>>, FactoryError> {
  if event.kind != N {
    return Err(FactoryError::Invalid("unexpected event kind"));
  }
  Ok(EventFactory::typed(to_event_template(event)))
}

impl WalletFactory {
  pub fn create(
    mints: Vec<String>,
    private_key: Option<SecretKey>,
    relays: Option<Vec<String>>,
  ) -> Self {
    Self::typed(blank_event_template(WALLET_KIND))
      .mints(mints)
      .private_key(private_key)
      .relays(relays)
  }
  pub fn modify(event: &Event) -> Result<Self, FactoryError> {
    modify(event)
  }
  pub fn mints(self, mints: Vec<String>) -> Self {
    wallet::set_mints(self, mints)
  }
  pub fn private_key(self, key: Option<SecretKey>) -> Self {
    if let Some(key) = key {
      wallet::set_private_key(self, key)
    } else {
      self
    }
  }
  pub fn relays(self, urls: Option<Vec<String>>) -> Self {
    if let Some(urls) = urls {
      wallet::set_relays(self, urls)
    } else {
      self
    }
  }
}
impl WalletBackupFactory {
  pub fn create(event: Event) -> Self {
    Self::typed(blank_event_template(WALLET_BACKUP_KIND)).wallet(event)
  }
  pub fn wallet(self, event: Event) -> Self {
    wallet::set_backup_content(self, event)
  }
}
impl WalletTokenFactory {
  pub fn create(token: Token, deleted: Vec<String>) -> Self {
    Self::typed(blank_event_template(WALLET_TOKEN_KIND)).token(token, deleted)
  }
  pub fn token(self, token: Token, deleted: Vec<String>) -> Self {
    tokens::set_token(self, token, deleted)
  }
}
impl WalletHistoryFactory {
  pub fn create(content: HistoryContent) -> Self {
    Self::typed(blank_event_template(WALLET_HISTORY_KIND)).history_content(content)
  }
  pub fn history_content(self, content: HistoryContent) -> Self {
    history::set_history_content(self, content)
  }
  pub fn redeemed(self, items: impl IntoIterator<Item = impl Into<EventPointer>>) -> Self {
    history::set_history_redeemed(self, items.into_iter().map(Into::into).collect())
  }
}
impl NutzapInfoFactory {
  pub fn create() -> Self {
    Self::typed(blank_event_template(NUTZAP_INFO_KIND))
  }
  pub fn modify(event: &Event) -> Result<Self, FactoryError> {
    modify(event)
  }
  pub fn set_relays(self, relays: Vec<String>) -> Self {
    nutzap_info::set_nutzap_info_relays(self, relays)
  }
  pub fn set_mints(self, mints: Vec<NutzapMint>) -> Self {
    nutzap_info::set_nutzap_info_mints(self, mints)
  }
  pub fn add_relay(self, url: impl Into<String>) -> Self {
    nutzap_info::add_nutzap_info_relay(self, url)
  }
  pub fn remove_relay(self, url: impl Into<String>) -> Self {
    nutzap_info::remove_nutzap_info_relay(self, url)
  }
  pub fn add_mint(self, mint: NutzapMint) -> Self {
    nutzap_info::add_nutzap_info_mint(self, mint)
  }
  pub fn remove_mint(self, url: impl Into<String>) -> Self {
    nutzap_info::remove_nutzap_info_mint(self, url)
  }
  pub fn set_pubkey(self, key: &SecretKey) -> Self {
    nutzap_info::set_nutzap_info_pubkey(self, key)
  }
}
impl NutzapFactory {
  pub fn for_event(event: &Event, token: Token, comment: Option<String>) -> Self {
    Self::typed(blank_event_template(NUTZAP_KIND))
      .event(NutzapPointer::Event(EventPointer::from(event.id.as_str())))
      .recipient(event.pubkey.clone())
      .mint(token.mint)
      .proofs(token.proofs)
      .comment(comment.unwrap_or_default())
  }
  pub fn for_profile(
    profile: impl Into<ProfilePointer>,
    token: Token,
    comment: Option<String>,
  ) -> Self {
    Self::typed(blank_event_template(NUTZAP_KIND))
      .recipient(profile)
      .mint(token.mint)
      .proofs(token.proofs)
      .comment(comment.unwrap_or_default())
  }
  pub fn event(self, event: NutzapPointer) -> Self {
    nutzap::set_event(self, event)
  }
  pub fn recipient(self, profile: impl Into<ProfilePointer>) -> Self {
    nutzap::set_recipient(self, profile)
  }
  pub fn mint(self, url: impl Into<String>) -> Self {
    nutzap::set_mint(self, url)
  }
  pub fn proofs(self, proofs: Vec<StoredProof>) -> Self {
    nutzap::set_proofs(self, proofs)
  }
  pub fn comment(self, text: impl Into<String>) -> Self {
    nutzap::set_comment(self, text)
  }
}
impl MintRecommendationFactory {
  pub fn create(
    url: impl Into<String>,
    mint_pubkey: impl Into<String>,
    info: Option<AddressPointer>,
  ) -> Self {
    // NIP-87 and is_valid_mint_recommendation require k=38172.
    let factory = mint_recommendation::set_kind(
      Self::typed(blank_event_template(MINT_RECOMMENDATION_KIND)),
      CASHU_MINT_INFO_KIND,
    )
    .url(url)
    .mint_pubkey(mint_pubkey);
    if let Some(pointer) = info {
      factory.mint_info(pointer)
    } else {
      factory
    }
  }
  pub fn modify(event: &Event) -> Result<Self, FactoryError> {
    modify(event)
  }
  pub fn url(self, url: impl Into<String>) -> Self {
    mint_recommendation::set_url(self, url)
  }
  pub fn mint_pubkey(self, key: impl Into<String>) -> Self {
    mint_recommendation::set_mint_pubkey(self, key)
  }
  pub fn mint_info(self, pointer: AddressPointer) -> Self {
    mint_recommendation::set_address_pointer(self, pointer)
  }
  pub fn comment(self, text: impl Into<String>) -> Self {
    mint_recommendation::set_comment(self, text)
  }
}
