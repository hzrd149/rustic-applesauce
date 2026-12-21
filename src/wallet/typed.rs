use super::{
  CASHU_MINT_INFO_KIND, Kind, MINT_RECOMMENDATION_KIND, NUTZAP_INFO_KIND, NUTZAP_KIND,
  WALLET_HISTORY_KIND, WALLET_KIND, WALLET_TOKEN_KIND,
};
use crate::{
  factory::{EventFactory, typed::typed_methods},
  helpers::KnownEvent,
};

pub type WalletEvent = KnownEvent<WALLET_KIND>;
pub type WalletTokenEvent = KnownEvent<WALLET_TOKEN_KIND>;
pub type WalletHistoryEvent = KnownEvent<WALLET_HISTORY_KIND>;
pub type NutzapInfoEvent = KnownEvent<NUTZAP_INFO_KIND>;
pub type NutzapEvent = KnownEvent<NUTZAP_KIND>;
pub type MintRecommendationEvent = KnownEvent<MINT_RECOMMENDATION_KIND>;
pub type CashuMintInfoEvent = KnownEvent<CASHU_MINT_INFO_KIND>;

impl<const N: u64> EventFactory<Kind<N>> {
  typed_methods!(N);
}

#[cfg(test)]
mod tests {
  use super::{EventFactory, KnownEvent};
  use crate::helpers::{KnownEventTemplate, KnownUnsignedEvent};
  use crate::{
    factory::{FactoryError, blank_event_template, typed::WRONG_KIND},
    signers::{PrivateKeySigner, Signer, SignerError, verify_event},
    wallet::{
      factories::*,
      helpers::*,
      tests::{InvalidSigner, RefusingSigner, event, key, signer, token},
    },
  };
  use std::sync::Arc;

  async fn materialize<const N: u64>(
    factory: EventFactory<Kind<N>>,
  ) -> (KnownEventTemplate<N>, KnownEvent<N>) {
    let factory = factory.with_signer(signer());
    let template = factory.clone().build_typed().await.unwrap();
    let signed = factory.sign_typed().await.unwrap();
    assert_eq!(template.kind, N);
    assert_eq!(signed.kind, N);
    assert!(verify_event(&signed));
    (template, signed)
  }

  #[tokio::test]
  async fn wallet_factories_preserve_private_event_and_template_kinds() {
    let (draft, wallet): (WalletTemplate, WalletEvent) = materialize(WalletFactory::create(
      vec!["https://mint.example".into()],
      Some(key()),
      None,
    ))
    .await;
    assert!(!draft.content.is_empty());
    let (backup, signed): (WalletBackupTemplate, KnownEvent<WALLET_BACKUP_KIND>) =
      materialize(WalletBackupFactory::create(wallet.clone().into_inner())).await;
    assert_eq!(backup.content, wallet.content);
    assert_eq!(signed.content, wallet.content);
    let (_, token): (WalletTokenTemplate, WalletTokenEvent) =
      materialize(WalletTokenFactory::create(token(7, "receipt"), vec![])).await;
    assert!(is_valid_wallet_token(&token));
    let (_, history): (WalletHistoryTemplate, WalletHistoryEvent) =
      materialize(WalletHistoryFactory::create(HistoryContent {
        direction: HistoryDirection::In,
        amount: 7,
        fee: None,
        mint: None,
        created: vec![token.id.clone()],
      }))
      .await;
    assert!(is_valid_wallet_history(&history));
    assert!(WalletEvent::try_from(history.into_inner()).is_err());
  }

  #[tokio::test]
  async fn wallet_factories_preserve_nutzap_and_mint_event_and_template_kinds() {
    let (_, info): (NutzapInfoTemplate, NutzapInfoEvent) =
      materialize(NutzapInfoFactory::create().set_pubkey(&key())).await;
    let (_, zap): (NutzapTemplate, NutzapEvent) =
      materialize(NutzapFactory::for_event(&info, token(1, "tip"), None)).await;
    assert_eq!(get_nutzap_recipient(&zap).unwrap().pubkey, info.pubkey);
    let (_, recommendation): (MintRecommendationTemplate, MintRecommendationEvent) = materialize(
      MintRecommendationFactory::create("https://mint.example", "aabb", None),
    )
    .await;
    assert!(is_valid_mint_recommendation(&recommendation));
    let mint = EventFactory::new(blank_event_template(CASHU_MINT_INFO_KIND))
      .sign_with(signer())
      .await
      .unwrap();
    assert!(CashuMintInfoEvent::try_from(mint).is_ok());
    assert!(CashuMintInfoEvent::try_from(recommendation.into_inner()).is_err());
  }

  #[tokio::test]
  async fn typed_wallet_factories_distinguish_configured_and_explicit_signers() {
    let configured = signer();
    let alternate = Arc::new(PrivateKeySigner::from_bytes(&[2; 32]).unwrap());
    let factory = NutzapInfoFactory::create().with_signer(configured.clone());
    let stamped: KnownUnsignedEvent<NUTZAP_INFO_KIND> = factory
      .clone()
      .stamp_typed_with(alternate.clone())
      .await
      .unwrap();
    let signed: NutzapInfoEvent = factory
      .clone()
      .sign_typed_with(alternate.clone())
      .await
      .unwrap();
    assert_eq!(stamped.pubkey, alternate.get_public_key().await.unwrap());
    assert_eq!(signed.pubkey, stamped.pubkey);
    let original: KnownUnsignedEvent<NUTZAP_INFO_KIND> = factory.stamp_typed().await.unwrap();
    assert_eq!(original.pubkey, configured.get_public_key().await.unwrap());
    assert_ne!(original.pubkey, stamped.pubkey);
  }

  #[tokio::test]
  async fn typed_wallet_factories_reject_kind_changes_before_signing_and_invalid_signatures() {
    let wrong = NutzapInfoFactory::create().transform(|draft| draft.kind = WALLET_KIND);
    assert_eq!(wrong.clone().build_typed().await, Err(WRONG_KIND));
    assert_eq!(
      wrong.clone().stamp_typed_with(signer()).await,
      Err(WRONG_KIND)
    );
    let refusing = Arc::new(RefusingSigner(Some(WALLET_KIND)));
    assert_eq!(wrong.sign_typed_with(refusing).await, Err(WRONG_KIND));
    assert_eq!(
      NutzapInfoFactory::create()
        .sign_typed_with(Arc::new(InvalidSigner))
        .await,
      Err(FactoryError::Signer(SignerError::InvalidEvent))
    );
    assert_eq!(
      NutzapInfoFactory::create().sign_typed().await,
      Err(FactoryError::MissingSigner)
    );
    assert_eq!(
      NutzapInfoFactory::create().stamp_typed().await,
      Err(FactoryError::MissingSigner)
    );
    assert_eq!(
      NutzapInfoFactory::create()
        .stamp_typed_with(Arc::new(RefusingSigner(None)))
        .await,
      Err(FactoryError::Signer(SignerError::Locked))
    );
    assert!(
      WalletBackupFactory::create(event(WALLET_KIND))
        .build_typed()
        .await
        .is_err()
    );
  }
}
