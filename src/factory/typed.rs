use super::{DeleteFactory, EventFactory, FactoryError, MailboxesFactory, ProfileFactory};
use crate::helpers::{
  KindMismatch, KnownEvent, KnownEventTemplate, KnownUnsignedEvent, VerifiedEvent,
};
use crate::signers::Signer;
use std::sync::Arc;

pub(crate) const WRONG_KIND: FactoryError =
  FactoryError::Invalid("Unexpected event kind for this factory");

fn wrong_kind(_: KindMismatch) -> FactoryError {
  WRONG_KIND
}

fn check_kind(factory: EventFactory, kind: u64) -> EventFactory {
  // User transforms can change the kind. Check the finished draft before
  // asking a signer to stamp or sign it.
  factory.try_transform(move |draft| {
    if draft.kind == kind {
      Ok(())
    } else {
      Err(WRONG_KIND)
    }
  })
}

pub(crate) async fn build<const KIND: u64>(
  factory: EventFactory,
) -> Result<KnownEventTemplate<KIND>, FactoryError> {
  KnownEventTemplate::try_from(factory.build().await?).map_err(wrong_kind)
}

pub(crate) async fn stamp<const KIND: u64>(
  factory: EventFactory,
  signer: Option<Arc<dyn Signer>>,
) -> Result<KnownUnsignedEvent<KIND>, FactoryError> {
  let factory = check_kind(factory, KIND);
  let unsigned = match signer {
    Some(signer) => factory.stamp_with(signer).await?,
    None => factory.stamp().await?,
  };
  KnownUnsignedEvent::try_from(unsigned).map_err(wrong_kind)
}

pub(crate) async fn sign<const KIND: u64>(
  factory: EventFactory,
  signer: Option<Arc<dyn Signer>>,
) -> Result<KnownEvent<KIND>, FactoryError> {
  let factory = check_kind(factory, KIND);
  let event = match signer {
    Some(signer) => factory.sign_with(signer).await?,
    None => factory.sign().await?,
  };
  checked_event(event)
}

pub(crate) fn checked_event<const KIND: u64>(
  event: crate::Event,
) -> Result<KnownEvent<KIND>, FactoryError> {
  let verified = VerifiedEvent::try_from(event)?;
  KnownEvent::try_from(crate::Event::from(verified)).map_err(wrong_kind)
}

// Keep the checked methods identical across all packages while restricting
// them to builders whose factory fixes the event kind.
macro_rules! typed_methods {
  ($kind:tt) => {
    pub async fn build_typed(
      self,
    ) -> Result<$crate::helpers::KnownEventTemplate<$kind>, $crate::factory::FactoryError> {
      $crate::factory::typed::build(self.erase_marker()).await
    }

    pub async fn stamp_typed(
      self,
    ) -> Result<$crate::helpers::KnownUnsignedEvent<$kind>, $crate::factory::FactoryError> {
      $crate::factory::typed::stamp(self.erase_marker(), None).await
    }

    pub async fn stamp_typed_with(
      self,
      signer: ::std::sync::Arc<dyn $crate::signers::Signer>,
    ) -> Result<$crate::helpers::KnownUnsignedEvent<$kind>, $crate::factory::FactoryError> {
      $crate::factory::typed::stamp(self.erase_marker(), Some(signer)).await
    }

    pub async fn sign_typed(
      self,
    ) -> Result<$crate::helpers::KnownEvent<$kind>, $crate::factory::FactoryError> {
      $crate::factory::typed::sign(self.erase_marker(), None).await
    }

    pub async fn sign_typed_with(
      self,
      signer: ::std::sync::Arc<dyn $crate::signers::Signer>,
    ) -> Result<$crate::helpers::KnownEvent<$kind>, $crate::factory::FactoryError> {
      $crate::factory::typed::sign(self.erase_marker(), Some(signer)).await
    }
  };
}

pub(crate) use typed_methods;

macro_rules! typed_factory {
  ($factory:ident, $template:ident, $kind:literal) => {
    pub type $template = KnownEventTemplate<$kind>;

    impl $factory {
      typed_methods!($kind);
    }
  };
}

typed_factory!(ProfileFactory, ProfileTemplate, 0);
typed_factory!(DeleteFactory, DeleteTemplate, 5);
typed_factory!(MailboxesFactory, MailboxesTemplate, 10002);
