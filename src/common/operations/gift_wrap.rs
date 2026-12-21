use super::*;
use crate::factory::{
  EventFactory, MetaTagOptions, UnsignedEvent,
  operations::{set_meta_tags, stamp},
};
use crate::helpers::CachedEvent;
pub use crate::helpers::Rumor;
use crate::signers::{PrivateKeySigner, Signer};
use rand::Rng;

pub type GiftWrapOptions = MetaTagOptions;

#[derive(Clone)]
pub enum RumorInput {
  Template(EventTemplate),
  Factory(EventFactory),
  Stamped(UnsignedEvent),
  Rumor(Rumor),
}

impl<K> From<EventFactory<K>> for RumorInput {
  fn from(value: EventFactory<K>) -> Self {
    Self::Factory(value.erase_marker())
  }
}
impl From<EventTemplate> for RumorInput {
  fn from(value: EventTemplate) -> Self {
    Self::Template(value)
  }
}
impl From<UnsignedEvent> for RumorInput {
  fn from(value: UnsignedEvent) -> Self {
    Self::Stamped(value)
  }
}
impl From<Rumor> for RumorInput {
  fn from(value: Rumor) -> Self {
    Self::Rumor(value)
  }
}
impl From<Event> for RumorInput {
  fn from(event: Event) -> Self {
    Self::Rumor(Rumor {
      id: event.id,
      pubkey: event.pubkey,
      template: EventTemplate {
        kind: event.kind,
        created_at: event.created_at,
        content: event.content,
        tags: event.tags,
      },
    })
  }
}

fn random_now() -> u64 {
  core::unix_now().saturating_sub(rand::thread_rng().gen_range(0..3600))
}

pub async fn to_rumor(input: impl Into<RumorInput>, signer: Option<&dyn Signer>) -> Outcome<Rumor> {
  let unsigned = match input.into() {
    RumorInput::Rumor(rumor) => return Ok(rumor),
    RumorInput::Stamped(event) => event,
    RumorInput::Template(template) => {
      stamp(template, signer.ok_or(FactoryError::MissingSigner)?).await?
    }
    RumorInput::Factory(factory) => {
      let template = factory.build().await?;
      stamp(template, signer.ok_or(FactoryError::MissingSigner)?).await?
    }
  };
  let mut rumor = Rumor {
    id: String::new(),
    pubkey: unsigned.pubkey,
    template: unsigned.template,
  };
  rumor.id = core::get_event_hash(&rumor);
  Ok(rumor)
}

pub enum GiftWrapSource<'a> {
  Snapshot(CachedEvent),
  Cached(&'a mut CachedEvent),
}

impl From<&Rumor> for GiftWrapSource<'_> {
  fn from(value: &Rumor) -> Self {
    Self::Snapshot(CachedEvent::new(value.clone().into()))
  }
}
impl From<&Event> for GiftWrapSource<'_> {
  fn from(value: &Event) -> Self {
    Self::Snapshot(value.clone().into())
  }
}
impl From<&CachedEvent> for GiftWrapSource<'_> {
  fn from(value: &CachedEvent) -> Self {
    Self::Snapshot(value.clone())
  }
}
impl<'a> From<&'a mut CachedEvent> for GiftWrapSource<'a> {
  fn from(value: &'a mut CachedEvent) -> Self {
    Self::Cached(value)
  }
}
impl AsMut<CachedEvent> for GiftWrapSource<'_> {
  fn as_mut(&mut self) -> &mut CachedEvent {
    match self {
      Self::Snapshot(event) => event,
      Self::Cached(event) => event,
    }
  }
}

pub async fn seal_rumor<'a>(
  input: impl Into<GiftWrapSource<'a>>,
  recipient: &str,
  signer: Option<&dyn Signer>,
) -> Outcome<CachedEvent> {
  let signer = signer.ok_or(FactoryError::MissingSigner)?;
  let mut source = input.into();
  let rumor = source.as_mut();
  // The wire representation of a CachedEvent includes a signature field.
  // A NIP-59 rumor must omit the field entirely, even when it is empty.
  let plaintext = serde_json::json!({
    "id":rumor.id, "pubkey":rumor.pubkey, "created_at":rumor.created_at,
    "kind":rumor.kind, "tags":rumor.tags, "content":rumor.content
  })
  .to_string();
  let draft = EventTemplate {
    kind: 13,
    created_at: random_now(),
    tags: vec![],
    content: signer.nip44_encrypt(recipient, &plaintext).await?,
  };
  let mut seal = CachedEvent::new(signer.sign_event(draft).await?);
  core::set_encrypted_content_cache(&mut seal, plaintext);
  common::link_seal(&mut seal, rumor);
  Ok(seal)
}

pub async fn wrap_seal<'a>(
  input: impl Into<GiftWrapSource<'a>>,
  recipient: &str,
  options: GiftWrapOptions,
) -> Outcome<CachedEvent> {
  let mut source = input.into();
  let seal = source.as_mut();
  let mut gift = wrap_with_ephemeral(seal, recipient, options, &PrivateKeySigner::new()).await?;
  if let Some(mut rumor) = core::get_cached_value::<CachedEvent>(seal, core::RUMOR_SYMBOL).cloned()
  {
    common::link_gift_wrap(&mut gift, seal, &mut rumor);
  } else {
    core::set_cached_value(seal, core::GIFT_WRAP_SYMBOL, gift.clone());
    core::set_cached_value(&mut gift, core::SEAL_SYMBOL, seal.clone());
  }
  Ok(gift)
}

async fn wrap_with_ephemeral(
  seal: &Event,
  recipient: &str,
  options: GiftWrapOptions,
  ephemeral: &dyn Signer,
) -> Outcome<CachedEvent> {
  let plaintext = serde_json::json!(seal).to_string();
  let mut draft = EventTemplate {
    kind: 1059,
    created_at: random_now(),
    tags: vec![pair("p", recipient)],
    content: ephemeral.nip44_encrypt(recipient, &plaintext).await?,
  };
  set_meta_tags(&mut draft, &options);
  let mut gift = CachedEvent::new(ephemeral.sign_event(draft).await?);
  core::set_encrypted_content_cache(&mut gift, plaintext);
  Ok(gift)
}

pub async fn gift_wrap(
  input: impl Into<RumorInput>,
  recipient: &str,
  signer: &dyn Signer,
  options: GiftWrapOptions,
) -> Outcome<CachedEvent> {
  let rumor = to_rumor(input, Some(signer)).await?;
  let mut rumor = CachedEvent::new(rumor.into());
  let mut seal = seal_rumor(&mut rumor, recipient, Some(signer)).await?;
  wrap_seal(&mut seal, recipient, options).await
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::common::factories::GiftWrapFactory;
  use crate::signers::SignerError;

  enum TestSigner {
    Locked,
    RejectSignature,
    SignOnly,
  }
  #[async_trait::async_trait]
  impl Signer for TestSigner {
    async fn get_public_key(&self) -> Result<String, SignerError> {
      match self {
        Self::Locked => Err(SignerError::Locked),
        _ => Ok("a".repeat(64)),
      }
    }
    async fn nip44_encrypt(&self, _pubkey: &str, _plaintext: &str) -> Result<String, SignerError> {
      Ok("encrypted fixture".into())
    }
    async fn sign_event(&self, draft: EventTemplate) -> Result<Event, SignerError> {
      match self {
        Self::SignOnly => PrivateKeySigner::new().sign_event(draft).await,
        _ => Err(SignerError::Rejected),
      }
    }
  }

  #[tokio::test]
  async fn gift_wrap_stops_before_emitting_if_signing_or_encryption_fails() {
    let signer = PrivateKeySigner::new();
    let recipient = signer.get_public_key().await.unwrap();
    let input = RumorInput::Template(EventTemplate {
      kind: 14,
      ..Default::default()
    });
    let options = GiftWrapOptions::default;
    let valid = GiftWrapFactory::create(&signer, &recipient, input.clone(), options())
      .await
      .unwrap();
    assert_eq!(valid.kind, 1059);
    assert_eq!(
      GiftWrapFactory::create(&TestSigner::Locked, &recipient, input.clone(), options())
        .await
        .err(),
      Some(FactoryError::Signer(SignerError::Locked))
    );
    assert_eq!(
      GiftWrapFactory::create(
        &TestSigner::RejectSignature,
        &recipient,
        input.clone(),
        options()
      )
      .await
      .err(),
      Some(FactoryError::Signer(SignerError::Rejected))
    );
    assert!(
      GiftWrapFactory::create(&TestSigner::SignOnly, "invalid", input.clone(), options())
        .await
        .is_err()
    );
    let rumor = to_rumor(input.clone(), Some(&signer)).await.unwrap();
    assert!(to_rumor(input, None).await.is_err());
    let from_stamp = to_rumor(
      RumorInput::Stamped(UnsignedEvent {
        pubkey: rumor.pubkey.clone(),
        template: rumor.template.clone(),
      }),
      None,
    )
    .await
    .unwrap();
    assert_eq!(from_stamp.id, rumor.id);
    let unchanged = to_rumor(RumorInput::Rumor(rumor.clone()), None)
      .await
      .unwrap();
    assert_eq!(unchanged.id, rumor.id);
    let nested = RumorInput::from(EventFactory::new(rumor.template.clone()));
    assert!(to_rumor(nested.clone(), None).await.is_err());
    assert!(
      to_rumor(nested.clone(), Some(&TestSigner::Locked))
        .await
        .is_err()
    );
    assert_eq!(to_rumor(nested, Some(&signer)).await.unwrap().id, rumor.id);
    let invalid = EventFactory::new(rumor.template.clone())
      .try_transform(|_| Err(FactoryError::Invalid("Inner event failed")));
    assert_eq!(
      to_rumor(RumorInput::from(invalid), Some(&signer))
        .await
        .err(),
      Some(FactoryError::Invalid("Inner event failed"))
    );
    let seal = seal_rumor(&rumor, &recipient, Some(&signer)).await.unwrap();
    assert_eq!(
      wrap_with_ephemeral(&seal, &recipient, options(), &TestSigner::RejectSignature)
        .await
        .err(),
      Some(FactoryError::Signer(SignerError::Rejected))
    );
  }

  #[tokio::test]
  async fn individual_layers_link_both_directions_without_serializing_plaintext() {
    let signer = PrivateKeySigner::new();
    let one = PrivateKeySigner::new().public_key();
    let two = PrivateKeySigner::new().public_key();
    let rumor = to_rumor(
      EventTemplate {
        kind: 14,
        content: "private".into(),
        created_at: core::unix_now(),
        ..Default::default()
      },
      Some(&signer),
    )
    .await
    .unwrap();
    let mut source = CachedEvent::new(rumor.into());
    assert_eq!(
      seal_rumor(&mut source, &one, None).await.err(),
      Some(FactoryError::MissingSigner)
    );
    assert!(seal_rumor(&mut source, "bad", Some(&signer)).await.is_err());
    assert!(common::get_rumor_seals(&source).is_empty());
    let mut first = seal_rumor(&mut source, &one, Some(&signer)).await.unwrap();
    assert_eq!(common::get_seal_rumor(&first).unwrap().id, source.id);
    assert_eq!(common::get_rumor_seals(&source)[0].id, first.id);
    let wrapped = wrap_seal(&mut first, &one, Default::default())
      .await
      .unwrap();
    assert_eq!(common::get_seal_gift_wrap(&first).unwrap().id, wrapped.id);
    assert_eq!(common::get_gift_wrap_seal(&wrapped).unwrap().id, first.id);
    assert_eq!(
      common::get_gift_wrap_rumor(&wrapped).unwrap().content,
      "private"
    );
    let mut second = seal_rumor(&mut source, &two, Some(&signer)).await.unwrap();
    let other = wrap_seal(&mut second, &two, Default::default())
      .await
      .unwrap();
    let gifts = common::get_rumor_gift_wraps(&source);
    assert_eq!(gifts.len(), 2);
    assert_eq!(gifts[0].id, wrapped.id);
    assert_eq!(gifts[1].id, other.id);
    for event in [&wrapped, &first, &other, &second] {
      let raw = serde_json::to_string(event).unwrap();
      assert_eq!(raw, serde_json::to_string(event.as_ref()).unwrap());
      assert!(serde_json::from_str::<Event>(&raw).is_ok());
    }
    let forwarded = wrap_seal(&second, &two, Default::default()).await.unwrap();
    assert_eq!(
      common::get_gift_wrap_rumor(&forwarded).unwrap().id,
      source.id
    );
    let mut received = CachedEvent::new(first.into_event());
    let rewrapped = wrap_seal(&mut received, &one, Default::default())
      .await
      .unwrap();
    assert_eq!(
      common::get_seal_gift_wrap(&received).unwrap().id,
      rewrapped.id
    );
    assert_eq!(
      common::get_gift_wrap_seal(&rewrapped).unwrap().id,
      received.id
    );
    assert!(common::get_gift_wrap_rumor(&rewrapped).is_none());
    assert!(
      wrap_seal(&mut received, "bad", Default::default())
        .await
        .is_err()
    );
    assert_eq!(
      common::get_seal_gift_wrap(&received).unwrap().id,
      rewrapped.id
    );
  }
}
