use std::future::IntoFuture;
use std::marker::PhantomData;
use std::sync::Arc;

use futures_util::future::BoxFuture;
use parking_lot::RwLock;
use rand::Rng;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use zeroize::Zeroizing;

use crate::Event;
use crate::helpers::{
  AddressPointer, CachedEvent, EncryptionRegistry, ValueCache, is_addressable_kind, is_replaceable,
  unix_now,
};
use crate::signers::{Signer, SignerError};

use super::{EncryptionMethod, EventTemplate, Operation, operations};

pub use crate::helpers::{Tag, Tags};
pub type TagOperation = Arc<dyn Fn(&mut Tags) -> Result<(), FactoryError> + Send + Sync>;
pub type EventOperation = Arc<dyn Fn(&mut EventTemplate) -> Result<(), FactoryError> + Send + Sync>;
type HiddenOperation = Arc<dyn Fn(&Tags, &mut Tags) -> Result<(), FactoryError> + Send + Sync>;
type AsyncOperation = Arc<
  dyn for<'a> Fn(
      &'a mut EventTemplate,
      Option<&'a dyn Signer>,
    ) -> BoxFuture<'a, Result<(), FactoryError>>
    + Send
    + Sync,
>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnsignedEvent {
  pub pubkey: String,
  #[serde(flatten)]
  pub template: EventTemplate,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MetaTagOptions {
  pub protected: Option<bool>,
  pub expiration: Option<u64>,
  pub alt: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TextContentOptions {
  pub emojis: Vec<Emoji>,
  pub content_warning: Option<ContentWarning>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Emoji {
  pub shortcode: String,
  pub url: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub address: Option<AddressPointer>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AltTag(Option<String>);

impl From<String> for AltTag {
  fn from(value: String) -> Self {
    Self(Some(value))
  }
}

impl From<&str> for AltTag {
  fn from(value: &str) -> Self {
    Self(Some(value.to_owned()))
  }
}

impl From<&String> for AltTag {
  fn from(value: &String) -> Self {
    Self(Some(value.clone()))
  }
}

impl From<Option<&str>> for AltTag {
  fn from(value: Option<&str>) -> Self {
    Self(value.map(str::to_owned))
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ContentWarning {
  Enabled(bool),
  Text(String),
}

impl From<bool> for ContentWarning {
  fn from(value: bool) -> Self {
    Self::Enabled(value)
  }
}

impl From<&str> for ContentWarning {
  fn from(value: &str) -> Self {
    Self::Text(value.into())
  }
}

impl From<String> for ContentWarning {
  fn from(value: String) -> Self {
    Self::Text(value)
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum FactoryError {
  #[error("missing signer")]
  MissingSigner,
  #[error(transparent)]
  Signer(#[from] SignerError),
  #[error("signer changed the event author")]
  ModifiedAuthor,
  #[error("signer changed the event kind")]
  ModifiedKind,
  #[error("event kind {0} does not support encrypted content")]
  UnsupportedEncryption(u64),
  #[error("event kind {0} does not support hidden tags")]
  UnsupportedHiddenTags(u64),
  #[error("invalid hidden tag payload")]
  InvalidHiddenTags,
  #[error("invalid URL")]
  InvalidUrl(#[from] url::ParseError),
  #[error("{0}")]
  Invalid(&'static str),
}

// A 21-character URL-safe identifier with the same alphabet and size as nanoid.
pub(super) fn random_identifier() -> String {
  const ALPHABET: &[u8] = b"_-0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
  let mut rng = rand::thread_rng();
  (0..21)
    .map(|_| ALPHABET[rng.gen_range(0..64)] as char)
    .collect()
}

pub fn blank_event_template(kind: u64) -> EventTemplate {
  let mut template = EventTemplate {
    kind,
    created_at: unix_now(),
    ..Default::default()
  };
  if is_addressable_kind(kind) {
    template.tags.push(vec!["d".into(), random_identifier()]);
  }
  template
}

pub fn to_event_template(event: &Event) -> EventTemplate {
  let now = unix_now();
  // Same-second writes must still win the replacement comparison.
  let created_at = if is_replaceable(event.kind) {
    now.max(event.created_at.saturating_add(1))
  } else {
    now
  };
  EventTemplate {
    kind: event.kind,
    tags: event.tags.clone(),
    created_at,
    content: event.content.clone(),
  }
}

// Keep plaintext away from the wire type and its Debug representation. The
// cache travels with a draft through tag changes, never across kind changes.
#[derive(Clone, Serialize)]
#[serde(transparent)]
pub struct CachedTemplate {
  pub(super) template: EventTemplate,
  #[serde(skip)]
  pub(super) cache: ValueCache,
  #[serde(skip)]
  registry: Option<Arc<EncryptionRegistry>>,
}

impl CachedTemplate {
  pub fn new(template: EventTemplate) -> Self {
    Self {
      template,
      cache: ValueCache::default(),
      registry: None,
    }
  }

  pub fn template(&self) -> &EventTemplate {
    &self.template
  }

  pub fn cache(&self) -> &ValueCache {
    &self.cache
  }

  pub fn cache_mut(&mut self) -> &mut ValueCache {
    &mut self.cache
  }

  pub fn with_encryption_registry(mut self, registry: impl Into<Arc<EncryptionRegistry>>) -> Self {
    self.registry = Some(registry.into());
    self
  }

  pub(super) fn encryption_method(&self) -> Option<EncryptionMethod> {
    let kind = self.template.kind;
    match &self.registry {
      Some(registry) => registry.encryption_method(kind),
      None => crate::helpers::encryption_method(kind),
    }
  }

  pub(super) fn can_have_hidden_tags(&self) -> bool {
    let kind = self.template.kind;
    match &self.registry {
      Some(registry) => registry.can_have_hidden_tags(kind),
      None => crate::helpers::can_have_hidden_tags(kind),
    }
  }

  pub fn encrypted_content(&self) -> Option<&str> {
    self
      .cache
      .get::<String>(crate::helpers::ENCRYPTED_CONTENT_SYMBOL)
      .map(String::as_str)
  }

  pub fn hidden_tags(&self) -> Option<Tags> {
    if !self.can_have_hidden_tags() {
      return None;
    }
    if let Some(tags) = self.cache.get::<Tags>(crate::helpers::HIDDEN_TAGS_SYMBOL) {
      return Some(tags.clone());
    }
    self
      .encrypted_content()
      .and_then(crate::helpers::parse_hidden_tags)
  }

  pub fn into_template(self) -> EventTemplate {
    self.template
  }
}

#[derive(Clone, Serialize)]
pub struct CachedUnsignedEvent {
  pub(super) pubkey: String,
  #[serde(flatten)]
  pub(super) draft: CachedTemplate,
}

impl CachedUnsignedEvent {
  pub fn pubkey(&self) -> &str {
    &self.pubkey
  }

  pub fn draft(&self) -> &CachedTemplate {
    &self.draft
  }

  pub fn into_unsigned(self) -> UnsignedEvent {
    UnsignedEvent {
      pubkey: self.pubkey,
      template: self.draft.into_template(),
    }
  }

  pub async fn sign(self, signer: &dyn Signer) -> Result<CachedEvent, FactoryError> {
    let draft = self.draft;
    let unsigned = UnsignedEvent {
      pubkey: self.pubkey,
      template: draft.template,
    };
    let mut signed = CachedEvent::new(operations::sign_unsigned(unsigned, signer).await?);
    if let Some(registry) = draft.registry {
      registry.apply(&mut signed);
    }
    if let Some(plaintext) = draft
      .cache
      .get::<String>(crate::helpers::ENCRYPTED_CONTENT_SYMBOL)
    {
      crate::helpers::set_encrypted_content_cache(&mut signed, plaintext.clone());
    }
    signed
      .cache_mut()
      .copy_missing(&draft.cache, crate::helpers::PRESERVE_EVENT_SYMBOLS);
    Ok(signed)
  }
}

type SignerRef = Arc<RwLock<Option<Arc<dyn Signer>>>>;

#[derive(Clone)]
enum Step {
  Transform(EventOperation),
  Async(AsyncOperation),
  Hidden(HiddenOperation),
  HiddenAsync(Operation<Tags, Tags>),
  Encrypt {
    recipient: Option<String>,
    plaintext: Zeroizing<String>,
    method: Option<EncryptionMethod>,
  },
  Strip(SignerRef),
}

#[derive(Clone, Default)]
pub struct ModifyTagsOptions {
  pub public: Vec<TagOperation>,
  pub hidden: Vec<TagOperation>,
}

#[derive(Clone)]
pub struct EventFactory<K = ()> {
  draft: CachedTemplate,
  // Sibling chains intentionally share their default signer, like the JS
  // signer reference. Every build takes its own snapshot before any await.
  signer: SignerRef,
  steps: Vec<Step>,
  expiration_tag: &'static str,
  marker: PhantomData<fn() -> K>,
}

impl EventFactory {
  pub fn from_cached(draft: CachedTemplate) -> Self {
    Self::typed_cached(draft)
  }

  pub fn new(template: EventTemplate) -> Self {
    Self::typed(template)
  }

  pub fn from_kind(kind: u64) -> Self {
    Self::new(EventTemplate {
      kind,
      created_at: unix_now(),
      ..Default::default()
    })
  }

  pub fn from_event(event: &Event) -> Self {
    Self::new(to_event_template(event))
  }

  // Kind markers constrain the builder API. Erase them before execution so
  // all specializations share one implementation of the async operation loop.
  async fn resolve(self, signer: Option<&dyn Signer>) -> Result<CachedTemplate, FactoryError> {
    let mut draft = self.draft;
    // A strip starts a fresh chain. Earlier encryption steps must keep the
    // old account, even when the new chain is signed by a different key.
    for group in self
      .steps
      .split_inclusive(|step| matches!(step, Step::Strip(_)))
    {
      let previous_signer;
      let signer = match group.last() {
        Some(Step::Strip(owner)) => {
          previous_signer = owner.read().clone();
          previous_signer.as_deref()
        }
        _ => signer,
      };
      for step in group {
        let previous = (!draft.cache.is_empty()
          && matches!(step, Step::Transform(_) | Step::Async(_)))
        .then(|| (draft.template.kind, draft.template.content.clone()));
        match step {
          Step::Hidden(op) => {
            operations::modify_hidden_tags(
              &mut draft,
              signer.ok_or(FactoryError::MissingSigner)?,
              &**op,
            )
            .await?;
          }
          Step::HiddenAsync(op) => {
            operations::modify_hidden_tags_async(
              &mut draft,
              signer.ok_or(FactoryError::MissingSigner)?,
              op.clone(),
            )
            .await?;
          }
          Step::Encrypt {
            recipient,
            plaintext,
            method,
          } => {
            let signer = signer.ok_or(FactoryError::MissingSigner)?;
            if let Some(target) = recipient {
              operations::set_encrypted_content(&mut draft, target, plaintext, signer, *method)
                .await?;
            } else {
              operations::set_hidden_content(&mut draft, plaintext, signer, *method).await?;
            }
          }
          Step::Strip(_) => operations::strip_symbols(&mut draft),
          Step::Transform(f) => f(&mut draft.template)?,
          Step::Async(f) => f(&mut draft.template, signer).await?,
        }
        if previous.is_some_and(|(kind, content)| {
          kind != draft.template.kind || content != draft.template.content
        }) {
          operations::strip_symbols(&mut draft);
        }
      }
    }
    Ok(draft)
  }
}

impl<K> EventFactory<K> {
  pub fn typed(template: EventTemplate) -> Self {
    Self::typed_cached(CachedTemplate::new(template))
  }

  pub fn typed_cached(draft: CachedTemplate) -> Self {
    Self {
      draft,
      signer: Arc::default(),
      steps: Vec::new(),
      expiration_tag: "expiration",
      marker: PhantomData,
    }
  }

  pub fn with_signer(self, signer: Arc<dyn Signer>) -> Self {
    *self.signer.write() = Some(signer);
    self
  }

  pub fn with_encryption_registry(mut self, registry: impl Into<Arc<EncryptionRegistry>>) -> Self {
    self.draft = self.draft.with_encryption_registry(registry);
    self
  }

  fn step(mut self, op: Step) -> Self {
    self.steps.push(op);
    self
  }

  pub fn transform(self, f: impl Fn(&mut EventTemplate) + Send + Sync + 'static) -> Self {
    self.try_transform(move |draft| {
      f(draft);
      Ok(())
    })
  }

  pub fn try_transform(
    self,
    f: impl Fn(&mut EventTemplate) -> Result<(), FactoryError> + Send + Sync + 'static,
  ) -> Self {
    self.step(Step::Transform(Arc::new(f)))
  }

  pub fn transform_async(
    self,
    f: impl for<'a> Fn(
      &'a mut EventTemplate,
      Option<&'a dyn Signer>,
    ) -> BoxFuture<'a, Result<(), FactoryError>>
    + Send
    + Sync
    + 'static,
  ) -> Self {
    self.step(Step::Async(Arc::new(f)))
  }

  pub fn erase_marker(self) -> EventFactory {
    EventFactory {
      draft: self.draft,
      signer: self.signer,
      steps: self.steps,
      expiration_tag: self.expiration_tag,
      marker: PhantomData,
    }
  }

  pub fn inherit_content_cache(mut self, source: &CachedEvent) -> Self {
    if source.kind == self.draft.template.kind && source.content == self.draft.template.content {
      self
        .draft
        .cache
        .copy_missing(source.cache(), &[crate::helpers::ENCRYPTED_CONTENT_SYMBOL]);
    }
    self
  }

  pub fn strip(self) -> EventFactory {
    EventFactory {
      draft: self.draft,
      signer: Arc::default(),
      steps: self.steps,
      expiration_tag: "expiration",
      marker: PhantomData,
    }
    .step(Step::Strip(self.signer))
  }

  pub fn content(self, content: impl Into<String>) -> Self {
    let content = content.into();
    self.transform(move |draft| draft.content.clone_from(&content))
  }

  pub fn created(self, created_at: u64) -> Self {
    self.transform(move |draft| draft.created_at = created_at)
  }

  pub fn meta(self, options: MetaTagOptions) -> Self {
    self.transform(move |draft| operations::set_meta_tags(draft, &options))
  }

  pub fn alt(self, alt: impl Into<AltTag>) -> Self {
    let AltTag(alt) = alt.into();
    self.transform(move |draft| match &alt {
      Some(text) => operations::include_alt_tag(draft, text),
      None => operations::tag::remove_singleton_tag(&mut draft.tags, "alt"),
    })
  }

  pub fn protected(self, enabled: bool) -> Self {
    self.transform(move |draft| operations::set_protected(draft, enabled))
  }

  pub fn with_expiration_tag(mut self, name: &'static str) -> Self {
    self.expiration_tag = name;
    self
  }

  pub fn expiration(self, timestamp: impl Into<Option<u64>>) -> Self {
    let name = self.expiration_tag;
    let timestamp = timestamp.into();
    self.transform(move |draft| match timestamp {
      Some(timestamp) => {
        operations::include_singleton_tag(draft, vec![name.into(), timestamp.to_string()], true)
      }
      None => operations::tag::remove_singleton_tag(&mut draft.tags, name),
    })
  }

  pub fn content_warning(self, warning: impl Into<ContentWarning>) -> Self {
    let warning = warning.into();
    self.transform(move |draft| operations::set_content_warning(draft, &warning))
  }

  pub fn client_tag(self, name: impl Into<String>, pointer: Option<AddressPointer>) -> Self {
    let name = name.into();
    self.transform(move |draft| operations::set_client(draft, &name, pointer.as_ref(), true))
  }

  pub fn modify_public_tags(self, f: impl Fn(&mut Tags) + Send + Sync + 'static) -> Self {
    self.transform(move |draft| operations::modify_public_tags(draft, &f))
  }

  pub fn modify_public_tags_async(self, operation: Operation<Tags, Tags>) -> Self {
    self.transform_async(move |draft, _| {
      let operation = operation.clone();
      Box::pin(async move {
        draft.tags = operation(std::mem::take(&mut draft.tags)).await?;
        Ok(())
      })
    })
  }

  pub fn modify_hidden_tags_async(self, operation: Operation<Tags, Tags>) -> Self {
    self.step(Step::HiddenAsync(operation))
  }

  pub fn modify_hidden_tags(self, f: impl Fn(&mut Tags) + Send + Sync + 'static) -> Self {
    self.try_modify_hidden_tags(move |tags| {
      f(tags);
      Ok(())
    })
  }

  pub fn try_modify_hidden_tags(
    self,
    f: impl Fn(&mut Tags) -> Result<(), FactoryError> + Send + Sync + 'static,
  ) -> Self {
    self.try_modify_hidden_tags_with_public(move |_, tags| f(tags))
  }

  pub fn try_modify_hidden_tags_with_public(
    self,
    f: impl Fn(&Tags, &mut Tags) -> Result<(), FactoryError> + Send + Sync + 'static,
  ) -> Self {
    self.step(Step::Hidden(Arc::new(f)))
  }

  pub fn modify_tags(self, options: ModifyTagsOptions) -> Self {
    let mut result = self;
    for op in options.public {
      result = result.try_transform(move |draft| op(&mut draft.tags));
    }
    if !options.hidden.is_empty() {
      result = result
        .try_modify_hidden_tags(move |tags| options.hidden.iter().try_for_each(|op| op(tags)));
    }
    result
  }

  pub fn encrypted_content(
    self,
    recipient: impl Into<String>,
    content: impl Into<String>,
    method: Option<EncryptionMethod>,
  ) -> Self {
    self.step(Step::Encrypt {
      recipient: Some(recipient.into()),
      plaintext: Zeroizing::new(content.into()),
      method,
    })
  }

  pub fn hidden_content(
    self,
    content: impl Into<String>,
    method: Option<EncryptionMethod>,
  ) -> Self {
    self.step(Step::Encrypt {
      recipient: None,
      plaintext: Zeroizing::new(content.into()),
      method,
    })
  }

  pub async fn build_cached(self) -> Result<CachedTemplate, FactoryError> {
    let signer = self.signer.read().clone();
    self.erase_marker().resolve(signer.as_deref()).await
  }

  pub async fn build(self) -> Result<EventTemplate, FactoryError> {
    self.build_cached().await.map(CachedTemplate::into_template)
  }

  pub async fn stamp(self) -> Result<UnsignedEvent, FactoryError> {
    let signer = self
      .signer
      .read()
      .clone()
      .ok_or(FactoryError::MissingSigner)?;
    self.stamp_with(signer).await
  }

  pub async fn stamp_with(self, signer: Arc<dyn Signer>) -> Result<UnsignedEvent, FactoryError> {
    self
      .stamp_cached_with(signer)
      .await
      .map(CachedUnsignedEvent::into_unsigned)
  }

  pub async fn stamp_cached(self) -> Result<CachedUnsignedEvent, FactoryError> {
    let signer = self
      .signer
      .read()
      .clone()
      .ok_or(FactoryError::MissingSigner)?;
    self.stamp_cached_with(signer).await
  }

  pub async fn stamp_cached_with(
    self,
    signer: Arc<dyn Signer>,
  ) -> Result<CachedUnsignedEvent, FactoryError> {
    let draft = self.erase_marker().resolve(Some(&*signer)).await?;
    operations::stamp_cached(draft, &*signer).await
  }

  pub async fn sign_cached(self) -> Result<CachedEvent, FactoryError> {
    let signer = self
      .signer
      .read()
      .clone()
      .ok_or(FactoryError::MissingSigner)?;
    self.sign_cached_with(signer).await
  }

  pub async fn sign_cached_with(
    self,
    signer: Arc<dyn Signer>,
  ) -> Result<CachedEvent, FactoryError> {
    self
      .stamp_cached_with(signer.clone())
      .await?
      .sign(&*signer)
      .await
  }

  pub async fn sign(self) -> Result<Event, FactoryError> {
    let signer = self
      .signer
      .read()
      .clone()
      .ok_or(FactoryError::MissingSigner)?;
    self.sign_with(signer).await
  }

  pub async fn sign_with(self, signer: Arc<dyn Signer>) -> Result<Event, FactoryError> {
    let draft = self.erase_marker().resolve(Some(&*signer)).await?;
    operations::sign(draft.template, &*signer).await
  }
}

impl<K: 'static> IntoFuture for EventFactory<K> {
  type Output = Result<EventTemplate, FactoryError>;
  type IntoFuture = BoxFuture<'static, Self::Output>;

  fn into_future(self) -> Self::IntoFuture {
    Box::pin(self.build())
  }
}
