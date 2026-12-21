use crate::Event;
use crate::helpers::{self, AddressPointer};
use crate::signers::Signer;

use super::{
  CachedTemplate, CachedUnsignedEvent, EventTemplate, FactoryError, MetaTagOptions,
  ModifyTagsOptions, Tag, Tags, UnsignedEvent, builder::random_identifier,
};

mod content;
mod encrypted;
mod mailboxes;
pub mod tag;

pub use content::*;
pub use encrypted::*;
pub use mailboxes::*;
pub use tag as tag_operations;

pub fn strip_signature(event: &Event) -> UnsignedEvent {
  UnsignedEvent {
    pubkey: event.pubkey.clone(),
    template: EventTemplate {
      kind: event.kind,
      created_at: event.created_at,
      tags: event.tags.clone(),
      content: event.content.clone(),
    },
  }
}

pub fn strip_stamp(event: UnsignedEvent) -> EventTemplate {
  event.template
}

pub fn strip_symbols(draft: &mut CachedTemplate) {
  draft.cache = Default::default();
}

pub fn update_created_at(draft: &mut EventTemplate) {
  draft.created_at = helpers::unix_now();
}

pub fn include_replaceable_identifier(draft: &mut EventTemplate, id: Option<&str>) {
  if helpers::is_addressable_kind(draft.kind)
    && !draft
      .tags
      .iter()
      .find(|t| t.first().is_some_and(|s| s == "d"))
      .and_then(|t| t.get(1))
      .is_some_and(|v| !v.is_empty())
  {
    include_singleton_tag(
      draft,
      vec!["d".into(), id.map_or_else(random_identifier, String::from)],
      true,
    );
  }
}

pub fn include_alt_tag(draft: &mut EventTemplate, alt: &str) {
  include_singleton_tag(draft, vec!["alt".into(), alt.into()], true);
}

pub fn set_expiration_timestamp(draft: &mut EventTemplate, timestamp: u64) {
  include_singleton_tag(
    draft,
    vec!["expiration".into(), timestamp.to_string()],
    true,
  );
}

pub fn set_protected(draft: &mut EventTemplate, enabled: bool) {
  if enabled {
    include_singleton_tag(draft, vec!["-".into()], true);
  } else {
    tag::remove_singleton_tag(&mut draft.tags, "-");
  }
}

pub fn set_meta_tags(draft: &mut EventTemplate, options: &MetaTagOptions) {
  if options.protected == Some(true) {
    set_protected(draft, true);
  }
  if let Some(timestamp) = options.expiration.filter(|&ts| ts > 0) {
    set_expiration_timestamp(draft, timestamp);
  }
  if let Some(alt) = options.alt.as_deref().filter(|alt| !alt.is_empty()) {
    include_alt_tag(draft, alt);
  }
}

pub fn set_client(
  draft: &mut EventTemplate,
  name: &str,
  pointer: Option<&AddressPointer>,
  replace: bool,
) {
  // Client hints identify software and must not escape on private messages.
  if matches!(draft.kind, 4 | 13 | 14 | 1059) {
    return;
  }
  let mut tag = vec!["client".into(), name.into()];
  if let Some(pointer) = pointer {
    tag.push(helpers::create_replaceable_address(
      31990,
      &pointer.pubkey,
      Some(&pointer.identifier),
    ));
    if let Some(relay) = pointer
      .relays
      .iter()
      .find(|url| helpers::is_safe_relay_url(url))
      .and_then(|url| helpers::normalize_url(url).ok())
    {
      tag.push(relay);
    }
  }
  include_singleton_tag(draft, tag, replace);
}

pub(super) async fn public_key(signer: &dyn Signer) -> Result<String, FactoryError> {
  if let Some(key) = signer.get_known_public_key() {
    Ok(key)
  } else {
    Ok(signer.get_public_key().await?)
  }
}

pub async fn stamp(
  template: EventTemplate,
  signer: &dyn Signer,
) -> Result<UnsignedEvent, FactoryError> {
  Ok(UnsignedEvent {
    pubkey: public_key(signer).await?,
    template,
  })
}

pub async fn stamp_cached(
  draft: CachedTemplate,
  signer: &dyn Signer,
) -> Result<CachedUnsignedEvent, FactoryError> {
  Ok(CachedUnsignedEvent {
    pubkey: public_key(signer).await?,
    draft,
  })
}

pub async fn sign(draft: EventTemplate, signer: &dyn Signer) -> Result<Event, FactoryError> {
  let unsigned = stamp(draft, signer).await?;
  sign_unsigned(unsigned, signer).await
}

pub async fn sign_unsigned(
  unsigned: UnsignedEvent,
  signer: &dyn Signer,
) -> Result<Event, FactoryError> {
  let kind = unsigned.template.kind;
  let event = signer.sign_event(unsigned.template).await?;
  if event.pubkey != unsigned.pubkey {
    return Err(FactoryError::ModifiedAuthor);
  }
  if !crate::helpers::is_kind(&event, &[kind]) {
    return Err(FactoryError::ModifiedKind);
  }
  Ok(event)
}

pub fn include_singleton_tag(draft: &mut EventTemplate, tag: Tag, replace: bool) {
  tag::set_singleton_tag(&mut draft.tags, tag, replace);
}

pub fn include_name_value_tag(draft: &mut EventTemplate, tag: Tag, replace: bool) {
  tag::add_name_value_tag(&mut draft.tags, tag, replace);
}

pub fn modify_public_tags(draft: &mut EventTemplate, op: impl FnOnce(&mut Tags)) {
  op(&mut draft.tags);
}

pub async fn modify_tags(
  draft: &mut CachedTemplate,
  options: &ModifyTagsOptions,
  signer: Option<&dyn Signer>,
) -> Result<(), FactoryError> {
  // Stage a batch so failure to decrypt never leaves a half-moved private tag.
  let mut next = draft.clone();
  for op in &options.public {
    op(&mut next.template.tags)?;
  }
  if !options.hidden.is_empty() {
    modify_hidden_tags(
      &mut next,
      signer.ok_or(FactoryError::MissingSigner)?,
      |_, tags| options.hidden.iter().try_for_each(|op| op(tags)),
    )
    .await?;
  }
  *draft = next;
  Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeleteTarget {
  Id(String),
  Event(Event),
}

impl From<&str> for DeleteTarget {
  fn from(value: &str) -> Self {
    Self::Id(value.into())
  }
}

impl From<String> for DeleteTarget {
  fn from(value: String) -> Self {
    Self::Id(value)
  }
}

impl From<Event> for DeleteTarget {
  fn from(value: Event) -> Self {
    Self::Event(value)
  }
}

impl From<&Event> for DeleteTarget {
  fn from(value: &Event) -> Self {
    Self::Event(value.clone())
  }
}

pub fn set_delete_events(draft: &mut EventTemplate, targets: &[DeleteTarget]) {
  for target in targets {
    let (id, kind, address) = match target {
      DeleteTarget::Id(id) => (id, None, None),
      DeleteTarget::Event(event) => (
        &event.id,
        Some(event.kind),
        helpers::get_replaceable_address(event),
      ),
    };
    if let Some(kind) = kind {
      tag::ensure_delete_tag(&mut draft.tags, "k", &kind.to_string());
    }
    tag::ensure_delete_tag(&mut draft.tags, "e", id);
    if let Some(address) = address {
      tag::ensure_delete_tag(&mut draft.tags, "a", &address);
    }
  }
}
