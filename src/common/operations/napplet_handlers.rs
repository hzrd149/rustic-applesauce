use super::*;

#[derive(Clone, Debug)]
pub enum NappletHandlerInput {
  Reference(String),
  Address(AddressPointer),
  Snapshot(EventPointer),
  Manifest(Event),
}

impl From<&str> for NappletHandlerInput {
  fn from(value: &str) -> Self {
    Self::Reference(value.into())
  }
}
impl From<String> for NappletHandlerInput {
  fn from(value: String) -> Self {
    Self::Reference(value)
  }
}
impl From<AddressPointer> for NappletHandlerInput {
  fn from(value: AddressPointer) -> Self {
    Self::Address(value)
  }
}
impl From<EventPointer> for NappletHandlerInput {
  fn from(value: EventPointer) -> Self {
    Self::Snapshot(value)
  }
}
impl From<&Event> for NappletHandlerInput {
  fn from(value: &Event) -> Self {
    Self::Manifest(value.clone())
  }
}

fn address(pointer: &AddressPointer) -> Outcome<Tag> {
  if !common::is_napplet_handler_address(pointer) {
    return Err(FactoryError::Invalid(
      "Expected a named or root napplet address",
    ));
  }
  let mut tag = pair("a", core::get_replaceable_address_from_pointer(pointer));
  tag.extend(relay_hint(&pointer.relays));
  Ok(tag)
}

fn snapshot(pointer: &EventPointer) -> Outcome<Tag> {
  if pointer.kind.is_some_and(|k| k != 5129) || !core::is_hex_key(&pointer.id) {
    return Err(FactoryError::Invalid("Expected a kind 5129 snapshot ID"));
  }
  let mut tag = pair("e", pointer.id.to_ascii_lowercase());
  let hint = relay_hint(&pointer.relays);
  if let Some(author) = &pointer.author {
    tag.push(hint.unwrap_or_default());
    tag.push(author.clone());
  } else {
    tag.extend(hint);
  }
  Ok(tag)
}

pub fn create_napplet_handler_tag(input: &NappletHandlerInput) -> Outcome<Tag> {
  match input {
    NappletHandlerInput::Address(pointer) => address(pointer),
    NappletHandlerInput::Snapshot(pointer) => snapshot(pointer),
    NappletHandlerInput::Reference(reference) => {
      if let Some(pointer) = core::normalize_to_address_pointer(reference) {
        address(&pointer)
      } else {
        snapshot(
          &core::normalize_to_event_pointer(reference)
            .ok_or(FactoryError::Invalid("Invalid napplet reference"))?,
        )
      }
    }
    NappletHandlerInput::Manifest(event) => match event.kind {
      5129 => snapshot(&EventPointer::from(event)),
      15129 | 35129 => address(&AddressPointer {
        kind: event.kind,
        pubkey: event.pubkey.clone(),
        identifier: core::get_replaceable_identifier(event).to_owned(),
        relays: vec![],
      }),
      _ => Err(FactoryError::Invalid("Expected a napplet manifest event")),
    },
  }
}

pub fn get_napplet_handler_reference(input: &NappletHandlerInput) -> Outcome<String> {
  Ok(create_napplet_handler_tag(input)?.swap_remove(1))
}

fn is_handler(tag: &[String]) -> bool {
  matches!(field(tag, 0), "a" | "e")
}

fn handler_for(tag: &[String], reference: &str) -> bool {
  is_handler(tag) && field(tag, 1) == reference
}

fn insert_before(tags: &mut Tags, tag: Tag, predicate: impl Fn(&[String]) -> bool) {
  let index = tags.iter().position(|t| predicate(t)).unwrap_or(tags.len());
  tags.insert(index, tag);
}

fn check(identity: &str) -> Outcome {
  if common::parse_napplet_convention(identity).is_none() {
    return Err(FactoryError::Invalid("Invalid napplet convention identity"));
  }
  Ok(())
}

pub fn add_napplet_handler_tag(tags: &mut Tags, input: &NappletHandlerInput) -> Outcome {
  let tag = create_napplet_handler_tag(input)?;
  if let Some(old) = tags.iter_mut().find(|t| handler_for(t, &tag[1])) {
    *old = tag;
  } else {
    tags.push(tag);
  }
  Ok(())
}

pub fn prefer_napplet_handler_tag(tags: &mut Tags, input: &NappletHandlerInput) -> Outcome {
  let tag = create_napplet_handler_tag(input)?;
  tags.retain(|t| !handler_for(t, &tag[1]));
  insert_before(tags, tag, is_handler);
  Ok(())
}

pub fn remove_napplet_handler_tag(tags: &mut Tags, input: &NappletHandlerInput) -> Outcome {
  let reference = get_napplet_handler_reference(input)?;
  tags.retain(|t| !handler_for(t, &reference));
  Ok(())
}

pub fn add_napplet_intent_handler_tag(
  tags: &mut Tags,
  identity: &str,
  input: &NappletHandlerInput,
) -> Outcome {
  check(identity)?;
  let reference = get_napplet_handler_reference(input)?;
  if !tags
    .iter()
    .any(|t| matches(t, "i", identity) && field(t, 2) == reference)
  {
    tags.push(vec!["i".into(), identity.into(), reference]);
  }
  Ok(())
}

pub fn prefer_napplet_intent_handler_tag(
  tags: &mut Tags,
  identity: &str,
  input: &NappletHandlerInput,
) -> Outcome {
  check(identity)?;
  let reference = get_napplet_handler_reference(input)?;
  tags.retain(|t| !matches(t, "i", identity) || field(t, 2) != reference);
  insert_before(tags, vec!["i".into(), identity.into(), reference], |t| {
    matches(t, "i", identity)
  });
  Ok(())
}

pub fn remove_napplet_intent_handler_tag(
  tags: &mut Tags,
  identity: &str,
  input: Option<&NappletHandlerInput>,
) -> Outcome {
  let reference = input.map(get_napplet_handler_reference).transpose()?;
  tags
    .retain(|t| !matches(t, "i", identity) || reference.as_ref().is_some_and(|r| field(t, 2) != r));
  Ok(())
}

pub fn clear_napplet_handler_tags(tags: &mut Tags) {
  tags.retain(|t| !matches!(field(t, 0), "a" | "e" | "i"));
}
