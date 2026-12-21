use super::*;

pub mod badge {
  use super::*;

  #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
  pub struct ImageDimensions {
    pub width: Option<u64>,
    pub height: Option<u64>,
  }

  fn image_tag(name: &str, url: &str, dimensions: ImageDimensions) -> Tag {
    let mut tag = pair(name, url);
    match (dimensions.width, dimensions.height) {
      (Some(w), Some(h)) => tag.push(format!("{w}x{h}")),
      (Some(w), None) => tag.push(w.to_string()),
      (None, Some(h)) => tag.push(format!("x{h}")),
      (None, None) => {}
    }
    tag
  }

  setters!(set_identifier:&str=>"d");
  pub fn set_name(draft: &mut Draft, name: Option<&str>) {
    optional(draft, "name", name);
  }
  pub fn set_description(draft: &mut Draft, value: Option<&str>) {
    optional(draft, "description", value);
  }
  pub fn set_hero_image(draft: &mut Draft, url: &str, dimensions: ImageDimensions) {
    singleton(&mut draft.tags, image_tag("image", url, dimensions));
  }
  pub fn clear_hero_image(draft: &mut Draft) {
    clear(&mut draft.tags, "image");
  }
  pub fn add_thumbnail(draft: &mut Draft, url: &str, dimensions: ImageDimensions) {
    include(&mut draft.tags, image_tag("thumb", url, dimensions));
  }
  pub fn remove_thumbnail(draft: &mut Draft, url: &str) {
    remove(&mut draft.tags, "thumb", url);
  }
  pub fn clear_thumbnails(draft: &mut Draft) {
    clear(&mut draft.tags, "thumb");
  }
}

pub mod badge_award {
  use super::*;
  use crate::factory::operations::tag;
  pub fn set_badge_pointer(draft: &mut Draft, input: &Address, hint: Option<&str>) -> Outcome {
    let pointer = input.pointer()?;
    clear_badge_pointer(draft);
    tag::add_address_pointer_tag(&mut draft.tags, &pointer, hint, true);
    Ok(())
  }
  pub async fn set_badge_pointer_with(
    draft: &mut Draft,
    input: &Address,
    resolve: impl AsyncFnOnce(&str) -> Outcome<Option<String>>,
  ) -> Outcome {
    let pointer = input.pointer()?;
    let mut replacement = Vec::new();
    tag::add_address_pointer_tag_with(&mut replacement, &pointer, resolve, true).await?;
    clear_badge_pointer(draft);
    draft.tags.extend(replacement);
    Ok(())
  }
  pub fn clear_badge_pointer(draft: &mut Draft) {
    clear(&mut draft.tags, "a");
  }
  pub fn set_recipients(draft: &mut Draft, recipients: &[ProfilePointer]) {
    clear_recipients(draft);
    for recipient in recipients {
      add_recipient(draft, recipient, None);
    }
  }
  pub fn add_recipient(draft: &mut Draft, recipient: &ProfilePointer, _hint: Option<&str>) {
    // Applesauce uses the recipient pointer's relays and ignores a separate hint.
    tag::add_profile_pointer_tag(&mut draft.tags, recipient, None, true);
  }
  pub fn remove_recipient(draft: &mut Draft, recipient: &ProfilePointer) {
    tag::remove_profile_pointer_tag(&mut draft.tags, &recipient.pubkey);
  }
  pub fn clear_recipients(draft: &mut Draft) {
    clear(&mut draft.tags, "p");
  }
}

pub mod profile_badges {
  use super::*;
  use common::ProfileBadgeSlot;

  #[derive(Clone, Debug)]
  pub enum AwardTarget {
    Id(String),
    Pointer(EventPointer),
    Event(Event),
  }

  impl From<&str> for AwardTarget {
    fn from(value: &str) -> Self {
      Self::Id(value.into())
    }
  }
  impl From<String> for AwardTarget {
    fn from(value: String) -> Self {
      Self::Id(value)
    }
  }
  impl From<EventPointer> for AwardTarget {
    fn from(value: EventPointer) -> Self {
      Self::Pointer(value)
    }
  }
  impl From<&Event> for AwardTarget {
    fn from(value: &Event) -> Self {
      Self::Event(value.clone())
    }
  }

  #[derive(Clone, Debug)]
  pub struct ProfileBadgeSlotInput {
    pub badge: Address,
    pub award: AwardTarget,
  }

  impl From<ProfileBadgeSlot> for ProfileBadgeSlotInput {
    fn from(value: ProfileBadgeSlot) -> Self {
      Self {
        badge: value.badge.into(),
        award: value.award.into(),
      }
    }
  }

  fn badge_pointer(input: &Address) -> Outcome<AddressPointer> {
    match input {
      Address::Coordinate(s) => core::normalize_to_address_pointer(s),
      Address::Pointer(p) => Some(p.clone()),
      Address::Event(e) if common::is_valid_badge(e) => {
        core::get_address_pointer_for_event(e, vec![])
      }
      Address::Event(_) => None,
    }
    .ok_or(FactoryError::Invalid("Invalid badge pointer provided"))
  }
  fn award_pointer(input: &AwardTarget) -> Outcome<EventPointer> {
    match input {
      AwardTarget::Id(s) => core::normalize_to_event_pointer(s),
      AwardTarget::Pointer(p) => Some(p.clone()),
      AwardTarget::Event(e) if common::is_valid_badge_award(e) => {
        Some(core::get_event_pointer_for_event(e, vec![]))
      }
      AwardTarget::Event(_) => None,
    }
    .ok_or(FactoryError::Invalid("Invalid award pointer provided"))
  }
  fn encode(input: &ProfileBadgeSlotInput) -> Outcome<[Tag; 2]> {
    Ok([
      core::create_a_tag_from_address_pointer(&badge_pointer(&input.badge)?),
      core::create_e_tag_from_event_pointer(&award_pointer(&input.award)?),
    ])
  }

  fn remove_pairs(tags: &mut Tags, target: Option<(&str, &str)>) {
    // Only adjacent a/e pairs form slots. Malformed pairs are removed by a full clear,
    // but targeted edits need two parseable references.
    let mut source = std::mem::take(tags).into_iter().peekable();
    while let Some(tag) = source.next() {
      if named(&tag, "a")
        && let Some(next) = source.peek().filter(|next| named(next, "e"))
        && target.is_none_or(|(name, value)| {
          let Some(badge) = core::get_address_pointer_from_a_tag(&tag) else {
            return false;
          };
          let Some(award) = core::get_event_pointer_from_e_tag(next) else {
            return false;
          };
          if name == "a" {
            core::get_replaceable_address_from_pointer(&badge) == value
          } else {
            award.id == value
          }
        })
      {
        source.next();
      } else {
        tags.push(tag);
      }
    }
  }

  pub fn clear_slots(draft: &mut Draft) {
    remove_pairs(&mut draft.tags, None);
  }
  pub fn set_slots(draft: &mut Draft, slots: &[ProfileBadgeSlotInput]) -> Outcome {
    let pairs = slots.iter().map(encode).collect::<Outcome<Vec<_>>>()?;
    clear_slots(draft);
    draft.tags.extend(pairs.into_iter().flatten());
    Ok(())
  }
  pub fn add_slot(draft: &mut Draft, slot: &ProfileBadgeSlotInput) -> Outcome {
    let pair = encode(slot)?;
    remove_pairs(&mut draft.tags, Some(("a", &pair[0][1])));
    draft.tags.extend(pair);
    Ok(())
  }
  pub fn remove_slot_by_badge(draft: &mut Draft, badge: &Address) -> Outcome {
    let address = core::get_replaceable_address_from_pointer(&badge_pointer(badge)?);
    remove_pairs(&mut draft.tags, Some(("a", &address)));
    Ok(())
  }
  pub fn remove_slot_by_award(draft: &mut Draft, award: &AwardTarget) -> Outcome {
    remove_pairs(&mut draft.tags, Some(("e", &award_pointer(award)?.id)));
    Ok(())
  }
  fn slot_position(tags: &[Tag], index: usize) -> Option<usize> {
    tags
      .windows(2)
      .enumerate()
      .filter(|(_, pair)| named(&pair[0], "a") && named(&pair[1], "e"))
      .nth(index)
      .map(|(i, _)| i)
  }
  pub fn insert_slot(draft: &mut Draft, index: isize, slot: &ProfileBadgeSlotInput) -> Outcome {
    let start = slot_position(&draft.tags, index.max(0) as usize).unwrap_or(draft.tags.len());
    draft.tags.splice(start..start, encode(slot)?);
    Ok(())
  }
  pub fn prepend_slot(draft: &mut Draft, slot: &ProfileBadgeSlotInput) -> Outcome {
    insert_slot(draft, 0, slot)
  }
  pub fn append_slot(draft: &mut Draft, slot: &ProfileBadgeSlotInput) -> Outcome {
    draft.tags.extend(encode(slot)?);
    Ok(())
  }
  pub fn set_slot(draft: &mut Draft, index: isize, slot: &ProfileBadgeSlotInput) -> Outcome {
    let pair = encode(slot)?;
    let start = slot_position(&draft.tags, index as usize)
      .ok_or(FactoryError::Invalid("Slot index out of range"))?;
    draft.tags.splice(start..start + 2, pair);
    Ok(())
  }
}
