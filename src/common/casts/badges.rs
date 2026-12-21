use super::*;
use crate::{helpers::get_replaceable_address_from_pointer, rx::combine_latest};

event_cast!(Badge, h::is_valid_badge);
event_cast!(BadgeAward, h::is_valid_badge_award);
event_cast!(ProfileBadges, h::is_valid_profile_badges);

impl Badge {
  fields! {
    identifier: &str = get_replaceable_identifier,
    name: Option<&str> = h::get_badge_name,
    description: Option<&str> = h::get_badge_description,
    image: Option<h::BadgeThumbnail> = h::get_badge_image,
    thumbnails: Vec<h::BadgeThumbnail> = h::get_badge_thumbnails,
  }

  pub fn pointer(&self) -> AddressPointer {
    pointer(&self.event)
  }

  pub fn awards(&self) -> Rx<Vec<BadgeAward>> {
    self.reference("awards", |store| {
      let address = get_replaceable_address_from_pointer(&self.pointer());
      cast_timeline_stream(store.timeline(&[m::tagged(&[8], "a", &address)]), store)
    })
  }
}

impl BadgeAward {
  fields! { pointer: Option<AddressPointer> = h::get_badge_award_pointer }

  pub fn recipients(&self) -> Vec<User> {
    h::get_badge_award_recipients(&self.event)
      .into_iter()
      .filter_map(|p| cast_user(p, &self.store).ok())
      .collect()
  }

  pub fn issuer(&self) -> Result<User, CastError> {
    self.author()
  }

  pub fn badge(&self) -> Rx<Option<Badge>> {
    self.reference("badge", |store| address_cast(store, self.pointer()))
  }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProfileBadgesSlot {
  pub badge: Option<Badge>,
  pub award: Option<BadgeAward>,
}

fn badge_pair(store: &EventStore, slot: h::ProfileBadgeSlot) -> Rx<ProfileBadgesSlot> {
  let badge = with_immediate_value_or_default(address_cast(store, Some(slot.badge)), None);
  let award = with_immediate_value_or_default(event_cast_by_id(store, Some(slot.award)), None);
  badge
    .combine_latest(award)
    .map(|(badge, award)| ProfileBadgesSlot { badge, award })
    .into_cloneable_boxed()
}

impl ProfileBadges {
  fields! { slots: Vec<h::ProfileBadgeSlot> = h::get_profile_badge_slots }

  pub fn count(&self) -> usize {
    self.slots().len()
  }

  pub fn slot(&self, index: usize) -> Option<Rx<ProfileBadgesSlot>> {
    let slot = self.slots().into_iter().nth(index)?;
    Some(self.reference(format!("slot:{index}"), |store| badge_pair(store, slot)))
  }

  pub fn badges(&self) -> Rx<Vec<ProfileBadgesSlot>> {
    self.reference("badges", |store| {
      combine_latest(self.slots().into_iter().map(|slot| badge_pair(store, slot)))
    })
  }
}

impl User {
  pub fn badge_awards(&self) -> Rx<Vec<BadgeAward>> {
    self.reference("badge_awards", |store| {
      cast_timeline_stream(
        store.timeline(&[m::tagged(&[8], "p", self.pubkey())]),
        store,
      )
    })
  }

  pub fn profile_badges(&self) -> Rx<Option<ProfileBadges>> {
    self.reference("profile_badges", |store| {
      let modern = self.replaceable(h::PROFILE_BADGES_KIND, None);
      let legacy = self.replaceable(
        h::LEGACY_PROFILE_BADGES_KIND,
        Some(h::LEGACY_PROFILE_BADGES_IDENTIFIER),
      );
      let source = modern
        .combine_latest(legacy)
        .map(|(a, b)| h::compare_profile_badge_events(a.as_ref(), b.as_ref()).cloned())
        .into_cloneable_boxed();
      cast_event_stream(source, store)
    })
  }
}
