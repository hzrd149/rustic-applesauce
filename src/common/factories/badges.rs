use super::*;
use op::{badge, badge_award as award, profile_badges as profile};
pub use op::{
  badge::ImageDimensions,
  profile_badges::{AwardTarget, ProfileBadgeSlotInput},
};

blank_factories! {
  BadgeFactory=30009;
  BadgeAwardFactory=8;
}

impl BadgeFactory {
  strings!(identifier=>badge::set_identifier,remove_thumbnail=>badge::remove_thumbnail);
  optional_strings!(name=>badge::set_name,description=>badge::set_description);
  pub fn image(self, url: impl Into<String>, dimensions: ImageDimensions) -> Self {
    let url = url.into();
    self.transform(move |draft| badge::set_hero_image(draft, &url, dimensions))
  }
  pub fn thumbnail(self, url: impl Into<String>, dimensions: ImageDimensions) -> Self {
    let url = url.into();
    self.transform(move |draft| badge::add_thumbnail(draft, &url, dimensions))
  }
  resets!(clear_image=>badge::clear_hero_image,clear_thumbnails=>badge::clear_thumbnails);
}

impl BadgeAwardFactory {
  pub fn badge(self, address: impl Into<Address>, hint: Option<String>) -> Self {
    let address = address.into();
    self.try_transform(move |draft| award::set_badge_pointer(draft, &address, hint.as_deref()))
  }
  pub fn recipients(self, recipients: Vec<ProfilePointer>) -> Self {
    self.transform(move |draft| award::set_recipients(draft, &recipients))
  }
  pub fn add_recipient(self, recipient: impl Into<ProfilePointer>, hint: Option<String>) -> Self {
    let recipient = recipient.into();
    self.transform(move |draft| award::add_recipient(draft, &recipient, hint.as_deref()))
  }
  pub fn remove_recipient(self, recipient: impl Into<ProfilePointer>) -> Self {
    let recipient = recipient.into();
    self.transform(move |draft| award::remove_recipient(draft, &recipient))
  }
  resets!(clear_badge=>award::clear_badge_pointer,clear_recipients=>award::clear_recipients);
}

pub type ProfileBadgesFactory = EventFactory<Kind<10008>>;

macro_rules! slot_methods {
  ($($method:ident => $op:path),+) => {
    $(pub fn $method(self,slot:impl Into<ProfileBadgeSlotInput>)->Self {
      let slot=slot.into();
      self.try_transform(move|draft|$op(draft,&slot))
    })+
  };
}

impl ProfileBadgesFactory {
  pub fn create() -> Self {
    Self::blank()
  }
  pub fn modify(event: &Event) -> Outcome<Self> {
    edit(event, matches!(event.kind, 10008 | 30008))
  }
  pub fn slots(self, slots: Vec<ProfileBadgeSlotInput>) -> Self {
    self.try_transform(move |draft| profile::set_slots(draft, &slots))
  }
  slot_methods!(add_slot=>profile::add_slot,prepend_slot=>profile::prepend_slot,append_slot=>profile::append_slot);
  pub fn insert_slot(self, index: isize, slot: impl Into<ProfileBadgeSlotInput>) -> Self {
    let slot = slot.into();
    self.try_transform(move |draft| profile::insert_slot(draft, index, &slot))
  }
  pub fn set_slot(self, index: isize, slot: impl Into<ProfileBadgeSlotInput>) -> Self {
    let slot = slot.into();
    self.try_transform(move |draft| profile::set_slot(draft, index, &slot))
  }
  resets!(clear_slots=>profile::clear_slots);
  pub fn remove_by_badge(self, badge: impl Into<Address>) -> Self {
    let badge = badge.into();
    self.try_transform(move |draft| profile::remove_slot_by_badge(draft, &badge))
  }
  pub fn remove_by_award(self, award: impl Into<AwardTarget>) -> Self {
    let award = award.into();
    self.try_transform(move |draft| profile::remove_slot_by_award(draft, &award))
  }
}
