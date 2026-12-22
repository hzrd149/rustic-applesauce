use super::*;
pub use crate::common::helpers::{GroupMetadata, GroupPointer};
use crate::factory::TextContentOptions;
use op::group;

pub type GroupMessageFactory = EventFactory<Kind<9, true>>;
pub type GroupThreadFactory = EventFactory<Kind<11, true>>;
pub type GroupJoinRequestFactory = EventFactory<Kind<9021>>;
pub type GroupLeaveRequestFactory = EventFactory<Kind<9022>>;
pub type PutUserFactory = EventFactory<Kind<9000>>;
pub type RemoveUserFactory = EventFactory<Kind<9001>>;
pub type EditGroupMetadataFactory = EventFactory<Kind<9002>>;
pub type DeleteGroupEventFactory = EventFactory<Kind<9005>>;
pub type CreateGroupFactory = EventFactory<Kind<9007>>;
pub type DeleteGroupFactory = EventFactory<Kind<9008>>;
pub type CreateGroupInviteFactory = EventFactory<Kind<9009>>;

macro_rules! grouped {
  ($($factory:ident),+) => {
    $(impl $factory {
      pub fn group(self,pointer:GroupPointer)->Self {
        self.try_transform(move |draft| group::set_group_pointer(draft,&pointer))
      }
    })+
  };
}

grouped!(
  GroupMessageFactory,
  GroupThreadFactory,
  GroupJoinRequestFactory,
  GroupLeaveRequestFactory,
  PutUserFactory,
  RemoveUserFactory,
  EditGroupMetadataFactory,
  DeleteGroupEventFactory,
  DeleteGroupFactory,
  CreateGroupFactory,
  CreateGroupInviteFactory,
  CommentFactory
);

macro_rules! previous {
  ($($factory:ident),+) => {
    $(impl $factory {
      pub fn previous(self,events:Vec<Event>)->Self {
        self.transform(move |draft| group::add_previous_refs(draft,&events,6))
      }
    })+
  };
}
previous!(
  GroupMessageFactory,
  PutUserFactory,
  RemoveUserFactory,
  EditGroupMetadataFactory,
  DeleteGroupEventFactory,
  DeleteGroupFactory
);

macro_rules! reason {
  ($($factory:ident),+) => {
    $(impl $factory {
      pub fn reason(self,reason:impl Into<String>)->Self {
        self.content(reason)
      }
    })+
  }
}
reason!(
  GroupJoinRequestFactory,
  GroupLeaveRequestFactory,
  PutUserFactory,
  RemoveUserFactory
);

impl GroupMessageFactory {
  pub fn create(group: GroupPointer, content: impl Into<String>) -> Self {
    Self::blank()
      .group(group)
      .text(content, TextContentOptions::default())
  }
  pub fn reply(group: GroupPointer, parent: &Event, content: impl Into<String>) -> Self {
    Self::blank()
      .group(group)
      .reply_to(parent)
      .text(content, TextContentOptions::default())
  }
  pub fn reply_to(self, parent: &Event) -> Self {
    let id = parent.id.clone();
    self.modify_public_tags(move |tags| op::include(tags, op::pair("e", &id)))
  }
  text_methods!();
}

impl GroupThreadFactory {
  pub fn create(group: GroupPointer, title: &str, content: impl Into<String>) -> Self {
    Self::blank()
      .group(group)
      .title(title)
      .text(content, TextContentOptions::default())
  }
  strings!(title=>op::forum_thread::set_title);
  text_methods!();
  hashtag_methods!();
}

impl GroupJoinRequestFactory {
  pub fn create(group: GroupPointer, reason: Option<&str>, invite: Option<&str>) -> Self {
    Self::blank()
      .group(group.clone())
      .join_request(group, invite)
      .reason(reason.unwrap_or_default())
  }
  pub fn join_request(self, group: GroupPointer, invite: Option<&str>) -> Self {
    let code = invite.map(str::to_owned);
    self.try_transform(move |draft| group::set_join_request_tags(draft, &group, code.as_deref()))
  }
}

impl GroupLeaveRequestFactory {
  pub fn create(group: GroupPointer, reason: Option<&str>) -> Self {
    Self::blank()
      .group(group.clone())
      .leave_request(group)
      .reason(reason.unwrap_or_default())
  }
  pub fn leave_request(self, group: GroupPointer) -> Self {
    self.try_transform(move |draft| group::set_leave_request_tags(draft, &group))
  }
}

impl PutUserFactory {
  pub fn create(group: GroupPointer, user: impl Into<ProfilePointer>, roles: Vec<String>) -> Self {
    Self::blank().group(group).user(user, roles)
  }
  pub fn user(self, user: impl Into<ProfilePointer>, roles: Vec<String>) -> Self {
    let user = user.into();
    self.transform(move |draft| group::set_put_user_tags(draft, &user, &roles))
  }
}

impl RemoveUserFactory {
  pub fn create(group: GroupPointer, user: impl Into<ProfilePointer>) -> Self {
    Self::blank().group(group).user(user)
  }
  pub fn user(self, user: impl Into<ProfilePointer>) -> Self {
    let user = user.into();
    self.transform(move |draft| group::set_remove_user_tags(draft, &user))
  }
}

impl EditGroupMetadataFactory {
  pub fn create(group: GroupPointer, metadata: GroupMetadata) -> Self {
    Self::blank().group(group).metadata(metadata)
  }
  pub fn metadata(self, metadata: GroupMetadata) -> Self {
    self.transform(move |draft| group::set_edit_metadata_tags(draft, &metadata))
  }
}

impl CreateGroupFactory {
  // The TS create/groupId path supplies an empty relay, which fails URL
  // validation. An explicit group pointer lets callers supply the relay.
  pub fn create_at(group: GroupPointer, metadata: GroupMetadata) -> Self {
    Self::blank().group(group).metadata(metadata)
  }
  pub fn create(id: impl Into<String>, metadata: GroupMetadata) -> Self {
    Self::blank().group_id(id).metadata(metadata)
  }
  pub fn group_id(self, id: impl Into<String>) -> Self {
    let pointer = GroupPointer {
      id: id.into(),
      ..Default::default()
    };
    self.group(pointer)
  }
  pub fn metadata(self, metadata: GroupMetadata) -> Self {
    self.transform(move |draft| group::set_edit_metadata_tags(draft, &metadata))
  }
}

impl DeleteGroupEventFactory {
  pub fn create(group: GroupPointer, event: impl Into<EventPointer>) -> Self {
    Self::blank().group(group).event(event)
  }
  pub fn event(self, event: impl Into<EventPointer>) -> Self {
    let pointer = EventPointer::from(event.into().id);
    self.transform(move |draft| group::set_delete_event_tags(draft, &pointer))
  }
}

impl DeleteGroupFactory {
  pub fn create(group: GroupPointer) -> Self {
    Self::blank().group(group)
  }
}

impl CreateGroupInviteFactory {
  pub fn create(group: GroupPointer) -> Self {
    Self::blank().group(group)
  }
}
