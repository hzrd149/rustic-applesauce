use super::{
  APP_HANDLER_KIND, APP_RECOMMENDATION_KIND, COMMENT_KIND, DATE_BASED_CALENDAR_EVENT_KIND,
  EXTERNAL_IDENTITIES_KIND, FAVORITE_GIT_REPOS_KIND, FAVORITE_RELAYS_KIND, FILE_MESSAGE_KIND,
  GIT_AUTHORS_KIND, GIT_GRASP_LIST_KIND, GIT_ISSUE_KIND, GIT_PATCH_KIND, GIT_PULL_REQUEST_KIND,
  GIT_PULL_REQUEST_UPDATE_KIND, GIT_REPOSITORY_KIND, GIT_STATUS_APPLIED_KIND,
  GIT_STATUS_CLOSED_KIND, GIT_STATUS_DRAFT_KIND, GIT_STATUS_OPEN_KIND, LOOKUP_RELAY_LIST_KIND,
  NAPPLET_HANDLERS_KIND, NAPPLET_KIND, NAPPLET_ROOT_KIND, NAPPLET_SNAPSHOT_KIND,
  NOSTR_WEB_TOKEN_KIND, NSITE_KIND, NSITE_ROOT_KIND, NSITE_SNAPSHOT_KIND,
  TIME_BASED_CALENDAR_EVENT_KIND, TRUSTED_PROVIDER_LIST_KIND, USER_ASSERTION_KIND,
  USER_STATUS_KIND,
};
use crate::{
  Event,
  helpers::{KindMismatch, KnownEvent, Rumor},
};
use serde::{Deserialize, Serialize};
use std::ops::Deref;

pub type AppHandlerEvent = KnownEvent<APP_HANDLER_KIND>;
pub type AppRecommendationEvent = KnownEvent<APP_RECOMMENDATION_KIND>;
pub type BookmarkListEvent = KnownEvent<10003>;
pub type BookmarkSetEvent = KnownEvent<30003>;
pub type DateBasedCalendarEvent = KnownEvent<DATE_BASED_CALENDAR_EVENT_KIND>;
pub type TimeBasedCalendarEvent = KnownEvent<TIME_BASED_CALENDAR_EVENT_KIND>;
pub type CommentEvent = KnownEvent<COMMENT_KIND>;
pub type ExternalIdentitiesEvent = KnownEvent<EXTERNAL_IDENTITIES_KIND>;
pub type FileMetadataEvent = KnownEvent<1063>;
pub type GitGraspListEvent = KnownEvent<GIT_GRASP_LIST_KIND>;
pub type GitIssueEvent = KnownEvent<GIT_ISSUE_KIND>;
pub type FavoriteGitReposListEvent = KnownEvent<FAVORITE_GIT_REPOS_KIND>;
pub type GitAuthorsListEvent = KnownEvent<GIT_AUTHORS_KIND>;
pub type GitPatchEvent = KnownEvent<GIT_PATCH_KIND>;
pub type GitPullRequestEvent = KnownEvent<GIT_PULL_REQUEST_KIND>;
pub type GitPullRequestUpdateEvent = KnownEvent<GIT_PULL_REQUEST_UPDATE_KIND>;
pub type GitRepositoryEvent = KnownEvent<GIT_REPOSITORY_KIND>;
pub type LegacyMessage = KnownEvent<4>;
pub type MuteListEvent = KnownEvent<10000>;
pub type NamedNappletEvent = KnownEvent<NAPPLET_KIND>;
pub type NappletSnapshotEvent = KnownEvent<NAPPLET_SNAPSHOT_KIND>;
pub type RootNappletEvent = KnownEvent<NAPPLET_ROOT_KIND>;
pub type NappletHandlersEvent = KnownEvent<NAPPLET_HANDLERS_KIND>;
pub type NostrWebTokenEvent = KnownEvent<NOSTR_WEB_TOKEN_KIND>;
pub type NamedNsiteEvent = KnownEvent<NSITE_KIND>;
pub type NsiteSnapshotEvent = KnownEvent<NSITE_SNAPSHOT_KIND>;
pub type RootNsiteEvent = KnownEvent<NSITE_ROOT_KIND>;
pub type BlockedRelaysListEvent = KnownEvent<10006>;
pub type DmRelaysListEvent = KnownEvent<10050>;
pub type FavoriteRelaysListEvent = KnownEvent<FAVORITE_RELAYS_KIND>;
pub type LookupRelayListEvent = KnownEvent<LOOKUP_RELAY_LIST_KIND>;
pub type SearchRelaysListEvent = KnownEvent<10007>;
pub type TrustedProviderListEvent = KnownEvent<TRUSTED_PROVIDER_LIST_KIND>;
pub type UserAssertionEvent = KnownEvent<USER_ASSERTION_KIND>;
pub type UserStatusEvent = KnownEvent<USER_STATUS_KIND>;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "Rumor")]
pub struct FileMessage(Rumor);
impl TryFrom<Rumor> for FileMessage {
  type Error = KindMismatch;
  fn try_from(rumor: Rumor) -> Result<Self, Self::Error> {
    if rumor.template.kind != FILE_MESSAGE_KIND {
      return Err(KindMismatch {
        expected: FILE_MESSAGE_KIND,
        actual: rumor.template.kind,
      });
    }
    Ok(Self(rumor))
  }
}
impl Deref for FileMessage {
  type Target = Rumor;
  fn deref(&self) -> &Rumor {
    &self.0
  }
}

// Numeric wire kinds stay attached to their event variant through serde,
// so a snapshot cannot be constructed from a named event by mistake.
macro_rules! event_family{
  ($family:ident,$kind:ident,{$($variant:ident=>$value:ident),+ $(,)?})=>{
    #[derive(Clone,Copy,Debug,PartialEq,Eq,Hash,Serialize,Deserialize)]
    #[repr(u64)]
    #[serde(try_from="u64",into="u64")]
    pub enum $kind{$($variant=$value),+}

    impl TryFrom<u64> for $kind{
      type Error=UnknownCommonKind;
      fn try_from(kind:u64)->Result<Self,Self::Error>{
        match kind{$($value=>Ok(Self::$variant),)+_=>Err(UnknownCommonKind(kind))}
      }
    }
    impl From<$kind> for u64{fn from(kind:$kind)->Self{kind as u64}}

    #[derive(Clone,Debug,PartialEq,Eq,Serialize,Deserialize)]
    #[serde(untagged)]
    pub enum $family{$($variant(KnownEvent<$value>)),+}
    impl Deref for $family{
      type Target=Event;
      fn deref(&self)->&Event{match self{$(Self::$variant(event)=>event),+}}
    }
    impl TryFrom<Event> for $family{
      type Error=UnknownCommonKind;
      fn try_from(event:Event)->Result<Self,Self::Error>{
        match $kind::try_from(event.kind)?{
          $($kind::$variant=>Ok(Self::$variant(KnownEvent::try_from(event).expect("matched kind")))),+
        }
      }
    }
  };
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("Unexpected event kind {0}")]
pub struct UnknownCommonKind(pub u64);
event_family!(NsiteEvent,NsiteKind,{
  Snapshot=>NSITE_SNAPSHOT_KIND,Root=>NSITE_ROOT_KIND,Named=>NSITE_KIND,
});
event_family!(NappletEvent,NappletKind,{
  Snapshot=>NAPPLET_SNAPSHOT_KIND,Root=>NAPPLET_ROOT_KIND,Named=>NAPPLET_KIND,
});
event_family!(GitStatusEvent,GitStatusKind,{
  Open=>GIT_STATUS_OPEN_KIND,Applied=>GIT_STATUS_APPLIED_KIND,Closed=>GIT_STATUS_CLOSED_KIND,Draft=>GIT_STATUS_DRAFT_KIND,
});

#[cfg(test)]
mod tests {
  use super::super::event;
  use super::*;
  use crate::factory::EventTemplate;

  #[test]
  fn common_event_types_enforce_their_known_kind_and_preserve_wire_fields() {
    fn check<T>(expected: u64)
    where
      T: TryFrom<Event> + Deref<Target = Event> + Serialize + serde::de::DeserializeOwned,
    {
      let wire = event(expected, &[&["d", "id"]]);
      let checked = T::try_from(wire.clone()).ok().unwrap();
      assert_eq!(*checked, wire);
      assert_eq!(
        serde_json::to_value(&checked).unwrap(),
        serde_json::to_value(&wire).unwrap()
      );
      assert!(T::try_from(event(1, &[])).is_err());
    }
    check::<AppHandlerEvent>(31990);
    check::<AppRecommendationEvent>(31989);
    check::<BookmarkListEvent>(10003);
    check::<BookmarkSetEvent>(30003);
    check::<DateBasedCalendarEvent>(31922);
    check::<TimeBasedCalendarEvent>(31923);
    check::<CommentEvent>(1111);
    check::<ExternalIdentitiesEvent>(10011);
    check::<FileMetadataEvent>(1063);
    check::<GitGraspListEvent>(10317);
    check::<GitIssueEvent>(1621);
    check::<FavoriteGitReposListEvent>(10018);
    check::<GitAuthorsListEvent>(10017);
    check::<GitPatchEvent>(1617);
    check::<GitPullRequestEvent>(1618);
    check::<GitPullRequestUpdateEvent>(1619);
    check::<GitRepositoryEvent>(30617);
    check::<LegacyMessage>(4);
    check::<MuteListEvent>(10000);
    check::<NamedNappletEvent>(35129);
    check::<NappletSnapshotEvent>(5129);
    check::<RootNappletEvent>(15129);
    check::<NappletHandlersEvent>(31129);
    check::<NostrWebTokenEvent>(27519);
    check::<NamedNsiteEvent>(35128);
    check::<NsiteSnapshotEvent>(5128);
    check::<RootNsiteEvent>(15128);
    check::<BlockedRelaysListEvent>(10006);
    check::<DmRelaysListEvent>(10050);
    check::<FavoriteRelaysListEvent>(10012);
    check::<LookupRelayListEvent>(10086);
    check::<SearchRelaysListEvent>(10007);
    check::<TrustedProviderListEvent>(10040);
    check::<UserAssertionEvent>(30382);
    check::<UserStatusEvent>(30315);
  }

  #[test]
  fn grouped_event_types_reject_unrelated_kinds_and_round_trip_their_discriminants() {
    macro_rules! family {
      ($name:ident,$kind:ident,$kinds:expr) => {
        for value in $kinds {
          let checked = $kind::try_from(value).unwrap();
          assert_eq!(u64::from(checked), value);
          assert_eq!(serde_json::to_value(checked).unwrap(), value);
          let wire = event(value, &[]);
          let grouped = $name::try_from(wire.clone()).unwrap();
          assert_eq!(*grouped, wire);
          assert_eq!(
            serde_json::from_value::<$name>(serde_json::to_value(&wire).unwrap()).unwrap(),
            grouped
          );
        }
        assert_eq!($kind::try_from(1), Err(UnknownCommonKind(1)));
        assert_eq!($name::try_from(event(1, &[])), Err(UnknownCommonKind(1)));
      };
    }
    family!(NsiteEvent, NsiteKind, [5128, 15128, 35128]);
    family!(NappletEvent, NappletKind, [5129, 15129, 35129]);
    family!(GitStatusEvent, GitStatusKind, [1630, 1631, 1632, 1633]);
  }

  #[test]
  fn file_message_requires_a_kind_fifteen_rumor_and_never_adds_a_signature() {
    let mut rumor = Rumor {
      id: "a".repeat(64),
      pubkey: "b".repeat(64),
      template: EventTemplate {
        kind: 15,
        ..Default::default()
      },
    };
    let file = FileMessage::try_from(rumor.clone()).unwrap();
    assert_eq!(file.template.kind, 15);
    assert_eq!(
      serde_json::to_value(&file).unwrap(),
      serde_json::to_value(&rumor).unwrap()
    );
    rumor.template.kind = 14;
    assert!(FileMessage::try_from(rumor.clone()).is_err());
    assert!(serde_json::from_value::<FileMessage>(serde_json::to_value(&rumor).unwrap()).is_err());
  }
}
