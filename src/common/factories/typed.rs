use super::{internal::*, *};
use crate::factory::typed::typed_methods;
use crate::helpers::KnownEventTemplate;

// A repost can be kind 6 or 16 and the generic list builders take their
// kind from the event being edited. Only fixed-kind aliases opt in here.
mod fixed {
  pub trait Kind<const KIND: u64> {}
}

impl<const KIND: u64, const GROUP: bool> EventFactory<Kind<KIND, GROUP>>
where
  Self: fixed::Kind<KIND>,
{
  typed_methods!(KIND);
}

impl<const KIND: u64, T> EventFactory<List<KIND, T>>
where
  Self: fixed::Kind<KIND>,
{
  typed_methods!(KIND);
}

macro_rules! fixed_kinds {
  ($($factory:ident $(=> $template:ident)? = $kind:literal;)+) => {
    $(
      impl fixed::Kind<$kind> for $factory {}
      $(pub type $template = KnownEventTemplate<$kind>;)?
    )+
  };
}

fixed_kinds! {
  AppDataFactory => AppDataTemplate = 30078;
  AppHandlerFactory => AppHandlerTemplate = 31990;
  AppRecommendationFactory => AppRecommendationTemplate = 31989;
  BadgeFactory => BadgeTemplate = 30009;
  BadgeAwardFactory => BadgeAwardTemplate = 8;
  BlockedRelaysFactory => BlockedRelaysTemplate = 10006;
  BlossomServerListFactory => BlossomServerListTemplate = 10063;
  BookmarkListFactory => BookmarkListTemplate = 10003;
  BookmarkSetFactory => BookmarkSetTemplate = 30003;
  CalendarFactory => CalendarTemplate = 31924;
  CalendarEventRSVPFactory => CalendarEventRSVPTemplate = 31925;
  ChatMessageFactory => ChatMessageTemplate = 9;
  CodeSnippetFactory => CodeSnippetTemplate = 1337;
  CommentFactory => CommentTemplate = 1111;
  ContactsFactory => ContactsTemplate = 3;
  DateBasedCalendarEventFactory => DateBasedCalendarEventTemplate = 31922;
  DmRelaysFactory => DmRelaysTemplate = 10050;
  ExternalIdentitiesFactory => ExternalIdentitiesTemplate = 10011;
  FavoriteGitReposFactory => FavoriteGitReposTemplate = 10018;
  FavoriteRelaysFactory => FavoriteRelaysTemplate = 10012;
  FileMessageFactory => FileMessageTemplate = 15;
  FileMetadataFactory => FileMetadataTemplate = 1063;
  FollowSetFactory => FollowSetTemplate = 30000;
  ForumThreadFactory => ForumThreadTemplate = 11;
  GitAuthorsFactory => GitAuthorsTemplate = 10017;
  GitGraspListFactory => GitGraspListTemplate = 10317;
  GitRepositoryFactory => GitRepositoryTemplate = 30617;
  GroupMessageFactory => GroupMessageTemplate = 9;
  GroupThreadFactory => GroupThreadTemplate = 11;
  HighlightFactory => HighlightTemplate = 9802;
  LegacyMessageFactory => LegacyMessageTemplate = 4;
  LiveStreamFactory => LiveStreamTemplate = 30311;
  LookupRelayListFactory => LookupRelayListTemplate = 10086;
  MuteListFactory => MuteListTemplate = 10000;
  NappletHandlersFactory => NappletHandlersTemplate = 31129;
  NostrWebTokenFactory => NostrWebTokenTemplate = 27519;
  NoteFactory => NoteTemplate = 1;
  PicturePostFactory => PicturePostTemplate = 20;
  PinListFactory => PinListTemplate = 10001;
  PollFactory => PollTemplate = 1068;
  PollResponseFactory => PollResponseTemplate = 1018;
  ProfileBadgesFactory => ProfileBadgesTemplate = 10008;
  ReactionFactory => ReactionTemplate = 7;
  RelaySetFactory => RelaySetTemplate = 30002;
  ReportFactory => ReportTemplate = 1984;
  SearchRelaysFactory => SearchRelaysTemplate = 10007;
  StreamChatMessageFactory => StreamChatMessageTemplate = 1311;
  TimeBasedCalendarEventFactory => TimeBasedCalendarEventTemplate = 31923;
  TorrentFactory => TorrentTemplate = 2003;
  TrustedProviderListFactory => TrustedProviderListTemplate = 10040;
  UserStatusFactory => UserStatusTemplate = 30315;
  WrappedMessageFactory => WrappedMessageTemplate = 14;
  ZapFactory => ZapTemplate = 9735;
  ZapGoalFactory => ZapGoalTemplate = 9041;
  ZapRequestFactory => ZapRequestTemplate = 9734;

  CreateGroupFactory = 9007;
  CreateGroupInviteFactory = 9009;
  DeleteGroupFactory = 9008;
  DeleteGroupEventFactory = 9005;
  EditGroupMetadataFactory = 9002;
  GiftWrapFactory = 1059;
  GroupJoinRequestFactory = 9021;
  GroupLeaveRequestFactory = 9022;
  PutUserFactory = 9000;
  RemoveUserFactory = 9001;
}

macro_rules! typed_families {
  ($($family:ident),+ $(,)?) => {$(
    impl<const KIND: u64> $family<KIND> {
      typed_methods!(KIND);
    }
  )+};
}

typed_families!(
  GitThreadFactory,
  GitPullRequestFetchFactory,
  GitStatusTargetFactory,
  NsiteManifestFactory,
  NappletManifestFactory,
);

pub type GitAppliedStatusTemplate = KnownEventTemplate<1631>;
pub type GitClosedStatusTemplate = KnownEventTemplate<1632>;
pub type GitDraftStatusTemplate = KnownEventTemplate<1633>;
pub type GitIssueTemplate = KnownEventTemplate<1621>;
pub type GitOpenStatusTemplate = KnownEventTemplate<1630>;
pub type GitPatchTemplate = KnownEventTemplate<1617>;
pub type GitPullRequestTemplate = KnownEventTemplate<1618>;
pub type GitPullRequestUpdateTemplate = KnownEventTemplate<1619>;
pub type NamedNappletTemplate = KnownEventTemplate<35129>;
pub type NamedNsiteTemplate = KnownEventTemplate<35128>;
pub type NappletSnapshotTemplate = KnownEventTemplate<5129>;
pub type NsiteSnapshotTemplate = KnownEventTemplate<5128>;
pub type RootNappletTemplate = KnownEventTemplate<15129>;
pub type RootNsiteTemplate = KnownEventTemplate<15128>;
