use super::*;
use crate::{
  common::models::tests::{
    ALICE, BOB, CAROL, by, comment, event, probe, seeded, snapshot, tags, text,
  },
  helpers::{EncryptionMethod, encryption_method},
  signers::{PrivateKeySigner, Signer},
};

async fn private_list(
  id: u64,
  kind: u64,
  public: &[&[&str]],
  hidden: &[&[&str]],
) -> (Event, PrivateKeySigner) {
  let signer = PrivateKeySigner::from_bytes(&[7; 32]).unwrap();
  let pk = signer.get_public_key().await.unwrap();
  let payload = serde_json::to_string(&tags(hidden)).unwrap();
  let ciphertext = match encryption_method(kind).unwrap() {
    EncryptionMethod::Nip04 => signer.nip04_encrypt(&pk, &payload).await,
    EncryptionMethod::Nip44 => signer.nip44_encrypt(&pk, &payload).await,
  }
  .unwrap();
  (text(by(event(id, kind, public), &pk), &ciphertext), signer)
}

#[test]
fn common_cast_exports_share_core_event_and_pubkey_identity() {
  let store = seeded(&[]);
  let wire = event(1, 1, &[]);
  let base: EventCast = cast_event(wire.clone(), &store).unwrap();
  let note: Note = cast_event(wire, &store).unwrap();
  assert_eq!(base.event, note.event);
  assert_ne!(CAST_REF_SYMBOL, CASTS_SYMBOL);
  let author: User = note.author().unwrap();
  assert_eq!(author, cast_user(ALICE, &store).unwrap());
  let key: std::sync::Arc<PubkeyCast> = cast_pubkey(ALICE, &store).unwrap();
  assert!(std::ptr::eq(&*author, &*key));
  let declaration = event(2, 10040, &[&["30382:rank", ALICE]]);
  let providers = cast_trusted_providers(&declaration, 30382, "rank", &store);
  assert!(std::ptr::eq(&*providers[0], &*key));
}

#[test]
fn common_cast_constructors_reject_unrelated_events() {
  let store = seeded(&[]);
  let unrelated = event(1, 2001, &[]);
  macro_rules! rejects {
    ($($cast:ident),+ $(,)?) => {$(
      assert!(matches!($cast::new(unrelated.clone(), &store), Err(CastError::InvalidEvent(_))), "{}", stringify!($cast));
    )+};
  }
  rejects!(
    AppHandler,
    AppRecommendation,
    Article,
    Badge,
    BadgeAward,
    BlockedRelays,
    BookmarksList,
    BookmarksSet,
    CodeSnippet,
    Comment,
    EmojiPack,
    ExternalIdentities,
    FavoriteEmojis,
    FavoriteGitRepos,
    FavoriteRelays,
    FileMetadata,
    ForumThread,
    GitAuthors,
    GitGraspList,
    GitIssue,
    GitPatch,
    GitPullRequest,
    GitPullRequestUpdate,
    GitRepository,
    GroupsList,
    LookupRelayList,
    Mutes,
    NamedNapplet,
    NamedNsite,
    Napplet,
    NappletHandlers,
    NappletSnapshot,
    Note,
    Nsite,
    NsiteSnapshot,
    Profile,
    ProfileBadges,
    Reaction,
    RelayDiscovery,
    RelayMonitor,
    Report,
    RootNapplet,
    RootNsite,
    SearchRelays,
    Share,
    Stream,
    StreamChatMessage,
    Torrent,
    TrustedProviderList,
    UserAssertion,
    UserStatus,
    Zap,
    ZapGoal,
  );
  assert_eq!(
    AssertionProvider::new("invalid", &store).unwrap_err(),
    CastError::InvalidPubkey
  );
}
mod handlers;
mod lists;
mod manifests;
mod trusted;

mod badges;
mod media;
mod profile;
mod reports;
mod social;
mod user;
