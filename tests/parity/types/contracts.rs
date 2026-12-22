// Compile this external consumer twice. Each reject marker specifies the diagnostic
// code, source token and pinned TypeScript site for the line immediately below it.
use rustic_applesauce::{
  Event, Filter,
  common::factories::{internal::*, *},
  common::{
    casts::{GitPatch, GitPullRequest},
    helpers::{GitPullRequestState, get_git_repository_relays},
    models::*,
  },
  core::{Cast, CastError, EventCast, EventStore, cast_event},
  extra::messages::{MemoryMessageStorage, MessageFileStorage, MessageStorage},
  factory::FactoryError,
  helpers::{FilterMap, KnownEvent, KnownEventTemplate, OutboxMap, Rumor, relay_set},
  relay::*,
  rx::{ObservableExt, Rx, combine_latest_by, first_value_from, of},
  signers::Signer,
  streams::OperationSpec,
  wallet_connect::{
    NostrConnectionMethodsOptions,
    types::{NostrPool, NostrPublishMethod, NostrSubscriptionMethod},
  },
};
use std::sync::Arc;
use std::time::Duration;

// control extra/messages/common/__tests__/drafts.test:340
pub fn storage(text: &MemoryMessageStorage<String>, files: &MemoryMessageStorage<Vec<u8>>) {
  let _: &dyn MessageStorage = text;
  let _: &MessageFileStorage = files;
}

pub struct Fields {
  pub latest: u8,
  pub is_even: bool,
  pub string: String,
}

// control core/observable/__tests__/combine-latest-by.test:175
pub fn projections() {
  let tuple = combine_latest_by(of(1u8), |s| {
    (s.clone(), s.map(|v| v.to_string()).into_cloneable_boxed())
  });
  let _: Rx<(u8, String)> = tuple;
  let named = combine_latest_by(of(1u8), |s| {
    (
      s.clone(),
      s.clone().map(|v| v % 2 == 0).into_cloneable_boxed(),
      s.map(|v| v.to_string()).into_cloneable_boxed(),
    )
  })
  .map(|(latest, is_even, string)| Fields {
    latest,
    is_even,
    string,
  })
  .into_cloneable_boxed();
  let _: Rx<Fields> = named;
}

#[derive(Clone)]
struct SignedOnly(EventCast);

impl Cast for SignedOnly {
  fn new(event: Event, store: &EventStore) -> Result<Self, CastError> {
    Ok(Self(EventCast::new(event, store)))
  }

  fn base_mut(&mut self) -> &mut EventCast {
    &mut self.0
  }
}

pub fn casts(event: Event, rumor: Rumor, store: &EventStore) {
  let _ = cast_event::<SignedOnly>(event, store);
  let _ = cast_event::<EventCast>(rumor.clone(), store);
  #[cfg(rejections)]
  {
    // reject E0277 RumorCast core/casts/__tests__/rumor-cast.test:71
    let _ = cast_event::<SignedOnly>(rumor, store);
  }
}

// control common/type-tests/git-documentation
pub async fn git_flow(
  repo: &Event,
  pointer: &GitRepositoryPointer,
  tip: &str,
  urls: Vec<String>,
  outboxes: Vec<String>,
  signer: Arc<dyn Signer>,
  pool: &WebSocketPool,
) -> Result<(), Box<dyn std::error::Error>> {
  let store = &EventStore::default();
  let issue = GitIssueFactory::create(repo, Some("Bug"), "Steps")
    .add_label("bug")
    .sign_with(signer.clone())
    .await?;
  let pr = GitPullRequestFactory::create(repo, "Fix", tip, urls.clone(), "Description")
    .sign_with(signer.clone())
    .await?;
  GitPullRequestUpdateFactory::create(&pr, tip, urls)
    .sign_with(signer.clone())
    .await?;
  let patch = GitPatchFactory::create(repo, "Patch")
    .sign_with(signer.clone())
    .await?;
  GitPatchFactory::next(&patch, "Next")?
    .sign_with(signer.clone())
    .await?;
  let revision = GitPatchFactory::revision(&patch, "Revision")?
    .sign_with(signer.clone())
    .await?;
  GitAppliedStatusFactory::create(&patch, "")
    .accepted_revision(Some(&revision), None)
    .applied_patches(vec![revision.id.into()])
    .applied_commits(vec![tip.into()])
    .sign_with(signer.clone())
    .await?;
  let relays = relay_set(get_git_repository_relays(repo).into_iter().chain(outboxes));
  if pool
    .publish(relays, issue.clone())
    .await?
    .iter()
    .any(|r| r.ok)
  {
    store.add(issue);
  }
  CommentFactory::create(&patch, "Review")
    .sign_with(signer)
    .await?;
  let _: Rx<Option<GitPullRequestState>> = cast_event::<GitPullRequest>(pr.clone(), store)?.state();
  let cast = cast_event::<GitPatch>(patch.clone(), store)?;
  let _: Rx<Vec<GitPatch>> = cast.series();
  let _ = first_value_from(cast.original_root()).await;
  let _: Rx<Vec<Event>> = git_repository_issues_model(store, pointer);
  let _: Rx<Option<GitPullRequestState>> = git_pull_request_state_model(store, &pr);
  let _: Rx<Vec<Event>> = git_patch_series_model(store, &patch);
  Ok(())
}

// The fourteen factories retain their literal kind on the builder,
// the resolved template, and both forms of the signed result.
macro_rules! check_factory_kind {
  ($signer:ident, $factory:ty, $kind:literal, $created:expr $(,)?) => {{
    let factory: $factory = $created;
    let _: KnownEventTemplate<$kind> = factory.clone().build_typed().await?;
    let _: KnownEvent<$kind> = factory.clone().sign_typed_with($signer.clone()).await?;
    let _: KnownEvent<$kind> = factory.with_signer($signer.clone()).sign_typed().await?;
  }};
}

// control common/type-tests/git-factory-types
pub async fn git(event: &Event, commit: &str, signer: Arc<dyn Signer>) -> Result<(), FactoryError> {
  let urls = vec!["git@example.com:repo.git".into()];
  check_factory_kind!(
    signer,
    GitIssueFactory,
    1621,
    GitIssueFactory::create(event, None, "")
      .add_label("bug")
      .subject("Bug")
  );
  check_factory_kind!(
    signer,
    GitPatchFactory,
    1617,
    GitPatchFactory::create(event, "Patch")
      .commit(commit)
      .labels(vec!["fix".into()])
  );
  check_factory_kind!(
    signer,
    GitPullRequestFactory,
    1618,
    GitPullRequestFactory::create(event, "Fix", commit, urls.clone(), "")
      .branch_name("fix")
      .tip_commit(commit)
  );
  check_factory_kind!(
    signer,
    GitPullRequestUpdateFactory,
    1619,
    GitPullRequestUpdateFactory::create(event, commit, urls)
      .merge_base(commit)
      .target(event, None)
  );
  check_factory_kind!(
    signer,
    GitOpenStatusFactory,
    1630,
    GitOpenStatusFactory::create(event, "")
      .content("Open")
      .root(event, None)
  );
  check_factory_kind!(
    signer,
    GitAppliedStatusFactory,
    1631,
    GitAppliedStatusFactory::create(event, "")
      .applied_patches(vec![])
      .accepted_revision(Some(event), None)
      .merge_commit(commit)
  );
  check_factory_kind!(
    signer,
    GitClosedStatusFactory,
    1632,
    GitClosedStatusFactory::create(event, "")
      .root(event, None)
      .content("Closed")
  );
  check_factory_kind!(
    signer,
    GitDraftStatusFactory,
    1633,
    GitDraftStatusFactory::create(event, "")
      .content("Draft")
      .root(event, None)
  );
  let _: GitThreadFactory<1621> = GitIssueFactory::modify(event)?.content("Changed");
  let _: GitThreadFactory<1617> = GitPatchFactory::modify(event)?.content("Changed");
  let _: GitPullRequestFetchFactory<1618> = GitPullRequestFactory::modify(event)?.subject("Fix");
  let _: GitPullRequestFetchFactory<1619> =
    GitPullRequestUpdateFactory::modify(event)?.content("Changed");
  let _: GitStatusTargetFactory<1630> = GitOpenStatusFactory::modify(event)?.content("Open");
  let _: GitStatusTargetFactory<1631> = GitAppliedStatusFactory::modify(event)?
    .applied_patches(vec![])
    .accepted_revision(Some(event), None)
    .merge_commit(commit);
  let _: GitStatusTargetFactory<1632> = GitClosedStatusFactory::modify(event)?.content("Closed");
  let _: GitStatusTargetFactory<1633> = GitDraftStatusFactory::modify(event)?.content("Draft");
  #[cfg(rejections)]
  {
    // reject E0599 merge_commit common/type-tests/git-factory-types:75
    GitOpenStatusFactory::modify(event)?.merge_commit(commit);
    // reject E0599 accepted_revision common/type-tests/git-factory-types:77
    GitClosedStatusFactory::modify(event)?.accepted_revision(Some(event), None);
    // reject E0599 applied_patches common/type-tests/git-factory-types:79
    GitDraftStatusFactory::modify(event)?.applied_patches(vec![]);
    // reject E0599 subject common/type-tests/git-factory-types:81
    GitPullRequestUpdateFactory::modify(event)?.subject("Fix");
  }
  Ok(())
}

// control common/type-tests/manifest-factory-types
pub async fn manifests(
  event: &Event,
  hash: &str,
  signer: Arc<dyn Signer>,
) -> Result<(), FactoryError> {
  check_factory_kind!(
    signer,
    RootNsiteFactory,
    15128,
    RootNsiteFactory::create(vec![])
      .file("/about.html", hash)
      .title("Root")
  );
  check_factory_kind!(
    signer,
    NamedNsiteFactory,
    35128,
    NamedNsiteFactory::create("blog", vec![])
      .title("Blog")
      .identifier("other")
  );
  check_factory_kind!(
    signer,
    NsiteSnapshotFactory,
    5128,
    NsiteSnapshotFactory::create(event)?
      .file("/a", hash)
      .title("Snapshot")
  );
  check_factory_kind!(
    signer,
    RootNappletFactory,
    15129,
    RootNappletFactory::create(hash, "Root")
      .artifact(hash)
      .title("Root")
  );
  check_factory_kind!(
    signer,
    NamedNappletFactory,
    35129,
    NamedNappletFactory::create("feed", hash, "Feed")
      .title("Feed")
      .identifier("other")
  );
  check_factory_kind!(
    signer,
    NappletSnapshotFactory,
    5129,
    NappletSnapshotFactory::create(event)?
      .artifact(hash)
      .title("Snapshot")
  );
  let _: NsiteManifestFactory<15128> = RootNsiteFactory::modify(event)?
    .file("/a", hash)
    .title("Root");
  let _: NsiteManifestFactory<35128> = NamedNsiteFactory::modify(event)?.identifier("other");
  let _: NsiteManifestFactory<5128> = NsiteSnapshotFactory::modify(event)?
    .file("/a", hash)
    .title("Snapshot");
  let _: NappletManifestFactory<15129> = RootNappletFactory::modify(event)?
    .artifact(hash)
    .title("Root");
  let _: NappletManifestFactory<35129> = NamedNappletFactory::modify(event)?.identifier("other");
  let _: NappletManifestFactory<5129> = NappletSnapshotFactory::modify(event)?
    .artifact(hash)
    .title("Snapshot");
  let _: RootNsiteFactory = RootNsiteFactory::copy(event)?.title("Copy");
  let _: NamedNsiteFactory = NamedNsiteFactory::copy(event, "copy")?.identifier("other");
  #[cfg(rejections)]
  {
    // reject E0599 identifier common/type-tests/manifest-factory-types:22
    RootNsiteFactory::modify(event)?.identifier("other");
    // reject E0599 identifier common/type-tests/manifest-factory-types:38
    NsiteSnapshotFactory::modify(event)?.identifier("other");
    // reject E0599 identifier common/type-tests/manifest-factory-types:46
    RootNappletFactory::modify(event)?.identifier("other");
    // reject E0599 identifier common/type-tests/manifest-factory-types:62
    NappletSnapshotFactory::modify(event)?.identifier("other");
    // reject E0061 function common/type-tests/manifest-factory-types:67
    let _ = NamedNsiteFactory::copy(event);
  }
  Ok(())
}

pub fn wallet_methods(
  pool: Arc<dyn NostrPool>,
  subscription: Arc<NostrSubscriptionMethod>,
  publish: Arc<NostrPublishMethod>,
) -> NostrConnectionMethodsOptions {
  NostrConnectionMethodsOptions {
    pool: Some(pool),
    subscription_method: Some(subscription),
    publish_method: Some(publish),
  }
}

pub fn pooled_queries(
  pool: &WebSocketPool,
  urls: Vec<String>,
) -> Result<[Rx<Event, RelayGroupError>; 2], RelayGroupError> {
  let client: client::RelayPool = pool.client();
  let group: client::RelayGroup = client.group(urls.clone())?;
  Ok([
    group.request(Filter::default()),
    client.request(urls, Filter::default()),
  ])
}

pub fn queries<S: TypedRelaySocket>(
  relay: &Relay<S>,
  group: &LiveRelayGroup,
  pool: &WebSocketPool,
  event: Event,
  outcome: RelayOutcome<RelayCountResponse>,
) {
  // control relay/type-tests/event-auth-types
  let _ = relay.event(event.clone());
  let _ = relay.auth(event.clone());
  let client: client::Relay<S> = relay.client();
  let _: RelayObservable<RelayReqMessage, S::ParentEvent> = client.req(Filter::default());
  let _: RelayObservable<Event, S::ParentEvent> = client.request(Filter::default());
  let _: RelayObservable<SubscriptionEvent, S::ParentEvent> =
    client.subscription(Filter::default());
  let _: RelayObservable<RelayCountResponse, S::ParentEvent> = client.count(Filter::default());
  let _: RelayObservable<RelayPublishResponse, S::ParentEvent> = client.event(event.clone());
  // control relay/type-tests/group-count-types
  match &outcome {
    Ok(value) => {
      let _: &RelayCountResponse = value;
    }
    Err(error) => {
      let _: &RelayFailure = error;
    }
  }
  // control relay/type-tests/group-error-types
  let numeric: RelayOutcome<u64> = outcome.clone().map(|value| value.count);
  match numeric {
    Ok(value) => {
      let _: u64 = value;
    }
    Err(error) => {
      let _: RelayFailure = error;
    }
  }
  let _: RelayOperation<RelayCountResponse, S::ParentEvent> = relay.count(vec![Filter::default()]);
  let _: [Rx<RelayCountOutcomes, RelayGroupError>; 2] = [
    group.count(Filter::default()),
    pool.count(Vec::<String>::new(), Filter::default()),
  ];
  // control relay/type-tests/req-family-types
  let timeout = Some(Duration::from_millis(100));
  let raw = RelayReqOptions {
    id: Some("raw".into()),
    ..Default::default()
  };
  let _ = relay.req_with_options(Filter::default(), raw.clone());
  let _ = group.req_with_options(Filter::default(), raw);
  let auth = RelayAuthOptions {
    auth_retries: 1,
    ..Default::default()
  };
  let _: [RelayRepeat; 2] = [true.into(), false.into()];
  let _ = relay.request_with_options(
    Filter::default(),
    RelayRequestOptions {
      id: Some("finite".into()),
      auth: auth.clone(),
      reconnect: RetryPolicy::default(),
      timeout,
      resubscribe: 2usize.into(),
      ..Default::default()
    },
  );
  let _ = relay.subscription_with_options(
    Filter::default(),
    RelaySubscriptionOptions {
      id: Some("persistent".into()),
      auth,
      reconnect: RetryPolicy::default(),
      resubscribe: 2usize.into(),
      ..Default::default()
    },
  );
  let finite = LiveRequestOptions {
    timeout,
    ..Default::default()
  };
  let _ = group.request_with_options(Filter::default(), finite.clone());
  let _ = pool.request_with_options(Vec::<String>::new(), Filter::default(), finite);
  let _ = group.subscription_with_options(
    Filter::default(),
    GroupSubscriptionOptions {
      #[cfg(rejections)]
      // reject E0560 timeout relay/type-tests/req-family-types:28
      timeout,
      ..Default::default()
    },
  );
  let _ = pool.subscription_with_options(
    Vec::<String>::new(),
    Filter::default(),
    GroupSubscriptionOptions {
      #[cfg(rejections)]
      // reject E0560 timeout relay/type-tests/req-family-types:30
      timeout,
      ..Default::default()
    },
  );
  let _ = pool.subscription_map_with_options(
    FilterMap::<Filter>::new(),
    GroupSubscriptionOptions {
      #[cfg(rejections)]
      // reject E0560 timeout relay/type-tests/req-family-types:32
      timeout,
      ..Default::default()
    },
  );
  let _ = pool.outbox_subscription_with_options(
    OutboxMap::new(),
    Filter::default(),
    GroupSubscriptionOptions {
      #[cfg(rejections)]
      // reject E0560 timeout relay/type-tests/req-family-types:34
      timeout,
      ..Default::default()
    },
  );
  #[cfg(rejections)]
  {
    // reject E0061 method relay/type-tests/event-auth-types:11
    let _ = relay.event(event, "AUTH");
    // reject E0609 count relay/type-tests/group-count-types:14
    let _ = outcome.count;
    // reject E0308 Duration relay/type-tests/group-error-types:15
    LiveRequestOptions::default().timeout = "100";
    // reject E0609 timeout relay/type-tests/group-error-types:17
    GroupSubscriptionOptions::default().timeout = ();
    // reject E0609 timeout relay/type-tests/group-error-types:19
    GroupSubscriptionOptions::default().timeout = true;
    // reject E0609 auth relay/type-tests/req-family-types:17
    RelayReqOptions::default().auth = RelayAuthOptions::default();
    // reject E0609 reconnect relay/type-tests/req-family-types:19
    RelayReqOptions::default().reconnect = true;
    // reject E0599|E0624 req_lifecycle relay/type-tests/req-family-types:22
    let _ = relay.req_lifecycle(Filter::default(), RelayRequestOptions::default());
    // reject E0609 resubscribe relay/type-tests/req-family-types:24
    RelayReqOptions::default().resubscribe = 2;
    // reject E0609 timeout relay/type-tests/req-family-types:26
    RelaySubscriptionOptions::default().timeout = timeout;
  }
}

pub async fn relay_verdicts<S: TypedRelaySocket>(
  relay: &RelayClient<S>,
  event: Event,
) -> Result<
  RelayPublishResponse,
  rustic_applesauce::rx::ValueError<RelayClientFailure<S::ParentEvent>>,
> {
  let _: RelayPublishResponse = relay.auth(event.clone()).await?;
  relay.publish(event).await
}

// control relay/type-tests/sync-types
pub fn sync_message<P>(message: GroupSyncMessage<P>) {
  match message {
    GroupSyncMessage::Message(
      SyncMessage::Received { event, .. } | SyncMessage::Sent { event, .. },
    ) => {
      let _: Event = event;
    }
    GroupSyncMessage::Message(SyncMessage::SendFailed { error, .. }) => {
      let _: SyncSendError<P> = error;
    }
    GroupSyncMessage::RelayFailed { error, .. } => {
      let _: RelayFailure = error;
    }
  }
}

pub fn sync<S: TypedRelaySocket>(
  relay: &Relay<S>,
  group: &LiveRelayGroup,
  pool: &WebSocketPool,
  store: EventStore,
  round: NegentropyRound,
) {
  let _: [Vec<String>; 2] = [round.have, round.need];
  let _: OperationSpec<NegentropyRound, NegentropyError<S::ParentEvent>, ()> = relay.negentropy(
    store.clone(),
    Filter::default(),
    NegentropyOptions {
      id: Some("sync".into()),
      frame_size_limit: 60_000,
      ..Default::default()
    },
  );
  let options = RelaySyncOptions {
    direction: SyncDirection::Both,
    concurrency: 4,
    batch_size: 500,
    ..Default::default()
  };
  let _: OperationSpec<SyncMessage<S::ParentEvent>, SyncError<S::ParentEvent>, ()> =
    relay.sync(store.clone(), Filter::default(), options);
  let _: [GroupSync<_>; 2] = [
    group.sync(store.clone(), Filter::default()),
    pool.sync(Vec::<String>::new(), store.clone(), Filter::default()),
  ];
  #[cfg(rejections)]
  {
    // reject E0432 NegentropySyncOptions relay/type-tests/sync-types:9
    use rustic_applesauce::relay::NegentropySyncOptions;
    // reject E0308 NegentropyOptions relay/type-tests/sync-types:44
    let _ = relay.negentropy(store.clone(), Filter::default(), || {});
    // reject E0599 negentropy relay/type-tests/sync-types:46
    let _ = group.negentropy(store.clone(), Filter::default());
    // reject E0599 negentropy relay/type-tests/sync-types:48
    let _ = pool.negentropy(Vec::<String>::new(), store, Filter::default());
    // reject E0609 timeout relay/type-tests/sync-types:50
    RelaySyncOptions::default().timeout = Duration::from_secs(1);
    // reject E0308 usize relay/type-tests/sync-types:52
    RelaySyncOptions::default().concurrency = "4";
    // reject E0308 usize relay/type-tests/sync-types:54
    RelaySyncOptions::default().batch_size = "500";
  }
}

pub fn typed_profile_fields(event: &Event) -> Option<String> {
  use rustic_applesauce::helpers::{TypedProfileContent, get_typed_profile_content};
  let profile: TypedProfileContent = get_typed_profile_content(event).ok()??;
  let _: Option<u64> = profile
    .birthday
    .as_ref()
    .and_then(|b| b.day.as_ref())?
    .as_u64();
  let _: Option<bool> = profile.bot;
  let _: Option<Vec<String>> = profile.languages;
  profile.lud16
}

pub async fn typed_core_factories(signer: Arc<dyn Signer>) -> Result<(), FactoryError> {
  use rustic_applesauce::{factory, helpers};
  let _: factory::ProfileTemplate = factory::ProfileFactory::create()
    .name("Alice")
    .build_typed()
    .await?;
  let _: helpers::MailboxesEvent = factory::MailboxesFactory::create()
    .add_inbox("wss://relay.example.org/")
    .sign_typed_with(signer)
    .await?;
  Ok(())
}

pub fn selected_clients(
  pool: &client::RelayPool,
  independent: client::Relay,
  changing: Rx<Vec<client::Relay>>,
) -> Result<(), RelayGroupError> {
  let group = client::RelayGroup::from_clients(pool, vec![independent.clone()])?;
  let _: bool = group.has_client(&independent)?;
  let _: Vec<client::Relay> = group.clients()?;
  group.remove_client(&independent)?;
  group.add_client(&independent)?;
  let dynamic = client::RelayGroup::from_client_observable(pool, changing);
  let _: Rx<Event, RelayGroupError> = dynamic.subscription(Filter::default());
  Ok(())
}

pub async fn typed_wallet_factories(
  signer: Arc<dyn Signer>,
  mint: Event,
  token: rustic_applesauce::wallet::helpers::Token,
  history: rustic_applesauce::wallet::helpers::HistoryContent,
) -> Result<(), FactoryError> {
  use rustic_applesauce::{
    helpers::KnownUnsignedEvent,
    wallet::{factories::*, helpers::*},
  };
  let factory = WalletFactory::create(vec![], None, None).with_signer(signer.clone());
  let _: WalletTemplate = factory.clone().build_typed().await?;
  let _: KnownUnsignedEvent<WALLET_KIND> = factory.clone().stamp_typed().await?;
  let wallet: WalletEvent = factory.sign_typed().await?;
  let backup = WalletBackupFactory::create(wallet.into_inner()).with_signer(signer.clone());
  let _: WalletBackupTemplate = backup.build_typed().await?;
  let tokens = WalletTokenFactory::create(token.clone(), vec![]).with_signer(signer.clone());
  let _: WalletTokenTemplate = tokens.clone().build_typed().await?;
  let _: WalletTokenEvent = tokens.sign_typed().await?;
  let history = WalletHistoryFactory::create(history).with_signer(signer.clone());
  let _: WalletHistoryTemplate = history.clone().build_typed().await?;
  let _: WalletHistoryEvent = history.sign_typed().await?;
  let recommendation =
    MintRecommendationFactory::create("https://mint.example", mint.pubkey.clone(), None);
  let _: MintRecommendationTemplate = recommendation.clone().build_typed().await?;
  let _: MintRecommendationEvent = recommendation.sign_typed_with(signer.clone()).await?;
  let tip = NutzapFactory::for_event(&mint, token, None);
  let _: NutzapTemplate = tip.clone().build_typed().await?;
  let _: NutzapEvent = tip.sign_typed_with(signer.clone()).await?;
  let info = NutzapInfoFactory::create();
  let _: NutzapInfoTemplate = info.clone().build_typed().await?;
  let _: KnownUnsignedEvent<NUTZAP_INFO_KIND> =
    info.clone().stamp_typed_with(signer.clone()).await?;
  let _: NutzapInfoEvent = info.sign_typed_with(signer).await?;
  let _: Result<CashuMintInfoEvent, _> = mint.try_into();
  Ok(())
}

pub async fn typed_wallet_connect_factories(
  signer: Arc<dyn Signer>,
  support: rustic_applesauce::wallet_connect::WalletSupport,
  request: rustic_applesauce::wallet_connect::WalletRequest,
  response: rustic_applesauce::wallet_connect::WalletResponse,
  notification: rustic_applesauce::wallet_connect::WalletNotification,
  peer: &str,
) -> Result<(), FactoryError> {
  use rustic_applesauce::wallet_connect::{factories::*, helpers::*};

  let info = WalletInfoFactory::create(&support, Some(peer), None, None);
  let _: WalletInfoTemplate = info.build_typed().await?;
  let factory =
    WalletRequestFactory::create(peer, request, Default::default()).with_signer(signer.clone());
  let _: WalletRequestTemplate = factory.clone().build_typed().await?;
  let outgoing: WalletRequestEvent = factory.sign_typed().await?;
  let reply = WalletResponseFactory::create(&outgoing, response).with_signer(signer.clone());
  let _: WalletResponseTemplate = reply.clone().build_typed().await?;
  let _: WalletResponseEvent = reply.sign_typed().await?;
  let factory =
    WalletNotificationFactory::create(peer, notification.clone()).with_signer(signer.clone());
  let _: WalletNotificationTemplate = factory.clone().build_typed().await?;
  let _: WalletNotificationEvent = WalletNotificationEvent::Current(factory.sign_typed().await?);
  let old = WalletLegacyNotificationFactory::create(peer, notification).with_signer(signer);
  let _: WalletLegacyNotificationTemplate = old.clone().build_typed().await?;
  let _: WalletNotificationEvent = WalletNotificationEvent::Legacy(old.sign_typed().await?);
  Ok(())
}

pub mod common_fixed_templates {
  use rustic_applesauce::{
    common::factories::*,
    factory::{EventTemplate, FactoryError},
    helpers::{KnownEvent, KnownEventTemplate, KnownUnsignedEvent},
    signers::Signer,
  };
  use std::sync::Arc;

  macro_rules! check {
    ($($function:ident: $factory:ty => $template:ty, $kind:literal;)+) => {$(
      pub async fn $function(factory: $factory, signer: Arc<dyn Signer>) -> Result<(), FactoryError> {
        let template: $template = factory.clone().build_typed().await?;
        let _: KnownEventTemplate<$kind> = template;
        let _: KnownUnsignedEvent<$kind> = factory.clone().stamp_typed_with(signer.clone()).await?;
        let _: KnownEvent<$kind> = factory.clone().sign_typed_with(signer.clone()).await?;
        let factory = factory.with_signer(signer);
        let _: KnownUnsignedEvent<$kind> = factory.clone().stamp_typed().await?;
        let _: KnownEvent<$kind> = factory.sign_typed().await?;
        Ok(())
      }
    )+};
  }

  check! {
    app_data: AppDataFactory => AppDataTemplate, 30078;
    app_handler: AppHandlerFactory => AppHandlerTemplate, 31990;
    app_recommendation: AppRecommendationFactory => AppRecommendationTemplate, 31989;
    badge: BadgeFactory => BadgeTemplate, 30009;
    badge_award: BadgeAwardFactory => BadgeAwardTemplate, 8;
    blocked_relays: BlockedRelaysFactory => BlockedRelaysTemplate, 10006;
    blossom_server_list: BlossomServerListFactory => BlossomServerListTemplate, 10063;
    bookmark_list: BookmarkListFactory => BookmarkListTemplate, 10003;
    bookmark_set: BookmarkSetFactory => BookmarkSetTemplate, 30003;
    calendar: CalendarFactory => CalendarTemplate, 31924;
    calendar_event_rsvp: CalendarEventRSVPFactory => CalendarEventRSVPTemplate, 31925;
    chat_message: ChatMessageFactory => ChatMessageTemplate, 9;
    code_snippet: CodeSnippetFactory => CodeSnippetTemplate, 1337;
    comment: CommentFactory => CommentTemplate, 1111;
    contacts: ContactsFactory => ContactsTemplate, 3;
    create_group: CreateGroupFactory => KnownEventTemplate<9007>, 9007;
    create_group_invite: CreateGroupInviteFactory => KnownEventTemplate<9009>, 9009;
    date_based_calendar_event: DateBasedCalendarEventFactory => DateBasedCalendarEventTemplate, 31922;
    delete_group: DeleteGroupFactory => KnownEventTemplate<9008>, 9008;
    delete_group_event: DeleteGroupEventFactory => KnownEventTemplate<9005>, 9005;
    dm_relays: DmRelaysFactory => DmRelaysTemplate, 10050;
    edit_group_metadata: EditGroupMetadataFactory => KnownEventTemplate<9002>, 9002;
    external_identities: ExternalIdentitiesFactory => ExternalIdentitiesTemplate, 10011;
    favorite_git_repos: FavoriteGitReposFactory => FavoriteGitReposTemplate, 10018;
    favorite_relays: FavoriteRelaysFactory => FavoriteRelaysTemplate, 10012;
    file_message: FileMessageFactory => FileMessageTemplate, 15;
    file_metadata: FileMetadataFactory => FileMetadataTemplate, 1063;
    follow_set: FollowSetFactory => FollowSetTemplate, 30000;
    forum_thread: ForumThreadFactory => ForumThreadTemplate, 11;
    gift_wrap: GiftWrapFactory => KnownEventTemplate<1059>, 1059;
    git_applied_status: GitAppliedStatusFactory => GitAppliedStatusTemplate, 1631;
    git_authors: GitAuthorsFactory => GitAuthorsTemplate, 10017;
    git_closed_status: GitClosedStatusFactory => GitClosedStatusTemplate, 1632;
    git_draft_status: GitDraftStatusFactory => GitDraftStatusTemplate, 1633;
    git_grasp_list: GitGraspListFactory => GitGraspListTemplate, 10317;
    git_issue: GitIssueFactory => GitIssueTemplate, 1621;
    git_open_status: GitOpenStatusFactory => GitOpenStatusTemplate, 1630;
    git_patch: GitPatchFactory => GitPatchTemplate, 1617;
    git_pull_request: GitPullRequestFactory => GitPullRequestTemplate, 1618;
    git_pull_request_update: GitPullRequestUpdateFactory => GitPullRequestUpdateTemplate, 1619;
    git_repository: GitRepositoryFactory => GitRepositoryTemplate, 30617;
    group_join_request: GroupJoinRequestFactory => KnownEventTemplate<9021>, 9021;
    group_leave_request: GroupLeaveRequestFactory => KnownEventTemplate<9022>, 9022;
    group_message: GroupMessageFactory => GroupMessageTemplate, 9;
    group_thread: GroupThreadFactory => GroupThreadTemplate, 11;
    highlight: HighlightFactory => HighlightTemplate, 9802;
    legacy_message: LegacyMessageFactory => LegacyMessageTemplate, 4;
    live_stream: LiveStreamFactory => LiveStreamTemplate, 30311;
    lookup_relay_list: LookupRelayListFactory => LookupRelayListTemplate, 10086;
    mute_list: MuteListFactory => MuteListTemplate, 10000;
    named_napplet: NamedNappletFactory => NamedNappletTemplate, 35129;
    named_nsite: NamedNsiteFactory => NamedNsiteTemplate, 35128;
    napplet_handlers: NappletHandlersFactory => NappletHandlersTemplate, 31129;
    napplet_snapshot: NappletSnapshotFactory => NappletSnapshotTemplate, 5129;
    nostr_web_token: NostrWebTokenFactory => NostrWebTokenTemplate, 27519;
    note: NoteFactory => NoteTemplate, 1;
    nsite_snapshot: NsiteSnapshotFactory => NsiteSnapshotTemplate, 5128;
    picture_post: PicturePostFactory => PicturePostTemplate, 20;
    pin_list: PinListFactory => PinListTemplate, 10001;
    poll: PollFactory => PollTemplate, 1068;
    poll_response: PollResponseFactory => PollResponseTemplate, 1018;
    profile_badges: ProfileBadgesFactory => ProfileBadgesTemplate, 10008;
    put_user: PutUserFactory => KnownEventTemplate<9000>, 9000;
    reaction: ReactionFactory => ReactionTemplate, 7;
    relay_set: RelaySetFactory => RelaySetTemplate, 30002;
    remove_user: RemoveUserFactory => KnownEventTemplate<9001>, 9001;
    report: ReportFactory => ReportTemplate, 1984;
    root_napplet: RootNappletFactory => RootNappletTemplate, 15129;
    root_nsite: RootNsiteFactory => RootNsiteTemplate, 15128;
    search_relays: SearchRelaysFactory => SearchRelaysTemplate, 10007;
    stream_chat_message: StreamChatMessageFactory => StreamChatMessageTemplate, 1311;
    time_based_calendar_event: TimeBasedCalendarEventFactory => TimeBasedCalendarEventTemplate, 31923;
    torrent: TorrentFactory => TorrentTemplate, 2003;
    trusted_provider_list: TrustedProviderListFactory => TrustedProviderListTemplate, 10040;
    user_status: UserStatusFactory => UserStatusTemplate, 30315;
    wrapped_message: WrappedMessageFactory => WrappedMessageTemplate, 14;
    zap: ZapFactory => ZapTemplate, 9735;
    zap_goal: ZapGoalFactory => ZapGoalTemplate, 9041;
    zap_request: ZapRequestFactory => ZapRequestTemplate, 9734;
  }

  pub async fn wrap_message(
    signer: &dyn Signer,
    recipient: &str,
    message: WrappedMessageTemplate,
  ) -> Result<KnownEvent<1059>, FactoryError> {
    GiftWrapFactory::create_typed(signer, recipient, message, GiftWrapOptions::default()).await
  }

  pub async fn dynamic_kinds(
    share: ShareFactory,
    list: ListFactory,
    users: NIP51UserListFactory,
    items: NIP51ItemListFactory,
    relays: NIP51RelayListFactory,
  ) -> Result<(), FactoryError> {
    let _: EventTemplate = share.build().await?;
    let _: EventTemplate = list.build().await?;
    let _: EventTemplate = users.build().await?;
    let _: EventTemplate = items.build().await?;
    let _: EventTemplate = relays.build().await?;
    Ok(())
  }
}

pub fn checked_dns_identity(
  record: rustic_applesauce::loaders::Identity,
) -> Result<Option<String>, rustic_applesauce::loaders::InvalidIdentity> {
  use rustic_applesauce::loaders::helpers::{
    BaseIdentity, CheckedIdentity, ErrorIdentity, KnownIdentity, MissingIdentity,
  };
  Ok(match CheckedIdentity::try_from(record)? {
    CheckedIdentity::Found(KnownIdentity { base, pubkey, .. }) => {
      let _: BaseIdentity = base;
      Some(pubkey)
    }
    CheckedIdentity::Missing(MissingIdentity { .. }) => None,
    CheckedIdentity::Error(ErrorIdentity { error, .. }) => {
      let _: String = error;
      None
    }
  })
}
