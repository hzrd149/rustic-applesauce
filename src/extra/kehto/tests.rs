use super::*;
use crate::rx::{BehaviorSubject, Observer, Subject};
use crate::signers::{PrivateKeySigner, ReadonlySigner, verify_event};
use async_trait::async_trait;
use futures_util::FutureExt;
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};

const ALICE: &str = "wss://alice.relay.com/";
const IN: &str = "wss://bob-in.relay.com/";
const OUT: &str = "wss://bob-out.relay.com/";
const FALLBACK: &str = "wss://fallback.relay.com/";

#[derive(Default)]
pub(super) struct FakePool {
  requested: Mutex<Vec<(Vec<String>, Vec<Filter>)>>,
  published: Mutex<Vec<(Vec<String>, Event)>>,
  fetched: Mutex<Vec<Event>>,
  messages: Mutex<Vec<KehtoResult<RelayMessage>>>,
  live: Mutex<Option<Subject<RelayMessage, KehtoError>>>,
  finite: Mutex<Option<Subject<Event, KehtoError>>>,
  live_drops: Arc<AtomicUsize>,
  finite_drops: Arc<AtomicUsize>,
  counts: Mutex<Vec<CountSnapshot>>,
  counting: Mutex<bool>,
  count_drops: Arc<AtomicUsize>,
  stalled_publish: Mutex<bool>,
  unhealthy: Mutex<Option<BehaviorSubject<HashSet<String>>>>,
  reject: Mutex<HashSet<String>>,
}

#[async_trait]
impl KehtoPool for FakePool {
  fn unhealthy(&self) -> Rx<HashSet<String>> {
    match self.unhealthy.lock().clone() {
      Some(source) => source.into_cloneable_boxed(),
      None => configured(HashSet::new()),
    }
  }
  fn req(&self, relays: Vec<String>, filters: Vec<Filter>) -> Rx<RelayMessage, KehtoError> {
    self.requested.lock().push((relays, filters));
    if let Some(subject) = self.live.lock().clone() {
      let drops = self.live_drops.clone();
      return subject
        .do_finally(move || {
          drops.fetch_add(1, Ordering::Relaxed);
        })
        .into_cloneable_boxed();
    }
    let messages = self.messages.lock().clone();
    rx::try_cold(move || futures_util::stream::iter(messages.clone()))
  }
  fn request(&self, relays: Vec<String>, filters: Vec<Filter>) -> Rx<Event, KehtoError> {
    self.requested.lock().push((relays, filters));
    if let Some(subject) = self.finite.lock().clone() {
      let drops = self.finite_drops.clone();
      return subject
        .do_finally(move || {
          drops.fetch_add(1, Ordering::Relaxed);
        })
        .into_cloneable_boxed();
    }
    let events = self.fetched.lock().clone();
    rx::try_cold(move || futures_util::stream::iter(events.clone().into_iter().map(Ok)))
  }
  fn count(&self, relays: Vec<String>, filters: Vec<Filter>) -> Rx<CountSnapshot, KehtoError> {
    self.requested.lock().push((relays, filters));
    let snapshots = self.counts.lock().clone();
    let stay_open = *self.counting.lock();
    let drops = self.count_drops.clone();
    rx::try_cold(move || {
      let snapshots = snapshots.clone();
      async_stream::stream! {
        for snapshot in snapshots { yield Ok(snapshot); }
        if stay_open { std::future::pending::<()>().await; }
      }
    })
    .do_finally(move || {
      drops.fetch_add(1, Ordering::Relaxed);
    })
    .into_cloneable_boxed()
  }
  async fn publish(&self, relays: Vec<String>, event: Event) -> KehtoResult<Vec<PublishResponse>> {
    self.published.lock().push((relays.clone(), event));
    if *self.stalled_publish.lock() {
      std::future::pending::<()>().await;
    }
    Ok(
      relays
        .into_iter()
        .map(|from| PublishResponse {
          ok: !self.reject.lock().contains(&from),
          from,
          message: "mock".into(),
        })
        .collect(),
    )
  }
}

fn signer(byte: u8) -> Arc<PrivateKeySigner> {
  Arc::new(PrivateKeySigner::from_bytes(&[byte; 32]).unwrap())
}

fn draft(kind: u64, tags: &[&[&str]], content: &str) -> EventTemplate {
  EventTemplate {
    kind,
    created_at: 1_700_000_000,
    content: content.into(),
    tags: tags
      .iter()
      .map(|tag| tag.iter().map(|x| x.to_string()).collect())
      .collect(),
  }
}

fn sample(id: &str, owner: &str, template: EventTemplate) -> Event {
  Event {
    id: id.into(),
    pubkey: owner.into(),
    created_at: template.created_at,
    kind: template.kind,
    tags: template.tags,
    content: template.content,
    sig: String::new(),
  }
}

pub(super) fn fixture() -> (KehtoContext, Arc<FakePool>, String, String) {
  let pool = Arc::new(FakePool::default());
  let mut context = KehtoContext::new(pool.clone(), EventStore::unverified())
    .with_signer(signer(1))
    .with_approval(|_| async { true });
  context.timeout = Duration::from_millis(100);
  let alice = signer(1).public_key();
  let bob = signer(2).public_key();
  context
    .event_store
    .add(sample("list1", &alice, draft(10002, &[&["r", ALICE]], "")));
  context.event_store.add(sample(
    "list2",
    &bob,
    draft(10002, &[&["r", IN, "read"], &["r", OUT, "write"]], ""),
  ));
  (context, pool, alice, bob)
}

fn notes(author: &str) -> Vec<Filter> {
  vec![Filter {
    authors: Some(vec![author.into()]),
    kinds: Some(vec![1]),
    ..Default::default()
  }]
}

async fn wait_until(test: impl Fn() -> bool) {
  tokio::time::timeout(Duration::from_secs(2), async {
    while !test() {
      tokio::task::yield_now().await;
    }
  })
  .await
  .unwrap()
}

struct SlowSigner(bool);
#[async_trait]
impl Signer for SlowSigner {
  async fn get_public_key(&self) -> Result<String, SignerError> {
    if self.0 {
      return Err(SignerError::Unavailable);
    }
    std::future::pending().await
  }
}

#[tokio::test]
async fn kehto_switches_signers_synchronously_and_retires_stale_resolutions() {
  let mut signers =
    BehaviorSubject::<Option<Arc<dyn Signer>>>::shared(Some(Arc::new(SlowSigner(false))));
  let pool = Arc::new(FakePool::default());
  let context = KehtoContext::new(pool, EventStore::unverified())
    .with_signer_stream(signers.clone().into_cloneable_boxed());
  let accounts = kehto_account(&context);
  let mut events = rx::bounded(accounts.clone(), context.capacity);
  assert!(events.next().now_or_never().is_none());
  let alice = signer(1);
  let _ = signers.on_next(Some(alice.clone()));
  assert!(events.next().await.unwrap().unwrap().is_none());
  let owner = events.next().await.unwrap().unwrap().unwrap();
  assert_eq!(owner.pubkey, alice.public_key());
  assert!(owner == owner.clone());
  assert_eq!(
    context.current().await.unwrap().unwrap().pubkey,
    alice.public_key()
  );
  let _ = signers.on_next(Some(alice));
  let _ = signers.on_next(Some(signer(2)));
  assert!(events.next().await.unwrap().unwrap().is_none());
  let other = events.next().await.unwrap().unwrap().unwrap();
  assert!(owner != other);
  let _ = signers.on_next(Some(Arc::new(SlowSigner(true))));
  assert!(events.next().await.unwrap().unwrap().is_none());
  assert!(events.next().await.unwrap().unwrap().is_none());
  let _ = signers.on_next(None);
  assert!(events.next().await.unwrap().unwrap().is_none());
  assert!(context.current().await.unwrap().is_none());
}

#[tokio::test]
async fn kehto_requires_approval_and_restamps_only_after_prompt() {
  let (ctx, _, alice, bob) = fixture();
  let signer = signer(1);
  let request = draft(1, &[], "hello");
  let mut options = NappletSigningOptions::default();
  assert_eq!(
    sign_for_napplet(None, request.clone(), &options).await,
    Err(KehtoError::NoSigner)
  );
  assert!(create_kehto_signer(None, &ctx, None).is_none());
  assert_eq!(
    sign_for_napplet(Some(&*signer), request.clone(), &options).await,
    Err(KehtoError::NoApproval)
  );
  options.approve = Some(Arc::new(|_| Box::pin(async { false })));
  assert_eq!(
    sign_for_napplet(Some(&*signer), request.clone(), &options).await,
    Err(KehtoError::Denied)
  );
  let guarded = create_approving_signer(Some(signer.clone()), options.clone()).unwrap();
  assert_eq!(
    guarded.sign_event(request.clone()).await,
    Err(SignerError::Rejected)
  );
  options.approve = ctx.approve.clone();
  options.minimum_timestamp = 4_000_000_000;
  let guarded = create_approving_signer(Some(signer.clone()), options.clone()).unwrap();
  let signed = guarded.sign_event(request.clone()).await.unwrap();
  assert_eq!(signed.created_at, options.minimum_timestamp);
  assert!(verify_event(&signed));
  assert!(guarded.supports_nip04() && guarded.supports_nip44());
  let encrypted = guarded.nip04_encrypt(&alice, "old").await.unwrap();
  assert_eq!(
    guarded.nip04_decrypt(&alice, &encrypted).await.unwrap(),
    "old"
  );
  let encrypted = guarded.nip44_encrypt(&alice, "new").await.unwrap();
  assert_eq!(
    guarded.nip44_decrypt(&alice, &encrypted).await.unwrap(),
    "new"
  );
  let readonly = create_approving_signer(
    Some(Arc::new(ReadonlySigner::new(&alice).unwrap())),
    options,
  )
  .unwrap();
  assert_eq!(
    readonly.sign_event(request.clone()).await,
    Err(SignerError::Unsupported)
  );
  let service = create_kehto_signer(Some(signer), &ctx, Some("window".into())).unwrap();
  assert_eq!(service.get_known_public_key(), Some(alice.clone()));
  let permissions = service.get_relays().await.unwrap();
  assert_eq!(
    permissions[ALICE],
    RelayPermissions {
      read: true,
      write: true
    }
  );
  let fresh = service.sign_event(request.clone()).await.unwrap();
  assert!(fresh.created_at > request.created_at);
  assert_eq!(fresh.pubkey, alice);
  let wrong = KehtoAccount {
    signer: Arc::new(service.signer),
    pubkey: bob,
  };
  assert_eq!(
    ctx.sign(&wrong, request, None, 0).await,
    Err(KehtoError::IdentityChanged)
  );
}

#[derive(Default)]
struct MemoryCache {
  values: Mutex<BTreeMap<String, String>>,
  reads: AtomicUsize,
  broken: bool,
}

#[async_trait]
impl EncryptedContentCache for MemoryCache {
  async fn get_item(&self, key: &str) -> Result<Option<String>, helpers::ContentError> {
    self.reads.fetch_add(1, Ordering::SeqCst);
    tokio::task::yield_now().await;
    if self.broken {
      return Err(helpers::ContentError::Unsupported);
    }
    Ok(self.values.lock().get(key).cloned())
  }
  async fn set_item(&self, key: &str, value: &str) -> Result<(), helpers::ContentError> {
    if self.broken {
      return Err(helpers::ContentError::Unsupported);
    }
    self.values.lock().insert(key.into(), value.into());
    Ok(())
  }
}

#[tokio::test]
async fn kehto_decryption_is_opt_in_shared_and_scoped_to_account_and_cache() {
  let (mut ctx, _, alice, bob) = fixture();
  let ciphertext = signer(2)
    .nip04_encrypt(&alice, "private incoming")
    .await
    .unwrap();
  let incoming = sample("private", &bob, draft(4, &[&["p", &alice]], &ciphertext));
  assert_eq!(decrypt_for_napplet(&ctx, incoming.clone()).await, incoming);
  let cache = Arc::new(MemoryCache::default());
  ctx.decrypt = true;
  ctx.decryption_cache = configured(Some(cache.clone() as Arc<dyn EncryptedContentCache>));
  let source = decrypt_for_napplet_stream(&ctx, incoming.clone());
  assert_eq!(cache.reads.load(Ordering::SeqCst), 0);
  let (one, two) = tokio::join!(
    first(source.clone(), ctx.timeout),
    first(source, ctx.timeout)
  );
  assert_eq!(one.unwrap().content, "private incoming");
  assert_eq!(two.unwrap().content, "private incoming");
  assert_eq!(cache.reads.load(Ordering::SeqCst), 1);
  let key = format!("{alice}:private");
  assert_eq!(cache.values.lock()[&key], "private incoming");
  cache.values.lock().insert(key, "cached".into());
  assert_eq!(
    decrypt_for_napplet(&ctx, incoming.clone()).await.content,
    "cached"
  );
  ctx.decryption_cache = configured(Some(Arc::new(MemoryCache {
    broken: true,
    ..Default::default()
  }) as Arc<dyn EncryptedContentCache>));
  assert_eq!(
    decrypt_for_napplet(&ctx, incoming.clone()).await.content,
    "private incoming"
  );
  ctx.decryption_cache = configured(None);
  let outgoing = sample(
    "other",
    &alice,
    draft(
      1059,
      &[&["p", &bob]],
      &signer(1).nip44_encrypt(&bob, "outgoing").await.unwrap(),
    ),
  );
  assert_eq!(
    decrypt_for_napplet(&ctx, outgoing).await.content,
    "outgoing"
  );
  for event in [
    sample("foreign", &bob, draft(4, &[], &ciphertext)),
    sample("empty", &alice, draft(4, &[], "")),
    sample("plain", &alice, draft(1, &[], "nothing")),
    sample("bad", &alice, draft(1059, &[], "broken")),
  ] {
    assert_eq!(decrypt_for_napplet(&ctx, event.clone()).await, event);
  }
  let readonly = ctx.with_signer(Arc::new(ReadonlySigner::new(&alice).unwrap()));
  assert_eq!(
    decrypt_for_napplet(&readonly, incoming.clone()).await,
    incoming
  );
}

#[tokio::test]
async fn kehto_account_change_aborts_pending_content_and_times_out_actions() {
  let (ctx, _, alice, bob) = fixture();
  let mut signers = BehaviorSubject::<Option<Arc<dyn Signer>>>::shared(Some(signer(1)));
  let mut ctx = ctx.with_signer_stream(signers.clone().into_cloneable_boxed());
  ctx.decrypt = true;
  let cache = Arc::new(MemoryCache::default());
  ctx.decryption_cache = configured(Some(cache.clone() as Arc<dyn EncryptedContentCache>));
  let incoming = sample(
    "p",
    &bob,
    draft(
      4,
      &[&["p", &alice]],
      &signer(2)
        .nip04_encrypt(&alice, "never delivered")
        .await
        .unwrap(),
    ),
  );
  let decryption = decrypt_for_napplet(&ctx, incoming.clone());
  tokio::pin!(decryption);
  tokio::select! {
    biased;
    _ = &mut decryption => panic!("read completed before cache lookup"),
    _ = wait_until(||cache.reads.load(Ordering::SeqCst)>0) => {}
  }
  let _ = signers.on_next(None);
  assert_eq!(decryption.await, incoming);
  assert_eq!(
    ctx.with_account(|_| async { Ok(()) }).await,
    Err(KehtoError::NoSigner)
  );
  let _ = signers.on_next(Some(signer(2)));
  let mut timed = ctx.clone();
  timed.action_timeout = Duration::from_millis(5);
  assert_eq!(
    timed
      .with_account(|_| std::future::pending::<KehtoResult<()>>())
      .await,
    Err(KehtoError::Timeout)
  );
}

#[tokio::test]
async fn kehto_subscribes_store_first_settles_relays_once_and_stays_live() {
  let (ctx, pool, _, bob) = fixture();
  let initial = sample("initial", &bob, draft(1, &[], "stored"));
  let from_relay = sample("relay", &bob, draft(1, &[], "new"));
  let after = sample("after", &bob, draft(1, &[], "after"));
  ctx.event_store.add(initial.clone());
  let mut live = Subject::shared();
  *pool.live.lock() = Some(live.clone());
  let source = create_kehto_relay_pool(&ctx).subscription(vec![IN.into(), OUT.into()], notes(&bob));
  assert!(pool.requested.lock().is_empty());
  let mut stream = rx::try_bounded(source, ctx.capacity);
  assert_eq!(stream.next().await, Some(Ok(StoreMessage::Event(initial))));
  let _ = live.on_next(RelayMessage::Open);
  let _ = live.on_next(RelayMessage::Event {
    from: IN.into(),
    event: from_relay.clone(),
  });
  let _ = live.on_next(RelayMessage::Settled { from: IN.into() });
  let _ = live.on_next(RelayMessage::Settled { from: IN.into() });
  assert_eq!(
    stream.next().await,
    Some(Ok(StoreMessage::Event(from_relay.clone())))
  );
  assert!(stream.next().now_or_never().is_none());
  assert_eq!(
    to_relay_event_result(&ctx.event_store, from_relay)
      .sidecar
      .unwrap()
      .relay_hints,
    vec![IN]
  );
  let _ = live.on_next(RelayMessage::Settled { from: OUT.into() });
  assert_eq!(stream.next().await, Some(Ok(StoreMessage::Eose)));
  let _ = live.on_next(RelayMessage::Settled { from: OUT.into() });
  ctx.event_store.add(after.clone());
  assert_eq!(stream.next().await, Some(Ok(StoreMessage::Event(after))));
  assert!(stream.next().now_or_never().is_none());
}

#[tokio::test(start_paused = true)]
async fn kehto_timeout_empty_plan_or_relay_error_still_sends_eose() {
  let (ctx, pool, _, bob) = fixture();
  *pool.live.lock() = Some(Subject::shared());
  for targets in [vec![IN.to_owned()], vec![]] {
    let source = subscribe_through_store(&ctx, targets, notes(&bob));
    assert_eq!(
      rx::try_bounded(source, ctx.capacity).next().await,
      Some(Ok(StoreMessage::Eose))
    );
  }
  *pool.live.lock() = None;
  pool.messages.lock().push(Err(KehtoError::Closed));
  let query = query_through_store(
    &ctx,
    vec![OUT.into()],
    notes(&bob),
    &QueryThroughStoreOptions::default(),
  )
  .await
  .unwrap();
  assert!(query.is_empty());
}

#[tokio::test]
async fn kehto_requested_events_pass_store_verification_and_publish_requires_acceptance() {
  let (mut ctx, pool, alice, _) = fixture();
  ctx.event_store = EventStore::new();
  let valid = signer(1).sign_event(draft(1, &[], "valid")).await.unwrap();
  let invalid = sample("bad", &alice, draft(1, &[], "not signed"));
  *pool.fetched.lock() = vec![invalid, valid.clone()];
  let relay = create_kehto_relay_pool(&ctx);
  let events = rx::try_bounded(
    relay.request(vec![ALICE.into()], notes(&alice)),
    ctx.capacity,
  )
  .collect::<Vec<_>>()
  .await;
  assert_eq!(events, vec![Ok(valid.clone())]);
  assert!(ctx.event_store.has_event(&valid.id));
  assert!(relay.publish(vec![], valid.clone()).await.is_err());
  pool.reject.lock().insert(ALICE.into());
  assert_eq!(
    publish_through_store(&ctx, vec![ALICE.into()], valid.clone()).await,
    Err(KehtoError::Failure("mock".into()))
  );
  relay
    .publish(vec![ALICE.into(), IN.into()], valid)
    .await
    .unwrap();
}

#[tokio::test(start_paused = true)]
async fn kehto_count_rejects_broad_filters_and_uses_largest_partial_snapshot() {
  let (mut ctx, pool, alice, bob) = fixture();
  let signal = ApprovalSignal::new();
  let counter = create_kehto_count_service(&ctx);
  for filters in [vec![], vec![Filter::default()]] {
    assert!(counter.count(filters, None, &signal).await.is_err());
  }
  assert!(pool.requested.lock().is_empty());
  assert_eq!(counter.plan_count(&notes(&bob)).await.unwrap(), vec![OUT]);
  pool.counts.lock().push(BTreeMap::from([
    (
      ALICE.into(),
      CountOutcome {
        count: u64::MAX,
        approximate: None,
      },
    ),
    (
      IN.into(),
      CountOutcome {
        count: 0,
        approximate: None,
      },
    ),
  ]));
  assert_eq!(
    counter.count(notes(&alice), None, &signal).await.unwrap(),
    CountResult {
      relays: vec![IN.into()],
      count: 0,
      approximate: false
    }
  );
  pool.counts.lock().push(BTreeMap::from([
    (
      ALICE.into(),
      CountOutcome {
        count: 3,
        approximate: None,
      },
    ),
    (
      IN.into(),
      CountOutcome {
        count: 7,
        approximate: Some(true),
      },
    ),
  ]));
  *pool.counting.lock() = true;
  let result = counter
    .count(notes(&alice), Some(vec![IN.into()]), &signal)
    .await
    .unwrap();
  assert_eq!(pool.requested.lock().last().unwrap().0, vec![IN]);
  assert_eq!(
    result,
    CountResult {
      relays: vec![IN.into()],
      count: 7,
      approximate: true
    }
  );
  pool.counts.lock().clear();
  assert!(counter.count(notes(&bob), None, &signal).await.is_err());
  let mut silent = create_count_options(&ctx);
  silent.pubkey = Subject::<Option<String>>::shared().into_cloneable_boxed();
  assert_eq!(
    silent.count(notes(&alice), None, &signal).await,
    Err(KehtoError::Timeout)
  );
  signal.cancel();
  assert_eq!(
    counter.count(notes(&alice), None, &signal).await,
    Err(KehtoError::Revoked)
  );
  ctx.timeout = Duration::ZERO;
  assert!(
    create_count_options(&ctx)
      .count(notes(&alice), None, &signal)
      .await
      .is_err()
  );
}

#[tokio::test(start_paused = true)]
async fn kehto_routes_reads_writes_and_enforces_selection_and_hint_policy() {
  let (mut ctx, _, alice, bob) = fixture();
  let defaults = vec![FALLBACK.to_owned()];
  let store = &ctx.event_store;
  let selection = KehtoRelaySelection::default();
  assert_eq!(
    select_relay_tier(store, &[], Some(&alice), &defaults, &selection),
    vec![ALICE]
  );
  assert_eq!(
    select_relay_tier(store, &notes(&bob), Some(&alice), &defaults, &selection),
    vec![OUT]
  );
  assert_eq!(select_write_relays(store, None, &defaults), defaults);
  assert_eq!(
    select_read_relays(
      store,
      &[Filter::default()],
      Some(&alice),
      &defaults,
      &selection
    ),
    vec![ALICE, FALLBACK]
  );
  let mut unhealthy = selection;
  unhealthy.unhealthy.insert(OUT.to_owned());
  assert_eq!(
    select_read_relays(store, &notes(&bob), None, &defaults, &unhealthy),
    defaults
  );
  let filters = notes(&bob);
  let opts = OutboxQueryOptions {
    relays: defaults.clone(),
    ..Default::default()
  };
  let plan = plan_outbox_read(&ctx, &filters, &opts).await.unwrap();
  assert_eq!(plan.relays, vec![OUT]);
  assert_eq!(plan.source, PlanSource::Nip65);
  ctx.allow_relay_hints = true;
  let router = create_outbox_router(&ctx);
  assert_eq!(
    router.plan_read(&filters, &opts).await.unwrap().relays,
    vec![OUT, FALLBACK]
  );
  assert_eq!(
    router
      .resolve_relays(&[], Direction::Read)
      .await
      .unwrap()
      .relays,
    vec![ALICE]
  );
  assert_eq!(
    router
      .resolve_relays(&[], Direction::Write)
      .await
      .unwrap()
      .relays,
    vec![ALICE]
  );
  assert_eq!(
    router
      .resolve_relays(std::slice::from_ref(&bob), Direction::Write)
      .await
      .unwrap()
      .relays,
    vec![IN]
  );
  let unknown = vec![signer(3).public_key()];
  let missing = plan_outbox_relays(&ctx, &unknown, Direction::Write)
    .await
    .unwrap();
  assert_eq!(missing.source, PlanSource::Fallback);
  assert_eq!(missing.missing_authors, unknown);
  assert!(missing.relays.is_empty());
  let no_inbox = OutboxPublishOptions {
    to_outbox: Some(false),
    to_inboxes: unknown,
    relays: defaults.clone(),
    ..Default::default()
  };
  assert_eq!(
    router.plan_publish(&no_inbox).await,
    Err(KehtoError::NoRelays)
  );
  let hint_only = OutboxPublishOptions {
    to_outbox: Some(false),
    relays: defaults.clone(),
    ..Default::default()
  };
  let plan = router.plan_publish(&hint_only).await.unwrap();
  assert!(plan.required_relays.is_empty());
  assert_eq!(plan.relays, defaults);
}

#[tokio::test]
async fn kehto_publish_binds_window_and_author_and_requires_an_approved_relay() {
  let (mut ctx, pool, alice, bob) = fixture();
  let mut signers = BehaviorSubject::<Option<Arc<dyn Signer>>>::shared(Some(signer(1)));
  ctx = ctx.with_signer_stream(signers.clone().into_cloneable_boxed());
  ctx.allow_relay_hints = true;
  let prompts = Arc::new(Mutex::new(Vec::new()));
  let seen = prompts.clone();
  ctx = ctx.with_approval(move |request| {
    seen.lock().push(request);
    async { true }
  });
  let router = create_kehto_outbox_service(&ctx);
  let options = OutboxPublishOptions {
    window_id: Some("napplet".into()),
    to_inboxes: vec![bob.clone()],
    relays: vec![FALLBACK.into()],
    ..Default::default()
  };
  let plan = router.plan_publish(&options).await.unwrap();
  assert_eq!(plan.author, alice);
  assert_eq!(plan.relays, vec![ALICE, IN, FALLBACK]);
  assert_eq!(plan.required_relays, vec![ALICE, IN]);
  let message = draft(1, &[], "post");
  let signal = ApprovalSignal::new();
  let result = router
    .publish_with_plan(message.clone(), &plan, &signal)
    .await
    .unwrap();
  assert!(result.ok);
  assert!(ctx.event_store.has_event(&result.event_id));
  assert_eq!(prompts.lock()[0].window_id.as_deref(), Some("napplet"));
  assert_eq!(pool.published.lock()[0].0, plan.relays);
  pool.reject.lock().extend([ALICE.to_owned(), IN.to_owned()]);
  let partial = router.publish(message.clone(), &options).await.unwrap();
  assert!(!partial.ok);
  assert_eq!(partial.error.as_deref(), Some("rejected"));
  pool.reject.lock().insert(FALLBACK.into());
  let rejected = router.publish(message.clone(), &options).await.unwrap();
  assert!(!rejected.ok);
  assert_eq!(rejected.error.as_deref(), Some("mock"));
  let cancel = signal.clone();
  let revoked = ctx.clone().with_approval(move |_| {
    cancel.cancel();
    async { true }
  });
  assert_eq!(
    create_outbox_router(&revoked)
      .publish_with_plan(message.clone(), &plan, &signal)
      .await,
    Err(KehtoError::Revoked)
  );
  let _ = signers.on_next(Some(signer(2)));
  assert_eq!(
    router
      .publish_with_plan(message.clone(), &plan, &ApprovalSignal::new())
      .await,
    Err(KehtoError::IdentityChanged)
  );
  let denied = create_outbox_router(&ctx.with_approval(|_| async { false }));
  assert_eq!(
    denied.publish(message, &options).await,
    Err(KehtoError::Denied)
  );
  assert_eq!(pool.published.lock().len(), 3);
}

#[tokio::test(start_paused = true)]
async fn kehto_queries_and_fixed_subscriptions_stay_within_the_plan() {
  let (ctx, pool, _, bob) = fixture();
  let event = sample("note", &bob, draft(1, &[], "stored"));
  ctx.event_store.add(event.clone());
  let router = create_outbox_router(&ctx);
  let options = OutboxQueryOptions::default();
  let plan = OutboxRelayPlan {
    relays: vec![FALLBACK.into()],
    source: PlanSource::Policy,
    missing_authors: vec![],
  };
  let filters = notes(&bob);
  assert_eq!(router.get_event("note", None).await.unwrap().event, event);
  assert_eq!(
    router
      .get_event("unknown", Some(Duration::from_millis(1)))
      .await,
    Err(KehtoError::NotFound)
  );
  let signal = ApprovalSignal::new();
  assert_eq!(
    router
      .query_with_plan(filters.clone(), &options, &plan, &signal)
      .await
      .unwrap()[0]
      .event,
    event
  );
  assert_eq!(pool.requested.lock()[0].0, vec![FALLBACK]);
  assert_eq!(
    router.query(filters.clone(), &options).await.unwrap()[0].event,
    event
  );
  assert_eq!(pool.requested.lock()[1].0, vec![OUT]);
  let mut live = rx::try_bounded(
    router.subscribe_with_plan(filters.clone(), &plan),
    ctx.capacity,
  );
  assert_eq!(live.next().await.unwrap().unwrap().event, event);
  assert_eq!(pool.requested.lock()[2].0, vec![FALLBACK]);
  signal.cancel();
  assert_eq!(
    router
      .query_with_plan(filters, &options, &plan, &signal)
      .await,
    Err(KehtoError::Revoked)
  );
  assert_eq!(pool.requested.lock().len(), 3);
}

#[tokio::test]
async fn kehto_live_reads_reroute_without_replaying_known_events() {
  let (mut ctx, pool, _, bob) = fixture();
  let mut limit = BehaviorSubject::shared(1_usize);
  ctx.relay_selection.max_relays_per_user = limit.clone().into_cloneable_boxed();
  let old = sample("old", &bob, draft(1, &[], "stored"));
  ctx.event_store.add(old.clone());
  let stream = create_outbox_router(&ctx).subscribe(notes(&bob), &OutboxQueryOptions::default());
  let mut stream = rx::try_bounded(stream, ctx.capacity);
  assert_eq!(stream.next().await.unwrap().unwrap().event, old);
  assert_eq!(pool.requested.lock()[0].0, vec![OUT]);
  let mut next = sample(
    "changed",
    &bob,
    draft(10002, &[&["r", IN], &["r", OUT]], ""),
  );
  next.created_at += 1;
  ctx.event_store.add(next);
  wait_until(|| pool.requested.lock().len() >= 2).await;
  assert_eq!(pool.requested.lock()[1].0, vec![IN]);
  let _ = limit.on_next(3);
  wait_until(|| pool.requested.lock().len() >= 3).await;
  assert_eq!(pool.requested.lock()[2].0, vec![IN, OUT]);
  let new = sample("new", &bob, draft(1, &[], "live"));
  ctx.event_store.add(new.clone());
  assert_eq!(stream.next().await.unwrap().unwrap().event, new);
  drop(stream);
  tokio::task::yield_now().await;
  let _ = limit.on_next(1);
  tokio::task::yield_now().await;
  assert_eq!(pool.requested.lock().len(), 3);
}

fn granted() -> ApprovedActionPlan {
  ApprovedActionPlan {
    window_id: Some("w".into()),
    relays: Some(vec![FALLBACK.into()]),
    ..Default::default()
  }
}

#[tokio::test]
async fn kehto_common_reads_only_approved_relays_and_normalizes_profiles() {
  use CommonRelayOperation::*;
  let (ctx, pool, alice, bob) = fixture();
  let common = create_common_context(&ctx);
  let profile = create_profile_service(&common);
  let plan = granted();
  assert_eq!(common.plan_relays(Profile(&bob)).await.unwrap(), [OUT]);
  assert_eq!(common.plan_relays(Follows).await.unwrap(), [ALICE]);
  assert_eq!(common.plan_relays(Unfollow).await.unwrap(), [ALICE]);
  assert!(profile.get_profile("invalid", &plan).await.is_err());
  assert_eq!(
    profile.get_profile(&bob, &plan).await.unwrap().profile,
    None
  );
  assert_eq!(pool.requested.lock()[0].0, [FALLBACK]);
  assert_eq!(
    pool.requested.lock()[0].1[0].authors,
    Some(vec![bob.clone()])
  );
  let event = sample(
    "profile",
    &bob,
    draft(
      0,
      &[],
      r#"{"name":"bob","display_name":"Bob","about":"yo","website":"example.org"}"#,
    ),
  );
  ctx.event_store.add_from(event.clone(), OUT);
  let npub = helpers::npub_encode(&bob).unwrap();
  assert_eq!(to_pubkey(&npub).unwrap(), bob);
  let result = profile
    .get_profile(&npub, &Default::default())
    .await
    .unwrap();
  assert_eq!(result.pubkey, bob);
  let expected = to_nap_profile(&event);
  assert_eq!(expected.name.as_deref(), Some("bob"));
  assert_eq!(expected.display_name.as_deref(), Some("Bob"));
  assert_eq!(expected.website.as_deref(), Some("https://example.org"));
  assert_eq!(result.profile, Some(expected));
  assert_eq!(result.result.unwrap().event, event);
  assert_eq!(
    common.load_event("profile", &plan).await.unwrap().pubkey,
    bob
  );
  assert_eq!(
    common.load_event("missing", &plan).await,
    Err(KehtoError::NotFound)
  );
  assert_eq!(
    pool.requested.lock()[1].1[0].ids,
    Some(vec!["missing".into()])
  );
  assert_eq!(common.write_relays(&alice).await.unwrap(), [ALICE]);
  common.dispose();
  assert_eq!(common.plan_relays(Follow).await.unwrap(), [ALICE]);
  let mut no_signer = ctx.clone();
  no_signer.account = configured(None);
  let anonymous = create_common_context(&no_signer);
  assert_eq!(
    anonymous.plan_relays(Follow).await,
    Err(KehtoError::NoSigner)
  );
  assert_eq!(anonymous.plan_relays(Profile(&bob)).await.unwrap(), [OUT]);
}

#[tokio::test]
async fn kehto_contacts_are_atomic_serial_and_advance_the_list_timestamp() {
  let (ctx, pool, alice, bob) = fixture();
  let service = create_kehto_common_service(&ctx);
  let contacts = create_contacts_service(&service);
  let plan = granted();
  assert!(
    contacts
      .follow(&[bob.clone(), "broken".into()], &plan)
      .await
      .is_err()
  );
  assert_eq!(contacts.follow(&[], &plan).await.unwrap(), None);
  assert!(pool.published.lock().is_empty());
  let batch = vec![
    bob.clone(),
    bob.clone(),
    helpers::npub_encode(&bob).unwrap(),
  ];
  let next = vec![alice.clone()];
  let (a, b) = tokio::join!(contacts.follow(&batch, &plan), service.follow(&next, &plan));
  let a = a.unwrap().unwrap();
  let b = b.unwrap().unwrap();
  assert_eq!(a.tags, [vec!["p".to_owned(), bob.clone()]]);
  assert!(b.created_at > a.created_at);
  assert_eq!(b.tags.len(), 2);
  assert_eq!(
    contacts.follows(&plan).await.unwrap(),
    [bob.clone(), alice.clone()]
  );
  assert_eq!(pool.requested.lock().len(), 1);
  assert_eq!(pool.published.lock()[0].0, [FALLBACK]);
  assert!(
    contacts
      .unfollow(&batch, &Default::default())
      .await
      .unwrap()
      .is_some()
  );
  assert_eq!(contacts.follows(&plan).await.unwrap(), [alice]);
  assert_eq!(pool.published.lock().last().unwrap().0, [ALICE]);
}

#[tokio::test]
async fn kehto_reactions_include_author_inboxes_emoji_and_address_tags() {
  use CommonRelayOperation::React;
  let (mut ctx, pool, alice, bob) = fixture();
  ctx.fallback_relays = configured(vec![FALLBACK.into()]);
  let service = create_common_options(&ctx);
  let reactions = create_reaction_service(&service);
  let event = sample("article", &bob, draft(30023, &[&["d", "intro"]], "article"));
  ctx.event_store.add(event.clone());
  assert_eq!(
    service.plan_relays(React(&event.id)).await.unwrap(),
    [ALICE, IN]
  );
  assert_eq!(
    service.plan_relays(React("unknown")).await.unwrap(),
    [ALICE, FALLBACK]
  );
  let emoji = "https://example.com/wave.png";
  let reaction = reactions
    .react(&event.id, ":wave:", Some(emoji), &Default::default())
    .await
    .unwrap();
  assert_eq!(reaction.kind, 7);
  assert_eq!(reaction.content, ":wave:");
  assert_eq!(
    tag(&reaction, "a"),
    Some(format!("30023:{bob}:intro").as_str())
  );
  assert_eq!(tag(&reaction, "k"), Some("30023"));
  assert!(
    reaction
      .tags
      .contains(&vec!["emoji".into(), "wave".into(), emoji.into()])
  );
  assert_eq!(pool.published.lock()[0].0, [ALICE, IN]);
  ctx
    .event_store
    .add(sample("note", &alice, draft(1, &[], "")));
  assert_eq!(
    reactions
      .react("note", "+", None, &granted())
      .await
      .unwrap()
      .content,
    "+"
  );
  assert_eq!(pool.published.lock()[1].0, [FALLBACK]);
  let mut fallback = ctx;
  fallback.timeout = Duration::from_millis(1);
  assert_eq!(
    create_common_options(&fallback)
      .write_relays("unknown")
      .await
      .unwrap(),
    [FALLBACK]
  );
}

#[tokio::test]
async fn kehto_reports_resolve_authors_and_bind_approval_windows_to_each_request() {
  use CommonRelayOperation::Report;
  let (mut ctx, pool, _, bob) = fixture();
  ctx.fallback_relays = configured(vec![FALLBACK.into()]);
  let requests = Arc::new(Mutex::new(Vec::new()));
  let captured = requests.clone();
  ctx = ctx.with_approval(move |request| {
    captured.lock().push(request);
    async { true }
  });
  let common = create_common_options(&ctx);
  let reports = create_report_service(&common);
  let id = "a".repeat(64);
  let target = ReportTarget::Event {
    id: id.clone(),
    pubkey: None,
  };
  let user = ReportTarget::Pubkey {
    pubkey: bob.clone(),
  };
  assert_eq!(
    common.plan_relays(Report(&target)).await.unwrap(),
    [ALICE, FALLBACK]
  );
  assert_eq!(common.plan_relays(Report(&user)).await.unwrap(), [ALICE]);
  ctx
    .event_store
    .add(sample(&id, &bob, draft(1, &[], "spam")));
  assert_eq!(common.plan_relays(Report(&target)).await.unwrap(), [ALICE]);
  let one = ApprovedActionPlan {
    window_id: Some("one".into()),
    ..Default::default()
  };
  let two = ApprovedActionPlan {
    window_id: Some("two".into()),
    ..granted()
  };
  let (first, second) = tokio::join!(
    reports.report(&user, "spam", "first", &one),
    reports.report(&target, "other", "second", &two)
  );
  let first = first.unwrap();
  let second = second.unwrap();
  assert_eq!(first.content, "first");
  assert_eq!(first.tags[0], ["p", &bob, "spam"]);
  assert_eq!(second.content, "second");
  assert_eq!(second.tags[0], ["p", &bob]);
  assert_eq!(second.tags[1], ["e", &id, "other"]);
  assert_eq!(
    requests
      .lock()
      .iter()
      .map(|r| r.window_id.clone().unwrap())
      .collect::<HashSet<_>>(),
    HashSet::from(["one".into(), "two".into()])
  );
  let explicit = ReportTarget::Event {
    id: "b".repeat(64),
    pubkey: Some(bob),
  };
  assert!(reports.report(&explicit, "other", "", &two).await.is_ok());
  assert!(reports.report(&user, "bogus", "", &two).await.is_err());
  let bad = ReportTarget::Event {
    id: "bad".into(),
    pubkey: None,
  };
  assert!(reports.report(&bad, "spam", "", &two).await.is_err());
  assert_eq!(pool.published.lock().len(), 3);
}

#[tokio::test]
async fn kehto_approval_denial_timeout_and_revocation_release_contact_queue() {
  let (mut ctx, pool, _, bob) = fixture();
  ctx.approve = None;
  let batch = vec![bob];
  let plan = granted();
  assert_eq!(
    create_common_options(&ctx).follow(&batch, &plan).await,
    Err(KehtoError::NoApproval)
  );
  assert_eq!(
    create_common_options(&ctx.clone().with_approval(|_| async { false }))
      .follow(&batch, &plan)
      .await,
    Err(KehtoError::Denied)
  );
  let count = Arc::new(AtomicUsize::new(0));
  let timed = ctx.with_approval(move |_| {
    let calls = count.fetch_add(1, Ordering::SeqCst);
    async move {
      if calls == 0 {
        std::future::pending::<()>().await;
      }
      true
    }
  });
  let mut context = timed;
  context.action_timeout = Duration::from_millis(40);
  let common = create_common_options(&context);
  assert_eq!(common.follow(&batch, &plan).await, Err(KehtoError::Timeout));
  assert!(pool.published.lock().is_empty());
  assert!(common.follow(&batch, &plan).await.is_ok());
  plan.signal.cancel();
  assert_eq!(common.follow(&batch, &plan).await, Err(KehtoError::Revoked));
  assert_eq!(pool.published.lock().len(), 1);
}

fn by_name(name: &str) -> ListRef {
  ListRef {
    r#type: Some(name.into()),
    ..Default::default()
  }
}

fn item(name: &str, value: &str) -> ListItem {
  ListItem {
    item_type: name.into(),
    value: value.into(),
    ..Default::default()
  }
}

#[tokio::test]
async fn kehto_lists_validate_all_items_before_loading_and_limit_custom_support() {
  let (ctx, pool, alice, _) = fixture();
  let api = create_kehto_lists_service(&ctx);
  assert_eq!(KEHTO_LISTS.len(), 19);
  assert_eq!(api.supported().len(), 19);
  let custom = api.clone().with_lists(vec![KehtoListDefinition::new(
    30001,
    "custom",
    &[("word", "word")],
    true,
    false,
  )]);
  let supported = custom.supported();
  assert_eq!(supported[0].kind, 30001);
  assert_eq!(supported[0].supported_item_types, ["word"]);
  assert_eq!(
    custom
      .plan_mutation(&by_name("bookmarks"), &[])
      .await
      .unwrap_err()
      .supported,
    supported
  );
  let addressable = ListRef {
    identifier: Some("intro".into()),
    ..by_name("custom")
  };
  let plan = custom
    .plan_mutation(&addressable, &[item("word", " news ")])
    .await
    .unwrap();
  assert_eq!(plan.resource, format!("30001:{alice}:intro"));
  assert_eq!(plan.relays, [ALICE]);
  for (list, mut bad, error) in [
    ("unknown", item("event", ""), "unsupported-list"),
    ("follow-sets", item("pubkey", &alice), "missing-identifier"),
    ("bookmarks", item("pubkey", &alice), "unsupported-item"),
    ("follow-list", item("pubkey", "bad"), "invalid-item"),
    ("bookmarks", item("event", "bad"), "invalid-item"),
    ("bookmarks", item("address", "kind:bad:"), "invalid-item"),
    ("bookmarks", item("address", "1:bad:"), "invalid-item"),
    (
      "bookmarks",
      item("address", &format!("1:{alice}")),
      "invalid-item",
    ),
    ("bookmarks", item("url", "   "), "invalid-item"),
    (
      "search-relays",
      item("relay", "http://example.org"),
      "invalid-item",
    ),
    (
      "search-relays",
      item("relay", "wss://bad.example.com:90000"),
      "invalid-item",
    ),
    (
      "follow-list",
      item("pubkey", &alice),
      "private-items-unsupported",
    ),
  ] {
    if error == "private-items-unsupported" {
      bad.visibility = ListVisibility::Private;
    }
    assert_eq!(
      api
        .plan_mutation(&by_name(list), &[bad])
        .await
        .unwrap_err()
        .error,
      error
    );
  }
  let invalid = ListRef {
    identifier: Some("bad".into()),
    ..by_name("bookmarks")
  };
  assert_eq!(
    api.plan_mutation(&invalid, &[]).await.unwrap_err().error,
    "invalid-list-ref"
  );
  assert!(pool.requested.lock().is_empty());
  assert!(pool.published.lock().is_empty());
  let mut no_signer = ctx.clone();
  no_signer.account = configured(None);
  let options = create_lists_options(&no_signer);
  assert_eq!(
    options
      .plan_mutation(&by_name("bookmarks"), &[])
      .await
      .unwrap_err()
      .error,
    "no-signer"
  );
  let mut no_relays = ctx.with_signer(signer(3));
  let options = create_lists_options(&no_relays);
  assert_eq!(
    options
      .plan_mutation(&by_name("bookmarks"), &[])
      .await
      .unwrap_err()
      .error,
    "failed"
  );
  no_relays.fallback_relays = configured(vec![FALLBACK.into()]);
  no_relays.timeout = Duration::from_millis(5);
  let api = create_lists_options(&no_relays);
  assert_eq!(
    api
      .plan_mutation(&by_name("bookmarks"), &[])
      .await
      .unwrap()
      .relays,
    [FALLBACK]
  );
  let added = api
    .add(
      &by_name("bookmarks"),
      &[item("url", "https://example.com")],
      &Default::default(),
      &Default::default(),
    )
    .await
    .unwrap();
  assert_eq!(added.added, Some(1));
  assert_eq!(pool.published.lock()[0].0, [FALLBACK]);
  api.dispose();
}

#[tokio::test]
async fn kehto_lists_plan_exact_resources_and_preserve_unrelated_tags() {
  let (ctx, pool, alice, bob) = fixture();
  let api = create_lists_options(&ctx);
  let plan = granted();
  let list = by_name("bookmarks");
  let address = format!("30023:{bob}:article");
  let items = [
    item("event", &"A".repeat(64)),
    item("hashtag", " #NoStr "),
    item("address", &address),
  ];
  assert_eq!(
    api.plan_mutation(&list, &items).await.unwrap(),
    ListsMutationPlan {
      relays: vec![ALICE.into()],
      resource: format!("10003:{alice}:")
    }
  );
  let removed = api
    .remove(&list, &items, &Default::default(), &plan)
    .await
    .unwrap();
  assert_eq!(removed.removed, Some(0));
  assert_eq!(removed.skipped, 3);
  assert_eq!(
    api
      .add(
        &list,
        &items,
        &ListOptions {
          create: Some(false),
          ..Default::default()
        },
        &plan
      )
      .await
      .unwrap_err()
      .error,
    "not-found"
  );
  let options = ListOptions {
    title: Some("Saved".into()),
    description: Some("Read later".into()),
    image: Some("https://img.example.com".into()),
    ..Default::default()
  };
  let added = api.add(&list, &items, &options, &plan).await.unwrap();
  let event = added.event.unwrap();
  assert_eq!(added.event_id, Some(event.id.clone()));
  assert_eq!(added.added, Some(3));
  assert_eq!(tag(&event, "e"), Some("a".repeat(64).as_str()));
  assert_eq!(tag(&event, "t"), Some("nostr"));
  assert_eq!(tag(&event, "a"), Some(address.as_str()));
  assert_eq!(pool.requested.lock()[0].0, [FALLBACK]);
  assert_eq!(pool.published.lock()[0].0, [FALLBACK]);
  let duplicate = api
    .add(&list, &items, &Default::default(), &plan)
    .await
    .unwrap();
  assert!(duplicate.event.is_none());
  assert_eq!(duplicate.skipped, 3);
  let by_kind = ListRef {
    kind: Some(10003),
    ..Default::default()
  };
  let removed = api
    .remove(
      &by_kind,
      &items[..1],
      &Default::default(),
      &Default::default(),
    )
    .await
    .unwrap();
  let updated = removed.event.unwrap();
  assert_eq!(removed.removed, Some(1));
  assert_eq!(tag(&updated, "title"), Some("Saved"));
  assert_eq!(tag(&updated, "description"), Some("Read later"));
  assert_eq!(tag(&updated, "t"), Some("nostr"));
  assert_eq!(tag(&updated, "e"), None);
  assert!(updated.created_at > event.created_at);
  assert_eq!(pool.published.lock().len(), 2);
  assert_eq!(pool.published.lock()[1].0, [ALICE]);
  let set = ListRef {
    identifier: Some("friends".into()),
    ..by_name("follow-sets")
  };
  let result = api
    .add(
      &set,
      &[item("pubkey", &helpers::npub_encode(&bob).unwrap())],
      &Default::default(),
      &plan,
    )
    .await
    .unwrap()
    .event
    .unwrap();
  assert_eq!(tag(&result, "d"), Some("friends"));
  assert_eq!(tag(&result, "p"), Some(bob.as_str()));
  assert_eq!(
    pool.requested.lock().last().unwrap().1[0].tags["#d"],
    ["friends"]
  );
  let relays = api
    .add(
      &by_name("search-relays"),
      &[item("relay", "wss://relay.example.com")],
      &Default::default(),
      &plan,
    )
    .await
    .unwrap();
  assert_eq!(
    tag(&relays.event.unwrap(), "relay"),
    Some("wss://relay.example.com/")
  );
}

#[tokio::test]
async fn kehto_private_list_changes_encrypt_only_hidden_items_and_count_duplicates_once() {
  let (ctx, pool, alice, _) = fixture();
  let lists = create_lists_options(&ctx);
  let list = by_name("bookmarks");
  let plan = granted();
  let id = "b".repeat(64);
  let private = ListItem {
    visibility: ListVisibility::Private,
    ..item("event", &id)
  };
  let public = item("hashtag", "news");
  let bookmarks = [private.clone(), private.clone(), public];
  let added = lists
    .add(&list, &bookmarks, &Default::default(), &plan)
    .await
    .unwrap();
  assert_eq!(added.added, Some(2));
  assert_eq!(added.skipped, 1);
  let event = added.event.unwrap();
  assert_eq!(tag(&event, "e"), None);
  assert!(!event.content.contains(&id));
  assert_eq!(tag(&event, "t"), Some("news"));
  let mut cached = helpers::CachedEvent::new(event);
  assert_eq!(
    helpers::unlock_hidden_tags(&mut cached, signer(1).as_ref())
      .await
      .unwrap(),
    &[vec!["e".to_string(), id]]
  );
  let removed = lists
    .remove(&list, &bookmarks[..2], &Default::default(), &plan)
    .await
    .unwrap();
  assert_eq!(removed.removed, Some(1));
  assert_eq!(removed.skipped, 1);
  let mut cached = helpers::CachedEvent::new(removed.event.unwrap());
  assert!(
    helpers::unlock_hidden_tags(&mut cached, signer(1).as_ref())
      .await
      .unwrap()
      .is_empty()
  );
  let broken = sample("bad", &alice, draft(10001, &[], "broken"));
  ctx.event_store.add(broken);
  assert!(
    lists
      .add(
        &by_name("pinned-notes"),
        std::slice::from_ref(&private),
        &Default::default(),
        &plan
      )
      .await
      .is_err()
  );
  let custom = lists.with_lists(vec![KehtoListDefinition::new(
    19999,
    "custom",
    &[("event", "e")],
    false,
    true,
  )]);
  assert!(
    custom
      .add(&by_name("custom"), &[private], &Default::default(), &plan)
      .await
      .is_err()
  );
  assert_eq!(pool.published.lock().len(), 2);
}

#[tokio::test]
async fn kehto_list_revocation_during_prompt_prevents_signing_and_publication() {
  let (ctx, pool, _, _) = fixture();
  let plan = granted();
  let signal = plan.signal.clone();
  let ctx = ctx.with_approval(move |_| {
    signal.cancel();
    async { true }
  });
  let service = create_lists_options(&ctx);
  let result = service
    .add(
      &by_name("bookmarks"),
      &[item("hashtag", "nostr")],
      &Default::default(),
      &plan,
    )
    .await
    .unwrap_err();
  assert_eq!(result.reason, "policy denied");
  assert!(pool.published.lock().is_empty());
}
mod relay_integration {
  use super::*;
  use crate::relay::{
    ClientMessage, GroupReqMessage, ParentSignal, PoolConfig, Relay, RelayCapabilities, RelayEvent,
    RelayFactory, RelayFailure, RelayIdentity, RelayLiveness, RelayMessage as Wire, RelayPool,
    RelayReqMessage, ReqAdmissionError, ReqMode, TypedRelaySocket,
  };
  use crate::streams::{BoxStream, Driver, SendError};

  #[derive(Clone, Debug)]
  struct Parent;
  impl ParentSignal for Parent {}

  #[derive(Clone)]
  struct Local {
    note: Event,
    messages: tokio::sync::broadcast::Sender<Wire>,
    stop: CancellationToken,
  }

  impl TypedRelaySocket for Local {
    type ParentEvent = Parent;

    fn relay_events(&self) -> BoxStream<RelayEvent<Parent>> {
      Box::pin(
        tokio_stream::wrappers::BroadcastStream::new(self.messages.subscribe())
          .map(|wire| RelayEvent::Message(wire.unwrap())),
      )
    }
    fn relay_url(&self) -> &str {
      ALICE
    }

    fn send_req(
      &self,
      id: String,
      _: Vec<Filter>,
      _: ReqMode,
    ) -> BoxFuture<'static, Result<(), ReqAdmissionError>> {
      let socket = self.clone();
      Box::pin(async move {
        socket
          .messages
          .send(Wire::Event {
            id: id.clone(),
            event: socket.note,
          })
          .unwrap();
        socket.messages.send(Wire::Eose { id }).unwrap();
        Ok(())
      })
    }
    fn close_req(&self, _: String) -> Result<(), SendError> {
      Ok(())
    }
    fn send_event(&self, event: Event) -> BoxFuture<'static, Result<(), SendError>> {
      let messages = self.messages.clone();
      Box::pin(async move {
        messages
          .send(Wire::Ok {
            event_id: event.id,
            accepted: true,
            message: "ok".into(),
          })
          .unwrap();
        Ok(())
      })
    }
    fn try_send_message(&self, message: ClientMessage) -> Result<(), SendError> {
      if let ClientMessage::Count { id, filters } = message {
        let reply = if filters
          .first()
          .is_some_and(|filter| filter.kinds == Some(vec![404]))
        {
          Wire::Closed {
            id,
            message: "denied".into(),
          }
        } else {
          Wire::Count {
            id,
            response: serde_json::json!({"count":7,"approximate":true}),
          }
        };
        self.messages.send(reply).unwrap();
      }
      Ok(())
    }
    fn capabilities(&self) -> RelayCapabilities {
      RelayCapabilities::WIRE
    }
    fn shutdown(&self) {
      self.stop.cancel();
    }
  }

  struct LocalFactory(Event);
  impl RelayFactory for LocalFactory {
    type Socket = Local;
    type Error = std::convert::Infallible;
    fn create(
      &self,
      _: &RelayIdentity,
      _: &PoolConfig,
    ) -> Result<(Relay<Self::Socket>, Driver), Self::Error> {
      let stop = CancellationToken::new();
      let relay = Relay::new(Local {
        note: self.0.clone(),
        messages: tokio::sync::broadcast::channel(16).0,
        stop: stop.clone(),
      });
      Ok((
        relay,
        Box::pin(async move {
          stop.cancelled().await;
          Ok(())
        }),
      ))
    }
  }

  #[tokio::test]
  async fn kehto_real_relay_pool_routes_queries_counts_publications_and_failure_markers() {
    let note = signer(1)
      .sign_event(draft(1, &[], "through pool"))
      .await
      .unwrap();
    let (pool, driver) = RelayPool::new(LocalFactory(note.clone()), PoolConfig::default()).unwrap();
    let _task = tokio::spawn(driver);
    let tracker = RelayLiveness::new(Default::default()).unwrap();
    let pool = pool.with_liveness([tracker]);
    let c = KehtoContext::new(Arc::new(pool.clone()), EventStore::unverified());
    let routes = vec![ALICE.to_owned()];
    let filters = notes(&note.pubkey);
    assert!(c.selection().await.unwrap().unhealthy.is_empty());
    let events = query_through_store(&c, routes.clone(), filters.clone(), &Default::default())
      .await
      .unwrap();
    assert_eq!(events, std::slice::from_ref(&note));
    assert_eq!(c.event_store.get_seen_relays(&note.id), routes);
    let count = rx::try_bounded(c.pool.count(routes.clone(), filters.clone()), c.capacity)
      .next()
      .await
      .unwrap()
      .unwrap();
    assert_eq!(
      count[ALICE],
      CountOutcome {
        count: 7,
        approximate: Some(true)
      }
    );
    let unavailable = vec![Filter {
      kinds: Some(vec![404]),
      ..Default::default()
    }];
    let partial = rx::first_value_from(c.pool.count(routes.clone(), unavailable))
      .await
      .unwrap();
    assert!(partial.is_empty());
    let response = c.pool.publish(routes.clone(), note.clone()).await.unwrap();
    assert_eq!(
      response,
      [PublishResponse {
        from: ALICE.into(),
        ok: true,
        message: "ok".into()
      }]
    );
    let event = rx::try_bounded(c.pool.request(routes, filters), c.capacity)
      .next()
      .await
      .unwrap()
      .unwrap();
    assert_eq!(event, note);
    let from = RelayIdentity::try_new(ALICE).unwrap();
    let settled = RelayMessage::Settled { from: ALICE.into() };
    assert_eq!(
      RelayMessage::from(GroupReqMessage::Error {
        from,
        error: RelayFailure::new(KehtoError::Closed)
      }),
      settled
    );
    assert_eq!(
      RelayMessage::from(GroupReqMessage::Message(RelayReqMessage::Closed {
        from: ALICE.into(),
        id: "1".into(),
        reason: "".into()
      })),
      settled
    );
    assert!(pool.shutdown());
  }
}

const HELLO_HASH: &str = "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824";
type FetchLog = Arc<Mutex<Vec<String>>>;
fn mock_resource(ctx: &KehtoContext) -> (KehtoResourceService, FetchLog) {
  let mut service = create_kehto_resource_service(ctx);
  let log = FetchLog::default();
  let requests = log.clone();
  service.fetcher = Some(Arc::new(move |url, _| {
    requests.lock().push(url.clone());
    Box::pin(async move {
      let host = url::Url::parse(&url).unwrap();
      let host = host.host_str();
      let mut response = ResourceResponse::new(
        if host == Some("corrupt.example") {
          b"wrong"
        } else {
          b"hello"
        }
        .to_vec(),
        "",
      );
      if host == Some("redirect.example") {
        response.status = 302;
      }
      if host == Some("user.example") {
        response.status = 404;
      }
      Ok(response)
    })
  }));
  (service, log)
}

#[tokio::test]
async fn kehto_blossom_checks_hashes_caps_hints_and_attempts_unique_endpoints_in_order() {
  let (ctx, _, alice, _) = fixture();
  ctx.event_store.add(sample(
    "blossom",
    &alice,
    draft(10063, &[&["server", "https://user.example/"]], ""),
  ));
  let (mut resource, log) = mock_resource(&ctx);
  let pending = Subject::<Option<String>>::shared();
  resource.pubkey = pending.into_cloneable_boxed();
  let url = format!("blossom:sha256:{HELLO_HASH}.png?xs=corrupt.example&xs=request.example");
  let response = resource.fetch(&url, &Default::default()).await.unwrap();
  assert_eq!(response.bytes, b"hello");
  assert_eq!(response.mime_type, "application/octet-stream");
  assert_eq!(
    *log.lock(),
    [
      format!("https://corrupt.example/{HELLO_HASH}"),
      format!("https://request.example/{HELLO_HASH}")
    ]
  );
  log.lock().clear();
  resource.pubkey = configured(Some(alice));
  resource.fallback_servers = configured(vec![
    "https://user.example/".into(),
    "https://fallback.example/".into(),
  ]);
  resource.max_server_hints = 2;
  let url = format!(
    "blossom:{HELLO_HASH}?xs=corrupt.example&xs=corrupt.example&xs=redirect.example&xs=skip.example"
  );
  assert_eq!(
    resource
      .fetch(&url, &Default::default())
      .await
      .unwrap()
      .bytes,
    b"hello"
  );
  assert_eq!(
    *log.lock(),
    ["corrupt", "redirect", "user", "fallback"]
      .map(|host| format!("https://{host}.example/{HELLO_HASH}"))
  );
  resource.max_bytes = 4;
  assert_eq!(
    resource.fetch(&url, &Default::default()).await,
    Err(ResourceServiceError::TooLarge(5))
  );
  assert_eq!(
    resource.fetch("blossom:invalid", &Default::default()).await,
    Err(ResourceServiceError::InvalidRequest)
  );
}

#[tokio::test]
async fn kehto_resource_blocks_private_hosts_and_authorizes_each_network_request() {
  let (ctx, _, _, _) = fixture();
  let (mut resource, log) = mock_resource(&ctx);
  resource.pubkey = configured(None);
  for host in [
    "localhost",
    "app.localhost.",
    "router.local",
    "127.0.0.1",
    "0.0.0.0",
    "2130706433",
    "0177.0.0.1",
    "10.0.0.1",
    "192.168.1.1",
    "169.254.169.254",
    "172.16.0.1",
    "172.31.255.255",
    "100.64.0.1",
    "100.127.255.255",
    "[::1]",
    "[::ffff:127.0.0.1]",
    "[fd00::1]",
  ] {
    let url = format!("https://{host}/");
    assert_eq!(
      resource.fetch(&url, &Default::default()).await,
      Err(ResourceServiceError::BlockedByPolicy)
    );
    assert_eq!(
      resource
        .fetch(
          &format!("blossom:{HELLO_HASH}?xs={url}"),
          &Default::default()
        )
        .await,
      Err(ResourceServiceError::NotFound)
    );
  }
  assert!(log.lock().is_empty());
  for host in [
    "100.63.255.255",
    "100.128.0.1",
    "172.15.0.1",
    "172.32.0.1",
    "localhost.example",
  ] {
    assert_eq!(
      resource
        .fetch(&format!("https://{host}/"), &Default::default())
        .await
        .unwrap()
        .bytes,
      b"hello"
    );
  }
  resource.allow_host = Some(Arc::new(|url| {
    Box::pin(async move { url.host_str() == Some("127.0.0.1") })
  }));
  assert!(
    resource
      .fetch("https://127.0.0.1", &Default::default())
      .await
      .is_ok()
  );
  assert_eq!(
    resource
      .fetch("https://public.example", &Default::default())
      .await,
    Err(ResourceServiceError::BlockedByPolicy)
  );
  resource.allow_host = None;
  let permissions = FetchLog::default();
  let asked = permissions.clone();
  let init = ResourceFetchInit {
    authorize_network: Some(Arc::new(move |url| {
      let host = url.host_str().unwrap().to_owned();
      asked.lock().push(host.clone());
      Box::pin(async move {
        if host == "denied.example" {
          return Err(ResourceServiceError::Authorization);
        }
        let token = ApprovalSignal::new();
        if host == "revoked.example" {
          token.cancel();
        }
        Ok(token)
      })
    })),
    ..Default::default()
  };
  log.lock().clear();
  let blob = format!("blossom:{HELLO_HASH}?xs=http://denied.example&xs=denied.example");
  assert_eq!(
    resource.fetch(&blob, &init).await,
    Err(ResourceServiceError::Authorization)
  );
  assert_eq!(
    resource.fetch("https://revoked.example", &init).await,
    Err(ResourceServiceError::Authorization)
  );
  assert!(log.lock().is_empty());
  let url = format!("{blob}&xs=public.example");
  assert_eq!(resource.fetch(&url, &init).await.unwrap().bytes, b"hello");
  assert_eq!(
    *permissions.lock(),
    [
      "denied.example",
      "revoked.example",
      "denied.example",
      "public.example"
    ]
  );
  assert_eq!(log.lock().len(), 1);
  init.signal.cancel();
  assert_eq!(
    resource.fetch(&url, &init).await,
    Err(ResourceServiceError::Cancelled)
  );
  assert_eq!(
    resource
      .fetch("https://redirect.example", &Default::default())
      .await,
    Err(ResourceServiceError::NotFound)
  );
  assert_eq!(
    resource
      .fetch("data:,hello", &Default::default())
      .await
      .unwrap()
      .bytes,
    b"hello"
  );
}

#[tokio::test]
async fn kehto_custom_protocols_override_builtins_and_enforce_streaming_limits() {
  let (ctx, _, _, _) = fixture();
  let mut resource = create_resource_options(&ctx);
  let protocol: ResourceProtocol = Arc::new(|input, init| {
    Box::pin(async move {
      assert!(!init.signal.is_cancelled());
      let chunks = vec![
        Ok(input.as_bytes()[..2].to_vec()),
        Ok(input.as_bytes()[2..].to_vec()),
      ];
      Ok(ResourceResponse {
        status: 200,
        content_length: None,
        mime_type: "custom".into(),
        body: Box::pin(futures_util::stream::iter(chunks)),
      })
    })
  });
  resource.protocols.insert("https".into(), protocol.clone());
  resource.protocols.insert("custom".into(), protocol);
  let info = resource.resource_info();
  assert_eq!(info.max_bytes, 10 * 1024 * 1024);
  assert_eq!(
    info
      .schemes
      .iter()
      .map(|s| &s.scheme)
      .collect::<HashSet<_>>()
      .len(),
    5
  );
  assert_eq!(
    resource
      .fetch("custom:hello", &Default::default())
      .await
      .unwrap()
      .bytes,
    b"custom:hello"
  );
  assert_eq!(
    resource
      .fetch("https://example.com/", &Default::default())
      .await
      .unwrap()
      .mime_type,
    "custom"
  );
  resource.max_bytes = 4;
  assert_eq!(
    resource.fetch("custom:hello", &Default::default()).await,
    Err(ResourceServiceError::TooLarge(12))
  );
  assert_eq!(
    resource.fetch("unknown:test", &Default::default()).await,
    Err(ResourceServiceError::UnsupportedScheme)
  );
  assert_eq!(
    resource.fetch("bad", &Default::default()).await,
    Err(ResourceServiceError::InvalidRequest)
  );
  resource.protocols.clear();
  assert!(
    resource
      .fetch("https://example:password@host/", &Default::default())
      .await
      .is_err()
  );
  resource.allow_host = Some(Arc::new(|_| Box::pin(async { true })));
  assert!(
    resource
      .fetch("https://127.0.0.1:0/", &Default::default())
      .await
      .is_err()
  );
}

#[tokio::test]
async fn kehto_resource_data_and_nostr_references_return_bounded_typed_bytes() {
  let (mut ctx, _, alice, _) = fixture();
  ctx.timeout = Duration::from_millis(5);
  let mut resource = create_resource_options(&ctx);
  let init = ResourceFetchInit::default();
  assert_eq!(
    resource.fetch("data:,hello%20there", &init).await.unwrap(),
    ResourceData {
      bytes: b"hello there".to_vec(),
      mime_type: "text/plain;charset=US-ASCII".into()
    }
  );
  assert_eq!(
    resource
      .fetch("data:;charset=utf-8;base64,aGk", &init)
      .await
      .unwrap()
      .bytes,
    b"hi"
  );
  assert_eq!(
    resource
      .fetch("data:text/html;base64,aGk=", &init)
      .await
      .unwrap()
      .mime_type,
    "text/html"
  );
  assert!(resource.fetch("data:;base64,%%%", &init).await.is_err());
  assert!(resource.fetch("data:no-comma", &init).await.is_err());
  let metadata = sample(&"a".repeat(64), &alice, draft(0, &[], "{}"));
  let article = sample(
    &"b".repeat(64),
    &alice,
    draft(30023, &[&["d", "test"]], "hi"),
  );
  ctx.event_store.add(metadata.clone());
  ctx.event_store.add(article.clone());
  let pointers = [
    (helpers::npub_encode(&alice), &metadata),
    (
      helpers::nprofile_encode(&helpers::ProfilePointer::from(&alice)),
      &metadata,
    ),
    (helpers::note_encode(&article.id), &article),
    (
      helpers::nevent_encode(&helpers::EventPointer::from(article.id.as_str())),
      &article,
    ),
    (
      helpers::naddr_encode(&helpers::AddressPointer {
        kind: 30023,
        pubkey: alice,
        identifier: "test".into(),
        relays: vec![],
      }),
      &article,
    ),
  ];
  for (pointer, expected) in pointers {
    let data = resource
      .fetch(&format!("nostr:{}", pointer.unwrap()), &init)
      .await
      .unwrap();
    assert_eq!(data.mime_type, "application/json");
    assert_eq!(
      serde_json::from_slice::<Event>(&data.bytes).unwrap(),
      *expected
    );
  }
  let missing = helpers::note_encode(&"c".repeat(64)).unwrap();
  assert_eq!(
    resource.fetch(&format!("nostr:{missing}"), &init).await,
    Err(ResourceServiceError::NotFound)
  );
  assert_eq!(
    resource.fetch("nostr:invalid", &init).await,
    Err(ResourceServiceError::InvalidRequest)
  );
  resource.max_bytes = 0;
  assert_eq!(
    resource
      .fetch("data:text/plain;base64,Zm9vYmFy", &init)
      .await,
    Err(ResourceServiceError::TooLarge(1))
  );
  assert_eq!(
    resource.fetch("data:,a", &init).await,
    Err(ResourceServiceError::TooLarge(1))
  );
}

fn upload_data() -> UploadRequest {
  UploadRequest {
    data: Arc::from(&b"hello"[..]),
    mime_type: "text/plain".into(),
  }
}
fn upload_context() -> UploaderContext {
  UploaderContext {
    upload_id: "id".into(),
    window_id: "window".into(),
    ..Default::default()
  }
}

fn mock_upload(ctx: &KehtoContext) -> (KehtoUploadService, Arc<Mutex<Vec<BlossomRequest>>>) {
  let mut service = create_kehto_upload_service(ctx);
  let requests = Arc::new(Mutex::new(Vec::new()));
  let captured = requests.clone();
  service.transport = Arc::new(move |request| {
    captured.lock().push(request.clone());
    Box::pin(async move {
      let host = request.url.host_str().unwrap();
      let path = request.url.path();
      let status = if request.method == reqwest::Method::HEAD {
        match (host, path) {
          ("existing.test", _) => 200,
          ("auth.test", "/upload") => 401,
          ("blocked.test", "/upload") => 403,
          _ => 404,
        }
      } else {
        match (host, path) {
          ("reject.test", _) | ("retry.test", "/mirror") => 400,
          ("challenge.test", _) if !request.headers.contains_key("Authorization") => 401,
          _ => 200,
        }
      };
      let descriptor = BlobDescriptor {
        url: format!("https://{host}/{HELLO_HASH}"),
        sha256: HELLO_HASH.into(),
        size: if host == "wrong.test" { 0 } else { 5 },
        mime_type: None,
      };
      Ok(BlossomResponse {
        status,
        body: serde_json::to_vec(&descriptor).unwrap(),
      })
    })
  });
  (service, requests)
}

#[tokio::test]
async fn kehto_upload_prefers_user_servers_plans_only_the_primary_and_reports_mirrors() {
  let (ctx, _, alice, _) = fixture();
  ctx.event_store.add(sample(
    "servers",
    &alice,
    draft(
      10063,
      &[
        &["server", "https://one.test/"],
        &["server", "https://two.test/"],
        &["server", "https://retry.test/"],
      ],
      "",
    ),
  ));
  let (mut service, requests) = mock_upload(&ctx);
  service.fallback_servers = configured(vec!["https://fallback.test/".into()]);
  assert_eq!(service.upload_info()["rails"][0]["rail"], "blossom");
  let mut context = upload_context();
  let changes = Arc::new(Mutex::new(Vec::new()));
  let observed = changes.clone();
  context.on_status = Some(Arc::new(move |update| observed.lock().push(update.status)));
  let request = upload_data();
  let result = service.upload(&request, &context).await;
  assert_eq!(result.status, UploadStatus::Complete);
  assert_eq!(
    result.url.unwrap(),
    format!("https://one.test/{HELLO_HASH}")
  );
  assert_eq!(
    result.fallback_urls,
    ["two", "retry"].map(|host| format!("https://{host}.test/{HELLO_HASH}"))
  );
  assert_eq!(result.mime_type.as_deref(), Some("text/plain"));
  assert_eq!(result.size, Some(5));
  assert_eq!(
    *changes.lock(),
    [UploadStatus::Uploading, UploadStatus::Complete]
  );
  let endpoints: Vec<_> = requests
    .lock()
    .iter()
    .filter(|r| r.method == reqwest::Method::PUT)
    .map(|r| r.url.to_string())
    .collect();
  assert_eq!(
    endpoints,
    [
      "https://one.test/upload",
      "https://two.test/mirror",
      "https://retry.test/mirror",
      "https://retry.test/upload"
    ]
  );
  requests.lock().clear();
  let plan = service.plan_upload(request, context).await.unwrap();
  assert_eq!(plan.destination.as_str(), "https://one.test/upload");
  assert_eq!(plan.signing_pubkey, alice);
  let result = plan.execute(&ApprovalSignal::new()).await;
  assert!(result.ok);
  assert!(result.fallback_urls.is_empty());
  assert_eq!(requests.lock().len(), 2);
  assert!(requests.lock().iter().all(|r| r.url == plan.destination));
  let revoked = ApprovalSignal::new();
  revoked.cancel();
  assert_eq!(plan.execute(&revoked).await.status, UploadStatus::Cancelled);
  assert_eq!(requests.lock().len(), 2);
}

#[tokio::test]
async fn kehto_upload_tracks_reactive_defaults_checks_identity_and_rejects_bad_descriptors() {
  let (mut ctx, _, _, _) = fixture();
  ctx.timeout = Duration::from_millis(10);
  let mut owners = BehaviorSubject::<Option<Arc<dyn Signer>>>::shared(Some(signer(1)));
  ctx = ctx.with_signer_stream(owners.clone().into_cloneable_boxed());
  let mut servers = BehaviorSubject::shared(Vec::<String>::new());
  ctx.fallback_blossom_servers = servers.clone().into_cloneable_boxed();
  let (service, requests) = mock_upload(&ctx);
  let data = upload_data();
  let context = upload_context();
  assert_eq!(
    service.upload(&data, &context).await.error.as_deref(),
    Some("No Blossom servers configured")
  );
  let _ = servers.on_next(vec!["https://existing.test".into()]);
  assert_eq!(
    service.upload(&data, &context).await.url.unwrap(),
    format!("https://existing.test/{HELLO_HASH}")
  );
  assert_eq!(requests.lock()[1].url.path(), "/mirror");
  let _ = servers.on_next(vec!["https://new.test".into()]);
  assert_eq!(
    service.upload(&data, &context).await.url.unwrap(),
    format!("https://new.test/{HELLO_HASH}")
  );
  for (host, reason) in [
    ("wrong", "Blossom descriptor mismatch"),
    ("reject", "Blossom upload failed"),
    ("blocked", "Blossom preflight failed"),
  ] {
    let _ = servers.on_next(vec![format!("https://{host}.test")]);
    let plan = service
      .plan_upload(data.clone(), context.clone())
      .await
      .unwrap();
    assert_eq!(
      plan.execute(&ApprovalSignal::new()).await.error.as_deref(),
      Some(reason)
    );
  }
  assert_eq!(
    service.upload(&data, &context).await.error.as_deref(),
    Some("No Blossom server accepted the upload")
  );
  let plan = service
    .plan_upload(data.clone(), context.clone())
    .await
    .unwrap();
  let _ = owners.on_next(Some(signer(2)));
  assert_eq!(
    plan.execute(&ApprovalSignal::new()).await.error.as_deref(),
    Some("signing identity changed")
  );
  let _ = owners.on_next(None);
  assert!(matches!(
    service.plan_upload(data, context).await,
    Err(KehtoError::NoSigner)
  ));
}

#[tokio::test]
async fn kehto_upload_authorizes_only_when_challenged_and_reuses_blob_scope() {
  use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
  let (mut ctx, _, _, _) = fixture();
  let prompts = Arc::new(Mutex::new(Vec::new()));
  let seen = prompts.clone();
  ctx = ctx.with_approval(move |prompt| {
    seen.lock().push(prompt);
    async { true }
  });
  ctx.timeout = Duration::from_millis(10);
  let (mut service, requests) = mock_upload(&ctx);
  service.fallback_servers = configured(vec![
    "https://auth.test".into(),
    "https://challenge.test".into(),
  ]);
  let result = service.upload(&upload_data(), &upload_context()).await;
  assert!(result.ok);
  assert_eq!(result.fallback_urls.len(), 1);
  assert_eq!(prompts.lock().len(), 1);
  assert_eq!(prompts.lock()[0].window_id.as_deref(), Some("window"));
  let auth: Vec<_> = requests
    .lock()
    .iter()
    .filter_map(|r| r.headers.get("Authorization").cloned())
    .collect();
  assert_eq!(auth.len(), 2);
  assert_eq!(auth[0], auth[1]);
  let event: Event = serde_json::from_slice(
    &URL_SAFE_NO_PAD
      .decode(auth[0].strip_prefix("Nostr ").unwrap())
      .unwrap(),
  )
  .unwrap();
  assert!(verify_event(&event));
  assert_eq!(event.kind, 24242);
  assert_eq!(tag(&event, "x"), Some(HELLO_HASH));
  assert_eq!(tag(&event, "t"), Some("upload"));
}

#[tokio::test]
async fn kehto_upload_cancellation_is_scoped_and_releases_pending_ids_on_drop() {
  let (ctx, _, alice, _) = fixture();
  ctx.event_store.add(sample(
    "server",
    &alice,
    draft(10063, &[&["server", "https://one.test/"]], ""),
  ));
  let mut service = create_upload_options(&ctx);
  service.transport = Arc::new(|_| Box::pin(std::future::pending()));
  let data = upload_data();
  let context = upload_context();
  let plan = service
    .plan_upload(data.clone(), context.clone())
    .await
    .unwrap();
  let signal = ApprovalSignal::new();
  let mut pending = Box::pin(plan.execute(&signal));
  assert!(pending.as_mut().now_or_never().is_none());
  assert_eq!(
    service.upload(&data, &context).await.error,
    Some(KehtoError::Saturated.to_string())
  );
  service.cancel("other");
  assert!(pending.as_mut().now_or_never().is_none());
  service.cancel(&context.upload_id);
  assert_eq!(pending.await.status, UploadStatus::Cancelled);
  let mut pending = Box::pin(plan.execute(&signal));
  assert!(pending.as_mut().now_or_never().is_none());
  drop(pending);
  let mut next = Box::pin(plan.execute(&signal));
  assert!(next.as_mut().now_or_never().is_none());
  signal.cancel();
  assert_eq!(next.await.status, UploadStatus::Cancelled);
}

#[tokio::test]
async fn kehto_identity_exposes_only_public_list_items_and_host_defined_blocks() {
  let (ctx, _, alice, bob) = fixture();
  let mut identity = create_identity_options(&ctx);
  ctx.event_store.add(sample(
    "profile",
    &alice,
    draft(0, &[], r#"{"name":"alice","about":"hi"}"#),
  ));
  ctx
    .event_store
    .add(sample("follows", &alice, draft(3, &[&["p", &bob]], "")));
  ctx.event_store.add(sample(
    "mutes",
    &alice,
    draft(
      10000,
      &[
        &["p", &bob],
        &["p", &bob],
        &["t", "noise"],
        &["word", "spam"],
      ],
      "",
    ),
  ));
  assert_eq!(
    identity.get_profile(&alice).await.unwrap().name.as_deref(),
    Some("alice")
  );
  assert_eq!(
    identity.get_follows(&alice).await,
    std::slice::from_ref(&bob)
  );
  assert_eq!(identity.get_mutes(&alice).await, std::slice::from_ref(&bob));
  assert_eq!(
    identity
      .get_blocked(&alice, &serde_json::Value::Null)
      .await
      .unwrap(),
    None
  );
  identity.use_mutes_for_blocks = true;
  assert_eq!(
    identity
      .get_blocked(&alice, &serde_json::Value::Null)
      .await
      .unwrap()
      .unwrap(),
    std::slice::from_ref(&bob)
  );
  let provider = alice.clone();
  let target = bob.clone();
  identity.blocked_provider = Some(Arc::new(move |pubkey, message| {
    assert_eq!(pubkey, target);
    assert_eq!(message["id"], "blocks");
    let provider = provider.clone();
    Box::pin(async move { Ok(vec![provider]) })
  }));
  assert_eq!(
    identity
      .get_blocked(&bob, &serde_json::json!({"id":"blocks"}))
      .await
      .unwrap()
      .unwrap(),
    std::slice::from_ref(&alice)
  );
  assert_eq!(KEHTO_IDENTITY_LIST_KINDS.len(), 5);
  for (name, expected) in [
    (
      "bookmarks",
      vec!["event", "address", "topic", "https://example.com"],
    ),
    ("pins", vec!["event"]),
    ("interests", vec!["address", "topic"]),
    ("communities", vec!["address"]),
    ("emojis", vec!["address", "smile"]),
  ] {
    let list = sample(
      name,
      &alice,
      draft(
        KEHTO_IDENTITY_LIST_KINDS[name],
        &[
          &["e", "event"],
          &["a", "address"],
          &["t", "topic"],
          &["r", "https://example.com"],
          &["emoji", "smile", "https://example.com/emoji"],
          &["title", "hidden"],
          &["description", "desc"],
          &["e", ""],
          &["unknown", "not an item"],
        ],
        "private content",
      ),
    );
    ctx.event_store.add(list);
    assert_eq!(identity.get_list(name, &alice).await, expected);
  }
  assert!(identity.get_list("unknown", &alice).await.is_empty());
}

#[tokio::test]
async fn kehto_identity_window_replies_are_scoped_to_the_active_signer() {
  let (mut ctx, _, alice, bob) = fixture();
  let mut owners = BehaviorSubject::<Option<Arc<dyn Signer>>>::shared(Some(signer(1)));
  ctx = ctx.with_signer_stream(owners.clone().into_cloneable_boxed());
  let service = create_kehto_identity_service(&ctx);
  let signer_ref = service.get_signer();
  let public = serde_json::json!({"type":"identity.getPublicKey","id":"pubkey"});
  assert_eq!(
    service.handle_message(&public).await.unwrap().unwrap(),
    serde_json::json!({"type":"identity.getPublicKey.result","id":"pubkey","pubkey":alice})
  );
  assert!(Arc::ptr_eq(&signer_ref, &service.get_signer()));
  let profile = serde_json::json!({"type":"identity.getProfile","id":"stale"});
  let mut stale = Box::pin(service.handle_message(&profile));
  assert!(stale.as_mut().now_or_never().is_none());
  let _ = owners.on_next(Some(signer(2)));
  assert!(stale.await.unwrap().is_none());
  assert!(!Arc::ptr_eq(&signer_ref, &service.get_signer()));
  wait_until(|| service.get_signer().get_public_key().now_or_never() == Some(Ok(bob.clone())))
    .await;
  assert_eq!(
    service.handle_message(&public).await.unwrap().unwrap()["pubkey"],
    bob
  );
  assert_eq!(
    service.get_signer().get_relays().await.unwrap()[IN],
    RelayPermissions {
      read: true,
      write: false
    }
  );
  assert!(service.get_profile(&bob).await.is_none());
  service.dispose();
  let _ = owners.on_next(None);
  assert_eq!(service.get_signer().get_public_key().await.unwrap(), "");
  assert!(service.get_signer().get_relays().await.unwrap().is_empty());
  assert!(
    service
      .handle_message(&serde_json::json!({"type":"unknown"}))
      .await
      .unwrap()
      .is_none()
  );
}

#[tokio::test]
async fn kehto_identity_zaps_route_to_inboxes_and_badge_slots_load_from_store() {
  let (mut ctx, pool, alice, bob) = fixture();
  ctx.timeout = Duration::from_millis(20);
  let identity = create_kehto_identity_service(&ctx);
  let request = signer(2)
    .sign_event(draft(9734, &[&["p", &alice], &["relays", ALICE]], "thanks"))
    .await
    .unwrap();
  let description = serde_json::to_string(&request).unwrap();
  ctx.event_store.add(sample(
    "receipt",
    &bob,
    draft(9735, &[&["p", &alice], &["description", &description]], ""),
  ));
  assert_eq!(
    identity.get_zaps(&alice).await.unwrap(),
    [IdentityZap {
      event_id: "receipt".into(),
      sender: bob.clone(),
      amount: 0,
      content: Some("thanks".into())
    }]
  );
  assert_eq!(pool.requested.lock()[0].0, [ALICE]);
  assert!(identity.get_zaps("unknown").await.unwrap().is_empty());
  assert_eq!(pool.requested.lock()[1].0, [ALICE]);
  let badge_id = "a".repeat(64);
  let award_id = "b".repeat(64);
  let address = format!("30009:{bob}:helper");
  ctx.event_store.add(sample(
    &badge_id,
    &bob,
    draft(
      30009,
      &[
        &["d", "helper"],
        &["name", "Helper"],
        &["image", "https://image.test/"],
      ],
      "",
    ),
  ));
  ctx.event_store.add(sample(
    &award_id,
    &bob,
    draft(8, &[&["a", &address], &["p", &alice]], ""),
  ));
  ctx.event_store.add(sample(
    "badges",
    &alice,
    draft(10008, &[&["a", &address], &["e", &award_id]], ""),
  ));
  assert_eq!(
    identity.get_badges(&alice).await,
    [IdentityBadge {
      id: badge_id,
      name: Some("Helper".into()),
      image: Some("https://image.test/".into()),
      awarded_by: bob.clone()
    }]
  );
  assert!(identity.get_badges(&bob).await.is_empty());
  for (operation, field) in [
    ("getProfile", "profile"),
    ("getRelays", "relays"),
    ("getFollows", "pubkeys"),
    ("getMutes", "pubkeys"),
    ("getBlocked", "pubkeys"),
    ("getList", "entries"),
    ("getZaps", "zaps"),
    ("getBadges", "badges"),
  ] {
    let message =
      serde_json::json!({"id":operation,"type":format!("identity.{operation}"),"listType":"pins"});
    let result = identity.handle_message(&message).await.unwrap().unwrap();
    assert_eq!(result["id"], operation);
    assert!(result.get(field).is_some());
  }
}

mod cvm_tests {
  mod boundaries;
  use super::*;
  use serde_json::{Value, json};
  use tokio::task::JoinHandle;

  const ROUTE: &str = "wss://cvm.example.com";
  fn options() -> KehtoCvmOptions {
    KehtoCvmOptions {
      default_relays: vec![format!("{ROUTE}/"), ROUTE.into()],
      timeout_ms: Some(2000),
      ..Default::default()
    }
  }
  fn server() -> CvmServer {
    CvmServer {
      pubkey: signer(7).public_key(),
      ..Default::default()
    }
  }
  fn request() -> Value {
    json!({"type":"cvm.request","id":"napplet","server":server(),"message":{"jsonrpc":"2.0","id":"original","method":"tools/list"}})
  }

  fn issue(service: &KehtoCvmService, window: &str, message: Value) -> JoinHandle<Option<Value>> {
    let service = service.clone();
    let window = window.to_owned();
    tokio::spawn(async move { service.handle_message(&window, &message).await })
  }

  pub(super) async fn read(pool: &FakePool, index: usize) -> (String, Value) {
    wait_until(|| pool.published.lock().len() > index).await;
    let (routes, event) = pool.published.lock()[index].clone();
    assert_eq!(routes, [ROUTE]);
    assert!(verify_event(&event));
    assert_eq!(event.kind, 21059);
    let inner: Event = serde_json::from_str(
      &signer(7)
        .nip44_decrypt(&event.pubkey, &event.content)
        .await
        .unwrap(),
    )
    .unwrap();
    assert_eq!(inner.kind, 25910);
    assert!(verify_event(&inner));
    assert_eq!(tag(&inner, "p"), Some(server().pubkey.as_str()));
    (inner.pubkey, serde_json::from_str(&inner.content).unwrap())
  }

  pub(super) async fn envelope(key: &str, body: Value, server: u8) -> Event {
    let mut event = draft(25910, &[&["p", key]], &body.to_string());
    event.created_at = helpers::unix_now();
    let inner = signer(server).sign_event(event).await.unwrap();
    let encrypted = signer(8)
      .nip44_encrypt(key, &serde_json::to_string(&inner).unwrap())
      .await
      .unwrap();
    let mut cover = draft(21059, &[&["p", key]], &encrypted);
    cover.created_at = helpers::unix_now();
    signer(8).sign_event(cover).await.unwrap()
  }
  async fn answer(ctx: &KehtoContext, key: &str, sent: &Value) {
    let body = json!({"jsonrpc":"2.0","id":sent["id"],"result":{"tools":[]}});
    ctx.event_store.add(envelope(key, body, 7).await);
  }

  #[tokio::test]
  async fn kehto_cvm_uses_ephemeral_keys_authenticates_replies_and_restores_correlation_ids() {
    let (ctx, pool, alice, _) = fixture();
    let transport = create_cvm_transport(&ctx, options()).unwrap();
    let t = transport.clone();
    let task = tokio::spawn(async move {
      t.request(
        &server(),
        request()["message"].clone(),
        &Default::default(),
        &ApprovalSignal::new(),
      )
      .await
    });
    let (client, sent) = read(&pool, 0).await;
    assert_ne!(client, alice);
    assert_eq!(sent["method"], "tools/list");
    assert_ne!(sent["id"], "original");
    let wrong = envelope(&client, json!({"id":sent["id"],"result":"fake"}), 3).await;
    ctx.event_store.add(wrong);
    let mut tampered = envelope(&client, json!({"id":sent["id"],"result":"tampered"}), 7).await;
    tampered.sig.clear();
    ctx.event_store.add(tampered);
    ctx.event_store.add(sample(
      "invalid",
      &client,
      draft(21059, &[&["p", &client]], "not encrypted"),
    ));
    answer(&ctx, &client, &sent).await;
    assert_eq!(
      task.await.unwrap().unwrap(),
      json!({"jsonrpc":"2.0","id":"original","result":{"tools":[]}})
    );
    assert!(ctx.event_store.has_event(&pool.published.lock()[0].1.id));
    let mut events = rx::try_bounded(transport.on_event(), ctx.capacity);
    assert!(events.next().now_or_never().is_none());
    tokio::task::yield_now().await;
    let notification = json!({"method":"notifications/tools/list_changed","jsonrpc":"2.0"});
    ctx
      .event_store
      .add(envelope(&client, notification.clone(), 7).await);
    assert_eq!(
      tokio::time::timeout(Duration::from_secs(2), events.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .message,
      notification
    );
    transport.dispose();
    transport.dispose();
    assert!(events.next().await.is_none());
    assert_eq!(
      transport
        .discover(&Default::default(), &Default::default())
        .await
        .unwrap_err()
        .to_string(),
      "CVM transport disposed"
    );
    assert!(
      transport
        .request(
          &server(),
          request(),
          &Default::default(),
          &Default::default()
        )
        .await
        .is_err()
    );
  }

  #[tokio::test]
  async fn kehto_cvm_discovery_uses_the_store_scopes_hints_and_aborts_on_disposal() {
    let (ctx, pool, _, _) = fixture();
    let transport = create_cvm_options(&ctx, options()).unwrap().transport;
    let announcement = signer(7)
      .sign_event(draft(
        11316,
        &[&["name", "Example"], &["about", "demo"]],
        "",
      ))
      .await
      .unwrap();
    let tools = signer(7)
      .sign_event(draft(11317, &[&["i", "tool", "hello"]], ""))
      .await
      .unwrap();
    *pool.messages.lock() = vec![
      Ok(RelayMessage::Event {
        from: ROUTE.into(),
        event: announcement.clone(),
      }),
      Ok(RelayMessage::Event {
        from: ROUTE.into(),
        event: tools,
      }),
      Ok(RelayMessage::Settled {
        from: format!("{ROUTE}/"),
      }),
    ];
    let query = CvmDiscoverQuery {
      limit: Some(1),
      search: Some("EXAM".into()),
      relays: vec![ROUTE.into()],
    };
    let discovered = transport
      .discover(&query, &Default::default())
      .await
      .unwrap();
    assert_eq!(discovered.len(), 1);
    assert_eq!(discovered[0].name.as_deref(), Some("Example"));
    assert_eq!(discovered[0].capabilities, ["hello"]);
    assert_eq!(discovered[0].description.as_deref(), Some("demo"));
    assert!(ctx.event_store.has_event(&announcement.id));
    assert_eq!(
      pool.requested.lock()[0].1[0].kinds,
      Some(vec![11316, 11317])
    );
    let query = CvmDiscoverQuery {
      search: Some("not found".into()),
      ..Default::default()
    };
    assert!(
      transport
        .discover(&query, &Default::default())
        .await
        .unwrap()
        .is_empty()
    );
    let empty = create_cvm_transport(&ctx, Default::default()).unwrap();
    assert!(
      empty
        .discover(&Default::default(), &Default::default())
        .await
        .unwrap()
        .is_empty()
    );
    assert!(empty.plan_request(&server()).is_err());
    let invalid = CvmServer {
      relays: vec!["https://example.com/".into()],
      ..server()
    };
    assert!(empty.plan_request(&invalid).is_err());
    let invalid = CvmServer {
      relays: vec!["!".into()],
      ..server()
    };
    assert!(empty.plan_request(&invalid).is_err());
    let aborted = ApprovalSignal::new();
    aborted.cancel();
    assert_eq!(
      transport.discover(&Default::default(), &aborted).await,
      Err(KehtoError::Revoked)
    );
    assert_eq!(
      transport
        .request(&server(), request(), &Default::default(), &aborted)
        .await,
      Err(KehtoError::Revoked)
    );
    let t = transport.clone();
    let task = tokio::spawn(async move {
      t.request(
        &server(),
        request()["message"].clone(),
        &Default::default(),
        &Default::default(),
      )
      .await
    });
    read(&pool, 0).await;
    transport.dispose();
    assert!(
      task
        .await
        .unwrap()
        .unwrap_err()
        .to_string()
        .contains("transport disposed")
    );
  }

  #[tokio::test]
  async fn kehto_cvm_isolates_same_id_requests_and_closes_only_the_callers_session() {
    let (ctx, pool, _, _) = fixture();
    let service = create_kehto_cvm_service(&ctx, options()).unwrap();
    let one = issue(&service, "one", request());
    let (key, sent) = read(&pool, 0).await;
    let two = issue(&service, "two", request());
    let (other, second) = read(&pool, 1).await;
    assert_ne!(key, other);
    answer(&ctx, &key, &sent).await;
    let expected = json!({"type":"cvm.request.result","id":"napplet","message":{"jsonrpc":"2.0","id":"original","result":{"tools":[]}}});
    assert_eq!(one.await.unwrap().unwrap(), expected);
    assert_eq!(
      service.handle_message("one", &request()).await.unwrap()["error"],
      "invalid message"
    );
    let mut pending = request();
    pending["message"]["id"] = json!("pending");
    let task = issue(&service, "one", pending);
    let (_, pending_sent) = read(&pool, 2).await;
    let close = json!({"type":"cvm.close","id":"close","server":server()});
    assert_eq!(
      service.handle_message("one", &close).await.unwrap(),
      json!({"type":"cvm.close.result","id":"close"})
    );
    assert_eq!(task.await.unwrap().unwrap()["error"], "session closed");
    answer(&ctx, &key, &pending_sent).await;
    answer(&ctx, &other, &second).await;
    assert_eq!(two.await.unwrap().unwrap(), expected);
    service.on_unregistered();
    service.dispose();
    assert!(service.handle_message("three", &request()).await.is_none());
  }

  #[tokio::test]
  async fn kehto_cvm_rejects_bad_timeouts_never_caches_failed_publications_and_bounds_calls() {
    let (ctx, pool, _, _) = fixture();
    for invalid in [0, 300001] {
      let bad = KehtoCvmOptions {
        timeout_ms: Some(invalid),
        ..options()
      };
      assert!(create_cvm_transport(&ctx, bad.clone()).is_err());
      assert!(create_kehto_cvm_service(&ctx, bad).is_err());
    }
    pool.reject.lock().insert(ROUTE.into());
    let service = create_kehto_cvm_service(&ctx, options()).unwrap();
    let rejection = service.handle_message("one", &request()).await.unwrap();
    assert_eq!(rejection["error"], "mock");
    assert!(!ctx.event_store.has_event(&pool.published.lock()[0].1.id));
    pool.reject.lock().clear();
    let mut short = request();
    short["options"] = json!({"timeoutMs":10});
    assert_eq!(
      service.handle_message("two", &short).await.unwrap()["error"],
      "relay timeout"
    );
    short["options"] = json!({"timeoutMs":1.5});
    assert_eq!(
      service.handle_message("three", &short).await.unwrap()["error"],
      "invalid timeout"
    );
    short["options"] = json!({});
    short["message"] = json!(true);
    assert_eq!(
      service.handle_message("one", &short).await.unwrap()["error"],
      "invalid message"
    );
    short["server"] = json!({});
    assert_eq!(
      service.handle_message("one", &short).await.unwrap()["error"],
      "invalid request"
    );
    assert!(
      service
        .handle_message("one", &json!({"type":"other"}))
        .await
        .is_none()
    );
    assert_eq!(
      service
        .handle_message("one", &json!({"type":"cvm.registry.has"}))
        .await
        .unwrap()["has"],
      false
    );
    assert_eq!(
      service
        .handle_message("one", &json!({"type":"cvm.registry.list"}))
        .await
        .unwrap()["error"],
      "unsupported method"
    );
    service.dispose();
  }

  #[tokio::test]
  async fn kehto_cvm_forwards_cancellation_and_drops_revoked_or_reused_window_replies() {
    let (ctx, pool, _, _) = fixture();
    let service = create_kehto_cvm_service(&ctx, options()).unwrap();
    let pending = issue(&service, "one", request());
    let (_, sent) = read(&pool, 0).await;
    let mut cancel = request();
    cancel["id"] = json!("cancel");
    cancel["message"] =
      json!({"method":"notifications/cancelled","jsonrpc":"2.0","params":{"requestId":"original"}});
    assert_eq!(
      service.handle_message("one", &cancel).await.unwrap(),
      json!({"type":"cvm.request.result","id":"cancel"})
    );
    assert_eq!(read(&pool, 1).await.1["params"]["requestId"], sent["id"]);
    service.on_permission_revoked("one");
    assert_eq!(pending.await.unwrap(), None);
    let replacement = issue(&service, "one", request());
    let (key, sent) = read(&pool, 2).await;
    answer(&ctx, &key, &sent).await;
    assert!(replacement.await.unwrap().unwrap().get("message").is_some());
    *pool.live.lock() = Some(Subject::shared());
    let query = json!({"type":"cvm.discover","id":"old"});
    let requests = pool.requested.lock().len();
    let old = issue(&service, "one", query.clone());
    wait_until(|| pool.requested.lock().len() > requests).await;
    service.on_window_destroyed("one");
    assert_eq!(old.await.unwrap(), None);
    *pool.live.lock() = None;
    assert!(service.handle_message("one", &query).await.unwrap()["servers"].is_array());
    service.on_registered(Arc::new(|access| {
      Box::pin(async move {
        assert_eq!(access.operation, "cvm.request");
        assert_eq!(access.relays, [ROUTE]);
        Err(KehtoError::Revoked)
      })
    }));
    for window in ["one", "new"] {
      assert_eq!(
        service.handle_message(window, &request()).await.unwrap()["error"],
        "policy denied"
      );
    }
    assert_eq!(pool.published.lock().len(), 3);
    service.dispose();
  }
}
mod dm_tests;
mod failure_paths;
pub(super) mod host_tests;
mod lifecycle;
