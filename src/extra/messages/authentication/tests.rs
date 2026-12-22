use super::super::tests::{FakePool, signer};
use super::*;
use crate::Filter;
use crate::relay::protocol::ClientMessage;
use crate::rx::{self, Observer};
use futures_util::StreamExt;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::Semaphore;

fn context(url: &str) -> RelayAuthContext {
  RelayAuthContext {
    relay: None,
    url: url.into(),
    challenge: Some("challenge".into()),
    request: ClientMessage::Req {
      id: "sub".into(),
      filters: vec![],
    },
    requirement: AuthRequirement::Pubkeys(vec![signer(1).public_key()]),
    missing_pubkeys: Some(vec![signer(1).public_key()]),
    reason: "auth-required".into(),
    signal: CancellationToken::new(),
  }
}
#[derive(Default)]
struct Approvals {
  hot: Option<rx::Subject<RelayStatus>>,
  statuses: Mutex<HashMap<String, watch::Sender<RelayStatus>>>,
  started: Mutex<Vec<String>>,
  fail: Mutex<Vec<String>>,
}

impl Approvals {
  fn set(&self, url: &str, challenge: &str, keys: Vec<String>) {
    let mut statuses = self.statuses.lock();
    let sender = statuses
      .entry(url.into())
      .or_insert_with(|| watch::channel(RelayStatus::default()).0);
    sender.send_replace(RelayStatus {
      url: url.into(),
      challenge: Some(challenge.into()),
      authenticated_pubkeys: keys,
      ..Default::default()
    });
  }
}

#[async_trait]
impl MessagePool for Approvals {
  fn request(&self, _: Vec<String>, _: Vec<Filter>) -> Rx<Event, MessageError> {
    rx::try_cold(futures_util::stream::empty)
  }
  fn subscription(&self, _: Vec<String>, _: Vec<Filter>) -> Rx<Event, MessageError> {
    rx::try_cold(futures_util::stream::empty)
  }
  async fn publish(&self, _: Vec<String>, _: Event) -> Result<(), MessageError> {
    Ok(())
  }
  fn relay_status(&self, url: &str) -> Option<Rx<RelayStatus>> {
    self
      .hot
      .as_ref()
      .map(|s| s.clone().into_cloneable_boxed())
      .or_else(|| self.statuses.lock().get(url).map(observe))
  }
  async fn authenticate(
    &self,
    url: &str,
    signer: Arc<dyn Signer>,
    _: CancellationToken,
  ) -> Result<(), MessageError> {
    self.started.lock().push(url.into());
    let challenge = self
      .statuses
      .lock()
      .get(url)
      .and_then(|status| status.borrow().challenge.clone())
      .unwrap_or_default();
    let signing = signer.sign_event(EventTemplate {
      created_at: 1,
      kind: 22242,
      content: String::new(),
      tags: vec![vec!["challenge".into(), challenge]],
    });
    if url == "timeout" {
      tokio::pin!(signing);
      assert!(futures_util::poll!(&mut signing).is_pending());
      return Err(MessageError::Timeout);
    }
    let event = signing.await?;
    assert_eq!(event.pubkey, signer.get_public_key().await?);
    if self.fail.lock().iter().any(|entry| entry == url) {
      Err(MessageError::Rejected)
    } else {
      Ok(())
    }
  }
}

struct Prompt {
  started: AtomicUsize,
  gate: Semaphore,
}
impl Prompt {
  fn new() -> Arc<Self> {
    Arc::new(Self {
      started: AtomicUsize::new(0),
      gate: Semaphore::new(0),
    })
  }
  async fn until(&self, n: usize) {
    while self.started.load(Ordering::Acquire) < n {
      tokio::task::yield_now().await;
    }
  }
}
#[async_trait]
impl Signer for Prompt {
  async fn get_public_key(&self) -> Result<String, SignerError> {
    signer(1).get_public_key().await
  }
  async fn sign_event(&self, template: EventTemplate) -> Result<Event, SignerError> {
    self.started.fetch_add(1, Ordering::Release);
    self.gate.acquire().await.unwrap().forget();
    signer(1).sign_event(template).await
  }
}

fn tracker(
  pool: Arc<dyn MessagePool>,
  owner: Option<Arc<dyn Signer>>,
  concurrent: bool,
) -> MessageAuthentication {
  MessageAuthentication::new(pool, signer(1).public_key(), owner, concurrent)
}

#[tokio::test]
async fn account_auth_groups_requests_tracks_latest_challenges_and_retries_rejections() {
  let pool = Arc::new(Approvals::default());
  pool.set("a", "challenge", Vec::new());
  let auth = tracker(pool.clone(), Some(signer(1)), false);
  let mut snapshots = rx::latest(auth.requests());
  assert!(snapshots.next().await.unwrap().is_empty());
  assert!(auth.authenticate_all().await.unwrap().is_empty());
  assert_eq!(
    auth.authenticate("a").await,
    Err(MessageError::NoAuthRequest)
  );
  let one = auth.track(context("a"), None).unwrap();
  let two = auth.track(context("a"), None).unwrap();
  assert_eq!(auth.current_requests().len(), 1);
  assert_eq!(snapshots.next().await.unwrap()[0].url, "a");
  drop(one);
  assert!(auth.has_request("a"));
  pool.set("a", "next", vec![]);
  while auth.current_requests()[0].context.challenge.as_deref() != Some("next") {
    tokio::task::yield_now().await;
  }
  pool.fail.lock().push("a".into());
  assert_eq!(auth.authenticate("a").await, Err(MessageError::Rejected));
  assert_eq!(
    auth.current_requests()[0].state,
    MessageAuthState::Failed(MessageError::Rejected)
  );
  pool.fail.lock().clear();
  let (first, second) = tokio::join!(auth.authenticate("a"), auth.authenticate("a"));
  assert_eq!((first, second), (Ok(()), Ok(())));
  assert_eq!(pool.started.lock().len(), 2);
  two.settled().await;
  assert!(!auth.has_request("a"));
  let mut ctx = context("a");
  ctx.requirement = AuthRequirement::Any;
  let external = auth.track(ctx, None).unwrap();
  pool.set("a", "ok", vec![signer(1).public_key()]);
  external.settled().await;
  assert!(auth.current_requests().is_empty());
}

#[tokio::test]
async fn account_auth_reserves_a_snapshot_with_concurrent_or_serial_prompts() {
  for concurrent in [true, false] {
    let pool = Arc::new(Approvals::default());
    let prompt = Prompt::new();
    let auth = tracker(pool.clone(), Some(prompt.clone()), concurrent);
    let first = auth.track(context("a"), None).unwrap();
    let mut second = Some(auth.track(context("b"), None).unwrap());
    let third = auth.track(context("c"), None).unwrap();
    pool.fail.lock().push("c".into());
    let (all, click, extra) = tokio::join!(biased;auth.authenticate_all(),auth.authenticate("b"),async{
      prompt.until(if concurrent{3}else{1}).await;
      assert_eq!(pool.started.lock().len(),if concurrent{3}else{1});
      let extra=auth.track(context("d"),None).unwrap();
      if !concurrent {drop(second.take());}
      prompt.gate.add_permits(3);
      extra
    });
    let results = all.unwrap();
    assert_eq!(results.len(), 3);
    assert_eq!(
      results[0].status,
      MessageAuthenticationStatus::Authenticated
    );
    assert_eq!(
      results[2].status,
      MessageAuthenticationStatus::Failed(MessageError::Rejected)
    );
    if concurrent {
      assert_eq!(
        results[1].status,
        MessageAuthenticationStatus::Authenticated
      );
      assert!(click.is_ok());
    } else {
      assert_eq!(results[1].status, MessageAuthenticationStatus::Skipped);
      assert_eq!(click, Err(MessageError::NoAuthRequest));
    }
    assert!(auth.has_request("d"));
    assert!(auth.has_request("c"));
    drop((first, third, extra));
  }
}

#[tokio::test]
async fn stopping_an_auth_batch_cancels_waiters_but_an_unsettled_signer_stays_serialized() {
  let pool = Arc::new(Approvals::default());
  let prompt = Prompt::new();
  let auth = tracker(pool.clone(), Some(prompt.clone()), false);
  let _one = auth.track(context("a"), None).unwrap();
  let _other = auth.track(context("b"), None).unwrap();
  let (all, click, renew) = tokio::join!(biased;auth.authenticate_all(),auth.authenticate("a"),async{
    prompt.until(1).await;
    auth.clear();
    auth.track(context("a"),None).unwrap()
  });
  assert_eq!(all, Err(MessageError::Cancelled));
  assert_eq!(click, Err(MessageError::Cancelled));
  let (next, _) = tokio::join!(biased;auth.authenticate("a"),async{
    for _ in 0..5{tokio::task::yield_now().await;}
    assert_eq!(prompt.started.load(Ordering::Acquire),1);
    prompt.gate.add_permits(2);
  });
  assert_eq!(next, Ok(()));
  assert_eq!(*pool.started.lock(), ["a", "a"]);
  renew.settled().await;
}

#[tokio::test(start_paused = true)]
async fn relay_auth_observers_end_on_release_expiry_or_external_approval() {
  let auth = tracker(Arc::new(FakePool::default()), Some(signer(1)), false);
  let lease = auth
    .track(context("a"), Some(Duration::from_secs(3)))
    .unwrap();
  lease.settled().await;
  assert!(auth.current_requests().is_empty());
  let options = auth.configure(RelayAuthOptions::default());
  assert_eq!(
    options.wait_for_auth,
    AuthRequirement::Pubkeys(vec![signer(1).public_key()])
  );
  let handler = options.on_auth_required.unwrap();
  let ctx = context("b");
  let signal = ctx.signal.clone();
  let (done, _) = tokio::join!(biased;handler(ctx),async{
    assert!(auth.has_request("b"));
    signal.cancel();
  });
  done.unwrap();
  assert!(!auth.has_request("b"));
  drop(handler);
  let options = auth.configure(RelayAuthOptions {
    on_auth_required: Some(Arc::new(|_| {
      Box::pin(async { Err("custom callback".to_owned()) })
    })),
    ..Default::default()
  });
  let handler = options.on_auth_required.unwrap();
  assert_eq!(handler(context("c")).await, Err("custom callback".into()));
  assert!(!auth.has_request("c"));
  let lease = auth.track(context("d"), None).unwrap();
  drop(handler);
  drop(auth);
  lease.settled().await;
}

struct BadKey;
#[async_trait]
impl Signer for BadKey {
  async fn get_public_key(&self) -> Result<String, SignerError> {
    Err(SignerError::Locked)
  }
}

#[tokio::test]
async fn missing_or_nonmatching_signers_never_authorize_an_account() {
  let pool = Arc::new(Approvals::default());
  for (owner, expected) in [
    (None, MessageError::SignerUnavailable),
    (
      Some(signer(2) as Arc<dyn Signer>),
      MessageError::SignerMismatch,
    ),
    (
      Some(Arc::new(BadKey) as Arc<dyn Signer>),
      MessageError::Signer(SignerError::Locked),
    ),
  ] {
    let auth = tracker(pool.clone(), owner, false);
    let _lease = auth.track(context("a"), None).unwrap();
    assert_eq!(auth.authenticate("a").await, Err(expected));
  }
  assert!(pool.started.lock().is_empty());
  let signal = CancellationToken::new();
  signal.cancel();
  let signer = GuardedSigner {
    signer: signer(1),
    queue: None,
    signal,
  };
  assert_eq!(
    signer
      .sign_event(EventTemplate {
        kind: 22242,
        created_at: 0,
        tags: vec![],
        content: String::new()
      })
      .await,
    Err(SignerError::Aborted)
  );
}

struct OwnerPrompt {
  entered: Semaphore,
  answer: Semaphore,
}
#[async_trait]
impl Signer for OwnerPrompt {
  async fn get_public_key(&self) -> Result<String, SignerError> {
    self.entered.add_permits(1);
    self.answer.acquire().await.unwrap().forget();
    Ok(signer(1).public_key())
  }
}

#[tokio::test]
async fn external_approval_skips_queued_requirements_and_rechecks_after_signer_identity() {
  let pool = Arc::new(Approvals::default());
  let owner = Arc::new(OwnerPrompt {
    entered: Semaphore::new(0),
    answer: Semaphore::new(0),
  });
  let auth = tracker(pool.clone(), Some(owner.clone()), false);
  let first = auth.track(context("a"), None).unwrap();
  let next = auth.track(context("b"), None).unwrap();
  let status = RelayStatus {
    authenticated_pubkeys: vec![signer(1).public_key()],
    ..Default::default()
  };
  let (results, ()) = tokio::join!(auth.authenticate_all(), async {
    owner.entered.acquire().await.unwrap().forget();
    auth.0.registry.update_status(first.id, status.clone());
    auth.0.registry.update_status(next.id, status.clone());
    // An already-scheduled status update for a removed operation is harmless.
    auth.0.registry.update_status(next.id, status);
    owner.answer.add_permits(1);
  });
  assert!(
    results
      .unwrap()
      .iter()
      .all(|r| r.status == MessageAuthenticationStatus::Skipped)
  );
  assert!(pool.started.lock().is_empty());
  assert!(auth.current_requests().is_empty());
}

#[tokio::test]
async fn auth_tracker_rejects_overflow_and_keeps_unrelated_leases_visible() {
  let auth = tracker(Arc::new(FakePool::default()), Some(signer(1)), false);
  let ctx = context("a");
  let mut leases = Vec::new();
  for _ in 0..1024 {
    leases.push(auth.track(ctx.clone(), None).unwrap());
  }
  let handler = auth
    .configure(RelayAuthOptions::default())
    .on_auth_required
    .unwrap();
  assert_eq!(
    handler(ctx.clone()).await,
    Err(MessageError::Busy.to_string())
  );
  drop(leases.pop());
  assert!(auth.has_request("a"));
  let one = auth.track(context("b"), None).unwrap();
  assert_eq!(auth.current_requests().len(), 2);
  auth.clear();
  one.settled().await;
  assert!(auth.current_requests().is_empty());
}

#[tokio::test(start_paused = true)]
async fn relay_auth_queue_skips_expired_waiters_but_continues_with_a_fresh_challenge() {
  let pool = Arc::new(Approvals::default());
  let prompt = Prompt::new();
  let auth = tracker(pool.clone(), Some(prompt.clone()), false);
  let mut first = context("a");
  first.challenge = None;
  let _a = auth.track(first, None).unwrap();
  let b = auth
    .track(context("b"), Some(Duration::from_secs(2)))
    .unwrap();
  pool.set("c", "old", vec![]);
  let _c = auth.track(context("c"), None).unwrap();
  let (results, ()) = tokio::join!(auth.authenticate_all(), async {
    prompt.until(1).await;
    tokio::time::advance(Duration::from_secs(3)).await;
    b.settled().await;
    pool.set("c", "new", vec![]);
    while !auth
      .current_requests()
      .iter()
      .any(|r| r.url == "c" && r.context.challenge.as_deref() == Some("new"))
    {
      tokio::task::yield_now().await;
    }
    prompt.gate.add_permits(2);
  });
  let results = results.unwrap();
  assert_eq!(results[1].status, MessageAuthenticationStatus::Skipped);
  assert_eq!(
    results[2].status,
    MessageAuthenticationStatus::Authenticated
  );
  assert_eq!(*pool.started.lock(), ["a", "c"]);
}

#[tokio::test]
async fn local_nip42_uses_the_current_challenge_and_reports_retries_exhausted_during_signing() {
  use crate::relay::{RelayPool, WebSocketRelayFactory};
  use futures_util::SinkExt;
  use serde_json::{Value, json};
  for exhaust in [true, false] {
    tokio::time::timeout(Duration::from_secs(8),async{
      let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
      let url=format!("ws://{}/",listener.local_addr().unwrap());
      let (pool,driver)=RelayPool::new(WebSocketRelayFactory,Default::default()).unwrap();
      let driver=tokio::spawn(driver);
      let pool=Arc::new(pool);
      let prompt=Prompt::new();
      let auth=tracker(pool.clone(),Some(prompt.clone()),false);
      let mut ctx=context(&url);
      ctx.challenge=None;
      let _hold=auth.track(ctx,None).unwrap();
      let _query=MessagePool::subscription(pool.as_ref(),vec![url.clone()],vec![Filter::default()]).subscribe_with_callback(drop,drop);
      let (socket,_)=listener.accept().await.unwrap();
      let mut socket=tokio_tungstenite::accept_async(socket).await.unwrap();
      let _request=socket.next().await.unwrap().unwrap();
      let wait_for=|challenge:&'static str|{
        let auth=auth.clone();
        async move{
          while !auth.current_requests().iter().any(|r|r.context.challenge.as_deref()==Some(challenge)){
            tokio::task::yield_now().await;
          }
        }
      };
      let (result,other,())=tokio::join!(biased;auth.authenticate(&url),auth.authenticate(&url),async{
        assert_eq!(prompt.started.load(Ordering::Acquire),0);
        socket.send(json!(["AUTH","one"]).to_string().into()).await.unwrap();
        prompt.until(1).await;
        socket.send(json!(["AUTH","two"]).to_string().into()).await.unwrap();
        wait_for("two").await;
        prompt.gate.add_permits(1);
        prompt.until(2).await;
        if exhaust{
          socket.send(json!(["AUTH","three"]).to_string().into()).await.unwrap();
          wait_for("three").await;
        }
        prompt.gate.add_permits(1);
        if !exhaust{
          let frame=socket.next().await.unwrap().unwrap();
          let auth:Value=serde_json::from_str(frame.to_text().unwrap()).unwrap();
          assert_eq!(auth[0],"AUTH");
          assert_eq!(auth[1]["tags"][1],json!(["challenge","two"]));
          socket.send(json!(["OK",auth[1]["id"],true,"accepted"]).to_string().into()).await.unwrap();
        }
      });
      assert_eq!(result,other);
      assert_eq!(prompt.started.load(Ordering::Acquire),2);
      if exhaust{
        assert!(result.is_err());
        socket.send(json!(["AUTH","four"]).to_string().into()).await.unwrap();
        wait_for("four").await;
        assert!(matches!(auth.current_requests()[0].state,MessageAuthState::Failed(_)));
      }else{
        assert!(result.is_ok());
        assert!(!auth.has_request(&url));
      }
      driver.abort();
    }).await.unwrap();
  }
}

#[tokio::test]
async fn batch_approval_keeps_duplicate_demands_alive_and_continues_after_bad_identities() {
  let pool = Arc::new(Approvals::default());
  let auth = tracker(pool.clone(), Some(signer(2)), false);
  let _a = auth.track(context("a"), None).unwrap();
  let _b = auth.track(context("b"), None).unwrap();
  let results = auth.authenticate_all().await.unwrap();
  assert_eq!(results.len(), 2);
  assert!(results.iter().all(
    |result| result.status == MessageAuthenticationStatus::Failed(MessageError::SignerMismatch)
  ));
  assert!(pool.started.lock().is_empty());
  let prompt = Prompt::new();
  let auth = tracker(pool.clone(), Some(prompt.clone()), false);
  let l1 = auth.track(context("a"), None).unwrap();
  let _l2 = auth.track(context("a"), None).unwrap();
  let _l3 = auth.track(context("b"), None).unwrap();
  let mut replacement = context("b");
  replacement.challenge = Some("replacement".to_owned());
  let (batch, click, ()) = tokio::join!(auth.authenticate_all(), auth.authenticate("b"), async {
    prompt.until(1).await;
    drop(l1);
    let _next = auth.track(replacement, None).unwrap();
    let queued = auth.current_requests();
    assert_eq!(queued[1].context.challenge.as_deref(), Some("replacement"));
    assert_eq!(queued[1].state, MessageAuthState::Authenticating);
    prompt.gate.add_permits(2);
    prompt.until(2).await;
  });
  assert!(click.is_ok());
  assert!(
    batch
      .unwrap()
      .iter()
      .all(|result| result.status == MessageAuthenticationStatus::Authenticated)
  );
  assert_eq!(*pool.started.lock(), ["a", "b"]);
}

#[tokio::test]
async fn client_batches_skip_released_requests_and_cancel_remaining_relay_prompts() {
  use super::super::client::ClientAuth;
  let pool = Arc::new(Approvals::default());
  let prompt = Prompt::new();
  let auth = tracker(pool.clone(), Some(prompt.clone()), false);
  let client = ClientAuth::new(
    pool,
    signer(1).public_key(),
    Some(prompt.clone()),
    Default::default(),
    auth.clone(),
  );
  let _a = auth.track(context("a"), None).unwrap();
  let b = auth.track(context("b"), None).unwrap();
  let (result, ()) = tokio::join!(client.authenticate_all(CancellationToken::new()), async {
    prompt.until(1).await;
    drop(b);
    prompt.gate.add_permits(1);
  });
  assert_eq!(
    result
      .unwrap()
      .into_iter()
      .map(|r| r.status)
      .collect::<Vec<_>>(),
    [
      MessageAuthenticationStatus::Authenticated,
      MessageAuthenticationStatus::Skipped
    ]
  );
  let _hold = auth.track(context("pending"), None).unwrap();
  let cancelled = CancellationToken::new();
  cancelled.cancel();
  assert_eq!(
    client.authenticate_all(cancelled).await,
    Err(MessageError::Cancelled)
  );
}

#[tokio::test]
async fn relay_timeout_waits_for_the_original_signer_before_starting_the_next_deadline() {
  let pool = Arc::new(Approvals::default());
  let prompt = Prompt::new();
  let auth = tracker(pool.clone(), Some(prompt.clone()), false);
  let _first = auth.track(context("timeout"), None).unwrap();
  let _second = auth.track(context("next"), None).unwrap();
  let (results, ()) = tokio::join!(auth.authenticate_all(), async {
    prompt.until(1).await;
    assert_eq!(*pool.started.lock(), ["timeout"]);
    prompt.gate.add_permits(2);
  });
  let results = results.unwrap();
  assert_eq!(
    results[0].status,
    MessageAuthenticationStatus::Failed(MessageError::Timeout)
  );
  assert_eq!(
    results[1].status,
    MessageAuthenticationStatus::Authenticated
  );
  assert_eq!(*pool.started.lock(), ["timeout", "next"]);
}

#[tokio::test]
async fn immediate_external_authentication_settles_before_the_next_challenge() {
  let mut hot = rx::Subject::<RelayStatus>::shared();
  let pool = Arc::new(Approvals {
    hot: Some(hot.clone()),
    ..Default::default()
  });
  let weak = Arc::downgrade(&pool);
  let auth = tracker(pool, Some(signer(1)), false);
  let lease = auth.track(context("relay"), None).unwrap();
  let _ = hot.on_next(RelayStatus {
    authenticated_pubkeys: vec![signer(1).public_key()],
    ..Default::default()
  });
  let _ = hot.on_next(RelayStatus {
    challenge: Some("replacement".to_owned()),
    ..Default::default()
  });
  assert!(auth.current_requests().is_empty());
  assert!(lease.settled.is_cancelled());
  let pending = auth.track(context("relay"), None).unwrap();
  drop(auth);
  assert!(weak.upgrade().is_none());
  assert!(pending.settled.is_cancelled());
}
