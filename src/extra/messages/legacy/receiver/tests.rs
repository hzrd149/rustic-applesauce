use super::*;
use crate::extra::messages::{
  LegacyMailbox, LegacyMessageFailureCode, incoming,
  tests::{FakePool, signed, signer},
};
use crate::helpers::ContentError;
use crate::loaders::{self, CacheEmission, LoaderError};
use crate::relay::protocol::{AuthRequirement, ClientMessage, RelayAuthContext};
use futures_util::{StreamExt, TryStreamExt};
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

fn options(pool: Arc<FakePool>) -> LegacyInboxReceiverOptions {
  let owner = signer(1);
  let mut options = LegacyInboxReceiverOptions::new(owner.public_key(), EventStore::new(), pool);
  options.signer = Some(owner);
  options.fallback_relays = vec!["wss://fallback.test".into()];
  options.timeout = Duration::from_millis(300);
  options
}

async fn dm(sender: u8, recipient: u8, t: u64, content: &str) -> Event {
  let owner = signer(recipient).public_key();
  let body = signer(sender).nip04_encrypt(&owner, content).await.unwrap();
  signed(sender, 4, t, &body, vec![vec!["p".into(), owner]]).await
}
async fn eventually(test: impl Fn() -> bool) {
  timeout(Duration::from_secs(3), async {
    while !test() {
      tokio::task::yield_now().await;
    }
  })
  .await
  .unwrap()
}

#[tokio::test]
async fn legacy_receiver_routes_both_mailboxes_tracks_fallback_changes_and_shares_watchers() {
  let pool = Arc::new(FakePool::default());
  let mut opts = options(pool.clone());
  opts.fallback_stream = Some(rx::of(vec!["wss://configured.test".into()]));
  let receiver = LegacyInboxReceiver::new(opts).unwrap();
  assert_eq!(receiver.pubkey(), signer(1).public_key());
  assert_eq!(
    receiver.signer().unwrap().get_public_key().await.unwrap(),
    receiver.pubkey()
  );
  assert!(Arc::ptr_eq(
    &receiver.pool(),
    &(pool.clone() as Arc<dyn MessagePool>)
  ));
  let mut lifecycle = rx::latest(receiver.lifecycle());
  assert_eq!(lifecycle.next().await, Some(MessageLifecycle::Idle));
  let mut relays = rx::latest(receiver.relays());
  assert_eq!(relays.next().await.unwrap(), ["wss://configured.test/"]);
  assert!(!rx::first_value_from(receiver.auto_unlock()).await.unwrap());
  let author = signer(1).public_key();
  let routings = vec![
    vec!["r".into(), "wss://in.test".into(), "read".into()],
    vec!["r".into(), "wss://out.test".into(), "write".into()],
  ];
  receiver
    .event_store()
    .add(signed(1, 10002, 1, "", routings).await)
    .unwrap();
  receiver
    .event_store()
    .add(
      signed(
        1,
        10050,
        1,
        "",
        vec![vec!["relay".into(), "wss://dm.test".into()]],
      )
      .await,
    )
    .unwrap();
  let advertised = rx::first_value_from(receiver.relays()).await.unwrap();
  assert_eq!(
    advertised,
    ["wss://dm.test/", "wss://in.test/", "wss://out.test/"]
  );
  let filters = receiver.filters();
  assert_eq!(filters[0].tags["#p"], std::slice::from_ref(&author));
  assert_eq!(filters[1].authors, Some(vec![author]));
  receiver.start().unwrap();
  receiver.start().unwrap();
  let _shared = receiver.watch().subscribe_with_callback(drop, drop);
  let _processing = receiver.receive().subscribe_with_callback(drop, drop);
  assert_eq!(lifecycle.next().await, Some(MessageLifecycle::Running));
  eventually(|| pool.updates.receiver_count() == 2).await;
  {
    let reads = pool.reads.lock();
    assert_eq!(reads.len(), 2);
    assert!(
      reads
        .iter()
        .any(|r| r.relays == ["wss://dm.test/", "wss://in.test/"] && r.filters[0].since.is_some())
    );
    assert!(reads.iter().any(|r| r.relays == ["wss://out.test/"]));
  }
  let event = dm(2, 1, unix_now(), "private").await;
  pool.updates.send(event.clone()).unwrap();
  eventually(|| receiver.event_store().has_event(&event.id)).await;
  assert!(receiver.decryptor().plaintext(&event.id).is_none());
  receiver.set_auto_unlock(true).unwrap();
  assert!(receiver.auto_unlock_enabled());
  eventually(|| receiver.decryptor().plaintext(&event.id).is_some()).await;
  assert_eq!(
    rx::first_value_from(receiver.messages()).await.unwrap(),
    std::slice::from_ref(&event)
  );
  assert_eq!(
    rx::first_value_from(receiver.decryption_state())
      .await
      .unwrap()
      .unlocked,
    1
  );
  receiver.stop();
  assert_eq!(lifecycle.next().await, Some(MessageLifecycle::Idle));
  eventually(|| pool.updates.receiver_count() == 0).await;
  receiver.start().unwrap();
  eventually(|| pool.updates.receiver_count() == 2).await;
  receiver.dispose();
  receiver.dispose();
  assert!(receiver.is_disposed());
  eventually(|| pool.updates.receiver_count() == 0).await;
  while let Some(state) = lifecycle.next().await {
    if state == MessageLifecycle::Disposed {
      break;
    }
  }
  assert!(lifecycle.next().await.is_none());
  assert_eq!(receiver.set_auto_unlock(false), Err(MessageError::Disposed));
  assert_eq!(receiver.start(), Err(MessageError::Disposed));
  assert_eq!(
    incoming(receiver.watch()).next().await,
    Some(Err(MessageError::Disposed))
  );
  assert_eq!(
    incoming(receiver.receive()).next().await,
    Some(Err(MessageError::Disposed))
  );
  assert!(receiver.event_store().has_event(&event.id));
}

#[tokio::test]
async fn legacy_inbox_pulls_one_read_at_a_time_retries_failures_and_validates_owners() {
  let pool = Arc::new(FakePool::default());
  let mut opts = options(pool.clone());
  opts.pubkey = "bad".into();
  assert_eq!(
    LegacyInboxReceiver::new(opts).err(),
    Some(MessageError::InvalidPubkey)
  );
  let mut opts = options(pool.clone());
  opts.decryptor = Some(LegacyMessageDecryptor::new(LegacyMessageDecryptorOptions {
    pubkey: signer(3).public_key(),
    ..Default::default()
  }));
  assert_eq!(
    LegacyInboxReceiver::new(opts).err(),
    Some(MessageError::SignerMismatch)
  );
  let receiver = LegacyInboxReceiver::new(options(pool)).unwrap();
  let a = dm(2, 1, 10, "a").await;
  let b = dm(1, 2, 20, "b").await;
  let malformed = signed(
    2,
    4,
    30,
    "clear",
    vec![vec!["p".into(), receiver.pubkey().into()]],
  )
  .await;
  for ev in [&a, &b, &malformed] {
    receiver.event_store().add(ev.clone()).unwrap();
  }
  let mut stream = receiver.read_inbox(Default::default());
  // The receiver preserves the store's filter order, including outbound mail.
  let mut unlocked = 0;
  for expected in receiver.event_store().get_by_filters(&receiver.filters()) {
    let result = stream.next().await.unwrap().unwrap();
    if expected == malformed {
      let LegacyReadResult::Failed { failure, event } = result else {
        panic!()
      };
      assert_eq!(event, malformed);
      assert_eq!(failure.code, LegacyMessageFailureCode::InvalidMessage);
    } else {
      assert_eq!(result, LegacyReadResult::Success(expected));
      unlocked += 1;
    }
    assert_eq!(
      receiver.decryptor().state(&[a.clone(), b.clone()]).unlocked,
      unlocked
    );
  }
  assert_eq!(unlocked, 2);
  assert!(stream.next().await.is_none());
  let attempts = receiver
    .retry_failed(Default::default())
    .try_collect::<Vec<_>>()
    .await
    .unwrap();
  assert_eq!(attempts.len(), 1);
  assert_eq!(
    receiver.retry("missing", Default::default()).await,
    Err(MessageError::NotLoaded)
  );
  receiver.unlock(Some(&a)).await.unwrap();
  receiver.unlock(None).await.unwrap();
  let cancelled = CancellationToken::new();
  cancelled.cancel();
  let opts = MessageOperationOptions { signal: cancelled };
  assert_eq!(
    receiver.unlock_with_options(None, opts.clone()).await,
    Err(MessageError::Cancelled)
  );
  assert_eq!(
    receiver.retry_failed(opts).next().await,
    Some(Err(MessageError::Cancelled))
  );
  receiver.dispose();
  assert_eq!(
    receiver.read_inbox(Default::default()).next().await,
    Some(Err(MessageError::Disposed))
  );
  assert_eq!(
    receiver.retry_failed(Default::default()).next().await,
    Some(Err(MessageError::Disposed))
  );
  assert_eq!(
    receiver.retry("x", Default::default()).await,
    Err(MessageError::Disposed)
  );
  assert_eq!(receiver.unlock(None).await, Err(MessageError::Disposed));
}

#[tokio::test]
async fn legacy_conversation_receiver_restricts_history_and_viewport_to_its_peer() {
  let pool = Arc::new(FakePool::default());
  let inbox = LegacyInboxReceiver::new(options(pool.clone())).unwrap();
  let peer = signer(2).public_key();
  let receiver =
    LegacyConversationReceiver::new(LegacyConversationReceiverOptions::new(peer.clone(), &inbox))
      .unwrap();
  assert_eq!(receiver.correspondent, peer);
  let a = dm(2, 1, 10, "a").await;
  let b = dm(1, 2, 20, "b").await;
  let c = dm(3, 1, 15, "c").await;
  let d = dm(2, 1, 21, "d").await;
  pool
    .history
    .lock()
    .extend([a.clone(), b.clone(), c.clone(), d.clone()]);
  let history = receiver
    .load_history(LegacyMessageHistoryOptions {
      since: Some(10),
      until: Some(20),
      ..Default::default()
    })
    .await
    .unwrap();
  assert!(history.done);
  assert_eq!(history.mailboxes.len(), 2);
  assert_eq!(history.loaded, 2);
  assert_eq!(
    inbox.event_store().get_timeline(&receiver.filters()),
    [b.clone(), a.clone()]
  );
  assert_eq!(
    rx::first_value_from(receiver.last_message()).await.unwrap(),
    Some(b.clone())
  );
  let all = receiver
    .read_messages(Default::default())
    .try_collect::<Vec<_>>()
    .await
    .unwrap();
  assert_eq!(all.len(), 2);
  assert_eq!(inbox.decryptor().plaintext(&a.id).as_deref(), Some("a"));
  assert_eq!(
    receiver.unlock(Some(&c)).await,
    Err(MessageError::InvalidMessage)
  );
  assert_eq!(
    receiver.retry(&c.id, Default::default()).await,
    Err(MessageError::NotLoaded)
  );
  assert!(
    receiver
      .create_timeline_loader(TimelineLoaderOptions {
        limit: 0,
        ..Default::default()
      })
      .is_err()
  );
  let loader = receiver.create_timeline_loader(Default::default()).unwrap();
  assert!(
    rx::first_value_from(loader.status())
      .await
      .unwrap()
      .is_empty()
  );
  let mut loaded = incoming(loader.load(TimelineWindow::new(1, 21)));
  let item = timeout(Duration::from_secs(4), loaded.next())
    .await
    .unwrap()
    .unwrap()
    .unwrap();
  assert_ne!(item.id, c.id);
  let mut progress = incoming(receiver.sync(Default::default()));
  let _ = timeout(Duration::from_secs(4), progress.next())
    .await
    .unwrap()
    .unwrap()
    .unwrap();
  receiver.stop();
  while loaded.next().await.is_some() {}
  while progress.next().await.is_some() {}
  receiver.dispose();
  assert_eq!(
    incoming(loader.load(TimelineWindow::new(1, 21)))
      .next()
      .await,
    Some(Err(MessageError::Disposed))
  );
  assert_eq!(
    receiver.create_timeline_loader(Default::default()).err(),
    Some(MessageError::Disposed)
  );
  assert_eq!(
    receiver.load_history(Default::default()).await,
    Err(MessageError::Disposed)
  );
  assert!(!inbox.is_disposed());
}

struct DelayedCache;
#[async_trait::async_trait]
impl EncryptedContentCache for DelayedCache {
  async fn get_item(&self, _: &str) -> Result<Option<String>, ContentError> {
    futures_util::future::pending().await
  }
  async fn set_item(&self, _: &str, _: &str) -> Result<(), ContentError> {
    Ok(())
  }
}

#[tokio::test]
async fn cache_hydration_of_the_last_message_is_lazy_scoped_and_preserves_partial_success() {
  let pool = Arc::new(FakePool::default());
  let mut opts = options(pool.clone());
  let read = Arc::new(Mutex::new(Vec::new()));
  let event = dm(2, 1, 1, "last").await;
  let cache = {
    let event = event.clone();
    let read = read.clone();
    Arc::new(move |filters: Vec<Filter>| {
      read.lock().push(filters);
      loaders::values(vec![
        CacheEmission::Event(event.clone()),
        CacheEmission::Release,
      ])
    })
  };
  opts.cache_request = Some(cache);
  opts.decryption_cache = Some(Arc::new(DelayedCache));
  opts.timeout = Duration::from_millis(12);
  let inbox = LegacyInboxReceiver::new(opts).unwrap();
  let receiver = LegacyConversationReceiver::new(LegacyConversationReceiverOptions::new(
    signer(2).public_key(),
    &inbox,
  ))
  .unwrap();
  let errors = Arc::new(Mutex::new(Vec::new()));
  let recorded = errors.clone();
  let _errors = receiver.errors().subscribe_with_callback(
    move |error| {
      recorded.lock().push(error);
    },
    drop,
  );
  let mut last = rx::latest(receiver.last_message());
  assert!(read.lock().is_empty());
  let found = timeout(Duration::from_secs(2), async {
    while let Some(value) = last.next().await {
      if value.is_some() {
        return value;
      }
    }
    None
  })
  .await
  .unwrap();
  assert_eq!(found, Some(event.clone()));
  assert_eq!(read.lock()[0].len(), 2);
  assert!(read.lock()[0].iter().all(|f| f.limit == Some(1)));
  eventually(|| !errors.lock().is_empty()).await;
  assert_eq!(errors.lock()[0].error, MessageError::Timeout);
  assert!(pool.reads.lock().is_empty());
  receiver.dispose();
  assert!(last.next().await.is_none());
  inbox.start().unwrap();
  eventually(|| pool.updates.receiver_count() == 2).await;
  assert!(
    rx::first_value_from(inbox.cache_error())
      .await
      .unwrap()
      .is_none()
  );
  inbox.dispose();
}

#[tokio::test]
async fn legacy_receiver_reports_cache_and_live_failures_while_remaining_mailboxes_continue() {
  let pool = Arc::new(FakePool::default());
  let mut opts = options(pool.clone());
  opts.cache_request = Some(Arc::new(|_| {
    rx::throw_error(LoaderError::Request("failure".into()))
  }));
  pool.failures.lock().push_back(MessageError::Relay);
  let receiver = LegacyInboxReceiver::new(opts).unwrap();
  let errors = Arc::new(Mutex::new(Vec::new()));
  let recorded = errors.clone();
  let _errors = receiver.errors().subscribe_with_callback(
    move |error| {
      recorded.lock().push(error);
    },
    drop,
  );
  receiver.start().unwrap();
  eventually(|| errors.lock().len() >= 2).await;
  assert!(
    rx::first_value_from(receiver.cache_error())
      .await
      .unwrap()
      .is_some()
  );
  assert!(errors.lock().iter().any(
    |e| e.mailbox == Some(LegacyMailbox::Incoming) || e.mailbox == Some(LegacyMailbox::Outgoing)
  ));
  eventually(|| pool.updates.receiver_count() == 1).await;
  let cancelled = CancellationToken::new();
  cancelled.cancel();
  assert_eq!(
    receiver
      .load_history(LegacyMessageHistoryOptions {
        signal: cancelled,
        ..Default::default()
      })
      .await,
    Err(MessageError::Cancelled)
  );
  receiver.dispose();
  let mut empty = options(pool.clone());
  empty.fallback_relays.clear();
  let receiver = LegacyInboxReceiver::new(empty).unwrap();
  receiver.start().unwrap();
  let progress = timeout(
    Duration::from_secs(3),
    receiver.load_history(Default::default()),
  )
  .await
  .unwrap()
  .unwrap();
  assert_eq!(progress.loaded, 0);
  receiver.stop();
}

#[tokio::test]
async fn receiver_auth_callbacks_scope_manual_and_automatic_approval_to_the_account() {
  let pool = Arc::new(FakePool::default());
  let mut opts = options(pool);
  opts.auto_auth = true;
  opts.auth_options.on_auth_required = Some(Arc::new(|_| Box::pin(async { Ok(()) })));
  let receiver = LegacyInboxReceiver::new(opts).unwrap();
  let url = "wss://auth.test/";
  let context = RelayAuthContext {
    relay: None,
    url: url.into(),
    challenge: None,
    request: ClientMessage::Req {
      id: "a".into(),
      filters: vec![],
    },
    requirement: AuthRequirement::Any,
    missing_pubkeys: None,
    reason: "auth".into(),
    signal: CancellationToken::new(),
  };
  let auth = receiver.auth_options().on_auth_required.unwrap();
  let mut requests = rx::latest(receiver.auth_requests());
  assert!(requests.next().await.unwrap().is_empty());
  let signal = context.signal.clone();
  let (result, _) = tokio::join!(biased;auth(context),async{
    assert!(receiver.has_auth_request(url));
    assert_eq!(receiver.current_auth_requests().len(),1);
    assert_eq!(receiver.authenticate(url).await,Err(MessageError::NoAuthRequest));
    assert_eq!(receiver.authenticate_all().await.unwrap().len(),1);
    signal.cancel();
  });
  assert!(result.is_ok());
  assert!(!receiver.has_auth_request(url));
  receiver.dispose();
  assert_eq!(
    receiver.authenticate(url).await,
    Err(MessageError::Disposed)
  );
  assert_eq!(
    receiver.authenticate_all().await,
    Err(MessageError::Disposed)
  );
}

#[derive(Default)]
struct ReconcilingPool {
  filters: Mutex<Vec<Filter>>,
}
#[async_trait::async_trait]
impl MessagePool for ReconcilingPool {
  fn request(&self, _: Vec<String>, _: Vec<Filter>) -> Rx<Event, MessageError> {
    rx::throw_error(MessageError::Relay)
  }
  fn subscription(&self, _: Vec<String>, _: Vec<Filter>) -> Rx<Event, MessageError> {
    rx::try_cold(futures_util::stream::empty)
  }
  async fn publish(&self, _: Vec<String>, _: Event) -> Result<(), MessageError> {
    Ok(())
  }
  fn sync_methods(self: Arc<Self>, _: &EventStore) -> loaders::SyncLoaderMethods {
    let mut methods = loaders::SyncLoaderMethods::new(|_, _, _| loaders::values(vec![]));
    methods.get_supported = Arc::new(|_| loaders::values(vec![Some(vec![77])]));
    methods.sync = Some(Arc::new(move |_, filter, options| {
      assert!(matches!(
        options.receive_filter,
        Some(loaders::SyncReceiveFilter::Sync)
      ));
      self.filters.lock().push(filter);
      loaders::values(vec![])
    }));
    methods
  }
  async fn authenticate(
    &self,
    _: &str,
    owner: Arc<dyn Signer>,
    _: CancellationToken,
  ) -> Result<(), MessageError> {
    assert_eq!(
      owner.get_public_key().await.unwrap(),
      signer(1).public_key()
    );
    Ok(())
  }
}

#[tokio::test]
async fn legacy_history_keeps_nip77_mailbox_filters_and_auth_callbacks_propagate_rejections() {
  let pool = Arc::<ReconcilingPool>::default();
  let mut opts = options(Arc::new(FakePool::default()));
  opts.pool = pool.clone();
  opts.auto_auth = true;
  let receiver = LegacyInboxReceiver::new(opts.clone()).unwrap();
  let progress = receiver
    .load_history(LegacyMessageHistoryOptions {
      since: Some(100),
      ..Default::default()
    })
    .await
    .unwrap();
  assert!(progress.done);
  {
    let filters = pool.filters.lock();
    assert_eq!(filters.len(), 2);
    assert!(
      filters
        .iter()
        .all(|f| f.kinds.as_deref() == Some(&[4]) && f.since == Some(100))
    );
    assert!(filters.iter().any(|f| {
      f.tags
        .get("#p")
        .is_some_and(|keys| keys == std::slice::from_ref(&opts.pubkey))
    }));
    assert!(
      filters
        .iter()
        .any(|f| f.authors.as_deref() == Some(std::slice::from_ref(&opts.pubkey)))
    );
  }
  let ctx = RelayAuthContext {
    relay: None,
    url: "wss://approval.test/".into(),
    challenge: Some("one".into()),
    request: ClientMessage::Req {
      id: "a".into(),
      filters: vec![],
    },
    requirement: AuthRequirement::Any,
    missing_pubkeys: None,
    reason: "auth".into(),
    signal: CancellationToken::new(),
  };
  receiver.auth_options().on_auth_required.unwrap()(ctx.clone())
    .await
    .unwrap();
  assert!(receiver.current_auth_requests().is_empty());
  opts.auth_options.on_auth_required =
    Some(Arc::new(|_| Box::pin(async { Err("app declined".into()) })));
  let declined = LegacyInboxReceiver::new(opts).unwrap();
  assert_eq!(
    declined.auth_options().on_auth_required.unwrap()(ctx).await,
    Err("app declined".into())
  );
  assert!(declined.current_auth_requests().is_empty());
}

#[tokio::test]
async fn legacy_conversation_cache_windows_live_lookback_and_followed_relay_sets_remain_scoped() {
  let pool = Arc::new(FakePool::default());
  let mut opts = options(pool.clone());
  opts.history_span = 3600;
  let event = dm(2, 1, 145, "cached").await;
  let recorded = Arc::new(Mutex::new(Vec::new()));
  let windows = recorded.clone();
  let cached = event.clone();
  opts.cache_request = Some(Arc::new(move |filters| {
    windows.lock().push(filters);
    loaders::values(vec![
      CacheEmission::Event(cached.clone()),
      CacheEmission::Release,
    ])
  }));
  let inbox = LegacyInboxReceiver::new(opts).unwrap();
  let chat = LegacyConversationReceiver::new(LegacyConversationReceiverOptions::new(
    signer(2).public_key(),
    &inbox,
  ))
  .unwrap();
  let before = unix_now();
  chat.start().unwrap();
  eventually(|| pool.updates.receiver_count() == 2).await;
  assert!(recorded.lock().is_empty());
  assert!(pool.reads.lock().iter().all(|read| {
    read.live
      && read.filters[0]
        .since
        .is_some_and(|since| since >= before - 3600 && since <= unix_now() - 3600)
  }));
  chat.stop();
  eventually(|| pool.updates.receiver_count() == 0).await;
  let loader = chat
    .create_timeline_loader(TimelineLoaderOptions {
      prefetch: Some(0),
      ..Default::default()
    })
    .unwrap();
  let session = loader
    .load(TimelineWindow::new(135, 155))
    .subscribe_with_callback(drop, drop);
  eventually(|| chat.event_store().has_event(&event.id)).await;
  assert_eq!(
    rx::first_value_from(chat.messages()).await.unwrap(),
    [event]
  );
  for filter in recorded.lock().iter().flatten() {
    assert_eq!(filter.kinds.as_deref(), Some([4].as_slice()));
    assert_eq!(filter.limit, Some(100));
    assert!(filter.until.is_some_and(|until| until <= 155));
    if filter.tags["#p"][0] == chat.pubkey() {
      assert_eq!(filter.authors.as_ref().unwrap()[0], chat.correspondent);
    } else {
      assert_eq!(filter.authors.as_ref().unwrap()[0], chat.pubkey());
    }
  }
  drop(session);
  pool.reads.lock().clear();
  let syncing = chat
    .sync(LegacyMessageHistoryOptions {
      since: Some(100),
      until: Some(200),
      ..Default::default()
    })
    .subscribe_with_callback(drop, drop);
  let count = || {
    pool
      .reads
      .lock()
      .iter()
      .filter(|read| read.relays == ["wss://fallback.test/"])
      .count()
  };
  eventually(|| count() >= 2).await;
  let original = count();
  chat
    .event_store()
    .add(
      signed(
        1,
        10050,
        200,
        "",
        vec![
          vec!["relay".into(), "wss://fallback.test".into()],
          vec!["relay".into(), "wss://added.test".into()],
        ],
      )
      .await,
    )
    .unwrap();
  eventually(|| {
    pool
      .reads
      .lock()
      .iter()
      .any(|read| read.relays == ["wss://added.test/"])
  })
  .await;
  assert_eq!(count(), original);
  chat.stop();
  drop(syncing);
}
