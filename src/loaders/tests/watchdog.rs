use super::*;
use crate::relay::protocol::{
  AuthPhaseGate, AuthRequirement, ClientMessage, RelayAuthContext, RelayAuthHandler,
};
use crate::store::EventStore;
use tokio_util::sync::CancellationToken;

const RELAY: &str = "wss://slow.test/";

fn context() -> RelayAuthContext {
  RelayAuthContext {
    relay: None,
    url: RELAY.into(),
    challenge: Some("challenge".into()),
    request: ClientMessage::Req {
      id: "subscription".into(),
      filters: vec![Filter::default()],
    },
    requirement: AuthRequirement::Pubkeys(vec!["alice".to_owned()]),
    missing_pubkeys: Some(vec!["alice".to_owned()]),
    reason: "auth-required: sign in".into(),
    signal: CancellationToken::new(),
  }
}

fn settings() -> SyncLoadRequest {
  let mut request = SyncLoadRequest::new(vec![RELAY.to_owned()], Filter::default());
  request.timeout = Some(Duration::from_millis(20));
  request.method_options.auth.wait_for_auth = AuthRequirement::Pubkeys(vec!["alice".into()]);
  request.method_options.auth.auth_retries = 2;
  request.method_options.auth.auth_timeout = Some(Duration::from_millis(100));
  request
}

fn synchronize(methods: SyncLoaderMethods, request: SyncLoadRequest) -> SyncLoaderResult {
  create_sync_loader(SyncLoaderOptions::new(methods, EventStore::unverified())).load(request)
}

fn supported(sync: SyncSyncMethod) -> SyncLoaderMethods {
  let mut methods = SyncLoaderMethods::new(|_, _, _| panic!("unexpected request fallback"));
  methods.get_supported = Arc::new(|_| values(vec![Some(vec![77])]));
  methods.sync = Some(sync);
  methods
}

fn check_handler(options: SyncMethodOptions) -> RelayAuthHandler {
  assert_eq!(options.auth.wait_for_auth, context().requirement);
  assert_eq!(options.auth.auth_retries, 2);
  assert_eq!(options.auth.auth_timeout, Some(Duration::from_millis(100)));
  options.auth.on_auth_required.unwrap()
}

#[tokio::test(start_paused = true)]
async fn auth_handlers_forward_context_and_suspend_progress_through_the_relay_verdict() {
  for (slow, post, handler) in [(40, 0, true), (0, 40, true), (0, 40, false)] {
    let calls = Arc::<AtomicUsize>::default();
    let mut request = settings();
    if handler {
      let count = calls.clone();
      request.method_options.auth.on_auth_required = Some(Arc::new(move |actual| {
        count.fetch_add(1, Ordering::SeqCst);
        assert_eq!(actual.url, RELAY);
        assert_eq!(actual.challenge.as_deref(), Some("challenge"));
        assert_eq!(actual.missing_pubkeys, context().missing_pubkeys);
        assert_eq!(actual.requirement, context().requirement);
        assert_eq!(actual.reason, context().reason);
        assert!(!actual.signal.is_cancelled());
        Box::pin(async move {
          if slow != 0 {
            tokio::time::sleep(Duration::from_millis(slow)).await;
          }
          Ok(())
        })
      }));
    }
    let methods = supported(Arc::new(move |_, _, options| {
      let auth = check_handler(options);
      rx::try_cold(move || {
        let auth = auth.clone();
        stream::once(async move {
          auth(context()).await.unwrap();
          if post != 0 {
            tokio::time::sleep(Duration::from_millis(post)).await;
          }
          Ok(event("reply", 1).into())
        })
      })
    }));
    let run = synchronize(methods, request);
    let elapsed = Instant::now();
    let (events, status) = tokio::join!(collect(run.events), collect(run.status));
    assert_eq!(events, [event("reply", 1)]);
    assert_eq!(
      status.last().unwrap().relays[RELAY].state,
      SyncRelayState::Complete
    );
    assert_eq!(elapsed.elapsed(), Duration::from_millis(40));
    assert_eq!(calls.load(Ordering::SeqCst), usize::from(handler));
  }
}

#[tokio::test(start_paused = true)]
async fn a_fallback_reuses_the_wrapped_auth_handler_and_gets_a_fresh_progress_budget() {
  let recorded = Arc::new(Mutex::new(None));
  let saved = recorded.clone();
  let mut methods = supported(Arc::new(move |_, _, options| {
    let handler = options.auth.on_auth_required.unwrap();
    drop(handler(context()));
    *saved.lock() = Some(handler);
    rx::throw_error(LoaderError::Request("transport".into()))
  }));
  methods.request = Arc::new(move |_, _, options| {
    let handler = options.auth.on_auth_required.unwrap();
    assert!(Arc::ptr_eq(recorded.lock().as_ref().unwrap(), &handler));
    assert_eq!(options.auth.auth_timeout, None);
    assert_eq!(options.auth.auth_retries, 2);
    assert_eq!(options.auth.wait_for_auth, context().requirement);
    assert!(!options.auth.gate.unwrap().active());
    never()
  });
  let mut request = settings();
  request.method_options.auth.auth_timeout = None;
  let elapsed = Instant::now();
  let status = collect(synchronize(methods, request).status).await;
  let last = &status.last().unwrap().relays[RELAY];
  assert_eq!(last.error, Some(LoaderError::Timeout));
  assert_eq!(
    last.fallback_reason,
    Some(LoaderError::Request("transport".into()))
  );
  assert_eq!(elapsed.elapsed(), Duration::from_millis(20));
}

#[tokio::test(start_paused = true)]
async fn overlapping_auth_windows_end_once_and_progress_resets_the_full_deadline() {
  for progress in [false, true] {
    let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
    let mut source = Subject::<Event, LoaderError>::shared();
    let work = source.clone().into_cloneable_boxed();
    let methods = SyncLoaderMethods::new(move |_, _, options| {
      assert!(sender.try_send(options).is_ok());
      work.clone()
    });
    let mut request = settings();
    request.timeout = Some(Duration::from_millis(100));
    request.method_options.auth.auth_timeout = Some(Duration::from_millis(50));
    let run = synchronize(methods, request);
    let task = tokio::spawn(collect(run.status));
    let options = receiver.recv().await.unwrap();
    let auth = options.auth.on_auth_required.unwrap();
    let gate = options.auth.gate.unwrap();
    let start = Instant::now();
    advance(Duration::from_millis(30)).await;
    auth(context()).await.unwrap();
    advance(Duration::from_millis(10)).await;
    auth(context()).await.unwrap();
    advance(Duration::from_millis(30)).await;
    assert!(gate.active());
    if progress {
      let _ = source.on_next(event("authenticated", 1));
      settle().await;
      assert!(!gate.active());
    }
    let status = task.await.unwrap();
    let last = &status.last().unwrap().relays[RELAY];
    assert_eq!(last.state, SyncRelayState::Error);
    assert_eq!(last.error, Some(LoaderError::Timeout));
    assert_eq!(last.count, usize::from(progress));
    assert_eq!(
      start.elapsed(),
      Duration::from_millis(if progress { 170 } else { 160 })
    );
    assert!(!gate.active());
  }
}

#[tokio::test(start_paused = true)]
async fn auth_expiry_unblocks_silent_readers_and_late_handlers_cannot_reopen_cancelled_work() {
  for disabled in [false, true] {
    let gate = AuthPhaseGate::new();
    let retained = Arc::new(Mutex::new(None));
    let pending = retained.clone();
    let methods = SyncLoaderMethods::new(move |_, _, options| {
      let handler = check_handler(options);
      if disabled {
        *pending.lock() = Some(handler(context()));
      } else {
        drop(handler(context()));
      }
      never()
    });
    let mut request = settings();
    request.method_options.auth.gate = Some(gate.clone());
    if disabled {
      request.timeout = None;
    }
    let run = synchronize(methods, request);
    let start = Instant::now();
    let status = open(run.status);
    settle().await;
    assert!(gate.active());
    if disabled {
      drop(status);
      settle().await;
      assert!(!gate.active());
      let late = retained.lock().take().unwrap();
      late.await.unwrap();
      advance(Duration::from_secs(30)).await;
    } else {
      let final_status = status.try_collect::<Vec<_>>().await.unwrap();
      assert_eq!(
        final_status.last().unwrap().relays[RELAY].error,
        Some(LoaderError::Timeout)
      );
      assert_eq!(start.elapsed(), Duration::from_millis(120));
    }
    assert!(!gate.active());
  }
}

#[tokio::test(start_paused = true)]
async fn progress_closes_auth_before_a_late_handler_settles_without_rearming() {
  let mut pending = Subject::<Event, LoaderError>::shared();
  let output = pending.clone().into_cloneable_boxed();
  let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
  let mut request = settings();
  let auth = request.method_options.auth.clone();
  request.method_options.auth.on_auth_required =
    Some(Arc::new(move |_| Box::pin(async { Ok(()) })));
  let methods = SyncLoaderMethods::new(move |_, _, options| {
    let callback = check_handler(options.clone());
    assert_eq!(auth.auth_retries, options.auth.auth_retries);
    assert!(
      sender
        .try_send((callback(context()), options.auth.gate.unwrap()))
        .is_ok()
    );
    output.clone()
  });
  let status = tokio::spawn(collect(synchronize(methods, request).status));
  let (pending_auth, gate) = receiver.recv().await.unwrap();
  assert!(gate.active());
  let _ = pending.on_next(event("authenticated", 1));
  settle().await;
  assert!(!gate.active());
  pending_auth.await.unwrap();
  assert!(!gate.active());
  let elapsed = Instant::now();
  let statuses = status.await.unwrap();
  assert_eq!(
    statuses.last().unwrap().relays[RELAY].error,
    Some(LoaderError::Timeout)
  );
  assert_eq!(elapsed.elapsed(), Duration::from_millis(20));
}

#[tokio::test(start_paused = true)]
async fn progress_only_messages_extend_the_deadline_and_only_received_events_are_returned() {
  let mut source = Subject::<SyncResult, LoaderError>::shared();
  let input = source.clone().into_cloneable_boxed();
  let mut methods = supported(Arc::new(move |_, _, _| input.clone()));
  let fallback = Arc::new(AtomicUsize::default());
  let starts = fallback.clone();
  methods.request = Arc::new(move |_, _, _| {
    starts.fetch_add(1, Ordering::SeqCst);
    values(vec![])
  });
  let mut request = settings();
  request.timeout = Some(Duration::from_millis(100));
  let run = synchronize(methods, request);
  let mut events = open(run.events);
  settle().await;
  advance(Duration::from_millis(80)).await;
  for _ in 0..10_000 {
    let _ = source.on_next(SyncResult::RelayFailed {
      from: "other".into(),
      error: LoaderError::Timeout,
    });
  }
  settle().await;
  advance(Duration::from_millis(99)).await;
  settle().await;
  assert_eq!(fallback.load(Ordering::SeqCst), 0);
  advance(Duration::from_millis(1)).await;
  assert_eq!(events.next().await, None);
  assert_eq!(fallback.load(Ordering::SeqCst), 1);
}

#[derive(Clone, Default)]
struct LogSpy {
  extensions: Arc<Mutex<Vec<String>>>,
  messages: Arc<Mutex<Vec<String>>>,
}

impl LoaderLogger for LogSpy {
  fn extend(&self, namespace: &str) -> LoaderLog {
    self.extensions.lock().push(namespace.into());
    Arc::new(self.clone())
  }
  fn log(&self, args: &[crate::logger::LogValue<'_>]) {
    if let crate::logger::LogValue::String(message) = args[0] {
      self.messages.lock().push(message.to_string());
    }
  }
}

#[tokio::test]
async fn sync_derives_a_single_request_logger_per_relay_even_when_negentropy_succeeds() {
  let audit = LogSpy::default();
  let methods = supported(Arc::new(|_, _, _| values(vec![event("one", 1).into()])));
  let mut options = SyncLoaderOptions::new(methods, EventStore::unverified());
  options.logger = Some(Arc::new(audit.clone()));
  let loader = create_sync_loader(options);
  assert_eq!(audit.extensions.lock().as_slice(), ["sync-loader"]);
  let run = loader.load(settings());
  assert_eq!(audit.extensions.lock().len(), 2);
  assert_eq!(collect(run.events).await, [event("one", 1)]);
  let path = audit.extensions.lock();
  assert_eq!(path.len(), 6);
  assert_eq!(path[1].len(), 4);
  assert_eq!(path[2..5], [RELAY, "request", "backward"]);
  assert_eq!(path[5].len(), 8);
  assert_eq!(audit.messages.lock().as_slice(), ["Loading from %s via %s"]);
}

#[tokio::test(start_paused = true)]
async fn disabled_progress_limits_are_inert_and_oversized_first_deadlines_fail() {
  for first_timeout in [Duration::ZERO, Duration::MAX] {
    let source = paginated_sync_loader(
      Arc::new(|_, _, _| never()),
      RELAY,
      Filter::default(),
      PaginatedSyncLoaderOptions {
        first_timeout: Some(first_timeout),
        ..Default::default()
      },
    );
    let result = read(source).next().await;
    assert_eq!(
      result,
      Some(Err(if first_timeout.is_zero() {
        LoaderError::Timeout
      } else {
        LoaderError::Invalid("first_timeout")
      }))
    );
  }
  let source = negentropy_loader(
    Arc::new(|_, _, _| values(vec![event("ok", 2).into()])),
    RELAY,
    Filter::default(),
    NegentropyLoaderOptions {
      timeout: None,
      ..Default::default()
    },
  );
  assert_eq!(collect(source).await, [event("ok", 2)]);
}

#[tokio::test(start_paused = true)]
async fn simultaneous_auth_handlers_keep_the_gate_closed_to_timeouts_until_both_settle() {
  let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
  let methods = SyncLoaderMethods::new(move |_, _, options| {
    assert!(sender.try_send(options).is_ok());
    never()
  });
  let run = synchronize(methods, settings());
  let task = tokio::spawn(collect(run.status));
  let options = receiver.recv().await.unwrap();
  let gate = options.auth.gate.clone().unwrap();
  let callback = check_handler(options);
  let first = callback(context());
  let second = callback(context());
  first.await.unwrap();
  advance(Duration::from_secs(5)).await;
  settle().await;
  assert!(gate.active());
  assert!(!task.is_finished());
  second.await.unwrap();
  let start = Instant::now();
  let statuses = task.await.unwrap();
  assert_eq!(start.elapsed(), Duration::from_millis(120));
  assert_eq!(
    statuses.last().unwrap().relays[RELAY].error,
    Some(LoaderError::Timeout)
  );
  assert!(!gate.active());
}

#[tokio::test]
async fn timeline_reports_relay_failures_through_the_callers_logger() {
  let messages = LogSpy::default();
  let loader = create_timeline_loader(
    |_, _| rx::throw_error(LoaderError::Request("offline".into())),
    vec![RELAY.into()],
    Filter::default(),
    TimelineLoaderOptions {
      logger: Some(Arc::new(messages.clone())),
      ..Default::default()
    },
  )
  .unwrap();
  assert!(
    collect(loader.load(TimelineWindow::new(0, 100)))
      .await
      .is_empty()
  );
  assert_eq!(
    messages.messages.lock().as_slice(),
    ["Timeline request failed"]
  );
  assert!(messages.extensions.lock().is_empty());
}
