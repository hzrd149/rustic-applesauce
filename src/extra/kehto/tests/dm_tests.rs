use super::*;
use std::sync::atomic::AtomicBool;

const OWNER: &str = "alice";
const PEER: &str = "bob";
const DIRECT: &str = "direct:alice,bob";

fn send(content: &str) -> DmSendRequest {
  DmSendRequest {
    content: content.into(),
    recipients: vec![PEER.into()],
    ..Default::default()
  }
}

fn message(id: &str, sender: &str, time: u64) -> DmProtocolMessage {
  DmProtocolMessage {
    id: id.into(),
    content: id.into(),
    sender_pubkey: sender.into(),
    created_at: time,
    participants: vec![OWNER.into(), PEER.into()],
    status: if sender == OWNER {
      DmMessageStatus::Sent
    } else {
      DmMessageStatus::Received
    },
    conversation: None,
  }
}

fn support() -> DmProtocolAvailability {
  DmProtocolAvailability {
    can_send: true,
    support: DmProtocolSupport::Supported,
    ..Default::default()
  }
}

type Behavior = Arc<dyn Fn(DmReadContext) -> Rx<DmProtocolMessage, KehtoError> + Send + Sync>;

struct Session {
  owner: String,
  support: Mutex<DmProtocolAvailability>,
  history: Mutex<Vec<DmProtocolMessage>>,
  reader: Mutex<Option<Behavior>>,
  loads: AtomicUsize,
  sent: Arc<AtomicUsize>,
  requests: Mutex<Vec<(DmSendRequest, Option<String>)>>,
  prepare_gate: ApprovalSignal,
  fail: Arc<AtomicBool>,
  slow: AtomicBool,
  preview: Mutex<Option<DmProtocolMessage>>,
  disposed: AtomicUsize,
}

impl Session {
  fn new() -> Arc<Self> {
    Self::owned(OWNER)
  }
  fn owned(owner: &str) -> Arc<Self> {
    let prepare_gate = ApprovalSignal::new();
    prepare_gate.cancel();
    Arc::new(Self {
      owner: owner.into(),
      support: Mutex::new(support()),
      history: Default::default(),
      reader: Default::default(),
      loads: AtomicUsize::new(0),
      sent: Default::default(),
      requests: Default::default(),
      prepare_gate,
      fail: Default::default(),
      slow: AtomicBool::new(false),
      preview: Default::default(),
      disposed: AtomicUsize::new(0),
    })
  }
  fn protocol(self: &Arc<Self>, id: &str) -> DmProtocolAdapter {
    let session = self.clone();
    DmProtocolAdapter::new(id, configured(Some(self.clone() as DmSession)))
      .with_close(move || session.dispose())
  }
}

#[async_trait]
impl DmProtocolSession for Session {
  fn owner_pubkey(&self) -> &str {
    &self.owner
  }
  async fn discover(
    &self,
    _request: &DmSendRequest,
    _context: &DmOperationContext,
  ) -> KehtoResult<DmProtocolAvailability> {
    if self.slow.load(Ordering::Relaxed) {
      std::future::pending::<()>().await;
    }
    Ok(self.support.lock().clone())
  }
  fn messages(&self, context: DmReadContext) -> Rx<DmProtocolMessage, KehtoError> {
    self.loads.fetch_add(1, Ordering::Relaxed);
    if let Some(read) = &*self.reader.lock() {
      return read(context);
    }
    let stored = self.history.lock().clone();
    rx::try_cold(move || futures_util::stream::iter(stored.clone().into_iter().map(Ok)))
  }
  async fn prepare_send(
    &self,
    request: &DmSendRequest,
    context: &DmOperationContext,
  ) -> KehtoResult<DmPreparedSend> {
    self
      .requests
      .lock()
      .push((request.clone(), context.window_id.clone()));
    self.prepare_gate.cancelled().await;
    let mut preview = message("sent", OWNER, 10);
    preview.participants = request
      .recipients
      .iter()
      .cloned()
      .chain([self.owner.clone()])
      .collect();
    preview.content = request.content.clone();
    preview.conversation = request
      .conversation_id
      .as_ref()
      .map(|id| DmProtocolConversation {
        id: id.clone(),
        kind: DmConversationKind::Group,
      });
    let preview = self.preview.lock().clone().unwrap_or(preview);
    let fail = self.fail.clone();
    let sent = self.sent.clone();
    Ok(DmPreparedSend::new(Some(preview.clone()), move || {
      sent.fetch_add(1, Ordering::Relaxed);
      std::future::ready(if fail.load(Ordering::Relaxed) {
        Err(KehtoError::Denied)
      } else {
        Ok(preview.clone())
      })
    }))
  }
  fn dispose(&self) {
    self.disposed.fetch_add(1, Ordering::Relaxed);
  }
}

fn config(protocols: Vec<DmProtocolAdapter>) -> KehtoDmOptions {
  KehtoDmOptions {
    protocols,
    operation_timeout: Duration::from_secs(3),
    routing_timeout: Duration::from_millis(100),
    ..Default::default()
  }
}

#[tokio::test]
async fn functional_dm_routes_respect_support_fallback_incoming_direction_and_abort() {
  let mut context = DmRoutingContext::default();
  let selected = default_dm_router();
  assert!(selected(context.clone()).await.is_err());
  context.protocols.insert("nip04".into(), support());
  assert_eq!(selected(context.clone()).await.unwrap(), "nip04");
  context.protocols.insert("nip17".into(), support());
  assert_eq!(selected(context.clone()).await.unwrap(), "nip17");
  assert!(
    use_wrapped_fallback()(context.clone())
      .await
      .unwrap()
      .is_none()
  );
  context.protocols.get_mut("nip17").unwrap().has_fallback = true;
  assert_eq!(
    use_wrapped_fallback()(context.clone())
      .await
      .unwrap()
      .as_deref(),
    Some("nip17")
  );
  let previous = DmRoutingMessage {
    protocol: "nip04".into(),
    sender_pubkey: OWNER.into(),
    id: "a".into(),
    created_at: 2,
  };
  context.last_message = Some(previous.clone());
  context.last_incoming_message = Some(DmRoutingMessage {
    protocol: "nip17".into(),
    sender_pubkey: PEER.into(),
    ..previous
  });
  assert_eq!(selected(context.clone()).await.unwrap(), "nip04");
  let incoming = use_last_message_protocol(LastMessageProtocolOptions {
    direction: DmDirection::Incoming,
  });
  assert_eq!(incoming(context.clone()).await.unwrap().unwrap(), "nip17");
  context.protocols.get_mut("nip04").unwrap().can_send = false;
  assert_eq!(selected(context.clone()).await.unwrap(), "nip17");
  assert_eq!(
    use_protocol("custom")(context.clone()).await.unwrap(),
    "custom"
  );
  let abort: DmRouteRule = Arc::new(|context| {
    Box::pin(async move {
      context.signal.cancel();
      Ok(Some("nip04".into()))
    })
  });
  assert_eq!(
    first_matching_route(vec![abort])(context.clone()).await,
    Err(KehtoError::Revoked)
  );
  assert_eq!(selected(context).await, Err(KehtoError::Revoked));
}

#[tokio::test]
async fn dm_adapter_rejects_duplicate_ids_mixed_owners_and_unavailable_sessions() {
  let empty = create_dm_options(config(vec![])).unwrap().adapter;
  assert!(!empty.status().await.unwrap().available);
  assert!(
    empty
      .conversations(Default::default())
      .await
      .unwrap()
      .conversations
      .is_empty()
  );
  assert!(empty.send(send("no")).await.is_err());
  assert!(
    empty
      .subscribe(Default::default(), Arc::new(drop))
      .await
      .is_err()
  );
  empty.close();
  assert_eq!(empty.status().await.unwrap(), DmStatus::default());
  assert_eq!(
    empty.messages(Default::default()).await,
    Err(KehtoError::Closed)
  );
  let a = Session::new();
  let b = Session::owned("mallory");
  assert!(create_multi_protocol_dm_adapter(config(vec![a.protocol("")])).is_err());
  assert!(
    create_multi_protocol_dm_adapter(config(vec![a.protocol("a"), b.protocol("a")])).is_err()
  );
  let mixed =
    create_multi_protocol_dm_adapter(config(vec![a.protocol("a"), b.protocol("b")])).unwrap();
  assert!(mixed.status().await.is_err());
  let closed = a.protocol("c");
  closed.close();
  closed.close();
  assert!(
    first(closed.session.clone(), Duration::from_millis(50))
      .await
      .unwrap()
      .is_none()
  );
  let no_owner = create_multi_protocol_dm_adapter(config(vec![closed])).unwrap();
  assert!(!no_owner.status().await.unwrap().available);
}

#[tokio::test]
async fn dm_merges_pages_namespaces_collisions_and_routes_by_the_latest_incoming_message() {
  let wrapped = Session::new();
  let custom = Session::new();
  wrapped.history.lock().push(message("a", OWNER, 5));
  custom
    .history
    .lock()
    .extend([message("a", PEER, 1), message("z", PEER, 5)]);
  let mut options = config(vec![
    wrapped.protocol("nip17"),
    custom.protocol("custom:id"),
  ]);
  options.get_window_id = Some(Arc::new(|| Some("frame".into())));
  let dm = create_multi_protocol_dm_adapter(options).unwrap();
  let status = dm.status().await.unwrap();
  assert_eq!(status.implementations, ["nip17", "custom:id"]);
  assert_eq!(status.owner_pubkey.as_deref(), Some(OWNER));
  assert!(status.available);
  let page = dm.conversations(Default::default()).await.unwrap();
  assert_eq!(page.conversations.len(), 1);
  assert_eq!(page.conversations[0].id, DIRECT);
  assert_eq!(page.conversations[0].unread, 2);
  assert_eq!(page.conversations[0].updated_at, 5);
  let mut query = DmQuery {
    conversation_id: Some(DIRECT.into()),
    limit: Some(1),
    ..Default::default()
  };
  let first_page = dm.messages(query.clone()).await.unwrap();
  assert_eq!(first_page.messages[0].id, "custom%3Aid:a");
  assert_eq!(first_page.cursor.as_deref(), Some("1"));
  query.cursor = first_page.cursor;
  query.limit = Some(10);
  let next = dm.messages(query).await.unwrap();
  assert_eq!(next.messages[0].id, "nip17:a");
  assert_eq!(next.messages[1].id, "custom%3Aid:z");
  assert_eq!(wrapped.loads.load(Ordering::Relaxed), 1);
  let result = dm.send(send("continue")).await.unwrap();
  assert_eq!(result.id, "custom%3Aid:sent");
  assert_eq!(custom.requests.lock()[0].1.as_deref(), Some("frame"));
  assert_eq!(result.conversation_id, DIRECT);
  assert_eq!(
    dm.send(DmSendRequest::default())
      .await
      .unwrap_err()
      .to_string(),
    "Invalid recipients"
  );
  let mut invalid = send("wrong peers");
  invalid.conversation_id = Some("direct:alice,mallory".into());
  assert!(dm.send(invalid.clone()).await.is_err());
  invalid.conversation_id = Some("group:missing:test".into());
  assert!(dm.send(invalid).await.is_err());
  dm.close();
  dm.close();
  assert_eq!(custom.disposed.load(Ordering::Relaxed), 1);
  assert_eq!(wrapped.disposed.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn dm_preserves_native_conversation_ids_and_does_not_publish_ineligible_previews() {
  let custom = Session::new();
  let wrapped = Session::new();
  let mut group = message("m:1", PEER, 1);
  group.conversation = Some(DmProtocolConversation {
    id: "group /one".into(),
    kind: DmConversationKind::Group,
  });
  custom.history.lock().push(group.clone());
  let mut second = group.clone();
  second.conversation.as_mut().unwrap().id = "two".into();
  custom.history.lock().push(second);
  let mut opts = config(vec![wrapped.protocol("nip17"), custom.protocol("custom")]);
  opts.route_send = first_matching_route(vec![
    use_last_message_protocol(LastMessageProtocolOptions {
      direction: DmDirection::Incoming,
    }),
    use_protocol_when_supported("custom"),
  ]);
  let dm = create_multi_protocol_dm_adapter(opts).unwrap();
  let conversations = dm
    .conversations(Default::default())
    .await
    .unwrap()
    .conversations;
  let id = "group:custom:group%20%2Fone";
  assert_eq!(conversations.len(), 2);
  assert_eq!(conversations[0].id, id);
  assert_eq!(conversations[1].id, "group:custom:two");
  let page = dm
    .messages(DmQuery {
      conversation_id: Some(id.into()),
      ..Default::default()
    })
    .await
    .unwrap();
  assert_eq!(page.messages[0].id, "custom:group%20%2Fone:m%3A1");
  let mut request = send("continue");
  request.conversation_id = Some(id.into());
  let sent = dm.send(request.clone()).await.unwrap();
  assert_eq!(sent.conversation_id, id);
  assert_eq!(
    custom.requests.lock()[0].0.conversation_id.as_deref(),
    Some("group /one")
  );
  assert!(wrapped.requests.lock().is_empty());
  *custom.preview.lock() = Some(message("wrong", OWNER, 2));
  assert!(dm.send(request.clone()).await.is_err());
  request.conversation_id = None;
  request.recipients.push("carol".into());
  assert!(dm.send(request.clone()).await.is_err());
  assert_eq!(custom.sent.load(Ordering::Relaxed), 1);
  *custom.preview.lock() = None;
  assert_eq!(
    dm.send(request).await.unwrap().conversation_id,
    "group:alice,bob,carol"
  );
  custom.fail.store(true, Ordering::Relaxed);
  assert_eq!(dm.send(send("fail")).await, Err(KehtoError::Denied));
  assert_eq!(wrapped.sent.load(Ordering::Relaxed), 0);
}

#[tokio::test(start_paused = true)]
async fn dm_timeouts_cancel_pending_prepare_and_replace_stale_sessions() {
  let mut stalled = Session::new();
  Arc::get_mut(&mut stalled).unwrap().prepare_gate = ApprovalSignal::new();
  let active = Session::new();
  let mut sessions = BehaviorSubject::shared(Some(stalled.clone() as DmSession));
  let protocol = DmProtocolAdapter::new("nip17", sessions.clone().into_cloneable_boxed());
  let dm = create_multi_protocol_dm_adapter(config(vec![protocol])).unwrap();
  let sending = dm.send(send("pending"));
  tokio::pin!(sending);
  assert!(sending.as_mut().now_or_never().is_none());
  assert_eq!(stalled.requests.lock().len(), 1);
  let _ = sessions.on_next(Some(active.clone() as DmSession));
  assert_eq!(
    sending.await.unwrap_err().to_string(),
    "Account changed or DM service closed"
  );
  assert_eq!(stalled.sent.load(Ordering::Relaxed), 0);
  assert_eq!(dm.send(send("works")).await.unwrap().content, "works");
  let _ = sessions.on_next(Some(stalled.clone() as DmSession));
  assert_eq!(dm.send(send("blocked")).await, Err(KehtoError::Timeout));
  let _ = sessions.on_next(None);
  assert!(!dm.status().await.unwrap().available);
  let mut config = config(vec![stalled.protocol("nip17"), active.protocol("nip04")]);
  stalled.slow.store(true, Ordering::Relaxed);
  let healthy = create_multi_protocol_dm_adapter(config.clone()).unwrap();
  assert_eq!(healthy.send(send("routed")).await.unwrap().id, "nip04:sent");
  config.route_send = use_protocol("missing");
  let invalid = create_multi_protocol_dm_adapter(config.clone()).unwrap();
  assert_eq!(
    invalid.send(send("no")).await.unwrap_err().to_string(),
    "Ineligible DM protocol: missing"
  );
  let signal = Arc::new(Mutex::new(None));
  let captured = signal.clone();
  config.route_send = Arc::new(move |context| {
    *captured.lock() = Some(context.signal);
    Box::pin(std::future::pending())
  });
  let blocked = create_multi_protocol_dm_adapter(config).unwrap();
  assert_eq!(blocked.send(send("stuck")).await, Err(KehtoError::Timeout));
  assert!(signal.lock().as_ref().unwrap().is_cancelled());
}

#[tokio::test(start_paused = true)]
async fn dm_history_coalesces_pages_keeps_partial_results_and_retries_only_failed_sources() {
  let healthy = Session::new();
  let delayed = Session::new();
  let broken = Session::new();
  healthy.history.lock().push(message("fast", PEER, 1));
  *delayed.reader.lock() = Some(Arc::new(|context| {
    assert!(context.history);
    rx::try_cold(|| {
      async_stream::stream! {
        yield Ok(message("partial",PEER,2));
        tokio::time::sleep(Duration::from_secs(2)).await;
        yield Ok(message("later",PEER,3));
      }
    })
  }));
  *broken.reader.lock() = Some(Arc::new(|_| {
    rx::try_cold(|| futures_util::stream::iter([Err(KehtoError::Denied)]))
  }));
  let failures = Arc::new(Mutex::new(Vec::new()));
  let report = failures.clone();
  let mut options = config(vec![
    healthy.protocol("one"),
    delayed.protocol("two"),
    broken.protocol("three"),
  ]);
  options.on_protocol_error = Some(Arc::new(move |failure| report.lock().push(failure)));
  let dm = create_multi_protocol_dm_adapter(options).unwrap();
  let query = DmQuery {
    conversation_id: Some(DIRECT.into()),
    ..Default::default()
  };
  let (a, b) = tokio::join!(dm.messages(query.clone()), dm.messages(query.clone()));
  assert_eq!(a.as_ref().unwrap().messages.len(), 2);
  assert_eq!(a, b);
  for backend in [&healthy, &delayed, &broken] {
    assert_eq!(backend.loads.load(Ordering::Relaxed), 1);
  }
  assert_eq!(failures.lock()[0].protocol, "three");
  assert_eq!(failures.lock()[0].operation, "history");
  tokio::time::advance(Duration::from_millis(1500)).await;
  tokio::task::yield_now().await;
  assert_eq!(dm.messages(query.clone()).await.unwrap().messages.len(), 3);
  assert_eq!(healthy.loads.load(Ordering::Relaxed), 1);
  assert_eq!(delayed.loads.load(Ordering::Relaxed), 1);
  assert_eq!(broken.loads.load(Ordering::Relaxed), 2);
  healthy.history.lock().push(message("fresh", PEER, 4));
  tokio::time::advance(Duration::from_secs(31)).await;
  assert_eq!(dm.messages(query.clone()).await.unwrap().messages.len(), 4);
  assert_eq!(healthy.loads.load(Ordering::Relaxed), 2);
  let all_failed = create_multi_protocol_dm_adapter(config(vec![broken.protocol("bad")])).unwrap();
  assert_eq!(
    all_failed.messages(query.clone()).await,
    Err(KehtoError::Denied)
  );
  *broken.reader.lock() = Some(Arc::new(|_| rx::try_cold(futures_util::stream::pending)));
  let blocked = create_multi_protocol_dm_adapter(KehtoDmOptions {
    history_wait: Duration::from_secs(10),
    ..config(vec![broken.protocol("slow")])
  })
  .unwrap();
  assert_eq!(
    blocked.messages(query.clone()).await,
    Err(KehtoError::Timeout)
  );
  *broken.reader.lock() = None;
  broken.history.lock().push(DmProtocolMessage::default());
  assert_eq!(
    blocked.messages(query).await.unwrap_err().to_string(),
    "DM message excludes its owner"
  );
}

#[tokio::test(start_paused = true)]
async fn dm_live_merging_retries_independent_sources_and_replays_changed_receipts_once() {
  let healthy = Session::new();
  let failing = Session::new();
  let mut live = Subject::<DmProtocolMessage, KehtoError>::shared();
  let received = live.clone();
  *healthy.reader.lock() = Some(Arc::new(move |context| {
    if context.history {
      rx::try_cold(futures_util::stream::empty)
    } else {
      received.clone().into_cloneable_boxed()
    }
  }));
  let attempts = Arc::new(AtomicUsize::new(0));
  let started = attempts.clone();
  *failing.reader.lock() = Some(Arc::new(move |context| {
    if context.history {
      return rx::try_cold(futures_util::stream::empty);
    }
    if started.fetch_add(1, Ordering::Relaxed) == 0 {
      rx::try_cold(|| futures_util::stream::iter([Err(KehtoError::Closed)]))
    } else {
      rx::try_cold(|| futures_util::stream::iter([Ok(message("recovered", PEER, 1))]))
    }
  }));
  let mut options = config(vec![healthy.protocol("normal"), failing.protocol("fail")]);
  let errors = Arc::new(Mutex::new(Vec::new()));
  let log = errors.clone();
  options.on_protocol_error = Some(Arc::new(move |e| log.lock().push(e.operation)));
  let dm = create_multi_protocol_dm_adapter(options).unwrap();
  let messages = Arc::new(Mutex::new(Vec::new()));
  let log = messages.clone();
  let query = DmQuery {
    conversation_id: Some(DIRECT.into()),
    ..Default::default()
  };
  let id = dm
    .subscribe(
      query.clone(),
      Arc::new(move |message| log.lock().push(message)),
    )
    .await
    .unwrap();
  assert_eq!(id, "dm-1");
  wait_until(|| !errors.lock().is_empty()).await;
  assert_eq!(errors.lock().as_slice(), ["subscribe"]);
  let a = message("a", PEER, 2);
  let _ = live.on_next(a.clone());
  let _ = live.on_next(a.clone());
  let _ = live.on_next(DmProtocolMessage {
    status: DmMessageStatus::Delivered,
    ..a.clone()
  });
  let _ = live.on_next(DmProtocolMessage {
    participants: vec![OWNER.into(), "carol".into()],
    ..message("elsewhere", "carol", 2)
  });
  wait_until(|| messages.lock().len() == 2).await;
  tokio::time::advance(Duration::from_secs(2)).await;
  wait_until(|| messages.lock().len() == 3).await;
  assert_eq!(messages.lock()[2].id, "fail:recovered");
  let cached = dm.messages(query).await.unwrap();
  assert_eq!(cached.messages.len(), 2);
  assert_eq!(cached.messages[1].status, DmMessageStatus::Delivered);
  dm.unsubscribe(&id);
  let _ = live.on_next(message("late", PEER, 5));
  tokio::task::yield_now().await;
  assert_eq!(messages.lock().len(), 3);
  let second = dm
    .subscribe(Default::default(), Arc::new(drop))
    .await
    .unwrap();
  assert_eq!(second, "dm-2");
  dm.close();
  assert!(!dm.status().await.unwrap().available);
}

#[tokio::test]
async fn dm_preparation_cache_is_window_scoped_coalesced_bounded_and_failure_aware() {
  let cache = DmPreparationCache::default();
  let mut request = send("first");
  request.client_message_id = Some("id".into());
  let calls = AtomicUsize::new(0);
  let create = || async {
    let count = calls.fetch_add(1, Ordering::Relaxed);
    tokio::task::yield_now().await;
    Ok(count)
  };
  let (a, b) = tokio::join!(
    cache.prepare(&request, None, create),
    cache.prepare(&request, None, create)
  );
  assert_eq!((a, b), (Ok(0), Ok(0)));
  request.recipients.push(PEER.into());
  assert_eq!(cache.prepare(&request, None, create).await, Ok(0));
  assert_eq!(cache.prepare(&request, Some("window"), create).await, Ok(1));
  request.content = "changed".into();
  assert!(cache.prepare(&request, None, create).await.is_err());
  cache.clear();
  assert_eq!(
    cache
      .prepare(&request, None, || async { Err(KehtoError::Denied) })
      .await,
    Err(KehtoError::Denied)
  );
  assert_eq!(cache.prepare(&request, None, create).await, Ok(2));
  for n in 0..100 {
    let mut entry = request.clone();
    entry.client_message_id = Some(n.to_string());
    cache.prepare(&entry, None, create).await.unwrap();
  }
  assert_eq!(cache.prepare(&request, None, create).await, Ok(103));
  request.client_message_id = None;
  assert_eq!(cache.prepare(&request, None, create).await, Ok(104));
  let error = DmPublicationError {
    protocol_message: message("id", OWNER, 1),
    publications: vec![
      DmPublicationResult {
        recipient: OWNER.into(),
        event_id: "backup".into(),
        accepted: true,
        error: None,
      },
      DmPublicationResult {
        recipient: PEER.into(),
        event_id: "delivery".into(),
        accepted: false,
        error: Some("offline".into()),
      },
    ],
  };
  assert_eq!(
    error.to_string(),
    "DM publication incomplete: 1/2 envelopes accepted"
  );
}

mod cordn {
  mod pending;
  use super::super::cvm_tests::{envelope, read};
  use super::*;
  use serde_json::{Value, json};
  use std::collections::VecDeque;
  const RELAY: &str = "wss://cvm.example.com";

  fn options() -> KehtoCordnCoordinatorOptions {
    KehtoCordnCoordinatorOptions {
      owner_pubkey: signer(1).public_key(),
      coordinator_pubkey: signer(7).public_key(),
      signer: signer(1),
      relays: vec![RELAY.into()],
      timeout_ms: Some(2000),
      verify_event: None,
    }
  }

  type Calls = Arc<Mutex<Vec<(String, Value)>>>;
  fn serve(
    ctx: &KehtoContext,
    pool: &Arc<FakePool>,
    responses: Vec<Value>,
  ) -> (Calls, tokio::task::JoinHandle<()>) {
    let calls = Calls::default();
    let log = calls.clone();
    let ctx = ctx.clone();
    let pool = pool.clone();
    let task = tokio::spawn(async move {
      let mut responses = VecDeque::from(responses);
      let mut index = 0;
      while !responses.is_empty() {
        let (key, sent) = read(&pool, index).await;
        index += 1;
        let result = match sent["method"].as_str().unwrap() {
          "initialize" => json!({"capabilities":{"tools":{}}}),
          "notifications/initialized" => continue,
          "tools/call" => {
            log.lock().push((key.clone(), sent["params"].clone()));
            responses.pop_front().unwrap()
          }
          _ => panic!("unexpected coordinator method"),
        };
        let body = if let Some(error) = result.get("error") {
          json!({"jsonrpc":"2.0","id":sent["id"],"error":error})
        } else {
          json!({"jsonrpc":"2.0","id":sent["id"],"result":result})
        };
        let response = envelope(&key, body, 7).await;
        ctx.event_store.add(response);
      }
    });
    (calls, task)
  }

  #[tokio::test]
  async fn cordn_assigns_authenticated_and_ephemeral_callers_and_retains_independent_cursors() {
    let (ctx, pool, alice, _) = fixture();
    let mut options = options();
    let verified = Arc::new(Mutex::new(HashSet::new()));
    let log = verified.clone();
    options.verify_event = Some(Arc::new(move |event| {
      assert!(log.lock().insert(event.id.clone()));
      verify_event(event)
    }));
    let coordinator = create_cordn_coordinator(&ctx, options).unwrap();
    let results = vec![
      json!({"keyPackages":[{"pk":alice,"kp_ref":"a"}]}),
      json!({}),
      json!({"welcomes":[{"kp_ref":"a","welcome_64":"welcome","at":1,"after":3}]}),
      json!({"keyPackage":{"pk":alice,"kp_ref":"k","event":{"kind":42}}}),
      json!({"keyPackage":null}),
      json!({}),
      json!({}),
      json!({"gid":"one","cursor":4,"at":5}),
      json!({"messages":[{"gid":"one","msg_64":"encrypted","cursor":4,"at":5}]}),
    ];
    let (calls, task) = serve(
      &ctx,
      &pool,
      results
        .into_iter()
        .map(|value| json!({"structuredContent":value}))
        .collect(),
    );
    assert_eq!(coordinator.list_key_packages().await.unwrap()[0].pk, alice);
    coordinator.publish_key_package("k", "blob").await.unwrap();
    let consumed = CordnConsumedWelcome {
      kp_ref: "k".into(),
      at: 12,
    };
    assert_eq!(
      coordinator.fetch_welcomes(&[consumed]).await.unwrap()[0].after,
      Some(3)
    );
    assert_eq!(
      coordinator
        .consume_key_package("id")
        .await
        .unwrap()
        .unwrap()
        .kp_ref,
      "k"
    );
    assert_eq!(
      coordinator.consume_key_package("empty").await.unwrap(),
      None
    );
    coordinator
      .store_welcome(&alice, "k", "hello", Some(6))
      .await
      .unwrap();
    coordinator
      .store_welcome(&alice, "k", "next", None)
      .await
      .unwrap();
    assert_eq!(
      coordinator
        .post_message("one", "data")
        .await
        .unwrap()
        .cursor,
      4
    );
    let groups = [
      CordnGroupQuery {
        gid: "one".into(),
        after: Some(3),
      },
      CordnGroupQuery {
        gid: "two".into(),
        after: None,
      },
    ];
    assert_eq!(
      coordinator.fetch_messages(&groups).await.unwrap()[0].msg_64,
      "encrypted"
    );
    task.await.unwrap();
    {
      let calls = calls.lock();
      let ephemeral = &calls[0].0;
      assert_ne!(*ephemeral, alice);
      for (index, (owner, _)) in calls.iter().enumerate() {
        assert_eq!(
          owner,
          if matches!(index, 1 | 2) {
            &alice
          } else {
            ephemeral
          }
        );
      }
      assert_eq!(
        calls[1].1["arguments"],
        json!({"kp_ref":"k","kp_64":"blob"})
      );
      assert_eq!(calls[2].1["arguments"]["consumed"][0]["at"], 12);
      assert_eq!(calls[5].1["arguments"]["after"], 6);
      assert!(calls[6].1["arguments"].get("after").is_none());
      assert_eq!(calls[8].1["arguments"], json!({"groups":groups}));
      for (_, event) in pool.published.lock().iter() {
        assert!(verified.lock().contains(&event.id));
        assert!(ctx.event_store.has_event(&event.id));
      }
    }
    coordinator.close();
    coordinator.close();
    assert_eq!(
      coordinator.list_key_packages().await,
      Err(KehtoError::Closed)
    );
  }

  #[tokio::test]
  async fn cordn_rejects_malformed_results_and_never_treats_coordinator_errors_as_empty_history() {
    let (ctx, pool, _, _) = fixture();
    let c = create_cordn_coordinator(&ctx, options()).unwrap();
    let responses = vec![
      json!({"structuredContent":{"keyPackages":[{}]}}),
      json!({"structuredContent":{"welcomes":[{"kp_ref":"a","welcome_64":"bad","at":9_007_199_254_740_992_i64}]}}),
      json!({"structuredContent":{"keyPackage":{"pk":"a","kp_ref":"b"}}}),
      json!({"structuredContent":{"gid":"other","cursor":1,"at":2}}),
      json!({"structuredContent":{"messages":[{"gid":"extra","cursor":1,"at":2,"msg_64":"message"}]}}),
      json!({"isError":true,"content":[{"type":"text","text":"failed"},{"type":"text","text":"detail"}]}),
    ];
    let (_, task) = serve(&ctx, &pool, responses);
    assert!(c.list_key_packages().await.is_err());
    assert!(c.fetch_welcomes(&[]).await.is_err());
    assert!(c.consume_key_package("a").await.is_err());
    assert!(c.post_message("group", "x").await.is_err());
    assert!(c.fetch_messages(&[]).await.is_err());
    assert_eq!(
      c.list_key_packages().await.unwrap_err().to_string(),
      "failed\ndetail"
    );
    task.await.unwrap();
    assert_eq!(c.fetch_messages(&[]).await, Err(KehtoError::Closed));
  }

  struct ChangedSigner;
  #[async_trait]
  impl Signer for ChangedSigner {
    fn supports_nip44(&self) -> bool {
      true
    }
    async fn get_public_key(&self) -> Result<String, SignerError> {
      Ok(signer(1).public_key())
    }
    async fn sign_event(&self, mut draft: EventTemplate) -> Result<Event, SignerError> {
      draft.content = "substituted".into();
      signer(1).sign_event(draft).await
    }
  }

  #[tokio::test]
  async fn cordn_rejects_invalid_dependencies_mutated_signatures_and_relay_denials_before_caching()
  {
    let (ctx, pool, _, _) = fixture();
    for invalid in [
      KehtoCordnCoordinatorOptions {
        owner_pubkey: "not-a-key".into(),
        ..options()
      },
      KehtoCordnCoordinatorOptions {
        signer: Arc::new(SlowSigner(true)),
        ..options()
      },
      KehtoCordnCoordinatorOptions {
        relays: vec![],
        ..options()
      },
      KehtoCordnCoordinatorOptions {
        relays: vec!["invalid relay".into()],
        ..options()
      },
      KehtoCordnCoordinatorOptions {
        timeout_ms: Some(0),
        ..options()
      },
    ] {
      assert!(create_cordn_coordinator(&ctx, invalid).is_err());
    }
    for invalid in [
      KehtoCordnCoordinatorOptions {
        owner_pubkey: signer(2).public_key(),
        ..options()
      },
      KehtoCordnCoordinatorOptions {
        signer: Arc::new(ChangedSigner),
        ..options()
      },
      KehtoCordnCoordinatorOptions {
        verify_event: Some(Arc::new(|_| false)),
        ..options()
      },
      KehtoCordnCoordinatorOptions {
        verify_event: Some(Arc::new(|event| event.kind != 21059)),
        ..options()
      },
    ] {
      let c = create_cordn_coordinator(&ctx, invalid).unwrap();
      assert!(c.publish_key_package("id", "payload").await.is_err());
      assert!(pool.published.lock().is_empty());
    }
    let c = create_cordn_coordinator(&ctx, options()).unwrap();
    pool.reject.lock().insert(RELAY.into());
    assert!(c.list_key_packages().await.is_err());
    assert!(!ctx.event_store.has_event(&pool.published.lock()[0].1.id));
  }
}

mod native {
  use super::*;
  use tokio::sync::Notify;

  #[derive(Default)]
  struct Backend {
    closed: AtomicUsize,
    unsubscribed: AtomicUsize,
    requests: Mutex<Vec<DmSendRequest>>,
    messages: Mutex<Option<DmReceiver>>,
    repeat: AtomicUsize,
    delay: AtomicBool,
    delay_send: AtomicBool,
    release: Notify,
  }

  fn row(id: &str, conversation: &str) -> DmMessage {
    DmMessage {
      id: id.into(),
      conversation_id: conversation.into(),
      sender_pubkey: PEER.into(),
      created_at: 1,
      content: "native".into(),
      status: DmMessageStatus::Received,
    }
  }

  #[async_trait]
  impl DmAdapter for Backend {
    async fn status(&self) -> KehtoResult<DmStatus> {
      Ok(DmStatus {
        available: true,
        owner_pubkey: Some(OWNER.into()),
        capabilities: vec!["group".into()],
        ..Default::default()
      })
    }
    async fn conversations(&self, query: DmQuery) -> KehtoResult<DmConversations> {
      let direct = query.cursor.is_none();
      let next = if direct || self.repeat.load(Ordering::Relaxed) == 1 {
        Some("second".into())
      } else {
        None
      };
      let item = DmConversation {
        id: if direct {
          "native".into()
        } else {
          "group:room".into()
        },
        kind: if direct {
          DmConversationKind::Direct
        } else {
          DmConversationKind::Group
        },
        participants: vec![DmParticipant {
          pubkey: PEER.into(),
        }],
        unread: 1,
        updated_at: 1,
      };
      Ok(DmConversations {
        conversations: vec![item],
        cursor: next,
      })
    }
    async fn messages(&self, query: DmQuery) -> KehtoResult<DmMessages> {
      let first = query.cursor.is_none();
      let next = if first || self.repeat.load(Ordering::Relaxed) == 2 {
        Some("next".into())
      } else {
        None
      };
      Ok(DmMessages {
        messages: vec![row(
          if first { "1" } else { "2" },
          query.conversation_id.as_ref().unwrap(),
        )],
        cursor: next,
      })
    }
    async fn send(&self, request: DmSendRequest) -> KehtoResult<DmMessage> {
      self.requests.lock().push(request.clone());
      if self.delay_send.load(Ordering::Relaxed) {
        self.release.notified().await;
      }
      let id = request.conversation_id.as_deref().unwrap_or("new");
      Ok(row("sent", id))
    }
    async fn subscribe(&self, _: DmQuery, receive: DmReceiver) -> KehtoResult<String> {
      *self.messages.lock() = Some(receive);
      if self.delay.load(Ordering::Relaxed) {
        self.release.notified().await;
      }
      Ok("native-sub".into())
    }
    fn unsubscribe(&self, id: &str) {
      assert_eq!(id, "native-sub");
      self.messages.lock().take();
      self.unsubscribed.fetch_add(1, Ordering::Relaxed);
    }
    fn close(&self) {
      self.closed.fetch_add(1, Ordering::Relaxed);
    }
  }

  fn adapter(backend: &Arc<Backend>) -> MultiProtocolDmAdapter {
    let mut options = DmAdapterProtocolOptions::new("native", backend.clone());
    options.discover = Some(Arc::new(|_, _| Box::pin(async { Ok(support()) })));
    let mut config = config(vec![create_dm_adapter_protocol(options)]);
    config.route_send = first_matching_route(vec![use_protocol_when_supported("native")]);
    create_multi_protocol_dm_adapter(config).unwrap()
  }

  #[tokio::test]
  async fn native_adapter_reads_all_pages_and_preserves_group_and_direct_send_targets() {
    let backend = Arc::new(Backend::default());
    let dm = adapter(&backend);
    let list = dm.conversations(Default::default()).await.unwrap();
    assert_eq!(list.conversations.len(), 2);
    assert_eq!(list.conversations[0].id, DIRECT);
    let group = "group:native:group%3Aroom";
    assert_eq!(list.conversations[1].id, group);
    let page = dm
      .messages(DmQuery {
        conversation_id: Some(group.into()),
        ..Default::default()
      })
      .await
      .unwrap();
    assert_eq!(page.messages.len(), 2);
    assert_eq!(page.messages[1].id, "native:group%3Aroom:2");
    let direct = dm.send(send("d")).await.unwrap();
    assert_eq!(direct.conversation_id, DIRECT);
    let request = DmSendRequest {
      conversation_id: Some(group.into()),
      ..send("g")
    };
    let sent = dm.send(request).await.unwrap();
    assert_eq!(sent.conversation_id, group);
    assert_eq!(
      backend.requests.lock()[0].conversation_id.as_deref(),
      Some("native")
    );
    assert_eq!(
      backend.requests.lock()[1].conversation_id.as_deref(),
      Some("group:room")
    );
    dm.close();
    assert_eq!(backend.closed.load(Ordering::Relaxed), 1);
  }

  #[tokio::test]
  async fn native_adapter_bounds_cursor_cycles_and_disallows_unsupported_group_sends() {
    for mode in [1, 2] {
      let service = Arc::new(Backend::default());
      service.repeat.store(mode, Ordering::Relaxed);
      let err = adapter(&service)
        .conversations(Default::default())
        .await
        .unwrap_err();
      assert!(err.to_string().contains("repeated"));
    }
    let backend = Arc::new(Backend::default());
    let mut options = DmAdapterProtocolOptions::new("native", backend.clone());
    options.supports_groups = Some(false);
    options.close_adapter = false;
    let mut config = config(vec![create_dm_adapter_protocol(options)]);
    config.route_send = use_protocol("native");
    let dm = create_multi_protocol_dm_adapter(config).unwrap();
    let mut request = send("native");
    request.recipients.push("carol".into());
    assert!(
      dm.send(request)
        .await
        .unwrap_err()
        .to_string()
        .contains("Ineligible")
    );
    let sent = dm.send(send("new")).await.unwrap();
    assert_eq!(sent.conversation_id, DIRECT);
    dm.close();
    assert_eq!(backend.closed.load(Ordering::Relaxed), 0);
  }

  #[tokio::test]
  async fn native_adapter_invalidates_on_logout_and_cleans_up_late_live_handles() {
    let backend = Arc::new(Backend::default());
    let mut current = BehaviorSubject::shared(Some(backend.clone() as SharedDmAdapter));
    let mut options = DmAdapterProtocolOptions::new("native", backend.clone());
    options.adapter = current.clone().into_cloneable_boxed();
    let protocol = create_dm_adapter_protocol(options);
    let dm = create_multi_protocol_dm_adapter(config(vec![protocol.clone()])).unwrap();
    let delivered = Arc::new(Mutex::new(Vec::new()));
    let log = delivered.clone();
    let id = dm
      .subscribe(
        Default::default(),
        Arc::new(move |message| log.lock().push(message)),
      )
      .await
      .unwrap();
    wait_until(|| backend.messages.lock().is_some()).await;
    backend.messages.lock().as_ref().unwrap()(row("live", "native"));
    wait_until(|| !delivered.lock().is_empty()).await;
    assert_eq!(delivered.lock()[0].id, "native:live");
    dm.unsubscribe(&id);
    wait_until(|| backend.unsubscribed.load(Ordering::Relaxed) == 1).await;
    backend.delay.store(true, Ordering::Relaxed);
    backend.delay_send.store(true, Ordering::Relaxed);
    let mut routing = config(vec![protocol.clone()]);
    routing.route_send = use_protocol("native");
    let router = create_multi_protocol_dm_adapter(routing).unwrap();
    let sending = router.send(send("late"));
    tokio::pin!(sending);
    tokio::select! {
      _=wait_until(|| !backend.requests.lock().is_empty())=>{},
      result=&mut sending=>panic!("send completed before native response {result:?}"),
    }
    assert_eq!(backend.requests.lock().len(), 1);
    dm.subscribe(Default::default(), Arc::new(drop))
      .await
      .unwrap();
    wait_until(|| backend.messages.lock().is_some()).await;
    let _ = current.on_next(None);
    assert!(sending.await.is_err());
    assert!(!dm.status().await.unwrap().available);
    tokio::task::yield_now().await;
    backend.release.notify_one();
    wait_until(|| backend.unsubscribed.load(Ordering::Relaxed) == 2).await;
    let _ = current.on_next(Some(backend.clone() as SharedDmAdapter));
    assert!(
      settle(protocol.session.clone(), Duration::from_secs(2))
        .await
        .is_some()
    );
    dm.close();
    assert_eq!(backend.closed.load(Ordering::Relaxed), 1);
  }
}

mod protocols {
  mod discovery;
  mod encryption;
  use super::*;
  use crate::extra::messages::ndr::{
    MemoryNdrStorage, NdrClientLifecycle, NdrDeliveryState, NdrMessagesClient,
    NdrMessagesClientOptions, NdrTransportContext, StoredNdrMessage,
  };
  use crate::extra::messages::{
    LegacyMessagesClient, LegacyMessagesClientOptions, MessageLifecycle, MessagePool,
  };

  struct Relay {
    events: Mutex<Vec<Event>>,
    updates: Subject<RelayMessage, KehtoError>,
  }
  impl Relay {
    fn new() -> Arc<Self> {
      Arc::new(Self {
        events: Default::default(),
        updates: Subject::shared(),
      })
    }
    fn message_pool(self: &Arc<Self>) -> Arc<dyn MessagePool> {
      Arc::new(KehtoMessagePool(self.clone()))
    }
  }
  #[async_trait]
  impl KehtoPool for Relay {
    fn request(&self, _: Vec<String>, filters: Vec<Filter>) -> Rx<Event, KehtoError> {
      let events = self
        .events
        .lock()
        .iter()
        .filter(|event| filters.iter().any(|f| f.matches(event)))
        .cloned()
        .collect::<Vec<_>>();
      rx::from_iter(events)
        .with_error_type()
        .into_cloneable_boxed()
    }
    fn req(&self, relays: Vec<String>, filters: Vec<Filter>) -> Rx<RelayMessage, KehtoError> {
      let history = self
        .request(relays, filters.clone())
        .map(|event| RelayMessage::Event {
          event,
          from: ALICE.into(),
        });
      let changes=self.updates.clone().filter(move |message|matches!(message,RelayMessage::Event{event,..} if filters.iter().any(|f|f.matches(event))));
      history
        .merge(changes)
        .start_with([RelayMessage::Open])
        .into_cloneable_boxed()
    }
    fn count(&self, _: Vec<String>, _: Vec<Filter>) -> Rx<CountSnapshot, KehtoError> {
      rx::try_cold(futures_util::stream::empty)
    }
    async fn publish(
      &self,
      relays: Vec<String>,
      event: Event,
    ) -> KehtoResult<Vec<PublishResponse>> {
      assert!(verify_event(&event));
      self.events.lock().push(event.clone());
      let _ = self.updates.clone().on_next(RelayMessage::Event {
        event,
        from: ALICE.into(),
      });
      Ok(
        relays
          .into_iter()
          .map(|from| PublishResponse {
            from,
            ok: true,
            message: String::new(),
          })
          .collect(),
      )
    }
  }

  fn enabled() -> DmApprovalOptions {
    DmApprovalOptions {
      approve: Some(Arc::new(|_| Box::pin(async { true }))),
      ..Default::default()
    }
  }
  fn request(peer: &str) -> DmSendRequest {
    DmSendRequest {
      content: "private".into(),
      recipients: vec![peer.into()],
      client_message_id: Some("retry".into()),
      ..Default::default()
    }
  }
  fn mailboxes(ctx: &KehtoContext, alice: &str, bob: &str) {
    for (user, url) in [(alice, ALICE), (bob, IN)] {
      ctx.event_store.add(sample(
        &format!("dm-{user}"),
        user,
        draft(10050, &[&["relay", url]], ""),
      ));
    }
  }

  #[tokio::test(start_paused = true)]
  async fn dm_approval_requires_consent_and_cancels_the_plaintext_prompt() {
    let context = DmOperationContext::default();
    let template = draft(14, &[], "secret");
    assert_eq!(
      approve_message(&Default::default(), template.clone(), &context).await,
      Err(KehtoError::NoApproval)
    );
    let blocked = DmApprovalOptions {
      approve: Some(Arc::new(|_| Box::pin(std::future::pending()))),
      ..Default::default()
    };
    assert_eq!(
      approve_message(&blocked, template.clone(), &context).await,
      Err(KehtoError::Timeout)
    );
    let deny = DmApprovalOptions {
      approve: Some(Arc::new(|_| Box::pin(async { false }))),
      ..Default::default()
    };
    assert_eq!(
      approve_message(&deny, template.clone(), &context).await,
      Err(KehtoError::Denied)
    );
    let cancel = context.signal.clone();
    let changed = DmApprovalOptions {
      approve: Some(Arc::new(move |_| {
        cancel.cancel();
        Box::pin(async { true })
      })),
      ..Default::default()
    };
    assert_eq!(
      approve_message(&changed, template, &context).await,
      Err(KehtoError::Revoked)
    );
  }

  #[tokio::test]
  async fn dm_default_protocols_require_opt_in_and_select_wrapped_before_legacy_inboxes() {
    let (mut context, pool, alice, bob) = fixture();
    assert!(create_kehto_dm_service(&context, None).is_err());
    let windows = Arc::new(Mutex::new(Vec::new()));
    let log = windows.clone();
    context = context.with_approval(move |request| {
      log.lock().push(request);
      async { true }
    });
    context.decrypt = true;
    mailboxes(&context, &alice, &bob);
    let service = create_kehto_dm_service(&context, None).unwrap();
    let dm = &service.adapter;
    assert_eq!(
      dm.status().await.unwrap().implementations,
      ["nip17", "nip04"]
    );
    let mut input = request(&bob);
    input.recipients.push(bob.clone());
    let (a, b) = tokio::join!(
      dm.send_for(input.clone(), Some("first".into())),
      dm.send_for(input.clone(), Some("first".into()))
    );
    let message = a.unwrap();
    assert_eq!(message, b.unwrap());
    assert!(message.id.starts_with("nip17:"));
    assert_eq!(message.content, "private");
    assert_eq!(windows.lock().len(), 1);
    assert_eq!(windows.lock()[0].template.kind, 14);
    assert_eq!(windows.lock()[0].template.tags.len(), 1);
    assert_eq!(windows.lock()[0].window_id.as_deref(), Some("first"));
    assert_eq!(pool.published.lock().len(), 2);
    for (_, wrap) in pool.published.lock().iter() {
      assert_eq!(wrap.kind, 1059);
      assert!(!wrap.content.contains("private"));
      assert!(context.event_store.has_event(&wrap.id));
    }
    let second = dm
      .send_for(input.clone(), Some("second".into()))
      .await
      .unwrap();
    assert_eq!(second.content, "private");
    assert_eq!(windows.lock().len(), 2);
    let page = dm
      .messages(DmQuery {
        conversation_id: Some(message.conversation_id),
        ..Default::default()
      })
      .await
      .unwrap();
    assert!(page.messages.iter().any(|m| m.id == message.id));
    let delivery = Arc::new(Mutex::new(Vec::new()));
    let log = delivery.clone();
    let id = dm
      .subscribe(
        Default::default(),
        Arc::new(move |message| log.lock().push(message)),
      )
      .await
      .unwrap();
    wait_until(|| !delivery.lock().is_empty()).await;
    dm.unsubscribe(&id);
    dm.close();
  }

  #[tokio::test]
  async fn dm_wrapped_incomplete_publication_retries_only_rejected_envelopes() {
    let (ctx, pool, alice, bob) = fixture();
    mailboxes(&ctx, &alice, &bob);
    pool.reject.lock().insert(IN.into());
    let protocol = create_wrapped_message_protocol(&ctx);
    let dm = create_multi_protocol_dm_adapter(config(vec![protocol])).unwrap();
    let input = request(&bob);
    let error = dm.send(input.clone()).await.unwrap_err();
    let KehtoError::DmPublication(error) = error else {
      panic!("expected a publication error: {error}")
    };
    assert_eq!(error.publications.len(), 2);
    let failed = error
      .publications
      .iter()
      .find(|state| !state.accepted)
      .unwrap();
    assert_eq!(failed.recipient, bob);
    assert!(!ctx.event_store.has_event(&failed.event_id));
    pool.reject.lock().clear();
    let result = dm.send(input).await.unwrap();
    assert!(result.id.ends_with(&error.protocol_message.id));
    assert_eq!(pool.published.lock().len(), 3);
    assert_eq!(pool.published.lock()[2].1.id, failed.event_id);
    assert!(ctx.event_store.has_event(&failed.event_id));
  }

  #[tokio::test]
  async fn dm_legacy_protocol_round_trips_ciphertext_and_drops_ineligible_groups() {
    let (ctx, pool, alice, bob) = fixture();
    let protocol = create_legacy_message_protocol(NostrMessageProtocolOptions::from(&ctx));
    let session = first(protocol.session.clone(), Duration::from_secs(2))
      .await
      .unwrap()
      .unwrap();
    let context = DmOperationContext::default();
    assert!(
      session
        .prepare_send(&send("not hex"), &context)
        .await
        .is_err()
    );
    let mut group = request(&bob);
    group.recipients.push(signer(3).public_key());
    assert!(session.prepare_send(&group, &context).await.is_err());
    let discovery = session.discover(&request(&bob), &context).await.unwrap();
    assert!(discovery.can_send);
    assert_eq!(discovery.support, DmProtocolSupport::Supported);
    let mut options = config(vec![protocol]);
    // Give the optional NIP-17 relay lookup time to expire during legacy discovery.
    options.routing_timeout = Duration::from_secs(2);
    let dm = create_multi_protocol_dm_adapter(options).unwrap();
    let message = dm.send(request(&bob)).await.unwrap();
    assert!(message.id.starts_with("nip04:"));
    assert_eq!(message.content, "private");
    let event = pool.published.lock()[0].1.clone();
    assert_eq!(event.kind, 4);
    assert_eq!(
      signer(2)
        .nip04_decrypt(&alice, &event.content)
        .await
        .unwrap(),
      "private"
    );
    let history = dm
      .messages(DmQuery {
        conversation_id: Some(message.conversation_id.clone()),
        ..Default::default()
      })
      .await
      .unwrap();
    assert_eq!(history.messages, [message]);
    let received = Arc::new(Mutex::new(Vec::new()));
    let log = received.clone();
    let id = dm
      .subscribe(
        Default::default(),
        Arc::new(move |message| log.lock().push(message)),
      )
      .await
      .unwrap();
    wait_until(|| !received.lock().is_empty()).await;
    dm.unsubscribe(&id);
    dm.close();
  }

  fn legacy_options(relay: &Arc<Relay>) -> LegacyMessagesClientOptions {
    let mut options = LegacyMessagesClientOptions::new(
      signer(1).public_key(),
      EventStore::new(),
      relay.message_pool(),
    );
    options.fallback_relays = vec![ALICE.into()];
    options.signer = Some(signer(1));
    options.auto_unlock = true;
    options.timeout = Duration::from_millis(100);
    options
  }

  #[tokio::test]
  async fn dm_legacy_client_lifetime_only_disposes_owned_instances() {
    let relay = Relay::new();
    let supplied = LegacyMessagesClient::new(legacy_options(&relay)).unwrap();
    let mut current = BehaviorSubject::shared(Some(supplied.clone()));
    let protocol = create_legacy_message_protocol(LegacyMessageProtocolOptions::Client {
      client: current.clone().into_cloneable_boxed(),
      approval: enabled(),
    })
    .unwrap();
    assert!(
      first(protocol.session.clone(), Duration::from_secs(2))
        .await
        .unwrap()
        .is_none()
    );
    supplied.start().unwrap();
    let session = settle(protocol.session.clone(), Duration::from_secs(2))
      .await
      .unwrap();
    let prepared = session
      .prepare_send(&request(&signer(2).public_key()), &Default::default())
      .await
      .unwrap();
    let sent = prepared.publish().await.unwrap();
    let mut stream = rx::try_bounded(
      session.messages(DmReadContext {
        operation: Default::default(),
        history: false,
      }),
      Capacity::new(16).unwrap(),
    );
    assert_eq!(
      tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .id,
      sent.id
    );
    let _ = current.on_next(None);
    assert!(
      first(protocol.session.clone(), Duration::from_secs(2))
        .await
        .unwrap()
        .is_none()
    );
    protocol.close();
    assert_eq!(
      first(supplied.lifecycle(), Duration::from_secs(1))
        .await
        .unwrap(),
      MessageLifecycle::Running
    );
    supplied.dispose();
    let owned = create_legacy_message_protocol(LegacyMessageProtocolOptions::Owned {
      client_options: Box::new(legacy_options(&relay)),
      approval: enabled(),
    })
    .unwrap();
    let client = settle(owned.client.clone(), Duration::from_secs(2))
      .await
      .unwrap();
    assert!(
      settle(owned.session.clone(), Duration::from_secs(2))
        .await
        .is_some()
    );
    let mut lifecycle = rx::bounded(client.lifecycle(), Capacity::new(4).unwrap());
    assert_eq!(
      lifecycle.next().await.unwrap().unwrap(),
      MessageLifecycle::Running
    );
    owned.close();
    assert_eq!(
      lifecycle.next().await.unwrap().unwrap(),
      MessageLifecycle::Disposed
    );
    assert!(lifecycle.next().now_or_never().is_none());
    assert_eq!(
      first(client.lifecycle(), Duration::from_secs(1)).await,
      Ok(MessageLifecycle::Disposed)
    );
    assert!(client.receiver().is_disposed());
  }

  fn ndr_options(relay: &Arc<Relay>, number: u8) -> NdrMessagesClientOptions {
    let key = signer(number);
    let mut options = NdrMessagesClientOptions::new(
      key.public_key(),
      EventStore::new(),
      relay.message_pool(),
      vec![ALICE.into()],
      Arc::new(MemoryNdrStorage::default()),
    );
    options.signer = Some(key);
    options.lock_name = None;
    options
  }

  async fn register(client: &NdrMessagesClient) {
    client.start().await.unwrap();
    let registration = client.prepare_registration(None).await.unwrap();
    client
      .publish_registration(registration, Some("local"))
      .await
      .unwrap();
  }

  #[tokio::test]
  async fn kehto_ndr_transport_is_the_standalone_factory_without_host_dependencies() {
    let relay = Relay::new();
    let ctx = NdrTransportContext {
      pool: relay.message_pool(),
      event_store: EventStore::new(),
      timeout: None,
    };
    let options = KehtoNdrTransportOptions::new(signer(1).public_key(), vec![ALICE.into()], drop);
    let transport: KehtoNdrTransport = create_ndr_transport(ctx, options).unwrap();
    let events = transport.nostr_fetch(Filter::default()).await.unwrap();
    assert!(events.is_empty());
    transport.dispose();
  }

  #[tokio::test]
  async fn dm_ndr_client_lifecycle_tracks_ready_borrowed_and_owned_instances() {
    let relay = Relay::new();
    let supplied = NdrMessagesClient::new(ndr_options(&relay, 1)).unwrap();
    let mut clients = BehaviorSubject::shared(Some(supplied.clone()));
    let source = NdrClientSource::Client(clients.clone().into_cloneable_boxed());
    let protocol = create_ndr_message_protocol(NdrMessageProtocolOptions::new(source)).unwrap();
    assert!(
      first(protocol.session.clone(), Duration::from_secs(2))
        .await
        .unwrap()
        .is_none()
    );
    supplied.start().await.unwrap();
    let active = settle(protocol.session.clone(), Duration::from_secs(2))
      .await
      .unwrap();
    assert_eq!(active.owner_pubkey(), supplied.pubkey());
    let _ = clients.on_next(Some(supplied.clone()));
    let same = settle(protocol.session.clone(), Duration::from_secs(2))
      .await
      .unwrap();
    assert!(Arc::ptr_eq(&active, &same));
    let _ = clients.on_next(None);
    assert!(
      first(protocol.session.clone(), Duration::from_secs(2))
        .await
        .unwrap()
        .is_none()
    );
    protocol.close();
    assert_eq!(
      first(supplied.lifecycle(), Duration::from_secs(1))
        .await
        .unwrap(),
      NdrClientLifecycle::Ready
    );
    supplied.dispose();
    let owned = NdrClientSource::Owned(Box::new(ndr_options(&relay, 2)));
    let protocol = create_ndr_message_protocol(NdrMessageProtocolOptions::new(owned)).unwrap();
    let client = settle(protocol.client.clone(), Duration::from_secs(2))
      .await
      .unwrap();
    assert!(
      settle(protocol.session.clone(), Duration::from_secs(3))
        .await
        .is_some()
    );
    protocol.close();
    assert_eq!(
      first(client.lifecycle(), Duration::from_secs(1))
        .await
        .unwrap(),
      NdrClientLifecycle::Disposed
    );
  }

  #[tokio::test]
  async fn dm_ndr_rechecks_group_membership_before_publishing_and_reuses_direct_send_results() {
    let relay = Relay::new();
    let alice = NdrMessagesClient::new(ndr_options(&relay, 1)).unwrap();
    let bob = NdrMessagesClient::new(ndr_options(&relay, 2)).unwrap();
    tokio::join!(register(&alice), register(&bob));
    let mut options =
      NdrMessageProtocolOptions::new(NdrClientSource::Client(configured(Some(alice.clone()))));
    options.approval = enabled();
    let protocol = create_ndr_message_protocol(options).unwrap();
    let session = settle(protocol.session.clone(), Duration::from_secs(3))
      .await
      .unwrap();
    let input = request(bob.pubkey());
    let context = DmOperationContext {
      window_id: Some("window".into()),
      ..Default::default()
    };
    assert!(session.discover(&input, &context).await.unwrap().can_send);
    let prepared = session.prepare_send(&input, &context).await.unwrap();
    assert!(prepared.message.is_none());
    let first = prepared.publish().await.unwrap();
    let retry = session
      .prepare_send(&input, &context)
      .await
      .unwrap()
      .publish()
      .await
      .unwrap();
    assert_eq!(first.id, retry.id);
    assert_eq!(first.status, DmMessageStatus::Sent);
    assert_eq!(first.content, "private");
    let group = alice
      .create_group("team", &[bob.pubkey().into()])
      .await
      .unwrap();
    let mut group_request = input.clone();
    group_request.conversation_id = Some(group.id().to_owned());
    let available = session.discover(&group_request, &context).await.unwrap();
    assert_eq!(available.support, DmProtocolSupport::Supported);
    let send = session
      .prepare_send(&group_request, &context)
      .await
      .unwrap();
    let result = send.publish().await.unwrap();
    assert_eq!(result.conversation.unwrap().id, group.id());
    group_request.client_message_id = Some("later".into());
    let prepared = session
      .prepare_send(&group_request, &context)
      .await
      .unwrap();
    let mut mismatch = group_request.clone();
    mismatch.recipients.clear();
    assert!(
      !session
        .discover(&mismatch, &context)
        .await
        .unwrap()
        .can_send
    );
    let mut invalid = input.clone();
    invalid.recipients.clear();
    assert!(session.prepare_send(&invalid, &context).await.is_err());
    invalid = input.clone();
    invalid.conversation_id = Some("unrelated".into());
    assert!(session.prepare_send(&invalid, &context).await.is_err());
    let history = rx::try_bounded(
      session.messages(DmReadContext {
        history: true,
        operation: context.clone(),
      }),
      Capacity::new(32).unwrap(),
    )
    .collect::<Vec<_>>()
    .await;
    assert!(
      history
        .iter()
        .any(|entry| entry.as_ref().is_ok_and(|message| message.id == first.id))
    );
    assert!(history.iter().any(|entry| {
      entry
        .as_ref()
        .is_ok_and(|message| message.conversation.is_some())
    }));
    alice
      .history()
      .remove_group(group.group_id())
      .await
      .unwrap();
    assert!(prepared.publish().await.is_err());
    context.signal.cancel();
    assert!(session.prepare_send(&input, &context).await.is_err());
    alice.dispose();
    bob.dispose();
  }

  #[tokio::test]
  async fn dm_ndr_receipts_change_status_and_repeated_history_changes_are_deduplicated() {
    let relay = Relay::new();
    let client = NdrMessagesClient::new(ndr_options(&relay, 1)).unwrap();
    client.start().await.unwrap();
    let bob = signer(2).public_key();
    let source = NdrClientSource::Client(configured(Some(client.clone())));
    let protocol = create_ndr_message_protocol(NdrMessageProtocolOptions::new(source)).unwrap();
    let session = settle(protocol.session.clone(), Duration::from_secs(2))
      .await
      .unwrap();
    let context = DmOperationContext::default();
    let mut live = rx::try_bounded(
      session.messages(DmReadContext {
        history: false,
        operation: context.clone(),
      }),
      Capacity::new(16).unwrap(),
    );
    assert!(live.next().now_or_never().is_none());
    let row = StoredNdrMessage {
      id: "a".into(),
      conversation_id: bob.clone(),
      content: "read".into(),
      sender: bob.clone(),
      created_at: 10,
      delivery: NdrDeliveryState::Received,
      ..Default::default()
    };
    client.history().add_message(row.clone()).await.unwrap();
    let received = tokio::time::timeout(Duration::from_secs(2), live.next())
      .await
      .unwrap()
      .unwrap()
      .unwrap();
    assert_eq!(received.status, DmMessageStatus::Received);
    client
      .history()
      .add_message(StoredNdrMessage {
        id: "b".into(),
        sender: client.pubkey().into(),
        delivery: NdrDeliveryState::Seen,
        ..row
      })
      .await
      .unwrap();
    let delivered = tokio::time::timeout(Duration::from_secs(2), live.next())
      .await
      .unwrap()
      .unwrap()
      .unwrap();
    assert_eq!(delivered.status, DmMessageStatus::Delivered);
    context.signal.cancel();
    assert!(live.next().await.is_none());
    client.dispose();
  }
}
mod boundaries;
mod resilience;
