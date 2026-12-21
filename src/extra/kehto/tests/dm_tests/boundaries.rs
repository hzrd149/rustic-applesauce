use super::*;

#[tokio::test]
async fn dm_preparation_cache_is_fifo_scoped_and_preserves_a_replacement_after_late_failure() {
  async fn prepare(
    cache: &DmPreparationCache<i32>,
    request: &DmSendRequest,
    window: Option<&str>,
    result: KehtoResult<i32>,
    gate: Option<ApprovalSignal>,
  ) -> KehtoResult<i32> {
    cache
      .prepare(request, window, || async move {
        if let Some(gate) = gate {
          gate.cancelled().await;
        }
        result
      })
      .await
  }
  let cache = DmPreparationCache::default();
  let mut req = send("first");
  for n in [1, 2] {
    assert_eq!(prepare(&cache, &req, None, Ok(n), None).await, Ok(n));
  }
  req.client_message_id = Some("id".into());
  assert_eq!(
    prepare(&cache, &req, Some("a"), Err(KehtoError::Denied), None).await,
    Err(KehtoError::Denied)
  );
  assert_eq!(prepare(&cache, &req, Some("a"), Ok(1), None).await, Ok(1));
  assert_eq!(prepare(&cache, &req, Some("b"), Ok(2), None).await, Ok(2));
  assert_eq!(prepare(&cache, &req, Some("a"), Ok(3), None).await, Ok(1));
  let mut changed = req.clone();
  changed.content = "second".into();
  assert!(
    prepare(&cache, &changed, Some("a"), Ok(1), None)
      .await
      .is_err()
  );
  changed.content = req.content.clone();
  changed.recipients.push("carol".into());
  assert!(
    prepare(&cache, &changed, Some("a"), Ok(1), None)
      .await
      .is_err()
  );
  for i in 0..99 {
    let mut m = req.clone();
    m.client_message_id = Some(i.to_string());
    assert_eq!(prepare(&cache, &m, None, Ok(1), None).await, Ok(1));
  }
  assert_eq!(prepare(&cache, &req, Some("b"), Ok(1), None).await, Ok(2));
  assert_eq!(prepare(&cache, &req, Some("a"), Ok(3), None).await, Ok(3));
  let gate = ApprovalSignal::new();
  let error = prepare(
    &cache,
    &req,
    None,
    Err(KehtoError::Closed),
    Some(gate.clone()),
  );
  tokio::pin!(error);
  assert!(error.as_mut().now_or_never().is_none());
  cache.clear();
  assert_eq!(prepare(&cache, &req, None, Ok(1), None).await, Ok(1));
  gate.cancel();
  assert_eq!(error.await, Err(KehtoError::Closed));
  assert_eq!(prepare(&cache, &req, None, Ok(4), None).await, Ok(1));
}

struct FaultyProtocol(u8);

#[async_trait]
impl DmProtocolSession for FaultyProtocol {
  fn owner_pubkey(&self) -> &str {
    OWNER
  }
  async fn discover(
    &self,
    _: &DmSendRequest,
    _: &DmOperationContext,
  ) -> KehtoResult<DmProtocolAvailability> {
    Ok(support())
  }
  fn messages(&self, _: DmReadContext) -> Rx<DmProtocolMessage, KehtoError> {
    rx::empty().with_error_type().into_cloneable_boxed()
  }
  async fn prepare_send(
    &self,
    _: &DmSendRequest,
    context: &DmOperationContext,
  ) -> KehtoResult<DmPreparedSend> {
    if self.0 == 0 {
      return Err(KehtoError::Denied);
    }
    if self.0 <= 2 {
      context.signal.cancel();
    }
    let preview = (self.0 == 1).then(|| message("preview", OWNER, 1));
    Ok(DmPreparedSend::new(preview, || async {
      let mut sent = message("sent", OWNER, 2);
      sent.participants = vec![OWNER.into(), "other".into()];
      Ok(sent)
    }))
  }
}

#[tokio::test(start_paused = true)]
async fn dm_router_rechecks_cancellation_and_the_actual_publication_recipients() {
  for fault in 0..4 {
    let session = Arc::new(FaultyProtocol(fault));
    let protocol = DmProtocolAdapter::new("x", configured(Some(session.clone() as DmSession)));
    let mut options = config(vec![protocol]);
    options.route_send = use_protocol("x");
    let adapter = create_multi_protocol_dm_adapter(options).unwrap();
    let error = adapter.send(send("data")).await.unwrap_err();
    match fault {
      0 => assert_eq!(error, KehtoError::Denied),
      1 | 2 => assert!(error.to_string().contains("Account changed")),
      _ => assert!(error.to_string().contains("recipients")),
    }
    session.dispose();
    adapter.close();
  }
  let session = Session::new();
  let mut options = config(vec![session.protocol("x")]);
  options.route_send = Arc::new(|_| Box::pin(async { Err(KehtoError::Denied) }));
  let denied = create_multi_protocol_dm_adapter(options.clone()).unwrap();
  assert_eq!(denied.send(send("data")).await, Err(KehtoError::Denied));
  options.route_send = Arc::new(|_| Box::pin(std::future::pending()));
  let adapter = create_multi_protocol_dm_adapter(options).unwrap();
  assert_eq!(adapter.send(send("data")).await, Err(KehtoError::Timeout));
  assert_eq!(session.sent.load(Ordering::Relaxed), 0);
  adapter.unsubscribe("absent");
  adapter.close();
  assert!(adapter.send(send("data")).await.is_err());
}

#[tokio::test]
async fn dm_native_direct_ids_round_trip_and_reject_non_utf8_escapes() {
  let session = Session::new();
  let mut incoming = message("first", PEER, 1);
  incoming.conversation = Some(DmProtocolConversation {
    kind: DmConversationKind::Direct,
    id: "contact".into(),
  });
  session.history.lock().push(incoming);
  let mut options = config(vec![session.protocol("native")]);
  options.route_send = use_protocol("native");
  let adapter = create_multi_protocol_dm_adapter(options).unwrap();
  let rows = adapter
    .messages(DmQuery {
      conversation_id: Some("direct:native:contact".into()),
      ..Default::default()
    })
    .await
    .unwrap()
    .messages;
  assert_eq!(rows[0].conversation_id, "direct:native:contact");
  for id in ["direct:%FF:contact", "group:native:%E0"] {
    let mut request = send("invalid");
    request.conversation_id = Some(id.into());
    assert!(adapter.send(request).await.is_err());
  }
  assert!(session.requests.lock().is_empty());
  adapter.close();
}

#[derive(Default)]
struct BrokenAdapter(u8);
#[async_trait]
impl DmAdapter for BrokenAdapter {
  async fn status(&self) -> KehtoResult<DmStatus> {
    Ok(DmStatus {
      available: self.0 != 0,
      owner_pubkey: (self.0 > 1).then(|| OWNER.to_owned()),
      ..Default::default()
    })
  }
  async fn conversations(&self, _: DmQuery) -> KehtoResult<DmConversations> {
    if self.0 == 2 {
      Err(KehtoError::Closed)
    } else {
      Ok(Default::default())
    }
  }
  async fn messages(&self, _: DmQuery) -> KehtoResult<DmMessages> {
    Ok(Default::default())
  }
  async fn send(&self, _: DmSendRequest) -> KehtoResult<DmMessage> {
    Err(KehtoError::Denied)
  }
  async fn subscribe(&self, _: DmQuery, deliver: DmReceiver) -> KehtoResult<String> {
    if self.0 == 4 {
      return Err(KehtoError::NoRelays);
    }
    deliver(DmMessage {
      id: "first".into(),
      conversation_id: "missing".into(),
      sender_pubkey: PEER.into(),
      created_at: 1,
      content: "orphan".into(),
      status: DmMessageStatus::Received,
    });
    Ok("live".into())
  }
  fn unsubscribe(&self, id: &str) {
    assert_eq!(id, "live");
  }
}

#[tokio::test]
async fn dm_adapter_rejects_missing_owners_or_conversation_context_and_reports_backend_failures() {
  for id in 0..5 {
    let backend = Arc::new(BrokenAdapter(id));
    let protocol =
      create_dm_adapter_protocol(DmAdapterProtocolOptions::new("broken", backend.clone()));
    let session = first(protocol.session.clone(), Duration::from_secs(2))
      .await
      .unwrap();
    if id <= 1 {
      assert!(session.is_none());
    } else {
      let session = session.unwrap();
      let context = DmOperationContext::default();
      let live = session.messages(DmReadContext {
        operation: context.clone(),
        history: false,
      });
      let result = rx::first_value_from(live).await.unwrap_err();
      let expected = match id {
        2 => KehtoError::Closed,
        3 => KehtoError::Invalid("DM adapter did not provide conversation participants"),
        _ => KehtoError::NoRelays,
      };
      assert_eq!(result, rx::ValueError::Source(expected));
      let prepared = session
        .prepare_send(&send("hello"), &context)
        .await
        .unwrap();
      assert_eq!(prepared.publish().await, Err(KehtoError::Denied));
    }
    assert!(
      backend
        .messages(Default::default())
        .await
        .unwrap()
        .messages
        .is_empty()
    );
    protocol.close();
    backend.close();
  }
}

#[tokio::test]
async fn dm_rejects_invalid_signer_pubkeys_and_duplicate_protocol_names_before_sending() {
  let (mut ctx, pool, _, _) = fixture();
  ctx.decrypt = true;
  ctx.account = configured(Some(KehtoAccount {
    pubkey: "invalid".into(),
    signer: signer(1),
  }));
  for protocol in [
    create_legacy_message_protocol(&ctx),
    create_wrapped_message_protocol(&ctx),
  ] {
    assert!(
      first(protocol.session.clone(), ctx.timeout)
        .await
        .unwrap()
        .is_none()
    );
    protocol.close();
  }
  let session = Session::new();
  let config = config(vec![session.protocol("dup"), session.protocol("dup")]);
  assert!(create_kehto_dm_service(&ctx, Some(config)).is_err());
  assert!(pool.published.lock().is_empty());
}

#[tokio::test]
async fn dm_adapter_releases_finite_and_orphaned_subscriptions_without_an_explicit_close() {
  let session = Session::new();
  let active = BehaviorSubject::shared(Some(session.clone() as DmSession));
  let protocol = DmProtocolAdapter::new("x", active.clone().into_cloneable_boxed());
  let mut options = config(vec![protocol]);
  options.capacity = Capacity::new(1).unwrap();
  let dm = create_multi_protocol_dm_adapter(options).unwrap();
  dm.subscribe(Default::default(), Arc::new(drop))
    .await
    .unwrap();
  wait_until(|| session.loads.load(Ordering::Relaxed) == 1).await;
  let finished = ApprovalSignal::new();
  let marker = finished.clone();
  *session.reader.lock() = Some(Arc::new(move |_| {
    let signal = marker.clone();
    rx::never()
      .with_error_type()
      .do_finally(move || signal.cancel())
      .into_cloneable_boxed()
  }));
  tokio::time::timeout(Duration::from_secs(2), async {
    while dm.subscribe(Default::default(), Arc::new(drop)).await == Err(KehtoError::Saturated) {
      tokio::task::yield_now().await;
    }
  })
  .await
  .unwrap();
  wait_until(|| session.loads.load(Ordering::Relaxed) >= 2).await;
  drop(dm);
  tokio::time::timeout(Duration::from_secs(2), finished.cancelled())
    .await
    .unwrap();
}

#[test]
fn dm_history_does_not_hang_if_its_worker_runtime_stops_before_reading() {
  let session = Session::new();
  let dm = create_multi_protocol_dm_adapter(config(vec![session.protocol("x")])).unwrap();
  let load = dm.messages(Default::default());
  tokio::pin!(load);
  let runtime = || {
    tokio::runtime::Builder::new_current_thread()
      .enable_all()
      .build()
      .unwrap()
  };
  runtime().block_on(async { assert!(load.as_mut().now_or_never().is_none()) });
  assert_eq!(runtime().block_on(load), Err(KehtoError::Closed));
  session.history.lock().push(message("retry", PEER, 1));
  assert_eq!(
    runtime()
      .block_on(dm.messages(DmQuery {
        conversation_id: Some(DIRECT.into()),
        ..Default::default()
      }))
      .unwrap()
      .messages
      .len(),
    1
  );
}

#[tokio::test]
async fn dm_live_subscriptions_listen_to_all_hot_sources_before_returning_the_id() {
  let mut subjects: Vec<Subject<DmProtocolMessage, KehtoError>> = Vec::new();
  let mut protocols = Vec::new();
  for protocol in ["left", "right"] {
    let source = Subject::shared();
    subjects.push(source.clone());
    let session = Session::new();
    *session.reader.lock() = Some(Arc::new(move |_| source.clone().into_cloneable_boxed()));
    protocols.push(session.protocol(protocol));
  }
  let adapter = create_multi_protocol_dm_adapter(config(protocols)).unwrap();
  let received = Arc::new(Mutex::new(Vec::new()));
  let log = received.clone();
  let query = DmQuery {
    conversation_id: Some(String::new()),
    ..Default::default()
  };
  let id = adapter
    .subscribe(query, Arc::new(move |row| log.lock().push(row.id)))
    .await
    .unwrap();
  for source in &mut subjects {
    let _ = source.on_next(message("now", PEER, 1));
  }
  wait_until(|| received.lock().len() == 2).await;
  received.lock().sort();
  assert_eq!(received.lock().as_slice(), ["left:now", "right:now"]);
  adapter.unsubscribe(&id);
}
