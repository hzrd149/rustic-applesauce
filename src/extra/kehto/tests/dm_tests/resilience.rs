use super::*;

#[tokio::test(start_paused = true)]
async fn dm_selection_bounds_slow_discovery_honors_explicit_policy_and_never_retries_another_protocol()
 {
  let custom = Session::new();
  let wrapped = Session::new();
  let mut options = config(vec![custom.protocol("custom"), wrapped.protocol("nip17")]);
  options.route_send = first_matching_route(vec![
    use_protocol_when_supported("custom"),
    use_wrapped_when_advertised(),
  ]);
  let adapter = create_multi_protocol_dm_adapter(options.clone()).unwrap();
  assert!(
    adapter
      .send(send("preferred"))
      .await
      .unwrap()
      .id
      .starts_with("custom:")
  );
  custom.support.lock().support = DmProtocolSupport::Unknown;
  assert!(
    adapter
      .send(send("default"))
      .await
      .unwrap()
      .id
      .starts_with("nip17:")
  );
  custom.slow.store(true, Ordering::Relaxed);
  let start = tokio::time::Instant::now();
  assert!(
    adapter
      .send(send("bounded"))
      .await
      .unwrap()
      .id
      .starts_with("nip17:")
  );
  assert!(start.elapsed() >= options.routing_timeout);
  custom.slow.store(false, Ordering::Relaxed);
  options.route_send = use_protocol("custom");
  let explicit = create_multi_protocol_dm_adapter(options.clone()).unwrap();
  assert!(
    explicit
      .send(send("explicit"))
      .await
      .unwrap()
      .id
      .starts_with("custom:")
  );
  custom.fail.store(true, Ordering::Relaxed);
  assert_eq!(explicit.send(send("error")).await, Err(KehtoError::Denied));
  assert_eq!(wrapped.sent.load(Ordering::Relaxed), 2);
  custom.support.lock().can_send = false;
  assert!(explicit.send(send("unavailable")).await.is_err());
  options.route_send = use_protocol("missing");
  let invalid = create_multi_protocol_dm_adapter(options).unwrap();
  assert!(invalid.send(send("missing")).await.is_err());
  assert_eq!(custom.requests.lock().len(), 3);
  assert_eq!(wrapped.requests.lock().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn dm_stalled_history_and_broken_host_callbacks_cannot_interrupt_a_healthy_protocol() {
  let good = Session::new();
  let slow = Session::new();
  good.history.lock().push(message("ready", PEER, 17));
  *slow.reader.lock() = Some(Arc::new(|_| rx::try_cold(futures_util::stream::pending)));
  let mut options = config(vec![good.protocol("good"), slow.protocol("slow")]);
  options.history_wait = options.operation_timeout * 2;
  let errors = Arc::new(Mutex::new(Vec::new()));
  let log = errors.clone();
  options.on_protocol_error = Some(Arc::new(move |failure| {
    log.lock().push(failure);
    panic!("host diagnostics failed");
  }));
  let dm = create_multi_protocol_dm_adapter(options).unwrap();
  let result = dm
    .messages(DmQuery {
      conversation_id: Some(DIRECT.into()),
      ..Default::default()
    })
    .await
    .unwrap();
  assert_eq!(result.messages.len(), 1);
  assert_eq!(result.messages[0].content, "ready");
  let errors = errors.lock();
  assert_eq!(errors[0].protocol, "slow");
  assert_eq!(errors[0].error, KehtoError::Timeout);
}

#[tokio::test]
async fn dm_callback_failure_releases_capacity_and_terminates_the_source() {
  let session = Session::new();
  let stopped = ApprovalSignal::new();
  let signal = stopped.clone();
  *session.reader.lock() = Some(Arc::new(move |_| {
    let signal = signal.clone();
    rx::try_cold(|| {
      async_stream::stream! {
        yield Ok(message("incoming",PEER,1));
        std::future::pending::<()>().await;
      }
    })
    .do_finally(move || signal.cancel())
    .into_cloneable_boxed()
  }));
  let mut options = config(vec![session.protocol("nip04")]);
  options.capacity = Capacity::new(1).unwrap();
  let adapter = create_multi_protocol_dm_adapter(options).unwrap();
  let first = adapter
    .subscribe(
      DmQuery::default(),
      Arc::new(|_| panic!("consumer rejected message")),
    )
    .await
    .unwrap();
  assert_eq!(
    adapter.subscribe(DmQuery::default(), Arc::new(drop)).await,
    Err(KehtoError::Saturated)
  );
  tokio::time::timeout(Duration::from_secs(2), stopped.cancelled())
    .await
    .unwrap();
  let second = adapter
    .subscribe(DmQuery::default(), Arc::new(drop))
    .await
    .unwrap();
  assert_ne!(first, second);
  adapter.unsubscribe(&second);
  adapter.close();
}

#[tokio::test(start_paused = true)]
async fn dm_bounds_silent_session_setup_and_stops_pending_registration_when_closed() {
  let drops = Arc::new(AtomicUsize::new(0));
  let released = drops.clone();
  let silent = rx::never()
    .do_finally(move || {
      released.fetch_add(1, Ordering::Relaxed);
    })
    .into_cloneable_boxed();
  let dm = create_multi_protocol_dm_adapter(config(vec![DmProtocolAdapter::new("silent", silent)]))
    .unwrap();
  let start = tokio::time::Instant::now();
  assert!(
    dm.subscribe(DmQuery::default(), Arc::new(drop))
      .await
      .is_err()
  );
  assert!(start.elapsed() >= Duration::from_millis(100));
  assert_eq!(drops.load(Ordering::Relaxed), 1);
  let pending = dm.subscribe(DmQuery::default(), Arc::new(drop));
  tokio::pin!(pending);
  assert!(pending.as_mut().now_or_never().is_none());
  dm.close();
  assert_eq!(pending.await, Err(KehtoError::Closed));
  assert_eq!(drops.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn client_protocol_invalidates_before_disposal_and_closes_once_when_racing() {
  let (mut ctx, _, alice, _) = fixture();
  let mut active = BehaviorSubject::shared(ctx.current().await.unwrap());
  ctx.account = active.clone().into_cloneable_boxed();
  let session = Session::owned(&alice);
  let observed = session.clone();
  let protocol = create_client_protocol(&(&ctx).into(), "private", move |_| {
    Some(observed.clone() as DmSession)
  });
  let at_disposal = Arc::new(Mutex::new(Vec::new()));
  let counts = at_disposal.clone();
  let base = session.clone();
  let _sub = protocol.session.clone().subscribe_with_callback(
    move |event| {
      counts
        .lock()
        .push((event.is_some(), base.disposed.load(Ordering::Relaxed)));
    },
    drop,
  );
  let _ = active.on_next(None);
  assert_eq!(*at_disposal.lock(), [(true, 0), (false, 0)]);
  assert_eq!(session.disposed.load(Ordering::Relaxed), 1);
  let _ = active.on_next(Some(KehtoAccount {
    pubkey: alice,
    signer: signer(1),
  }));
  std::thread::scope(|scope| {
    for _ in 0..4 {
      let protocol = protocol.clone();
      scope.spawn(move || protocol.close());
    }
  });
  assert_eq!(session.disposed.load(Ordering::Relaxed), 2);
  assert!(
    first(protocol.session.clone(), Duration::from_secs(1))
      .await
      .unwrap()
      .is_none()
  );
}

#[tokio::test]
async fn dm_protocol_close_replays_none_then_completes_for_existing_and_late_subscribers() {
  let session = Session::new();
  let adapter = session.protocol("test");
  let mut stream = rx::bounded(adapter.session.clone(), Capacity::new(4).unwrap());
  assert!(stream.next().await.unwrap().unwrap().is_some());
  adapter.close();
  assert!(stream.next().await.unwrap().unwrap().is_none());
  assert!(
    tokio::time::timeout(Duration::from_secs(1), stream.next())
      .await
      .unwrap()
      .is_none()
  );
  let unused = DmProtocolAdapter::new(
    "unused",
    rx::defer(|| panic!("closed adapter reactivated!")),
  );
  unused.close();
  for protocol in [adapter, unused] {
    let late = rx::bounded(protocol.session, Capacity::new(4).unwrap()).collect::<Vec<_>>();
    let rows = tokio::time::timeout(Duration::from_secs(1), late)
      .await
      .unwrap();
    assert_eq!(rows.len(), 1);
    assert!(rows[0].as_ref().unwrap().is_none());
  }
}
