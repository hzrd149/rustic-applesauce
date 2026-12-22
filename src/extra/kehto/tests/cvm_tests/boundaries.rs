use super::*;

fn tools(id: u64) -> Value {
  json!({"method":"tools/call","jsonrpc":"2.0","id":id})
}

#[tokio::test(start_paused = true)]
async fn cvm_correlates_interleaved_live_progress_probes_and_results_without_token_collisions() {
  let (ctx, pool, _, _) = fixture();
  let mut live = Subject::shared();
  *pool.live.lock() = Some(live.clone());
  let transport = create_cvm_transport(
    &ctx,
    KehtoCvmOptions {
      stream_idle_timeout_ms: Some(10),
      stream_probe_timeout_ms: Some(10),
      ..options()
    },
  )
  .unwrap();
  let server = server();
  let signal = ApprovalSignal::new();
  let ordinary = Default::default();
  let mut events = rx::try_bounded(transport.on_event(), ctx.capacity);
  assert!(events.next().now_or_never().is_none());
  let one = transport.request(&server, tools(1), &ordinary, &signal);
  let two = transport.request(&server, tools(2), &ordinary, &signal);
  tokio::pin!(one, two);
  assert!(one.as_mut().now_or_never().is_none());
  assert!(two.as_mut().now_or_never().is_none());
  let (key, sent) = read(&pool, 0).await;
  let (_, second) = read(&pool, 1).await;
  let token = &sent["params"]["_meta"]["progressToken"];
  assert_eq!(token, &sent["id"]);
  assert_ne!(token, &second["id"]);
  assert_eq!(
    transport
      .request(&server, sent.clone(), &ordinary, &signal)
      .await,
    Err(KehtoError::Invalid("duplicate progress token"))
  );
  let start = json!({"method":"notifications/progress","params":{"progress":0,"progressToken":token,"cvm":{"type":"open-stream","frameType":"start"}}});
  let wire = envelope(&key, start.clone(), 7).await;
  let _ = live.on_next(RelayMessage::Event {
    event: wire.clone(),
    from: ROUTE.into(),
  });
  wait_until(|| ctx.event_store.has_event(&wire.id)).await;
  assert!(one.as_mut().now_or_never().is_none());
  assert_eq!(events.next().await.unwrap().unwrap().message, start);
  assert_eq!(ctx.event_store.get_seen_relays(&wire.id).len(), 1);
  tokio::time::advance(Duration::from_millis(12)).await;
  assert!(one.as_mut().now_or_never().is_none());
  let (_, ping) = read(&pool, 2).await;
  assert_eq!(ping["params"]["cvm"]["frameType"], "ping");
  assert_eq!(ping["params"]["progressToken"], *token);
  answer(&ctx, &key, &second).await;
  assert_eq!(two.await.unwrap()["id"], 2);
  assert!(one.as_mut().now_or_never().is_none());
  answer(&ctx, &key, &sent).await;
  assert_eq!(one.await.unwrap()["id"], 1);
  assert!(
    !transport
      .cancel(
        &server,
        json!({"params":{"requestId":1}}),
        &ordinary,
        &signal
      )
      .await
      .unwrap()
  );
  transport.close(&server);
}

#[tokio::test]
async fn cvm_windows_validate_permission_plans_and_messages_before_publication() {
  let (mut ctx, pool, _, _) = fixture();
  ctx.capacity = Capacity::new(1).unwrap();
  let svc = create_kehto_cvm_service(&ctx, options()).unwrap();
  assert!(svc.handle_message("first", &json!({})).await.is_none());
  let discover = json!({"id":"find","type":"cvm.discover"});
  assert!(
    svc.handle_message("first", &discover).await.unwrap()["servers"]
      .as_array()
      .unwrap()
      .is_empty()
  );
  assert_eq!(
    svc.handle_message("second", &discover).await.unwrap()["error"],
    KehtoError::Saturated.to_string()
  );
  for invalid in [
    json!({"type":"cvm.discover","query":35}),
    json!({"type":"cvm.discover","query":{"relays":["not a relay"]}}),
    json!({"type":"cvm.request","server":35}),
    json!({"type":"cvm.request","server":{"pubkey":server().pubkey,"relays":["http://bad.example"]},"message":tools(1)}),
  ] {
    assert!(svc.handle_message("first", &invalid).await.unwrap()["error"].is_string());
  }
  svc.on_registered(Arc::new(|access| {
    assert_eq!(access.relays, [ROUTE]);
    Box::pin(async { Err(KehtoError::Denied) })
  }));
  assert_eq!(
    svc.handle_message("first", &discover).await.unwrap()["error"],
    KehtoError::Denied.to_string()
  );
  svc.on_registered(Arc::new(|_| {
    Box::pin(async {
      let signal = ApprovalSignal::new();
      signal.cancel();
      Ok(signal)
    })
  }));
  assert!(svc.handle_message("first", &discover).await.unwrap()["error"].is_string());
  let notification = json!({"type":"cvm.request","server":server(),"message":{"jsonrpc":"2.0","method":"notifications/initialized"}});
  assert!(svc.handle_message("first", &notification).await.unwrap()["error"].is_string());
  svc.on_registered(Arc::new(|_| Box::pin(async { Ok(ApprovalSignal::new()) })));
  assert!(
    svc
      .handle_message("first", &notification)
      .await
      .unwrap()
      .get("error")
      .is_none()
  );
  assert_eq!(pool.published.lock().len(), 1);
  svc.dispose();
}

#[tokio::test]
async fn cvm_limits_pending_work_and_cancels_active_calls_or_discovery_on_teardown() {
  let (mut ctx, pool, _, bob) = fixture();
  ctx.capacity = Capacity::new(1).unwrap();
  let live = Subject::shared();
  *pool.live.lock() = Some(live.clone());
  let t = create_cvm_transport(&ctx, options()).unwrap();
  let signal = ApprovalSignal::new();
  let ordinary = Default::default();
  let invalid = CvmRequestOptions {
    timeout_ms: Some(0),
    ..Default::default()
  };
  let server = server();
  assert!(
    t.request(&server, tools(1), &invalid, &signal)
      .await
      .is_err()
  );
  assert!(
    t.request(&CvmServer::default(), tools(1), &ordinary, &signal)
      .await
      .is_err()
  );
  let invalid = CvmServer {
    pubkey: bob.clone(),
    relays: vec!["bad".into()],
    ..Default::default()
  };
  assert!(
    t.request(&invalid, tools(1), &ordinary, &signal)
      .await
      .is_err()
  );
  let bad = CvmDiscoverQuery {
    relays: vec!["bad".into()],
    ..Default::default()
  };
  assert!(t.discover(&bad, &signal).await.is_err());
  assert_eq!(
    t.request(&server, json!({"id":true}), &ordinary, &signal)
      .await,
    Err(KehtoError::Invalid("invalid MCP request id"))
  );
  let pending = t.request(&server, tools(1), &ordinary, &signal);
  tokio::pin!(pending);
  assert!(pending.as_mut().now_or_never().is_none());
  let other = CvmServer {
    pubkey: bob,
    ..Default::default()
  };
  for active in [&server, &other] {
    assert_eq!(
      t.request(active, tools(2), &ordinary, &signal).await,
      Err(KehtoError::Saturated)
    );
  }
  signal.cancel();
  assert_eq!(pending.await, Err(KehtoError::Revoked));
  let query = CvmDiscoverQuery::default();
  let renewal = ApprovalSignal::new();
  let discovering = t.discover(&query, &renewal);
  tokio::pin!(discovering);
  assert!(discovering.as_mut().now_or_never().is_none());
  t.dispose();
  assert_eq!(
    discovering.await.unwrap_err().to_string(),
    "CVM transport disposed"
  );
}

#[tokio::test]
async fn cvm_live_errors_terminate_the_waiting_call_and_later_requests_reconnect() {
  let (ctx, pool, _, _) = fixture();
  let live = Subject::shared();
  *pool.live.lock() = Some(live.clone());
  let t = create_cvm_transport(&ctx, options()).unwrap();
  let server = server();
  let signal = ApprovalSignal::new();
  let ordinary = Default::default();
  let pending = t.request(&server, tools(1), &ordinary, &signal);
  tokio::pin!(pending);
  assert!(pending.as_mut().now_or_never().is_none());
  live.on_termination(rx::Termination::Error(KehtoError::Closed));
  assert_eq!(pending.await, Err(KehtoError::Closed));
  *pool.live.lock() = None;
  let init = CvmRequestOptions {
    initialize: true,
    ..Default::default()
  };
  let pending = t.publish(
    &server,
    json!({"method":"notifications/ok"}),
    &init,
    &signal,
  );
  tokio::pin!(pending);
  assert!(pending.as_mut().now_or_never().is_none());
  let (key, sent) = read(&pool, 1).await;
  assert_eq!(
    sent["params"]["clientInfo"],
    json!({"name":"kehto-cvm","version":"1.0.0"})
  );
  answer(&ctx, &key, &sent).await;
  pending.await.unwrap();
  assert_eq!(read(&pool, 3).await.1["method"], "notifications/ok");
  t.dispose();
}

#[tokio::test]
async fn cvm_cancellation_rechecks_approval_before_republishing_the_correlation_id() {
  let (ctx, pool, _, _) = fixture();
  let svc = create_kehto_cvm_service(&ctx, options()).unwrap();
  let pending = issue(&svc, "A", request());
  read(&pool, 0).await;
  svc.on_registered(Arc::new(|_| {
    Box::pin(async {
      let signal = ApprovalSignal::new();
      signal.cancel();
      Ok(signal)
    })
  }));
  let cancel = json!({"type":"cvm.request","server":server(),"message":{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":"original"}}});
  assert_eq!(
    svc.handle_message("A", &cancel).await.unwrap()["error"],
    KehtoError::Revoked.to_string()
  );
  assert_eq!(pool.published.lock().len(), 1);
  svc.dispose();
  assert!(pending.await.unwrap().is_none());
}
