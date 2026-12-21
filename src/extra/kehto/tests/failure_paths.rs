use super::*;
use serde_json::json;

struct FaultPool;

#[async_trait]
impl KehtoPool for FaultPool {
  fn req(&self, _: Vec<String>, _: Vec<Filter>) -> Rx<RelayMessage, KehtoError> {
    rx::from_iter(vec![RelayMessage::Open; 8])
      .with_error_type()
      .into_cloneable_boxed()
  }
  fn request(&self, _: Vec<String>, _: Vec<Filter>) -> Rx<Event, KehtoError> {
    rx::throw_error(KehtoError::Closed)
  }
  fn count(&self, _: Vec<String>, _: Vec<Filter>) -> Rx<CountSnapshot, KehtoError> {
    rx::throw_error(KehtoError::Closed)
  }
  async fn publish(&self, _: Vec<String>, _: Event) -> KehtoResult<Vec<PublishResponse>> {
    Err(KehtoError::Closed)
  }
}

fn faulty() -> (KehtoContext, String, String) {
  let (mut ctx, _, alice, bob) = fixture();
  ctx.pool = Arc::new(FaultPool);
  ctx.capacity = Capacity::new(1).unwrap();
  ctx.account = configured(Some(KehtoAccount {
    pubkey: alice.clone(),
    signer: signer(1),
  }));
  (ctx, alice, bob)
}

#[tokio::test(start_paused = true)]
async fn saturated_reads_propagate_lag_through_store_outbox_identity_common_and_lists() {
  let (ctx, alice, bob) = faulty();
  let signal = ApprovalSignal::new();
  let failure =
    |result: KehtoError| assert!(matches!(result,KehtoError::Lagged(n) if n>0), "{result}");
  failure(
    query_through_store(
      &ctx,
      vec!["malformed".into()],
      notes(&bob),
      &Default::default(),
    )
    .await
    .unwrap_err(),
  );
  assert_eq!(
    create_count_options(&ctx)
      .count(notes(&alice), None, &signal)
      .await,
    Err(KehtoError::Closed)
  );
  let event = sample("rejected", &alice, draft(1, &[], "post"));
  assert_eq!(
    publish_through_store(&ctx, vec![ALICE.into()], event).await,
    Err(KehtoError::Closed)
  );
  let router = create_outbox_router(&ctx);
  failure(
    router
      .query(notes(&bob), &Default::default())
      .await
      .unwrap_err(),
  );
  let identity = create_identity_options(&ctx);
  failure(
    identity
      .handle_message(&json!({"type":"identity.getZaps"}))
      .await
      .unwrap_err(),
  );
  let common = create_common_options(&ctx);
  let plan = granted();
  failure(common.load_event("absent", &plan).await.unwrap_err());
  failure(common.get_profile(&bob, &plan).await.err().unwrap());
  failure(common.follows(&plan).await.unwrap_err());
  failure(
    common
      .follow(std::slice::from_ref(&bob), &plan)
      .await
      .unwrap_err(),
  );
  failure(common.react("missing", "+", None, &plan).await.unwrap_err());
  let lists = create_lists_options(&ctx);
  let items = [item("event", &"a".repeat(64))];
  assert!(
    lists
      .add(&by_name("bookmarks"), &items, &Default::default(), &plan)
      .await
      .is_err()
  );
}

#[tokio::test(start_paused = true)]
async fn relay_settings_account_and_selection_failures_propagate_without_network_access() {
  let (ctx, pool, alice, bob) = fixture();
  let missing = signer(3).public_key();
  let plan = create_outbox_router(&ctx)
    .plan_publish(&Default::default())
    .await
    .unwrap();
  for slot in 0..3 {
    let mut broken = ctx.clone();
    match slot {
      0 => broken.account = rx::empty(),
      1 => broken.fallback_relays = rx::empty(),
      _ => broken.relay_selection.max_connections = rx::empty(),
    }
    let identity = create_identity_options(&broken);
    let router = create_outbox_router(&broken);
    assert_eq!(
      router.query(notes(&bob), &Default::default()).await,
      Err(KehtoError::Closed)
    );
    assert_eq!(identity.get_zaps(&missing).await, Err(KehtoError::Closed));
    if slot < 2 {
      assert_eq!(
        router.publish(draft(1, &[], ""), &Default::default()).await,
        Err(KehtoError::Closed)
      );
    }
    if slot == 0 {
      assert_eq!(
        router
          .publish_with_plan(draft(1, &[], ""), &plan, &ApprovalSignal::new())
          .await,
        Err(KehtoError::Closed)
      );
      assert_eq!(
        identity
          .handle_message(&json!({"type":"identity.getRelays"}))
          .await,
        Err(KehtoError::Closed)
      );
      assert_eq!(
        identity.get_signer().get_relays().await,
        Err(KehtoError::Closed)
      );
    }
  }
  let mut anonymous = ctx.clone();
  anonymous.account = configured(None);
  assert_eq!(
    plan_outbox_publish(&anonymous, &Default::default()).await,
    Err(KehtoError::NoSigner)
  );
  let mut stream = rx::try_bounded(
    create_outbox_router(&anonymous).subscribe(notes(&alice), &Default::default()),
    ctx.capacity,
  );
  assert!(stream.next().now_or_never().is_none());
  wait_until(|| !pool.requested.lock().is_empty()).await;
  assert!(pool.published.lock().is_empty());
}

#[tokio::test(start_paused = true)]
async fn identity_fails_closed_for_account_provider_and_unresolved_badge_errors() {
  let (mut ctx, _, alice, bob) = fixture();
  ctx.account = configured(Some(KehtoAccount {
    pubkey: alice.clone(),
    signer: Arc::new(SlowSigner(true)),
  }));
  let mut service = create_identity_options(&ctx);
  service.blocked_provider = Some(Arc::new(|_, _| Box::pin(async { Err(KehtoError::Denied) })));
  assert!(
    service
      .handle_message(&json!({"type":"identity.getRelays"}))
      .await
      .is_err()
  );
  assert_eq!(
    service
      .handle_message(&json!({"type":"identity.getBlocked"}))
      .await,
    Err(KehtoError::Denied)
  );
  let key = create_kehto_signer(Some(signer(9)), &ctx, None).unwrap();
  assert!(key.get_relays().await.unwrap().is_empty());
  let address = format!("30009:{bob}:missing");
  ctx.event_store.add(sample(
    "profile",
    &alice,
    draft(10008, &[&["a", &address], &["e", &"b".repeat(64)]], ""),
  ));
  assert!(service.get_badges(&alice).await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn unresolved_private_cache_and_saturation_never_expose_partial_plaintext() {
  let (mut ctx, alice, bob) = faulty();
  let actor = ctx.current().await.unwrap();
  ctx.account = rx::from_iter([actor.clone(), actor.clone()]);
  assert_eq!(
    ctx.with_account(|_| async { Ok(()) }).await,
    Err(KehtoError::Lagged(1))
  );
  ctx.capacity = Capacity::new(3).unwrap();
  assert_eq!(ctx.with_account(|_| async { Ok(1) }).await, Ok(1));
  ctx.account = configured(actor);
  ctx.capacity = Capacity::new(1).unwrap();
  ctx.decrypt = true;
  let encrypted = signer(2).nip04_encrypt(&alice, "private").await.unwrap();
  let first = sample("first", &bob, draft(4, &[&["p", &alice]], &encrypted));
  let mut next = first.clone();
  next.id = "next".into();
  ctx.decryption_cache = rx::empty();
  assert_eq!(decrypt_for_napplet(&ctx, first.clone()).await, first);
  let cache = Arc::new(MemoryCache::default());
  ctx.decryption_cache = configured(Some(cache.clone() as Arc<dyn EncryptedContentCache>));
  let read = decrypt_for_napplet(&ctx, first);
  tokio::pin!(read);
  assert!(read.as_mut().now_or_never().is_none());
  assert_eq!(decrypt_for_napplet(&ctx, next.clone()).await, next);
  assert_eq!(cache.reads.load(Ordering::Relaxed), 1);
  assert_eq!(read.await.content, "private");
  assert_eq!(decrypt_for_napplet(&ctx, next).await.content, "private");
}

#[tokio::test(start_paused = true)]
async fn common_and_list_actions_propagate_validation_settings_and_publication_errors() {
  let (mut ctx, pool, alice, bob) = fixture();
  let unplanned = ApprovedActionPlan::default();
  let bad = by_name("invalid");
  let list = by_name("bookmarks");
  let valid = [item("event", &"a".repeat(64))];
  let invalid = [item("event", "bad")];
  let options = ListOptions::default();
  let data = create_lists_options(&ctx);
  assert!(data.add(&bad, &valid, &options, &unplanned).await.is_err());
  assert!(
    data
      .remove(&list, &invalid, &options, &unplanned)
      .await
      .is_err()
  );
  let common = create_common_options(&ctx);
  assert!(
    common
      .plan_relays(CommonRelayOperation::Profile("bad"))
      .await
      .is_err()
  );
  let id = "f".repeat(64);
  let addressed = ReportTarget::Event {
    id: id.clone(),
    pubkey: None,
  };
  let supplied = ReportTarget::Event {
    id: id.clone(),
    pubkey: Some("bad".into()),
  };
  let invalid = ReportTarget::Pubkey {
    pubkey: "invalid".into(),
  };
  for target in [&invalid, &supplied, &addressed] {
    assert!(common.report(target, "spam", "", &unplanned).await.is_err());
  }
  ctx
    .event_store
    .add(sample(&id, "invalid", draft(1, &[], "invalid")));
  assert!(
    common
      .report(&addressed, "spam", "", &unplanned)
      .await
      .is_err()
  );
  ctx.account = configured(Some(KehtoAccount {
    pubkey: alice.clone(),
    signer: Arc::new(ReadonlySigner::new(&alice).unwrap()),
  }));
  let unsupported = create_lists_options(&ctx);
  let private = [ListItem {
    visibility: ListVisibility::Private,
    ..valid[0].clone()
  }];
  assert!(
    unsupported
      .add(&list, &private, &options, &unplanned)
      .await
      .is_err()
  );
  assert!(
    unsupported
      .add(&list, &valid, &options, &unplanned)
      .await
      .is_err()
  );
  assert!(pool.published.lock().is_empty());
  ctx = ctx.with_signer(signer(3));
  let waiting = Subject::shared();
  ctx.fallback_relays = waiting.clone().into_cloneable_boxed();
  let common = create_common_options(&ctx);
  assert_eq!(
    common.plan_relays(CommonRelayOperation::Follows).await,
    Err(KehtoError::Timeout)
  );
  assert_eq!(
    common.follow(std::slice::from_ref(&bob), &unplanned).await,
    Err(KehtoError::Timeout)
  );
  ctx
    .event_store
    .add(sample("reaction", &bob, draft(1, &[], "target")));
  assert_eq!(
    common.react("reaction", "+", None, &unplanned).await,
    Err(KehtoError::Timeout)
  );
  let lists = create_lists_options(&ctx);
  assert!(lists.plan_mutation(&list, &valid).await.is_err());
  assert!(
    lists
      .add(&list, &valid, &options, &unplanned)
      .await
      .is_err()
  );
  ctx.fallback_relays = configured(vec![FALLBACK.into()]);
  pool.reject.lock().insert(FALLBACK.into());
  assert!(
    create_lists_options(&ctx)
      .add(&list, &valid, &options, &unplanned)
      .await
      .is_err()
  );
  assert_eq!(pool.published.lock().len(), 1);
}

#[tokio::test]
async fn resource_dispatch_propagates_provider_body_errors_size_limits_and_policy_cancellation() {
  let (ctx, _, alice, _) = fixture();
  let (mut resource, log) = mock_resource(&ctx);
  let init = ResourceFetchInit::default();
  let hash = format!("blossom:{HELLO_HASH}?other=ignored");
  ctx.event_store.add(sample(
    "list",
    &alice,
    draft(10063, &[&["server", "https://author.test/"]], ""),
  ));
  assert_eq!(resource.fetch(&hash, &init).await.unwrap().bytes, b"hello");
  assert_eq!(log.lock()[0], format!("https://author.test/{HELLO_HASH}"));
  resource.pubkey = rx::empty();
  assert!(matches!(
    resource.fetch(&hash, &init).await,
    Err(ResourceServiceError::Failed(_))
  ));
  resource.pubkey = configured(None);
  resource.fallback_servers = rx::empty();
  assert!(matches!(
    resource.fetch(&hash, &init).await,
    Err(ResourceServiceError::Failed(_))
  ));
  let broken: ResourceProtocol =
    Arc::new(|_, _| Box::pin(async { Err(ResourceServiceError::Failed("offline".into())) }));
  resource.protocols.insert("custom".into(), broken.clone());
  resource.fetcher = Some(broken);
  for url in ["custom:hello", "data:,hello", "https://server.example/item"] {
    assert_eq!(
      resource.fetch(url, &init).await,
      Err(ResourceServiceError::Failed("offline".into()))
    );
  }
  resource.fetcher = Some(Arc::new(|_, _| {
    Box::pin(async {
      let mut reply = ResourceResponse::new(vec![], "text/plain");
      reply.content_length = None;
      reply.body = Box::pin(futures_util::stream::iter([
        Ok(vec![1]),
        Err(ResourceServiceError::Cancelled),
      ]));
      Ok(reply)
    })
  }));
  assert_eq!(
    resource.fetch("https://server.example/item", &init).await,
    Err(ResourceServiceError::Cancelled)
  );
  resource.max_bytes = 1;
  ctx
    .event_store
    .add(sample("metadata", &alice, draft(0, &[], "{}")));
  let pointer = helpers::npub_encode(&alice).unwrap();
  assert!(matches!(
    resource.fetch(&format!("nostr:{pointer}"), &init).await,
    Err(ResourceServiceError::TooLarge(_))
  ));
  let signal = init.signal.clone();
  resource.allow_host = Some(Arc::new(move |_| {
    signal.cancel();
    Box::pin(async { true })
  }));
  assert_eq!(
    resource.fetch("https://cancel.example/", &init).await,
    Err(ResourceServiceError::Cancelled)
  );
}

#[tokio::test(start_paused = true)]
async fn upload_plans_fail_closed_for_unavailable_provider_signer_and_destination() {
  let (mut ctx, _, _, _) = fixture();
  let data = upload_data();
  let context = upload_context();
  ctx.fallback_blossom_servers = rx::empty();
  let service = create_upload_options(&ctx);
  assert_eq!(
    service
      .plan_upload(data.clone(), context.clone())
      .await
      .err(),
    Some(KehtoError::Closed)
  );
  ctx.account = rx::empty();
  let service = create_upload_options(&ctx);
  assert_eq!(
    service
      .plan_upload(data.clone(), context.clone())
      .await
      .err(),
    Some(KehtoError::Closed)
  );
  assert_eq!(
    service.upload(&data, &context).await.error,
    Some(KehtoError::Closed.to_string())
  );
  ctx.account = configured(None);
  let service = create_upload_options(&ctx);
  assert_eq!(
    service.upload(&data, &context).await.error,
    Some(KehtoError::NoSigner.to_string())
  );
}

#[tokio::test]
async fn upload_cancelled_during_preflight_never_puts_and_auth_errors_cannot_trigger_retries() {
  let (mut ctx, _, alice, _) = fixture();
  ctx.event_store.add(sample(
    "server",
    &alice,
    draft(10063, &[&["server", "https://up.example"]], ""),
  ));
  let mut service = create_upload_options(&ctx);
  let calls = Arc::new(AtomicUsize::new(0));
  let count = calls.clone();
  let signal = ApprovalSignal::new();
  let active = signal.clone();
  service.transport = Arc::new(move |request| {
    assert_eq!(request.method, reqwest::Method::HEAD);
    count.fetch_add(1, Ordering::Relaxed);
    active.cancel();
    Box::pin(async {
      Ok(BlossomResponse {
        status: 200,
        body: vec![],
      })
    })
  });
  let plan = service
    .plan_upload(upload_data(), upload_context())
    .await
    .unwrap();
  assert_eq!(plan.execute(&signal).await.status, UploadStatus::Cancelled);
  assert_eq!(calls.load(Ordering::Relaxed), 1);
  ctx.approve = None;
  for challenge in [reqwest::Method::HEAD, reqwest::Method::PUT] {
    service = create_upload_options(&ctx);
    service.transport = Arc::new(move |request| {
      let status = if request.method == challenge {
        401
      } else {
        200
      };
      Box::pin(async move {
        Ok(BlossomResponse {
          status,
          body: vec![],
        })
      })
    });
    let plan = service
      .plan_upload(upload_data(), upload_context())
      .await
      .unwrap();
    let result = plan.execute(&ApprovalSignal::new()).await;
    assert_eq!(result.error, Some(KehtoError::NoApproval.to_string()));
  }
}

#[tokio::test]
async fn upload_failure_boundaries_cover_body_preflight_authenticated_retries_and_server_mime() {
  let (ctx, _, alice, _) = fixture();
  ctx.event_store.add(sample(
    "server",
    &alice,
    draft(10063, &[&["server", "https://up.example"]], ""),
  ));
  for attempt in 0..=4 {
    let mut service = create_upload_options(&ctx);
    service.transport = Arc::new(move |request| {
      Box::pin(async move {
        let auth = request.headers.contains_key("Authorization");
        if request.method == reqwest::Method::HEAD {
          if attempt == 0 {
            return Err(KehtoError::Closed);
          }
          return Ok(BlossomResponse {
            status: 200,
            body: vec![],
          });
        }
        if attempt == 1 || auth {
          return Err(KehtoError::Closed);
        }
        if attempt == 2 {
          return Ok(BlossomResponse {
            status: 401,
            body: vec![],
          });
        }
        let body = if attempt == 3 {
          b"{".to_vec()
        } else {
          serde_json::to_vec(&BlobDescriptor {
            url: format!("https://up.example/{HELLO_HASH}"),
            sha256: HELLO_HASH.into(),
            size: 5,
            mime_type: Some("text/custom".into()),
          })
          .unwrap()
        };
        Ok(BlossomResponse { status: 200, body })
      })
    });
    let mut request = upload_data();
    request.mime_type.clear();
    let plan = service
      .plan_upload(request, upload_context())
      .await
      .unwrap();
    let result = plan.execute(&ApprovalSignal::new()).await;
    match attempt {
      0..=2 => assert_eq!(result.error, Some(KehtoError::Closed.to_string())),
      3 => assert_eq!(result.status, UploadStatus::Failed),
      _ => assert_eq!(result.mime_type.as_deref(), Some("text/custom")),
    }
  }
}
