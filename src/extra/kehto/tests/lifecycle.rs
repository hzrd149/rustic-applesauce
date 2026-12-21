use super::*;

fn owner(byte: u8) -> KehtoAccount {
  let signer = signer(byte);
  KehtoAccount {
    pubkey: signer.public_key(),
    signer,
  }
}

#[tokio::test]
async fn signer_and_outbox_hold_the_original_window_and_account_across_approval() {
  let (mut ctx, pool, alice, bob) = fixture();
  let active = BehaviorSubject::shared(Some(owner(1)));
  ctx.account = active.clone().into_cloneable_boxed();
  let source = active.clone();
  ctx = ctx.with_approval(move |request| {
    assert_eq!(request.window_id.as_deref(), Some("captured"));
    let _ = source.clone().on_next(Some(owner(2)));
    async { true }
  });
  let captured = create_kehto_signer(Some(signer(1)), &ctx, Some("captured".into())).unwrap();
  let note = draft(1, &[], "post");
  assert_eq!(
    captured.sign_event(note.clone()).await.unwrap().pubkey,
    alice
  );
  assert_eq!(ctx.current().await.unwrap().unwrap().pubkey, bob);
  assert_eq!(
    captured
      .get_relays()
      .await
      .unwrap()
      .keys()
      .collect::<Vec<_>>(),
    [ALICE]
  );
  let _ = active.clone().on_next(Some(owner(1)));
  let result = create_outbox_router(&ctx)
    .publish(
      note,
      &OutboxPublishOptions {
        window_id: Some("captured".into()),
        ..Default::default()
      },
    )
    .await
    .unwrap();
  assert!(result.ok);
  assert_eq!(result.event.pubkey, alice);
  assert_eq!(pool.published.lock()[0].0, [ALICE]);
  ctx.account = rx::never();
  let captured = create_kehto_signer(Some(signer(2)), &ctx, None).unwrap();
  let relays = captured.get_relays().await.unwrap();
  assert!(relays[IN].read && !relays[IN].write && relays[OUT].write && !relays[OUT].read);
  ctx.approve = None;
  let protected = create_kehto_signer(Some(signer(1)), &ctx, None).unwrap();
  assert_eq!(
    protected.sign_event(draft(1, &[], "denied")).await,
    Err(SignerError::Rejected)
  );
}

#[tokio::test(start_paused = true)]
async fn count_uses_a_public_key_stream_and_drops_the_partial_response_subscription() {
  let (mut ctx, pool, alice, bob) = fixture();
  ctx.account = rx::never();
  let mut counter = create_count_options(&ctx);
  let mut key = BehaviorSubject::shared(Some(alice));
  counter.pubkey = key.clone().into_cloneable_boxed();
  let filters = vec![Filter {
    kinds: Some(vec![1]),
    ..Default::default()
  }];
  assert_eq!(counter.plan_count(&filters).await.unwrap(), [ALICE]);
  let _ = key.on_next(Some(bob));
  assert_eq!(counter.plan_count(&filters).await.unwrap(), [IN]);
  pool.counts.lock().push(BTreeMap::from([(
    IN.into(),
    CountOutcome {
      count: 17,
      approximate: None,
    },
  )]));
  *pool.counting.lock() = true;
  let start = tokio::time::Instant::now();
  assert_eq!(
    counter
      .count(filters, None, &ApprovalSignal::new())
      .await
      .unwrap()
      .count,
    17
  );
  assert!(start.elapsed() >= ctx.timeout);
  assert_eq!(pool.count_drops.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn relay_health_limits_and_inbox_subscriptions_follow_the_account_and_release_on_drop() {
  let (mut ctx, pool, alice, bob) = fixture();
  let mut unhealthy = BehaviorSubject::shared(HashSet::new());
  *pool.unhealthy.lock() = Some(unhealthy.clone());
  let mut owner = BehaviorSubject::shared(Some(owner(1)));
  ctx.account = owner.clone().into_cloneable_boxed();
  let mut status = rx::bounded(relay_selection(&ctx), ctx.capacity);
  let initial = status.next().await.unwrap().unwrap();
  assert_eq!(initial.max_connections, 12);
  assert_eq!(initial.max_relays_per_user, 3);
  assert!(initial.unhealthy.is_empty() && initial.filter_relays.is_none());
  ctx.relay_selection.filter_relays = Some(Arc::new(|mut relays| {
    relays.retain(|url| url != OUT);
    relays
  }));
  assert_eq!(
    create_outbox_router(&ctx)
      .plan_read(&notes(&bob), &Default::default())
      .await
      .unwrap()
      .relays,
    [ALICE]
  );
  let _ = unhealthy.on_next(HashSet::from([OUT.into()]));
  assert!(
    status
      .next()
      .await
      .unwrap()
      .unwrap()
      .unhealthy
      .contains(OUT)
  );
  assert_eq!(get_stored_inboxes(&ctx.event_store, &bob), [IN]);
  assert_eq!(get_stored_outboxes(&ctx.event_store, &alice), [ALICE]);
  let router = create_outbox_router(&ctx);
  let filters = vec![Filter {
    kinds: Some(vec![1]),
    ..Default::default()
  }];
  let mut messages = rx::try_bounded(router.subscribe(filters, &Default::default()), ctx.capacity);
  assert!(messages.next().now_or_never().is_none());
  wait_until(|| !pool.requested.lock().is_empty()).await;
  assert_eq!(pool.requested.lock()[0].0, [ALICE]);
  let _ = owner.on_next(Some(super::lifecycle::owner(2)));
  wait_until(|| pool.requested.lock().len() > 1).await;
  assert_eq!(pool.requested.lock()[1].0, [IN]);
  drop(messages);
  tokio::task::yield_now().await;
  let _ = owner.on_next(None);
  tokio::task::yield_now().await;
  assert_eq!(pool.requested.lock().len(), 2);
}

#[tokio::test]
async fn direct_queries_and_subscriptions_use_only_opted_in_relay_hints() {
  let (mut ctx, pool, _, bob) = fixture();
  ctx.allow_relay_hints = true;
  let options = OutboxQueryOptions {
    relays: vec![FALLBACK.into(), OUT.into()],
    ..Default::default()
  };
  let router = create_outbox_router(&ctx);
  router.query(notes(&bob), &options).await.unwrap();
  let mut messages = rx::try_bounded(router.subscribe(notes(&bob), &options), ctx.capacity);
  assert!(messages.next().now_or_never().is_none());
  wait_until(|| pool.requested.lock().len() > 1).await;
  assert!(
    pool
      .requested
      .lock()
      .iter()
      .all(|(relays, _)| relays == &[OUT, FALLBACK])
  );
}

#[tokio::test(start_paused = true)]
async fn common_waits_for_contact_events_and_bounds_unavailable_accounts_and_backends() {
  let (mut ctx, pool, alice, bob) = fixture();
  ctx.account = configured(Some(owner(1)));
  ctx.action_timeout = Duration::from_secs(2);
  let service = create_common_context(&ctx);
  let contacts = create_contacts_service(&service);
  let unplanned = ApprovedActionPlan::default();
  let future = contacts.follows(&unplanned);
  tokio::pin!(future);
  assert!(future.as_mut().now_or_never().is_none());
  ctx
    .event_store
    .add(sample("friends", &alice, draft(3, &[&["p", &bob]], "")));
  assert_eq!(future.await.unwrap(), std::slice::from_ref(&bob));
  let plan = granted();
  *pool.stalled_publish.lock() = true;
  let input = vec![bob];
  assert_eq!(
    contacts.unfollow(&input, &plan).await,
    Err(KehtoError::Timeout)
  );
  assert_eq!(pool.published.lock().len(), 1);
  // Nostr store writes are optimistic, even if the relay acknowledgement never arrives.
  assert!(ctx.event_store.has_event(&pool.published.lock()[0].1.id));
  assert!(contacts.follows(&plan).await.unwrap().is_empty());
  *pool.stalled_publish.lock() = false;
  assert!(contacts.follow(&input, &plan).await.unwrap().is_some());
  for mut settings in [
    ctx.clone(),
    ctx.clone().with_signer(Arc::new(SlowSigner(false))),
  ] {
    if settings.current().await.is_ok() {
      settings.account = rx::never();
    }
    assert_eq!(
      create_common_options(&settings).follow(&input, &plan).await,
      Err(KehtoError::Timeout)
    );
  }
  let failing = ctx.clone().with_signer(Arc::new(SlowSigner(true)));
  assert_eq!(
    create_common_options(&failing).follow(&input, &plan).await,
    Err(KehtoError::NoSigner)
  );
  ctx.fallback_relays = rx::never();
  let service = create_common_options(&ctx);
  assert_eq!(
    service.write_relays(&signer(7).public_key()).await,
    Err(KehtoError::Timeout)
  );
  let wrong = KehtoAccount {
    pubkey: alice,
    signer: signer(2),
  };
  assert_eq!(
    ctx.sign_action(&wrong, draft(3, &[], ""), &plan).await,
    Err(KehtoError::IdentityChanged)
  );
}

#[tokio::test]
async fn kehto_first_and_settle_preserve_synchronous_emission_order() {
  let wait = Duration::from_secs(1);
  assert_eq!(first(rx::from_iter([1, 2]), wait).await, Ok(1));
  assert_eq!(
    first(rx::empty::<usize>(), wait).await,
    Err(KehtoError::Closed)
  );
  assert_eq!(
    settle(rx::from_iter([None, Some(3), None]), wait).await,
    Some(3)
  );
  assert_eq!(
    settle(rx::from_iter([Some(5), Some(6)]), wait).await,
    Some(5)
  );
  assert_eq!(settle(rx::from_iter([None::<u32>]), wait).await, None);
  let (mut ctx, _, _, _) = fixture();
  ctx.fallback_relays = rx::from_iter([vec![ALICE.to_owned()], vec![IN.to_owned()]]);
  assert_eq!(ctx.fallback().await.unwrap(), [ALICE]);
}

#[tokio::test]
async fn kehto_public_exports_compose_services_and_protocols_with_one_shared_context() {
  use crate::extra::kehto as api;
  let (mut ctx, _, alice, _) = fixture();
  ctx.decrypt = true;
  let mut services = api::ServiceRegistry::new();
  services.insert(
    "common".into(),
    Arc::new(api::create_kehto_common_service(&ctx)),
  );
  services.insert(
    "identity".into(),
    Arc::new(api::create_kehto_identity_service(&ctx)),
  );
  services.insert(
    "lists".into(),
    Arc::new(api::create_kehto_lists_service(&ctx)),
  );
  services.insert(
    "count".into(),
    Arc::new(api::create_kehto_count_service(&ctx)),
  );
  services.insert(
    "dm".into(),
    Arc::new(api::create_kehto_dm_service(&ctx, None).unwrap()),
  );
  services.insert(
    "resource".into(),
    Arc::new(api::create_kehto_resource_service(&ctx)),
  );
  services.insert(
    "outbox".into(),
    Arc::new(api::create_kehto_outbox_service(&ctx)),
  );
  services.insert(
    "upload".into(),
    Arc::new(api::create_kehto_upload_service(&ctx)),
  );
  let adapter = api::create_kehto_shell_adapter(
    &ctx,
    api::KehtoShellAdapterOptions {
      services,
      ..Default::default()
    },
  );
  for name in [
    "common", "identity", "lists", "count", "dm", "resource", "outbox", "upload",
  ] {
    assert!(adapter.is_available(name));
  }
  assert!(!adapter.is_available("cvm"));
  let protocols = vec![
    api::create_wrapped_message_protocol(&ctx),
    api::create_legacy_message_protocol(&ctx),
  ];
  let dm = api::create_dm_options(api::KehtoDmOptions {
    protocols,
    route_send: api::default_dm_router(),
    ..Default::default()
  })
  .unwrap();
  let status = dm.adapter.status().await.unwrap();
  assert_eq!(status.implementations, ["nip17", "nip04"]);
  assert_eq!(status.owner_pubkey, Some(alice));
  assert_eq!(api::KEHTO_IDENTITY_LIST_KINDS["bookmarks"], 10003);
  assert_eq!(
    api::create_lists_options(&ctx).supported().len(),
    api::KEHTO_LISTS.len()
  );
  dm.adapter.close();
  adapter.stop(Default::default()).unwrap();
}

#[tokio::test]
async fn relay_pool_and_outbox_register_before_same_turn_hot_events() {
  let (ctx, pool, _, bob) = fixture();
  let mut live = Subject::shared();
  let mut finite = Subject::shared();
  *pool.live.lock() = Some(live.clone());
  *pool.finite.lock() = Some(finite.clone());
  let relay = create_kehto_relay_pool(&ctx);
  let filters = notes(&bob);
  let plan = OutboxRelayPlan {
    relays: vec![OUT.to_owned()],
    source: PlanSource::Policy,
    missing_authors: Vec::new(),
  };
  let subscription = relay.subscription(plan.relays.clone(), filters.clone());
  let request = relay.request(plan.relays.clone(), filters.clone());
  let outbox = create_outbox_router(&ctx).subscribe_with_plan(filters, &plan);
  assert!(pool.requested.lock().is_empty());
  let stream_event = sample("live", &bob, draft(1, &[], "instant"));
  let finite_event = sample("finite", &bob, draft(1, &[], "one-off"));
  let results = Arc::new(Mutex::new(Vec::new()));
  let stored = results.clone();
  let _live = subscription.subscribe_with_callback(
    move |message| {
      if let StoreMessage::Event(note) = message {
        stored.lock().push(("subscription", note.id));
      }
    },
    drop,
  );
  let queried = results.clone();
  let _finite =
    request.subscribe_with_callback(move |note| queried.lock().push(("request", note.id)), drop);
  let routed = results.clone();
  let _outbox = outbox.subscribe_with_callback(
    move |result| routed.lock().push(("outbox", result.event.id)),
    drop,
  );
  assert_eq!(pool.requested.lock().len(), 3);
  let _ = live.on_next(RelayMessage::Event {
    from: OUT.into(),
    event: stream_event.clone(),
  });
  let _ = finite.on_next(finite_event.clone());
  wait_until(|| results.lock().len() >= 5).await;
  let received = results.lock();
  for channel in ["subscription", "outbox"] {
    for event in [&stream_event, &finite_event] {
      assert!(received.contains(&(channel, event.id.clone())));
    }
  }
  assert!(received.contains(&("request", finite_event.id)));
}

#[tokio::test(start_paused = true)]
async fn account_work_observes_lag_duplicate_snapshots_and_immediate_revocation() {
  async fn run(ctx: &KehtoContext, stall: bool) -> KehtoResult<()> {
    ctx
      .with_account(|_| async move {
        if stall {
          std::future::pending::<()>().await;
        }
        Ok(())
      })
      .await
  }
  let (mut ctx, _, _, _) = fixture();
  let active = owner(1);
  ctx.account = rx::never();
  assert_eq!(run(&ctx, false).await, Err(KehtoError::Timeout));
  ctx.account = configured(None);
  assert_eq!(run(&ctx, false).await, Err(KehtoError::NoSigner));
  ctx.account = configured(Some(active.clone()));
  assert_eq!(run(&ctx, false).await, Ok(()));
  assert_eq!(run(&ctx, true).await, Err(KehtoError::Timeout));
  ctx.account = rx::from_iter(vec![Some(active.clone()), Some(active), None]);
  assert_eq!(run(&ctx, false).await, Err(KehtoError::IdentityChanged));
  ctx.capacity = Capacity::new(1).unwrap();
  assert_eq!(run(&ctx, false).await, Err(KehtoError::Lagged(2)));
  let invalid = "invalid relay".to_owned();
  let result = rx::first_value_from(subscribe_through_store(
    &ctx,
    vec![invalid],
    vec![Filter {
      kinds: Some(vec![0]),
      ..Default::default()
    }],
  ))
  .await;
  assert_eq!(result, Ok(StoreMessage::Eose));
  let source = rx::from_iter(vec![1, 2, 3])
    .with_error_type::<KehtoError>()
    .into_cloneable_boxed();
  let dropped = rx::try_bounded(source, ctx.capacity)
    .next()
    .await
    .unwrap()
    .unwrap_err();
  assert_eq!(KehtoError::from(dropped), KehtoError::Lagged(2));
}

#[tokio::test]
async fn outbox_event_lookup_forwards_the_author_and_only_explicitly_trusted_relay_hints() {
  use crate::store::EventLookup;
  for allowed in [false, true] {
    let (mut ctx, _, _, bob) = fixture();
    ctx.allow_relay_hints = allowed;
    let note = sample(&"b".repeat(64), &bob, draft(1, &[], "loaded"));
    let expected = note.clone();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    ctx.event_store.set_event_loader(move |pointer| {
      log.lock().push(pointer);
      configured(expected.clone())
    });
    let options = OutboxQueryOptions {
      author: Some(bob.clone()),
      relays: vec![OUT.to_owned()],
      timeout_ms: Some(1000),
      ..Default::default()
    };
    let result = create_outbox_router(&ctx)
      .get_event_with_options(&note.id, &options)
      .await
      .unwrap();
    assert_eq!(result.event, note);
    assert_eq!(
      seen.lock().as_slice(),
      [EventLookup::Event(helpers::EventPointer {
        id: note.id,
        author: Some(bob),
        kind: None,
        relays: if allowed {
          vec![OUT.to_owned()]
        } else {
          Vec::new()
        },
      })]
    );
  }
}
