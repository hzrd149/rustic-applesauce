use super::*;

use crate::common::factories::GiftWrapFactory;
use crate::common::helpers::{get_gift_wrap_seal, persist_encrypted_content};
use crate::helpers::{CachedEvent, set_encrypted_content_cache};

#[derive(Default)]
struct Probe {
  calls: AtomicUsize,
  writes: AtomicUsize,
  legacy_only: bool,
  blocked: Mutex<Option<String>>,
  gate: ApprovalSignal,
}
#[async_trait]
impl Signer for Probe {
  async fn get_public_key(&self) -> Result<String, SignerError> {
    Ok(signer(1).public_key())
  }
  fn supports_nip04(&self) -> bool {
    true
  }
  fn supports_nip44(&self) -> bool {
    !self.legacy_only
  }
  async fn sign_event(&self, event: EventTemplate) -> Result<Event, SignerError> {
    self.writes.fetch_add(1, Ordering::Relaxed);
    signer(1).sign_event(event).await
  }
  async fn nip04_encrypt(&self, peer: &str, data: &str) -> Result<String, SignerError> {
    self.writes.fetch_add(1, Ordering::Relaxed);
    signer(1).nip04_encrypt(peer, data).await
  }
  async fn nip44_encrypt(&self, peer: &str, data: &str) -> Result<String, SignerError> {
    self.writes.fetch_add(1, Ordering::Relaxed);
    signer(1).nip44_encrypt(peer, data).await
  }
  async fn nip04_decrypt(&self, peer: &str, data: &str) -> Result<String, SignerError> {
    self.calls.fetch_add(1, Ordering::Relaxed);
    if self.blocked.lock().as_deref() == Some(data) {
      self.gate.cancelled().await;
    }
    signer(1).nip04_decrypt(peer, data).await
  }
  async fn nip44_decrypt(&self, peer: &str, data: &str) -> Result<String, SignerError> {
    self.calls.fetch_add(1, Ordering::Relaxed);
    if self.blocked.lock().as_deref() == Some(data) {
      self.gate.cancelled().await;
    }
    signer(1).nip44_decrypt(peer, data).await
  }
}

async fn incoming(wrapped: bool, content: &str) -> CachedEvent {
  let alice = signer(1).public_key();
  let bob = signer(2);
  let mut template = draft(if wrapped { 14 } else { 4 }, &[&["p", &alice]], content);
  template.created_at = helpers::unix_now();
  if wrapped {
    GiftWrapFactory::wrap_event(bob.as_ref(), &alice, template, Default::default())
      .await
      .unwrap()
  } else {
    template.content = bob.nip04_encrypt(&alice, content).await.unwrap();
    let mut event = CachedEvent::new(bob.sign_event(template).await.unwrap());
    set_encrypted_content_cache(&mut event, content.into());
    event
  }
}

fn reader(
  event: &Event,
  cache: Option<Arc<MemoryCache>>,
) -> (DmProtocolAdapter, Arc<Probe>, KehtoContext) {
  let (ctx, _, alice, bob) = fixture();
  let probe = Arc::new(Probe::default());
  let mut ctx = ctx.with_signer(probe.clone());
  ctx.timeout = Duration::from_millis(40);
  ctx.decryption_cache = configured(cache.map(|cache| cache as Arc<dyn EncryptedContentCache>));
  ctx.fallback_relays = configured(vec![FALLBACK.into()]);
  mailboxes(&ctx, &alice, &bob);
  ctx.event_store.add(event.clone());
  let mut options = NostrMessageProtocolOptions::from(&ctx);
  options.decryption_timeout = Some(Duration::from_millis(250));
  let protocol = if event.kind == 1059 {
    create_wrapped_message_protocol(options)
  } else {
    create_legacy_message_protocol(options)
  };
  (protocol, probe, ctx)
}

async fn history(session: &DmSession) -> Vec<DmProtocolMessage> {
  let source = session.messages(DmReadContext {
    history: true,
    operation: Default::default(),
  });
  let results = tokio::time::timeout(
    Duration::from_secs(3),
    rx::try_bounded(source, Capacity::new(64).unwrap()).collect::<Vec<_>>(),
  )
  .await
  .unwrap();
  results.into_iter().map(Result::unwrap).collect()
}

async fn protocol_session(protocol: &DmProtocolAdapter) -> DmSession {
  settle(protocol.session.clone(), Duration::from_secs(1))
    .await
    .unwrap()
}

#[tokio::test]
async fn dm_cache_reloads_by_event_id_and_reuses_entries_persisted_by_the_store() {
  for wrapped in [true, false] {
    let event = incoming(wrapped, "hello").await;
    let cache = Arc::new(MemoryCache::default());
    let expected = if wrapped { 2 } else { 1 };
    let (p, signer, ctx) = reader(&event, Some(cache.clone()));
    let session = protocol_session(&p).await;
    assert_eq!(history(&session).await[0].content, "hello");
    assert_eq!(signer.calls.load(Ordering::Relaxed), expected);
    assert_eq!(
      ctx.event_store.get_event(&event.id).unwrap().content,
      event.content
    );
    p.close();
    assert_eq!(cache.values.lock().len(), expected);
    assert!(cache.values.lock().contains_key(&event.id));
    assert!(cache.values.lock().keys().all(|id| helpers::is_hex_key(id)));
    let store = EventStore::new();
    let persisted = Arc::new(MemoryCache::default());
    let registration = persist_encrypted_content(&store, persisted.clone());
    store.add_cached(event.clone());
    wait_until(|| persisted.values.lock().len() == expected).await;
    registration.dispose();
    for cache in [cache, persisted] {
      let (p, signer, _) = reader(&event, Some(cache));
      let session = protocol_session(&p).await;
      assert_eq!(history(&session).await[0].content, "hello");
      assert_eq!(signer.calls.load(Ordering::Relaxed), 0);
      p.close();
    }
  }
}

#[tokio::test]
async fn dm_cache_failures_and_cacheless_reads_preserve_content_and_support_empty_messages() {
  for wrapped in [false, true] {
    let event = incoming(wrapped, "hello").await;
    let broken = Arc::new(MemoryCache {
      broken: true,
      ..Default::default()
    });
    for cache in [Some(broken), None] {
      let (p, signer, _) = reader(&event, cache);
      let session = protocol_session(&p).await;
      assert_eq!(history(&session).await[0].content, "hello");
      assert_eq!(
        signer.calls.load(Ordering::Relaxed),
        if wrapped { 2 } else { 1 }
      );
      p.close();
    }
    let empty = incoming(wrapped, "").await;
    let cache = Arc::new(MemoryCache::default());
    let (p, _, _) = reader(&empty, Some(cache.clone()));
    assert_eq!(history(&protocol_session(&p).await).await[0].content, "");
    p.close();
    let (p, signer, _) = reader(&empty, Some(cache));
    assert_eq!(history(&protocol_session(&p).await).await[0].content, "");
    assert_eq!(signer.calls.load(Ordering::Relaxed), 0);
    p.close();
  }
}

#[tokio::test]
async fn dm_cache_missing_and_invalid_seal_layers_require_only_the_remaining_decryption() {
  let wrap = incoming(true, "layers").await;
  let seal = get_gift_wrap_seal(&wrap).unwrap();
  let cache = Arc::new(MemoryCache::default());
  let encoded = serde_json::to_string(&seal.clone().into_event()).unwrap();
  cache.values.lock().insert(wrap.id.clone(), encoded);
  let (p, signer, _) = reader(&wrap, Some(cache.clone()));
  assert_eq!(
    history(&protocol_session(&p).await).await[0].content,
    "layers"
  );
  assert_eq!(signer.calls.load(Ordering::Relaxed), 1);
  assert!(cache.values.lock().contains_key(&seal.id));
  p.close();
  for invalidate_seal in [true, false] {
    if invalidate_seal {
      let mut bad = seal.clone().into_event();
      bad.sig = "0".repeat(128);
      cache
        .values
        .lock()
        .insert(wrap.id.clone(), serde_json::to_string(&bad).unwrap());
    } else {
      let key = super::signer(1);
      let self_event = key
        .sign_event(draft(14, &[&["p", &key.public_key()]], "private"))
        .await
        .unwrap();
      let mut rumor = serde_json::to_value(self_event).unwrap();
      rumor.as_object_mut().unwrap().remove("sig");
      cache
        .values
        .lock()
        .insert(seal.id.clone(), rumor.to_string());
    }
    let (p, probe, _) = reader(&wrap, Some(cache.clone()));
    assert!(history(&protocol_session(&p).await).await.is_empty());
    assert_eq!(probe.calls.load(Ordering::Relaxed), 0);
    p.close();
    cache.values.lock().insert(
      wrap.id.clone(),
      serde_json::to_string(&seal.clone().into_event()).unwrap(),
    );
  }
}

#[tokio::test]
async fn dm_cache_and_decryption_are_shared_during_parallel_history_loads() {
  for wrapped in [true, false] {
    let event = incoming(wrapped, "shared").await;
    let cache = Arc::new(MemoryCache::default());
    let (p, signer, _) = reader(&event, Some(cache.clone()));
    let session = protocol_session(&p).await;
    let (left, right) = tokio::join!(history(&session), history(&session));
    assert_eq!(left[0].content, "shared");
    assert_eq!(left, right);
    assert_eq!(
      signer.calls.load(Ordering::Relaxed),
      if wrapped { 2 } else { 1 }
    );
    assert_eq!(cache.values.lock().len(), if wrapped { 2 } else { 1 });
    p.close();
  }
}

#[tokio::test]
async fn dm_sends_cache_the_sender_copy_and_restore_it_after_a_reload() {
  for wrapped in [true, false] {
    let (mut ctx, pool, alice, bob) = fixture();
    mailboxes(&ctx, &alice, &bob);
    let cache = Arc::new(MemoryCache::default());
    ctx.decryption_cache = configured(Some(cache.clone() as Arc<dyn EncryptedContentCache>));
    let p = if wrapped {
      create_wrapped_message_protocol(&ctx)
    } else {
      create_legacy_message_protocol(&ctx)
    };
    let session = protocol_session(&p).await;
    let prepared = session
      .prepare_send(&request(&bob), &Default::default())
      .await
      .unwrap();
    prepared.publish().await.unwrap();
    let event = pool
      .published
      .lock()
      .iter()
      .find(|(_, event)| !wrapped || tag(event, "p") == Some(&alice))
      .unwrap()
      .1
      .clone();
    p.close();
    assert!(cache.values.lock().contains_key(&event.id));
    let (protocol, probe, _) = reader(&event, Some(cache));
    let rows = history(&protocol_session(&protocol).await).await;
    assert_eq!(rows[0].content, "private");
    assert_eq!(rows[0].status, DmMessageStatus::Sent);
    assert_eq!(probe.calls.load(Ordering::Relaxed), 0);
    protocol.close();
  }
}

#[tokio::test]
async fn legacy_borrowed_reads_follow_host_unlocks_without_prompting_and_skip_readonly_senders() {
  let relay = Relay::new();
  let mut options = legacy_options(&relay);
  let probe = Arc::new(Probe::default());
  options.auto_unlock = false;
  options.signer = Some(probe.clone());
  let active = LegacyMessagesClient::new(options.clone()).unwrap();
  active.start().unwrap();
  let mut source = BehaviorSubject::shared(Some(active.clone()));
  let protocol = create_legacy_message_protocol(LegacyMessageProtocolOptions::Client {
    client: source.clone().into_cloneable_boxed(),
    approval: enabled(),
  })
  .unwrap();
  let session = protocol_session(&protocol).await;
  let _ = source.on_next(Some(active.clone()));
  assert!(Arc::ptr_eq(&session, &protocol_session(&protocol).await));
  let event = incoming(false, "read after approval").await.into_event();
  active.event_store().add(event.clone());
  let rows = history(&session).await;
  assert!(rows.is_empty());
  assert_eq!(probe.calls.load(Ordering::Relaxed), 0);
  let context = DmOperationContext::default();
  let mut live = rx::try_bounded(
    session.messages(DmReadContext {
      history: false,
      operation: context.clone(),
    }),
    Capacity::new(4).unwrap(),
  );
  assert!(live.next().now_or_never().is_none());
  active
    .unlock(Some(&event), Default::default())
    .await
    .unwrap();
  let received = tokio::time::timeout(Duration::from_secs(2), live.next())
    .await
    .unwrap()
    .unwrap()
    .unwrap();
  assert_eq!(received.content, "read after approval");
  assert_eq!(probe.calls.load(Ordering::Relaxed), 1);
  context.signal.cancel();
  assert!(live.next().await.is_none());
  active.stop();
  assert!(
    first(
      protocol
        .session
        .clone()
        .filter(Option::is_none)
        .into_cloneable_boxed(),
      Duration::from_secs(1)
    )
    .await
    .unwrap()
    .is_none()
  );
  active.start().unwrap();
  assert!(!Arc::ptr_eq(&session, &protocol_session(&protocol).await));
  options.signer = None;
  let readonly = LegacyMessagesClient::new(options).unwrap();
  readonly.start().unwrap();
  let _ = source.on_next(Some(readonly.clone()));
  let availability = protocol_session(&protocol)
    .await
    .discover(&request(&event.pubkey), &Default::default())
    .await
    .unwrap();
  assert!(!availability.can_send);
  protocol_session(&protocol).await.dispose();
  assert!(!readonly.receiver().is_disposed());
  protocol.close();
  readonly.dispose();
  active.dispose();
}

#[tokio::test]
async fn legacy_borrowed_pending_approval_is_revoked_on_replacement_and_same_account_return() {
  let relay = Relay::new();
  let current = LegacyMessagesClient::new(legacy_options(&relay)).unwrap();
  current.start().unwrap();
  let mut source = BehaviorSubject::shared(Some(current.clone()));
  let started = ApprovalSignal::new();
  let observed = started.clone();
  let approval = DmApprovalOptions {
    approve: Some(Arc::new(move |_| {
      observed.cancel();
      Box::pin(std::future::pending())
    })),
    ..Default::default()
  };
  let protocol = create_legacy_message_protocol(LegacyMessageProtocolOptions::Client {
    client: source.clone().into_cloneable_boxed(),
    approval,
  })
  .unwrap();
  let mut options = config(vec![protocol.adapter]);
  options.route_send = use_protocol("nip04");
  options.routing_timeout = Duration::from_secs(2);
  let dm = create_multi_protocol_dm_adapter(options).unwrap();
  let operation = dm.send(request(&signer(2).public_key()));
  tokio::pin!(operation);
  tokio::select! {
    _=started.cancelled()=>{},
    result=&mut operation=>panic!("stopped before prompting {result:?}"),
  }
  let _ = source.on_next(None);
  let _ = source.on_next(Some(current.clone()));
  assert!(
    operation
      .await
      .unwrap_err()
      .to_string()
      .contains("Account changed")
  );
  assert!(relay.events.lock().is_empty());
  dm.close();
  current.dispose();
}

#[tokio::test]
async fn dm_legacy_mirrors_only_the_latest_expiration_when_enabled_and_wraps_never_mirror() {
  for (wrapped, mirror) in [(false, true), (false, false), (true, true)] {
    let (ctx, pool, alice, bob) = fixture();
    mailboxes(&ctx, &alice, &bob);
    let mut options = NostrMessageProtocolOptions::from(&ctx);
    options.mirror_expiration = mirror;
    let protocol = if wrapped {
      create_wrapped_message_protocol(options)
    } else {
      create_legacy_message_protocol(options)
    };
    let session = protocol_session(&protocol).await;
    let now = helpers::unix_now();
    for (timestamp, expiry) in [
      (now - 60, Some(3600)),
      (now - 70, Some(7200)),
      (now + 1, None),
    ] {
      let mut input = draft(if wrapped { 14 } else { 4 }, &[&["p", &alice]], "hello");
      input.created_at = timestamp;
      if let Some(duration) = expiry {
        input.tags.push(vec![
          "expiration".into(),
          (timestamp + duration).to_string(),
        ]);
      }
      let event = if wrapped {
        GiftWrapFactory::create(signer(2).as_ref(), &alice, input, Default::default())
          .await
          .unwrap()
      } else {
        input.content = signer(2).nip04_encrypt(&alice, "hello").await.unwrap();
        signer(2).sign_event(input).await.unwrap()
      };
      ctx.event_store.add(event);
      assert!(!history(&session).await.is_empty());
      if expiry == Some(3600) {
        continue;
      }
      let mut outbound = request(&bob);
      outbound.client_message_id = None;
      session
        .prepare_send(&outbound, &Default::default())
        .await
        .unwrap()
        .publish()
        .await
        .unwrap();
      let reply = pool
        .published
        .lock()
        .iter()
        .rev()
        .find(|(_, event)| tag(event, "p") == Some(&bob))
        .unwrap()
        .1
        .clone();
      let reply = if wrapped {
        crate::common::helpers::unlock_gift_wrap(&mut CachedEvent::new(reply), signer(2).as_ref())
          .await
          .unwrap()
          .into_event()
      } else {
        reply
      };
      let expected =
        (mirror && !wrapped && expiry.is_some()).then(|| (reply.created_at + 3600).to_string());
      assert_eq!(tag(&reply, "expiration"), expected.as_deref());
    }
    protocol.close();
  }
}

#[tokio::test]
async fn dm_wrapped_preflights_both_mailboxes_before_approval_and_never_uses_fallback() {
  for (sender, recipient) in [(true, None), (true, Some(false)), (false, Some(true))] {
    let (mut ctx, pool, alice, bob) = fixture();
    ctx.fallback_relays = configured(vec![FALLBACK.into()]);
    ctx.timeout = Duration::from_millis(20);
    if sender {
      ctx.event_store.add(sample(
        "sender",
        &alice,
        draft(10050, &[&["relay", ALICE]], ""),
      ));
    }
    if let Some(valid) = recipient {
      let row = if valid {
        draft(10050, &[&["relay", IN]], "")
      } else {
        draft(10050, &[], "")
      };
      ctx.event_store.add(sample("recipient", &bob, row));
    }
    let ctx = ctx
      .with_approval(|_| async { panic!("missing mailbox must stop this send before approval") });
    let mut options = config(vec![create_wrapped_message_protocol(&ctx)]);
    options.route_send = use_protocol("nip17");
    options.routing_timeout = Duration::from_secs(2);
    let dm = create_multi_protocol_dm_adapter(options).unwrap();
    assert!(
      dm.send(request(&bob))
        .await
        .unwrap_err()
        .to_string()
        .contains("Ineligible")
    );
    assert!(pool.published.lock().is_empty());
    dm.close();
  }
}

#[tokio::test]
async fn dm_forced_legacy_can_use_dm_relays_without_claiming_legacy_support() {
  let (mut ctx, pool, alice, bob) = fixture();
  ctx.event_store = EventStore::unverified();
  ctx.timeout = Duration::from_millis(20);
  mailboxes(&ctx, &alice, &bob);
  let protocol = create_legacy_message_protocol(&ctx);
  let session = protocol_session(&protocol).await;
  let found = session
    .discover(&request(&bob), &Default::default())
    .await
    .unwrap();
  assert_eq!(found.support, DmProtocolSupport::Unknown);
  assert_eq!(found.recipients[0].relays, [IN]);
  assert!(found.can_send);
  let mut options = config(vec![protocol]);
  options.route_send = use_protocol("nip04");
  options.routing_timeout = Duration::from_secs(2);
  let dm = create_multi_protocol_dm_adapter(options).unwrap();
  let reply = dm.send(request(&bob)).await.unwrap();
  assert!(reply.id.starts_with("nip04:"));
  assert_eq!(pool.published.lock()[0].0, [IN]);
}

#[tokio::test]
async fn wrapped_dm_mentions_keep_the_original_text_and_conversation_participants() {
  let (ctx, pool, alice, bob) = fixture();
  let probe = Arc::new(Probe::default());
  let ctx = ctx.with_signer(probe.clone());
  mailboxes(&ctx, &alice, &bob);
  let dm =
    create_multi_protocol_dm_adapter(config(vec![create_wrapped_message_protocol(&ctx)])).unwrap();
  let mut input = request(&bob);
  input.content = format!(
    "hello @{}",
    helpers::npub_encode(&signer(3).public_key()).unwrap()
  );
  let sent = dm.send(input.clone()).await.unwrap();
  assert!(probe.writes.load(Ordering::Relaxed) > 0);
  assert_eq!(sent.content, input.content);
  let wrap = pool
    .published
    .lock()
    .iter()
    .find(|(_, event)| tag(event, "p") == Some(&bob))
    .unwrap()
    .1
    .clone();
  let rumor =
    crate::common::helpers::unlock_gift_wrap(&mut CachedEvent::new(wrap), signer(2).as_ref())
      .await
      .unwrap();
  assert_eq!(rumor.content, input.content);
  let mut participants = crate::common::helpers::get_conversation_participants(&rumor).unwrap();
  participants.sort();
  let mut expected = vec![alice, bob];
  expected.sort();
  assert_eq!(participants, expected);
  assert!(
    dm.messages(DmQuery {
      conversation_id: Some(sent.conversation_id.clone()),
      ..Default::default()
    })
    .await
    .unwrap()
    .messages
    .contains(&sent)
  );
}

#[tokio::test]
async fn dm_sends_never_reach_the_signer_or_relay_if_the_host_declines() {
  for wrapped in [true, false] {
    let (ctx, pool, alice, bob) = fixture();
    mailboxes(&ctx, &alice, &bob);
    let probe = Arc::new(Probe::default());
    let ctx = ctx
      .with_signer(probe.clone())
      .with_approval(|_| async { false });
    let protocol = if wrapped {
      create_wrapped_message_protocol(&ctx)
    } else {
      create_legacy_message_protocol(&ctx)
    };
    let session = protocol_session(&protocol).await;
    assert!(matches!(
      session
        .prepare_send(&request(&bob), &Default::default())
        .await,
      Err(KehtoError::Denied)
    ));
    let aborted = DmOperationContext::default();
    aborted.signal.cancel();
    assert!(matches!(
      session.prepare_send(&request(&bob), &aborted).await,
      Err(KehtoError::Revoked)
    ));
    assert!(pool.published.lock().is_empty());
    assert_eq!(probe.writes.load(Ordering::Relaxed), 0);
    protocol.close();
  }
}

#[tokio::test]
async fn legacy_only_signer_can_send_direct_messages_and_rejects_groups_before_signing() {
  let (ctx, pool, _, bob) = fixture();
  let probe = Arc::new(Probe {
    legacy_only: true,
    ..Default::default()
  });
  let ctx = ctx.with_signer(probe.clone());
  let mut options = config(vec![
    create_wrapped_message_protocol(&ctx),
    create_legacy_message_protocol(&ctx),
  ]);
  options.route_send = use_protocol("nip04");
  options.routing_timeout = Duration::from_secs(2);
  let dm = create_multi_protocol_dm_adapter(options).unwrap();
  assert_eq!(dm.status().await.unwrap().implementations, ["nip04"]);
  let mut group = request(&bob);
  group.recipients.push(signer(3).public_key());
  assert!(
    dm.send(group)
      .await
      .unwrap_err()
      .to_string()
      .contains("Ineligible")
  );
  assert_eq!(probe.writes.load(Ordering::Relaxed), 0);
  assert!(pool.published.lock().is_empty());
  assert!(
    dm.send(request(&bob))
      .await
      .unwrap()
      .id
      .starts_with("nip04:")
  );
  assert_eq!(probe.writes.load(Ordering::Relaxed), 2);
  assert_eq!(pool.published.lock().len(), 1);
  dm.close();
}

#[tokio::test]
async fn logout_then_return_of_the_same_signer_invalidates_the_original_pending_dm() {
  let (ctx, pool, alice, bob) = fixture();
  mailboxes(&ctx, &alice, &bob);
  let signed_in: Arc<dyn Signer> = signer(1);
  let mut signers = BehaviorSubject::shared(Some(signed_in.clone()));
  let started = ApprovalSignal::new();
  let release = ApprovalSignal::new();
  let entered = started.clone();
  let granted = release.clone();
  let mut ctx = ctx
    .with_signer_stream(signers.clone().into_cloneable_boxed())
    .with_approval(move |_| {
      entered.cancel();
      let granted = granted.clone();
      async move {
        granted.cancelled().await;
        true
      }
    });
  ctx.decrypt = true;
  let dm = create_kehto_dm_service(&ctx, None).unwrap().adapter;
  let sending = dm.send(request(&bob));
  tokio::pin!(sending);
  tokio::select! {
    _ = started.cancelled() => {},
    result = &mut sending => panic!("stopped before approval {result:?}"),
  }
  let _ = signers.on_next(None);
  let _ = signers.on_next(Some(signed_in));
  let failure = tokio::time::timeout(Duration::from_secs(2), sending)
    .await
    .unwrap()
    .unwrap_err();
  assert!(failure.to_string().contains("Account changed"), "{failure}");
  release.cancel();
  tokio::task::yield_now().await;
  assert!(pool.published.lock().is_empty());
  dm.close();
}

#[tokio::test]
async fn legacy_owned_and_borrowed_protocols_retain_approved_sends_between_calls() {
  for owned in [false, true] {
    let relay = Relay::new();
    let options = legacy_options(&relay);
    let client = LegacyMessagesClient::new(options.clone()).unwrap();
    client.start().unwrap();
    let prompts = Arc::new(AtomicUsize::new(0));
    let calls = prompts.clone();
    let approval = DmApprovalOptions {
      approve: Some(Arc::new(move |_| {
        calls.fetch_add(1, Ordering::Relaxed);
        Box::pin(async { true })
      })),
      ..Default::default()
    };
    let source = if owned {
      LegacyMessageProtocolOptions::Owned {
        client_options: Box::new(options),
        approval,
      }
    } else {
      LegacyMessageProtocolOptions::Client {
        client: configured(Some(client.clone())),
        approval,
      }
    };
    let p = create_legacy_message_protocol(source).unwrap();
    let context = DmOperationContext::default();
    let input = request(&signer(2).public_key());
    let mut ids = HashSet::new();
    for _ in 0..2 {
      let session = protocol_session(&p).await;
      let sent = session
        .prepare_send(&input, &context)
        .await
        .unwrap()
        .publish()
        .await
        .unwrap();
      ids.insert(sent.id);
    }
    assert_eq!(prompts.load(Ordering::Relaxed), 1);
    assert_eq!(ids.len(), 1);
    assert_eq!(relay.events.lock().len(), 1);
    p.close();
    client.dispose();
  }
}

fn stream_fixture(
  options: impl FnOnce(&mut KehtoContext),
) -> (
  MultiProtocolDmAdapter,
  Arc<Probe>,
  KehtoContext,
  Arc<FakePool>,
) {
  let (ctx, pool, alice, bob) = fixture();
  *pool.live.lock() = Some(Subject::shared());
  let probe = Arc::new(Probe::default());
  let mut ctx = ctx.with_signer(probe.clone());
  ctx.timeout = Duration::from_secs(2);
  mailboxes(&ctx, &alice, &bob);
  options(&mut ctx);
  let mut protocol = NostrMessageProtocolOptions::from(&ctx);
  protocol.decryption_timeout = Some(Duration::from_secs(2));
  let mut routes = config(vec![create_wrapped_message_protocol(protocol)]);
  routes.routing_timeout = Duration::from_secs(2);
  routes.history_wait = Duration::from_secs(2);
  (
    create_multi_protocol_dm_adapter(routes).unwrap(),
    probe,
    ctx,
    pool,
  )
}

#[tokio::test]
async fn dm_live_updates_share_envelope_work_and_cancel_the_last_subscription_at_logout() {
  let mut active = BehaviorSubject::shared(None);
  let (dm, probe, ctx, pool) = stream_fixture(|ctx| {
    ctx.account = active.clone().into_cloneable_boxed();
  });
  let _ = active.on_next(Some(KehtoAccount {
    pubkey: signer(1).public_key(),
    signer: probe.clone(),
  }));
  let first = incoming(true, "deferred").await;
  let second = incoming(true, "fast").await;
  *probe.blocked.lock() = Some(first.content.clone());
  let one = Arc::new(Mutex::new(Vec::new()));
  let two = Arc::new(Mutex::new(Vec::new()));
  let mut ids = Vec::new();
  for events in [one.clone(), two.clone()] {
    ids.push(
      dm.subscribe(
        Default::default(),
        Arc::new(move |message| events.lock().push(message.content)),
      )
      .await
      .unwrap(),
    );
  }
  wait_until(|| !pool.requested.lock().is_empty()).await;
  ctx.event_store.add(first.into_event());
  wait_until(|| probe.calls.load(Ordering::Relaxed) == 1).await;
  ctx.event_store.add(second.into_event());
  wait_until(|| !one.lock().is_empty() && !two.lock().is_empty()).await;
  assert_eq!(*one.lock(), ["fast"]);
  assert_eq!(probe.calls.load(Ordering::Relaxed), 3);
  probe.gate.cancel();
  wait_until(|| one.lock().len() == 2 && two.lock().len() == 2).await;
  assert_eq!(*one.lock(), ["fast", "deferred"]);
  assert_eq!(*two.lock(), *one.lock());
  assert_eq!(probe.calls.load(Ordering::Relaxed), 4);
  dm.unsubscribe(&ids[0]);
  let drops = pool.live_drops.load(Ordering::Relaxed);
  let _ = active.on_next(None);
  wait_until(|| pool.live_drops.load(Ordering::Relaxed) > drops).await;
  assert!(!dm.status().await.unwrap().available);
  dm.close();
}

#[tokio::test]
async fn dm_live_replaces_changed_relay_lists_and_handles_silent_fallback_settings() {
  let (silent, _, _, _) = stream_fixture(|ctx| {
    ctx.fallback_relays = rx::never();
  });
  let id = silent
    .subscribe(Default::default(), Arc::new(drop))
    .await
    .unwrap();
  silent.unsubscribe(&id);
  silent.close();
  let (dm, _, ctx, pool) = stream_fixture(|_| {});
  let id = dm
    .subscribe(Default::default(), Arc::new(drop))
    .await
    .unwrap();
  assert!(id.starts_with("dm-"));
  wait_until(|| !pool.requested.lock().is_empty()).await;
  let mut next = sample(
    "change",
    &signer(1).public_key(),
    draft(10050, &[&["relay", FALLBACK]], ""),
  );
  next.created_at += 1;
  ctx.event_store.add(next);
  wait_until(|| {
    pool
      .requested
      .lock()
      .iter()
      .any(|(relays, _)| relays == &[FALLBACK])
  })
  .await;
  assert!(pool.live_drops.load(Ordering::Relaxed) > 0);
  dm.unsubscribe(&id);
  dm.close();
}

#[tokio::test]
async fn dm_unsubscribe_discards_pending_decryptions_and_queued_envelopes() {
  let (dm, probe, ctx, pool) = stream_fixture(|_| {});
  let first = incoming(true, "wait").await;
  let second = incoming(true, "queued").await;
  *probe.blocked.lock() = Some(first.content.clone());
  let messages = Arc::new(AtomicUsize::new(0));
  let delivered = messages.clone();
  let id = dm
    .subscribe(
      Default::default(),
      Arc::new(move |_| {
        delivered.fetch_add(1, Ordering::Relaxed);
      }),
    )
    .await
    .unwrap();
  wait_until(|| !pool.requested.lock().is_empty()).await;
  ctx.event_store.add(first.into_event());
  wait_until(|| probe.calls.load(Ordering::Relaxed) == 1).await;
  ctx.event_store.add(second.into_event());
  dm.unsubscribe(&id);
  wait_until(|| pool.live_drops.load(Ordering::Relaxed) > 0).await;
  probe.gate.cancel();
  for _ in 0..5 {
    tokio::task::yield_now().await;
  }
  assert_eq!(messages.load(Ordering::Relaxed), 0);
  assert_eq!(probe.calls.load(Ordering::Relaxed), 1);
  dm.close();
}

#[tokio::test]
async fn dm_history_honors_eose_and_waits_for_decryptions_but_releases_on_logout() {
  for logout in [false, true] {
    let mut account = BehaviorSubject::shared(None);
    let (dm, probe, ctx, pool) = stream_fixture(|ctx| {
      ctx.account = account.clone().into_cloneable_boxed();
    });
    let _ = account.on_next(Some(KehtoAccount {
      pubkey: signer(1).public_key(),
      signer: probe.clone(),
    }));
    let event = incoming(true, "history").await;
    *probe.blocked.lock() = Some(event.content.clone());
    ctx.event_store.add(event.into_event());
    let complete = Subject::shared();
    *pool.finite.lock() = Some(complete.clone());
    let pending = dm.conversations(Default::default());
    tokio::pin!(pending);
    assert!(pending.as_mut().now_or_never().is_none());
    wait_until(|| !pool.requested.lock().is_empty()).await;
    if logout {
      let _ = account.on_next(None);
      assert!(pending.await.is_err());
      wait_until(|| pool.finite_drops.load(Ordering::Relaxed) > 0).await;
    } else {
      complete.on_termination(rx::Termination::Completed);
      wait_until(|| pool.finite_drops.load(Ordering::Relaxed) > 0).await;
      assert!(pending.as_mut().now_or_never().is_none());
      probe.gate.cancel();
      assert_eq!(pending.await.unwrap().conversations.len(), 1);
    }
    dm.close();
  }
}
