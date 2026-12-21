use super::*;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::atomic::AtomicBool;

#[derive(Default, Clone)]
pub(in crate::extra::kehto) struct Frame {
  installed: Arc<Mutex<Option<(FrameDocument, KehtoFramePort)>>>,
  pub(in crate::extra::kehto) output: Arc<Mutex<Vec<Value>>>,
  detached: Arc<AtomicBool>,
  fail: bool,
  on_connected: Option<Arc<dyn Fn() + Send + Sync>>,
  cleared: Arc<AtomicUsize>,
  intent: Option<tokio::sync::mpsc::Sender<Value>>,
}

impl NappletFrame for Frame {
  fn is_connected(&self) -> bool {
    if let Some(callback) = &self.on_connected {
      callback();
    }
    !self.detached.load(Ordering::Relaxed)
  }
  fn install(&self, document: FrameDocument, port: KehtoFramePort) -> KehtoResult<()> {
    if self.fail {
      return Err(KehtoError::Closed);
    }
    *self.installed.lock() = Some((document, port));
    Ok(())
  }
  fn deliver(&self, message: &Value) -> bool {
    if let Some(callback) = &self.intent {
      let archetype = match message["type"].as_str() {
        Some("intent.deliver") => Some(message["delivery"].to_string()),
        Some("intent.changed") => Some("barrier".to_owned()),
        _ => None,
      };
      if let Some(archetype) = archetype {
        return callback
          .try_send(json!({"type":"intent.available","archetype":archetype}))
          .is_ok();
      }
    }
    self.output.lock().push(message.clone());
    true
  }
  fn clear(&self) -> KehtoResult<()> {
    self.cleared.fetch_add(1, Ordering::Relaxed);
    self.installed.lock().take();
    Ok(())
  }
}

impl Frame {
  fn port(&self) -> KehtoFramePort {
    self.installed.lock().as_ref().unwrap().1.clone()
  }
  fn document(&self) -> FrameDocument {
    self.installed.lock().as_ref().unwrap().0.clone()
  }
  async fn ready(&self) {
    self.port().loaded().unwrap();
    assert!(
      self
        .port()
        .receive(json!({"type":"shell.ready"}))
        .await
        .unwrap()
    );
  }
  async fn rpc(&self, message: Value) -> Value {
    self.rpc_id("same-id", message).await
  }
  async fn rpc_id(&self, id: &str, mut message: Value) -> Value {
    message["id"] = json!(id);
    let offset = self.output.lock().len();
    assert!(self.port().receive(message).await.unwrap());
    let sent = self.output.lock();
    assert!(sent.len() > offset);
    sent.last().unwrap().clone()
  }
}

async fn manifest(kind: u64, bytes: &[u8]) -> Event {
  let hash = hex::encode(Sha256::digest(bytes));
  let mut event = draft(
    kind,
    &[&["x", &hash], &["server", "https://artifact.example.com/"]],
    "Sample",
  );
  if kind == 35129 {
    event.tags.push(vec!["d".into(), "demo".into()]);
  }
  signer(1).sign_event(event).await.unwrap()
}

fn blob(bytes: &'static [u8]) -> KehtoResolveOptions {
  KehtoResolveOptions {
    fetch_blob: Some(Arc::new(move |_, _| {
      Box::pin(async move { Ok(bytes.to_vec()) })
    })),
    ..Default::default()
  }
}

async fn resolve(host: &KehtoHost) -> KehtoNappletInstance {
  host
    .resolve(&manifest(35129, b"hello").await, &blob(b"hello"))
    .await
    .unwrap()
}

pub(in crate::extra::kehto) async fn mounted(host: &KehtoHost) -> (KehtoNappletInstance, Frame) {
  let instance = resolve(host).await;
  let frame = Frame::default();
  instance.mount(&KehtoFrame::new(frame.clone())).unwrap();
  frame.ready().await;
  instance.when_ready().await.unwrap();
  (instance, frame)
}

#[derive(Default)]
struct Echo {
  registered: AtomicUsize,
  destroyed: AtomicUsize,
  unregistered: AtomicUsize,
  runtime: Mutex<Option<KehtoRuntime>>,
  delivered: Mutex<Vec<Value>>,
}

#[async_trait]
impl KehtoService for Echo {
  fn on_registered(&self, runtime: KehtoRuntime) {
    self.registered.fetch_add(1, Ordering::Relaxed);
    *self.runtime.lock() = Some(runtime);
  }
  fn on_window_destroyed(&self, _id: &str) -> KehtoResult<()> {
    self.destroyed.fetch_add(1, Ordering::Relaxed);
    Ok(())
  }
  fn on_unregistered(&self) -> KehtoResult<()> {
    self.unregistered.fetch_add(1, Ordering::Relaxed);
    Ok(())
  }
  async fn handle_message(
    &self,
    call: &ServiceCall,
    message: &Value,
  ) -> KehtoResult<Option<Value>> {
    match call.operation.as_str() {
      "intent.available" => {
        self.delivered.lock().push(message.clone());
        Ok(None)
      }
      "intent.invalid" => Ok(Some(json!("bad"))),
      "intent.wait" => std::future::pending().await,
      "intent.ping" => Ok(Some(
        json!({"response":message["payload"],"source":call.window_id}),
      )),
      _ => Ok(None),
    }
  }
}

fn custom(echo: &Arc<Echo>) -> KehtoHostOptions {
  let mut options = KehtoHostOptions::default();
  options.services.insert("intent".into(), echo.clone());
  options
}

#[tokio::test]
async fn host_isolates_each_verified_frame_and_delivers_a_single_initialization() {
  let (ctx, _, alice, _) = fixture();
  let echo = Arc::new(Echo::default());
  let mut options = custom(&echo);
  let prompts = Arc::new(Mutex::new(Vec::new()));
  let log = prompts.clone();
  options.shell.permissions = Some(KehtoPermissions {
    admit: Some(Arc::new(move |req| {
      log.lock().push(req);
      Box::pin(async { Ok(true) })
    })),
    ..Default::default()
  });
  options.shell.filter_napplet_message = Some(Arc::new(|_, m| m["type"] != "intent.skip"));
  options.shell.can_send = Some(Arc::new(|_, m| m["type"] != "intent.deny"));
  let host = create_kehto_host(&ctx, options).unwrap();
  let other = create_kehto_host(&ctx, Default::default()).unwrap();
  let a = resolve(&host).await;
  let b = resolve(&host).await;
  let c = resolve(&other).await;
  assert_eq!(echo.registered.load(Ordering::Relaxed), 1);
  assert_ne!(a.window_id(), b.window_id());
  assert_eq!(a.resolved().aggregate_hash, b.resolved().aggregate_hash);
  assert!(a.window().is_none());
  assert!(a.environment().is_none());
  assert!(!a.send(&json!({"type":"intent.deliver"})));
  let frame = Frame::default();
  let handle = KehtoFrame::new(frame.clone());
  frame.detached.store(true, Ordering::Relaxed);
  assert!(a.mount(&handle).is_err());
  frame.detached.store(false, Ordering::Relaxed);
  a.mount(&handle).unwrap();
  a.mount(&handle).unwrap();
  assert!(a.window().is_some());
  assert_eq!(handle.window_id().as_deref(), Some(a.window_id()));
  assert!(host.is_registered(a.window_id()));
  assert!(!other.is_registered(a.window_id()));
  let doc = frame.document();
  assert_eq!(doc.window_id, a.window_id());
  assert_eq!(doc.environment.services, ["intent"]);
  assert_eq!(doc.sandbox, "allow-scripts");
  assert_eq!(doc.referrer_policy, "no-referrer");
  assert_eq!(doc.frame_policy, "frame-src 'none'");
  assert_eq!(doc.principal.manifest_key, format!("35129:{alice}:demo"));
  assert_eq!(&*doc.html, "hello");
  assert!(c.mount(&handle).is_err());
  assert!(b.mount(&handle).is_err());
  assert!(a.mount(&KehtoFrame::new(Frame::default())).is_err());
  let port = frame.port();
  assert!(!port.receive(json!({})).await.unwrap());
  assert!(port.receive(json!({"type":"shell.ready"})).await.unwrap());
  assert!(a.when_ready().now_or_never().is_none());
  port.loaded().unwrap();
  a.when_ready().await.unwrap();
  assert!(port.receive(json!({"type":"shell.ready"})).await.unwrap());
  assert_eq!(
    frame
      .output
      .lock()
      .iter()
      .filter(|v| v["type"] == "shell.init")
      .count(),
    1
  );
  assert_eq!(prompts.lock().len(), 1);
  assert!(!prompts.lock()[0].available.contains(&"shell".to_string()));
  let second = Frame::default();
  b.mount(&KehtoFrame::new(second.clone())).unwrap();
  second.ready().await;
  assert!(!port.receive(json!({"type":"intent.skip"})).await.unwrap());
  assert!(!port.receive(json!({"type":"relay.unknown"})).await.unwrap());
  assert!(!port.receive(json!({"type":"unknown.x"})).await.unwrap());
  assert!(
    port
      .receive(json!({"type":"intent.invalid"}))
      .await
      .is_err()
  );
  let ping = json!({"type":"intent.ping","payload":17});
  for (instance, frame) in [(&a, &frame), (&b, &second)] {
    let response = frame.rpc(ping.clone()).await;
    assert_eq!(response["response"], 17);
    assert_eq!(response["source"], instance.window_id());
    assert_eq!(response["id"], "same-id");
    assert_eq!(response["type"], "intent.ping.result");
  }
  assert!(a.send(&json!({"type":"intent.deliver"})));
  assert!(!a.send(&json!({"type":"unknown.push"})));
  assert!(!a.send(&json!({"type":"intent.deny"})));
  frame.detached.store(true, Ordering::Relaxed);
  assert!(!a.send(&json!({"type":"intent.deliver"})));
  frame.detached.store(false, Ordering::Relaxed);
  let wait = port.receive(json!({"type":"intent.wait"}));
  tokio::pin!(wait);
  assert!(wait.as_mut().now_or_never().is_none());
  port.loaded().unwrap();
  assert!(!wait.await.unwrap());
  assert!(a.destroyed());
  assert!(!port.receive(ping).await.unwrap());
  assert_eq!(frame.cleared.load(Ordering::Relaxed), 1);
  assert!(b.send(&json!({"type":"intent.changed"})));
  let active = host.bridge().get_user_pubkey().unwrap_or_default();
  host.block(&active, "demo", &b.resolved().aggregate_hash);
  assert!(!b.send(&json!({"type":"intent.changed"})));
  host.revoke_napplet(b.window_id()).unwrap();
  assert_eq!(
    host.revoke_napplet(b.window_id()),
    Err(KehtoError::NotFound)
  );
  assert_eq!(echo.destroyed.load(Ordering::Relaxed), 2);
  assert!(b.destroyed());
  b.destroy().unwrap();
  host.destroy().unwrap();
  assert_eq!(echo.unregistered.load(Ordering::Relaxed), 1);
  c.mount(&handle).unwrap();
  frame.ready().await;
  assert!(c.environment().unwrap().services.is_empty());
  assert!(c.send(&json!({"type":"identity.changed","pubkey":""})));
  assert!(!c.send(&json!({"type":"intent.changed"})));
  drop(other);
  assert!(c.destroyed());
  assert!(c.mount(&handle).is_err());
  c.destroy().unwrap();
}

#[tokio::test]
async fn host_verifies_manifest_content_and_caches_only_digest_checked_bytes() {
  let (ctx, _, _, _) = fixture();
  let (resource, log) = mock_resource(&ctx);
  let cache = Arc::new(MemoryArtifactCache::new(1.try_into().unwrap()));
  cache.put(HELLO_HASH, b"old".to_vec()).await.unwrap();
  let host = create_kehto_host(
    &ctx,
    KehtoHostOptions {
      cache: Some(cache.clone()),
      fetch: resource.fetcher,
      ..Default::default()
    },
  )
  .unwrap();
  let event = manifest(5129, b"hello").await;
  let first = host.resolve(&event, &Default::default()).await.unwrap();
  assert_eq!(first.source(), ArtifactSource::Fetch);
  assert_eq!(first.resolved().principal().manifest_key, event.id);
  let second = host.resolve(&event, &Default::default()).await.unwrap();
  assert_eq!(second.source(), ArtifactSource::Cache);
  assert_eq!(log.lock().len(), 1);
  assert_eq!(cache.get(HELLO_HASH).await.unwrap().unwrap(), b"hello");
  assert!(
    host
      .resolve(&manifest(1, b"hello").await, &blob(b"hello"))
      .await
      .is_err()
  );
  let mut forged = event.clone();
  forged.content.push('!');
  assert!(host.resolve(&forged, &Default::default()).await.is_err());
  assert!(
    host
      .resolve(&manifest(35129, b"good").await, &blob(b"bad"))
      .await
      .is_err()
  );
  assert!(
    host
      .resolve(&manifest(15129, b"\xff").await, &blob(b"\xff"))
      .await
      .is_err()
  );
  let slow = KehtoResolveOptions {
    fetch_blob: Some(Arc::new(|_, _| Box::pin(std::future::pending()))),
    ..Default::default()
  };
  let pending_event = manifest(35129, b"pending").await;
  let pending = host.resolve(&pending_event, &slow);
  tokio::pin!(pending);
  assert!(pending.as_mut().now_or_never().is_none());
  host.destroy().unwrap();
  assert_eq!(
    pending.await.err(),
    Some(KehtoError::Invalid("Kehto host is destroyed"))
  );
  assert!(host.resolve(&event, &blob(b"hello")).await.is_err());
  assert!(first.destroyed());
  assert!(first.when_ready().await.is_err());
  assert!(first.mount(&KehtoFrame::new(Frame::default())).is_err());
}

#[tokio::test(start_paused = true)]
async fn host_rejects_late_or_denied_initialization_and_completes_cleanup_after_errors() {
  let (mut ctx, _, _, _) = fixture();
  ctx.capacity = Capacity::new(1).unwrap();
  let echo = Arc::new(Echo::default());
  let mut options = custom(&echo);
  options.ready_timeout = Duration::ZERO;
  assert!(create_kehto_host(&ctx, options.clone()).is_err());
  options.ready_timeout = Duration::from_secs(2);
  let host = create_kehto_host(&ctx, options.clone()).unwrap();
  let instance = resolve(&host).await;
  assert_eq!(
    host
      .resolve(&manifest(35129, b"hello").await, &blob(b"hello"))
      .await
      .err(),
    Some(KehtoError::Saturated)
  );
  let frame = KehtoFrame::new(Frame::default());
  instance.mount(&frame).unwrap();
  assert_eq!(
    instance.when_ready().await.unwrap_err().to_string(),
    "Napplet initialization timed out"
  );
  assert!(instance.destroyed());
  assert!(frame.window_id().is_none());
  assert!(instance.mount(&frame).is_err());
  let bad = resolve(&host).await;
  assert!(
    bad
      .mount(&KehtoFrame::new(Frame {
        fail: true,
        ..Default::default()
      }))
      .is_err()
  );
  assert!(bad.destroyed());
  let unused = resolve(&host).await;
  unused.destroy().unwrap();
  assert!(unused.when_ready().await.is_err());
  let mut restricted = options.clone();
  restricted.shell.domains = Some(vec!["identity".into()]);
  let limited = create_kehto_host(&ctx, restricted).unwrap();
  assert!(resolve(&limited).await.mount(&frame).is_err());
  let revocations = Arc::new(AtomicUsize::new(0));
  let revoked = revocations.clone();
  options.shell.on_napplet_revoked = Some(Arc::new(move |_| {
    revoked.fetch_add(1, Ordering::Relaxed);
  }));
  options.shell.close_scoped_relay = Some(Arc::new(|_| Err(KehtoError::Closed)));
  options.shell.permissions = Some(KehtoPermissions {
    admit: Some(Arc::new(|_| Box::pin(async { Ok(false) }))),
    ..Default::default()
  });
  let denied = create_kehto_host(&ctx, options.clone()).unwrap();
  let rejected = resolve(&denied).await;
  let view = Frame::default();
  rejected.mount(&KehtoFrame::new(view.clone())).unwrap();
  assert!(
    view
      .port()
      .receive(json!({"type":"shell.ready"}))
      .await
      .is_err()
  );
  assert!(rejected.destroyed());
  options.shell.permissions = None;
  let cleanup = create_kehto_host(&ctx, options).unwrap();
  let (instance, _) = mounted(&cleanup).await;
  assert!(
    cleanup
      .destroy()
      .unwrap_err()
      .to_string()
      .contains("operation closed")
  );
  assert_eq!(revocations.load(Ordering::Relaxed), 2);
  assert!(instance.destroyed());
  cleanup.destroy().unwrap();
}

#[tokio::test]
async fn shell_adapter_tracks_live_snapshots_validates_events_and_drains_cleanup_once() {
  let (mut ctx, _, alice, bob) = fixture();
  ctx.capacity = Capacity::new(1).unwrap();
  let active = KehtoAccount {
    signer: signer(1),
    pubkey: alice.clone(),
  };
  let mut accounts = BehaviorSubject::shared(Some(active));
  ctx.account = accounts.clone().into_cloneable_boxed();
  let adapter = create_kehto_shell_adapter(&ctx, Default::default());
  assert_eq!(adapter.get_user_pubkey(), Some(alice.clone()));
  assert!(adapter.get_signer(Some("window".into())).is_some());
  assert_eq!(adapter.get_relay_config().outbox, [ALICE]);
  assert_eq!(adapter.select_relay_tier(&notes(&bob)), [OUT]);
  assert!(!adapter.is_available("upload"));
  assert!(adapter.upload_rails().is_empty());
  let event = sample("unchecked", &bob, draft(1, &[], ""));
  assert!(adapter.verify_event(&event));
  assert!(!adapter.publish_to_scoped_relay("a", &event));
  adapter.open_scoped_relay("a").unwrap();
  adapter.close_scoped_relay("a").unwrap();
  let _ = accounts.on_next(None);
  assert!(adapter.get_signer(None).is_none());
  let callbacks = Arc::new(AtomicUsize::new(0));
  let track = |key: &str| {
    let calls = callbacks.clone();
    adapter.track_subscription(
      key.into(),
      Box::new(move || {
        calls.fetch_add(1, Ordering::Relaxed);
        Ok(())
      }),
    )
  };
  track("foo").unwrap();
  assert_eq!(track("bar"), Err(KehtoError::Saturated));
  track("foo").unwrap();
  adapter.untrack_subscription("foo").unwrap();
  adapter.untrack_subscription("foo").unwrap();
  track("foo").unwrap();
  adapter
    .stop(KehtoStopOptions {
      services: Some(false),
    })
    .unwrap();
  adapter.stop(Default::default()).unwrap();
  track("bar").unwrap();
  assert_eq!(callbacks.load(Ordering::Relaxed), 4);
  let _ = accounts.on_next(Some(KehtoAccount {
    signer: signer(2),
    pubkey: bob.clone(),
  }));
  assert_eq!(adapter.get_user_pubkey(), None);
  ctx.event_store = EventStore::new();
  let mut options = KehtoShellAdapterOptions::default();
  options
    .services
    .insert("upload".into(), Arc::new(create_kehto_upload_service(&ctx)));
  options.overrides.select_relay_tier = Some(Arc::new(|_| vec![FALLBACK.into()]));
  options.overrides.open_scoped_relay = Some(Arc::new(|_| Err(KehtoError::Closed)));
  options.overrides.publish_to_scoped_relay = Some(Arc::new(|window, event| {
    window == "ok" && event.id == "unchecked"
  }));
  let second = create_kehto_shell_adapter(&ctx, options);
  assert_eq!(second.upload_rails(), ["blossom"]);
  assert_eq!(second.select_relay_tier(&notes(&bob)), [FALLBACK]);
  assert_eq!(second.open_scoped_relay("a"), Err(KehtoError::Closed));
  assert!(second.publish_to_scoped_relay("ok", &event));
  assert!(!second.verify_event(&event));
  second.stop(Default::default()).unwrap();
}

#[tokio::test]
async fn host_broadcasts_identity_changes_until_shutdown_and_tracks_incoming_messages() {
  let (mut ctx, _, alice, _) = fixture();
  let mut accounts = BehaviorSubject::shared(None);
  ctx.account = accounts.clone().into_cloneable_boxed();
  let log = Arc::new(Mutex::new(Vec::new()));
  let captured = log.clone();
  let mut options = KehtoHostOptions::default();
  options.shell.on_napplet_message = Some(Arc::new(move |id, message| {
    captured.lock().push((id.to_string(), message.clone()))
  }));
  let host = create_kehto_host(&ctx, options).unwrap();
  let (instance, frame) = mounted(&host).await;
  assert_eq!(log.lock()[0].0, instance.window_id());
  let account = Some(KehtoAccount {
    signer: signer(1),
    pubkey: alice.clone(),
  });
  let _ = accounts.on_next(account.clone());
  let _ = accounts.on_next(account.clone());
  assert_eq!(
    frame.output.lock().last().unwrap(),
    &json!({"type":"identity.changed","pubkey":alice})
  );
  let _ = accounts.on_next(None);
  assert_eq!(frame.output.lock().last().unwrap()["pubkey"], "");
  let sent = frame.output.lock().len();
  host.destroy().unwrap();
  let _ = accounts.on_next(account);
  assert_eq!(frame.output.lock().len(), sent);
}

fn test_services(ctx: &KehtoContext) -> ServiceRegistry {
  let mut services = ServiceRegistry::new();
  services.insert("common".into(), Arc::new(create_kehto_common_service(ctx)));
  services.insert("lists".into(), Arc::new(create_kehto_lists_service(ctx)));
  services.insert(
    "identity".into(),
    Arc::new(create_kehto_identity_service(ctx)),
  );
  services.insert("resource".into(), Arc::new(mock_resource(ctx).0));
  services.insert("upload".into(), Arc::new(mock_upload(ctx).0));
  services.insert("count".into(), Arc::new(create_kehto_count_service(ctx)));
  services.insert("outbox".into(), Arc::new(create_kehto_outbox_service(ctx)));
  services.insert(
    "cvm".into(),
    Arc::new(
      create_kehto_cvm_service(
        ctx,
        KehtoCvmOptions {
          default_relays: vec![OUT.to_string()],
          ..Default::default()
        },
      )
      .unwrap(),
    ),
  );
  services
}

fn authorized(ctx: &KehtoContext) -> (KehtoHost, Arc<Mutex<Vec<PermissionRequest>>>) {
  let prompts = Arc::new(Mutex::new(Vec::new()));
  let log = prompts.clone();
  let permissions = KehtoPermissions {
    prompt: Some(Arc::new(move |request| {
      let granted = request
        .missing
        .iter()
        .all(|scope| !scope.scope.contains("denied"));
      log.lock().push(request);
      Box::pin(async move { Ok(granted) })
    })),
    ..Default::default()
  };
  let options = KehtoHostOptions {
    services: test_services(ctx),
    shell: KehtoShellOverrides {
      permissions: Some(permissions),
      ..Default::default()
    },
    ..Default::default()
  };
  (create_kehto_host(ctx, options).unwrap(), prompts)
}

#[tokio::test(start_paused = true)]
async fn common_nip19_round_trips_public_references_without_signing_or_contacting_relays() {
  let (ctx, pool, alice, bob) = fixture();
  let (host, prompts) = authorized(&ctx);
  let (_, frame) = mounted(&host).await;
  for mut input in [
    json!({"type":"npub","hex":alice}),
    json!({"type":"note","hex":bob}),
    json!({"type":"nprofile","pubkey":bob,"relays":[]}),
    json!({"type":"naddr","pubkey":bob,"identifier":"資料","kind":30023,"relays":[IN,OUT]}),
    json!({"type":"nevent","eventId":bob,"relays":[]}),
    json!({"type":"nevent","eventId":alice,"author":bob,"kind":0,"relays":[IN,IN]}),
    json!({"type":"nrelay","relay":OUT}),
    json!({"type":"nrelay","relay":format!("wss://relay.invalid/{}", "a".repeat(1024))}),
  ] {
    let encoded = frame
      .rpc(json!({"type":"common.encodeNip19","input":input}))
      .await;
    assert_eq!(encoded["type"], "common.encodeNip19.result");
    assert_eq!(encoded["nip19Type"], input["type"]);
    assert_eq!(encoded["ok"], true);
    let decoded = frame
      .rpc(json!({"type":"common.decodeNip19","value":encoded["value"]}))
      .await;
    input["nip19Type"] = input["type"].clone();
    input["type"] = json!("common.decodeNip19.result");
    input["id"] = json!("same-id");
    input["ok"] = json!(true);
    assert_eq!(decoded, input);
  }
  assert!(prompts.lock().is_empty());
  assert!(pool.requested.lock().is_empty());
  assert!(pool.published.lock().is_empty());
  host.destroy().unwrap();
}

#[tokio::test(start_paused = true)]
async fn common_nip19_rejects_malformed_and_private_references_without_echoing_input() {
  use bech32::{Bech32, Fe32, Fe32IterExt, Hrp};
  let (ctx, ..) = fixture();
  let (host, _) = authorized(&ctx);
  let (_, frame) = mounted(&host).await;
  let private = bech32::encode::<Bech32>(Hrp::parse_unchecked("nsec"), &[7; 32]).unwrap();
  let incomplete = [Fe32::P]
    .into_iter()
    .with_checksum::<Bech32>(&Hrp::parse_unchecked("nrelay"))
    .chars()
    .collect::<String>();
  for kind in ["npub", "note", "nprofile", "naddr", "nevent", "nrelay"] {
    let response = frame
      .rpc(json!({"type":"common.encodeNip19","input":{"type":kind}}))
      .await;
    assert_eq!(response["error"], "invalid request", "{kind}");
    assert_eq!(response["ok"], false);
  }
  for (request, error) in [
    (json!({"type":"common.encodeNip19"}), "invalid input"),
    (
      json!({"type":"common.encodeNip19","input":{"type":"nsec"}}),
      "unsupported NIP-19 type",
    ),
    (
      json!({"type":"common.encodeNip19","input":{"type":"nevent","id":"a".repeat(64)}}),
      "invalid request",
    ),
    (
      json!({"type":"common.encodeNip19","input":{"type":"npub","hex":"no"}}),
      "NIP-19 encode failed",
    ),
    (json!({"type":"common.decodeNip19"}), "invalid value"),
    (
      json!({"type":"common.decodeNip19","value":private}),
      "unsupported NIP-19 type",
    ),
    (
      json!({"type":"common.decodeNip19","value":"npub1!"}),
      "NIP-19 decode failed",
    ),
    (
      json!({"type":"common.decodeNip19","value":"nrelay1!"}),
      "invalid nrelay value",
    ),
    (
      json!({"type":"common.decodeNip19","value":incomplete}),
      "invalid nrelay value",
    ),
  ] {
    let response = format!("{}.result", request["type"].as_str().unwrap());
    assert_eq!(
      frame.rpc(request).await,
      json!({"type":response,"id":"same-id","ok":false,"error":error})
    );
  }
  host.destroy().unwrap();
}

#[tokio::test(start_paused = true)]
async fn host_service_dispatch_scopes_common_list_count_and_identity_operations() {
  let (ctx, pool, alice, bob) = fixture();
  let event = signer(2).sign_event(draft(1, &[], "test")).await.unwrap();
  ctx.event_store.add(event.clone());
  ctx
    .event_store
    .add(sample("profile", &bob, draft(0, &[], r#"{"name":"Bob"}"#)));
  pool.counts.lock().push(BTreeMap::from([(
    OUT.into(),
    CountOutcome {
      count: 17,
      approximate: None,
    },
  )]));
  let (host, prompts) = authorized(&ctx);
  let (instance, frame) = mounted(&host).await;
  assert!(
    instance
      .environment()
      .unwrap()
      .services
      .contains(&"cvm".into())
  );
  assert_eq!(
    frame.rpc(json!({"type":"identity.getPublicKey"})).await["pubkey"],
    alice
  );
  assert_eq!(
    frame
      .rpc(json!({"type":"count.query","filters":notes(&bob)}))
      .await["count"],
    17
  );
  let profile = frame
    .rpc(json!({"type":"common.getProfile","target":bob}))
    .await;
  assert_eq!(profile["profile"]["name"], "Bob");
  assert_eq!(
    frame
      .rpc(json!({"type":"common.follow","pubkeys":[bob]}))
      .await["ok"],
    true
  );
  assert_eq!(
    frame.rpc(json!({"type":"common.follows"})).await["pubkeys"],
    json!([bob])
  );
  assert_eq!(
    frame
      .rpc(json!({"type":"common.unfollow","pubkeys":[bob]}))
      .await["ok"],
    true
  );
  assert_eq!(
    frame
      .rpc(json!({"type":"common.react","targetEventId":event.id,"reaction":"+"}))
      .await["event"]["kind"],
    7
  );
  for target in [
    json!({"type":"event","id":event.id}),
    json!({"type":"pubkey","pubkey":bob}),
  ] {
    assert_eq!(
      frame
        .rpc(json!({"type":"common.report","target":target,"reason":"spam"}))
        .await["event"]["kind"],
      1984
    );
  }
  assert_eq!(
    frame.rpc(json!({"type":"lists.supported"})).await["lists"]
      .as_array()
      .unwrap()
      .len(),
    19
  );
  for op in ["lists.add", "lists.remove"] {
    let result = frame
      .rpc(json!({"type":op,"list":by_name("bookmarks"),"items":[item("event",&event.id)]}))
      .await;
    assert_eq!(result["ok"], true, "{result}");
  }
  assert_eq!(
    frame
      .rpc(json!({"type":"lists.add","list":by_name("unknown"),"items":[]}))
      .await["error"],
    "unsupported-list"
  );
  let cvm = frame.rpc(json!({"type":"cvm.discover"})).await;
  assert_eq!(cvm["servers"], json!([]));
  assert!(
    pool
      .requested
      .lock()
      .iter()
      .any(|(relays, filters)| relays == &[OUT.trim_end_matches('/')]
        && filters[0].kinds == Some(vec![11316, 11317]))
  );
  assert!(
    prompts
      .lock()
      .iter()
      .all(|p| p.window_id == instance.window_id() && p.principal.artifact_hash == HELLO_HASH)
  );
  assert!(
    prompts
      .lock()
      .iter()
      .any(|p| p.operation == "common.react" && p.missing.iter().any(|r| r.scope == event.id))
  );
  for kind in ["common", "lists", "count", "resource", "outbox", "upload"] {
    assert!(
      frame
        .port()
        .receive(json!({"type":format!("{kind}.unsupported"),"id":"unused"}))
        .await
        .unwrap()
    );
  }
  host.destroy().unwrap();
}

#[tokio::test(start_paused = true)]
async fn host_uses_approved_outbox_routes_for_reads_subscriptions_and_signed_publications() {
  let (mut ctx, pool, alice, bob) = fixture();
  ctx.allow_relay_hints = true;
  let note = signer(2).sign_event(draft(1, &[], "note")).await.unwrap();
  ctx.event_store.add(note.clone());
  let approvals = Arc::new(Mutex::new(Vec::new()));
  let captured = approvals.clone();
  ctx = ctx.with_approval(move |request| {
    captured.lock().push(request);
    async { true }
  });
  let (host, prompts) = authorized(&ctx);
  let (instance, frame) = mounted(&host).await;
  let plan = frame
    .rpc(json!({"type":"outbox.resolveRelays","target":{"authors":[bob],"direction":"read"}}))
    .await;
  assert_eq!(plan["plan"]["relays"], json!([OUT]));
  let get = json!({"type":"outbox.getEvent","eventId":note.id,"options":{"author":bob}});
  let result = frame.rpc(get.clone()).await;
  assert_eq!(result["result"]["event"]["id"], note.id, "{result}");
  let events = frame
    .rpc(json!({"type":"outbox.query","filters":notes(&bob)}))
    .await;
  assert_eq!(events["events"][0]["event"]["content"], "note");
  let publish = json!({"type":"outbox.publish","event":{"kind":1,"content":"send","tags":[]},"options":{"relays":[FALLBACK]}});
  let result = frame.rpc(publish.clone()).await;
  assert_eq!(result["ok"], true, "{result}");
  assert_eq!(result["event"]["pubkey"], alice);
  assert!(result.get("error").is_none());
  assert_eq!(pool.published.lock().last().unwrap().0, [ALICE, FALLBACK]);
  assert_eq!(
    approvals.lock()[0].window_id.as_deref(),
    Some(instance.window_id())
  );
  assert!(prompts.lock().iter().any(|p| {
    p.operation == "outbox.publish"
      && p
        .missing
        .iter()
        .any(|r| r.scope == "wss://fallback.relay.com")
  }));
  let denied=frame.rpc(json!({"type":"outbox.publish","event":draft(1,&[],"test"),"options":{"relays":["wss://denied.example"]}})).await;
  assert_eq!(denied["ok"], false);
  assert_eq!(pool.published.lock().len(), 1);
  let subscribe = json!({"type":"outbox.subscribe","filters":notes(&bob),"subId":"live"});
  let close = json!({"type":"outbox.close","subId":"live"});
  assert!(frame.port().receive(subscribe.clone()).await.unwrap());
  wait_until(|| {
    frame
      .output
      .lock()
      .iter()
      .any(|message| message["type"] == "outbox.event")
  })
  .await;
  assert_eq!(
    frame.rpc(subscribe.clone()).await["error"],
    "duplicate request"
  );
  assert_eq!(frame.rpc(close.clone()).await["type"], "outbox.closed");
  let legacy = create_kehto_host(
    &ctx,
    KehtoHostOptions {
      services: test_services(&ctx),
      ..Default::default()
    },
  )
  .unwrap();
  let (_, second) = mounted(&legacy).await;
  assert_eq!(second.rpc(get).await["result"]["event"]["id"], note.id);
  assert_eq!(second.rpc(publish).await["ok"], false);
  assert_eq!(
    second
      .rpc(json!({"type":"outbox.query","filters":[]}))
      .await["ok"],
    false
  );
  assert_eq!(
    second
      .rpc(json!({"type":"outbox.publish","event":"bad"}))
      .await["ok"],
    false
  );
  assert!(second.port().receive(subscribe).await.unwrap());
  assert_eq!(second.rpc(close).await["type"], "outbox.closed");
  assert_eq!(
    second
      .rpc(
        json!({"type":"lists.remove","list":by_name("bookmarks"),"items":[item("event",&note.id)]})
      )
      .await["ok"],
    true
  );
  assert_eq!(
    second.rpc(json!({"type":"common.follows"})).await["ok"],
    true
  );
}

#[tokio::test(start_paused = true)]
async fn host_mediates_blob_requests_upload_progress_and_cross_window_status() {
  let (mut ctx, _, _, _) = fixture();
  ctx.fallback_blossom_servers = configured(vec!["https://store.example.com".into()]);
  let (host, prompts) = authorized(&ctx);
  let (_, a) = mounted(&host).await;
  let (_, b) = mounted(&host).await;
  assert!(a.rpc(json!({"type":"resource.info"})).await["info"]["schemes"].is_array());
  let result = a
    .rpc(json!({"type":"resource.bytes","url":"https://files.example.com/read"}))
    .await;
  assert_eq!(result["blob"], "aGVsbG8=");
  assert!(result.get("ok").is_none());
  let denied = a
    .rpc(json!({"type":"resource.bytes","url":"https://denied.example.com/read"}))
    .await;
  assert_eq!(denied["type"], "resource.bytes.error");
  let many = a
    .rpc(
      json!({"type":"resource.bytesMany","urls":["https://files.example.com/x","http://private"]}),
    )
    .await;
  assert_eq!(many["items"][0]["ok"], true);
  assert_eq!(many["items"][0]["blob"], "aGVsbG8=");
  assert_eq!(many["items"][1]["ok"], false);
  for malformed in [
    json!({"type":"resource.bytes","url":false}),
    json!({"type":"resource.bytesMany","urls":[]}),
    json!({"type":"resource.bytesMany","urls":[1]}),
  ] {
    let reply = a.rpc(malformed.clone()).await;
    assert_eq!(
      reply["type"],
      format!("{}.error", malformed["type"].as_str().unwrap())
    );
    assert_eq!(reply["error"], "invalid-request");
  }
  let overflow = a
    .rpc(json!({"type":"resource.bytesMany","urls":vec!["data:,x";ctx.capacity.get()+1]}))
    .await;
  assert_eq!(overflow["error"], "too-large");
  assert_eq!(
    a.rpc(json!({"type":"upload.info"})).await["info"]["rails"][0]["rail"],
    "blossom"
  );
  let request = json!({"type":"upload.upload","request":{"data":b"hello","mimeType":"text/plain","filename":"test.txt"}});
  let result = a.rpc(request.clone()).await;
  assert_eq!(result["result"]["ok"], true, "{result}");
  assert!(result["result"].get("error").is_none());
  assert!(result["result"].get("updatedAt").is_none());
  assert_eq!(result["result"]["fallbackUrls"], json!([]));
  assert_eq!(
    a.rpc(request.clone()).await["error"],
    "duplicate request id"
  );
  assert_eq!(b.rpc(request.clone()).await["result"]["ok"], true);
  let status = json!({"type":"upload.status","uploadId":result["result"]["uploadId"]});
  let mut complete = result["result"].clone();
  let reply = a.rpc(status.clone()).await;
  assert!(reply["status"]["updatedAt"].is_u64());
  complete["updatedAt"] = reply["status"]["updatedAt"].clone();
  assert_eq!(reply["status"], complete);
  assert_eq!(b.rpc(status).await["error"], "unknown upload");
  assert_eq!(
    b.rpc(json!({"type":"upload.status"})).await["error"],
    "invalid uploadId"
  );
  assert!(
    a.output
      .lock()
      .iter()
      .any(|m| m["type"] == "upload.status.changed" && m["status"]["status"] == "uploading")
  );
  assert!(prompts.lock().iter().any(
    |p| p.operation == "upload.upload" && p.missing.iter().any(|s| s.scope.contains(HELLO_HASH))
  ));
  let before = a.output.lock().len();
  for bad_id in [json!(""), json!("😀".repeat(129)), Value::Null] {
    let mut invalid = request.clone();
    invalid["id"] = bad_id;
    assert!(a.port().receive(invalid).await.unwrap());
  }
  assert_eq!(a.output.lock().len(), before);
  for (index, invalid) in [
    json!({"rail":"x".repeat(129),"data":[1]}),
    json!({"data":[],"mimeType":false}),
    json!({"data":[1],"noTransform":1}),
    json!({"data":[1],"filename":"😀".repeat(129)}),
    json!({"data":[1],"caption":"x".repeat(4097)}),
    json!({"data":[256]}),
    json!({"data":"hello"}),
  ]
  .into_iter()
  .enumerate()
  {
    let id = format!("invalid-{index}");
    assert_eq!(
      a.rpc_id(&id, json!({"type":"upload.upload","request":invalid}))
        .await["error"],
      "invalid request"
    );
    assert_eq!(
      a.rpc_id(&id, request.clone()).await["error"],
      "duplicate request id"
    );
  }
  let mut services = test_services(&ctx);
  let mut slow = create_kehto_resource_service(&ctx);
  slow.fetcher = Some(Arc::new(|_, _| Box::pin(std::future::pending())));
  services.insert("resource".into(), Arc::new(slow));
  let legacy = create_kehto_host(
    &ctx,
    KehtoHostOptions {
      services,
      ..Default::default()
    },
  )
  .unwrap();
  let (_, frame) = mounted(&legacy).await;
  assert_eq!(frame.rpc(request).await["result"]["ok"], true);
  let port = frame.port();
  let loading = port
    .receive(json!({"type":"resource.bytes","id":"cancel","url":"https://files.example.com/slow"}));
  tokio::pin!(loading);
  assert!(loading.as_mut().now_or_never().is_none());
  let before = frame.output.lock().len();
  assert!(
    port
      .receive(json!({"type":"resource.cancel","id":"cancel"}))
      .await
      .unwrap()
  );
  assert!(loading.await.unwrap());
  assert_eq!(frame.output.lock().len(), before);
}

#[tokio::test]
async fn host_permission_fallback_only_grants_interface_requirements_and_rejects_bad_origins() {
  let (ctx, _, _, _) = fixture();
  let echo = Arc::new(Echo::default());
  let mut options = custom(&echo);
  options.shell.permissions = Some(KehtoPermissions::default());
  let host = create_kehto_host(&ctx, options).unwrap();
  let (instance, _) = mounted(&host).await;
  let runtime = echo.runtime.lock().clone().unwrap();
  let mut call = runtime
    .operation(instance.window_id(), "intent.run")
    .unwrap();
  call.authorize(&[], &[]).await.unwrap();
  assert_eq!(
    call.authorize(&[ALICE.into()], &[]).await,
    Err(KehtoError::Denied)
  );
  assert!(call.authorize(&["file:///tmp".into()], &[]).await.is_err());
  for decision in [PermissionDecision::Allow, PermissionDecision::Deny] {
    call.permissions = Some(KehtoPermissions {
      default_decision: Some(Arc::new(move |_| decision)),
      ..Default::default()
    });
    assert_eq!(
      call.authorize(&[OUT.into(), OUT.into()], &[]).await.is_ok(),
      decision == PermissionDecision::Allow
    );
  }
  instance.destroy().unwrap();
  assert!(call.signal.is_cancelled());
  assert!(
    runtime
      .operation(instance.window_id(), "intent.run")
      .is_err()
  );
  drop(host);
  assert!(
    runtime
      .operation(instance.window_id(), "intent.run")
      .is_err()
  );
}

#[tokio::test]
async fn host_scopes_dm_approval_and_subscriptions_to_the_requesting_window() {
  let (mut ctx, _, alice, bob) = fixture();
  ctx.decrypt = true;
  let approval = Arc::new(Mutex::new(Vec::new()));
  let log = approval.clone();
  ctx = ctx.with_approval(move |request| {
    log.lock().push(request);
    async { true }
  });
  for (owner, relay) in [(&alice, ALICE), (&bob, IN)] {
    ctx.event_store.add(sample(
      &format!("dm-{owner}"),
      owner,
      draft(10050, &[&["relay", relay]], ""),
    ));
  }
  let mut services = ServiceRegistry::new();
  services.insert(
    "dm".into(),
    Arc::new(create_kehto_dm_service(&ctx, None).unwrap()),
  );
  let host = create_kehto_host(
    &ctx,
    KehtoHostOptions {
      services,
      ..Default::default()
    },
  )
  .unwrap();
  let (a, frame) = mounted(&host).await;
  let (_, second) = mounted(&host).await;
  let status = frame.rpc(json!({"type":"dm.status"})).await;
  assert_eq!(status["ownerPubkey"], alice, "{status}");
  let send =
    json!({"type":"dm.send","content":"private","recipients":[bob],"clientMessageId":"one"});
  let result = frame.rpc(send.clone()).await;
  assert_eq!(result["ok"], true, "{result}");
  assert_eq!(approval.lock()[0].window_id.as_deref(), Some(a.window_id()));
  let conversations = frame.rpc(json!({"type":"dm.conversations"})).await;
  let conversation = &conversations["conversations"][0]["id"];
  let history = frame
    .rpc(json!({"type":"dm.messages","conversationId":conversation}))
    .await;
  assert_eq!(history["messages"][0]["content"], "private");
  let sub = frame.rpc(json!({"type":"dm.subscribe"})).await;
  assert_eq!(sub["type"], "dm.subscribe.result");
  wait_until(|| {
    frame
      .output
      .lock()
      .iter()
      .any(|message| message["type"] == "dm.message")
  })
  .await;
  let leave = json!({"type":"dm.unsubscribe","subscriptionId":sub["subscriptionId"]});
  assert_eq!(
    second.rpc(leave.clone()).await["error"],
    "subscription not found"
  );
  assert_eq!(frame.rpc(leave).await["ok"], true);
  assert_eq!(
    frame.rpc(json!({"type":"dm.subscribe"})).await["subscriptionId"],
    "dm-2"
  );
  assert!(
    frame
      .port()
      .receive(json!({"type":"dm.unsupported"}))
      .await
      .unwrap()
  );
  a.destroy().unwrap();
  host.destroy().unwrap();

  let mut services = ServiceRegistry::new();
  services.insert(
    "dm".into(),
    Arc::new(create_kehto_dm_service(&ctx, Some(KehtoDmOptions::default())).unwrap()),
  );
  let restricted = create_kehto_host(
    &ctx,
    KehtoHostOptions {
      services,
      shell: KehtoShellOverrides {
        permissions: Some(Default::default()),
        ..Default::default()
      },
      ..Default::default()
    },
  )
  .unwrap();
  let (_, frame) = mounted(&restricted).await;
  assert_eq!(
    frame.rpc(json!({"type":"dm.status"})).await["available"],
    false
  );
  for message in [
    json!({"type":"dm.send","content":"x","recipients":[]}),
    json!({"type":"dm.send","content":"x","recipients":["A".repeat(64)]}),
    json!({"type":"dm.send","content":"","recipients":[bob]}),
    json!({"type":"dm.send","content":"x","recipients":[42]}),
  ] {
    assert_eq!(frame.rpc(message).await["error"], "invalid recipient");
  }
  for message in [
    send,
    json!({"type":"dm.conversations"}),
    json!({"type":"dm.messages"}),
    json!({"type":"dm.subscribe"}),
  ] {
    assert_eq!(frame.rpc(message).await["error"], "unavailable");
  }
  assert_eq!(approval.lock().len(), 1);
}

#[tokio::test]
async fn host_delivers_an_intent_once_before_the_frame_callback_barrier() {
  let (ctx, _, _, _) = fixture();
  let echo = Arc::new(Echo::default());
  let host = create_kehto_host(&ctx, custom(&echo)).unwrap();
  let instance = resolve(&host).await;
  let (callback, mut events) = tokio::sync::mpsc::channel(4);
  let frame = Frame {
    intent: Some(callback),
    ..Default::default()
  };
  instance.mount(&KehtoFrame::new(frame.clone())).unwrap();
  frame.ready().await;
  instance.when_ready().await.unwrap();
  let delivery =
    json!({"sender":"host","archetype":"test","action":"open","convention":"napplet:test/open"});
  assert!(instance.send(&json!({"type":"intent.deliver","delivery":delivery})));
  assert!(instance.send(&json!({"type":"intent.changed","availability":{}})));
  while let Ok(event) = events.try_recv() {
    frame.port().receive(event).await.unwrap();
  }
  assert_eq!(
    *echo.delivered.lock(),
    [
      json!({"type":"intent.available","archetype":delivery.to_string()}),
      json!({"type":"intent.available","archetype":"barrier"}),
    ]
  );
  host.destroy().unwrap();
}

struct FaultyCache(bool);

#[async_trait]
impl NappletArtifactCache for FaultyCache {
  async fn get(&self, _hash: &str) -> KehtoResult<Option<Vec<u8>>> {
    if self.0 {
      Err(KehtoError::Closed)
    } else {
      Ok(None)
    }
  }
  async fn put(&self, _hash: &str, _bytes: Vec<u8>) -> KehtoResult<()> {
    Err(KehtoError::Denied)
  }
}

#[tokio::test]
async fn host_resolves_unhinted_manifests_via_author_servers_and_propagates_cache_and_fetch_errors()
{
  let (ctx, _, alice, _) = fixture();
  ctx.event_store.add(sample(
    "blossom",
    &alice,
    draft(10063, &[&["server", "https://author.example/"]], ""),
  ));
  let (resource, log) = mock_resource(&ctx);
  let host = create_kehto_host(
    &ctx,
    KehtoHostOptions {
      fetch: resource.fetcher,
      ..Default::default()
    },
  )
  .unwrap();
  let unhinted = signer(1)
    .sign_event(draft(5129, &[&["x", HELLO_HASH]], "artifact"))
    .await
    .unwrap();
  let resolved = host.resolve(&unhinted, &Default::default()).await.unwrap();
  assert_eq!(resolved.resolved().index_html.as_ref(), "hello");
  assert_eq!(
    log.lock()[0],
    format!("https://author.example/{HELLO_HASH}")
  );
  let missing = signer(1)
    .sign_event(draft(5129, &[], "unverified"))
    .await
    .unwrap();
  assert_eq!(
    host.resolve(&missing, &Default::default()).await.err(),
    Some(KehtoError::Invalid("missing artifact hash"))
  );
  for (read, error) in [(true, KehtoError::Closed), (false, KehtoError::Denied)] {
    let opts = KehtoResolveOptions {
      cache: Some(Arc::new(FaultyCache(read))),
      ..blob(b"hello")
    };
    assert_eq!(host.resolve(&unhinted, &opts).await.err(), Some(error));
  }
  let broken = KehtoResolveOptions {
    fetch_blob: Some(Arc::new(|_, _| Box::pin(async { Err(KehtoError::Closed) }))),
    ..Default::default()
  };
  assert_eq!(
    host.resolve(&unhinted, &broken).await.err(),
    Some(KehtoError::Closed)
  );
  let wrong = manifest(5129, b"other").await;
  assert!(host.resolve(&wrong, &Default::default()).await.is_err());
  let during = host.clone();
  let stopping = KehtoResolveOptions {
    fetch_blob: Some(Arc::new(move |_, _| {
      during.destroy().unwrap();
      Box::pin(async { Ok(b"hello".to_vec()) })
    })),
    ..Default::default()
  };
  assert_eq!(
    host.resolve(&unhinted, &stopping).await.err(),
    Some(KehtoError::Invalid("Kehto host is destroyed"))
  );
}

#[tokio::test]
async fn host_rechecks_liveness_around_frame_callbacks_and_rejects_stale_ports() {
  let (mut ctx, _, _, _) = fixture();
  ctx.capacity = Capacity::new(1).unwrap();
  let echo = Arc::new(Echo::default());
  let host = create_kehto_host(&ctx, custom(&echo)).unwrap();
  let early = resolve(&host).await;
  let closing = early.clone();
  let view = Frame {
    on_connected: Some(Arc::new(move || closing.destroy().unwrap())),
    ..Default::default()
  };
  assert!(early.mount(&KehtoFrame::new(view)).is_err());
  assert!(early.destroyed());
  let instance = resolve(&host).await;
  let frame = Frame::default();
  instance.mount(&KehtoFrame::new(frame.clone())).unwrap();
  let port = frame.port();
  let pending = port.receive(json!({"type":"intent.ping"}));
  tokio::pin!(pending);
  assert!(pending.as_mut().now_or_never().is_none());
  assert_eq!(
    port.receive(json!({"type":"shell.ready"})).await,
    Err(KehtoError::Saturated)
  );
  instance.destroy().unwrap();
  assert!(pending.await.is_err());
  drop(instance);
  assert!(port.loaded().is_err());
  assert!(!port.receive(json!({"type":"shell.ready"})).await.unwrap());
  let (instance, frame) = mounted(&host).await;
  let port = frame.port();
  drop(host);
  assert!(port.receive(json!({"type":"shell.ready"})).await.is_err());
  assert!(!instance.send(&json!({"type":"identity.changed"})));
  let host = create_kehto_host(&ctx, custom(&echo)).unwrap();
  let (instance, _) = mounted(&host).await;
  instance.destroy().unwrap();
  assert!(!instance.send(&json!({"type":"identity.changed"})));
}

#[tokio::test]
async fn host_cancels_pending_admission_and_releases_denied_frames_despite_install_failure() {
  let (ctx, _, _, _) = fixture();
  let mut options = KehtoHostOptions::default();
  options.shell.permissions = Some(KehtoPermissions {
    admit: Some(Arc::new(|_| Box::pin(std::future::pending()))),
    ..Default::default()
  });
  let host = create_kehto_host(&ctx, options.clone()).unwrap();
  let instance = resolve(&host).await;
  let frame = Frame::default();
  instance.mount(&KehtoFrame::new(frame.clone())).unwrap();
  let port = frame.port();
  let pending = port.receive(json!({"type":"shell.ready"}));
  tokio::pin!(pending);
  assert!(pending.as_mut().now_or_never().is_none());
  instance.destroy().unwrap();
  assert!(!pending.await.unwrap());
  options.shell.permissions = Some(KehtoPermissions {
    admit: Some(Arc::new(|_| Box::pin(async { Ok(false) }))),
    ..Default::default()
  });
  let host = create_kehto_host(&ctx, options.clone()).unwrap();
  let instance = resolve(&host).await;
  let frame = Frame::default();
  instance.mount(&KehtoFrame::new(frame.clone())).unwrap();
  assert!(
    !frame
      .port()
      .receive(json!({"type":"shell.ready"}))
      .await
      .unwrap()
  );
  assert!(instance.destroyed());
  options.shell.close_scoped_relay = Some(Arc::new(|_| Err(KehtoError::Denied)));
  let host = create_kehto_host(&ctx, options).unwrap();
  let instance = resolve(&host).await;
  let frame = KehtoFrame::new(Frame {
    fail: true,
    ..Default::default()
  });
  assert!(
    instance
      .mount(&frame)
      .unwrap_err()
      .to_string()
      .contains("User denied")
  );
  assert!(instance.destroyed());
  assert!(frame.window_id().is_none());
}

#[tokio::test]
async fn host_permission_and_cleanup_failures_stay_scoped_to_the_window() {
  let (ctx, pool, _, bob) = fixture();
  let echo = Arc::new(Echo::default());
  let mut options = custom(&echo);
  let cvm = Arc::new(
    create_kehto_cvm_service(
      &ctx,
      KehtoCvmOptions {
        default_relays: vec![OUT.to_string()],
        ..Default::default()
      },
    )
    .unwrap(),
  );
  options.services.insert("cvm".into(), cvm.clone());
  options
    .services
    .insert("lists".into(), Arc::new(create_kehto_lists_service(&ctx)));
  let mut denied = options.clone();
  denied.shell.permissions = Some(KehtoPermissions {
    prompt: Some(Arc::new(|_| Box::pin(async { Err(KehtoError::Closed) }))),
    ..Default::default()
  });
  let host = create_kehto_host(&ctx, denied).unwrap();
  let (instance, frame) = mounted(&host).await;
  let runtime = echo.runtime.lock().clone().unwrap();
  let call = runtime
    .operation(instance.window_id(), "intent.ping")
    .unwrap();
  assert!(call.authorize(&[" ".into()], &[]).await.is_err());
  let discover = json!({"type":"cvm.discover"});
  assert_eq!(
    frame.rpc(discover.clone()).await["error"],
    "operation closed"
  );
  assert!(cvm.handle_message("unregistered", &discover).await.unwrap()["error"].is_string());
  let target = sample(&"a".repeat(64), &bob, draft(1, &[], "post"));
  let add =
    json!({"type":"lists.add","list":by_name("bookmarks"),"items":[item("event",&target.id)]});
  assert_eq!(frame.rpc(add.clone()).await["ok"], false);
  assert!(pool.published.lock().is_empty());
  let fail = || -> KehtoCleanup { Box::new(|| Err(KehtoError::Closed)) };
  let bridge = host.bridge();
  bridge.track_subscription("a".into(), fail()).unwrap();
  assert_eq!(
    bridge.track_subscription("a".into(), fail()),
    Err(KehtoError::Closed)
  );
  assert_eq!(bridge.untrack_subscription("a"), Err(KehtoError::Closed));
  instance.destroy().unwrap();
  host.destroy().unwrap();
  let host = create_kehto_host(
    &ctx,
    KehtoHostOptions {
      services: test_services(&ctx),
      ..Default::default()
    },
  )
  .unwrap();
  let (_, frame) = mounted(&host).await;
  let saved = frame.rpc(add).await;
  assert_eq!(saved["ok"], true, "{saved}");
  host.destroy().unwrap();
}

#[tokio::test]
async fn host_falls_back_to_configured_blossom_servers_when_the_author_has_no_hints() {
  let (mut ctx, _, _, _) = fixture();
  ctx.timeout = Duration::from_millis(10);
  ctx.fallback_blossom_servers = configured(vec!["https://fallback.example".into()]);
  let (resource, log) = mock_resource(&ctx);
  let host = create_kehto_host(
    &ctx,
    KehtoHostOptions {
      fetch: resource.fetcher,
      ..Default::default()
    },
  )
  .unwrap();
  let unhinted = signer(1)
    .sign_event(draft(5129, &[&["x", HELLO_HASH]], "artifact"))
    .await
    .unwrap();
  let instance = host.resolve(&unhinted, &Default::default()).await.unwrap();
  assert_eq!(instance.source(), ArtifactSource::Fetch);
  assert_eq!(
    log.lock()[0],
    format!("https://fallback.example/{HELLO_HASH}")
  );
  host.destroy().unwrap();
}

#[tokio::test]
async fn dm_subscription_is_released_when_a_window_rejects_the_initial_acknowledgement() {
  let (mut ctx, _, _, _) = fixture();
  ctx.decrypt = true;
  let dm = Arc::new(create_kehto_dm_service(&ctx, None).unwrap());
  let mut options = KehtoHostOptions::default();
  options.services.insert("dm".into(), dm);
  options.shell.can_send = Some(Arc::new(|_, message| {
    message["type"] != "dm.subscribe.result"
  }));
  let host = create_kehto_host(&ctx, options).unwrap();
  let (_, frame) = mounted(&host).await;
  for number in 1..=64 {
    let before = frame.output.lock().len();
    assert!(
      frame
        .port()
        .receive(json!({"type":"dm.subscribe","id":"start"}))
        .await
        .unwrap()
    );
    assert_eq!(frame.output.lock().len(), before);
    let response = frame
      .rpc(json!({"type":"dm.unsubscribe","subscriptionId":format!("dm-{number}")}))
      .await;
    assert_eq!(response["error"], "subscription not found", "{response}");
  }
  host.destroy().unwrap();
}
pub(in crate::extra::kehto) async fn dm_target(
  ctx: &KehtoContext,
) -> (KehtoHost, ServiceCall, Frame) {
  let echo = Arc::new(Echo::default());
  let mut options = custom(&echo);
  options.services.insert("dm".into(), echo.clone());
  let host = create_kehto_host(ctx, options).unwrap();
  let (instance, frame) = mounted(&host).await;
  let call = echo
    .runtime
    .lock()
    .clone()
    .unwrap()
    .operation(instance.window_id(), "dm.subscribe")
    .unwrap();
  (host, call, frame)
}

#[tokio::test]
async fn host_outbox_accepts_single_filters_and_prioritizes_a_single_pubkey_over_authors() {
  let (ctx, _, alice, bob) = fixture();
  let note = signer(2).sign_event(draft(1, &[], "target")).await.unwrap();
  ctx.event_store.add(note.clone());
  let (host, _) = authorized(&ctx);
  let (_, frame) = mounted(&host).await;
  let plan=frame.rpc(json!({"type":"outbox.resolveRelays","target":{"pubkey":bob,"authors":[alice],"direction":"read"}})).await;
  assert_eq!(plan["plan"]["relays"], json!([OUT]));
  let bad = frame
    .rpc(json!({"type":"outbox.resolveRelays","target":false}))
    .await;
  assert!(bad["error"].is_string());
  let query = frame
    .rpc(json!({"type":"outbox.query","filters":{"kinds":[1],"authors":[bob]}}))
    .await;
  assert_eq!(query["events"][0]["event"]["id"], note.id);
  let bad = frame
    .rpc(json!({"type":"outbox.query","filters":{"kinds":"invalid"}}))
    .await;
  assert!(bad["error"].is_string());
  let mismatch = frame
    .rpc(json!({"type":"outbox.getEvent","eventId":note.id,"options":{"author":alice}}))
    .await;
  assert_eq!(mismatch["error"], "not found");
  host.destroy().unwrap();
}
