use async_trait::async_trait;
use futures_util::StreamExt;
use rustic_applesauce::{
  Event, Filter,
  extra::kehto::*,
  factory::EventTemplate,
  rx::{self, BehaviorSubject, ObservableExt, Observer, Rx},
  signers::{PrivateKeySigner, Signer},
  store::EventStore,
};
use serde_json::{Value, json};
use std::io::{BufRead, Write};
use std::sync::{
  Arc, Mutex,
  atomic::{AtomicUsize, Ordering},
};

fn report(v: Value) {
  writeln!(std::io::stdout().lock(), "{v}").unwrap();
}

#[derive(Default)]
struct Offline {
  active: Arc<AtomicUsize>,
  publishes: AtomicUsize,
}

// Each request sends EOSE, then stays open until its final reader is released.
struct Lease(Arc<AtomicUsize>);

impl Drop for Lease {
  fn drop(&mut self) {
    self.0.fetch_sub(1, Ordering::SeqCst);
  }
}

#[async_trait]
impl KehtoPool for Offline {
  fn req(&self, relays: Vec<String>, filters: Vec<Filter>) -> Rx<RelayMessage, KehtoError> {
    report(json!({"read":filters,"relays":relays}));
    let active = self.active.clone();
    rx::try_cold(move || {
      active.fetch_add(1, Ordering::SeqCst);
      let lease = Lease(active.clone());
      let settled = relays
        .clone()
        .into_iter()
        .map(|from| Ok(RelayMessage::Settled { from }));
      futures_util::stream::iter(settled).chain(futures_util::stream::once(async move {
        let _lease = lease;
        std::future::pending::<KehtoResult<RelayMessage>>().await
      }))
    })
  }
  fn request(&self, relays: Vec<String>, filters: Vec<Filter>) -> Rx<Event, KehtoError> {
    report(json!({"read":filters,"relays":relays}));
    rx::empty().with_error_type().into_cloneable_boxed()
  }
  fn count(&self, relays: Vec<String>, _: Vec<Filter>) -> Rx<CountSnapshot, KehtoError> {
    let count = CountOutcome {
      count: 17,
      approximate: Some(false),
    };
    rx::of(CountSnapshot::from([(relays[0].clone(), count)]))
      .with_error_type()
      .into_cloneable_boxed()
  }
  async fn publish(&self, relays: Vec<String>, event: Event) -> KehtoResult<Vec<PublishResponse>> {
    report(json!({"publish":event,"relays":relays}));
    self.publishes.fetch_add(1, Ordering::SeqCst);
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

#[derive(Clone, Default)]
struct Browser(Arc<Mutex<Option<KehtoFramePort>>>);
impl NappletFrame for Browser {
  fn is_connected(&self) -> bool {
    true
  }
  fn install(&self, document: FrameDocument, port: KehtoFramePort) -> KehtoResult<()> {
    *self.0.lock().unwrap() = Some(port);
    report(json!({"install": {
      "windowId": document.window_id,
      "html": document.html.as_ref(),
      "sandbox": document.sandbox,
      "allow": document.allow,
      "referrerPolicy": document.referrer_policy,
      "framePolicy": document.frame_policy,
      "domains": document.environment.domains,
      "services": document.environment.services,
      "manifestKey": document.principal.manifest_key,
      "hash": document.principal.artifact_hash
    }}));
    Ok(())
  }
  fn deliver(&self, message: &Value) -> bool {
    report(json!({"message":message}));
    true
  }
  fn clear(&self) -> KehtoResult<()> {
    report(json!({"clear":true}));
    Ok(())
  }
}

struct Intent;
#[async_trait]
impl KehtoService for Intent {
  async fn handle_message(
    &self,
    call: &ServiceCall,
    message: &Value,
  ) -> KehtoResult<Option<Value>> {
    assert_eq!(call.operation, "intent.available");
    let archetype = &message["archetype"];
    report(json!({"intent":archetype}));
    Ok(Some(
      json!({"availability":{"archetype":archetype,"available":true}}),
    ))
  }
}

fn offline_upload(ctx: &KehtoContext) -> KehtoUploadService {
  let mut service = create_kehto_upload_service(ctx);
  service.fallback_servers = configured(vec!["https://blossom.invalid/".into()]);
  service.transport = Arc::new(|request| {
    Box::pin(async move {
      assert_eq!(request.url.as_str(), "https://blossom.invalid/upload");
      if request.method.as_str() == "HEAD" {
        return Ok(BlossomResponse {
          status: 404,
          body: vec![],
        });
      }
      assert_eq!(request.method.as_str(), "PUT");
      assert_eq!(request.body.as_ref(), b"Hello");
      assert_eq!(request.headers["Content-Type"], "text/plain");
      let hash = &request.headers["X-SHA-256"];
      Ok(BlossomResponse {
        status: 200,
        body: serde_json::to_vec(&json!({
           "url":format!("https://blossom.invalid/{hash}"),"sha256":hash,"size":request.body.len()
        }))
        .unwrap(),
      })
    })
  });
  service
}

fn fixture(ctx: &KehtoContext) -> KehtoHost {
  let mut options = KehtoHostOptions::default();
  options
    .services
    .insert("common".into(), Arc::new(create_kehto_common_service(ctx)));
  options
    .services
    .insert("count".into(), Arc::new(create_kehto_count_service(ctx)));
  options
    .services
    .insert("lists".into(), Arc::new(create_kehto_lists_service(ctx)));
  let mut resources = create_kehto_resource_service(ctx);
  resources.allow_host = Some(Arc::new(|_| Box::pin(async { false })));
  options
    .services
    .insert("resource".into(), Arc::new(resources));
  options
    .services
    .insert("upload".into(), Arc::new(offline_upload(ctx)));
  options.services.insert(
    "dm".into(),
    Arc::new(create_kehto_dm_service(ctx, None).unwrap()),
  );
  let cvm = KehtoCvmOptions {
    default_relays: vec!["wss://cvm.invalid/".into()],
    ..Default::default()
  };
  options.services.insert(
    "cvm".into(),
    Arc::new(create_kehto_cvm_service(ctx, cvm).unwrap()),
  );
  options.services.insert(
    "identity".into(),
    Arc::new(create_kehto_identity_service(ctx)),
  );
  options
    .services
    .insert("outbox".into(), Arc::new(create_kehto_outbox_service(ctx)));
  options.services.insert("intent".into(), Arc::new(Intent));
  options.shell.permissions = Some(KehtoPermissions {
    prompt: Some(Arc::new(|request| {
      let allowed = request.operation != "outbox.publish"
        || request
          .missing
          .iter()
          .any(|r| r.scope == "wss://hint.invalid");
      report(json!({
        "prompt": request.operation,
        "allowed": allowed,
        "artifact": request.principal.artifact_hash,
        "scopes": request.missing.iter().map(|s| &s.scope).collect::<Vec<_>>()
      }));
      Box::pin(async move { Ok(allowed) })
    })),
    ..Default::default()
  });
  options.shell.on_napplet_revoked = Some(Arc::new(|id| report(json!({"revoked":id}))));
  create_kehto_host(ctx, options).unwrap()
}

#[tokio::main(worker_threads = 2)]
async fn main() {
  let pool = Arc::new(Offline::default());
  let key = Arc::new(PrivateKeySigner::from_bytes(&[7; 32]).unwrap());
  let mut accounts = BehaviorSubject::shared(Some(KehtoAccount {
    pubkey: key.public_key(),
    signer: key.clone(),
  }));
  let mut ctx = KehtoContext::new(pool.clone(), EventStore::new());
  ctx.account = accounts.clone().into_cloneable_boxed();
  ctx.fallback_relays = configured(vec!["wss://interop.invalid/".into()]);
  ctx.timeout = std::time::Duration::from_millis(150);
  ctx.decrypt = true;
  ctx.allow_relay_hints = true;
  ctx = ctx.with_approval(|req| async move { req.template.content == "allowed fixture" });
  let host = fixture(&ctx);
  let mut lines = std::io::stdin().lock().lines();
  let input: Value = serde_json::from_str(&lines.next().unwrap().unwrap()).unwrap();
  let manifest: Event = serde_json::from_value(input["manifest"].clone()).unwrap();
  let html = input["html"].as_str().unwrap();
  for raw in input["events"].as_array().unwrap() {
    ctx
      .event_store
      .add(serde_json::from_value::<Event>(raw.clone()).unwrap())
      .unwrap();
  }
  let artifact = |bytes: Vec<u8>| KehtoResolveOptions {
    fetch_blob: Some(Arc::new(move |_, _| {
      let bytes = bytes.clone();
      Box::pin(async move { Ok(bytes) })
    })),
    ..Default::default()
  };
  assert!(
    host
      .resolve(&manifest, &artifact(b"modified".to_vec()))
      .await
      .is_err()
  );
  let instance = host
    .resolve(&manifest, &artifact(html.as_bytes().to_vec()))
    .await
    .unwrap();
  let frame = Browser::default();
  instance.mount(&KehtoFrame::new(frame.clone())).unwrap();
  let port = frame.0.lock().unwrap().clone().unwrap();
  report(json!({"ack":input["seq"],"result":{"pubkey":key.public_key(),"tamperRejected":true}}));
  for line in lines {
    let cmd: Value = serde_json::from_str(&line.unwrap()).unwrap();
    let op = cmd["op"].as_str().unwrap();
    let result = match op {
      "loaded" => {
        port.loaded().unwrap();
        json!(instance.destroyed())
      }
      "ready" => {
        instance.when_ready().await.unwrap();
        json!(true)
      }
      "in" => json!(port.receive(cmd["payload"].clone()).await.unwrap()),
      "out" => json!(instance.send(&cmd["payload"])),
      "emit" => {
        let event = key
          .sign_event(EventTemplate {
            kind: 1,
            created_at: 1700000000 + cmd["seq"].as_u64().unwrap(),
            tags: vec![],
            content: cmd["payload"].as_str().unwrap().into(),
          })
          .await
          .unwrap();
        ctx.event_store.add(event.clone()).unwrap();
        json!(event)
      }
      "logout" => {
        let _ = accounts.on_next(None);
        json!(true)
      }
      "state" => {
        json!({
          "registered": host.is_registered(instance.window_id()),
          "destroyed": instance.destroyed(),
          "active": pool.active.load(Ordering::SeqCst),
          "published": pool.publishes.load(Ordering::SeqCst)
        })
      }
      "stop" => {
        host.destroy().unwrap();
        json!(true)
      }
      _ => panic!("unknown test command {op}"),
    };
    report(json!({"ack":cmd["seq"],"result":result}));
    if op == "stop" {
      break;
    }
  }
}
