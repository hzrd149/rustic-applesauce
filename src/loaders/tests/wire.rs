use super::*;
use crate::{
  factory::EventTemplate,
  relay::protocol::{RelayAuthHandler, RelayAuthWireVerb, RelayAuthenticateOptions},
  relay::{PoolConfig, RelayFactory, RelayPool, WebSocketRelayFactory},
  signers::{PrivateKeySigner, Signer, verify_event},
  store::EventStore,
};
use futures_util::SinkExt;
use serde_json::{Value, json};
use tokio::{
  net::{TcpListener, TcpStream},
  time::timeout,
};
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};

type Wire = WebSocketStream<TcpStream>;

async fn listen() -> (TcpListener, String) {
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let url = format!("ws://{}/", listener.local_addr().unwrap());
  (listener, url)
}

async fn take(socket: &mut Wire) -> Value {
  loop {
    let frame = socket.next().await.unwrap().unwrap();
    if let Message::Text(payload) = frame {
      return serde_json::from_str(&payload).unwrap();
    }
  }
}

async fn reply(socket: &mut Wire, frame: Value) {
  socket
    .send(Message::Text(frame.to_string().into()))
    .await
    .unwrap();
}

async fn subscription(listener: TcpListener, target: &str) -> (Wire, Value) {
  let mut socket = accept_async(listener.accept().await.unwrap().0)
    .await
    .unwrap();
  let frame = take(&mut socket).await;
  assert_eq!(frame[0], "REQ");
  assert_eq!(frame[2], json!({"#e":[target]}));
  (socket, frame[1].clone())
}

#[tokio::test]
async fn impossible_sync_filters_finish_without_discovery_or_relay_demand() {
  let (_listener, url) = listen().await;
  let (pool, driver) = RelayPool::new(WebSocketRelayFactory, PoolConfig::default()).unwrap();
  let running = tokio::spawn(driver);
  let loader = create_sync_loader(SyncLoaderOptions::new(
    pool.clone(),
    EventStore::unverified(),
  ));
  for filter in [
    json!({"ids":[]}),
    json!({"kinds":[]}),
    json!({"authors":[]}),
    json!({"#p":[],"&p":["alice"]}),
    json!({"&e":[]}),
  ] {
    let request = SyncLoadRequest::new(vec![url.clone()], serde_json::from_value(filter).unwrap());
    let statuses = timeout(Duration::from_secs(2), collect(loader.load(request).status))
      .await
      .unwrap();
    let last = statuses.last().unwrap();
    assert!(last.done);
    assert_eq!(last.loaded, 0);
    assert_eq!(last.relays[&url].state, SyncRelayState::Complete);
    assert_eq!(last.relays[&url].method, None);
  }
  assert!(pool.relays().is_empty());
  pool.shutdown();
  running.await.unwrap().unwrap();
}

#[tokio::test]
async fn pooled_loader_requests_and_counts_resolve_empty_selectors_without_a_socket() {
  let (listener, url) = listen().await;
  let (pool, driver) = RelayPool::new(WebSocketRelayFactory, PoolConfig::default()).unwrap();
  let running = tokio::spawn(driver);
  let filters = vec![
    serde_json::from_value(json!({"authors":[]})).unwrap(),
    serde_json::from_value(json!({"#d":[],"&d":["required"]})).unwrap(),
  ];
  let local = async {
    let rows = UpstreamPool::request(&pool, vec![url.clone()], filters.clone());
    assert!(collect(rows).await.is_empty());
    let counts = CountRelayPool::count(&pool, url.clone(), filters, Default::default());
    let result = collect(counts).await;
    assert_eq!(result.len(), 1);
    assert_eq!(
      serde_json::to_value(&result[0]).unwrap(),
      json!({"count":0})
    );
    pool.shutdown();
    running.await.unwrap().unwrap();
  };
  tokio::select! {
    biased;
    _ = listener.accept() => panic!("a local request opened a socket"),
    result = timeout(Duration::from_secs(3), local) => result.unwrap(),
  }
}

#[tokio::test]
async fn pooled_loader_adapters_only_send_the_matchable_filters_in_mixed_requests() {
  timeout(Duration::from_secs(6), async {
    let (listener, url) = listen().await;
    let (pool, driver) = RelayPool::new(WebSocketRelayFactory, PoolConfig::default()).unwrap();
    let running = tokio::spawn(driver);
    let filters = vec![
      serde_json::from_value(json!({"#p":[],"&p":["lost"]})).unwrap(),
      serde_json::from_value(json!({"kinds":[1],"until":0})).unwrap(),
    ];
    let rows = open(UpstreamPool::request(
      &pool,
      vec![url.clone()],
      filters.clone(),
    ));
    let mut socket = accept_async(listener.accept().await.unwrap().0)
      .await
      .unwrap();
    let frame = take(&mut socket).await;
    let expected = json!({"kinds":[1],"until":0});
    assert_eq!(frame, json!(["REQ", frame[1], expected]));
    reply(&mut socket, json!(["EOSE", frame[1]])).await;
    assert!(rows.try_collect::<Vec<_>>().await.unwrap().is_empty());
    assert_eq!(take(&mut socket).await, json!(["CLOSE", frame[1]]));
    let counts = open(CountRelayPool::count(
      &pool,
      url,
      filters,
      Default::default(),
    ));
    let frame = take(&mut socket).await;
    assert_eq!(frame, json!(["COUNT", frame[1], expected]));
    reply(&mut socket, json!(["COUNT",frame[1],{"count":3}])).await;
    let result = counts.try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(result[0].count, 3);
    pool.shutdown();
    running.await.unwrap().unwrap();
  })
  .await
  .unwrap();
}

#[tokio::test]
async fn tag_loader_keeps_a_healthy_websocket_after_peer_refusal_and_closes_on_eose() {
  timeout(Duration::from_secs(8), async {
    let (bad, bad_url) = listen().await;
    let (good, good_url) = listen().await;
    let (pool, driver) = RelayPool::new(WebSocketRelayFactory, PoolConfig::default()).unwrap();
    let running = tokio::spawn(driver);
    let errors = Arc::new(Mutex::new(Vec::new()));
    let record = errors.clone();
    let loader = create_tag_value_loader(
      pool.clone(),
      "e",
      TagValueLoaderOptions {
        batch: one_at_a_time(),
        on_error: Some(Arc::new(move |_, source| record.lock().push(source))),
        ..Default::default()
      },
    )
    .unwrap();
    let target = "a".repeat(64);
    let reaction = PrivateKeySigner::new()
      .sign_event(EventTemplate {
        kind: 7,
        created_at: 1,
        tags: vec![vec!["e".to_owned(), target.clone()]],
        content: "+".into(),
      })
      .await
      .unwrap();
    let rows = open(loader.load(TagValuePointer {
      value: target.clone(),
      relays: vec![bad_url.clone(), good_url],
      force: false,
    }));
    let ((mut rejected, id), (mut accepted, sub)) =
      tokio::join!(subscription(bad, &target), subscription(good, &target));
    reply(&mut rejected, json!(["CLOSED", id, "error: unavailable"])).await;
    reply(&mut accepted, json!(["EVENT", sub, reaction])).await;
    reply(&mut accepted, json!(["EOSE", sub])).await;
    assert_eq!(rows.try_collect::<Vec<_>>().await.unwrap(), [reaction]);
    assert_eq!(*errors.lock(), [TagValueLoaderErrorSource::Relay(bad_url)]);
    assert_eq!(take(&mut accepted).await, json!(["CLOSE", sub]));
    loader.stop();
    pool.shutdown();
    running.await.unwrap().unwrap();
  })
  .await
  .unwrap();
}

#[tokio::test]
async fn stopping_a_tag_loader_sends_close_for_the_active_websocket_operation() {
  timeout(Duration::from_secs(8), async {
    let (listener, url) = listen().await;
    let (pool, driver) = RelayPool::new(WebSocketRelayFactory, PoolConfig::default()).unwrap();
    let running = tokio::spawn(driver);
    let loader = create_tag_value_loader(
      pool.clone(),
      "e",
      TagValueLoaderOptions {
        batch: one_at_a_time(),
        ..Default::default()
      },
    )
    .unwrap();
    let target = "b".repeat(64);
    let mut replies = open(loader.load(TagValuePointer {
      value: target.clone(),
      relays: vec![url],
      force: false,
    }));
    let (mut socket, id) = subscription(listener, &target).await;
    loader.stop();
    assert_eq!(replies.next().await, None);
    assert_eq!(take(&mut socket).await, json!(["CLOSE", id]));
    pool.shutdown();
    running.await.unwrap().unwrap();
  })
  .await
  .unwrap();
}

#[tokio::test]
async fn pooled_sync_authenticates_the_current_challenge_and_retries_the_refused_page_once() {
  timeout(Duration::from_secs(8), async {
    let (listener, url) = listen().await;
    let (pool, driver) = RelayPool::new(WebSocketRelayFactory, PoolConfig::default()).unwrap();
    let running = tokio::spawn(driver);
    let mut options = SyncLoaderOptions::new(pool.clone(), EventStore::unverified());
    options.methods.get_supported = Arc::new(|_| values(vec![Some(vec![1])]));
    options.methods.get_max_limit = None;
    let signer = PrivateKeySigner::new();
    let pubkey = signer.public_key();
    let expected = url.clone();
    let calls = Arc::<AtomicUsize>::default();
    let observed = calls.clone();
    let handler: RelayAuthHandler = Arc::new(move |ctx| {
      let signer = signer.clone();
      observed.fetch_add(1, Ordering::SeqCst);
      assert_eq!(ctx.url, expected);
      assert_eq!(ctx.challenge.as_deref(), Some("login"));
      assert_eq!(ctx.verb(), Some(RelayAuthWireVerb::Req));
      assert_eq!(ctx.reason, "auth-required: sign in");
      Box::pin(async move {
        let handle = ctx.relay.unwrap();
        let relay = handle
          .get::<<WebSocketRelayFactory as RelayFactory>::Socket>()
          .unwrap();
        assert_eq!(relay.url(), ctx.url);
        let ack = relay
          .authenticate_with_signer(
            &signer,
            RelayAuthenticateOptions {
              signal: ctx.signal,
              ..Default::default()
            },
          )
          .await
          .map_err(|err| err.to_string())?;
        assert!(ack.accepted);
        Ok(())
      })
    });
    let mut request = SyncLoadRequest::new(vec![url.clone()], Filter::default());
    request.method_options.auth.on_auth_required = Some(handler);
    request.method_options.auth.auth_timeout = Some(Duration::from_secs(5));
    request.method_options.auth.auth_retries = 2;
    let result = create_sync_loader(options).load(request);
    let statuses = open(result.status);
    let mut wire = accept_async(listener.accept().await.unwrap().0)
      .await
      .unwrap();
    let first = take(&mut wire).await;
    assert_eq!(first[0], "REQ");
    reply(&mut wire, json!(["AUTH", "login"])).await;
    reply(
      &mut wire,
      json!(["CLOSED", first[1], "auth-required: sign in"]),
    )
    .await;
    let auth = take(&mut wire).await;
    assert_eq!(auth[0], "AUTH");
    let signed: Event = serde_json::from_value(auth[1].clone()).unwrap();
    assert!(verify_event(&signed));
    assert_eq!(signed.pubkey, pubkey);
    assert_eq!(signed.kind, 22242);
    assert!(
      signed
        .tags
        .contains(&vec!["challenge".into(), "login".into()])
    );
    reply(&mut wire, json!(["OK", signed.id, true, ""])).await;
    let second = take(&mut wire).await;
    assert_eq!(second[0], "REQ");
    assert_eq!(second[2], first[2]);
    reply(&mut wire, json!(["EOSE", second[1]])).await;
    let status = statuses.try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(
      status.last().unwrap().relays[&url].state,
      SyncRelayState::Complete
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(take(&mut wire).await, json!(["CLOSE", second[1]]));
    pool.shutdown();
    running.await.unwrap().unwrap();
  })
  .await
  .unwrap();
}
