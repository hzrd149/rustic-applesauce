use super::*;
use crate::signers::{PrivateKeySigner, ReadonlySigner};
use futures_util::SinkExt;
use serde_json::{Value, json};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::{
  net::{TcpListener, TcpStream},
  time::timeout,
};
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};

type Socket = WebSocketStream<TcpStream>;

async fn connect(
  signer: Arc<dyn Signer>,
) -> (
  Vertex,
  tokio::task::JoinHandle<Result<(), ConnectionDriverError>>,
  TcpListener,
) {
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let url = format!("ws://{}/", listener.local_addr().unwrap());
  let (vertex, driver) =
    Vertex::with_options(signer, url.clone(), RelayOptions::default()).unwrap();
  assert_eq!(vertex.url(), url);
  (vertex, tokio::spawn(driver), listener)
}

async fn accept(listener: &TcpListener) -> Socket {
  let stream = listener.accept().await.unwrap().0;
  stream.set_nodelay(true).unwrap();
  accept_async(stream).await.unwrap()
}

async fn send(socket: &mut Socket, value: Value) {
  socket
    .send(Message::Text(value.to_string().into()))
    .await
    .unwrap();
}

async fn receive(socket: &mut Socket, command: &str) -> Value {
  loop {
    let frame = socket.next().await.unwrap().unwrap();
    let value: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
    if value[0] != "CLOSE" {
      assert_eq!(value[0], command);
      return value;
    }
  }
}

async fn event(socket: &mut Socket, sub: &Value, kind: u64, tags: Value, content: &str) {
  let signed = signed_event(kind, tags, content).await;
  send(socket, json!(["EVENT", sub, signed])).await;
}

async fn signed_event(kind: u64, tags: Value, content: &str) -> Event {
  PrivateKeySigner::from_bytes(&[8; 32])
    .unwrap()
    .sign_event(EventTemplate {
      kind,
      created_at: unix_now(),
      tags: serde_json::from_value(tags).unwrap(),
      content: content.to_owned(),
    })
    .await
    .unwrap()
}

async fn expect_job(socket: &mut Socket, kind: u64, params: Value) -> (Value, Event) {
  let message = receive(socket, "EVENT").await;
  let request: Event = serde_json::from_value(message[1].clone()).unwrap();
  assert!(verify_event(&request));
  assert_eq!(request.kind, kind);
  assert_eq!(request.content, "");
  assert_eq!(message[1]["tags"], params);
  send(socket, json!(["OK", request.id, true, ""])).await;
  let filter = receive(socket, "REQ").await;
  assert_eq!(
    filter[2],
    json!({"kinds":[kind + 1000,7000],"#p":[request.pubkey],"#e":[request.id]})
  );
  (filter[1].clone(), request)
}

#[tokio::test]
async fn vertex_search_signs_parameters_correlates_replies_sorts_and_caches() {
  let signer = PrivateKeySigner::from_bytes(&[7; 32]).unwrap();
  let (vertex, driver, listener) = connect(Arc::new(signer.clone())).await;
  let serve = async {
    let mut socket = accept(&listener).await;
    for (sort, limit) in [("globalPagerank", "10"), ("followerCount", "3")] {
      let (sub, request) = expect_job(
        &mut socket,
        5315,
        json!([
          ["param", "search", "rust"],
          ["param", "limit", limit],
          ["param", "source", signer.public_key()],
          ["param", "sort", sort]
        ]),
      )
      .await;
      event(
        &mut socket,
        &sub,
        6315,
        json!([["e", request.id], ["p", "other"]]),
        "wrong recipient",
      )
      .await;
      let mut forged = signed_event(
        6315,
        json!([["e", request.id], ["p", request.pubkey]]),
        "[]",
      )
      .await;
      forged.sig = "0".repeat(128);
      send(&mut socket, json!(["EVENT", sub, forged])).await;
      event(
        &mut socket,
        &sub,
        6315,
        json!([["e", "other"], ["p", request.pubkey]]),
        "wrong request",
      )
      .await;
      event(
        &mut socket,
        &sub,
        7000,
        json!([
          ["e", request.id],
          ["p", request.pubkey],
          ["status", "processing"]
        ]),
        "pending",
      )
      .await;
      event(
        &mut socket,
        &sub,
        6315,
        json!([["e", request.id], ["p", request.pubkey]]),
        r#"[
          {"pubkey":"a","rank":-0.0},
          {"pubkey":"b","rank":1.5,"relays":["wss://remote.test"]},
          {"pubkey":"c","rank":1.5},
          {"pubkey":"d","rank":0}
        ]"#,
      )
      .await;
    }
    socket
  };
  let lookup = async {
    let results = vertex.user_search("rust").await.unwrap();
    assert_eq!(
      results
        .iter()
        .map(|p| p.pubkey.as_str())
        .collect::<Vec<_>>(),
      ["b", "c", "a", "d"]
    );
    assert!(results.iter().all(|p| p.relays == [VERTEX_RELAY]));
    assert_eq!(vertex.user_search("rust").await.unwrap(), results);
    assert_eq!(
      vertex
        .user_search_with_options("rust", SortMethod::FollowerCount, 3)
        .await
        .unwrap(),
      results
    );
    let cache = vertex.searches.lock();
    assert_eq!(cache.size(), 2);
    assert_eq!(cache.max(), 1000);
    assert_eq!(cache.ttl(), Duration::from_secs(3600));
  };
  let (_, _socket) = timeout(Duration::from_secs(15), async {
    tokio::join!(lookup, serve)
  })
  .await
  .unwrap();
  vertex.close();
  timeout(Duration::from_secs(5), driver)
    .await
    .unwrap()
    .unwrap()
    .unwrap();
}

#[tokio::test]
async fn vertex_reputation_preserves_order_optional_counts_and_job_failures() {
  let signer = PrivateKeySigner::from_bytes(&[7; 32]).unwrap();
  let (vertex, driver, listener) = connect(Arc::new(signer)).await;
  let serve = async {
    let mut socket = accept(&listener).await;
    for (params, status, content) in [
      (
        json!([
          ["param", "target", "bob"],
          ["param", "sort", "globalPagerank"],
          ["param", "limit", "5"]
        ]),
        None,
        r#"[{"pubkey":"x","rank":1,"follows":0},{"pubkey":"y","rank":2.5,"followers":100}]"#,
      ),
      (
        json!([
          ["param", "target", "bob"],
          ["param", "sort", "personalizedPagerank"],
          ["param", "limit", "7"],
          ["param", "source", "a"]
        ]),
        Some("out of credits"),
        "",
      ),
      (
        json!([
          ["param", "target", "bob"],
          ["param", "sort", "globalPagerank"],
          ["param", "limit", "5"]
        ]),
        Some(""),
        "malformed",
      ),
    ] {
      let (sub, request) = expect_job(&mut socket, 5312, params).await;
      let mut tags = vec![json!(["e", request.id]), json!(["p", request.pubkey])];
      if let Some(message) = status {
        tags.push(json!(["status", "error", message]));
      }
      event(
        &mut socket,
        &sub,
        if status.is_some() { 7000 } else { 6312 },
        json!(tags),
        content,
      )
      .await;
    }
    socket
  };
  let lookup = async {
    let options: VerifyReputationOptions = serde_json::from_value(json!({"target":"bob"})).unwrap();
    let results = vertex.verify_reputation(options.clone()).await.unwrap();
    assert_eq!(
      results,
      [
        VerifyReputationResult {
          pubkey: "x".into(),
          rank: 1.,
          follows: Some(0),
          followers: None
        },
        VerifyReputationResult {
          pubkey: "y".into(),
          rank: 2.5,
          follows: None,
          followers: Some(100)
        },
      ]
    );
    let error = vertex
      .verify_reputation(VerifyReputationOptions {
        sort: SortMethod::PersonalizedPagerank,
        source: Some("a".into()),
        limit: Some(7),
        ..options.clone()
      })
      .await
      .unwrap_err();
    assert_eq!(error.to_string(), "out of credits");
    assert!(matches!(
      vertex.verify_reputation(options).await,
      Err(VertexError::InvalidResponse(_))
    ));
  };
  let (_, _socket) = timeout(Duration::from_secs(15), async {
    tokio::join!(lookup, serve)
  })
  .await
  .unwrap();
  vertex.close();
  timeout(Duration::from_secs(5), driver)
    .await
    .unwrap()
    .unwrap()
    .unwrap();
}

struct RejectFirst(PrivateKeySigner, AtomicUsize);

#[async_trait::async_trait]
impl Signer for RejectFirst {
  async fn get_public_key(&self) -> Result<String, SignerError> {
    self.0.get_public_key().await
  }
  async fn sign_event(&self, template: EventTemplate) -> Result<Event, SignerError> {
    if self.1.fetch_add(1, Ordering::Relaxed) == 0 {
      Err(SignerError::Rejected)
    } else {
      self.0.sign_event(template).await
    }
  }
}

#[tokio::test]
async fn vertex_authenticates_once_per_challenge_and_recovers_after_rejection() {
  let signer = Arc::new(RejectFirst(
    PrivateKeySigner::from_bytes(&[7; 32]).unwrap(),
    AtomicUsize::new(0),
  ));
  let (vertex, driver, listener) = connect(signer.clone()).await;
  let serve = async {
    let mut socket = accept(&listener).await;
    let request = receive(&mut socket, "REQ").await;
    assert_eq!(request[2], json!({"kinds":[22243]}));
    send(&mut socket, json!(["AUTH", "first"])).await;
    while vertex.last_auth_error().is_none() {
      tokio::task::yield_now().await;
    }
    assert!(
      vertex
        .last_auth_error()
        .unwrap()
        .contains(&SignerError::Rejected.to_string())
    );
    for (challenge, accepted) in [("second", false), ("third", true)] {
      send(&mut socket, json!(["AUTH", challenge])).await;
      let auth = receive(&mut socket, "AUTH").await;
      let signed: Event = serde_json::from_value(auth[1].clone()).unwrap();
      assert!(verify_event(&signed));
      assert_eq!(signed.pubkey, signer.get_public_key().await.unwrap());
      assert_eq!(signed.kind, 22242);
      assert_eq!(
        auth[1]["tags"],
        json!([["relay", vertex.url()], ["challenge", challenge]])
      );
      send(&mut socket, json!(["AUTH", challenge])).await;
      send(&mut socket, json!(["OK", signed.id, accepted, "denied"])).await;
      if !accepted {
        while vertex.last_auth_error().as_deref() != Some("denied") {
          tokio::task::yield_now().await;
        }
      }
    }
    while !vertex.authenticated() || vertex.last_auth_error().is_some() {
      tokio::task::yield_now().await;
    }
    event(&mut socket, &request[1], 1, json!([["credits", "300"]]), "").await;
    event(
      &mut socket,
      &request[1],
      22243,
      json!([["credits", "  -0xA credits"]]),
      "",
    )
    .await;
    let zero = receive(&mut socket, "REQ").await;
    event(&mut socket, &zero[1], 22243, json!([["credits"]]), "").await;
    let missing = receive(&mut socket, "REQ").await;
    event(
      &mut socket,
      &missing[1],
      22243,
      json!([["unrelated", "4"]]),
      "",
    )
    .await;
    let empty = receive(&mut socket, "REQ").await;
    send(&mut socket, json!(["EOSE", empty[1]])).await;
    socket
  };
  let balance = async {
    assert_eq!(vertex.get_credit_balance().await.unwrap(), -10.);
    assert_eq!(vertex.get_credit_balance().await.unwrap(), 0.);
    assert!(matches!(
      vertex.get_credit_balance().await,
      Err(VertexError::MissingCredits)
    ));
    assert!(matches!(
      vertex.get_credit_balance().await,
      Err(VertexError::Relay(ValueError::Empty))
    ));
    assert_eq!(signer.1.load(Ordering::Relaxed), 3);
  };
  let (_, _socket) = timeout(Duration::from_secs(15), async {
    tokio::join!(balance, serve)
  })
  .await
  .unwrap();
  vertex.close();
  timeout(Duration::from_secs(5), driver)
    .await
    .unwrap()
    .unwrap()
    .unwrap();
}

#[tokio::test(start_paused = true)]
async fn vertex_defaults_are_inert_and_credits_follow_parse_int() {
  assert_eq!(VERTEX_SEARCH_KIND, 5315);
  assert_eq!(VERTEX_VERIFY_REPUTATION_KIND, 5312);
  assert_eq!(VERTEX_RELAY, "wss://relay.vertexlab.io");
  let public = PrivateKeySigner::from_bytes(&[7; 32]).unwrap().public_key();
  let (vertex, _driver) = Vertex::new(Arc::new(ReadonlySigner::new(&public).unwrap())).unwrap();
  assert_eq!(vertex.url().trim_end_matches('/'), VERTEX_RELAY);
  vertex
    .searches
    .lock()
    .set("nobody:globalPagerank:10", Vec::new());
  tokio::time::advance(Duration::from_secs(3599)).await;
  assert!(vertex.user_search("nobody").await.unwrap().is_empty());
  tokio::time::advance(Duration::from_secs(1)).await;
  assert!(matches!(
    vertex.user_search("nobody").await,
    Err(VertexError::Signer(_))
  ));
  assert_eq!(parse_credits(""), 0.);
  assert_eq!(parse_credits(" +012.34"), 12.);
  assert_eq!(parse_credits("0Xfe"), 254.);
  assert_eq!(
    parse_credits("900719925474099267 sats"),
    900719925474099300.
  );
  assert!(parse_credits("abc").is_nan());
  let user: SearchProfileResult = serde_json::from_value(json!({"pubkey":"a","rank":1})).unwrap();
  assert!(user.relays.is_empty());
  assert_eq!(
    serde_json::to_value(user).unwrap(),
    json!({"pubkey":"a","rank":1.0})
  );
  assert_eq!(
    serde_json::to_value(SortMethod::default()).unwrap(),
    json!("globalPagerank")
  );
}

#[tokio::test(start_paused = true)]
async fn vertex_propagates_setup_identity_and_publish_failures_and_stops_observing_closed_relays() {
  let signer = Arc::new(PrivateKeySigner::from_bytes(&[7; 32]).unwrap());
  assert!(matches!(
    Vertex::with_options(signer.clone(), "invalid".to_owned(), Default::default()),
    Err(ManagedSocketSetupError::InvalidUrl(_))
  ));
  let (missing, _driver) =
    Vertex::new(Arc::new(crate::signers::ExtensionSigner::new(None, None))).unwrap();
  assert!(matches!(
    missing.user_search("nobody").await,
    Err(VertexError::Signer(SignerError::ExtensionMissing))
  ));
  let (vertex, _driver) = Vertex::with_options(
    signer.clone(),
    "ws://127.0.0.1:1234/",
    RelayOptions {
      publish_retry: crate::relay::RetryPolicy::never(),
      ..Default::default()
    },
  )
  .unwrap();
  vertex.close();
  timeout(
    Duration::from_secs(2),
    auto_authenticate(vertex.relay.clone(), signer, vertex.auth_error.clone()),
  )
  .await
  .unwrap();
  let error = timeout(Duration::from_secs(60), vertex.user_search("closed"))
    .await
    .unwrap()
    .unwrap_err();
  assert!(matches!(error, VertexError::Relay(_)));
}

#[tokio::test]
async fn vertex_search_does_not_cache_invalid_content_or_closed_subscriptions() {
  let signer = PrivateKeySigner::from_bytes(&[7; 32]).unwrap();
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let url = format!("ws://{}/", listener.local_addr().unwrap());
  let (vertex, driver) = Vertex::with_options(
    Arc::new(signer.clone()),
    url,
    RelayOptions {
      subscription_reconnect: crate::relay::RetryPolicy::never(),
      ..Default::default()
    },
  )
  .unwrap();
  let driver = tokio::spawn(driver);
  let serve = async {
    let mut socket = accept(&listener).await;
    for malformed in [true, false] {
      let (sub, request) = expect_job(
        &mut socket,
        5315,
        json!([
          ["param", "search", "rust"],
          ["param", "limit", "10"],
          ["param", "source", signer.public_key()],
          ["param", "sort", "globalPagerank"]
        ]),
      )
      .await;
      if malformed {
        event(
          &mut socket,
          &sub,
          6315,
          json!([["e", request.id], ["p", request.pubkey]]),
          "broken",
        )
        .await;
      } else {
        send(&mut socket, json!(["CLOSED", sub, "blocked: no access"])).await;
      }
    }
    socket
  };
  let lookup = async {
    assert!(matches!(
      vertex.user_search("rust").await,
      Err(VertexError::InvalidResponse(_))
    ));
    assert!(matches!(
      vertex.user_search("rust").await,
      Err(VertexError::Relay(_))
    ));
    assert!(vertex.searches.lock().is_empty());
  };
  let (_, _socket) = timeout(Duration::from_secs(15), async {
    tokio::join!(lookup, serve)
  })
  .await
  .unwrap();
  vertex.close();
  timeout(Duration::from_secs(5), driver)
    .await
    .unwrap()
    .unwrap()
    .unwrap();
}
