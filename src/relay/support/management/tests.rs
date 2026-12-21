use std::collections::HashMap;

use async_trait::async_trait;
use futures_util::FutureExt;
use parking_lot::Mutex;
use serde_json::json;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

use super::*;
use crate::Event;
use crate::relay::support::test_socket::FakeSocket;
use crate::signers::{PrivateKeySigner, SignerError};
use crate::streams::Capacity;

type Manager = RelayManagement<FakeSocket>;
type Requests = Arc<Mutex<Vec<Value>>>;

fn signer() -> Arc<dyn AuthSigner> {
  Arc::new(|template| async move {
    PrivateKeySigner::from_bytes(&[1; 32])
      .unwrap()
      .sign_event(template)
      .await
      .map_err(|error| error.to_string())
  })
}

async fn read_authenticated(stream: &mut TcpStream, url: &str) -> Value {
  let mut input = BufReader::new(stream);
  let mut first = String::new();
  input.read_line(&mut first).await.unwrap();
  assert_eq!(first, "POST /admin?token=test HTTP/1.1\r\n");
  let mut headers = HashMap::new();
  loop {
    let mut line = String::new();
    assert_ne!(input.read_line(&mut line).await.unwrap(), 0);
    if line == "\r\n" {
      break;
    }
    let (name, value) = line.trim().split_once(": ").unwrap();
    headers.insert(name.to_ascii_lowercase(), value.to_owned());
  }
  assert_eq!(headers["content-type"], "application/nostr+json+rpc");
  let mut bytes = vec![0; headers["content-length"].parse().unwrap()];
  input.read_exact(&mut bytes).await.unwrap();
  let encoded = headers["authorization"].strip_prefix("Nostr ").unwrap();
  let event: Event = serde_json::from_slice(&STANDARD.decode(encoded).unwrap()).unwrap();
  assert!(verify_event(&event));
  assert_eq!(event.kind, 27235);
  assert!(event.content.is_empty());
  assert_eq!(event.tags[0], ["u", url]);
  assert_eq!(event.tags[1], ["method", "POST"]);
  assert_eq!(
    event.tags[2],
    ["payload".to_string(), hex::encode(Sha256::digest(&bytes))]
  );
  let body: Value = serde_json::from_slice(&bytes).unwrap();
  assert_eq!(
    serde_json::to_vec(&RelayRpcRequest {
      method: body["method"].as_str().unwrap(),
      params: body["params"].as_array().unwrap()
    })
    .unwrap(),
    bytes
  );
  body
}

fn reply(method: &str) -> (u16, String) {
  let result = match method {
    "supportedmethods" => json!(["allowkind", "disallowkind"]),
    "listbannedpubkeys" => json!([{"pubkey":"p","reason":"spam"}]),
    "listallowedpubkeys" => json!([{"pubkey":"q"}]),
    "listbannedevents" => json!([{"id":"e","reason":"duplicate"}]),
    "listeventsneedingmoderation" => json!([{"id":"pending"}]),
    "listallowedkinds" => json!([1, 3]),
    "listblockedips" => json!([{"ip":"192.0.2.1"}]),
    "unauthorized" => return (401, "denied".into()),
    "redirect" => return (307, "moved".into()),
    "bad" => return (409, "conflict".into()),
    "large" => return (200, "x".repeat(MAX_RESPONSE + 1)),
    "rpc" => return (200, json!({"error":"forbidden"}).to_string()),
    "structured" => return (200, json!({"error":{"code":-1}}).to_string()),
    "malformed" => return (200, "not-json".into()),
    "missing" => return (200, "{}".into()),
    _ => Value::Bool(true),
  };
  (200, json!({"error":null,"result":result}).to_string())
}

async fn with_server(test: impl AsyncFnOnce(Manager, Requests)) {
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let url = format!("ws://{}/admin?token=test", listener.local_addr().unwrap());
  let http = url.replacen("ws://", "http://", 1);
  let (_, relay) = FakeSocket::new();
  let signing = signer();
  let manager = RelayManagement::new(relay.with_url(url.clone()), signing.clone()).unwrap();
  assert_eq!(manager.relay().url(), url);
  assert!(Arc::ptr_eq(manager.signer(), &signing));
  drop(signing);
  let requests = Requests::default();
  let received = requests.clone();
  let server = async move {
    loop {
      let (mut client, _) = listener.accept().await.unwrap();
      let request = read_authenticated(&mut client, &http).await;
      let (status, response) = reply(request["method"].as_str().unwrap());
      let missing = usize::from(request["method"] == "truncated");
      received.lock().push(request);
      let headers = format!(
        "HTTP/1.1 {status} Response\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\nLocation: /redirected\r\n\r\n",
        response.len() + missing
      );
      client.write_all(headers.as_bytes()).await.unwrap();
      client.write_all(response.as_bytes()).await.unwrap();
    }
  };
  tokio::select! {
    _ = server => unreachable!(),
    _ = test(manager, requests) => {},
    _ = tokio::time::sleep(Duration::from_secs(10)) => panic!("relay management test stalled"),
  }
}

#[tokio::test]
async fn management_signs_exact_nip98_payloads_for_each_management_method() {
  with_server(async |manager, requests| {
    assert!(requests.lock().is_empty());
    assert_eq!(
      manager.supported_methods().await.unwrap(),
      ["allowkind", "disallowkind"]
    );
    assert!(manager.ban_pubkey("p", Some("spam")).await.unwrap());
    assert_eq!(
      manager.list_banned_pubkeys().await.unwrap()[0]
        .reason
        .as_deref(),
      Some("spam")
    );
    assert!(manager.allow_pubkey("q", Some("")).await.unwrap());
    assert_eq!(manager.list_allowed_pubkeys().await.unwrap()[0].pubkey, "q");
    assert_eq!(
      manager.list_events_needing_moderation().await.unwrap()[0].id,
      "pending"
    );
    assert!(manager.allow_event("e", None).await.unwrap());
    assert!(manager.ban_event("e", Some("duplicate")).await.unwrap());
    assert_eq!(manager.list_banned_events().await.unwrap()[0].id, "e");
    assert!(manager.change_relay_name("relay 🍎").await.unwrap());
    assert!(
      manager
        .change_relay_description("description")
        .await
        .unwrap()
    );
    assert!(
      manager
        .change_relay_icon("https://icon.example/")
        .await
        .unwrap()
    );
    assert!(manager.allow_kind(1).await.unwrap());
    assert!(manager.disallow_kind(2).await.unwrap());
    assert_eq!(manager.list_allowed_kinds().await.unwrap(), [1, 3]);
    assert!(manager.block_ip("192.0.2.1", Some("abuse")).await.unwrap());
    assert!(manager.unblock_ip("192.0.2.2").await.unwrap());
    assert_eq!(manager.list_blocked_ips().await.unwrap()[0].ip, "192.0.2.1");
    assert!(
      manager
        .request::<bool>("custom", &[json!({"key":"value"})])
        .await
        .unwrap()
    );
    let pairs = requests
      .lock()
      .iter()
      .map(|message| json!([message["method"], message["params"]]))
      .collect::<Vec<_>>();
    let expected = json!([
      ["supportedmethods", []],
      ["banpubkey", ["p", "spam"]],
      ["listbannedpubkeys", []],
      ["allowpubkey", ["q"]],
      ["listallowedpubkeys", []],
      ["listeventsneedingmoderation", []],
      ["allowevent", ["e"]],
      ["banevent", ["e", "duplicate"]],
      ["listbannedevents", []],
      ["changerelayname", ["relay 🍎"]],
      ["changerelaydescription", ["description"]],
      ["changerelayicon", ["https://icon.example/"]],
      ["allowkind", [1]],
      ["disallowkind", [2]],
      ["listallowedkinds", []],
      ["blockip", ["192.0.2.1", "abuse"]],
      ["unblockip", ["192.0.2.2"]],
      ["listblockedips", []],
      ["custom", [{"key":"value"}]]
    ]);
    assert_eq!(Value::Array(pairs), expected);
  })
  .await;
}

#[tokio::test]
async fn management_replays_active_lists_and_refreshes_only_the_affected_collections() {
  with_server(async |manager, requests| {
    let cap = Capacity::new(8).unwrap();
    let mut methods = rx::try_bounded(manager.support_methods_observable(), cap);
    let mut banned = rx::try_bounded(manager.banned_pubkeys_observable(), cap);
    let mut allowed = rx::try_bounded(manager.allowed_pubkeys_observable(), cap);
    let mut moderation = rx::try_bounded(manager.events_needing_moderation_observable(), cap);
    let mut events = rx::try_bounded(manager.banned_events_observable(), cap);
    let mut kinds = rx::try_bounded(manager.allowed_kinds_observable(), cap);
    let mut ips = rx::try_bounded(manager.blocked_ips_observable(), cap);
    assert_eq!(
      methods.next().await.unwrap().unwrap(),
      ["allowkind", "disallowkind"]
    );
    assert_eq!(banned.next().await.unwrap().unwrap()[0].pubkey, "p");
    assert_eq!(allowed.next().await.unwrap().unwrap()[0].pubkey, "q");
    assert_eq!(moderation.next().await.unwrap().unwrap()[0].id, "pending");
    assert_eq!(events.next().await.unwrap().unwrap()[0].id, "e");
    assert_eq!(kinds.next().await.unwrap().unwrap(), [1, 3]);
    assert_eq!(ips.next().await.unwrap().unwrap()[0].ip, "192.0.2.1");
    let mut clone = rx::try_bounded(manager.clone().allowed_kinds_observable(), cap);
    assert_eq!(clone.next().await.unwrap().unwrap(), [1, 3]);
    assert_eq!(requests.lock().len(), 7);
    manager.ban_pubkey("p", None).await.unwrap();
    assert!(banned.next().await.unwrap().is_ok());
    assert!(allowed.next().now_or_never().is_none());
    manager.allow_pubkey("q", None).await.unwrap();
    assert!(banned.next().await.unwrap().is_ok());
    assert!(allowed.next().await.unwrap().is_ok());
    manager.ban_event("e", None).await.unwrap();
    assert!(events.next().await.unwrap().is_ok());
    assert!(moderation.next().await.unwrap().is_ok());
    manager.allow_event("e", None).await.unwrap();
    assert!(events.next().await.unwrap().is_ok());
    assert!(moderation.next().await.unwrap().is_ok());
    manager.allow_kind(1).await.unwrap();
    assert!(kinds.next().await.unwrap().is_ok());
    assert!(clone.next().await.unwrap().is_ok());
    manager.disallow_kind(2).await.unwrap();
    assert!(kinds.next().await.unwrap().is_ok());
    manager.block_ip("192.0.2.1", None).await.unwrap();
    assert!(ips.next().await.unwrap().is_ok());
    manager.unblock_ip("192.0.2.1").await.unwrap();
    assert!(ips.next().await.unwrap().is_ok());
    assert!(methods.next().now_or_never().is_none());
    assert_eq!(requests.lock().len(), 7 + 8 + 11);
  })
  .await;
}

#[tokio::test]
async fn management_replays_until_dropped_and_releases_the_signer() {
  with_server(async |manager, requests| {
    let signer = Arc::downgrade(manager.signer());
    let methods = manager.support_methods_observable();
    for _ in 0..2 {
      let cached = rx::first_value_from(methods.clone()).await.unwrap();
      assert_eq!(cached, ["allowkind", "disallowkind"]);
    }
    assert_eq!(requests.lock().len(), 1);
    drop((manager, methods));
    tokio::task::yield_now().await;
    assert!(signer.upgrade().is_none());
  })
  .await;
}

#[tokio::test]
async fn management_errors_retain_method_and_status_and_never_follow_redirects() {
  with_server(async |manager, requests| {
    for (method, status, needle) in [
      ("unauthorized", 401, "Unauthorized"),
      ("bad", 409, "HTTP 409: conflict"),
      ("redirect", 307, "HTTP 307: moved"),
      ("rpc", 200, "RPC error: forbidden"),
      ("structured", 200, "RPC error:"),
      ("large", 200, "too large"),
      ("missing", 200, "Missing relay management result"),
      ("malformed", 200, "expected ident"),
      ("truncated", 200, "decod"),
      ("supportedmethods", 200, "invalid type"),
    ] {
      let error = manager.request::<bool>(method, &[]).await.unwrap_err();
      assert_eq!(error.method.as_deref(), Some(method));
      assert_eq!(error.status_code, Some(status));
      assert!(error.to_string().contains(needle), "{error}");
    }
    assert_eq!(requests.lock().len(), 10);
  })
  .await;
}

struct BadSigner(bool);
#[async_trait]
impl Signer for BadSigner {
  async fn get_public_key(&self) -> std::result::Result<String, SignerError> {
    Err(SignerError::Rejected)
  }
  async fn sign_event(
    &self,
    mut template: EventTemplate,
  ) -> std::result::Result<Event, SignerError> {
    if self.0 {
      return Err(SignerError::Rejected);
    }
    template.kind = 1;
    PrivateKeySigner::from_bytes(&[1; 32])
      .unwrap()
      .sign_event(template)
      .await
  }
}

#[tokio::test]
async fn management_rejects_bad_endpoints_and_failed_or_substituted_authorizations() {
  let (_, relay) = FakeSocket::new();
  for endpoint in [
    "",
    "::",
    "ws://",
    "ftp://invalid.test",
    "wss://user@secure.test",
    "wss://example.test/#bad",
  ] {
    assert!(RelayManagement::new(relay.clone().with_url(endpoint), signer()).is_err());
  }
  assert!(
    RelayManagement::with_client_builder(
      relay.clone().with_url("wss://example.test/"),
      signer(),
      Client::builder().user_agent("invalid\nagent")
    )
    .is_err()
  );
  assert!(BadSigner(true).get_public_key().await.is_err());
  for rejected in [true, false] {
    let manager = RelayManagement::with_signer(
      relay.clone().with_url("wss://example.test/"),
      Arc::new(BadSigner(rejected)),
    )
    .unwrap();
    assert_eq!(manager.rpc.url.as_str(), "https://example.test/");
    for (name, result) in [
      ("banpubkey", manager.ban_pubkey("p", None).await),
      ("allowpubkey", manager.allow_pubkey("p", None).await),
      ("banevent", manager.ban_event("e", None).await),
      ("allowevent", manager.allow_event("e", None).await),
      ("allowkind", manager.allow_kind(1).await),
      ("disallowkind", manager.disallow_kind(1).await),
      ("blockip", manager.block_ip("192.0.2.1", None).await),
      ("unblockip", manager.unblock_ip("192.0.2.1").await),
    ] {
      let error = result.unwrap_err();
      assert_eq!(error.method.as_deref(), Some(name));
      assert!(error.status_code.is_none());
      assert_eq!(
        error.message == "Invalid NIP-98 authorization event",
        !rejected
      );
    }
  }
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let endpoint = format!("http://{}", listener.local_addr().unwrap());
  drop(listener);
  let manager = RelayManagement::with_signer(
    relay.with_url(endpoint),
    Arc::new(PrivateKeySigner::from_bytes(&[1; 32]).unwrap()),
  )
  .unwrap();
  let error = manager.allow_kind(1).await.unwrap_err();
  assert!(error.status_code.is_none());
  let direct = RelayManagementError::new("problem", None, None);
  assert_eq!(direct.message, "problem");
}

#[test]
fn typed_management_methods_and_responses_keep_the_rpc_envelope() {
  let request = AllowEventMethod {
    id: "id",
    reason: Some("manual"),
  };
  let params = request.params();
  let body = RelayRpcRequest {
    method: AllowEventMethod::NAME,
    params: &params,
  };
  assert_eq!(
    serde_json::to_value(body).unwrap(),
    json!({"method":"allowevent","params":["id","manual"]})
  );
  let success = RelayRpcResponse::Success(RelayRpcSuccess {
    result: true,
    error: (),
  });
  let failure = RelayRpcResponse::<bool>::Failure(RelayRpcFailure {
    error: "blocked".into(),
    result: (),
  });
  for empty in [json!(false), json!(0), json!(""), Value::Null] {
    assert_eq!(
      RelayRpcResponse::<bool>::from_value(json!({"result":true,"error":empty})).unwrap(),
      success,
    );
  }
  for (parsed, expected) in [
    (success, json!({"result":true,"error":null})),
    (failure, json!({"error":"blocked","result":null})),
  ] {
    assert_eq!(serde_json::to_value(&parsed).unwrap(), expected);
    assert_eq!(
      RelayRpcResponse::<bool>::from_value(expected.clone()).unwrap(),
      parsed
    );
    assert_eq!(
      serde_json::from_value::<RelayRpcResponse<bool>>(expected).unwrap(),
      parsed
    );
  }
  for params in [
    BanPubkeyMethod {
      pubkey: "p",
      reason: None,
    }
    .params(),
    AllowPubkeyMethod {
      pubkey: "p",
      reason: Some("issued"),
    }
    .params(),
    BanEventMethod {
      id: "e",
      reason: None,
    }
    .params(),
    BlockIpMethod {
      ip: "::1",
      reason: Some(""),
    }
    .params(),
  ] {
    assert!(!params.is_empty());
  }
}
