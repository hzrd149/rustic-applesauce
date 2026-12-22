use super::*;
use futures_util::{FutureExt, SinkExt, StreamExt};
use rustic_applesauce::{
  Event,
  signers::{
    NOSTR_CONNECT_KIND, NostrConnectMethod as Method, NostrConnectRequest, PrivateKeySigner,
    parse_nostr_connect_uri, verify_event,
  },
};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};

#[tokio::test]
async fn bunker_links_validate_every_relay_before_starting_the_pool() {
  let factory = DiscoveryFactory::new(None);
  let key = PrivateKeySigner::new().public_key();
  let bunker = format!("bunker://{key}?relay=wss://relay.nsec.app");
  let mut rejected = vec![
    key.clone(),
    format!("bunker:{key}?relay=wss://relay.nsec.app"),
    format!("{bunker}#wrong"),
    format!("{bunker}{}", "&relay=wss://nos.lol".repeat(5)),
    format!("{bunker}&secret={}", "x".repeat(16_384)),
  ];
  for relay in [
    "ws://nos.lol",
    "wss://127.1",
    "wss://[::1]",
    "wss://localhost",
    "wss://home.local",
    "wss://private@relay.org",
    "wss://relay.org:0",
  ] {
    rejected.push(format!("{bunker}&relay={relay}"));
  }
  for invalid in rejected {
    let (tx, _rx) = oneshot::channel();
    assert_eq!(
      connect(Some(invalid), tx).await,
      Err(INVALID_LINK.to_owned())
    );
  }
  let options = options(&factory, Some(&format!("  {bunker}&secret=test  "))).unwrap();
  assert_eq!(options.remote, Some(key));
  assert_eq!(options.bunker_secret.as_deref(), Some("test"));
  assert_eq!(options.relays, ["wss://relay.nsec.app"]);
  assert!(!options.auto_switch_relays);
}

#[tokio::test]
async fn cancelled_qr_delivery_uses_no_external_relays() {
  let (tx, rx) = oneshot::channel();
  drop(rx);
  assert_eq!(connect(None, tx).await, Err(message(SignerError::Aborted)));
}

// A test phone and its one relay share a loopback socket. Keeping the two
// identities distinct catches accidental sign-in with the bunker key.
struct Phone {
  socket: WebSocketStream<TcpStream>,
  transport: PrivateKeySigner,
  account: PrivateKeySigner,
  subscription: String,
  client: String,
}

type Login = tokio::task::JoinHandle<Result<String, SignerError>>;

impl Phone {
  async fn open(qr: bool) -> (Self, Login) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay = format!("ws://{}", listener.local_addr().unwrap());
    let transport = PrivateKeySigner::new();
    let key = transport.public_key();
    let bunker = format!("bunker://{key}?relay=wss://relay.nsec.app&secret=test");
    let factory = DiscoveryFactory::new(Some(&relay));
    let mut options = options(&factory, (!qr).then_some(&bunker)).unwrap();
    // Only the test can replace the validated public relays with loopback.
    options.relays = vec![relay.clone()];
    let (tx, rx) = oneshot::channel();
    let login = tokio::spawn(run(factory, options, tx));

    let mut socket = accept_async(listener.accept().await.unwrap().0)
      .await
      .unwrap();
    let req = read_json(&mut socket).await;
    assert_eq!(req[0], "REQ");
    assert_eq!(req[2]["kinds"], json!([NOSTR_CONNECT_KIND]));
    let subscription = req[1].as_str().unwrap().to_owned();
    let client = req[2]["#p"][0].as_str().unwrap().to_owned();
    let mut phone = Self {
      socket,
      transport,
      account: PrivateKeySigner::new(),
      subscription,
      client,
    };
    phone.send(json!(["EOSE", phone.subscription])).await;

    let permissions = "get_public_key,sign_event:27235";
    if qr {
      let uri = parse_nostr_connect_uri(&rx.await.unwrap()).unwrap();
      assert_eq!(uri.client, phone.client);
      assert_eq!(uri.relays, [relay]);
      let metadata = uri.metadata.unwrap();
      assert_eq!(metadata.name.as_deref(), Some("Outbox"));
      assert_eq!(metadata.permissions.unwrap().join(","), permissions);
      phone
        .reply(json!({"id":"pair","result":uri.connect_secret}))
        .await;
    }
    (phone, login)
  }

  async fn pair(qr: bool) -> (Self, Login) {
    let (mut phone, login) = Self::open(qr).await;
    if !qr {
      let key = phone.transport.public_key();
      let permissions = "get_public_key,sign_event:27235";
      let connect = phone.request(Method::Connect).await;
      assert_eq!(connect.params[..3], [key.as_str(), "test", permissions]);
      phone.reply(json!({"id":connect.id,"result":"ack"})).await;
    }
    let identity = phone.request(Method::GetPublicKey).await;
    phone
      .reply(json!({"id":identity.id,"result":phone.account.public_key()}))
      .await;
    (phone, login)
  }

  async fn send(&mut self, frame: Value) {
    self
      .socket
      .send(Message::text(frame.to_string()))
      .await
      .unwrap();
  }

  async fn request(&mut self, method: Method) -> NostrConnectRequest {
    let frame = read_json(&mut self.socket).await;
    assert_eq!(frame[0], "EVENT");
    let event: Event = serde_json::from_value(frame[1].clone()).unwrap();
    assert!(verify_event(&event));
    assert_eq!(event.kind, NOSTR_CONNECT_KIND);
    assert_eq!(event.pubkey, self.client);
    assert!(event.has_tag_value("p", &self.transport.public_key()));
    self.send(json!(["OK", event.id, true, ""])).await;
    let payload = self
      .transport
      .nip44_decrypt(&self.client, &event.content)
      .await
      .unwrap();
    let request: NostrConnectRequest = serde_json::from_str(&payload).unwrap();
    assert_eq!(request.method, method);
    request
  }

  async fn reply(&mut self, body: Value) {
    let content = self
      .transport
      .nip44_encrypt(&self.client, &body.to_string())
      .await
      .unwrap();
    let event = self
      .transport
      .sign_event(EventTemplate {
        kind: NOSTR_CONNECT_KIND,
        created_at: unix_now(),
        tags: vec![vec!["p".into(), self.client.clone()]],
        content,
      })
      .await
      .unwrap();
    self.send(json!(["EVENT", self.subscription, event])).await;
  }

  async fn challenge(&mut self) -> (String, EventTemplate) {
    let request = self.request(Method::SignEvent).await;
    let event: EventTemplate = serde_json::from_str(&request.params[0]).unwrap();
    assert_eq!(event.kind, 27_235);
    assert!(event.content.is_empty());
    assert_eq!(event.tags.len(), 3);
    assert_eq!(event.tags[0], ["u", "https://outbox.invalid/api/login"]);
    assert_eq!(event.tags[1], ["method", "POST"]);
    assert_eq!(event.tags[2][0], "challenge");
    assert_eq!(event.tags[2][1].len(), 64);
    (request.id, event)
  }

  async fn disconnected(&mut self) {
    while let Some(Ok(Message::Text(text))) = self.socket.next().await {
      let frame: Value = serde_json::from_str(text.as_str()).unwrap();
      assert_eq!(frame[0], "CLOSE");
    }
  }
}

async fn read_json(socket: &mut WebSocketStream<TcpStream>) -> Value {
  let data = socket.next().await.unwrap().unwrap().into_data();
  serde_json::from_slice(&data).unwrap()
}

#[tokio::test]
async fn qr_and_bunker_accept_only_a_fresh_proof_from_the_account() {
  timeout(Duration::from_secs(8), async {
    let mut previous = None;
    for qr in [true, false] {
      let (mut phone, login) = Phone::pair(qr).await;
      let (id, proof) = phone.challenge().await;
      assert_ne!(previous.as_ref(), Some(&proof.tags[2][1]));
      previous = Some(proof.tags[2][1].clone());
      let signed = phone.account.sign_event(proof).await.unwrap();
      phone
        .reply(json!({"id":id,"result":serde_json::to_string(&signed).unwrap()}))
        .await;
      let expected = npub_encode(&phone.account.public_key()).unwrap();
      assert_eq!(login.await.unwrap(), Ok(expected));
      phone.disconnected().await;
    }
  })
  .await
  .unwrap();
}

#[tokio::test]
async fn rejected_replayed_and_mismatched_proofs_cannot_open_an_account() {
  timeout(Duration::from_secs(8), async {
    for case in ["reject", "replay", "wrong key"] {
      let (mut phone, login) = Phone::pair(true).await;
      let (id, mut proof) = phone.challenge().await;
      let expected = if case == "reject" {
        phone.reply(json!({"id":id,"error":"Denied"})).await;
        SignerError::Rejected
      } else {
        let signer = if case == "replay" {
          proof.tags[2][1] = "0".repeat(64);
          &phone.account
        } else {
          &phone.transport
        };
        let other = signer.sign_event(proof).await.unwrap();
        phone
          .reply(json!({"id":id,"result":serde_json::to_string(&other).unwrap()}))
          .await;
        SignerError::Mismatch
      };
      assert_eq!(login.await.unwrap(), Err(expected));
      phone.disconnected().await;
    }
  })
  .await
  .unwrap();
}

#[tokio::test]
async fn back_and_expiry_close_the_socket_during_signer_approval() {
  timeout(Duration::from_secs(69), async {
    for cancel in [true, false] {
      let (mut phone, login) = Phone::pair(false).await;
      let _ = phone.challenge().await;
      if cancel {
        login.abort();
        assert!(login.await.unwrap_err().is_cancelled());
      } else {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(61)).await;
        tokio::time::resume();
        assert_eq!(login.await.unwrap(), Err(SignerError::Timeout));
      }
      phone.disconnected().await;
    }
  })
  .await
  .unwrap();
}

#[test]
fn pairing_requires_a_runtime_in_both_flows() {
  let factory = DiscoveryFactory::new(None);
  let key = PrivateKeySigner::new().public_key();
  let bunker = format!("bunker://{key}?relay=wss://relay.nsec.app");
  let (pool, _driver) = RelayPool::new(factory.clone(), PoolConfig::default()).unwrap();
  for link in [None, Some(bunker.as_str())] {
    let signer =
      NostrConnectSigner::new(Arc::new(pool.clone()), options(&factory, link).unwrap()).unwrap();
    let (tx, _rx) = oneshot::channel();
    assert_eq!(
      authorize(&signer, &pool, tx).now_or_never(),
      Some(Err(SignerError::Unavailable))
    );
  }
}

#[tokio::test]
async fn bad_configuration_and_an_unavailable_inbox_fail_before_publishing() {
  let factory = DiscoveryFactory::new(None);
  let (tx, _rx) = oneshot::channel();
  assert_eq!(
    run(factory.clone(), Default::default(), tx).await,
    Err(SignerError::InvalidData)
  );
  let mut options = options(&factory, None).unwrap();
  options.remote = Some(PrivateKeySigner::new().public_key());
  options.relays = vec!["ws://127.0.0.1".into()];
  let (tx, _rx) = oneshot::channel();
  let result = timeout(Duration::from_secs(3), run(factory, options, tx))
    .await
    .unwrap();
  assert_eq!(result, Err(SignerError::Unavailable));
}

#[tokio::test]
async fn unresponsive_relays_time_out_promptly() {
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let relay = format!("ws://{}", listener.local_addr().unwrap());
  let factory = DiscoveryFactory::new(Some(&relay));
  let mut options = options(&factory, None).unwrap();
  options.remote = Some(PrivateKeySigner::new().public_key());
  options.relays = vec![relay];
  let (tx, _rx) = oneshot::channel();
  let login = tokio::spawn(run(factory, options, tx));
  let _connection = timeout(Duration::from_secs(3), listener.accept())
    .await
    .unwrap()
    .unwrap();
  tokio::time::pause();
  tokio::time::advance(Duration::from_secs(16)).await;
  let error = login.await.unwrap().unwrap_err();
  assert_eq!(error, SignerError::Timeout);
  assert!(message(error).contains("timed out"));
}

#[tokio::test]
async fn denied_connect_and_identity_requests_never_ask_for_a_signature() {
  timeout(Duration::from_secs(8), async {
    for (qr, method) in [(false, Method::Connect), (true, Method::GetPublicKey)] {
      let (mut phone, login) = Phone::open(qr).await;
      let query = phone.request(method).await;
      phone
        .reply(json!({"id":query.id, "error":"Untrusted remote payload"}))
        .await;
      let error = login.await.unwrap().unwrap_err();
      assert_eq!(error, SignerError::Rejected);
      assert_eq!(message(error), "Your signer declined the request.");
      phone.disconnected().await;
    }
  })
  .await
  .unwrap();
}
