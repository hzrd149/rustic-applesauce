use futures_util::{SinkExt, StreamExt};
use nostr::{EventBuilder, Keys, Kind, Tag};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::process::Command;
use tokio::time::timeout;
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};

const LIMIT: Duration = Duration::from_secs(15);

async fn demo(args: &[&str]) -> (String, String) {
  let output = timeout(
    LIMIT,
    Command::new(env!("CARGO_BIN_EXE_rustic-applesauce"))
      .env("TOKIO_WORKER_THREADS", "2")
      .args(args)
      .kill_on_drop(true)
      .output(),
  )
  .await
  .expect("demo failed to terminate")
  .unwrap();
  let stdout = String::from_utf8(output.stdout).unwrap();
  let stderr = String::from_utf8(output.stderr).unwrap();
  assert!(output.status.success(), "{args:?}\n{stdout}\n{stderr}");
  (stdout, stderr)
}

struct Relay(TcpListener);

impl Relay {
  async fn bind() -> Self {
    Self(TcpListener::bind("127.0.0.1:0").await.unwrap())
  }

  fn url(&self) -> String {
    format!("ws://{}", self.0.local_addr().unwrap())
  }

  async fn request(&self, kind: u16, limit: u16) -> (WebSocketStream<TcpStream>, String) {
    let (tcp, _) = timeout(LIMIT, self.0.accept()).await.unwrap().unwrap();
    let mut socket = accept_async(tcp).await.unwrap();
    let req = socket.next().await.unwrap().unwrap();
    let req: Value = serde_json::from_str(req.to_text().unwrap()).unwrap();
    let id = req[1].as_str().unwrap().to_owned();
    assert_eq!(req, json!(["REQ", id, {"kinds": [kind], "limit": limit}]));
    (socket, id)
  }

  async fn discover(&self, urls: &[String]) {
    let (mut socket, id) = self.request(30166, 500).await;
    let keys = Keys::generate();
    for url in urls {
      let event = EventBuilder::new(Kind::from(30166), "")
        .tag(Tag::identifier(url))
        .sign_with_keys(&keys)
        .unwrap();
      send(&mut socket, json!(["EVENT", id, event])).await;
    }
    send(&mut socket, json!(["EOSE", id])).await;
    finish(socket).await;
  }

  async fn serve_note(&self, event: &nostr::Event, eose: bool) {
    let (mut socket, id) = self.request(1, 10).await;
    send(&mut socket, json!(["EVENT", id, event])).await;
    let terminal = if eose {
      json!(["EOSE", id])
    } else {
      json!([
        "CLOSED",
        id,
        "blocked\r\u{1b}[2J ws://relay.org/?key=group-secret"
      ])
    };
    send(&mut socket, terminal).await;
    finish(socket).await;
  }
}

async fn send(socket: &mut WebSocketStream<TcpStream>, value: Value) {
  socket.send(Message::text(value.to_string())).await.unwrap();
}

async fn finish(mut socket: WebSocketStream<TcpStream>) {
  // Keep the mock relay alive through WebSocket teardown. Server-initiated
  // CLOSED has no corresponding NIP-01 CLOSE from the client.
  timeout(LIMIT, async {
    while let Some(Ok(frame)) = socket.next().await {
      if frame.is_close() {
        let _ = socket.flush().await;
        break;
      }
    }
  })
  .await
  .unwrap();
}

async fn expect_close(socket: &mut WebSocketStream<TcpStream>, id: &str) {
  let next = timeout(LIMIT, socket.next())
    .await
    .unwrap()
    .unwrap()
    .unwrap();
  let frame: Value = serde_json::from_str(next.to_text().unwrap()).unwrap();
  assert_eq!(frame, json!(["CLOSE", id]));
}

fn note() -> nostr::Event {
  EventBuilder::text_note("first line\nnext line")
    .sign_with_keys(&Keys::generate())
    .unwrap()
}

#[tokio::test]
async fn usage_and_invalid_endpoints_are_reported_without_connecting() {
  let (usage, _) = demo(&[]).await;
  assert!(usage.contains("relay-websocket [url] [--seconds=N]"));
  assert!(usage.contains("relay-group [monitor] [--count=N]"));
  let (_, err) = demo(&["relay-websocket", "invalid", "--seconds=invalid"]).await;
  assert!(err.contains("WebSocket setup failed"), "{err}");
  let (out, err) = demo(&["relay-group", "--count=invalid", "invalid"]).await;
  assert!(out.contains("across 5 random"));
  assert!(err.contains("monitor lookup failed"), "{err}");
  assert!(out.contains("no usable relays"));
  assert!(out.contains("[driver] stopped cleanly"));
}

#[tokio::test]
async fn secure_relay_connects_with_a_tls_client_hello() {
  let relay = Relay::bind().await;
  let url = format!("wss://{}", relay.0.local_addr().unwrap());
  let args = ["relay-websocket", &url, "--seconds=1"];
  let ((out, err), ()) = tokio::join!(demo(&args), async {
    let (mut tcp, _) = timeout(LIMIT, relay.0.accept()).await.unwrap().unwrap();
    // A TLS handshake record starts with 0x16 and a ClientHello with 0x01.
    let mut prefix = [0; 6];
    tcp.read_exact(&mut prefix).await.unwrap();
    assert_eq!((prefix[0], prefix[5]), (0x16, 0x01));
  });
  assert!(err.is_empty(), "{err}");
  assert!(out.contains("[driver] stopped cleanly"), "{out}");
}

#[tokio::test]
async fn live_subscription_retries_with_a_fresh_id_and_stays_live_after_eose() {
  let relay = Relay::bind().await;
  let url = format!("{}/private-path?auth=live-secret", relay.url());
  let server = async {
    let (mut first, id) = relay.request(1, 3).await;
    send(&mut first, json!(["EVENT", id, note()])).await;
    first.close(None).await.unwrap();
    let (mut second, next_id) = relay.request(1, 3).await;
    assert_ne!(id, next_id);
    send(&mut second, json!(["EOSE", next_id])).await;
    send(&mut second, json!(["EVENT", next_id, note()])).await;
    send(&mut second, json!(["CLOSED", next_id, "done\n\u{1b}[2J"])).await;
    finish(second).await;
  };
  let args = ["relay-websocket", &url];
  let ((out, err), ()) = tokio::join!(demo(&args), server);
  assert!(err.is_empty(), "{err}");
  assert!(out.contains("session 1 ended"), "{out}");
  assert!(out.contains("EOSE — stored events done"), "{out}");
  assert_eq!(out.matches("first line next line").count(), 2, "{out}");
  assert!(out.contains(r"CLOSED: done\n\u{1b}[2J"), "{out}");
  assert!(!out.contains('\u{1b}'), "{out}");
  assert!(
    !out.contains("live-secret") && !out.contains("private-path"),
    "{out}"
  );
  assert!(out.contains("subscription ended on its own"), "{out}");
  assert!(out.contains("2 events across 2 session(s)"), "{out}");
  assert!(out.contains("[driver] stopped cleanly"), "{out}");
}

#[tokio::test]
async fn discovery_checks_kind_and_signature_then_closes_the_monitor_request() {
  let monitor = Relay::bind().await;
  let target = Relay::bind().await;
  let blocked = Relay::bind().await;
  let monitor_url = format!("{}/monitor-secret?token=monitor-token", monitor.url());
  let url = format!("{}/target-secret?auth=target-token", target.url());
  let args = ["relay-group", &monitor_url];
  let ((out, err), ()) = tokio::join!(demo(&args), async {
    let (mut socket, id) = monitor.request(30166, 500).await;
    let keys = Keys::generate();
    let signed = |kind, endpoint: String| {
      EventBuilder::new(Kind::from(kind), "")
        .tag(Tag::identifier(endpoint))
        .sign_with_keys(&keys)
        .unwrap()
    };
    let mut forged = json!(signed(30166, blocked.url()));
    forged["sig"] = Value::String("00".repeat(64));
    for event in [
      forged,
      json!(signed(1, blocked.url())),
      json!(signed(30166, url)),
    ] {
      send(&mut socket, json!(["EVENT", id, event])).await;
    }
    send(&mut socket, json!(["EOSE", id])).await;
    // The target waits until the monitor has observed protocol cancellation.
    // This distinguishes CLOSE from the WebSocket shutdown at program exit.
    expect_close(&mut socket, &id).await;
    let note = note();
    tokio::select! {
      _ = blocked.0.accept() => panic!("a forged or wrong-kind advertisement was followed"),
      () = target.serve_note(&note, true) => (),
    }
    finish(socket).await;
  });
  assert!(err.is_empty(), "{err}");
  assert!(
    out.contains("3 discovery events yielded 1 usable relays"),
    "{out}"
  );
  assert!(out.contains("1/1 relays settled"), "{out}");
  for secret in [
    "monitor-secret",
    "monitor-token",
    "target-secret",
    "target-token",
  ] {
    assert!(!out.contains(secret), "{out}");
  }
}

#[tokio::test]
async fn requested_duration_cancels_the_subscription_and_joins_the_driver() {
  let relay = Relay::bind().await;
  let (out, err) = demo(&["relay-websocket", "--seconds=0", &relay.url()]).await;
  assert!(err.is_empty(), "{err}");
  assert!(out.contains("ran for the requested 0 seconds"), "{out}");
  assert!(out.contains("[driver] stopped cleanly"), "{out}");
}

#[tokio::test]
async fn discovery_normalizes_urls_and_group_credits_only_the_first_copy() {
  let monitor = Relay::bind().await;
  let a = Relay::bind().await;
  let b = Relay::bind().await;
  let urls = [
    a.url(),
    format!("{}/", a.url()),
    "https://invalid".to_owned(),
    b.url(),
  ];
  let note = note();
  let url = monitor.url();
  let args = ["relay-group", &url, "--count=2"];
  let ((out, err), (), (), ()) = tokio::join!(
    demo(&args),
    monitor.discover(&urls),
    a.serve_note(&note, true),
    b.serve_note(&note, true),
  );
  assert!(err.is_empty(), "{err}");
  assert!(
    out.contains("4 discovery events yielded 2 usable relays"),
    "{out}"
  );
  assert!(
    out.contains("1 deduplicated events, 2/2 relays settled"),
    "{out}"
  );
  assert!(out.contains("every relay settled"), "{out}");
  assert!(out.contains("1 first-seen, eose"), "{out}");
  assert!(out.contains("0 first-seen, eose"), "{out}");
  assert!(out.contains("[driver] stopped cleanly"), "{out}");
}

#[tokio::test]
async fn group_keeps_partial_results_when_a_relay_closes_its_request() {
  let monitor = Relay::bind().await;
  let a = Relay::bind().await;
  let b = Relay::bind().await;
  let note = note();
  let url = monitor.url();
  let args = ["relay-group", &url];
  let urls = [a.url(), b.url()];
  let ((out, _), (), (), ()) = tokio::join!(
    demo(&args),
    monitor.discover(&urls),
    a.serve_note(&note, true),
    b.serve_note(&note, false),
  );
  assert!(
    out.contains(r"CLOSED: blocked\r\u{1b}[2J <redacted URL>"),
    "{out}"
  );
  assert!(!out.contains("group-secret"), "{out}");
  assert!(out.contains("some relays still missing EOSE"), "{out}");
  assert!(
    out.contains("1 deduplicated events, 1/2 relays settled"),
    "{out}"
  );
  assert!(out.contains("first-seen, unsettled"), "{out}");
}

#[tokio::test]
async fn group_reports_when_no_relay_reaches_eose() {
  let monitor = Relay::bind().await;
  let relay = Relay::bind().await;
  let note = note();
  let url = monitor.url();
  let args = ["relay-group", &url];
  let urls = [relay.url()];
  let ((out, _), (), ()) = tokio::join!(
    demo(&args),
    monitor.discover(&urls),
    relay.serve_note(&note, false),
  );
  assert!(out.contains("no relay reached EOSE"), "{out}");
  assert!(!out.contains("timeout ended the request"), "{out}");
  assert!(
    out.contains("1 deduplicated events, 0/1 relays settled"),
    "{out}"
  );
}

#[tokio::test]
async fn discovery_distinguishes_closed_from_a_transport_failure() {
  let monitor = Relay::bind().await;
  let url = monitor.url();
  let args = ["relay-group", &url];
  let ((out, _), ()) = tokio::join!(demo(&args), async {
    let (mut socket, id) = monitor.request(30166, 500).await;
    send(
      &mut socket,
      json!([
        "CLOSED",
        id,
        "denied\r\n\u{1b}[H wss://relay.org/?token=peer-secret"
      ]),
    )
    .await;
    finish(socket).await;
  });
  assert!(
    out.contains(r"[discovery] CLOSED: denied\r\n\u{1b}[H <redacted URL>"),
    "{out}"
  );
  assert!(!out.contains("peer-secret"), "{out}");
  assert!(out.contains("no usable relays"), "{out}");

  let ((out, _), ()) = tokio::join!(demo(&args), async {
    drop(monitor.request(30166, 500).await);
  });
  assert!(out.contains("[discovery] error:"), "{out}");
  assert!(out.contains("no usable relays"), "{out}");
  assert!(out.contains("[driver] stopped cleanly"), "{out}");
}

#[tokio::test]
async fn too_many_discovered_relays_fail_before_opening_a_group() {
  let monitor = Relay::bind().await;
  let url = monitor.url();
  let count = rustic_applesauce::relay::GroupConfig::default()
    .membership_capacity()
    .get()
    + 1;
  let urls: Vec<_> = (0..count).map(|i| format!("{url}/{i}")).collect();
  let count = format!("--count={count}");
  let args = ["relay-group", &url, &count];
  let ((out, err), ()) = tokio::join!(demo(&args), monitor.discover(&urls));
  assert!(err.contains("group setup failed"), "{err}");
  assert!(out.contains("[driver] stopped cleanly"), "{out}");
}
