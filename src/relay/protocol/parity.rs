use super::*;
use crate::streams::Sender;
use crate::transport::connection::ConnectionError;
use futures_util::{FutureExt, Stream};
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use tokio::sync::broadcast;
use tokio::time::{Instant, advance};
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::wrappers::errors::BroadcastStreamRecvError;

type TestRelay = Relay<Nip01Codec<TestWire>>;
type ClientError = RelayClientError<ManagedSocketEvent>;
const URL: &str = "wss://local.test/";
const SECOND: Duration = Duration::from_secs(1);

#[derive(Clone)]
struct TestWire {
  channel: broadcast::Sender<ManagedSocketEvent>,
  sent: Arc<Mutex<Vec<Value>>>,
  fail: Arc<Mutex<VecDeque<SendError>>>,
  closed: Arc<AtomicBool>,
  reconnects: Arc<AtomicUsize>,
  passive: bool,
  exhausted: bool,
  capabilities: RelayCapabilities,
}

impl TestWire {
  fn new() -> Self {
    Self {
      channel: broadcast::channel(512).0,
      sent: Arc::default(),
      fail: Arc::default(),
      closed: Arc::default(),
      reconnects: Arc::default(),
      passive: true,
      exhausted: false,
      capabilities: RelayCapabilities::WIRE,
    }
  }

  fn values(&self) -> Vec<Value> {
    self.sent.lock().clone()
  }

  fn last_id(&self) -> String {
    self.sent.lock().last().unwrap()[1]
      .as_str()
      .unwrap()
      .to_owned()
  }

  fn push(&self, event: ManagedSocketEvent) {
    self.channel.send(event).unwrap();
  }

  fn connection(&self, event: ConnectionEvent) {
    self.push(ManagedSocketEvent::Connection(event));
  }

  fn disconnect(&self, cause: ConnectionError) {
    self.connection(ConnectionEvent::Disconnected {
      cause: Arc::new(cause),
      will_retry: false,
    });
  }

  fn frame(&self, frame: SocketFrame) {
    self.connection(ConnectionEvent::Frame {
      frame: Arc::new(frame),
    });
  }

  fn reply(&self, message: Value) {
    self.frame(SocketFrame::Text(message.to_string()));
  }

  fn lag(&self, missed: u64) {
    self.push(ManagedSocketEvent::Delivery(StreamError::Lagged { missed }));
  }
}

impl Source for TestWire {
  type Event = ManagedSocketEvent;

  fn events(&self) -> BoxStream<Self::Event> {
    if self.exhausted {
      return Box::pin(futures_util::stream::empty());
    }
    Box::pin(
      BroadcastStream::new(self.channel.subscribe()).map(|result| {
        result.unwrap_or_else(|BroadcastStreamRecvError::Lagged(missed)| {
          ManagedSocketEvent::Delivery(StreamError::Lagged { missed })
        })
      }),
    )
  }
}

impl Sender for TestWire {
  type Outbound = SocketFrame;

  fn send(&self, value: SocketFrame) -> BoxFuture<'static, Result<(), SendError>> {
    Box::pin(std::future::ready(self.try_send(value)))
  }

  fn try_send(&self, value: SocketFrame) -> Result<(), SendError> {
    if let Some(error) = self.fail.lock().pop_front() {
      return Err(error);
    }
    let raw = match value {
      SocketFrame::Text(text) => text,
      SocketFrame::Binary(data) => String::from_utf8(data).unwrap(),
    };
    self.sent.lock().push(serde_json::from_str(&raw).unwrap());
    Ok(())
  }
}

impl Duplex for TestWire {
  fn shutdown(&self) {
    self.closed.store(true, Ordering::SeqCst);
  }
}

impl RawRelaySocket for TestWire {
  type ParentEvent = ManagedSocketEvent;

  fn split_event(event: Self::Event) -> Result<SocketFrame, Self::ParentEvent> {
    ManagedSocket::split_event(event)
  }

  fn relay_url(&self) -> &str {
    URL
  }

  fn observe_frames(&self) -> Option<BoxStream<Self::Event>> {
    self.passive.then(|| self.events())
  }

  fn advertised_capabilities(&self) -> RelayCapabilities {
    self.capabilities
  }

  fn reconnect(&self) {
    self.reconnects.fetch_add(1, Ordering::SeqCst);
    self.disconnect(ConnectionError::Read("reconnect".to_owned()));
  }
}

fn pair() -> (TestWire, TestRelay) {
  let wire = TestWire::new();
  (wire.clone(), Relay::new(Nip01Codec::new(wire)))
}

fn event(id: &str) -> Event {
  Event {
    id: id.into(),
    pubkey: "alice".into(),
    created_at: 4,
    kind: 1,
    tags: vec![
      vec!["t".to_owned(), "x".to_owned()],
      vec!["t".to_owned(), "y".to_owned()],
    ],
    content: "rust".to_owned(),
    sig: "signature".to_owned(),
  }
}

fn filter(input: Value) -> Filter {
  serde_json::from_value(input).unwrap()
}

fn pending<S: Stream + Unpin>(stream: &mut S) {
  assert!(stream.next().now_or_never().is_none());
}

async fn item<T, S: Stream<Item = Result<T, ClientError>> + Unpin>(stream: &mut S) -> T {
  tokio::time::timeout(SECOND, stream.next())
    .await
    .unwrap()
    .unwrap()
    .unwrap()
}

async fn failure<T: fmt::Debug, S: Stream<Item = Result<T, ClientError>> + Unpin>(
  stream: &mut S,
) -> ClientError {
  stream.next().await.unwrap().unwrap_err()
}

#[test]
fn wire_messages_round_trip_and_reject_invalid_verb_or_shape() {
  let e = event("one");
  for message in [
    json!(["REQ","s",{},{"kinds":[1]}]),
    json!(["COUNT", "c", {}]),
    json!(["CLOSE", "s"]),
    json!(["EVENT", e]),
    json!(["AUTH", e]),
    json!(["NEG-OPEN", "s", {}, "01"]),
    json!(["NEG-MSG", "s", "aabb"]),
    json!(["NEG-CLOSE", "s"]),
  ] {
    let encoded = decode_client_message(&message.to_string())
      .unwrap()
      .to_json()
      .unwrap();
    assert_eq!(serde_json::from_str::<Value>(&encoded).unwrap(), message);
  }
  for message in [
    json!(["EVENT", "s", e]),
    json!(["OK", "one", true, "saved"]),
    json!(["EOSE", "s"]),
    json!(["CLOSED", "s", "bye"]),
    json!(["NOTICE", "notice"]),
    json!(["AUTH", "challenge"]),
    json!(["COUNT","s",{"count":23}]),
    json!(["NEG-MSG", "s", "ab"]),
    json!(["NEG-ERR", "s", "bye"]),
  ] {
    let encoded = decode_relay_message(&message.to_string())
      .unwrap()
      .to_json()
      .unwrap();
    assert_eq!(serde_json::from_str::<Value>(&encoded).unwrap(), message);
  }
  for raw in [
    "?",
    "null",
    "[]",
    r#"["?"]"#,
    r#"["EVENT"]"#,
    r#"["EVENT",null]"#,
    r#"["REQ","",{}]"#,
    r#"["REQ",null,{}]"#,
    r#"["REQ","id",3]"#,
    r#"["AUTH",{}]"#,
  ] {
    let error = decode_client_message(raw).unwrap_err();
    assert_eq!(error.raw, raw);
    assert!(error.to_string().contains("failed to decode"));
  }
  for raw in [
    "?",
    "null",
    "[]",
    r#"["?"]"#,
    r#"["EVENT"]"#,
    r#"["EVENT","s",null]"#,
    r#"["OK","id",0,"no"]"#,
    r#"["OK","id",true]"#,
    r#"["NOTICE",false]"#,
    r#"["EOSE",""]"#,
  ] {
    assert_eq!(decode_relay_message(raw).unwrap_err().raw, raw);
  }
  let invalid = ClientMessage::Close { id: "x".repeat(65) };
  assert!(invalid.to_json().unwrap_err().to_string().contains("64"));
  assert_eq!(
    ClientMessage::Custom(vec![json!("X")]).to_json().unwrap(),
    r#"["X"]"#
  );
  let invalid = serde_json::from_str::<Value>("[").unwrap_err();
  assert!(Nip01EncodeError::from(invalid).to_string().contains("EOF"));
}

#[tokio::test]
async fn codec_accepts_binary_json_and_multiplex_retains_parent_context() {
  let (wire, relay) = pair();
  wire
    .try_send(SocketFrame::Binary(br#"["TEST"]"#.to_vec()))
    .unwrap();
  let multiplex = Multiplex::new(relay.socket().clone());
  assert_eq!(multiplex.relay_url(), URL);
  assert_eq!(multiplex.capabilities(), RelayCapabilities::WIRE);
  let mut input = multiplex.relay_events();
  let mut passive = multiplex.observe_relay().unwrap();
  wire.frame(SocketFrame::Binary(br#"["NOTICE","hi"]"#.to_vec()));
  wire.frame(SocketFrame::Binary(vec![0xff]));
  wire.connection(ConnectionEvent::Opened);
  wire.lag(7);
  wire.disconnect(ConnectionError::Read("broken".into()));
  for stream in [&mut input, &mut passive] {
    assert!(
      matches!(stream.next().await, Some(RelayEvent::Message(RelayMessage::Notice(notice))) if notice=="hi")
    );
    assert!(
      matches!(stream.next().await, Some(RelayEvent::DecodeError(error)) if error.raw=="�" && error.error=="binary relay frame is not UTF-8")
    );
    assert!(matches!(stream.next().await, Some(RelayEvent::Parent(parent)) if parent.opened()));
    assert!(
      matches!(stream.next().await, Some(RelayEvent::Parent(parent)) if parent.stream_error().is_some())
    );
    let failure = stream.next().await.unwrap();
    assert!(
      matches!(failure,RelayEvent::Parent(ref parent) if parent.reconnectable() && parent.disconnected() && parent.terminal() && !parent.cancelled() && !parent.operation_finished("id") && parent.connection_failure().is_some())
    );
  }
  let close = ClientMessage::Close { id: "".into() };
  assert!(multiplex.send_message(close.clone()).await.is_err());
  assert!(multiplex.try_send_message(close).is_err());
  multiplex
    .send_message(ClientMessage::Auth(event("e")))
    .await
    .unwrap();
  multiplex
    .send_req("s".into(), vec![Filter::default()], ReqMode::Request)
    .await
    .unwrap();
  multiplex.send_event(event("out")).await.unwrap();
  multiplex.close_req("s".into()).unwrap();
  multiplex
    .try_send_message(ClientMessage::NegClose { id: "n".into() })
    .unwrap();
  multiplex.reconnect();
  assert_eq!(wire.reconnects.load(Ordering::SeqCst), 1);
  multiplex.shutdown();
  assert!(wire.closed.load(Ordering::SeqCst));
}
mod auth;
mod client;
mod information;
mod liveness;
mod logging;
mod observable;
mod proxy;
mod request;

#[test]
fn relay_validates_every_correlated_extension_field() {
  for malformed in [
    json!(["CLOSE", ""]),
    json!(["NEG-OPEN", "", {}, "a"]),
    json!(["NEG-OPEN", "r", 0, "a"]),
    json!(["NEG-OPEN", "r", {}, null]),
    json!(["NEG-MSG", 0, ""]),
    json!(["NEG-MSG", "r", 1]),
    json!(["NEG-CLOSE", ""]),
  ] {
    let source = malformed.to_string();
    assert_eq!(decode_client_message(&source).unwrap_err().raw, source);
  }
  for malformed in [
    json!(["EVENT", "", event("a")]),
    json!(["OK", 4, true, "good"]),
    json!(["OK", "a", true, 4]),
    json!(["CLOSED", "s", false]),
    json!(["AUTH", 0]),
    json!(["COUNT", "", {}]),
    json!(["NEG-MSG", "", 0]),
    json!(["NEG-MSG", "s", 0]),
    json!(["NEG-ERR", 3, ""]),
    json!(["NEG-ERR", "s", null]),
  ] {
    let source = malformed.to_string();
    assert_eq!(decode_relay_message(&source).unwrap_err().raw, source);
  }
}

#[tokio::test]
async fn relay_diagnostics_and_message_sources_partition_parent_notice_and_invalid_frames() {
  let (wire, relay) = pair();
  let mut messages = relay.messages().events();
  let mut diagnostics = relay.diagnostics().events();
  wire.connection(ConnectionEvent::Opened);
  wire.reply(json!(["NOTICE", "notice"]));
  wire.frame(SocketFrame::Text("malformed".into()));
  wire.reply(json!(["EOSE", "s"]));
  wire.reply(json!(["NOTICE", "after"]));
  assert_eq!(
    messages.next().await,
    Some(RelayMessage::Eose { id: "s".into() })
  );
  assert_eq!(
    diagnostics.next().await,
    Some(RelayDiagnostic::Notice {
      message: "notice".into()
    })
  );
  assert_eq!(
    diagnostics.next().await,
    Some(RelayDiagnostic::Decode(
      decode_relay_message("malformed").unwrap_err()
    ))
  );
  assert_eq!(
    diagnostics.next().await,
    Some(RelayDiagnostic::Notice {
      message: "after".into()
    })
  );
  let mut request = relay.subscribe(vec![Filter::default()]).activate();
  let mut publish = relay.publish(event("out")).activate();
  pending(&mut request);
  pending(&mut publish);
  wire.connection(ConnectionEvent::Opened);
  wire.lag(5);
  assert_eq!(
    request.next().await,
    Some(Err(RelayOperationError::Lagged { missed: 5 }))
  );
  assert_eq!(
    publish.next().await,
    Some(Err(PublishError::Lagged { missed: 5 }))
  );
}

#[tokio::test]
async fn relay_handles_exhausted_and_active_only_socket_views() {
  let mut wire = TestWire::new();
  wire.exhausted = true;
  let relay = Relay::new(Nip01Codec::new(wire));
  let signer = crate::signers::PrivateKeySigner::from_bytes(&[1; 32]).unwrap();
  assert_eq!(
    relay
      .authenticate_with_signer(&signer, Default::default())
      .await,
    Err(ClientError::ReplyViewExhausted)
  );
  assert_eq!(
    failure(&mut relay.event(event("unconfirmed")).activate()).await,
    ClientError::ReplyViewExhausted
  );
  assert_eq!(
    failure(&mut relay.count(vec![Filter::default()]).activate()).await,
    ClientError::CountResponse(RelayCountResponseError::NoResponse)
  );
  let mut wire = TestWire::new();
  wire.passive = false;
  let relay = Relay::new(Nip01Codec::new(wire.clone()));
  let mut messages = relay.observed_events();
  wire.reply(json!(["AUTH", "token"]));
  assert_eq!(
    messages.next().await,
    Some(RelayEvent::Message(RelayMessage::Auth("token".into())))
  );
  assert_eq!(relay.challenge().as_deref(), Some("token"));
}

#[tokio::test]
async fn relay_closed_handle_refuses_auth_event_count_and_publish_without_mutating_identity() {
  let (wire, relay) = pair();
  assert!(relay.auth_satisfied(&AuthRequirement::Disabled));
  let mut first = relay.auth(event("login")).activate();
  pending(&mut first);
  wire.lag(2);
  assert_eq!(failure(&mut first).await, ClientError::Lagged { missed: 2 });
  let mut count = relay
    .count_with_options(
      vec![Filter::default()],
      RelayCountOptions {
        auth: RelayAuthOptions {
          auth_retries: 0,
          ..Default::default()
        },
        ..Default::default()
      },
    )
    .activate();
  pending(&mut count);
  wire.reply(json!(["CLOSED", wire.last_id(), "auth-required: denied"]));
  assert_eq!(
    failure(&mut count).await,
    ClientError::AuthRequired("auth-required: denied".into())
  );
  relay.close();
  assert_eq!(
    failure(&mut relay.auth(event("closed")).activate()).await,
    ClientError::Cancelled
  );
  assert_eq!(
    failure(&mut relay.event(event("closed")).activate()).await,
    ClientError::Cancelled
  );
  assert_eq!(
    failure(
      &mut relay
        .publish_with_options(event("closed"), Default::default())
        .activate()
    )
    .await,
    ClientError::Cancelled
  );
  assert_eq!(
    failure(&mut relay.count(vec![Filter::default()]).activate()).await,
    ClientError::Cancelled
  );
  assert_eq!(relay.authentication(), None);
  assert!(relay.authentications().is_empty());
  assert_eq!(wire.values().len(), 2);
}

#[test]
fn relay_auth_classification_keeps_ordinary_closures_and_unrelated_errors_distinct() {
  for error in [
    ClientError::AuthRequired("reason".into()),
    ClientError::AuthTimeout("reason".into()),
    ClientError::AuthHandler {
      reason: "reason".into(),
      cause: "failed".into(),
    },
  ] {
    assert!(error.is_terminal_auth());
    assert_eq!(error.reason(), Some("reason"));
  }
  assert!(!ClientError::Cancelled.is_terminal_auth());
  assert_eq!(ClientError::Cancelled.reason(), None);
  for reason in [
    "unsupported",
    "error",
    "blocked",
    "restricted",
    "rate-limited",
    "pow",
    "invalid",
    "duplicate",
    "mute",
  ] {
    let reason = format!("{reason}: rejected");
    assert_eq!(
      parse_closed_error(&reason),
      Some(ClientError::Closed(reason))
    );
  }
  assert_eq!(
    parse_closed_error::<ManagedSocketEvent>("unknown: end"),
    None
  );
}

#[tokio::test]
async fn relay_codec_respects_advertised_handshake_capabilities_and_invalid_wire_ids() {
  let mut wire = TestWire::new();
  wire.capabilities.publish_ack = false;
  wire.capabilities.eose = false;
  let relay = Relay::new(Nip01Codec::new(wire.clone()));
  assert_eq!(
    failure(&mut relay.event(event("unconfirmed")).activate()).await,
    ClientError::CapabilityMissing(RelayCapability::PublishAck)
  );
  assert_eq!(
    failure(&mut relay.raw_req(Filter::default(), None).activate()).await,
    ClientError::CapabilityMissing(RelayCapability::Eose)
  );
  assert_eq!(
    relay
      .socket()
      .send_req(String::new(), vec![Filter::default()], ReqMode::Request)
      .await,
    Err(ReqAdmissionError::InvalidInput(Nip01EncodeError(
      "subscription id must contain between 1 and 64 characters".into()
    )))
  );
  assert!(wire.values().is_empty());
}
