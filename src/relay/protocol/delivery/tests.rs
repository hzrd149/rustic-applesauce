use super::*;
use crate::{
  relay::{Nip01Codec, TypedRelaySocket},
  streams::{Multiplex, MultiplexParent, Sender},
  transport::{ConnectionConfig, ConnectionEvent, managed_socket},
};
use futures_util::{FutureExt, SinkExt};
use tokio::{net::TcpListener, time::timeout};
use tokio_tungstenite::{accept_async, tungstenite::Message};

fn eose(id: &str) -> SocketFrame {
  SocketFrame::Text(serde_json::json!(["EOSE", id]).to_string())
}

#[tokio::test(start_paused = true)]
async fn abandoned_requests_time_out_and_live_inboxes_report_only_their_own_loss() {
  let config = ConnectionConfig {
    event_capacity: 1,
    ..Default::default()
  };
  let (socket, _driver) = managed_socket("ws://127.0.0.1/", config).unwrap();
  let mut finite = open(&socket, &["finite".into()], ReqMode::Request);
  let mut live = open(&socket, &["live".into()], ReqMode::Subscribe);
  let feed =
    |frame: &SocketFrame| socket.observe_routed::<Routes, _>(|routes, _| routes.route(frame));
  let frame = eose("finite");
  assert!(feed(&frame).is_none());
  let pending = feed(&frame).unwrap();
  timeout(STALL_LIMIT + Duration::from_secs(1), pending)
    .await
    .unwrap();
  assert!(feed(&frame).is_none());
  assert!(live.next().now_or_never().is_none());
  assert!(matches!(finite.next().await, Some(RelayEvent::Message(_))));
  let lag = delivery_error(StreamError::Lagged { missed: 1 });
  assert_eq!(finite.next().await, Some(lag.clone()));
  assert!(finite.next().await.is_none());
  for _ in 0..2 {
    assert!(feed(&eose("live")).is_none());
  }
  assert_eq!(live.next().await, Some(lag));
  assert!(matches!(live.next().await, Some(RelayEvent::Message(_))));
}

#[tokio::test]
async fn repeated_ids_and_split_filters_share_only_their_own_replies() {
  let mut routes = Routes::default();
  let (owner, mut first) = routes.register(&["a".into(), "b".into()], ReqMode::Request, 2);
  let (_b, mut second) = routes.register(&["b".into()], ReqMode::Subscribe, 2);
  assert!(routes.route(&eose("a")).is_none());
  for raw in [
    "bad",
    "[]",
    r#"["EVENT",42,{}]"#,
    r#"["NOTICE","notice"]"#,
    r#"["EOSE","z"]"#,
  ] {
    assert!(routes.route(&SocketFrame::Text(raw.into())).is_none());
  }
  let broken = SocketFrame::Text(r#"["EVENT","b",{}]"#.into());
  routes.route(&broken).unwrap().await;
  let mut pending = routes.route(&eose("b")).unwrap();
  assert!(pending.as_mut().now_or_never().is_none());
  assert_eq!(second.next().await, Some(decode_frame(&broken)));
  assert_eq!(second.next().await, Some(decode_frame(&eose("b"))));
  assert_eq!(first.next().await, Some(decode_frame(&eose("a"))));
  pending.await;
  assert_eq!(first.next().await, Some(decode_frame(&broken)));
  assert_eq!(first.next().await, Some(decode_frame(&eose("b"))));
  for raw in [r#"["OK","a",true,"saved"]"#, r#"["COUNT","a",{"count":3}]"#] {
    let frame = SocketFrame::Text(raw.into());
    assert!(routes.route(&frame).is_none());
    assert_eq!(first.next().await, Some(decode_frame(&frame)));
  }
  drop((owner, first));
  assert!(routes.route(&eose("a")).is_none());
  assert!(routes.route(&eose("b")).is_none());
  assert_eq!(second.next().await, Some(decode_frame(&eose("b"))));
}

#[tokio::test]
async fn passive_observers_see_cancellation_without_opening_a_connection() {
  use crate::relay::protocol::RawRelaySocket;
  let (socket, driver) = managed_socket("ws://127.0.0.1/", ConnectionConfig::default()).unwrap();
  let mut raw = socket.observe_frames().unwrap();
  let mut passive = observe(&socket);
  assert!(raw.next().now_or_never().is_none());
  assert!(passive.next().now_or_never().is_none());
  assert!(matches!(
    socket.current_state(),
    crate::transport::ConnectionState::Dormant
  ));
  drop(driver);
  let cancelled = ManagedSocketEvent::Connection(ConnectionEvent::Cancelled);
  assert_eq!(raw.next().await, Some(cancelled.clone()));
  assert_eq!(passive.next().await, Some(RelayEvent::Parent(cancelled)));
}

// Exercise a real driver's write side, cancellation and terminal gate with
// a full queue. The held reader cannot keep another ID alive after shutdown.
#[tokio::test]
async fn dropping_a_full_inbox_resumes_reads_without_blocking_writes() {
  timeout(Duration::from_secs(4), cancellation())
    .await
    .unwrap();
}

async fn cancellation() {
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let url = format!("ws://{}/", listener.local_addr().unwrap());
  let config = ConnectionConfig {
    event_capacity: 1,
    ..Default::default()
  };
  let (socket, driver) = managed_socket(url, config).unwrap();
  let codec = Nip01Codec::new(socket.clone());
  let held = codec.request_router().unwrap()(&["held".into()], ReqMode::Request);
  let wrapper = Multiplex::new(codec);
  let mut live = wrapper.request_router().unwrap()(&["live".into()], ReqMode::Subscribe);
  let driver = tokio::spawn(driver);
  let mut peer = accept_async(listener.accept().await.unwrap().0)
    .await
    .unwrap();
  let mut observed = socket.observe();
  let marker = r#"["CLOSED","held","pause"]"#;
  for raw in [r#"["EOSE","held"]"#, marker, r#"["EOSE","live"]"#] {
    peer.feed(Message::text(raw)).await.unwrap();
  }
  peer.flush().await.unwrap();
  // Wait for the driver to encounter the full inbox before testing writes.
  while let Some(event) = observed.next().await {
    if matches!(event, Ok(ConnectionEvent::Frame { frame })
      if matches!(&*frame, SocketFrame::Text(raw) if raw == marker))
    {
      break;
    }
  }
  socket.send(SocketFrame::Text("ack".into())).await.unwrap();
  assert_eq!(peer.next().await.unwrap().unwrap(), Message::text("ack"));
  assert!(live.next().now_or_never().is_none());
  drop(held);
  assert!(
    matches!(live.next().await, Some(RelayEvent::Message(RelayMessage::Eose { id })) if id == "live")
  );
  socket.shutdown();
  driver.await.unwrap().unwrap();
  assert!(matches!(
    live.next().await,
    Some(RelayEvent::Parent(MultiplexParent::Inner(
      ManagedSocketEvent::Connection(ConnectionEvent::Cancelled)
    )))
  ));
  assert!(live.next().await.is_none());
}

#[tokio::test]
async fn a_slow_finite_request_and_an_independent_live_subscription_share_one_connection() {
  timeout(Duration::from_secs(20), concurrent())
    .await
    .unwrap();
}

async fn concurrent() {
  use crate::{
    Filter,
    relay::{
      ClientMessage, PoolConfig, RequestEvent, SubscriptionEvent, WebSocketPool,
      WebSocketRelayFactory, decode_client_message, support::test_socket::item,
    },
  };
  use serde_json::json;

  fn request_id(message: Message) -> String {
    let ClientMessage::Req { id, .. } = decode_client_message(message.to_text().unwrap()).unwrap()
    else {
      panic!("expected REQ");
    };
    id
  }

  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let url = format!("ws://{}/", listener.local_addr().unwrap());
  let (pool, driver) = WebSocketPool::new(WebSocketRelayFactory, PoolConfig::default()).unwrap();
  let driver = tokio::spawn(driver);
  let relay = pool
    .relay(&url)
    .unwrap()
    .with_operation_capacity(1)
    .unwrap();
  let mut live = relay
    .as_relay()
    .subscription(Filter::default())
    .activate()
    .boxed();
  let start = async {
    let mut peer = accept_async(listener.accept().await.unwrap().0)
      .await
      .unwrap();
    let id = request_id(peer.next().await.unwrap().unwrap());
    peer
      .send(Message::text(json!(["EOSE", id]).to_string()))
      .await
      .unwrap();
    (peer, id)
  };
  let ((mut peer, live_id), opened) = tokio::join!(start, live.next());
  assert_eq!(opened.unwrap().unwrap(), SubscriptionEvent::Eose);

  // The old outer broadcast queue also lost replies at capacity one.
  let mut request = relay.request(vec![Filter::default()]).activate().boxed();
  let burst = async {
    let id = request_id(peer.next().await.unwrap().unwrap());
    for number in 1..=1_000 {
      peer
        .feed(Message::text(
          json!(["EVENT", id, item(number)]).to_string(),
        ))
        .await
        .unwrap();
    }
    peer
      .feed(Message::text(json!(["EOSE", id]).to_string()))
      .await
      .unwrap();
    peer
      .send(Message::text(
        json!(["EVENT", live_id, item(1_001)]).to_string(),
      ))
      .await
      .unwrap();
  };
  let drain = async {
    for number in 1..=1_000 {
      let value = request.next().await.unwrap().unwrap();
      assert_eq!(value, RequestEvent::Event(item(number)));
      if number == 1 {
        tokio::time::sleep(Duration::from_millis(25)).await;
      }
    }
    assert_eq!(request.next().await.unwrap().unwrap(), RequestEvent::Eose);
    assert!(request.next().await.is_none());
  };
  let ((), (), next_live) = tokio::join!(burst, drain, live.next());
  assert_eq!(
    next_live.unwrap().unwrap(),
    SubscriptionEvent::Event(item(1_001))
  );
  drop(live);
  pool.shutdown();
  driver.await.unwrap().unwrap();
}
