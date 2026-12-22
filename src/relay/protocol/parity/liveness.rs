use super::*;
use futures_util::SinkExt;
use tokio_tungstenite::{
  accept_async,
  tungstenite::{
    Message,
    protocol::{CloseFrame, frame::coding::CloseCode},
  },
};

#[tokio::test]
async fn relay_demand_only_sockets_record_each_wire_notice_once_across_overlapping_views() {
  let mut wire = TestWire::new();
  wire.passive = false;
  let relay = Relay::new(Multiplex::new(Nip01Codec::new(wire.clone())));
  let mut messages = relay.passive_messages();
  pending(&mut messages);
  assert_eq!(wire.channel.receiver_count(), 0);
  let mut first = relay.observed_events();
  let mut second = relay.observed_events();
  assert_eq!(wire.channel.receiver_count(), 3);
  for _ in 0..2 {
    wire.reply(json!(["NOTICE", "same"]));
    for view in [&mut first, &mut second] {
      assert!(
        matches!(view.next().await, Some(RelayEvent::Message(RelayMessage::Notice(value))) if value == "same")
      );
    }
    assert_eq!(
      messages.next().await,
      Some(Ok(RelayMessage::Notice("same".into())))
    );
    pending(&mut messages);
  }
  assert_eq!(relay.notices(), ["same", "same"]);
  drop(first);
  assert_eq!(wire.channel.receiver_count(), 2);
  wire.reply(json!(["AUTH", "token"]));
  assert!(second.next().await.is_some());
  assert_eq!(relay.challenge().as_deref(), Some("token"));
  drop(second);
  assert_eq!(wire.channel.receiver_count(), 0);
}

#[tokio::test(start_paused = true)]
async fn relay_passive_status_buffers_notices_once_and_clears_state_on_disconnection() {
  let (wire, relay) = pair();
  let configured = RelayOptions {
    notice_limit: 2,
    ..Default::default()
  };
  let relay = relay
    .with_runtime_options(configured.clone())
    .with_url("wss://changed.test")
    .with_url("wss://changed.test");
  assert_eq!(relay.options(), &configured);
  assert_eq!(relay.url(), "wss://changed.test");
  let mut status = relay.status();
  let mut messages = relay.passive_messages();
  let mut lifecycle = relay.connection_events();
  assert_eq!(status.next().await.unwrap(), relay.current_status());
  assert_eq!(wire.channel.receiver_count(), 1);
  assert!(!relay.connected());
  assert!(relay.ready());
  assert_eq!(relay.last_message_at(), 0);
  pending(&mut status);
  pending(&mut messages);
  wire.connection(ConnectionEvent::Opened);
  assert!(status.next().await.unwrap().connected);
  assert_eq!(lifecycle.next().await, Some(Ok(RelayConnectionEvent::Open)));
  for notice in ["one", "two", "three"] {
    wire.reply(json!(["NOTICE", notice]));
    assert_eq!(
      messages.next().await,
      Some(Ok(RelayMessage::Notice(notice.to_owned())))
    );
  }
  assert_eq!(relay.notices(), ["two", "three"]);
  assert!(relay.last_message_at() > 0);
  wire.reply(json!(["AUTH", "token"]));
  assert_eq!(
    status.next().await.unwrap().challenge.as_deref(),
    Some("token")
  );
  wire.disconnect(ConnectionError::RemoteClose {
    code: 4001,
    reason: "retry".to_owned(),
  });
  let failed = status.next().await.unwrap();
  assert!(!failed.connected);
  assert!(!failed.ready);
  assert_eq!(failed.attempts, 1);
  assert_eq!(relay.challenge(), None);
  assert!(relay.notices().is_empty());
  let error = relay.error().unwrap();
  assert_eq!(error.url, relay.url());
  assert!(error.to_string().contains("retry"));
  let closed = RelayConnectionClosedError {
    url: relay.url().into(),
    code: 4001,
    reason: "retry".into(),
    was_clean: false,
  };
  assert!(closed.to_string().contains("4001: retry"));
  assert_eq!(
    lifecycle.next().await,
    Some(Ok(RelayConnectionEvent::Close(closed)))
  );
  assert!(!relay.ready());
  assert!(status.next().await.unwrap().ready);
  wire.connection(ConnectionEvent::Opened);
  assert_eq!(status.next().await.unwrap().attempts, 0);
  assert_eq!(relay.error(), None);
  relay.close();
  relay.close();
  wire.reply(json!(["NOTICE", "late"]));
  assert!(!relay.ready());
  assert!(!relay.connected());
  assert!(relay.notices().is_empty());
  relay.set_ready(true);
  assert!(!status.next().await.unwrap().ready);
  assert!(status.next().await.is_none());
  assert_eq!(lifecycle.next().await, Some(Ok(RelayConnectionEvent::Open)));
  assert_eq!(
    lifecycle.next().await,
    Some(Ok(RelayConnectionEvent::Closing))
  );
  let closed = RelayConnectionClosedError {
    url: relay.url().into(),
    code: 1000,
    reason: String::new(),
    was_clean: true,
  };
  assert_eq!(
    closed.to_string(),
    "Connection to wss://changed.test closed (1000)"
  );
  assert_eq!(
    lifecycle.next().await,
    Some(Ok(RelayConnectionEvent::Close(closed)))
  );
  assert!(lifecycle.next().await.is_none());
  assert!(wire.closed.load(Ordering::SeqCst));
}

#[tokio::test]
async fn relay_passive_delivery_reports_lag_and_can_disable_notice_retention() {
  let (wire, relay) = pair();
  let relay = relay.with_runtime_options(RelayOptions {
    notice_limit: 0,
    ..Default::default()
  });
  let mut messages = relay.passive_messages();
  let mut lifecycle = relay.connection_events();
  wire.reply(json!(["NOTICE", "delivered"]));
  assert_eq!(
    messages.next().await,
    Some(Ok(RelayMessage::Notice("delivered".into())))
  );
  assert!(relay.notices().is_empty());
  wire.lag(11);
  assert_eq!(
    messages.next().await,
    Some(Err(StreamError::Lagged { missed: 11 }))
  );
  assert_eq!(
    lifecycle.next().await,
    Some(Err(StreamError::Lagged { missed: 11 }))
  );
  for i in 0..257 {
    wire.reply(json!(["NOTICE", i.to_string()]));
    relay.notices();
    tokio::task::yield_now().await;
  }
  assert_eq!(
    messages.next().await,
    Some(Err(StreamError::Lagged { missed: 1 }))
  );
  let mut lagged = relay.observed_events();
  for _ in 0..514 {
    wire.connection(ConnectionEvent::Opened);
  }
  assert_eq!(
    lagged.next().await,
    Some(RelayEvent::Parent(ManagedSocketEvent::Delivery(
      StreamError::Lagged { missed: 2 }
    )))
  );
}

#[test]
fn relay_defaults_and_exponential_reconnect_timer_match_upstream_limits() {
  let options = RelayOptions::default();
  assert_eq!(options.notice_limit, 100);
  assert_eq!(options.count_timeout, SECOND * 10);
  assert_eq!(options.keep_alive, SECOND * 30);
  assert_eq!(options.event_timeout, SECOND * 10);
  assert_eq!(options.publish_timeout, SECOND * 30);
  assert!(!options.enable_ping);
  assert_eq!(options.ping_frequency, SECOND * 29);
  assert_eq!(options.ping_timeout, SECOND * 20);
  assert_eq!(options.information_cache_ms, 86_400_000);
  assert_eq!(options.subscription_reconnect, RetryPolicy::default());
  assert_eq!(options.request_reconnect, RetryPolicy::default());
  assert_eq!(options.publish_retry.retries, 3);
  assert_eq!(options.publish_retry.delay, RetryDelay::Linear(SECOND));
  let timer = TestRelay::create_reconnect_timer();
  assert_eq!(options.reconnect_timer, timer);
  assert_eq!(timer.delay(0), SECOND);
  assert_eq!(timer.delay(1), Duration::from_millis(1500));
  assert_eq!(timer.delay(u32::MAX), SECOND * 300);
}

fn pinging() -> (TestWire, TestRelay) {
  let (wire, relay) = pair();
  (
    wire,
    relay.with_runtime_options(RelayOptions {
      enable_ping: true,
      ping_timeout: SECOND,
      ping_frequency: SECOND * 3,
      ..Default::default()
    }),
  )
}

#[tokio::test(start_paused = true)]
async fn relay_ping_has_one_owner_skips_recent_traffic_and_closes_on_eose_or_drop() {
  let (wire, relay) = pinging();
  let mut first = relay.raw_req(Filter::default(), None).activate();
  let mut second = relay.raw_req(Filter::default(), None).activate();
  item(&mut first).await;
  pending(&mut first);
  item(&mut second).await;
  pending(&mut second);
  advance(SECOND * 3).await;
  pending(&mut first);
  wire.connection(ConnectionEvent::Opened);
  advance(SECOND * 2).await;
  wire.reply(json!(["NOTICE", "traffic"]));
  pending(&mut first);
  advance(SECOND).await;
  pending(&mut first);
  assert_eq!(wire.values().len(), 2);
  advance(SECOND * 3).await;
  pending(&mut first);
  pending(&mut second);
  let id = wire.last_id();
  assert!(id.starts_with("ping:"));
  assert_eq!(wire.values().len(), 3);
  assert_eq!(
    wire.values()[2],
    json!(["REQ",id,{"ids":["a".repeat(64)],"limit":0}])
  );
  wire.reply(json!(["EOSE", "wrong"]));
  pending(&mut first);
  assert_eq!(wire.values().len(), 3);
  wire.reply(json!(["EOSE", id]));
  pending(&mut first);
  assert_eq!(wire.values().last().unwrap(), &json!(["CLOSE", id]));
  wire.fail.lock().push_back(SendError::NotOpen);
  advance(SECOND * 3).await;
  pending(&mut first);
  assert_eq!(wire.values().len(), 4);
  advance(SECOND * 3).await;
  pending(&mut first);
  let next = wire.last_id();
  assert_ne!(id, next);
  drop(first);
  assert!(wire.values().contains(&json!(["CLOSE", next])));
  pending(&mut second);
  advance(SECOND * 3).await;
  pending(&mut second);
  let next = wire.last_id();
  wire.reply(json!(["CLOSED", next, "done"]));
  pending(&mut second);
  assert_eq!(wire.values().last().unwrap(), &json!(["CLOSE", next]));
}

#[tokio::test(start_paused = true)]
async fn relay_ping_timeout_applies_reconnect_close_and_ignore_policy() {
  for action in [
    UnresponsiveAction::Ignore,
    UnresponsiveAction::Close,
    UnresponsiveAction::Reconnect,
  ] {
    let (wire, relay) = pinging();
    if action != UnresponsiveAction::Reconnect {
      relay.set_on_unresponsive(Some(Arc::new(move |info| {
        assert_eq!(info.url, URL);
        assert!(info.now >= info.last_message_at);
        assert_eq!(info.attempts, 0);
        action
      })));
    }
    let mut source = relay.observed_events();
    wire.connection(ConnectionEvent::Opened);
    assert_eq!(
      source.next().await,
      Some(RelayEvent::Parent(ManagedSocketEvent::Connection(
        ConnectionEvent::Opened
      )))
    );
    pending(&mut source);
    advance(SECOND * 3).await;
    pending(&mut source);
    assert!(wire.last_id().starts_with("ping:"));
    advance(SECOND).await;
    match action {
      UnresponsiveAction::Ignore => {
        pending(&mut source);
        assert!(relay.connected());
        assert_eq!(relay.error(), None);
      }
      UnresponsiveAction::Close => {
        assert!(source.next().await.is_none());
        assert!(wire.closed.load(Ordering::SeqCst));
        assert!(relay.error().unwrap().to_string().contains("ping timeout"));
      }
      UnresponsiveAction::Reconnect => {
        assert!(
          matches!(source.next().await,Some(RelayEvent::Parent(parent)) if parent.reconnectable())
        );
        assert_eq!(wire.reconnects.load(Ordering::SeqCst), 1);
      }
    }
  }
}

#[tokio::test]
async fn relay_native_websocket_sees_immediate_replies_and_resets_after_clean_close() {
  let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let url = format!("ws://{}/", listener.local_addr().unwrap());
  let (relay, driver) = Relay::websocket(
    url.clone(),
    RelayOptions {
      enable_ping: true,
      ..Default::default()
    },
  )
  .unwrap();
  assert_eq!(relay.url(), url);
  let driver = tokio::spawn(driver);
  let mut status = relay.status();
  assert!(!status.next().await.unwrap().connected);
  let server = tokio::spawn(async move {
    let (stream, _) = listener.accept().await.unwrap();
    let mut socket = accept_async(stream).await.unwrap();
    let frame = socket.next().await.unwrap().unwrap();
    let request: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
    assert_eq!(request[0], "REQ");
    let reply = json!(["EVENT", request[1], event("instant")]);
    socket
      .send(Message::Text(reply.to_string().into()))
      .await
      .unwrap();
    socket
      .close(Some(CloseFrame {
        code: CloseCode::Normal,
        reason: "done".into(),
      }))
      .await
      .unwrap();
  });
  let mut stream = relay.subscription(Filter::default()).activate();
  let result = tokio::time::timeout(SECOND * 5, stream.next())
    .await
    .unwrap()
    .unwrap()
    .unwrap();
  assert_eq!(result, SubscriptionEvent::Event(event("instant")));
  assert!(
    tokio::time::timeout(SECOND * 5, stream.next())
      .await
      .unwrap()
      .is_none()
  );
  server.await.unwrap();
  assert!(!relay.connected());
  assert!(relay.reqs().is_empty());
  relay.socket().reconnect();
  relay.close();
  driver.await.unwrap().unwrap();
  assert!(Relay::websocket("invalid".to_owned(), Default::default()).is_err());
}

#[tokio::test(start_paused = true)]
async fn relay_recovery_charges_each_failure_once_resets_on_open_and_stops_on_close() {
  let (wire, relay) = pair();
  let mut stream = relay
    .raw_req(Filter::default(), Some("active".into()))
    .activate();
  item(&mut stream).await;
  wire.connection(ConnectionEvent::Opened);
  wire.reply(json!(["NOTICE", "old"]));
  wire.reply(json!(["AUTH", "token"]));
  assert_eq!(relay.notices(), ["old"]);
  wire.connection(ConnectionEvent::Opened);
  assert!(relay.notices().is_empty());
  assert_eq!(relay.challenge(), None);
  assert!(relay.reqs().contains_key("active"));
  wire.reply(json!(["NOTICE", "new"]));
  assert_eq!(relay.notices(), ["new"]);
  drop(stream);
  for attempts in 1..=4 {
    wire.disconnect(ConnectionError::ConnectTimeout);
    wire.disconnect(ConnectionError::RemoteClose {
      code: 1006,
      reason: "same failure".into(),
    });
    let error = relay.error().unwrap();
    assert_eq!(error.cause, ConnectionError::ConnectTimeout);
    assert!(!relay.ready());
    assert_eq!(relay.current_status().attempts, attempts);
    let delay = relay.options().reconnect_timer.delay(attempts);
    advance(delay - Duration::from_millis(1)).await;
    assert!(!relay.ready());
    advance(Duration::from_millis(1)).await;
    assert!(relay.ready());
  }
  wire.connection(ConnectionEvent::Opened);
  assert_eq!(relay.current_status().attempts, 0);
  assert_eq!(relay.error(), None);
  wire.disconnect(ConnectionError::RemoteClose {
    code: 1000,
    reason: "normal".into(),
  });
  assert!(relay.ready());
  assert_eq!(relay.current_status().attempts, 0);
  wire.disconnect(ConnectionError::ConnectTimeout);
  assert_eq!(relay.current_status().attempts, 1);
  relay.close();
  advance(SECOND * 300).await;
  assert!(!relay.ready());
  assert_eq!(wire.values().len(), 2);

  let (wire, relay) = pair();
  let relay = relay.with_runtime_options(RelayOptions {
    reconnect_timer: RelayReconnectTimer::Fixed(Duration::MAX),
    ..Default::default()
  });
  wire.disconnect(ConnectionError::ConnectTimeout);
  assert!(!relay.ready());
  advance(SECOND * 300).await;
  assert!(!relay.ready());
  relay.set_ready(true);
  assert!(relay.ready());
}

#[tokio::test]
async fn relay_websocket_shares_one_receiver_and_releases_idle_and_long_keep_alive_sessions() {
  for keep_alive in [Duration::ZERO, SECOND * 60] {
    let closed = Arc::new(tokio::sync::Notify::new());
    let received_close = closed.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/", listener.local_addr().unwrap());
    let (relay, driver) = Relay::websocket(
      url,
      RelayOptions {
        keep_alive,
        ..Default::default()
      },
    )
    .unwrap();
    let driver = tokio::spawn(driver);
    let server = tokio::spawn(async move {
      let (stream, _) = listener.accept().await.unwrap();
      let mut socket = accept_async(stream).await.unwrap();
      for command in ["REQ", "COUNT", "EVENT"] {
        let message = socket.next().await.unwrap().unwrap();
        let data: Value = serde_json::from_str(message.to_text().unwrap()).unwrap();
        assert_eq!(data[0], command);
        let reply = match command {
          "REQ" => json!(["EOSE", data[1]]),
          "COUNT" => json!(["COUNT",data[1],{"count":7}]),
          _ => json!(["OK", data[1]["id"], true, "stored"]),
        };
        socket
          .send(Message::Text(reply.to_string().into()))
          .await
          .unwrap();
      }
      while let Some(Ok(Message::Text(text))) = socket.next().await {
        let message: Value = serde_json::from_str(text.as_ref()).unwrap();
        assert_eq!(message, json!(["CLOSE", "active"]));
        received_close.notify_one();
      }
    });
    let interaction = async {
      let mut passive = relay.passive_messages();
      let mut raw = relay
        .raw_req(Filter::default(), Some("active".into()))
        .activate();
      assert!(!is_req_progress(&raw.next().await.unwrap().unwrap()));
      assert_eq!(
        raw.next().await.unwrap().unwrap(),
        RelayReqMessage::Eose {
          from: relay.url().into(),
          id: "active".into()
        }
      );
      assert!(relay.connected());
      let mut count = relay.count(vec![Filter::default()]).activate();
      assert_eq!(count.next().await.unwrap().unwrap().count, 7);
      assert!(count.next().await.is_none());
      let mut event = relay.event(event("publish")).activate();
      assert!(event.next().await.unwrap().unwrap().accepted);
      assert!(event.next().await.is_none());
      let mut seen = Vec::new();
      for _ in 0..3 {
        seen.push(passive.next().await.unwrap().unwrap());
      }
      assert_eq!(
        seen[0],
        RelayMessage::Eose {
          id: "active".into()
        }
      );
      assert!(matches!(&seen[1],RelayMessage::Count{response,..} if response["count"]==7));
      assert!(matches!(&seen[2],RelayMessage::Ok{event_id,..} if event_id=="publish"));
      pending(&mut passive);
      drop(raw);
      if keep_alive.is_zero() {
        let mut status = relay.status();
        while status.next().await.unwrap().connected {}
      } else {
        // Let the peer observe cleanup before explicit shutdown can cancel
        // the queued CLOSE. The idle session has no such delivery guarantee.
        closed.notified().await;
        assert!(relay.connected());
      }
      relay.close();
      driver.await.unwrap().unwrap();
      server.await.unwrap();
      assert!(!relay.connected());
    };
    tokio::time::timeout(SECOND * 10, interaction)
      .await
      .unwrap();
  }
}

#[test]
fn relay_numeric_options_validate_counts_and_fractional_milliseconds_before_connecting() {
  let (wire, relay) = pair();
  for invalid in [
    -1.0,
    0.5,
    f64::NAN,
    f64::INFINITY,
    f64::NEG_INFINITY,
    f64::MAX,
  ] {
    assert_eq!(
      RelayOptions::default().try_with_notice_limit(invalid),
      Err(RelayOptionError::NoticeLimit)
    );
    assert_eq!(
      RelayAuthenticateOptions::default()
        .try_with_challenge_retries(invalid)
        .unwrap_err(),
      RelayOptionError::ChallengeRetries
    );
  }
  for invalid in [-1.0, -f64::MIN_POSITIVE, f64::NAN, f64::INFINITY, f64::MAX] {
    assert_eq!(
      RelayAuthenticateOptions::default()
        .try_with_timeout_ms(Some(invalid))
        .unwrap_err(),
      RelayOptionError::Timeout
    );
  }
  let options = RelayOptions {
    request_reconnect: RetryPolicy {
      retries: 2,
      ..Default::default()
    },
    subscription_reconnect: RetryPolicy {
      retries: 5,
      ..Default::default()
    },
    ..Default::default()
  }
  .try_with_notice_limit(0.0)
  .unwrap();
  let configured = relay.with_runtime_options(options);
  assert_eq!(configured.options().notice_limit, 0);
  for (policy, retries) in [
    (configured.options().request_reconnect, 2),
    (configured.options().subscription_reconnect, 5),
  ] {
    assert_eq!(policy.retries, retries);
    assert_eq!(policy.delay, RetryPolicy::default().delay);
    assert!(policy.reset_on_success);
  }
  let auth = RelayAuthenticateOptions::default()
    .try_with_challenge_retries(0.0)
    .unwrap()
    .try_with_timeout_ms(Some(0.0))
    .unwrap();
  assert_eq!(auth.challenge_retries, 0);
  assert_eq!(auth.timeout, Some(Duration::ZERO));
  let auth = auth.try_with_timeout_ms(Some(0.5)).unwrap();
  assert_eq!(auth.timeout, Some(Duration::from_micros(500)));
  assert_eq!(auth.try_with_timeout_ms(None).unwrap().timeout, None);
  assert!(wire.values().is_empty());
  assert!(!configured.connected());
}

#[tokio::test]
async fn relay_event_and_count_start_cold_connections_and_repeat_reopens_after_clean_close() {
  for command in ["COUNT", "EVENT"] {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/", listener.local_addr().unwrap());
    let (relay, driver) = Relay::websocket(url, RelayOptions::default()).unwrap();
    let driver = tokio::spawn(driver);
    let server = tokio::spawn(async move {
      let mut first = true;
      loop {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        let frame = socket.next().await.unwrap().unwrap();
        let data: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
        assert_eq!(data[0], command);
        if command == "EVENT" && first {
          first = false;
          socket
            .close(Some(CloseFrame {
              code: CloseCode::Normal,
              reason: "repeat".into(),
            }))
            .await
            .unwrap();
          continue;
        }
        let reply = if command == "COUNT" {
          json!(["COUNT", data[1], {"count": 11}])
        } else {
          json!(["OK", data[1]["id"], true, "stored"])
        };
        socket
          .send(Message::Text(reply.to_string().into()))
          .await
          .unwrap();
        let _ = socket.next().await;
        break;
      }
    });
    let interaction = async {
      let count = relay.count(Filter::default());
      let repeated = relay.event(event("repeat")).repeat(1);
      assert!(!relay.connected());
      if command == "COUNT" {
        let mut stream = count.activate();
        assert_eq!(stream.next().await.unwrap().unwrap().count, 11);
        assert!(stream.next().await.is_none());
      } else {
        let mut stream = repeated.activate();
        assert!(stream.next().await.unwrap().unwrap().accepted);
        assert!(stream.next().await.is_none());
      }
      assert!(relay.connected());
      relay.close();
      driver.await.unwrap().unwrap();
      server.await.unwrap();
    };
    tokio::time::timeout(SECOND * 10, interaction)
      .await
      .unwrap();
  }
}

#[tokio::test(start_paused = true)]
async fn relay_repeated_construction_failures_back_off_until_the_last_reader_is_dropped() {
  let (wire, relay) = pair();
  let relay = relay.with_runtime_options(RelayOptions {
    reconnect_timer: RelayReconnectTimer::Fixed(SECOND),
    ..Default::default()
  });
  let mut stream = relay
    .subscription_with_options(
      Filter::default(),
      RelaySubscriptionOptions {
        reconnect: RetryPolicy::immediate(3),
        ..Default::default()
      },
    )
    .activate();
  pending(&mut stream);
  for attempts in 1..=2 {
    wire.disconnect(ConnectionError::Connect("blocked".into()));
    pending(&mut stream);
    assert_eq!(relay.current_status().attempts, attempts);
    assert!(!relay.ready());
    if attempts == 1 {
      let before = wire.values().len();
      advance(SECOND).await;
      pending(&mut stream);
      assert!(wire.values().len() > before);
    }
  }
  drop(stream);
  let before = wire.values();
  advance(SECOND * 10).await;
  assert_eq!(wire.values(), before);
  assert!(relay.reqs().is_empty());
}
