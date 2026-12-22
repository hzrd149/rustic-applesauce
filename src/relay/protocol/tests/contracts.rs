use super::*;
use crate::streams::Sender;

#[derive(Clone, Debug)]
struct Idle;

impl ParentSignal for Idle {}

impl Source for Idle {
  type Event = Self;

  fn events(&self) -> BoxStream<Self> {
    Box::pin(futures_util::stream::iter([Self]))
  }
}

impl Sender for Idle {
  type Outbound = SocketFrame;

  fn send(&self, message: SocketFrame) -> BoxFuture<'static, Result<(), SendError>> {
    Box::pin(std::future::ready(self.try_send(message)))
  }

  fn try_send(&self, _: SocketFrame) -> Result<(), SendError> {
    Err(SendError::NotOpen)
  }
}

impl Duplex for Idle {
  fn shutdown(&self) {}
}

impl RawRelaySocket for Idle {
  type ParentEvent = Idle;

  fn split_event(event: Idle) -> Result<SocketFrame, Idle> {
    Err(event)
  }
}

#[tokio::test]
async fn relay_socket_defaults_are_inert_and_legacy_sockets_reject_unsupported_verbs() {
  assert!(!Idle.opened());
  assert!(!Idle.terminal());
  assert!(!Idle.cancelled());
  assert!(!Idle.reconnectable());
  assert_eq!(Idle.connection_failure(), None);
  assert_eq!(Idle.relay_url(), "");
  assert!(Idle.observe_frames().is_none());
  assert_eq!(Idle.events().count().await, 1);
  let codec = Nip01Codec::new(Idle);
  assert!(Multiplex::new(codec.clone()).request_router().is_none());
  assert_eq!(codec.relay_events().count().await, 1);
  codec.reconnect();
  codec.shutdown();
  assert_eq!(
    codec.inner().try_send(SocketFrame::Text("x".into())),
    Err(SendError::NotOpen)
  );
  assert_eq!(
    codec.send_event(event("out")).await,
    Err(SendError::NotOpen)
  );
  assert_eq!(
    codec
      .send_req("".into(), vec![Filter::default()], ReqMode::Request)
      .await,
    Err(ReqAdmissionError::InvalidInput(Nip01EncodeError(
      "subscription id must contain between 1 and 64 characters".into()
    )))
  );
  let (socket, _) = finite_socket();
  socket.reconnect();
  socket
    .send_message(ClientMessage::Event(event("e")))
    .await
    .unwrap();
  assert_eq!(*socket.published.lock().unwrap(), ["e"]);
  socket
    .send_message(ClientMessage::Req {
      id: "r".into(),
      filters: vec![Filter::default()],
    })
    .await
    .unwrap();
  assert_eq!(*socket.sends.lock().unwrap(), ["r"]);
  socket
    .send_message(ClientMessage::Close { id: "r".into() })
    .await
    .unwrap();
  assert_eq!(*socket.close_ids.lock().unwrap(), ["r"]);
  assert_eq!(
    socket.send_message(ClientMessage::Auth(event("e"))).await,
    Err(SendError::Failed("unsupported relay message".into()))
  );
  assert_eq!(
    socket
      .send_message(ClientMessage::Req {
        id: "r".into(),
        filters: Vec::new()
      })
      .await,
    Err(SendError::Failed(
      "invalid REQ input: REQ requires at least one filter".into()
    ))
  );
  let relay = Relay::new(socket.clone());
  assert_eq!(relay.capabilities(), RelayCapabilities::WIRE);
  relay.shutdown();
  assert_eq!(socket.shutdown_calls.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn relay_capability_failures_do_not_admit_unsupported_operations() {
  for required in [
    RelayCapability::MultipleFilters,
    RelayCapability::Eose,
    RelayCapability::ClosedReason,
    RelayCapability::PublishAck,
  ] {
    let (mut socket, _) = finite_socket_with_streams(4);
    match required {
      RelayCapability::MultipleFilters => socket.capabilities.multiple_filters = false,
      RelayCapability::Eose => socket.capabilities.eose = false,
      RelayCapability::ClosedReason => socket.capabilities.closed_reason = false,
      RelayCapability::PublishAck => socket.capabilities.publish_ack = false,
    }
    let relay = Relay::new(socket.clone());
    if required == RelayCapability::PublishAck {
      assert_eq!(
        relay.publish(event("id")).activate().next().await,
        Some(Err(PublishError::CapabilityMissing(required)))
      );
      assert_eq!(
        relay.event(event("id")).activate().next().await,
        Some(Err(RelayClientError::CapabilityMissing(required)))
      );
      assert_eq!(
        relay.legacy_publish(event("id")).next().await,
        Some(PublishEvent::CapabilityMissing(required))
      );
      assert!(socket.published.lock().unwrap().is_empty());
    } else {
      let filters = vec![Filter::default(), Filter::default()];
      assert_eq!(
        relay.subscribe(filters.clone()).activate().next().await,
        Some(Err(RelayOperationError::CapabilityMissing(required)))
      );
      assert_eq!(
        relay.request(filters.clone()).activate().next().await,
        Some(Err(RelayOperationError::CapabilityMissing(required)))
      );
      assert_eq!(
        relay.raw_req(filters.clone(), None).activate().next().await,
        Some(Err(RelayClientError::CapabilityMissing(required)))
      );
      assert_eq!(
        relay.req(filters).next().await,
        Some(ReqEvent::CapabilityMissing(required))
      );
      assert!(socket.sends.lock().unwrap().is_empty());
    }
  }
}

#[tokio::test]
async fn relay_request_preserves_backend_rejections_and_closed_reasons() {
  let (mut socket, _) = finite_socket_with_streams(5);
  socket.invalid_req = true;
  let relay = Relay::new(socket.clone());
  let error = Nip01EncodeError("unsupported filter".into());
  let filters = vec![Filter::default()];
  assert_eq!(
    relay.request(filters.clone()).activate().next().await,
    Some(Err(RelayOperationError::InvalidInput(error.clone())))
  );
  assert_eq!(
    relay.req(filters.clone()).next().await,
    Some(ReqEvent::InvalidInput(error.clone()))
  );
  assert_eq!(
    relay.raw_req(filters.clone(), None).activate().next().await,
    Some(Err(RelayClientError::InvalidInput(error)))
  );
  socket.invalid_req = false;
  socket.fail_req.store(true, Ordering::Relaxed);
  let relay = Relay::new(socket);
  assert_eq!(
    relay.subscribe(filters.clone()).activate().next().await,
    Some(Err(RelayOperationError::Admission(SendError::Stopped)))
  );
  assert_eq!(
    relay.raw_req(filters.clone(), None).activate().next().await,
    Some(Err(RelayClientError::Admission(SendError::Stopped)))
  );
  let (socket, events) = finite_socket();
  let relay = Relay::new(socket.clone());
  let mut request = relay.request(filters).activate();
  activate_until_pending(&mut request).await;
  let id = socket.sends.lock().unwrap()[0].clone();
  events
    .send(RelayEvent::Message(RelayMessage::Closed {
      id,
      message: "reason".into(),
    }))
    .await
    .unwrap();
  assert_eq!(
    request.next().await,
    Some(Ok(RequestEvent::Closed {
      message: "reason".into()
    }))
  );
  assert!(socket.close_ids.lock().unwrap().is_empty());
}

#[tokio::test]
async fn relay_legacy_publish_distinguishes_admission_completion_and_decode_errors() {
  let (socket, events) = finite_socket_with_streams(2);
  let relay = Relay::new(socket.clone());
  socket.fail_publish.store(true, Ordering::Relaxed);
  let mut failed = relay.legacy_publish(event("failed"));
  assert_eq!(
    failed.next().await,
    Some(PublishEvent::Error(SendError::Stopped.to_string()))
  );
  assert!(failed.next().await.is_none());
  socket.fail_publish.store(false, Ordering::Relaxed);
  let mut publication = relay.legacy_publish(event("local"));
  assert_eq!(
    publication.next().await,
    Some(PublishEvent::Sent {
      event_id: "local".into()
    })
  );
  let malformed = Nip01DecodeError {
    raw: "x".into(),
    error: "bad frame".into(),
  };
  events[1]
    .send(RelayEvent::DecodeError(malformed.clone()))
    .await
    .unwrap();
  events[1]
    .send(RelayEvent::Message(RelayMessage::Notice("notice".into())))
    .await
    .unwrap();
  events[1]
    .send(RelayEvent::Message(RelayMessage::Eose {
      id: "other".into(),
    }))
    .await
    .unwrap();
  events[1]
    .send(RelayEvent::Parent(TreeEvent::Finished("local".into())))
    .await
    .unwrap();
  assert_eq!(
    publication.next().await,
    Some(PublishEvent::DecodeError(malformed))
  );
  assert_eq!(
    publication.next().await,
    Some(PublishEvent::Notice("notice".into()))
  );
  assert_eq!(
    publication.next().await,
    Some(PublishEvent::Parent(TreeEvent::Finished("local".into())))
  );
  assert_eq!(publication.next().await, Some(PublishEvent::Completed));
  assert!(publication.next().await.is_none());
}

#[test]
fn relay_failure_messages_and_default_publish_deadline_preserve_context() {
  let config = RelayConfig::default().with_publish_timeout(Duration::from_secs(3));
  assert_eq!(config.publish_timeout, Duration::from_secs(3));
  for (failure, detail) in [
    (
      PublishError::Admission(SendError::NotOpen),
      "socket is not open",
    ),
    (
      PublishError::CapabilityMissing(RelayCapability::PublishAck),
      "PublishAck",
    ),
    (PublishError::Lagged { missed: 4 }, "4"),
    (PublishError::Cancelled(TreeEvent::Cancelled), "Cancelled"),
    (
      PublishError::Transport(TreeEvent::Disconnected),
      "Disconnected",
    ),
    (
      PublishError::Indeterminate {
        cause: PublishIndeterminateCause::ReplyViewExhausted,
      },
      "ReplyViewExhausted",
    ),
    (
      PublishError::Timeout {
        duration: config.publish_timeout,
      },
      "3s",
    ),
  ] {
    assert!(failure.to_string().contains(detail));
  }
  for (failure, detail) in [
    (
      RelayOperationError::InvalidInput(Nip01EncodeError("bad".into())),
      "bad",
    ),
    (
      RelayOperationError::Admission(SendError::NotOpen),
      "socket is not open",
    ),
    (
      RelayOperationError::CapabilityMissing(RelayCapability::Eose),
      "Eose",
    ),
    (RelayOperationError::Lagged { missed: 11 }, "11"),
    (
      RelayOperationError::Transport(TreeEvent::Disconnected),
      "Disconnected",
    ),
    (
      RelayOperationError::Timeout {
        duration: config.publish_timeout,
      },
      "3s",
    ),
    (RelayOperationError::ReplyViewExhausted, "exhausted"),
  ] {
    assert!(failure.to_string().contains(detail));
  }
  assert!(
    ReqAdmissionError::Transport(SendError::Stale)
      .to_string()
      .contains("connection changed")
  );
  assert_eq!(
    managed_event(Err(StreamError::Lagged { missed: 2 })),
    ManagedSocketEvent::Delivery(StreamError::Lagged { missed: 2 })
  );
  assert!(!ManagedSocketEvent::Connection(ConnectionEvent::Opened).disconnected());
}
