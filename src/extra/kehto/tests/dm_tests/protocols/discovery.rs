use super::*;

fn options_for(source: Rx<Option<NdrMessagesClient>>) -> NdrMessageProtocolOptions {
  NdrMessageProtocolOptions {
    client: NdrClientSource::Client(source),
    approval: enabled(),
    discovery_timeout: Duration::from_millis(75),
  }
}

async fn session_for(protocol: &NdrMessageProtocol) -> DmSession {
  settle(protocol.session.clone(), Duration::from_secs(3))
    .await
    .unwrap()
}

#[tokio::test]
async fn ndr_adapter_round_trips_history_and_routed_replies_via_native_discovery() {
  let relay = Relay::new();
  let alice = NdrMessagesClient::new(ndr_options(&relay, 1)).unwrap();
  let bob = NdrMessagesClient::new(ndr_options(&relay, 2)).unwrap();
  tokio::join!(register(&alice), register(&bob));
  alice
    .history()
    .add_message(StoredNdrMessage {
      id: "ndr-received".into(),
      conversation_id: bob.pubkey().into(),
      content: "incoming".into(),
      sender: bob.pubkey().into(),
      created_at: 10,
      delivery: NdrDeliveryState::Received,
      ..Default::default()
    })
    .await
    .unwrap();
  let protocol = create_ndr_message_protocol(options_for(configured(Some(alice.clone())))).unwrap();
  let mut inner = config(vec![protocol.adapter]);
  inner.route_send = use_protocol("ndr");
  let native = Arc::new(create_multi_protocol_dm_adapter(inner).unwrap());
  let mut options = DmAdapterProtocolOptions::new("native", native.clone());
  options.discover = Some(Arc::new(|_, _| Box::pin(async { Ok(support()) })));
  let mut routes = config(vec![create_dm_adapter_protocol(options)]);
  routes.route_send = first_matching_route(vec![use_protocol_when_supported("native")]);
  let dm = create_multi_protocol_dm_adapter(routes).unwrap();
  let list = dm.conversations(Default::default()).await.unwrap();
  let id = list.conversations[0].id.clone();
  let query = DmQuery {
    conversation_id: Some(id.clone()),
    ..Default::default()
  };
  let rows = dm.messages(query).await.unwrap();
  assert_eq!(rows.messages[0].content, "incoming");
  let mut reply = request(bob.pubkey());
  reply.conversation_id = Some(id);
  let result = dm.send(reply).await.unwrap();
  assert!(result.id.starts_with("native:ndr%3A"));
  dm.close();
  assert!(!native.status().await.unwrap().available);
  alice.dispose();
  bob.dispose();
}

#[tokio::test]
async fn dm_ndr_unknown_peer_is_bounded_and_denial_keeps_publication_cold() {
  let relay = Relay::new();
  let alice = NdrMessagesClient::new(ndr_options(&relay, 1)).unwrap();
  register(&alice).await;
  let mut options = options_for(configured(Some(alice.clone())));
  let input = request(&signer(7).public_key());
  let context = DmOperationContext::default();
  let protocol = create_ndr_message_protocol(options.clone()).unwrap();
  let session = session_for(&protocol).await;
  let discovery = session.discover(&input, &context).await.unwrap();
  assert_eq!(discovery.support, DmProtocolSupport::Unknown);
  assert!(
    !session
      .discover(&Default::default(), &context)
      .await
      .unwrap()
      .can_send
  );
  let before = relay.events.lock().len();
  let prepared = session.prepare_send(&input, &context).await.unwrap();
  assert!(prepared.message.is_none());
  assert_eq!(relay.events.lock().len(), before);
  context.signal.cancel();
  assert_eq!(prepared.publish().await, Err(KehtoError::Revoked));
  assert!(session.prepare_send(&input, &context).await.is_err());
  options.approval.approve = Some(Arc::new(|_| Box::pin(async { false })));
  let denied = create_ndr_message_protocol(options).unwrap();
  assert!(matches!(
    session_for(&denied)
      .await
      .prepare_send(&input, &Default::default())
      .await,
    Err(KehtoError::Denied)
  ));
  assert_eq!(relay.events.lock().len(), before);
  protocol.close();
  denied.close();
  alice.dispose();
}

#[tokio::test]
async fn ndr_replacing_the_active_client_cancels_pending_user_approval() {
  let relay = Relay::new();
  let alice = NdrMessagesClient::new(ndr_options(&relay, 1)).unwrap();
  let bob = NdrMessagesClient::new(ndr_options(&relay, 2)).unwrap();
  tokio::join!(register(&alice), register(&bob));
  let mut active = BehaviorSubject::shared(Some(alice.clone()));
  let mut options = options_for(active.clone().into_cloneable_boxed());
  let prompting = ApprovalSignal::new();
  let seen = prompting.clone();
  options.approval.approve = Some(Arc::new(move |_| {
    seen.cancel();
    Box::pin(std::future::pending())
  }));
  let protocol = create_ndr_message_protocol(options).unwrap();
  let mut routing = config(vec![protocol.adapter]);
  routing.route_send = use_protocol("ndr");
  routing.routing_timeout = Duration::from_secs(2);
  let dm = create_multi_protocol_dm_adapter(routing).unwrap();
  let send = dm.send(request(bob.pubkey()));
  tokio::pin!(send);
  tokio::select! {
    _=prompting.cancelled()=>{},
    result=&mut send=>panic!("send ended before approval {result:?}"),
  }
  let _ = active.on_next(Some(bob.clone()));
  assert!(
    send
      .await
      .unwrap_err()
      .to_string()
      .contains("Account changed")
  );
  dm.close();
  alice.dispose();
  bob.dispose();
}

#[tokio::test]
async fn ndr_owned_startup_failure_disposes_only_the_rejected_client() {
  let relay = Relay::new();
  let mut options = ndr_options(&relay, 1);
  options.lock_name = Some("test-kehto-client-ownership".into());
  let current = NdrMessagesClient::new(options.clone()).unwrap();
  current.start().await.unwrap();
  let owned = create_ndr_message_protocol(NdrMessageProtocolOptions::new(NdrClientSource::Owned(
    Box::new(options),
  )))
  .unwrap();
  let mut observed = rx::bounded(owned.client.clone(), Capacity::new(4).unwrap());
  let rejected = observed.next().await.unwrap().unwrap().unwrap();
  let next = tokio::time::timeout(Duration::from_secs(2), observed.next())
    .await
    .unwrap()
    .unwrap()
    .unwrap();
  assert!(next.is_none());
  wait_until(|| rejected.is_disposed()).await;
  assert!(!current.is_disposed());
  owned.close();
  current.dispose();
}
