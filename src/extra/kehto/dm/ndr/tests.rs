use super::*;
use crate::extra::{kehto::tests::fixture, messages::ndr::MemoryNdrStorage};

#[tokio::test]
async fn ndr_protocol_distinguishes_empty_rosters_and_closed_publications_from_missing_groups() {
  let (ctx, _, alice, _) = fixture();
  let mut settings = NdrMessagesClientOptions::new(
    alice,
    ctx.event_store.clone(),
    Arc::new(KehtoMessagePool(ctx.pool.clone())),
    vec!["wss://local.example".into()],
    Arc::new(MemoryNdrStorage::default()),
  );
  settings.lock_name = None;
  let client = NdrMessagesClient::new(settings.clone()).unwrap();
  settings.pubkey = "invalid".into();
  let bad = NdrMessageProtocolOptions::new(NdrClientSource::Owned(Box::new(settings)));
  assert!(create_ndr_message_protocol(bad).is_err());
  let session = NdrSession {
    client: client.clone(),
    approval: Default::default(),
    discovery_timeout: Duration::from_secs(2),
    preparations: Default::default(),
  };
  let incoming = NdrMessage {
    conversation_id: "group:missing".into(),
    ..Default::default()
  };
  assert_eq!(
    session.normalize(incoming),
    Err(KehtoError::Invalid("NDR group roster is unavailable"))
  );
  let peer = ::nostr::Keys::generate();
  let roster = nostr_double_ratchet::AppKeys::new(vec![])
    .get_event_at(peer.public_key(), 1)
    .sign_with_keys(&peer)
    .unwrap();
  let event: Event = serde_json::from_value(serde_json::to_value(roster).unwrap()).unwrap();
  let request = DmSendRequest {
    recipients: vec![event.pubkey.clone()],
    ..Default::default()
  };
  ctx.event_store.add(event).unwrap();
  let discovered = session
    .discover(&request, &Default::default())
    .await
    .unwrap();
  assert_eq!(discovered.support, DmProtocolSupport::Unsupported);
  assert!(!discovered.can_send);
  let (sender, receiver) = watch::channel(None);
  drop(sender);
  let publication = Arc::new(Publication(Mutex::new(Some(receiver))));
  assert_eq!(
    session.publish(request, publication).await,
    Err(KehtoError::Closed)
  );
  client.dispose();
}
