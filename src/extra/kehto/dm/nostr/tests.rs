use super::*;
use crate::extra::kehto::tests::fixture;
use crate::signers::ReadonlySigner;

#[tokio::test(start_paused = true)]
async fn nostr_sessions_reject_malformed_or_locked_events_and_release_failed_starts() {
  let (ctx, pool, alice, bob) = fixture();
  let config = LegacyMessagesClientOptions::new(
    alice.clone(),
    ctx.event_store.clone(),
    Arc::new(KehtoMessagePool(pool)),
  );
  let legacy = LegacyMessagesClient::new(config.clone()).unwrap();
  let client = Client::Legacy(legacy.clone());
  let mut event = ctx.event_store.get_event("list2").unwrap();
  assert!(client.normalize(event.clone()).is_err());
  event.kind = 4;
  assert!(client.normalize(event).is_err());
  let session = NostrSession::create(client, Default::default(), true, ctx.capacity);
  let context = DmOperationContext::default();
  let mut request = DmSendRequest {
    recipients: vec![alice.clone()],
    ..Default::default()
  };
  let found = session.discover(&request, &context).await.unwrap();
  assert_eq!(found.recipients[0].recipient, alice);
  request.recipients = vec![bob.clone(), "bad".into()];
  assert!(session.discover(&request, &context).await.is_err());
  legacy.dispose();
  request.recipients = vec![bob];
  assert!(session.discover(&request, &context).await.is_err());
  let mut messages = rx::try_bounded(
    session.messages(DmReadContext {
      history: false,
      operation: context,
    }),
    ctx.capacity,
  );
  assert!(messages.next().await.unwrap().is_err());
  let retired = first(start_owned(legacy.clone()), ctx.timeout)
    .await
    .unwrap();
  assert!(retired.is_none());
  assert!(legacy.receiver().is_disposed());
  assert_eq!(
    first(legacy.lifecycle(), ctx.timeout).await,
    Ok(MessageLifecycle::Disposed)
  );
  assert_eq!(
    DmProtocolSupport::from(RecipientSupport::Unsupported),
    DmProtocolSupport::Unsupported
  );
  let mut conflicting = config.clone();
  conflicting.receiver = Some(legacy.receiver().clone());
  conflicting.receiver_options = Some(config.inbox);
  assert!(
    create_legacy_message_protocol(LegacyMessageProtocolOptions::Owned {
      client_options: Box::new(conflicting),
      approval: Default::default()
    })
    .is_err()
  );
  let readonly = ctx.with_signer(Arc::new(ReadonlySigner::new(&alice).unwrap()));
  for protocol in [
    create_legacy_message_protocol(&readonly),
    create_wrapped_message_protocol(&readonly),
  ] {
    assert!(
      first(protocol.session.clone(), readonly.timeout)
        .await
        .unwrap()
        .is_none()
    );
    protocol.close();
  }
}

#[tokio::test]
async fn nostr_sessions_invalidate_unpublished_preview_after_disposal() {
  let (ctx, _, alice, bob) = fixture();
  let protocol = create_legacy_message_protocol(&ctx);
  let session = first(protocol.session.clone(), ctx.timeout)
    .await
    .unwrap()
    .unwrap();
  assert_eq!(session.owner_pubkey(), alice);
  let request = DmSendRequest {
    recipients: vec![bob],
    content: "send".into(),
    ..Default::default()
  };
  let pending = session
    .prepare_send(&request, &Default::default())
    .await
    .unwrap();
  protocol.close();
  assert!(pending.publish().await.is_err());
  let wrapped = create_wrapped_message_protocol(&ctx);
  let session = first(wrapped.session.clone(), ctx.timeout)
    .await
    .unwrap()
    .unwrap();
  wrapped.close();
  assert!(
    session
      .discover(&request, &Default::default())
      .await
      .is_err()
  );
}

#[tokio::test]
async fn wrapped_dm_listens_to_the_rumor_store_during_receiver_startup() {
  let (ctx, pool, alice, _) = fixture();
  let options = WrappedMessagesClientOptions::new(
    alice.clone(),
    ctx.event_store.clone(),
    Arc::new(KehtoMessagePool(pool)),
  );
  let wrapped = WrappedMessagesClient::new(options).unwrap();
  let session = NostrSession::create(
    Client::Wrapped(wrapped.clone()),
    Default::default(),
    true,
    ctx.capacity,
  );
  let context = DmOperationContext::default();
  let messages = session.messages(DmReadContext {
    history: false,
    operation: context.clone(),
  });
  let mut stream = rx::primed(rx::try_bounded(messages, ctx.capacity));
  let mut rumor = ctx.event_store.get_event("list2").unwrap();
  rumor.kind = 14;
  rumor.tags = vec![vec!["p".into(), alice]];
  rumor.content = "same turn".into();
  rumor.id = helpers::get_event_hash(&rumor);
  let store = wrapped.rumor_store();
  store.add(rumor.clone()).unwrap();
  assert!(store.remove(&rumor));
  let received = tokio::time::timeout(std::time::Duration::from_secs(2), stream.next())
    .await
    .unwrap()
    .unwrap()
    .unwrap();
  assert_eq!(received.id, rumor.id);
  assert_eq!(received.content, rumor.content);
  context.signal.cancel();
  assert!(stream.next().await.is_none());
  session.dispose();
}
