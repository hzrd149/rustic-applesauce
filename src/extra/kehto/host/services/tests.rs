use super::*;
use crate::extra::kehto::tests::{fixture, host_tests::mounted};
use crate::rx::ObservableExt;

#[tokio::test]
async fn host_subscription_cleanup_rejects_duplicate_capacity_and_stale_calls() {
  let (mut ctx, _, _, _) = fixture();
  ctx.capacity = Capacity::new(1).unwrap();
  let host = create_kehto_host(&ctx, Default::default()).unwrap();
  let (instance, _) = mounted(&host).await;
  let call = ServiceCall::new(&instance.0, &host.0, "outbox.subscribe");
  assert_eq!(call.start("outbox", "").err(), Some(INVALID));
  let held = call.start("outbox", "live").unwrap();
  assert_eq!(
    call.start("other", "live").err(),
    Some(KehtoError::Saturated)
  );
  call.cancel("outbox", "live");
  assert!(held.signal.is_cancelled());
  call.cancel("outbox", "live");
  let next = call.start("outbox", "live").unwrap();
  drop(held);
  assert_eq!(
    call.start("outbox", "live").err(),
    Some(KehtoError::Invalid("duplicate request"))
  );
  instance.destroy().unwrap();
  assert!(!instance.0.admit(&host.0).await);
  drop(instance);
  assert_eq!(
    call.start("outbox", "other").err(),
    Some(INSTANCE_DESTROYED)
  );
  call.cancel("outbox", "live");
  drop(next);
}

#[tokio::test]
async fn host_outbox_completion_and_failure_emit_one_close_with_the_matching_id() {
  let (ctx, _, _, _) = fixture();
  let mut options = KehtoHostOptions::default();
  options.shell.can_send = Some(Arc::new(|_, message| message["type"] != "outbox.event"));
  options
    .services
    .insert("outbox".into(), Arc::new(create_kehto_outbox_service(&ctx)));
  let host = create_kehto_host(&ctx, options).unwrap();
  let (instance, frame) = mounted(&host).await;
  let call = ServiceCall::new(&instance.0, &host.0, "outbox.subscribe");
  for (id, source) in [
    ("done", rx::empty().with_error_type().into_cloneable_boxed()),
    ("failed", rx::throw_error(KehtoError::Closed)),
  ] {
    let lease = call.start("outbox", id).unwrap();
    let closed = lease.signal.clone();
    stream_outbox(&call, id, lease, source);
    tokio::time::timeout(Duration::from_secs(2), closed.cancelled())
      .await
      .unwrap();
    let messages = frame.output.lock();
    assert_eq!(messages.iter().filter(|m| m["subId"] == id).count(), 1);
    let response = messages.last().unwrap();
    assert_eq!(response["type"], "outbox.closed");
    assert_eq!(response["subId"], id);
    assert_eq!(response["reason"].is_string(), id == "failed");
  }
  let lease = call.start("outbox", "blocked").unwrap();
  let closed = lease.signal.clone();
  let before = frame.output.lock().len();
  let result = to_relay_event_result(&ctx.event_store, instance.resolved().manifest.clone());
  stream_outbox(
    &call,
    "blocked",
    lease,
    rx::of(result).with_error_type().into_cloneable_boxed(),
  );
  tokio::time::timeout(Duration::from_secs(2), closed.cancelled())
    .await
    .unwrap();
  assert_eq!(frame.output.lock().len(), before);
}
