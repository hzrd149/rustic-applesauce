use super::*;
use crate::extra::kehto::tests::{fixture, host_tests::dm_target};

#[tokio::test]
async fn dm_registration_suppresses_late_messages_after_unsubscribe() {
  let (ctx, _, _, _) = fixture();
  let (host, call, frame) = dm_target(&ctx).await;
  let registration = Registration {
    id: "live".into(),
    owners: Default::default(),
  };
  registration
    .owners
    .lock()
    .insert("live".into(), call.window_id.clone());
  let message = DmMessage {
    id: "note".into(),
    conversation_id: "one".into(),
    sender_pubkey: "peer".into(),
    created_at: 1,
    content: "private".into(),
    status: DmMessageStatus::Received,
  };
  let before = frame.output.lock().len();
  registration.deliver(&call, message.clone());
  assert_eq!(frame.output.lock().len(), before + 1);
  registration.owners.lock().remove("live");
  registration.deliver(&call, message);
  assert_eq!(frame.output.lock().len(), before + 1);
  host.destroy().unwrap();
}
