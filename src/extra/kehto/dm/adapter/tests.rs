use super::*;
use futures_util::FutureExt;
#[test]
fn live_adapter_returns_closed_when_its_registration_runtime_shuts_down() {
  let input = create_multi_protocol_dm_adapter(KehtoDmOptions::default()).unwrap();
  let session = AdapterSession {
    adapter: Arc::new(input),
    conversations: Default::default(),
    owner: "alice".into(),
    groups: false,
    discover: None,
    capacity: Capacity::new(1).unwrap(),
  };
  let runtime = || {
    tokio::runtime::Builder::new_current_thread()
      .enable_all()
      .build()
      .unwrap()
  };
  let subscription = session.live();
  tokio::pin!(subscription);
  runtime().block_on(async { assert!(subscription.as_mut().now_or_never().is_none()) });
  assert_eq!(
    runtime().block_on(subscription).err(),
    Some(KehtoError::Closed)
  );
}
