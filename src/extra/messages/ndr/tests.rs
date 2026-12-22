use nostr_double_ratchet::{ProtocolContext, Session, UnixSeconds, parse_message_event};

#[test]
fn javascript_sessions_deliver_signed_private_envelopes_with_the_original_rumor() {
  // Synthetic messages from JS Session.init(bob, [1;32], true, [3;32])
  // followed by sendEvent at t=1760000000. Bob uses [2;32] as his device key.
  for json in [
    include_str!("fixtures/ndr-0.0.185.json"),
    include_str!("fixtures/ndr-0.0.190.json"),
  ] {
    let fixture: serde_json::Value = serde_json::from_str(json).unwrap();
    let wire: nostr::Event = serde_json::from_value(fixture["event"].clone()).unwrap();
    let mut session = Session::init(wire.pubkey, [2; 32], false, [3; 32], None).unwrap();
    let envelope = parse_message_event(&wire).unwrap();
    let mut rng = rand::rngs::OsRng;
    let mut ctx = ProtocolContext::new(UnixSeconds(1760000000), &mut rng);
    let plan = session.plan_receive(&mut ctx, &envelope).unwrap();
    let inner = serde_json::from_slice::<nostr::UnsignedEvent>(&plan.payload).unwrap();
    inner.verify_id().unwrap();
    assert_eq!(serde_json::to_value(&inner).unwrap(), fixture["innerEvent"]);
    session.apply_receive(plan);
    let replay = session.plan_receive(&mut ctx, &envelope).err().unwrap();
    let reason = replay.to_string();
    assert!(!reason.is_empty());
    assert_eq!(
      crate::extra::messages::MessageError::from(replay),
      crate::extra::messages::MessageError::Ndr(reason)
    );
  }
}
