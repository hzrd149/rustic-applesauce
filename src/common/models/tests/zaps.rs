use super::*;
use crate::{
  common::casts::{Zap, ZapGoal},
  factory::EventTemplate,
  helpers::get_event_pointer_for_event,
  signers::{PrivateKeySigner, Signer},
};

#[tokio::test]
async fn zap_models_verify_the_signed_request_filter_receipts_and_honor_goal_deadlines() {
  let goal = text(
    event(
      1,
      9041,
      &[
        &["amount", "100000"],
        &["relays", "wss://goals.test"],
        &["closed_at", "10"],
        &["image", "cover"],
        &["summary", "raise"],
        &["zap", BOB, "wss://goals.test", "1"],
      ],
    ),
    "Fund the release",
  );
  let signer = PrivateKeySigner::from_bytes(&[8; 32]).unwrap();
  let request = signer
    .sign_event(EventTemplate {
      created_at: 2,
      kind: 9734,
      content: "Thank you".into(),
      tags: tags(&[
        &["p", ALICE],
        &["e", &goal.id],
        &["relays", "wss://goals.test"],
        &["amount", "50000"],
      ]),
    })
    .await
    .unwrap();
  let receipt = by(
    event(
      3,
      9735,
      &[
        &["p", ALICE],
        &["P", &request.pubkey],
        &["e", &goal.id],
        &["preimage", CAROL],
        &["description", &serde_json::to_string(&request).unwrap()],
        &["bolt11", h::INVOICE],
      ],
    ),
    BOB,
  );
  let late = Event {
    id: event(10, 9735, &[]).id,
    created_at: 10,
    ..receipt.clone()
  };
  let malformed = by(
    event(
      11,
      9735,
      &[&["p", ALICE], &["e", &goal.id], &["bolt11", h::INVOICE]],
    ),
    BOB,
  );
  let invalid_goal = event(12, 9041, &[]);
  let store = seeded(&[&goal, &receipt, &late, &malformed, &invalid_goal]);
  let cast = ZapGoal::new(goal.clone(), &store).unwrap();
  assert_eq!(cast.amount(), Some(100_000));
  assert_eq!(cast.relays(), ["wss://goals.test/"]);
  assert_eq!(cast.closed_at(), Some(10));
  assert_eq!(cast.image(), Some("cover"));
  assert_eq!(cast.summary(), Some("raise"));
  assert_eq!(cast.beneficiaries().unwrap()[0].pubkey, BOB);
  assert_eq!(cast.description(), "Fund the release");
  let valid = vec![late, receipt.clone()];
  assert_eq!(snapshot(cast.zaps()), valid);
  let expected = h::ZapGoalProgress {
    total: 50_000,
    target: 100_000,
    remaining: 50_000,
    percentage: 50.0,
  };
  assert_eq!(snapshot(cast.progress()), Some(expected.clone()));
  assert_eq!(
    snapshot(goal_progress_model(&store, &goal)),
    Some(expected.clone())
  );
  let pointer = get_event_pointer_for_event(&goal, vec!["wss://goals.test/".into()]);
  assert_eq!(
    snapshot(goal_progress_model(&store, &pointer)),
    Some(expected)
  );
  assert_eq!(snapshot(goal_progress_model(&store, CAROL)), None);
  assert_eq!(snapshot(goal_zaps_model(&store, &goal.id)), valid);
  assert_eq!(snapshot(event_zaps_model(&store, &goal)), valid);
  assert_eq!(snapshot(sent_zaps_model(&store, BOB)), valid);
  assert_eq!(snapshot(received_zaps_model(&store, ALICE)), valid);
  assert_eq!(
    snapshot(user_goals_model(&store, ALICE)),
    std::slice::from_ref(&goal)
  );
  let zap = Zap::new(receipt, &store).unwrap();
  assert_eq!(zap.payment().unwrap().amount, 50_000);
  assert_eq!(zap.amount(), Some(50_000));
  assert_eq!(zap.preimage(), Some(CAROL));
  assert_eq!(zap.sender().unwrap().pubkey(), request.pubkey);
  assert_eq!(zap.recipient().unwrap().pubkey(), ALICE);
  assert_eq!(zap.request(), Some(request));
  assert_eq!(zap.event_pointer().unwrap().id, goal.id);
  assert_eq!(zap.address_pointer(), None);
  assert_eq!(snapshot(zap.event_stream()), Some(goal));
}
