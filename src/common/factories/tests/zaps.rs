use super::*;
use crate::common::helpers as common;

#[tokio::test]
async fn zap_requests_target_profiles_or_events_with_ordered_hints() {
  let profile = ZapRequestFactory::profile(
    "someone",
    12,
    vec!["one".into(), "two".into()],
    Some("hint".into()),
  )
  .message("thanks")
  .lnurl("lnurl")
  .await
  .unwrap();
  assert_eq!(profile.kind, 9734);
  assert_eq!(profile.content, "thanks");
  assert_eq!(
    profile.tags,
    tags![
      ["amount", 12],
      ["relays", "one", "two"],
      ["p", "someone", "hint"],
      ["lnurl", "lnurl"]
    ]
  );
  let note = event(1);
  let for_note = ZapRequestFactory::create(&note, 10, vec!["one".into()])
    .amount(100)
    .await
    .unwrap();
  assert_eq!(
    for_note.tags,
    tags![
      ["k", 1],
      ["e", note.id],
      ["p", note.pubkey],
      ["amount", 100],
      ["relays", "one"]
    ]
  );
  let mut article = event(30023);
  article.tags = tags![["d", "blog"]];
  let request = ZapRequestFactory::event(&article, 1200, vec!["one".into()], Some("hint".into()))
    .await
    .unwrap();
  assert_eq!(
    request.tags,
    tags![
      ["amount", 1200],
      ["relays", "one"],
      ["k", 30023],
      ["e", article.id, "hint"],
      ["a", format!("30023:{}:blog", article.pubkey), "hint"],
      ["p", article.pubkey, "hint"]
    ]
  );
}

#[tokio::test]
async fn zap_receipt_verifies_and_copies_only_request_target_and_amount() {
  let sender = Arc::new(PrivateKeySigner::new());
  let mut article = event(30023);
  article.tags = tags![["d", "blog"]];
  let request = ZapRequestFactory::create(&article, 100, vec!["wss://relay.example".into()])
    .lnurl("lnurl")
    .message("great")
    .sign_with(sender)
    .await
    .unwrap();
  let receipt = from_draft(
    ZapFactory::create(&request, "old")
      .bolt11("invoice")
      .preimage("preimage")
      .request(&request)
      .await
      .unwrap(),
  );
  assert_eq!(receipt.kind, 9735);
  assert_eq!(receipt.tags[0][0], "description");
  assert_eq!(
    serde_json::from_str::<Event>(&receipt.tags[0][1]).unwrap(),
    request
  );
  assert_eq!(
    receipt.tags[1..],
    tags![
      ["P", request.pubkey],
      ["bolt11", "invoice"],
      ["preimage", "preimage"],
      ["k", 30023],
      ["e", article.id],
      ["a", format!("30023:{}:blog", article.pubkey)],
      ["p", article.pubkey],
      ["amount", 100]
    ]
  );
  assert_eq!(common::get_zap_request(&receipt), Some(request.clone()));
  let mut invalid = request;
  invalid.content.push('!');
  assert!(ZapFactory::create(&invalid, "invoice").await.is_err());
}

#[tokio::test]
async fn zap_goals_list_one_relay_per_tag_and_replace_beneficiaries() {
  let split = ZapSplit {
    pubkey: "alice".into(),
    weight: 3,
    relay: None,
  };
  let factory = ZapGoalFactory::create("Build", 500, vec!["one".into(), "two".into()])
    .closed_at(123)
    .image("icon")
    .summary("short")
    .beneficiaries(vec![split])
    .goal("id", Some("relay".into()));
  let draft = factory.clone().await.unwrap();
  assert_eq!(draft.kind, 9041);
  assert_eq!(draft.content, "Build");
  assert_eq!(
    draft.tags,
    tags![
      ["amount", 500],
      ["relays", "one"],
      ["relays", "two"],
      ["closed_at", 123],
      ["image", "icon"],
      ["summary", "short"],
      ["zap", "alice", "", 3],
      ["goal", "id", "relay"]
    ]
  );
  let changed = factory
    .goal("next", None)
    .zap_split(ZapOptions {
      splits: Some(vec![]),
    })
    .await
    .unwrap();
  assert_eq!(changed.tags[6..], tags![["goal", "next"]]);
}
