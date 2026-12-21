use super::{ParsedInvoice, decimal, first, named, parse_bolt11, part, text, value};
use crate::{
  Event,
  helpers::{
    AddressPointer, EventPointer, KnownEvent, get_address_pointer_from_a_tag,
    get_event_pointer_from_e_tag, is_a_tag, is_e_tag, is_hex_key, relay_set, verify_event,
  },
};
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::sync::LazyLock;

pub const ZAP_REQUEST_SYMBOL: &str = "zap-request";
pub const ZAP_SENDER_SYMBOL: &str = "zap-sender";
pub const ZAP_RECEIVER_SYMBOL: &str = "zap-receiver";
pub const ZAP_INVOICE_SYMBOL: &str = "zap-bolt11";
pub const ZAP_EVENT_POINTER_SYMBOL: &str = "zap-event-pointer";
pub const ZAP_ADDRESS_POINTER_SYMBOL: &str = "zap-address-pointer";
pub const ZAP_GOAL_KIND: u64 = 9041;
pub const ZAP_GOAL_AMOUNT_SYMBOL: &str = "zap-goal-amount";
pub const ZAP_GOAL_RELAYS_SYMBOL: &str = "zap-goal-relays";
pub const ZAP_GOAL_PROGRESS_SYMBOL: &str = "zap-goal-progress";

pub type ZapEvent = KnownEvent<9735>;
pub type ZapRequestEvent = KnownEvent<9734>;
pub type ZapGoalEvent = KnownEvent<ZAP_GOAL_KIND>;

pub fn get_zap_sender(zap: &Event) -> Option<String> {
  // Only the signed request authenticates the author. A receipt's P tag
  // is a claim made by the server.
  Some(get_zap_request(zap)?.pubkey)
}

pub fn get_zap_recipient(zap: &Event) -> Option<&str> {
  value(zap, "p")
}

pub fn get_zap_payment(zap: &Event) -> Option<ParsedInvoice> {
  parse_bolt11(text(zap, "bolt11")?).ok()
}

pub fn get_zap_amount(zap: &Event) -> Option<u64> {
  Some(get_zap_payment(zap)?.amount)
}

pub fn get_zap_address_pointer(zap: &Event) -> Option<AddressPointer> {
  get_address_pointer_from_a_tag(zap.tags.iter().find(|tag| is_a_tag(tag))?)
}

pub fn get_zap_event_pointer(zap: &Event) -> Option<EventPointer> {
  get_event_pointer_from_e_tag(zap.tags.iter().find(|tag| is_e_tag(tag))?)
}

pub fn get_zap_preimage(zap: &Event) -> Option<&str> {
  value(zap, "preimage")
}

pub fn get_zap_request(zap: &Event) -> Option<Event> {
  serde_json::from_str(text(zap, "description")?)
    .ok()
    .filter(is_valid_zap_request)
}

fn lowercase_key(key: &str) -> bool {
  is_hex_key(key) && !key.bytes().any(|b| b.is_ascii_uppercase())
}

pub fn is_valid_zap_request(request: &Event) -> bool {
  let required = |name| named(&request.tags, name).find_map(|tag| part(tag, 1));
  request.kind == 9734
    && (1..=9_007_199_254_740_991).contains(&request.created_at)
    && required("p").is_some_and(lowercase_key)
    && required("e").is_none_or(lowercase_key)
    && required("relays").is_some()
    && verify_event(request)
}

// Upstream parseInt without an explicit radix also accepts 0x-prefixed values.
fn requested_amount(input: &str) -> Option<u64> {
  let input = input.trim_start_matches(|c: char| c.is_whitespace() || c == '\u{feff}');
  let number = input.strip_prefix('+').unwrap_or(input);
  if let Some(hex) = number
    .strip_prefix("0x")
    .or_else(|| number.strip_prefix("0X"))
  {
    let end = hex.bytes().take_while(u8::is_ascii_hexdigit).count();
    u64::from_str_radix(&hex[..end], 16).ok()
  } else {
    decimal(input)
  }
}

// A receipt binds its amount and counterparties to a signed request. The
// caller still decides which LNURL server is trusted to issue the receipt.
fn verified_amount(zap: &Event) -> Option<u64> {
  if zap.kind != 9735 {
    return None;
  }
  let recipient = text(zap, "p")?;
  let request = get_zap_request(zap)?;
  if text(zap, "P").is_some_and(|sender| sender != request.pubkey)
    || value(&request, "p") != Some(recipient)
  {
    return None;
  }
  let paid = get_zap_amount(zap)?;
  if text(&request, "amount").is_some_and(|amount| requested_amount(amount) != Some(paid)) {
    return None;
  }
  Some(paid)
}

pub fn is_valid_zap(zap: &Event) -> bool {
  verified_amount(zap).is_some()
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ZapSplit {
  pub pubkey: String,
  pub percent: f64,
  pub weight: f64,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub relay: Option<String>,
}

fn split_weight(input: &str) -> Option<f64> {
  // Match the longest decimal prefix accepted by JavaScript parseFloat.
  static FLOAT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^[+-]?(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")
      .expect("decimal prefix expression")
  });
  FLOAT
    .find(input.trim_start_matches(|c: char| c.is_whitespace() || c == '\u{feff}'))?
    .as_str()
    .parse::<f64>()
    .ok()
    .filter(|value| value.is_finite())
}

pub fn get_zap_splits(event: &Event) -> Option<Vec<ZapSplit>> {
  let mut tags = named(&event.tags, "zap")
    .filter(|tag| part(tag, 1).is_some() && part(tag, 3).is_some())
    .peekable();
  // No split tags and split tags with only invalid weights have distinct
  // results in the reference implementation.
  tags.peek()?;
  let mut targets: Vec<_> = tags
    .filter_map(|tag| {
      Some(ZapSplit {
        pubkey: tag[1].clone(),
        relay: Some(tag[2].clone()),
        weight: split_weight(&tag[3])?,
        percent: 0.0,
      })
    })
    .collect();
  let total: f64 = targets.iter().map(|target| target.weight).sum();
  for target in &mut targets {
    target.percent = target.weight / total;
  }
  Some(targets)
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GoalTag {
  pub goal_id: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub relay: Option<String>,
}

pub fn get_goal_tag(event: &Event) -> Option<GoalTag> {
  let tag = named(&event.tags, "goal").find(|tag| part(tag, 1).is_some())?;
  Some(GoalTag {
    goal_id: tag[1].clone(),
    relay: tag.get(2).cloned(),
  })
}

pub fn get_zap_goal_amount(goal: &Event) -> Option<u64> {
  decimal(value(goal, "amount")?).filter(|amount| *amount > 0)
}

pub fn get_zap_goal_relays(goal: &Event) -> Vec<String> {
  relay_set(
    first(&goal.tags, "relays")
      .unwrap_or_default()
      .iter()
      .skip(1),
  )
}

pub fn get_zap_goal_closed_at(goal: &Event) -> Option<u64> {
  let raw =
    value(goal, "closed_at")?.trim_start_matches(|c: char| c.is_whitespace() || c == '\u{feff}');
  if let Some(before_epoch) = raw.strip_prefix('-') {
    // Every Nostr timestamp is nonnegative. A numeric cutoff before the
    // epoch has the same exclusive boundary as zero.
    return before_epoch
      .as_bytes()
      .first()
      .is_some_and(u8::is_ascii_digit)
      .then_some(0);
  }
  decimal(raw)
}

pub fn get_zap_goal_image(goal: &Event) -> Option<&str> {
  value(goal, "image")
}

pub fn get_zap_goal_summary(goal: &Event) -> Option<&str> {
  value(goal, "summary")
}

pub fn get_zap_goal_beneficiaries(goal: &Event) -> Option<Vec<ZapSplit>> {
  get_zap_splits(goal)
}

pub fn is_valid_zap_goal(goal: &Event) -> bool {
  goal.kind == ZAP_GOAL_KIND
    && get_zap_goal_amount(goal).is_some()
    && !get_zap_goal_relays(goal).is_empty()
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ZapGoalProgress {
  pub total: u64,
  pub target: u64,
  pub percentage: f64,
  pub remaining: u64,
}

pub fn get_zap_goal_progress(goal: &Event, zaps: &[Event]) -> Option<ZapGoalProgress> {
  let target = get_zap_goal_amount(goal)?;
  let closed = get_zap_goal_closed_at(goal);
  // Relay filtering happens at subscription time. The deadline is exclusive.
  let total = zaps
    .iter()
    .filter(|zap| closed.is_none_or(|deadline| zap.created_at < deadline))
    .filter_map(verified_amount)
    .fold(0_u64, u64::saturating_add);
  Some(ZapGoalProgress {
    total,
    target,
    percentage: total as f64 / target as f64 * 100.0,
    remaining: target.saturating_sub(total),
  })
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::{
    common::helpers::{event, lightning::INVOICE},
    factory::EventTemplate,
    signers::{PrivateKeySigner, Signer},
  };

  const RECIPIENT: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
  const RELAY: &str = "wss://relay.example.com";

  #[test]
  fn zap_event_types_enforce_their_kinds_when_decoding() {
    let receipt = serde_json::to_value(event(9735, &[])).unwrap();
    let request = serde_json::to_value(event(9734, &[])).unwrap();
    let goal = serde_json::to_value(event(9041, &[])).unwrap();
    assert_eq!(
      serde_json::from_value::<ZapEvent>(receipt.clone())
        .unwrap()
        .kind,
      9735
    );
    assert_eq!(
      serde_json::from_value::<ZapRequestEvent>(request.clone())
        .unwrap()
        .kind,
      9734
    );
    assert_eq!(
      serde_json::from_value::<ZapGoalEvent>(goal.clone())
        .unwrap()
        .kind,
      9041
    );
    assert!(serde_json::from_value::<ZapEvent>(goal).is_err());
    assert!(serde_json::from_value::<ZapRequestEvent>(receipt).is_err());
    assert!(serde_json::from_value::<ZapGoalEvent>(request).is_err());
  }

  async fn signed(candidate: Event, key: u8) -> Event {
    PrivateKeySigner::from_bytes(&[key; 32])
      .unwrap()
      .sign_event(EventTemplate {
        kind: candidate.kind,
        created_at: candidate.created_at,
        tags: candidate.tags,
        content: candidate.content,
      })
      .await
      .unwrap()
  }

  async fn request(extra: &[&[&str]]) -> Event {
    let mut request = event(9734, &[&["relays", RELAY], &["p", RECIPIENT]]);
    request.tags.extend(event(9734, extra).tags);
    signed(request, 1).await
  }

  fn receipt(request: &Event) -> Event {
    let description = serde_json::to_string(request).unwrap();
    event(
      9735,
      &[
        &["bolt11", INVOICE],
        &["description", &description],
        &["p", RECIPIENT],
      ],
    )
  }

  #[test]
  fn zap_symbols_and_goal_kind_match_the_exported_identifiers() {
    assert_eq!(ZAP_GOAL_KIND, 9041);
    assert_eq!(
      [
        ZAP_REQUEST_SYMBOL,
        ZAP_SENDER_SYMBOL,
        ZAP_RECEIVER_SYMBOL,
        ZAP_INVOICE_SYMBOL,
        ZAP_EVENT_POINTER_SYMBOL,
        ZAP_ADDRESS_POINTER_SYMBOL,
        ZAP_GOAL_AMOUNT_SYMBOL,
        ZAP_GOAL_RELAYS_SYMBOL,
        ZAP_GOAL_PROGRESS_SYMBOL,
      ],
      [
        "zap-request",
        "zap-sender",
        "zap-receiver",
        "zap-bolt11",
        "zap-event-pointer",
        "zap-address-pointer",
        "zap-goal-amount",
        "zap-goal-relays",
        "zap-goal-progress",
      ]
    );
  }

  #[tokio::test]
  async fn signed_receipts_match_the_request_sender_recipient_and_msats() {
    let request = request(&[&["amount", "50000"]]).await;
    let mut zap = receipt(&request);
    zap.tags.push(vec!["P".into(), request.pubkey.clone()]);
    let zap = signed(zap, 2).await;
    assert!(is_valid_zap_request(&request));
    assert!(is_valid_zap(&zap));
    assert_eq!(get_zap_sender(&zap), Some(request.pubkey.clone()));
    assert_eq!(get_zap_recipient(&zap), Some(RECIPIENT));
    assert_eq!(get_zap_request(&zap), Some(request));
    assert_eq!(get_zap_payment(&zap).unwrap().payment_request, INVOICE);
    assert_eq!(get_zap_amount(&zap), Some(50_000));
  }

  #[test]
  fn an_applesauce_signed_request_preserves_unicode_and_goal_totals() {
    // Signed by applesauce-core finalizeEvent at 040025bb. Reusing the
    // wire signature checks canonical serialization across both runtimes.
    let description = r#"
    {
      "kind": 9734,
      "created_at": 1700000000,
      "tags": [
        [
          "relays",
          "wss://relay.example.com"
        ],
        [
          "p",
          "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
        ],
        [
          "amount",
          "50000"
        ]
      ],
      "content": "café 🍎\n\"thanks\"",
      "pubkey": "1b84c5567b126440995d3ed5aaba0565d71e1834604819ff9c17f5e9d5dd078f",
      "id": "af026749cfe6fe80d5fe8d48685d8ff05cf4c8ec1493b1783e1f11f715711394",
      "sig": "86e26cdf1ec4a321e5522908b8564184647812acbc1b99e0311ad629d62428f8b344dc0cec3c230a5536c96cab5f1b3ac5bde0f9451a43a5f410196ce792058e"
    }
    "#;
    let zap = event(
      9735,
      &[
        &["p", RECIPIENT],
        &["bolt11", INVOICE],
        &["description", description],
      ],
    );
    assert!(is_valid_zap(&zap));
    assert_eq!(
      get_zap_sender(&zap).as_deref(),
      Some("1b84c5567b126440995d3ed5aaba0565d71e1834604819ff9c17f5e9d5dd078f")
    );
    let request = get_zap_request(&zap).unwrap();
    assert_eq!(request.content, "café 🍎\n\"thanks\"");
    let goal = event(
      9041,
      &[&["amount", "40000"], &["relays", "wss://different.example"]],
    );
    assert_eq!(
      get_zap_goal_progress(&goal, &[zap]),
      Some(ZapGoalProgress {
        total: 50_000,
        target: 40_000,
        percentage: 125.0,
        remaining: 0,
      })
    );
  }

  #[tokio::test]
  async fn optional_sender_claim_cannot_override_the_signed_request_author() {
    let request = request(&[]).await;
    let mut zap = receipt(&request);
    assert!(is_valid_zap(&zap));
    assert_eq!(get_zap_sender(&zap), Some(request.pubkey.clone()));
    zap.tags.push(vec!["P".into(), "c".repeat(64)]);
    let dishonest = signed(zap, 2).await;
    assert!(!is_valid_zap(&dishonest));
    assert_eq!(get_zap_sender(&dishonest), Some(request.pubkey));
  }

  #[tokio::test]
  async fn invoice_or_recipient_mismatches_and_malformed_receipts_are_rejected() {
    let req = request(&[]).await;
    let mut zap = receipt(&req);
    zap.kind = 1;
    assert!(!is_valid_zap(&zap));
    zap.kind = 9735;
    zap.tags[2][1] = "c".repeat(64);
    assert!(!is_valid_zap(&zap));
    zap.tags.pop();
    assert!(!is_valid_zap(&zap));
    for bad in ["1000", "++50000", "not a number"] {
      let req = request(&[&["amount", bad]]).await;
      assert!(!is_valid_zap(&receipt(&req)));
    }
    for acceptable in ["0xc350", "+0XC350", " 50000msat"] {
      let req = request(&[&["amount", acceptable]]).await;
      assert!(is_valid_zap(&receipt(&req)));
    }
    let mut zap = receipt(&req);
    zap.tags[0][1] = "bad invoice".into();
    assert_eq!(get_zap_payment(&zap), None);
    assert_eq!(get_zap_amount(&zap), None);
    assert!(!is_valid_zap(&zap));
    zap.tags.remove(0);
    assert_eq!(get_zap_payment(&zap), None);
    let mut zap = receipt(&req);
    zap.tags[1][1] = "{".into();
    assert_eq!(get_zap_request(&zap), None);
    assert_eq!(get_zap_sender(&zap), None);
    assert!(!is_valid_zap(&zap));
    zap.tags.remove(1);
    assert_eq!(get_zap_request(&zap), None);
  }

  #[tokio::test]
  async fn zap_requests_require_a_signature_and_nonempty_lowercase_recipient_and_relay_tags() {
    let mut req = request(&[&["e", RECIPIENT]]).await;
    assert!(is_valid_zap_request(&req));
    req.content.push('!');
    assert!(!is_valid_zap_request(&req));
    assert_eq!(get_zap_request(&receipt(&req)), None);
    req.kind = 1;
    assert!(!is_valid_zap_request(&signed(req, 1).await));
    let mut req = request(&[]).await;
    for time in [0, 9_007_199_254_740_992] {
      req.created_at = time;
      assert!(!is_valid_zap_request(&signed(req.clone(), 1).await));
    }
    let upper = RECIPIENT.to_uppercase();
    let invalid: &[&[&[&str]]] = &[
      &[&["p", RECIPIENT]],
      &[&["p", RECIPIENT], &["relays", ""]],
      &[&["relays", RELAY]],
      &[&["p", ""], &["relays", RELAY]],
      &[&["p", &upper], &["relays", RELAY]],
      &[&["p", RECIPIENT], &["relays", RELAY], &["e", "short"]],
      &[&["p", RECIPIENT], &["relays", RELAY], &["e", &upper]],
    ];
    for tags in invalid {
      assert!(!is_valid_zap_request(&signed(event(9734, tags), 1).await));
    }
    let valid = event(
      9734,
      &[
        &["p", ""],
        &["p", RECIPIENT],
        &["e", ""],
        &["relays"],
        &["relays", RELAY],
      ],
    );
    assert!(is_valid_zap_request(&signed(valid, 1).await));
  }

  #[test]
  fn zap_targets_use_the_first_pointer_tags_and_preserve_preimage() {
    let address = format!("30023:{RECIPIENT}:part:two");
    let zap = event(
      9735,
      &[
        &["e"],
        &["e", RECIPIENT, RELAY],
        &["e", "later"],
        &["a", &address, RELAY],
        &["a", "later"],
        &["preimage", "proof"],
      ],
    );
    let expected_relays = vec![format!("{RELAY}/")];
    assert_eq!(
      get_zap_event_pointer(&zap),
      Some(EventPointer {
        id: RECIPIENT.into(),
        relays: expected_relays.clone(),
        ..Default::default()
      })
    );
    assert_eq!(
      get_zap_address_pointer(&zap),
      Some(AddressPointer {
        kind: 30023,
        pubkey: RECIPIENT.into(),
        identifier: "part:two".into(),
        relays: expected_relays
      })
    );
    assert_eq!(get_zap_preimage(&zap), Some("proof"));
    for empty in [
      event(9735, &[]),
      event(9735, &[&["e", "bad"], &["a", "bad"]]),
    ] {
      assert_eq!(get_zap_event_pointer(&empty), None);
      assert_eq!(get_zap_address_pointer(&empty), None);
      assert_eq!(get_zap_preimage(&empty), None);
    }
  }

  #[test]
  fn split_weights_follow_decimal_prefixes_and_distinguish_absent_from_invalid() {
    let malformed = event(
      1,
      &[&["zap"], &["zap", "x", RELAY, ""], &["zap", "", "", "1"]],
    );
    assert_eq!(get_zap_splits(&malformed), None);
    let invalid = event(
      1,
      &[&["zap", "x", "", "Infinity"], &["zap", "y", "", "1e500"]],
    );
    assert_eq!(get_zap_splits(&invalid), Some(Vec::new()));
    let goal = event(
      9041,
      &[
        &["zap", "first", "", "  +0.25x"],
        &["zap", "second", RELAY, ".75e+0"],
        &["zap", "ignored", RELAY, "n/a"],
      ],
    );
    let expected = vec![
      ZapSplit {
        pubkey: "first".into(),
        relay: Some(String::new()),
        weight: 0.25,
        percent: 0.25,
      },
      ZapSplit {
        pubkey: "second".into(),
        relay: Some(RELAY.into()),
        weight: 0.75,
        percent: 0.75,
      },
    ];
    assert_eq!(get_zap_splits(&goal).as_ref(), Some(&expected));
    assert_eq!(get_zap_goal_beneficiaries(&goal), Some(expected));
    let zero = event(1, &[&["zap", "first", "", "0"]]);
    assert!(get_zap_splits(&zero).unwrap()[0].percent.is_nan());
  }

  #[test]
  fn zap_goals_require_positive_targets_and_normalized_nonempty_relay_sets() {
    let mut goal = event(
      9041,
      &[
        &[
          "relays",
          "https://relay.example",
          "wss://relay.example/",
          "ws://LocalHOST",
          "bad relay",
        ],
        &["relays", "wss://ignored.example"],
        &["amount", " +23msat"],
        &["closed_at", "42sec"],
        &["image", "image.png"],
        &["summary", "fundraiser"],
      ],
    );
    assert!(is_valid_zap_goal(&goal));
    assert_eq!(get_zap_goal_amount(&goal), Some(23));
    assert_eq!(
      get_zap_goal_relays(&goal),
      ["wss://relay.example/", "ws://localhost/"]
    );
    assert_eq!(get_zap_goal_closed_at(&goal), Some(42));
    assert_eq!(get_zap_goal_image(&goal), Some("image.png"));
    assert_eq!(get_zap_goal_summary(&goal), Some("fundraiser"));
    goal.kind = 1;
    assert!(!is_valid_zap_goal(&goal));
    for amount in ["0", "-1", "", "NaN", "0xFF"] {
      let goal = event(9041, &[&["amount", amount], &["relays", RELAY]]);
      assert_eq!(get_zap_goal_amount(&goal), None);
      assert!(!is_valid_zap_goal(&goal));
    }
    let goal = event(9041, &[&["amount", "500"]]);
    assert!(get_zap_goal_relays(&goal).is_empty());
    assert!(!is_valid_zap_goal(&goal));
    assert_eq!(get_zap_goal_image(&goal), None);
    assert_eq!(get_zap_goal_summary(&goal), None);
    assert_eq!(get_zap_goal_beneficiaries(&goal), None);
  }

  #[test]
  fn goal_links_keep_an_optional_relay_and_skip_empty_goal_ids() {
    let linked = event(1, &[&["goal", ""], &["goal", "id", RELAY]]);
    let link = get_goal_tag(&linked).unwrap();
    assert_eq!(link.goal_id, "id");
    assert_eq!(link.relay.as_deref(), Some(RELAY));
    assert_eq!(
      serde_json::to_value(link).unwrap(),
      serde_json::json!({"goalId":"id","relay":RELAY})
    );
    assert_eq!(
      get_goal_tag(&event(1, &[&["goal", "id"]])).unwrap().relay,
      None
    );
    assert_eq!(get_goal_tag(&event(1, &[&["goal"]])), None);
  }

  #[tokio::test]
  async fn goal_progress_counts_valid_zaps_before_the_deadline_and_retains_overfunding() {
    let mut goal = event(
      9041,
      &[
        &["amount", "100000"],
        &["relays", "wss://different.example"],
      ],
    );
    let req = request(&[]).await;
    let mut before = receipt(&req);
    before.created_at = 99;
    let mut at = before.clone();
    at.created_at = 100;
    let mut after = before.clone();
    after.created_at = 101;
    let payments = [before, at, after, event(9735, &[])];
    assert_eq!(
      get_zap_goal_progress(&goal, &payments),
      Some(ZapGoalProgress {
        total: 150_000,
        target: 100_000,
        remaining: 0,
        percentage: 150.0,
      })
    );
    goal.tags.push(vec!["closed_at".into(), "100".into()]);
    assert_eq!(
      get_zap_goal_progress(&goal, &payments),
      Some(ZapGoalProgress {
        total: 50_000,
        target: 100_000,
        remaining: 50_000,
        percentage: 50.0,
      })
    );
    assert_eq!(
      get_zap_goal_progress(&goal, &[]).unwrap().remaining,
      100_000
    );
    for (raw, expected) in [("-2", 0), ("-0", 0), ("  -9s", 0), ("-bad", 150_000)] {
      goal.tags.last_mut().unwrap()[1] = raw.into();
      assert_eq!(
        get_zap_goal_progress(&goal, &payments).unwrap().total,
        expected
      );
    }
    assert_eq!(get_zap_goal_progress(&event(9041, &[]), &payments), None);
  }
}
