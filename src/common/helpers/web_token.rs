use super::value;
use crate::{Event, helpers::is_event};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};

pub const NOSTR_WEB_TOKEN_KIND: u64 = 27519;
pub const NOSTR_WEB_TOKEN_CLAIMS_SYMBOL: &str = "nostr-web-token-claims";

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NostrWebTokenClaims {
  pub issuer: String,
  pub subject: String,
  pub audiences: Vec<String>,
  pub issued_at: u64,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub expiration: Option<u64>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub not_before: Option<u64>,
  pub claims: BTreeMap<String, Vec<String>>,
}

fn timestamp(input: &str) -> Option<u64> {
  if input.bytes().all(|c| c.is_ascii_digit()) {
    input.parse().ok()
  } else {
    None
  }
}

pub fn parse_nostr_web_token_claims(event: &Event) -> Option<NostrWebTokenClaims> {
  if event.kind != NOSTR_WEB_TOKEN_KIND {
    return None;
  }
  let mut result = NostrWebTokenClaims {
    issuer: value(event, "iss").unwrap_or(&event.pubkey).into(),
    subject: value(event, "sub").unwrap_or(&event.pubkey).into(),
    issued_at: value(event, "iat")
      .and_then(timestamp)
      .unwrap_or(event.created_at),
    expiration: value(event, "exp").and_then(timestamp),
    not_before: value(event, "nbf").and_then(timestamp),
    ..Default::default()
  };
  for tag in &event.tags {
    if let [name, value, ..] = &tag[..] {
      match name.as_str() {
        "aud" => result.audiences.push(value.clone()),
        "iss" | "sub" | "iat" | "exp" | "nbf" => {}
        _ => result
          .claims
          .entry(name.clone())
          .or_default()
          .push(value.clone()),
      }
    }
  }
  Some(result)
}

pub fn get_nostr_web_token_issuer(event: &Event) -> Option<&str> {
  (event.kind == NOSTR_WEB_TOKEN_KIND).then(|| value(event, "iss").unwrap_or(&event.pubkey))
}
pub fn get_nostr_web_token_subject(event: &Event) -> Option<&str> {
  (event.kind == NOSTR_WEB_TOKEN_KIND).then(|| value(event, "sub").unwrap_or(&event.pubkey))
}
pub fn get_nostr_web_token_audiences(event: &Event) -> Option<Vec<String>> {
  Some(parse_nostr_web_token_claims(event)?.audiences)
}
pub fn get_nostr_web_token_issued_at(event: &Event) -> Option<u64> {
  (event.kind == NOSTR_WEB_TOKEN_KIND).then(|| {
    value(event, "iat")
      .and_then(timestamp)
      .unwrap_or(event.created_at)
  })
}
pub fn get_nostr_web_token_expiration(event: &Event) -> Option<u64> {
  (event.kind == NOSTR_WEB_TOKEN_KIND)
    .then(|| value(event, "exp").and_then(timestamp))
    .flatten()
}
pub fn get_nostr_web_token_not_before(event: &Event) -> Option<u64> {
  (event.kind == NOSTR_WEB_TOKEN_KIND)
    .then(|| value(event, "nbf").and_then(timestamp))
    .flatten()
}

// Claim structure and time checks are independent of signature verification.
pub fn is_valid_nostr_web_token(event: &Event) -> bool {
  if event.kind != NOSTR_WEB_TOKEN_KIND || !is_event(&serde_json::json!(event)) {
    return false;
  }
  let mut seen = HashSet::new();
  for tag in &event.tags {
    let Some(name) = tag.first().map(String::as_str) else {
      continue;
    };
    if matches!(name, "iss" | "sub" | "iat" | "exp" | "nbf" | "aud") {
      let Some(v) = tag.get(1) else {
        return false;
      };
      if name != "aud" && !seen.insert(name) {
        return false;
      }
      if matches!(name, "iat" | "exp" | "nbf") && timestamp(v).is_none() {
        return false;
      }
    }
  }
  true
}

pub fn is_nostr_web_token_active(event: &Event, now: u64, clock_skew: u64) -> bool {
  is_valid_nostr_web_token(event)
    && get_nostr_web_token_expiration(event)
      .is_none_or(|exp| now < clock_skew || now - clock_skew < exp)
    && get_nostr_web_token_not_before(event).is_none_or(|nbf| now.saturating_add(clock_skew) >= nbf)
}

pub fn has_nostr_web_token_audience(event: &Event, audience: &str) -> bool {
  event.kind == NOSTR_WEB_TOKEN_KIND && event.has_tag_value("aud", audience)
}

pub fn encode_nostr_web_token(event: &Event) -> String {
  URL_SAFE_NO_PAD.encode(serde_json::to_vec(event).expect("Event has only JSON primitives"))
}

pub fn decode_nostr_web_token(token: &str) -> Option<Event> {
  let obj = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(token).ok()?).ok()?;
  if !is_event(&obj) {
    return None;
  }
  serde_json::from_value(obj).ok()
}

pub fn create_nostr_web_token_authorization_header(event: &Event) -> String {
  format!("Nostr {}", encode_nostr_web_token(event))
}

pub fn parse_nostr_web_token_authorization_header(header: &str) -> Option<Event> {
  let (scheme, token) = header.split_once([' ', '\t'])?;
  if !scheme.eq_ignore_ascii_case("Nostr") {
    return None;
  }
  decode_nostr_web_token(token.trim_start_matches([' ', '\t']))
}

#[cfg(test)]
mod tests {
  use super::super::event;
  use super::*;
  fn token(tags: &[&[&str]]) -> Event {
    let mut t = event(NOSTR_WEB_TOKEN_KIND, tags);
    t.created_at = 100;
    t.sig = "0".repeat(128);
    t
  }

  #[test]
  fn claims_keep_repeated_audiences_and_extension_values() {
    let e = token(&[
      &["iss", "issuer"],
      &["sub", "subject"],
      &["aud", "a"],
      &["aud", "b"],
      &["iat", "101"],
      &["exp", "200"],
      &["nbf", "90"],
      &["scope", "x"],
      &["scope", "y"],
      &[],
    ]);
    let c = parse_nostr_web_token_claims(&e).unwrap();
    assert_eq!(c.claims["scope"], ["x", "y"]);
    assert_eq!(c.claims.len(), 1);
    assert_eq!(get_nostr_web_token_issuer(&e), Some("issuer"));
    assert_eq!(get_nostr_web_token_subject(&e), Some("subject"));
    assert_eq!(get_nostr_web_token_audiences(&e).unwrap(), ["a", "b"]);
    assert_eq!(get_nostr_web_token_issued_at(&e), Some(101));
    assert_eq!(get_nostr_web_token_expiration(&e), Some(200));
    assert_eq!(get_nostr_web_token_not_before(&e), Some(90));
    assert!(has_nostr_web_token_audience(&e, "a"));
    assert!(!has_nostr_web_token_audience(&e, "c"));
    assert!(is_nostr_web_token_active(&e, 199, 0));
    assert!(!is_nostr_web_token_active(&e, 200, 0));
    assert!(!is_nostr_web_token_active(&e, 89, 0));
    assert!(is_nostr_web_token_active(&e, 89, 1));
    let defaults = token(&[]);
    let c = parse_nostr_web_token_claims(&defaults).unwrap();
    assert_eq!(c.issuer, defaults.pubkey);
    assert_eq!(c.subject, defaults.pubkey);
    assert_eq!(c.issued_at, 100);
    assert!(is_nostr_web_token_active(&defaults, 20, 60));
  }

  #[test]
  fn structural_checks_reject_malformed_and_ambiguous_tokens() {
    assert_eq!(NOSTR_WEB_TOKEN_KIND, 27519);
    assert!(is_valid_nostr_web_token(&token(&[])));
    assert!(!is_nostr_web_token_active(
      &token(&[&["exp", "invalid"]]),
      100,
      0
    ));
    assert_eq!(get_nostr_web_token_audiences(&event(1, &[])), None);
    assert_eq!(
      decode_nostr_web_token(&URL_SAFE_NO_PAD.encode(b"not-json")),
      None
    );
    assert_eq!(parse_nostr_web_token_authorization_header("Nostr"), None);
    for tags in [
      &[&["iss", "x"][..], &["iss", "y"][..]][..],
      &[&["aud"]],
      &[&["exp", "1.5"]],
      &[&["nbf", "-1"]],
      &[&["iat", "+4"]],
    ] {
      assert!(!is_valid_nostr_web_token(&token(tags)));
    }
    let mut t = token(&[]);
    t.sig.clear();
    assert!(!is_valid_nostr_web_token(&t));
    t.sig = "1".repeat(128);
    t.created_at = 0;
    assert!(!is_valid_nostr_web_token(&t));
    t.kind = 1;
    assert!(!is_valid_nostr_web_token(&t));
    assert!(parse_nostr_web_token_claims(&t).is_none());
  }

  #[test]
  fn base64url_no_padding_and_case_insensitive_authorization_round_trip() {
    let t = token(&[&["aud", "例.test"]]);
    let raw = encode_nostr_web_token(&t);
    assert!(!raw.contains(['+', '/', '=']));
    assert_eq!(decode_nostr_web_token(&raw), Some(t.clone()));
    assert_eq!(decode_nostr_web_token("bad %"), None);
    assert_eq!(decode_nostr_web_token("e30"), None);
    let header = create_nostr_web_token_authorization_header(&t);
    assert_eq!(header, format!("Nostr {raw}"));
    assert_eq!(
      parse_nostr_web_token_authorization_header(&format!("nOStR   {raw}")),
      Some(t)
    );
    assert_eq!(
      parse_nostr_web_token_authorization_header(&format!("Bearer {raw}")),
      None
    );
  }
}
