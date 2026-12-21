use std::{borrow::Cow, collections::HashSet, fmt};

use base64::{
  Engine,
  engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD},
};
use ciborium::Value as Cbor;
use indexmap::IndexMap;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value, json};
use zeroize::Zeroize;

use super::{WalletError, WalletResult};

const BAD_TOKEN: WalletError = WalletError::Invalid("Cashu token");
const MAX_TOKEN_BYTES: usize = 1 << 20;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredProof {
  pub id: String,
  #[serde(deserialize_with = "amount")]
  pub amount: u64,
  pub secret: String,
  #[serde(rename = "C")]
  pub c: String,
  #[serde(flatten)]
  pub extra: Map<String, Value>,
}

impl fmt::Debug for StoredProof {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("StoredProof")
      .field("id", &self.id)
      .field("amount", &self.amount)
      .finish_non_exhaustive()
  }
}

impl Drop for StoredProof {
  fn drop(&mut self) {
    self.secret.zeroize();
  }
}

pub(super) fn amount<'de, D: Deserializer<'de>>(de: D) -> Result<u64, D::Error> {
  #[derive(Deserialize)]
  #[serde(untagged)]
  enum Numeric {
    Number(u64),
    Text(String),
  }
  match Numeric::deserialize(de)? {
    Numeric::Number(value) => Ok(value),
    Numeric::Text(value) => value.parse().map_err(serde::de::Error::custom),
  }
}

fn sat() -> String {
  "sat".into()
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Token {
  pub mint: String,
  pub proofs: Vec<StoredProof>,
  #[serde(default = "sat")]
  pub unit: String,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub memo: Option<String>,
}

#[derive(Clone)]
pub enum TokenInput {
  Encoded(String),
  Decoded(Token),
}
impl From<Token> for TokenInput {
  fn from(value: Token) -> Self {
    Self::Decoded(value)
  }
}
impl From<&Token> for TokenInput {
  fn from(value: &Token) -> Self {
    Self::Decoded(value.clone())
  }
}
impl From<String> for TokenInput {
  fn from(value: String) -> Self {
    Self::Encoded(value)
  }
}
impl From<&str> for TokenInput {
  fn from(value: &str) -> Self {
    Self::Encoded(value.into())
  }
}
impl From<&String> for TokenInput {
  fn from(value: &String) -> Self {
    Self::Encoded(value.clone())
  }
}

impl TokenInput {
  pub(super) fn encoded(&self) -> WalletResult<Cow<'_, str>> {
    match self {
      Self::Decoded(token) => encode_token(token).map(Cow::Owned),
      Self::Encoded(data) => Ok(Cow::Borrowed(data)),
    }
  }
}

impl Token {
  pub fn new(mint: impl Into<String>, proofs: Vec<StoredProof>) -> Self {
    Self {
      mint: mint.into(),
      proofs,
      unit: sat(),
      memo: None,
    }
  }

  pub fn total(&self) -> WalletResult<u64> {
    sum_proofs(&self.proofs)
  }

  pub fn to_cashu_json(&self) -> Value {
    // Amount.toJSON() in cashu-ts uses a decimal string. NIP-60 events
    // separately use the numeric StoredProof representation.
    let mut value = json!(self);
    for (index, proof) in self.proofs.iter().enumerate() {
      value["proofs"][index]["amount"] = Value::String(proof.amount.to_string());
    }
    value
  }
}

pub fn sum_proofs<'a>(proofs: impl IntoIterator<Item = &'a StoredProof>) -> WalletResult<u64> {
  proofs.into_iter().try_fold(0u64, |total, proof| {
    total
      .checked_add(proof.amount)
      .ok_or(WalletError::Invalid("amount overflow"))
  })
}

pub fn to_stored_proofs(proofs: &[StoredProof]) -> Vec<StoredProof> {
  proofs.to_vec()
}

pub fn get_proof_uid(proof: &StoredProof) -> String {
  format!("{}{}{}{}", proof.id, proof.amount, proof.c, proof.secret)
}

pub fn get_proof_p2pk_pubkey(proof: &StoredProof) -> Option<String> {
  let secret: Value = serde_json::from_str(&proof.secret).ok()?;
  if secret.get(0)?.as_str()? != "P2PK" {
    return None;
  }
  secret
    .get(1)?
    .get("data")?
    .as_str()
    .filter(|key| !key.is_empty())
    .map(str::to_owned)
}

pub fn ignore_duplicate_proofs(
  seen: &mut HashSet<String>,
) -> impl FnMut(&&StoredProof) -> bool + '_ {
  |proof| seen.insert(get_proof_uid(proof))
}

pub fn token_identity(token: &Token) -> String {
  let mut ids = token.proofs.iter().map(get_proof_uid).collect::<Vec<_>>();
  ids.sort();
  json!([token.mint.trim_end_matches('/'), token.unit, ids]).to_string()
}

#[derive(Deserialize)]
struct LegacyToken {
  token: [LegacyEntry; 1],
  #[serde(default = "sat")]
  unit: String,
  memo: Option<String>,
}

#[derive(Deserialize)]
struct LegacyEntry {
  mint: String,
  proofs: Vec<StoredProof>,
}

#[derive(Deserialize, Serialize)]
struct WireToken {
  m: String,
  #[serde(default = "sat")]
  u: String,
  t: Vec<WireGroup>,
  #[serde(skip_serializing_if = "Option::is_none")]
  d: Option<String>,
}

#[derive(Deserialize, Serialize)]
struct WireGroup {
  i: Cbor,
  p: Vec<WireProof>,
}

#[derive(Deserialize, Serialize)]
struct WireProof {
  a: u64,
  s: String,
  c: Cbor,
  #[serde(skip_serializing_if = "Option::is_none")]
  d: Option<WireDleq>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pe: Option<Cbor>,
  #[serde(skip_serializing_if = "Option::is_none")]
  w: Option<String>,
}

#[derive(Deserialize, Serialize)]
struct WireDleq {
  e: Option<Cbor>,
  s: Option<Cbor>,
  r: Option<Cbor>,
}

fn from_hex(text: &str) -> WalletResult<Cbor> {
  let bytes = hex::decode(text).map_err(|_| BAD_TOKEN)?;
  if bytes.is_empty() {
    return Err(BAD_TOKEN);
  }
  Ok(Cbor::Bytes(bytes))
}

fn as_hex(bytes: &Cbor) -> WalletResult<String> {
  bytes
    .as_bytes()
    .filter(|bytes| !bytes.is_empty())
    .map(hex::encode)
    .ok_or(BAD_TOKEN)
}

fn parse_wire(bytes: &[u8]) -> WalletResult<Token> {
  let mut input = bytes;
  let wire: WireToken = ciborium::from_reader(&mut input).map_err(|_| BAD_TOKEN)?;
  if !input.is_empty() {
    return Err(BAD_TOKEN);
  }
  let mut proofs = Vec::new();
  for group in wire.t {
    let id = as_hex(&group.i)?;
    for proof in group.p {
      let mut extra = Map::new();
      if let Some(WireDleq {
        e: Some(e),
        s: Some(s),
        r: Some(r),
      }) = proof.d
      {
        extra.insert(
          "dleq".into(),
          json!({"e":as_hex(&e)?,"s":as_hex(&s)?,"r":as_hex(&r)?}),
        );
      }
      if let Some(pe) = proof.pe {
        extra.insert("p2pk_e".into(), Value::String(as_hex(&pe)?));
      }
      if let Some(witness) = proof.w.filter(|s| !s.is_empty()) {
        extra.insert("witness".into(), Value::String(witness));
      }
      proofs.push(StoredProof {
        id: id.clone(),
        secret: proof.s,
        c: as_hex(&proof.c)?,
        amount: proof.a,
        extra,
      });
    }
  }
  Ok(Token {
    mint: wire.m,
    unit: wire.u,
    memo: wire.d,
    proofs,
  })
}

fn parse_legacy(bytes: &[u8]) -> WalletResult<Token> {
  let LegacyToken {
    token: [LegacyEntry { mint, mut proofs }],
    unit,
    memo,
  } = serde_json::from_slice(bytes).map_err(|_| BAD_TOKEN)?;
  for proof in &mut proofs {
    if let Some(dleq) = proof.extra.get("dleq")
      && !["r", "s", "e"]
        .iter()
        .all(|key| dleq[*key].as_str().is_some_and(|s| !s.is_empty()))
    {
      proof.extra.remove("dleq");
    }
  }
  Ok(Token {
    mint,
    proofs,
    unit,
    memo,
  })
}

pub fn decode_token(input: &str) -> WalletResult<Token> {
  decode_token_with_keysets(input, &[])
}

pub(super) fn decode_unresolved(input: &str) -> WalletResult<Token> {
  if input.len() > MAX_TOKEN_BYTES {
    return Err(BAD_TOKEN);
  }
  let input = ["web+cashu://", "cashu://", "cashu:"]
    .into_iter()
    .find_map(|prefix| input.strip_prefix(prefix))
    .unwrap_or(input);
  let input = input.strip_prefix("cashu").unwrap_or(input);
  let (version, data) = input.split_at_checked(1).ok_or(BAD_TOKEN)?;
  let raw = [URL_SAFE_NO_PAD, URL_SAFE, STANDARD_NO_PAD, STANDARD]
    .iter()
    .find_map(|engine| engine.decode(data).ok())
    .ok_or(BAD_TOKEN)?;
  let mut token = match version {
    "A" => parse_legacy(&raw)?,
    "B" => parse_wire(&raw)?,
    _ => return Err(BAD_TOKEN),
  };
  if token.mint.is_empty() {
    return Err(BAD_TOKEN);
  }
  if token.unit.is_empty() {
    token.unit = sat();
  }
  token.memo = token.memo.filter(|memo| !memo.is_empty());
  Ok(token)
}

pub fn decode_token_with_keysets(input: &str, keysets: &[String]) -> WalletResult<Token> {
  resolve_keysets(decode_unresolved(input)?, keysets)
}

pub(super) fn resolve_keysets(mut token: Token, keysets: &[String]) -> WalletResult<Token> {
  for proof in &mut token.proofs {
    if proof.id.is_empty() || proof.secret.is_empty() || proof.c.is_empty() {
      return Err(BAD_TOKEN);
    }
    if let Ok(id) = hex::decode(&proof.id) {
      match id.first() {
        Some(0) => (),
        Some(1) => {
          let short = proof.id.to_ascii_lowercase();
          let mut matches = keysets
            .iter()
            .map(|id| id.to_ascii_lowercase())
            .filter(|id| id.starts_with(&short));
          let full = matches
            .next()
            .ok_or(WalletError::Invalid("unknown keyset"))?;
          if matches.any(|id| id != full) {
            return Err(WalletError::Invalid("ambiguous keyset"));
          }
          proof.id = full;
        }
        _ => return Err(WalletError::Invalid("keyset version")),
      }
    }
  }
  Ok(token)
}

pub fn encode_token(token: &Token) -> WalletResult<String> {
  let mut grouped: IndexMap<&str, Vec<WireProof>> = IndexMap::new();
  for proof in &token.proofs {
    if !proof.id.bytes().all(|b| b.is_ascii_hexdigit()) {
      return Err(BAD_TOKEN);
    }
    let id = proof.id.get(..16).unwrap_or(&proof.id);
    let mut wire = WireProof {
      a: proof.amount,
      s: proof.secret.clone(),
      c: from_hex(&proof.c)?,
      d: None,
      pe: None,
      w: None,
    };
    if let Some(data) = proof.extra.get("dleq") {
      let byte_field = |key: &str| from_hex(data[key].as_str().ok_or(BAD_TOKEN)?).map(Some);
      wire.d = Some(WireDleq {
        e: byte_field("e")?,
        s: byte_field("s")?,
        r: byte_field("r")?,
      });
    }
    if let Some(pe) = proof.extra.get("p2pk_e") {
      wire.pe = Some(from_hex(pe.as_str().ok_or(BAD_TOKEN)?)?);
    }
    if let Some(w) = proof
      .extra
      .get("witness")
      .filter(|v| !v.is_null() && **v != "")
    {
      wire.w = Some(match w {
        Value::String(s) => s.clone(),
        _ => w.to_string(),
      });
    }
    grouped.entry(id).or_default().push(wire);
  }
  let mut groups = Vec::with_capacity(grouped.len());
  for (id, p) in grouped {
    groups.push(WireGroup {
      i: from_hex(id)?,
      p,
    });
  }
  let wire = WireToken {
    m: token.mint.clone(),
    u: if token.unit.is_empty() {
      sat()
    } else {
      token.unit.clone()
    },
    t: groups,
    d: token.memo.clone().filter(|memo| !memo.is_empty()),
  };
  let mut bytes = Vec::new();
  ciborium::into_writer(&wire, &mut bytes)
    .map(|()| format!("cashuB{}", URL_SAFE_NO_PAD.encode(bytes)))
    .map_err(|_| BAD_TOKEN)
}

pub fn encode_token_to_emoji(
  token: impl Into<TokenInput>,
  emoji: Option<&str>,
) -> WalletResult<String> {
  let token = token.into();
  let encoded = token.encoded()?;
  let mut out = emoji.unwrap_or("🥜").to_owned();
  out.extend(encoded.chars().filter_map(|ch| {
    char::from_u32(match ch as u32 {
      n @ 0..=15 => 0xfe00 + n,
      n @ 16..=255 => 0xe0100 + n - 16,
      _ => return None,
    })
  }));
  Ok(out)
}

pub fn decode_token_from_emoji_string(input: &str, keysets: &[String]) -> Option<Token> {
  let mut text = String::new();
  for ch in input.chars() {
    match ch as u32 {
      n @ 0xfe00..=0xfe0f => text.push((n - 0xfe00) as u8 as char),
      n @ 0xe0100..=0xe01ef => text.push((n - 0xe0100 + 16) as u8 as char),
      _ if !text.is_empty() => break,
      _ => continue,
    }
    if text.len() > MAX_TOKEN_BYTES {
      return None;
    }
  }
  decode_token_with_keysets(&text, keysets).ok()
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::wallet::tests::{proof, token};

  fn cashu_a(entry: Value) -> String {
    format!("cashuA{}", STANDARD.encode(entry.to_string()))
  }

  #[test]
  fn proof_amounts_are_exact_and_deduplication_crosses_token_boundaries() {
    let mut abc = proof(8, "private");
    let def = proof(9, "other");
    assert_eq!(get_proof_uid(&abc), "0011223344556677802aaprivate");
    assert!(!format!("{abc:?}").contains("private"));
    assert_eq!(get_proof_p2pk_pubkey(&abc), None);
    for secret in [
      json!({"kind":"P2PK"}),
      json!([42]),
      json!(["P2PK"]),
      json!(["HTLC",{"data":"a"}]),
      json!(["P2PK", {}]),
      json!(["P2PK",{"data":""}]),
    ] {
      abc.secret = secret.to_string();
      assert_eq!(get_proof_p2pk_pubkey(&abc), None);
    }
    abc.secret = json!(["P2PK",{"data":"02aa"}]).to_string();
    assert_eq!(get_proof_p2pk_pubkey(&abc).as_deref(), Some("02aa"));
    let first = Token::new("mint", vec![abc.clone(), def.clone()]);
    let second = Token::new("mint///", vec![def.clone(), abc.clone()]);
    assert_eq!(token_identity(&first), token_identity(&second));
    assert_eq!(first.total(), Ok(17));
    assert_eq!(first.to_cashu_json()["proofs"][1]["amount"], "9");
    assert_eq!(json!(first)["proofs"][1]["amount"], 9);
    assert_eq!(to_stored_proofs(&first.proofs), first.proofs);
    let mut seen = HashSet::new();
    assert_eq!(
      sum_proofs(
        first
          .proofs
          .iter()
          .chain(&second.proofs)
          .filter(ignore_duplicate_proofs(&mut seen))
      ),
      Ok(17)
    );
    assert!(sum_proofs([&proof(u64::MAX, "max"), &abc]).is_err());
    let json = json!({"id":"00","amount":u64::MAX.to_string(),"secret":"a","C":"ff"});
    assert_eq!(
      serde_json::from_value::<StoredProof>(json).unwrap().amount,
      u64::MAX
    );
  }

  #[test]
  fn cashu_ts_wire_fixture_round_trips_and_emoji_can_be_embedded_in_text() {
    // Public test fixture from applesauce-wallet, no mint is contacted.
    let encoded = "cashuBo2FteBtodHRwczovL3Rlc3RudXQuY2FzaHUuc3BhY2VhdWNzYXRhdIGiYWlIAJofKTJT5B5hcIGkYWEBYXN4QDdlZDBkMzk3NGQ5ZWM2OTc2YTAzYmZmYjdkMTA4NzIzZTBiMDRjMzRhNDc3MjlmNjMwOGJlODc3OTA2NTY0NDVhY1ghA36iYyOHCe4CnTxzORbcXFVeAbkMUFE6FqPWInujnAOcYWSjYWVYIJmHRwCQ0Uopkd3P5xb0MdcWQEaZz9hXWtcn-FMhZj8LYXNYIF4X9ybXxg5Pp0KSowfu4y_Aovo9iy3TXlLSaKyVJzz2YXJYIC_UFkoC5U9BpSgBTGUQgsjfz_emv5xykDiavZUfRN8E";
    let token = decode_token(encoded).unwrap();
    assert_eq!(token.mint, "https://testnut.cashu.space");
    assert_eq!(token.unit, "sat");
    assert_eq!(token.total(), Ok(1));
    assert_eq!(encode_token(&token).unwrap(), encoded);
    let pack = encode_token_to_emoji(encoded, None).unwrap();
    assert_eq!(encode_token_to_emoji(&token, None).unwrap(), pack);
    assert!(pack.starts_with("🥜"));
    assert_eq!(
      decode_token_from_emoji_string(&format!("here {pack} now"), &[]),
      Some(token)
    );
    assert_eq!(
      encode_token_to_emoji("\0\u{10}🎉", Some("!")).unwrap(),
      "!\u{fe00}\u{e0100}"
    );
    assert!(decode_token_from_emoji_string("🥜\u{fe00}", &[]).is_none());
    assert!(
      decode_token_from_emoji_string(&"\u{e0100}".repeat(MAX_TOKEN_BYTES + 1), &[]).is_none()
    );
  }

  #[test]
  fn legacy_json_amounts_and_short_keysets_match_cashu_ts() {
    let mut a = proof(7, "a");
    a.extra.insert("dleq".into(), json!({"e":"01","s":"02"}));
    let mut b = proof(11, "b");
    b.extra
      .insert("dleq".into(), json!({"e":"01","s":"02","r":"03"}));
    let encoded =
      cashu_a(json!({"token":[{"mint":"mint","proofs":[a,b]}],"unit":"","memo":"coffee"}));
    let parsed = decode_token(&format!("web+cashu://{encoded}")).unwrap();
    assert_eq!(parsed.total(), Ok(18));
    assert_eq!(parsed.unit, "sat");
    assert_eq!(parsed.memo.as_deref(), Some("coffee"));
    assert!(!parsed.proofs[0].extra.contains_key("dleq"));
    assert_eq!(parsed.proofs[1], b);
    b.id = "legacy+keyset".into();
    let legacy = cashu_a(json!({"token":[{"mint":"mint","proofs":[b]}]}));
    assert_eq!(decode_token(&legacy).unwrap().proofs[0], b);
    assert!(
      serde_json::from_value::<StoredProof>(json!({"id":"00","amount":"no","secret":"b","C":"ff"}))
        .is_err()
    );
    let mut token = token(1, "secret");
    let p = &mut token.proofs[0];
    p.id = "0123456789abcdef0011223344556677".into();
    p.extra.insert("p2pk_e".into(), json!("aaaa"));
    p.extra
      .insert("witness".into(), json!({"signatures":["01"]}));
    let full = p.id.clone();
    let encoded = encode_token(&token).unwrap();
    assert!(decode_token(&encoded).is_err());
    let mapped =
      decode_token_with_keysets(&encoded, &[full.clone(), full.to_ascii_uppercase()]).unwrap();
    assert_eq!(mapped.proofs[0].id, full);
    let emoji = encode_token_to_emoji(&encoded, None).unwrap();
    assert_eq!(
      decode_token_from_emoji_string(&emoji, std::slice::from_ref(&full)),
      Some(mapped.clone())
    );
    assert_eq!(
      mapped.proofs[0].extra["witness"],
      r#"{"signatures":["01"]}"#
    );
    assert_eq!(encode_token(&mapped).unwrap(), encoded);
    assert!(decode_token_with_keysets(&encoded, &[full.clone(), format!("{full}00")]).is_err());
  }

  #[test]
  fn invalid_tokens_are_rejected_without_touching_a_mint() {
    for s in ["cashuA", "cashuB", "cashuC", "💰", "cashu:", "cashuA!"] {
      assert!(decode_token(s).is_err());
    }
    assert!(decode_token(&"a".repeat(MAX_TOKEN_BYTES + 1)).is_err());
    for record in [
      json!({"token":[]}),
      json!({"token":[{},{}]}),
      json!({"token":[{"mint":"","proofs":[]}]}),
      json!({"token":[{"mint":"mint","proofs":[proof(1,"")]}]}),
    ] {
      assert!(decode_token(&cashu_a(record)).is_err());
    }
    for amount in [json!(-1), json!(false), json!("invalid"), json!(1.25)] {
      let record = json!({"id":"00","amount":amount,"secret":"a","C":"ff"});
      assert!(serde_json::from_value::<StoredProof>(record.clone()).is_err());
      assert!(serde_json::from_str::<StoredProof>(&record.to_string()).is_err());
    }
    let mut t = token(3, "s");
    let standard = encode_token(&t).unwrap();
    t.unit.clear();
    t.memo = Some(String::new());
    t.proofs[0].extra.insert("witness".into(), json!(""));
    assert_eq!(encode_token(&t).unwrap(), standard);
    t.memo = Some("memo".into());
    t.proofs[0].extra.insert("witness".into(), Value::Null);
    assert_eq!(
      decode_token(&encode_token(&t).unwrap()).unwrap().memo,
      t.memo
    );
    t.proofs[0].extra.clear();
    assert_eq!(
      serde_json::from_value::<StoredProof>(json!(t.proofs[0])).unwrap(),
      t.proofs[0]
    );
    for (field, invalid) in [
      ("p2pk_e", json!(false)),
      ("p2pk_e", json!("abz")),
      ("dleq", json!({})),
      ("dleq", json!({"e":"01"})),
    ] {
      t.proofs[0].extra.insert(field.to_owned(), invalid);
      assert!(encode_token(&t).is_err());
      t.proofs[0].extra.clear();
    }
    t.proofs[0].id = "02ff".into();
    assert!(decode_token(&encode_token(&t).unwrap()).is_err());
    t.proofs[0].id = "legacy".into();
    assert!(encode_token(&t).is_err());
    assert!(encode_token_to_emoji(&t, Some("!")).is_err());
    t.proofs[0].id = String::new();
    assert!(encode_token(&t).is_err());
    t.proofs[0].id = "00".into();
    t.proofs[0].c = "0x".into();
    assert!(encode_token(&t).is_err());
    t.proofs[0].c = "01".into();
    t.proofs[0]
      .extra
      .insert("dleq".into(), json!({"e":"01","s":"02"}));
    assert!(encode_token(&t).is_err());
    t.proofs[0].extra.clear();
    let encoded = encode_token(&t).unwrap();
    let mut bytes = URL_SAFE_NO_PAD.decode(&encoded[6..]).unwrap();
    bytes.push(0);
    assert!(parse_wire(&bytes).is_err());
    assert!(as_hex(&Cbor::Bytes(Vec::new())).is_err());
    assert!(as_hex(&Cbor::Null).is_err());
    for bad_field in 0..6 {
      let field = |index| {
        if index == bad_field {
          Cbor::Bool(false)
        } else {
          Cbor::Bytes(vec![0])
        }
      };
      let wire = WireToken {
        m: "mint".into(),
        u: "sat".into(),
        d: None,
        t: vec![WireGroup {
          i: field(0),
          p: vec![WireProof {
            a: 1,
            s: "s".into(),
            c: field(1),
            d: Some(WireDleq {
              e: Some(field(2)),
              s: Some(field(3)),
              r: Some(field(4)),
            }),
            pe: Some(field(5)),
            w: None,
          }],
        }],
      };
      let mut data = vec![];
      ciborium::into_writer(&wire, &mut data).unwrap();
      assert!(parse_wire(&data).is_err());
    }
  }
}
