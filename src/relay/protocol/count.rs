use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RelayCountResponse {
  pub count: u64,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub approximate: Option<bool>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub hll: Option<String>,
  #[serde(flatten)]
  pub extra: Map<String, Value>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RelayCountResponseError {
  #[error("COUNT response must be an object")]
  NotObject,
  #[error("COUNT response count must be a non-negative safe integer")]
  InvalidCount,
  #[error("COUNT response approximate must be boolean")]
  InvalidApproximate,
  #[error("invalid NIP-45 HLL value")]
  InvalidHll,
  #[error("at least one HLL value is required")]
  EmptySketches,
  #[error("COUNT completed without a response")]
  NoResponse,
}

pub fn validate_hll(value: &str) -> Result<(), RelayCountResponseError> {
  if value.len() == 512 && value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
    Ok(())
  } else {
    Err(RelayCountResponseError::InvalidHll)
  }
}

pub fn parse_relay_count_response(
  value: &Value,
) -> Result<RelayCountResponse, RelayCountResponseError> {
  use RelayCountResponseError::*;
  let mut extra = value.as_object().ok_or(NotObject)?.clone();
  // JSON.parse sees 1.0 and 1e0 as the integer one. Preserve that boundary
  // and reject counts a JS consumer could not represent exactly.
  let count = extra
    .remove("count")
    .and_then(|n| n.as_f64())
    .filter(|n| (0.0..=9_007_199_254_740_991.0).contains(n) && n.fract() == 0.0)
    .ok_or(InvalidCount)? as u64;
  let approximate = extra
    .remove("approximate")
    .map(|v| v.as_bool().ok_or(InvalidApproximate))
    .transpose()?;
  let hll = extra
    .remove("hll")
    .map(|v| {
      let hll = v.as_str().ok_or(InvalidHll)?;
      validate_hll(hll)?;
      Ok(hll.to_ascii_lowercase())
    })
    .transpose()?;
  Ok(RelayCountResponse {
    count,
    approximate,
    hll,
    extra,
  })
}

#[cfg(test)]
mod tests {
  use super::*;
  use serde_json::json;

  #[test]
  fn count_validates_every_known_field_and_preserves_extensions() {
    use RelayCountResponseError::*;
    for (value, error) in [
      (json!(null), NotObject),
      (json!([]), NotObject),
      (json!([1]), NotObject),
      (json!({}), InvalidCount),
      (json!({"count":"1"}), InvalidCount),
      (json!({"count":-1}), InvalidCount),
      (json!({"count":1.1}), InvalidCount),
      (json!({"count":1.5}), InvalidCount),
      (json!({"count":9_007_199_254_740_992u64}), InvalidCount),
      (json!({"count":1,"approximate":null}), InvalidApproximate),
      (json!({"count":1,"approximate":1}), InvalidApproximate),
      (json!({"count":1,"hll":false}), InvalidHll),
      (json!({"count":1,"hll":"1234"}), InvalidHll),
      (json!({"count":1,"hll":"00"}), InvalidHll),
      (json!({"count":1,"hll":"X".repeat(512)}), InvalidHll),
    ] {
      assert_eq!(parse_relay_count_response(&value), Err(error));
    }
    for count in [0.0, 1.0, 9_007_199_254_740_991.0] {
      let value = json!({"count": count, "approximate": false, "hll":"aB".repeat(256), "__proto__":{"tags":true}, "new": ["v"]});
      let response = parse_relay_count_response(&value).unwrap();
      assert_eq!(response.count, count as u64);
      assert_eq!(response.approximate, Some(false));
      assert_eq!(response.hll, Some("ab".repeat(256)));
      assert_eq!(response.extra.len(), 2);
      assert_eq!(response.extra["__proto__"], value["__proto__"]);
      assert_eq!(response.extra["new"], value["new"]);
    }
    let plain = json!({"count": 0});
    assert_eq!(
      serde_json::to_value(parse_relay_count_response(&plain).unwrap()).unwrap(),
      plain
    );
  }
}
