use crate::relay::protocol::RelayCountResponseError;

fn registers(value: &str) -> Result<[u8; 256], RelayCountResponseError> {
  let mut result = [0; 256];
  hex::decode_to_slice(value, &mut result).map_err(|_| RelayCountResponseError::InvalidHll)?;
  Ok(result)
}

pub fn merge_hll_registers(
  values: impl IntoIterator<Item = impl AsRef<str>>,
) -> Result<String, RelayCountResponseError> {
  let mut input = values.into_iter();
  let first = input.next().ok_or(RelayCountResponseError::EmptySketches)?;
  let mut merged = registers(first.as_ref())?;
  for value in input {
    for (out, byte) in merged.iter_mut().zip(registers(value.as_ref())?) {
      *out = (*out).max(byte);
    }
  }
  Ok(hex::encode(merged))
}

pub fn estimate_hll_cardinality(value: &str) -> Result<f64, RelayCountResponseError> {
  let registers = registers(value)?;
  let m = registers.len() as f64;
  let denominator: f64 = registers.iter().map(|&r| 2.0_f64.powi(-i32::from(r))).sum();
  let raw = (0.7213 / (1.0 + 1.079 / m)) * m * m / denominator;
  let zeros = registers.iter().filter(|&&r| r == 0).count();
  // Small populations need linear counting to avoid the raw estimator's bias.
  Ok(if raw <= 2.5 * m && zeros != 0 {
    m * (m / zeros as f64).ln()
  } else {
    raw
  })
}

#[cfg(test)]
mod tests {
  use super::*;
  use RelayCountResponseError::*;

  #[test]
  fn merge_uses_the_maximum_register_and_normalizes_hex() {
    let a = "010003".to_owned() + &"00".repeat(253);
    let b = "0002AB".to_owned() + &"00".repeat(253);
    assert_eq!(
      merge_hll_registers(vec![&a, &b]).unwrap(),
      "0102ab".to_owned() + &"00".repeat(253)
    );
    assert_eq!(merge_hll_registers([b.clone()]).unwrap(), b.to_lowercase());
    assert_eq!(
      merge_hll_registers(Vec::<&String>::new()),
      Err(EmptySketches)
    );
    for malformed in [
      String::new(),
      "0".repeat(511),
      "0".repeat(513),
      "0".repeat(16384),
      "Ａ".repeat(512),
      "0".repeat(511) + "G",
      "0".repeat(511) + "\n",
      "0".repeat(508) + "💜",
    ] {
      assert_eq!(estimate_hll_cardinality(&malformed), Err(InvalidHll));
      assert_eq!(merge_hll_registers(vec![&a, &malformed]), Err(InvalidHll));
      assert_eq!(merge_hll_registers(vec![&malformed]), Err(InvalidHll));
    }
  }

  #[test]
  fn raw_and_small_populations_match_the_reference_sketches() {
    for (hll, expected) in [
      ("00".repeat(256), 0.0),
      ("01".to_owned() + &"00".repeat(255), 1.0019582262108966),
      ("01".repeat(128) + &"00".repeat(128), 177.445678223346),
      ("01".repeat(256), 367.7555677437675),
      ("02".repeat(256), 735.511135487535),
    ] {
      assert!((estimate_hll_cardinality(&hll).unwrap() - expected).abs() < 1e-10);
    }
  }
}
