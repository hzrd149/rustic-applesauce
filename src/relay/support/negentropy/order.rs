use std::collections::HashSet;

use ::negentropy::{FINGERPRINT_SIZE, ID_SIZE, Id};

use super::NegentropyProtocolError as Error;

// Applesauce reads at most eight base-128 bytes and requires a safe JS
// integer. Keep this boundary when reading the range headers below.
fn varint(input: &mut &[u8]) -> Result<u64, Error> {
  let mut number = 0;
  for _ in 0..8 {
    let byte = input.split_off_first().ok_or(Error::Truncated)?;
    number = number * 128 + u64::from(byte & 0x7f);
    if number > (1 << 53) - 1 {
      return Err(Error::VarintTooLarge);
    }
    if byte & 0x80 == 0 {
      return Ok(number);
    }
  }
  Err(Error::VarintTooLong)
}

fn take<'a>(input: &mut &'a [u8], bytes: u64) -> Result<&'a [u8], Error> {
  if bytes > input.len() as u64 {
    return Err(Error::Truncated);
  }
  let (head, tail) = input.split_at(bytes as usize);
  *input = tail;
  Ok(head)
}

// Validate the JS integer boundary before passing a frame to the protocol
// crate. Keep references into the frame for ordering the resulting diff.
pub(super) fn peer_lists(frame: &[u8]) -> Result<Vec<&[[u8; ID_SIZE]]>, Error> {
  let mut input = frame.get(1..).ok_or(Error::Truncated)?;
  let mut lists = Vec::new();
  while !input.is_empty() {
    let _time_delta = varint(&mut input)?;
    let prefix_size = varint(&mut input)?;
    take(&mut input, prefix_size)?;
    match varint(&mut input)? {
      0 => {}
      1 => {
        take(&mut input, FINGERPRINT_SIZE as u64)?;
      }
      2 => {
        let count = varint(&mut input)?;
        let ids = take(&mut input, count * ID_SIZE as u64)?;
        lists.push(ids.as_chunks::<ID_SIZE>().0);
      }
      _ => return Err(Error::InvalidMode),
    }
  }
  Ok(lists)
}

// The negentropy crate computes the difference using a HashSet. JS keeps
// the order of the remote id lists, which determines receive batch order.
pub(super) fn in_wire_order(lists: Vec<&[[u8; ID_SIZE]]>, need: Vec<Id>) -> Vec<String> {
  let mut missing: HashSet<_> = need.into_iter().collect();
  let mut ordered = Vec::with_capacity(missing.len());
  for id in lists.into_iter().flatten() {
    if missing.remove(&Id::from_byte_array(*id)) {
      ordered.push(hex::encode(id));
    }
  }
  ordered
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn range_headers_match_the_typescript_safe_integer_boundary() {
    use crate::relay::support::negentropy::build_storage_vector;
    use crate::store::SyncPair;
    for (wire, expected) in [
      ("00", 0),
      ("01", 1),
      ("02", 2),
      ("7f", 127),
      ("8100", 128),
      ("8200", 256),
      ("ff7f", 16_383),
      ("818000", 16_384),
      ("87ffffff7f", (1 << 31) - 1),
      ("8880808000", 1 << 31),
      ("9080808000", 1 << 32),
      ("ffffffff7f", (1 << 35) - 1),
      ("a08080808000", 1 << 40),
      ("8fffffffffffff7f", (1 << 53) - 1),
    ] {
      let bytes = hex::decode(wire).unwrap();
      let mut input = &bytes[..];
      assert_eq!(varint(&mut input).unwrap(), expected);
      assert!(input.is_empty());
      // The first bounded timestamp of a 32-item inventory is emitted as
      // timestamp + 1. An empty inventory emits the zero end sentinel.
      let items = (0..if expected == 0 { 0 } else { 32 })
        .map(|id| SyncPair {
          id: format!("{id:064x}"),
          created_at: expected - 1,
        })
        .collect::<Vec<_>>();
      let storage = build_storage_vector(&items).unwrap();
      let mut peer = ::negentropy::Negentropy::owned(storage, 0).unwrap();
      let open = peer.initiate().unwrap();
      assert_eq!(&open[1..=bytes.len()], bytes);
    }
    let invalid = SyncPair {
      id: "00".repeat(32),
      created_at: 1 << 53,
    };
    assert!(build_storage_vector(&[invalid]).is_err());
    for raw in ["-1", "1.5", "NaN", "Infinity"] {
      let record = format!(r#"{{"id":"{}","created_at":{raw}}}"#, "00".repeat(32));
      assert!(serde_json::from_str::<SyncPair>(&record).is_err());
    }
    let mut excessive = &[0xff; 10][..];
    assert_eq!(
      varint(&mut excessive).unwrap_err().to_string(),
      "varint too large"
    );
    let mut long = &[0x80; 9][..];
    assert_eq!(
      varint(&mut long).unwrap_err().to_string(),
      "varint too long"
    );
    let mut incomplete = &[0x81][..];
    assert_eq!(
      varint(&mut incomplete).unwrap_err().to_string(),
      "parse ends prematurely"
    );
  }

  #[test]
  fn truncated_range_headers_never_leave_a_partially_ordered_batch() {
    for (mode, payload) in [
      (0, vec![]),
      (1, vec![7; 16]),
      (2, [vec![1], vec![7; 32]].concat()),
    ] {
      let frame = [vec![0x61, 0x81, 0, 1, 0xff, mode], payload].concat();
      for end in (0..frame.len()).filter(|&n| n != 1) {
        let error = peer_lists(&frame[..end]).unwrap_err();
        assert_eq!(error.to_string(), "parse ends prematurely");
      }
      let lists = peer_lists(&frame).unwrap();
      assert!(in_wire_order(lists, vec![]).is_empty());
    }
    let error = peer_lists(&[0x61, 0, 0, 99]).unwrap_err();
    assert_eq!(error.to_string(), "invalid NIP-77 mode");
  }
}
