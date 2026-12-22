use super::{KehtoError, KehtoResult, Value, field, json, parse};
use crate::helpers::{self, DecodeResult, Nip19Bech32};
use bech32::{Hrp, primitives::decode::CheckedHrpstring};

const UNSUPPORTED: KehtoError = KehtoError::Invalid("unsupported NIP-19 type");
const INVALID_RELAY: KehtoError = KehtoError::Invalid("invalid nrelay value");

pub(super) fn encode(input: &Value) -> KehtoResult<Value> {
  let kind = input["type"]
    .as_str()
    .ok_or(KehtoError::Invalid("invalid input"))?;
  let value = match kind {
    "npub" => helpers::npub_encode(field(input, "hex")?),
    "note" => helpers::note_encode(field(input, "hex")?),
    "nprofile" => helpers::nprofile_encode(&parse(input)?),
    "naddr" => helpers::naddr_encode(&parse(input)?),
    "nevent" => {
      // The SDK calls this field eventId. Nostr pointers call it id.
      let mut pointer = input.clone();
      pointer["id"] = input["eventId"].clone();
      helpers::nevent_encode(&parse(&pointer)?)
    }
    // Kehto's nrelay payload is a UTF-8 string without a TLV wrapper.
    "nrelay" => bech32::encode::<Nip19Bech32>(
      Hrp::parse_unchecked("nrelay"),
      field(input, "relay")?.as_bytes(),
    )
    .ok(),
    _ => return Err(UNSUPPORTED),
  }
  .ok_or(KehtoError::Invalid("NIP-19 encode failed"))?;
  Ok(json!({"value":value,"nip19Type":kind}))
}

pub(super) fn decode(value: &Value) -> KehtoResult<Value> {
  let value = value.as_str().ok_or(KehtoError::Invalid("invalid value"))?;
  if let Some(("nrelay", _)) = value.rsplit_once('1') {
    let decoded = CheckedHrpstring::new::<Nip19Bech32>(value).map_err(|_| INVALID_RELAY)?;
    decoded
      .validate_segwit_padding()
      .map_err(|_| INVALID_RELAY)?;
    let bytes = decoded.byte_iter().collect::<Vec<_>>();
    return Ok(json!({"nip19Type":"nrelay","relay":String::from_utf8_lossy(&bytes)}));
  }
  let pointer =
    helpers::decode_pointer(value).ok_or(KehtoError::Invalid("NIP-19 decode failed"))?;
  Ok(match pointer {
    DecodeResult::Nsec(_) => return Err(UNSUPPORTED),
    DecodeResult::Npub(key) => json!({"nip19Type":"npub","hex":key}),
    DecodeResult::Note(id) => json!({"nip19Type":"note","hex":id}),
    DecodeResult::Nprofile(profile) => {
      json!({"nip19Type":"nprofile","pubkey":profile.pubkey,"relays":profile.relays})
    }
    DecodeResult::Naddr(address) => json!({
      "nip19Type":"naddr","identifier":address.identifier,"pubkey":address.pubkey,
      "kind":address.kind,"relays":address.relays
    }),
    DecodeResult::Nevent(event) => {
      let mut data = json!({"nip19Type":"nevent","eventId":event.id,"relays":event.relays});
      if let Some(kind) = event.kind {
        data["kind"] = json!(kind);
      }
      if let Some(author) = event.author {
        data["author"] = json!(author);
      }
      data
    }
  })
}
