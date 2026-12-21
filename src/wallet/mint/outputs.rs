use std::collections::{HashMap, HashSet};

use ::cashu::{
  Amount, BlindSignature, BlindedMessage, Id, PreMint, PreMintSecrets, PublicKey, RestoreResponse,
  SecretKey, SpendingConditions,
  amount::{FeeAndAmounts, SplitTarget},
  dhke::{blind_message, construct_proofs},
  secret::Secret,
};
use num_bigint::BigUint;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use zeroize::{Zeroize, Zeroizing};

use super::{
  BAD_SIGNATURE, CashuWallet, INVALID_OUTPUT, INVALID_PROOF, MINT_RESPONSE, MintQuote,
  MintQuoteState, StoredProof, WalletError, WalletResult, amount, decimal, parse,
};

#[derive(Clone, Serialize, Deserialize)]
pub struct StoredBlindedMessage {
  pub id: Id,
  #[serde(rename = "B_")]
  pub blinded_secret: PublicKey,
  #[serde(deserialize_with = "amount", serialize_with = "decimal")]
  pub amount: u64,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SerializedOutputData {
  pub blinded_message: StoredBlindedMessage,
  pub secret: String,
  pub blinding_factor: String,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub ephemeral_e: Option<String>,
}
impl Drop for SerializedOutputData {
  fn drop(&mut self) {
    self.secret.zeroize();
    self.blinding_factor.zeroize();
  }
}

impl From<&PreMint> for SerializedOutputData {
  fn from(value: &PreMint) -> Self {
    let blinded = &value.blinded_message;
    Self {
      blinded_message: StoredBlindedMessage {
        id: blinded.keyset_id,
        blinded_secret: blinded.blinded_secret,
        amount: blinded.amount.to_u64(),
      },
      secret: hex::encode(value.secret.as_bytes()),
      blinding_factor: BigUint::from_bytes_be(value.r.as_secret_bytes()).to_str_radix(10),
      ephemeral_e: None,
    }
  }
}

impl SerializedOutputData {
  fn restore(&self) -> WalletResult<PreMint> {
    if self.blinding_factor.len() > 78
      || self.blinding_factor.starts_with('0')
      || !self.blinding_factor.bytes().all(|b| b.is_ascii_digit())
      || self.secret.is_empty()
    {
      return Err(INVALID_OUTPUT);
    }
    let n = BigUint::parse_bytes(self.blinding_factor.as_bytes(), 10).ok_or(INVALID_OUTPUT)?;
    let bytes = Zeroizing::new(n.to_bytes_be());
    let mut factor = Zeroizing::new([0u8; 32]);
    let offset = 32usize.checked_sub(bytes.len()).ok_or(INVALID_OUTPUT)?;
    factor[offset..].copy_from_slice(&bytes);
    let r = SecretKey::from_slice(factor.as_ref()).map_err(|_| INVALID_OUTPUT)?;
    let secret = Secret::new(
      String::from_utf8(hex::decode(&self.secret).map_err(|_| INVALID_OUTPUT)?)
        .map_err(|_| INVALID_OUTPUT)?,
    );
    let stored = &self.blinded_message;
    blind_message(secret.as_bytes(), Some(r))
      .map_err(|_| INVALID_OUTPUT)
      .and_then(|(blinded, r)| {
        if blinded != stored.blinded_secret {
          return Err(INVALID_OUTPUT);
        }
        let amount = Amount::from(stored.amount);
        Ok(PreMint {
          blinded_message: BlindedMessage::new(amount, stored.id, blinded),
          r,
          secret,
          amount,
          derivation_index: None,
        })
      })
  }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MintPreview {
  pub method: String,
  pub quote: MintQuote,
  pub payload: Value,
  pub keyset_id: Id,
  pub output_data: Vec<SerializedOutputData>,
}

impl MintPreview {
  pub(in crate::wallet) fn outputs(
    &self,
    quote: &MintQuote,
    p2pk: Option<&str>,
  ) -> WalletResult<Vec<PreMint>> {
    self.quote.validate(&quote.quote, quote.amount)?;
    if self.method != "bolt11"
      || self.payload["quote"] != quote.quote
      || self.output_data.is_empty()
      || self.output_data.len() > MAX_OUTPUTS
    {
      return Err(INVALID_OUTPUT);
    }
    let mut total = 0u64;
    let mut seen = HashSet::new();
    let mut prepared = Vec::with_capacity(self.output_data.len());
    for record in &self.output_data {
      let message = &record.blinded_message;
      if message.id != self.keyset_id
        || !seen.insert(message.blinded_secret)
        || record.ephemeral_e.is_some()
      {
        return Err(INVALID_OUTPUT);
      }
      total = total.checked_add(message.amount).ok_or(INVALID_OUTPUT)?;
      let output = record.restore()?;
      if let Some(key) = p2pk {
        let lock =
          ::cashu::Nut10Secret::try_from(output.secret.clone()).map_err(|_| INVALID_OUTPUT)?;
        if lock.kind() != ::cashu::Kind::P2PK || lock.secret_data().data() != key {
          return Err(INVALID_OUTPUT);
        }
      }
      prepared.push(output);
    }
    if total != quote.amount {
      return Err(INVALID_OUTPUT);
    }
    Ok(prepared)
  }
}

const MAX_OUTPUTS: usize = 4096;

pub(in crate::wallet) fn p2pk_condition(pubkey: &str) -> WalletResult<SpendingConditions> {
  let key = PublicKey::from_hex(pubkey).map_err(|_| WalletError::Invalid("P2PK pubkey"))?;
  Ok(SpendingConditions::new_p2pk(key, None))
}

#[derive(Deserialize)]
struct Signatures {
  signatures: Vec<BlindSignature>,
}

fn unblind(
  output: PreMint,
  signature: BlindSignature,
  keys: &::cashu::Keys,
) -> WalletResult<Vec<StoredProof>> {
  let key = keys.amount_key(signature.amount).ok_or(INVALID_PROOF)?;
  if signature.dleq.is_some() {
    signature
      .verify_dleq(key, output.blinded_message.blinded_secret)
      .map_err(|_| BAD_SIGNATURE)?;
  }
  construct_proofs(vec![signature], vec![output.r], vec![output.secret], keys)
    .map_err(|_| BAD_SIGNATURE)
    .and_then(|batch| parse(json!(batch)))
}

impl CashuWallet {
  fn denominations(&self) -> FeeAndAmounts {
    (
      self.active.input_fee_ppk,
      self
        .active
        .keys
        .iter()
        .map(|(amount, _)| amount.to_u64())
        .collect(),
    )
      .into()
  }
  pub(super) fn split_count(&self, amount: u64) -> WalletResult<u64> {
    // Check the allocation bound before asking the library to generate
    // secrets. A mint may offer a tiny maximum denomination.
    let mut remaining = amount;
    let mut count = 0;
    for value in self.active.keys.keys().keys().rev() {
      let denomination = value.to_u64();
      if denomination == 0 {
        return Err(INVALID_OUTPUT);
      }
      count += remaining / denomination;
      remaining %= denomination;
    }
    if remaining > 0 || count > MAX_OUTPUTS as u64 {
      return Err(INVALID_OUTPUT);
    }
    Ok(count)
  }
  pub(super) fn outputs(&self, amount: u64, p2pk: Option<&str>) -> WalletResult<Vec<PreMint>> {
    self.split_count(amount)?;
    let fees = self.denominations();
    let keyset = self.active.id;
    let amount = Amount::from(amount);
    let target = SplitTarget::None;
    match p2pk {
      Some(key) => {
        PreMintSecrets::with_conditions(keyset, amount, &target, &p2pk_condition(key)?, &fees)
      }
      None => PreMintSecrets::random(keyset, amount, &target, &fees),
    }
    .map(|outputs| outputs.secrets)
    .map_err(|_| INVALID_OUTPUT)
  }

  pub fn prepare_mint(&self, quote: &MintQuote, p2pk: Option<&str>) -> WalletResult<MintPreview> {
    quote.validate(&quote.quote, quote.amount)?;
    let outputs = self.outputs(quote.amount, p2pk)?;
    Ok(MintPreview {
      method: "bolt11".into(),
      quote: quote.clone(),
      payload: json!({"quote":quote.quote}),
      keyset_id: self.active.id,
      output_data: outputs.iter().map(SerializedOutputData::from).collect(),
    })
  }
  pub async fn complete_mint(
    &self,
    preview: &MintPreview,
    p2pk: Option<&str>,
  ) -> WalletResult<Vec<StoredProof>> {
    let outputs = preview.outputs(&preview.quote, p2pk)?;
    self.ensure_keys(preview.keyset_id).await?;
    let mut payload = preview.payload.clone();
    payload["outputs"] = json!(messages(&outputs));
    let response: Signatures = parse(self.transport.request("mint/bolt11", Some(payload)).await?)?;
    self.proofs_for(outputs, response.signatures).await
  }
  pub async fn restore_mint(
    &self,
    preview: &MintPreview,
    p2pk: Option<&str>,
  ) -> WalletResult<Vec<StoredProof>> {
    let outputs = preview.outputs(&preview.quote, p2pk)?;
    let payload = json!({"outputs":messages(&outputs)});
    let response: RestoreResponse = parse(self.transport.request("restore", Some(payload)).await?)?;
    if response.outputs.len() != outputs.len() || response.signatures.len() != outputs.len() {
      return Err(MINT_RESPONSE);
    }
    let mut expected: HashMap<_, _> = outputs
      .into_iter()
      .map(|p| (p.blinded_message.blinded_secret, p))
      .collect();
    let mut ordered = Vec::with_capacity(response.outputs.len());
    for output in response.outputs {
      ordered.push(
        expected
          .remove(&output.blinded_secret)
          .ok_or(INVALID_OUTPUT)?,
      );
    }
    self.proofs_for(ordered, response.signatures).await
  }
  pub async fn mint_proofs(
    &self,
    amount: u64,
    quote: &MintQuote,
    p2pk: Option<&str>,
  ) -> WalletResult<Vec<StoredProof>> {
    quote.validate(&quote.quote, amount)?;
    if quote.state == MintQuoteState::Issued {
      return Err(WalletError::Mint("quote already issued"));
    }
    self
      .complete_mint(&self.prepare_mint(quote, p2pk)?, p2pk)
      .await
  }

  pub(super) async fn proofs_for(
    &self,
    outputs: Vec<PreMint>,
    signatures: Vec<BlindSignature>,
  ) -> WalletResult<Vec<StoredProof>> {
    if outputs.len() != signatures.len() {
      return Err(BAD_SIGNATURE);
    }
    let mut proofs = Vec::with_capacity(outputs.len());
    for (output, signature) in outputs.into_iter().zip(signatures) {
      let message = &output.blinded_message;
      if (message.amount != Amount::ZERO && message.amount != signature.amount)
        || message.keyset_id != signature.keyset_id
      {
        return Err(BAD_SIGNATURE);
      }
      let keyset = self.ensure_keys(message.keyset_id).await?;
      proofs.extend(unblind(output, signature, &keyset.keys)?);
    }
    Ok(proofs)
  }
}

pub(super) fn messages(outputs: &[PreMint]) -> Vec<BlindedMessage> {
  outputs.iter().map(|p| p.blinded_message.clone()).collect()
}
