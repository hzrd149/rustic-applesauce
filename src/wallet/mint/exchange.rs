use std::collections::{HashMap, HashSet};

use ::cashu::{
  Amount, BlindSignature, CheckStateResponse, PreMintSecrets, Proof, SecretKey, State,
  dhke::hash_to_curve,
};
use nostr::SecretKey as PrivateKey;
use rand::seq::SliceRandom;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{
  CashuWallet, INVALID_PROOF, MINT_RESPONSE, StoredProof, Token, WalletError, WalletResult, amount,
  normalize_mint_url, outputs::messages, parse,
};
use crate::wallet::sum_proofs;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct MeltQuote {
  pub quote: String,
  #[serde(deserialize_with = "amount")]
  pub amount: u64,
  #[serde(deserialize_with = "amount")]
  pub fee_reserve: u64,
  pub unit: String,
  #[serde(default)]
  pub state: String,
  pub expiry: Option<u64>,
  pub payment_preimage: Option<String>,
  #[serde(flatten)]
  pub extra: serde_json::Map<String, Value>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MeltResponse {
  pub quote: MeltQuote,
  pub change: Vec<StoredProof>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SendOptions {
  pub include_fees: bool,
  pub p2pk: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SentProofs {
  pub keep: Vec<StoredProof>,
  pub send: Vec<StoredProof>,
}

#[derive(Deserialize)]
struct Swap {
  signatures: Vec<BlindSignature>,
}

#[derive(Deserialize)]
struct Melt {
  #[serde(default)]
  change: Option<Vec<BlindSignature>>,
  #[serde(flatten)]
  quote: MeltQuote,
}

const OVERFLOW: WalletError = WalletError::Invalid("amount overflow");

fn proof_point(secret: &str) -> WalletResult<::cashu::PublicKey> {
  if secret.is_empty() {
    return Err(INVALID_PROOF);
  }
  hash_to_curve(secret.as_bytes()).map_err(|_| INVALID_PROOF)
}

fn authorize(input: &mut Proof, private_key: Option<&PrivateKey>) -> WalletResult<()> {
  let signature = match private_key {
    Some(key) => SecretKey::from_slice(key.as_secret_bytes())
      .map_err(|_| INVALID_PROOF)
      .and_then(|key| input.sign_p2pk(key).map_err(|_| INVALID_PROOF)),
    None => Ok(()),
  };
  signature.and_then(|()| {
    input
      .verify_p2pk()
      .map_err(|_| WalletError::Invalid("P2PK proof requires its matching private key"))
  })
}

impl CashuWallet {
  pub async fn check_proofs_states(&self, proofs: &[StoredProof]) -> WalletResult<Vec<State>> {
    if proofs.is_empty() {
      return Ok(vec![]);
    }
    let ys = proofs
      .iter()
      .map(|proof| proof_point(&proof.secret))
      .collect::<WalletResult<Vec<_>>>()?;
    let result: CheckStateResponse = parse(
      self
        .transport
        .request("checkstate", Some(json!({"Ys":ys})))
        .await?,
    )?;
    let by_id: HashMap<_, _> = result
      .states
      .into_iter()
      .map(|state| (state.y, state.state))
      .collect();
    ys.iter()
      .map(|key| by_id.get(key).copied().ok_or(MINT_RESPONSE))
      .collect()
  }
  async fn inputs(
    &self,
    proofs: &[StoredProof],
    private_key: Option<&PrivateKey>,
  ) -> WalletResult<(Vec<Proof>, u64)> {
    if proofs.is_empty() {
      return Err(INVALID_PROOF);
    }
    let mut inputs = Vec::with_capacity(proofs.len());
    let mut unique = HashSet::new();
    let mut fee = 0u64;
    for proof in proofs {
      if proof
        .extra
        .keys()
        .any(|key| matches!(key.as_str(), "secret" | "amount" | "id" | "C"))
      {
        return Err(INVALID_PROOF);
      }
      let mut input: Proof = parse(json!(proof))?;
      if !unique.insert(proof_point(&proof.secret)?) {
        return Err(INVALID_PROOF);
      }
      let keyset = self.keyset(input.keyset_id)?;
      fee = fee.checked_add(keyset.input_fee_ppk).ok_or(OVERFLOW)?;
      if input.dleq.is_some() {
        let keys = self.ensure_keys(input.keyset_id).await?;
        let key = keys.keys.amount_key(input.amount).ok_or(INVALID_PROOF)?;
        input.verify_dleq(key).map_err(|_| INVALID_PROOF)?;
        // Never send the blinding factor back to the mint.
        input.dleq = None;
      }
      if input.secret.is_p2pk() {
        authorize(&mut input, private_key)?;
      }
      inputs.push(input);
    }
    Ok((inputs, fee.div_ceil(1000)))
  }

  async fn swap(
    &self,
    inputs: Vec<Proof>,
    send: u64,
    keep: u64,
    p2pk: Option<&str>,
  ) -> WalletResult<SentProofs> {
    let mut outputs = self.outputs(send, p2pk)?;
    let sent: HashSet<_> = outputs
      .iter()
      .map(|out| out.blinded_message.blinded_secret)
      .collect();
    outputs.extend(self.outputs(keep, None)?);
    if outputs.is_empty() {
      return Err(WalletError::InsufficientFunds);
    }
    // Do not leak which outputs are payment and which are change.
    outputs.shuffle(&mut rand::thread_rng());
    let order: Vec<_> = outputs
      .iter()
      .map(|output| sent.contains(&output.blinded_message.blinded_secret))
      .collect();
    let response: Swap = parse(
      self
        .transport
        .request(
          "swap",
          Some(json!({"inputs":inputs,"outputs":messages(&outputs)})),
        )
        .await?,
    )?;
    let proofs = self.proofs_for(outputs, response.signatures).await?;
    let mut result = SentProofs::default();
    for (send, proof) in order.into_iter().zip(proofs) {
      if send {
        result.send.push(proof);
      } else {
        result.keep.push(proof);
      }
    }
    Ok(result)
  }
  pub async fn receive(
    &self,
    token: &Token,
    key: Option<&PrivateKey>,
  ) -> WalletResult<Vec<StoredProof>> {
    self
      .receive_with_fee(token, key)
      .await
      .map(|(proofs, _)| proofs)
  }
  pub(in crate::wallet) async fn receive_with_fee(
    &self,
    token: &Token,
    key: Option<&PrivateKey>,
  ) -> WalletResult<(Vec<StoredProof>, u64)> {
    if normalize_mint_url(&token.mint)? != self.mint || token.unit != "sat" {
      return Err(WalletError::Invalid("token mint or unit"));
    }
    let total = token.total()?;
    let (inputs, fees) = self.inputs(&token.proofs, key).await?;
    let amount = total
      .checked_sub(fees)
      .ok_or(WalletError::InsufficientFunds)?;
    Ok((self.swap(inputs, amount, 0, None).await?.send, fees))
  }

  pub async fn send(
    &self,
    amount: u64,
    proofs: &[StoredProof],
    options: SendOptions,
  ) -> WalletResult<SentProofs> {
    if amount == 0 {
      return Err(WalletError::Invalid("send amount"));
    }
    let (inputs, fees) = self.inputs(proofs, None).await?;
    let total = sum_proofs(proofs)?;
    if options.p2pk.is_none() && !options.include_fees {
      let mut direct = SentProofs::default();
      let mut sorted = proofs.to_vec();
      sorted.sort_by_key(|proof| std::cmp::Reverse(proof.amount));
      let mut left = amount;
      for proof in sorted {
        if proof.amount <= left {
          left -= proof.amount;
          direct.send.push(proof);
        } else {
          direct.keep.push(proof);
        }
      }
      if left == 0 {
        return Ok(direct);
      }
    }
    let mut send = amount;
    if options.include_fees {
      // The number of outputs can change after the fee is added.
      loop {
        let n = self.split_count(send)?;
        let fee = n
          .checked_mul(self.active.input_fee_ppk)
          .ok_or(OVERFLOW)?
          .div_ceil(1000);
        let target = amount.checked_add(fee).ok_or(OVERFLOW)?;
        if send >= target {
          break;
        }
        send = target;
      }
    }
    let keep = total
      .checked_sub(fees)
      .and_then(|n| n.checked_sub(send))
      .ok_or(WalletError::InsufficientFunds)?;
    self.swap(inputs, send, keep, options.p2pk.as_deref()).await
  }
  pub async fn create_melt_quote(&self, invoice: &str) -> WalletResult<MeltQuote> {
    let quote: MeltQuote = parse(
      self
        .transport
        .request(
          "melt/quote/bolt11",
          Some(json!({"request":invoice,"unit":"sat"})),
        )
        .await?,
    )?;
    if quote.unit != "sat" || quote.quote.is_empty() || quote.amount == 0 {
      return Err(MINT_RESPONSE);
    }
    Ok(quote)
  }
  fn melt_outputs(
    &self,
    quote: &MeltQuote,
    total: u64,
    fee: u64,
  ) -> WalletResult<(u64, PreMintSecrets)> {
    let reserve = total
      .checked_sub(fee)
      .and_then(|n| n.checked_sub(quote.amount))
      .ok_or(WalletError::InsufficientFunds)?;
    if quote.unit != "sat" || reserve < quote.fee_reserve {
      return Err(WalletError::InsufficientFunds);
    }
    PreMintSecrets::blank(self.active.id, Amount::from(reserve))
      .map(|blanks| (reserve, blanks))
      .map_err(|_| MINT_RESPONSE)
  }
  pub async fn melt_proofs(
    &self,
    quote: &MeltQuote,
    proofs: &[StoredProof],
  ) -> WalletResult<MeltResponse> {
    let (inputs, fee) = self.inputs(proofs, None).await?;
    let total = sum_proofs(proofs)?;
    let (reserve, blanks) = self.melt_outputs(quote, total, fee)?;
    let body = json!({"quote":quote.quote,"inputs":inputs,"outputs":blanks.blinded_messages()});
    let result: Melt = parse(self.transport.request("melt/bolt11", Some(body)).await?)?;
    if result.quote.state != "PAID"
      || result.quote.quote != quote.quote
      || result.quote.unit != quote.unit
      || result.quote.amount != quote.amount
    {
      return Err(WalletError::Mint("unexpected melt result"));
    }
    let promises = result.change.unwrap_or_default();
    let mut outputs = blanks.secrets;
    outputs.truncate(promises.len());
    let change = self.proofs_for(outputs, promises).await?;
    if change
      .iter()
      .map(|proof| u128::from(proof.amount))
      .sum::<u128>()
      > u128::from(reserve)
    {
      return Err(MINT_RESPONSE);
    }
    Ok(MeltResponse {
      quote: result.quote,
      change,
    })
  }
}
