use std::{
  collections::{BTreeMap, HashMap, HashSet, VecDeque},
  sync::Arc,
};

use super::{
  CashuWallet, CashuWalletProvider, MintQuote, MintQuoteState, MintTransport, StoredProof,
  WalletError, WalletResult,
};
use ::cashu::{
  Amount, BlindSignature, BlindedMessage, CurrencyUnit, Id, KeySet, Keys, Proof, SecretKey, State,
  dhke::{sign_message, verify_message},
};
use async_trait::async_trait;
use parking_lot::Mutex;
use serde_json::{Value, json};

pub const MINT: &str = "https://mint.example";

pub struct FakeMint {
  pub keyset: KeySet,
  pub private: BTreeMap<Amount, SecretKey>,
  pub state: Mutex<FakeState>,
}

pub struct FakeState {
  pub calls: Vec<(String, Option<Value>)>,
  pub quote: MintQuote,
  pub nuts: Value,
  pub spent: HashSet<String>,
  pub lose_response: bool,
  pub wait_error: Option<WalletError>,
  pub restore: Option<Value>,
  pub override_responses: HashMap<String, VecDeque<WalletResult<Value>>>,
}

impl FakeMint {
  pub fn new() -> Arc<Self> {
    Self::with_fee(0)
  }
  pub fn with_fee(fee: u64) -> Arc<Self> {
    let private: BTreeMap<_, _> = (0..10u8)
      .map(|i| {
        (
          Amount::from(1u64 << i),
          SecretKey::from_slice(&[i + 1; 32]).unwrap(),
        )
      })
      .collect();
    let keys = Keys::new(
      private
        .iter()
        .map(|(amount, key)| (*amount, key.public_key()))
        .collect(),
    );
    let keyset = KeySet {
      id: Id::v1_from_keys(&keys),
      unit: CurrencyUnit::Sat,
      active: Some(true),
      keys,
      input_fee_ppk: fee,
      final_expiry: None,
    };
    let state = FakeState {
      calls: vec![],
      spent: HashSet::new(),
      lose_response: false,
      wait_error: None,
      restore: None,
      override_responses: HashMap::new(),
      quote: MintQuote {
        quote: "q1".into(),
        amount: 3,
        unit: "sat".into(),
        state: MintQuoteState::Paid,
        expiry: None,
        request: "invoice".into(),
        extra: Default::default(),
      },
      nuts: json!({"9":{"supported":true},"17":{"supported":[{"method":"bolt11","unit":"sat"}]}}),
    };
    Arc::new(Self {
      private,
      keyset,
      state: Mutex::new(state),
    })
  }
  pub fn answer(&self, path: &str, result: WalletResult<Value>) {
    self
      .state
      .lock()
      .override_responses
      .entry(path.into())
      .or_default()
      .push_back(result);
  }
  pub fn count(&self, path: &str) -> usize {
    self
      .state
      .lock()
      .calls
      .iter()
      .filter(|(p, _)| p == path)
      .count()
  }
  pub async fn wallet(self: &Arc<Self>) -> CashuWallet {
    CashuWallet::load_with(MINT, self.clone()).await.unwrap()
  }
  pub fn provider(self: &Arc<Self>) -> CashuWalletProvider {
    let mint = self.clone();
    CashuWalletProvider::new(move |url| {
      let transport = mint.clone();
      async move { CashuWallet::load_with(&url, transport).await }
    })
  }
  pub fn sign(&self, output: &BlindedMessage) -> BlindSignature {
    let key = &self.private[&output.amount];
    let signature = sign_message(key, &output.blinded_secret).unwrap();
    BlindSignature::new(
      output.amount,
      signature,
      self.keyset.id,
      &output.blinded_secret,
      key,
    )
    .unwrap()
  }
  pub fn verify(&self, proofs: Vec<StoredProof>) {
    let proofs: Vec<Proof> = serde_json::from_value(json!(proofs)).unwrap();
    for proof in proofs {
      let private = &self.private[&proof.amount];
      verify_message(private, proof.c, proof.secret.as_bytes()).unwrap();
      proof.verify_dleq(private.public_key()).unwrap();
    }
  }
}

#[async_trait]
impl MintTransport for FakeMint {
  async fn request(&self, path: &str, payload: Option<Value>) -> WalletResult<Value> {
    let mut state = self.state.lock();
    state.calls.push((path.to_owned(), payload.clone()));
    if let Some(result) = state
      .override_responses
      .get_mut(path)
      .and_then(VecDeque::pop_front)
    {
      return result;
    }
    let payload = payload.unwrap_or(Value::Null);
    match path {
      "info" => Ok(json!({"nuts":state.nuts,"pubkey":self.private[&Amount::ONE].public_key()})),
      "keysets" | "keys" => Ok(json!({"keysets":[self.keyset]})),
      "mint/quote/bolt11" => {
        state.quote.amount = payload["amount"].as_u64().unwrap();
        Ok(json!(state.quote))
      }
      "mint/bolt11" | "swap" => {
        if path == "swap" {
          let inputs: Vec<Proof> = serde_json::from_value(payload["inputs"].clone()).unwrap();
          for proof in inputs {
            assert!(proof.dleq.is_none());
            if proof.secret.is_p2pk() {
              proof.verify_p2pk().unwrap();
            }
            verify_message(
              &self.private[&proof.amount],
              proof.c,
              proof.secret.as_bytes(),
            )
            .unwrap();
            state.spent.insert(proof.y().unwrap().to_hex());
          }
        }
        let mut outputs: Vec<BlindedMessage> =
          serde_json::from_value(payload["outputs"].clone()).unwrap();
        let mut signatures = outputs.iter().map(|msg| self.sign(msg)).collect::<Vec<_>>();
        let response = json!({"signatures":signatures});
        if path == "mint/bolt11" {
          state.quote.state = MintQuoteState::Issued;
          outputs.reverse();
          signatures.reverse();
          state.restore = Some(json!({"outputs":outputs,"signatures":signatures}));
          if std::mem::take(&mut state.lose_response) {
            return Err(WalletError::Mint("lost response"));
          }
        }
        Ok(response)
      }
      "restore" => state
        .restore
        .clone()
        .ok_or(WalletError::Mint("missing outputs")),
      "checkstate" => {
        let states = payload["Ys"]
          .as_array()
          .unwrap()
          .iter()
          .rev()
          .map(|y| {
            let status = if state.spent.contains(y.as_str().unwrap()) {
              State::Spent
            } else {
              State::Unspent
            };
            json!({"Y": y, "state": status})
          })
          .collect::<Vec<_>>();
        Ok(json!({"states":states}))
      }
      "melt/quote/bolt11" => {
        Ok(json!({"quote":"melt","unit":"sat","amount":3,"fee_reserve":2,"state":"UNPAID"}))
      }
      "melt/bolt11" => {
        let mut blank: BlindedMessage =
          serde_json::from_value(payload["outputs"][0].clone()).unwrap();
        blank.amount = Amount::ONE;
        Ok(json!({
          "quote": "melt",
          "unit": "sat",
          "amount": 3,
          "fee_reserve": 2,
          "state": "PAID",
          "change": [self.sign(&blank)],
          "payment_preimage": "test",
        }))
      }
      _ => Ok(json!(state.quote)),
    }
  }
  async fn wait_mint_paid(&self, id: &str) -> WalletResult<()> {
    let mut state = self.state.lock();
    if let Some(error) = state.wait_error.take() {
      return Err(error);
    }
    assert_eq!(id, state.quote.quote);
    state.quote.state = MintQuoteState::Paid;
    Ok(())
  }
}
