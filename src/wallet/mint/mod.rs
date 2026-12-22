mod exchange;
mod outputs;
#[cfg(test)]
pub(super) mod tests;
mod transport;

use std::{collections::HashMap, future::Future, sync::Arc, time::Duration};

use ::cashu::{CurrencyUnit, Id, KeySet, KeySetInfo};
use futures_util::future::BoxFuture;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize, Serializer, de::DeserializeOwned};
use serde_json::{Map, Value, json};
use tokio::sync::OnceCell;
use tokio_util::sync::CancellationToken;

use super::{StoredProof, Token, WalletError, WalletResult, cashu::amount};

pub use exchange::*;
pub use outputs::*;
pub use transport::*;

const MINT_RESPONSE: WalletError = WalletError::Mint("invalid response");
const QUOTE_MISMATCH: WalletError = WalletError::Mint("quote id, unit or amount mismatch");
const NO_SAT_KEYSET: WalletError = WalletError::Mint("no active sat keyset");
const INVALID_PROOF: WalletError = WalletError::Mint("invalid proof or keyset");
const INVALID_OUTPUT: WalletError = WalletError::Mint("invalid blinded output");
const BAD_SIGNATURE: WalletError = WalletError::Mint("invalid blind signature");

fn parse<T: DeserializeOwned>(value: Value) -> WalletResult<T> {
  serde_json::from_value(value).map_err(|_| MINT_RESPONSE)
}
fn decimal<S: Serializer>(amount: &u64, serializer: S) -> Result<S::Ok, S::Error> {
  serializer.serialize_str(&amount.to_string())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum MintQuoteState {
  Unpaid,
  Paid,
  Issued,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MintQuote {
  pub quote: String,
  pub request: String,
  #[serde(deserialize_with = "amount", serialize_with = "decimal")]
  pub amount: u64,
  pub unit: String,
  pub state: MintQuoteState,
  pub expiry: Option<u64>,
  #[serde(flatten)]
  pub extra: Map<String, Value>,
}
impl MintQuote {
  pub(super) fn validate(&self, id: &str, amount: u64) -> WalletResult<()> {
    if self.quote != id
      || id.is_empty()
      || self.unit != "sat"
      || self.amount != amount
      || amount == 0
    {
      return Err(QUOTE_MISMATCH);
    }
    Ok(())
  }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CashuMintInfo {
  pub pubkey: Option<String>,
  #[serde(default)]
  pub nuts: Map<String, Value>,
  #[serde(flatten)]
  pub metadata: Map<String, Value>,
}
impl CashuMintInfo {
  pub fn supports(&self, nut: u16) -> bool {
    self
      .nuts
      .get(&nut.to_string())
      .and_then(|v| v.get("supported"))
      .is_some_and(|supported| {
        supported
          .as_bool()
          .unwrap_or_else(|| supported.as_array().is_some_and(|v| !v.is_empty()))
      })
  }
}

pub struct CashuWallet {
  pub mint: String,
  pub info: CashuMintInfo,
  transport: Arc<dyn MintTransport>,
  keysets: Vec<KeySetInfo>,
  active: Arc<KeySet>,
  keys: Mutex<HashMap<Id, Arc<KeySet>>>,
}

#[derive(Deserialize)]
struct Keysets<T> {
  keysets: Vec<T>,
}

fn verified_keys(mut keys: KeySet, info: &KeySetInfo) -> WalletResult<Arc<KeySet>> {
  if keys.unit != CurrencyUnit::Sat || keys.id != info.id {
    return Err(INVALID_PROOF);
  }
  keys.input_fee_ppk = info.input_fee_ppk;
  keys.final_expiry = info.final_expiry;
  keys.verify_id().map_err(|_| INVALID_PROOF)?;
  Ok(Arc::new(keys))
}

impl CashuWallet {
  pub async fn load(mint: String) -> WalletResult<Self> {
    let transport = Arc::new(HttpMintTransport::new(&mint)?);
    Self::load_with(&mint, transport).await
  }

  pub async fn load_with(mint: &str, transport: Arc<dyn MintTransport>) -> WalletResult<Self> {
    let mint = normalize_mint_url(mint)?;
    let info = parse(transport.request("info", None).await?)?;
    let Keysets { keysets }: Keysets<KeySetInfo> =
      parse(transport.request("keysets", None).await?)?;
    let selected = keysets
      .iter()
      .filter(|k| k.active && k.unit == CurrencyUnit::Sat)
      .min_by_key(|k| k.input_fee_ppk)
      .ok_or(NO_SAT_KEYSET)?;
    let available: Keysets<KeySet> = parse(transport.request("keys", None).await?)?;
    let key = available
      .keysets
      .into_iter()
      .find(|keys| keys.id == selected.id)
      .ok_or(NO_SAT_KEYSET)?;
    let active = verified_keys(key, selected)?;
    let keys = Mutex::new(HashMap::from([(selected.id, active.clone())]));
    Ok(Self {
      mint,
      info,
      transport,
      keysets,
      active,
      keys,
    })
  }
  pub fn keyset_ids(&self) -> Vec<String> {
    self.keysets.iter().map(|k| k.id.to_string()).collect()
  }
  fn keyset(&self, id: Id) -> WalletResult<&KeySetInfo> {
    self
      .keysets
      .iter()
      .find(|k| k.unit == CurrencyUnit::Sat && k.id == id)
      .ok_or(INVALID_PROOF)
  }
  async fn ensure_keys(&self, id: Id) -> WalletResult<Arc<KeySet>> {
    if let Some(keys) = self.keys.lock().get(&id).cloned() {
      return Ok(keys);
    }
    let info = self.keyset(id)?;
    let response: Keysets<KeySet> =
      parse(self.transport.request(&format!("keys/{id}"), None).await?)?;
    let key = response
      .keysets
      .into_iter()
      .find(|k| k.id == id)
      .ok_or(INVALID_PROOF)?;
    let keys = verified_keys(key, info)?;
    self.keys.lock().insert(id, keys.clone());
    Ok(keys)
  }
  pub async fn create_mint_quote(
    &self,
    amount: u64,
    description: Option<&str>,
  ) -> WalletResult<MintQuote> {
    if amount == 0 {
      return Err(QUOTE_MISMATCH);
    }
    let mut payload = json!({"unit":"sat","amount":amount});
    if let Some(description) = description {
      payload["description"] = json!(description);
    }
    let quote: MintQuote = parse(
      self
        .transport
        .request("mint/quote/bolt11", Some(payload))
        .await?,
    )?;
    quote.validate(&quote.quote, amount)?;
    Ok(quote)
  }
  pub async fn check_mint_quote(&self, id: &str) -> WalletResult<MintQuote> {
    let path = format!("mint/quote/bolt11/{}", path_component(id)?);
    let quote: MintQuote = parse(self.transport.request(&path, None).await?)?;
    quote.validate(id, quote.amount)?;
    Ok(quote)
  }
  pub async fn wait_for_mint_quote(
    &self,
    id: &str,
    timeout: Duration,
    signal: &CancellationToken,
  ) -> WalletResult<()> {
    self
      .wait_for_payment(id, timeout, Duration::from_secs(3), signal)
      .await
      .map(drop)
  }
  pub(super) async fn wait_for_payment(
    &self,
    id: &str,
    timeout: Duration,
    interval: Duration,
    signal: &CancellationToken,
  ) -> WalletResult<MintQuote> {
    let wait = async {
      if self.info.supports(17) {
        self.transport.wait_mint_paid(id).await?;
      }
      let start = tokio::time::Instant::now();
      loop {
        let quote = self.check_mint_quote(id).await?;
        if quote.state != MintQuoteState::Unpaid {
          return Ok(quote);
        }
        if start.elapsed().saturating_add(interval) > timeout {
          return Err(WalletError::Timeout);
        }
        tokio::time::sleep(interval).await;
      }
    };
    tokio::select! {
      biased;
      _=signal.cancelled()=>Err(WalletError::Cancelled),
      result=tokio::time::timeout(timeout,wait)=>result.unwrap_or(Err(WalletError::Timeout)),
    }
  }
}

type Loader =
  Arc<dyn Fn(String) -> BoxFuture<'static, WalletResult<Arc<CashuWallet>>> + Send + Sync>;
type WalletCells = Arc<Mutex<HashMap<String, Arc<OnceCell<Arc<CashuWallet>>>>>>;

#[derive(Clone)]
pub struct CashuWalletProvider {
  load: Loader,
  wallets: WalletCells,
}
impl Default for CashuWalletProvider {
  fn default() -> Self {
    Self::new(CashuWallet::load)
  }
}
impl CashuWalletProvider {
  pub fn new<F, Fut>(load: F) -> Self
  where
    F: Fn(String) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = WalletResult<CashuWallet>> + Send + 'static,
  {
    Self {
      load: Arc::new(move |mint| {
        let task = load(mint);
        Box::pin(async move { task.await.map(Arc::new) })
      }),
      wallets: Default::default(),
    }
  }
  pub async fn get(&self, mint: &str) -> WalletResult<Arc<CashuWallet>> {
    let url = normalize_mint_url(mint)?;
    let entry = self.wallets.lock().entry(url.clone()).or_default().clone();
    let result = entry
      .get_or_try_init(|| async {
        let wallet = (self.load)(url.clone()).await?;
        if wallet.mint != url {
          return Err(WalletError::Invalid("wallet mint mismatch"));
        }
        Ok(wallet)
      })
      .await
      .cloned();
    if result.is_err() {
      // Another waiter may already be retrying this same cell.
      let mut wallets = self.wallets.lock();
      if wallets
        .get(&url)
        .is_some_and(|cell| Arc::ptr_eq(cell, &entry))
        && Arc::strong_count(&entry) == 2
      {
        wallets.remove(&url);
      }
    }
    result
  }
  pub fn retain(&self, mints: &[String]) {
    self.wallets.lock().retain(|url, _| {
      mints
        .iter()
        .any(|mint| normalize_mint_url(mint).as_ref() == Ok(url))
    });
  }
  pub fn clear(&self) {
    self.wallets.lock().clear();
  }
}
