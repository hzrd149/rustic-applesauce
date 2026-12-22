use std::{collections::HashSet, future::Future, ops::Deref, sync::Arc, time::Duration};

use futures_util::future::BoxFuture;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use crate::{
  Event,
  signers::{Signer, verify_event},
};

use super::{
  CashuWallet, CashuWalletProvider, Couch, HistoryContent, HistoryDirection, MintPreview,
  MintQuote, MintQuoteState, NUTZAP_KIND, NutzapFactory, RecoveryStore, Token, WALLET_HISTORY_KIND,
  WALLET_TOKEN_KIND, WalletError, WalletHistoryFactory, WalletResult, WalletTokenFactory,
  get_proof_p2pk_pubkey, mint::p2pk_condition, normalize_mint_url, save_recovery,
  storage::StoredToken, token_identity, with_recovery_lock,
};

const BAD_RECORD: WalletError = WalletError::Invalid("mint recovery record");
const CONFLICT: WalletError = WalletError::Invalid("quote belongs to another operation");
const NO_RESTORE: WalletError = WalletError::Mint("NUT-09 recovery is unavailable");
const COMPONENT: &AsciiSet = &NON_ALPHANUMERIC
  .remove(b'-')
  .remove(b'.')
  .remove(b'_')
  .remove(b'!')
  .remove(b'~')
  .remove(b'*')
  .remove(b'\'')
  .remove(b'(')
  .remove(b')');

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct MintNutzap {
  pub recipient: String,
  pub p2pk: String,
  pub relays: Vec<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub comment: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub event: Option<Event>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrepareMintOptions {
  pub mint: String,
  pub amount: u64,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub description: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub nutzap: Option<MintNutzap>,
}
impl PrepareMintOptions {
  fn validate(&self) -> WalletResult<()> {
    normalize_mint_url(&self.mint)?;
    if self.amount == 0 || self.amount > (1 << 53) - 1 {
      return Err(WalletError::Invalid("mint amount"));
    }
    if let Some(zap) = &self.nutzap {
      if zap.recipient.is_empty()
        || zap
          .event
          .as_ref()
          .is_some_and(|e| e.pubkey != zap.recipient)
      {
        return Err(WalletError::Invalid("nutzap recipient"));
      }
      p2pk_condition(&zap.p2pk)?;
    }
    Ok(())
  }
  fn p2pk(&self) -> Option<&str> {
    self.nutzap.as_ref().map(|zap| zap.p2pk.as_str())
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MintStage {
  Quote,
  Outputs,
  Proofs,
  Events,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingMint {
  pub id: String,
  pub owner: String,
  pub quote: MintQuote,
  pub stage: MintStage,
  #[serde(flatten)]
  pub input: PrepareMintOptions,
}
impl Deref for PendingMint {
  type Target = PrepareMintOptions;
  fn deref(&self) -> &Self::Target {
    &self.input
  }
}

type Callback<T> = Arc<dyn Fn(T) -> BoxFuture<'static, WalletResult<()>> + Send + Sync>;
type Publish =
  Arc<dyn Fn(Event, Option<Vec<String>>) -> BoxFuture<'static, WalletResult<()>> + Send + Sync>;
type QuoteWait = Arc<
  dyn Fn(String, String, ResumeMintOptions) -> BoxFuture<'static, WalletResult<()>> + Send + Sync,
>;

#[derive(Clone)]
pub struct ResumeMintOptions {
  pub signal: CancellationToken,
  pub timeout: Duration,
  pub on_quote: Option<Callback<MintQuote>>,
}
impl Default for ResumeMintOptions {
  fn default() -> Self {
    Self {
      signal: CancellationToken::new(),
      timeout: Duration::from_secs(60),
      on_quote: None,
    }
  }
}
impl ResumeMintOptions {
  pub fn with_on_quote<F, Fut>(mut self, handler: F) -> Self
  where
    F: Fn(MintQuote) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = WalletResult<()>> + Send + 'static,
  {
    self.on_quote = Some(Arc::new(move |quote| Box::pin(handler(quote))));
    self
  }
  pub(super) fn check(&self) -> WalletResult<()> {
    if self.signal.is_cancelled() {
      Err(WalletError::Cancelled)
    } else {
      Ok(())
    }
  }
}

#[derive(Clone)]
pub struct MintRecoveryOptions {
  pub storage: RecoveryStore,
  pub owner: String,
  pub signer: Arc<dyn Signer>,
  pub publish: Publish,
  pub on_accepted: Option<Arc<dyn Fn(Event) + Send + Sync>>,
  pub wallets: CashuWalletProvider,
  pub wait_for_quote: Option<QuoteWait>,
}
impl MintRecoveryOptions {
  pub fn new<F, Fut>(
    storage: RecoveryStore,
    owner: String,
    signer: Arc<dyn Signer>,
    publish: F,
  ) -> Self
  where
    F: Fn(Event, Option<Vec<String>>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = WalletResult<()>> + Send + 'static,
  {
    Self {
      storage,
      owner,
      signer,
      publish: Arc::new(move |event, relays| Box::pin(publish(event, relays))),
      on_accepted: None,
      wallets: CashuWalletProvider::default(),
      wait_for_quote: None,
    }
  }
}

#[derive(Serialize, Deserialize)]
struct MintRecord {
  version: u8,
  id: String,
  owner: String,
  quote: MintQuote,
  #[serde(flatten)]
  input: PrepareMintOptions,
  #[serde(skip_serializing_if = "Option::is_none")]
  preview: Option<MintPreview>,
  #[serde(skip_serializing_if = "Option::is_none")]
  token: Option<StoredToken>,
  #[serde(skip_serializing_if = "Option::is_none")]
  events: Option<Vec<Event>>,
  #[serde(default, skip_serializing_if = "Vec::is_empty")]
  accepted: Vec<String>,
}

fn operation_id(mint: &str, quote: &str) -> String {
  json!([mint.trim_end_matches('/'), quote]).to_string()
}

impl MintRecord {
  fn metadata(&self) -> PendingMint {
    let stage = if self.events.is_some() {
      MintStage::Events
    } else if self.token.is_some() {
      MintStage::Proofs
    } else if self.preview.is_some() {
      MintStage::Outputs
    } else {
      MintStage::Quote
    };
    PendingMint {
      id: self.id.clone(),
      owner: self.owner.clone(),
      quote: self.quote.clone(),
      input: self.input.clone(),
      stage,
    }
  }
  fn validate_token(&self, token: &Token) -> WalletResult<()> {
    if token.mint != self.input.mint || token.unit != "sat" || token.total()? != self.input.amount {
      return Err(BAD_RECORD);
    }
    let mut secrets = HashSet::new();
    for proof in &token.proofs {
      if proof.secret.is_empty()
        || proof.c.is_empty()
        || proof.id.is_empty()
        || !secrets.insert(proof.secret.as_str())
        || self
          .input
          .p2pk()
          .is_some_and(|key| get_proof_p2pk_pubkey(proof).as_deref() != Some(key))
      {
        return Err(BAD_RECORD);
      }
    }
    Ok(())
  }
  fn validate(&self, owner: &str, id: &str) -> WalletResult<()> {
    if self.version != 1
      || self.id != id
      || self.owner != owner
      || self.id != operation_id(&self.input.mint, &self.quote.quote)
    {
      return Err(BAD_RECORD);
    }
    self.input.validate()?;
    self.quote.validate(&self.quote.quote, self.input.amount)?;
    if let Some(preview) = &self.preview {
      preview.outputs(&self.quote, self.input.p2pk())?;
    }
    if let Some(token) = &self.token {
      self.validate_token(&Token::from(token))?;
    }
    let kinds: &[u64] = if self.input.nutzap.is_some() {
      &[NUTZAP_KIND]
    } else {
      &[WALLET_TOKEN_KIND, WALLET_HISTORY_KIND]
    };
    let mut ids = HashSet::new();
    if let Some(events) = &self.events {
      if self.token.is_none() || events.len() != kinds.len() {
        return Err(BAD_RECORD);
      }
      for (event, kind) in events.iter().zip(kinds) {
        if event.kind != *kind
          || event.pubkey != owner
          || !ids.insert(&event.id)
          || !verify_event(event)
        {
          return Err(BAD_RECORD);
        }
      }
    }
    if self.accepted.iter().any(|id| !ids.contains(id)) {
      return Err(BAD_RECORD);
    }
    Ok(())
  }
}

#[derive(Clone)]
pub struct MintRecovery {
  options: MintRecoveryOptions,
  prefix: String,
}

impl MintRecovery {
  pub fn new(options: MintRecoveryOptions) -> Self {
    let prefix = format!("applesauce-mint:{}:", options.owner);
    Self { options, prefix }
  }
  fn key(&self, id: &str) -> String {
    format!("{}{}", self.prefix, utf8_percent_encode(id, COMPONENT))
  }
  fn read(&self, raw: &str, id: &str) -> WalletResult<MintRecord> {
    let record: MintRecord = serde_json::from_str(raw).map_err(|_| BAD_RECORD)?;
    record.validate(&self.options.owner, id)?;
    Ok(record)
  }
  pub async fn get_pending(&self) -> WalletResult<Vec<PendingMint>> {
    let mut records = vec![];
    for key in self.options.storage.keys().await? {
      if let Some(suffix) = key.strip_prefix(&self.prefix)
        && let Some(raw) = self.options.storage.get_item(&key).await?
      {
        let id = percent_decode_str(suffix)
          .decode_utf8()
          .map_err(|_| BAD_RECORD)?;
        records.push(self.read(&raw, &id)?.metadata());
      }
    }
    Ok(records)
  }

  async fn recovering_wallet(&self, mint: &str) -> WalletResult<Arc<CashuWallet>> {
    let wallet = self.options.wallets.get(mint).await?;
    if !wallet.info.supports(9) {
      return Err(NO_RESTORE);
    }
    Ok(wallet)
  }
  pub async fn prepare(&self, input: PrepareMintOptions) -> WalletResult<PendingMint> {
    input.validate()?;
    self
      .options
      .storage
      .get_item(&format!("{}probe", self.prefix))
      .await?;
    let wallet = self.recovering_wallet(&input.mint).await?;
    let quote = wallet
      .create_mint_quote(input.amount, input.description.as_deref())
      .await?;
    self.adopt_quote(input, quote).await
  }
  pub async fn adopt_quote(
    &self,
    input: PrepareMintOptions,
    quote: MintQuote,
  ) -> WalletResult<PendingMint> {
    input.validate()?;
    quote.validate(&quote.quote, input.amount)?;
    let id = operation_id(&input.mint, &quote.quote);
    let record = MintRecord {
      version: 1,
      id,
      owner: self.options.owner.clone(),
      input,
      quote,
      preview: None,
      token: None,
      events: None,
      accepted: vec![],
    };
    self.insert_record(record, None).await
  }

  async fn insert_record(
    &self,
    record: MintRecord,
    couch: Option<&Couch>,
  ) -> WalletResult<PendingMint> {
    let key = self.key(&record.id);
    let storage = &self.options.storage;
    with_recovery_lock(storage, &key, async {
      let current = storage.get_item(&key).await?;
      let saved = if let Some(current) = &current {
        let saved = self.read(current, &record.id)?;
        if saved.input.amount != record.input.amount || saved.input.nutzap != record.input.nutzap {
          return Err(CONFLICT);
        }
        Some(saved)
      } else {
        None
      };
      if let (Some(couch), Some(token)) = (couch, &record.token) {
        let identity = token_identity(&Token::from(token));
        let couch = couch.pinned()?;
        for entry in couch.get_all().await? {
          if token_identity(&entry) == identity {
            couch.remove(&entry).await?;
          }
        }
        if couch
          .get_all()
          .await?
          .iter()
          .any(|entry| token_identity(entry) == identity)
        {
          return Err(WalletError::Storage);
        }
      }
      if let Some(saved) = saved {
        return Ok(saved.metadata());
      }
      save_recovery(storage, &key, &record).await?;
      Ok(record.metadata())
    })
    .await
  }
  async fn import_legacy(
    &self,
    key: &str,
    source: &RecoveryStore,
    couch: Option<&Couch>,
    mut legacy: Value,
  ) -> WalletResult<PendingMint> {
    let id = operation_id(
      legacy["mint"].as_str().ok_or(BAD_RECORD)?,
      legacy["quote"]["quote"].as_str().ok_or(BAD_RECORD)?,
    );
    if self.options.storage.same_scope(source) && self.key(&id) == key {
      return Err(CONFLICT);
    }
    legacy["version"] = json!(1);
    legacy["id"] = json!(id);
    let record = self.read(&legacy.to_string(), &id)?;
    let pending = self.insert_record(record, couch).await?;
    source.remove_item(key).await?;
    Ok(pending)
  }
  pub async fn import_legacy_deposit(
    &self,
    key: &str,
    couch: &Couch,
    source: Option<&RecoveryStore>,
  ) -> WalletResult<Option<PendingMint>> {
    let source = source.unwrap_or(&self.options.storage);
    with_recovery_lock(source, &format!("legacy:{key}"), async {
      let Some(raw) = source.get_item(key).await? else {
        return Ok(None);
      };
      let legacy: Value = serde_json::from_str(&raw).map_err(|_| BAD_RECORD)?;
      if legacy["owner"] != self.options.owner || !legacy["nutzap"].is_null() {
        return Err(BAD_RECORD);
      }
      self
        .import_legacy(key, source, Some(couch), legacy)
        .await
        .map(Some)
    })
    .await
  }
  pub async fn import_legacy_nutzap<F, Fut>(
    &self,
    key: &str,
    get_relays: F,
    source: Option<&RecoveryStore>,
  ) -> WalletResult<Option<PendingMint>>
  where
    F: FnOnce(String) -> Fut,
    Fut: Future<Output = WalletResult<Vec<String>>>,
  {
    let source = source.unwrap_or(&self.options.storage);
    with_recovery_lock(source, &format!("legacy:{key}"), async {
      let Some(raw) = source.get_item(key).await? else {
        return Ok(None);
      };
      let mut legacy: Value = serde_json::from_str(&raw).map_err(|_| BAD_RECORD)?;
      let recipient = legacy["recipient"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or(BAD_RECORD)?
        .to_owned();
      let p2pk = legacy["p2pk"].as_str().ok_or(BAD_RECORD)?.to_owned();
      let relays = get_relays(recipient.clone()).await?;
      if !legacy["token"].is_null() {
        let token: Token =
          serde_json::from_value(legacy["token"].take()).map_err(|_| BAD_RECORD)?;
        legacy["token"] = json!(StoredToken::from(&token));
      }
      legacy["owner"] = json!(self.options.owner);
      legacy["nutzap"] =
        json!({"recipient":recipient,"p2pk":p2pk,"relays":relays,"comment":legacy["comment"]});
      self
        .import_legacy(key, source, None, legacy)
        .await
        .map(Some)
    })
    .await
  }

  async fn issue(
    &self,
    key: &str,
    record: &mut MintRecord,
    options: &ResumeMintOptions,
  ) -> WalletResult<Token> {
    let wallet = self.recovering_wallet(&record.input.mint).await?;
    let id = &record.quote.quote;
    let mut quote = wallet.check_mint_quote(id).await?;
    if quote.state == MintQuoteState::Unpaid {
      if let Some(wait) = &self.options.wait_for_quote {
        wait(record.input.mint.clone(), id.clone(), options.clone()).await?;
      } else {
        wallet
          .wait_for_mint_quote(id, options.timeout, &options.signal)
          .await?;
      }
      quote = wallet.check_mint_quote(id).await?;
    }
    options.check()?;
    quote.validate(id, record.input.amount)?;
    if quote.state == MintQuoteState::Unpaid {
      return Err(WalletError::Mint("quote is unpaid"));
    }
    let p2pk = record.input.p2pk();
    if record.preview.is_none() {
      if quote.state == MintQuoteState::Issued {
        return Err(WalletError::Mint("quote issued without saved outputs"));
      }
      record.preview = Some(wallet.prepare_mint(&quote, p2pk)?);
      // Persist the blinding factors and exact outputs before making the
      // issuing request. A lost response can then use NUT-09 restore.
      save_recovery(&self.options.storage, key, record).await?;
    }
    let preview = record
      .preview
      .as_ref()
      .expect("the quote has persisted outputs");
    options.check()?;
    let proofs = if quote.state == MintQuoteState::Issued {
      wallet.restore_mint(preview, p2pk).await?
    } else {
      wallet.complete_mint(preview, p2pk).await?
    };
    self
      .save_issued_token(key, record, Token::new(&record.input.mint, proofs))
      .await
  }

  async fn save_issued_token(
    &self,
    key: &str,
    record: &mut MintRecord,
    token: Token,
  ) -> WalletResult<Token> {
    record.validate_token(&token)?;
    record.token = Some(StoredToken::from(&token));
    save_recovery(&self.options.storage, key, record)
      .await
      .map(|()| token)
  }

  async fn sign(&self, record: &MintRecord, token: Token) -> WalletResult<Vec<Event>> {
    let signer = &self.options.signer;
    if signer
      .get_public_key()
      .await
      .map_err(|_| WalletError::Signer)?
      != record.owner
    {
      return Err(WalletError::Signer);
    }
    if let Some(zap) = &record.input.nutzap {
      let factory = if let Some(event) = &zap.event {
        NutzapFactory::for_event(event, token, zap.comment.clone())
      } else {
        NutzapFactory::for_profile(zap.recipient.clone(), token, zap.comment.clone())
      };
      return Ok(vec![
        factory
          .sign_with(signer.clone())
          .await
          .map_err(|_| WalletError::Signer)?,
      ]);
    }
    let event = WalletTokenFactory::create(token, vec![])
      .sign_with(signer.clone())
      .await
      .map_err(|_| WalletError::Signer)?;
    let history = WalletHistoryFactory::create(HistoryContent {
      direction: HistoryDirection::In,
      amount: record.input.amount,
      mint: Some(record.input.mint.clone()),
      created: vec![event.id.clone()],
      fee: None,
    })
    .sign_with(signer.clone())
    .await
    .map_err(|_| WalletError::Signer)?;
    Ok(vec![event, history])
  }

  pub async fn resume(&self, id: &str, options: ResumeMintOptions) -> WalletResult<()> {
    let key = self.key(id);
    let storage = &self.options.storage;
    with_recovery_lock(storage, &key, async {
      options.check()?;
      let raw = storage
        .get_item(&key)
        .await?
        .ok_or(WalletError::Invalid("unknown pending mint"))?;
      let mut record = self.read(&raw, id)?;
      if let Some(notify) = &options.on_quote {
        notify(record.quote.clone()).await?;
      }
      options.check()?;
      let token = match record.token.as_ref() {
        Some(token) => Token::from(token),
        None => self.issue(&key, &mut record, &options).await?,
      };
      options.check()?;
      if record.events.is_none() {
        record.events = Some(self.sign(&record, token).await?);
        record.validate(&self.options.owner, id)?;
        // Signed ids are the publication retry keys. Never publish until the
        // exact signatures and ciphertext have been persisted.
        save_recovery(storage, &key, &record).await?;
      }
      let relays = record.input.nutzap.as_ref().map(|zap| zap.relays.clone());
      for event in record.events.iter().flatten() {
        options.check()?;
        let accepted = record.accepted.contains(&event.id);
        if !accepted {
          (self.options.publish)(event.clone(), relays.clone()).await?;
        }
        if let Some(on_accepted) = &self.options.on_accepted {
          on_accepted(event.clone());
        }
        if !accepted {
          record.accepted.push(event.id.clone());
          save_recovery(storage, &key, &record).await?;
        }
      }
      storage.remove_item(&key).await
    })
    .await
  }
}
#[cfg(test)]
#[path = "recovery_tests.rs"]
mod tests;
