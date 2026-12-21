use std::time::Duration;
use tokio_util::sync::CancellationToken;

use super::{NutWallet, NutWalletOperation};
use crate::Event;
pub use crate::wallet::helpers::TokenInput;
use crate::wallet::{
  Couch, CouchCleanup, MeltResponse, MintQuote, MintRecovery, PendingMint, PrepareMintOptions,
  RecoveryStore, ResumeMintOptions, SendOptions, Token, WalletError, WalletResult,
  actions::{self, MintOptions, QuoteInput, TokensOperationOptions},
  cashu::{decode_unresolved, resolve_keysets},
  encode_token,
};

#[derive(Clone, Default)]
pub struct Bolt11DepositOptions {
  pub mint: String,
  pub amount: u64,
  pub description: Option<String>,
  pub resume: ResumeMintOptions,
}
pub type DepositOptions = Bolt11DepositOptions;
#[derive(Clone, Debug)]
pub struct Bolt11WithdrawOptions {
  pub mint: String,
  pub invoice: String,
}
pub type WithdrawOptions = Bolt11WithdrawOptions;
pub type Bolt11WithdrawResponse = MeltResponse;

async fn save_outgoing(couch: &Couch, token: &Token) -> WalletResult<(String, CouchCleanup)> {
  // An unsupported encoding must leave the original proofs available for recovery.
  let receipt = couch.store(token).await?;
  encode_token(token).map(|encoded| (encoded, receipt))
}

#[derive(Clone)]
pub struct WaitMintQuoteOptions {
  pub timeout: Duration,
  pub signal: CancellationToken,
  pub interval: Duration,
}
impl Default for WaitMintQuoteOptions {
  fn default() -> Self {
    Self {
      timeout: Duration::MAX,
      signal: CancellationToken::new(),
      interval: Duration::from_secs(3),
    }
  }
}

impl NutWallet {
  fn mint_options(&self) -> MintOptions {
    MintOptions {
      wallet: None,
      couch: Some(self.couch().clone()),
      provider: self.inner.wallets.clone(),
    }
  }
  fn transaction(&self, mint: Option<String>) -> TokensOperationOptions {
    let mut options = TokensOperationOptions::new(self.couch().clone());
    options.mint = mint;
    options.provider = self.inner.wallets.clone();
    options.create_delete_events = self.use_delete_events();
    options
  }
  pub async fn send_token(&self, amount: u64, mint: Option<String>) -> WalletResult<String> {
    self
      .track(NutWalletOperation::Send, async {
        let _guard = self.inner.spending.lock().await;
        let result = self.send(amount, mint).await;
        self.refresh_couch().await;
        result
      })
      .await
  }
  async fn send(&self, amount: u64, mint: Option<String>) -> WalletResult<String> {
    // Both receipts must refer to the same account, even if a callback
    // switches the application's active profile while the mint is working.
    let couch = self.couch().pinned()?;
    let mut options = self.transaction(mint);
    options.couch = couch.clone();
    if let Some(mint) = &options.mint {
      options.wallet = Some(self.inner.wallets.get(mint).await?);
    }
    let (selection, pending) =
      actions::prepare_spend(self.context().await?, amount, options).await?;
    let sent = selection
      .cashu_wallet
      .send(amount, &selection.selected_proofs, SendOptions::default())
      .await?;
    let token = Token::new(selection.mint, sent.send);
    let (encoded, receipt) = save_outgoing(&couch, &token).await?;
    pending.finish(sent.keep).await?;
    receipt.clear().await?;
    Ok(encoded)
  }
  pub async fn receive_token(&self, input: impl Into<TokenInput>) -> WalletResult<()> {
    self.receive(input.into()).await
  }
  async fn receive(&self, input: TokenInput) -> WalletResult<()> {
    self
      .track(NutWalletOperation::Receive, async {
        let (token, encoded) = match input {
          TokenInput::Encoded(text) => (decode_unresolved(&text)?, true),
          TokenInput::Decoded(token) => (token, false),
        };
        if token.unit != "sat" {
          return Err(WalletError::Invalid("only sat tokens are supported"));
        }
        let mut options = self.mint_options().pinned()?;
        let wallet = self.inner.wallets.get(&token.mint).await?;
        let token = if encoded {
          resolve_keysets(token, &wallet.keyset_ids())?
        } else {
          token
        };
        options.wallet = Some(wallet);
        self
          .run_and_refresh(actions::receive_token(token, true, options))
          .await
      })
      .await
  }
  pub async fn receive_nutzaps(
    &self,
    events: impl Into<actions::OneOrMany<Event>>,
  ) -> WalletResult<()> {
    let action = actions::receive_nutzaps(events, self.mint_options());
    self
      .track(NutWalletOperation::Receive, self.run_and_refresh(action))
      .await
  }
  pub async fn create_mint_quote(
    &self,
    mint: &str,
    amount: u64,
    description: Option<&str>,
  ) -> WalletResult<MintQuote> {
    self
      .track(NutWalletOperation::MintQuote, async {
        if let Some(recovery) = &self.inner.recovery {
          let pending = recovery
            .prepare(PrepareMintOptions {
              mint: mint.into(),
              amount,
              description: description.map(str::to_owned),
              nutzap: None,
            })
            .await?;
          Ok(pending.quote)
        } else {
          self
            .inner
            .wallets
            .get(mint)
            .await?
            .create_mint_quote(amount, description)
            .await
        }
      })
      .await
  }
  pub async fn wait_for_mint_quote(
    &self,
    mint: &str,
    id: &str,
    options: WaitMintQuoteOptions,
  ) -> WalletResult<MintQuote> {
    self
      .inner
      .wallets
      .get(mint)
      .await?
      .wait_for_payment(id, options.timeout, options.interval, &options.signal)
      .await
  }
  pub async fn redeem_mint_quote(
    &self,
    mint: &str,
    amount: u64,
    quote: impl Into<QuoteInput>,
  ) -> WalletResult<()> {
    self.redeem(mint, amount, quote.into()).await
  }
  async fn redeem(&self, mint: &str, amount: u64, quote: QuoteInput) -> WalletResult<()> {
    self
      .track(NutWalletOperation::Mint, async {
        let Some(recovery) = &self.inner.recovery else {
          let action = actions::mint_tokens(mint.into(), amount, quote, self.mint_options());
          return self.run_and_refresh(action).await;
        };
        let id = match quote {
          QuoteInput::Id(id) => id,
          QuoteInput::Quote(quote) => quote.quote,
        };
        let pending = self
          .get_pending_deposits()
          .await?
          .into_iter()
          .find(|saved| saved.mint == mint && saved.quote.quote == id);
        let pending = if let Some(saved) = pending {
          if saved.amount != amount {
            return Err(WalletError::Invalid("saved deposit amount mismatch"));
          }
          saved
        } else {
          let response = self
            .inner
            .wallets
            .get(mint)
            .await?
            .check_mint_quote(&id)
            .await?;
          let options = PrepareMintOptions {
            mint: mint.into(),
            amount,
            ..Default::default()
          };
          recovery.adopt_quote(options, response).await?
        };
        recovery.resume(&pending.id, Default::default()).await
      })
      .await
  }
  pub async fn deposit(&self, options: DepositOptions) -> WalletResult<()> {
    let DepositOptions {
      mint,
      amount,
      description,
      resume,
    } = options;
    resume.check()?;
    if let Some(recovery) = &self.inner.recovery {
      let input = PrepareMintOptions {
        mint,
        amount,
        description,
        nutzap: None,
      };
      let pending = self
        .track(NutWalletOperation::MintQuote, recovery.prepare(input))
        .await?;
      self.resume_deposit(&pending.id, resume).await
    } else {
      let quote = self
        .create_mint_quote(&mint, amount, description.as_deref())
        .await?;
      if let Some(show) = resume.on_quote {
        show(quote.clone()).await?;
      }
      let wait = WaitMintQuoteOptions {
        signal: resume.signal,
        timeout: resume.timeout,
        ..Default::default()
      };
      self.wait_for_mint_quote(&mint, &quote.quote, wait).await?;
      self.redeem_mint_quote(&mint, amount, quote).await
    }
  }
  fn recovery(&self) -> WalletResult<&MintRecovery> {
    self.inner.recovery.as_ref().ok_or(WalletError::Invalid(
      "configure recovery storage before depositing",
    ))
  }
  pub async fn get_pending_deposits(&self) -> WalletResult<Vec<PendingMint>> {
    Ok(
      self
        .recovery()?
        .get_pending()
        .await?
        .into_iter()
        .filter(|pending| pending.nutzap.is_none())
        .collect(),
    )
  }
  pub async fn import_legacy_deposit(
    &self,
    key: &str,
    source: Option<&RecoveryStore>,
  ) -> WalletResult<Option<PendingMint>> {
    self
      .recovery()?
      .import_legacy_deposit(key, self.couch(), source)
      .await
  }
  pub async fn resume_deposit(&self, id: &str, options: ResumeMintOptions) -> WalletResult<()> {
    self
      .track(NutWalletOperation::Mint, async {
        self.recovery()?.resume(id, options).await
      })
      .await
  }
  pub async fn withdraw(&self, options: WithdrawOptions) -> WalletResult<Bolt11WithdrawResponse> {
    self
      .track(NutWalletOperation::Melt, async {
        let _guard = self.inner.spending.lock().await;
        let result = self.melt(options).await;
        self.refresh_couch().await;
        result
      })
      .await
  }
  async fn melt(&self, options: WithdrawOptions) -> WalletResult<Bolt11WithdrawResponse> {
    let couch = self.couch().pinned()?;
    let wallet = self.inner.wallets.get(&options.mint).await?;
    let quote = wallet.create_melt_quote(&options.invoice).await?;
    let total = quote
      .amount
      .checked_add(quote.fee_reserve)
      .ok_or(WalletError::Mint("melt amount overflow"))?;
    let mut options = self.transaction(Some(options.mint));
    options.wallet = Some(wallet);
    options.couch = couch.clone();
    let (selection, pending) =
      actions::prepare_spend(self.context().await?, total, options).await?;
    let send = SendOptions {
      include_fees: true,
      p2pk: None,
    };
    let mut split = selection
      .cashu_wallet
      .send(total, &selection.selected_proofs, send)
      .await?;
    let backup = Token::new(
      selection.mint,
      [split.keep.clone(), split.send.clone()].concat(),
    );
    let receipt = couch.store(&backup).await?;
    let response = selection
      .cashu_wallet
      .melt_proofs(&quote, &split.send)
      .await?;
    split.keep.extend(response.change.iter().cloned());
    pending.finish(split.keep).await?;
    receipt.clear().await?;
    Ok(response)
  }
  pub async fn pay_invoice(
    &self,
    mint: &str,
    invoice: &str,
  ) -> WalletResult<Bolt11WithdrawResponse> {
    self
      .withdraw(WithdrawOptions {
        mint: mint.into(),
        invoice: invoice.into(),
      })
      .await
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  #[tokio::test]
  async fn an_unencodable_payment_keeps_the_raw_proofs_for_recovery() {
    let couch = Couch::new(RecoveryStore::memory());
    let mut token = crate::wallet::tests::token(2, "issued");
    token.proofs[0].id = "legacy".into();
    assert_eq!(
      save_outgoing(&couch, &token).await.err(),
      encode_token(&token).err()
    );
    assert_eq!(couch.get_all().await.unwrap(), [token]);
  }
}
