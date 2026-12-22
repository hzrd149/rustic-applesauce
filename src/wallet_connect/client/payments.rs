use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::StreamExt;
use serde_json::json;
use tokio::time::{Instant, sleep, timeout};

use super::WalletConnect;
use crate::wallet_connect::{WalletConnectError, WalletConnectError::Invalid, helpers::*};

pub enum WaitForPaidInvoice {
  Transaction(Transaction),
  Lookup(LookupInvoiceMethod),
}

impl From<Transaction> for WaitForPaidInvoice {
  fn from(value: Transaction) -> Self {
    Self::Transaction(value)
  }
}

impl From<LookupInvoiceMethod> for WaitForPaidInvoice {
  fn from(value: LookupInvoiceMethod) -> Self {
    Self::Lookup(value)
  }
}

#[derive(Clone, Copy, Debug)]
pub struct WaitForPaidOptions {
  pub poll_interval: Duration,
}

impl Default for WaitForPaidOptions {
  fn default() -> Self {
    Self {
      poll_interval: Duration::from_secs(5),
    }
  }
}

impl WalletConnect {
  pub async fn pay_invoice(
    &self,
    invoice: impl Into<String>,
    amount: Option<u64>,
  ) -> Result<Payment, WalletConnectError> {
    self
      .request(PayInvoiceMethod {
        invoice: invoice.into(),
        amount,
        id: None,
      })
      .await
  }

  pub async fn pay_multiple_invoices(
    &self,
    invoices: Vec<PayInvoiceMethod>,
  ) -> Result<Vec<Payment>, WalletConnectError> {
    let count = invoices.len();
    self
      .multi(
        MultiPayInvoiceMethod::NAME,
        json!(MultiPayInvoiceMethod { invoices }),
        count,
      )
      .await
  }

  pub async fn pay_keysend(
    &self,
    pubkey: impl Into<String>,
    amount: u64,
    preimage: Option<String>,
    tlv_records: Option<Vec<TlvRecord>>,
  ) -> Result<Payment, WalletConnectError> {
    self
      .request(PayKeysendMethod {
        pubkey: pubkey.into(),
        amount,
        preimage,
        tlv_records,
        id: None,
      })
      .await
  }

  pub async fn pay_multiple_keysend(
    &self,
    keysends: Vec<PayKeysendMethod>,
  ) -> Result<Vec<Payment>, WalletConnectError> {
    let count = keysends.len();
    self
      .multi(
        MultiPayKeysendMethod::NAME,
        json!(MultiPayKeysendMethod { keysends }),
        count,
      )
      .await
  }

  pub async fn make_invoice(
    &self,
    amount: u64,
    options: MakeInvoiceMethod,
  ) -> Result<Transaction, WalletConnectError> {
    self.request(MakeInvoiceMethod { amount, ..options }).await
  }

  pub async fn lookup_invoice(
    &self,
    payment_hash: Option<String>,
    invoice: Option<String>,
  ) -> Result<Transaction, WalletConnectError> {
    if payment_hash.is_none() && invoice.is_none() {
      return Err(Invalid("missing payment hash or invoice"));
    }
    self
      .request(LookupInvoiceMethod {
        payment_hash,
        invoice,
      })
      .await
  }

  pub async fn wait_for_paid(
    &self,
    invoice: impl Into<WaitForPaidInvoice>,
    options: WaitForPaidOptions,
  ) -> Result<Transaction, WalletConnectError> {
    self.wait_for_transaction(invoice.into(), options).await
  }

  async fn wait_for_transaction(
    &self,
    invoice: WaitForPaidInvoice,
    options: WaitForPaidOptions,
  ) -> Result<Transaction, WalletConnectError> {
    let invoice = match invoice {
      WaitForPaidInvoice::Transaction(invoice) => invoice,
      WaitForPaidInvoice::Lookup(params) => {
        self
          .lookup_invoice(params.payment_hash, params.invoice)
          .await?
      }
    };
    if invoice.state == TransactionState::Settled {
      return Ok(invoice);
    }
    let hash = invoice
      .payment_hash
      .filter(|hash| !hash.is_empty())
      .ok_or(Invalid("invoice is missing payment hash"))?;
    let now = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .unwrap_or_default();
    let deadline = invoice
      .expires_at
      .map(|ts| Duration::from_secs(ts).saturating_sub(now));
    if deadline == Some(Duration::ZERO) || invoice.state == TransactionState::Expired {
      return Err(WalletConnectError::InvoiceExpired);
    }
    // A wallet may announce its capabilities and the matching receipt in
    // one burst. Attach the bounded listener before capability negotiation.
    let start = Instant::now();
    let mut stream = self.notification_stream();
    let capabilities = self.supports_notification_type(NotificationType::PaymentReceived);
    let notifications = if let Some(duration) = deadline {
      timeout(duration, capabilities)
        .await
        .map_err(|_| WalletConnectError::InvoiceExpired)??
    } else {
      capabilities.await?
    };
    let wait = async {
      if notifications {
        loop {
          let message = stream
            .next()
            .await
            .unwrap_or(Err(WalletConnectError::Empty))?;
          if message.notification_type == NotificationType::PaymentReceived
            && message.notification.payment_hash.as_ref() == Some(&hash)
          {
            return Ok(message.notification);
          }
        }
      } else {
        drop(stream);
        loop {
          sleep(options.poll_interval).await;
          let result = self
            .lookup_invoice(Some(hash.clone()), invoice.invoice.clone())
            .await?;
          match result.state {
            TransactionState::Settled => return Ok(result),
            TransactionState::Expired => return Err(WalletConnectError::InvoiceExpired),
            _ => {}
          }
        }
      }
    };
    // No expiry is genuinely unbounded. Never convert infinity into a timer.
    if let Some(duration) = deadline {
      let duration = duration.saturating_sub(start.elapsed());
      // Applesauce caps its notification wait at the JS setTimeout limit.
      let duration = if notifications {
        duration.min(Duration::from_millis(i32::MAX as u64))
      } else {
        duration
      };
      timeout(duration, wait)
        .await
        .map_err(|_| WalletConnectError::InvoiceExpired)?
    } else {
      wait.await
    }
  }
}
