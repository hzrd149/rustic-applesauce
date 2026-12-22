use std::collections::BTreeMap;

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;

use super::{NotificationType, WalletConnectEncryptionMethod};
use crate::wallet_connect::WalletConnectError;

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WalletErrorCode {
  RateLimited,
  NotImplemented,
  InsufficientBalance,
  QuotaExceeded,
  Restricted,
  Unauthorized,
  Internal,
  UnsupportedEncryption,
  PaymentFailed,
  NotFound,
  #[serde(other)]
  Other,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error, Serialize, Deserialize)]
#[serde(from = "WireError", into = "WireError")]
#[error("{code:?}: {message}")]
pub struct WalletBaseError {
  pub code: WalletErrorCode,
  pub message: String,
}

// Applesauce reads 'type', while NIP-47 peers read 'code'. Accept either
// spelling on input and serve both from the same authoritative value.
#[derive(Serialize, Deserialize)]
struct WireError {
  code: Option<WalletErrorCode>,
  r#type: Option<WalletErrorCode>,
  message: String,
}

impl From<WalletBaseError> for WireError {
  fn from(error: WalletBaseError) -> Self {
    Self {
      code: Some(error.code),
      r#type: Some(error.code),
      message: error.message,
    }
  }
}

impl From<WireError> for WalletBaseError {
  fn from(error: WireError) -> Self {
    create_wallet_error(
      error
        .code
        .or(error.r#type)
        .unwrap_or(WalletErrorCode::Other),
      error.message,
    )
  }
}

pub fn create_wallet_error(code: WalletErrorCode, message: impl Into<String>) -> WalletBaseError {
  WalletBaseError {
    code,
    message: message.into(),
  }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WalletRequest<P = Value> {
  pub method: String,
  pub params: P,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WalletResponse<R = Value> {
  pub result_type: String,
  pub error: Option<WalletBaseError>,
  pub result: Option<R>,
}

impl<R> WalletResponse<R> {
  pub fn into_result(self, method: &str) -> Result<R, WalletConnectError> {
    if self.result_type != method {
      return Err(WalletConnectError::Invalid(
        "unexpected wallet response type",
      ));
    }
    if let Some(error) = self.error {
      return Err(error.into());
    }
    self.result.ok_or(WalletConnectError::Invalid(
      "wallet response missing result",
    ))
  }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TlvRecord {
  pub r#type: u64,
  pub value: String,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransactionType {
  #[default]
  Incoming,
  Outgoing,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransactionState {
  #[default]
  Pending,
  Settled,
  Expired,
  Failed,
  Accepted,
}

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Transaction {
  pub r#type: TransactionType,
  #[serde(default)]
  pub state: TransactionState,
  pub amount: u64,
  #[serde(default)]
  pub fees_paid: u64,
  pub created_at: u64,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub invoice: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub description: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub description_hash: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub preimage: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub payment_hash: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub expires_at: Option<u64>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub settled_at: Option<u64>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub metadata: Option<Value>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Payment {
  pub preimage: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub fees_paid: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Balance {
  pub balance: u64,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Transactions {
  pub transactions: Vec<Transaction>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub total_count: Option<u64>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WalletInfo {
  pub methods: Vec<String>,
  #[serde(default, skip_serializing_if = "Vec::is_empty")]
  pub encryption: Vec<WalletConnectEncryptionMethod>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub notifications: Option<Vec<NotificationType>>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub alias: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub color: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub pubkey: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub network: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub block_height: Option<u64>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub block_hash: Option<String>,
}

pub trait WalletMethod: Serialize + Send + Sync + 'static {
  const NAME: &'static str;
  type Response: DeserializeOwned + Send + 'static;
}

macro_rules! methods {
  ($group:ident { $($variant:ident($name:ident) => $wire:literal, $result:ty;)+ }) => {
    // Keep method names shared between typed outbound calls and inbound
    // dispatch. A wallet can match on the validated request or use handlers.
    #[derive(Clone, Serialize, Deserialize)]
    #[serde(tag = "method", content = "params")]
    pub enum $group {
      $(
        #[serde(rename = $wire)]
        $variant($name),
      )+
    }

    impl TryFrom<WalletRequest> for $group {
      type Error = WalletConnectError;

      fn try_from(request: WalletRequest) -> Result<Self, Self::Error> {
        match request.method.as_str() {
          $($wire => Ok(Self::$variant(serde_json::from_value(request.params)?)),)+
          _ => Err(WalletConnectError::Invalid("unknown wallet method")),
        }
      }
    }

    $(
      impl WalletMethod for $name {
        const NAME: &'static str = $wire;
        type Response = $result;
      }
    )+
  };
}

methods! {
  CommonWalletMethods {
    GetBalance(GetBalanceMethod) => "get_balance", Balance;
    GetInfo(GetInfoMethod) => "get_info", WalletInfo;
    PayInvoice(PayInvoiceMethod) => "pay_invoice", Payment;
    MultiPayInvoice(MultiPayInvoiceMethod) => "multi_pay_invoice", Payment;
    PayKeysend(PayKeysendMethod) => "pay_keysend", Payment;
    MultiPayKeysend(MultiPayKeysendMethod) => "multi_pay_keysend", Payment;
    MakeInvoice(MakeInvoiceMethod) => "make_invoice", Transaction;
    LookupInvoice(LookupInvoiceMethod) => "lookup_invoice", Transaction;
    ListTransactions(ListTransactionsMethod) => "list_transactions", Transactions;
  }
}

methods! {
  CashuWalletMethods {
    Withdraw(CashuWithdrawMethod) => "cashu_withdraw", CashuToken;
    Deposit(CashuDepositMethod) => "cashu_deposit", CashuResult;
    PayRequest(CashuPayRequestMethod) => "cashu_pay_request", CashuResult;
    ListMints(CashuListMintsMethod) => "cashu_list_mints", CashuMints;
  }
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct GetBalanceMethod {}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct GetInfoMethod {}

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct PayInvoiceMethod {
  #[serde(skip_serializing_if = "Option::is_none")]
  pub id: Option<String>,
  pub invoice: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub amount: Option<u64>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct MultiPayInvoiceMethod {
  pub invoices: Vec<PayInvoiceMethod>,
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct PayKeysendMethod {
  #[serde(skip_serializing_if = "Option::is_none")]
  pub id: Option<String>,
  pub pubkey: String,
  pub amount: u64,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub preimage: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub tlv_records: Option<Vec<TlvRecord>>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct MultiPayKeysendMethod {
  pub keysends: Vec<PayKeysendMethod>,
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct MakeInvoiceMethod {
  pub amount: u64,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub description: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub description_hash: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub expiry: Option<u64>,
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct LookupInvoiceMethod {
  #[serde(skip_serializing_if = "Option::is_none")]
  pub payment_hash: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub invoice: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ListTransactionsMethod {
  #[serde(skip_serializing_if = "Option::is_none")]
  pub from: Option<u64>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub until: Option<u64>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub limit: Option<u64>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub offset: Option<u64>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub unpaid: Option<bool>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub r#type: Option<TransactionType>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct CashuWithdrawMethod {
  pub amount: u64,
  pub unit: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub mints: Option<Vec<String>>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub proofs: Option<Vec<u64>>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub p2pk: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct CashuToken {
  pub token: String,
}

pub type CashuDepositMethod = CashuToken;

#[derive(Clone, Serialize, Deserialize)]
pub struct CashuPayRequestMethod {
  pub request: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CashuResult {
  pub success: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CashuMintInfo {
  pub url: String,
  pub balances: BTreeMap<String, u64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct CashuMints {
  pub mints: Vec<CashuMintInfo>,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct CashuListMintsMethod {}
