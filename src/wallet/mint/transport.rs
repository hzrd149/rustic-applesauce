use std::time::Duration;

use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use reqwest::{Client, redirect::Policy};
use serde_json::{Value, json};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use url::Url;

use super::{MINT_RESPONSE, WalletError, WalletResult};

const BAD_URL: WalletError = WalletError::Invalid("mint URL");
const REQUEST_FAILED: WalletError = WalletError::Mint("request failed");
const MAX_RESPONSE: usize = 4 * 1024 * 1024;

#[async_trait]
pub trait MintTransport: Send + Sync {
  async fn request(&self, path: &str, payload: Option<Value>) -> WalletResult<Value>;
  async fn wait_mint_paid(&self, id: &str) -> WalletResult<()>;
}

pub fn normalize_mint_url(mint: &str) -> WalletResult<String> {
  let url = Url::parse(mint).map_err(|_| BAD_URL)?;
  if !matches!(url.scheme(), "http" | "https")
    || !url.has_host()
    || !url.username().is_empty()
    || url.password().is_some()
    || url.query().is_some()
    || url.fragment().is_some()
  {
    return Err(BAD_URL);
  }
  Ok(url.as_str().trim_end_matches('/').to_owned())
}

pub(super) fn path_component(value: &str) -> WalletResult<String> {
  if matches!(value, "" | "." | "..") {
    return Err(WalletError::Invalid("mint quote identifier"));
  }
  Ok(utf8_percent_encode(value, NON_ALPHANUMERIC).to_string())
}

#[derive(Clone)]
pub struct HttpMintTransport {
  client: Client,
  endpoint: String,
}
impl HttpMintTransport {
  pub fn new(mint: &str) -> WalletResult<Self> {
    let endpoint = normalize_mint_url(mint)?;
    // Tokens are bearer instruments. Never follow redirects with a proof
    // payload, and bound the response before deserializing untrusted data.
    Client::builder()
      .redirect(Policy::none())
      .timeout(Duration::from_secs(10))
      .build()
      .map(|client| Self { client, endpoint })
      .map_err(|_| REQUEST_FAILED)
  }
}

#[async_trait]
impl MintTransport for HttpMintTransport {
  async fn request(&self, path: &str, payload: Option<Value>) -> WalletResult<Value> {
    let target = format!("{}/v1/{path}", self.endpoint);
    let request = if let Some(payload) = payload {
      self.client.post(target).json(&payload)
    } else {
      self.client.get(target)
    };
    let mut response = request.send().await.map_err(|_| REQUEST_FAILED)?;
    if !response.status().is_success() {
      return Err(REQUEST_FAILED);
    }
    let mut data = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| REQUEST_FAILED)? {
      if chunk.len() > MAX_RESPONSE - data.len() {
        return Err(MINT_RESPONSE);
      }
      data.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&data).map_err(|_| MINT_RESPONSE)
  }

  async fn wait_mint_paid(&self, id: &str) -> WalletResult<()> {
    let endpoint = self.endpoint.replacen("http", "ws", 1);
    let (mut socket, _) = connect_async(format!("{endpoint}/v1/ws"))
      .await
      .map_err(|_| REQUEST_FAILED)?;
    let subscribe = json!({
      "jsonrpc": "2.0",
      "id": 1,
      "method": "subscribe",
      "params": {"kind": "bolt11_mint_quote", "filters": [id], "subId": "mint"},
    })
    .to_string();
    socket
      .send(Message::Text(subscribe.into()))
      .await
      .map_err(|_| REQUEST_FAILED)?;
    while let Some(message) = socket.next().await {
      let message = message.map_err(|_| REQUEST_FAILED)?;
      if let Message::Text(text) = message {
        let notification: Value = serde_json::from_str(&text).map_err(|_| MINT_RESPONSE)?;
        if notification.get("error").is_some() {
          return Err(REQUEST_FAILED);
        }
        let params = &notification["params"];
        let payload = &params["payload"];
        if params["subId"] == "mint"
          && payload["quote"] == id
          && matches!(payload["state"].as_str(), Some("PAID" | "ISSUED"))
        {
          return Ok(());
        }
      }
    }
    Err(REQUEST_FAILED)
  }
}
