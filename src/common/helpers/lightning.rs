use crate::helpers::parse_unsigned_integer_prefix;
use bech32::primitives::decode::CheckedHrpstring;
use lightning_invoice::{Bolt11Invoice, Bolt11InvoiceDescriptionRef};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use url::Url;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ParsedInvoice {
  pub payment_request: String,
  pub description: String,
  pub amount: u64,
  pub timestamp: u64,
  pub expiry: u64,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub payment_hash: Option<String>,
}

#[derive(thiserror::Error, Debug)]
pub enum InvoiceError {
  #[error("Invalid BOLT11 invoice")]
  Invalid(#[from] lightning_invoice::ParseOrSemanticError),
  #[error("Missing or invalid invoice amount")]
  MissingAmount,
  #[error("Invoice amount differs from the request")]
  IncorrectAmount,
  #[error("No invoice in the LNURL response")]
  MissingInvoice,
  #[error("LNURL response exceeds the size limit")]
  TooLarge,
  #[error("LNURL callback failed")]
  Transport(#[from] reqwest::Error),
}

pub fn parse_bolt11(payment_request: &str) -> Result<ParsedInvoice, InvoiceError> {
  let invoice = payment_request.parse::<Bolt11Invoice>()?;
  let timestamp = invoice.duration_since_epoch().as_secs();
  let description = match invoice.description() {
    Bolt11InvoiceDescriptionRef::Direct(description) => description.to_string(),
    Bolt11InvoiceDescriptionRef::Hash(_) => String::new(),
  };
  Ok(ParsedInvoice {
    payment_request: payment_request.to_ascii_lowercase(),
    description,
    amount: invoice.amount_milli_satoshis().unwrap_or_default(),
    timestamp,
    expiry: timestamp.saturating_add(invoice.expiry_time().as_secs()),
    payment_hash: Some(invoice.payment_hash().to_string()),
  })
}

pub fn parse_lightning_address(address: &str) -> Option<Url> {
  let (user, domain) = address.split_once('@')?;
  if user.is_empty() || domain.is_empty() || domain.contains(['@', '/', '?', '#', '\\']) {
    return None;
  }
  let mut url = Url::parse(&format!("https://{domain}/.well-known/lnurlp")).ok()?;
  url
    .path_segments_mut()
    .expect("HTTPS URLs are hierarchical")
    .push(user);
  Some(url)
}

pub fn decode_lnurl(lnurl: &str) -> Option<Url> {
  let checked = CheckedHrpstring::new::<bech32::Bech32>(lnurl).ok()?;
  if !checked.hrp().as_str().eq_ignore_ascii_case("lnurl") {
    return None;
  }
  let raw: Vec<u8> = checked.byte_iter().collect();
  Url::parse(std::str::from_utf8(&raw).ok()?).ok()
}

pub fn parse_lnurl_or_address(input: &str) -> Option<Url> {
  if input.contains('@') {
    parse_lightning_address(input)
  } else {
    decode_lnurl(input)
  }
}

pub async fn get_invoice(callback: &Url) -> Result<String, InvoiceError> {
  let amount = callback
    .query_pairs()
    .find(|(k, _)| k == "amount")
    .and_then(|(_, v)| parse_unsigned_integer_prefix(&v))
    .ok_or(InvoiceError::MissingAmount)?;
  let mut response = reqwest::Client::new()
    .get(callback.clone())
    .timeout(Duration::from_secs(10))
    .send()
    .await?
    .error_for_status()?;
  let mut body = Vec::new();
  while let Some(chunk) = response.chunk().await? {
    if body.len() + chunk.len() > 64 * 1024 {
      return Err(InvoiceError::TooLarge);
    }
    body.extend_from_slice(&chunk);
  }
  #[derive(Deserialize)]
  struct Payment {
    pr: String,
  }
  let payment =
    serde_json::from_slice::<Payment>(&body).map_err(|_| InvoiceError::MissingInvoice)?;
  if parse_bolt11(&payment.pr)?.amount != amount {
    return Err(InvoiceError::IncorrectAmount);
  }
  Ok(payment.pr)
}

#[cfg(test)]
pub(crate) const INVOICE: &str = "lnbc500n1p4skl7fpp5kde9z8x75x25f94mshkpfkwk4m7dumpc2yk43k9pskzg3wxtjltsdqqcqzzsxqrrsssp5hrxq5y04j85zncs38ndwrnyw3x595az5cxmz6fqn7unzedjrefnq9qxpqysgq59e7zwv0etfcws9ektwvz4nea3xhy26u8zjhpvdk45lyzu9et2e42fjt864nwkusdva9r64ha5k97v0585gn2y3x3d5kv43zax84xccq6c82ga";

#[cfg(test)]
mod tests {
  use super::*;
  use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
  };

  #[test]
  fn bolt11_extracts_msats_expiry_and_either_description_encoding() {
    let payment = parse_bolt11(INVOICE).unwrap();
    assert_eq!(
      parse_bolt11(&INVOICE.to_ascii_uppercase()).unwrap(),
      payment
    );
    assert_eq!(payment.payment_request, INVOICE);
    assert_eq!(payment.amount, 50000);
    assert_eq!(
      payment.payment_hash.as_deref(),
      Some("b372511cdea1954496bb85ec14d9d6aefcde6c38512d58d8a1858488b8cb97d7")
    );
    assert_eq!(payment.timestamp, 1795915721);
    assert_eq!(payment.expiry, 1795919321);
    // Hashed description from the BOLT11 examples.
    let p = parse_bolt11("lnbc20m1pvjluezsp5zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3zygspp5qqqsyqcyq5rqwzqfqqqsyqcyq5rqwzqfqqqsyqcyq5rqwzqfqypqhp58yjmdan79s6qqdhdzgynm4zwqd5d7xmw5fk98klysy043l2ahrqs9qrsgq7ea976txfraylvgzuxs8kgcw23ezlrszfnh8r6qtfpr6cxga50aj6txm9rxrydzd06dfeawfk6swupvz4erwnyutnjq7x39ymw6j38gp7ynn44").unwrap();
    assert_eq!(p.amount, 2_000_000_000);
    assert!(p.description.is_empty());
    assert_eq!(
      parse_bolt11("invalid").unwrap_err().to_string(),
      "Invalid BOLT11 invoice"
    );
  }

  #[test]
  fn resolves_addresses_and_bech32_lnurls() {
    let endpoint = "https://example.net/.well-known/lnurlp/alice";
    assert!(parse_lightning_address("alice").is_none());
    assert!(parse_lightning_address("alice@bad host").is_none());
    assert_eq!(
      parse_lightning_address("a/b@example.net").unwrap().path(),
      "/.well-known/lnurlp/a%2Fb"
    );
    let invalid_utf8 =
      bech32::encode::<bech32::Bech32>(bech32::Hrp::parse("lnurl").unwrap(), &[255]).unwrap();
    assert!(decode_lnurl(&invalid_utf8).is_none());
    assert_eq!(
      parse_lnurl_or_address("alice@example.net")
        .unwrap()
        .as_str(),
      endpoint
    );
    for invalid in [
      "alice",
      "@example.net",
      "foo@",
      "foo@site@example.net",
      "foo@example.net/query",
    ] {
      assert_eq!(parse_lnurl_or_address(invalid), None);
    }
    let encode = |hrp: &str| {
      bech32::encode::<bech32::Bech32>(bech32::Hrp::parse(hrp).unwrap(), endpoint.as_bytes())
        .unwrap()
    };
    assert_eq!(
      parse_lnurl_or_address(&encode("lnurl").to_uppercase())
        .unwrap()
        .as_str(),
      endpoint
    );
    assert_eq!(decode_lnurl(&encode("npub")), None);
  }

  async fn callback(body: String, amount: impl std::fmt::Display) -> Result<String, InvoiceError> {
    let response = format!(
      "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
      body.len()
    );
    http_response(&response, amount).await
  }

  async fn http_response(
    response: &str,
    amount: impl std::fmt::Display,
  ) -> Result<String, InvoiceError> {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = Url::parse(&format!(
      "http://{}/?metadata=1&amount={amount}",
      listener.local_addr().unwrap()
    ))
    .unwrap();
    let server = async {
      let (mut client, _) = listener.accept().await.unwrap();
      let mut buf = [0u8; 1024];
      assert!(client.read(&mut buf).await.unwrap() > 0);
      client.write_all(response.as_bytes()).await.unwrap();
    };
    tokio::join!(server, get_invoice(&url)).1
  }

  #[tokio::test]
  async fn verifies_requested_amount_and_limits_response() {
    let body = serde_json::json!({"pr":INVOICE}).to_string();
    assert_eq!(callback(body.clone(), 50000).await.unwrap(), INVOICE);
    assert_eq!(callback(body.clone(), "0xC350").await.unwrap(), INVOICE);
    for (payload, message) in [
      (body, "Invoice amount differs from the request"),
      ("{}".into(), "No invoice in the LNURL response"),
      ("x".repeat(65537), "LNURL response exceeds the size limit"),
      (r#"{"pr":"invalid"}"#.into(), "Invalid BOLT11 invoice"),
    ] {
      assert_eq!(callback(payload, 1).await.unwrap_err().to_string(), message);
    }
    assert_eq!(
      get_invoice(&Url::parse("https://example.com").unwrap())
        .await
        .unwrap_err()
        .to_string(),
      "Missing or invalid invoice amount"
    );
  }

  #[tokio::test]
  async fn failed_and_truncated_lnurl_responses_preserve_the_http_error() {
    for response in [
      "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n",
      "HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\nshort",
      "not an HTTP response",
    ] {
      let error = http_response(response, 1).await.unwrap_err();
      assert_eq!(error.to_string(), "LNURL callback failed");
      assert!(std::error::Error::source(&error).is_some());
    }
  }
}
