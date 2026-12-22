use num_bigint::BigUint;
use std::sync::Arc;

use ::cashu::{Amount, BlindedMessage, State};
use futures_util::{SinkExt, StreamExt};
use tokio::{
  io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
  net::TcpListener,
  task::JoinHandle,
};
use tokio_tungstenite::{accept_async, tungstenite::Message};

use super::*;
use crate::wallet::{
  create_nutzap_info_pubkey_tag,
  fake_mint::{FakeMint, MINT},
  sum_proofs,
  tests::{key, proof, token},
};

pub(in crate::wallet) async fn serve(
  count: usize,
  reply: impl Fn(usize, String, Option<Value>) -> BoxFuture<'static, String> + Send + 'static,
) -> (String, JoinHandle<()>) {
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let url = format!("http://{}", listener.local_addr().unwrap());
  let task = tokio::spawn(async move {
    for i in 0..count {
      let (tcp, _) = listener.accept().await.unwrap();
      let mut stream = BufReader::new(tcp);
      let mut request = String::new();
      stream.read_line(&mut request).await.unwrap();
      let path = request
        .split_whitespace()
        .nth(1)
        .unwrap()
        .strip_prefix("/v1/")
        .unwrap()
        .to_string();
      let mut length = 0;
      loop {
        let mut line = String::new();
        stream.read_line(&mut line).await.unwrap();
        if line == "\r\n" {
          break;
        }
        if let Some(size) = line.to_lowercase().strip_prefix("content-length: ") {
          length = size.trim().parse::<usize>().unwrap();
        }
      }
      let mut data = vec![0; length];
      let payload = if length > 0 {
        stream.read_exact(&mut data).await.unwrap();
        Some(serde_json::from_slice(&data).unwrap())
      } else {
        None
      };
      let response = reply(i, path, payload).await;
      let _ = stream.write_all(response.as_bytes()).await;
    }
  });
  (url, task)
}
pub(in crate::wallet) fn response(body: &str) -> String {
  format!(
    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
    body.len(),
    body
  )
}
#[tokio::test]
async fn a_failed_load_does_not_evict_the_waiter_that_recovers_the_same_mint() {
  let mint = FakeMint::new();
  let source = mint.clone();
  let release = Arc::new(tokio::sync::Notify::new());
  let ready = release.clone();
  let first = Arc::new(std::sync::atomic::AtomicBool::new(true));
  let provider = CashuWalletProvider::new(move |_| {
    let source = source.clone();
    let ready = ready.clone();
    let initial = first.swap(false, std::sync::atomic::Ordering::SeqCst);
    async move {
      if initial {
        ready.notified().await;
        return Err(WalletError::Timeout);
      }
      Ok(source.wallet().await)
    }
  });
  let mut first = Box::pin(provider.get(MINT));
  let mut retry = Box::pin(provider.get(MINT));
  assert!(futures_util::poll!(&mut first).is_pending());
  assert!(futures_util::poll!(&mut retry).is_pending());
  release.notify_one();
  assert_eq!(first.await.err(), Some(WalletError::Timeout));
  let wallet = retry.await.unwrap();
  assert!(Arc::ptr_eq(&wallet, &provider.get(MINT).await.unwrap()));
  assert_eq!(mint.count("info"), 1);
}

#[tokio::test]
async fn a_provider_rejects_an_unrelated_mint_and_can_retry_the_same_url() {
  let mint = FakeMint::new();
  let source = mint.clone();
  let provider = CashuWalletProvider::new(move |url| {
    let source = source.clone();
    async move {
      if source.count("info") == 0 {
        Ok(source.wallet().await)
      } else {
        CashuWallet::load_with(&url, source).await
      }
    }
  });
  let url = "https://another.example";
  assert!(matches!(
    provider.get(url).await,
    Err(WalletError::Invalid("wallet mint mismatch"))
  ));
  assert_eq!(mint.count("swap"), 0);
  let correct = provider.get(url).await.unwrap();
  assert_eq!(correct.mint, url);
  assert!(Arc::ptr_eq(&correct, &provider.get(url).await.unwrap()));
  assert_eq!(mint.count("info"), 2);
}

#[tokio::test]
async fn default_http_wallet_loads_and_mints_over_loopback() {
  let mint = FakeMint::new();
  let server = mint.clone();
  let (url, task) = serve(6, move |_, path, payload| {
    let mint = server.clone();
    Box::pin(async move { response(&mint.request(&path, payload).await.unwrap().to_string()) })
  })
  .await;
  let provider = CashuWalletProvider::default();
  let (a, b) = tokio::join!(provider.get(&url), provider.get(&url));
  let wallet = a.unwrap();
  assert!(Arc::ptr_eq(&wallet, &b.unwrap()));
  provider.retain(std::slice::from_ref(&url));
  assert_eq!(wallet.keyset_ids(), [mint.keyset.id.to_string()]);
  let quote = wallet.create_mint_quote(3, Some("deposit")).await.unwrap();
  assert_eq!(wallet.check_mint_quote("q1").await.unwrap(), quote);
  assert_eq!(json!(quote)["amount"], "3");
  let proofs = wallet.mint_proofs(3, &quote, None).await.unwrap();
  mint.verify(proofs);
  assert_eq!(mint.count("mint/bolt11"), 1);
  task.await.unwrap();
  provider.clear();
  assert!(provider.get(&url).await.is_err());
  assert!(provider.get("not a mint").await.is_err());
}

#[tokio::test]
async fn http_mint_rejects_bad_endpoints_redirects_truncation_and_invalid_json() {
  for url in [
    "not a url",
    "ftp://a",
    "https://user@mint",
    "https://m?test=1",
    "https://m#part",
  ] {
    assert!(HttpMintTransport::new(url).is_err());
  }
  assert_eq!(normalize_mint_url("https://MINT.example///").unwrap(), MINT);
  assert_eq!(path_component("a/b").unwrap(), "a%2Fb");
  assert!(path_component("..").is_err());
  let (url, task) = serve(4, |i, _, _| {
    Box::pin(async move {
      match i {
        0 => "HTTP/1.1 302 Found\r\nLocation: /v1/other\r\nContent-Length: 0\r\n\r\n".into(),
        1 => response("not json"),
        2 => "HTTP/1.1 200 OK\r\nContent-Length: 70\r\n\r\nabc".into(),
        _ => response(&" ".repeat(4 * 1024 * 1024 + 1)),
      }
    })
  })
  .await;
  let transport = HttpMintTransport::new(&url).unwrap();
  for _ in 0..4 {
    assert!(transport.request("info", None).await.is_err());
  }
  task.await.unwrap();
}

#[tokio::test]
async fn websocket_quote_waiter_ignores_unrelated_notifications_and_surfaces_failures() {
  for mode in 0..5 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let transport =
      HttpMintTransport::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let server = tokio::spawn(async move {
      let (socket, _) = listener.accept().await.unwrap();
      let mut socket = accept_async(socket).await.unwrap();
      let request = socket.next().await.unwrap().unwrap();
      assert_eq!(
        serde_json::from_str::<Value>(request.to_text().unwrap()).unwrap()["params"]["filters"],
        json!(["q1"])
      );
      if mode == 4 {
        return;
      }
      socket.send(Message::Ping(vec![1].into())).await.unwrap();
      let text = match mode {
        0 => {
          socket
            .send(Message::Text(
              json!({"params":{"subId":"mint","payload":{"quote":"other","state":"ISSUED"}}})
                .to_string()
                .into(),
            ))
            .await
            .unwrap();
          json!({"params":{"subId":"mint","payload":{"quote":"q1","state":"PAID"}}}).to_string()
        }
        1 => json!({"error":{"code":-1}}).to_string(),
        2 => "bad json".into(),
        _ => {
          socket.close(None).await.unwrap();
          return;
        }
      };
      socket.send(Message::Text(text.into())).await.unwrap();
    });
    let outcome = transport.wait_mint_paid("q1").await;
    server.await.unwrap();
    assert_eq!(outcome.is_ok(), mode == 0);
    assert!(transport.wait_mint_paid("q1").await.is_err());
  }
}

#[tokio::test(start_paused = true)]
async fn quote_waiters_support_cancellation_websocket_polling_and_timeout() {
  let mint = FakeMint::new();
  mint.state.lock().quote.state = MintQuoteState::Unpaid;
  let wallet = mint.wallet().await;
  let signal = CancellationToken::new();
  let timeout = Duration::from_secs(5);
  wallet
    .wait_for_mint_quote("q1", timeout, &signal)
    .await
    .unwrap();
  assert_eq!(mint.state.lock().quote.state, MintQuoteState::Paid);
  {
    let mut state = mint.state.lock();
    state.nuts = json!({"9":{"supported":true}});
    state.quote.state = MintQuoteState::Unpaid;
  }
  let wallet = mint.wallet().await;
  assert_eq!(
    wallet.wait_for_mint_quote("q1", timeout, &signal).await,
    Err(WalletError::Timeout)
  );
  mint.state.lock().quote.state = MintQuoteState::Issued;
  wallet
    .wait_for_mint_quote("q1", timeout, &signal)
    .await
    .unwrap();
  signal.cancel();
  assert_eq!(
    wallet.wait_for_mint_quote("q1", timeout, &signal).await,
    Err(WalletError::Cancelled)
  );
  mint.answer("mint/quote/bolt11/q1", Err(MINT_RESPONSE));
  assert!(
    wallet
      .wait_for_mint_quote("q1", timeout, &CancellationToken::new())
      .await
      .is_err()
  );
  assert!(wallet.check_mint_quote("other").await.is_err());
  assert!(wallet.check_mint_quote(".").await.is_err());
  assert!(wallet.create_mint_quote(0, None).await.is_err());
  let issued = mint.state.lock().quote.clone();
  assert!(wallet.mint_proofs(3, &issued, None).await.is_err());
}

#[tokio::test]
async fn provider_retries_loading_and_checks_previous_keysets() {
  let mint = FakeMint::new();
  let provider = mint.provider();
  let fake = &mint;
  for (path, bad) in [
    ("info", json!(false)),
    ("keysets", json!(false)),
    ("keysets", json!({"keysets":[]})),
    ("keys", json!({"keysets":[]})),
    ("keys", json!(42)),
  ] {
    fake.answer(path, Ok(bad));
    assert!(provider.get(MINT).await.is_err());
  }
  let mut changed = mint.keyset.clone();
  changed.id = "0011223344556677".parse().unwrap();
  fake.answer("keysets", Ok(json!({"keysets":[changed]})));
  fake.answer("keys", Ok(json!({"keysets":[changed]})));
  assert!(provider.get(MINT).await.is_err());
  let mut old = mint.keyset.clone();
  old.active = Some(false);
  let another = ::cashu::Keys::new([(Amount::ONE, mint.private[&Amount::ONE].public_key())].into());
  changed.keys = another;
  changed.id = Id::v1_from_keys(&changed.keys);
  fake.answer("keysets", Ok(json!({"keysets":[old,changed]})));
  fake.answer("keys", Ok(json!({"keysets":[changed]})));
  let wallet = provider.get(MINT).await.unwrap();
  let path = format!("keys/{}", old.id);
  fake.answer(&path, Ok(json!({"keysets":[]})));
  assert!(wallet.ensure_keys(old.id).await.is_err());
  fake.answer(&path, Ok(json!({"keysets":[old]})));
  assert_eq!(wallet.ensure_keys(old.id).await.unwrap().id, old.id);
  assert!(
    wallet
      .ensure_keys("0011223344556677".parse().unwrap())
      .await
      .is_err()
  );
  assert!(wallet.split_count(4097).is_err());
  changed.unit = CurrencyUnit::Msat;
  assert!(verified_keys(changed, &wallet.keysets[1]).is_err());
  provider.retain(&[]);
  assert_eq!(provider.get(MINT).await.unwrap().active.id, mint.keyset.id);
}

#[test]
fn cashu_ts_output_data_restores_both_bearer_and_locked_blinded_messages() {
  // Saved with cashu-ts OutputData.serialize on ordinary and P2PK outputs.
  let wire: Value = serde_json::from_str(include_str!("../interop.json")).unwrap();
  let tag = create_nutzap_info_pubkey_tag(&key());
  assert_eq!(wire["pubkey"], tag[1]);
  let outputs = wire["outputs"].as_array().unwrap();
  assert_eq!(outputs.len(), 2);
  for (index, encoded) in outputs.iter().enumerate() {
    let output: SerializedOutputData = parse(encoded.clone()).unwrap();
    let mut quote = FakeMint::new().state.lock().quote.clone();
    quote.amount = output.blinded_message.amount;
    let preview = MintPreview {
      method: "bolt11".into(),
      payload: json!({"quote":quote.quote}),
      quote: quote.clone(),
      keyset_id: output.blinded_message.id,
      output_data: vec![output],
    };
    let p2pk = (index == 1).then_some(tag[1].as_str());
    let restored = preview.outputs(&quote, p2pk).unwrap();
    assert_eq!(restored.len(), 1);
    assert_eq!(json!(SerializedOutputData::from(&restored[0])), *encoded);
  }
}

#[tokio::test]
async fn blinded_outputs_round_trip_and_validate_every_recovery_signature() {
  let mint = FakeMint::new();
  let wallet = mint.wallet().await;
  let quote = wallet.create_mint_quote(3, None).await.unwrap();
  let preview = wallet.prepare_mint(&quote, None).unwrap();
  let saved = json!(preview);
  assert!(saved["outputData"][0]["blindingFactor"].is_string());
  assert!(saved["outputData"][0]["blindedMessage"]["amount"].is_string());
  assert!(saved["payload"].get("outputs").is_none());
  let preview: MintPreview = serde_json::from_value(saved).unwrap();
  let mut proofs = wallet.complete_mint(&preview, None).await.unwrap();
  mint.verify(proofs.clone());
  proofs.reverse();
  assert_eq!(wallet.restore_mint(&preview, None).await.unwrap(), proofs);
  let restored = mint.state.lock().restore.clone().unwrap();
  for bad in 0..8 {
    let mut response = restored.clone();
    match bad {
      0 => response["signatures"] = json!([]),
      1 => response["outputs"][0] = response["outputs"][1].clone(),
      2 => response["outputs"][0]["B_"] = json!(mint.private[&Amount::ONE].public_key()),
      3 => response["signatures"][0]["amount"] = json!(5),
      4 => response["signatures"][0]["id"] = json!("0011223344556677"),
      5 => response["signatures"][0]["C_"] = json!(mint.private[&Amount::ONE].public_key()),
      6 => response["outputs"] = json!([]),
      _ => response["signatures"] = json!(null),
    }
    mint.answer("restore", Ok(response));
    assert!(wallet.restore_mint(&preview, None).await.is_err());
  }
  for bad in 0..12 {
    let mut input = preview.clone();
    match bad {
      0 => input.method = "other".into(),
      1 => input.quote.amount = 42,
      2 => input.output_data.push(input.output_data[0].clone()),
      3 => input.output_data[0].secret = "ff".into(),
      4 => input.output_data[0].secret = "nothex".into(),
      5 => input.output_data[0].secret = "01".into(),
      6 => input.output_data[0].blinding_factor = "0".into(),
      7 => input.output_data[0].blinding_factor = "9".repeat(78),
      8 => {
        input.output_data[0].blinding_factor = BigUint::from_bytes_be(&[255; 32]).to_str_radix(10)
      }
      9 => input.output_data[0].blinded_message.amount = 42,
      10 => input.output_data[1].blinded_message.amount = u64::MAX,
      _ => input.output_data[0].blinding_factor.clear(),
    }
    assert!(input.outputs(&quote, None).is_err());
  }
  assert!(preview.outputs(&quote, Some("bad key")).is_err());
  assert!(wallet.prepare_mint(&quote, Some("invalid")).is_err());
  let lock = create_nutzap_info_pubkey_tag(&key())[1].clone();
  let locked = wallet.prepare_mint(&quote, Some(&lock)).unwrap();
  assert!(locked.outputs(&quote, Some("mismatch")).is_err());
  assert!(
    wallet
      .proofs_for(
        vec![],
        vec![mint.sign(&preview.outputs(&quote, None).unwrap()[0].blinded_message)]
      )
      .await
      .is_err()
  );
}

#[tokio::test]
async fn cashu_send_swap_receive_and_melt_verify_real_blind_signatures() {
  let mint = FakeMint::new();
  let wallet = mint.wallet().await;
  let quote = wallet.create_mint_quote(15, None).await.unwrap();
  let proofs = wallet.mint_proofs(15, &quote, None).await.unwrap();
  assert_eq!(sum_proofs(&proofs), Ok(15));
  assert_eq!(
    wallet.check_proofs_states(&proofs).await.unwrap(),
    [State::Unspent; 4]
  );
  let split = wallet
    .send(7, &proofs, SendOptions::default())
    .await
    .unwrap();
  assert_eq!(sum_proofs(&split.keep), Ok(8));
  assert_eq!(sum_proofs(&split.send), Ok(7));
  let part = wallet
    .send(3, &split.keep, SendOptions::default())
    .await
    .unwrap();
  assert_eq!(sum_proofs(&part.keep), Ok(5));
  assert_eq!(
    wallet.check_proofs_states(&split.keep).await.unwrap(),
    [State::Spent]
  );
  let change = wallet
    .receive(&Token::new(MINT, part.send), None)
    .await
    .unwrap();
  mint.verify(change);
  let options = SendOptions {
    p2pk: Some(create_nutzap_info_pubkey_tag(&key())[1].clone()),
    include_fees: false,
  };
  let locked = wallet.send(7, &split.send, options).await.unwrap();
  let token = Token::new(MINT, locked.send);
  assert!(wallet.receive(&token, None).await.is_err());
  let received = wallet.receive(&token, Some(&key())).await.unwrap();
  mint.verify(received);
  let melt = wallet.create_melt_quote("invoice").await.unwrap();
  let response = wallet.melt_proofs(&melt, &part.keep).await.unwrap();
  assert_eq!(sum_proofs(&response.change), Ok(1));
  assert_eq!(response.quote.payment_preimage.as_deref(), Some("test"));
  mint.verify(response.change);
}

#[tokio::test]
async fn malformed_or_unsupported_spends_do_not_reach_a_swap() {
  let mint = FakeMint::with_fee(200);
  let wallet = mint.wallet().await;
  let quote = wallet.create_mint_quote(16, None).await.unwrap();
  let proofs = wallet.mint_proofs(16, &quote, None).await.unwrap();
  let bad = token(1, "bad");
  assert!(
    wallet
      .receive(&Token::new("https://other.mint", proofs.clone()), None)
      .await
      .is_err()
  );
  assert!(
    wallet
      .receive(&Token::new(MINT, vec![]), None)
      .await
      .is_err()
  );
  assert!(wallet.receive(&bad, None).await.is_err());
  assert!(
    wallet
      .receive(
        &Token::new(MINT, [proofs.clone(), proofs.clone()].concat()),
        None
      )
      .await
      .is_err()
  );
  let mut overridden = proofs.clone();
  overridden[0].extra.insert("amount".into(), json!(1));
  assert_eq!(
    wallet.send(1, &overridden, Default::default()).await,
    Err(INVALID_PROOF)
  );
  let mut corrupt = proofs.clone();
  corrupt[0].secret.push('x');
  assert!(
    wallet
      .receive(&Token::new(MINT, corrupt), None)
      .await
      .is_err()
  );
  assert!(
    wallet
      .send(0, &proofs, SendOptions::default())
      .await
      .is_err()
  );
  assert!(
    wallet
      .send(17, &proofs, SendOptions::default())
      .await
      .is_err()
  );
  assert!(wallet.check_proofs_states(&[]).await.unwrap().is_empty());
  mint.answer("checkstate", Ok(json!({"states":[]})));
  assert!(wallet.check_proofs_states(&proofs).await.is_err());
  assert_eq!(mint.count("swap"), 0);
  let options = SendOptions {
    include_fees: true,
    p2pk: None,
  };
  let result = wallet.send(5, &proofs, options).await.unwrap();
  assert_eq!(sum_proofs(&result.send), Ok(6));
  assert_eq!(sum_proofs(&result.keep), Ok(9));
  mint.answer(
    "melt/quote/bolt11",
    Ok(json!({"quote":"","amount":0,"unit":"sat","fee_reserve":1})),
  );
  assert!(wallet.create_melt_quote("invoice").await.is_err());
  let mut quote = wallet.create_melt_quote("invoice").await.unwrap();
  mint.answer("melt/bolt11", Ok(json!(quote)));
  assert!(wallet.melt_proofs(&quote, &result.send).await.is_err());
  quote.fee_reserve = 9;
  assert!(wallet.melt_proofs(&quote, &result.send).await.is_err());
  assert!(
    wallet
      .melt_proofs(&quote, &[proof(1, "bad")])
      .await
      .is_err()
  );
  let mut unknown: BlindedMessage = wallet.outputs(1, None).unwrap()[0].blinded_message.clone();
  unknown.amount = Amount::from(2u64);
  let mut signature = mint.sign(&unknown);
  signature.amount = Amount::from(8192u64);
  let outputs = ::cashu::PreMintSecrets::blank(wallet.active.id, Amount::ONE)
    .unwrap()
    .secrets;
  assert!(wallet.proofs_for(outputs, vec![signature]).await.is_err());
}

#[tokio::test]
async fn validation_rejects_missing_invalid_or_overpriced_mint_replies() {
  let mint = FakeMint::with_fee(500);
  assert!(CashuWallet::load("bad mint".into()).await.is_err());
  assert!(
    CashuWallet::load_with("bad mint", mint.clone())
      .await
      .is_err()
  );
  for path in ["keysets", "keys"] {
    mint.answer(path, Err(MINT_RESPONSE));
    assert!(CashuWallet::load_with(MINT, mint.clone()).await.is_err());
  }
  let mut wallet = mint.wallet().await;
  let wrong_quote = json!(mint.state.lock().quote);
  for response in [Err(MINT_RESPONSE), Ok(Value::Null), Ok(wrong_quote)] {
    mint.answer("mint/quote/bolt11", response);
    assert!(wallet.create_mint_quote(42, None).await.is_err());
  }
  mint.answer("mint/quote/bolt11/q1", Ok(json!({})));
  assert!(wallet.check_mint_quote("q1").await.is_err());
  let quote = wallet.create_mint_quote(1, None).await.unwrap();
  assert!(wallet.mint_proofs(2, &quote, None).await.is_err());
  assert!(wallet.mint_proofs(1, &quote, Some("bad")).await.is_err());
  let mut mismatched = quote.clone();
  mismatched.unit = "usd".into();
  assert!(wallet.prepare_mint(&mismatched, None).is_err());
  let mut preview = wallet.prepare_mint(&quote, None).unwrap();
  preview.method = "invalid".into();
  assert!(wallet.complete_mint(&preview, None).await.is_err());
  assert!(wallet.restore_mint(&preview, None).await.is_err());
  let proofs = wallet.mint_proofs(1, &quote, None).await.unwrap();
  let mut token = Token::new(MINT, proofs);
  token.proofs[0].extra.clear();
  assert_eq!(
    wallet.receive(&token, None).await.unwrap_err(),
    WalletError::InsufficientFunds
  );
  token.mint = "invalid".into();
  assert!(wallet.receive(&token, None).await.is_err());
  token.mint = MINT.into();
  token.proofs[0].id = "0011223344556677".into();
  assert!(wallet.receive(&token, None).await.is_err());
  let mut keyset = mint.keyset.clone();
  keyset.keys =
    ::cashu::Keys::new([(Amount::ZERO, mint.private[&Amount::ONE].public_key())].into());
  wallet.active = Arc::new(keyset);
  assert!(wallet.outputs(1, None).is_err());
}

#[tokio::test]
async fn optional_dleq_and_invalid_change_are_handled_without_inflating_the_amount() {
  let mint = FakeMint::new();
  let wallet = mint.wallet().await;
  let outputs = wallet.outputs(8, None).unwrap();
  let mut signature = mint.sign(&outputs[0].blinded_message);
  signature.dleq = None;
  let proofs = wallet
    .proofs_for(outputs, vec![signature.clone()])
    .await
    .unwrap();
  assert!(!proofs[0].extra.contains_key("dleq"));
  let quote = wallet.create_melt_quote("invoice").await.unwrap();
  let mut response = json!(quote);
  response["state"] = json!("PAID");
  response["change"] = json!([signature]);
  mint.answer("melt/bolt11", Ok(response));
  assert_eq!(
    wallet.melt_proofs(&quote, &proofs).await.unwrap_err(),
    MINT_RESPONSE
  );
  mint.answer("melt/quote/bolt11", Ok(json!({})));
  assert!(wallet.create_melt_quote("invoice").await.is_err());
  mint.answer("checkstate", Ok(json!({})));
  assert!(wallet.check_proofs_states(&proofs).await.is_err());
  mint.answer("swap", Ok(json!({})));
  assert!(
    wallet
      .receive(&Token::new(MINT, proofs.clone()), None)
      .await
      .is_err()
  );
  let small = wallet.outputs(1, None).unwrap();
  let proof = wallet
    .proofs_for(small.clone(), vec![mint.sign(&small[0].blinded_message)])
    .await
    .unwrap();
  assert!(wallet.melt_proofs(&quote, &proof).await.is_err());
}

#[tokio::test]
async fn incomplete_responses_and_keyset_load_errors_never_release_unverified_proofs() {
  let mint = FakeMint::new();
  let wallet = mint.wallet().await;
  let quote = wallet.create_mint_quote(8, None).await.unwrap();
  let preview = wallet.prepare_mint(&quote, None).unwrap();
  mint.answer("mint/bolt11", Ok(json!({})));
  assert_eq!(
    wallet.complete_mint(&preview, None).await,
    Err(MINT_RESPONSE)
  );
  let proofs = wallet.complete_mint(&preview, None).await.unwrap();
  mint.answer("restore", Err(WalletError::Timeout));
  assert_eq!(
    wallet.restore_mint(&preview, None).await,
    Err(WalletError::Timeout)
  );
  mint.answer("restore", Ok(json!({"outputs":false})));
  assert_eq!(
    wallet.restore_mint(&preview, None).await,
    Err(MINT_RESPONSE)
  );
  mint.answer("swap", Ok(json!({"signatures":[]})));
  assert_eq!(
    wallet
      .receive(&Token::new(MINT, proofs.clone()), None)
      .await,
    Err(BAD_SIGNATURE)
  );
  let melt = wallet.create_melt_quote("invoice").await.unwrap();
  mint.answer("melt/bolt11", Ok(json!({})));
  assert_eq!(wallet.melt_proofs(&melt, &proofs).await, Err(MINT_RESPONSE));
  let mut response = json!(melt);
  response["state"] = json!("PAID");
  response["change"] =
    json!([mint.sign(&preview.outputs(&quote, None).unwrap()[0].blinded_message)]);
  mint.answer("melt/bolt11", Ok(response));
  assert_eq!(wallet.melt_proofs(&melt, &proofs).await, Err(BAD_SIGNATURE));
  let mut invalid = proofs.clone();
  invalid[0].amount = 2048;
  assert_eq!(
    wallet.send(1, &invalid, Default::default()).await,
    Err(INVALID_PROOF)
  );
  invalid[0].secret.clear();
  assert_eq!(
    wallet.check_proofs_states(&invalid).await,
    Err(INVALID_PROOF)
  );
  assert_eq!(
    wallet.send(1, &invalid, Default::default()).await,
    Err(INVALID_PROOF)
  );

  wallet.keys.lock().clear();
  let path = format!("keys/{}", mint.keyset.id);
  mint.answer(&path, Err(WalletError::Timeout));
  assert_eq!(
    wallet.complete_mint(&preview, None).await,
    Err(WalletError::Timeout)
  );
  mint.answer(&path, Ok(json!(false)));
  assert_eq!(
    wallet.restore_mint(&preview, None).await,
    Err(MINT_RESPONSE)
  );
  let mut bad_keys = mint.keyset.clone();
  bad_keys.unit = CurrencyUnit::Msat;
  mint.answer(&path, Ok(json!({"keysets":[bad_keys]})));
  assert_eq!(
    wallet.send(1, &proofs, Default::default()).await,
    Err(INVALID_PROOF)
  );
  assert!(wallet.keys.lock().is_empty());
  mint.answer(&path, Ok(json!({"keysets":[mint.keyset]})));
  assert_eq!(wallet.restore_mint(&preview, None).await.unwrap(), proofs);
  mint.state.lock().wait_error = Some(WalletError::Timeout);
  assert_eq!(
    wallet
      .wait_for_mint_quote("q1", Duration::from_secs(2), &CancellationToken::new())
      .await,
    Err(WalletError::Timeout)
  );
}

#[tokio::test]
async fn invalid_splits_and_overflowing_fees_are_rejected_before_submission() {
  let mint = FakeMint::with_fee(2000);
  let mut wallet = mint.wallet().await;
  let quote = wallet.create_mint_quote(3, None).await.unwrap();
  let proofs = wallet.mint_proofs(3, &quote, None).await.unwrap();
  let melt = wallet.create_melt_quote("invoice").await.unwrap();
  let mut unverified = proofs.clone();
  for p in &mut unverified {
    p.extra.clear();
  }
  unverified[0].amount = u64::MAX;
  let overflow = WalletError::Invalid("amount overflow");
  assert_eq!(
    wallet.send(1, &unverified, Default::default()).await,
    Err(overflow.clone())
  );
  assert_eq!(
    wallet.melt_proofs(&melt, &unverified).await,
    Err(overflow.clone())
  );
  assert_eq!(
    wallet
      .receive(&Token::new(MINT, proofs.clone()), None)
      .await,
    Err(WalletError::InsufficientFunds)
  );
  let fees = SendOptions {
    include_fees: true,
    p2pk: None,
  };
  let large = 512u64 * 4097;
  assert_eq!(
    wallet.send(large, &proofs, fees.clone()).await,
    Err(INVALID_OUTPUT)
  );
  let mut many = unverified[0].clone();
  many.amount = large;
  let invalid_lock = SendOptions {
    p2pk: Some("invalid".into()),
    include_fees: false,
  };
  assert!(
    wallet
      .send(1, std::slice::from_ref(&many), invalid_lock)
      .await
      .is_err()
  );
  assert_eq!(
    wallet
      .send(1, std::slice::from_ref(&many), Default::default())
      .await,
    Err(INVALID_OUTPUT)
  );
  let mut active = mint.keyset.clone();
  active.input_fee_ppk = u64::MAX;
  wallet.active = Arc::new(active);
  assert_eq!(
    wallet.send(3, &proofs, fees.clone()).await,
    Err(overflow.clone())
  );
  let mut large_denomination = mint.keyset.clone();
  large_denomination.keys = ::cashu::Keys::new(
    [(
      Amount::from(u64::MAX),
      mint.private[&Amount::ONE].public_key(),
    )]
    .into(),
  );
  wallet.active = Arc::new(large_denomination);
  assert_eq!(
    wallet.send(u64::MAX, &proofs, fees).await,
    Err(overflow.clone())
  );
  wallet.keysets[0].input_fee_ppk = u64::MAX;
  assert_eq!(
    wallet.send(1, &proofs, Default::default()).await,
    Err(overflow)
  );
  assert_eq!(mint.count("swap"), 0);
  assert_eq!(mint.count("melt/bolt11"), 0);
}
