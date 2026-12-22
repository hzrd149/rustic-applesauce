use tokio::time::{Instant, advance};

use super::*;

fn paid() -> Transaction {
  Transaction {
    state: TransactionState::Settled,
    ..transaction()
  }
}

#[tokio::test]
async fn wallet_payment_methods_preserve_amount_preimage_tlv_and_invoice_options() {
  let pool = TestPool::new();
  let wallet = WalletConnect::new(client_options(&pool)).unwrap();
  let options = service_options(&pool)
    .with_method(|p: PayInvoiceMethod| async move {
      assert_eq!(p.invoice, "invoice");
      assert_eq!(p.amount, Some(12));
      assert!(p.id.is_none());
      Ok(Payment {
        preimage: "sent".into(),
        fees_paid: Some(1),
      })
    })
    .with_method(|p: PayKeysendMethod| async move {
      assert_eq!(p.pubkey, "recipient");
      assert_eq!(p.amount, 200);
      assert_eq!(p.tlv_records.unwrap()[0].r#type, 761);
      Ok(Payment {
        preimage: p.preimage.unwrap(),
        fees_paid: None,
      })
    })
    .with_method(|p: MakeInvoiceMethod| async move {
      assert_eq!(p.amount, 50);
      assert_eq!(p.expiry, Some(300));
      assert_eq!(p.description.as_deref(), Some("memo"));
      Ok(Transaction {
        amount: p.amount,
        description: p.description,
        invoice: Some("invoice".into()),
        ..transaction()
      })
    })
    .with_handler("lookup_invoice", |params| async move {
      assert_eq!(params, json!({"invoice":"invoice"}));
      Ok(json!(paid()))
    })
    .with_handler("list_transactions", |p| async move {
      assert_eq!(
        p,
        json!({"type":"incoming","limit":1,"offset":5,"unpaid":false,"from":1,"until":100})
      );
      Ok(json!({"transactions":[paid()],"total_count":9}))
    });
  let mut service = WalletService::new(options).unwrap();
  service.start().await.unwrap();
  let payment = wallet.pay_invoice("invoice", Some(12)).await.unwrap();
  assert_eq!(payment.preimage, "sent");
  assert_eq!(payment.fees_paid, Some(1));
  let keysend = wallet
    .pay_keysend(
      "recipient",
      200,
      Some("chosen".into()),
      Some(vec![TlvRecord {
        r#type: 761,
        value: "memo".into(),
      }]),
    )
    .await
    .unwrap();
  assert_eq!(keysend.preimage, "chosen");
  let invoice = wallet
    .make_invoice(
      50,
      MakeInvoiceMethod {
        amount: 99,
        description: Some("memo".into()),
        expiry: Some(300),
        description_hash: None,
      },
    )
    .await
    .unwrap();
  assert_eq!(invoice.amount, 50);
  assert_eq!(invoice.description.as_deref(), Some("memo"));
  assert_eq!(
    wallet
      .lookup_invoice(None, invoice.invoice)
      .await
      .unwrap()
      .state,
    TransactionState::Settled
  );
  assert!(wallet.lookup_invoice(None, None).await.is_err());
  let transactions = wallet
    .list_transactions(ListTransactionsMethod {
      from: Some(1),
      until: Some(100),
      limit: Some(1),
      offset: Some(5),
      unpaid: Some(false),
      r#type: Some(TransactionType::Incoming),
    })
    .await
    .unwrap();
  assert_eq!(transactions.total_count, Some(9));
  assert_eq!(transactions.transactions.len(), 1);
  assert_eq!(
    transactions.transactions[0].state,
    TransactionState::Settled
  );
}

#[tokio::test(start_paused = true)]
async fn wallet_multiple_payments_collect_one_reply_per_item_and_bound_incomplete_batches() {
  let pool = TestPool::new();
  let wallet = WalletConnect::new(client_options(&pool)).unwrap();
  let options = service_options(&pool)
    .with_handler("multi_pay_invoice", |p| async move {
      assert_eq!(p["invoices"][0], json!({"id":"one","invoice":"first"}));
      assert_eq!(
        p["invoices"][1],
        json!({"id":"two","invoice":"second","amount":42})
      );
      Ok(json!([{"preimage":"p1"},{"preimage":"p2","fees_paid":1}]))
    })
    .with_handler("multi_pay_keysend", |p| async move {
      assert_eq!(p["keysends"][0], json!({"amount":12,"pubkey":"recipient"}));
      Ok(json!([{"preimage":"p3"}]))
    });
  let mut service = WalletService::new(options).unwrap();
  service.start().await.unwrap();
  assert!(
    wallet
      .pay_multiple_invoices(vec![])
      .await
      .unwrap()
      .is_empty()
  );
  assert!(pool.sent(WALLET_REQUEST_KIND).is_empty());
  let result = wallet
    .pay_multiple_invoices(vec![
      PayInvoiceMethod {
        invoice: "first".into(),
        id: Some("one".into()),
        amount: None,
      },
      PayInvoiceMethod {
        invoice: "second".into(),
        id: Some("two".into()),
        amount: Some(42),
      },
    ])
    .await
    .unwrap();
  assert_eq!(result.len(), 2);
  assert_eq!(result[0].preimage, "p1");
  assert_eq!(result[1].preimage, "p2");
  assert_eq!(result[1].fees_paid, Some(1));
  let keysend = PayKeysendMethod {
    pubkey: "recipient".into(),
    amount: 12,
    ..Default::default()
  };
  let result = wallet
    .pay_multiple_keysend(vec![keysend.clone()])
    .await
    .unwrap();
  assert_eq!(result.len(), 1);
  assert_eq!(result[0].preimage, "p3");
  let start = Instant::now();
  assert_eq!(
    wallet
      .pay_multiple_keysend(vec![keysend.clone(), keysend])
      .await
      .err(),
    Some(WalletConnectError::Timeout)
  );
  assert_eq!(start.elapsed(), wallet.default_timeout);
}

#[tokio::test(start_paused = true)]
async fn wallet_wait_for_paid_polls_without_expiry_and_stops_at_settlement_or_expiration() {
  let pool = TestPool::new();
  let wallet = WalletConnect::new(client_options(&pool)).unwrap();
  let count = Arc::new(AtomicUsize::new(0));
  let options = service_options(&pool).with_method({
    let count = count.clone();
    move |lookup: LookupInvoiceMethod| {
      let call = count.fetch_add(1, Ordering::SeqCst);
      async move {
        assert_eq!(lookup.payment_hash, transaction().payment_hash);
        Ok(match call {
          0 | 1 => transaction(),
          2 => paid(),
          _ => Transaction {
            state: TransactionState::Expired,
            ..transaction()
          },
        })
      }
    }
  });
  let mut service = WalletService::new(options).unwrap();
  service.start().await.unwrap();
  let interval = WaitForPaidOptions {
    poll_interval: Duration::from_secs(1),
  };
  let start = Instant::now();
  let lookup = LookupInvoiceMethod {
    payment_hash: transaction().payment_hash,
    invoice: None,
  };
  let settled = wallet.wait_for_paid(lookup, interval).await.unwrap();
  assert_eq!(settled.state, TransactionState::Settled);
  assert_eq!(count.load(Ordering::SeqCst), 3);
  assert_eq!(start.elapsed(), Duration::from_secs(2));
  assert_eq!(
    wallet.wait_for_paid(transaction(), interval).await.err(),
    Some(WalletConnectError::InvoiceExpired)
  );
  let expiring = Transaction {
    expires_at: Some(unix_now() + 2),
    ..transaction()
  };
  assert_eq!(
    wallet
      .wait_for_paid(expiring, Default::default())
      .await
      .err(),
    Some(WalletConnectError::InvoiceExpired)
  );
  assert_eq!(count.load(Ordering::SeqCst), 4);
}

#[tokio::test(start_paused = true)]
async fn wallet_wait_for_paid_selects_receipts_by_hash_and_clamps_the_notification_timer() {
  let pool = TestPool::new();
  let wallet = WalletConnect::new(client_options(&pool)).unwrap();
  let mut options = service_options(&pool);
  options.notifications = support().notifications;
  let mut service = WalletService::new(options).unwrap();
  service.start().await.unwrap();
  assert!(wallet.supports_notifications().await.unwrap());
  let mut pending = Box::pin(wallet.wait_for_paid(transaction(), Default::default()));
  assert!(futures_util::poll!(&mut pending).is_pending());
  let wrong = Transaction {
    payment_hash: Some("b".repeat(64)),
    ..paid()
  };
  service
    .notify(NotificationType::PaymentReceived, wrong, false)
    .await
    .unwrap();
  service
    .notify(NotificationType::PaymentSent, paid(), false)
    .await
    .unwrap();
  advance(Duration::from_secs(60)).await;
  assert!(futures_util::poll!(&mut pending).is_pending());
  service
    .notify(NotificationType::PaymentReceived, paid(), false)
    .await
    .unwrap();
  let received = pending.await.unwrap();
  assert_eq!(received.state, TransactionState::Settled);
  assert_eq!(received.payment_hash, transaction().payment_hash);
  let long = Transaction {
    expires_at: Some(unix_now() + 365 * 24 * 60 * 60),
    ..transaction()
  };
  let start = Instant::now();
  let result = wallet.wait_for_paid(long, Default::default()).await;
  assert_eq!(result.err(), Some(WalletConnectError::InvoiceExpired));
  assert_eq!(start.elapsed(), Duration::from_millis(i32::MAX as u64));
  assert!(pool.sent(WALLET_REQUEST_KIND).is_empty());
}

#[tokio::test]
async fn wallet_wait_for_paid_validates_state_hash_and_expiry_before_subscribing() {
  let pool = TestPool::new();
  let wallet = WalletConnect::new(client_options(&pool)).unwrap();
  let settled = wallet
    .wait_for_paid(paid(), Default::default())
    .await
    .unwrap();
  assert_eq!(settled.state, TransactionState::Settled);
  for (txn, expected) in [
    (
      Transaction {
        payment_hash: None,
        ..transaction()
      },
      WalletConnectError::Invalid("invoice is missing payment hash"),
    ),
    (
      Transaction {
        expires_at: Some(unix_now() - 1),
        ..transaction()
      },
      WalletConnectError::InvoiceExpired,
    ),
    (
      Transaction {
        state: TransactionState::Expired,
        ..transaction()
      },
      WalletConnectError::InvoiceExpired,
    ),
  ] {
    assert!(
      matches!(wallet.wait_for_paid(txn,Default::default()).await, Err(actual) if expected==actual)
    );
  }
  assert_eq!(pool.subscriptions.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn wallet_typed_cashu_methods_exchange_requested_fields_without_payments() {
  let pool = TestPool::new();
  let wallet = WalletConnect::new(client_options(&pool)).unwrap();
  let options = service_options(&pool)
    .with_method(|p: CashuWithdrawMethod| async move {
      assert_eq!(p.amount, 12);
      assert_eq!(p.unit, "sat");
      assert_eq!(p.proofs.unwrap(), [4, 8]);
      assert_eq!(p.mints.unwrap(), ["https://mint.example"]);
      assert_eq!(p.p2pk.as_deref(), Some("public-key"));
      Ok(CashuToken {
        token: "fixture".into(),
      })
    })
    .with_method(|p: CashuDepositMethod| async move {
      assert_eq!(p.token, "fixture");
      Ok(CashuResult { success: true })
    })
    .with_method(|p: CashuPayRequestMethod| async move {
      assert_eq!(p.request, "fixture");
      Ok(CashuResult { success: true })
    })
    .with_method(|_: CashuListMintsMethod| async {
      Ok(CashuMints {
        mints: vec![CashuMintInfo {
          url: "https://mint.example".to_owned(),
          balances: [("sat".into(), 12)].into(),
        }],
      })
    });
  let mut service = WalletService::new(options).unwrap();
  service.start().await.unwrap();
  let mints = wallet.request(CashuListMintsMethod {}).await.unwrap();
  assert_eq!(mints.mints[0].balances["sat"], 12);
  let token = wallet
    .request(CashuWithdrawMethod {
      amount: 12,
      unit: "sat".into(),
      mints: Some(vec![mints.mints[0].url.clone()]),
      proofs: Some(vec![4, 8]),
      p2pk: Some("public-key".into()),
    })
    .await
    .unwrap();
  assert_eq!(token.token, "fixture");
  assert!(
    wallet
      .request(CashuDepositMethod { token: token.token })
      .await
      .unwrap()
      .success
  );
  assert!(
    wallet
      .request(CashuPayRequestMethod {
        request: "fixture".into()
      })
      .await
      .unwrap()
      .success
  );
}

#[test]
fn wallet_inbound_method_unions_preserve_typed_request_shape_and_reject_wrong_families() {
  let cases = [
    ("get_balance", json!({})),
    ("get_info", json!({})),
    ("list_transactions", json!({"limit":5,"type":"incoming"})),
    ("pay_invoice", json!({"invoice":"sample"})),
    (
      "multi_pay_invoice",
      json!({"invoices":[{"invoice":"sample"}]}),
    ),
    ("pay_keysend", json!({"amount":12,"pubkey":"recipient"})),
    (
      "multi_pay_keysend",
      json!({"keysends":[{"amount":12,"pubkey":"recipient"}]}),
    ),
    ("make_invoice", json!({"amount":250})),
    ("lookup_invoice", json!({"invoice":"sample"})),
    ("cashu_withdraw", json!({"amount":12,"unit":"sat"})),
    ("cashu_deposit", json!({"token":"fixture"})),
    ("cashu_pay_request", json!({"request":"fixture"})),
    ("cashu_list_mints", json!({})),
  ];
  for (method, params) in cases {
    let malformed = WalletRequest {
      method: method.to_owned(),
      params: Value::Null,
    };
    assert!(CommonWalletMethods::try_from(malformed.clone()).is_err());
    assert!(CashuWalletMethods::try_from(malformed).is_err());
    let wire = json!({"method":method,"params":params});
    let request = serde_json::from_value::<WalletRequest>(wire.clone()).unwrap();
    let common = CommonWalletMethods::try_from(request.clone());
    let cashu = CashuWalletMethods::try_from(request);
    if method.starts_with("cashu_") {
      assert!(common.is_err());
      assert_eq!(serde_json::to_value(cashu.unwrap()).unwrap(), wire);
    } else {
      assert!(cashu.is_err());
      assert_eq!(serde_json::to_value(common.unwrap()).unwrap(), wire);
    }
  }
  let wrong = WalletRequest {
    method: "pay_invoice".into(),
    params: json!({"invoice":42}),
  };
  assert!(CommonWalletMethods::try_from(wrong).is_err());
}

#[tokio::test(start_paused = true)]
async fn wallet_expiry_covers_negotiation_and_an_immediate_receipt_is_not_lost() {
  let pool = TestPool::new();
  let wallet = WalletConnect::new(client_options(&pool)).unwrap();
  let expiring = Transaction {
    expires_at: Some(unix_now() + 1),
    ..transaction()
  };
  let result = wallet.wait_for_paid(expiring, Default::default()).await;
  assert_eq!(result.err(), Some(WalletConnectError::InvoiceExpired));
  let pending = wallet.wait_for_paid(transaction(), Default::default());
  tokio::pin!(pending);
  assert!(futures_util::poll!(&mut pending).is_pending());
  let mut options = service_options(&pool);
  options.notifications = support().notifications;
  let mut service = WalletService::new(options).unwrap();
  service.start().await.unwrap();
  service
    .notify(NotificationType::PaymentReceived, paid(), false)
    .await
    .unwrap();
  let result = tokio::time::timeout(Duration::from_secs(2), pending)
    .await
    .unwrap()
    .unwrap();
  assert_eq!(result.state, TransactionState::Settled);
}

#[tokio::test(start_paused = true)]
async fn wallet_payment_batches_report_invalid_results_rejections_and_relay_failure() {
  let pool = TestPool::new();
  let wallet = WalletConnect::new(client_options(&pool)).unwrap();
  let options = service_options(&pool).with_handler("multi_pay_invoice", |params| async move {
    if params["invoices"][0]["invoice"] == "missing" {
      Err(create_wallet_error(WalletErrorCode::NotFound, "missing"))
    } else {
      Ok(json!([{"unrecognized":"value"}]))
    }
  });
  let mut service = WalletService::new(options).unwrap();
  service.start().await.unwrap();
  for (invoice, expected) in [
    (
      "missing",
      WalletConnectError::Wallet(create_wallet_error(WalletErrorCode::NotFound, "missing")),
    ),
    ("bad", WalletConnectError::Invalid("invalid wallet message")),
    (
      "disabled",
      WalletConnectError::Signer(SignerError::Rejected),
    ),
  ] {
    pool
      .fail_publish
      .store(invoice == "disabled", Ordering::SeqCst);
    let invoices = vec![PayInvoiceMethod {
      invoice: invoice.into(),
      ..Default::default()
    }];
    assert_eq!(
      wallet.pay_multiple_invoices(invoices).await.err(),
      Some(expected)
    );
  }
  assert_eq!(
    wallet
      .wait_for_paid(LookupInvoiceMethod::default(), Default::default())
      .await
      .err(),
    Some(WalletConnectError::Invalid(
      "missing payment hash or invoice"
    ))
  );
  assert_eq!(
    wallet
      .wait_for_paid(transaction(), Default::default())
      .await
      .err(),
    Some(WalletConnectError::Signer(SignerError::Rejected))
  );
}

#[tokio::test]
async fn wallet_wait_for_paid_surfaces_corrupt_notifications() {
  let pool = TestPool::new();
  let wallet = WalletConnect::new(client_options(&pool)).unwrap();
  let mut options = service_options(&pool);
  options.notifications = support().notifications;
  let mut service = WalletService::new(options).unwrap();
  service.start().await.unwrap();
  assert!(wallet.supports_notifications().await.unwrap());
  let mut pending = Box::pin(wallet.wait_for_paid(transaction(), Default::default()));
  assert!(futures_util::poll!(&mut pending).is_pending());
  let mut invalid = signed_request().await;
  invalid.kind = WALLET_NOTIFICATION_KIND;
  invalid.pubkey = key(2).public_key();
  invalid.tags = vec![vec!["p".into(), key(1).public_key()]];
  pool.emit(invalid);
  let result = tokio::time::timeout(Duration::from_secs(2), pending)
    .await
    .unwrap();
  assert_eq!(
    result.err(),
    Some(WalletConnectError::Invalid(
      "invalid notification event signature"
    ))
  );
}
