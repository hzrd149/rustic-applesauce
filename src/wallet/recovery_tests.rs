use async_trait::async_trait;
use parking_lot::Mutex;
use std::collections::BTreeMap;

use super::*;
use crate::{
  helpers::CachedEvent,
  signers::PrivateKeySigner,
  wallet::{
    KeyValueCouch, RecoveryStorage, create_nutzap_info_pubkey_tag,
    fake_mint::{FakeMint, MINT},
    get_nutzap_comment, get_nutzap_p2pk_pubkey, get_nutzap_recipient,
    tests::{InvalidSigner, RefusingSigner, event, key, proof, signer, token},
    unlock_token_content,
  },
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Failure {
  Read,
  List,
  Write,
  Outputs,
  Proofs,
  Events,
  Accepted,
  Cleanup,
  Lease,
}
#[derive(Clone, Default)]
struct Backend(Arc<Mutex<BackendState>>);
#[derive(Default)]
struct BackendState {
  ignore_token_writes: bool,
  records: BTreeMap<String, String>,
  fail: Option<Failure>,
  locks: Vec<String>,
  cancel_on_save: Option<(MintStage, CancellationToken)>,
  failed_read: Option<(String, usize)>,
}

impl Backend {
  fn fail(&self, point: Failure) {
    self.0.lock().fail = Some(point);
  }
  fn check(&self, point: Failure) -> WalletResult<()> {
    let mut state = self.0.lock();
    if state.fail == Some(point) {
      state.fail = None;
      return Err(WalletError::Storage);
    }
    Ok(())
  }
}
#[async_trait]
impl RecoveryStorage for Backend {
  async fn get_item(&self, key: &str) -> WalletResult<Option<String>> {
    self.check(Failure::Read)?;
    let mut state = self.0.lock();
    if let Some((target, remaining)) = state.failed_read.as_mut()
      && target == key
    {
      *remaining -= 1;
      if *remaining == 0 {
        state.failed_read = None;
        return Err(WalletError::Storage);
      }
    }
    Ok(state.records.get(key).cloned())
  }
  async fn set_item(&self, key: &str, value: &str) -> WalletResult<()> {
    self.check(Failure::Write)?;
    if key == "tokens" && self.0.lock().ignore_token_writes {
      return Ok(());
    }
    let data: Value = serde_json::from_str(value).unwrap();
    if data["accepted"].is_array() {
      self.check(Failure::Accepted)?;
    } else if data["events"].is_array() {
      self.check(Failure::Events)?;
    } else if data["token"].is_object() {
      self.check(Failure::Proofs)?;
    } else if data["preview"].is_object() {
      self.check(Failure::Outputs)?;
    }
    let mut state = self.0.lock();
    state.records.insert(key.into(), value.into());
    if let Some((stage, signal)) = &state.cancel_on_save
      && data["owner"].is_string()
    {
      let record: MintRecord = serde_json::from_value(data).unwrap();
      if record.metadata().stage == *stage {
        signal.cancel();
      }
    }
    Ok(())
  }
  async fn remove_item(&self, key: &str) -> WalletResult<()> {
    self.check(Failure::Cleanup)?;
    self.0.lock().records.remove(key);
    Ok(())
  }
  async fn keys(&self) -> WalletResult<Vec<String>> {
    self.check(Failure::List)?;
    Ok(self.0.lock().records.keys().cloned().collect())
  }
  async fn acquire(&self, key: &str) -> WalletResult<Box<dyn Send + Sync>> {
    self.check(Failure::Lease)?;
    self.0.lock().locks.push(key.into());
    Ok(Box::new(()))
  }
}

#[derive(Default)]
struct Delivery {
  attempts: Vec<(Event, Option<Vec<String>>)>,
  accepted: Vec<Event>,
  fail_at: Option<usize>,
}
struct Fixture {
  backend: Backend,
  mint: Arc<FakeMint>,
  options: MintRecoveryOptions,
  delivery: Arc<Mutex<Delivery>>,
}
impl Fixture {
  fn new() -> Self {
    let mint = FakeMint::new();
    let signer = signer();
    let backend = Backend::default();
    let delivery = Arc::new(Mutex::new(Delivery::default()));
    let output = delivery.clone();
    let mut options = MintRecoveryOptions::new(
      RecoveryStore::new(backend.clone()),
      signer.public_key(),
      signer,
      move |event, relays| {
        let output = output.clone();
        async move {
          let mut state = output.lock();
          state.attempts.push((event, relays));
          if state.fail_at == Some(state.attempts.len()) {
            return Err(WalletError::Publish);
          }
          Ok(())
        }
      },
    );
    let accepted = delivery.clone();
    options.on_accepted = Some(Arc::new(move |event| accepted.lock().accepted.push(event)));
    options.wallets = mint.provider();
    Self {
      backend,
      mint,
      options,
      delivery,
    }
  }
  fn recovery(&self) -> MintRecovery {
    MintRecovery::new(self.options.clone())
  }
  fn input(&self) -> PrepareMintOptions {
    PrepareMintOptions {
      mint: MINT.into(),
      amount: 3,
      ..Default::default()
    }
  }
  fn zap(&self) -> MintNutzap {
    MintNutzap {
      recipient: event(1).pubkey,
      p2pk: create_nutzap_info_pubkey_tag(&key())[1].clone(),
      relays: vec!["wss://recipient.test".into()],
      comment: Some("tip".into()),
      event: None,
    }
  }
  async fn prepare(&self) -> PendingMint {
    self.recovery().prepare(self.input()).await.unwrap()
  }
  async fn resume(&self, pending: &PendingMint) -> WalletResult<()> {
    self
      .recovery()
      .resume(&pending.id, ResumeMintOptions::default())
      .await
  }
  async fn saved(&self, pending: &PendingMint) -> Value {
    let raw = self
      .options
      .storage
      .get_item(&self.recovery().key(&pending.id))
      .await
      .unwrap()
      .unwrap();
    serde_json::from_str(&raw).unwrap()
  }
  async fn pending(&self) -> PendingMint {
    self.recovery().get_pending().await.unwrap().pop().unwrap()
  }
}

#[tokio::test]
async fn quote_journals_are_owner_scoped_and_persisted_before_returning_the_invoice() {
  let f = Fixture::new();
  let pending = f.prepare().await;
  assert_eq!(pending.id, r#"["https://mint.example","q1"]"#);
  assert_eq!(pending.amount, 3);
  assert_eq!(pending.stage, MintStage::Quote);
  assert_eq!(f.pending().await, pending);
  assert_eq!(f.saved(&pending).await["quote"]["amount"], "3");
  assert!(
    f.options.storage.keys().await.unwrap()[0]
      .ends_with("%5B%22https%3A%2F%2Fmint.example%22%2C%22q1%22%5D")
  );
  let mut mismatched = pending.quote.clone();
  mismatched.amount += 1;
  assert!(
    f.recovery()
      .adopt_quote(f.input(), mismatched)
      .await
      .is_err()
  );
  let mut same = f.input();
  same.mint.push_str("///");
  assert_eq!(
    f.recovery()
      .adopt_quote(same, pending.quote.clone())
      .await
      .unwrap(),
    pending
  );
  let mut changed = f.input();
  changed.nutzap = Some(f.zap());
  assert_eq!(
    f.recovery()
      .adopt_quote(changed, pending.quote.clone())
      .await,
    Err(CONFLICT)
  );
  f.mint.state.lock().quote.quote = "q2".into();
  let next = f.prepare().await;
  assert_ne!(next.id, pending.id);
  assert_eq!(f.recovery().get_pending().await.unwrap().len(), 2);
  let mut other = f.options.clone();
  other.owner = "other".into();
  assert!(
    MintRecovery::new(other)
      .get_pending()
      .await
      .unwrap()
      .is_empty()
  );
  assert!(
    f.recovery()
      .resume("absent", Default::default())
      .await
      .is_err()
  );
  assert!(
    f.backend
      .0
      .lock()
      .locks
      .iter()
      .any(|key| key == &f.recovery().key(&pending.id))
  );
}

#[tokio::test]
async fn journal_and_input_checks_precede_payable_invoice_creation() {
  let f = Fixture::new();
  let mut invalid = f.input();
  invalid.mint = "broken".into();
  let quote = f.mint.state.lock().quote.clone();
  assert!(
    f.recovery()
      .adopt_quote(invalid, quote.clone())
      .await
      .is_err()
  );
  f.backend.fail(Failure::Read);
  assert_eq!(
    f.recovery().adopt_quote(f.input(), quote).await,
    Err(WalletError::Storage)
  );
  let mut bad = f.input();
  bad.amount = 0;
  assert!(f.recovery().prepare(bad).await.is_err());
  let mut zap = f.zap();
  zap.p2pk = "bad".into();
  let mut bad = f.input();
  bad.nutzap = Some(zap.clone());
  assert!(f.recovery().prepare(bad.clone()).await.is_err());
  zap.recipient = "someone else".into();
  zap.event = Some(event(1));
  bad.nutzap = Some(zap);
  assert!(f.recovery().prepare(bad).await.is_err());
  f.backend.fail(Failure::Read);
  assert_eq!(
    f.recovery().prepare(f.input()).await,
    Err(WalletError::Storage)
  );
  f.mint.state.lock().nuts = json!({});
  assert_eq!(f.recovery().prepare(f.input()).await, Err(NO_RESTORE));
  assert_eq!(f.mint.count("mint/quote/bolt11"), 0);
  let f = Fixture::new();
  f.backend.fail(Failure::Write);
  assert_eq!(
    f.recovery().prepare(f.input()).await,
    Err(WalletError::Storage)
  );
  assert!(f.recovery().get_pending().await.unwrap().is_empty());
  let pending = f.prepare().await;
  f.backend.fail(Failure::Lease);
  assert_eq!(f.resume(&pending).await, Err(WalletError::Storage));
  assert_eq!(f.pending().await, pending);
}

#[tokio::test]
async fn journal_lookup_and_invoice_failures_preserve_the_pending_operation() {
  let f = Fixture::new();
  let offline = WalletError::Mint("offline");
  f.mint.answer("info", Err(offline.clone()));
  assert_eq!(f.recovery().prepare(f.input()).await, Err(offline.clone()));
  f.mint.answer("mint/quote/bolt11", Err(offline.clone()));
  assert_eq!(f.recovery().prepare(f.input()).await, Err(offline.clone()));
  let pending = f.prepare().await;
  for failure in [Failure::List, Failure::Read] {
    f.backend.fail(failure);
    assert_eq!(f.recovery().get_pending().await, Err(WalletError::Storage));
  }
  f.backend.fail(Failure::Read);
  assert_eq!(f.resume(&pending).await, Err(WalletError::Storage));
  let broken_key = format!("{}%FF", f.recovery().prefix);
  f.options
    .storage
    .set_item(&broken_key, "null")
    .await
    .unwrap();
  assert_eq!(f.recovery().get_pending().await, Err(BAD_RECORD));
  f.options.storage.remove_item(&broken_key).await.unwrap();
  f.options.wallets.clear();
  f.mint.answer("info", Err(offline.clone()));
  assert_eq!(f.resume(&pending).await, Err(offline.clone()));
  f.mint.answer("mint/quote/bolt11/q1", Err(offline.clone()));
  assert_eq!(f.resume(&pending).await, Err(offline));
  assert_eq!(f.pending().await, pending);
  assert_eq!(f.mint.count("mint/bolt11"), 0);
  f.resume(&pending).await.unwrap();
}

#[tokio::test]
async fn cancelling_or_rejecting_a_quote_callback_never_begins_issuance() {
  let f = Fixture::new();
  let pending = f.prepare().await;
  let recovery = f.recovery();
  let reject =
    ResumeMintOptions::default().with_on_quote(|_| std::future::ready(Err(WalletError::Storage)));
  assert_eq!(
    recovery.resume(&pending.id, reject).await,
    Err(WalletError::Storage)
  );
  let options = ResumeMintOptions::default();
  let signal = options.signal.clone();
  let cancel = options.with_on_quote(move |_| {
    signal.cancel();
    std::future::ready(Ok(()))
  });
  assert_eq!(
    recovery.resume(&pending.id, cancel).await,
    Err(WalletError::Cancelled)
  );
  f.mint.state.lock().quote.state = MintQuoteState::Unpaid;
  let mut custom = f.options.clone();
  custom.wait_for_quote = Some(Arc::new(|_, _, _| {
    Box::pin(async { Err(WalletError::Timeout) })
  }));
  assert_eq!(
    MintRecovery::new(custom.clone())
      .resume(&pending.id, Default::default())
      .await,
    Err(WalletError::Timeout)
  );
  custom.wait_for_quote = Some(Arc::new(|_, _, options| {
    Box::pin(async move {
      options.signal.cancel();
      Ok(())
    })
  }));
  assert_eq!(
    MintRecovery::new(custom.clone())
      .resume(&pending.id, Default::default())
      .await,
    Err(WalletError::Cancelled)
  );
  let mint = f.mint.clone();
  custom.wait_for_quote = Some(Arc::new(move |_, _, _| {
    mint.answer("mint/quote/bolt11/q1", Err(WalletError::Mint("offline")));
    Box::pin(async { Ok(()) })
  }));
  assert_eq!(
    MintRecovery::new(custom)
      .resume(&pending.id, Default::default())
      .await,
    Err(WalletError::Mint("offline"))
  );
  assert_eq!(f.pending().await, pending);
  assert_eq!(f.mint.count("mint/bolt11"), 0);
}

#[tokio::test]
async fn lost_response_restores_original_outputs_and_retries_the_exact_same_signed_events() {
  let f = Fixture::new();
  let pending = f.prepare().await;
  f.mint.state.lock().lose_response = true;
  assert_eq!(
    f.resume(&pending).await,
    Err(WalletError::Mint("lost response"))
  );
  assert_eq!(f.pending().await.stage, MintStage::Outputs);
  let before = f.saved(&pending).await;
  assert!(before["token"].is_null());
  f.mint
    .answer("restore", Ok(json!({"outputs":[],"signatures":[]})));
  assert!(f.resume(&pending).await.is_err());
  assert_eq!(f.saved(&pending).await, before);
  let valid = f.mint.state.lock().restore.clone().unwrap();
  let mut duplicate = valid.clone();
  duplicate["outputs"][1] = duplicate["outputs"][0].clone();
  let mut wrong_amount = valid.clone();
  wrong_amount["signatures"][0]["amount"] = json!(9);
  let mut wrong_keyset = valid.clone();
  wrong_keyset["signatures"][0]["id"] = json!("0011223344556677");
  for invalid in [duplicate, wrong_amount, wrong_keyset] {
    f.mint.answer("restore", Ok(invalid));
    assert!(f.resume(&pending).await.is_err());
    assert_eq!(f.saved(&pending).await, before);
  }
  f.delivery.lock().fail_at = Some(2);
  assert_eq!(f.resume(&pending).await, Err(WalletError::Publish));
  assert_eq!(f.pending().await.stage, MintStage::Events);
  let journal = f.saved(&pending).await;
  let events: Vec<Event> = serde_json::from_value(journal["events"].clone()).unwrap();
  assert_eq!(journal["accepted"], json!([events[0].id]));
  assert!(events.iter().all(verify_event));
  let mut token = CachedEvent::new(events[0].clone());
  let content = unlock_token_content(&mut token, &*signer()).await.unwrap();
  f.mint.verify(content.proofs.clone());
  f.delivery.lock().accepted.clear();
  f.resume(&pending).await.unwrap();
  assert_eq!(f.mint.count("mint/bolt11"), 1);
  assert_eq!(f.mint.count("restore"), 5);
  assert!(f.recovery().get_pending().await.unwrap().is_empty());
  let delivered = f.delivery.lock();
  assert_eq!(delivered.accepted, events);
  assert_eq!(delivered.attempts.len(), 3);
  assert_eq!(delivered.attempts[1], delivered.attempts[2]);
}

#[tokio::test]
async fn interruption_at_each_journal_boundary_resumes_without_issuing_twice() {
  for (failure, stage) in [
    (Failure::Outputs, MintStage::Quote),
    (Failure::Proofs, MintStage::Outputs),
    (Failure::Events, MintStage::Proofs),
    (Failure::Accepted, MintStage::Events),
    (Failure::Cleanup, MintStage::Events),
  ] {
    let f = Fixture::new();
    let pending = f.prepare().await;
    f.backend.fail(failure);
    assert_eq!(f.resume(&pending).await, Err(WalletError::Storage));
    assert_eq!(f.pending().await.stage, stage);
    assert_eq!(
      f.mint.count("mint/bolt11"),
      usize::from(failure != Failure::Outputs)
    );
    let before = f.delivery.lock().attempts.clone();
    if failure != Failure::Accepted && failure != Failure::Cleanup {
      assert!(before.is_empty());
    }
    f.resume(&pending).await.unwrap();
    assert_eq!(f.mint.count("mint/bolt11"), 1);
    let output = f.delivery.lock();
    assert_eq!(
      output.attempts.len(),
      if failure == Failure::Accepted { 3 } else { 2 }
    );
    if failure == Failure::Accepted {
      assert_eq!(output.attempts[0], output.attempts[1]);
    }
  }
}

#[tokio::test]
async fn changing_signers_keeps_minted_proofs_out_of_the_spendable_couch() {
  let f = Fixture::new();
  let pending = f.prepare().await;
  let mut wrong = f.options.clone();
  wrong.signer = Arc::new(PrivateKeySigner::from_bytes(&[2; 32]).unwrap());
  assert_eq!(
    MintRecovery::new(wrong)
      .resume(&pending.id, Default::default())
      .await,
    Err(WalletError::Signer)
  );
  assert_eq!(f.pending().await.stage, MintStage::Proofs);
  assert!(
    KeyValueCouch::new(f.options.storage.clone())
      .get_all()
      .await
      .unwrap()
      .is_empty()
  );
  assert!(f.delivery.lock().attempts.is_empty());
  f.resume(&pending).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn timeout_abort_and_competing_resumes_preserve_ownership_and_the_quote() {
  let f = Fixture::new();
  f.mint.state.lock().nuts = json!({"9":{"supported":true}});
  f.mint.state.lock().quote.state = MintQuoteState::Unpaid;
  let pending = f.prepare().await;
  let cancelled = ResumeMintOptions::default();
  cancelled.signal.cancel();
  let recovery = f.recovery();
  assert_eq!(
    recovery.resume(&pending.id, cancelled).await,
    Err(WalletError::Cancelled)
  );
  let wait = ResumeMintOptions::default().with_on_quote(|_| std::future::pending());
  let mut blocked = Box::pin(recovery.resume(&pending.id, wait));
  assert!(futures_util::poll!(&mut blocked).is_pending());
  assert_eq!(f.resume(&pending).await, Err(WalletError::Busy));
  let other = Fixture::new();
  let second = other.prepare().await;
  assert_eq!(second.id, pending.id);
  other.resume(&second).await.unwrap();
  drop(blocked);
  let timeout = ResumeMintOptions {
    timeout: Duration::from_secs(2),
    ..Default::default()
  };
  assert_eq!(
    recovery.resume(&pending.id, timeout).await,
    Err(WalletError::Timeout)
  );
  assert_eq!(f.pending().await, pending);
  let mut custom = f.options.clone();
  custom.wait_for_quote = Some(Arc::new(|_, _, _| Box::pin(std::future::ready(Ok(())))));
  assert!(
    MintRecovery::new(custom)
      .resume(&pending.id, Default::default())
      .await
      .is_err()
  );
  f.mint.state.lock().quote.amount = 4;
  f.mint.state.lock().quote.state = MintQuoteState::Paid;
  assert!(f.resume(&pending).await.is_err());
  f.mint.state.lock().quote.amount = 3;
  f.mint.state.lock().quote.state = MintQuoteState::Issued;
  assert!(f.resume(&pending).await.is_err());
  assert_eq!(f.pending().await, pending);
  let f = Fixture::new();
  f.mint.state.lock().quote.state = MintQuoteState::Unpaid;
  let pending = f.prepare().await;
  f.resume(&pending).await.unwrap();
}
#[tokio::test]
async fn p2pk_nutzap_mints_one_locked_event_and_reuses_its_id_on_rejection() {
  for target in [None, Some(event(1))] {
    let f = Fixture::new();
    let mut zap = f.zap();
    zap.event = target;
    let input = PrepareMintOptions {
      nutzap: Some(zap.clone()),
      ..f.input()
    };
    let pending = f.recovery().prepare(input).await.unwrap();
    f.delivery.lock().fail_at = Some(1);
    assert_eq!(f.resume(&pending).await, Err(WalletError::Publish));
    let event = f.delivery.lock().attempts[0].0.clone();
    assert_eq!(event.kind, NUTZAP_KIND);
    assert_eq!(get_nutzap_recipient(&event).unwrap().pubkey, zap.recipient);
    assert_eq!(get_nutzap_p2pk_pubkey(&event), Some(zap.p2pk));
    assert_eq!(get_nutzap_comment(&event), Some("tip"));
    f.resume(&pending).await.unwrap();
    let delivered = f.delivery.lock();
    assert_eq!(
      delivered.attempts,
      [
        (event.clone(), Some(zap.relays.clone())),
        (event, Some(zap.relays))
      ]
    );
  }
}

#[tokio::test]
async fn malformed_journals_are_preserved_and_never_accepted_or_republished() {
  let f = Fixture::new();
  let pending = f.prepare().await;
  f.delivery.lock().fail_at = Some(1);
  assert!(f.resume(&pending).await.is_err());
  let saved = f.saved(&pending).await;
  let key = f.recovery().key(&pending.id);
  for i in 0..10 {
    let mut broken = saved.clone();
    match i {
      0 => broken["owner"] = json!("other"),
      1 => broken["version"] = json!(2),
      2 => broken["quote"]["amount"] = json!("4"),
      3 => broken["token"]["unit"] = json!("usd"),
      4 => broken["events"][0]["content"] = json!("tampered"),
      5 => broken["accepted"] = json!(["unknown"]),
      6 => broken["token"] = Value::Null,
      7 => broken["token"]["proofs"][0] = json!(r#"{"id":"key","amount":2,"secret":"","C":"C"}"#),
      8 => broken["preview"]["payload"]["quote"] = json!("other"),
      _ => broken = Value::Null,
    }
    let raw = broken.to_string();
    f.options.storage.set_item(&key, &raw).await.unwrap();
    assert!(f.resume(&pending).await.is_err());
    assert!(f.recovery().get_pending().await.is_err());
    assert!(
      f.recovery()
        .adopt_quote(f.input(), pending.quote.clone())
        .await
        .is_err()
    );
    assert_eq!(f.options.storage.get_item(&key).await.unwrap(), Some(raw));
  }
  assert_eq!(f.delivery.lock().attempts.len(), 1);
}

#[tokio::test]
async fn legacy_deposit_migration_preserves_the_original_until_durable_and_removes_couch_duplicates()
 {
  let f = Fixture::new();
  let pending = f.prepare().await;
  let mut legacy = f.saved(&pending).await;
  let key = f.recovery().key(&pending.id);
  f.options.storage.remove_item(&key).await.unwrap();
  let source = RecoveryStore::memory();
  let couch = KeyValueCouch::new(f.options.storage.clone());
  let t = token(3, "legacy");
  legacy["token"] = json!(StoredToken::from(&t));
  for key in ["version", "id"] {
    legacy.as_object_mut().unwrap().remove(key);
  }
  save_recovery(&source, "legacy", &legacy).await.unwrap();
  couch.store(&t).await.unwrap();
  f.backend.fail(Failure::Write);
  assert!(
    f.recovery()
      .import_legacy_deposit("legacy", &couch, Some(&source))
      .await
      .is_err()
  );
  assert_eq!(couch.get_all().await.unwrap(), [t]);
  assert!(source.get_item("legacy").await.unwrap().is_some());
  let imported = f
    .recovery()
    .import_legacy_deposit("legacy", &couch, Some(&source))
    .await
    .unwrap()
    .unwrap();
  assert_eq!(imported.id, pending.id);
  assert_eq!(imported.stage, MintStage::Proofs);
  assert!(couch.get_all().await.unwrap().is_empty());
  assert!(source.keys().await.unwrap().is_empty());
  assert!(
    f.recovery()
      .import_legacy_deposit("absent", &couch, None)
      .await
      .unwrap()
      .is_none()
  );
  assert!(
    f.recovery()
      .import_legacy_deposit(&key, &couch, None)
      .await
      .is_err()
  );
  legacy["owner"] = json!("other");
  save_recovery(&source, "legacy", &legacy).await.unwrap();
  assert!(
    f.recovery()
      .import_legacy_deposit("legacy", &couch, Some(&source))
      .await
      .is_err()
  );
  f.resume(&imported).await.unwrap();
  assert_eq!(f.mint.count("mint/bolt11"), 0);
}

#[tokio::test]
async fn legacy_nutzap_resolves_recipient_relays_and_restores_numeric_proofs() {
  let f = Fixture::new();
  let zap = f.zap();
  let source = RecoveryStore::memory();
  let quote = f.mint.state.lock().quote.clone();
  let secret = json!(["P2PK",{"data":zap.p2pk}]).to_string();
  let legacy = json!({
    "mint": MINT,
    "amount": 3,
    "recipient": zap.recipient,
    "p2pk": zap.p2pk,
    "comment": "legacy",
    "quote": quote,
    "token": token(3, &secret),
  });
  save_recovery(&source, "zap", &legacy).await.unwrap();
  let resolver = |recipient: String| {
    assert_eq!(recipient, zap.recipient);
    std::future::ready(Ok(zap.relays.clone()))
  };
  let pending = f
    .recovery()
    .import_legacy_nutzap("zap", resolver, Some(&source))
    .await
    .unwrap()
    .unwrap();
  assert_eq!(pending.stage, MintStage::Proofs);
  let mut earlier = legacy.clone();
  earlier["token"] = Value::Null;
  save_recovery(&source, "old-quote", &earlier).await.unwrap();
  let retried = f
    .recovery()
    .import_legacy_nutzap("old-quote", resolver, Some(&source))
    .await
    .unwrap()
    .unwrap();
  assert_eq!(retried.stage, MintStage::Proofs);
  assert_eq!(retried.id, pending.id);
  assert!(
    f.recovery()
      .import_legacy_nutzap("zap", resolver, Some(&source))
      .await
      .unwrap()
      .is_none()
  );
  save_recovery(&source, "bad", &json!({})).await.unwrap();
  assert!(
    f.recovery()
      .import_legacy_nutzap("bad", resolver, Some(&source))
      .await
      .is_err()
  );
  f.resume(&pending).await.unwrap();
  let delivery = f.delivery.lock();
  assert_eq!(delivery.attempts[0].1, Some(zap.relays));
  assert_eq!(get_nutzap_comment(&delivery.attempts[0].0), Some("legacy"));
  assert_eq!(f.mint.count("mint/bolt11"), 0);
}

#[tokio::test]
async fn legacy_migration_fails_closed_when_the_couch_does_not_remove_duplicates() {
  let f = Fixture::new();
  let legacy = f.input();
  let quote = f.mint.state.lock().quote.clone();
  let t = token(3, "legacy");
  let mut value = json!(legacy);
  value["quote"] = json!(quote);
  value["owner"] = json!(f.options.owner);
  value["token"] = json!(StoredToken::from(&t));
  let source = RecoveryStore::memory();
  save_recovery(&source, "legacy", &value).await.unwrap();
  let couch = KeyValueCouch::new(f.options.storage.clone());
  couch.store(&token(1, "other")).await.unwrap();
  couch.store(&t).await.unwrap();
  f.backend.0.lock().ignore_token_writes = true;
  assert_eq!(
    f.recovery()
      .import_legacy_deposit("legacy", &couch, Some(&source))
      .await,
    Err(WalletError::Storage)
  );
  assert!(source.get_item("legacy").await.unwrap().is_some());
  value["token"] = json!(StoredToken::from(&token(3, "")));
  save_recovery(&source, "bad", &value).await.unwrap();
  assert_eq!(
    f.recovery()
      .import_legacy_deposit("bad", &couch, Some(&source))
      .await,
    Err(BAD_RECORD)
  );
}

#[tokio::test]
async fn legacy_nutzap_without_proofs_issues_the_saved_quote_without_a_notification_callback() {
  let mut f = Fixture::new();
  f.options.on_accepted = None;
  let zap = f.zap();
  let quote = f.mint.state.lock().quote.clone();
  let value =
    json!({"mint":MINT,"amount":3,"quote":quote,"recipient":zap.recipient,"p2pk":zap.p2pk});
  save_recovery(&f.options.storage, "old", &value)
    .await
    .unwrap();
  let pending = f
    .recovery()
    .import_legacy_nutzap("old", |_| std::future::ready(Ok(vec![])), None)
    .await
    .unwrap()
    .unwrap();
  f.resume(&pending).await.unwrap();
  assert_eq!(f.mint.count("mint/bolt11"), 1);
}

#[tokio::test]
async fn cancelled_journal_writes_stop_at_the_last_durable_step_and_resume_exactly_once() {
  for stage in [MintStage::Outputs, MintStage::Proofs, MintStage::Events] {
    let f = Fixture::new();
    let pending = f.prepare().await;
    let options = ResumeMintOptions::default();
    f.backend.0.lock().cancel_on_save = Some((stage, options.signal.clone()));
    assert_eq!(
      f.recovery().resume(&pending.id, options).await,
      Err(WalletError::Cancelled)
    );
    assert_eq!(f.pending().await.stage, stage);
    assert_eq!(
      f.mint.count("mint/bolt11"),
      usize::from(stage != MintStage::Outputs)
    );
    assert!(f.delivery.lock().attempts.is_empty());
    f.backend.0.lock().cancel_on_save = None;
    f.resume(&pending).await.unwrap();
    assert_eq!(f.mint.count("mint/bolt11"), 1);
    assert_eq!(f.delivery.lock().attempts.len(), 2);
  }
}

#[tokio::test]
async fn unavailable_signers_and_invalid_signatures_cannot_replace_the_saved_proofs() {
  for refusal in [
    None,
    Some(WALLET_TOKEN_KIND),
    Some(WALLET_HISTORY_KIND),
    Some(NUTZAP_KIND),
  ] {
    let f = Fixture::new();
    let mut input = f.input();
    if refusal == Some(NUTZAP_KIND) {
      input.nutzap = Some(f.zap());
    }
    let pending = f.recovery().prepare(input).await.unwrap();
    let mut options = f.options.clone();
    options.signer = Arc::new(RefusingSigner(refusal));
    assert_eq!(
      MintRecovery::new(options.clone())
        .resume(&pending.id, Default::default())
        .await,
      Err(WalletError::Signer)
    );
    assert_eq!(f.pending().await.stage, MintStage::Proofs);
    if refusal == Some(NUTZAP_KIND) {
      options.signer = Arc::new(InvalidSigner);
      assert_eq!(
        MintRecovery::new(options)
          .resume(&pending.id, Default::default())
          .await,
        Err(BAD_RECORD)
      );
      assert_eq!(f.pending().await.stage, MintStage::Proofs);
    }
    assert!(f.delivery.lock().attempts.is_empty());
    f.resume(&pending).await.unwrap();
    assert_eq!(f.mint.count("mint/bolt11"), 1);
  }
}

#[tokio::test]
async fn invalid_pending_amounts_and_inconsistent_issuance_cannot_advance_a_quote() {
  let f = Fixture::new();
  let pending = f.prepare().await;
  let mut value = f.saved(&pending).await;
  let mut record: MintRecord = serde_json::from_value(value.clone()).unwrap();
  let key = f.recovery().key(&pending.id);
  let too_large = Token::new(MINT, vec![proof(u64::MAX, "max"), proof(1, "extra")]);
  for invalid in [token(1, "short"), too_large] {
    assert!(
      f.recovery()
        .save_issued_token(&key, &mut record, invalid)
        .await
        .is_err()
    );
    assert_eq!(f.pending().await, pending);
  }
  value["amount"] = json!(0);
  save_recovery(&f.options.storage, &key, &value)
    .await
    .unwrap();
  assert_eq!(
    f.resume(&pending).await,
    Err(WalletError::Invalid("mint amount"))
  );
  assert_eq!(f.mint.count("mint/bolt11"), 0);
  let mut large = f.input();
  large.amount = 512 * 4097;
  f.mint.state.lock().quote.quote = "large".into();
  let pending = f.recovery().prepare(large).await.unwrap();
  assert_eq!(
    f.resume(&pending).await,
    Err(WalletError::Mint("invalid blinded output"))
  );
  assert_eq!(f.mint.count("mint/bolt11"), 0);
}

#[tokio::test]
async fn legacy_deposit_retries_read_cleanup_and_duplicate_verification_failures() {
  let f = Fixture::new();
  let source_backend = Backend::default();
  let source = RecoveryStore::new(source_backend.clone());
  let quote = f.mint.state.lock().quote.clone();
  let value = json!({"mint":MINT,"owner":f.options.owner,"amount":3,"quote":quote,"token":StoredToken::from(&token(3,"backup"))});
  let recovery = f.recovery();
  let backend = Backend::default();
  let couch = Couch::new(RecoveryStore::new(backend.clone()));
  source_backend.fail(Failure::Read);
  assert_eq!(
    recovery
      .import_legacy_deposit("saved", &couch, Some(&source))
      .await,
    Err(WalletError::Storage)
  );
  for bad in [
    "not JSON".to_owned(),
    json!({"owner":f.options.owner}).to_string(),
    json!({"owner":f.options.owner,"mint":MINT}).to_string(),
  ] {
    source_backend
      .0
      .lock()
      .records
      .insert("saved".into(), bad.clone());
    assert_eq!(
      recovery
        .import_legacy_deposit("saved", &couch, Some(&source))
        .await,
      Err(BAD_RECORD)
    );
    assert_eq!(source.get_item("saved").await.unwrap(), Some(bad));
  }
  save_recovery(&source, "saved", &value).await.unwrap();
  assert_eq!(
    recovery
      .import_legacy_deposit("saved", &Couch::with_storage(|| None), Some(&source))
      .await,
    Err(WalletError::Locked)
  );
  for read in [1, 2] {
    backend.0.lock().failed_read = Some(("tokens".into(), read));
    assert_eq!(
      recovery
        .import_legacy_deposit("saved", &couch, Some(&source))
        .await,
      Err(WalletError::Storage)
    );
    assert!(recovery.get_pending().await.unwrap().is_empty());
  }
  source_backend.fail(Failure::Cleanup);
  assert_eq!(
    recovery
      .import_legacy_deposit("saved", &couch, Some(&source))
      .await,
    Err(WalletError::Storage)
  );
  assert_eq!(recovery.get_pending().await.unwrap().len(), 1);
  assert!(source.get_item("saved").await.unwrap().is_some());
  let restored = recovery
    .import_legacy_deposit("saved", &couch, Some(&source))
    .await
    .unwrap()
    .unwrap();
  assert_eq!(f.pending().await, restored);
  assert!(source.get_item("saved").await.unwrap().is_none());
}

#[tokio::test]
async fn malformed_legacy_nutzaps_and_failed_relay_lookups_preserve_the_old_entry() {
  let f = Fixture::new();
  let source = RecoveryStore::new(f.backend.clone());
  let quote = f.mint.state.lock().quote.clone();
  let zap = f.zap();
  let base =
    json!({"mint":MINT,"amount":3,"quote":quote,"p2pk":zap.p2pk,"recipient":zap.recipient});
  let recovery = f.recovery();
  for error in [
    "read",
    "parse",
    "recipient",
    "key",
    "relay",
    "token",
    "valid-token",
    "success",
    "missing",
  ] {
    let mut legacy = base.clone();
    match error {
      "read" => f.backend.fail(Failure::Read),
      "recipient" => legacy["recipient"] = Value::Null,
      "key" => legacy["p2pk"] = Value::Null,
      "token" => legacy["token"] = json!("broken"),
      "valid-token" => {
        legacy["token"] = json!(token(3, &json!(["P2PK",{"data":zap.p2pk}]).to_string()))
      }
      _ => {}
    }
    let raw = if error == "parse" {
      "not json".into()
    } else {
      legacy.to_string()
    };
    if error != "missing" {
      f.backend.0.lock().records.insert("tip".into(), raw.clone());
    }
    let resolve = move |_| {
      std::future::ready(if error == "relay" {
        Err(WalletError::Timeout)
      } else {
        Ok(vec![])
      })
    };
    let result = recovery
      .import_legacy_nutzap("tip", resolve, Some(&source))
      .await;
    if matches!(error, "valid-token" | "success" | "missing") {
      assert_eq!(result.unwrap().is_some(), error != "missing");
      assert!(source.get_item("tip").await.unwrap().is_none());
    } else {
      assert!(result.is_err());
      assert_eq!(source.get_item("tip").await.unwrap(), Some(raw));
    }
  }
  assert_eq!(f.mint.count("mint/bolt11"), 0);
}
