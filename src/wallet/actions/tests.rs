use futures_util::StreamExt;
use parking_lot::Mutex;
use std::sync::Arc;

use super::*;
use crate::wallet::{
  self, CASHU_MINT_INFO_KIND, Couch, HistoryContent, HistoryDirection, MintQuoteState, NUTZAP_KIND,
  NutzapMint, RecoveryStore, Token, TokenSelection, WALLET_BACKUP_KIND, WalletHistoryFactory,
  WalletTokenFactory, create_nutzap_info_pubkey_tag,
  fake_mint::{FakeMint, MINT},
  get_history_content, get_history_redeemed, get_nutzap_info_mints, get_nutzap_info_pubkey,
  get_nutzap_info_relays, get_recommendation_url, get_token_content, get_token_deleted_ids,
  get_token_proofs_total, get_wallet_mints, get_wallet_private_key, get_wallet_relays,
  is_history_content_unlocked, is_token_content_unlocked, is_valid_mint_recommendation,
  is_wallet_unlocked,
  mint::tests::{response, serve},
  tests::*,
};
use crate::{Event, actions::ActionRunner, store::EventStore};
const RELAY: &str = "wss://one.example/";
const OTHER: &str = "https://mint.other";

#[tokio::test]
async fn action_lookup_stops_at_the_first_defined_item_even_in_a_synchronous_burst() {
  let source = rx::from_iter([None, Some(1), Some(2)]);
  assert_eq!(required(source, "missing").await.unwrap(), 1);
  assert!(required(rx::of(None::<i32>), "missing").await.is_err());
}

type Publication = (Event, Option<Vec<String>>);
#[derive(Default)]
struct Log {
  events: Vec<Publication>,
  reject: Option<usize>,
}
struct Fixture {
  runner: ActionRunner,
  log: Arc<Mutex<Log>>,
  couch: Couch,
  mint: Arc<FakeMint>,
}
impl Fixture {
  fn new() -> Self {
    let log = Arc::new(Mutex::new(Log::default()));
    let output = log.clone();
    let runner =
      ActionRunner::new(EventStore::new(), signer()).with_publisher(move |event, relays| {
        assert!(verify_event(&event));
        let mut log = output.lock();
        log.events.push((event, relays));
        std::future::ready(if log.reject == Some(log.events.len()) {
          Err(ActionError::Publish("relay down".into()))
        } else {
          Ok(())
        })
      });
    Self {
      runner,
      log,
      couch: Couch::new(RecoveryStore::memory()),
      mint: FakeMint::new(),
    }
  }
  async fn ready() -> Self {
    let f = Self::new();
    f.run(create_wallet(options(false))).await;
    f.take();
    f
  }
  async fn run(&self, action: Action) {
    self.runner.run(action).await.unwrap();
  }
  fn take(&self) -> Vec<Publication> {
    std::mem::take(&mut self.log.lock().events)
  }
  fn published(&self, expected: &[u64]) -> Vec<Event> {
    let events = self
      .take()
      .into_iter()
      .map(|(event, _)| event)
      .collect::<Vec<_>>();
    assert_eq!(
      events.iter().map(|event| event.kind).collect::<Vec<_>>(),
      expected
    );
    events
  }
  fn cached(&self, event: &Event) -> CachedEvent {
    self.runner.events.get_cached_event(&event.id).unwrap()
  }
  async fn issue(&self, mint: &str, amount: u64, locked: bool) -> Token {
    self.mint.state.lock().quote.state = MintQuoteState::Paid;
    let wallet = self.mint.wallet().await;
    let quote = wallet.create_mint_quote(amount, None).await.unwrap();
    let tag = create_nutzap_info_pubkey_tag(&key());
    let proofs = wallet
      .mint_proofs(amount, &quote, locked.then_some(tag[1].as_str()))
      .await
      .unwrap();
    Token::new(mint, proofs)
  }
  async fn add(&self, mint: &str, amount: u64, time: u64) -> CachedEvent {
    let token = self.issue(mint, amount, false).await;
    let cached = WalletTokenFactory::create(token, vec![])
      .with_signer(signer())
      .created(time)
      .sign_cached()
      .await
      .unwrap();
    self.runner.events.add_cached(cached.clone());
    cached
  }
  fn client(&self) -> MintOptions {
    MintOptions {
      provider: self.mint.provider(),
      couch: Some(self.couch.clone()),
      wallet: None,
    }
  }
  fn repack(&self, delete: bool) -> ConsolidateOptions {
    ConsolidateOptions {
      unlock_tokens: true,
      provider: self.mint.provider(),
      create_delete_events: delete,
      couch: Some(self.couch.clone()),
    }
  }
}
fn options(private: bool) -> CreateWalletOptions {
  CreateWalletOptions {
    mints: vec![MINT.into()],
    private_key: private.then(key),
    relays: Some(vec![RELAY.into()]),
  }
}
fn mint_entry() -> NutzapMint {
  NutzapMint {
    mint: MINT.into(),
    units: vec!["sat".into()],
  }
}

#[tokio::test]
async fn create_checks_mints_owner_and_existence_and_publishes_secrets_only_in_ciphertext() {
  let f = Fixture::new();
  assert!(
    f.runner
      .run(create_wallet(Default::default()))
      .await
      .is_err()
  );
  let wrong = ActionRunner::new(EventStore::new(), Arc::new(InvalidSigner))
    .context()
    .await
    .unwrap();
  assert_eq!(
    signed(&wrong, NutzapInfoFactory::create())
      .await
      .unwrap_err(),
    WalletError::Signer
  );
  f.run(create_wallet(options(false))).await;
  let calls = f.take();
  assert_eq!(calls.len(), 1);
  assert_eq!(calls[0].0.kind, WALLET_KIND);
  assert_eq!(calls[0].1.as_deref().unwrap(), [RELAY]);
  assert_eq!(calls[0].0.pubkey, signer().get_public_key().await.unwrap());
  let mut first = CachedEvent::new(calls[0].0.clone());
  assert_eq!(
    wallet::unlock_wallet(&mut first, &*signer())
      .await
      .unwrap()
      .mints,
    [MINT]
  );
  assert!(get_wallet_private_key(&mut first).is_none());
  assert!(f.runner.run(create_wallet(options(true))).await.is_err());
  let f = Fixture::new();
  f.run(create_wallet(options(true))).await;
  let batch = f.published(&[WALLET_KIND, WALLET_BACKUP_KIND, NUTZAP_INFO_KIND]);
  assert_eq!(
    get_wallet_private_key(&mut f.cached(&batch[0])),
    Some(&key())
  );
  assert!(!batch[0].content.contains(&key().to_secret_hex()));
  assert_eq!(
    get_nutzap_info_pubkey(&batch[2]).unwrap(),
    create_nutzap_info_pubkey_tag(&key())[1]
  );
  assert!(
    f.runner
      .run(set_wallet_relays(vec!["bad".into()]))
      .await
      .is_err()
  );
}

#[tokio::test]
async fn adding_a_key_requires_explicit_replacement_and_keeps_wallet_relays() {
  let f = Fixture::ready().await;
  f.run(wallet_add_private_key(key(), false)).await;
  let batch = f.published(&[WALLET_KIND, WALLET_BACKUP_KIND, NUTZAP_INFO_KIND]);
  assert_eq!(
    get_wallet_private_key(&mut f.cached(&batch[0])),
    Some(&key())
  );
  assert_eq!(
    get_wallet_relays(&mut f.cached(&batch[0])).unwrap(),
    [RELAY]
  );
  let new_key = SecretKey::from_slice(&[4; 32]).unwrap();
  assert!(
    f.runner
      .run(wallet_add_private_key(new_key.clone(), false))
      .await
      .is_err()
  );
  f.run(wallet_add_private_key(new_key.clone(), true)).await;
  let batch = f.published(&[WALLET_KIND, WALLET_BACKUP_KIND, NUTZAP_INFO_KIND]);
  assert_eq!(
    get_wallet_private_key(&mut f.cached(&batch[0])),
    Some(&new_key)
  );
  f.run(set_wallet_mints(vec![OTHER.into()])).await;
  let batch = f.published(&[WALLET_KIND]);
  assert_eq!(get_wallet_mints(&mut f.cached(&batch[0])).unwrap(), [OTHER]);
  let url = url::Url::parse("wss://B.example").unwrap().to_string();
  f.run(set_wallet_relays(vec![url.clone()])).await;
  let calls = f.take();
  assert_eq!(calls.len(), 1);
  assert_eq!(calls[0].1.as_deref().unwrap(), [url.as_str()]);
  assert_eq!(
    get_wallet_relays(&mut f.cached(&calls[0].0)).unwrap(),
    [url]
  );
}

#[tokio::test(start_paused = true)]
async fn unlocking_respects_independent_history_and_token_flags_and_times_out_for_missing_wallet() {
  let missing = Fixture::new();
  assert!(
    missing
      .runner
      .run(unlock_wallet(Default::default()))
      .await
      .is_err()
  );
  for history in [false, true] {
    for tokens in [false, true] {
      let f = Fixture::new();
      let wallet = WalletFactory::create(vec![MINT.into()], None, None)
        .sign_with(signer())
        .await
        .unwrap();
      let token = signed_token(5, "private", 20, vec![]).await.into_event();
      let entry = HistoryContent {
        direction: HistoryDirection::In,
        amount: 5,
        created: vec![token.id.clone()],
        mint: Some(MINT.into()),
        fee: None,
      };
      let transaction = WalletHistoryFactory::create(entry)
        .sign_with(signer())
        .await
        .unwrap();
      for event in [&wallet, &token, &transaction] {
        f.runner.events.add(event.clone());
      }
      let user = f.runner.context().await.unwrap().user.clone();
      assert_eq!(
        get_unlocked_wallet(&user, None).await.err(),
        Some(WalletError::Locked)
      );
      f.run(unlock_wallet(UnlockWalletOptions { history, tokens }))
        .await;
      assert!(is_wallet_unlocked(&f.cached(&wallet)));
      assert_eq!(is_token_content_unlocked(&mut f.cached(&token)), tokens);
      assert_eq!(
        is_history_content_unlocked(&mut f.cached(&transaction)),
        history
      );
      assert!(get_unlocked_wallet(&user, None).await.unwrap().unlocked());
      assert!(f.take().is_empty());
    }
  }
}
#[tokio::test]
async fn nutzap_info_actions_edit_independent_fields_and_select_publication_relays() {
  let f = Fixture::new();
  f.run(remove_nutzap_info_mint(vec![MINT.into()])).await;
  f.run(remove_nutzap_info_relay(RELAY.to_owned())).await;
  assert!(f.take().is_empty());
  assert!(f.runner.run(set_nutzap_info_mints(vec![])).await.is_err());
  f.run(add_nutzap_info_relay(RELAY)).await;
  assert_eq!(
    get_nutzap_info_relays(&f.published(&[NUTZAP_INFO_KIND])[0]),
    [RELAY]
  );
  f.run(add_nutzap_info_mint(mint_entry())).await;
  assert_eq!(
    get_nutzap_info_mints(&f.published(&[NUTZAP_INFO_KIND])[0]),
    [mint_entry()]
  );
  f.run(set_nutzap_info_pubkey(key())).await;
  assert_eq!(
    get_nutzap_info_pubkey(&f.published(&[NUTZAP_INFO_KIND])[0]).unwrap(),
    create_nutzap_info_pubkey_tag(&key())[1]
  );
  f.run(remove_nutzap_info_mint(vec![MINT.into()])).await;
  assert!(get_nutzap_info_mints(&f.published(&[NUTZAP_INFO_KIND])[0]).is_empty());
  f.run(remove_nutzap_info_relay(vec![RELAY.into()])).await;
  assert!(get_nutzap_info_relays(&f.published(&[NUTZAP_INFO_KIND])[0]).is_empty());
  f.run(set_nutzap_info_mints(vec![mint_entry()])).await;
  assert_eq!(
    get_nutzap_info_mints(&f.published(&[NUTZAP_INFO_KIND])[0]),
    [mint_entry()]
  );
  f.run(set_nutzap_info_relays(vec![RELAY.into()])).await;
  let calls = f.take();
  assert_eq!(calls[0].1.as_deref().unwrap(), [RELAY]);
  f.run(update_nutzap_info(vec![RELAY.into()], vec![])).await;
  let info = f.published(&[NUTZAP_INFO_KIND]).pop().unwrap();
  assert!(get_nutzap_info_mints(&info).is_empty());
  assert_eq!(get_nutzap_info_relays(&info), [RELAY]);
  assert!(get_nutzap_info_pubkey(&info).is_some());
}

#[tokio::test]
async fn mint_recommendations_accept_public_metadata_an_existing_wallet_or_a_mint_url() {
  let f = Fixture::new();
  let key = "ee".repeat(32);
  let mut mint = event(CASHU_MINT_INFO_KIND);
  assert!(
    f.runner
      .run(recommend_mint(
        MintInput::Event(mint.clone()),
        Default::default()
      ))
      .await
      .is_err()
  );
  mint.tags = vec![vec!["d".into(), key.clone()], vec!["u".into(), MINT.into()]];
  let options = ReviewMintOptions {
    comment: Some("works".into()),
    relays: Some(vec![RELAY.into()]),
  };
  f.run(recommend_mint(MintInput::Event(mint), options)).await;
  let first = f.take().pop().unwrap();
  assert_eq!(first.1.as_deref().unwrap(), [RELAY]);
  assert!(is_valid_mint_recommendation(&first.0));
  assert_eq!(first.0.content, "works");
  f.run(update_mint_recommendation(
    RecommendationInput::Pubkey(key),
    "updated".into(),
    UpdateMintRecommendationOptions {
      relays: Some(vec![RELAY.into()]),
    },
  ))
  .await;
  let (second, targets) = f.take().pop().unwrap();
  assert_eq!(targets.unwrap(), [RELAY]);
  assert_eq!(second.content, "updated");
  f.run(update_mint_recommendation(
    RecommendationInput::Event(second.clone()),
    String::new(),
    Default::default(),
  ))
  .await;
  assert_eq!(f.take().pop().unwrap().0.content, "");
  let mut other = second;
  other.pubkey = "aa".repeat(32);
  assert!(
    f.runner
      .run(update_mint_recommendation(
        RecommendationInput::Event(other),
        "edit".into(),
        Default::default()
      ))
      .await
      .is_err()
  );
  f.run(recommend_mint(
    MintInput::Wallet(Arc::new(f.mint.wallet().await)),
    Default::default(),
  ))
  .await;
  assert_eq!(get_recommendation_url(&f.take()[0].0), Some(""));
  for (body, success) in [(r#"{"pubkey":"abcd"}"#, true), ("[]", false)] {
    let (url, server) = serve(1, move |_, path, _| {
      Box::pin(async move {
        assert_eq!(path, "info");
        response(body)
      })
    })
    .await;
    assert_eq!(
      f.runner
        .run(recommend_mint(
          MintInput::Url(url.clone()),
          Default::default()
        ))
        .await
        .is_ok(),
      success
    );
    server.await.unwrap();
    if success {
      assert_eq!(get_recommendation_url(&f.take()[0].0), Some(url.as_str()));
    }
  }
}
#[tokio::test]
async fn nutzap_actions_validate_recipient_lock_and_publish_redeemed_history() {
  let f = Fixture::ready().await;
  let owner = f.runner.context().await.unwrap().pubkey.clone();
  let mut note = event(1);
  note.pubkey = owner.clone();
  let mut token = f.issue(MINT, 3, true).await;
  token.memo = Some("thanks".into());
  let options = NutzapOptions {
    couch: Some(f.couch.clone()),
    comment: None,
  };
  let mut bad = token.clone();
  bad.mint = OTHER.into();
  f.run(update_nutzap_info(vec![RELAY.into()], vec![mint_entry()]))
    .await;
  f.run(set_nutzap_info_pubkey(key())).await;
  f.take();
  assert!(
    f.runner
      .run(nutzap_event(note.clone(), bad, options.clone()))
      .await
      .is_err()
  );
  assert!(f.couch.get_all().await.unwrap().is_empty());
  f.run(nutzap_event(note.clone(), token, options.clone()))
    .await;
  let event_zap = f.published(&[NUTZAP_KIND]).pop().unwrap();
  assert_eq!(wallet::get_nutzap_comment(&event_zap), Some("thanks"));
  assert_eq!(
    wallet::get_nutzap_event_pointer(&event_zap).unwrap().id,
    note.id
  );
  assert!(
    f.runner
      .run(receive_nutzaps([note.clone()], f.client()))
      .await
      .is_err()
  );
  assert!(
    f.runner
      .run(receive_nutzaps(event_zap.clone(), f.client()))
      .await
      .is_err()
  );
  f.run(wallet_add_private_key(key(), false)).await;
  f.take();
  let token = f.issue(MINT, 2, true).await;
  f.run(nutzap_profile(
    owner.clone(),
    token,
    NutzapOptions {
      comment: Some("great".into()),
      ..options
    },
  ))
  .await;
  let (profile_zap, relays) = f.take().pop().unwrap();
  assert_eq!(relays.unwrap(), [RELAY]);
  assert_eq!(wallet::get_nutzap_comment(&profile_zap), Some("great"));
  assert_eq!(
    wallet::get_nutzap_recipient(&profile_zap).unwrap().pubkey,
    owner
  );
  f.run(receive_nutzaps(
    vec![note, event_zap.clone(), profile_zap.clone()],
    f.client(),
  ))
  .await;
  let batch = f.published(&[WALLET_TOKEN_KIND, WALLET_HISTORY_KIND]);
  assert_eq!(get_token_proofs_total(&mut f.cached(&batch[0])), Some(5));
  assert_eq!(
    get_history_redeemed(&batch[1]),
    [event_zap.id, profile_zap.id]
  );
  assert!(f.couch.get_all().await.unwrap().is_empty());
}
#[tokio::test]
async fn mint_and_receive_save_the_original_proofs_until_their_encrypted_events_are_published() {
  let f = Fixture::ready().await;
  f.run(mint_tokens(MINT.into(), 3, "q1".to_owned(), f.client()))
    .await;
  let batch = f.published(&[WALLET_TOKEN_KIND, WALLET_HISTORY_KIND]);
  let mut cached = f.cached(&batch[0]);
  let content = get_token_content(&mut cached).unwrap();
  f.mint.verify(content.proofs.clone());
  assert_eq!(get_token_proofs_total(&mut cached), Some(3));
  let history = get_history_content(&mut f.cached(&batch[1]))
    .unwrap()
    .clone();
  assert_eq!(history.direction, HistoryDirection::In);
  assert_eq!(history.amount, 3);
  assert_eq!(history.created, [batch[0].id.clone()]);
  assert!(f.couch.get_all().await.unwrap().is_empty());
  let wallet = Arc::new(f.mint.wallet().await);
  let options = MintOptions {
    wallet: Some(wallet.clone()),
    ..f.client()
  };
  assert!(Arc::ptr_eq(&wallet, &options.load(MINT).await.unwrap()));
  assert!(matches!(
    options.load(OTHER).await,
    Err(wallet::WalletError::Invalid("wallet mint mismatch"))
  ));
  assert!(matches!(
    options.load("not a mint URL").await,
    Err(wallet::WalletError::Invalid("mint URL"))
  ));
  let issued = f.issue(MINT, 8, false).await;
  f.run(receive_token(issued, false, options.clone())).await;
  assert_eq!(
    get_token_proofs_total(&mut f.cached(&f.published(&[WALLET_TOKEN_KIND])[0])),
    Some(8)
  );
  let token = f.issue(MINT, 7, false).await;
  f.run(receive_token(token, true, options.clone())).await;
  let received = f.published(&[WALLET_TOKEN_KIND, WALLET_HISTORY_KIND]);
  let history = get_history_content(&mut f.cached(&received[1]))
    .unwrap()
    .clone();
  assert_eq!(history.amount, 7);
  assert_eq!(history.fee, None);
  let token = f.issue(MINT, 1, false).await;
  f.run(add_token(token, AddTokenOptions::default())).await;
  f.published(&[WALLET_TOKEN_KIND, WALLET_HISTORY_KIND]);
  f.log.lock().reject = Some(1);
  f.mint.state.lock().quote.state = MintQuoteState::Paid;
  let quote = wallet.create_mint_quote(4, None).await.unwrap();
  assert_eq!(
    f.runner
      .run(mint_tokens(MINT.into(), 4, quote, options))
      .await,
    Err(ActionError::Publish("relay down".into()))
  );
  let backup = f.couch.get_all().await.unwrap();
  assert_eq!(backup.len(), 1);
  assert_eq!(backup[0].total().unwrap(), 4);
  f.mint.verify(backup[0].proofs.clone());
}
fn deleted_ids(event: &Event) -> Vec<String> {
  let mut ids = event
    .tags
    .iter()
    .filter(|tag| tag[0] == "e")
    .map(|tag| tag[1].clone())
    .collect::<Vec<_>>();
  ids.sort();
  ids
}
#[tokio::test]
async fn rollover_batches_deletions_across_mints_and_commits_each_replacement_independently() {
  for (delete, fail) in [(true, false), (false, false), (true, true)] {
    let f = Fixture::ready().await;
    let a = f.add(MINT, 2, 10).await;
    let b = f.add(MINT, 4, 11).await;
    let c = f.add(OTHER, 1, 12).await;
    let mut ids = vec![a.id.clone(), b.id.clone(), c.id.clone()];
    ids.sort();
    if fail {
      f.log.lock().reject = Some(2);
    }
    let result = f.runner.run(rollover_tokens(f.repack(delete))).await;
    assert_eq!(result.is_err(), fail);
    let events = if delete && !fail {
      let batch = f.published(&[WALLET_TOKEN_KIND, WALLET_TOKEN_KIND, 5]);
      assert_eq!(deleted_ids(&batch[2]), ids);
      batch
    } else {
      f.published(&[WALLET_TOKEN_KIND, WALLET_TOKEN_KIND])
    };
    let mut replaced = events[..2]
      .iter()
      .flat_map(get_token_deleted_ids)
      .collect::<Vec<_>>();
    replaced.sort();
    assert_eq!(replaced, ids);
    let stored = f.couch.get_all().await.unwrap();
    assert_eq!(stored.len(), usize::from(fail));
    if fail {
      assert_eq!(
        stored[0].proofs,
        get_token_content(&mut f.cached(&events[1])).unwrap().proofs
      );
    }
  }
}

#[tokio::test]
async fn complete_spend_publishes_change_before_delete_and_only_then_clears_the_couch() {
  let f = Fixture::ready().await;
  let spent = f.add(MINT, 8, 1).await;
  let mut options = SpendOptions {
    couch: Some(f.couch.clone()),
    create_delete_events: false,
  };
  f.run(complete_spend(
    vec![spent.clone()],
    token(3, "change"),
    options.clone(),
  ))
  .await;
  let batch = f.published(&[WALLET_TOKEN_KIND, WALLET_HISTORY_KIND]);
  assert_eq!(
    get_token_deleted_ids(&batch[0]),
    std::slice::from_ref(&spent.id)
  );
  let history = get_history_content(&mut f.cached(&batch[1]))
    .unwrap()
    .clone();
  assert_eq!(history.amount, 5);
  assert_eq!(history.direction, HistoryDirection::Out);
  assert_eq!(history.created, [batch[0].id.clone()]);
  assert!(f.couch.get_all().await.unwrap().is_empty());
  f.run(cleanup_deleted_tokens()).await;
  assert_eq!(
    deleted_ids(&f.published(&[5])[0]),
    std::slice::from_ref(&spent.id)
  );
  f.run(cleanup_deleted_tokens()).await;
  assert!(f.take().is_empty());

  options.create_delete_events = true;
  let spent = f.add(MINT, 4, 2).await;
  f.log.lock().reject = Some(1);
  assert!(
    f.runner
      .run(complete_spend(
        vec![spent.clone()],
        token(2, "recovered"),
        options.clone()
      ))
      .await
      .is_err()
  );
  f.published(&[WALLET_TOKEN_KIND]);
  assert!(f.runner.events.has_event(&spent.id));
  assert_eq!(f.couch.get_all().await.unwrap(), [token(2, "recovered")]);
  f.log.lock().reject = None;
  let spent = f.add(MINT, 2, 3).await;
  f.run(complete_spend(
    vec![spent.clone()],
    Token::new(MINT, vec![]),
    options,
  ))
  .await;
  let batch = f.published(&[5, WALLET_HISTORY_KIND]);
  assert_eq!(deleted_ids(&batch[0]), std::slice::from_ref(&spent.id));
  assert_eq!(
    get_history_content(&mut f.cached(&batch[1]))
      .unwrap()
      .amount,
    2
  );
}

#[tokio::test]
async fn complete_spend_rejects_bad_ownership_mixed_mints_locked_proofs_and_excess_change() {
  let f = Fixture::ready().await;
  let spent = f.add(MINT, 4, 5).await;
  let mut wrong = spent.as_ref().clone();
  wrong.pubkey = "aa".repeat(32);
  let locked = CachedEvent::new(spent.as_ref().clone());
  for invalid in [
    vec![],
    vec![wrong.into()],
    vec![locked],
    vec![spent.clone(), f.add(OTHER, 2, 6).await],
  ] {
    assert!(
      f.runner
        .run(complete_spend(invalid, token(1, "bad"), Default::default()))
        .await
        .is_err()
    );
  }
  assert!(
    f.runner
      .run(complete_spend(
        vec![spent],
        token(8, "bad"),
        Default::default()
      ))
      .await
      .is_err()
  );
  assert!(f.take().is_empty());
}

#[tokio::test]
async fn consolidation_excludes_spent_stale_and_duplicate_proofs_and_leaves_singletons_untouched() {
  let f = Fixture::ready().await;
  let first = f.issue(MINT, 1, false).await;
  let second = f.issue(MINT, 2, false).await;
  let duplicate = Token::new(MINT, [first.proofs.clone(), second.proofs.clone()].concat());
  let old = WalletTokenFactory::create(first.clone(), vec![])
    .with_signer(signer())
    .sign()
    .await
    .unwrap();
  f.runner.events.add(old.clone());
  let newer = WalletTokenFactory::create(duplicate, vec![old.id.clone()])
    .with_signer(signer())
    .sign()
    .await
    .unwrap();
  f.runner.events.add(newer.clone());
  f.run(add_token(
    second,
    AddTokenOptions {
      add_history: false,
      ..Default::default()
    },
  ))
  .await;
  let current = f.published(&[WALLET_TOKEN_KIND]);
  let _singleton = f.add(OTHER, 8, 3).await;
  f.mint.wallet().await.receive(&first, None).await.unwrap();
  f.run(consolidate_tokens(f.repack(true))).await;
  let batch = f.published(&[WALLET_TOKEN_KIND, 5]);
  let mut wanted = vec![newer.id, current[0].id.clone()];
  wanted.sort();
  assert_eq!(deleted_ids(&batch[1]), wanted);
  assert_eq!(get_token_proofs_total(&mut f.cached(&batch[0])), Some(2));
  assert_eq!(f.mint.count("checkstate"), 1);
  f.run(consolidate_tokens(ConsolidateOptions {
    unlock_tokens: false,
    ..f.repack(false)
  }))
  .await;
  assert!(f.take().is_empty());
}

#[tokio::test]
async fn empty_legacy_proof_sets_are_skipped_on_rollover_and_removed_on_consolidation() {
  let f = Fixture::ready().await;
  let defaults = ConsolidateOptions::default();
  assert!(!defaults.unlock_tokens && defaults.couch.is_none() && defaults.create_delete_events);
  f.run(consolidate_tokens(defaults)).await;
  let mut ids = Vec::new();
  for time in [1, 2] {
    let token = WalletTokenFactory::typed(crate::factory::blank_event_template(WALLET_TOKEN_KIND))
      .created(time)
      .hidden_content(
        serde_json::json!({"mint":MINT,"unit":"sat","proofs":[]}).to_string(),
        None,
      )
      .with_signer(signer())
      .sign_cached()
      .await
      .unwrap();
    ids.push(token.id.clone());
    f.runner.events.add_cached(token);
  }
  f.run(rollover_tokens(f.repack(true))).await;
  assert!(f.take().is_empty());
  f.run(consolidate_tokens(f.repack(true))).await;
  ids.sort();
  assert_eq!(deleted_ids(&f.published(&[5])[0]), ids);
  assert_eq!(f.mint.count("swap"), 0);
  assert_eq!(f.mint.count("checkstate"), 0);
}

#[tokio::test]
async fn recovery_keeps_only_the_failed_publication_and_skips_duplicate_or_spent_proofs() {
  let f = Fixture::ready().await;
  let success = f.issue(MINT, 1, false).await;
  let failed = f.issue(MINT, 2, false).await;
  let spent = f.issue(MINT, 4, false).await;
  f.mint.wallet().await.receive(&spent, None).await.unwrap();
  let existing = f.issue(MINT, 8, false).await;
  f.run(add_token(existing.clone(), Default::default())).await;
  f.take();
  for t in [&success, &failed, &existing, &spent] {
    f.couch.store(t).await.unwrap();
  }
  f.log.lock().reject = Some(2);
  f.run(recover_from_couch(f.couch.clone(), f.mint.provider()))
    .await;
  let batch = f.published(&[WALLET_TOKEN_KIND, WALLET_TOKEN_KIND]);
  assert_eq!(get_token_proofs_total(&mut f.cached(&batch[0])), Some(1));
  assert_eq!(
    f.couch.get_all().await.unwrap(),
    std::slice::from_ref(&failed)
  );
  assert_eq!(f.mint.count("checkstate"), 3);
  let mut cached = f.cached(&batch[1]);
  assert!(pending_publication(&cached));
  assert!(!pending_publication(&f.cached(&batch[0])));
  assert!(
    !serde_json::to_string(&cached)
      .unwrap()
      .contains(WALLET_PENDING_PUBLISH_SYMBOL)
  );
  wallet::lock_token_content(&mut cached);
  f.log.lock().reject = Some(1);
  f.run(recover_from_couch(f.couch.clone(), f.mint.provider()))
    .await;
  assert_eq!(f.published(&[WALLET_TOKEN_KIND])[0], batch[1]);
  assert_eq!(f.couch.get_all().await.unwrap(), [failed]);
  f.log.lock().reject = None;
  f.run(recover_from_couch(f.couch.clone(), f.mint.provider()))
    .await;
  assert_eq!(f.published(&[WALLET_TOKEN_KIND])[0], batch[1]);
  assert!(f.couch.get_all().await.unwrap().is_empty());
  assert!(!pending_publication(&f.cached(&batch[1])));
  f.run(recover_from_couch(f.couch.clone(), f.mint.provider()))
    .await;
  assert!(f.take().is_empty());
}

#[tokio::test]
async fn tokens_operation_checks_selection_before_use_and_retains_backups_on_failure() {
  let f = Fixture::ready().await;
  f.add(MINT, 8, 1).await;
  let mut options = TokensOperationOptions::new(f.couch.clone());
  options.provider = f.mint.provider();
  options.mint = Some(MINT.into());
  let reject = reject_selection;
  let mut invalid = options.clone();
  invalid.token_selection = Arc::new(|_, _, _| {
    Ok(TokenSelection {
      events: vec![],
      proofs: vec![],
    })
  });
  assert!(
    f.runner
      .run(tokens_operation(1, reject, invalid.clone()))
      .await
      .is_err()
  );
  invalid.token_selection = Arc::new(|events, _, _| {
    Ok(TokenSelection {
      events: events.to_owned(),
      proofs: vec![proof(5, "fake")],
    })
  });
  assert!(
    f.runner
      .run(tokens_operation(1, reject, invalid))
      .await
      .is_err()
  );
  let mut duplicate = options.clone();
  duplicate.token_selection = Arc::new(|events, _, _| {
    Ok(TokenSelection {
      events: vec![events[0].clone(), events[0].clone()],
      proofs: vec![proof(5, "fake")],
    })
  });
  assert!(
    f.runner
      .run(tokens_operation(1, reject, duplicate))
      .await
      .is_err()
  );
  assert!(f.couch.get_all().await.unwrap().is_empty());
  assert!(
    f.runner
      .run(tokens_operation(2, reject, options.clone()))
      .await
      .is_err()
  );
  assert_eq!(f.couch.get_all().await.unwrap()[0].total().unwrap(), 8);
  f.couch.clear().await.unwrap();
  f.run(tokens_operation(
    2,
    |selected| async move {
      assert_eq!(selected.mint, MINT);
      assert_eq!(selected.cashu_wallet.mint, MINT);
      assert_eq!(wallet::sum_proofs(&selected.selected_proofs), Ok(8));
      Ok(vec![proof(2, "change"), proof(2, "change")])
    },
    options,
  ))
  .await;
  let batch = f.published(&[WALLET_TOKEN_KIND, 5, WALLET_HISTORY_KIND]);
  assert_eq!(get_token_proofs_total(&mut f.cached(&batch[0])), Some(2));
  assert_eq!(
    get_history_content(&mut f.cached(&batch[2]))
      .unwrap()
      .amount,
    6
  );
  assert!(f.couch.get_all().await.unwrap().is_empty());
}

#[tokio::test]
async fn mixed_spends_keep_relayed_and_local_views_distinct_until_explicit_cleanup() {
  let f = Fixture::ready().await;
  let first = f.add(MINT, 8, 1).await;
  let next = f.add(MINT, 1, 2).await;
  let untouched = f.add(OTHER, 5, 3).await;
  let options = SpendOptions {
    couch: None,
    create_delete_events: false,
  };
  let mut forged = first.as_ref().clone();
  forged.sig = "00".repeat(64);
  let mut forged = CachedEvent::new(forged);
  crate::helpers::set_encrypted_content_cache(
    &mut forged,
    serde_json::json!(token(8, "fake")).to_string(),
  );
  assert!(
    f.runner
      .run(complete_spend(
        vec![forged],
        Token::new(MINT, vec![]),
        options.clone()
      ))
      .await
      .is_err()
  );
  let relayed = models::TokenProjection::Relayed;
  let wallet = &f.runner.events;
  let owner = &first.pubkey;
  f.run(complete_spend(
    vec![first.clone()],
    token(3, "change"),
    options.clone(),
  ))
  .await;
  let batch = f.published(&[WALLET_TOKEN_KIND, WALLET_HISTORY_KIND]);
  let change = f.cached(&batch[0]);
  f.run(complete_spend(
    vec![change.clone(), next.clone()],
    Token::new(MINT, vec![]),
    options,
  ))
  .await;
  let exact = f.published(&[WALLET_HISTORY_KIND]);
  let mut history = f.cached(&exact[0]);
  let details = get_history_content(&mut history).unwrap();
  assert!(details.created.is_empty());
  assert_eq!(details.amount, 4);
  assert_eq!(
    rx::latest(relayed.balance(wallet, owner))
      .next()
      .await
      .unwrap()[MINT],
    4
  );
  assert_eq!(
    rx::latest(relayed.deleted_ids(wallet, owner))
      .next()
      .await
      .unwrap()
      .len(),
    1
  );
  assert_eq!(
    rx::latest(relayed.deleted_tokens(wallet, owner))
      .next()
      .await
      .unwrap()[0]
      .id,
    first.id
  );
  assert_eq!(
    rx::latest(models::wallet_balance_model(wallet, owner))
      .next()
      .await
      .unwrap(),
    models::WalletBalance::from([(OTHER.to_owned(), 5)])
  );
  f.run(cleanup_deleted_tokens()).await;
  let mut expected = [first.id.clone(), change.id.clone(), next.id.clone()];
  expected.sort();
  assert_eq!(deleted_ids(&f.published(&[5])[0]), expected);
  assert_eq!(
    rx::latest(relayed.tokens(wallet, owner, None))
      .next()
      .await
      .unwrap()[0]
      .id,
    untouched.id
  );
}

#[tokio::test]
async fn exact_spend_keeps_the_wire_history_only_and_never_reselects_the_spent_input() {
  let f = Fixture::ready().await;
  let spent = f.add(MINT, 4, 1).await;
  let untouched = f.add(MINT, 4, 2).await;
  let mut forged = event(WALLET_HISTORY_KIND);
  forged.pubkey = spent.pubkey.clone();
  models::mark_spent(&f.runner.events, &forged);
  let mut swapped = untouched.as_ref().clone();
  swapped.id = spent.id.clone();
  models::mark_spent(&f.runner.events, &swapped);
  let balance = || {
    models::balances(models::filter_tokens(
      models::known_tokens(&f.runner.events, &spent.pubkey),
      Some(true),
      false,
    ))
  };
  assert_eq!(balance()[MINT], 8);
  f.run(complete_spend(
    vec![spent.clone()],
    Token::new(MINT, vec![]),
    SpendOptions {
      couch: None,
      create_delete_events: false,
    },
  ))
  .await;
  let history = f.published(&[WALLET_HISTORY_KIND]);
  models::mark_spent(&f.runner.events, &history[0]);
  assert!(
    get_history_content(&mut f.cached(&history[0]))
      .unwrap()
      .created
      .is_empty()
  );
  assert_eq!(balance()[MINT], 4);
  let mut relayed =
    rx::latest(models::TokenProjection::Relayed.balance(&f.runner.events, &spent.pubkey));
  assert_eq!(relayed.next().await.unwrap()[MINT], 8);
  let mut token = f.cached(&spent);
  wallet::lock_token_content(&mut token);
  unlock_token_content(&mut token, &*signer()).await.unwrap();
  assert_eq!(balance()[MINT], 4);
  let options = TokensOperationOptions::new(f.couch.clone());
  assert_eq!(
    f.runner
      .run(tokens_operation(5, reject_selection, options))
      .await,
    Err(ActionError::Operation(
      WalletError::InsufficientFunds.to_string()
    ))
  );
  f.run(cleanup_deleted_tokens()).await;
  assert_eq!(
    deleted_ids(&f.published(&[5])[0]),
    std::slice::from_ref(&spent.id)
  );
  assert!(f.runner.events.has_event(&untouched.id));
}

impl Fixture {
  fn refuse(&self, kind: u64) -> ActionRunner {
    ActionRunner::new(
      self.runner.events.clone(),
      Arc::new(RefusingSigner(Some(kind))),
    )
  }
}

fn overflow_token() -> Token {
  Token::new(MINT, vec![proof(u64::MAX, "max"), proof(1, "extra")])
}

fn reject_selection(
  _: SelectedTokens,
) -> std::future::Ready<WalletResult<Vec<wallet::StoredProof>>> {
  std::future::ready(Err(WalletError::Cancelled))
}

#[tokio::test(start_paused = true)]
async fn actions_that_need_a_wallet_return_before_spending_without_one() {
  let f = Fixture::new();
  for action in [
    wallet_add_private_key(key(), false),
    set_wallet_relays(vec![]),
    set_wallet_mints(vec![]),
    add_token(token(1, "add"), Default::default()),
    receive_token(token(1, "receive"), false, f.client()),
    complete_spend(
      vec![signed_token(1, "spent", 1, vec![]).await],
      Token::new(MINT, vec![]),
      Default::default(),
    ),
    consolidate_tokens(f.repack(true)),
    cleanup_deleted_tokens(),
    recover_from_couch(f.couch.clone(), f.mint.provider()),
    tokens_operation(
      3,
      reject_selection,
      TokensOperationOptions::new(f.couch.clone()),
    ),
  ] {
    assert_eq!(
      f.runner.run(action).await,
      Err(ActionError::Operation(
        "invalid wallet data: wallet not found".into()
      ))
    );
  }
  assert!(f.mint.state.lock().calls.is_empty());
  assert!(f.couch.get_all().await.unwrap().is_empty());
  assert!(f.take().is_empty());
}

#[tokio::test]
async fn failed_wallet_and_transaction_signatures_publish_no_partial_batch() {
  let f = Fixture::new();
  for refused in [WALLET_KIND, WALLET_BACKUP_KIND, NUTZAP_INFO_KIND] {
    assert!(
      f.refuse(refused)
        .run(create_wallet(options(true)))
        .await
        .is_err()
    );
    assert!(!f.runner.events.has_replaceable(
      WALLET_KIND,
      &signer().get_public_key().await.unwrap(),
      None
    ));
  }
  let f = Fixture::ready().await;
  assert!(
    f.refuse(WALLET_KIND)
      .run(set_wallet_mints(vec![OTHER.into()]))
      .await
      .is_err()
  );
  let spent = f.add(MINT, 8, 1).await;
  for refused in [WALLET_TOKEN_KIND, WALLET_HISTORY_KIND] {
    assert!(
      f.refuse(refused)
        .run(add_token(token(1, "new"), Default::default()))
        .await
        .is_err()
    );
  }
  for refused in [WALLET_TOKEN_KIND, 5, WALLET_HISTORY_KIND] {
    let options = SpendOptions {
      couch: Some(f.couch.clone()),
      ..Default::default()
    };
    assert!(
      f.refuse(refused)
        .run(complete_spend(
          vec![spent.clone()],
          token(1, "change"),
          options
        ))
        .await
        .is_err()
    );
    assert!(f.runner.events.has_event(&spent.id));
    assert_eq!(f.couch.get_all().await.unwrap(), [token(1, "change")]);
    f.couch.clear().await.unwrap();
  }
  assert!(f.take().is_empty());
}

#[tokio::test]
async fn unlocking_corrupt_token_or_history_ciphertext_does_not_cache_plaintext() {
  for kind in [WALLET_TOKEN_KIND, WALLET_HISTORY_KIND] {
    let f = Fixture::ready().await;
    let mut draft = crate::factory::blank_event_template(kind);
    draft.content = "corrupt".into();
    let bad = signer().sign_event(draft).await.unwrap();
    f.runner.events.add(bad.clone()).unwrap();
    let error = f
      .runner
      .run(unlock_wallet(UnlockWalletOptions {
        tokens: true,
        history: true,
      }))
      .await;
    assert_eq!(
      error,
      Err(ActionError::Operation(WalletError::Signer.to_string()))
    );
    assert!(crate::helpers::get_hidden_content(&f.cached(&bad)).is_none());
  }
}

#[tokio::test]
async fn inconsistent_mint_metadata_failed_edits_and_unreachable_mints_are_not_published() {
  let f = Fixture::new();
  let mut wallet = f.mint.wallet().await;
  wallet.info.pubkey = None;
  let mut mint = event(CASHU_MINT_INFO_KIND);
  mint.tags.push(vec!["u".into(), MINT.into()]);
  let (url, server) = serve(2, |index, _, _| {
    Box::pin(async move {
      if index == 0 {
        response("{}")
      } else {
        response("invalid")
      }
    })
  })
  .await;
  for input in [
    MintInput::Wallet(Arc::new(wallet)),
    MintInput::Event(mint),
    MintInput::Url("invalid".into()),
    MintInput::Url(url.clone()),
    MintInput::Url(url),
  ] {
    assert!(
      f.runner
        .run(recommend_mint(input, Default::default()))
        .await
        .is_err()
    );
  }
  server.await.unwrap();
  for input in [
    RecommendationInput::Pubkey("aa".repeat(32)),
    RecommendationInput::Event(event(1)),
  ] {
    assert!(
      f.runner
        .run(update_mint_recommendation(
          input,
          "bad".into(),
          Default::default()
        ))
        .await
        .is_err()
    );
  }
  assert!(
    f.runner
      .run(add_nutzap_info_relay("malformed"))
      .await
      .is_err()
  );
  let refuse = f.refuse(wallet::MINT_RECOMMENDATION_KIND);
  let input = MintInput::Wallet(Arc::new(f.mint.wallet().await));
  assert!(
    refuse
      .run(recommend_mint(input, Default::default()))
      .await
      .is_err()
  );
  let valid = wallet::MintRecommendationFactory::create(MINT, "ab", None)
    .sign_with(signer())
    .await
    .unwrap();
  assert!(
    refuse
      .run(update_mint_recommendation(
        RecommendationInput::Event(valid),
        "bad".into(),
        Default::default()
      ))
      .await
      .is_err()
  );
  assert!(f.take().is_empty());
}

#[tokio::test(start_paused = true)]
async fn nutzaps_check_the_recipient_wallet_and_proof_lock_before_publication() {
  let f = Fixture::new();
  let owner = signer().get_public_key().await.unwrap();
  let token = f.issue(MINT, 2, true).await;
  let mut note = event(1);
  note.pubkey = owner.clone();
  for profile in ["invalid", &owner] {
    assert!(
      f.runner
        .run(nutzap_profile(profile, token.clone(), Default::default()))
        .await
        .is_err()
    );
  }
  f.run(update_nutzap_info(vec![RELAY.into()], vec![mint_entry()]))
    .await;
  f.run(set_nutzap_info_pubkey(key())).await;
  f.take();
  assert!(
    f.runner
      .run(nutzap_event(note, token.clone(), Default::default()))
      .await
      .is_err()
  );
  let zap = wallet::NutzapFactory::for_profile(owner.clone(), token.clone(), None)
    .sign_with(signer())
    .await
    .unwrap();
  assert!(
    f.runner
      .run(receive_nutzaps(zap, f.client()))
      .await
      .is_err()
  );
  assert!(
    f.runner
      .run(nutzap_profile(
        owner.clone(),
        f.issue(MINT, 2, false).await,
        Default::default()
      ))
      .await
      .is_err()
  );
  assert!(
    f.refuse(NUTZAP_KIND)
      .run(nutzap_profile(
        owner.clone(),
        token.clone(),
        Default::default()
      ))
      .await
      .is_err()
  );
  for reject in [1, 2] {
    let couch = FailingWrite::couch(reject);
    let send = nutzap_profile(
      owner.clone(),
      token.clone(),
      NutzapOptions {
        couch: Some(couch.clone()),
        comment: None,
      },
    );
    assert_eq!(
      f.runner.run(send).await,
      Err(ActionError::Operation(WalletError::Storage.to_string()))
    );
    assert_eq!(f.take().len(), reject - 1);
    assert_eq!(couch.get_all().await.unwrap().len(), reject - 1);
  }
}

#[tokio::test]
async fn redeeming_nutzaps_retains_backups_if_the_relay_or_cleanup_fails() {
  for failure in ["wallet", "swap", "backup", "publish", "cleanup"] {
    let f = Fixture::new();
    f.run(create_wallet(options(true))).await;
    f.take();
    let token = f.issue(MINT, 2, true).await;
    let owner = signer().get_public_key().await.unwrap();
    let zap = wallet::NutzapFactory::for_profile(owner, token, None)
      .sign_with(signer())
      .await
      .unwrap();
    let mut options = f.client();
    match failure {
      "wallet" => f.mint.answer("info", Err(WalletError::Timeout)),
      "swap" => f.mint.answer("swap", Err(WalletError::Timeout)),
      "backup" => options.couch = Some(FailingWrite::couch(1)),
      "publish" => f.log.lock().reject = Some(1),
      _ => options.couch = Some(FailingWrite::couch(2)),
    }
    let couch = options.couch.clone().unwrap();
    assert!(f.runner.run(receive_nutzaps(zap, options)).await.is_err());
    let saved = couch.get_all().await.unwrap();
    if matches!(failure, "publish" | "cleanup") {
      assert_eq!(saved.len(), 1);
      assert_eq!(saved[0].total().unwrap(), 2);
    } else {
      assert!(saved.is_empty());
      assert!(f.take().is_empty());
    }
  }
}

#[tokio::test]
async fn overflow_and_unavailable_change_backups_fail_before_any_publication() {
  let f = Fixture::ready().await;
  let spent = f.add(MINT, 8, 1).await;
  let huge = WalletTokenFactory::create(overflow_token(), vec![])
    .with_signer(signer())
    .sign_cached()
    .await
    .unwrap();
  for action in [
    add_token(overflow_token(), Default::default()),
    receive_token(overflow_token(), true, f.client()),
    complete_spend(vec![huge.clone()], token(1, "change"), Default::default()),
    complete_spend(vec![spent.clone()], overflow_token(), Default::default()),
  ] {
    assert_eq!(
      f.runner.run(action).await,
      Err(ActionError::Operation(
        WalletError::Invalid("amount overflow").to_string()
      ))
    );
  }
  let options = SpendOptions {
    couch: Some(FailingWrite::couch(1)),
    ..Default::default()
  };
  assert!(
    f.runner
      .run(complete_spend(vec![spent], token(1, "change"), options))
      .await
      .is_err()
  );
  assert!(f.take().is_empty());
  f.runner.events.add_cached(huge).unwrap();
  let mut options = TokensOperationOptions::new(f.couch.clone());
  options.token_selection = Arc::new(|events, _, _| {
    let events = events
      .iter()
      .filter(|e| e.created_at > 1)
      .cloned()
      .collect();
    Ok(TokenSelection {
      events,
      proofs: overflow_token().proofs,
    })
  });
  assert_eq!(
    f.runner
      .run(tokens_operation(1, reject_selection, options))
      .await,
    Err(ActionError::Operation(
      WalletError::Invalid("amount overflow").to_string()
    ))
  );
  assert!(f.couch.get_all().await.unwrap().is_empty());
}

#[tokio::test]
async fn interrupted_mint_or_swap_preserves_only_the_proofs_that_were_issued() {
  for mint in [false, true] {
    for failure in ["wallet", "request", "backup", "publish"] {
      let f = Fixture::ready().await;
      let token = f.issue(MINT, 3, false).await;
      f.mint.state.lock().quote.state = MintQuoteState::Paid;
      let mut options = f.client();
      match failure {
        "wallet" => f.mint.answer("info", Err(WalletError::Timeout)),
        "request" => f.mint.answer(
          if mint { "mint/quote/bolt11/q1" } else { "swap" },
          Err(WalletError::Timeout),
        ),
        "backup" => options.couch = Some(FailingWrite::couch(1)),
        _ => f.log.lock().reject = Some(1),
      }
      let couch = options.couch.clone().unwrap();
      let operation = if mint {
        mint_tokens(MINT.into(), 3, "q1", options)
      } else {
        receive_token(token, true, options)
      };
      assert!(f.runner.run(operation).await.is_err());
      let receipts = couch.get_all().await.unwrap();
      if failure == "publish" {
        assert_eq!(receipts.len(), 1);
        assert_eq!(receipts[0].total().unwrap(), 3);
      } else {
        assert!(receipts.is_empty());
        assert!(f.take().is_empty());
      }
    }
  }
}

#[tokio::test]
async fn interrupted_repack_retains_existing_tokens_and_never_deletes_early() {
  for failure in [
    "invalid",
    "wallet",
    "swap",
    "backup",
    "sign",
    "cleanup",
    "states",
    "consolidate",
    "delete",
  ] {
    let f = Fixture::ready().await;
    let first = f.add(MINT, 1, 1).await;
    let second = f.add(MINT, 2, 2).await;
    let mut options = f.repack(true);
    let mut refused = WALLET_TOKEN_KIND;
    match failure {
      "invalid" => {
        let mut bad = token(1, "non-sat");
        bad.unit = "usd".into();
        let event = WalletTokenFactory::create(bad, vec![])
          .with_signer(signer())
          .sign_cached()
          .await
          .unwrap();
        f.runner.events.add_cached(event).unwrap();
      }
      "wallet" => f.mint.answer("info", Err(WalletError::Timeout)),
      "swap" => f.mint.answer("swap", Err(WalletError::Timeout)),
      "backup" => options.couch = Some(FailingWrite::couch(1)),
      "cleanup" => options.couch = Some(FailingWrite::couch(2)),
      "states" => f.mint.answer("checkstate", Err(WalletError::Timeout)),
      "delete" => refused = 5,
      _ => {}
    }
    let couch = options.couch.clone().unwrap();
    let action = if matches!(failure, "states" | "consolidate" | "delete") {
      consolidate_tokens(options)
    } else {
      rollover_tokens(options)
    };
    let result = if matches!(failure, "sign" | "consolidate" | "delete") {
      f.refuse(refused).run(action).await
    } else {
      f.runner.run(action).await
    };
    assert!(result.is_err(), "{failure}");
    assert!(f.runner.events.has_event(&first.id));
    assert!(f.runner.events.has_event(&second.id));
    assert!(f.take().iter().all(|(event, _)| event.kind != 5));
    assert_eq!(
      couch.get_all().await.unwrap().len(),
      usize::from(matches!(failure, "sign" | "cleanup"))
    );
  }
}

#[tokio::test]
async fn consolidation_of_already_spent_proofs_creates_no_replacement() {
  let f = Fixture::ready().await;
  let mut first = f.add(MINT, 1, 1).await;
  let mut second = f.add(MINT, 2, 2).await;
  for event in [&mut first, &mut second] {
    let proofs = get_token_content(event).unwrap().proofs.clone();
    f.mint
      .wallet()
      .await
      .receive(&Token::new(MINT, proofs), None)
      .await
      .unwrap();
  }
  f.run(consolidate_tokens(f.repack(true))).await;
  let mut ids = vec![first.id.clone(), second.id.clone()];
  ids.sort();
  assert_eq!(deleted_ids(&f.published(&[5])[0]), ids);
}

#[tokio::test]
async fn interrupted_recovery_never_discards_unconfirmed_couch_entries() {
  let f = Fixture::ready().await;
  let recover = |couch| recover_from_couch(couch, f.mint.provider());
  assert!(
    f.runner
      .run(recover(Couch::with_storage(|| None)))
      .await
      .is_err()
  );
  let invalid = RecoveryStore::memory();
  invalid.set_item("tokens", "invalid").await.unwrap();
  assert!(f.runner.run(recover(Couch::new(invalid))).await.is_err());
  let token = f.issue(MINT, 2, false).await;
  let couch = FailingWrite::couch(2);
  couch.store(&token).await.unwrap();
  let mut damaged = event(WALLET_TOKEN_KIND);
  damaged.pubkey = signer().get_public_key().await.unwrap();
  damaged.content = "damaged".into();
  f.runner.events.add(damaged);
  f.mint.answer("info", Err(WalletError::Timeout));
  assert!(f.runner.run(recover(couch.clone())).await.is_err());
  assert!(
    f.refuse(WALLET_TOKEN_KIND)
      .run(recover(couch.clone()))
      .await
      .is_err()
  );
  assert!(f.runner.run(recover(couch.clone())).await.is_err());
  assert_eq!(couch.get_all().await.unwrap(), [token]);
  f.published(&[WALLET_TOKEN_KIND]);
  f.run(recover(couch.clone())).await;
  assert!(f.take().is_empty());
  assert!(couch.get_all().await.unwrap().is_empty());
}

#[tokio::test]
async fn stale_cleanup_retries_signature_and_publication_errors_and_skips_missing_ancestors() {
  for refuse in [true, false] {
    let f = Fixture::ready().await;
    let old = signed_token(1, "old", 1, vec!["ac".repeat(32)]).await;
    let replacement = signed_token(1, "new", 2, vec![old.id.clone()]).await;
    f.runner.events.add_cached(old.clone()).unwrap();
    f.runner.events.add_cached(replacement.clone()).unwrap();
    if refuse {
      assert!(f.refuse(5).run(cleanup_deleted_tokens()).await.is_err());
      assert!(f.runner.events.has_event(&old.id));
      assert!(f.take().is_empty());
    } else {
      f.log.lock().reject = Some(1);
      assert!(f.runner.run(cleanup_deleted_tokens()).await.is_err());
      assert_eq!(
        deleted_ids(&f.published(&[5])[0]),
        std::slice::from_ref(&old.id)
      );
    }
    assert!(f.runner.events.has_event(&replacement.id));
  }
}

#[tokio::test]
async fn token_callbacks_cannot_cross_mints_and_only_run_after_backup_and_wallet_load() {
  for failure in [
    "missing",
    "unknown",
    "mixed",
    "storage",
    "wallet",
    "operation",
    "success",
  ] {
    let f = Fixture::ready().await;
    let first = f.add(MINT, 4, 1).await;
    let second = f.add(OTHER, 2, 2).await;
    let mut options = TokensOperationOptions::new(f.couch.clone());
    options.provider = f.mint.provider();
    match failure {
      "missing" => options.couch = Couch::with_storage(|| None),
      "unknown" => {
        options.token_selection = Arc::new(|_, _, _| {
          Ok(TokenSelection {
            proofs: vec![proof(4, "not stored")],
            events: vec![event(WALLET_TOKEN_KIND).into()],
          })
        })
      }
      "mixed" => {
        options.token_selection = Arc::new(|events, _, _| {
          Ok(TokenSelection {
            proofs: vec![proof(4, "mixed")],
            events: events.to_owned(),
          })
        })
      }
      "storage" => options.couch = FailingWrite::couch(1),
      "wallet" => f.mint.answer("info", Err(WalletError::Timeout)),
      _ => {}
    }
    let invoked = Arc::new(AtomicBool::new(false));
    let called = invoked.clone();
    let action = tokens_operation(
      3,
      move |selected| {
        assert_eq!(selected.mint, MINT);
        called.store(true, Ordering::SeqCst);
        std::future::ready(if failure == "operation" {
          Err(WalletError::Cancelled)
        } else {
          Ok(vec![])
        })
      },
      options,
    );
    assert_eq!(
      f.runner.run(action).await.is_ok(),
      failure == "success",
      "{failure}"
    );
    assert_eq!(
      invoked.load(Ordering::SeqCst),
      matches!(failure, "operation" | "success")
    );
    assert_eq!(f.runner.events.has_event(&first.id), failure != "success");
    assert!(f.runner.events.has_event(&second.id));
    assert_eq!(
      f.couch.get_all().await.unwrap().len(),
      usize::from(matches!(failure, "wallet" | "operation"))
    );
  }
}

#[tokio::test]
async fn unreadable_relay_tokens_do_not_block_repacking_or_recovery() {
  let f = Fixture::ready().await;
  let mut draft = crate::factory::blank_event_template(WALLET_TOKEN_KIND);
  draft.content = "corrupt".into();
  let bad = signer().sign_event(draft).await.unwrap();
  f.runner.events.add(bad.clone()).unwrap();
  f.run(rollover_tokens(f.repack(true))).await;
  assert!(f.take().is_empty());
  f.couch.store(&f.issue(MINT, 4, false).await).await.unwrap();
  f.run(recover_from_couch(f.couch.clone(), f.mint.provider()))
    .await;
  f.published(&[WALLET_TOKEN_KIND]);
  assert!(f.runner.events.has_event(&bad.id));
  assert!(f.couch.get_all().await.unwrap().is_empty());
}

#[tokio::test]
async fn an_unavailable_couch_stops_issuance_swaps_and_rollovers_before_mint_contact() {
  let f = Fixture::ready().await;
  let couch = Couch::with_storage(|| None);
  let mut options = f.client();
  options.couch = Some(couch.clone());
  let mut rollover = f.repack(true);
  rollover.couch = Some(couch);
  let locked = token(2, "incoming");
  let zap = wallet::NutzapFactory::for_profile(
    signer().get_public_key().await.unwrap(),
    locked.clone(),
    None,
  )
  .sign_with(signer())
  .await
  .unwrap();
  for action in [
    mint_tokens(MINT.into(), 3, "q1", options.clone()),
    receive_token(locked, true, options.clone()),
    receive_nutzaps(zap, options),
    rollover_tokens(rollover),
  ] {
    assert_eq!(
      f.runner.run(action).await,
      Err(ActionError::Operation(WalletError::Locked.to_string()))
    );
  }
  assert!(f.mint.state.lock().calls.is_empty());
  assert!(f.take().is_empty());
}
