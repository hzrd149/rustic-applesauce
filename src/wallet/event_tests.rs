use crate::Event;
use async_trait::async_trait;
use serde_json::json;

use super::{tests::*, *};
use crate::{
  factory::FactoryError,
  helpers::{
    AddressPointer, CachedEvent, get_hidden_content, get_hidden_tags, set_encrypted_content_cache,
  },
  signers::{PrivateKeySigner, Signer, SignerError, verify_event},
};

struct UnavailableSigner;
#[async_trait]
impl Signer for UnavailableSigner {
  async fn get_public_key(&self) -> Result<String, SignerError> {
    Err(SignerError::Unavailable)
  }
}

#[tokio::test(start_paused = true)]
async fn pinned_typescript_wallet_events_and_animated_qr_are_interoperable() {
  use crate::{rx, streams::Capacity};
  use futures_util::StreamExt;
  use std::time::Duration;

  // Applesauce 040025bb factories, PrivateKeySigner([1; 32]), wallet key
  // [2; 32], synthetic proofs and bc-ur 1.1.12 with 12-byte fragments.
  #[derive(serde::Deserialize)]
  struct Fixture {
    wallet: Event,
    backup: Event,
    token: Event,
    history: Event,
    parts: Vec<String>,
  }
  let wire: Fixture = serde_json::from_str(include_str!("interop.json")).unwrap();
  for event in [&wire.wallet, &wire.backup, &wire.token, &wire.history] {
    assert!(verify_event(event));
  }
  let signer = signer();
  assert_eq!(wire.wallet.content, wire.backup.content);
  for event in [wire.wallet, wire.backup] {
    let mut cached = CachedEvent::new(event);
    let unlocked = unlock_wallet(&mut cached, &*signer).await.unwrap();
    assert_eq!(unlocked.mints, ["https://mint.example"]);
    assert_eq!(unlocked.private_key, Some(key()));
    assert_eq!(unlocked.relays, ["wss://a.example.com/"]);
  }
  let mut token = CachedEvent::new(wire.token);
  assert_eq!(get_token_deleted_ids(&token), ["11".repeat(32)]);
  let content = unlock_token_content(&mut token, &*signer).await.unwrap();
  assert_eq!(content.proofs, [proof(7, "fixture")]);
  assert_eq!(content.del, ["11".repeat(32)]);
  let mut history = CachedEvent::new(wire.history);
  assert_eq!(get_history_redeemed(&history), ["aa".repeat(32)]);
  let details = unlock_history_content(&mut history, &*signer)
    .await
    .unwrap();
  assert_eq!(details.direction, HistoryDirection::In);
  assert_eq!(details.created, std::slice::from_ref(&token.id));
  assert_eq!(details.amount, 7);
  assert_eq!(details.fee, Some(1));
  let text = "cashuB-fixture-for-offline-interop";
  let qr = send_animated(
    text,
    SendAnimatedOptions {
      fragment_length: 12,
      interval: Duration::from_millis(5),
    },
  );
  let mut stream = rx::try_bounded(qr, Capacity::new(4).unwrap());
  for part in &wire.parts {
    assert_eq!(stream.next().await.unwrap().unwrap(), *part);
  }
  drop(stream);
  let mut camera = rx::Subject::<String, &str>::shared();
  use crate::rx::{ObservableExt, Observer};
  let result = receive_animated(camera.clone().into_cloneable_boxed());
  let mut scan = rx::try_bounded(result, Capacity::new(4).unwrap());
  assert!(futures_util::poll!(scan.next()).is_pending());
  for part in wire.parts.into_iter().rev() {
    let _ = camera.on_next(part);
  }
  camera.on_termination(rx::Termination::Completed);
  let mut values = scan.collect::<Vec<_>>().await;
  assert_eq!(values.len(), 4);
  assert_eq!(values.pop(), Some(Ok(AnimatedQr::Token(text.into()))));
}

#[tokio::test]
async fn wallet_secrets_are_hidden_signed_memoized_and_cleared_on_lock() {
  let signer = signer();
  let private = key();
  let wallet = WalletFactory::create(
    vec!["mint-a".into()],
    Some(private.clone()),
    Some(vec!["wss://A.example".into()]),
  )
  .with_signer(signer.clone())
  .sign()
  .await
  .unwrap();
  assert!(is_valid_wallet(&wallet));
  assert!(verify_event(&wallet));
  assert!(wallet.tags.is_empty());
  let mut cached = CachedEvent::new(wallet.clone());
  assert!(!is_wallet_unlocked(&cached));
  assert!(get_wallet_private_key(&mut cached).is_none());
  assert!(get_wallet_mints(&mut cached).is_none());
  let unlocked = unlock_wallet(&mut cached, &*signer).await.unwrap();
  assert_eq!(unlocked.mints, ["mint-a"]);
  assert_eq!(unlocked.relays, ["wss://a.example/"]);
  assert_eq!(unlocked.private_key.as_ref(), Some(&private));
  assert!(is_wallet_unlocked(&cached));
  let key_before = get_wallet_private_key(&mut cached).unwrap() as *const _;
  assert_eq!(
    get_wallet_private_key(&mut cached).unwrap() as *const _,
    key_before
  );
  for symbol in [
    WALLET_MINTS_SYMBOL,
    WALLET_PRIVATE_KEY_SYMBOL,
    WALLET_RELAYS_SYMBOL,
  ] {
    assert!(cached.cache().contains(symbol));
  }
  assert!(
    !serde_json::to_string(cached.as_ref())
      .unwrap()
      .contains(&private.to_secret_hex())
  );
  lock_wallet(&mut cached);
  assert!(!is_wallet_unlocked(&cached));
  assert!(get_wallet_private_key(&mut cached).is_none());
  assert!(get_wallet_relays(&mut cached).is_none());
  assert!(get_wallet_mints(&mut cached).is_none());
  let edited = WalletFactory::modify(&wallet)
    .unwrap()
    .mints(vec!["mint-b".into()])
    .private_key(None)
    .relays(None);
  let edited = operations::wallet::add_wallet_relay(edited, "wss://b.example");
  let edited = operations::wallet::remove_wallet_relay(edited, "wss://a.example");
  let mut edited = edited
    .with_signer(signer.clone())
    .sign_cached()
    .await
    .unwrap();
  assert!(edited.created_at > wallet.created_at);
  assert_eq!(
    get_wallet_relays(&mut edited).unwrap(),
    ["wss://b.example/"]
  );
  assert_eq!(get_wallet_mints(&mut edited).unwrap(), ["mint-b"]);
  assert_eq!(get_wallet_private_key(&mut edited), Some(&private));
  let mut no_key = WalletFactory::create(vec!["a".into()], None, None)
    .with_signer(signer.clone())
    .sign_cached()
    .await
    .unwrap();
  assert!(
    unlock_wallet(&mut no_key, &*signer)
      .await
      .unwrap()
      .private_key
      .is_none()
  );
  assert!(
    WalletFactory::create(vec![], None, Some(vec!["bad url".into()]))
      .sign_with(signer)
      .await
      .is_err()
  );
}

#[tokio::test]
async fn backups_copy_only_the_owners_original_ciphertext() {
  let signer = signer();
  let wallet = WalletFactory::create(vec!["mint".into()], Some(key()), None)
    .sign_with(signer.clone())
    .await
    .unwrap();
  let backup = WalletBackupFactory::create(wallet.clone())
    .sign_with(signer.clone())
    .await
    .unwrap();
  assert_eq!(backup.kind, WALLET_BACKUP_KIND);
  assert_eq!(backup.content, wallet.content);
  assert!(!is_valid_wallet(&backup));
  let mut backup = CachedEvent::new(backup);
  assert_eq!(
    unlock_wallet(&mut backup, &*signer)
      .await
      .unwrap()
      .private_key,
    Some(key())
  );
  assert_eq!(
    WalletBackupFactory::create(wallet.clone()).build().await,
    Err(FactoryError::MissingSigner)
  );
  assert!(
    WalletBackupFactory::create(wallet.clone())
      .with_signer(std::sync::Arc::new(UnavailableSigner))
      .build()
      .await
      .is_err()
  );
  let mut wrong = wallet.clone();
  wrong.pubkey = "ff".repeat(32);
  assert_eq!(
    WalletBackupFactory::create(wrong)
      .sign_with(signer.clone())
      .await,
    Err(FactoryError::ModifiedAuthor)
  );
  for wrong in [event(1), event(WALLET_KIND)] {
    assert!(
      WalletBackupFactory::create(wrong)
        .sign_with(signer.clone())
        .await
        .is_err()
    );
  }
  assert!(WalletFactory::modify(&backup).is_err());
  assert!(NutzapInfoFactory::modify(&wallet).is_err());
  assert!(MintRecommendationFactory::modify(&wallet).is_err());
}

#[tokio::test]
async fn token_deleted_tags_remain_public_when_numeric_proofs_are_locked() {
  let signer = signer();
  let mut stamped = signed_token(15, "cashu-secret", 100, vec!["old".into(), "older".into()]).await;
  assert!(is_valid_wallet_token(&stamped));
  assert!(is_token_content_unlocked(&mut stamped));
  assert_eq!(get_token_proofs_total(&mut stamped), Some(15));
  assert!(
    !serde_json::to_string(stamped.as_ref())
      .unwrap()
      .contains("cashu-secret")
  );
  let json: serde_json::Value =
    serde_json::from_str(get_hidden_content(&stamped).unwrap()).unwrap();
  assert_eq!(json["proofs"][0]["amount"], 15);
  assert_eq!(json["del"], json!(["old", "older"]));
  assert!(stamped.cache().contains(TOKEN_CONTENT_SYMBOL));
  lock_token_content(&mut stamped);
  assert_eq!(get_token_deleted_ids(&stamped), ["old", "older"]);
  assert!(!is_token_content_unlocked(&mut stamped));
  assert!(get_token_proofs_total(&mut stamped).is_none());
  let content = unlock_token_content(&mut stamped, &*signer).await.unwrap();
  assert_eq!(content.proofs, vec![proof(15, "cashu-secret")]);
  let content = content as *const _;
  assert_eq!(
    get_token_content(&mut stamped).unwrap() as *const _,
    content
  );
  assert!(get_token_deleted_ids(&event(WALLET_TOKEN_KIND)).is_empty());
  for invalid in [
    Token::new("", vec![proof(1, "a")]),
    Token::new("mint", vec![]),
  ] {
    assert!(
      WalletTokenFactory::create(invalid, vec![])
        .sign_with(signer.clone())
        .await
        .is_err()
    );
  }
}

#[tokio::test]
async fn history_uses_private_created_tags_and_public_redeemed_tags() {
  let signer = signer();
  let details = HistoryContent {
    direction: HistoryDirection::Out,
    amount: 42,
    fee: Some(3),
    mint: Some("mint".into()),
    created: vec!["new".into()],
  };
  let mut history = WalletHistoryFactory::create(details.clone())
    .redeemed(["redeemed", "redeemed"])
    .with_signer(signer.clone())
    .sign_cached()
    .await
    .unwrap();
  assert!(is_valid_wallet_history(&history));
  assert_eq!(get_history_redeemed(&history), ["redeemed"]);
  assert!(is_nutzap_redeemed(
    "redeemed",
    std::slice::from_ref(history.as_ref())
  ));
  assert!(!is_nutzap_redeemed(
    "new",
    std::slice::from_ref(history.as_ref())
  ));
  let ptr = get_history_content(&mut history).unwrap() as *const _;
  assert_eq!(get_history_content(&mut history).unwrap() as *const _, ptr);
  assert_eq!(get_history_content(&mut history), Some(&details));
  assert!(is_history_content_unlocked(&mut history));
  assert!(history.cache().contains(HISTORY_CONTENT_SYMBOL));
  assert_eq!(history.tags.len(), 1);
  lock_history_content(&mut history);
  assert!(!is_history_content_unlocked(&mut history));
  assert_eq!(
    unlock_history_content(&mut history, &*signer)
      .await
      .unwrap(),
    &details
  );
  let inbound = HistoryContent {
    direction: HistoryDirection::In,
    amount: 12,
    created: vec![],
    mint: None,
    fee: Some(0),
  };
  let mut incoming = WalletHistoryFactory::create(inbound)
    .with_signer(signer)
    .sign_cached()
    .await
    .unwrap();
  assert_eq!(get_hidden_tags(&incoming).unwrap().len(), 2);
  assert_eq!(get_history_content(&mut incoming).unwrap().fee, None);
}

#[tokio::test]
async fn invalid_or_malformed_encrypted_content_never_poison_later_decryption() {
  let signer = signer();
  let mut invalid = CachedEvent::new(event(1));
  assert!(unlock_wallet(&mut invalid, &*signer).await.is_err());
  assert!(unlock_token_content(&mut invalid, &*signer).await.is_err());
  assert!(
    unlock_history_content(&mut invalid, &*signer)
      .await
      .is_err()
  );
  let mut corrupted = event(WALLET_KIND);
  corrupted.pubkey = signer.get_public_key().await.unwrap();
  corrupted.content = "corrupted".into();
  let mut wallet = CachedEvent::new(corrupted);
  let wrong = PrivateKeySigner::from_bytes(&[4; 32]).unwrap();
  assert!(unlock_wallet(&mut wallet, &wrong).await.is_err());
  assert!(
    unlock_wallet(&mut wallet, &UnavailableSigner)
      .await
      .is_err()
  );
  assert!(unlock_wallet(&mut wallet, &*signer).await.is_err());
  set_encrypted_content_cache(&mut wallet, "not json".into());
  assert!(unlock_wallet(&mut wallet, &*signer).await.is_err());
  crate::helpers::set_cached_value(
    &mut wallet,
    WALLET_MINTS_SYMBOL,
    vec![String::from("stale")],
  );
  assert_eq!(
    unlock_wallet(&mut wallet, &*signer).await.err(),
    Some(WalletError::Invalid("wallet relays"))
  );
  set_encrypted_content_cache(&mut wallet, r#"[["privkey","not hex"]]"#.into());
  assert!(unlock_wallet(&mut wallet, &*signer).await.is_err());
  let mut history = CachedEvent::new(event(WALLET_HISTORY_KIND));
  for bad in [
    "not JSON",
    r#"[["direction","in"]]"#,
    r#"[["amount","1"]]"#,
    r#"[["direction","in"],["amount","bad"]]"#,
    r#"[["direction","???"]]"#,
  ] {
    set_encrypted_content_cache(&mut history, bad.into());
    assert!(get_history_content(&mut history).is_none());
    assert!(!history.cache().contains(HISTORY_CONTENT_SYMBOL));
    assert!(
      unlock_history_content(&mut history, &*signer)
        .await
        .is_err()
    );
  }
  set_encrypted_content_cache(
    &mut history,
    r#"[["direction","in"],["amount","1"]]"#.into(),
  );
  assert_eq!(get_history_content(&mut history).unwrap().amount, 1);
  let mut token_event = CachedEvent::new(event(WALLET_TOKEN_KIND));
  for bad in [
    "not json",
    "null",
    r#"{"mint":"m"}"#,
    r#"{"proofs":[]}"#,
    r#"{"proofs":[],"mint":""}"#,
  ] {
    set_encrypted_content_cache(&mut token_event, bad.into());
    assert!(get_token_content(&mut token_event).is_none());
    assert!(!token_event.cache().contains(TOKEN_CONTENT_SYMBOL));
    assert!(
      unlock_token_content(&mut token_event, &*signer)
        .await
        .is_err()
    );
  }
  let invalid = token_event.clone();
  set_encrypted_content_cache(&mut token_event, json!(token(7, "secret")).to_string());
  assert_eq!(
    models::balances(vec![invalid, token_event.clone()])["https://mint.example"],
    7
  );
  assert_eq!(get_token_proofs_total(&mut token_event), Some(7));
}

#[tokio::test]
async fn token_selection_uses_oldest_first_and_spends_duplicate_events_only_once() {
  let a = signed_token(2, "aa", 1, vec![]).await;
  let b = signed_token(2, "aa", 2, vec![]).await;
  let c = signed_token(8, "cc", 3, vec![]).await;
  let mut locked = signed_token(40, "dd", 0, vec![]).await;
  lock_token_content(&mut locked);
  let tokens = [c.clone(), locked, b.clone(), a.clone()];
  let pick = dumb_token_selection(&tokens, 2, None).unwrap();
  assert_eq!(pick.events.len(), 1);
  assert_eq!(pick.events[0].id, a.id);
  let pick = dumb_token_selection(&tokens, 9, Some("https://mint.example")).unwrap();
  assert_eq!(pick.proofs, vec![proof(2, "aa"), proof(8, "cc")]);
  assert_eq!(
    pick
      .events
      .iter()
      .map(|t| t.id.as_str())
      .collect::<Vec<_>>(),
    [a.id.as_str(), b.id.as_str(), c.id.as_str()]
  );
  assert_eq!(
    dumb_token_selection(&tokens, 11, None).unwrap_err(),
    WalletError::InsufficientFunds
  );
  assert!(dumb_token_selection(&tokens, 1, Some("other")).is_err());
  let empty = dumb_token_selection(&[], 0, Some("other")).unwrap();
  assert!(empty.events.is_empty() && empty.proofs.is_empty());
  assert!(dumb_token_selection(&[], 0, None).is_err());
  let second = WalletTokenFactory::create(Token::new("other", vec![proof(5, "other")]), vec![])
    .with_signer(signer())
    .sign_cached()
    .await
    .unwrap();
  let grouped = [a.clone(), b, second.clone()];
  for mint in [None, Some(""), Some("other")] {
    let pick = dumb_token_selection(&grouped, 3, mint).unwrap();
    assert_eq!(pick.events.len(), 1);
    assert_eq!(pick.events[0].id, second.id);
  }
  assert!(dumb_token_selection(&grouped, 6, None).is_err());
  let huge = WalletTokenFactory::create(
    Token::new("a", vec![proof(u64::MAX, "m"), proof(1, "b")]),
    vec![],
  )
  .with_signer(signer())
  .sign_cached()
  .await
  .unwrap();
  assert!(dumb_token_selection(&[huge], 1, None).is_err());
}

fn mint_info() -> Event {
  let mut info = event(CASHU_MINT_INFO_KIND);
  info.tags = vec![
    vec!["d".into(), "aabb".into()],
    vec!["u".into(), "https://mint.example/".into()],
    vec!["nuts".into(), "1, 2,no,10".into()],
    vec!["n".into(), "regtest".into()],
  ];
  info.content = json!({"name":"Example"}).to_string();
  info
}

#[tokio::test]
async fn mint_recommendations_have_one_addressable_identifier_and_the_mint_kind() {
  let info = mint_info();
  assert!(is_valid_cashu_mint_info(&info));
  assert_eq!(get_cashu_mint_pubkey(&info), Some("aabb"));
  assert_eq!(get_cashu_mint_nuts(&info), [1, 2, 10]);
  assert_eq!(get_cashu_mint_network(&info), Some("regtest"));
  assert_eq!(get_cashu_mint_metadata(&info).unwrap()["name"], "Example");
  let address = AddressPointer {
    pubkey: info.pubkey.clone(),
    kind: info.kind,
    identifier: "aabb".into(),
    relays: vec!["wss://relay.test/".into()],
  };
  let recommendation =
    MintRecommendationFactory::create("https://mint.example/", "aabb", Some(address.clone()))
      .comment("great")
      .sign_with(signer())
      .await
      .unwrap();
  assert!(is_valid_mint_recommendation(&recommendation));
  assert_eq!(
    get_recommendation_mint_pubkey(&recommendation),
    Some("aabb")
  );
  assert_eq!(
    get_recommendation_url(&recommendation),
    get_cashu_mint_url(&info)
  );
  assert_eq!(
    get_recommendation_kind(&recommendation),
    Some(CASHU_MINT_INFO_KIND)
  );
  assert_eq!(
    get_recommendation_address_pointer(&recommendation),
    Some(address)
  );
  let edited = MintRecommendationFactory::modify(&recommendation)
    .unwrap()
    .comment("edited")
    .build()
    .await
    .unwrap();
  assert_eq!(edited.content, "edited");
  assert_eq!(edited.tags, recommendation.tags);
  assert!(
    MintRecommendationFactory::create("bad url", "", None)
      .build()
      .await
      .is_err()
  );
  assert!(
    MintRecommendationFactory::create("", "aabb", None)
      .build()
      .await
      .is_ok()
  );
}

#[tokio::test]
async fn nutzap_info_merges_units_normalizes_relays_and_validates_locks() {
  let private = key();
  let mint = |url: &str, units: &[&str]| NutzapMint {
    mint: url.into(),
    units: units.iter().map(|s| s.to_string()).collect(),
  };
  let info = NutzapInfoFactory::create()
    .set_relays(vec!["wss://a.example".into()])
    .set_mints(vec![mint("a", &["sat"])])
    .add_mint(mint("b", &[]))
    .add_mint(mint("a", &["sat", "usd"]))
    .add_relay("wss://b.example")
    .set_pubkey(&private)
    .sign_with(signer())
    .await
    .unwrap();
  assert!(is_valid_nutzap_info(&info));
  assert_eq!(
    get_nutzap_info_mints(&info),
    [mint("a", &["sat", "usd"]), mint("b", &[])]
  );
  let mut changed = NutzapInfoFactory::modify(&info)
    .unwrap()
    .remove_relay("wss://a.example")
    .remove_mint("b")
    .sign_with(signer())
    .await
    .unwrap();
  assert_eq!(
    get_nutzap_info_mints(&changed),
    [mint("a", &["sat", "usd"])]
  );
  assert_eq!(get_nutzap_info_relays(&changed), ["wss://b.example/"]);
  let tag = create_nutzap_info_pubkey_tag(&private);
  assert_eq!(get_nutzap_info_pubkey(&changed).unwrap(), tag[1]);
  changed.tags = vec![vec!["pubkey".into(), tag[1][2..].to_string()]];
  assert_eq!(get_nutzap_info_p2pk_pubkey(&changed).unwrap(), tag[1]);
  let lock = json!(["P2PK",{"data":tag[1]}]).to_string();
  assert!(verify_proofs_locked(&[proof(1, &lock)], &changed).is_ok());
  assert!(verify_proofs_locked(&[proof(1, "unlocked")], &changed).is_err());
  assert!(verify_proofs_locked(&[proof(1, &lock)], &event(NUTZAP_INFO_KIND)).is_err());
}

#[tokio::test]
async fn nutzaps_bind_the_recipient_mint_proofs_and_target_pointer() {
  let private = key();
  let public = create_nutzap_info_pubkey_tag(&private)[1].clone();
  let lock = |key: &str| json!(["P2PK",{"data":key}]).to_string();
  let target = event(1);
  let t = token(1, &lock(&public));
  let mut zap = NutzapFactory::for_event(&target, t.clone(), Some("thanks".into()))
    .proofs(vec![proof(2, &lock(&public))])
    .sign_with(signer())
    .await
    .unwrap();
  assert!(is_valid_nutzap(&zap));
  assert_eq!(get_nutzap_recipient(&zap).unwrap().pubkey, target.pubkey);
  assert_eq!(get_nutzap_comment(&zap), Some("thanks"));
  assert_eq!(get_nutzap_mint(&zap), Some("https://mint.example"));
  assert_eq!(get_nutzap_amount(&zap), Some(3));
  assert_eq!(get_nutzap_proofs(&zap).len(), 2);
  assert_eq!(get_nutzap_event_pointer(&zap).unwrap().id, target.id);
  assert_eq!(
    get_nutzap_pointer(&zap),
    get_nutzap_event_pointer(&zap).map(NutzapPointer::Event)
  );
  assert_eq!(get_nutzap_p2pk_pubkey(&zap), Some(public.clone()));
  assert_eq!(
    find_matching_private_key_for_nutzap(&zap, std::slice::from_ref(&private)),
    Some(&private)
  );
  zap.tags.push(vec![
    "proof".into(),
    json!(proof(3, &lock("other"))).to_string(),
  ]);
  assert!(get_nutzap_p2pk_pubkey(&zap).is_none());
  let address = AddressPointer {
    kind: 30023,
    pubkey: target.pubkey.clone(),
    identifier: "article".into(),
    relays: vec![],
  };
  let zap = NutzapFactory::for_profile(target.pubkey, t, None)
    .event(NutzapPointer::Address(address.clone()))
    .sign_with(signer())
    .await
    .unwrap();
  assert_eq!(get_nutzap_address_pointer(&zap), Some(address.clone()));
  assert_eq!(
    get_nutzap_pointer(&zap),
    Some(NutzapPointer::Address(address))
  );
  assert!(get_nutzap_comment(&zap).is_none());
  let mut empty = event(NUTZAP_KIND);
  empty.tags = vec![
    vec!["u".into(), "not a url".into()],
    vec!["proof".into(), "not json".into()],
  ];
  assert!(get_nutzap_mint(&empty).is_none());
  assert!(get_nutzap_recipient(&empty).is_none());
  assert!(get_recommendation_kind(&empty).is_none());
  assert!(find_matching_private_key_for_nutzap(&empty, std::slice::from_ref(&private)).is_none());
  let mut malformed = empty.clone();
  malformed.tags.push(vec![
    "proof".into(),
    json!(proof(2, &lock(&"€".repeat(22)))).to_string(),
  ]);
  assert!(
    find_matching_private_key_for_nutzap(&malformed, std::slice::from_ref(&private)).is_none()
  );
  assert!(get_nutzap_p2pk_pubkey(&empty).is_none());
  empty.tags.push(vec![
    "proof".into(),
    json!(proof(1, "unlocked")).to_string(),
  ]);
  assert!(get_nutzap_p2pk_pubkey(&empty).is_none());
  empty.tags = vec![vec![
    "proof".into(),
    json!(proof(2, &lock(&public[2..]))).to_string(),
  ]];
  assert_eq!(
    find_matching_private_key_for_nutzap(&empty, std::slice::from_ref(&private)),
    Some(&private)
  );
}

#[test]
fn public_wallet_cache_keys_match_symbol_for_names_and_networks_use_wire_spellings() {
  let symbols = [
    (CASHU_MINT_PUBKEY_SYMBOL, "cashu-mint-pubkey"),
    (CASHU_MINT_URL_SYMBOL, "cashu-mint-url"),
    (CASHU_MINT_NUTS_SYMBOL, "cashu-mint-nuts"),
    (CASHU_MINT_NETWORK_SYMBOL, "cashu-mint-network"),
    (RECOMMENDATION_KIND_SYMBOL, "mint-recommendation-kind"),
    (RECOMMENDATION_URL_SYMBOL, "mint-recommendation-url"),
    (
      RECOMMENDATION_ADDRESS_POINTER_SYMBOL,
      "mint-recommendation-address-pointer",
    ),
    (NUTZAP_MINTS_SYMBOL, "nutzap-mints"),
    (NUTZAP_RELAYS_SYMBOL, "nutzap-relays"),
    (NUTZAP_PROOFS_SYMBOL, "nutzap-proofs"),
    (NUTZAP_AMOUNT_SYMBOL, "nutzap-amount"),
    (NUTZAP_MINT_SYMBOL, "nutzap-mint"),
    (WALLET_MINTS_SYMBOL, "wallet-mints"),
    (WALLET_PRIVATE_KEY_SYMBOL, "wallet-private-key"),
    (WALLET_RELAYS_SYMBOL, "wallet-relays"),
    (TOKEN_CONTENT_SYMBOL, "token-content"),
    (HISTORY_CONTENT_SYMBOL, "history-content"),
  ];
  let mut cached = CachedEvent::new(mint_info());
  for (key, expected) in symbols {
    assert_eq!(key, expected);
    crate::helpers::set_cached_value(&mut cached, key, expected);
  }
  for (key, expected) in symbols {
    assert_eq!(
      crate::helpers::get_cached_value::<&str>(&cached, key),
      Some(&expected)
    );
  }
  assert_eq!(
    serde_json::to_value(cached.as_ref()).unwrap(),
    serde_json::to_value(mint_info()).unwrap()
  );
  for wire in ["mainnet", "testnet", "signet", "regtest"] {
    let mut info = mint_info();
    info.tags[3][1] = wire.into();
    assert_eq!(get_cashu_mint_network(&info), Some(wire));
    assert_eq!(
      serde_json::json!(wire.parse::<NetworkType>().unwrap()),
      wire
    );
  }
  let mut info = mint_info();
  info.tags[3][1] = "unknown".into();
  assert_eq!(get_cashu_mint_network(&info), None);
}
