use parking_lot::Mutex;
use serde_json::json;
use std::sync::Arc;

use super::{casts::*, models::*, tests::*, *};
use crate::{
  casts::{EventCast, cast_event, cast_user},
  helpers::{AddressPointer, CachedEvent, set_encrypted_content_cache},
  rx::{ObservableExt, Rx},
  signers::Signer,
  store::EventStore,
};

fn observe<T: Send + 'static>(source: Rx<T>) -> (Arc<Mutex<Vec<T>>>, impl Drop) {
  let values = Arc::new(Mutex::new(Vec::new()));
  let write = values.clone();
  let subscription = source.subscribe_with_callback(move |value| write.lock().push(value), |_| {});
  (values, subscription)
}
fn first<T: Send + 'static>(source: Rx<T>) -> T {
  let (values, _subscription) = observe(source);
  values.lock().remove(0)
}

#[tokio::test]
async fn public_wallet_namespaces_compose_all_model_and_operation_groups() {
  use crate::wallet::{actions, casts, factories, helpers, models, operations};
  use operations::{history, mint_recommendation, nutzap, nutzap_info, tokens, wallet};

  let signer = signer();
  let owner = signer.get_public_key().await.unwrap();
  let store = EventStore::new();
  let input = token(7, "receipt");
  let mint = input.mint.clone();
  let wallet = wallet::set_mints(
    factories::WalletFactory::create(vec![], None, None),
    vec![mint.clone()],
  )
  .with_signer(signer.clone())
  .sign_cached()
  .await
  .unwrap();
  store.add_cached(wallet.clone()).unwrap();
  let cast = casts::Wallet::new(wallet.into_event(), &store).unwrap();
  let user = cast_user(owner.as_str(), &store).unwrap();
  let current = actions::get_unlocked_wallet(&user, None).await.unwrap();
  assert_eq!(current.mints(), Some(vec![mint.clone()]));

  let token = tokens::set_token(
    factories::WalletTokenFactory::typed(crate::factory::blank_event_template(
      helpers::WALLET_TOKEN_KIND,
    )),
    input.clone(),
    vec![],
  )
  .with_signer(signer.clone())
  .sign_cached()
  .await
  .unwrap();
  let id = token.id.clone();
  store.add_cached(token).unwrap();
  let receipt = helpers::HistoryContent {
    direction: helpers::HistoryDirection::In,
    amount: 7,
    created: vec![id],
    mint: Some(mint.clone()),
    fee: None,
  };
  let target = event(1);
  let mut history = history::set_history_redeemed(
    factories::WalletHistoryFactory::create(receipt.clone()),
    vec![target.id.as_str().into()],
  )
  .with_signer(signer.clone())
  .sign_cached()
  .await
  .unwrap();
  assert_eq!(helpers::get_history_content(&mut history), Some(&receipt));
  store.add_cached(history).unwrap();

  let recommendation = mint_recommendation::set_comment(
    factories::MintRecommendationFactory::create(&mint, &owner, None),
    "reliable",
  )
  .with_signer(signer.clone())
  .sign()
  .await
  .unwrap();
  assert_eq!(recommendation.content, "reliable");
  let info = nutzap_info::set_nutzap_info_pubkey(factories::NutzapInfoFactory::create(), &key())
    .with_signer(signer.clone())
    .sign()
    .await
    .unwrap();
  assert!(helpers::get_nutzap_info_pubkey(&info).is_some());
  let zap = nutzap::set_comment(
    factories::NutzapFactory::for_profile(owner.clone(), input, None),
    "thanks",
  )
  .with_signer(signer)
  .sign()
  .await
  .unwrap();
  assert_eq!(zap.content, "thanks");
  let balance = first(models::wallet_balance_model(&store, &owner));
  assert_eq!(balance[&mint], 7);
  assert_eq!(balance, first(cast.balance()));
  assert_eq!(
    first(models::wallet_tokens_model(&store, &owner, None)).len(),
    1
  );
  assert_eq!(
    first(models::wallet_history_model(&store, &owner, None)).len(),
    1
  );
  assert!(first(models::wallet_deleted_tokens_model(&store, &owner)).is_empty());
  assert!(first(models::wallet_deleted_token_ids_model(&store, &owner)).is_empty());
  assert_eq!(
    first(models::wallet_redeemed_model(&store, &owner)),
    std::slice::from_ref(&target.id)
  );
  assert_eq!(
    first(models::received_nutzaps_model(&store, &owner)),
    std::slice::from_ref(&target.id)
  );
  assert!(first(models::event_nut_zapz_model(&store, &target)).is_empty());
  assert!(first(models::profile_nut_zapz_model(&store, &owner)).is_empty());
}

#[tokio::test]
async fn newest_first_bursts_never_resurrect_spent_proofs_or_count_a_replacement_twice() {
  let store = EventStore::new();
  let a = signed_token(50, "a", 1000, vec![]).await;
  let b = signed_token(50, "b", 1100, vec![]).await;
  let deposit = signed_token(70, "deposit", 1200, vec![]).await;
  let mut current = signed_token(100, "change", 1300, vec![a.id.clone(), b.id.clone()]).await;
  let pubkey = a.pubkey.clone();
  let signer = signer();
  let (balances, _sub) = observe(wallet_balance_model(&store, &pubkey));
  let (stale, _sub2) = observe(wallet_deleted_tokens_model(&store, &pubkey));
  assert!(stale.lock()[0].is_empty());
  lock_token_content(&mut current);
  for token in [&current, &deposit, &b, &a] {
    store.add_cached(token.clone()).unwrap();
  }
  let totals = || {
    balances
      .lock()
      .iter()
      .map(|m| m.get("https://mint.example").copied().unwrap_or_default())
      .collect::<Vec<_>>()
  };
  assert_eq!(totals(), [0, 0, 70, 70, 70]);
  let ids = first(wallet_deleted_token_ids_model(&store, &pubkey));
  assert_eq!(
    ids.into_iter().collect::<Vec<_>>(),
    [a.id.clone(), b.id.clone()]
  );
  assert_eq!(stale.lock().last().unwrap().len(), 2);
  assert_eq!(
    first(wallet_tokens_model(&store, &pubkey, Some(false)))[0].id,
    current.id
  );
  let mut cached = store.get_cached_event(&current.id).unwrap();
  unlock_token_content(&mut cached, &*signer).await.unwrap();
  assert_eq!(totals(), [0, 0, 70, 70, 70, 170]);
  let replacement = signed_token(
    170,
    "combined",
    1400,
    vec![current.id.clone(), deposit.id.clone()],
  )
  .await;
  store.add_cached(replacement.clone()).unwrap();
  assert_eq!(totals(), [0, 0, 70, 70, 70, 170, 170]);
  assert_eq!(known_tokens(&store, &pubkey).len(), 5);
  let active = first(wallet_tokens_model(&store, &pubkey, None));
  assert_eq!(active.len(), 1);
  assert_eq!(active[0].id, replacement.id);
  assert_eq!(stale.lock().last().unwrap().len(), 4);
}

#[tokio::test]
async fn balance_uses_global_proof_ids_and_keeps_each_snapshot_independent() {
  let store = EventStore::new();
  let shared = proof(8, "shared");
  let mut point = shared.clone();
  point.c = "point".into();
  let mut keyset = shared.clone();
  keyset.id = "other".into();
  let newest = Token::new(
    "__proto__",
    vec![
      shared.clone(),
      shared.clone(),
      proof(0, "shared"),
      proof(4, "shared"),
      keyset,
      point,
      proof(8, "other"),
    ],
  );
  let older = Token::new("constructor", vec![shared.clone(), proof(3, "other")]);
  let first_only = Token::new("toString", vec![shared]);
  let signer = signer();
  let pubkey = signer.get_public_key().await.unwrap();
  let (values, _sub) = observe(wallet_balance_model(&store, &pubkey));
  for (i, t) in [first_only, older, newest].into_iter().enumerate() {
    store
      .add_cached(
        WalletTokenFactory::create(t, vec![])
          .created(i as u64 + 1)
          .with_signer(signer.clone())
          .sign_cached()
          .await
          .unwrap(),
      )
      .unwrap();
  }
  let old = values.lock()[1].clone();
  assert_eq!(old["toString"], 8);
  assert_eq!(
    values.lock()[3],
    WalletBalance::from([
      ("__proto__".into(), 36),
      ("constructor".into(), 3),
      ("toString".into(), 0)
    ])
  );
  let malformed = signed_token(1, "bad", 7, vec![]).await;
  let mut malformed = CachedEvent::new(malformed.into_event());
  set_encrypted_content_cache(&mut malformed, "null".into());
  store.add_cached(malformed).unwrap();
  assert_eq!(
    values.lock()[3],
    first(wallet_balance_model(&store, &pubkey))
  );
  assert_eq!(values.lock()[1], old);
  let mut hidden = signed_token(1, "new", 9, vec![]).await;
  let other = known_tokens(&store, &pubkey).pop().unwrap();
  let content = TokenContent::from_token(token(1, "new"), vec![other.id.clone()]);
  set_encrypted_content_cache(&mut hidden, json!(content).to_string());
  store.add_cached(hidden).unwrap();
  assert!(first(wallet_deleted_token_ids_model(&store, &pubkey)).contains(&other.id));
}

#[tokio::test]
async fn attached_wallet_casts_observe_decrypt_lock_and_history_changes() {
  let store = EventStore::new();
  let signer = signer();
  let mint = "https://mint.example";
  let event = WalletFactory::create(
    vec![mint.into()],
    Some(key()),
    Some(vec!["wss://relay.test/".into()]),
  )
  .sign_with(signer.clone())
  .await
  .unwrap();
  let user = cast_user(&event, &store).unwrap();
  assert!(first(user.wallet()).is_none());
  store.add(event.clone()).unwrap();
  let wallet = first(user.wallet()).unwrap();
  let (unlocked, _subscription) = observe(wallet.unlocked_stream());
  assert!(!wallet.unlocked());
  assert!(wallet.private_key().is_none());
  wallet.unlock(&*signer).await.unwrap();
  assert_eq!(wallet.mints().unwrap(), [mint]);
  assert_eq!(wallet.relays().unwrap(), ["wss://relay.test/"]);
  assert_eq!(wallet.private_key(), Some(key()));
  assert_eq!(first(wallet.mints_stream()), wallet.mints());
  assert_eq!(first(wallet.relays_stream()), wallet.relays());
  assert_eq!(first(wallet.private_key_stream()), wallet.private_key());
  wallet.lock();
  assert_eq!(*unlocked.lock(), [false, true, false]);
  let backup = WalletBackupFactory::create(event.clone())
    .sign_with(signer.clone())
    .await
    .unwrap();
  store.add(backup.clone()).unwrap();
  assert_eq!(first(wallet.backups()), [backup]);
  let token = signed_token(9, "token", 1, vec!["gone".into()]).await;
  store.add(token.clone().into_event()).unwrap();
  let cast = first(wallet.tokens()).pop().unwrap();
  assert!(!cast.unlocked());
  assert_eq!(cast.deleted(), ["gone"]);
  assert_eq!(first(cast.deleted_stream()), ["gone"]);
  let (amounts, _sub) = observe(cast.amount_stream());
  assert!(amounts.lock().is_empty());
  let meta = cast.unlock(&*signer).await.unwrap();
  assert_eq!(first(cast.meta_stream()), meta);
  assert_eq!(first(cast.proofs_stream()), meta.proofs);
  assert_eq!(first(cast.mint_stream()), mint);
  assert_eq!(cast.proofs().unwrap(), meta.proofs);
  assert_eq!(cast.deleted(), ["gone"]);
  assert_eq!(cast.amount(), Some(9));
  assert_eq!(cast.mint().as_deref(), Some(mint));
  assert_eq!(*amounts.lock(), [9]);
  assert_eq!(first(wallet.balance())[mint], 9);
  cast.lock();
  assert!(first(wallet.balance()).is_empty());
  let history = HistoryContent {
    amount: 9,
    created: vec![token.id.clone()],
    direction: HistoryDirection::In,
    fee: None,
    mint: Some(mint.into()),
  };
  let history_event = WalletHistoryFactory::create(history.clone())
    .redeemed(["zap"])
    .sign_with(signer.clone())
    .await
    .unwrap();
  let (redeemed, _sub) = observe(wallet_redeemed_model(&store, &event.pubkey));
  store.add(history_event).unwrap();
  assert_eq!(redeemed.lock()[0], ["zap"]);
  let cast = first(wallet.history()).pop().unwrap();
  assert!(!cast.unlocked());
  assert_eq!(cast.redeemed(), ["zap"]);
  assert!(first(wallet.received()).is_empty());
  let (amounts, _sub) = observe(cast.amount_stream());
  assert_eq!(cast.unlock(&*signer).await.unwrap(), history);
  assert_eq!(cast.amount(), Some(9));
  assert_eq!(cast.direction(), Some(HistoryDirection::In));
  assert_eq!(first(cast.meta_stream()), Some(history));
  assert_eq!(first(wallet.received()), ["zap"]);
  cast.lock();
  assert_eq!(*amounts.lock(), [None, Some(9), None]);
}

#[tokio::test]
async fn detached_casts_keep_local_metadata_and_reject_incompatible_events() {
  let store = EventStore::new();
  let signer = signer();
  let event = signed_token(2, "aa", 7, vec![]).await.into_event();
  let stale = cached_event(&store, event.clone());
  assert_eq!(stale.id, event.id);
  assert!(balances(vec![stale]).is_empty());
  let detached = cast_event::<WalletToken>(event.clone(), &store).unwrap();
  let (amounts, _sub) = observe(detached.amount_stream());
  assert_eq!(detached.unlock(&*signer).await.unwrap().proofs[0].amount, 2);
  assert_eq!(detached.amount(), Some(2));
  assert_eq!(*amounts.lock(), [2]);
  assert!(!store.has_event(&event.id));
  assert!(WalletCast::<9999>::new(event.clone(), &store).is_err());
  assert!(Wallet::new(event, &store).is_err());
}

#[tokio::test]
async fn nutzap_casts_and_models_distinguish_notes_addresses_and_profiles() {
  let store = EventStore::new();
  let signer = signer();
  let info = NutzapInfoFactory::create()
    .set_pubkey(&key())
    .add_relay("wss://relay.test")
    .add_mint(NutzapMint {
      mint: "mint".into(),
      units: vec![],
    })
    .sign_with(signer.clone())
    .await
    .unwrap();
  let user = cast_user(&info, &store).unwrap();
  store.add(info.clone()).unwrap();
  let cast = first(user.nutzap()).unwrap();
  assert_eq!(cast.mints()[0].mint, "mint");
  assert_eq!(cast.relays(), ["wss://relay.test/"]);
  assert_eq!(
    cast.p2pk(),
    Some(create_nutzap_info_pubkey_tag(&key())[1].clone())
  );
  let direct = NutzapFactory::for_profile(info.pubkey.clone(), token(2, "direct"), None)
    .sign_with(signer.clone())
    .await
    .unwrap();
  store.add(direct.clone()).unwrap();
  let profile = cast_event::<Nutzap>(direct.clone(), &store).unwrap();
  assert_eq!(profile.amount(), Some(2));
  assert!(first(profile.zapped()).is_none());
  assert_eq!(profile.sender().unwrap().pubkey(), info.pubkey);
  assert_eq!(profile.recipient().unwrap().pubkey(), info.pubkey);
  let mut removed = profile.clone();
  crate::casts::Cast::base_mut(&mut removed)
    .event
    .tags
    .clear();
  assert!(removed.recipient().is_err());
  let event = NutzapFactory::for_event(&info, token(3, "event"), Some("nice".into()))
    .sign_with(signer.clone())
    .await
    .unwrap();
  store.add(event.clone()).unwrap();
  let zaps = first(EventCast::new(info.clone(), &store).nutzaps());
  assert_eq!(zaps.len(), 1);
  assert_eq!(zaps[0].proofs(), [proof(3, "event")]);
  assert_eq!(zaps[0].mint(), Some("https://mint.example"));
  assert_eq!(zaps[0].comment(), Some("nice"));
  assert_eq!(first(zaps[0].zapped()), Some(info.clone()));
  let addressed = NutzapFactory::for_profile(info.pubkey.clone(), token(4, "address"), None)
    .event(NutzapPointer::Address(AddressPointer {
      kind: NUTZAP_INFO_KIND,
      pubkey: info.pubkey.clone(),
      ..Default::default()
    }))
    .sign_with(signer)
    .await
    .unwrap();
  store.add(addressed.clone()).unwrap();
  let addressed = Nutzap::new(addressed, &store).unwrap();
  assert_eq!(first(addressed.zapped()), Some(info.clone()));
  assert_eq!(
    first(profile_nut_zapz_model(&store, &info.pubkey)),
    [direct]
  );
  assert_eq!(first(event_nut_zapz_model(&store, &info)).len(), 2);
}

#[tokio::test]
async fn mint_casts_query_recommendations_by_both_url_and_key() {
  let store = EventStore::new();
  let signer = signer();
  let mut mint = event(CASHU_MINT_INFO_KIND);
  mint.tags = vec![
    vec!["d".into(), "ab".into()],
    vec!["u".into(), "https://mint.example".into()],
    vec!["n".into(), "signet".into()],
    vec!["nuts".into(), "4,5".into()],
  ];
  mint.content = r#"{"name":"mint"}"#.into();
  let mint = MintInfo::new(mint, &store).unwrap();
  assert_eq!(mint.nuts(), [4, 5]);
  assert_eq!(mint.network(), Some("signet"));
  assert_eq!(mint.metadata().unwrap()["name"], "mint");
  let pointer = AddressPointer {
    kind: mint.event.kind,
    pubkey: mint.event.pubkey.clone(),
    identifier: "ab".into(),
    ..Default::default()
  };
  for (url, key) in [("https://other.mint", "ab"), ("https://mint.example", "cd")] {
    let rec = MintRecommendationFactory::create(url, key, Some(pointer.clone()))
      .comment("approved")
      .sign_with(signer.clone())
      .await
      .unwrap();
    store.add(rec).unwrap();
  }
  let items = first(mint.recommendations());
  assert_eq!(items.len(), 2);
  let mut url_only = event(CASHU_MINT_INFO_KIND);
  url_only.id = "ce".repeat(32);
  url_only
    .tags
    .push(vec!["u".into(), "https://mint.example".into()]);
  let url_only = MintInfo::new(url_only, &store).unwrap();
  assert_eq!(first(url_only.recommendations()).len(), 1);
  for item in &items {
    assert_eq!(item.kind(), Some(CASHU_MINT_INFO_KIND));
    assert_eq!(item.comment(), "approved");
    assert_eq!(item.address_pointer(), Some(pointer.clone()));
    assert!(item.url() == mint.url() || item.mint_pubkey() == mint.mint_pubkey());
  }
  assert_eq!(
    first(
      cast_user(&items[0].event, &store)
        .unwrap()
        .mint_recommendation()
    )
    .len(),
    2
  );
}
