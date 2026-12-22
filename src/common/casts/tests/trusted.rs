use super::*;
use std::time::{Duration, UNIX_EPOCH};

#[tokio::test]
async fn trusted_provider_lists_filter_by_kind_and_metric_and_track_unlocks() {
  let (event, signer) = private_list(
    1,
    10040,
    &[
      &["30383:reaction_cnt", CAROL, "wss://reactions.test"],
      &["30383:comment_cnt", BOB, "wss://comments.test"],
      &["30384:reaction_cnt", ALICE, "wss://address.test"],
    ],
    &[&["30383:reaction_cnt", BOB, "wss://hidden.test"]],
  )
  .await;
  let store = seeded(&[&event]);
  let list = cast_event::<TrustedProviderList>(event.clone(), &store).unwrap();
  assert_eq!(list.public_providers().len(), 3);
  assert!(list.has_hidden());
  assert!(!list.unlocked());
  assert!(list.hidden_providers().is_none());
  let hidden = probe(list.hidden_providers_stream());
  let providers = probe(list.providers_for(30383, "reaction_cnt"));
  assert_eq!(hidden.last(), None);
  assert_eq!(providers.last().len(), 1);
  assert_eq!(providers.last()[0].pubkey(), CAROL);
  assert_eq!(
    providers.last()[0].provider_relays(),
    ["wss://reactions.test"]
  );
  assert_eq!(
    cast_trusted_providers(&event, 30383, "reaction_cnt", &store),
    providers.last()
  );
  let entries = list.unlock(&signer).await.unwrap();
  assert_eq!(list.hidden_providers(), Some(entries.clone()));
  assert_eq!(hidden.last(), Some(entries));
  assert!(list.unlocked());
  let found = providers.last();
  assert_eq!(found.len(), 2);
  assert_eq!(found[0].pubkey(), CAROL);
  assert_eq!(found[1].pubkey(), BOB);
  assert_eq!(found[1].provider_relays(), ["wss://hidden.test"]);
  let cached = store.get_cached_event(&event.id).unwrap();
  assert_eq!(
    cast_trusted_providers(&cached, 30383, "reaction_cnt", &store),
    found
  );
  let (private, signer) = private_list(
    2,
    10040,
    &[],
    &[&["30383:reaction_cnt", BOB, "wss://hidden.test"]],
  )
  .await;
  store.add(private.clone()).unwrap();
  let view = TrustedProviderList::new(private, &store).unwrap();
  let providers = probe(view.providers_for(30383, "reaction_cnt"));
  assert!(providers.last().is_empty());
  view.unlock(&signer).await.unwrap();
  assert_eq!(providers.last(), [found[1].clone()]);
}

#[test]
fn trusted_provider_shortcuts_bind_the_correct_user_metric() {
  let store = seeded(&[]);
  macro_rules! metrics {
    ($($method:ident => $tag:literal),+ $(,)?) => {{
      let declarations = event(1,10040,&[$(&[concat!("30382:",$tag),ALICE,concat!("wss://test/",$tag)]),+]);
      let list = TrustedProviderList::new(declarations,&store).unwrap();
      $(
        let providers = snapshot(list.$method());
        assert_eq!(providers.len(),1);
        assert_eq!(providers[0].provider_relays(),[concat!("wss://test/",$tag)]);
      )+
    }};
  }
  metrics! {
    user_rank => "rank",
    user_followers => "followers",
    user_first_created_at => "first_created_at",
    user_post_count => "post_cnt",
    user_reply_count => "reply_cnt",
    user_reactions_count => "reactions_cnt",
    user_zap_amount_received => "zap_amt_recd",
    user_zap_amount_sent => "zap_amt_sent",
    user_zap_count_received => "zap_cnt_recd",
    user_zap_count_sent => "zap_cnt_sent",
    user_zap_avg_amount_day_received => "zap_avg_amt_day_recd",
    user_zap_avg_amount_day_sent => "zap_avg_amt_day_sent",
    user_reports_received => "reports_cnt_recd",
    user_reports_sent => "reports_cnt_sent",
    user_topics => "t",
    user_activity_hours_start => "active_hours_start",
    user_activity_hours_end => "active_hours_end",
  }
}

#[test]
fn assertion_providers_cache_by_store_and_follow_relay_hints_and_subject_metrics() {
  let store = seeded(&[]);
  let first = AssertionProvider::new(ALICE, &store).unwrap();
  assert_eq!(first, AssertionProvider::new(ALICE, &store).unwrap());
  assert_ne!(first, AssertionProvider::new(ALICE, &seeded(&[])).unwrap());
  let cache = AssertionProvider::cache(&store);
  assert_eq!(cache.get(&first.pointer).unwrap().pubkey(), ALICE);
  let hinted = AssertionProvider::new(
    crate::helpers::ProfilePointer {
      pubkey: ALICE.into(),
      relays: vec!["wss://hint.test".into()],
    },
    &store,
  )
  .unwrap();
  assert_ne!(hinted, first);
  let relays = probe(hinted.relays());
  assert_eq!(relays.last(), ["wss://hint.test/"]);
  let assertions = probe(hinted.get_user_assertion(BOB));
  let ranks = probe(hinted.get_user_rank(BOB));
  assert_eq!(assertions.last(), None);
  assert_eq!(ranks.last(), None);
  store
    .add(event(
      1,
      10002,
      &[
        &["r", "wss://out.test", "write"],
        &["r", "wss://in.test", "read"],
      ],
    ))
    .unwrap();
  assert_eq!(relays.last(), ["wss://hint.test/", "wss://out.test/"]);
  let metrics = event(
    2,
    30382,
    &[
      &["d", BOB],
      &["rank", "1"],
      &["followers", "2"],
      &["first_created_at", "3"],
      &["post_cnt", "4"],
      &["reply_cnt", "5"],
      &["reactions_cnt", "6"],
      &["zap_amt_recd", "7"],
      &["zap_amt_sent", "8"],
      &["zap_cnt_recd", "9"],
      &["zap_cnt_sent", "10"],
      &["zap_avg_amt_day_recd", "11"],
      &["zap_avg_amt_day_sent", "12"],
      &["reports_cnt_recd", "13"],
      &["reports_cnt_sent", "14"],
      &["t", "rust"],
      &["t", "nostr"],
      &["active_hours_start", "15"],
      &["active_hours_end", "16"],
    ],
  );
  let assertion = UserAssertion::new(metrics.clone(), &store).unwrap();
  store.add(metrics).unwrap();
  assert_eq!(assertions.last(), Some(assertion.clone()));
  assert_eq!(assertion.subject_pubkey(), BOB);
  assert_eq!(snapshot(assertion.subject()).unwrap().pubkey(), BOB);
  assert_eq!(assertion.provider().unwrap(), first);
  assert_eq!(assertion.rank(), Some(1));
  assert_eq!(ranks.last(), Some(1));
  assert_eq!(assertion.follower_count(), Some(2));
  assert_eq!(snapshot(hinted.get_user_follower_count(BOB)), Some(2));
  assert_eq!(assertion.first_created_at(), Some(3));
  assert_eq!(
    snapshot(hinted.get_user_first_post_time(BOB)),
    Some(UNIX_EPOCH + Duration::from_secs(3))
  );
  assert_eq!(snapshot(hinted.get_user_post_count(BOB)), Some(4));
  assert_eq!(snapshot(hinted.get_user_reply_count(BOB)), Some(5));
  assert_eq!(snapshot(hinted.get_user_reactions_count(BOB)), Some(6));
  assert_eq!(assertion.post_count(), Some(4));
  assert_eq!(assertion.reply_count(), Some(5));
  assert_eq!(assertion.reactions_count(), Some(6));
  assert_eq!(assertion.zaps_received().count, Some(9));
  assert_eq!(assertion.zaps_sent().amount, Some(8));
  assert_eq!(
    snapshot(hinted.get_user_zaps_received(BOB)),
    Some(AssertionZaps {
      count: Some(9),
      amount: Some(7),
      avg_per_day: Some(11)
    })
  );
  assert_eq!(
    snapshot(hinted.get_user_zaps_sent(BOB)),
    Some(AssertionZaps {
      count: Some(10),
      amount: Some(8),
      avg_per_day: Some(12)
    })
  );
  assert_eq!(snapshot(hinted.get_user_reports_received(BOB)), Some(13));
  assert_eq!(snapshot(hinted.get_user_reports_sent(BOB)), Some(14));
  assert_eq!(assertion.reports_received(), Some(13));
  assert_eq!(assertion.reports_sent(), Some(14));
  assert_eq!(assertion.topics(), ["rust", "nostr"]);
  assert_eq!(assertion.activity_window().start, Some(15));
  assert_eq!(
    snapshot(hinted.get_user_topics(BOB)).unwrap(),
    ["rust", "nostr"]
  );
  assert_eq!(
    snapshot(hinted.get_user_activity_window(BOB)),
    Some(ActivityWindow {
      start: Some(15),
      end: Some(16)
    })
  );
  store
    .add(event(3, 30382, &[&["d", BOB], &["first_created_at", "-1"]]))
    .unwrap();
  assert_eq!(ranks.last(), None);
  assert_eq!(
    assertions.last().unwrap().first_post_time(),
    Some(UNIX_EPOCH - Duration::from_secs(1))
  );
  assert_eq!(
    UserAssertion::new(event(4, 30382, &[&["d", BOB]]), &store)
      .unwrap()
      .first_post_time(),
    None
  );
}
