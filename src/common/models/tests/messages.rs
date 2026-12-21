use super::*;
use crate::{
  factory::EventTemplate,
  helpers::{CachedEvent, get_event_hash, set_encrypted_content_cache},
  signers::{PrivateKeySigner, Signer},
};

#[test]
fn legacy_message_groups_choose_the_latest_peer_and_only_threads_with_replies() {
  let first = event(1, 4, &[&["p", BOB]]);
  let second = by(event(2, 4, &[&["p", ALICE]]), BOB);
  let reply = event(3, 4, &[&["p", BOB], &["e", &second.id], &["e", &first.id]]);
  let nested = by(event(4, 4, &[&["p", ALICE], &["e", &reply.id]]), BOB);
  let other = by(event(5, 4, &[&["p", ALICE]]), CAROL);
  let unrelated = by(event(6, 4, &[&["p", BOB]]), CAROL);
  let store = seeded(&[&first, &second, &reply, &nested, &other, &unrelated]);
  let groups = snapshot(legacy_messages_groups(&store, ALICE));
  assert_eq!(groups.len(), 2);
  assert_eq!(groups[0].last_message, other);
  assert_eq!(groups[0].id, format!("{ALICE}:{CAROL}"));
  assert_eq!(groups[0].participants, [CAROL, ALICE]);
  assert_eq!(groups[1].last_message, nested);
  assert_eq!(
    snapshot(legacy_messages_group(&store, ALICE, BOB)),
    [nested, reply.clone(), second.clone(), first.clone()]
  );
  assert_eq!(
    snapshot(legacy_message_threads(&store, ALICE, BOB)),
    [second.clone(), first.clone()]
  );
  assert_eq!(
    snapshot(legacy_message_replies(&store, ALICE, &first).unwrap()),
    std::slice::from_ref(&reply)
  );
  assert_eq!(
    snapshot(legacy_message_replies(&store, ALICE, &second).unwrap()),
    [reply]
  );
  assert!(legacy_message_replies(&store, ALICE, &event(7, 4, &[])).is_err());
}

async fn rumor(sender: &PrivateKeySigner, mut message: Event) -> Event {
  message.pubkey = sender.get_public_key().await.unwrap();
  message.id = get_event_hash(&message);
  message
}

async fn cached_gift(sender: &PrivateKeySigner, n: u64, message: &Event) -> CachedEvent {
  let mut seal = CachedEvent::from(
    sender
      .sign_event(EventTemplate {
        created_at: n,
        kind: 13,
        tags: vec![],
        content: "encrypted".into(),
      })
      .await
      .unwrap(),
  );
  let mut gift = CachedEvent::from(event(n, 1059, &[&["p", ALICE]]));
  set_encrypted_content_cache(&mut gift, serde_json::to_string(&*seal).unwrap());
  let mut message = CachedEvent::from(message.clone());
  h::link_gift_wrap(&mut gift, &mut seal, &mut message);
  gift
}

#[tokio::test(start_paused = true)]
async fn gift_models_follow_unlock_and_relock_without_persisting_plaintext_in_events() {
  let recipient = PrivateKeySigner::from_bytes(&[11; 32]).unwrap();
  let sender = PrivateKeySigner::from_bytes(&[12; 32]).unwrap();
  let wrapper = PrivateKeySigner::from_bytes(&[13; 32]).unwrap();
  let key = recipient.get_public_key().await.unwrap();
  let message = rumor(&sender, text(event(1, 14, &[&["p", &key]]), "Private")).await;
  let mut unsigned = serde_json::to_value(&message).unwrap();
  unsigned.as_object_mut().unwrap().remove("sig");
  let seal = sender
    .sign_event(EventTemplate {
      created_at: 2,
      kind: 13,
      tags: vec![],
      content: sender
        .nip44_encrypt(&key, &unsigned.to_string())
        .await
        .unwrap(),
    })
    .await
    .unwrap();
  let gift = wrapper
    .sign_event(EventTemplate {
      created_at: 3,
      kind: 1059,
      tags: tags(&[&["p", &key]]),
      content: wrapper
        .nip44_encrypt(&key, &serde_json::to_string(&seal).unwrap())
        .await
        .unwrap(),
    })
    .await
    .unwrap();
  let store = EventStore::new();
  let locked = probe(gift_wraps_model(&store, &key, Some(false)));
  let unlocked = probe(gift_wraps_model(&store, &key, Some(true)));
  let wraps = probe(gift_wraps_model(&store, &key, None));
  let rumor = probe(gift_wrap_rumor_model(&store, &gift.id));
  assert_eq!(rumor.last(), None);
  store.add(gift.clone()).unwrap();
  tokio::time::advance(Duration::from_millis(16)).await;
  tokio::task::yield_now().await;
  assert_eq!(locked.last(), std::slice::from_ref(&gift));
  assert_eq!(wraps.last(), std::slice::from_ref(&gift));
  assert!(unlocked.last().is_empty());
  let mut cached = store.get_cached_event(&gift.id).unwrap();
  h::unlock_gift_wrap(&mut cached, &recipient).await.unwrap();
  assert_eq!(rumor.last(), Some(message.clone()));
  assert_eq!(
    snapshot(gift_wrap_rumor_model(&store, &gift)),
    Some(message.clone())
  );
  assert_eq!(
    snapshot(gift_wrap_rumor_model(&store, gift.id.as_str())),
    Some(message.clone())
  );
  assert_eq!(
    snapshot(gift_wrap_rumor_model(&seeded(&[]), &cached)),
    Some(message)
  );
  assert_eq!(unlocked.last(), std::slice::from_ref(&gift));
  assert!(locked.last().is_empty());
  assert_eq!(store.get_event(&gift.id), Some(gift.clone()));
  h::lock_gift_wrap(&mut cached);
  assert_eq!(rumor.last(), None);
  assert!(unlocked.last().is_empty());
  assert_eq!(locked.last(), [gift]);
}

#[tokio::test]
async fn wrapped_messages_deduplicate_rumors_sort_by_inner_time_and_filter_participants() {
  let sender = PrivateKeySigner::from_bytes(&[14; 32]).unwrap();
  let peer = sender.get_public_key().await.unwrap();
  let first = rumor(&sender, event(1, 14, &[&["p", ALICE]])).await;
  let reply = rumor(&sender, event(2, 14, &[&["p", ALICE], &["e", &first.id]])).await;
  let group = rumor(&sender, event(3, 14, &[&["p", ALICE], &["p", BOB]])).await;
  let other = rumor(&sender, event(4, 14, &[&["p", CAROL]])).await;
  let unrelated = rumor(&sender, event(5, 1, &[&["p", ALICE]])).await;
  let store = seeded(&[]);
  for (n, message) in [
    (13, &group),
    (20, &first),
    (21, &reply),
    (30, &first),
    (40, &other),
    (50, &unrelated),
  ] {
    store
      .add_cached(cached_gift(&sender, n, message).await)
      .unwrap();
  }
  let messages = snapshot(wrapped_messages_model(&store, ALICE));
  assert_eq!(messages, [group.clone(), reply.clone(), first.clone()]);
  let groups = snapshot(wrapped_messages_groups(&store, ALICE));
  assert_eq!(groups.len(), 2);
  assert_eq!(groups[0].last_message, group);
  assert_eq!(groups[1].last_message, reply);
  let pair = std::slice::from_ref(&peer);
  let conversation = snapshot(wrapped_messages_group(&store, ALICE, pair));
  assert_eq!(conversation, [reply.clone(), first.clone()]);
  assert_eq!(
    snapshot(wrapped_messages_group(&store, ALICE, groups[1].id.as_str())),
    conversation
  );
  assert_eq!(
    snapshot(wrapped_message_threads(&store, ALICE, peer.as_str())),
    std::slice::from_ref(&first)
  );
  assert_eq!(
    snapshot(wrapped_message_replies(&store, ALICE, &first).unwrap()),
    [reply]
  );
  assert!(wrapped_message_replies(&store, ALICE, &unrelated).is_err());
}
