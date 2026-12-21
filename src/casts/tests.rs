use super::*;
use crate::{
  helpers::{AddressPointer, EventPointer},
  rx::{self, first_value_from},
};
use std::sync::atomic::{AtomicUsize, Ordering};

fn note(kind: u64) -> Event {
  Event {
    id: format!("{kind:064x}"),
    pubkey: "1".repeat(64),
    kind,
    created_at: kind + 1,
    tags: vec![],
    content: "private content".into(),
    sig: String::new(),
  }
}

#[derive(Clone, Debug)]
struct Note(EventCast);

impl Cast for Note {
  fn new(event: Event, store: &EventStore) -> Result<Self, CastError> {
    if event.kind != 1 {
      return Err(CastError::InvalidKind(event.kind));
    }
    Ok(Self(EventCast::new(event, store)))
  }

  fn base_mut(&mut self) -> &mut EventCast {
    &mut self.0
  }
}
impl RumorCast for Note {}

#[test]
fn cast_exposes_wire_identity_author_seen_and_coordinates_without_rewriting_events() {
  let store = EventStore::unverified();
  let rumor = note(1);
  store.add_from(rumor.clone(), "wss://relay.example/");
  let cast = cast_event::<EventCast>(rumor.clone(), &store).unwrap();
  assert_eq!(cast.id(), rumor.id);
  assert_eq!(cast.kind(), 1);
  assert_eq!(cast.uid(), rumor.id);
  assert_eq!(cast.author().unwrap().pubkey(), rumor.pubkey);
  assert_eq!(cast.created_at(), Some(UNIX_EPOCH + Duration::from_secs(2)));
  assert_eq!(cast.seen(), ["wss://relay.example/"]);
  assert_eq!(cast.coordinate(), None);
  assert_eq!(cast.store.get_event(cast.id()), Some(rumor.clone()));
  assert_eq!(
    cast.pointer(),
    EventReference::Event(EventPointer::from(&rumor))
  );
  assert_eq!(cast.event, rumor);
  assert!(!format!("{cast:?}").contains(&rumor.content));
  for symbol in [CAST_REF_SYMBOL, CASTS_SYMBOL, CAST_FAILURES_SYMBOL] {
    assert!(
      !serde_json::to_value(&cast.event)
        .unwrap()
        .as_object()
        .unwrap()
        .contains_key(symbol)
    );
  }
  let mut article = note(30023);
  article.tags.push(vec!["d".into(), "slug".into()]);
  let article = EventCast::new(article, &store);
  assert_eq!(article.uid(), format!("30023:{}:slug", rumor.pubkey));
  assert_eq!(article.replaceable_address(), Some(article.uid()));
  assert_eq!(
    article.pointer(),
    EventReference::Address(AddressPointer {
      kind: 30023,
      pubkey: rumor.pubkey,
      identifier: "slug".into(),
      relays: vec![]
    })
  );
}

#[test]
fn cast_cache_keeps_only_live_prototypes_and_isolates_failures_by_input_and_type() {
  #[derive(Clone, Debug)]
  struct Reject(EventCast);
  static ATTEMPTS: AtomicUsize = AtomicUsize::new(0);
  impl Cast for Reject {
    fn new(event: Event, store: &EventStore) -> Result<Self, CastError> {
      ATTEMPTS.fetch_add(1, Ordering::Relaxed);
      if event.content.is_empty() {
        Ok(Self(EventCast::new(event, store)))
      } else {
        Err(CastError::InvalidEvent("not blank".into()))
      }
    }
    fn base_mut(&mut self) -> &mut EventCast {
      &mut self.0
    }
  }
  let store = EventStore::unverified();
  let mut event = note(1);
  for _ in 0..2 {
    assert_eq!(
      perform_cast::<Reject>(event.clone(), &store).unwrap_err(),
      CastError::InvalidEvent("not blank".into())
    );
  }
  assert_eq!(ATTEMPTS.load(Ordering::Relaxed), 1);
  let a = cast_event::<EventCast>(event.clone(), &store).unwrap();
  let b = cast_event::<EventCast>(event.clone(), &store).unwrap();
  assert_eq!(a, b);
  let weak = Arc::downgrade(&a.refs);
  assert!(Arc::ptr_eq(&a.refs, &b.refs));
  let other = cast_event::<Note>(event.clone(), &store).unwrap();
  assert!(!Arc::ptr_eq(&a.refs, &other.0.refs));
  drop((a, b));
  assert!(weak.upgrade().is_none());
  let c = cast_event::<EventCast>(event.clone(), &store).unwrap();
  assert_eq!(c.event, event);
  event.content.clear();
  let blank = cast_event::<Reject>(event.clone(), &store).unwrap();
  let same = cast_event::<Reject>(event, &store).unwrap();
  assert!(Arc::ptr_eq(&blank.0.refs, &same.0.refs));
  assert_eq!(ATTEMPTS.load(Ordering::Relaxed), 2);
}

#[test]
fn pubkey_cast_uses_weak_store_and_hint_scoped_identity() {
  let store = EventStore::unverified();
  assert_eq!(
    cast_user("invalid", &store).unwrap_err(),
    CastError::InvalidPubkey
  );
  let e = note(1);
  let user = cast_user(&e, &store).unwrap();
  assert!(format!("{user:?}").contains(&e.pubkey));
  let other = cast_user(e.pubkey.as_str(), &store).unwrap();
  assert_eq!(user, other);
  assert_ne!(user, cast_user(&e, &EventStore::unverified()).unwrap());
  let mut pointer = ProfilePointer::from(&e);
  pointer.relays.push("wss://relay.example/".into());
  let hinted = cast_user(pointer.clone(), &store).unwrap();
  assert_ne!(user, hinted);
  assert_eq!(hinted.pointer(), pointer);
  assert_eq!(hinted.npub(), npub_encode(&e.pubkey).unwrap());
  assert_eq!(hinted.nprofile(), nprofile_encode(&pointer).unwrap());
  let weak = Arc::downgrade(&user.0);
  drop((user, other));
  assert!(weak.upgrade().is_none());
  assert_eq!(cast_pubkey(&e, &store).unwrap().pubkey(), e.pubkey);
  for index in 0..16 {
    let key = format!("{index:064x}");
    let current = cast_user(key.as_str(), &store).unwrap();
    assert_eq!(current, cast_user(key.as_str(), &store).unwrap());
  }
  let cache = User::cache(&store);
  assert!(cache.entries.lock().len() < 16);
  assert!(cache.get(&ProfilePointer::from(&e)).is_none());
  cache.prune();
  assert_eq!(cache.entries.lock().len(), 1);
  assert!(Arc::ptr_eq(&cache.get(&pointer).unwrap(), &hinted.0));
  assert!(Arc::ptr_eq(&cache, &PubkeyCast::cache(&store)));
  pointer.relays = vec!["x".repeat(250); 13];
  pointer.relays.push("y".repeat(300));
  let large = cast_user(pointer, &store).unwrap();
  assert_eq!(
    large.nprofile(),
    nprofile_encode(&ProfilePointer::from(&e)).unwrap()
  );
  let valid = ProfilePointer {
    pubkey: e.pubkey.clone(),
    relays: vec!["x".repeat(250); 5],
  };
  assert_eq!(
    cast_user(&valid, &store).unwrap().nprofile(),
    nprofile_encode(&valid).unwrap()
  );
  let mut relays = note(10002);
  relays.tags = (0..4)
    .map(|i| vec!["r".to_owned(), format!("wss://r{i}.example.com/")])
    .collect();
  store.add(relays);
  assert_eq!(
    hinted.pointer().relays,
    [
      "wss://r0.example.com/",
      "wss://r1.example.com/",
      "wss://r2.example.com/"
    ]
  );
  assert_eq!(
    hinted.nprofile(),
    nprofile_encode(&hinted.pointer()).unwrap()
  );
}

#[test]
fn rumor_store_casts_share_a_prototype_without_requiring_a_signature() {
  let store = crate::store::RumorStore::new();
  let mut rumor = note(1);
  rumor.id = get_event_hash(&rumor);
  store.add(rumor.clone()).unwrap();
  let unsigned = crate::helpers::Rumor {
    id: rumor.id.clone(),
    pubkey: rumor.pubkey.clone(),
    template: crate::factory::EventTemplate {
      created_at: rumor.created_at,
      content: rumor.content.clone(),
      tags: rumor.tags.clone(),
      kind: rumor.kind,
    },
  };
  let first = cast_event::<Note>(unsigned, &store).unwrap();
  let second = cast_event::<Note>(rumor.clone(), &store).unwrap();
  assert_eq!(first.0.id(), rumor.id);
  assert_eq!(first.0.kind(), rumor.kind);
  assert_eq!(first.0.event.content, rumor.content);
  assert_eq!(first.0.author().unwrap().pubkey(), rumor.pubkey);
  assert!(Arc::ptr_eq(&first.0.refs, &second.0.refs));
}

#[test]
fn custom_pubkey_casts_have_separate_caches_and_can_reenter_the_base_cast() {
  struct Contact(Arc<PubkeyCast>);
  impl PubkeyCastConstructor for Contact {
    fn from_base(base: PubkeyCast) -> Result<Self, CastError> {
      if base.pointer.relays.is_empty() {
        return Err(CastError::InvalidEvent("missing relay hint".into()));
      }
      cast_pubkey(base.pointer, &base.store).map(Self)
    }
  }
  let store = EventStore::unverified();
  let mut pointer = ProfilePointer::from(&note(1));
  assert_eq!(
    cast_pubkey_as::<Contact>(&ProfilePointer::from("invalid"), &store).err(),
    Some(CastError::InvalidPubkey)
  );
  assert_eq!(
    cast_pubkey_as::<Contact>(&pointer, &store).err(),
    Some(CastError::InvalidEvent("missing relay hint".into()))
  );
  pointer.relays.push("wss://relay.example.com/".into());
  let first = cast_pubkey_as::<Contact>(&pointer, &store).unwrap();
  let second = cast_pubkey_as::<Contact>(&pointer, &store).unwrap();
  assert!(Arc::ptr_eq(&first, &second));
  let mut other = pointer.clone();
  other.relays.push("wss://another.example.com/".into());
  let distinct = cast_pubkey_as::<Contact>(&other, &store).unwrap();
  assert!(!Arc::ptr_eq(&first, &distinct));
  assert!(Arc::ptr_eq(
    &first.0,
    &cast_pubkey(pointer, &store).unwrap()
  ));
}

#[tokio::test]
async fn user_timelines_reuse_one_ref_per_input_within_each_store() {
  let a = EventStore::unverified();
  let b = EventStore::unverified();
  let first = note(1);
  let mut second = first.clone();
  second.id = "3".repeat(64);
  second.content = "another store".into();
  a.add(first.clone());
  b.add(second.clone());
  let left = cast_user(&first, &a).unwrap();
  let right = cast_user(&first, &b).unwrap();
  assert_eq!(left.store.get_event(&first.id), Some(first.clone()));
  assert_eq!(left.0.pointer, ProfilePointer::from(&first));
  for _ in 0..2 {
    assert_eq!(
      first_value_from(left.timeline_kinds(&[1])).await.unwrap(),
      std::slice::from_ref(&first)
    );
    assert_eq!(
      first_value_from(right.timeline_kinds(&[1])).await.unwrap(),
      std::slice::from_ref(&second)
    );
  }
  assert_eq!(left.0.refs.0.lock().len(), 1);
  assert_eq!(right.0.refs.0.lock().len(), 1);
  a.dispose();
  b.dispose();
}

#[tokio::test]
async fn cast_references_are_typed_and_built_once_per_key() {
  let store = EventStore::unverified();
  let cast = cast_event::<EventCast>(note(1), &store).unwrap();
  let calls = AtomicUsize::new(0);
  for _ in 0..2 {
    let source = cast.reference("value", |_| {
      calls.fetch_add(1, Ordering::Relaxed);
      rx::of(7u32)
    });
    assert_eq!(first_value_from(source).await.unwrap(), 7);
  }
  assert_eq!(calls.load(Ordering::Relaxed), 1);
  assert_eq!(
    first_value_from(cast.reference("value", |_| rx::of("seven")))
      .await
      .unwrap(),
    "seven"
  );
}

#[tokio::test]
async fn user_timelines_apply_authors_to_every_filter_and_filter_failed_casts() {
  let store = EventStore::unverified();
  let own = note(1);
  let user = cast_user(&own, &store).unwrap();
  let mut other = note(1);
  other.id = "f".repeat(64);
  other.pubkey = "a".repeat(64);
  let profile = note(0);
  let article = note(30023);
  for event in [own.clone(), profile.clone(), other.clone(), article.clone()] {
    store.add(event).unwrap();
  }
  assert_eq!(
    first_value_from(user.timeline_kinds(&[1, 30023]))
      .await
      .unwrap(),
    [article.clone(), own.clone()]
  );
  let filter = Filter {
    authors: Some(vec![other.pubkey]),
    ..Default::default()
  };
  let notes = first_value_from(user.cast_timeline::<Note>(&[filter]))
    .await
    .unwrap();
  assert_eq!(notes.len(), 1);
  assert_eq!(notes[0].0.event, own);
  assert_eq!(
    first_value_from(user.replaceable(0, None)).await.unwrap(),
    Some(profile)
  );
  assert_eq!(
    first_value_from(user.addressable(30023, "")).await.unwrap(),
    Some(article)
  );
  store.dispose();
}
