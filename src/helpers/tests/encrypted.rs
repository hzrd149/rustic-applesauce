use super::*;
use crate::signers::{PrivateKeySigner, ReadonlySigner, Signer, SignerError};
use async_trait::async_trait;
use parking_lot::Mutex;
use std::sync::{
  Arc,
  atomic::{AtomicUsize, Ordering},
};

#[test]
fn encryption_policy_maps_list_wallet_and_messaging_kinds_and_respects_local_overrides() {
  use EncryptionMethod::*;
  assert_eq!(json!(Nip04), "nip04");
  assert_eq!(json!(Nip44), "nip44");
  assert!(HIDDEN_TAGS_KINDS.contains(&10000));
  assert!(HIDDEN_CONTENT_KINDS.contains(&30024));
  assert!(
    HIDDEN_TAGS_KINDS
      .iter()
      .all(|kind| HIDDEN_CONTENT_KINDS.contains(kind))
  );
  for (kind, method, tags, content) in [
    (4, Nip04, false, false),
    (13, Nip44, false, false),
    (1059, Nip44, false, false),
    (10000, Nip04, true, true),
    (30003, Nip04, true, true),
    (10017, Nip44, true, true),
    (30024, Nip04, false, true),
    (30078, Nip44, false, true),
    (375, Nip44, true, true),
    (17375, Nip44, true, true),
    (7375, Nip44, false, true),
    (7376, Nip44, true, true),
    (23194, Nip44, false, true),
    (23195, Nip04, false, true),
    (23196, Nip04, false, true),
    (23197, Nip44, false, true),
  ] {
    let mut e = event(kind);
    assert_eq!(encryption_method(kind), Some(method));
    assert!(can_have_encrypted_content(kind));
    assert_eq!(can_have_hidden_content(kind), content);
    assert_eq!(can_have_hidden_tags(kind), tags);
    assert!(has_encrypted_content(&e));
    assert_eq!(has_hidden_content(&e), content);
    assert_eq!(has_hidden_tags(&e), tags);
    e.content.clear();
    assert!(!has_encrypted_content(&e) && !has_hidden_content(&e) && !has_hidden_tags(&e));
  }
  assert_eq!(encryption_method(1), None);
  assert_eq!(encryption_method(3), None);
  assert!(!can_have_hidden_tags(3));
  let mut policy = EncryptionRegistry::default();
  assert!(!policy.can_have_encrypted_content(1));
  assert!(policy.can_have_hidden_content(10000));
  assert!(policy.can_have_hidden_tags(10000));
  assert_eq!(policy.encryption_method(13), Some(Nip44));
  assert_eq!(policy.set_encrypted_content_encryption_method(1, Nip04), 1);
  assert_eq!(policy.encryption_method(1), Some(Nip04));
  assert!(policy.can_have_encrypted_content(1));
  assert!(!policy.can_have_hidden_content(1));
  let mut custom = CachedEvent::from(event(1));
  policy.apply(&mut custom);
  assert_eq!(
    set_hidden_content_cache(&mut custom, "body".into()),
    Err(ContentError::Unsupported)
  );
  assert_eq!(policy.set_hidden_content_encryption_method(1, Nip44), 1);
  assert!(policy.can_have_hidden_content(1));
  assert!(!policy.can_have_hidden_tags(1));
  policy.apply(&mut custom);
  set_hidden_content_cache(&mut custom, "body".into()).unwrap();
  assert!(is_hidden_content_unlocked(&custom));
  assert_eq!(
    set_hidden_tags_cache(&mut custom, vec![]),
    Err(ContentError::Unsupported)
  );
  assert_eq!(policy.set_hidden_tags_encryption_method(1, Nip44), 1);
  assert!(policy.can_have_hidden_tags(1));
  policy.apply(&mut custom);
  set_hidden_tags_cache(&mut custom, vec![]).unwrap();
  assert!(is_hidden_tags_unlocked(&custom));
  assert!(!can_have_hidden_tags(1));
  EncryptionRegistry::default().apply(&mut custom);
  assert_eq!(get_hidden_content(&custom), None);
  assert_eq!(
    set_hidden_tags_cache(&mut custom, vec![]),
    Err(ContentError::Unsupported)
  );
}

#[tokio::test]
async fn signer_capabilities_are_checked_before_selecting_nip04_or_nip44_methods() {
  let signer = PrivateKeySigner::new();
  let pk = signer.public_key();
  let readonly = ReadonlySigner::new(&pk).unwrap();
  for (kind, expected) in [
    (4, EncryptionMethod::Nip04),
    (13, EncryptionMethod::Nip44),
    (1059, EncryptionMethod::Nip44),
  ] {
    let methods = get_encrypted_content_encryption_methods(kind, &signer, None).unwrap();
    assert_eq!(methods.method, expected);
    let ciphertext = methods.encrypt(&pk, "message").await.unwrap();
    assert_eq!(methods.decrypt(&pk, &ciphertext).await.unwrap(), "message");
    assert_eq!(
      is_nip04_encrypted(&ciphertext),
      expected == EncryptionMethod::Nip04
    );
    let mut cached = CachedEvent::new(Event {
      content: ciphertext,
      ..event(kind)
    });
    assert_eq!(
      unlock_encrypted_content(&mut cached, &pk, &signer)
        .await
        .unwrap(),
      "message"
    );
    assert!(is_encrypted_content_unlocked(&cached));
    assert_eq!(get_hidden_content(&cached), None);
    assert_eq!(
      get_encrypted_content_encryption_methods(kind, &readonly, None).err(),
      Some(ContentError::Signer(SignerError::Unsupported))
    );
    lock_encrypted_content(&mut cached);
    assert!(!is_encrypted_content_unlocked(&cached));
  }
  assert_eq!(
    get_encrypted_content_encryption_methods(1, &signer, None).err(),
    Some(ContentError::Unsupported)
  );
  assert_eq!(
    get_hidden_content_encryption_methods(30024, &signer, None)
      .unwrap()
      .method,
    EncryptionMethod::Nip04
  );
  assert_eq!(
    get_hidden_tags_encryption_methods(10000, &signer, Some(EncryptionMethod::Nip44))
      .unwrap()
      .method,
    EncryptionMethod::Nip44
  );
  let mut invalid = CachedEvent::new(event(1));
  assert_eq!(
    unlock_hidden_tags(&mut invalid, &signer).await,
    Err(ContentError::Unsupported)
  );
  assert_eq!(
    unlock_hidden_content(&mut invalid, &signer).await,
    Err(ContentError::Unsupported)
  );
  assert_eq!(
    unlock_encrypted_content(&mut invalid, &pk, &signer).await,
    Err(ContentError::Unsupported)
  );
  let mut malformed = CachedEvent::new(event(4));
  assert_eq!(
    unlock_encrypted_content(&mut malformed, &pk, &signer).await,
    Err(ContentError::Signer(SignerError::Decryption))
  );
}

#[tokio::test]
async fn hidden_content_and_contact_unlock_reuse_existing_plaintext_until_locked() {
  let signer = PrivateKeySigner::new();
  let pk = signer.public_key();
  let readonly = ReadonlySigner::new(&pk).unwrap();
  let friend = PrivateKeySigner::new().public_key();
  let tags = vec![strings(&["p", &friend])];
  let plaintext = json!(tags).to_string();
  let ciphertext = signer.nip04_encrypt(&pk, &plaintext).await.unwrap();
  let mut cached = CachedEvent::new(Event {
    pubkey: pk.clone(),
    content: ciphertext,
    ..event(3)
  });
  assert!(!is_hidden_contacts_unlocked(&cached));
  assert_eq!(
    unlock_hidden_tags(&mut cached, &signer).await,
    Err(ContentError::Unsupported)
  );
  enable_hidden_contacts(&mut cached);
  assert_eq!(
    unlock_hidden_tags(&mut cached, &signer).await.unwrap(),
    tags
  );
  assert!(cached.cache().contains(HIDDEN_TAGS_SYMBOL));
  assert_eq!(
    get_cached_value::<Tags>(&cached, HIDDEN_TAGS_SYMBOL),
    Some(&tags)
  );
  assert_eq!(
    get_cached_value::<String>(&cached, HIDDEN_CONTENT_SYMBOL),
    Some(&plaintext)
  );
  assert_eq!(
    get_cached_value::<String>(&cached, ENCRYPTED_CONTENT_SYMBOL),
    Some(&plaintext)
  );
  assert_eq!(get_hidden_content(&cached), Some(plaintext.as_str()));
  assert_eq!(
    unlock_hidden_tags(&mut cached, &readonly).await.unwrap(),
    tags
  );
  assert_eq!(
    unlock_hidden_contacts(&mut cached, &readonly)
      .await
      .unwrap(),
    [ProfilePointer::from(friend)]
  );
  assert!(cached.cache().contains(HIDDEN_CONTACTS_SYMBOL));
  assert_eq!(
    unlock_hidden_content(&mut cached, &readonly).await.unwrap(),
    plaintext
  );
  let mut copy = cached.clone();
  assert_eq!(
    unlock_hidden_tags(&mut copy, &readonly).await.unwrap(),
    tags
  );
  let wire = CachedEvent::from(copy.into_event());
  assert!(!wire.cache().contains(HIDDEN_TAGS_SYMBOL));
  assert!(!wire.cache().contains(ENCRYPTED_CONTENT_SYMBOL));
  assert!(!json!(cached).to_string().contains(&plaintext));
  set_cached_value(&mut cached, "wallet-request", 42);
  set_cached_value(&mut cached, WALLET_SPENT_LOCALLY_SYMBOL, true);
  set_cached_value(&mut cached, WALLET_PENDING_PUBLISH_SYMBOL, true);
  add_seen_relay(&mut cached, "wss://example.org/");
  mark_from_cache(&mut cached);
  lock_hidden_content(&mut cached);
  assert!(!is_encrypted_content_unlocked(&cached));
  assert!(!is_hidden_tags_unlocked(&cached));
  assert!(!cached.cache().contains("wallet-request"));
  assert_eq!(
    get_cached_value::<bool>(&cached, WALLET_SPENT_LOCALLY_SYMBOL),
    Some(&true)
  );
  assert_eq!(
    get_cached_value::<bool>(&cached, WALLET_PENDING_PUBLISH_SYMBOL),
    Some(&true)
  );
  set_encrypted_content_cache(&mut cached, plaintext.clone());
  assert_eq!(
    get_cached_value::<bool>(&cached, WALLET_SPENT_LOCALLY_SYMBOL),
    Some(&true)
  );
  assert_eq!(
    get_cached_value::<bool>(&cached, WALLET_PENDING_PUBLISH_SYMBOL),
    Some(&true)
  );
  assert!(
    !json!(cached)
      .to_string()
      .contains(WALLET_SPENT_LOCALLY_SYMBOL)
  );
  assert!(
    !json!(cached)
      .to_string()
      .contains(WALLET_PENDING_PUBLISH_SYMBOL)
  );
  assert!(is_from_cache(&cached));
  assert!(is_from_relay(&cached, "wss://example.org/"));
  let modern = signer.nip44_encrypt(&pk, &plaintext).await.unwrap();
  let mut overridden = CachedEvent::new(Event {
    pubkey: pk,
    content: modern,
    ..event(10000)
  });
  assert_eq!(
    unlock_hidden_tags_with_method(&mut overridden, &signer, Some(EncryptionMethod::Nip44))
      .await
      .unwrap(),
    tags
  );
}

#[tokio::test]
async fn malformed_hidden_lists_do_not_poison_later_reads_or_other_events() {
  let mut cached = CachedEvent::new(event(10000));
  let signer = PrivateKeySigner::new();
  for invalid in ["not json{{{", r#"{"not":"an array"}"#] {
    set_hidden_content_cache(&mut cached, invalid.into()).unwrap();
    assert_eq!(get_hidden_tags(&cached), None);
    assert!(!cached.cache().contains(HIDDEN_TAGS_SYMBOL));
    assert!(!is_hidden_tags_unlocked(&cached));
    assert_eq!(
      unlock_hidden_tags(&mut cached, &signer).await,
      Err(ContentError::Malformed)
    );
  }
  let bad = cached.clone();
  set_hidden_content_cache(&mut cached, r#"[["p","abc"]]"#.into()).unwrap();
  let results = [&bad, &cached]
    .into_iter()
    .filter_map(get_hidden_tags)
    .collect::<Vec<_>>();
  assert_eq!(results.len(), 1);
  assert_eq!(results[0], [strings(&["p", "abc"])]);
  let mixed = r#"["ignored",["t",1,true,null,{"a":"b"},["x",null,"y"]],[]]"#;
  assert_eq!(
    parse_hidden_tags(mixed).unwrap(),
    [
      strings(&["t", "1", "true", "null", "[object Object]", "x,,y"]),
      vec![]
    ]
  );
  assert_eq!(
    parse_hidden_tags(r#"[[1.0,0.0,-0.0,1e-6,1e-7,-3.5e25,1e20,9007199254740993]]"#).unwrap(),
    [strings(&[
      "1",
      "0",
      "0",
      "0.000001",
      "1e-7",
      "-3.5e+25",
      "100000000000000000000",
      "9007199254740992"
    ])]
  );
  lock_hidden_tags(&mut cached);
  assert_eq!(get_hidden_tags(&cached), None);
  set_hidden_tags_cache(&mut cached, vec![strings(&["p", "cached"])]).unwrap();
  assert!(cached.cache().contains(HIDDEN_TAGS_SYMBOL));
  assert_eq!(get_hidden_content(&cached), Some(r#"[["p","cached"]]"#));
}

#[derive(Default)]
struct Storage {
  plaintext: Mutex<Option<String>>,
  writes: Mutex<Vec<(String, String)>>,
  fail_read: bool,
  fail_write: bool,
}

#[async_trait]
impl EncryptedContentCache for Storage {
  async fn get_item(&self, key: &str) -> Result<Option<String>, ContentError> {
    assert_eq!(key, "b".repeat(64));
    if self.fail_read {
      return Err(ContentError::Storage("read".into()));
    }
    Ok(self.plaintext.lock().clone())
  }
  async fn set_item(&self, key: &str, value: &str) -> Result<(), ContentError> {
    if self.fail_write {
      return Err(ContentError::Storage("write".into()));
    }
    self.writes.lock().push((key.into(), value.into()));
    *self.plaintext.lock() = Some(value.into());
    Ok(())
  }
}

#[tokio::test]
async fn content_cache_restores_empty_strings_and_marks_provenance_before_notification() {
  let mut cached = CachedEvent::new(event(4));
  let storage = Storage::default();
  assert_eq!(
    restore_encrypted_content(&mut cached, &storage)
      .await
      .unwrap(),
    None
  );
  assert!(!save_encrypted_content(&cached, &storage).await.unwrap());
  assert!(storage.writes.lock().is_empty());
  assert!(!is_encrypted_content_from_cache(&cached));
  *storage.plaintext.lock() = Some(String::new());
  let updates = Arc::new(AtomicUsize::new(0));
  let count = updates.clone();
  set_parent_event_store(&mut cached, move |event| {
    assert!(is_encrypted_content_from_cache(event));
    assert_eq!(get_encrypted_content(event), Some(""));
    count.fetch_add(1, Ordering::SeqCst);
  });
  assert_eq!(
    restore_encrypted_content(&mut cached, &storage)
      .await
      .unwrap(),
    Some("")
  );
  assert!(cached.cache().contains(ENCRYPTED_CONTENT_FROM_CACHE_SYMBOL));
  assert!(save_encrypted_content(&cached, &storage).await.unwrap());
  assert_eq!(*storage.writes.lock(), [(cached.id.clone(), String::new())]);
  *storage.plaintext.lock() = Some("older".into());
  assert_eq!(
    restore_encrypted_content(&mut cached, &storage)
      .await
      .unwrap(),
    Some("")
  );
  assert_eq!(updates.load(Ordering::SeqCst), 1);
  let mut wire_copy = CachedEvent::from(cached.into_event());
  assert!(!is_encrypted_content_from_cache(&wire_copy));
  mark_encrypted_content_from_cache(&mut wire_copy);
  assert!(is_encrypted_content_from_cache(&wire_copy));
  assert!(
    json!(wire_copy)
      .get(ENCRYPTED_CONTENT_FROM_CACHE_SYMBOL)
      .is_none()
  );
}

#[tokio::test]
async fn content_cache_decrypts_only_on_miss_and_propagates_read_write_and_signer_errors() {
  let mut cached = CachedEvent::new(event(13));
  let mut storage = Storage {
    fail_read: true,
    ..Default::default()
  };
  let attempts = AtomicUsize::new(0);
  let decrypt = |_: &Event| {
    let count = attempts.fetch_add(1, Ordering::SeqCst);
    async move {
      if count == 0 {
        Err(ContentError::Signer(SignerError::Decryption))
      } else {
        Ok("fresh".into())
      }
    }
  };
  assert_eq!(
    get_or_decrypt_encrypted_content(&mut cached, &storage, decrypt).await,
    Err(ContentError::Storage("read".into()))
  );
  assert_eq!(attempts.load(Ordering::SeqCst), 0);
  storage.fail_read = false;
  assert_eq!(
    get_or_decrypt_encrypted_content(&mut cached, &storage, decrypt).await,
    Err(ContentError::Signer(SignerError::Decryption))
  );
  assert_eq!(attempts.load(Ordering::SeqCst), 1);
  assert!(!is_encrypted_content_unlocked(&cached));

  mark_encrypted_content_from_cache(&mut cached);
  assert_eq!(
    get_or_decrypt_encrypted_content(&mut cached, &storage, decrypt)
      .await
      .unwrap(),
    "fresh"
  );
  assert!(!is_encrypted_content_from_cache(&cached));
  assert_eq!(storage.writes.lock().len(), 1);
  lock_encrypted_content(&mut cached);
  assert_eq!(
    get_or_decrypt_encrypted_content(&mut cached, &storage, decrypt)
      .await
      .unwrap(),
    "fresh"
  );
  assert!(is_encrypted_content_from_cache(&cached));
  storage.fail_write = true;
  lock_encrypted_content(&mut cached);
  *storage.plaintext.lock() = None;
  assert_eq!(
    get_or_decrypt_encrypted_content(&mut cached, &storage, decrypt).await,
    Err(ContentError::Storage("write".into()))
  );
  assert_eq!(
    save_encrypted_content(&cached, &storage).await,
    Err(ContentError::Storage("write".into()))
  );
}

#[tokio::test]
async fn unlock_errors_do_not_mark_locked_events_as_readable() {
  let signer = PrivateKeySigner::new();
  let pk = signer.public_key();
  let readonly = ReadonlySigner::new(&pk).unwrap();
  let mut invalid = CachedEvent::new(Event {
    pubkey: pk.clone(),
    ..event(3)
  });
  enable_hidden_contacts(&mut invalid);
  assert_eq!(
    unlock_encrypted_content(&mut invalid, &pk, &readonly).await,
    Err(ContentError::Signer(SignerError::Unsupported))
  );
  assert_eq!(
    unlock_hidden_contacts(&mut invalid, &readonly).await,
    Err(ContentError::Signer(SignerError::Unsupported))
  );
  assert_eq!(
    unlock_hidden_contacts(&mut invalid, &signer).await,
    Err(ContentError::Signer(SignerError::Decryption))
  );
  assert!(!is_hidden_tags_unlocked(&invalid));
}
