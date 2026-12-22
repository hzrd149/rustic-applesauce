use super::*;
use crate::signers::SignerError;
use nostr::Keys;
use nostr_nip44::key::{PublicKey, SecretKey};

const TEST_NSEC: &str = "nsec1xe7znq745x5n68566l32ru72aajz3pk2cys9lnf3tuexvkw0dldsj8v2lm";
const TEST_HEX: &str = "367c2983d5a1a93d1e9ad7e2a1f3caef642886cac1205fcd315f326659cf6fdb";

#[test]
fn secret_key_normalization_distinguishes_encoded_strings_from_raw_bytes() {
  let secret = normalize_to_secret_key(TEST_NSEC).unwrap();
  assert_eq!(secret.to_secret_hex(), TEST_HEX);
  assert_eq!(normalize_to_secret_key(TEST_HEX).unwrap(), secret);
  assert_eq!(
    normalize_to_secret_key(TEST_HEX.to_uppercase()).unwrap(),
    secret
  );
  assert_eq!(
    normalize_to_secret_key(hex::decode(TEST_HEX).unwrap()).unwrap(),
    secret
  );
  assert_eq!(
    normalize_to_secret_key(secret.as_secret_bytes()).unwrap(),
    secret
  );
  assert!(normalize_to_secret_key([0u8; 32]).is_none());
  assert!(normalize_to_secret_key([1u8; 31]).is_none());
  assert!(normalize_to_secret_key("1".repeat(32)).is_none());
  assert!(normalize_to_secret_key("209573290").is_none());
  assert!(
    normalize_to_secret_key("npub1ye5ptcxfyyxl5vjvdjar2ua3f0hynkjzpx552mu5snj3qmx5pzjscpknpr")
      .is_none()
  );
  assert_eq!(nsec_encode(&secret).unwrap(), TEST_NSEC);
  let decoded = decode_pointer(TEST_NSEC).unwrap();
  assert_eq!(encode_decode_result(&decoded).unwrap(), TEST_NSEC);
  assert_eq!(
    get_pubkey_from_decode_result(&decoded).unwrap(),
    get_public_key(&secret)
  );
  assert_eq!(json!(decoded), json!({"type":"nsec","data":"[REDACTED]"}));
  assert!(!format!("{decoded:?}").contains(TEST_HEX));
}

#[test]
fn nip49_encrypts_and_restores_a_secret_key_with_a_unicode_password() {
  let key = generate_secret_key();
  let encoded = encrypt_secret_key(&key, "test password 🦀").unwrap();
  assert!(encoded.starts_with("ncryptsec1"));
  assert_eq!(
    decrypt_secret_key(&encoded, "test password 🦀").unwrap(),
    key
  );
  assert!(decrypt_secret_key("invalid", "test").is_err());
  assert!(decrypt_secret_key(&encoded, "wrong").is_err());
}

#[tokio::test]
async fn finalized_events_bind_the_payload_author_kind_and_signature() {
  let secret = generate_secret_key();
  let unsigned = EventTemplate {
    kind: 1,
    created_at: 1732999999,
    tags: vec![strings(&["t", "rust"])],
    content: "hello 🦀".into(),
  };
  let signed = finalize_event(unsigned.clone(), &secret).await.unwrap();
  assert_eq!(signed.pubkey, get_public_key(&secret));
  assert_eq!(signed.id, get_event_hash(&signed));
  assert!(verify_event(&signed));
  let verified = VerifiedEvent::try_from(signed.clone()).unwrap();
  assert_eq!(verified.as_tags(), unsigned.tags);
  assert_eq!(verified.content, "hello 🦀");
  assert_eq!(json!(verified), json!(signed));
  assert_eq!(Event::from(verified), signed);
  let mut changed = signed;
  changed.content.push('!');
  assert!(!verify_event(&changed));
  assert_eq!(
    VerifiedEvent::try_from(changed),
    Err(SignerError::InvalidEvent)
  );
  assert_eq!(
    finalize_event(
      EventTemplate {
        kind: 65536,
        ..unsigned
      },
      &secret
    )
    .await,
    Err(SignerError::InvalidEvent)
  );
  for (kind, number) in [
    (Kind::Metadata, 0),
    (Kind::TextNote, 1),
    (Kind::ContactList, 3),
    (Kind::EncryptedDirectMessage, 4),
    (Kind::RelayList, 10002),
    (Kind::LongFormTextNote, 30023),
  ] {
    assert_eq!(kind.as_u16(), number);
  }
}

#[test]
fn cached_conversation_keys_match_the_sdk_and_are_scoped_to_the_signer() {
  let a = generate_secret_key();
  let b = generate_secret_key();
  let peer = get_public_key(&generate_secret_key());
  let secret = SecretKey::from_slice(a.as_secret_bytes()).unwrap();
  let public = PublicKey::from_hex(&peer).unwrap();
  let uncached = nip44::v2::ConversationKey::derive(&secret, &public).unwrap();
  let mut first = ConversationKeyCache::new(&a);
  let mut second = ConversationKeyCache::new(&b);
  let cached = get_cached_conversation_key(&mut first, &peer).unwrap();
  assert_eq!(cached.as_slice(), uncached.as_bytes());
  let address = cached.as_ptr();
  assert_eq!(
    get_cached_conversation_key(&mut first, &peer)
      .unwrap()
      .as_ptr(),
    address
  );
  assert_ne!(
    get_cached_conversation_key(&mut first, &peer).unwrap(),
    get_cached_conversation_key(&mut second, &peer).unwrap()
  );
  assert!(get_cached_conversation_key(&mut first, "bad").is_err());
  assert!(get_cached_conversation_key(&mut first, &"0".repeat(64)).is_err());
}

#[test]
fn supported_nip04_and_nip44_codecs_distinguish_ciphertexts_and_round_trip_long_content() {
  let local = generate_secret_key();
  let peer = Keys::new(local.clone()).public_key();
  let modern = SecretKey::from_slice(local.as_secret_bytes()).unwrap();
  let public = PublicKey::from_hex(&peer.to_hex()).unwrap();
  for index in 0..100 {
    let payload = format!("{index:064x}");
    let encrypted = if index % 2 == 0 {
      nip04::encrypt(&local, &peer, &payload).unwrap()
    } else {
      nip44::encrypt(&modern, &public, &payload, nip44::Version::V2).unwrap()
    };
    assert_eq!(is_nip04_encrypted(&encrypted), index % 2 == 0);
  }
  assert!(!is_nip04_encrypted("short"));
  let long = "a".repeat(70_000);
  let encrypted = nip44::encrypt(&modern, &public, &long, nip44::Version::V2).unwrap();
  assert_eq!(nip44::decrypt(&modern, &public, &encrypted).unwrap(), long);
}

#[tokio::test]
async fn public_helper_exports_compose_across_typed_event_stages() {
  use crate::helpers::{
    CachedEvent, EventTemplate, Expressions, NostrEvent, Tokens, UnsignedEvent, VerifiedEvent,
    compile_filter, decode_pointer, encode_decode_result, finalize_event, generate_secret_key,
    get_event_hash, get_pointer_for_event, get_public_key, is_never_matching_filter,
    merge_relay_sets, verify_event,
  };

  let key = generate_secret_key();
  let draft = EventTemplate {
    kind: 1,
    tags: vec![strings(&["t", "rust"])],
    created_at: 1700000000,
    content: "#rust https://example.com/".into(),
  };
  let unsigned = UnsignedEvent {
    pubkey: get_public_key(&key),
    template: draft.clone(),
  };
  let signed: NostrEvent = finalize_event(draft, &key).await.unwrap();
  assert_eq!(get_event_hash(&unsigned), signed.id);
  let checked = VerifiedEvent::try_from(signed).unwrap();
  assert!(verify_event(&checked));
  let cached = CachedEvent::new(checked.into());
  assert!(Expressions::LINK.is_match(&cached.content));
  assert!(Tokens::HASHTAG.is_match(&cached.content));
  let query = filter(json!({"kinds":[1],"#t":["rust"]}));
  assert!(!is_never_matching_filter(&query));
  assert!(compile_filter(&query)(&cached));
  let pointer = get_pointer_for_event(&cached, merge_relay_sets(["relay.example.com"]));
  assert_eq!(
    decode_pointer(&encode_decode_result(&pointer).unwrap()),
    Some(pointer)
  );
}
