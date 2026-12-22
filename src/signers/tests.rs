use super::*;
use futures_util::StreamExt;
use nostr::ToBech32;

pub(super) fn template() -> EventTemplate {
  EventTemplate {
    kind: 1,
    tags: vec![vec!["t".to_owned(), "Rust".to_owned()]],
    content: "こんにちは 🦀".to_owned(),
    created_at: 1700000000,
  }
}

pub(super) async fn check_encryption(signer: &dyn Signer) {
  let peer = PrivateKeySigner::new();
  let pk = peer.public_key();
  let own = signer.get_public_key().await.unwrap();
  assert!(signer.supports_nip04());
  assert!(signer.supports_nip44());
  let msg = "Hello 🦀";
  let encrypted = signer.nip04().unwrap().encrypt(&pk, msg).await.unwrap();
  assert_eq!(peer.nip04_decrypt(&own, &encrypted).await.unwrap(), msg);
  let encrypted = peer.nip04_encrypt(&own, msg).await.unwrap();
  assert_eq!(signer.nip04_decrypt(&pk, &encrypted).await.unwrap(), msg);
  let encrypted = signer.nip44().unwrap().encrypt(&pk, msg).await.unwrap();
  assert_eq!(peer.nip44_decrypt(&own, &encrypted).await.unwrap(), msg);
  let encrypted = peer.nip44_encrypt(&own, msg).await.unwrap();
  assert_eq!(signer.nip44_decrypt(&pk, &encrypted).await.unwrap(), msg);
}

#[tokio::test]
async fn local_keys_round_trip_and_sign_only_valid_nip01_templates() {
  let private = SimpleSigner::default();
  let pk = private.get_public_key().await.unwrap();
  assert_eq!(private.get_known_public_key(), Some(pk.clone()));
  assert_eq!(
    PrivateKeySigner::from_key(&private.0.secret_key().to_bech32().unwrap())
      .unwrap()
      .public_key(),
    pk
  );
  assert_eq!(
    PrivateKeySigner::from_key(&private.secret_key_hex())
      .unwrap()
      .public_key(),
    pk
  );
  assert_eq!(
    PrivateKeySigner::from_bytes(private.0.secret_key().as_secret_bytes())
      .unwrap()
      .public_key(),
    pk
  );
  assert!(PrivateKeySigner::from_key("bad").is_err());
  assert!(PrivateKeySigner::from_bytes(&[0; 32]).is_err());
  let event = private.sign_event(template()).await.unwrap();
  assert!(verify_event(&event));
  assert_eq!(event.pubkey, pk);
  assert_eq!(event.tags, template().tags);
  for mut invalid in [
    Event {
      id: "ab".repeat(32),
      ..event.clone()
    },
    Event {
      sig: "00".repeat(64),
      ..event.clone()
    },
    Event {
      pubkey: private.0.public_key().to_bech32().unwrap(),
      ..event.clone()
    },
    Event {
      id: "g".repeat(64),
      ..event.clone()
    },
    Event {
      pubkey: "x".to_owned(),
      ..event.clone()
    },
    Event {
      kind: 65537,
      ..event.clone()
    },
    Event {
      sig: "A".repeat(128),
      ..event.clone()
    },
    Event {
      created_at: 99,
      ..event.clone()
    },
  ] {
    assert!(!verify_event(&invalid));
    invalid.content.push('!');
    assert!(!verify_event(&invalid));
  }
  let mut draft = template();
  draft.kind = u64::MAX;
  assert_eq!(
    private.sign_event(draft).await.unwrap_err(),
    SignerError::InvalidEvent
  );
  let mut draft = template();
  draft.tags.push(vec![]);
  assert_eq!(
    private.sign_event(draft).await.unwrap_err(),
    SignerError::InvalidEvent
  );
  check_encryption(&private).await;
  assert_eq!(
    private.nip04_encrypt("invalid", "x").await.unwrap_err(),
    SignerError::InvalidPublicKey
  );
  let off_curve = "ff".repeat(32);
  assert_eq!(
    private.nip04_encrypt(&off_curve, "x").await.unwrap_err(),
    SignerError::Encryption
  );
  assert_eq!(
    private.nip44_encrypt(&off_curve, "x").await.unwrap_err(),
    SignerError::Encryption
  );
  assert_eq!(
    private.nip04_decrypt(&pk, "invalid").await.unwrap_err(),
    SignerError::Decryption
  );
  assert_eq!(
    private.nip44_decrypt(&pk, "invalid").await.unwrap_err(),
    SignerError::Decryption
  );
}

#[tokio::test]
async fn readonly_accepts_npub_nprofile_or_hex_but_rejects_all_secret_operations() {
  let pk = Keys::generate().public_key();
  let reader = ReadonlySigner::new(&pk.to_hex()).unwrap();
  assert!(ReadonlySigner::new("").is_err());
  assert!(ReadonlySigner::new(&"!".repeat(64)).is_err());
  let npub = pk.to_bech32().unwrap();
  let profile = Nip19Profile::new(pk, Vec::<nostr::RelayUrl>::new())
    .to_bech32()
    .unwrap();
  for value in [npub, profile, pk.to_hex()] {
    let signer = ReadonlySigner::from_pubkey(&value).unwrap();
    assert_eq!(signer.get_known_public_key(), Some(reader.public_key()));
    assert_eq!(signer.get_public_key().await.unwrap(), pk.to_hex());
  }
  assert!(ReadonlySigner::new("x").is_err());
  assert!(ReadonlySigner::from_pubkey("").is_err());
  assert!(!reader.supports_nip04());
  assert!(!reader.supports_nip44());
  assert_eq!(
    reader.sign_event(template()).await.unwrap_err(),
    SignerError::Unsupported
  );
  for result in [
    reader.nip04_encrypt("x", "hi").await,
    reader.nip04_decrypt("x", "hi").await,
    reader.nip44_encrypt("x", "hi").await,
    reader.nip44_decrypt("x", "hi").await,
  ] {
    assert_eq!(result, Err(SignerError::Unsupported));
  }
}

#[tokio::test]
async fn nip06_derivation_matches_applesauce_account_and_passphrase_vectors() {
  let phrase = "leader monkey parrot ring guide accident before fence cannon height naive bean";
  let signer = SeedWordsSigner::from_words(phrase, 0, None).unwrap();
  assert_eq!(
    signer.secret_key_hex(),
    "7f7ff03d123792d6ac594bfa67bf6d0c0ab55b6b1fdb6249303fe861f1ccba9a"
  );
  assert_eq!(
    signer.public_key(),
    "17162c921dc4d2518f9a101db33695df1afb56ab82f5ff3e5da6eec3ca5cd917"
  );
  assert!(verify_event(&signer.sign_event(template()).await.unwrap()));
  let phrase = "zoo zoo zoo zoo zoo zoo zoo zoo zoo zoo zoo wrong";
  for (account, password, expected) in [
    (
      0,
      None,
      "ed6b4c4479c2a9a74dc2fb0757163e25dc0a4e13407263952bfc6c56525f5cfd",
    ),
    (
      1,
      None,
      "83581a0215fb60d08683d2dabecf29ef2a3e69e65103fb5808014ebb6dc74e35",
    ),
    (
      0,
      Some("123"),
      "5d4a75ce5049f3b024f039d3b3e6aee6d6b5abb41452cb141cf37c2edfa54d26",
    ),
  ] {
    assert_eq!(
      SeedWordsSigner::from_words(phrase, account, password)
        .unwrap()
        .public_key(),
      expected
    );
  }
  assert!(SeedWordsSigner::from_words("bad words", 0, None).is_err());
  assert!(SeedWordsSigner::from_words(phrase, 0x80000000, None).is_err());
  let spanish = bip39::Mnemonic::from_entropy_in(bip39::Language::Spanish, &[0; 16])
    .unwrap()
    .to_string();
  assert!(
    SeedWordsSigner::from_words_with_options(&spanish, SeedWordsSignerOptions::default()).is_err()
  );
  let spanish = SeedWordsSigner::from_words_with_options(
    &spanish,
    SeedWordsSignerOptions {
      wordlist: bip39::Language::Spanish,
      ..Default::default()
    },
  )
  .unwrap();
  assert_eq!(spanish.key().len(), 32);
  let restored = SeedWordsSigner::from_key(&signer.secret_key_hex()).unwrap();
  assert_eq!(*restored.key(), *signer.key());
  assert!(SeedWordsSigner::from_key("invalid").is_err());
  assert!(
    SeedWordsSigner::from_words("zoo zoo zoo zoo zoo zoo zoo zoo zoo zoo zoo zoo", 0, None)
      .is_err()
  );
  check_encryption(&restored).await;
}

#[tokio::test]
async fn password_signer_waits_for_unlock_and_locks_every_handle() {
  let empty = PasswordSigner::default();
  assert_eq!(empty.get_public_key().await, Err(SignerError::Locked));
  assert_eq!(empty.set_password("pw").await, Err(SignerError::Locked));
  assert_eq!(
    empty.test_password("pw").await,
    Err(SignerError::InvalidData)
  );
  assert!(PasswordSigner::locked("bad").is_err());
  assert!(PasswordSigner::from_ncryptsec("bad", None).await.is_err());
  assert!(PasswordSigner::from_private_key("bad", "pw").await.is_err());
  assert!(empty.key().is_none());
  assert_eq!(empty.wait_for_unlock().await, Err(SignerError::Locked));
  assert_eq!(empty.unlock("pw").await, Err(SignerError::InvalidData));
  let local = PrivateKeySigner::new();
  let signer = PasswordSigner::from_private_key(&local.secret_key_hex(), "correct")
    .await
    .unwrap();
  assert!(signer.unlocked());
  assert_eq!(signer.get_known_public_key(), Some(local.public_key()));
  assert_eq!(*signer.key().unwrap(), *local.key());
  signer.unlock("already unlocked").await.unwrap();
  check_encryption(&signer).await;
  let encrypted = signer.ncryptsec().unwrap();
  let mut oversized = nostr::nips::nip49::EncryptedSecretKey::from_bech32(&encrypted)
    .unwrap()
    .as_vec();
  oversized[1] = u8::MAX;
  let denied = nostr::nips::nip49::EncryptedSecretKey::from_slice(&oversized)
    .unwrap()
    .to_bech32()
    .unwrap();
  assert_eq!(
    PasswordSigner::from_ncryptsec(&denied, Some("correct"))
      .await
      .err(),
    Some(SignerError::Decryption)
  );
  let restored = PasswordSigner::from_ncryptsec(&encrypted, None)
    .await
    .unwrap();
  signer.clone().lock();
  assert!(!signer.unlocked());
  assert!(!restored.unlocked());
  assert!(signer.key().is_none());
  let mut waiting = Box::pin(restored.wait_for_unlock());
  assert!(futures_util::poll!(&mut waiting).is_pending());
  assert_eq!(
    restored.test_password("wrong").await,
    Err(SignerError::Decryption)
  );
  let mut pending = Box::pin(restored.sign_event(template()));
  assert!(futures_util::poll!(&mut pending).is_pending());
  assert!(restored.unlock_requested());
  restored.unlock("correct").await.unwrap();
  let signed = pending.await.unwrap();
  waiting.await.unwrap();
  assert!(!restored.unlock_requested());
  assert!(verify_event(&signed));
  assert_eq!(signed.pubkey, local.public_key());
  let recovered = PasswordSigner::from_ncryptsec(&encrypted, Some("correct"))
    .await
    .unwrap();
  assert_eq!(
    recovered.get_public_key().await.unwrap(),
    local.public_key()
  );
  recovered.test_password("correct").await.unwrap();
}

#[tokio::test]
async fn connection_methods_select_capabilities_independently_and_in_order() {
  let private = PrivateKeySigner::new();
  let event = private.sign_event(template()).await.unwrap();
  let clone = event.clone();
  let full = NostrConnectionMethodsOptions {
    subscription_method: Some(Arc::new(move |targets, _| {
      assert_eq!(targets, ["r"]);
      Ok(Box::pin(futures_util::stream::iter([Ok(clone.clone())])))
    })),
    publish_method: Some(Arc::new(|targets, event| {
      assert_eq!(targets, ["r"]);
      assert!(verify_event(&event));
      Box::pin(async { Ok(()) })
    })),
    ..Default::default()
  };
  assert!(get_connection_methods(Default::default(), None).is_err());
  assert!(
    get_connection_methods(
      NostrConnectionMethodsOptions {
        publish_method: None,
        ..full.clone()
      },
      None
    )
    .is_err()
  );
  let pool = get_connection_methods(Default::default(), Some(full.clone())).unwrap();
  let targets = vec!["r".to_owned()];
  let proxies = get_connection_methods(
    NostrConnectionMethodsOptions {
      pool: Some(pool.clone()),
      ..Default::default()
    },
    None,
  )
  .unwrap();
  assert_eq!(
    proxies
      .subscription(&targets, &[])
      .unwrap()
      .next()
      .await
      .unwrap()
      .unwrap()
      .id,
    event.id
  );
  assert_eq!(
    proxies.subscribe(&targets, &[]).await.unwrap().next().await,
    Some(Ok(event.clone()))
  );
  proxies.publish(&targets, event.clone()).await.unwrap();
  let override_publish = get_connection_methods(
    NostrConnectionMethodsOptions {
      publish_method: Some(Arc::new(|_, _| {
        Box::pin(async { Err(SignerError::Rejected) })
      })),
      pool: Some(pool),
      ..Default::default()
    },
    Some(full),
  )
  .unwrap();
  assert_eq!(
    override_publish.publish(&targets, event).await,
    Err(SignerError::Rejected)
  );
}

#[tokio::test(start_paused = true)]
async fn connection_methods_propagate_readiness_errors_from_a_fallback_pool() {
  use crate::relay::{PoolConfig, RelayPool, WebSocketRelayFactory};
  use tokio::time::{Duration, timeout};

  let (pool, _driver) = RelayPool::new(WebSocketRelayFactory, PoolConfig::default()).unwrap();
  let methods = get_connection_methods(
    NostrConnectionMethodsOptions {
      publish_method: Some(Arc::new(|_, _| {
        Box::pin(async { Err(SignerError::Rejected) })
      })),
      ..Default::default()
    },
    Some(NostrConnectionMethodsOptions {
      pool: Some(Arc::new(pool)),
      ..Default::default()
    }),
  )
  .unwrap();
  let targets = ["file:///unsupported".to_owned()];
  let filters = [crate::Filter::default()];
  // The legacy entry point delivers errors in the stream. A signer awaiting
  // readiness must learn that the relay was rejected before it can publish.
  let wait = Duration::from_secs(2);
  let mut stream = methods.subscription(&targets, &filters).unwrap();
  assert_eq!(
    timeout(wait, stream.next()).await.unwrap(),
    Some(Err(SignerError::Unavailable))
  );
  assert_eq!(
    timeout(wait, methods.subscribe(&targets, &filters))
      .await
      .unwrap()
      .err(),
    Some(SignerError::Unavailable)
  );
  let event = PrivateKeySigner::new()
    .sign_event(template())
    .await
    .unwrap();
  assert_eq!(
    methods.publish(&targets, event).await,
    Err(SignerError::Rejected)
  );
}

#[derive(Default)]
struct Credentials {
  prompts: std::sync::atomic::AtomicUsize,
  deferred: bool,
  unsupported: bool,
  cancel: bool,
  empty_id: bool,
  rp: bool,
  cancel_get: bool,
}

impl Credentials {
  fn respond(&self, create: bool) -> Result<PasskeyResponse, SignerError> {
    if self.cancel || !create && self.cancel_get {
      return Err(PasskeyCancelledError);
    }
    Ok(PasskeyResponse {
      raw_id: if self.empty_id { vec![] } else { vec![b'a'] },
      prf_enabled: !self.unsupported,
      prf_secret: (!(self.unsupported || create && self.deferred)).then_some([1; 32]),
    })
  }
}

#[async_trait]
impl PasskeyCredentials for Credentials {
  async fn create(&self, request: PasskeyRequest) -> Result<PasskeyResponse, SignerError> {
    assert_eq!(request.name.as_deref(), Some("alice"));
    assert!(request.credential_id.is_none());
    assert!(request.user_id.is_some());
    if self.rp {
      assert_eq!(request.relying_party.as_deref(), Some("App"));
      assert_eq!(request.relying_party_id.as_deref(), Some("app.example"));
    }
    self.respond(true)
  }
  async fn get(&self, request: PasskeyRequest) -> Result<PasskeyResponse, SignerError> {
    self
      .prompts
      .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    assert!(request.name.is_none());
    tokio::task::yield_now().await;
    self.respond(false)
  }
}

#[tokio::test]
async fn passkey_vectors_match_webcrypto_and_noble_and_prompts_are_shared() {
  let secret = [1; 32];
  let other = PasskeyDerivation {
    salt: "other".into(),
    info: "other".into(),
  };
  assert_eq!(
    hex::encode(*derive_passkey_key(&secret, &DEFAULT_PASSKEY_DERIVATION)),
    "9036ffa6bda6c25cf664651a5835fe1d3994d236b0e8e30e9e27419dcb8fe810"
  );
  assert_eq!(
    hex::encode(*derive_passkey_key(&secret, &other)),
    "3846bb44967b79b637c38b05681d7c43098658624e9d85b6bb810b8df58842c3"
  );
  let credentials = Arc::new(Credentials::default());
  assert!(PasskeySigner::supported(Some(&*credentials)));
  assert!(!PasskeySigner::supported(None));
  let signer = PasskeySigner::create("alice", credentials.clone())
    .await
    .unwrap();
  assert!(signer.unlocked());
  assert_eq!(signer.credential_id(), "YQ");
  let key = signer.get_public_key().await.unwrap();
  assert_eq!(
    key,
    "c7a502aa30a309db392039675c4833f5b9385c67ceb5e3401a2890693c7dcefd"
  );
  signer.lock();
  assert!(!signer.unlocked());
  assert_eq!(signer.get_known_public_key(), Some(key.clone()));
  assert_eq!(signer.get_public_key().await.unwrap(), key);
  assert_eq!(
    credentials
      .prompts
      .load(std::sync::atomic::Ordering::SeqCst),
    0
  );
  let (event, encryption) = tokio::join!(
    signer.sign_event(template()),
    signer.nip44_encrypt(&key, "hi")
  );
  assert!(verify_event(&event.unwrap()));
  assert!(encryption.is_ok());
  assert_eq!(
    credentials
      .prompts
      .load(std::sync::atomic::Ordering::SeqCst),
    1
  );
  check_encryption(&signer).await;
  assert_eq!(signer.derivation(), &*DEFAULT_PASSKEY_DERIVATION);
  let rp = Arc::new(Credentials {
    rp: true,
    ..Default::default()
  });
  let opts = PasskeySignerOptions {
    credentials: rp,
    derivation: other.clone(),
  };
  let created = PasskeySigner::create_with_options(
    "alice",
    CreatePasskeyOptions {
      signer: opts.clone(),
      relying_party: Some("App".into()),
      relying_party_id: Some("app.example".into()),
    },
  )
  .await
  .unwrap();
  assert_eq!(created.derivation(), &other);
  let loaded = PasskeySigner::from_passkey_with_options(opts)
    .await
    .unwrap();
  assert_eq!(
    loaded.get_public_key().await.unwrap(),
    created.get_public_key().await.unwrap()
  );
  let loaded = PasskeySigner::from_passkey(credentials.clone())
    .await
    .unwrap();
  assert_eq!(loaded.get_public_key().await.unwrap(), key);
  let other = PasskeySigner::new("YQ".into(), None, credentials).with_derivation(other);
  assert_eq!(
    other.get_public_key().await.unwrap(),
    "a1613163cab257c0ad40c25be50206a49fb4063530de8888d78e12ea2ec43389"
  );
  let fallback = Arc::new(Credentials {
    deferred: true,
    ..Default::default()
  });
  assert!(
    PasskeySigner::create("alice", fallback)
      .await
      .unwrap()
      .unlocked()
  );
}

#[tokio::test]
async fn passkeys_handle_cancellation_binding_loss_and_absent_prf() {
  for credentials in [
    Credentials {
      cancel: true,
      ..Default::default()
    },
    Credentials {
      empty_id: true,
      ..Default::default()
    },
    Credentials {
      deferred: true,
      cancel_get: true,
      ..Default::default()
    },
  ] {
    assert!(
      PasskeySigner::create("alice", Arc::new(credentials))
        .await
        .is_err()
    );
  }
  let missing = Arc::new(Credentials {
    unsupported: true,
    ..Default::default()
  });
  assert_eq!(
    PasskeySigner::create("alice", missing.clone()).await.err(),
    Some(PasskeyPrfUnsupportedError)
  );
  assert_eq!(
    PasskeySigner::from_passkey(missing.clone()).await.err(),
    Some(PasskeyPrfUnsupportedError)
  );
  assert_eq!(
    PasskeySigner::new("YQ".into(), None, missing)
      .unlock()
      .await,
    Err(PasskeyPrfUnsupportedError)
  );
  let cancelled = Arc::new(Credentials {
    cancel: true,
    ..Default::default()
  });
  assert_eq!(
    PasskeySigner::from_passkey(cancelled).await.err(),
    Some(PasskeyCancelledError)
  );
  let empty = Arc::new(Credentials {
    empty_id: true,
    ..Default::default()
  });
  assert_eq!(
    PasskeySigner::from_passkey(empty).await.err(),
    Some(SignerError::InvalidData)
  );
  let credentials = Arc::new(Credentials::default());
  let wrong_key = PasskeySigner::new("YQ".into(), Some("f".repeat(64)), credentials.clone());
  assert_eq!(wrong_key.unlock().await, Err(PasskeyMismatchError));
  let wrong_id = PasskeySigner::new("Yg".into(), None, credentials.clone());
  assert_eq!(wrong_id.unlock().await, Err(PasskeyMismatchError));
  let malformed = PasskeySigner::new("!invalid!".into(), None, credentials.clone());
  assert_eq!(malformed.unlock().await, Err(SignerError::InvalidData));
  let locked = PasskeySigner::new("YQ".into(), None, credentials);
  let mut prompt = Box::pin(locked.unlock());
  assert!(futures_util::poll!(&mut prompt).is_pending());
  locked.lock();
  assert_eq!(prompt.await, Err(SignerError::Aborted));
  assert!(!locked.unlocked());
}

#[tokio::test]
async fn nip44_extended_lengths_interoperate_with_nostr_tools() {
  use sha2::{Digest, Sha256};
  let private = PrivateKeySigner::from_bytes(&[1; 32]).unwrap();
  let pk = private.public_key();
  let (sk, peer) = private.nip44_keys(&pk).unwrap();
  // SHA-256 of the UTF-8 base64 payload produced by nostr-tools/nip44
  // for the same fixed test key, plaintext, and nonce.
  for (size, digest) in [
    (
      1,
      "b2212f6d928e6ac081cd57270ea52ed36426bf3a737533e41b1a274c098a15c0",
    ),
    (
      65535,
      "09520e6eb174ae38179dfc1deb51be2544a66a2dde0dd2dce6fd4961827107ea",
    ),
    (
      65536,
      "49822e5b0d3f70dbf1e1d37f021d7c9d6553d261bb10b319742170b6d9e9a433",
    ),
    (
      70000,
      "7f160a107a465e6fe079f497db93f2eff6b48a71025b0d4be153ddd0dc5b11a8",
    ),
  ] {
    let plaintext = "a".repeat(size);
    let encrypted =
      nip44::encrypt_with_nonce(&sk, &peer, &plaintext, nip44::Nonce::V2([2; 32])).unwrap();
    assert_eq!(hex::encode(Sha256::digest(encrypted.as_bytes())), digest);
    assert_eq!(
      private.nip44_decrypt(&pk, &encrypted).await.unwrap(),
      plaintext
    );
    let fresh = private.nip44_encrypt(&pk, &plaintext).await.unwrap();
    assert_eq!(private.nip44_decrypt(&pk, &fresh).await.unwrap(), plaintext);
  }
  assert_eq!(
    private.nip44_encrypt(&pk, "").await,
    Err(SignerError::Encryption)
  );
}

#[tokio::test]
async fn signer_ext_groups_supported_ciphers_for_concrete_and_dynamic_signers() {
  let private = PrivateKeySigner::new();
  let signer: &dyn Signer = &private;
  let key = private.public_key();
  for protocol in [signer.nip04(), signer.nip44()] {
    let cipher = protocol.unwrap();
    let payload = cipher.encrypt(&key, "hi").await.unwrap();
    assert_eq!(cipher.decrypt(&key, &payload).await.unwrap(), "hi");
  }
  let readonly = ReadonlySigner::new(&key).unwrap();
  assert!(readonly.nip04().is_none());
  assert!(readonly.nip44().is_none());
}

#[test]
fn public_signer_exports_preserve_trait_objects_aliases_errors_and_helper_names() {
  use crate::signers as exports;
  use crate::signers::helpers as api;
  use std::{any::TypeId, collections::HashSet};

  fn identity<S: exports::ISigner + 'static>() -> TypeId {
    TypeId::of::<S>()
  }
  let signer_types = [
    identity::<exports::AmberClipboardSigner>(),
    identity::<exports::AndroidNativeSigner>(),
    identity::<exports::ExtensionSigner>(),
    identity::<exports::NostrConnectSigner>(),
    identity::<exports::PasskeySigner>(),
    identity::<exports::PasswordSigner>(),
    identity::<exports::PrivateKeySigner>(),
    identity::<exports::ReadonlySigner>(),
    identity::<exports::SerialPortSigner>(),
  ];
  assert_eq!(HashSet::from(signer_types).len(), signer_types.len());
  assert_eq!(
    identity::<exports::SimpleSigner>(),
    identity::<exports::PrivateKeySigner>()
  );
  assert_eq!(
    TypeId::of::<dyn exports::Nip07Interface>(),
    TypeId::of::<dyn exports::ISigner>()
  );
  assert_eq!(
    exports::ExtensionMissingError,
    SignerError::ExtensionMissing
  );
  assert_eq!(exports::ExtensionPubkeyMismatchError, SignerError::Mismatch);
  assert_eq!(exports::PasskeyMismatchError, SignerError::Mismatch);
  assert_eq!(
    exports::PasskeyCancelledError,
    SignerError::PasskeyCancelled
  );
  assert_eq!(
    exports::PasskeyPrfUnsupportedError,
    SignerError::PasskeyPrfUnsupported
  );
  assert_eq!(exports::NostrConnectProvider::MAX_SEEN, 1000);
  assert_eq!(
    exports::derive_passkey_key(&[1; 32], &exports::DEFAULT_PASSKEY_DERIVATION).len(),
    32
  );
  assert!(exports::get_connection_methods(Default::default(), None).is_err());
  assert_eq!(
    api::build_signing_permissions(&[1]),
    ["get_public_key", "sign_event:1"]
  );
  assert_eq!(
    serde_json::to_value(api::Permission::Ping).unwrap(),
    serde_json::to_value(api::NostrConnectMethod::Ping).unwrap()
  );
  assert_eq!(api::create_connect_metadata(None), None);
  assert!(!api::is_nip04("plain"));
  assert!(!api::is_error_response(&api::NostrConnectResponse {
    id: "a".into(),
    result: serde_json::json!("pong"),
    error: None
  }));
  let key = "11".repeat(32);
  let relays = vec!["wss://relay.example".into()];
  let bunker = api::BunkerUri {
    remote: key.clone(),
    relays: relays.clone(),
    bunker_secret: None,
  };
  let client = api::NostrConnectUri {
    client: key.clone(),
    relays: relays.clone(),
    connect_secret: "proof".into(),
    metadata: None,
  };
  assert_eq!(
    api::parse_bunker_uri(&api::create_bunker_uri(&bunker).unwrap()).unwrap(),
    bunker
  );
  assert_eq!(
    api::parse_nostr_connect_uri(&api::create_nostr_connect_uri(&client).unwrap()).unwrap(),
    client
  );
  let session = api::Nbunksec {
    remote: key.clone(),
    client_key: key,
    relays,
    bunker_secret: None,
  };
  let encoded = api::create_nbunksec(&session).unwrap();
  assert_eq!(api::parse_nbunksec(&encoded).unwrap(), session);
  assert_eq!(
    api::encode_nbunksec(&api::decode_nbunksec(&encoded).unwrap()).unwrap(),
    encoded
  );
}
