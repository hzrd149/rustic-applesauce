use std::sync::atomic::AtomicUsize;

use futures_util::poll;
use nostr::{PublicKey, RelayUrl, SecretKey, ToBech32, nips::nip19::Nip19Profile};
use parking_lot::Mutex as SyncMutex;
use serde_json::json;

use super::*;
use crate::{
  Filter,
  rx::{Subject, Termination},
  signers::{
    ExtensionSigner, NostrConnectSigner, NostrConnectSignerOptions, NostrPool, NostrSubscription,
    PasskeyCredentials, PasskeyDerivation, PasskeyRequest, PasskeyResponse, PasskeySigner,
    PrivateKeySigner, ReadonlySigner,
  },
};

fn template(text: &str) -> EventTemplate {
  EventTemplate {
    created_at: 1700000000,
    kind: 1,
    tags: vec![vec!["t".into(), "test".into()]],
    content: text.into(),
  }
}

fn local() -> PrivateKeyAccount {
  PrivateKeyAccount::from_bytes(&[3; 32]).unwrap()
}

fn round_trip(value: &SerializedAccount) -> SerializedAccount {
  serde_json::from_slice(&serde_json::to_vec(value).unwrap()).unwrap()
}

fn signer_payload<T: DeserializeOwned + Serialize>(record: &SerializedAccount) -> T {
  let wire = record.signer.as_ref().unwrap();
  let payload = serde_json::from_value(wire.clone()).unwrap();
  assert_eq!(serde_json::to_value(&payload).unwrap(), *wire);
  payload
}

#[tokio::test]
async fn account_constructor_and_cache_contracts_work_with_erased_signers() {
  #[derive(Default)]
  struct Cache(SyncMutex<std::collections::HashMap<String, String>>);

  #[async_trait]
  impl DecryptionCache for Cache {
    async fn get_content(&self, event: &Event) -> Result<String, SignerError> {
      self
        .0
        .lock()
        .get(&event.id)
        .cloned()
        .ok_or(SignerError::Unavailable)
    }

    async fn set_content(&self, event: &Event, content: &str) -> Result<(), SignerError> {
      self.0.lock().insert(event.id.clone(), content.into());
      Ok(())
    }
  }

  let signer = Arc::new(PrivateKeySigner::new());
  let persisted = signer.clone();
  let constructor: IAccountConstructor = PrivateKeyAccount::ACCOUNT_TYPE;
  assert_eq!(constructor.name, PrivateKeyAccount::TYPE);
  assert!(constructor.plaintext_key);
  let account: IAccount = constructor.create(signer.public_key(), signer, move || {
    Ok(Some(json!({"key":persisted.secret_key_hex()})))
  });
  assert_eq!(account.name(), None);
  account.set_name(Some("local".into()));
  assert_eq!(account.clone().name().as_deref(), Some("local"));
  let record: SerializedAccount = account.to_json().unwrap();
  assert!(serde_json::to_value(&record).unwrap().get("name").is_none());
  let recovered: IAccount = constructor.from_json(&round_trip(&record)).unwrap();
  assert_eq!(recovered.id(), account.id());
  assert_eq!(recovered.pubkey(), account.pubkey());
  assert_eq!(recovered.name(), None);
  let draft: EventTemplate = template("test");
  let event = recovered.sign_event(draft.clone()).await.unwrap();
  assert_eq!(event.kind, draft.kind);
  assert_eq!(event.tags, draft.tags);
  assert_eq!(event.created_at, draft.created_at);
  assert_eq!(event.content, draft.content);
  let cache: Box<dyn DecryptionCache> = Box::<Cache>::default();
  assert_eq!(
    cache.get_content(&event).await,
    Err(SignerError::Unavailable)
  );
  cache.set_content(&event, "plain").await.unwrap();
  assert_eq!(cache.get_content(&event).await.unwrap(), "plain");
}

#[tokio::test]
async fn account_private_key_encodings_and_persistence_match_nsec() {
  let key = SecretKey::from_slice(&[3; 32]).unwrap();
  let hex = key.to_secret_hex();
  let from_bytes = local();
  let pubkey = from_bytes.pubkey().to_owned();
  assert_eq!(
    pubkey,
    "531fe6068134503d2723133227c867ac8fa6c83c537e9a44c3c5bdbdcb1fe337"
  );
  for input in [hex.clone(), key.to_bech32().unwrap()] {
    let account = SimpleAccount::from_key(&input).unwrap();
    assert_eq!(account.pubkey(), pubkey);
    assert_eq!(account.signer().public_key(), pubkey);
    assert_eq!(account.account_type(), "nsec");
    assert_eq!(PrivateKeyAccount::TYPE, account.account_type());
    assert_eq!(PrivateKeyAccount::PLAINTEXT_KEY, account.plaintext_key());
    assert!(account.plaintext_key());
    assert_eq!(account.id().len(), 8);
    assert_eq!(account.get_known_public_key().unwrap(), pubkey);
    assert!(verify_event(
      &account.sign_event(template("hello")).await.unwrap()
    ));
  }
  assert!(PrivateKeyAccount::from_bytes(&[]).is_err());
  assert!(PrivateKeyAccount::from_key("bad").is_err());
  let generated = PrivateKeyAccount::generate_new();
  assert_ne!(
    generated.pubkey(),
    PrivateKeyAccount::generate_new().pubkey()
  );
  assert_ne!(generated.id(), from_bytes.id());
  assert_eq!(generated.signer().secret_key_hex().len(), 64);
  assert_eq!(
    generated.get_public_key().await.unwrap(),
    generated.pubkey()
  );
  #[derive(Debug, Serialize, Deserialize, PartialEq)]
  struct Profile {
    name: String,
  }
  let profile = Profile {
    name: "Generated".into(),
  };
  assert_eq!(generated.metadata_as::<Profile>().unwrap(), None);
  generated.set_typed_metadata(&profile).unwrap();
  assert_eq!(generated.metadata_as::<Profile>().unwrap(), Some(profile));
  assert_eq!(
    generated.metadata_as::<u32>(),
    Err(AccountError::InvalidData)
  );
  let mut map = std::collections::BTreeMap::new();
  generated.set_typed_metadata(&map).unwrap();
  map.insert((1, 2), 1);
  assert_eq!(
    generated.set_typed_metadata(&map),
    Err(AccountError::InvalidData)
  );
  assert_eq!(generated.metadata(), Some(json!({})));

  let account = from_bytes.with_id("private");
  for metadata in [
    None,
    Some(json!({"name":"personal", "secret":"hidden"})),
    Some(json!(false)),
  ] {
    account.set_metadata(metadata.clone());
    let saved = account.to_json().unwrap();
    assert_eq!(saved.signer.as_ref().unwrap(), &json!({"key":hex}));
    assert_eq!(
      signer_payload::<PrivateKeyAccountSignerData>(&saved).key,
      hex
    );
    assert_eq!(saved.metadata, metadata);
    assert_eq!(saved.id, "private");
    assert_eq!(saved.pubkey, pubkey);
    assert_eq!(saved.account_type, "nsec");
    let wire = serde_json::to_value(&saved).unwrap();
    assert_eq!(wire["type"], "nsec");
    assert_eq!(wire.get("metadata"), metadata.as_ref());
    let restored = PrivateKeyAccount::from_json(&round_trip(&saved)).unwrap();
    assert_eq!(restored.to_json().unwrap(), saved);
    assert_eq!(restored.signer().secret_key_hex(), hex);
    let diagnostics = format!("{account:?} {saved:?}");
    assert!(!diagnostics.contains("hidden"));
    assert!(!diagnostics.contains(&hex));
  }
  let mut saved = account.to_json().unwrap();
  saved.id.clear();
  assert_eq!(PrivateKeyAccount::from_json(&saved).unwrap().id().len(), 8);
  saved.account_type = "readonly".into();
  assert_eq!(
    PrivateKeyAccount::from_json(&saved).unwrap_err(),
    AccountError::InvalidData
  );
  saved.account_type = "nsec".into();
  saved.pubkey = generated.pubkey().to_owned();
  assert_eq!(
    PrivateKeyAccount::from_json(&saved).unwrap_err(),
    AccountError::InvalidData
  );
  for malformed in [
    None,
    Some(json!({})),
    Some(json!({"key":123})),
    Some(json!({"key":""})),
  ] {
    saved.signer = malformed;
    assert_eq!(
      PrivateKeyAccount::from_json(&saved).unwrap_err(),
      AccountError::InvalidData
    );
  }
}

#[tokio::test]
async fn account_readonly_normalizes_npub_and_nprofile_and_rejects_signing() {
  let pk = PublicKey::from_hex(local().pubkey()).unwrap();
  let profile = Nip19Profile::new(pk, [RelayUrl::parse("wss://relay.example.com/").unwrap()])
    .to_bech32()
    .unwrap();
  for input in [
    pk.to_hex(),
    pk.to_hex().to_uppercase(),
    pk.to_bech32().unwrap(),
    profile,
  ] {
    let account = ReadonlyAccount::from_pubkey(&input)
      .unwrap()
      .with_id("read");
    assert_eq!(account.pubkey(), pk.to_hex());
    assert_eq!(account.get_public_key().await.unwrap(), pk.to_hex());
    assert_eq!(
      account.signer().get_public_key().await.unwrap(),
      pk.to_hex()
    );
    assert_eq!(account.account_type(), ReadonlyAccount::TYPE);
    assert!(!account.supports_nip04());
    assert!(!account.supports_nip44());
    assert_eq!(
      account.nip04_encrypt("", "").await,
      Err(SignerError::Unsupported)
    );
    assert_eq!(
      account.nip44_decrypt("", "").await,
      Err(SignerError::Unsupported)
    );
    for metadata in [None, Some(json!({"name":"read"}))] {
      account.set_metadata(metadata);
      let saved = account.to_json().unwrap();
      assert_eq!(saved.signer, None);
      assert_eq!(saved.account_type, "readonly");
      assert!(
        serde_json::to_value(&saved)
          .unwrap()
          .get("signer")
          .is_none()
      );
      let restored = ReadonlyAccount::from_json(&round_trip(&saved)).unwrap();
      assert_eq!(restored.to_json().unwrap(), saved);
      assert_eq!(restored.get_public_key().await.unwrap(), pk.to_hex());
      assert_eq!(
        restored.sign_event(template("denied")).await,
        Err(SignerError::Unsupported)
      );
    }
  }
  for bad in [
    "invalid-hex",
    "",
    "123",
    "npub1invalid",
    "npub",
    "nprofile1invalid",
    "nprofile",
  ] {
    assert_eq!(
      ReadonlyAccount::from_pubkey(bad).unwrap_err(),
      SignerError::InvalidPublicKey
    );
  }
  for bad in [
    json!({"type":"readonly","pubkey":null}),
    json!({"type":"readonly"}),
  ] {
    assert!(serde_json::from_value::<SerializedAccount>(bad).is_err());
  }
}

#[tokio::test]
async fn account_seed_words_restore_only_the_derived_key() {
  let words = "leader monkey parrot ring guide accident before fence cannon height naive bean";
  let account = SeedWordsAccount::from_words(words, 0, None).unwrap();
  assert_eq!(account.account_type(), "seed-words");
  assert_eq!(account.account_type(), SeedWordsAccount::TYPE);
  assert_eq!(SeedWordsAccount::PLAINTEXT_KEY, account.plaintext_key());
  assert!(account.plaintext_key());
  assert_eq!(
    account.get_public_key().await.unwrap(),
    "17162c921dc4d2518f9a101db33695df1afb56ab82f5ff3e5da6eec3ca5cd917"
  );
  assert!(verify_event(
    &account.sign_event(template("test")).await.unwrap()
  ));
  let other = SeedWordsAccount::from_words(words, 1, Some("test"))
    .unwrap()
    .with_id("seed");
  assert_eq!(
    other.pubkey(),
    "4aa14ebd8b4ca514ea846f009c492615d8d0e46f405e53d08cd0db7c305ec917"
  );
  assert_ne!(account.pubkey(), other.pubkey());
  other.set_metadata(Some(json!({"name":"seed-account"})));
  let saved = round_trip(&other.to_json().unwrap());
  assert_eq!(
    signer_payload::<SeedWordsAccountSignerData>(&saved).key,
    other.signer().secret_key_hex()
  );
  assert_eq!(
    saved.signer,
    Some(json!({"key":other.signer().secret_key_hex()}))
  );
  assert!(!serde_json::to_string(&saved).unwrap().contains(words));
  let restored = SeedWordsAccount::from_json(&saved).unwrap();
  assert_eq!(restored.to_json().unwrap(), saved);
  assert_eq!(restored.get_public_key().await.unwrap(), other.pubkey());

  let manager = AccountManager::new();
  manager
    .register_type(SeedWordsAccount::ACCOUNT_TYPE)
    .unwrap();
  manager
    .from_json(std::slice::from_ref(&saved), false)
    .unwrap();
  assert_eq!(
    manager.get_account("seed").unwrap().account_type(),
    "seed-words"
  );
  manager.set_persist_plaintext_keys(false);
  assert!(manager.to_json(false).unwrap().is_empty());
  assert_eq!(
    SeedWordsAccount::from_words("invalid", 0, None).unwrap_err(),
    SignerError::InvalidMnemonic
  );
  let broken = SerializedAccount {
    signer: Some(json!({"key":"invalid"})),
    ..saved
  };
  assert_eq!(
    SeedWordsAccount::from_json(&broken).unwrap_err(),
    AccountError::Signer(SignerError::InvalidPrivateKey)
  );
}

#[tokio::test]
async fn account_password_prompt_unlocks_once_and_serializes_only_ncryptsec() {
  let key = local();
  let empty = PasswordAccount::new(key.pubkey(), PasswordSigner::new());
  assert_eq!(empty.account_type(), "ncryptsec");
  assert_eq!(empty.account_type(), PasswordAccount::TYPE);
  assert!(!empty.unlocked());
  assert_eq!(empty.to_json(), Err(AccountError::NotSerializable));
  assert_eq!(empty.unlock(None).await, Err(SignerError::Locked));
  assert!(PasswordAccount::from_ncryptsec(key.pubkey(), "invalid").is_err());

  let signer = PasswordSigner::from_private_key(&key.signer().secret_key_hex(), "test-password")
    .await
    .unwrap();
  let encrypted = signer.ncryptsec().unwrap();
  let account = PasswordAccount::new(key.pubkey(), signer);
  assert!(account.unlocked());
  assert_eq!(account.to_json().unwrap().metadata, None);
  assert_eq!(
    PasswordAccount::from_json(&account.to_json().unwrap())
      .unwrap()
      .metadata(),
    None
  );
  account.set_metadata(Some(json!({"name":"secure"})));
  let saved = account.to_json().unwrap();
  assert_eq!(saved.signer, Some(json!({"ncryptsec": encrypted})));
  assert_eq!(
    signer_payload::<PasswordAccountSignerData>(&saved).ncryptsec,
    encrypted
  );
  let restored = PasswordAccount::from_json(&round_trip(&saved)).unwrap();
  assert!(!restored.unlocked());
  assert_eq!(restored.to_json().unwrap(), saved);
  assert_eq!(restored.get_known_public_key().unwrap(), key.pubkey());
  assert_eq!(restored.get_public_key().await, Err(SignerError::Locked));
  assert_eq!(
    restored.unlock(Some("wrong")).await,
    Err(SignerError::Decryption)
  );
  restored.unlock(Some("test-password")).await.unwrap();
  assert!(restored.unlocked());
  assert_eq!(restored.get_public_key().await.unwrap(), key.pubkey());
  let prompted = PasswordAccount::from_ncryptsec(key.pubkey(), &encrypted).unwrap();
  let erased: BaseAccount = (&prompted).into();
  assert_eq!(erased.get_public_key().await, Err(SignerError::Locked));
  prompted
    .set_typed_metadata(&json!({"name":"typed"}))
    .unwrap();
  assert_eq!(prompted.metadata().unwrap()["name"], "typed");
  prompted.set_password_prompt(Some(Arc::new(|_| {
    Box::pin(async { Err(SignerError::Rejected) })
  })));
  assert_eq!(prompted.unlock(None).await, Err(SignerError::Rejected));
  assert!(!prompted.unlocked());
  let calls = Arc::new(AtomicUsize::new(0));
  let captures = calls.clone();
  let expected = prompted.id().to_owned();
  prompted.set_password_prompt(Some(Arc::new(move |account| {
    assert_eq!(account.id(), expected);
    captures.fetch_add(1, Ordering::SeqCst);
    Box::pin(async { Ok("test-password".into()) })
  })));
  let manager = AccountManager::new();
  manager.add_account(&prompted);
  manager.set_active(&prompted).unwrap();
  let proxy = manager.signer();
  let (key_result, event) = tokio::join!(
    proxy.get_public_key(),
    proxy.sign_event(template("unlocked"))
  );
  assert_eq!(key_result.unwrap(), key.pubkey());
  assert!(verify_event(&event.unwrap()));
  assert!(prompted.unlocked());
  assert_eq!(calls.load(Ordering::SeqCst), 1);
  let services = AccountServices {
    password_prompt: Some(Arc::new(|_| Box::pin(async { Ok("test-password".into()) }))),
    ..Default::default()
  };
  let loaded = PasswordAccount::from_json_with(&saved, &services).unwrap();
  loaded.unlock(Some("")).await.unwrap();
  assert!(loaded.unlocked());
}

struct GateSigner {
  local: PrivateKeySigner,
  order: SyncMutex<Vec<String>>,
  gate: Semaphore,
}

#[async_trait]
impl Signer for GateSigner {
  async fn get_public_key(&self) -> Result<String, SignerError> {
    self.order.lock().push("key".into());
    self.gate.acquire().await.unwrap().forget();
    Ok(self.local.public_key())
  }

  async fn sign_event(&self, draft: EventTemplate) -> Result<Event, SignerError> {
    self.order.lock().push(draft.content.clone());
    self.gate.acquire().await.unwrap().forget();
    if draft.content == "reject" {
      return Err(SignerError::Rejected);
    }
    self.local.sign_event(draft).await
  }
}

fn gate_account() -> (Arc<GateSigner>, BaseAccount) {
  let gate = Arc::new(GateSigner {
    local: PrivateKeySigner::new(),
    order: SyncMutex::new(Vec::new()),
    gate: Semaphore::new(0),
  });
  let account = BaseAccount::new(gate.local.public_key(), gate.clone());
  (gate, account)
}

#[tokio::test]
async fn account_signer_serializes_fifo_and_recovers_on_rejection_or_drop() {
  let (gate, account) = gate_account();
  assert_eq!(account.to_json(), Err(AccountError::NotSerializable));
  let copy = account.clone();
  let mut first = account.sign_event(template("reject"));
  let mut second = copy.sign_event(template("second"));
  let mut third = copy.sign_event(template("third"));
  assert_eq!(account.queue_length(), 0);
  assert!(poll!(&mut first).is_pending());
  assert!(poll!(&mut second).is_pending());
  assert!(poll!(&mut third).is_pending());
  assert_eq!(&*gate.order.lock(), &["reject"]);
  assert_eq!(account.queue_length(), 3);
  gate.gate.add_permits(1);
  assert_eq!(first.await, Err(SignerError::Rejected));
  assert!(poll!(&mut second).is_pending());
  assert_eq!(&*gate.order.lock(), &["reject", "second"]);
  drop(second);
  gate.gate.add_permits(1);
  assert_eq!(third.await.unwrap().content, "third");
  assert_eq!(&*gate.order.lock(), &["reject", "second", "third"]);
  assert_eq!(account.queue_length(), 0);
  assert_eq!(account.shared.abort.read().receiver_count(), 0);
  account.set_disable_queue(true);
  let mut a = account.get_public_key();
  let mut b = copy.get_public_key();
  assert!(poll!(&mut a).is_pending());
  assert!(poll!(&mut b).is_pending());
  assert_eq!(gate.order.lock().len(), 5);
  assert_eq!(account.queue_length(), 0);
  gate.gate.add_permits(2);
  assert_eq!(a.await, b.await);
}

#[tokio::test]
async fn account_abort_rejects_only_pending_requests_and_limits_backlog() {
  let (gate, account) = gate_account();
  let mut first = account.get_public_key();
  assert!(poll!(&mut first).is_pending());
  let mut pending = Vec::new();
  for _ in 1..ACCOUNT_QUEUE_CAPACITY {
    let mut op = account.get_public_key();
    assert!(poll!(&mut op).is_pending());
    pending.push(op);
  }
  assert_eq!(account.queue_length(), ACCOUNT_QUEUE_CAPACITY);
  assert_eq!(account.get_public_key().await, Err(SignerError::QueueFull));
  account.abort_queue();
  account.abort_queue_with(SignerError::Rejected);
  for op in pending {
    assert_eq!(op.await, Err(SignerError::Aborted));
  }
  assert_eq!(account.queue_length(), 1);
  assert_eq!(gate.order.lock().len(), 1);
  let mut later = account.get_public_key();
  assert!(poll!(&mut later).is_pending());
  account.abort_queue_with(SignerError::Rejected);
  assert_eq!(later.await, Err(SignerError::Rejected));
  gate.gate.add_permits(2);
  assert_eq!(first.await.unwrap(), account.pubkey());
  assert_eq!(account.get_public_key().await.unwrap(), account.pubkey());
  assert_eq!(account.queue_length(), 0);
  assert_eq!(account.shared.abort.read().receiver_count(), 0);
}

struct TamperingSigner {
  key: PrivateKeySigner,
  mutation: fn(&mut Event),
}

#[async_trait]
impl Signer for TamperingSigner {
  async fn get_public_key(&self) -> Result<String, SignerError> {
    Ok(self.key.public_key())
  }

  async fn sign_event(&self, template: EventTemplate) -> Result<Event, SignerError> {
    let mut event = self.key.sign_event(template).await?;
    (self.mutation)(&mut event);
    Ok(event)
  }
}

#[tokio::test]
async fn account_rejects_changed_identity_template_id_or_signature() {
  let key = PrivateKeySigner::new();
  let wrong = BaseAccount::new(local().pubkey(), Arc::new(key.clone()));
  assert_eq!(wrong.get_public_key().await, Err(SignerMismatchError));
  assert_eq!(
    wrong.sign_event(template("x")).await,
    Err(SignerMismatchError)
  );
  let mutations: [fn(&mut Event); 6] = [
    |event| event.kind += 1,
    |event| event.created_at += 1,
    |event| event.tags.clear(),
    |event| event.content.push('!'),
    |event| event.id.clear(),
    |event| event.sig.clear(),
  ];
  for mutation in mutations {
    let account = BaseAccount::new(
      key.public_key(),
      Arc::new(TamperingSigner {
        key: key.clone(),
        mutation,
      }),
    );
    assert_eq!(account.get_public_key().await.unwrap(), key.public_key());
    assert_eq!(
      account.sign_event(template("check")).await,
      Err(SignerMismatchError)
    );
  }
}

#[test]
fn account_manager_keeps_ordered_identity_and_replays_updates_without_locking_callbacks() {
  let manager = AccountManager::default();
  let signer = manager.signer();
  let active = Arc::new(SyncMutex::new(Vec::new()));
  let captured = active.clone();
  let _active = manager.active_stream().subscribe_with_callback(
    move |account| captured.lock().push(account.map(|a| a.id().to_owned())),
    |_| {},
  );
  let snapshots = Arc::new(SyncMutex::new(Vec::new()));
  let captured = snapshots.clone();
  let nested = manager.clone();
  let _accounts = manager.accounts_stream().subscribe_with_callback(
    move |accounts| {
      let ids = accounts
        .iter()
        .map(|a| a.id().to_owned())
        .collect::<Vec<_>>();
      if ids == ["first"] {
        nested.set_active("first").unwrap();
        assert_eq!(
          signer.get_known_public_key().as_deref(),
          Some(accounts[0].pubkey())
        );
      }
      captured.lock().push(ids);
    },
    |_| {},
  );
  let first = local().with_id("first");
  let second = ReadonlyAccount::from_pubkey(first.pubkey())
    .unwrap()
    .with_id("second");
  let duplicate = local().with_id("first");
  let other = PrivateKeyAccount::generate_new().with_id("other");
  assert!(manager.active().is_none());
  assert_eq!(manager.set_active("missing"), Err(AccountError::NotFound));
  assert_eq!(
    manager.set_account_metadata("missing", json!("name")),
    Err(AccountError::NotFound)
  );
  assert_eq!(
    manager.get_account_metadata("missing"),
    Err(AccountError::NotFound)
  );
  assert_eq!(
    manager.clear_account_metadata("missing"),
    Err(AccountError::NotFound)
  );
  assert_eq!(manager.disable_queue(), None);
  manager.set_disable_queue(Some(true));
  assert_eq!(manager.disable_queue(), Some(true));
  assert!(manager.add_account(&first));
  assert!(first.disable_queue());
  assert_eq!(manager.get_active().unwrap().id(), first.id());
  assert!(!manager.add_account(&duplicate));
  assert!(manager.get_account(&duplicate).is_none());
  assert!(manager.get_account(&first).is_some());
  assert!(manager.get_account(&String::from("first")).is_some());
  assert_eq!(manager.set_active(&duplicate), Err(AccountError::NotFound));
  manager.set_active(&first).unwrap();
  manager.set_disable_queue(None);
  assert!(manager.add_account(&second));
  assert!(!second.disable_queue());
  assert_eq!(manager.accounts().len(), 2);
  assert_eq!(
    manager.get_account_for_pubkey(first.pubkey()).unwrap().id(),
    "first"
  );
  assert_eq!(manager.get_accounts_for_pubkey(first.pubkey()).len(), 2);
  assert!(manager.get_accounts_for_pubkey(other.pubkey()).is_empty());
  assert!(manager.get_account_for_pubkey(other.pubkey()).is_none());

  let meta = Arc::new(SyncMutex::new(Vec::new()));
  let capture = meta.clone();
  let _meta = first
    .metadata_stream()
    .subscribe_with_callback(move |value| capture.lock().push(value), |_| {});
  let name = json!({"name":"primary"});
  manager.set_account_metadata(&first, name.clone()).unwrap();
  assert_eq!(
    manager.get_account_metadata("first").unwrap(),
    Some(name.clone())
  );
  assert_eq!(first.metadata(), Some(name.clone()));
  manager.clear_account_metadata("first").unwrap();
  assert_eq!(&*meta.lock(), &[None, Some(name), None]);
  manager.replace_account_preserving_active("first", &other);
  assert_eq!(manager.active().unwrap().id(), "other");
  assert!(manager.get_account("first").is_none());
  manager.replace_account_preserving_active("second", &other);
  assert_eq!(manager.accounts().len(), 1);
  assert_eq!(manager.active().unwrap().id(), "other");
  manager.clear_active();
  assert!(manager.active().is_none());
  manager.set_active("other").unwrap();
  let late = Arc::new(SyncMutex::new(None));
  let capture = late.clone();
  let _late = manager
    .active_stream()
    .subscribe_with_callback(move |a| *capture.lock() = a, |_| {});
  assert_eq!(late.lock().as_ref().unwrap().id(), "other");
  assert!(!manager.remove_account("missing"));
  assert!(manager.add_account(&second));
  assert!(manager.remove_account("second"));
  assert_eq!(manager.active().unwrap().id(), "other");
  assert!(manager.remove_account("other"));
  assert!(manager.active().is_none());
  assert_eq!(
    active
      .lock()
      .iter()
      .map(Option::as_deref)
      .collect::<Vec<_>>(),
    [
      None,
      Some("first"),
      Some("other"),
      None,
      Some("other"),
      None
    ]
  );
  assert_eq!(
    snapshots
      .lock()
      .iter()
      .map(|v| v.iter().map(String::as_str).collect::<Vec<_>>())
      .collect::<Vec<_>>(),
    [
      vec![],
      vec!["first"],
      vec!["first", "second"],
      vec!["second", "other"],
      vec!["other"],
      vec!["other"],
      vec!["other", "second"],
      vec!["other"],
      vec![]
    ]
  );
}

#[test]
fn account_reentrant_selection_replays_each_change_before_the_membership_callback_returns() {
  let manager = AccountManager::new();
  let signer = manager.signer();
  let active = Arc::new(SyncMutex::new(Vec::new()));
  let updates = active.clone();
  let _selection = manager.active_stream().subscribe_with_callback(
    move |account| updates.lock().push(account.map(|a| a.id().to_owned())),
    drop,
  );
  let nested = manager.clone();
  let observed = active.clone();
  let _membership = manager.accounts_stream().subscribe_with_callback(
    move |accounts| {
      if let Some(last) = accounts.last() {
        nested.set_active(last).unwrap();
        assert_eq!(
          signer.get_known_public_key().as_deref(),
          Some(last.pubkey())
        );
        assert_eq!(observed.lock().last().unwrap().as_deref(), Some(last.id()));
        if accounts.len() == 2 {
          nested.clear_active();
          assert!(signer.get_known_public_key().is_none());
          assert_eq!(observed.lock().last(), Some(&None));
        }
      }
    },
    drop,
  );
  manager.add_account(local().with_id("first"));
  manager.add_account(PrivateKeyAccount::generate_new().with_id("second"));
  assert_eq!(
    *active.lock(),
    [
      None,
      Some("first".to_owned()),
      Some("second".to_owned()),
      None
    ]
  );
}

#[test]
fn account_proxy_cannot_use_a_signer_cleared_during_an_active_notification() {
  let manager = AccountManager::new();
  manager.add_account(local().with_id("first"));
  let proxy = manager.signer();
  let nested = manager.clone();
  let _subscriber = manager.active_stream().subscribe_with_callback(
    move |account| {
      if account.is_some() {
        nested.clear_active();
        assert!(proxy.get_known_public_key().is_none());
      }
    },
    drop,
  );
  manager.set_active("first").unwrap();
  assert!(manager.active().is_none());
}

#[test]
fn account_replacement_matches_pinned_rxjs_removal_and_activation_order() {
  let first = local().with_id("first");
  let other = ReadonlyAccount::from_pubkey(first.pubkey())
    .unwrap()
    .with_id("other");
  let duplicate = ReadonlyAccount::from_pubkey(first.pubkey())
    .unwrap()
    .with_id("other");
  let third = ReadonlyAccount::from_pubkey(first.pubkey())
    .unwrap()
    .with_id("third");
  let manager = AccountManager::new();
  let trace = Arc::new(SyncMutex::new(Vec::new()));
  let capture = trace.clone();
  let observed_active = Arc::new(SyncMutex::new(Vec::new()));
  let capture_active = observed_active.clone();
  let observed = manager.clone();
  let _membership = manager.accounts_stream().subscribe_with_callback(
    move |accounts| {
      let ids = accounts.iter().map(|a| a.id()).collect::<Vec<_>>();
      capture_active.lock().push(json!(
        observed.active().as_ref().map(|account| account.id())
      ));
      capture.lock().push(json!(["accounts", ids]));
    },
    drop,
  );
  let capture = trace.clone();
  let _active = manager.active_stream().subscribe_with_callback(
    move |active| {
      capture
        .lock()
        .push(json!(["active", active.as_ref().map(|a| a.id())]));
    },
    drop,
  );

  manager.add_account(&first);
  manager.set_active(&first).unwrap();
  manager.replace_account("first", &other).unwrap();
  assert!(manager.active().is_none());
  manager.set_active(&other).unwrap();
  manager.add_account(&third);
  manager.replace_account("third", &other).unwrap();
  assert!(!manager.remove_account("missing"));
  assert_eq!(
    manager.replace_account("missing", &duplicate),
    Err(AccountError::NotFound)
  );
  manager.replace_account(&other, &other).unwrap();
  // Recorded using applesauce-accounts 7.2.0 at 040025bb.
  assert_eq!(
    Value::Array(observed_active.lock().clone()),
    json!([
      null, null, "first", "first", "other", "other", "other", "other"
    ])
  );
  assert_eq!(
    Value::Array(trace.lock().clone()),
    json!([
      ["accounts", []],
      ["active", null],
      ["accounts", ["first"]],
      ["active", "first"],
      ["accounts", ["first", "other"]],
      ["accounts", ["other"]],
      ["active", null],
      ["active", "other"],
      ["accounts", ["other", "third"]],
      ["accounts", ["other"]],
      ["accounts", ["other"]],
      ["accounts", []],
      ["active", null]
    ])
  );
  assert!(manager.accounts().is_empty());
  assert!(manager.active().is_none());
}

#[test]
fn account_manager_registration_import_and_plaintext_policy_match_wire_data() {
  let account = local().with_id("custom-id");
  let reader = ReadonlyAccount::from_pubkey(account.pubkey())
    .unwrap()
    .with_id("reader");
  let manager = AccountManager::new();
  assert!(manager.persist_plaintext_keys());
  assert!(manager.types().is_empty());
  assert!(manager.add_account(&account));
  manager
    .set_account_metadata("custom-id", json!({"name":"testing"}))
    .unwrap();
  assert!(manager.add_account(&reader));
  let saved = manager.to_json(false).unwrap();
  assert_eq!(
    saved,
    [account.to_json().unwrap(), reader.to_json().unwrap()]
  );
  assert_eq!(saved[0].metadata, Some(json!({"name":"testing"})));
  let imported = AccountManager::new();
  assert_eq!(
    imported.from_json(&saved, false),
    Err(AccountError::UnknownType)
  );
  imported.from_json(&saved, true).unwrap();
  assert!(imported.accounts().is_empty());
  assert_eq!(
    imported.register_type(AccountType {
      name: "",
      ..PrivateKeyAccount::ACCOUNT_TYPE
    }),
    Err(AccountError::MissingType)
  );
  register_common_account_types(&imported).unwrap();
  assert_eq!(
    register_common_account_types(&imported),
    Err(AccountError::DuplicateType)
  );
  assert_eq!(imported.types().len(), 5);
  assert_eq!(
    imported.register_type(PrivateKeyAccount::ACCOUNT_TYPE),
    Err(AccountError::DuplicateType)
  );
  assert!(imported.unregister_type("nsec"));
  assert!(!imported.unregister_type("nsec"));
  imported
    .register_type(PrivateKeyAccount::ACCOUNT_TYPE)
    .unwrap();
  imported.from_json(&saved, false).unwrap();
  assert_eq!(imported.to_json(false).unwrap(), saved);
  assert_eq!(
    imported.get_account_metadata("custom-id").unwrap(),
    saved[0].metadata
  );
  assert_eq!(
    imported
      .get_account_for_pubkey(account.pubkey())
      .unwrap()
      .id(),
    "custom-id"
  );
  imported.from_json(&saved, false).unwrap();
  assert_eq!(imported.accounts().len(), 2);
  assert_eq!(
    AccountManager::deserialize(&[], &saved[0]).unwrap_err(),
    AccountError::UnknownType
  );
  let decoded = AccountManager::deserialize(&[PrivateKeyAccount::ACCOUNT_TYPE], &saved[0]).unwrap();
  assert_eq!(decoded.to_json().unwrap(), saved[0]);
  manager.set_persist_plaintext_keys(false);
  assert!(!manager.persist_plaintext_keys());
  assert_eq!(manager.to_json(false).unwrap(), [saved[1].clone()]);
  let filtered = AccountManager::new();
  register_common_account_types(&filtered).unwrap();
  filtered.set_persist_plaintext_keys(false);
  filtered.from_json(&saved, false).unwrap();
  assert!(filtered.get_account("custom-id").is_none());
  assert_eq!(filtered.accounts().len(), 1);
  let broken = SerializedAccount {
    signer: None,
    ..saved[0].clone()
  };
  imported
    .from_json(std::slice::from_ref(&broken), true)
    .unwrap();
  assert_eq!(
    imported.from_json(&[broken], false),
    Err(AccountError::InvalidData)
  );
  let transient = BaseAccount::new(account.pubkey(), account.signer().clone());
  filtered.add_account(transient);
  assert_eq!(filtered.to_json(false), Err(AccountError::NotSerializable));
  assert_eq!(filtered.to_json(true).unwrap(), [saved[1].clone()]);
}

#[test]
fn account_manager_custom_types_restore_after_registration() {
  let manager = AccountManager::new();
  let descriptor = AccountType {
    name: "test",
    plaintext_key: false,
    restore: |data, _| {
      BaseAccount::custom(
        &data.pubkey,
        Arc::new(ReadonlySigner::new(&data.pubkey)?),
        "test",
        false,
        || Ok(Some(json!({"adapter":"local"}))),
      )
      .load_common_fields(data)
    },
  };
  manager.register_type(descriptor).unwrap();
  let record = SerializedAccount {
    id: "custom".into(),
    account_type: "test".into(),
    pubkey: local().pubkey().to_owned(),
    metadata: Some(json!(["a", "b"])),
    signer: Some(json!({"adapter":"local"})),
  };
  manager
    .from_json(std::slice::from_ref(&record), false)
    .unwrap();
  assert_eq!(manager.to_json(false).unwrap(), [record]);
}

#[test]
fn account_manager_releases_a_duplicate_host_signer_outside_the_state_lock() {
  struct HostCleanup {
    manager: AccountManager,
    observed: Arc<AtomicUsize>,
  }
  impl Drop for HostCleanup {
    fn drop(&mut self) {
      self
        .observed
        .store(self.manager.accounts().len(), Ordering::SeqCst);
    }
  }
  let first = local().with_id("duplicate");
  let manager = AccountManager::new();
  manager.add_account(&first);
  let observed = Arc::new(AtomicUsize::new(0));
  let cleanup = HostCleanup {
    manager: manager.clone(),
    observed: observed.clone(),
  };
  let incoming = BaseAccount::custom(
    first.pubkey(),
    first.signer().clone(),
    "test",
    false,
    move || {
      let _capture = &cleanup;
      Ok(None)
    },
  )
  .with_id("duplicate");
  assert_eq!(incoming.to_json().unwrap().signer, None);
  assert!(!manager.add_account(incoming));
  assert_eq!(observed.load(Ordering::SeqCst), 1);
}

#[test]
fn account_manager_concurrent_mutations_leave_a_current_replay() {
  let manager = AccountManager::new();
  let key = local();
  std::thread::scope(|scope| {
    for index in 0..8 {
      let copy = manager.clone();
      let account = key.clone().with_id(index.to_string());
      scope.spawn(move || {
        assert!(copy.add_account(&account));
        assert!(!copy.add_account(account));
      });
    }
  });
  let captured = Arc::new(SyncMutex::new(Vec::new()));
  let reader = captured.clone();
  let _subscription = manager
    .accounts_stream()
    .subscribe_with_callback(move |accounts| *reader.lock() = accounts, |_| {});
  assert_eq!(manager.accounts().len(), 8);
  assert_eq!(
    captured
      .lock()
      .iter()
      .map(|a| a.id().to_owned())
      .collect::<Vec<_>>(),
    manager
      .accounts()
      .iter()
      .map(|a| a.id().to_owned())
      .collect::<Vec<_>>()
  );
}

#[tokio::test]
async fn account_proxy_follows_active_identity_and_routes_both_encryption_methods() {
  let manager = AccountManager::new();
  let proxy = manager.signer();
  let first = local();
  let other = PrivateKeyAccount::generate_new();
  let reader = ReadonlyAccount::from_pubkey(first.pubkey()).unwrap();
  manager.add_account(&first);
  manager.add_account(&other);
  manager.add_account(&reader);
  assert_eq!(proxy.get_known_public_key(), None);
  assert_eq!(proxy.nip04().err(), Some(SignerError::NoActiveAccount));
  assert_eq!(proxy.nip44().err(), Some(SignerError::NoActiveAccount));
  assert_eq!(
    proxy.get_public_key().await,
    Err(SignerError::NoActiveAccount)
  );
  manager.set_active(&first).unwrap();
  assert_eq!(proxy.get_public_key().await.unwrap(), first.pubkey());
  assert!(proxy.supports_nip04());
  assert!(proxy.supports_nip44());
  let text = "こんにちは";
  let first04 = proxy.nip04().unwrap();
  let first44 = proxy.nip44().unwrap();
  let direct04 = proxy.nip04_encrypt(other.pubkey(), text).await.unwrap();
  let direct44 = proxy.nip44_encrypt(other.pubkey(), text).await.unwrap();
  assert_eq!(
    proxy.sign_event(template("hello")).await.unwrap().pubkey,
    first.pubkey()
  );
  manager.set_active(&other).unwrap();
  assert_eq!(proxy.get_known_public_key().unwrap(), other.pubkey());
  let encrypted04 = first04.encrypt(other.pubkey(), text).await.unwrap();
  let encrypted44 = first44.encrypt(other.pubkey(), text).await.unwrap();
  assert_eq!(
    proxy
      .nip04_decrypt(first.pubkey(), &direct04)
      .await
      .unwrap(),
    text
  );
  assert_eq!(
    proxy
      .nip44_decrypt(first.pubkey(), &direct44)
      .await
      .unwrap(),
    text
  );
  assert_eq!(
    proxy
      .nip04()
      .unwrap()
      .decrypt(first.pubkey(), &encrypted04)
      .await
      .unwrap(),
    text
  );
  assert_eq!(
    proxy
      .nip44()
      .unwrap()
      .decrypt(first.pubkey(), &encrypted44)
      .await
      .unwrap(),
    text
  );
  manager.set_active(&reader).unwrap();
  assert!(!proxy.supports_nip04());
  assert!(!proxy.supports_nip44());
  assert_eq!(proxy.nip04().err(), Some(SignerError::Unsupported));
  assert_eq!(proxy.nip44().err(), Some(SignerError::Unsupported));
  assert_eq!(
    proxy.nip44_encrypt(first.pubkey(), text).await,
    Err(SignerError::Unsupported)
  );
  manager.remove_account(&reader);
  assert_eq!(proxy.get_known_public_key(), None);
  assert_eq!(
    proxy.sign_event(template("x")).await,
    Err(SignerError::NoActiveAccount)
  );
}

#[tokio::test]
async fn account_proxy_outlives_the_manager_without_retaining_inactive_credentials() {
  let first = local();
  let second = PrivateKeyAccount::generate_new();
  let inactive = Arc::downgrade(first.signer());
  let active = Arc::downgrade(second.signer());
  let pk = second.pubkey().to_owned();
  let manager = AccountManager::new();
  let proxy = manager.signer();
  manager.add_account(first.with_id("first"));
  manager.add_account(second.with_id("second"));
  manager.set_active("first").unwrap();
  manager.set_active("second").unwrap();
  drop(manager);
  assert!(inactive.upgrade().is_none());
  assert_eq!(proxy.get_public_key().await.unwrap(), pk);
  drop(proxy);
  assert!(active.upgrade().is_none());
}

#[tokio::test]
async fn account_proxy_retains_only_the_current_signer_until_its_last_clone_drops() {
  let mut upstream = Subject::<Option<Arc<dyn Signer>>>::shared();
  let proxy = ProxySigner::new(upstream.clone().into_cloneable_boxed());
  let key = Arc::new(PrivateKeySigner::new());
  let weak = Arc::downgrade(&key);
  assert_eq!(proxy.get_public_key().await, Err(SignerError::Unavailable));
  let _ = upstream.on_next(Some(key.clone()));
  assert_eq!(proxy.get_known_public_key().unwrap(), key.public_key());
  let clone = proxy.clone();
  drop(proxy);
  let _ = upstream.on_next(None);
  assert!(clone.get_known_public_key().is_none());
  let _ = upstream.on_next(Some(key));
  assert!(weak.upgrade().is_some());
  drop(clone);
  assert!(weak.upgrade().is_none());
  let mut source = Subject::<Option<Arc<dyn Signer>>>::shared();
  let proxy = ProxySigner::with_error(source.clone().into_cloneable_boxed(), SignerError::Rejected);
  assert_eq!(proxy.get_public_key().await, Err(SignerError::Rejected));
  let _ = source.on_next(Some(Arc::new(local())));
  source.on_termination(Termination::Completed);
  assert_eq!(proxy.get_public_key().await.unwrap(), local().pubkey());
}

struct ColdSigner {
  local: PrivateKeySigner,
  discoveries: AtomicUsize,
}

#[async_trait]
impl Signer for ColdSigner {
  async fn get_public_key(&self) -> Result<String, SignerError> {
    self.discoveries.fetch_add(1, Ordering::SeqCst);
    Err(SignerError::Rejected)
  }
  async fn sign_event(&self, draft: EventTemplate) -> Result<Event, SignerError> {
    self.local.sign_event(draft).await
  }
}

#[tokio::test]
async fn account_extension_signs_from_known_identity_without_discovery() {
  let key = PrivateKeySigner::new();
  let pk = key.public_key();
  let host = Arc::new(ColdSigner {
    local: key.clone(),
    discoveries: AtomicUsize::new(0),
  });
  let account = ExtensionAccount::new(&pk, ExtensionSigner::new(Some(host.clone()), None));
  assert_eq!(account.account_type(), ExtensionAccount::TYPE);
  assert_eq!(account.account_type(), "extension");
  assert!(account.signer().supported());
  let manager = AccountManager::new();
  manager.add_account(&account);
  manager.set_active(&account).unwrap();
  let proxy = manager.signer();
  assert_eq!(proxy.get_known_public_key().unwrap(), pk);
  let signed = proxy.sign_event(template("hello")).await.unwrap();
  assert_eq!(signed.pubkey, pk);
  assert!(verify_event(&signed));
  assert_eq!(host.discoveries.load(Ordering::SeqCst), 0);
  let other = ExtensionAccount::new(
    local().pubkey(),
    ExtensionSigner::new(Some(host.clone()), None),
  );
  manager.add_account(&other);
  manager.set_active(&other).unwrap();
  assert_eq!(
    proxy.sign_event(template("wrong identity")).await,
    Err(SignerMismatchError)
  );
  assert_eq!(host.discoveries.load(Ordering::SeqCst), 0);
  assert_eq!(host.get_public_key().await, Err(SignerError::Rejected));
  manager.remove_account(&other);
  assert_eq!(proxy.get_known_public_key(), None);
  assert_eq!(
    proxy.get_public_key().await,
    Err(SignerError::NoActiveAccount)
  );

  let login = ExtensionAccount::from_extension(Some(Arc::new(key.clone())))
    .await
    .unwrap();
  assert_eq!(login.pubkey(), pk);
  assert_eq!(
    ExtensionAccount::from_extension(None).await.unwrap_err(),
    SignerError::ExtensionMissing
  );
  let saved = login.to_json().unwrap();
  assert_eq!(saved.signer, None);
  let imported = ExtensionAccount::from_json(&saved).unwrap();
  assert_eq!(imported.get_known_public_key().unwrap(), pk);
  assert_eq!(
    imported.sign_event(template("missing")).await,
    Err(SignerError::ExtensionMissing)
  );
  let services = AccountServices {
    extension: Some(Arc::new(key)),
    ..Default::default()
  };
  let restored = ExtensionAccount::from_json_with(&saved, &services).unwrap();
  assert_eq!(restored.to_json().unwrap(), saved);
  assert_eq!(
    restored
      .sign_event(template("restored"))
      .await
      .unwrap()
      .pubkey,
    pk
  );
}

#[tokio::test]
async fn account_invalid_saved_credentials_fail_before_activation() {
  let services = AccountServices {
    android: Some(Arc::new(Host(PrivateKeySigner::new()))),
    passkeys: Some(Arc::new(PasskeyHost)),
    ..Default::default()
  };
  let record = |kind: &str, signer: Option<Value>| SerializedAccount {
    id: "bad".into(),
    account_type: kind.into(),
    pubkey: local().pubkey().to_owned(),
    signer,
    metadata: None,
  };
  let key = record(PrivateKeyAccount::TYPE, Some(json!({"key":"bad"})));
  assert_eq!(
    PrivateKeyAccount::from_json(&key).unwrap_err(),
    AccountError::Signer(SignerError::InvalidPrivateKey)
  );
  let mut public = record(ReadonlyAccount::TYPE, None);
  public.pubkey = "bad".into();
  assert_eq!(
    ReadonlyAccount::from_json(&public).unwrap_err(),
    AccountError::Signer(SignerError::InvalidPublicKey)
  );
  for descriptor in [
    SeedWordsAccount::ACCOUNT_TYPE,
    PasswordAccount::ACCOUNT_TYPE,
    PasskeyAccount::ACCOUNT_TYPE,
    AndroidNativeAccount::ACCOUNT_TYPE,
  ] {
    assert_eq!(
      (descriptor.restore)(&record(descriptor.name, None), &services).unwrap_err(),
      AccountError::InvalidData
    );
  }
  let encrypted = record(PasswordAccount::TYPE, Some(json!({"ncryptsec":"bad"})));
  assert!(PasswordAccount::from_json(&encrypted).is_err());
  let signer = PasskeySigner::new("!invalid!".into(), None, Arc::new(PasskeyHost));
  assert_eq!(
    PasskeyAccount::from_signer(signer).await.unwrap_err(),
    SignerError::InvalidData
  );
}

struct PasskeyHost;

#[async_trait]
impl PasskeyCredentials for PasskeyHost {
  async fn create(&self, request: PasskeyRequest) -> Result<PasskeyResponse, SignerError> {
    assert_eq!(request.name.as_deref(), Some("offline"));
    Ok(PasskeyResponse {
      raw_id: vec![b'a'],
      prf_enabled: true,
      prf_secret: Some([9; 32]),
    })
  }

  async fn get(&self, request: PasskeyRequest) -> Result<PasskeyResponse, SignerError> {
    assert_eq!(request.credential_id, Some(vec![b'a']));
    Ok(PasskeyResponse {
      raw_id: vec![b'a'],
      prf_enabled: true,
      prf_secret: Some([9; 32]),
    })
  }
}

#[tokio::test]
async fn account_passkey_restores_locked_without_persisting_derived_material() {
  let host = Arc::new(PasskeyHost);
  let signer = PasskeySigner::create("offline", host.clone())
    .await
    .unwrap();
  let account = PasskeyAccount::from_signer(signer).await.unwrap();
  assert!(account.unlocked());
  assert_eq!(account.account_type(), PasskeyAccount::TYPE);
  assert_eq!(account.account_type(), "passkey");
  let saved = account.to_json().unwrap();
  assert_eq!(saved.signer, Some(json!({"credentialId":"YQ"})));
  assert_eq!(
    signer_payload::<PasskeyAccountSignerData>(&saved).credential_id,
    "YQ"
  );
  let services = AccountServices {
    passkeys: Some(host),
    ..Default::default()
  };
  let restored = PasskeyAccount::from_json_with(&round_trip(&saved), &services).unwrap();
  assert!(!restored.unlocked());
  assert_eq!(restored.pubkey(), account.pubkey());
  assert_eq!(
    restored.signer().get_known_public_key().unwrap(),
    account.pubkey()
  );
  restored.unlock().await.unwrap();
  assert!(restored.unlocked());
  assert!(verify_event(
    &restored.sign_event(template("hello")).await.unwrap()
  ));
  let other = AccountServices {
    derivation: PasskeyDerivation {
      info: "different-context".into(),
      ..Default::default()
    },
    ..services
  };
  let mismatch = PasskeyAccount::from_json_with(&saved, &other).unwrap();
  assert_eq!(mismatch.unlock().await, Err(SignerError::Mismatch));
  assert!(!mismatch.unlocked());
  assert_eq!(
    PasskeyAccount::from_json(&saved).unwrap_err(),
    AccountError::Signer(SignerError::Unavailable)
  );
}

struct Host(PrivateKeySigner);

#[async_trait]
impl crate::signers::AmberClipboard for Host {
  async fn request(&self, intent: &str) -> Result<String, SignerError> {
    assert!(intent.contains("type=get_public_key"));
    Ok(self.0.public_key())
  }
}

#[async_trait]
impl crate::signers::AndroidSignerPlugin for Host {
  async fn installed_apps(&self) -> Result<Vec<String>, SignerError> {
    Ok(vec!["app.example".into()])
  }
  async fn set_package_name(&self, package: &str) -> Result<(), SignerError> {
    if package == "app.example" {
      Ok(())
    } else {
      Err(SignerError::Unavailable)
    }
  }
  async fn get_public_key(&self, package: &str, _: &[String]) -> Result<String, SignerError> {
    assert_eq!(package, "app.example");
    Ok(self.0.public_key())
  }
  async fn sign_event(
    &self,
    _: &str,
    event: &Event,
    _: &str,
  ) -> Result<(String, String), SignerError> {
    let draft = EventTemplate {
      content: event.content.clone(),
      kind: event.kind,
      tags: event.tags.clone(),
      created_at: event.created_at,
    };
    let signed = self.0.sign_event(draft).await?;
    Ok((signed.id, signed.sig))
  }
  async fn cipher(
    &self,
    package: &str,
    method: &str,
    key: &str,
    input: &str,
    _: &str,
  ) -> Result<String, SignerError> {
    assert_eq!(package, "app.example");
    assert_eq!(method, "nip44_encrypt");
    self.0.nip44_encrypt(key, input).await
  }
}

#[tokio::test]
async fn account_host_families_restore_through_explicit_platform_services() {
  use crate::signers::SerialPortSigner;
  use tokio::io::AsyncWriteExt;
  let key = PrivateKeySigner::new();
  let host = Arc::new(Host(key.clone()));
  let serial = Arc::new(SerialPortSigner::new("app.test"));
  let services = AccountServices {
    android: Some(host.clone()),
    serial_port: Some(serial.clone()),
    amber_clipboard: Some(host.clone()),
    ..Default::default()
  };
  let pk = key.public_key();
  let manager = AccountManager::with_services(services.clone());
  register_android_accounts(&manager).unwrap();
  assert_eq!(
    register_android_accounts(&manager),
    Err(AccountError::DuplicateType)
  );
  assert_eq!(manager.types().len(), 6);

  let amber = AmberClipboardAccount::new(
    &pk,
    crate::signers::AmberClipboardSigner::new(Some(host.clone())),
  );
  assert_eq!(amber.account_type(), AmberClipboardAccount::TYPE);
  assert_eq!(amber.account_type(), "amber-clipboard");
  let saved_amber = amber.to_json().unwrap();
  assert_eq!(saved_amber.signer, None);
  assert_eq!(
    AmberClipboardAccount::from_json(&saved_amber)
      .unwrap()
      .get_public_key()
      .await,
    Err(SignerError::Unsupported)
  );
  let loaded_amber = AmberClipboardAccount::from_json_with(&saved_amber, &services).unwrap();
  assert_eq!(loaded_amber.get_public_key().await.unwrap(), pk);

  let port = SerialPortAccount::new(&pk, serial.clone());
  assert_eq!(port.account_type(), SerialPortAccount::TYPE);
  assert_eq!(port.account_type(), "serial-port");
  let saved_port = port.to_json().unwrap();
  assert_eq!(saved_port.signer, None);
  let loaded_port = SerialPortAccount::from_json_with(&saved_port, &services).unwrap();
  assert!(Arc::ptr_eq(loaded_port.signer(), &serial));
  let (port, mut device) = tokio::io::duplex(8192);
  loaded_port.signer().connect_to_device(port).await.unwrap();
  device
    .write_all(format!("/public-key {pk}\n/public-key {pk}\n").as_bytes())
    .await
    .unwrap();
  assert!(loaded_port.unlock().await);
  let wrong = SerialPortAccount::new(local().pubkey(), serial);
  assert!(!wrong.unlock().await);
  let disconnected = SerialPortAccount::from_json(&saved_port).unwrap();
  assert!(!disconnected.signer().is_connected());
  assert!(!disconnected.unlock().await);
  assert_eq!(disconnected.to_json().unwrap(), saved_port);
  assert!(manager.add_account(&loaded_port));

  let apps = AndroidNativeAccount::get_signer_apps(host.as_ref())
    .await
    .unwrap();
  assert_eq!(apps, ["app.example"]);
  assert_eq!(
    AndroidNativeAccount::from_app(host.clone(), "missing".into())
      .await
      .unwrap_err(),
    SignerError::Unavailable
  );
  let android = AndroidNativeAccount::from_app(host, apps[0].clone())
    .await
    .unwrap();
  assert_eq!(android.account_type(), AndroidNativeAccount::TYPE);
  assert_eq!(android.account_type(), "android-native");
  assert_eq!(android.pubkey(), pk);
  let saved_android = android.to_json().unwrap();
  assert_eq!(
    saved_android.signer,
    Some(json!({"packageName":"app.example"}))
  );
  assert_eq!(
    AndroidNativeAccount::from_json(&saved_android).unwrap_err(),
    AccountError::Signer(SignerError::Unavailable)
  );
  let restored = AndroidNativeAccount::from_json_with(&saved_android, &services).unwrap();
  assert_eq!(restored.to_json().unwrap(), saved_android);
  assert_eq!(
    restored
      .sign_event(template("android"))
      .await
      .unwrap()
      .pubkey,
    pk
  );
  let peer = local();
  let ciphertext = restored.nip44_encrypt(peer.pubkey(), "test").await.unwrap();
  assert_eq!(peer.nip44_decrypt(&pk, &ciphertext).await.unwrap(), "test");
  manager
    .register_type(AmberClipboardAccount::ACCOUNT_TYPE)
    .unwrap();
  manager
    .register_type(SerialPortAccount::ACCOUNT_TYPE)
    .unwrap();
  manager
    .from_json(&[saved_amber, saved_port, saved_android], false)
    .unwrap();
  assert_eq!(manager.accounts().len(), 3);
}

struct DynamicCapabilities {
  nip04: AtomicBool,
  nip44: AtomicBool,
}

#[async_trait]
impl Signer for DynamicCapabilities {
  fn supports_nip04(&self) -> bool {
    self.nip04.load(Ordering::Acquire)
  }
  fn supports_nip44(&self) -> bool {
    self.nip44.load(Ordering::Acquire)
  }
  async fn get_public_key(&self) -> Result<String, SignerError> {
    Ok("known".into())
  }
}

#[tokio::test]
async fn account_capability_queries_track_live_signer_changes() {
  let signer = Arc::new(DynamicCapabilities {
    nip04: AtomicBool::new(false),
    nip44: AtomicBool::new(false),
  });
  let account = BaseAccount::new("known", signer.clone());
  assert_eq!(account.get_public_key().await.unwrap(), "known");
  for (nip04, nip44) in [(false, false), (true, false), (true, true), (false, true)] {
    signer.nip04.store(nip04, Ordering::Release);
    signer.nip44.store(nip44, Ordering::Release);
    assert_eq!(account.supports_nip04(), nip04);
    assert_eq!(account.supports_nip44(), nip44);
    assert_eq!(account.nip04().is_some(), nip04);
    assert_eq!(account.nip44().is_some(), nip44);
  }
}

#[test]
fn account_public_constructors_expose_expected_discriminants() {
  use crate::accounts::{
    AccountManager, AmberClipboardAccount, BaseAccount, ExtensionAccount, NostrConnectAccount,
    PasskeyAccount, PasswordAccount, PrivateKeyAccount, ProxySigner, ReadonlyAccount,
    SerialPortAccount, SignerMismatchError, SimpleAccount, register_common_account_types,
  };
  let kinds = [
    AmberClipboardAccount::TYPE,
    ExtensionAccount::TYPE,
    NostrConnectAccount::TYPE,
    PasskeyAccount::TYPE,
    PasswordAccount::TYPE,
    PrivateKeyAccount::TYPE,
    ReadonlyAccount::TYPE,
    SerialPortAccount::TYPE,
  ];
  assert_eq!(
    kinds,
    [
      "amber-clipboard",
      "extension",
      "nostr-connect",
      "passkey",
      "ncryptsec",
      "nsec",
      "readonly",
      "serial-port"
    ]
  );
  let manager = AccountManager::new();
  register_common_account_types(&manager).unwrap();
  let active: BaseAccount = SimpleAccount::generate_new().into();
  assert_eq!(active.account_type(), PrivateKeyAccount::TYPE);
  manager.add_account(&active);
  manager.set_active(&active).unwrap();
  let proxy: ProxySigner = manager.signer();
  assert_eq!(proxy.get_known_public_key(), active.get_known_public_key());
  assert_eq!(SignerMismatchError, SignerError::Mismatch);
}

#[test]
fn account_reference_trace_matches_the_pinned_rxjs_subscription_order() {
  let manager = AccountManager::new();
  register_common_account_types(&manager).unwrap();
  let key = local().with_id("custom-id");
  let reader = ReadonlyAccount::from_pubkey(key.pubkey())
    .unwrap()
    .with_id("reader");
  let trace = Arc::new(SyncMutex::new(Vec::new()));
  let capture = trace.clone();
  let _membership = manager.accounts_stream().subscribe_with_callback(
    move |accounts| {
      capture.lock().push(json!([
        "accounts",
        accounts.iter().map(|a| a.id()).collect::<Vec<_>>()
      ]));
    },
    |_| {},
  );
  let capture = trace.clone();
  let _active = manager.active_stream().subscribe_with_callback(
    move |account| {
      capture
        .lock()
        .push(json!(["active", account.as_ref().map(|a| a.id())]));
    },
    |_| {},
  );
  let capture = trace.clone();
  let _meta = key.metadata_stream().subscribe_with_callback(
    move |metadata| {
      capture.lock().push(json!(["metadata", metadata]));
    },
    |_| {},
  );
  manager.add_account(&key);
  manager.add_account(&key);
  manager.add_account(&reader);
  manager.set_active(&key).unwrap();
  manager
    .set_account_metadata(&key, json!({"name":"testing"}))
    .unwrap();
  let saved = manager.to_json(false).unwrap();
  manager.set_persist_plaintext_keys(false);
  let filtered = manager.to_json(false).unwrap();
  manager.set_active(&reader).unwrap();
  manager.remove_account(&reader);
  manager.clear_account_metadata(&key).unwrap();

  // Recorded using applesauce-accounts 7.2.0 at 040025bb.
  let pk = "531fe6068134503d2723133227c867ac8fa6c83c537e9a44c3c5bdbdcb1fe337";
  let read = json!({"id":"reader","pubkey":pk,"type":"readonly"});
  assert_eq!(
    serde_json::to_value(saved).unwrap(),
    json!([
      {"signer":{"key":"03".repeat(32)},"id":"custom-id","pubkey":pk,"metadata":{"name":"testing"},"type":"nsec"},
      read
    ])
  );
  assert_eq!(serde_json::to_value(filtered).unwrap(), json!([read]));
  assert_eq!(
    Value::Array(trace.lock().clone()),
    json!([
      ["accounts",[]],["active",null],["metadata",null],["accounts",["custom-id"]],
      ["accounts",["custom-id","reader"]],["active","custom-id"],["metadata",{"name":"testing"}],
      ["active","reader"],["accounts",["custom-id"]],["active",null],["metadata",null]
    ])
  );
}

struct OfflineNostrPool {
  remote: PrivateKeySigner,
  user: PrivateKeySigner,
  replies: tokio::sync::broadcast::Sender<Event>,
  signed: AtomicUsize,
}

#[async_trait]
impl NostrPool for OfflineNostrPool {
  fn subscription(&self, _: &[String], _: &[Filter]) -> Result<NostrSubscription, SignerError> {
    use futures_util::StreamExt;
    let replies = tokio_stream::wrappers::BroadcastStream::new(self.replies.subscribe());
    Ok(Box::pin(
      replies.map(|event| event.or(Err(SignerError::Unavailable))),
    ))
  }

  async fn publish(&self, _: &[String], event: Event) -> Result<(), SignerError> {
    assert_eq!(event.kind, 24133);
    assert!(verify_event(&event));
    let payload = self
      .remote
      .nip44_decrypt(&event.pubkey, &event.content)
      .await?;
    let request: Value = serde_json::from_str(&payload)?;
    // A resumed NIP-46 session should use the saved identity directly.
    assert_eq!(request["method"], "sign_event");
    let draft: EventTemplate = serde_json::from_str(request["params"][0].as_str().unwrap())?;
    let signed = self.user.sign_event(draft).await?;
    self.signed.fetch_add(1, Ordering::SeqCst);
    let response = json!({"id":request["id"], "result": serde_json::to_string(&signed)?});
    let content = self
      .remote
      .nip44_encrypt(&event.pubkey, &response.to_string())
      .await?;
    let reply = self
      .remote
      .sign_event(EventTemplate {
        kind: event.kind,
        created_at: event.created_at,
        tags: vec![vec!["p".into(), event.pubkey]],
        content,
      })
      .await?;
    self.replies.send(reply).unwrap();
    Ok(())
  }
}

#[tokio::test]
async fn account_remote_restores_client_key_secret_and_signs_over_an_offline_pool() {
  let pool = Arc::new(OfflineNostrPool {
    remote: PrivateKeySigner::new(),
    user: PrivateKeySigner::new(),
    replies: tokio::sync::broadcast::channel(8).0,
    signed: AtomicUsize::new(0),
  });
  let services = AccountServices {
    pool: Some(pool.clone()),
    ..Default::default()
  };
  let pk = pool.user.public_key();
  let client = PrivateKeySigner::new();
  let client_key = client.secret_key_hex();
  let remote = pool.remote.public_key();
  let relays = vec!["wss://relay.example.com/".to_owned()];
  let disconnected = NostrConnectSigner::new(
    pool.clone(),
    NostrConnectSignerOptions {
      relays: relays.clone(),
      ..Default::default()
    },
  )
  .unwrap();
  assert_eq!(
    NostrConnectAccount::new(&pk, disconnected).to_json(),
    Err(AccountError::Signer(SignerError::Unavailable))
  );
  let options = NostrConnectSignerOptions {
    signer: Some(client),
    relays: relays.clone(),
    pubkey: Some(pk.clone()),
    remote: Some(remote.clone()),
    bunker_secret: Some("test-secret".into()),
    ..Default::default()
  };
  let signer = NostrConnectSigner::new(pool.clone(), options).unwrap();
  let original = NostrConnectAccount::new(&pk, signer).with_id("test-id");
  assert_eq!(original.account_type(), NostrConnectAccount::TYPE);
  assert_eq!(original.account_type(), "nostr-connect");
  let saved = round_trip(&original.to_json().unwrap());
  assert_eq!(
    signer_payload::<NostrConnectAccountSignerData>(&saved).remote,
    remote
  );
  assert_eq!(
    saved.signer.as_ref().unwrap(),
    &json!({
      "clientKey":client_key, "remote":remote, "relays":relays, "bunkerSecret":"test-secret"
    })
  );
  assert!(!format!("{saved:?}").contains("test-secret"));
  let restored = NostrConnectAccount::from_json_with(&saved, &services).unwrap();
  assert_eq!(restored.id(), "test-id");
  let recovered = restored.signer().session().unwrap();
  assert_eq!(recovered.client_key, client_key);
  assert_eq!(recovered.remote, remote);
  assert_eq!(recovered.relays, relays);
  assert_eq!(recovered.bunker_secret.as_deref(), Some("test-secret"));
  assert_eq!(pool.signed.load(Ordering::SeqCst), 0);
  let manager = AccountManager::with_services(services.clone());
  register_common_account_types(&manager).unwrap();
  manager
    .from_json(std::slice::from_ref(&saved), false)
    .unwrap();
  manager.set_active("test-id").unwrap();
  let proxy = manager.signer();
  assert_eq!(proxy.get_known_public_key().unwrap(), pk);
  let signed = tokio::time::timeout(
    std::time::Duration::from_secs(2),
    proxy.sign_event(template("from remote")),
  )
  .await
  .unwrap()
  .unwrap();
  assert_eq!(signed.pubkey, pk);
  assert!(verify_event(&signed));
  assert_eq!(pool.signed.load(Ordering::SeqCst), 1);

  assert_eq!(
    NostrConnectAccount::from_json(&saved).unwrap_err(),
    AccountError::Signer(SignerError::Unavailable)
  );
  for malformed in [
    None,
    Some(json!({})),
    Some(json!({"clientKey":"invalid","remote":remote,"relays":relays})),
    Some(json!({"clientKey":client_key,"remote":"invalid","relays":relays})),
  ] {
    let bad = SerializedAccount {
      signer: malformed,
      ..saved.clone()
    };
    assert!(NostrConnectAccount::from_json_with(&bad, &services).is_err());
  }
}
