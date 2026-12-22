use super::*;
use crate::signers::SignerExt;
use crate::signers::{
  PrivateKeySigner,
  tests::{check_encryption, template},
};
use std::sync::atomic::{AtomicUsize, Ordering};

struct ChangedEvent(PrivateKeySigner);

#[async_trait]
impl Signer for ChangedEvent {
  async fn get_public_key(&self) -> Result<String, SignerError> {
    self.0.get_public_key().await
  }
  async fn sign_event(&self, mut template: EventTemplate) -> Result<Event, SignerError> {
    template.content.push('!');
    self.0.sign_event(template).await
  }
}

#[tokio::test]
async fn extension_binds_one_identity_and_verifies_the_exact_requested_event() {
  let missing = ExtensionSigner::new(None, None);
  assert!(!missing.supported());
  assert!(!missing.supports_nip04());
  assert!(!missing.supports_nip44());
  assert_eq!(
    missing.get_public_key().await,
    Err(SignerError::ExtensionMissing)
  );
  assert_eq!(
    missing.sign_event(template()).await,
    Err(SignerError::ExtensionMissing)
  );
  let signer = Arc::new(PrivateKeySigner::new());
  let key = signer.public_key();
  let extension = ExtensionSigner::new(Some(signer.clone()), None);
  assert!(extension.supported());
  assert_eq!(extension.get_known_public_key(), None);
  assert_eq!(extension.get_public_key().await.unwrap(), key);
  assert_eq!(extension.get_known_public_key(), Some(key.clone()));
  check_encryption(&extension).await;
  let mut first_signature = ExtensionSigner::new(Some(signer.clone()), None);
  let signed = first_signature.sign_event(template()).await.unwrap();
  assert!(verify_event(&signed));
  assert_eq!(first_signature.get_known_public_key(), Some(key.clone()));
  first_signature.verify_event = Arc::new(|_| false);
  assert_eq!(
    first_signature.sign_event(template()).await,
    Err(SignerError::InvalidEvent)
  );
  let other = PrivateKeySigner::new().public_key();
  let switched = ExtensionSigner::new(Some(signer.clone()), Some(other.clone()));
  assert_eq!(
    switched.sign_event(template()).await,
    Err(SignerError::Mismatch)
  );
  assert_eq!(switched.get_public_key().await.unwrap(), other);
  let changed = Arc::new(ChangedEvent((*signer).clone()));
  assert!(changed.get_known_public_key().is_none());
  assert_eq!(changed.get_public_key().await.unwrap(), key);
  assert_eq!(
    ExtensionSigner::new(Some(changed), None)
      .sign_event(template())
      .await,
    Err(SignerError::Mismatch)
  );
  let verifier: EventVerifier = Arc::new(verify_event);
  for mut altered in [template(), template(), template()].into_iter().enumerate() {
    match altered.0 {
      0 => altered.1.tags.clear(),
      1 => altered.1.kind += 1,
      _ => altered.1.created_at += 1,
    }
    assert_eq!(
      check_signed(&signed, &altered.1, Some(&key), &verifier),
      Err(SignerError::Mismatch)
    );
  }
}

#[derive(Default)]
struct FakeApp {
  signer: PrivateKeySigner,
  setups: AtomicUsize,
  prompts: AtomicUsize,
  wrong_id: bool,
}

impl FakeApp {
  fn npub(&self) -> String {
    self.signer.0.public_key().to_bech32().unwrap()
  }

  async fn signature(&self, event: &Event) -> String {
    let signed = self
      .signer
      .sign_event(EventTemplate {
        tags: event.tags.clone(),
        content: event.content.clone(),
        kind: event.kind,
        created_at: event.created_at,
      })
      .await
      .unwrap();
    assert_eq!(signed.pubkey, event.pubkey);
    assert_eq!(signed.id, event.id);
    signed.sig
  }

  async fn crypt(&self, method: &str, key: &str, input: &str) -> Result<String, SignerError> {
    match method {
      "nip04_encrypt" => self.signer.nip04_encrypt(key, input).await,
      "nip04_decrypt" => self.signer.nip04_decrypt(key, input).await,
      "nip44_encrypt" => self.signer.nip44_encrypt(key, input).await,
      _ => {
        assert_eq!(method, "nip44_decrypt");
        self.signer.nip44_decrypt(key, input).await
      }
    }
  }
}

#[async_trait]
impl AndroidSignerPlugin for FakeApp {
  async fn installed_apps(&self) -> Result<Vec<String>, SignerError> {
    Ok(vec!["app.id".into()])
  }
  async fn set_package_name(&self, package: &str) -> Result<(), SignerError> {
    if package == "missing" {
      return Err(SignerError::Unavailable);
    }
    assert_eq!(package, "app.id");
    self.setups.fetch_add(1, Ordering::Relaxed);
    Ok(())
  }
  async fn get_public_key(
    &self,
    package: &str,
    permissions: &[String],
  ) -> Result<String, SignerError> {
    assert_eq!(package, "app.id");
    if permissions.is_empty() {
      return Err(SignerError::Rejected);
    }
    assert_eq!(permissions, ["sign_event:1"]);
    self.prompts.fetch_add(1, Ordering::Relaxed);
    Ok(self.npub())
  }
  async fn sign_event(
    &self,
    package: &str,
    event: &Event,
    npub: &str,
  ) -> Result<(String, String), SignerError> {
    assert_eq!(package, "app.id");
    assert_eq!(npub, self.npub());
    let id = if self.wrong_id {
      "other".into()
    } else {
      event.id.clone()
    };
    Ok((id, self.signature(event).await))
  }
  async fn cipher(
    &self,
    package: &str,
    method: &str,
    key: &str,
    input: &str,
    npub: &str,
  ) -> Result<String, SignerError> {
    assert_eq!(package, "app.id");
    assert_eq!(npub, self.npub());
    self.crypt(method, key, input).await
  }
}

#[tokio::test]
async fn android_setup_binds_package_once_requests_permissions_and_checks_the_signed_id() {
  let plugin = Arc::new(FakeApp::default());
  assert_eq!(
    AndroidNativeSigner::get_signer_apps(&*plugin)
      .await
      .unwrap(),
    ["app.id"]
  );
  let mut signer = AndroidNativeSigner::new(plugin.clone(), "app.id".into(), None);
  assert!(!signer.connected());
  assert!(signer.get_known_public_key().is_none());
  assert_eq!(signer.npub(), Err(SignerError::Unavailable));
  signer.permissions = vec!["sign_event:1".into()];
  let (a, b) = tokio::join!(signer.setup(), signer.setup());
  a.unwrap();
  b.unwrap();
  assert!(signer.connected());
  assert_eq!(
    signer.get_known_public_key(),
    Some(plugin.signer.public_key())
  );
  assert!(verify_event(&signer.sign_event(template()).await.unwrap()));
  check_encryption(&signer).await;
  assert_eq!(plugin.setups.load(Ordering::Relaxed), 1);
  assert_eq!(plugin.prompts.load(Ordering::Relaxed), 1);
  signer.verify_event = Arc::new(|_| false);
  assert_eq!(
    signer.sign_event(template()).await,
    Err(SignerError::InvalidEvent)
  );
  let plugin = Arc::new(FakeApp {
    wrong_id: true,
    ..Default::default()
  });
  let key = plugin.signer.public_key();
  let seeded = AndroidNativeSigner::new(plugin.clone(), "app.id".into(), Some(key.clone()));
  assert_eq!(seeded.get_known_public_key(), Some(key));
  assert_eq!(
    seeded.sign_event(template()).await,
    Err(SignerError::InvalidEvent)
  );
  assert_eq!(plugin.prompts.load(Ordering::Relaxed), 0);
}

#[async_trait]
impl AmberClipboard for FakeApp {
  async fn request(&self, intent: &str) -> Result<String, SignerError> {
    let (payload, options) = intent
      .strip_prefix("intent:")
      .unwrap()
      .split_once("#Intent;scheme=nostrsigner;")
      .unwrap();
    let method = options
      .split_once("S.compressionType=none;S.returnType=signature;S.type=")
      .unwrap()
      .1
      .strip_suffix(";end")
      .unwrap();
    let input = percent_encoding::percent_decode_str(payload)
      .decode_utf8()
      .unwrap();
    match method {
      "get_public_key" => Ok(self.npub()),
      "sign_event" => {
        let mut value: serde_json::Value = serde_json::from_str(&input).unwrap();
        assert!(value.get("sig").is_none());
        value["sig"] = serde_json::json!("");
        if value.get("pubkey").is_none() {
          value["pubkey"] = serde_json::json!(self.signer.public_key());
        }
        Ok(
          self
            .signature(&serde_json::from_value(value).unwrap())
            .await,
        )
      }
      _ => {
        let key = options
          .strip_prefix("S.pubKey=")
          .unwrap()
          .split_once(';')
          .unwrap()
          .0;
        self.crypt(method, key, &input).await
      }
    }
  }
}

#[tokio::test]
async fn amber_clipboard_encodes_intent_fields_returns_npub_and_verifies_the_signature() {
  let plugin = Arc::new(FakeApp::default());
  let mut signer = AmberClipboardSigner::new(Some(plugin.clone()));
  assert!(signer.supported());
  assert!(signer.get_known_public_key().is_none());
  assert_eq!(
    signer.sign_event(template()).await,
    Err(SignerError::InvalidPublicKey)
  );
  assert_eq!(
    AmberClipboardSigner::create_get_public_key_intent(),
    "intent:#Intent;scheme=nostrsigner;S.compressionType=none;S.returnType=signature;S.type=get_public_key;end"
  );
  let key = plugin.signer.public_key();
  assert!(verify_event(
    &signer
      .sign_event_with_pubkey(template(), &key)
      .await
      .unwrap()
  ));
  assert_eq!(signer.get_public_key().await.unwrap(), key);
  assert_eq!(signer.get_known_public_key(), Some(key.clone()));
  assert_eq!(
    AmberClipboardSigner::create_nip04_encrypt_intent(&key, "foo ;#?+/").unwrap(),
    format!(
      "intent:foo%20%3B%23%3F%2B%2F#Intent;scheme=nostrsigner;S.pubKey={key};S.compressionType=none;S.returnType=signature;S.type=nip04_encrypt;end"
    )
  );
  assert_eq!(
    signer.nip04_encrypt("invalid;end", "foo").await,
    Err(SignerError::InvalidPublicKey)
  );
  assert!(verify_event(&signer.sign_event(template()).await.unwrap()));
  check_encryption(&signer).await;
  signer.verify_event = Arc::new(|_| false);
  assert_eq!(
    signer.sign_event(template()).await,
    Err(SignerError::InvalidEvent)
  );
}

struct PendingClipboard;

#[async_trait]
impl AmberClipboard for PendingClipboard {
  async fn request(&self, intent: &str) -> Result<String, SignerError> {
    if intent.contains("get_public_key") {
      return Ok(String::new());
    }
    std::future::pending().await
  }
}

#[tokio::test]
async fn amber_clipboard_back_to_back_intents_cancel_previous_listener_and_destroy_is_terminal() {
  let missing = AmberClipboardSigner::new(None);
  assert!(!missing.supported());
  assert_eq!(
    missing.get_public_key().await,
    Err(SignerError::Unsupported)
  );
  let signer = AmberClipboardSigner::new(Some(Arc::new(PendingClipboard)));
  assert_eq!(signer.get_public_key().await, Err(SignerError::InvalidData));
  let key = PrivateKeySigner::new().public_key();
  let mut a = Box::pin(signer.nip04_encrypt(&key, "a"));
  let mut b = Box::pin(signer.nip44_encrypt(&key, "b"));
  assert!(futures_util::poll!(&mut a).is_pending());
  assert!(futures_util::poll!(&mut b).is_pending());
  assert_eq!(a.await, Err(SignerError::Aborted));
  signer.reject_pending();
  assert_eq!(b.await, Err(SignerError::Aborted));
  let mut c = Box::pin(signer.nip44_encrypt(&key, "c"));
  assert!(futures_util::poll!(&mut c).is_pending());
  signer.destroy();
  assert_eq!(c.await, Err(SignerError::Aborted));
  assert!(!signer.supported());
  assert_eq!(
    signer.nip04_encrypt(&key, "d").await,
    Err(SignerError::Aborted)
  );
  signer.reject_pending();
  signer.destroy();
}

struct UnavailableHost(bool);

#[async_trait]
impl Signer for UnavailableHost {
  async fn get_public_key(&self) -> Result<String, SignerError> {
    if self.0 {
      Ok("malformed".into())
    } else {
      Err(SignerError::Rejected)
    }
  }
}

#[async_trait]
impl AmberClipboard for UnavailableHost {
  async fn request(&self, _: &str) -> Result<String, SignerError> {
    self.get_public_key().await
  }
}

#[tokio::test]
async fn signer_hosts_propagate_declines_and_bad_public_keys_without_binding() {
  for malformed in [true, false] {
    let host = Arc::new(UnavailableHost(malformed));
    let extension = ExtensionSigner::new(Some(host.clone()), None);
    let amber = AmberClipboardSigner::new(Some(host));
    for signer in [&extension as &dyn Signer, &amber] {
      assert_eq!(
        signer.get_public_key().await,
        Err(if malformed {
          SignerError::InvalidPublicKey
        } else {
          SignerError::Rejected
        })
      );
      assert!(signer.get_known_public_key().is_none());
    }
    assert!(extension.nip04().is_none() && extension.nip44().is_none());
  }
  let malformed = AmberClipboardSigner::new(Some(Arc::new(UnavailableHost(true))));
  let key = PrivateKeySigner::new().public_key();
  assert_eq!(
    malformed.sign_event_with_pubkey(template(), &key).await,
    Err(SignerError::InvalidEvent)
  );
  let invalid = std::collections::BTreeMap::from([(vec![1, 2], true)]);
  assert_eq!(
    AmberClipboardSigner::create_sign_event_intent(&invalid),
    Err(SignerError::InvalidData)
  );
  let app = Arc::new(FakeApp::default());
  let seeded = AndroidNativeSigner::new(app.clone(), "app.id".into(), Some("bad".into()));
  assert_eq!(
    seeded.nip04_encrypt("a", "b").await,
    Err(SignerError::InvalidPublicKey)
  );
  assert!(!seeded.connected());
  let rejected = AndroidNativeSigner::new(app.clone(), "missing".into(), None);
  assert_eq!(rejected.setup().await, Err(SignerError::Unavailable));
  let denied = AndroidNativeSigner::new(app, "app.id".into(), None);
  assert_eq!(denied.get_public_key().await, Err(SignerError::Rejected));
}

struct SwitchingExtension {
  current: Mutex<PrivateKeySigner>,
  prompts: AtomicUsize,
}

#[async_trait]
impl Signer for SwitchingExtension {
  fn supports_nip44(&self) -> bool {
    true
  }
  async fn get_public_key(&self) -> Result<String, SignerError> {
    self.prompts.fetch_add(1, Ordering::Relaxed);
    Ok(self.current.lock().public_key())
  }
  async fn sign_event(&self, event: EventTemplate) -> Result<Event, SignerError> {
    let signer = self.current.lock().clone();
    signer.sign_event(event).await
  }
  async fn nip44_encrypt(&self, key: &str, text: &str) -> Result<String, SignerError> {
    let signer = self.current.lock().clone();
    signer.nip44_encrypt(key, text).await
  }
}

#[tokio::test]
async fn extension_prompts_once_skips_seeded_prompts_and_rejects_an_account_switch() {
  let first = PrivateKeySigner::new();
  let second = PrivateKeySigner::new();
  let injected = Arc::new(SwitchingExtension {
    current: Mutex::new(first.clone()),
    prompts: AtomicUsize::new(0),
  });
  let mut signer = ExtensionSigner::new(Some(injected.clone()), Some(first.public_key()));
  let calls = Arc::new(AtomicUsize::new(0));
  let count = calls.clone();
  signer.verify_event = Arc::new(move |event| {
    count.fetch_add(1, Ordering::Relaxed);
    verify_event(event)
  });
  assert_eq!(signer.get_public_key().await.unwrap(), first.public_key());
  assert_eq!(
    signer.sign_event(template()).await.unwrap().pubkey,
    first.public_key()
  );
  assert_eq!(calls.load(Ordering::Relaxed), 1);
  assert!(signer.nip04().is_none());
  assert!(
    signer
      .nip44()
      .unwrap()
      .encrypt(&second.public_key(), "test")
      .await
      .is_ok()
  );
  assert_eq!(injected.prompts.load(Ordering::Relaxed), 0);
  let unseeded = ExtensionSigner::new(Some(injected.clone()), None);
  for _ in 0..2 {
    assert_eq!(unseeded.get_public_key().await.unwrap(), first.public_key());
  }
  assert_eq!(injected.prompts.load(Ordering::Relaxed), 1);
  *injected.current.lock() = second;
  assert_eq!(
    signer.sign_event(template()).await,
    Err(SignerError::Mismatch)
  );
  assert_eq!(
    unseeded.sign_event(template()).await,
    Err(SignerError::Mismatch)
  );
}

#[tokio::test]
async fn invalid_drafts_and_declined_requests_cannot_produce_a_clipboard_signature() {
  let app = AmberClipboardSigner::new(Some(Arc::new(UnavailableHost(false))));
  let key = PrivateKeySigner::new().public_key();
  assert_eq!(
    app.sign_event_with_pubkey(template(), "bad").await,
    Err(SignerError::InvalidPublicKey)
  );
  assert_eq!(
    app
      .sign_event_with_pubkey(
        EventTemplate {
          kind: u64::MAX,
          ..template()
        },
        &key
      )
      .await,
    Err(SignerError::InvalidEvent)
  );
  assert_eq!(
    app.sign_event_with_pubkey(template(), &key).await,
    Err(SignerError::Rejected)
  );
}

#[tokio::test]
async fn host_verification_defaults_are_scoped_and_captured_when_a_signer_is_created() {
  use crate::signers::SerialPortSigner;
  let event = PrivateKeySigner::new()
    .sign_event(template())
    .await
    .unwrap();
  let mut options = HostSignerOptions::default();
  let existing = ExtensionSigner::with_options(None, None, &options);
  let reject: EventVerifier = Arc::new(|_| false);
  options.verify_event = Some(reject.clone());
  let signers = [
    ExtensionSigner::with_options(None, None, &options).verify_event,
    AmberClipboardSigner::with_options(None, &options).verify_event,
    AndroidNativeSigner::with_options(
      Arc::new(FakeApp::default()),
      "app.id".into(),
      None,
      &options,
    )
    .verify_event,
    SerialPortSigner::with_options("app", &options).verify_event,
  ];
  options.verify_event = None;
  for verify in signers {
    assert!(Arc::ptr_eq(&verify, &reject));
    assert!(!verify(&event));
  }
  assert!((existing.verify_event)(&event));
  assert!((ExtensionSigner::with_options(None, None, &options).verify_event)(&event));
  assert!((SerialPortSigner::DEFAULT_VERIFY_EVENT)(&event));
  assert!((ExtensionSigner::DEFAULT_VERIFY_EVENT)(&event));
  assert!((AmberClipboardSigner::DEFAULT_VERIFY_EVENT)(&event));
  assert!((AndroidNativeSigner::DEFAULT_VERIFY_EVENT)(&event));
}
