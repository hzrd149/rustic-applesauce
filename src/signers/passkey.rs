use std::sync::{Arc, LazyLock};

use async_trait::async_trait;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use hkdf::Hkdf;
use k256::{Scalar, WideBytes, elliptic_curve::ops::ReduceNonZero};
use parking_lot::Mutex;
use rand::{RngCore, rngs::OsRng};
use sha2::{Digest, Sha256};
use zeroize::{Zeroize, Zeroizing};

use super::{PrivateKeySigner, SignerError, password::Unlockable};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PasskeyDerivation {
  pub salt: String,
  pub info: String,
}

impl Default for PasskeyDerivation {
  fn default() -> Self {
    // These are part of the persisted WebAuthn identity.
    Self {
      salt: "applesauce passkey identity v1".into(),
      info: "applesauce secp256k1 key v1".into(),
    }
  }
}

pub static DEFAULT_PASSKEY_DERIVATION: LazyLock<PasskeyDerivation> =
  LazyLock::new(PasskeyDerivation::default);

/// Match Applesauce's WebAuthn PRF to secp256k1 derivation using RustCrypto.
pub fn derive_passkey_key(secret: &[u8], derivation: &PasskeyDerivation) -> Zeroizing<[u8; 32]> {
  let salt = Sha256::digest(derivation.salt.as_bytes());
  let hkdf = Hkdf::<Sha256>::new(Some(&salt), secret);
  // Noble consumes a 48-byte big-endian seed. k256 accepts a full 512-bit
  // value, so the equivalent input is left-padded by 16 zero bytes.
  let mut wide = Zeroizing::new(WideBytes::default());
  hkdf
    .expand(derivation.info.as_bytes(), &mut wide[16..])
    .expect("48 bytes is within HKDF-SHA256's fixed output limit");
  let scalar = Zeroizing::new(<Scalar as ReduceNonZero<WideBytes>>::reduce_nonzero(&wide));
  Zeroizing::new(scalar.to_bytes().into())
}

#[derive(Clone)]
pub struct PasskeySignerOptions {
  pub credentials: Arc<dyn PasskeyCredentials>,
  pub derivation: PasskeyDerivation,
}

impl PasskeySignerOptions {
  pub fn new(credentials: Arc<dyn PasskeyCredentials>) -> Self {
    Self {
      credentials,
      derivation: PasskeyDerivation::default(),
    }
  }
}

#[derive(Clone)]
pub struct CreatePasskeyOptions {
  pub signer: PasskeySignerOptions,
  pub relying_party: Option<String>,
  pub relying_party_id: Option<String>,
}

pub struct PasskeyRequest {
  pub challenge: [u8; 32],
  pub salt: [u8; 32],
  pub credential_id: Option<Vec<u8>>,
  pub name: Option<String>,
  pub relying_party: Option<String>,
  pub relying_party_id: Option<String>,
  pub user_id: Option<[u8; 16]>,
}

impl PasskeyRequest {
  fn new(derivation: &PasskeyDerivation, credential_id: Option<Vec<u8>>) -> Self {
    let mut challenge = [0; 32];
    OsRng.fill_bytes(&mut challenge);
    Self {
      challenge,
      salt: Sha256::digest(derivation.salt.as_bytes()).into(),
      credential_id,
      name: None,
      relying_party: None,
      relying_party_id: None,
      user_id: None,
    }
  }
}

pub struct PasskeyResponse {
  pub raw_id: Vec<u8>,
  pub prf_secret: Option<[u8; 32]>,
  pub prf_enabled: bool,
}

impl Drop for PasskeyResponse {
  fn drop(&mut self) {
    self.prf_secret.zeroize();
  }
}

impl PasskeyResponse {
  fn signer(&self, derivation: &PasskeyDerivation) -> Result<PrivateKeySigner, SignerError> {
    let secret = self
      .prf_secret
      .as_ref()
      .ok_or(SignerError::PasskeyPrfUnsupported)?;
    PrivateKeySigner::from_bytes(&*derive_passkey_key(secret, derivation))
  }
}

/// The host must enforce user verification and request a discoverable credential
/// on creation. A dismissed prompt returns `SignerError::PasskeyCancelled`.
#[async_trait]
pub trait PasskeyCredentials: Send + Sync {
  async fn create(&self, request: PasskeyRequest) -> Result<PasskeyResponse, SignerError>;
  async fn get(&self, request: PasskeyRequest) -> Result<PasskeyResponse, SignerError>;
}

struct State {
  pubkey: Option<String>,
  signer: Option<PrivateKeySigner>,
  generation: u64,
}

pub struct PasskeySigner {
  credential_id: String,
  derivation: PasskeyDerivation,
  credentials: Arc<dyn PasskeyCredentials>,
  state: Mutex<State>,
  prompt: tokio::sync::Mutex<()>,
}

impl PasskeySigner {
  pub fn new(
    credential_id: String,
    pubkey: Option<String>,
    credentials: Arc<dyn PasskeyCredentials>,
  ) -> Self {
    Self {
      credential_id,
      credentials,
      derivation: PasskeyDerivation::default(),
      state: Mutex::new(State {
        pubkey,
        signer: None,
        generation: 0,
      }),
      prompt: tokio::sync::Mutex::new(()),
    }
  }

  pub fn supported(credentials: Option<&dyn PasskeyCredentials>) -> bool {
    credentials.is_some()
  }

  pub fn derivation(&self) -> &PasskeyDerivation {
    &self.derivation
  }

  pub fn with_derivation(mut self, derivation: PasskeyDerivation) -> Self {
    if self.derivation != derivation {
      self.lock();
      self.derivation = derivation;
    }
    self
  }

  pub fn credential_id(&self) -> &str {
    &self.credential_id
  }

  pub fn unlocked(&self) -> bool {
    self.state.lock().signer.is_some()
  }

  pub fn lock(&self) {
    let mut state = self.state.lock();
    state.signer = None;
    state.generation = state.generation.wrapping_add(1);
  }

  pub async fn unlock(&self) -> Result<(), SignerError> {
    self.get_unlocked().await?;
    Ok(())
  }

  pub async fn create(
    name: &str,
    credentials: Arc<dyn PasskeyCredentials>,
  ) -> Result<Self, SignerError> {
    Self::create_with_options(
      name,
      CreatePasskeyOptions {
        signer: PasskeySignerOptions::new(credentials),
        relying_party: None,
        relying_party_id: None,
      },
    )
    .await
  }

  pub async fn create_with_options(
    name: &str,
    options: CreatePasskeyOptions,
  ) -> Result<Self, SignerError> {
    let PasskeySignerOptions {
      credentials,
      derivation,
    } = options.signer;
    let mut request = PasskeyRequest::new(&derivation, None);
    let mut user_id = [0; 16];
    OsRng.fill_bytes(&mut user_id);
    request.name = Some(name.to_owned());
    request.relying_party = options.relying_party;
    request.relying_party_id = options.relying_party_id;
    request.user_id = Some(user_id);
    let response = credentials.create(request).await?;
    let signer = Self::from_response(&response, credentials, derivation)?;
    if !signer.unlocked() {
      if !response.prf_enabled {
        return Err(SignerError::PasskeyPrfUnsupported);
      }
      // Some authenticators only expose PRF output on the first assertion.
      signer.unlock().await?;
    }
    Ok(signer)
  }

  pub async fn from_passkey(credentials: Arc<dyn PasskeyCredentials>) -> Result<Self, SignerError> {
    Self::from_passkey_with_options(PasskeySignerOptions::new(credentials)).await
  }

  pub async fn from_passkey_with_options(
    options: PasskeySignerOptions,
  ) -> Result<Self, SignerError> {
    let PasskeySignerOptions {
      credentials,
      derivation,
    } = options;
    let response = credentials
      .get(PasskeyRequest::new(&derivation, None))
      .await?;
    let signer = Self::from_response(&response, credentials, derivation)?;
    if !signer.unlocked() {
      return Err(SignerError::PasskeyPrfUnsupported);
    }
    Ok(signer)
  }

  fn from_response(
    response: &PasskeyResponse,
    credentials: Arc<dyn PasskeyCredentials>,
    derivation: PasskeyDerivation,
  ) -> Result<Self, SignerError> {
    if response.raw_id.is_empty() {
      return Err(SignerError::InvalidData);
    }
    let mut signer = Self::new(URL_SAFE_NO_PAD.encode(&response.raw_id), None, credentials)
      .with_derivation(derivation);
    if response.prf_secret.is_none() {
      return Ok(signer);
    }
    response.signer(&signer.derivation).map(|key| {
      let state = signer.state.get_mut();
      state.pubkey = Some(key.public_key());
      state.signer = Some(key);
      signer
    })
  }
}

#[async_trait]
impl Unlockable for PasskeySigner {
  fn known_key(&self) -> Option<String> {
    self.state.lock().pubkey.clone()
  }

  async fn get_unlocked(&self) -> Result<PrivateKeySigner, SignerError> {
    let generation = self.state.lock().generation;
    let _prompt = self.prompt.lock().await;
    if let Some(key) = self.state.lock().signer.clone() {
      return Ok(key);
    }
    let id = URL_SAFE_NO_PAD
      .decode(&self.credential_id)
      .map_err(|_| SignerError::InvalidData)?;
    let response = self
      .credentials
      .get(PasskeyRequest::new(&self.derivation, Some(id)))
      .await?;
    if URL_SAFE_NO_PAD.encode(&response.raw_id) != self.credential_id {
      return Err(SignerError::Mismatch);
    }
    let signer = response.signer(&self.derivation)?;
    let mut state = self.state.lock();
    if generation != state.generation {
      return Err(SignerError::Aborted);
    }
    let key = signer.public_key();
    if state.pubkey.as_ref().is_some_and(|bound| *bound != key) {
      return Err(SignerError::Mismatch);
    }
    state.pubkey = Some(key);
    state.signer = Some(signer.clone());
    Ok(signer)
  }
}
