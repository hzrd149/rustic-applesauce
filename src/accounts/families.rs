use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{Account, AccountError, BaseAccount, PasswordPrompt, SerializedAccount};
use crate::signers::{
  AmberClipboard, AmberClipboardSigner, AndroidNativeSigner, AndroidSignerPlugin, ExtensionSigner,
  Nbunksec, NostrConnectSigner, NostrConnectSignerOptions, NostrPool, PasskeyCredentials,
  PasskeyDerivation, PasskeySigner, PasswordSigner, PrivateKeySigner, ReadonlySigner,
  SeedWordsSigner, SerialPortSigner, Signer, SignerError,
};

#[derive(Serialize, Deserialize)]
pub struct PrivateKeyAccountSignerData {
  pub key: String,
}

pub type SeedWordsAccountSignerData = PrivateKeyAccountSignerData;

#[derive(Serialize, Deserialize)]
pub struct PasswordAccountSignerData {
  pub ncryptsec: String,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PasskeyAccountSignerData {
  pub credential_id: String,
}

pub type NostrConnectAccountSignerData = Nbunksec;

// Platform capabilities belong to the importing application and are never serialized.
#[derive(Clone, Default)]
pub struct AccountServices {
  pub extension: Option<Arc<dyn Signer>>,
  pub amber_clipboard: Option<Arc<dyn AmberClipboard>>,
  pub serial_port: Option<Arc<SerialPortSigner>>,
  pub android: Option<Arc<dyn AndroidSignerPlugin>>,
  pub pool: Option<Arc<dyn NostrPool>>,
  pub passkeys: Option<Arc<dyn PasskeyCredentials>>,
  pub derivation: PasskeyDerivation,
  pub password_prompt: Option<PasswordPrompt>,
}

#[derive(Clone, Copy)]
pub struct AccountType {
  pub name: &'static str,
  pub plaintext_key: bool,
  pub restore: fn(&SerializedAccount, &AccountServices) -> Result<BaseAccount, AccountError>,
}

pub use AccountType as IAccountConstructor;

impl AccountType {
  pub fn create(
    &self,
    pubkey: impl Into<String>,
    signer: Arc<dyn Signer>,
    save: impl Fn() -> Result<Option<Value>, AccountError> + Send + Sync + 'static,
  ) -> BaseAccount {
    BaseAccount::custom(pubkey, signer, self.name, self.plaintext_key, save)
  }

  pub fn from_json(&self, record: &SerializedAccount) -> Result<BaseAccount, AccountError> {
    (self.restore)(record, &AccountServices::default())
  }
}

pub trait AccountFamily: Sized + Into<BaseAccount> {
  const NAME: &'static str;
  const PLAINTEXT: bool = false;

  fn load(data: &SerializedAccount, services: &AccountServices) -> Result<Self, AccountError>;
}

impl<S: ?Sized, K> Account<S, K>
where
  Self: AccountFamily,
{
  pub const TYPE: &'static str = Self::NAME;
  pub const PLAINTEXT_KEY: bool = Self::PLAINTEXT;
  pub const ACCOUNT_TYPE: AccountType = AccountType {
    name: Self::NAME,
    plaintext_key: Self::PLAINTEXT,
    restore: |data, services| Self::from_json_with(data, services).map(Into::into),
  };

  pub fn from_json(data: &SerializedAccount) -> Result<Self, AccountError> {
    Self::from_json_with(data, &AccountServices::default())
  }

  pub fn from_json_with(
    data: &SerializedAccount,
    services: &AccountServices,
  ) -> Result<Self, AccountError> {
    Self::load(data, services)?.load_common_fields(data)
  }

  fn create(
    pubkey: impl Into<String>,
    signer: Arc<S>,
    save: impl Fn() -> Result<Option<Value>, AccountError> + Send + Sync + 'static,
  ) -> Self {
    Self::bind(
      pubkey.into(),
      signer,
      Self::NAME.into(),
      Self::PLAINTEXT,
      None,
      save,
    )
  }
}

fn field<'a>(data: &'a SerializedAccount, name: &str) -> Result<&'a str, AccountError> {
  data
    .signer
    .as_ref()
    .and_then(|v| v.get(name))
    .and_then(Value::as_str)
    .filter(|s| !s.is_empty())
    .ok_or(AccountError::InvalidData)
}

pub enum FromSeedWords {}
pub type SeedWordsAccount = Account<SeedWordsSigner, FromSeedWords>;
pub type PrivateKeyAccount = Account<PrivateKeySigner>;
pub type SimpleAccount = PrivateKeyAccount;

impl<K> Account<PrivateKeySigner, K>
where
  Self: AccountFamily,
{
  pub fn new(pubkey: impl Into<String>, signer: PrivateKeySigner) -> Self {
    let signer = Arc::new(signer);
    Self::create(pubkey, signer.clone(), move || {
      Ok(Some(json!({"key": signer.secret_key_hex()})))
    })
  }

  fn local(signer: PrivateKeySigner) -> Self {
    Self::new(signer.public_key(), signer)
  }
}

impl PrivateKeyAccount {
  pub fn from_key(key: &str) -> Result<Self, SignerError> {
    PrivateKeySigner::from_key(key).map(Self::local)
  }

  pub fn from_bytes(bytes: &[u8]) -> Result<Self, SignerError> {
    PrivateKeySigner::from_bytes(bytes).map(Self::local)
  }

  pub fn generate_new() -> Self {
    Self::local(PrivateKeySigner::new())
  }
}

impl AccountFamily for PrivateKeyAccount {
  const NAME: &'static str = "nsec";
  const PLAINTEXT: bool = true;

  fn load(data: &SerializedAccount, _: &AccountServices) -> Result<Self, AccountError> {
    Ok(Self::from_key(field(data, "key")?)?)
  }
}

impl SeedWordsAccount {
  pub fn from_words(
    words: &str,
    account: u32,
    passphrase: Option<&str>,
  ) -> Result<Self, SignerError> {
    SeedWordsSigner::from_words(words, account, passphrase).map(Self::local)
  }
}

impl AccountFamily for SeedWordsAccount {
  const NAME: &'static str = "seed-words";
  const PLAINTEXT: bool = true;

  fn load(data: &SerializedAccount, _: &AccountServices) -> Result<Self, AccountError> {
    Ok(Self::local(SeedWordsSigner::from_key(field(data, "key")?)?))
  }
}

pub type ReadonlyAccount = Account<ReadonlySigner>;

impl ReadonlyAccount {
  pub fn new(pubkey: impl Into<String>, signer: ReadonlySigner) -> Self {
    Self::create(pubkey, Arc::new(signer), || Ok(None))
  }

  pub fn from_pubkey(pubkey: &str) -> Result<Self, SignerError> {
    let signer = ReadonlySigner::from_pubkey(pubkey)?;
    Ok(Self::new(signer.public_key(), signer))
  }
}

impl AccountFamily for ReadonlyAccount {
  const NAME: &'static str = "readonly";

  fn load(data: &SerializedAccount, _: &AccountServices) -> Result<Self, AccountError> {
    Ok(Self::from_pubkey(&data.pubkey)?)
  }
}

pub type PasswordAccount = Account<PasswordSigner>;

impl PasswordAccount {
  pub fn new(pubkey: impl Into<String>, signer: PasswordSigner) -> Self {
    Self::bind(
      pubkey.into(),
      Arc::new(signer.clone()),
      Self::TYPE.into(),
      false,
      Some(signer.clone()),
      move || {
        let ncryptsec = signer.ncryptsec().ok_or(AccountError::NotSerializable)?;
        Ok(Some(json!({"ncryptsec": ncryptsec})))
      },
    )
  }

  pub fn from_ncryptsec(pubkey: impl Into<String>, ncryptsec: &str) -> Result<Self, SignerError> {
    Ok(Self::new(pubkey, PasswordSigner::locked(ncryptsec)?))
  }

  pub fn unlocked(&self) -> bool {
    self.signer.unlocked()
  }

  pub async fn unlock(&self, password: Option<&str>) -> Result<(), SignerError> {
    match password {
      Some(password) if !password.is_empty() => self.signer.unlock(password).await,
      _ => self.prompt_for_password(&self.signer).await,
    }
  }
}

impl AccountFamily for PasswordAccount {
  const NAME: &'static str = "ncryptsec";

  fn load(data: &SerializedAccount, services: &AccountServices) -> Result<Self, AccountError> {
    let account = Self::from_ncryptsec(&data.pubkey, field(data, "ncryptsec")?)?;
    account.set_password_prompt(services.password_prompt.clone());
    Ok(account)
  }
}

pub type PasskeyAccount = Account<PasskeySigner>;

impl PasskeyAccount {
  pub fn new(pubkey: impl Into<String>, signer: PasskeySigner) -> Self {
    let signer = Arc::new(signer);
    Self::create(pubkey, signer.clone(), move || {
      Ok(Some(json!({"credentialId": signer.credential_id()})))
    })
  }

  pub async fn from_signer(signer: PasskeySigner) -> Result<Self, SignerError> {
    Ok(Self::new(signer.get_public_key().await?, signer))
  }

  pub fn unlocked(&self) -> bool {
    self.signer.unlocked()
  }

  pub async fn unlock(&self) -> Result<(), SignerError> {
    self.signer.unlock().await
  }
}

impl AccountFamily for PasskeyAccount {
  const NAME: &'static str = "passkey";

  fn load(data: &SerializedAccount, services: &AccountServices) -> Result<Self, AccountError> {
    let signer = PasskeySigner::new(
      field(data, "credentialId")?.to_owned(),
      Some(data.pubkey.clone()),
      services.passkeys.clone().ok_or(SignerError::Unavailable)?,
    )
    .with_derivation(services.derivation.clone());
    Ok(Self::new(&data.pubkey, signer))
  }
}

pub type NostrConnectAccount = Account<NostrConnectSigner>;

impl NostrConnectAccount {
  pub fn new(pubkey: impl Into<String>, signer: NostrConnectSigner) -> Self {
    let signer = Arc::new(signer);
    Self::create(pubkey, signer.clone(), move || {
      let session = signer.session()?;
      serde_json::to_value(session)
        .map(Some)
        .or(Err(AccountError::NotSerializable))
    })
  }
}

impl AccountFamily for NostrConnectAccount {
  const NAME: &'static str = "nostr-connect";

  fn load(data: &SerializedAccount, services: &AccountServices) -> Result<Self, AccountError> {
    let saved: Nbunksec =
      serde_json::from_value(data.signer.clone().ok_or(AccountError::InvalidData)?)
        .or(Err(AccountError::InvalidData))?;
    let signer = NostrConnectSigner::new(
      services.pool.clone().ok_or(SignerError::Unavailable)?,
      NostrConnectSignerOptions {
        signer: Some(PrivateKeySigner::from_key(&saved.client_key)?),
        relays: saved.relays,
        pubkey: Some(data.pubkey.clone()),
        remote: Some(saved.remote),
        bunker_secret: saved.bunker_secret,
        ..Default::default()
      },
    )?;
    Ok(Self::new(&data.pubkey, signer))
  }
}

pub type ExtensionAccount = Account<ExtensionSigner>;

impl ExtensionAccount {
  pub fn new(pubkey: impl Into<String>, signer: ExtensionSigner) -> Self {
    Self::create(pubkey, Arc::new(signer), || Ok(None))
  }

  pub async fn from_extension(host: Option<Arc<dyn Signer>>) -> Result<Self, SignerError> {
    let signer = ExtensionSigner::new(host, None);
    Ok(Self::new(signer.get_public_key().await?, signer))
  }
}

impl AccountFamily for ExtensionAccount {
  const NAME: &'static str = "extension";

  fn load(data: &SerializedAccount, services: &AccountServices) -> Result<Self, AccountError> {
    Ok(Self::new(
      &data.pubkey,
      ExtensionSigner::new(services.extension.clone(), Some(data.pubkey.clone())),
    ))
  }
}

pub type AmberClipboardAccount = Account<AmberClipboardSigner>;
pub type SerialPortAccount = Account<SerialPortSigner>;
pub type AndroidNativeAccount = Account<AndroidNativeSigner>;

impl AmberClipboardAccount {
  pub fn new(pubkey: impl Into<String>, signer: AmberClipboardSigner) -> Self {
    Self::create(pubkey, Arc::new(signer), || Ok(None))
  }
}

impl AccountFamily for AmberClipboardAccount {
  const NAME: &'static str = "amber-clipboard";

  fn load(data: &SerializedAccount, services: &AccountServices) -> Result<Self, AccountError> {
    Ok(Self::new(
      &data.pubkey,
      AmberClipboardSigner::new(services.amber_clipboard.clone()),
    ))
  }
}

impl SerialPortAccount {
  pub fn new(pubkey: impl Into<String>, signer: impl Into<Arc<SerialPortSigner>>) -> Self {
    Self::create(pubkey, signer.into(), || Ok(None))
  }

  pub async fn unlock(&self) -> bool {
    self.get_public_key().await.is_ok()
  }
}

impl AccountFamily for SerialPortAccount {
  const NAME: &'static str = "serial-port";

  fn load(data: &SerializedAccount, services: &AccountServices) -> Result<Self, AccountError> {
    Ok(Self::new(
      &data.pubkey,
      services
        .serial_port
        .clone()
        .unwrap_or_else(|| Arc::new(SerialPortSigner::new("rustic-applesauce"))),
    ))
  }
}

impl AndroidNativeAccount {
  pub fn new(pubkey: impl Into<String>, signer: AndroidNativeSigner) -> Self {
    let signer = Arc::new(signer);
    Self::create(pubkey, signer.clone(), move || {
      Ok(Some(json!({"packageName": signer.package_name})))
    })
  }

  pub async fn get_signer_apps(apps: &dyn AndroidSignerPlugin) -> Result<Vec<String>, SignerError> {
    AndroidNativeSigner::get_signer_apps(apps).await
  }

  pub async fn from_app(
    apps: Arc<dyn AndroidSignerPlugin>,
    package_name: String,
  ) -> Result<Self, SignerError> {
    let signer = AndroidNativeSigner::new(apps, package_name, None);
    Ok(Self::new(signer.get_public_key().await?, signer))
  }
}

impl AccountFamily for AndroidNativeAccount {
  const NAME: &'static str = "android-native";

  fn load(data: &SerializedAccount, services: &AccountServices) -> Result<Self, AccountError> {
    let signer = AndroidNativeSigner::new(
      services.android.clone().ok_or(SignerError::Unavailable)?,
      field(data, "packageName")?.to_owned(),
      Some(data.pubkey.clone()),
    );
    Ok(Self::new(&data.pubkey, signer))
  }
}
