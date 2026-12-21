use std::{sync::Arc, time::Duration};

use aes::{
  Aes256,
  cipher::{BlockDecryptMut, BlockEncryptMut, KeyIvInit, block_padding::Pkcs7},
};
use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::StreamExt;
use nostr::{SecretKey, secp256k1::Parity};
use parking_lot::Mutex;
use rand::{RngCore, rngs::OsRng};
use tokio::{
  io::{AsyncRead, AsyncWrite, AsyncWriteExt},
  sync::Mutex as AsyncMutex,
  time::timeout,
};
use tokio_util::codec::{FramedRead, LinesCodec};
use zeroize::Zeroizing;

use super::{
  Event, EventTemplate, EventVerifier, HostSignerOptions, Signer, SignerError,
  host::{draft, with_signature},
  public_key, verify_event,
};

pub trait SerialDevice: AsyncRead + AsyncWrite + Send + Unpin + 'static {}
impl<D: AsyncRead + AsyncWrite + Send + Unpin + 'static> SerialDevice for D {}

#[derive(Default)]
struct State {
  connected: bool,
  key: Option<String>,
}

struct Port {
  reader: FramedRead<Box<dyn SerialDevice>, LinesCodec>,
  state: Arc<Mutex<State>>,
}

impl Drop for Port {
  fn drop(&mut self) {
    *self.state.lock() = State::default();
  }
}

const MAX_LINE: usize = 4096;
const TIMEOUT: Duration = Duration::from_secs(6);

impl Port {
  async fn write(&mut self, command: &str) -> Result<(), SignerError> {
    let io = self.reader.get_mut();
    io.write_all(command.as_bytes())
      .await
      .or(Err(SignerError::Unavailable))?;
    io.flush().await.or(Err(SignerError::Unavailable))
  }

  async fn reply(&mut self, method: &str) -> Result<String, SignerError> {
    while let Some(line) = self.reader.next().await {
      let line = Zeroizing::new(line.or(Err(SignerError::InvalidData))?);
      let mut parts = line.split_whitespace();
      if parts.next() == Some(method) {
        return Ok(line.trim()[method.len()..].trim().to_owned());
      }
    }
    Err(SignerError::Unavailable)
  }
}

fn command(method: &str, params: &[&str]) -> Result<Zeroizing<String>, SignerError> {
  let mut buffer = Zeroizing::new(String::with_capacity(MAX_LINE + 1));
  for token in std::iter::once(&method).chain(params) {
    if token.is_empty()
      || token.len() > MAX_LINE - buffer.len()
      || token.chars().any(|c| c.is_whitespace() || c.is_control())
    {
      return Err(SignerError::InvalidData);
    }
    buffer.push_str(token);
    buffer.push(' ');
    if buffer.len() > MAX_LINE {
      return Err(SignerError::InvalidData);
    }
  }
  buffer.pop();
  buffer.push('\n');
  Ok(buffer)
}

pub struct SerialPortSigner {
  host: String,
  port: AsyncMutex<Option<Port>>,
  state: Arc<Mutex<State>>,
  pub verify_event: EventVerifier,
}

impl SerialPortSigner {
  pub const BAUD_RATE: u32 = 9600;
  pub const DEFAULT_VERIFY_EVENT: fn(&Event) -> bool = verify_event;
  pub const METHOD_PING: &'static str = "/ping";
  pub const METHOD_LOG: &'static str = "/log";
  pub const METHOD_PUBLIC_KEY: &'static str = "/public-key";
  pub const METHOD_SIGN_MESSAGE: &'static str = "/sign-message";
  pub const METHOD_SHARED_SECRET: &'static str = "/shared-secret";
  pub const METHOD_RESTORE: &'static str = "/restore";
  pub const PUBLIC_METHODS: [&'static str; 4] = [
    Self::METHOD_PUBLIC_KEY,
    Self::METHOD_SIGN_MESSAGE,
    Self::METHOD_SHARED_SECRET,
    Self::METHOD_RESTORE,
  ];
  pub const SAFE_LOG_METHODS: [&'static str; 2] = [Self::METHOD_PING, Self::METHOD_PUBLIC_KEY];

  pub fn new(host: impl Into<String>) -> Self {
    Self::with_options(host, &HostSignerOptions::default())
  }

  pub fn with_options(host: impl Into<String>, options: &HostSignerOptions) -> Self {
    Self {
      host: host.into(),
      port: AsyncMutex::new(None),
      state: Arc::default(),
      verify_event: options.verifier(Self::DEFAULT_VERIFY_EVENT),
    }
  }

  pub fn supported(device: Option<&dyn SerialDevice>) -> bool {
    device.is_some()
  }

  pub fn is_connected(&self) -> bool {
    self.state.lock().connected
  }

  pub async fn connect_to_device(&self, device: impl SerialDevice) -> Result<(), SignerError> {
    let mut slot = self.port.try_lock().or(Err(SignerError::QueueFull))?;
    let ping = command(Self::METHOD_PING, &[&self.host])?;
    slot.take();
    let mut port = Port {
      reader: FramedRead::new(
        Box::new(device) as Box<dyn SerialDevice>,
        LinesCodec::new_with_max_length(MAX_LINE),
      ),
      state: self.state.clone(),
    };
    timeout(TIMEOUT, async {
      port.write("/ping\n").await?;
      port.write(&ping).await
    })
    .await
    .or(Err(SignerError::Timeout))??;
    *slot = Some(port);
    self.state.lock().connected = true;
    Ok(())
  }

  pub async fn send_command(&self, method: &str, params: &[&str]) -> Result<(), SignerError> {
    let reply = self
      .exchange(method, params, Self::PUBLIC_METHODS.contains(&method))
      .await?;
    drop(Zeroizing::new(reply));
    Ok(())
  }

  pub async fn call_method_on_device(
    &self,
    method: &str,
    params: &[&str],
  ) -> Result<String, SignerError> {
    if !Self::PUBLIC_METHODS.contains(&method) {
      return Err(SignerError::Unsupported);
    }
    self.exchange(method, params, true).await
  }

  async fn exchange(
    &self,
    method: &str,
    params: &[&str],
    expect_reply: bool,
  ) -> Result<String, SignerError> {
    let request = command(method, params)?;
    let mut slot = self.port.try_lock().or(Err(SignerError::QueueFull))?;
    // Replies have no command IDs. If a call is dropped or times out, close
    // the port so the next caller cannot be handed a stale reply.
    let mut port = slot.take().ok_or(SignerError::Unavailable)?;
    let result = timeout(TIMEOUT, async {
      port.write(&request).await?;
      if expect_reply {
        port.reply(method).await
      } else {
        Ok(String::new())
      }
    })
    .await
    .or(Err(SignerError::Timeout))??;
    match method {
      Self::METHOD_PUBLIC_KEY => self.state.lock().key = Some(public_key(&result)?.to_hex()),
      Self::METHOD_RESTORE => self.state.lock().key = None,
      _ => {}
    }
    *slot = Some(port);
    Ok(result)
  }

  pub async fn restore(&self, secret_key: &[u8]) -> Result<(), SignerError> {
    SecretKey::from_slice(secret_key).or(Err(SignerError::InvalidPrivateKey))?;
    let secret = Zeroizing::new(hex::encode(secret_key));
    self.send_command(Self::METHOD_RESTORE, &[&secret]).await
  }

  pub async fn ping(&self) -> Result<(), SignerError> {
    self.send_command(Self::METHOD_PING, &[&self.host]).await
  }

  pub async fn sign_event_with_pubkey(
    &self,
    template: EventTemplate,
    key: &str,
  ) -> Result<Event, SignerError> {
    let event = draft(template, key)?;
    let signature = self
      .call_method_on_device(Self::METHOD_SIGN_MESSAGE, &[&event.id])
      .await?;
    with_signature(event, signature, &self.verify_event)
  }

  async fn shared_secret(&self, key: &str) -> Result<Zeroizing<[u8; 32]>, SignerError> {
    let key = public_key(key)?
      .xonly()
      .or(Err(SignerError::InvalidPublicKey))?;
    let xy = key.public_key(Parity::Even).serialize_uncompressed();
    let reply = Zeroizing::new(
      self
        .call_method_on_device(Self::METHOD_SHARED_SECRET, &[&hex::encode(&xy[1..])])
        .await?,
    );
    let mut secret = Zeroizing::new([0; 32]);
    hex::decode_to_slice(reply.as_bytes(), &mut *secret).or(Err(SignerError::InvalidData))?;
    Ok(secret)
  }
}

#[async_trait]
impl Signer for SerialPortSigner {
  fn get_known_public_key(&self) -> Option<String> {
    self.state.lock().key.clone()
  }
  fn supports_nip04(&self) -> bool {
    true
  }

  async fn get_public_key(&self) -> Result<String, SignerError> {
    self
      .call_method_on_device(Self::METHOD_PUBLIC_KEY, &[])
      .await
  }

  async fn sign_event(&self, template: EventTemplate) -> Result<Event, SignerError> {
    let pk = self
      .get_known_public_key()
      .ok_or(SignerError::InvalidPublicKey)?;
    self.sign_event_with_pubkey(template, &pk).await
  }

  async fn nip04_encrypt(&self, key: &str, text: &str) -> Result<String, SignerError> {
    let secret = self.shared_secret(key).await?;
    let mut iv = [0; 16];
    OsRng.fill_bytes(&mut iv);
    let cipher = cbc::Encryptor::<Aes256>::new((&*secret).into(), (&iv).into());
    let data = cipher.encrypt_padded_vec_mut::<Pkcs7>(text.as_bytes());
    Ok(format!(
      "{}?iv={}",
      STANDARD.encode(data),
      STANDARD.encode(iv)
    ))
  }

  async fn nip04_decrypt(&self, key: &str, text: &str) -> Result<String, SignerError> {
    let (ciphertext, iv) = text.split_once("?iv=").ok_or(SignerError::Decryption)?;
    let data = STANDARD
      .decode(ciphertext)
      .or(Err(SignerError::Decryption))?;
    let iv: [u8; 16] = STANDARD
      .decode(iv)
      .or(Err(SignerError::Decryption))?
      .try_into()
      .or(Err(SignerError::Decryption))?;
    let secret = self.shared_secret(key).await?;
    let cipher = cbc::Decryptor::<Aes256>::new((&*secret).into(), (&iv).into());
    let bytes = cipher
      .decrypt_padded_vec_mut::<Pkcs7>(&data)
      .or(Err(SignerError::Decryption))?;
    String::from_utf8(bytes).or(Err(SignerError::Decryption))
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::signers::{PrivateKeySigner, SignerExt, tests::template};
  use tokio::io::{AsyncReadExt, duplex};

  #[tokio::test]
  async fn serial_commands_and_nip04_round_trip_through_a_framed_device() {
    let signer = SerialPortSigner::new("app.test");
    assert!(!signer.is_connected());
    assert_eq!(signer.get_known_public_key(), None);
    assert_eq!(
      signer.sign_event(template()).await,
      Err(SignerError::InvalidPublicKey)
    );
    assert_eq!(signer.get_public_key().await, Err(SignerError::Unavailable));
    let (port, mut device) = duplex(8192);
    assert!(SerialPortSigner::supported(Some(&port)));
    assert!(!SerialPortSigner::supported(None));
    assert_eq!(SerialPortSigner::BAUD_RATE, 9600);
    assert_eq!(SerialPortSigner::METHOD_LOG, "/log");
    assert_eq!(
      SerialPortSigner::PUBLIC_METHODS,
      ["/public-key", "/sign-message", "/shared-secret", "/restore"]
    );
    assert_eq!(SerialPortSigner::SAFE_LOG_METHODS, ["/ping", "/public-key"]);
    signer.connect_to_device(port).await.unwrap();
    assert!(signer.is_connected());
    signer.ping().await.unwrap();

    let local = PrivateKeySigner::new();
    let peer = PrivateKeySigner::new();
    let pk = local.public_key();
    let other = peer.public_key();
    let signed = local.sign_event(template()).await.unwrap();
    let key = nostr::util::generate_shared_key(local.0.secret_key(), &peer.0.public_key()).unwrap();
    let secret = hex::encode(key);
    let response = format!(
      "/ping pong\r\n/log ready\n/restore unrelated\n/public-key {pk}\n/sign-message {}\n/shared-secret {secret}\n/shared-secret {secret}\n/restore ok\n",
      signed.sig
    );
    let (a, b) = response.split_at(65);
    device.write_all(a.as_bytes()).await.unwrap();
    let pending = signer.get_public_key();
    tokio::pin!(pending);
    assert!(futures_util::poll!(&mut pending).is_pending());
    device.write_all(b.as_bytes()).await.unwrap();
    assert_eq!(pending.await.unwrap(), pk);
    assert_eq!(signer.get_known_public_key(), Some(pk.clone()));
    assert_eq!(signer.sign_event(template()).await.unwrap(), signed);
    assert!(signer.nip44().is_none());
    let nip04 = signer.nip04().unwrap();
    let payload = "tést 🦀";
    let encrypted = nip04.encrypt(&other, payload).await.unwrap();
    assert_eq!(peer.nip04_decrypt(&pk, &encrypted).await.unwrap(), payload);
    let encrypted = peer.nip04_encrypt(&pk, payload).await.unwrap();
    assert_eq!(nip04.decrypt(&other, &encrypted).await.unwrap(), payload);
    let new_secret = [7; 32];
    signer.restore(&new_secret).await.unwrap();
    assert_eq!(signer.get_known_public_key(), None);
    let xy = peer
      .0
      .public_key()
      .xonly()
      .unwrap()
      .public_key(Parity::Even)
      .serialize_uncompressed();
    let xy = hex::encode(&xy[1..]);
    let expected = format!(
      "/ping\n/ping app.test\n/ping app.test\n/public-key\n/sign-message {}\n/shared-secret {xy}\n/shared-secret {xy}\n/restore {}\n",
      signed.id,
      hex::encode(new_secret)
    );
    let mut actual = vec![0; expected.len()];
    device.read_exact(&mut actual).await.unwrap();
    assert_eq!(actual, expected.as_bytes());
  }

  #[tokio::test(start_paused = true)]
  async fn serial_busy_timeout_cancellation_and_disconnect_invalidate_the_device() {
    let signer = SerialPortSigner::new("app");
    let (port, device) = duplex(512);
    signer.connect_to_device(port).await.unwrap();
    {
      let pending = signer.get_public_key();
      tokio::pin!(pending);
      assert!(futures_util::poll!(&mut pending).is_pending());
      assert_eq!(signer.ping().await, Err(SignerError::QueueFull));
      assert_eq!(
        signer.connect_to_device(duplex(128).0).await,
        Err(SignerError::QueueFull)
      );
    }
    assert!(!signer.is_connected());
    drop(device);
    let (port, mut device) = duplex(512);
    signer.connect_to_device(port).await.unwrap();
    device.write_all(b"/log waiting...\n").await.unwrap();
    assert_eq!(signer.get_public_key().await, Err(SignerError::Timeout));
    assert!(!signer.is_connected());
    let (port, mut device) = duplex(512);
    signer.connect_to_device(port).await.unwrap();
    device.shutdown().await.unwrap();
    assert_eq!(signer.get_public_key().await, Err(SignerError::Unavailable));
    assert!(!signer.is_connected());
    let (port, _blocked) = duplex(1);
    assert_eq!(
      signer.connect_to_device(port).await,
      Err(SignerError::Timeout)
    );
    let (port, disconnected) = duplex(8);
    drop(disconnected);
    assert_eq!(
      signer.connect_to_device(port).await,
      Err(SignerError::Unavailable)
    );
  }

  #[tokio::test]
  async fn serial_rejects_injection_malformed_replies_and_invalid_signatures() {
    let mut signer = SerialPortSigner::new("app");
    let (port, mut device) = duplex(16384);
    signer.connect_to_device(port).await.unwrap();
    for invalid in ["", "hi\n/restore", "x y", "x\r", &"a".repeat(MAX_LINE)] {
      assert_eq!(
        signer.send_command("/ping", &[invalid]).await,
        Err(SignerError::InvalidData)
      );
    }
    assert!(command(&"x".repeat(MAX_LINE), &[]).is_err());
    assert_eq!(
      signer.call_method_on_device("/log", &[]).await,
      Err(SignerError::Unsupported)
    );
    assert_eq!(
      signer.restore(&[]).await,
      Err(SignerError::InvalidPrivateKey)
    );
    assert_eq!(
      signer.nip04_encrypt(&"ff".repeat(32), "").await,
      Err(SignerError::InvalidPublicKey)
    );
    for data in ["", "%?iv=AA==", "AA==?iv=%", "AA==?iv=AA=="] {
      assert_eq!(
        signer.nip04_decrypt("", data).await,
        Err(SignerError::Decryption)
      );
    }
    let local = PrivateKeySigner::new();
    let key = local.public_key();
    let event = local.sign_event(template()).await.unwrap();
    let replies = format!(
      "/sign-message broken\n/sign-message {}\n/shared-secret broken\n/shared-secret {}\n{}\n",
      event.sig,
      "00".repeat(32),
      "x".repeat(MAX_LINE + 1)
    );
    device.write_all(replies.as_bytes()).await.unwrap();
    assert_eq!(
      signer.sign_event_with_pubkey(template(), &key).await,
      Err(SignerError::InvalidEvent)
    );
    signer.verify_event = Arc::new(|_| false);
    assert_eq!(
      signer.sign_event_with_pubkey(template(), &key).await,
      Err(SignerError::InvalidEvent)
    );
    assert_eq!(
      signer.nip04_encrypt(&key, "test").await,
      Err(SignerError::InvalidData)
    );
    let malformed = format!("AA==?iv={}", STANDARD.encode([0; 16]));
    assert_eq!(
      signer.nip04_decrypt(&key, &malformed).await,
      Err(SignerError::Decryption)
    );
    assert_eq!(signer.get_public_key().await, Err(SignerError::InvalidData));
    assert!(!signer.is_connected());
  }
  #[tokio::test]
  async fn serial_rejects_bad_device_keys_and_parameters_before_trusting_the_device() {
    let key = PrivateKeySigner::new().public_key();
    let signer = SerialPortSigner::new("app");
    assert_eq!(
      SerialPortSigner::new("bad\nhost")
        .connect_to_device(duplex(128).0)
        .await,
      Err(SignerError::InvalidData)
    );
    assert_eq!(
      signer.sign_event_with_pubkey(template(), "bad").await,
      Err(SignerError::InvalidPublicKey)
    );
    assert_eq!(
      signer.sign_event_with_pubkey(template(), &key).await,
      Err(SignerError::Unavailable)
    );
    assert_eq!(
      signer.nip04_encrypt("bad", "text").await,
      Err(SignerError::InvalidPublicKey)
    );
    assert_eq!(
      signer.nip04_encrypt(&key, "text").await,
      Err(SignerError::Unavailable)
    );
    let (port, mut device) = duplex(128);
    signer.connect_to_device(port).await.unwrap();
    device.write_all(b"/public-key invalid\n").await.unwrap();
    assert_eq!(
      signer.get_public_key().await,
      Err(SignerError::InvalidPublicKey)
    );
    assert!(!signer.is_connected());
    let (port, device) = duplex(128);
    signer.connect_to_device(port).await.unwrap();
    drop(device);
    assert_eq!(signer.ping().await, Err(SignerError::Unavailable));
    assert!(!signer.is_connected());
  }
}
