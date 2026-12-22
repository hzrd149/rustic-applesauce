//! One remote sign-in. Only the verified npub leaves the pairing task.

use std::{sync::Arc, time::Duration};

use rand::{RngCore, rngs::OsRng};
use rustic_applesauce::{
  EventTemplate, ObservableExt, RelayPool,
  helpers::{bytes_to_hex, npub_encode, unix_now},
  relay::PoolConfig,
  rx,
  signers::{
    NostrConnectAppMetadata, NostrConnectSigner, NostrConnectSignerOptions, Signer, SignerError,
    build_signing_permissions, parse_bunker_uri,
  },
};
use tokio::{sync::oneshot, time::timeout};

// Reuse the relay discovery demo's connector. It pins public DNS answers
// on every dial and still checks TLS against the original relay hostname.
#[path = "../../../src/demos/discovery.rs"]
mod discovery;
use discovery::DiscoveryFactory;

const PAIRING_RELAYS: [&str; 3] = [
  "wss://relay.nsec.app",
  "wss://relay.damus.io",
  "wss://nos.lol",
];
const INVALID_LINK: &str = "Use a bunker:// link with up to five public wss:// relays.";
const PROOF_KIND: u64 = 27_235;

pub async fn connect(
  bunker: Option<String>,
  pairing: oneshot::Sender<String>,
) -> Result<String, String> {
  let factory = DiscoveryFactory::new(None);
  let options = options(&factory, bunker.as_deref())?;
  run(factory, options, pairing).await.map_err(message)
}

fn options(
  factory: &DiscoveryFactory,
  bunker: Option<&str>,
) -> Result<NostrConnectSignerOptions, &'static str> {
  let mut options = NostrConnectSignerOptions {
    metadata: Some(NostrConnectAppMetadata {
      name: Some("Outbox".into()),
      permissions: Some(build_signing_permissions(&[PROOF_KIND])),
      ..Default::default()
    }),
    max_pending: 1,
    ..Default::default()
  };
  if let Some(link) = bunker {
    let link = link.trim();
    if link.len() > 4096 || link.contains('#') {
      return Err(INVALID_LINK);
    }
    let data = parse_bunker_uri(link).or(Err(INVALID_LINK))?;
    let address = format!("bunker://{}", data.remote);
    if !link
      .split_once('?')
      .is_some_and(|(key, _)| key.eq_ignore_ascii_case(&address))
      || data.relays.len() > 5
      || data
        .relays
        .iter()
        .any(|url| !url.starts_with("wss://") || factory.candidate(url).is_none())
    {
      return Err(INVALID_LINK);
    }
    options.remote = Some(data.remote);
    options.bunker_secret = data.bunker_secret;
    options.relays = data.relays;
  } else {
    options.relays = PAIRING_RELAYS.map(String::from).into();
  }
  Ok(options)
}

struct Session(Arc<RelayPool<DiscoveryFactory>>);

impl Drop for Session {
  fn drop(&mut self) {
    self.0.shutdown();
  }
}

async fn run(
  factory: DiscoveryFactory,
  options: NostrConnectSignerOptions,
  pairing: oneshot::Sender<String>,
) -> Result<String, SignerError> {
  let (pool, driver) = RelayPool::new(factory, PoolConfig::default()).expect("valid pool defaults");
  let session = Session(Arc::new(pool));
  let signer = NostrConnectSigner::new(session.0.clone(), options)?;
  // Dropping this task also drops the signer listener and the entire pool.
  // Normal completion closes the listener first and lets the driver drain.
  let login = async move {
    let result = timeout(
      Duration::from_secs(180),
      authorize(&signer, &session.0, pairing),
    )
    .await
    .unwrap_or(Err(SignerError::Timeout));
    signer.close().await;
    drop(session);
    result
  };
  let (result, _) = tokio::join!(login, driver);
  result
}

async fn authorize(
  signer: &NostrConnectSigner,
  pool: &RelayPool<DiscoveryFactory>,
  pairing: oneshot::Sender<String>,
) -> Result<String, SignerError> {
  if signer.remote().is_some() {
    // NIP-46 replies are ephemeral. Wait for an active inbox before
    // publishing the first request on this dedicated pairing pool.
    signer.open().await?;
    let inboxes = signer
      .relays()
      .into_iter()
      .filter_map(|url| pool.relay(url).ok())
      .map(|relay| relay.as_relay().reqs_observable());
    let ready = rx::merge(inboxes)
      .filter(|requests| !requests.is_empty())
      .into_cloneable_boxed();
    timeout(Duration::from_secs(15), rx::first_value_from(ready))
      .await
      .or(Err(SignerError::Timeout))?
      .or(Err(SignerError::Unavailable))?;
    signer
      .connect(None, &build_signing_permissions(&[PROOF_KIND]))
      .await?;
  } else {
    signer
      .get_nostr_connect_uri()
      .and_then(|uri| pairing.send(uri).or(Err(SignerError::Aborted)))?;
    signer.wait_for_signer().await?;
  }

  // The bunker transport key can differ from the account. Fetching the
  // account first pins the key NostrConnectSigner checks alongside the
  // exact event template, canonical ID and signature in sign_event.
  let key = signer.get_public_key().await?;
  let mut nonce = [0; 32];
  OsRng.fill_bytes(&mut nonce);
  // A reserved audience keeps this one-use proof local to the native app.
  // No HTTP request is sent and the proof is discarded after verification.
  let proof = EventTemplate {
    kind: PROOF_KIND,
    created_at: unix_now(),
    content: String::new(),
    tags: vec![
      vec!["u".into(), "https://outbox.invalid/api/login".into()],
      vec!["method".into(), "POST".into()],
      vec!["challenge".into(), bytes_to_hex(nonce)],
    ],
  };
  timeout(Duration::from_secs(60), signer.sign_event(proof))
    .await
    .unwrap_or(Err(SignerError::Timeout))?;
  npub_encode(&key).ok_or(SignerError::InvalidPublicKey)
}

fn message(error: SignerError) -> String {
  match error {
    SignerError::Rejected => "Your signer declined the request.",
    SignerError::Timeout => "Pairing timed out. Connect again to get a new code.",
    _ => "Sign-in didn’t finish. Check your signer and try again.",
  }
  .into()
}

#[cfg(test)]
mod tests;
