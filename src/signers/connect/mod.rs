//! NIP-46 sessions. Construction is inert. Opening a session installs one
//! subscription and the listener is cancelled when its owner drops.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use futures_util::StreamExt;
use parking_lot::Mutex;
use rand::{RngCore, rngs::OsRng};
use serde::Serialize;
use tokio::{sync::Notify, task::JoinHandle};
use zeroize::Zeroizing;

use super::{NostrSubscription, Signer, SignerError, is_nip04};
use crate::{Event, Filter, factory::EventTemplate};

pub const NOSTR_CONNECT_KIND: u64 = 24133;
const MAX_MESSAGE_BYTES: usize = 16 * 1024 * 1024;

fn random_id() -> String {
  let mut bytes = [0; 16];
  OsRng.fill_bytes(&mut bytes);
  hex::encode(bytes)
}

fn filter(target: &str, author: Option<String>) -> Filter {
  Filter {
    kinds: Some(vec![NOSTR_CONNECT_KIND]),
    authors: author.map(|key| vec![key]),
    tags: [("#p".to_owned(), vec![target.to_owned()])].into(),
    ..Default::default()
  }
}

async fn envelope(
  signer: &dyn Signer,
  target: &str,
  message: &impl Serialize,
  legacy: bool,
) -> Result<Event, SignerError> {
  let serialized = Zeroizing::new(serde_json::to_string(message)?);
  let content = if legacy {
    signer.nip04_encrypt(target, &serialized).await?
  } else {
    signer.nip44_encrypt(target, &serialized).await?
  };
  if content.len() > MAX_MESSAGE_BYTES {
    return Err(SignerError::InvalidData);
  }
  signer
    .sign_event(EventTemplate {
      kind: NOSTR_CONNECT_KIND,
      created_at: nostr::Timestamp::now().as_secs(),
      tags: vec![vec!["p".into(), target.to_owned()]],
      content,
    })
    .await
}

async fn plaintext(signer: &dyn Signer, event: &Event) -> Result<Zeroizing<String>, SignerError> {
  if event.content.len() > MAX_MESSAGE_BYTES {
    return Err(SignerError::InvalidData);
  }
  if is_nip04(&event.content) {
    signer.nip04_decrypt(&event.pubkey, &event.content).await
  } else {
    signer.nip44_decrypt(&event.pubkey, &event.content).await
  }
  .map(Zeroizing::new)
}

#[async_trait]
trait Peer: Send + Sync + 'static {
  fn subscription(&self) -> Result<NostrSubscription, SignerError>;
  async fn receive(&self, event: &Event) -> Result<(), SignerError>;
  fn failed(&self, error: SignerError);
  fn binding(&self) -> &Binding;
}

// Replacement is a latest-value operation. Establish the new subscription
// before publishing on its relays, even if the listener is between polls.
#[derive(Default)]
struct Binding {
  stream: Mutex<Option<NostrSubscription>>,
  changed: Notify,
}

impl Binding {
  fn replace(&self, stream: NostrSubscription) {
    *self.stream.lock() = Some(stream);
    self.changed.notify_one();
  }
}

#[derive(Default)]
struct Listener(Mutex<Option<JoinHandle<()>>>);

impl Listener {
  fn listening(&self) -> bool {
    self.0.lock().is_some()
  }

  fn open(&self, peer: Arc<dyn Peer>) -> Result<(), SignerError> {
    if self.listening() {
      return Ok(());
    }
    let handle = tokio::runtime::Handle::try_current().or(Err(SignerError::Unavailable))?;
    let ready = peer.binding().stream.lock().take();
    let stream = match ready {
      Some(stream) => stream,
      None => peer.subscription()?,
    };
    // Host subscription callbacks may query listening state. Invoke them
    // without holding the listener mutex, then install at most one worker.
    self
      .0
      .lock()
      .get_or_insert_with(|| handle.spawn(drive(peer, stream)));
    Ok(())
  }

  fn abort(&self) -> Option<JoinHandle<()>> {
    let handle = self.0.lock().take()?;
    handle.abort();
    Some(handle)
  }
}

impl Drop for Listener {
  fn drop(&mut self) {
    self.abort();
  }
}

async fn drive(peer: Arc<dyn Peer>, initial: NostrSubscription) {
  let mut stream = Some(initial);
  loop {
    let binding = peer.binding();
    tokio::select! {
      biased;
      _ = binding.changed.notified() => {
        if let Some(replacement) = binding.stream.lock().take() { stream = Some(replacement); }
      }
      item = async {
        if let Some(active) = &mut stream { active.next().await }
        else { tokio::time::sleep(Duration::from_secs(1)).await; None }
      } => {
        match item {
          Some(Ok(event)) => {
            if let Err(error) = peer.receive(&event).await { peer.failed(error); }
          }
          Some(Err(error)) => { peer.failed(error); stream = None; }
          None if stream.is_some() => { stream = None; }
          None => match peer.subscription() {
            Ok(active) => stream = Some(active),
            Err(error) => peer.failed(error),
          }
        }
      }
    }
  }
}

mod client;
pub use client::*;

mod provider;
pub use provider::*;

#[cfg(test)]
mod tests;
