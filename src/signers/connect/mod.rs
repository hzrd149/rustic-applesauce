//! NIP-46 sessions. Construction is inert. Opening a session installs one
//! subscription and the listener is cancelled when its owner drops.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use futures_util::StreamExt;
use parking_lot::Mutex;
use rand::{RngCore, rngs::OsRng};
use serde::Serialize;
use tokio::{
  sync::{Notify, watch},
  task::JoinHandle,
};
use tokio_util::sync::CancellationToken;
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
  async fn subscription(&self) -> Result<NostrSubscription, SignerError>;
  async fn receive(&self, binding: &Binding, event: &Event) -> Result<(), SignerError>;
  fn failed(&self, error: SignerError);
}

// A close retires the whole binding, including callers waiting to start. A
// later open can proceed even before the cancelled futures are polled again.
#[derive(Default)]
struct Binding {
  cancel: CancellationToken,
  starting: tokio::sync::Mutex<()>,
  // Provider approvals and incoming requests must agree on the authorized
  // client. A stopped provider's pending approval cannot block a new session.
  requests: tokio::sync::Mutex<()>,
  stream: Mutex<Option<NostrSubscription>>,
  changed: Notify,
  ready: watch::Sender<bool>,
}

impl Binding {
  async fn run<T>(
    &self,
    future: impl Future<Output = Result<T, SignerError>>,
  ) -> Result<T, SignerError> {
    tokio::select! {
      biased;
      _ = self.cancel.cancelled() => Err(SignerError::Aborted),
      result = future => result,
    }
  }

  async fn wait_ready(&self) -> Result<(), SignerError> {
    let mut state = self.ready.subscribe();
    state
      .wait_for(|ready| *ready)
      .await
      .map(drop)
      .or(Err(SignerError::Aborted))
  }

  // Establish the new subscription before publishing on its relays, even if
  // the listener is between polls.
  fn replace(&self, stream: NostrSubscription) -> Result<(), SignerError> {
    let mut slot = self.stream.lock();
    self.check_active()?;
    *slot = Some(stream);
    self.changed.notify_one();
    Ok(())
  }

  fn check_active(&self) -> Result<(), SignerError> {
    (!self.cancel.is_cancelled())
      .then_some(())
      .ok_or(SignerError::Aborted)
  }
}

#[derive(Default)]
struct ListenerState {
  binding: Arc<Binding>,
  task: Option<JoinHandle<()>>,
}

#[derive(Default)]
struct Listener(Mutex<ListenerState>);

impl Listener {
  fn binding(&self) -> Arc<Binding> {
    self.0.lock().binding.clone()
  }

  fn listening(&self) -> bool {
    self.active_binding().is_some()
  }

  fn active_binding(&self) -> Option<Arc<Binding>> {
    let state = self.0.lock();
    state
      .task
      .as_ref()
      .filter(|task| !task.is_finished())
      .map(|_| state.binding.clone())
  }

  async fn open(&self, peer: Arc<dyn Peer>, binding: &Arc<Binding>) -> Result<(), SignerError> {
    let handle = tokio::runtime::Handle::try_current().or(Err(SignerError::Unavailable))?;
    binding
      .run(async {
        // Only startup is serialized. Pool callbacks may query listening state
        // or trigger shutdown, so never hold the listener lock across I/O.
        let _starting = binding.starting.lock().await;
        if self.listening() {
          return Ok(());
        }
        let pending = binding.stream.lock().take();
        let stream = match pending {
          Some(stream) => stream,
          None => peer.subscription().await?,
        };
        let mut state = self.0.lock();
        binding.check_active()?;
        binding.ready.send_replace(true);
        state.task = Some(handle.spawn(drive(peer, binding.clone(), stream)));
        Ok(())
      })
      .await
  }

  // Cleanup of a cancelled RPC or waiter must never stop its successor.
  fn abort(&self, binding: &Binding) -> Option<ListenerState> {
    let mut state = self.0.lock();
    if !std::ptr::eq(state.binding.as_ref(), binding) {
      return None;
    }
    let retired = std::mem::take(&mut *state);
    binding.cancel.cancel();
    drop(state);
    if let Some(task) = &retired.task {
      task.abort();
    }
    binding.stream.lock().take();
    Some(retired)
  }
}

impl Drop for Listener {
  fn drop(&mut self) {
    self.abort(&self.binding());
  }
}

async fn drive(peer: Arc<dyn Peer>, binding: Arc<Binding>, initial: NostrSubscription) {
  let mut stream = Some(initial);
  loop {
    tokio::select! {
      biased;
      _ = binding.changed.notified() => {
        if let Some(replacement) = binding.stream.lock().take() {
          stream = Some(replacement);
          binding.ready.send_replace(true);
        }
      }
      item = async { stream.as_mut().expect("active subscription").next().await }, if stream.is_some() => {
        match item {
          Some(Ok(event)) => {
            if let Err(error) = peer.receive(&binding, &event).await { peer.failed(error); }
          }
          ended => {
            binding.ready.send_replace(false);
            stream = None;
            if let Some(Err(error)) = ended { peer.failed(error); }
          }
        }
      }
      // A replacement must interrupt both the backoff and the acquisition.
      result = async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        peer.subscription().await
      }, if stream.is_none() => match result {
        Ok(active) => {
          stream = Some(active);
          binding.ready.send_replace(true);
        }
        Err(error) => peer.failed(error),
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
