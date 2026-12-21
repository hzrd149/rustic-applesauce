use super::{MessageError, MessagePool, observe};
use crate::Event;
use crate::factory::EventTemplate;
use crate::relay::protocol::{AuthRequirement, RelayAuthContext, RelayAuthOptions, RelayStatus};
use crate::rx::{ObservableExt, Rx};
use crate::signers::{Signer, SignerError};
use async_trait::async_trait;
use futures_util::future::join_all;
use indexmap::IndexMap;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::sync::{Mutex as Queue, OnceCell, watch};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MessageAuthenticationStatus {
  Authenticated,
  Skipped,
  Failed(MessageError),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessageAuthenticationResult {
  pub url: String,
  pub status: MessageAuthenticationStatus,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum MessageAuthState {
  #[default]
  Pending,
  Authenticating,
  Failed(MessageError),
}

#[derive(Clone, Debug)]
pub struct MessageAuthRequest {
  pub url: String,
  pub context: RelayAuthContext,
  pub state: MessageAuthState,
}

struct Pending {
  context: RelayAuthContext,
  settled: CancellationToken,
}

struct Attempt {
  result: OnceCell<MessageAuthenticationStatus>,
  signal: CancellationToken,
}

#[derive(Default)]
struct State {
  next: u64,
  generation: CancellationToken,
  pending: IndexMap<u64, Pending>,
  attempts: HashMap<String, Arc<Attempt>>,
  failures: HashMap<String, MessageError>,
}

struct Inner {
  registry: Arc<RequestRegistry>,
  signer: Option<Arc<dyn Signer>>,
  pool: Arc<dyn MessagePool>,
  queue: Option<Queue<()>>,
  signer_queue: Option<Arc<Queue<()>>>,
}

// Status streams need the request state, but retaining the pool or the
// signer in those tasks would keep the owner's resources alive indefinitely.
struct RequestRegistry {
  pubkey: String,
  requests: watch::Sender<Vec<MessageAuthRequest>>,
  state: Mutex<State>,
}

impl Drop for Inner {
  fn drop(&mut self) {
    let state = self.registry.state.lock();
    state.generation.cancel();
    for pending in state.pending.values() {
      pending.settled.cancel();
    }
  }
}

#[derive(Clone)]
pub struct MessageAuthentication(Arc<Inner>);

pub struct MessageAuthLease {
  owner: Weak<Inner>,
  id: u64,
  settled: CancellationToken,
}
impl MessageAuthLease {
  pub async fn settled(&self) {
    self.settled.cancelled().await;
  }
}
impl Drop for MessageAuthLease {
  fn drop(&mut self) {
    if let Some(owner) = self.owner.upgrade() {
      owner.registry.remove(self.id, false);
    }
  }
}

impl RequestRegistry {
  fn emit(&self, state: &State) {
    let mut contexts = IndexMap::new();
    for pending in state.pending.values() {
      contexts.insert(pending.context.url.clone(), pending.context.clone());
    }
    let requests = contexts
      .into_iter()
      .map(|(url, context)| {
        let state = if state.attempts.contains_key(&url) {
          MessageAuthState::Authenticating
        } else if let Some(error) = state.failures.get(&url) {
          MessageAuthState::Failed(error.clone())
        } else {
          MessageAuthState::Pending
        };
        MessageAuthRequest {
          url,
          context,
          state,
        }
      })
      .collect();
    self.requests.send_replace(requests);
  }

  fn remove(&self, id: u64, authenticated: bool) {
    let mut state = self.state.lock();
    let Some(pending) = state.pending.shift_remove(&id) else {
      return;
    };
    pending.settled.cancel();
    let url = pending.context.url;
    if !state.pending.values().any(|entry| entry.context.url == url) {
      state.failures.remove(&url);
      if !authenticated && let Some(attempt) = state.attempts.remove(&url) {
        attempt.signal.cancel();
      }
    }
    self.emit(&state);
  }

  fn update_status(&self, id: u64, status: RelayStatus) {
    let mut state = self.state.lock();
    let Some(entry) = state.pending.get_mut(&id) else {
      return;
    };
    let requirement = &entry.context.requirement;
    let satisfied = match requirement {
      AuthRequirement::Pubkeys(keys) => keys
        .iter()
        .all(|key| status.authenticated_pubkeys.contains(key)),
      _ => status.authenticated_pubkeys.contains(&self.pubkey),
    };
    if satisfied {
      drop(state);
      self.remove(id, true);
    } else if entry.context.challenge != status.challenge {
      entry.context.challenge = status.challenge;
      self.emit(&state);
    }
  }

  fn reserve(&self, state: &mut State, url: &str) -> Arc<Attempt> {
    state.failures.remove(url);
    state
      .attempts
      .entry(url.into())
      .or_insert_with(|| {
        Arc::new(Attempt {
          result: OnceCell::new(),
          signal: state.generation.child_token(),
        })
      })
      .clone()
  }
}

impl MessageAuthentication {
  pub fn new(
    pool: Arc<dyn MessagePool>,
    pubkey: String,
    signer: Option<Arc<dyn Signer>>,
    concurrent: bool,
  ) -> Self {
    Self(Arc::new(Inner {
      pool,
      signer,
      queue: (!concurrent).then(Queue::default),
      signer_queue: (!concurrent).then(Arc::default),
      registry: Arc::new(RequestRegistry {
        pubkey,
        requests: watch::channel(Vec::new()).0,
        state: Mutex::new(State::default()),
      }),
    }))
  }
  pub fn requests(&self) -> Rx<Vec<MessageAuthRequest>> {
    observe(&self.0.registry.requests)
  }
  pub fn current_requests(&self) -> Vec<MessageAuthRequest> {
    self.0.registry.requests.borrow().clone()
  }
  pub fn has_request(&self, url: &str) -> bool {
    self
      .0
      .registry
      .requests
      .borrow()
      .iter()
      .any(|req| req.url == url)
  }

  pub fn configure(&self, mut options: RelayAuthOptions) -> RelayAuthOptions {
    let tracker = self.clone();
    let timeout = options.auth_timeout;
    let original = options.on_auth_required.take();
    options.wait_for_auth = AuthRequirement::Pubkeys(vec![self.0.registry.pubkey.clone()]);
    options.on_auth_required = Some(Arc::new(move |context| {
      let tracker = tracker.clone();
      let original = original.clone();
      Box::pin(async move {
        let lease = tracker
          .track(context.clone(), timeout)
          .map_err(|e| e.to_string())?;
        if let Some(handler) = original {
          handler(context).await?;
        }
        lease.settled().await;
        Ok(())
      })
    }));
    options
  }

  pub fn track(
    &self,
    context: RelayAuthContext,
    timeout: Option<Duration>,
  ) -> Result<MessageAuthLease, MessageError> {
    let signal = context.signal.clone();
    let status = self.0.pool.relay_status(&context.url);
    let settled = CancellationToken::new();
    let id = {
      let mut state = self.0.registry.state.lock();
      if state.pending.len() >= 1024 {
        return Err(MessageError::Busy);
      }
      let id = state.next;
      state.next = state.next.wrapping_add(1);
      state.pending.insert(
        id,
        Pending {
          context,
          settled: settled.clone(),
        },
      );
      self.0.registry.emit(&state);
      id
    };
    let lease = MessageAuthLease {
      owner: Arc::downgrade(&self.0),
      id,
      settled: settled.clone(),
    };
    let registry = self.0.registry.clone();
    let deadline = timeout.map(|duration| tokio::time::Instant::now() + duration);
    // Attach before returning. An external approval can arrive synchronously
    // and be replaced by a new challenge before the next executor turn.
    let statuses = status.map(|source| {
      let registry = registry.clone();
      source.subscribe_with_callback(move |value| registry.update_status(id, value), drop)
    });
    tokio::spawn(async move {
      let _statuses = statuses;
      let expiry = async {
        if let Some(until) = deadline {
          tokio::time::sleep_until(until).await;
        } else {
          futures_util::future::pending::<()>().await;
        }
      };
      tokio::select! {
        biased;
        _ = settled.cancelled() => return,
        _ = signal.cancelled() => {},
        _ = expiry => {},
      }
      registry.remove(id, false);
    });
    Ok(lease)
  }

  async fn run(&self, url: &str, attempt: &Attempt) -> Result<(), MessageError> {
    let _guard = match &self.0.queue {
      Some(queue) => Some(queue.lock().await),
      None => None,
    };
    // A previous relay may have timed out before its signer settled. Do
    // not start a new relay deadline while its prompt is still open.
    if let Some(prompts) = &self.0.signer_queue {
      drop(prompts.lock().await);
    }
    if !self.has_request(url) {
      return Err(MessageError::NoAuthRequest);
    }
    let signer = self
      .0
      .signer
      .clone()
      .ok_or(MessageError::SignerUnavailable)?;
    if signer.get_public_key().await? != self.0.registry.pubkey {
      return Err(MessageError::SignerMismatch);
    }
    if !self.has_request(url) {
      return Err(MessageError::NoAuthRequest);
    }
    let guarded = GuardedSigner {
      signer,
      queue: self.0.signer_queue.clone(),
      signal: attempt.signal.clone(),
    };
    self
      .0
      .pool
      .authenticate(url, Arc::new(guarded), attempt.signal.clone())
      .await
  }

  async fn execute(&self, url: String, attempt: Arc<Attempt>) -> MessageAuthenticationResult {
    let status = attempt
      .result
      .get_or_init(|| async {
        let result = tokio::select! {
          biased;
          _ = attempt.signal.cancelled() => Err(MessageError::Cancelled),
          result = self.run(&url, &attempt) => result,
        };
        let mut state = self.0.registry.state.lock();
        let current = state
          .attempts
          .get(&url)
          .is_some_and(|known| Arc::ptr_eq(known, &attempt));
        if !current {
          return MessageAuthenticationStatus::Skipped;
        }
        state.attempts.remove(&url);
        let status = match result {
          Ok(()) => {
            state.pending.retain(|_, entry| {
              if entry.context.url == url {
                entry.settled.cancel();
                false
              } else {
                true
              }
            });
            MessageAuthenticationStatus::Authenticated
          }
          Err(_) if !self.has_request(&url) => MessageAuthenticationStatus::Skipped,
          Err(error) => {
            state.failures.insert(url.clone(), error.clone());
            MessageAuthenticationStatus::Failed(error)
          }
        };
        self.0.registry.emit(&state);
        status
      })
      .await
      .clone();
    MessageAuthenticationResult { url, status }
  }

  pub async fn authenticate(&self, url: &str) -> Result<(), MessageError> {
    let (generation, attempt) = {
      let mut state = self.0.registry.state.lock();
      if !self.has_request(url) {
        return Err(MessageError::NoAuthRequest);
      }
      let attempt = self.0.registry.reserve(&mut state, url);
      self.0.registry.emit(&state);
      (state.generation.clone(), attempt)
    };
    let result = tokio::select! {
      biased;
      _ = generation.cancelled() => return Err(MessageError::Cancelled),
      result = self.execute(url.into(), attempt) => result,
    };
    match result.status {
      MessageAuthenticationStatus::Authenticated => Ok(()),
      MessageAuthenticationStatus::Skipped => Err(MessageError::NoAuthRequest),
      MessageAuthenticationStatus::Failed(error) => Err(error),
    }
  }

  pub async fn authenticate_all(&self) -> Result<Vec<MessageAuthenticationResult>, MessageError> {
    let (generation, attempts) = {
      let mut state = self.0.registry.state.lock();
      let attempts = self
        .current_requests()
        .into_iter()
        .map(|req| {
          let attempt = self.0.registry.reserve(&mut state, &req.url);
          self.execute(req.url, attempt)
        })
        .collect::<Vec<_>>();
      self.0.registry.emit(&state);
      (state.generation.clone(), attempts)
    };
    tokio::select! {
      biased;
      _ = generation.cancelled() => Err(MessageError::Cancelled),
      results = join_all(attempts) => Ok(results),
    }
  }

  pub fn clear(&self) {
    let mut state = self.0.registry.state.lock();
    state.generation.cancel();
    state.generation = CancellationToken::new();
    state.attempts.clear();
    state.failures.clear();
    for (_, entry) in state.pending.drain(..) {
      entry.settled.cancel();
    }
    self.0.registry.emit(&state);
  }
}

// The relay may time out while an extension's signing prompt remains open.
// Keep the serialization permit until that prompt actually settles.
struct GuardedSigner {
  signer: Arc<dyn Signer>,
  queue: Option<Arc<Queue<()>>>,
  signal: CancellationToken,
}

#[async_trait]
impl Signer for GuardedSigner {
  async fn get_public_key(&self) -> Result<String, SignerError> {
    self.signer.get_public_key().await
  }
  async fn sign_event(&self, template: EventTemplate) -> Result<Event, SignerError> {
    let guard = match &self.queue {
      Some(queue) => Some(queue.clone().lock_owned().await),
      None => None,
    };
    if self.signal.is_cancelled() {
      return Err(SignerError::Aborted);
    }
    let signer = self.signer.clone();
    tokio::spawn(async move {
      let _permit = guard;
      signer.sign_event(template).await
    })
    .await
    .unwrap_or(Err(SignerError::Unavailable))
  }
}

#[cfg(test)]
mod tests;
