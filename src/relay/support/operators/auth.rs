mod custom;
mod log;
pub use custom::*;
pub use log::*;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_stream::stream;
use futures_util::{
  FutureExt, StreamExt,
  future::{BoxFuture, WeakShared},
};
use parking_lot::Mutex;
use rx_rust::operators::creating::defer::Defer;
use thiserror::Error;
use tokio_util::sync::CancellationToken;

use crate::relay::{
  AuthPhaseGate, AuthRequirement, ClientMessage, Relay, RelayAuthOptions, RelayClientError,
  TypedRelaySocket,
};
use crate::rx::{self, ObservableExt, Rx, TimeoutError};
use crate::streams::OperationSpec;

type Phase<P> = BoxFuture<'static, Result<(), Arc<Mutex<P>>>>;

struct Phases<P> {
  epoch: u64,
  current: Option<WeakShared<Phase<P>>>,
}

#[derive(Clone)]
pub struct SharedAuthPhases<P>(Arc<Mutex<Phases<P>>>);

impl<P> Default for SharedAuthPhases<P> {
  fn default() -> Self {
    Self(Arc::new(Mutex::new(Phases {
      epoch: 0,
      current: None,
    })))
  }
}

impl<P> SharedAuthPhases<P> {
  pub fn epoch(&self) -> u64 {
    self.0.lock().epoch
  }
  pub fn active(&self) -> bool {
    self
      .0
      .lock()
      .current
      .as_ref()
      .and_then(WeakShared::upgrade)
      .is_some()
  }
}

pub struct AuthRetryConfig<P> {
  pub auth: RelayAuthOptions,
  pub counter: Option<Arc<AtomicUsize>>,
  pub phases: Option<SharedAuthPhases<P>>,
}

impl<P> Default for AuthRetryConfig<P> {
  fn default() -> Self {
    Self {
      auth: RelayAuthOptions::default(),
      counter: None,
      phases: None,
    }
  }
}

#[derive(Clone, Debug, Error)]
pub enum AuthRetryError<E> {
  #[error(transparent)]
  Source(E),
  #[error(transparent)]
  Terminal(E),
}

impl<E> AuthRetryError<E> {
  pub fn into_error(self) -> E {
    match self {
      Self::Source(e) | Self::Terminal(e) => e,
    }
  }
}

pub trait AuthRequiredReason {
  fn auth_required_reason(&self) -> Option<&str>;
}

impl<P> AuthRequiredReason for RelayClientError<P> {
  fn auth_required_reason(&self) -> Option<&str> {
    if let Self::AuthRequired(reason) = self {
      Some(reason)
    } else {
      None
    }
  }
}

impl<E: AuthRequiredReason> AuthRequiredReason for AuthRetryError<E> {
  fn auth_required_reason(&self) -> Option<&str> {
    match self {
      Self::Source(e) => e.auth_required_reason(),
      Self::Terminal(_) => None,
    }
  }
}

impl<P, E: From<RelayClientError<P>>> From<RelayClientError<P>> for AuthRetryError<E> {
  fn from(error: RelayClientError<P>) -> Self {
    Self::Terminal(error.into())
  }
}

type StartPhase<E> = Box<dyn FnOnce(usize) -> BoxFuture<'static, Result<(), E>> + Send>;

struct PhasePlan<E> {
  start: StartPhase<E>,
  exhausted: Box<dyn FnOnce() -> E + Send>,
  log: Option<AuthLogger>,
}

struct Attempt<E> {
  options: RelayAuthOptions,
  phases: SharedAuthPhases<E>,
  counter: Arc<AtomicUsize>,
}

impl<E: Clone> AuthRetryConfig<E> {
  fn attempt(&self) -> Attempt<E> {
    Attempt {
      options: self.auth.clone(),
      phases: self.phases.clone().unwrap_or_default(),
      counter: self.counter.clone().unwrap_or_default(),
    }
  }
}

impl<E: Clone + Send + 'static> Attempt<E> {
  async fn refused(&self, epoch: u64, plan: PhasePlan<E>) -> Result<(), E> {
    let PhasePlan {
      start,
      exhausted,
      log,
    } = plan;
    if self.options.wait_for_auth == AuthRequirement::Disabled {
      if let Some(log) = log {
        log(
          "relay requires auth for this request but the operation opted out of waiting — no handler is invoked and the request fails",
        );
      }
      return Err(exhausted());
    }
    let phase = {
      let mut state = self.phases.0.lock();
      if let Some(active) = state.current.as_ref().and_then(WeakShared::upgrade) {
        drop(state);
        if let Some(log) = log {
          log("joining an auth phase already running for a concurrent operation");
        }
        active
      } else if epoch != state.epoch {
        drop(state);
        if let Some(log) = log {
          log(
            "refusal predates the latest auth phase — resending without spending the retry budget",
          );
        }
        return Ok(());
      } else {
        let retries = self.options.auth_retries;
        let Ok(count) = self
          .counter
          .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
            (n < retries).then(|| n + 1)
          })
        else {
          drop(state);
          if let Some(log) = log {
            log(&format!(
              "auth retry budget of {retries} phase(s) is exhausted — giving up"
            ));
          }
          return Err(exhausted());
        };
        let phases = self.phases.clone();
        let phase = async move {
          let result = start(count).await;
          let mut state = phases.0.lock();
          state.current = None;
          if result.is_ok() {
            state.epoch += 1;
          }
          result.map_err(|error| Arc::new(Mutex::new(error)))
        }
        .boxed()
        .shared();
        // Keep only a weak reference. Cancelling the last waiter must also
        // abort its handler and release the clock guard.
        state.current = phase.downgrade();
        phase
      }
    };
    phase.await.map_err(|error| error.lock().clone())
  }
}

pub fn auth_retry<T, E, S>(
  source: OperationSpec<T, E, ()>,
  relay: &Relay<S>,
  request: ClientMessage,
  config: AuthRetryConfig<RelayClientError<S::ParentEvent>>,
  is_progress: impl Fn(&T) -> bool + Send + Sync + 'static,
) -> OperationSpec<T, AuthRetryError<E>, ()>
where
  S: TypedRelaySocket,
  T: Send + 'static,
  E: AuthRequiredReason + From<RelayClientError<S::ParentEvent>> + Send + 'static,
{
  let relay = relay.clone();
  let options = config.auth.clone();
  retry_with(
    source,
    config,
    is_progress,
    |e| e.auth_required_reason().map(str::to_owned),
    move |reason| {
      let relay = relay.clone();
      let options = options.clone();
      let request = request.clone();
      let refusal = reason.clone();
      PhasePlan {
        log: None,
        exhausted: Box::new(move || RelayClientError::AuthRequired(refusal)),
        start: Box::new(move |mut count| {
          Box::pin(async move {
            relay
              .run_auth_phase(&options, request, reason, &mut count)
              .await
          })
        }),
      }
    },
  )
}

fn retry_with<T, E, F>(
  source: OperationSpec<T, E, ()>,
  config: AuthRetryConfig<F>,
  is_progress: impl Fn(&T) -> bool + Send + Sync + 'static,
  classify: impl Fn(&E) -> Option<String> + Send + Sync + 'static,
  build: impl Fn(String) -> PhasePlan<F> + Send + Sync + 'static,
) -> OperationSpec<T, AuthRetryError<E>, ()>
where
  T: Send + 'static,
  E: From<F> + Send + 'static,
  F: Clone + Send + 'static,
{
  let is_progress = Arc::new(is_progress);
  let classify = Arc::new(classify);
  let build = Arc::new(build);
  OperationSpec::new(move || {
    let source = source.clone();
    let is_progress = is_progress.clone();
    let classify = classify.clone();
    let build = build.clone();
    let attempt = config.attempt();
    let values = stream! {
      'retry: loop {
        let epoch = attempt.phases.epoch();
        let mut items = source.activate().boxed();
        while let Some(item) = items.next().await {
          match item {
            Ok(value) => {
              if is_progress(&value) {
                attempt.counter.store(0, Ordering::Release);
              }
              yield Ok(value);
            }
            Err(error) => {
              drop(items);
              let Some(reason) = classify(&error) else {
                yield Err(AuthRetryError::Source(error));
                return;
              };
              if let Err(error) = attempt.refused(epoch, build(reason)).await {
                yield Err(AuthRetryError::Terminal(error.into()));
                return;
              }
              continue 'retry;
            }
          }
        }
        break;
      }
    };
    Ok(((), Box::pin(values)))
  })
}

pub fn suspendable_timeout<T, E>(
  source: Rx<T, E>,
  budget: Duration,
  gate: AuthPhaseGate,
  first_when: impl Fn(&T) -> bool + Send + Sync + 'static,
  fallback: Option<Rx<T, E>>,
) -> Rx<T, TimeoutError<E>>
where
  T: Send + 'static,
  E: Clone + Send + Sync + 'static,
{
  let source = source.map_err(TimeoutError::Source);
  if budget.is_zero() {
    return source.into_cloneable_boxed();
  }
  let first_when = Arc::new(first_when);
  Defer::new(move || {
    let disarmed = CancellationToken::new();
    let token = disarmed.clone();
    let timeout = rx::try_cold(move || {
      let gate = gate.clone();
      let token = token.clone();
      futures_util::stream::once(async move {
        tokio::select! {
          biased;
          _ = token.cancelled() => std::future::pending::<()>().await,
          _ = gate.sleep(budget) => {},
        }
        Err::<(), _>(TimeoutError::Elapsed("Timeout has occurred".to_owned()))
      })
    });
    source
      .do_before_next(move |item| {
        if first_when(item) {
          disarmed.cancel();
        }
      })
      .take_until(timeout)
      .catch(move |error| match (error, fallback) {
        (TimeoutError::Elapsed(_), Some(with)) => {
          with.map_err(TimeoutError::Source).into_cloneable_boxed()
        }
        (error, _) => rx::throw_error(error),
      })
  })
  .into_cloneable_boxed()
}

pub fn auth_suspendable_lifetime<T, E>(
  source: Rx<T, E>,
  budget: Duration,
  gate: AuthPhaseGate,
) -> Rx<T, TimeoutError<E>>
where
  T: Send + 'static,
  E: Clone + Send + Sync + 'static,
{
  suspendable_timeout(source, budget, gate, |_| false, None)
}

#[cfg(test)]
mod tests;
