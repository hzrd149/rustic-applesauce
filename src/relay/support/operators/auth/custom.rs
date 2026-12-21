use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use futures_util::FutureExt;
use rx_rust::operators::error_handling::retry::RetryAction;
use tokio_util::sync::CancellationToken;

use super::{AuthRetryConfig, AuthRetryError, PhasePlan, retry_with};
use crate::relay::{AuthRequirement, RelayAuthContext, RelayAuthOptions};
use crate::rx::{self, ObservableExt, Rx};
use crate::streams::OperationSpec;

pub type AuthLogger = Arc<dyn Fn(&str) + Send + Sync>;
pub type ProgressPredicate<T> = Arc<dyn Fn(&T) -> bool + Send + Sync>;
pub type AuthRequiredClassifier<E> = Arc<dyn Fn(&E) -> Option<String> + Send + Sync>;

pub struct AuthRetryErrors<E> {
  pub exhausted: Arc<dyn Fn(String) -> E + Send + Sync>,
  pub timeout: Arc<dyn Fn(String) -> E + Send + Sync>,
  pub handler: Arc<dyn Fn(String, String) -> E + Send + Sync>,
}

pub struct AuthRetryHooks<E> {
  pub build_context: Arc<dyn Fn(String, CancellationToken) -> RelayAuthContext + Send + Sync>,
  pub auth_satisfied: Arc<dyn Fn(AuthRequirement) -> Rx<bool, E> + Send + Sync>,
  pub satisfied_pubkeys: Arc<dyn Fn() -> Vec<String> + Send + Sync>,
  pub errors: AuthRetryErrors<E>,
  pub log: Option<AuthLogger>,
}

pub struct ObservableAuthRetryConfig<T, E> {
  pub retry: AuthRetryConfig<E>,
  pub hooks: AuthRetryHooks<E>,
  pub is_progress: ProgressPredicate<T>,
  pub auth_required_reason: AuthRequiredClassifier<E>,
}

pub fn auth_retry_observable<T, E>(
  source: Rx<T, E>,
  config: ObservableAuthRetryConfig<T, E>,
) -> Rx<T, AuthRetryError<E>>
where
  T: Send + 'static,
  E: Clone + Send + 'static,
{
  let hooks = Arc::new(config.hooks);
  rx::defer(move || {
    let attempt = Arc::new(config.retry.attempt());
    let epoch = Arc::new(AtomicU64::new(0));
    let attempts = {
      let counter = attempt.counter.clone();
      let phases = attempt.phases.clone();
      let epoch = epoch.clone();
      let progress = config.is_progress.clone();
      let source = source.clone();
      rx::defer(move || {
        epoch.store(phases.epoch(), Ordering::Release);
        let progress = progress.clone();
        let counter = counter.clone();
        source
          .clone()
          .do_before_next(move |value| {
            if progress(value) {
              counter.store(0, Ordering::Release);
            }
          })
          .map_err(AuthRetryError::Source)
          .into_cloneable_boxed()
      })
    };
    let hooks = hooks.clone();
    let classify = config.auth_required_reason.clone();
    // Keep synchronous Rx notifications on the caller's stack. Only
    // the authorization phase needs the Tokio scheduler.
    attempts
      .clone()
      .retry(move |error| {
        let AuthRetryError::Source(ref cause) = error else {
          return RetryAction::Stop(error);
        };
        let Some(reason) = classify(cause) else {
          return RetryAction::Stop(error);
        };
        let epoch = epoch.load(Ordering::Acquire);
        let hooks = hooks.clone();
        let attempt = attempt.clone();
        let wait = rx::try_cold(move || {
          let attempt = attempt.clone();
          let plan = hooks.plan(reason.clone(), attempt.options.clone());
          futures_util::stream::once(async move {
            attempt
              .refused(epoch, plan)
              .await
              .map_err(AuthRetryError::Terminal)
          })
        });
        RetryAction::Retry(
          wait
            .filter_map(|()| None::<T>)
            .concat(attempts.clone())
            .into_cloneable_boxed(),
        )
      })
      .into_cloneable_boxed()
  })
}

pub fn auth_retry_with<T, E>(
  source: OperationSpec<T, E, ()>,
  config: AuthRetryConfig<E>,
  hooks: AuthRetryHooks<E>,
  is_progress: impl Fn(&T) -> bool + Send + Sync + 'static,
  auth_required_reason: impl Fn(&E) -> Option<String> + Send + Sync + 'static,
) -> OperationSpec<T, AuthRetryError<E>, ()>
where
  T: Send + 'static,
  E: Clone + Send + 'static,
{
  let options = config.auth.clone();
  let hooks = Arc::new(hooks);
  retry_with(
    source,
    config,
    is_progress,
    auth_required_reason,
    move |reason| hooks.plan(reason, options.clone()),
  )
}

impl<E: Clone + Send + 'static> AuthRetryHooks<E> {
  fn plan(self: &Arc<Self>, reason: String, options: RelayAuthOptions) -> PhasePlan<E> {
    let hooks = self.clone();
    let signal = CancellationToken::new();
    let context = (hooks.build_context)(reason.clone(), signal.clone());
    let log = hooks.log.clone().map(|logger| {
      let label = super::describe_wire_request(&context.request);
      Arc::new(move |line: &str| logger(&format!("{label} — {line}"))) as AuthLogger
    });
    let exhausted = hooks.errors.exhausted.clone();
    PhasePlan {
      log: log.clone(),
      exhausted: Box::new(move || exhausted(reason)),
      start: Box::new(move |count| {
        Box::pin(async move {
          let _cancel = signal.drop_guard();
          let _guard = options.gate.as_ref().map(|gate| gate.enter());
          hooks.run(context, options, log, count + 1).await
        })
      }),
    }
  }
}

fn panic_text(payload: Box<dyn std::any::Any + Send>) -> String {
  if let Some(text) = payload.downcast_ref::<String>() {
    return text.clone();
  }
  payload
    .downcast_ref::<&str>()
    .copied()
    .unwrap_or("handler panic")
    .to_owned()
}

impl<E: Clone + Send + 'static> AuthRetryHooks<E> {
  async fn run(
    &self,
    context: RelayAuthContext,
    options: RelayAuthOptions,
    log: Option<AuthLogger>,
    count: usize,
  ) -> Result<(), E> {
    let phase = format!("phase {count}/{}", options.auth_retries);
    let line = |text: &str| {
      if let Some(log) = &log {
        log(text)
      }
    };
    let reason = context.reason.clone();
    let work = async {
      line(&format!("entering {phase}"));
      if let Some(handler) = options.on_auth_required {
        line(&format!(
          "invoking the configured onAuthRequired handler ({phase})"
        ));
        let task = catch_unwind(AssertUnwindSafe(|| handler(context))).map_err(|panic| {
          let cause = panic_text(panic);
          line(&format!(
            "onAuthRequired threw synchronously ({phase}): {}",
            super::truncate_for_log(&cause, 256)
          ));
          (self.errors.handler)(reason.clone(), cause)
        })?;
        let reply = AssertUnwindSafe(task)
          .catch_unwind()
          .await
          .unwrap_or_else(|panic| Err(panic_text(panic)));
        if let Err(cause) = reply {
          line(&format!(
            "onAuthRequired's returned promise rejected ({phase}): {}",
            super::truncate_for_log(&cause, 256)
          ));
          return Err((self.errors.handler)(reason.clone(), cause));
        }
      } else {
        line(&format!(
          "no onAuthRequired handler is configured — waiting on external auth state ({phase})"
        ));
      }
      let requirement = options.wait_for_auth;
      let who = super::describe_auth_requirement(&requirement);
      line(&format!(
        "handler completed ({phase}) — now waiting for {who}"
      ));
      let ready = (self.auth_satisfied)(requirement)
        .filter(|v| *v)
        .into_cloneable_boxed();
      match rx::first_value_from(ready).await {
        Ok(_) => {
          let keys = (self.satisfied_pubkeys)();
          if keys.is_empty() {
            line(&format!("wait satisfied ({phase}) — no pubkeys reported"));
          } else {
            line(&format!(
              "wait satisfied ({phase}) — satisfied by {}",
              keys.join(",")
            ));
          }
          Ok(())
        }
        Err(rx::ValueError::Empty) => Ok(()),
        Err(rx::ValueError::Source(error)) => Err(error),
      }
    };
    if let Some(timeout) = options.auth_timeout {
      tokio::time::timeout(timeout, work)
        .await
        .unwrap_or_else(|_| {
          line(&format!(
            "{phase} timed out after {}ms covering the handler and the wait",
            timeout.as_millis()
          ));
          Err((self.errors.timeout)(reason.clone()))
        })
    } else {
      work.await
    }
  }
}
