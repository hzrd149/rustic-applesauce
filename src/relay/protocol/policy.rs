use super::{
  ClientMessage, Event, Filter, Nip01EncodeError, ParentSignal, Relay, RelayCountResponseError,
  SendError, TypedRelaySocket,
};
use futures_util::future::BoxFuture;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RelayReqMessage {
  Open {
    from: String,
    id: String,
    filters: Vec<Filter>,
  },
  Event {
    from: String,
    id: String,
    event: Event,
  },
  Eose {
    from: String,
    id: String,
  },
  Closed {
    from: String,
    id: String,
    reason: String,
  },
}

pub fn is_req_progress(message: &RelayReqMessage) -> bool {
  !matches!(message, RelayReqMessage::Open { .. })
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum RelayClientError<P> {
  #[error("invalid request: {0}")]
  InvalidInput(Nip01EncodeError),
  #[error("relay send failed: {0}")]
  Admission(SendError),
  #[error("relay capability is missing: {0:?}")]
  CapabilityMissing(super::RelayCapability),
  #[error("missed {missed} relay messages")]
  Lagged { missed: u64 },
  #[error("relay transport failed: {0:?}")]
  Transport(P),
  #[error("relay reply stream ended before a response")]
  ReplyViewExhausted,
  #[error("relay closed: {0}")]
  Closed(String),
  #[error("authentication required: {0}")]
  AuthRequired(String),
  #[error("authentication timed out: {0}")]
  AuthTimeout(String),
  #[error("authentication handler failed ({reason}): {cause}")]
  AuthHandler { reason: String, cause: String },
  #[error("challenge changed before AUTH could be sent")]
  AuthChallengeStale,
  #[error("authentication challenge changed too many times")]
  AuthChallengeChanged,
  #[error("authentication timed out after {0:?}")]
  AuthChallengeTimeout(Duration),
  #[error("signer failed: {0}")]
  Signer(String),
  #[error("operation was cancelled")]
  Cancelled,
  #[error("timed out waiting for a response after {0:?}")]
  Timeout(Duration),
  #[error("timed out waiting for COUNT after {0:?}")]
  CountTimeout(Duration),
  #[error("timed out waiting for the first relay response after {0:?}")]
  FirstResponseTimeout(Duration),
  #[error("timed out waiting for OK after {0:?}")]
  EventTimeout(Duration),
  #[error(transparent)]
  CountResponse(#[from] RelayCountResponseError),
}

impl<P> RelayClientError<P> {
  pub fn at(self, url: impl Into<String>) -> RelayClientFailure<P> {
    RelayClientFailure {
      url: url.into(),
      error: self,
    }
  }

  pub fn reason(&self) -> Option<&str> {
    match self {
      Self::AuthRequired(reason)
      | Self::AuthTimeout(reason)
      | Self::AuthHandler { reason, .. }
      | Self::Closed(reason) => Some(reason),
      _ => None,
    }
  }

  pub fn is_terminal_auth(&self) -> bool {
    matches!(
      self,
      Self::AuthRequired(_) | Self::AuthHandler { .. } | Self::AuthTimeout(_)
    )
  }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{url}: {error}")]
pub struct RelayClientFailure<P> {
  pub url: String,
  pub error: RelayClientError<P>,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{reason}")]
pub struct RelayEventVerdictError {
  pub reason: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RelayPublishResponse {
  pub from: String,
  pub ok: bool,
  pub message: String,
  pub error: Option<RelayEventVerdictError>,
}

impl super::PublishAck {
  pub fn from_relay(self, url: impl Into<String>) -> RelayPublishResponse {
    RelayPublishResponse {
      from: url.into(),
      ok: self.accepted,
      error: (!self.accepted).then(|| RelayEventVerdictError {
        reason: self.message.clone(),
      }),
      message: self.message,
    }
  }
}

impl<P: ParentSignal> RelayClientError<P> {
  pub fn is_reconnectable(&self) -> bool {
    match self {
      Self::Transport(parent) => parent.reconnectable(),
      Self::Admission(SendError::NotOpen | SendError::Stale) => true,
      _ => false,
    }
  }

  pub fn is_retryable_publish(&self) -> bool {
    matches!(self, Self::EventTimeout(_)) || self.is_reconnectable()
  }
}

pub fn parse_closed_error<P>(reason: &str) -> Option<RelayClientError<P>> {
  match reason.split(':').next() {
    Some("auth-required") => Some(RelayClientError::AuthRequired(reason.to_owned())),
    Some(
      "unsupported" | "error" | "blocked" | "restricted" | "rate-limited" | "pow" | "invalid"
      | "duplicate" | "mute",
    ) => Some(RelayClientError::Closed(reason.to_owned())),
    _ => None,
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetryPolicy {
  pub retries: usize,
  pub delay: RetryDelay,
  pub reset_on_success: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetryDelay {
  Fixed(Duration),
  Linear(Duration),
}

impl Default for RetryPolicy {
  fn default() -> Self {
    Self {
      retries: 3,
      delay: RetryDelay::Linear(Duration::from_secs(1)),
      reset_on_success: true,
    }
  }
}

impl RetryPolicy {
  pub fn never() -> Self {
    Self::immediate(0)
  }

  pub fn immediate(retries: usize) -> Self {
    Self::fixed(retries, Duration::ZERO)
  }

  pub fn fixed(retries: usize, delay: Duration) -> Self {
    Self {
      retries,
      delay: RetryDelay::Fixed(delay),
      reset_on_success: true,
    }
  }

  pub async fn wait(&self, attempt: usize) {
    let delay = match self.delay {
      RetryDelay::Fixed(delay) => delay,
      RetryDelay::Linear(delay) => delay.saturating_mul(attempt.min(u32::MAX as usize) as u32),
    };
    if !delay.is_zero() {
      tokio::time::sleep(delay).await;
    }
  }
}

// RxJS repeat counts the initial subscription. Retry counts only additional
// attempts, so sharing a single numeric field would make zero ambiguous.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RelayRepeat {
  pub count: Option<usize>,
  pub delay: Duration,
}

impl Default for RelayRepeat {
  fn default() -> Self {
    false.into()
  }
}

impl From<bool> for RelayRepeat {
  fn from(repeat: bool) -> Self {
    Self {
      count: (!repeat).then_some(1),
      delay: Duration::ZERO,
    }
  }
}

impl From<usize> for RelayRepeat {
  fn from(count: usize) -> Self {
    Self {
      count: Some(count),
      delay: Duration::ZERO,
    }
  }
}

#[derive(Default, Debug, Clone, Copy)]
struct PhaseClock {
  active: usize,
  started: Option<Instant>,
  paused: Duration,
}

impl PhaseClock {
  fn paused_at(self, now: Instant) -> Duration {
    self.paused
      + self
        .started
        .map_or(Duration::ZERO, |start| now.saturating_duration_since(start))
  }
}

#[derive(Clone, Debug)]
pub struct AuthPhaseGate(watch::Sender<PhaseClock>);

impl Default for AuthPhaseGate {
  fn default() -> Self {
    Self::new()
  }
}

#[must_use]
pub struct AuthPhaseGuard(AuthPhaseGate);

impl Drop for AuthPhaseGuard {
  fn drop(&mut self) {
    self.0.end();
  }
}

impl AuthPhaseGate {
  pub fn new() -> Self {
    Self(watch::channel(PhaseClock::default()).0)
  }

  pub fn active(&self) -> bool {
    self.0.borrow().active != 0
  }

  pub fn now(&self) -> Instant {
    let now = Instant::now();
    now - self.0.borrow().paused_at(now)
  }

  pub fn active_observable(&self) -> crate::rx::Rx<bool> {
    let changes = self.0.subscribe();
    crate::rx::cold(move || {
      let mut changes = changes.clone();
      async_stream::stream! {
        let mut last = None;
        loop {
          let active = changes.borrow_and_update().active > 0;
          if last != Some(active) {
            last = Some(active);
            yield active;
          }
          if changes.changed().await.is_err() {
            break;
          }
        }
      }
    })
  }

  pub fn begin(&self) {
    self.0.send_modify(|clock| {
      if clock.active == 0 {
        clock.started = Some(Instant::now());
      }
      clock.active += 1;
    });
  }

  pub fn end(&self) {
    self.0.send_modify(|clock| {
      clock.active = clock.active.saturating_sub(1);
      if clock.active == 0 {
        clock.paused = clock.paused_at(Instant::now());
        clock.started = None;
      }
    });
  }

  pub fn enter(&self) -> AuthPhaseGuard {
    self.begin();
    AuthPhaseGuard(self.clone())
  }

  /// Tracks elapsed work across overlapping auth windows. Cumulative paused
  /// time survives a begin/end pair between polls of the waiting future.
  pub fn sleep(&self, duration: Duration) -> impl Future<Output = ()> + Send + 'static {
    let gate = self.clone();
    let mut changes = gate.0.subscribe();
    let start = Instant::now();
    let baseline = changes.borrow_and_update().paused_at(start);
    async move {
      let _keep_clock_alive = gate;
      loop {
        let clock = *changes.borrow_and_update();
        let now = Instant::now();
        let paused = clock.paused_at(now).saturating_sub(baseline);
        let elapsed = now.duration_since(start).saturating_sub(paused);
        if elapsed >= duration {
          return;
        }
        tokio::select! {
          _ = changes.changed() => {},
          _ = tokio::time::sleep(duration - elapsed), if clock.active == 0 => {},
        }
      }
    }
  }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum AuthRequirement {
  Disabled,
  #[default]
  Any,
  Pubkeys(Vec<String>),
}

#[derive(Clone, Debug)]
pub struct RelayAuthHandle(Arc<dyn std::any::Any + Send + Sync>);

impl RelayAuthHandle {
  pub fn new<S: super::TypedRelaySocket>(relay: super::Relay<S>) -> Self {
    Self(Arc::new(relay))
  }

  pub fn get<S: super::TypedRelaySocket>(&self) -> Option<&super::Relay<S>> {
    self.0.downcast_ref()
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RelayAuthWireVerb {
  Req,
  Count,
  Event,
  NegOpen,
}

impl RelayAuthContext {
  pub fn verb(&self) -> Option<RelayAuthWireVerb> {
    match self.request {
      ClientMessage::Req { .. } => Some(RelayAuthWireVerb::Req),
      ClientMessage::Count { .. } => Some(RelayAuthWireVerb::Count),
      ClientMessage::Event(_) => Some(RelayAuthWireVerb::Event),
      ClientMessage::NegOpen { .. } => Some(RelayAuthWireVerb::NegOpen),
      _ => None,
    }
  }
}

#[derive(Clone, Debug)]
pub struct RelayAuthContext {
  pub relay: Option<RelayAuthHandle>,
  pub url: String,
  pub challenge: Option<String>,
  pub request: ClientMessage,
  pub requirement: AuthRequirement,
  pub missing_pubkeys: Option<Vec<String>>,
  pub reason: String,
  pub signal: CancellationToken,
}

pub type RelayAuthHandler =
  Arc<dyn Fn(RelayAuthContext) -> BoxFuture<'static, Result<(), String>> + Send + Sync>;

#[derive(Clone)]
pub struct RelayAuthOptions {
  pub wait_for_auth: AuthRequirement,
  pub on_auth_required: Option<RelayAuthHandler>,
  pub auth_timeout: Option<Duration>,
  pub auth_retries: usize,
  pub gate: Option<AuthPhaseGate>,
}

impl Default for RelayAuthOptions {
  fn default() -> Self {
    Self {
      wait_for_auth: AuthRequirement::Any,
      on_auth_required: None,
      auth_timeout: Some(Duration::from_secs(30)),
      auth_retries: 1,
      gate: None,
    }
  }
}

#[derive(Clone, Debug)]
pub struct RelayAuthenticateOptions {
  pub timeout: Option<Duration>,
  pub challenge_retries: usize,
  pub signal: CancellationToken,
}

impl Default for RelayAuthenticateOptions {
  fn default() -> Self {
    Self {
      timeout: Some(Duration::from_secs(30)),
      challenge_retries: 1,
      signal: CancellationToken::new(),
    }
  }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum RelayOptionError {
  #[error("noticeLimit must be a finite non-negative integer")]
  NoticeLimit,
  #[error("challengeRetries must be a finite non-negative integer")]
  ChallengeRetries,
  #[error("timeout must be false or a finite non-negative duration")]
  Timeout,
}

fn policy_count(value: f64) -> Option<usize> {
  let exclusive_end = usize::MAX as f64 + 1.0;
  (value >= 0.0 && value < exclusive_end && value.fract() == 0.0).then_some(value as usize)
}

impl super::RelayOptions {
  pub fn try_with_notice_limit(mut self, count: f64) -> Result<Self, RelayOptionError> {
    self.notice_limit = policy_count(count).ok_or(RelayOptionError::NoticeLimit)?;
    Ok(self)
  }
}

impl RelayAuthenticateOptions {
  pub fn try_with_challenge_retries(mut self, count: f64) -> Result<Self, RelayOptionError> {
    self.challenge_retries = policy_count(count).ok_or(RelayOptionError::ChallengeRetries)?;
    Ok(self)
  }

  pub fn try_with_timeout_ms(mut self, timeout: Option<f64>) -> Result<Self, RelayOptionError> {
    self.timeout = match timeout {
      None => None,
      Some(ms) if ms < 0.0 => return Err(RelayOptionError::Timeout),
      Some(ms) => {
        Some(Duration::try_from_secs_f64(ms / 1000.0).map_err(|_| RelayOptionError::Timeout)?)
      }
    };
    Ok(self)
  }
}

pub type RelayRequestCondition = Arc<dyn Fn(&RelayReqMessage) -> bool + Send + Sync>;
pub type RelayEventVerifier = Arc<dyn Fn(&Event) -> bool + Send + Sync>;

#[derive(Default, Clone)]
pub struct RelayReqOptions {
  pub id: Option<String>,
  pub verify_event: Option<RelayEventVerifier>,
}

impl From<Option<String>> for RelayReqOptions {
  fn from(id: Option<String>) -> Self {
    Self {
      id,
      ..Default::default()
    }
  }
}

#[derive(Default, Clone)]
pub struct RelaySubscriptionOptions {
  pub id: Option<String>,
  pub auth: RelayAuthOptions,
  pub reconnect: RetryPolicy,
  pub resubscribe: RelayRepeat,
  pub verify_event: Option<RelayEventVerifier>,
}

#[derive(Default, Clone)]
pub struct RelayRequestOptions {
  pub id: Option<String>,
  pub auth: RelayAuthOptions,
  pub reconnect: RetryPolicy,
  pub resubscribe: RelayRepeat,
  pub timeout: Option<Duration>,
  pub first_response_timeout: Option<Duration>,
  pub complete: Option<RelayRequestCondition>,
  pub completion: Option<super::RelayCompletion>,
  pub verify_event: Option<RelayEventVerifier>,
}

impl From<RelaySubscriptionOptions> for RelayRequestOptions {
  fn from(options: RelaySubscriptionOptions) -> Self {
    Self {
      id: options.id,
      auth: options.auth,
      reconnect: options.reconnect,
      resubscribe: options.resubscribe,
      verify_event: options.verify_event,
      ..Default::default()
    }
  }
}

impl RelayRequestOptions {
  pub fn with_verification(mut self) -> Self {
    self.verify_event = Some(Arc::new(crate::signers::verify_event));
    self
  }
}

impl RelaySubscriptionOptions {
  pub fn with_verification(mut self) -> Self {
    self.verify_event = Some(Arc::new(crate::signers::verify_event));
    self
  }
}

impl RelayReqOptions {
  pub fn with_verification(mut self) -> Self {
    self.verify_event = Some(Arc::new(crate::signers::verify_event));
    self
  }
}

#[derive(Clone)]
pub struct RelayPublishOptions {
  pub auth: RelayAuthOptions,
  pub retries: RetryPolicy,
  pub timeout: Option<Duration>,
  pub event_timeout: Duration,
}

impl Default for RelayPublishOptions {
  fn default() -> Self {
    Self {
      auth: RelayAuthOptions::default(),
      retries: RetryPolicy::default(),
      timeout: Some(Duration::from_secs(30)),
      event_timeout: Duration::from_secs(10),
    }
  }
}

#[derive(Clone)]
pub struct RelayCountOptions {
  pub id: Option<String>,
  pub auth: RelayAuthOptions,
  pub retries: RetryPolicy,
  pub timeout: Option<Duration>,
  pub on_sent: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl Default for RelayCountOptions {
  fn default() -> Self {
    Self {
      id: None,
      auth: RelayAuthOptions::default(),
      retries: RetryPolicy::default(),
      timeout: Some(Duration::from_secs(10)),
      on_sent: None,
    }
  }
}

// Use these as the base for struct updates. A complete options value is
// explicit, even when a caller chooses the library default over a relay policy.
impl<S: TypedRelaySocket> Relay<S> {
  pub fn request_options(&self) -> RelayRequestOptions {
    RelayRequestOptions {
      reconnect: self.options().request_reconnect,
      timeout: Some(self.config.request_timeout),
      ..Default::default()
    }
  }

  pub fn subscription_options(&self) -> RelaySubscriptionOptions {
    RelaySubscriptionOptions {
      reconnect: self.options().subscription_reconnect,
      ..Default::default()
    }
  }

  pub fn count_options(&self) -> RelayCountOptions {
    RelayCountOptions {
      retries: self.options().publish_retry,
      timeout: Some(self.options().count_timeout),
      ..Default::default()
    }
  }

  pub fn publish_options(&self) -> RelayPublishOptions {
    RelayPublishOptions {
      retries: self.options().publish_retry,
      timeout: Some(self.options().publish_timeout),
      event_timeout: self.options().event_timeout,
      ..Default::default()
    }
  }

  pub fn authenticate_options(&self) -> RelayAuthenticateOptions {
    RelayAuthenticateOptions {
      timeout: Some(self.options().publish_timeout),
      ..Default::default()
    }
  }
}
