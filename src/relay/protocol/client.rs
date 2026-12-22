use super::{
  AuthPhaseGate, AuthRequirement, BoxStream, ClientMessage, Event, Filter, OperationSpec,
  ParentSignal, PublishAck, Relay, RelayAuthContext, RelayAuthOptions, RelayClientError,
  RelayCountOptions, RelayCountResponse, RelayCountResponseError, RelayEvent, RelayMessage,
  RelayPublishOptions, SendError, StreamError, TypedRelaySocket, build_wire_filter,
  next_subscription_id, parse_closed_error, parse_relay_count_response, validate_id,
};
use crate::helpers::{FilterSet, is_never_matching_filter};
use crate::relay::support::{AUTH_LOG_TEXT_LIMIT, describe_auth_requirement, truncate_for_log};
use async_stream::stream;
use futures_util::future::BoxFuture;
use futures_util::{FutureExt, StreamExt};
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

pub type RelayOperation<T, P> = OperationSpec<T, RelayClientError<P>, ()>;

pub(super) fn single<T, P, F, Fut>(make: F) -> RelayOperation<T, P>
where
  T: Send + 'static,
  P: Send + 'static,
  F: Fn() -> Fut + Send + Sync + 'static,
  Fut: Future<Output = Result<T, RelayClientError<P>>> + Send + 'static,
{
  OperationSpec::new(move || Ok(((), Box::pin(futures_util::stream::once(make())))))
}

pub(super) async fn bounded<T, P>(
  work: impl Future<Output = Result<T, RelayClientError<P>>>,
  gate: &AuthPhaseGate,
  timeout: Option<Duration>,
  error: impl FnOnce(Duration) -> RelayClientError<P>,
) -> Result<T, RelayClientError<P>> {
  if let Some(duration) = timeout.filter(|duration| !duration.is_zero()) {
    tokio::select! {
      biased;
      _ = gate.sleep(duration) => Err(error(duration)),
      result = work => result,
    }
  } else {
    work.await
  }
}

pub(super) async fn next_message<P: ParentSignal>(
  input: &mut BoxStream<RelayEvent<P>>,
  id: &str,
) -> Result<RelayMessage, RelayClientError<P>> {
  while let Some(incoming) = input.next().await {
    match incoming {
      RelayEvent::Message(message) => return Ok(message),
      RelayEvent::Parent(parent) => {
        if let Some(StreamError::Lagged { missed }) = parent.stream_error() {
          return Err(RelayClientError::Lagged { missed });
        }
        if parent.terminal() || parent.operation_finished(id) {
          return Err(RelayClientError::Transport(parent));
        }
      }
      RelayEvent::DecodeError(_) => {}
    }
  }
  Err(RelayClientError::ReplyViewExhausted)
}

struct CloseOnDrop<S: TypedRelaySocket> {
  socket: S,
  close: Option<ClientMessage>,
}

impl<S: TypedRelaySocket> Drop for CloseOnDrop<S> {
  fn drop(&mut self) {
    if let Some(close) = self.close.take() {
      let _ = self.socket.try_send_message(close);
    }
  }
}

impl<S: TypedRelaySocket> Relay<S> {
  pub(super) fn clean_completion(&self, error: &RelayClientError<S::ParentEvent>) -> bool {
    match error {
      // The native socket completes its active streams on clean peer close.
      // Other socket implementations can deliver a final parent value.
      RelayClientError::ReplyViewExhausted => self.runtime.current(|s| s.clean_disconnect),
      RelayClientError::Transport(parent) => parent.disconnected() && !parent.reconnectable(),
      _ => false,
    }
  }

  pub fn send(&self, message: ClientMessage) -> BoxFuture<'static, Result<(), SendError>> {
    self.socket.send_message(message)
  }

  pub fn multiplex(
    &self,
    open: ClientMessage,
    close: Option<ClientMessage>,
    predicate: impl Fn(&RelayMessage) -> bool + Send + Sync + 'static,
  ) -> RelayOperation<RelayMessage, S::ParentEvent> {
    self.multiplex_with_route(open, close, None, predicate)
  }

  pub(in crate::relay) fn multiplex_with_route(
    &self,
    open: ClientMessage,
    close: Option<ClientMessage>,
    route: Option<String>,
    predicate: impl Fn(&RelayMessage) -> bool + Send + Sync + 'static,
  ) -> RelayOperation<RelayMessage, S::ParentEvent> {
    let relay = self.clone();
    let predicate = Arc::new(predicate);
    OperationSpec::new(move || {
      let relay = relay.clone();
      let open = open.clone();
      let close = close.clone();
      let route = route.clone();
      let predicate = predicate.clone();
      let values = stream! {
        relay.wait_ready().await?;
        let mut events = match route {
          Some(id) => relay.request_events(&[id], super::ReqMode::Request),
          None => relay.observed_events(),
        };
        relay.send(open).await.map_err(RelayClientError::Admission)?;
        let mut cleanup = CloseOnDrop { socket: relay.socket.clone(), close };
        loop {
          match next_message(&mut events, "").await {
            Ok(message) if predicate(&message) => yield Ok(message),
            Ok(_) => {}
            Err(error) => {
              if matches!(&error, RelayClientError::Transport(_)) {
                cleanup.close = None;
              }
              drop(cleanup);
              yield Err(error);
              return;
            }
          }
        }
      };
      Ok(((), Box::pin(values)))
    })
  }

  /// A refusal starts a bounded phase for just this operation. Dropping the
  /// caller cancels both the handler and any authentication it delegated.
  pub async fn run_auth_phase(
    &self,
    options: &RelayAuthOptions,
    request: ClientMessage,
    reason: String,
    consecutive: &mut usize,
  ) -> Result<(), RelayClientError<S::ParentEvent>> {
    let log = &self.runtime.log;
    let label = log.refused(&request, &reason);
    if options.wait_for_auth == AuthRequirement::Disabled {
      return Err(RelayClientError::AuthRequired(reason));
    }
    let retries = options.auth_retries;
    if *consecutive >= retries {
      if let Some(label) = label {
        log.auth_step(&format!(
          "{label} — auth retry budget of {retries} phase(s) is exhausted"
        ));
      }
      return Err(RelayClientError::AuthRequired(reason));
    }
    *consecutive += 1;
    let step = *consecutive;
    if let Some(label) = &label {
      let action = if options.on_auth_required.is_some() {
        "invoking the configured onAuthRequired handler"
      } else {
        "waiting on external auth state"
      };
      log.auth_step(&format!(
        "{label} — entering phase {step}/{retries}, {action}"
      ));
    }
    let _phase = options.gate.as_ref().map(AuthPhaseGate::enter);
    let signal = CancellationToken::new();
    let _cancel = signal.clone().drop_guard();
    let phase = async {
      let requirement = options.wait_for_auth.clone();
      if let Some(handler) = &options.on_auth_required {
        let context = RelayAuthContext {
          relay: Some(super::RelayAuthHandle::new(self.clone())),
          url: self.url().to_owned(),
          challenge: self.challenge(),
          request,
          requirement: requirement.clone(),
          missing_pubkeys: self.runtime.current(|s| s.missing(&requirement)),
          reason: reason.clone(),
          signal,
        };
        std::panic::AssertUnwindSafe(async { handler(context).await })
          .catch_unwind()
          .await
          .unwrap_or_else(|cause| {
            let detail = cause
              .downcast_ref::<String>()
              .map(String::as_str)
              .or_else(|| cause.downcast_ref::<&str>().copied())
              .unwrap_or("authentication handler panicked");
            Err(detail.to_owned())
          })
          .map_err(|cause| {
            if let Some(label) = &label {
              let detail = truncate_for_log(&cause, AUTH_LOG_TEXT_LIMIT);
              log.auth_step(&format!(
                "{label} — onAuthRequired failed in phase {step}/{retries}: {detail}"
              ));
            }
            RelayClientError::AuthHandler {
              reason: reason.clone(),
              cause,
            }
          })?;
      }
      if let Some(label) = &label {
        let wanted = truncate_for_log(
          &describe_auth_requirement(&requirement),
          AUTH_LOG_TEXT_LIMIT,
        );
        log.auth_step(&format!(
          "{label} — handler completed (phase {step}/{retries}), now waiting for {wanted}"
        ));
      }
      let mut satisfied = self.runtime.changes(move |s| s.satisfies(&requirement));
      while let Some(value) = satisfied.next().await {
        if value {
          if let Some(label) = &label {
            let keys = match &options.wait_for_auth {
              AuthRequirement::Pubkeys(keys) => keys.join(","),
              _ => self.authenticated_pubkeys().join(","),
            };
            let keys = truncate_for_log(&keys, AUTH_LOG_TEXT_LIMIT);
            log.auth_step(&format!(
              "{label} — wait satisfied (phase {step}/{retries}) by {keys}"
            ));
          }
          return Ok(());
        }
      }
      Err(RelayClientError::Cancelled)
    };
    if let Some(timeout) = options.auth_timeout {
      tokio::time::timeout(timeout, phase)
        .await
        .unwrap_or_else(|_| {
          if let Some(label) = &label {
            log.auth_step(&format!("{label} — phase {step}/{retries} timed out after {}ms covering the handler and the wait", timeout.as_millis()));
          }
          Err(RelayClientError::AuthTimeout(reason))
        })
    } else {
      phase.await
    }
  }

  pub fn count(
    &self,
    filters: impl Into<FilterSet>,
  ) -> RelayOperation<RelayCountResponse, S::ParentEvent> {
    self.count_with_timeout(filters, self.options().count_timeout)
  }

  pub fn count_with_timeout(
    &self,
    filters: impl Into<FilterSet>,
    timeout: Duration,
  ) -> RelayOperation<RelayCountResponse, S::ParentEvent> {
    self.count_with_options(
      filters,
      RelayCountOptions {
        timeout: Some(timeout),
        ..self.count_options()
      },
    )
  }

  pub fn count_with_options(
    &self,
    filters: impl Into<FilterSet>,
    options: RelayCountOptions,
  ) -> RelayOperation<RelayCountResponse, S::ParentEvent> {
    self.count_operation(filters.into().into(), options)
  }

  fn count_operation(
    &self,
    mut filters: Vec<Filter>,
    options: RelayCountOptions,
  ) -> RelayOperation<RelayCountResponse, S::ParentEvent> {
    filters.retain(|filter| !is_never_matching_filter(filter));
    if filters.is_empty() {
      return single(|| std::future::ready(Ok(RelayCountResponse::default())));
    }
    let relay = self.clone();
    single(move || {
      let relay = relay.clone();
      let mut options = options.clone();
      let filters = filters.iter().map(build_wire_filter).collect::<Vec<_>>();
      async move {
        let id = options.id.take().unwrap_or_else(next_subscription_id);
        validate_id(&id).map_err(RelayClientError::InvalidInput)?;
        let request = ClientMessage::Count {
          id: id.clone(),
          filters,
        };
        let gate = options.auth.gate.get_or_insert_default().clone();
        let work = async {
          let mut consecutive = 0;
          let mut retries = 0;
          loop {
            relay.wait_ready().await?;
            let mut events =
              relay.request_events(std::slice::from_ref(&id), super::ReqMode::Request);
            if let Some(on_sent) = &options.on_sent {
              on_sent();
            }
            let attempt = async {
              relay
                .send(request.clone())
                .await
                .map_err(RelayClientError::Admission)?;
              loop {
                match next_message(&mut events, &id).await {
                  Ok(RelayMessage::Count {
                    id: incoming,
                    response,
                  }) if incoming == id => {
                    return parse_relay_count_response(&response)
                      .map_err(RelayClientError::CountResponse);
                  }
                  Ok(RelayMessage::Closed {
                    id: incoming,
                    message,
                  }) if incoming == id => {
                    return Err(
                      parse_closed_error(&message).unwrap_or(RelayClientError::Closed(message)),
                    );
                  }
                  Ok(_) => {}
                  Err(error)
                    if matches!(error, RelayClientError::ReplyViewExhausted)
                      || relay.clean_completion(&error) =>
                  {
                    return Err(RelayCountResponseError::NoResponse.into());
                  }
                  Err(error) => return Err(error),
                }
              }
            }
            .await;
            match attempt {
              Err(RelayClientError::AuthRequired(reason)) => {
                relay
                  .run_auth_phase(&options.auth, request.clone(), reason, &mut consecutive)
                  .await?;
              }
              Err(error) if error.is_reconnectable() && retries < options.retries.retries => {
                drop(events);
                retries += 1;
                options.retries.wait(retries).await;
              }
              result => return result,
            }
          }
        };
        bounded(work, &gate, options.timeout, RelayClientError::CountTimeout).await
      }
    })
  }

  /// One EVENT exchange. An ordinary negative verdict remains an observable
  /// acknowledgement. An auth-required refusal is eligible for auth retry.
  pub fn event(&self, event: Event) -> RelayOperation<PublishAck, S::ParentEvent> {
    let relay = self.clone();
    OperationSpec::new(move || {
      let relay = relay.clone();
      let event = event.clone();
      let values = stream! {
        relay.wait_ready().await?;
        let mut events = relay.request_events(std::slice::from_ref(&event.id), super::ReqMode::Request);
        let response = relay
          .exchange(&mut events, &event, false, relay.options().event_timeout)
          .await;
        if let Err(RelayClientError::AuthRequired(reason)) = &response {
          let _ = relay.runtime.log.refused(&ClientMessage::Event(event), reason);
        }
        if !matches!(&response, Err(error) if relay.clean_completion(error)) {
          yield response;
        }
      };
      Ok(((), Box::pin(values)))
    })
  }

  pub(super) async fn exchange(
    &self,
    events: &mut BoxStream<RelayEvent<S::ParentEvent>>,
    event: &Event,
    auth: bool,
    timeout: Duration,
  ) -> Result<PublishAck, RelayClientError<S::ParentEvent>> {
    if !self.capabilities().publish_ack {
      return Err(RelayClientError::CapabilityMissing(
        super::RelayCapability::PublishAck,
      ));
    }
    let id = &event.id;
    let message = if auth {
      ClientMessage::Auth(event.clone())
    } else {
      ClientMessage::Event(event.clone())
    };
    self
      .send(message)
      .await
      .map_err(RelayClientError::Admission)?;
    if auth {
      self.runtime.log.sent(&event.pubkey);
    }
    let result = async {
      loop {
        if let RelayMessage::Ok {
          event_id,
          accepted,
          message,
        } = next_message(events, id).await?
          && event_id == *id
        {
          if !auth && !accepted && message.starts_with("auth-required:") {
            return Err(RelayClientError::AuthRequired(message));
          }
          return Ok(PublishAck { accepted, message });
        }
      }
    };
    tokio::time::timeout(timeout, result)
      .await
      .unwrap_or(Err(RelayClientError::EventTimeout(timeout)))
  }

  pub fn publish_with_options(
    &self,
    event: Event,
    options: RelayPublishOptions,
  ) -> RelayOperation<PublishAck, S::ParentEvent> {
    let relay = self.clone();
    single(move || {
      let relay = relay.clone();
      let event = event.clone();
      let mut options = options.clone();
      async move {
        let gate = options.auth.gate.get_or_insert_default().clone();
        let work = async {
          let mut consecutive = 0;
          let mut retries = 0;
          loop {
            relay.wait_ready().await?;
            let mut events =
              relay.request_events(std::slice::from_ref(&event.id), super::ReqMode::Request);
            match relay
              .exchange(&mut events, &event, false, options.event_timeout)
              .await
            {
              Err(RelayClientError::AuthRequired(reason)) => {
                let request = ClientMessage::Event(event.clone());
                relay
                  .run_auth_phase(&options.auth, request, reason, &mut consecutive)
                  .await?;
              }
              Err(error) if error.is_retryable_publish() && retries < options.retries.retries => {
                drop(events);
                retries += 1;
                options.retries.wait(retries).await;
              }
              result => return result,
            }
          }
        };
        bounded(work, &gate, options.timeout, RelayClientError::Timeout).await
      }
    })
  }
}
