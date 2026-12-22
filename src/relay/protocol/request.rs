use super::{
  AuthPhaseGate, AuthRequirement, BoxStream, ClientMessage, Event, Filter, Nip01EncodeError,
  OperationSpec, Relay, RelayClientError, RelayMessage, RelayOperation, RelayReqMessage,
  RelayReqOptions, RelayRequestOptions, RelaySubscriptionOptions, ReqAdmissionError, ReqMode,
  RetryPolicy, SubscriptionEvent, TypedRelaySocket, build_wire_filter, client::next_message,
  is_req_progress, next_subscription_id, parse_closed_error, validate_id,
};
use crate::helpers::{FilterSet, is_never_matching_filter};
use crate::rx::{self, DeliveryError, ObservableExt, Rx, Termination};
use crate::streams::Capacity;
use async_stream::stream;
use futures_util::{StreamExt, stream};
use indexmap::IndexMap;
use lru::LruCache;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

type FilterStream<P> = BoxStream<Result<Vec<Filter>, RelayClientError<P>>>;
type FilterFactory<S> =
  dyn Fn(&Relay<S>) -> FilterStream<<S as TypedRelaySocket>::ParentEvent> + Send + Sync;

#[derive(Clone)]
pub struct FilterInput<S: TypedRelaySocket>(Arc<FilterFactory<S>>);

impl<S: TypedRelaySocket> FilterInput<S> {
  pub fn for_relay<I: Into<Self>>(
    factory: impl Fn(&Relay<S>) -> I + Send + Sync + 'static,
  ) -> Self {
    Self::dynamic(move |relay| (factory(relay).into().0)(relay))
  }

  pub fn factory(
    factory: impl Fn(&Relay<S>) -> Result<Vec<Filter>, Nip01EncodeError> + Send + Sync + 'static,
  ) -> Self {
    Self::dynamic(move |relay| {
      let result = factory(relay).map_err(RelayClientError::InvalidInput);
      // A static filter emits once and stays live. Completing the input is
      // reserved for a dynamic producer explicitly ending the subscription.
      Box::pin(stream::iter([result]).chain(stream::pending()))
    })
  }

  pub fn dynamic(
    factory: impl Fn(&Relay<S>) -> FilterStream<S::ParentEvent> + Send + Sync + 'static,
  ) -> Self {
    Self(Arc::new(factory))
  }

  // Pool admission can cross an executor turn. Hold the first listener
  // through that handoff, then evaluate the factory anew on each retry.
  pub(in crate::relay) fn primed(self, relay: &Relay<S>) -> Self {
    if !relay.ready() {
      return self;
    }
    let first = parking_lot::Mutex::new(Some(rx::primed((self.0)(relay))));
    Self::dynamic(move |relay| {
      let prepared = first.lock().take();
      prepared.unwrap_or_else(|| (self.0)(relay))
    })
  }

  pub fn observable(source: Rx<Vec<Filter>>, capacity: Capacity) -> Self {
    Self::try_observable(source.with_error_type().into_cloneable_boxed(), capacity)
  }

  pub fn try_observable(source: Rx<Vec<Filter>, Nip01EncodeError>, capacity: Capacity) -> Self {
    Self::dynamic(move |_| {
      // Applesauce checks for producer completion before admitting the REQ.
      // A cold source that completes *inside* subscribe never opens one.
      // Updates sent by a hot producer after subscribe returns remain queued.
      let end = Arc::new(parking_lot::Mutex::new(None));
      let terminal = end.clone();
      let input = source
        .clone()
        .do_before_termination(move |result| *terminal.lock() = Some(result.clone()))
        .into_cloneable_boxed();
      let updates = rx::primed(rx::try_bounded(input, capacity));
      match end.lock().take() {
        Some(Termination::Completed) => return Box::pin(stream::empty()),
        Some(Termination::Error(error)) => {
          return Box::pin(stream::iter([Err(RelayClientError::InvalidInput(error))]));
        }
        None => {}
      }
      Box::pin(updates.map(|result| {
        result.map_err(|error| match error {
          DeliveryError::Lagged { missed } => RelayClientError::Lagged { missed },
          DeliveryError::Source(cause) => RelayClientError::InvalidInput(cause),
        })
      }))
    })
  }
}

impl<S: TypedRelaySocket> From<Filter> for FilterInput<S> {
  fn from(value: Filter) -> Self {
    Self::from(vec![value])
  }
}

impl<S: TypedRelaySocket> From<Vec<Filter>> for FilterInput<S> {
  fn from(value: Vec<Filter>) -> Self {
    Self::factory(move |_| Ok(value.clone()))
  }
}

impl<S: TypedRelaySocket> From<FilterSet> for FilterInput<S> {
  fn from(value: FilterSet) -> Self {
    Self::from(Vec::from(value))
  }
}

impl<S: TypedRelaySocket> From<Rx<Vec<Filter>>> for FilterInput<S> {
  fn from(source: Rx<Vec<Filter>>) -> Self {
    Self::observable(
      source,
      Capacity::new(256).expect("positive filter update capacity"),
    )
  }
}

impl<S: TypedRelaySocket> From<Rx<Filter>> for FilterInput<S> {
  fn from(source: Rx<Filter>) -> Self {
    Self::from(source.map(|filter| vec![filter]).into_cloneable_boxed())
  }
}

impl<S: TypedRelaySocket> From<Rx<FilterSet>> for FilterInput<S> {
  fn from(source: Rx<FilterSet>) -> Self {
    Self::from(source.map(Vec::from).into_cloneable_boxed())
  }
}

fn has_and(filters: &[Filter]) -> bool {
  filters.iter().any(|filter| {
    filter
      .tags
      .iter()
      .any(|(key, values)| key.starts_with('&') && !values.is_empty())
  })
}

struct Branch {
  requested: Vec<Filter>,
  wire: Vec<Filter>,
  eose: bool,
}

struct ActiveRequest<S: TypedRelaySocket> {
  relay: Relay<S>,
  id: String,
  branches: IndexMap<String, Branch>,
  seen: Option<LruCache<String, ()>>,
}

enum Step {
  Message(RelayReqMessage),
  Refused(ClientMessage, String),
  Ignore,
}

// A group decides when the combined request is complete. Its individual
// members remain subscribed past EOSE while using finite inboxes.
#[derive(Clone, Copy, PartialEq)]
pub(in crate::relay) enum RequestKind {
  Live,
  Single,
  Group,
}

impl RequestKind {
  fn delivery(self) -> ReqMode {
    match self {
      Self::Live => ReqMode::Subscribe,
      Self::Single | Self::Group => ReqMode::Request,
    }
  }

  fn admission(self) -> ReqMode {
    match self {
      Self::Single => ReqMode::Request,
      Self::Live | Self::Group => ReqMode::Subscribe,
    }
  }
}

impl<S: TypedRelaySocket> ActiveRequest<S> {
  fn finish(&mut self, close: bool) {
    for (id, _) in self.branches.drain(..) {
      self.relay.runtime.update_req(&id, None);
      if close {
        let _ = self.relay.socket.close_req(id);
      }
    }
  }

  async fn replace(
    &mut self,
    requested: Vec<Filter>,
    kind: RequestKind,
    events: &mut BoxStream<super::RelayEvent<S::ParentEvent>>,
  ) -> Result<Step, RelayClientError<S::ParentEvent>> {
    self
      .relay
      .capabilities()
      .check_req(&requested)
      .map_err(RelayClientError::CapabilityMissing)?;
    let native = self
      .relay
      .supported()
      .is_some_and(|supported| supported.contains(&91));
    let split = !native
      && requested.len() > 1
      && has_and(&requested)
      && requested.iter().any(|filter| filter.search.is_some());
    let wire = |filters: &[Filter]| {
      if native {
        filters.to_vec()
      } else {
        filters.iter().map(build_wire_filter).collect()
      }
    };
    let open = RelayReqMessage::Open {
      from: self.relay.url().to_owned(),
      id: self.id.clone(),
      filters: wire(&requested),
    };
    // A replacement under the same wire id updates the REQ in place. A
    // transition into or out of a split needs to close the old wire ids.
    if split || self.seen.is_some() {
      self.finish(true);
    }
    let groups = if split {
      let (search, local): (Vec<_>, Vec<_>) = requested
        .into_iter()
        .partition(|filter| filter.search.is_some());
      let mut groups: Vec<_> = search.into_iter().map(|filter| vec![filter]).collect();
      if !local.is_empty() {
        groups.push(local);
      }
      groups
    } else {
      vec![requested]
    };
    self.seen = split.then(|| LruCache::new(NonZeroUsize::new(4096).expect("positive capacity")));
    let ids = if split {
      groups
        .iter()
        .map(|_| next_subscription_id())
        .collect::<Vec<_>>()
    } else {
      vec![self.id.clone()]
    };
    if self.branches.is_empty() {
      *events = self.relay.request_events(&ids, kind.delivery());
    }
    for (id, requested) in ids.into_iter().zip(groups) {
      let filters = wire(&requested);
      self
        .relay
        .socket
        .send_req(id.clone(), filters.clone(), kind.admission())
        .await
        .map_err(|error| match error {
          ReqAdmissionError::Transport(error) => RelayClientError::Admission(error),
          ReqAdmissionError::InvalidInput(error) => RelayClientError::InvalidInput(error),
        })?;
      self.relay.runtime.update_req(&id, Some(filters.clone()));
      self.branches.insert(
        id,
        Branch {
          requested,
          wire: filters,
          eose: false,
        },
      );
    }
    Ok(Step::Message(open))
  }

  fn receive(
    &mut self,
    message: RelayMessage,
    options: &RelayRequestOptions,
  ) -> Result<Step, RelayClientError<S::ParentEvent>> {
    let source = || (self.relay.url().to_owned(), self.id.clone());
    match message {
      RelayMessage::Event { id, event } => {
        let Some(branch) = self.branches.get(&id) else {
          return Ok(Step::Ignore);
        };
        if (has_and(&branch.requested)
          && !branch.requested.iter().any(|filter| filter.matches(&event)))
          || options
            .verify_event
            .as_ref()
            .is_some_and(|verify| !verify(&event))
          || self
            .seen
            .as_mut()
            .is_some_and(|seen| seen.put(event.id.clone(), ()).is_some())
        {
          return Ok(Step::Ignore);
        }
        let (from, id) = source();
        Ok(Step::Message(RelayReqMessage::Event { from, id, event }))
      }
      RelayMessage::Eose { id } => {
        let Some(branch) = self.branches.get_mut(&id) else {
          return Ok(Step::Ignore);
        };
        if self.seen.is_some() {
          if branch.eose {
            return Ok(Step::Ignore);
          }
          branch.eose = true;
          if self.branches.values().any(|part| !part.eose) {
            return Ok(Step::Ignore);
          }
        }
        let (from, id) = source();
        Ok(Step::Message(RelayReqMessage::Eose { from, id }))
      }
      RelayMessage::Closed { id, message } => {
        let Some(branch) = self.branches.shift_remove(&id) else {
          return Ok(Step::Ignore);
        };
        self.relay.runtime.update_req(&id, None);
        match parse_closed_error(&message) {
          Some(RelayClientError::AuthRequired(reason)) => Ok(Step::Refused(
            ClientMessage::Req {
              id,
              filters: branch.wire,
            },
            reason,
          )),
          Some(error) => Err(error),
          None => {
            let (from, id) = source();
            Ok(Step::Message(RelayReqMessage::Closed {
              from,
              id,
              reason: message,
            }))
          }
        }
      }
      _ => Ok(Step::Ignore),
    }
  }
}

impl<S: TypedRelaySocket> Drop for ActiveRequest<S> {
  fn drop(&mut self) {
    self.finish(true);
  }
}

type RequestStream<P> = BoxStream<Result<RelayReqMessage, RelayClientError<P>>>;

impl<S: TypedRelaySocket> Relay<S> {
  fn request_lifecycle(
    &self,
    input: FilterInput<S>,
    options: RelayRequestOptions,
    kind: RequestKind,
    id: String,
  ) -> RequestStream<S::ParentEvent> {
    let relay = self.clone();
    Box::pin(stream! {
      let mut retries = 0;
      let mut remaining = options.resubscribe.count;
      if remaining == Some(0) {
        return;
      }
      let mut consecutive = 0;
      'attempt: loop {
        relay.wait_ready().await?;
        let mut filters = (input.0)(&relay);
        let mut events: BoxStream<_> = Box::pin(stream::pending());
        let mut local_eose = false;
        let mut active = ActiveRequest {
          relay: relay.clone(),
          id: id.clone(),
          branches: IndexMap::new(),
          seen: None,
        };
        loop {
          let step = tokio::select! {
            // Admit the initial REQ (or return its validation error) before
            // inspecting any already-buffered transport notifications.
            biased;
            update = filters.next() => match update {
              Some(Ok(mut update)) => {
                // Filter the original selectors before deriving NIP-91 wire
                // tags, splitting searches or checking backend capabilities.
                update.retain(|filter| !is_never_matching_filter(filter));
                local_eose = update.is_empty();
                if local_eose {
                  active.finish(true);
                  active.seen = None;
                  events = Box::pin(stream::pending());
                  Ok(Step::Message(RelayReqMessage::Open {
                    from: relay.url().to_owned(),
                    id: id.clone(),
                    filters: update,
                  }))
                } else {
                  active.replace(update, kind, &mut events).await
                }
              }
              Some(Err(error)) => Err(error),
              None => return,
            },
            // A replacement or completion in the same turn cancels this
            // synthetic EOSE, just like switchMap over the scheduled reply.
            () = tokio::task::yield_now(), if local_eose => {
              local_eose = false;
              Ok(Step::Message(RelayReqMessage::Eose {
                from: relay.url().to_owned(),
                id: id.clone(),
              }))
            }
            message = next_message(&mut events, &id) => match message {
              Ok(message) => active.receive(message, &options),
              Err(error) => Err(error),
            },
          };
          match step {
            Ok(Step::Ignore) => {}
            Ok(Step::Refused(request, reason)) => {
              active.finish(true);
              relay.run_auth_phase(&options.auth, request, reason, &mut consecutive).await?;
              continue 'attempt;
            }
            Ok(Step::Message(message)) => {
              if is_req_progress(&message) {
                consecutive = 0;
                if options.reconnect.reset_on_success {
                  retries = 0;
                }
              }
              let closed = matches!(message, RelayReqMessage::Closed { .. });
              yield Ok(message);
              if closed {
                if let Some(count) = &mut remaining {
                  *count -= 1;
                  if *count == 0 {
                    return;
                  }
                }
                // A clean CLOSED ends this interaction, including its
                // filters and reconnect budget, before the next one starts.
                drop(active);
                drop(filters);
                drop(events);
                retries = 0;
                if !options.resubscribe.delay.is_zero() {
                  tokio::time::sleep(options.resubscribe.delay).await;
                }
                continue 'attempt;
              }
            }
            Err(error) => {
              if relay.clean_completion(&error) {
                active.finish(false);
                return;
              }
              if let RelayClientError::Transport(_) = &error {
                active.finish(false);
              }
              if error.is_reconnectable() && retries < options.reconnect.retries {
                drop(active);
                drop(events);
                retries += 1;
                options.reconnect.wait(retries).await;
                continue 'attempt;
              }
              yield Err(error);
              return;
            }
          }
        }
      }
    })
  }

  pub(in crate::relay) fn request_messages(
    &self,
    input: FilterInput<S>,
    options: RelayRequestOptions,
    kind: RequestKind,
  ) -> RelayOperation<RelayReqMessage, S::ParentEvent> {
    let relay = self.clone();
    OperationSpec::new(move || {
      let mut options = options.clone();
      let id = options.id.take().unwrap_or_else(next_subscription_id);
      validate_id(&id).map_err(RelayClientError::InvalidInput)?;
      let gate = options.auth.gate.get_or_insert_default().clone();
      let lifetime = options.timeout.filter(|time| !time.is_zero());
      let initial = options
        .first_response_timeout
        .filter(|time| !time.is_zero());
      let complete = options.complete.take();
      let conditions = options.completion.take();
      let mut work = relay.request_lifecycle(input.clone(), options, kind, id);
      let stream = stream! {
        let mut progress = false;
        let mut completion = conditions.map(super::RelayCompletion::start);
        let mut update = |message: Option<&RelayReqMessage>| {
          let mut alarm = None;
          let done = completion.as_mut().is_some_and(|rule| rule.update(message, &mut alarm));
          (done, alarm)
        };
        let (mut finished, mut alarm) = update(None);
        let deadline = budget(&gate, lifetime);
        let first = budget(&gate, initial);
        tokio::pin!(deadline, first);
        while !finished {
          let next = tokio::select! {
            biased;
            _ = super::completion::alarm(alarm) => {
              (finished, alarm) = update(None);
              continue;
            }
            duration = &mut deadline => Some(Err(RelayClientError::Timeout(duration))),
            duration = &mut first, if !progress => Some(Err(RelayClientError::FirstResponseTimeout(duration))),
            next = work.next() => next,
          };
          match next {
            Some(Ok(message)) => {
              // Group requests count EVENT/EOSE for this deadline. CLOSED
              // resets auth retries separately, even on a repeated request.
              progress |= matches!(message, RelayReqMessage::Event { .. } | RelayReqMessage::Eose { .. });
              (finished, alarm) = update(Some(&message));
              let done = finished || kind == RequestKind::Single && matches!(message, RelayReqMessage::Eose { .. })
                || complete.as_ref().is_some_and(|complete| complete(&message));
              if done {
                drop(work);
                yield Ok(message);
                return;
              }
              yield Ok(message);
            }
            Some(Err(error)) => {
              drop(work);
              yield Err(error);
              return;
            }
            None => return,
          }
        }
      };
      Ok(((), Box::pin(stream)))
    })
  }

  pub fn raw_req(
    &self,
    filters: impl Into<FilterInput<S>>,
    id: Option<String>,
  ) -> RelayOperation<RelayReqMessage, S::ParentEvent> {
    self.req_with_options(
      filters,
      RelayReqOptions {
        id,
        ..Default::default()
      },
    )
  }

  pub fn req_with_options(
    &self,
    filters: impl Into<FilterInput<S>>,
    options: RelayReqOptions,
  ) -> RelayOperation<RelayReqMessage, S::ParentEvent> {
    self.raw_messages(filters, options, RequestKind::Live)
  }

  pub(in crate::relay) fn raw_messages(
    &self,
    filters: impl Into<FilterInput<S>>,
    options: RelayReqOptions,
    kind: RequestKind,
  ) -> RelayOperation<RelayReqMessage, S::ParentEvent> {
    let mut raw = RelayRequestOptions {
      id: options.id,
      verify_event: options.verify_event,
      reconnect: RetryPolicy::never(),
      ..Default::default()
    };
    raw.auth.wait_for_auth = AuthRequirement::Disabled;
    self.request_messages(filters.into(), raw, kind)
  }

  pub(in crate::relay) fn req_lifecycle(
    &self,
    filters: impl Into<FilterInput<S>>,
    options: RelayRequestOptions,
  ) -> RelayOperation<RelayReqMessage, S::ParentEvent> {
    self.request_messages(filters.into(), options, RequestKind::Live)
  }

  pub fn request_with_options(
    &self,
    filters: impl Into<FilterInput<S>>,
    mut options: RelayRequestOptions,
  ) -> RelayOperation<Event, S::ParentEvent> {
    options.timeout.get_or_insert(self.config.request_timeout);
    let source = self.request_messages(filters.into(), options, RequestKind::Single);
    OperationSpec::new(move || {
      let events = source.activate().filter_map(|message| async move {
        match message {
          Ok(RelayReqMessage::Event { event, .. }) => Some(Ok(event)),
          Ok(_) => None,
          Err(error) => Some(Err(error)),
        }
      });
      Ok(((), Box::pin(events)))
    })
  }

  pub fn subscription(
    &self,
    filters: impl Into<FilterInput<S>>,
  ) -> RelayOperation<SubscriptionEvent, S::ParentEvent> {
    self.subscription_with_options(filters, self.subscription_options())
  }

  pub fn subscription_with_options(
    &self,
    filters: impl Into<FilterInput<S>>,
    options: RelaySubscriptionOptions,
  ) -> RelayOperation<SubscriptionEvent, S::ParentEvent> {
    let source = self.req_lifecycle(filters, options.into());
    OperationSpec::new(move || {
      let events = source.activate().filter_map(|message| async move {
        match message {
          Ok(RelayReqMessage::Event { event, .. }) => Some(Ok(SubscriptionEvent::Event(event))),
          Ok(RelayReqMessage::Eose { .. }) => Some(Ok(SubscriptionEvent::Eose)),
          Ok(_) => None,
          Err(error) => Some(Err(error)),
        }
      });
      Ok(((), Box::pin(events)))
    })
  }
}

fn budget(
  gate: &AuthPhaseGate,
  duration: Option<Duration>,
) -> impl Future<Output = Duration> + Send + 'static {
  let sleep = duration.map(|time| gate.sleep(time));
  async move {
    match (duration, sleep) {
      (Some(time), Some(sleep)) => {
        sleep.await;
        time
      }
      _ => std::future::pending().await,
    }
  }
}
