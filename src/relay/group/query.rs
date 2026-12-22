use super::PoolRelayInput;
use super::completion::{CompletionClock, OpenRelays};
use super::live::{Cohort, CohortStream, Fanout, input_rx};
use super::{
  FilterInput, GroupCompletion, GroupReqMessage, LiveRelayGroup, RelayFailure, RelayGroupError,
};
use crate::helpers::{FilterMap, FilterSet, OutboxMap, create_filter_map};
use crate::relay::identity::RelayIdentity;
use crate::relay::pool::{PooledOperation, PooledRelay, PooledRelayError, RelayFactory, RelayPool};
use crate::relay::protocol::{
  AuthPhaseGate, FilterInput as RelayFilterInput, Nip01EncodeError, RelayClientError,
  RelayReqMessage, RelayReqOptions, RelayRequestOptions, RelaySubscriptionOptions,
  TypedRelaySocket, next_subscription_id,
};
use crate::rx::{self, ObservableExt, Rx};
use crate::store::{AsyncEventStore, EventStore};
use crate::streams::{BoxStream, Capacity, OperationSpec};
use crate::{Event, Filter};
use async_stream::try_stream;
use futures_util::StreamExt;
use lru::LruCache;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::time::Instant;

type FilterSource = Arc<
  dyn Fn(&RelayIdentity, &dyn std::any::Any) -> Result<Rx<Vec<Filter>, RelayFailure>, RelayFailure>
    + Send
    + Sync,
>;

#[derive(Clone)]
enum QueryFilters {
  Direct(FilterInput),
  Dynamic(FilterSource),
}

impl From<FilterInput> for QueryFilters {
  fn from(input: FilterInput) -> Self {
    match input {
      FilterInput::Observable(source) => Self::Dynamic(Arc::new(move |_, _| Ok(source.clone()))),
      FilterInput::ObservableByRelay(factory) => {
        Self::Dynamic(Arc::new(move |identity, _| factory(identity).map(input_rx)))
      }
      FilterInput::ObservableByHandle(factory) => {
        Self::Dynamic(Arc::new(move |_, relay| factory(relay).map(input_rx)))
      }
      input => Self::Direct(input),
    }
  }
}

#[derive(Clone)]
pub struct GroupSubscriptionOptions {
  pub relay: Option<RelaySubscriptionOptions>,
  pub event_store: Option<EventStore>,
  pub deduplicate: bool,
}

impl Default for GroupSubscriptionOptions {
  fn default() -> Self {
    Self {
      relay: None,
      event_store: None,
      deduplicate: true,
    }
  }
}

impl GroupSubscriptionOptions {
  pub fn with_event_store(mut self, store: impl Into<EventStore>) -> Self {
    self.event_store = Some(store.into());
    self
  }
}

#[derive(Clone)]
pub struct LiveRequestOptions {
  pub subscription: GroupSubscriptionOptions,
  pub timeout: Option<Duration>,
  pub first_response_timeout: Option<Duration>,
  pub complete: GroupCompletion,
}

impl Default for LiveRequestOptions {
  fn default() -> Self {
    Self {
      subscription: GroupSubscriptionOptions::default(),
      timeout: Some(Duration::from_secs(30)),
      first_response_timeout: Some(Duration::from_secs(10)),
      complete: GroupCompletion::default(),
    }
  }
}

#[derive(Default)]
struct Settlement {
  members: indexmap::IndexSet<RelayIdentity>,
  failures: BTreeMap<RelayIdentity, RelayFailure>,
  eose: BTreeSet<RelayIdentity>,
  wire: OpenRelays,
}

impl Settlement {
  fn update(
    &mut self,
    update: Cohort<RelayReqMessage>,
    finite: bool,
  ) -> Result<Option<GroupReqMessage>, RelayGroupError> {
    let message = match update {
      Cohort::Changed { members, replaced } => {
        self.members = members;
        for url in replaced {
          self.failures.remove(&url);
          self.eose.remove(&url);
          self.wire.remove(url.as_str());
        }
        None
      }
      Cohort::Delivery { from, outcome } => Some(match outcome {
        Ok(message) => {
          match &message {
            RelayReqMessage::Eose { .. } if finite => {
              self.eose.insert(from);
            }
            RelayReqMessage::Event { .. } => {
              self.eose.remove(&from);
            }
            _ => {}
          }
          GroupReqMessage::Message(message)
        }
        Err(error) => {
          self.eose.remove(&from);
          self.failures.insert(from.clone(), error.clone());
          GroupReqMessage::Error { from, error }
        }
      }),
      Cohort::Finished(_) => None,
    };
    // A final failure wins over an early-completion operator, even if a
    // different member previously delivered an event.
    if !self.members.is_empty() && self.failures.len() == self.members.len() {
      let ordered = self
        .members
        .iter()
        .map(|identity| (identity.clone(), self.failures[identity].clone()));
      return Err(RelayGroupError::new(ordered));
    }
    Ok(message)
  }

  fn complete(&self) -> bool {
    self.eose.len() + self.failures.len() == self.members.len()
  }
}

fn raw_messages(
  mut source: CohortStream<RelayReqMessage>,
) -> BoxStream<Result<GroupReqMessage, RelayGroupError>> {
  Box::pin(try_stream! {
    while let Some(update) = source.next().await {
      if let Cohort::Delivery { from, outcome } = update? {
        yield match outcome {
          Ok(message) => GroupReqMessage::Message(message),
          Err(error) => GroupReqMessage::Error { from, error },
        };
      }
    }
  })
}

// A signer needs both milestones. The first open ends the connection deadline,
// but publication must still wait for every other relay to open or fail.
struct SubscriptionStart {
  opened: BTreeSet<RelayIdentity>,
  first: Option<oneshot::Sender<()>>,
  ready: oneshot::Sender<()>,
}

impl SubscriptionStart {
  fn observe(&mut self, next: &Cohort<RelayReqMessage>) {
    match next {
      Cohort::Delivery {
        from,
        outcome: Ok(RelayReqMessage::Open { .. }),
      } => {
        self.opened.insert(from.clone());
        if let Some(first) = self.first.take() {
          let _ = first.send(());
        }
      }
      Cohort::Changed { replaced, .. } => {
        for url in replaced {
          self.opened.remove(url);
        }
      }
      _ => {}
    }
  }

  fn settled(&self, cohort: &Settlement) -> bool {
    cohort
      .members
      .iter()
      .all(|url| self.opened.contains(url) || cohort.failures.contains_key(url))
  }
}

fn settled_messages(
  mut source: CohortStream<RelayReqMessage>,
  mut completion: Option<CompletionClock>,
  gate: AuthPhaseGate,
  timeout: Option<Duration>,
  mut starting: Option<SubscriptionStart>,
) -> BoxStream<Result<(Event, String), RelayGroupError>> {
  Box::pin(try_stream! {
    let mut cohort = Settlement::default();
    let mut source_open = true;
    let lifetime = async move {
      if let Some(duration) = timeout.filter(|duration| !duration.is_zero()) {
        gate.sleep(duration).await;
        duration
      } else {
        std::future::pending().await
      }
    };
    tokio::pin!(lifetime);
    let mut until = None;
    let early = tokio::time::sleep(Duration::ZERO);
    tokio::pin!(early);
    loop {
      let next = tokio::select! {
        biased;
        duration = &mut lifetime => Some(Err(RelayGroupError::Timeout(duration))),
        _ = &mut early, if until.is_some() => return,
        signal = async { completion.as_mut().expect("completion enabled").signal().await }, if completion.is_some() => match signal {
          Ok(()) => return,
          Err(error) => Some(Err(error)),
        },
        next = source.next(), if source_open => next,
      };
      // Only an explicit cohort update can settle a group. A controller
      // finishing without a value leaves the caller's lifetime in charge.
      let Some(next) = next else {
        source_open = false;
        continue;
      };
      let next = next?;
      if let Some(start) = &mut starting { start.observe(&next); }
      let message = cohort.update(next, completion.is_some())?;
      // An all-failed group exits above. Dropping the sender also rejects an
      // empty group or an invalid input without losing the live stream's error.
      if let Some(start) = starting.take() {
        if cohort.members.is_empty() { return; }
        if start.settled(&cohort) {
          let _ = start.ready.send(());
        } else {
          starting = Some(start);
        }
      }
      if let Some(GroupReqMessage::Message(RelayReqMessage::Event { event, from, .. })) = &message {
        yield (event.clone(), from.clone());
      }
      let Some(clock) = completion.as_mut() else { continue };
      if cohort.complete() { return; }
      if let Some(message) = message {
        let now = Instant::now();
        let due = clock.observe(&message, now, cohort.wire.observe(&message))?;
        if let Some(due) = due {
          if due <= now { return; }
          if until != Some(due) { early.as_mut().reset(due); }
        }
        until = due;
      }
    }
  })
}

fn stored_events(
  source: BoxStream<Result<(Event, String), RelayGroupError>>,
  options: GroupSubscriptionOptions,
  capacity: Capacity,
  writes: Capacity,
) -> BoxStream<Result<Event, RelayGroupError>> {
  // A store's removal creates a new canonical instance on reinsertion.
  // The bounded temporary window only applies when there is no store.
  let resident = options
    .event_store
    .as_ref()
    .filter(|_| options.deduplicate)
    .map(|store| rx::EventSeen::new(rx::EventSink::removals(store)));
  let store = options.event_store.map(AsyncEventStore::from);
  // Relay deadlines stop at cohort completion. As in mapEventsToStore, drain
  // admitted writes before completing and skip individual rejected inserts.
  let events = source
    .map(move |message| {
      let store = store.clone();
      async move {
        let (event, origin) = message?;
        let canonical = match store {
          Some(store) => store.add_from(event, &origin).await.ok().flatten(),
          None => Some(event),
        };
        Ok::<_, RelayGroupError>(canonical)
      }
    })
    .buffer_unordered(writes.get());

  Box::pin(try_stream! {
    let mut seen = LruCache::new(NonZeroUsize::new(capacity.get()).expect("validated capacity"));
    tokio::pin!(events);
    while let Some(next) = events.next().await {
      let Some(event) = next? else { continue };
      if !options.deduplicate || match &resident {
        Some(resident) => resident.admit(&event),
        None => seen.put(event.id.clone(), ()).is_none(),
      } {
        yield event;
      }
    }
  })
}

impl<F: RelayFactory> LiveRelayGroup<F>
where
  <F::Socket as TypedRelaySocket>::ParentEvent: Debug + Sync,
{
  fn query_fanout(
    &self,
    input: QueryFilters,
    mode: Fanout,
    build: impl Fn(
      &PooledRelay<F::Socket>,
      RelayFilterInput<F::Socket>,
    )
      -> PooledOperation<RelayReqMessage, <F::Socket as TypedRelaySocket>::ParentEvent>
    + Send
    + Sync
    + 'static,
  ) -> CohortStream<RelayReqMessage> {
    let open = match input {
      QueryFilters::Dynamic(open) => open,
      QueryFilters::Direct(input) => {
        return self.fanout(input, mode, move |relay, filters| {
          build(relay, filters.into())
        });
      }
    };
    let capacity = self.config.membership_capacity();
    // Update filters in the single-relay lifecycle, where a new REQ reuses
    // the same wire id and CLOSE is sent only once, on final teardown.
    self.dynamic_fanout(mode, move |relay| {
      let source = match open(relay.identity(), relay.as_relay()) {
        Ok(source) => source,
        Err(error) => return OperationSpec::new(move || Err(error.clone())),
      };
      let original = Arc::new(parking_lot::Mutex::new(None));
      let captured = original.clone();
      let updates = source
        .map_err(move |cause| {
          let wire_error = Nip01EncodeError(cause.to_string());
          *captured.lock() = Some(cause);
          wire_error
        })
        .into_cloneable_boxed();
      let filters = RelayFilterInput::try_observable(updates, capacity).primed(relay.as_relay());
      let operation = build(relay, filters);
      OperationSpec::new(move || {
        let original = original.clone();
        let messages = operation.activate().map(move |next| {
          next.map_err(|error| {
            // Recover the caller's concrete source error at the group boundary.
            if let PooledRelayError::Relay(RelayClientError::InvalidInput(_)) = &error
              && let Some(cause) = original.lock().take()
            {
              return cause;
            }
            RelayFailure::from(error)
          })
        });
        Ok(((), Box::pin(messages)))
      })
    })
  }

  pub fn req(&self, filters: impl Into<FilterInput>) -> Rx<GroupReqMessage, RelayGroupError> {
    self.raw(filters.into(), None)
  }

  pub fn req_with_options(
    &self,
    filters: impl Into<FilterInput>,
    options: RelayReqOptions,
  ) -> Rx<GroupReqMessage, RelayGroupError> {
    self.raw(filters.into(), Some(options))
  }

  fn raw(
    &self,
    filters: FilterInput,
    options: Option<RelayReqOptions>,
  ) -> Rx<GroupReqMessage, RelayGroupError> {
    let group = self.clone();
    let filters = QueryFilters::from(filters);
    let operation = next_subscription_id();
    rx::try_cold(move || {
      let options = options.clone();
      let operation = operation.clone();
      raw_messages(
        group.query_fanout(filters.clone(), Fanout::Raw, move |relay, filters| {
          let id = || relay.raw_subscription_id(&operation);
          match options.clone() {
            Some(mut options) => {
              options.id.get_or_insert_with(id);
              relay.req_with_options(filters, options)
            }
            None => relay.raw_req(filters, Some(id())),
          }
        }),
      )
    })
    .share()
    .into_cloneable_boxed()
  }

  pub fn request(&self, filters: impl Into<FilterInput>) -> Rx<Event, RelayGroupError> {
    self.request_with_options(
      filters,
      LiveRequestOptions {
        timeout: Some(self.config.request_timeout()),
        ..Default::default()
      },
    )
  }

  pub fn request_with_options(
    &self,
    filters: impl Into<FilterInput>,
    options: LiveRequestOptions,
  ) -> Rx<Event, RelayGroupError> {
    self.query(
      QueryFilters::from(filters.into()),
      options.subscription.clone(),
      Some(options),
      None,
    )
  }

  pub fn subscription(&self, filters: impl Into<FilterInput>) -> Rx<Event, RelayGroupError> {
    self.subscription_with_options(filters, GroupSubscriptionOptions::default())
  }

  pub fn subscription_with_options(
    &self,
    filters: impl Into<FilterInput>,
    options: GroupSubscriptionOptions,
  ) -> Rx<Event, RelayGroupError> {
    self.query(QueryFilters::from(filters.into()), options, None, None)
  }

  fn query(
    &self,
    filters: QueryFilters,
    options: GroupSubscriptionOptions,
    request: Option<LiveRequestOptions>,
    ready: Option<SubscriptionStart>,
  ) -> Rx<Event, RelayGroupError> {
    let group = self.clone();
    let capacity = self.config.dedup_capacity();
    // Only the first activation owns the signal. A terminal error drops it.
    let ready = ready.map(|signal| parking_lot::Mutex::new(Some(signal)));
    rx::try_cold(move || {
      let ready = ready.as_ref().and_then(|signal| signal.lock().take());
      let completion = request
        .as_ref()
        .map(|options| CompletionClock::new(&options.complete, capacity));
      let timeout = request.as_ref().and_then(|options| options.timeout);
      let first_response = request
        .as_ref()
        .and_then(|options| options.first_response_timeout);
      let finite = request.is_some();
      let relay_options = options.relay.clone();
      let gate = relay_options
        .as_ref()
        .and_then(|options| options.auth.gate.clone())
        .unwrap_or_default();
      let shared = gate.clone();
      let source = group.query_fanout(filters.clone(), Fanout::Live, move |relay, filters| {
        let mut options = relay_options
          .clone()
          .map(RelayRequestOptions::from)
          .unwrap_or_else(|| {
            let defaults = relay.as_relay().options();
            let reconnect = if finite {
              defaults.request_reconnect
            } else {
              defaults.subscription_reconnect
            };
            RelayRequestOptions {
              reconnect,
              ..Default::default()
            }
          });
        if finite {
          options.auth.gate = Some(shared.clone());
          options.first_response_timeout = first_response;
          options.timeout = None;
        }
        relay.req_lifecycle(filters, options, finite)
      });
      let messages = settled_messages(source, completion, gate, timeout, ready);
      stored_events(
        messages,
        options.clone(),
        capacity,
        group.config.membership_capacity(),
      )
    })
    .share()
    .into_cloneable_boxed()
  }
}

#[derive(Clone)]
pub enum MapInput<T: Send + 'static> {
  Static(T),
  Observable(Rx<T, RelayFailure>),
}

impl<T: Send + 'static> From<T> for MapInput<T> {
  fn from(value: T) -> Self {
    Self::Static(value)
  }
}

impl<T: Send + 'static, E: std::error::Error + Send + Sync + 'static> From<Rx<T, E>>
  for MapInput<T>
{
  fn from(value: Rx<T, E>) -> Self {
    Self::Observable(input_rx(value))
  }
}

impl<T: Clone + Send + Sync + 'static> MapInput<T> {
  fn source(self) -> Rx<T, RelayFailure> {
    match self {
      Self::Static(map) => input_rx(rx::of(map)),
      Self::Observable(source) => source,
    }
  }
}

impl<F: RelayFactory> RelayPool<F>
where
  <F::Socket as TypedRelaySocket>::ParentEvent: Debug + Sync,
{
  pub fn req<K>(
    &self,
    urls: impl PoolRelayInput<K>,
    filters: impl Into<FilterInput>,
  ) -> Rx<GroupReqMessage, RelayGroupError> {
    self.operation_group(urls, true).req(filters)
  }

  pub fn req_with_options<K>(
    &self,
    urls: impl PoolRelayInput<K>,
    filters: impl Into<FilterInput>,
    options: RelayReqOptions,
  ) -> Rx<GroupReqMessage, RelayGroupError> {
    self
      .operation_group(urls, true)
      .req_with_options(filters, options)
  }

  pub fn request<K>(
    &self,
    urls: impl PoolRelayInput<K>,
    filters: impl Into<FilterInput>,
  ) -> Rx<Event, RelayGroupError> {
    self.operation_group(urls, false).request(filters)
  }

  pub fn request_with_options<K>(
    &self,
    urls: impl PoolRelayInput<K>,
    filters: impl Into<FilterInput>,
    options: LiveRequestOptions,
  ) -> Rx<Event, RelayGroupError> {
    self
      .operation_group(urls, false)
      .request_with_options(filters, options)
  }

  pub fn subscription<K>(
    &self,
    urls: impl PoolRelayInput<K>,
    filters: impl Into<FilterInput>,
  ) -> Rx<Event, RelayGroupError> {
    self.operation_group(urls, true).subscription(filters)
  }

  pub(crate) fn subscription_with_ready(
    &self,
    urls: &[String],
    filters: &[Filter],
  ) -> (
    Rx<Event, RelayGroupError>,
    oneshot::Receiver<()>,
    oneshot::Receiver<()>,
  ) {
    let (first, connected) = oneshot::channel();
    let (ready, settled) = oneshot::channel();
    let events = self.operation_group(urls, true).query(
      QueryFilters::from(FilterInput::from(filters.to_vec())),
      GroupSubscriptionOptions::default(),
      None,
      Some(SubscriptionStart {
        first: Some(first),
        ready,
        opened: BTreeSet::new(),
      }),
    );
    (events, connected, settled)
  }

  pub fn subscription_with_options<K>(
    &self,
    urls: impl PoolRelayInput<K>,
    filters: impl Into<FilterInput>,
    options: GroupSubscriptionOptions,
  ) -> Rx<Event, RelayGroupError> {
    self
      .operation_group(urls, true)
      .subscription_with_options(filters, options)
  }

  pub fn subscription_map<V: Into<FilterSet> + Send + Sync + Clone + 'static>(
    &self,
    filters: impl Into<MapInput<FilterMap<V>>>,
  ) -> Rx<Event, RelayGroupError> {
    self.subscription_map_with_options(filters, GroupSubscriptionOptions::default())
  }

  pub fn subscription_map_with_options<V: Into<FilterSet> + Send + Sync + Clone + 'static>(
    &self,
    filters: impl Into<MapInput<FilterMap<V>>>,
    options: GroupSubscriptionOptions,
  ) -> Rx<Event, RelayGroupError> {
    let maps = filters.into().source();
    // The directory controls membership. Each relay independently subscribes
    // to its own filters, preserving hot-source timing and the active wire id.
    let urls = maps
      .clone()
      .map(|directory| directory.into_keys().collect())
      .into_cloneable_boxed();
    let inputs = QueryFilters::Dynamic(Arc::new(move |identity, _| {
      let identity = identity.clone();
      Ok(
        maps
          .clone()
          .filter_map(move |mut directory| {
            directory
              .swap_remove(identity.as_str())
              .map(|value| Vec::from(value.into()))
          })
          .distinct_until_changed()
          .into_cloneable_boxed(),
      )
    }));
    LiveRelayGroup::from_urls(self.clone(), urls, true).query(inputs, options, None, None)
  }

  pub fn outbox_subscription(
    &self,
    outboxes: impl Into<MapInput<OutboxMap>>,
    filter: Filter,
  ) -> Rx<Event, RelayGroupError> {
    self.outbox_subscription_with_options(outboxes, filter, GroupSubscriptionOptions::default())
  }

  pub fn outbox_subscription_with_options(
    &self,
    outboxes: impl Into<MapInput<OutboxMap>>,
    filter: Filter,
    options: GroupSubscriptionOptions,
  ) -> Rx<Event, RelayGroupError> {
    let maps = outboxes
      .into()
      .source()
      .map(move |map| create_filter_map(&map, &filter))
      .into_cloneable_boxed();
    self.subscription_map_with_options(MapInput::Observable(maps), options)
  }
}
