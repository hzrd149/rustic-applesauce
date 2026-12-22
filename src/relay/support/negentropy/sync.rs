use std::collections::{HashSet, VecDeque};
use std::sync::Arc;

use async_stream::{stream, try_stream};
use futures_util::{StreamExt, future::Either, stream::FuturesUnordered};
use thiserror::Error;
use tokio_util::sync::CancellationToken;

use super::{
  NegentropyError, NegentropyOptions, NegentropyRound, SyncInventory, SyncStore, empty_exchange,
};
use crate::helpers::is_never_matching_filter;
use crate::relay::support::liveness::canonical;
use crate::relay::support::operators::{
  AuthRequiredReason, AuthRetryConfig, SharedAuthPhases, auth_retry,
};
use crate::relay::{
  ClientMessage, PublishAck, Relay, RelayAuthOptions, RelayClientError, RelayReqMessage,
  RetryPolicy, TypedRelaySocket, build_wire_filter, is_req_progress, next_subscription_id,
};
use crate::rx::{self, ObservableExt, Rx};
use crate::store::StoreError;
use crate::streams::{BoxStream, OperationSpec};
use crate::{Event, Filter};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum SyncDirection {
  #[default]
  Receive = 1,
  Send = 2,
  Both = 3,
}

#[derive(Clone)]
pub enum SyncReceiveFilter {
  Sync,
  Fields(Filter),
  Custom(Arc<dyn Fn(&Filter) -> Filter + Send + Sync>),
}

#[derive(Clone)]
pub struct RelaySyncOptions {
  pub direction: SyncDirection,
  pub concurrency: usize,
  pub batch_size: usize,
  pub receive_filter: Option<SyncReceiveFilter>,
  pub reconnect: usize,
  pub retry_policy: Option<RetryPolicy>,
  pub signal: Option<CancellationToken>,
  pub relay: Option<String>,
  pub auth: RelayAuthOptions,
  pub max_pending_ids: usize,
  pub frame_size_limit: u64,
}

impl RelaySyncOptions {
  fn skip_exchange(&self, filter: &Filter) -> bool {
    // Invalid options still surface their errors, even for an impossible filter.
    self.concurrency > 0 && self.batch_size > 0 && is_never_matching_filter(filter)
  }
}

impl Default for RelaySyncOptions {
  fn default() -> Self {
    Self {
      direction: SyncDirection::Receive,
      concurrency: 4,
      batch_size: 500,
      receive_filter: None,
      reconnect: 0,
      retry_policy: None,
      signal: None,
      relay: None,
      auth: RelayAuthOptions::default(),
      max_pending_ids: 262_144,
      frame_size_limit: 0,
    }
  }
}

#[derive(Clone, Debug)]
pub enum SyncMessage<P> {
  Received {
    from: String,
    event: Event,
  },
  Sent {
    from: String,
    event: Event,
    response: PublishAck,
  },
  SendFailed {
    from: String,
    event: Event,
    error: SyncSendError<P>,
  },
}

#[derive(Debug, Clone, Error)]
pub enum SyncSendError<P> {
  #[error("Relay rejected event: {0:?}")]
  Rejected(PublishAck),
  #[error(transparent)]
  Publish(RelayClientError<P>),
  #[error("relay closed before an event verdict")]
  Empty,
}

#[derive(Debug, Clone, Error)]
pub enum SyncError<P> {
  #[error("concurrency must be a positive integer")]
  InvalidConcurrency,
  #[error("batch size must be a positive integer")]
  InvalidBatchSize,
  #[error("sync queue exceeded {0} pending ids")]
  Backpressure(usize),
  #[error(transparent)]
  Store(#[from] StoreError),
  #[error(transparent)]
  Negentropy(#[from] NegentropyError<P>),
  #[error(transparent)]
  Relay(#[from] RelayClientError<P>),
}

impl<P> SyncError<P> {
  pub(crate) fn client_error(&self) -> Option<&RelayClientError<P>> {
    match self {
      Self::Relay(error) | Self::Negentropy(NegentropyError::Relay(error)) => Some(error),
      _ => None,
    }
  }
  pub fn is_terminal_auth(&self) -> bool {
    self
      .client_error()
      .is_some_and(RelayClientError::is_terminal_auth)
  }
}

impl<P> AuthRequiredReason for NegentropyError<P> {
  fn auth_required_reason(&self) -> Option<&str> {
    if let Self::Relay(error) = self {
      error.auth_required_reason()
    } else {
      None
    }
  }
}

enum Transfer {
  Send(String),
  Receive(Vec<String>),
}

#[derive(Default)]
struct Queue {
  jobs: VecDeque<Transfer>,
  ids: usize,
}

impl Queue {
  fn push<P>(
    &mut self,
    options: &RelaySyncOptions,
    round: NegentropyRound,
  ) -> Result<(), SyncError<P>> {
    let send = options.direction != SyncDirection::Receive;
    let receive = options.direction != SyncDirection::Send;
    self.ids +=
      if send { round.have.len() } else { 0 } + if receive { round.need.len() } else { 0 };
    if self.ids > options.max_pending_ids {
      return Err(SyncError::Backpressure(options.max_pending_ids));
    }
    let mut have = round.have.into_iter();
    let mut need = round.need.into_iter();
    // Alternate directions within each round. The pool of running jobs is
    // shared by both lanes, including each retry of a capped receive batch.
    while (send && have.len() > 0) || (receive && need.len() > 0) {
      if send && let Some(id) = have.next() {
        self.jobs.push_back(Transfer::Send(id));
      }
      if receive && need.len() > 0 {
        self.jobs.push_back(Transfer::Receive(
          need.by_ref().take(options.batch_size).collect(),
        ));
      }
    }
    Ok(())
  }

  fn pop(&mut self) -> Option<Transfer> {
    let job = self.jobs.pop_front()?;
    self.ids -= match &job {
      Transfer::Send(_) => 1,
      Transfer::Receive(ids) => ids.len(),
    };
    Some(job)
  }
}

struct SyncExecution<S: TypedRelaySocket> {
  relay: Relay<S>,
  store: SyncStore,
  filter: Filter,
  options: RelaySyncOptions,
  from: String,
  phases: SharedAuthPhases<RelayClientError<S::ParentEvent>>,
}

type TransferStream<P> = BoxStream<Result<SyncMessage<P>, SyncError<P>>>;
type SyncOperation<P> = OperationSpec<SyncMessage<P>, SyncError<P>, ()>;

impl<S: TypedRelaySocket> SyncExecution<S> {
  fn auth(&self) -> AuthRetryConfig<RelayClientError<S::ParentEvent>> {
    AuthRetryConfig {
      auth: self.options.auth.clone(),
      phases: Some(self.phases.clone()),
      counter: None,
    }
  }

  fn send(self: Arc<Self>, id: String) -> TransferStream<S::ParentEvent> {
    Box::pin(try_stream! {
      // Fetch only after acquiring a slot. A queued event can be removed
      // between the inventory snapshot and this transfer.
      if let Some(event) = self.store.0.get_event(&id).await? {
        let mut operation = auth_retry(
          self.relay.event(event.clone()),
          &self.relay,
          ClientMessage::Event(event.clone()),
          self.auth(),
          |_| true,
        )
        .activate()
        .boxed();
        let from = self.from.clone();
        let message = match operation.next().await {
          Some(Ok(response)) if response.accepted => {
            self.store.0.mark_seen(&event.id, &from).await?;
            SyncMessage::Sent {
              from,
              event,
              response,
            }
          }
          Some(Ok(response)) => SyncMessage::SendFailed {
            from,
            event,
            error: SyncSendError::Rejected(response),
          },
          None => SyncMessage::SendFailed {
            from,
            event,
            error: SyncSendError::Empty,
          },
          Some(Err(error)) => {
            let error = error.into_error();
            if error.is_terminal_auth() {
              Err(SyncError::Relay(error.clone()))?;
            }
            let error = if matches!(error, RelayClientError::ReplyViewExhausted) {
              SyncSendError::Empty
            } else {
              SyncSendError::Publish(error)
            };
            SyncMessage::SendFailed { from, event, error }
          }
        };
        yield message;
      }
    })
  }

  fn receive_filter(&self, ids: &[String]) -> Filter {
    let mut filter = match &self.options.receive_filter {
      None => Filter::default(),
      Some(SyncReceiveFilter::Sync) => self.filter.clone(),
      Some(SyncReceiveFilter::Fields(fields)) => fields.clone(),
      Some(SyncReceiveFilter::Custom(build)) => build(&self.filter),
    };
    filter.ids = Some(ids.to_vec());
    filter.limit = None;
    filter
  }

  fn receive(self: Arc<Self>, mut ids: Vec<String>) -> TransferStream<S::ParentEvent> {
    Box::pin(try_stream! {
      let has_and = |filter: &Filter| filter.tags.keys().any(|key| key.starts_with('&'));
      let sync_and = has_and(&self.filter);
      loop {
        let id = next_subscription_id();
        let receive = self.receive_filter(&ids);
        let mut wire = receive.clone();
        wire.tags.retain(|key, _| !key.starts_with('&'));
        let filters = vec![wire];
        let request = self.relay.raw_messages(
          filters.clone(),
          crate::relay::RelayReqOptions { id: Some(id.clone()), ..Default::default() },
          crate::relay::protocol::RequestKind::Single,
        );
        let mut messages = auth_retry(
          request,
          &self.relay,
          ClientMessage::Req { id, filters },
          self.auth(),
          is_req_progress,
        )
        .activate()
        .boxed();
        let mut remaining: HashSet<_> = ids.iter().cloned().collect();
        while let Some(message) = messages.next().await {
          match message.map_err(|error| error.into_error())? {
            RelayReqMessage::Eose { .. } => break,
            RelayReqMessage::Open { .. } | RelayReqMessage::Closed { .. } => continue,
            RelayReqMessage::Event { event, .. } => {
              if !remaining.remove(&event.id)
                || (sync_and && !self.filter.matches(&event))
                || (has_and(&receive) && !receive.matches(&event))
              {
                continue;
              }
              let accepted = match self.store.0.as_writer() {
                Some(writer) => writer.add_from(event, &self.from).await?,
                None => Some(event),
              };
              if let Some(event) = accepted {
                yield SyncMessage::Received {
                  from: self.from.clone(),
                  event,
                };
              }
            }
          }
        }
        // A capped relay may stop before covering all requested ids.
        // Shrink the request monotonically and stop on an empty page.
        if remaining.is_empty() || remaining.len() == ids.len() {
          break;
        }
        ids.retain(|id| remaining.contains(id));
      }
    })
  }

  fn attempt(self: Arc<Self>) -> TransferStream<S::ParentEvent> {
    Box::pin(try_stream! {
      let inventory: Arc<[_]> = self.store.0.inventory(&self.filter).await?.into();
      let id = next_subscription_id();
      let interaction = self.relay.negentropy(
        SyncInventory::Pairs(inventory.clone()),
        self.filter.clone(),
        NegentropyOptions {
          id: Some(id.clone()),
          frame_size_limit: self.options.frame_size_limit,
          signal: None,
        },
      );
      let wire = ClientMessage::NegOpen {
        id,
        filter: build_wire_filter(&self.filter),
        message: String::new(),
      };
      let mut rounds = auth_retry(interaction, &self.relay, wire, self.auth(), |_| true)
        .activate()
        .boxed();
      let mut local_only = HashSet::new();
      let mut jobs = Queue::default();
      let mut running = FuturesUnordered::new();
      let mut negotiating = true;
      while negotiating || !jobs.jobs.is_empty() || !running.is_empty() {
        while running.len() < self.options.concurrency {
          let Some(job) = jobs.pop() else {
            break;
          };
          let task = match job {
            Transfer::Send(id) => self.clone().send(id),
            Transfer::Receive(ids) => self.clone().receive(ids),
          };
          running.push(task.into_future());
        }
        let next = tokio::select! {
          biased;
          next = rounds.next(), if negotiating => Either::Left(next),
          Some(next) = running.next(), if !running.is_empty() => Either::Right(next),
        };
        match next {
          Either::Left(next) => match next {
            Some(Ok(round)) => {
              local_only.extend(round.have.iter().cloned());
              jobs.push(&self.options, round)?;
            }
            Some(Err(error)) => Err(error.into_error())?,
            None => {
              negotiating = false;
              for page in inventory.chunks(500) {
                let shared = page.iter()
                  .filter(|pair| !local_only.contains(&pair.id))
                  .map(|pair| pair.id.as_str())
                  .collect::<Vec<_>>();
                if !shared.is_empty() {
                  self.store.0.mark_shared(&shared, &self.from).await?;
                }
              }
            }
          },
          Either::Right((item, rest)) => {
            if let Some(message) = item {
              let message = message?;
              running.push(rest.into_future());
              yield message;
            }
          }
        }
      }
    })
  }
}

impl<S: TypedRelaySocket> Relay<S> {
  pub fn sync(
    &self,
    store: impl Into<SyncStore>,
    filter: Filter,
    options: RelaySyncOptions,
  ) -> SyncOperation<S::ParentEvent> {
    if options.skip_exchange(&filter) {
      return empty_exchange();
    }
    let relay = self.clone();
    let store = store.into();
    OperationSpec::new(move || {
      if options.concurrency == 0 {
        return Err(SyncError::InvalidConcurrency);
      }
      if options.batch_size == 0 {
        return Err(SyncError::InvalidBatchSize);
      }
      let mut options = options.clone();
      options.auth.gate.get_or_insert_default();
      let signal = options.signal.clone().unwrap_or_default();
      let retry = options
        .retry_policy
        .unwrap_or_else(|| RetryPolicy::immediate(options.reconnect));
      let from = canonical(options.relay.as_deref().unwrap_or(relay.url()));
      let execution = Arc::new(SyncExecution {
        relay: relay.clone(),
        store: store.clone(),
        filter: filter.clone(),
        options,
        from,
        phases: SharedAuthPhases::default(),
      });
      let work = stream! {
        let mut retries = 0;
        'retry: loop {
          let mut transfers = execution.clone().attempt();
          while let Some(item) = transfers.next().await {
            match item {
              Ok(message) => {
                if retry.reset_on_success {
                  retries = 0;
                }
                yield Ok(message);
              }
              Err(error)
                if retries < retry.retries
                  && error
                    .client_error()
                    .is_some_and(RelayClientError::is_reconnectable) =>
              {
                drop(transfers);
                retries += 1;
                retry.wait(retries).await;
                continue 'retry;
              }
              Err(error) => {
                drop(transfers);
                yield Err(error);
                return;
              }
            }
          }
          break;
        }
      };
      Ok(((), Box::pin(work.take_until(signal.cancelled_owned()))))
    })
  }

  pub fn sync_observable(
    &self,
    store: impl Into<SyncStore>,
    filter: Filter,
    options: RelaySyncOptions,
  ) -> Rx<SyncMessage<S::ParentEvent>, SyncError<S::ParentEvent>> {
    if options.skip_exchange(&filter) {
      return rx::empty().with_error_type().into_cloneable_boxed();
    }
    rx::from_operation(self.sync(store, filter, options))
      .share()
      .into_cloneable_boxed()
  }
}
