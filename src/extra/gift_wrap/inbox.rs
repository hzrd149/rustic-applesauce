use super::*;
use futures_util::{
  FutureExt, StreamExt,
  stream::{self, FuturesUnordered},
};
use std::collections::{HashSet, VecDeque};
use tokio_util::sync::CancellationToken;

use crate::{
  extra::messages::{bounded_work, until_cancelled},
  store::StoreChange,
  streams::{BoxStream, StreamError},
};
type Changes = BoxStream<Result<StoreChange, StreamError>>;
type ResultStream = BoxStream<Result<GiftWrapReadResult, MessageError>>;

fn subscribe_changes(core: &Inbox) -> Changes {
  // The bridge subscribes on first poll. Preserve any change that races the snapshot.
  rx::primed(core.options.event_store.changes())
}

pub(super) struct Candidates {
  changes: Changes,
  ids: VecDeque<String>,
  reserved: HashSet<String>,
}

impl Candidates {
  fn new(core: &Inbox) -> Self {
    let changes = subscribe_changes(core);
    let ids = core.loaded().into_iter().map(|event| event.id).collect();
    Self {
      changes,
      ids,
      reserved: HashSet::new(),
    }
  }
  fn next(&mut self, core: &Inbox) -> (Option<String>, u64) {
    let mut lagged = 0u64;
    // Pulls drain only intervening changes. A bounded-stream gap forces a fresh snapshot.
    while let Some(Some(change)) = self.changes.next().now_or_never() {
      match change {
        Ok(StoreChange::Insert(event)) if core.options.filter.matches(&event) => {
          self.ids.push_back(event.id)
        }
        Ok(StoreChange::Remove(event)) => self.ids.retain(|id| id != &event.id),
        Ok(_) => {}
        Err(StreamError::Lagged { missed }) => {
          lagged = lagged.saturating_add(missed);
          self.ids = core.loaded().into_iter().map(|event| event.id).collect();
        }
      }
    }
    for _ in 0..self.ids.len() {
      let id = self.ids.pop_front().expect("remaining candidate");
      let progress = core.progress.lock();
      if progress.completed(&id) || progress.failure(&id).is_some() {
        continue;
      }
      drop(progress);
      if core.processing.lock().contains_key(&id) || self.reserved.contains(&id) {
        self.ids.push_back(id);
      } else {
        self.reserved.insert(id.clone());
        return (Some(id), lagged);
      }
    }
    (None, lagged)
  }
}

struct Reservation {
  id: String,
  core: Arc<Inbox>,
  consumed: bool,
}

impl Drop for Reservation {
  fn drop(&mut self) {
    if let Some(candidates) = self.core.candidates.lock().as_mut() {
      candidates.reserved.remove(&self.id);
      if !self.consumed {
        candidates.ids.push_front(self.id.clone());
      }
    }
  }
}

struct Queue {
  backlog: VecDeque<String>,
  arrivals: VecDeque<String>,
  pending: HashSet<String>,
  visited: HashMap<String, Option<(String, bool)>>,
  prefer_new: bool,
}

impl Queue {
  fn snapshot(core: &Inbox) -> Self {
    let backlog = core
      .loaded()
      .into_iter()
      .map(|event| event.id)
      .collect::<VecDeque<_>>();
    let pending = backlog.iter().cloned().collect();
    Self {
      backlog,
      arrivals: VecDeque::new(),
      pending,
      visited: HashMap::new(),
      prefer_new: false,
    }
  }

  fn push(&mut self, id: String, limit: usize) {
    if self.pending.insert(id.clone()) {
      if self.arrivals.len() < limit {
        self.arrivals.push_back(id);
      } else {
        self.backlog.push_back(id);
      }
    }
  }
  fn remove(&mut self, id: &str) {
    self.visited.remove(id);
    if self.pending.remove(id) {
      self.backlog.retain(|candidate| candidate != id);
      self.arrivals.retain(|candidate| candidate != id);
    }
  }

  fn next_ready(&mut self, core: &Inbox) -> Option<Event> {
    let mut remaining = self.pending.len();
    while let Some(id) = self.pop() {
      remaining -= 1;
      if core.processing.lock().contains_key(&id) {
        // A plaintext update can race an earlier cache miss. Keep that update
        // queued until the original reader has released its snapshot.
        self.push(id, core.options.max_queued);
      } else if let Some(event) = core.envelope(&id) {
        self.visited.insert(id, core.visible_layers(&event.id));
        return Some(event);
      }
      if remaining == 0 {
        break;
      }
    }
    None
  }
  fn pop(&mut self) -> Option<String> {
    let id = if self.prefer_new && !self.arrivals.is_empty() {
      self.arrivals.pop_front()
    } else {
      self
        .backlog
        .pop_front()
        .or_else(|| self.arrivals.pop_front())
    }?;
    self.prefer_new = !self.prefer_new;
    self.pending.remove(&id);
    Some(id)
  }
}

enum Step {
  Mode,
  Change(Option<Result<StoreChange, StreamError>>),
  Worker(Option<String>),
  Activity,
}

impl Inbox {
  // Remember only the visible seal identity and whether its rumor validates.
  // Metadata-only updates must not keep re-reading plaintext from the cache.
  fn visible_layers(&self, id: &str) -> Option<(String, bool)> {
    let outer = self.options.event_store.get_cached_event(id)?;
    let seal = crate::common::helpers::get_gift_wrap_seal(&outer)?;
    Some((
      seal.id.clone(),
      crate::common::helpers::is_seal_unlocked(&seal),
    ))
  }

  async fn background_read(
    self: Arc<Self>,
    event: Event,
    auto: bool,
    generation: CancellationToken,
  ) -> Option<String> {
    let (done, failure) = {
      let progress = self.progress.lock();
      (progress.completed(&event.id), progress.failure(&event.id))
    };
    let signer = auto && !done && failure.is_none();
    if let Some(failure) = failure {
      self.schedule(&event.id, &generation);
      let unlocked = self.restore_plaintext(&event, &generation).await;
      if !unlocked || !matches!(failure.stage, GiftWrapStage::Wrap | GiftWrapStage::Seal) {
        return None;
      }
    }
    let id = event.id.clone();
    if let Err(error) = self.read(event, signer, &generation, &generation).await {
      if error == MessageError::Busy {
        return Some(id);
      }
      if !generation.is_cancelled() && self.progress.lock().failure(&id).is_none() {
        self.report(GiftWrapOperation::Decrypt, error, Some(&id));
      }
    }
    None
  }

  fn queue_change(self: &Arc<Self>, queue: &mut Queue, change: Result<StoreChange, StreamError>) {
    match change {
      Ok(StoreChange::Remove(event)) => {
        queue.remove(&event.id);
        self.progress.lock().cancel_retry(&event.id);
        self.changed();
      }
      Ok(StoreChange::Insert(event) | StoreChange::Update(event)) => {
        if !self.options.filter.matches(&event) {
          return;
        }
        let visible = self.visible_layers(&event.id);
        if queue.visited.get(&event.id) == Some(&visible)
          || (self.progress.lock().completed(&event.id) && matches!(visible, Some((_, true))))
        {
          return;
        }
        queue.push(event.id, self.options.max_queued);
      }
      Err(StreamError::Lagged { missed }) => {
        self.report(GiftWrapOperation::Read, MessageError::Lagged(missed), None);
        *queue = Queue::snapshot(self);
      }
    }
  }

  async fn pump(self: Arc<Self>, generation: CancellationToken) -> Result<(), MessageError> {
    self.ready().await?;
    let limit = self.options.max_queued;
    let concurrency = self
      .options
      .processing_concurrency
      .unwrap_or(self.options.decryption_concurrency)
      .min(limit);
    let mut changes = subscribe_changes(&self);
    let mut auto = self.control.auto.subscribe();
    let mut activity = self.activity.subscribe();
    let mut queue = Queue::snapshot(&self);
    let mut workers = FuturesUnordered::new();
    loop {
      while workers.len() < concurrency && self.processing.lock().len() < limit {
        let Some(event) = queue.next_ready(&self) else {
          break;
        };
        workers.push(
          self
            .clone()
            .background_read(event, *auto.borrow(), generation.clone()),
        );
      }
      let step = tokio::select! {
        biased;
        _=auto.changed()=>Step::Mode,
        change=changes.next()=>Step::Change(change),
        id=workers.next(), if !workers.is_empty()=>Step::Worker(id.flatten()),
        _=activity.changed()=>Step::Activity,
      };
      match step {
        Step::Mode => {
          workers.clear();
          queue = Queue::snapshot(&self);
        }
        Step::Change(None) => return Ok(()),
        Step::Change(Some(change)) => self.queue_change(&mut queue, change),
        Step::Worker(Some(id)) => queue.push(id, limit),
        Step::Worker(None) | Step::Activity => {}
      }
    }
  }

  pub(super) fn receive(self: &Arc<Self>) -> Rx<GiftWrapReadResult, MessageError> {
    let core = self.clone();
    rx::defer(move || {
      let generation = match core.control.context() {
        Ok(token) => token,
        Err(error) => return rx::throw_error(error),
      };
      let processor = core.clone();
      let token = generation.clone();
      let running = rx::try_cold(move || stream::once(processor.clone().pump(token.clone())))
        .filter_map(|_| None);
      let source = core
        .results
        .clone()
        .with_error_type()
        .merge(running)
        .into_cloneable_boxed();
      until_cancelled(source, generation)
    })
    .share()
    .into_cloneable_boxed()
  }

  async fn prepare(
    self: &Arc<Self>,
    signal: &CancellationToken,
  ) -> Result<CancellationToken, MessageError> {
    let generation = self.control.context()?;
    bounded_work(&generation, signal, None, self.ready()).await?;
    Ok(generation)
  }

  async fn explicit(
    self: &Arc<Self>,
    event: &Event,
    generation: &CancellationToken,
    signal: &CancellationToken,
  ) -> Result<Event, MessageError> {
    let event = match self.ingest(event.clone()) {
      Ok(event) => event,
      Err(error) => {
        self.progress.lock().entry(&event.id).begin();
        self
          .fail(
            event,
            GiftWrapStage::Envelope,
            FailureReason::Processing(error.clone()),
            generation,
          )
          .await;
        return Err(error);
      }
    };
    self
      .read(event, true, generation, signal)
      .await?
      .ok_or(MessageError::InvalidData)
  }

  async fn outcome(
    self: &Arc<Self>,
    event: Event,
    generation: &CancellationToken,
    signal: &CancellationToken,
  ) -> Result<GiftWrapReadResult, MessageError> {
    match self.explicit(&event, generation, signal).await {
      Ok(rumor) => Ok(GiftWrapReadResult::Success { event, rumor }),
      Err(error) if generation.is_cancelled() || signal.is_cancelled() => Err(error),
      Err(cause) => {
        let recorded = self
          .progress
          .lock()
          .failure(&event.id)
          .filter(|failure| failure.cause == cause);
        let failure = recorded.unwrap_or_else(|| GiftWrapFailure {
          event_id: event.id.clone(),
          stage: self
            .processing
            .lock()
            .get(&event.id)
            .map_or(GiftWrapStage::Envelope, |work| work.stage()),
          attempts: self.progress.lock().attempts(&event.id),
          retry: GiftWrapRetry::Manual,
          code: if cause == MessageError::Timeout {
            GiftWrapFailureCode::Timeout
          } else {
            GiftWrapFailureCode::DecryptionFailed
          },
          cause,
        });
        Ok(GiftWrapReadResult::Failed { event, failure })
      }
    }
  }
}

impl GiftWrapReceiver {
  pub async fn unlock(
    &self,
    event: Option<&Event>,
    options: GiftWrapOperationOptions,
  ) -> Result<Option<Event>, MessageError> {
    let core = self.core();
    let signal = &options.signal;
    let generation = core.prepare(signal).await?;
    if let Some(event) = event {
      return core.explicit(event, &generation, signal).await.map(Some);
    }
    let concurrency = core
      .options
      .decryption_concurrency
      .min(core.options.max_queued);
    let bulk = stream::iter(core.loaded()).for_each_concurrent(concurrency, |event| {
      let generation = &generation;
      async move {
        if core.progress.lock().failure(&event.id).is_none() {
          let _ = core.explicit(&event, generation, signal).await;
        }
      }
    });
    bounded_work(&generation, signal, None, async {
      bulk.await;
      Ok(None)
    })
    .await
  }

  pub async fn read_next(
    &self,
    options: GiftWrapOperationOptions,
  ) -> Result<Option<GiftWrapReadResult>, MessageError> {
    let core = self.core();
    let generation = core.prepare(&options.signal).await?;
    loop {
      let (id, lagged) = core
        .candidates
        .lock()
        .get_or_insert_with(|| Candidates::new(core))
        .next(core);
      if lagged != 0 {
        core.report(GiftWrapOperation::Read, MessageError::Lagged(lagged), None);
      }
      let Some(id) = id else {
        return Ok(None);
      };
      let mut reservation = Reservation {
        id,
        core: core.clone(),
        consumed: false,
      };
      let Some(event) = core.envelope(&reservation.id) else {
        reservation.consumed = true;
        continue;
      };
      let result = core.outcome(event, &generation, &options.signal).await?;
      // An admission failure or an individual reader timeout has no durable
      // outcome. A later pull still needs the candidate.
      let progress = core.progress.lock();
      reservation.consumed =
        progress.completed(&reservation.id) || progress.failure(&reservation.id).is_some();
      return Ok(Some(result));
    }
  }

  pub async fn retry(
    &self,
    id: &str,
    options: GiftWrapOperationOptions,
  ) -> Result<GiftWrapReadResult, MessageError> {
    let core = self.core();
    let generation = core.prepare(&options.signal).await?;
    let event = core.envelope(id).ok_or(MessageError::NotLoaded)?;
    core.progress.lock().cancel_retry(id);
    core.outcome(event, &generation, &options.signal).await
  }

  pub fn retry_failed(&self, options: GiftWrapOperationOptions) -> ResultStream {
    let receiver = self.clone();
    Box::pin(async_stream::try_stream! {
      receiver.core().prepare(&options.signal).await?;
      let ids=receiver.core().progress.lock().failed_ids();
      for id in ids {
        if receiver.core().progress.lock().failure(&id).is_some() && receiver.core().envelope(&id).is_some(){
          yield receiver.retry(&id,options.clone()).await?;
        }
      }
    })
  }
  pub fn read_inbox(&self, options: GiftWrapOperationOptions) -> ResultStream {
    let receiver = self.clone();
    Box::pin(async_stream::try_stream! {
      while let Some(result)=receiver.read_next(options.clone()).await?{
        yield result;
      }
    })
  }
}
