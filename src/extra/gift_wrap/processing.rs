use super::*;
use futures_util::{
  FutureExt,
  future::{BoxFuture, Shared},
};
use std::sync::{
  Weak,
  atomic::{AtomicUsize, Ordering},
};
use tokio::sync::Mutex as AsyncMutex;
use tokio_util::sync::CancellationToken;

use crate::{
  common::helpers::{
    get_gift_wrap_cached_rumor, get_gift_wrap_seal, get_seal_rumor, link_gift_wrap,
  },
  extra::messages::bounded_work,
  helpers::{
    is_encrypted_content_unlocked, notify_event_update, restore_encrypted_content,
    save_encrypted_content, unlock_encrypted_content,
  },
};
use GiftWrapProcessingStatus as Status;
use GiftWrapStage as Stage;

type Outcome = Result<Option<Event>, MessageError>;

pub(super) struct Work {
  readers: AtomicUsize,
  signer: bool,
  attempt: Arc<Attempt>,
  result: Shared<BoxFuture<'static, Outcome>>,
}

impl Work {
  pub(super) fn stage(&self) -> Stage {
    *self.attempt.stage.lock()
  }

  pub(super) fn active(&self) -> bool {
    self.readers.load(Ordering::Acquire) > 0 && !self.attempt.cancelled.is_cancelled()
  }
}

struct Attempt {
  stage: Mutex<Stage>,
  cancelled: CancellationToken,
}

struct Reader {
  core: Arc<Inbox>,
  id: String,
  work: Arc<Work>,
}

impl Drop for Reader {
  fn drop(&mut self) {
    let mut processing = self.core.processing.lock();
    if self.work.readers.fetch_sub(1, Ordering::AcqRel) == 1 {
      self.work.attempt.cancelled.cancel();
      if processing
        .get(&self.id)
        .is_some_and(|active| Arc::ptr_eq(active, &self.work))
      {
        processing.remove(&self.id);
      }
    }
    drop(processing);
    self.core.changed();
  }
}

type Layer = AsyncMutex<Option<CachedEvent>>;

#[derive(Default)]
pub(super) struct Layers(Mutex<HashMap<String, Weak<Layer>>>);

impl Layers {
  fn claim(&self, id: &str) -> Arc<Layer> {
    let mut layers = self.0.lock();
    if let Some(layer) = layers.get(id).and_then(Weak::upgrade) {
      return layer;
    }
    layers.retain(|_, layer| layer.strong_count() > 0);
    let layer = Arc::new(Layer::default());
    layers.insert(id.to_owned(), Arc::downgrade(&layer));
    layer
  }
}

impl Inbox {
  fn save_outer(&self, event: &CachedEvent) {
    if event.kind == 1059 {
      self.options.event_store.update_cached_event(event.clone());
    }
  }

  async fn cache_result<T>(
    &self,
    id: &str,
    future: impl Future<Output = Result<T, crate::helpers::ContentError>>,
  ) {
    let result = tokio::time::timeout(self.options.timeout, future).await;
    let error = match result {
      Ok(Ok(_)) => return,
      Ok(Err(error)) => MessageError::from(error),
      Err(_) => MessageError::Timeout,
    };
    self.report(GiftWrapOperation::Cache, error, Some(id));
  }

  async fn layer(
    self: &Arc<Self>,
    event: &mut CachedEvent,
    signer: bool,
    attempt: &Attempt,
  ) -> Result<bool, MessageError> {
    if is_encrypted_content_unlocked(event) {
      return Ok(true);
    }
    // Concurrent wraps can refer to the very same signed seal. A weak entry
    // shares plaintext only while the readers of that layer are alive.
    let mut shared = self.layers.claim(&event.id).lock_owned().await;
    if let Some(ready) = shared.as_ref() {
      *event = ready.clone();
      return Ok(true);
    }
    if let Some(cache) = &self.options.decryption_cache {
      let id = event.id.clone();
      self
        .cache_result(&id, restore_encrypted_content(event, cache.as_ref()))
        .await;
      if is_encrypted_content_unlocked(event) {
        self.save_outer(event);
        *shared = Some(event.clone());
        return Ok(true);
      }
    }
    if !signer {
      return Ok(false);
    }
    let signer = self
      .options
      .signer
      .clone()
      .filter(|signer| signer.supports_nip44())
      .ok_or(MessageError::SignerUnavailable)?;
    let permit = self
      .permits
      .clone()
      .acquire_owned()
      .await
      .expect("receiver permits never close");
    let core = self.clone();
    let mut layer = event.clone();
    let signal = attempt.cancelled.clone();
    // Only the physical signer call owns its permit. Dropping the last reader
    // may abandon the next layer but cannot free a slot still in use.
    *event = tokio::spawn(async move {
      if signer.get_public_key().await? != core.options.pubkey {
        return Err(MessageError::SignerMismatch);
      }
      if signal.is_cancelled() {
        return Err(MessageError::Cancelled);
      }
      let peer = layer.pubkey.clone();
      unlock_encrypted_content(&mut layer, &peer, signer.as_ref()).await?;
      drop(permit);
      core.save_outer(&layer);
      *shared = Some(layer.clone());
      if let Some(cache) = &core.options.decryption_cache {
        core
          .cache_result(&layer.id, save_encrypted_content(&layer, cache.as_ref()))
          .await;
      }
      Ok(layer)
    })
    .await
    .map_err(|_| MessageError::SignerUnavailable)??;
    Ok(true)
  }

  async fn save_progress(
    &self,
    id: &str,
    attempt: &Attempt,
    stage: Stage,
  ) -> Result<(), MessageError> {
    *attempt.stage.lock() = Stage::Checkpoint;
    let record = self
      .progress
      .lock()
      .entry(id)
      .record(id, Status::Processing, stage);
    self.checkpoint(record).await
  }

  async fn open(
    self: &Arc<Self>,
    event: &Event,
    signer: bool,
    attempt: &Attempt,
  ) -> Result<Option<CachedEvent>, MessageError> {
    *attempt.stage.lock() = Stage::Envelope;
    self.validate(event)?;
    let mut outer = self
      .options
      .event_store
      .get_cached_event(&event.id)
      .unwrap_or_else(|| CachedEvent::new(event.clone()));
    if let Some(rumor) = get_gift_wrap_cached_rumor(&outer) {
      return Ok(Some(rumor));
    }
    *attempt.stage.lock() = Stage::Wrap;
    if !self.layer(&mut outer, signer, attempt).await? {
      return Ok(None);
    }
    if signer {
      self.save_progress(&event.id, attempt, Stage::Seal).await?;
    }
    *attempt.stage.lock() = Stage::Seal;
    let mut seal =
      get_gift_wrap_seal(&outer).ok_or(MessageError::InvalidGiftWrap("invalid seal"))?;
    if !self.layer(&mut seal, signer, attempt).await? {
      return Ok(None);
    }
    *attempt.stage.lock() = Stage::Rumor;
    let mut rumor = get_seal_rumor(&seal).ok_or(MessageError::InvalidGiftWrap("invalid rumor"))?;
    link_gift_wrap(&mut outer, &mut seal, &mut rumor);
    notify_event_update(&outer);
    self.options.event_store.update_cached_event(outer);
    Ok(Some(rumor))
  }

  async fn process(
    self: &Arc<Self>,
    event: &Event,
    signer: bool,
    attempt: &Attempt,
    started: &mut bool,
  ) -> Outcome {
    let id = &event.id;
    let (completed, stored_id) = self.progress.lock().stored(id);
    if completed {
      // A completed checkpoint is independent of plaintext in this process.
      // Only an explicit reader repairs a destination pruned by the application.
      let _ = self.open(event, false, attempt).await;
      if !signer {
        return Ok(None);
      }
      if let Some(rumor) = self
        .rumor(stored_id.as_deref().expect("completed rumor id"))
        .await?
      {
        return Ok(Some(rumor));
      }
      let mut progress = self.progress.lock();
      let entry = progress.entry(id);
      entry.completed = false;
      entry.rumor_id = None;
    }
    if signer {
      *started = true;
      self.progress.lock().entry(id).begin();
      self.save_progress(id, attempt, Stage::Wrap).await?;
    }
    *attempt.stage.lock() = Stage::Storage;
    let stored = match stored_id.filter(|_| !completed) {
      Some(id) => self.rumor(&id).await?,
      None => None,
    };
    let opened = if stored.is_some() {
      None
    } else {
      self.open(event, signer, attempt).await?
    };
    if stored.is_none() && opened.is_none() {
      return Ok(None);
    }
    // A passive miss leaves both the durable record and the attempt budget intact.
    if !*started {
      *started = true;
      self.progress.lock().entry(id).begin();
      self.save_progress(id, attempt, Stage::Wrap).await?;
    }
    let rumor = if let Some(rumor) = opened {
      self.save_progress(id, attempt, Stage::Storage).await?;
      *attempt.stage.lock() = Stage::Storage;
      self.store(rumor.clone()).await?;
      self.progress.lock().entry(id).rumor_id = Some(rumor.id.clone());
      rumor.into_event()
    } else {
      stored.expect("opened or already stored")
    };
    *attempt.stage.lock() = Stage::Checkpoint;
    let record = self
      .progress
      .lock()
      .entry(id)
      .record(id, Status::Completed, Stage::Checkpoint);
    self.checkpoint(record).await?;
    self.progress.lock().entry(id).complete();
    let _ = self.results.clone().on_next(GiftWrapReadResult::Success {
      event: event.clone(),
      rumor: rumor.clone(),
    });
    Ok(Some(rumor))
  }

  fn reader(
    self: &Arc<Self>,
    event: &Event,
    signer: bool,
    generation: &CancellationToken,
  ) -> Result<Reader, MessageError> {
    let mut active = self.processing.lock();
    active.retain(|_, work| work.active());
    if !active.contains_key(&event.id) && active.len() >= self.options.max_queued {
      return Err(MessageError::Busy);
    }
    let work = active
      .entry(event.id.clone())
      .or_insert_with(|| {
        let attempt = Arc::new(Attempt {
          stage: Mutex::new(Stage::Envelope),
          cancelled: generation.child_token(),
        });
        let task = attempt.clone();
        let generation = generation.clone();
        let core = self.clone();
        let event = event.clone();
        let result = async move {
          let mut started = false;
          let result = core.process(&event, signer, &task, &mut started).await;
          if let Err(error) = &result
            && !generation.is_cancelled()
          {
            if !started {
              core.progress.lock().entry(&event.id).begin();
            }
            let stage = *task.stage.lock();
            core
              .fail(
                &event,
                stage,
                FailureReason::Processing(error.clone()),
                &generation,
              )
              .await;
          }
          result
        }
        .boxed()
        .shared();
        Arc::new(Work {
          readers: AtomicUsize::new(0),
          signer,
          attempt,
          result,
        })
      })
      .clone();
    work.readers.fetch_add(1, Ordering::AcqRel);
    drop(active);
    self.changed();
    Ok(Reader {
      core: self.clone(),
      id: event.id.clone(),
      work,
    })
  }

  pub(super) async fn read(
    self: &Arc<Self>,
    event: Event,
    signer: bool,
    generation: &CancellationToken,
    signal: &CancellationToken,
  ) -> Outcome {
    loop {
      let reader = self.reader(&event, signer, generation)?;
      let work = &reader.work;
      let result = bounded_work(
        generation,
        signal,
        Some(self.options.decryption_timeout),
        work.result.clone(),
      )
      .await;
      if result == Err(MessageError::Timeout)
        && work.result.peek().is_none()
        && work.readers.load(Ordering::Acquire) == 1
      {
        let stage = work.stage();
        drop(reader);
        self
          .fail(&event, stage, FailureReason::ReaderTimeout, generation)
          .await;
        return Err(MessageError::Timeout);
      }
      if signer && !work.signer && matches!(result, Ok(None)) {
        // A passive reader can still be parked on the completed shared future.
        // Detach it without waiting for that reader to be polled again.
        let mut active = self.processing.lock();
        if active
          .get(&event.id)
          .is_some_and(|current| Arc::ptr_eq(current, work))
        {
          active.remove(&event.id);
        }
        drop(active);
        drop(reader);
        continue;
      }
      return result;
    }
  }
}
impl Inbox {
  pub(super) async fn restore_plaintext(
    self: &Arc<Self>,
    event: &Event,
    generation: &CancellationToken,
  ) -> bool {
    let attempt = Attempt {
      stage: Mutex::new(Stage::Envelope),
      cancelled: generation.child_token(),
    };
    matches!(self.open(event, false, &attempt).await, Ok(Some(_)))
  }
}
