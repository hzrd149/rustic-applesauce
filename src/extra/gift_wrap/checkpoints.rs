use super::*;
use futures_util::StreamExt;
use indexmap::IndexMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use crate::{extra::messages::bounded_work, helpers::ContentError, signers::SignerError};
use GiftWrapFailureCode as Code;
use GiftWrapProcessingStatus as Status;
use GiftWrapRetry as Retry;
use GiftWrapStage as Stage;

pub(super) enum FailureReason {
  Processing(MessageError),
  ReaderTimeout,
}

fn millis(duration: Duration) -> u64 {
  duration.as_millis().min(u128::from(u64::MAX)) as u64
}
fn now() -> u64 {
  millis(
    SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .unwrap_or_default(),
  )
}

#[derive(Default)]
pub(super) struct Entry {
  attempts: u64,
  pub(super) rumor_id: Option<String>,
  pub(super) completed: bool,
  failure: Option<GiftWrapFailure>,
  due: Option<u64>,
  timer: Option<CancellationToken>,
  write: Option<oneshot::Receiver<()>>,
}

impl Entry {
  fn restore(record: GiftWrapProcessingRecord, policy: &GiftWrapRetryPolicy) -> Option<Self> {
    if record.version != 1 || !is_hex_key(&record.event_id) || record.attempts > MAX_SAFE_INTEGER {
      return None;
    }
    let mut entry = Self {
      attempts: record.attempts,
      rumor_id: record.rumor_id,
      ..Self::default()
    };
    match record.status {
      Status::Processing => {}
      Status::Completed => {
        if !is_hex_key(entry.rumor_id.as_deref()?) {
          return None;
        }
        entry.completed = true;
      }
      Status::Failed => {
        let saved = record.failure?;
        if saved.event_id != record.event_id
          || saved.attempts != record.attempts
          || saved.stage != record.stage
        {
          return None;
        }
        entry.failure = Some(GiftWrapFailure {
          event_id: saved.event_id,
          stage: saved.stage,
          code: saved.code,
          attempts: saved.attempts,
          cause: MessageError::Persisted(saved.message),
          retry: policy.limit(saved.retry, saved.attempts),
        });
        entry.due = record.retry_at;
      }
    }
    Some(entry)
  }

  pub(super) fn clear_timer(&mut self) {
    if let Some(timer) = self.timer.take() {
      timer.cancel();
    }
  }
  pub(super) fn begin(&mut self) {
    self.clear_timer();
    self.attempts = self.attempts.saturating_add(1);
  }
  pub(super) fn record(&self, id: &str, status: Status, stage: Stage) -> GiftWrapProcessingRecord {
    let mut record = GiftWrapProcessingRecord {
      version: 1,
      event_id: id.to_owned(),
      status,
      stage,
      attempts: self.attempts,
      rumor_id: self.rumor_id.clone(),
      failure: None,
      retry_at: None,
    };
    if status == Status::Failed {
      record.failure = self.failure.as_ref().map(|failure| GiftWrapSavedFailure {
        event_id: id.to_owned(),
        stage,
        code: failure.code,
        message: failure.cause.to_string(),
        attempts: failure.attempts,
        retry: failure.retry,
      });
      record.retry_at = self.due;
    }
    record
  }
  pub(super) fn complete(&mut self) {
    self.completed = true;
    self.failure = None;
    self.due = None;
    self.clear_timer();
  }
}

#[derive(Default)]
pub(super) struct Progress {
  entries: IndexMap<String, Entry>,
  resumed: bool,
}
impl Progress {
  pub(super) fn stored(&self, id: &str) -> (bool, Option<String>) {
    self
      .entries
      .get(id)
      .map(|entry| (entry.completed, entry.rumor_id.clone()))
      .unwrap_or_default()
  }
  pub(super) fn cancel_retry(&mut self, id: &str) {
    if let Some(entry) = self.entries.get_mut(id) {
      entry.clear_timer();
    }
  }
  pub(super) fn entry(&mut self, id: &str) -> &mut Entry {
    self.entries.entry(id.to_owned()).or_default()
  }
  pub(super) fn failure(&self, id: &str) -> Option<GiftWrapFailure> {
    self.entries.get(id)?.failure.clone()
  }
  pub(super) fn attempts(&self, id: &str) -> u64 {
    self.entries.get(id).map_or(1, |entry| entry.attempts)
  }
  pub(super) fn completed(&self, id: &str) -> bool {
    self.entries.get(id).is_some_and(|entry| entry.completed)
  }
  pub(super) fn failed_ids(&self) -> Vec<String> {
    self
      .entries
      .iter()
      .filter(|(_, entry)| entry.failure.is_some())
      .map(|(id, _)| id.clone())
      .collect()
  }
  pub(super) fn stop(&mut self) {
    self.resumed = false;
    for entry in self.entries.values_mut() {
      entry.clear_timer();
    }
  }
}

impl GiftWrapRetryPolicy {
  fn limit(&self, retry: Retry, attempts: u64) -> Retry {
    if retry == Retry::Automatic && attempts >= self.max_attempts {
      Retry::Manual
    } else {
      retry
    }
  }
  fn delay_ms(&self, attempts: u64) -> u64 {
    let base = u128::from(millis(self.delay));
    let exponent = attempts.saturating_sub(1).min(64);
    (base << exponent).min(u128::from(millis(self.max_delay))) as u64
  }
  fn classify_failure(
    &self,
    stage: Stage,
    reason: FailureReason,
    attempts: u64,
  ) -> (MessageError, Code, Retry) {
    let (error, reader_timeout) = match reason {
      FailureReason::Processing(error) => (error, false),
      FailureReason::ReaderTimeout => (MessageError::Timeout, true),
    };
    let (code, retry) = match (stage, &error) {
      // The reader can time out while a checkpoint is still pending. Its
      // deadline says nothing about whether that write will succeed.
      (Stage::Checkpoint, _) if !reader_timeout => (Code::PersistenceFailed, Retry::Automatic),
      (_, MessageError::Timeout) => (Code::Timeout, Retry::Automatic),
      (Stage::Storage, _) => (Code::StorageFailed, Retry::Automatic),
      (Stage::Envelope, _) => (Code::InvalidEnvelope, Retry::Never),
      (Stage::Rumor, _) => (Code::InvalidRumor, Retry::Never),
      (Stage::Seal, MessageError::InvalidGiftWrap(_)) => (Code::InvalidSeal, Retry::Never),
      (_, MessageError::SignerUnavailable) => (Code::SignerUnavailable, Retry::Manual),
      (_, MessageError::SignerMismatch) => (Code::SignerMismatch, Retry::Manual),
      (
        _,
        MessageError::Signer(SignerError::Rejected)
        | MessageError::Content(ContentError::Signer(SignerError::Rejected)),
      ) => (Code::SignerRejected, Retry::Manual),
      _ => {
        let custom = self.classify.as_ref().and_then(|classify| {
          std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| classify(&error))).ok()
        });
        match custom {
          Some(GiftWrapSignerFailure::Rejected) => (Code::SignerRejected, Retry::Manual),
          Some(GiftWrapSignerFailure::DecryptionFailed(retry)) => (Code::DecryptionFailed, retry),
          None => (Code::DecryptionFailed, Retry::Manual),
        }
      }
    };
    (error, code, self.limit(retry, attempts))
  }
}

impl Inbox {
  async fn restore(&self) -> Result<(), MessageError> {
    let Some(store) = &self.options.processing_store else {
      return Ok(());
    };
    let mut records = store.list();
    let mut progress = Progress::default();
    while let Some(row) = records.next().await {
      let row = row?;
      let id = row
        .get("eventId")
        .and_then(serde_json::Value::as_str)
        .filter(|id| is_hex_key(id))
        .map(str::to_owned);
      let entry = serde_json::from_value(row)
        .ok()
        .and_then(|record| Entry::restore(record, &self.options.retry_policy));
      if let (Some(id), Some(entry)) = (&id, entry) {
        progress.entries.insert(id.clone(), entry);
      } else {
        self.report(
          GiftWrapOperation::Persistence,
          MessageError::InvalidData,
          id.as_deref(),
        );
      }
    }
    // A failed page must never expose an incomplete snapshot.
    *self.progress.lock() = progress;
    self.changed();
    Ok(())
  }

  pub(super) async fn ready(self: &Arc<Self>) -> Result<(), MessageError> {
    let generation = self.control.context()?;
    let result = bounded_work(
      &generation,
      &self.control.destroyed,
      Some(self.options.timeout),
      self.restored.get_or_try_init(|| self.restore()),
    )
    .await;
    if let Err(error) = result {
      if !generation.is_cancelled() {
        self.report(GiftWrapOperation::Persistence, error.clone(), None);
      }
      return Err(error);
    }
    let failed = {
      let mut progress = self.progress.lock();
      if progress.resumed {
        return Ok(());
      }
      progress.resumed = true;
      progress.failed_ids()
    };
    for id in failed {
      self.schedule(&id, &generation);
    }
    Ok(())
  }

  pub(super) async fn checkpoint(
    &self,
    record: GiftWrapProcessingRecord,
  ) -> Result<(), MessageError> {
    let Some(store) = self.options.processing_store.clone() else {
      return Ok(());
    };
    // Keep write order even when the caller times out while the database is still busy.
    let (release, tail) = oneshot::channel();
    let previous = self
      .progress
      .lock()
      .entry(&record.event_id)
      .write
      .replace(tail);
    let task = tokio::spawn(async move {
      if let Some(previous) = previous {
        let _ = previous.await;
      }
      let result = store.set(record).await;
      let _ = release.send(());
      result
    });
    tokio::time::timeout(self.options.timeout, task)
      .await
      .map_err(|_| MessageError::Timeout)?
      .map_err(|_| MessageError::Storage)?
  }

  pub(super) async fn fail(
    self: &Arc<Self>,
    event: &Event,
    stage: Stage,
    reason: FailureReason,
    generation: &CancellationToken,
  ) {
    let id = &event.id;
    let policy = &self.options.retry_policy;
    let attempts = self.progress.lock().entry(id).attempts.max(1);
    let (cause, code, retry) = policy.classify_failure(stage, reason, attempts);
    let failure = GiftWrapFailure {
      event_id: id.clone(),
      stage,
      code,
      cause: cause.clone(),
      attempts,
      retry,
    };
    let record = {
      let mut progress = self.progress.lock();
      let entry = progress.entry(id);
      entry.attempts = attempts;
      entry.failure = Some(failure.clone());
      entry.due =
        (retry == Retry::Automatic).then(|| now().saturating_add(policy.delay_ms(attempts)));
      entry.record(id, Status::Failed, stage)
    };
    self.changed();
    if let Err(error) = self.checkpoint(record).await {
      self.report(GiftWrapOperation::Persistence, error, Some(id));
    }
    if generation.is_cancelled() || self.progress.lock().failure(id).as_ref() != Some(&failure) {
      return;
    }
    let operation = match stage {
      Stage::Checkpoint => GiftWrapOperation::Persistence,
      Stage::Storage => GiftWrapOperation::Storage,
      _ => GiftWrapOperation::Decrypt,
    };
    let _ = self.errors.clone().on_next(GiftWrapReceiverError {
      operation,
      error: cause,
      event_id: Some(id.clone()),
      failure: Some(failure.clone()),
    });
    let _ = self.results.clone().on_next(GiftWrapReadResult::Failed {
      event: event.clone(),
      failure,
    });
    self.schedule(id, generation);
  }

  pub(super) fn schedule(self: &Arc<Self>, id: &str, generation: &CancellationToken) {
    if self.envelope(id).is_none() {
      return;
    }
    let (delay, timer) = {
      let mut progress = self.progress.lock();
      let entry = progress.entry(id);
      if entry.timer.is_some()
        || !entry
          .failure
          .as_ref()
          .is_some_and(|failure| failure.retry == Retry::Automatic)
      {
        return;
      }
      let delay = entry
        .due
        .map(|due| due.saturating_sub(now()))
        .unwrap_or_else(|| self.options.retry_policy.delay_ms(entry.attempts));
      let timer = generation.child_token();
      entry.timer = Some(timer.clone());
      (Duration::from_millis(delay), timer)
    };
    let core = self.clone();
    let id = id.to_owned();
    let generation = generation.clone();
    tokio::spawn(async move {
      let wait = async {
        tokio::time::sleep(delay).await;
        // A retry can mature while all the reader slots belong to other
        // envelopes. Preserve its place until a reader releases capacity.
        let mut activity = core.activity.subscribe();
        loop {
          let busy = {
            let active = core.processing.lock();
            active.contains_key(&id) || active.len() >= core.options.max_queued
          };
          if !busy {
            break;
          }
          let _ = activity.changed().await;
        }
        Ok(())
      };
      if bounded_work(&generation, &timer, None, wait).await.is_err() {
        return;
      }
      core.progress.lock().entry(&id).timer = None;
      if let Some(event) = core.envelope(&id) {
        let _ = core.read(event, true, &generation, &timer).await;
      }
    });
  }
}
