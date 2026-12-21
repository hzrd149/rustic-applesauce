use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::{
  sync::Semaphore,
  time::{Instant, timeout_at},
};
use tokio_util::sync::CancellationToken;

use super::{CountScheduler, CountState, MAX_SAFE_INTEGER};
use crate::loaders::LoaderError;

const PREFIX: &str = "applesauce:counts:v1:";

#[async_trait]
pub trait CountCache: Send + Sync + 'static {
  async fn get(&self, key: &str) -> Result<Option<Value>, LoaderError>;
  async fn set(&self, key: &str, value: Value, ttl: Duration) -> Result<(), LoaderError>;
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CountCacheRecord {
  pub version: u8,
  pub policy: String,
  pub state: CountState,
  pub fresh_until: Option<u64>,
  pub retain_until: Option<u64>,
}

impl CountCacheRecord {
  fn parse(value: Value, policy: &str, now: u64) -> Option<Self> {
    let state = value.get("state")?;
    if state.get("failure").is_some() || !state.get("approximate").is_none_or(Value::is_boolean) {
      return None;
    }
    value.get("freshUntil")?;
    value.get("retainUntil")?;
    let record: Self = serde_json::from_value(value).ok()?;
    if record.version != 1
      || record.policy != policy
      || record.state.value? > MAX_SAFE_INTEGER
      || record.state.observed_at? > now
      || record.state.origin.is_none()
      || record.retain_until.is_some_and(|t| t <= now)
    {
      return None;
    }
    Some(record)
  }
}

pub(super) struct Stored {
  pub record: Option<CountCacheRecord>,
  pub write_key: String,
}

pub(super) struct Persistent {
  storage: Arc<dyn CountCache>,
  clock: CountScheduler,
  deadline: Duration,
  pending: Mutex<Option<CancellationToken>>,
  writes: Arc<Semaphore>,
}

impl Persistent {
  pub fn new(storage: Arc<dyn CountCache>, clock: CountScheduler, deadline: Duration) -> Self {
    Self {
      storage,
      clock,
      deadline,
      pending: Mutex::new(None),
      writes: Arc::new(Semaphore::new(4096)),
    }
  }

  // Reads wait for earlier writes but never queue behind other reads. Include
  // queue time in the deadline, so a failed cache cannot stall the network.
  fn run<T: Send + 'static, F: Future<Output = Result<T, LoaderError>> + Send + 'static>(
    &self,
    ordered: bool,
    work: F,
  ) -> impl Future<Output = Result<T, LoaderError>> + Send + use<T, F> {
    let mut pending = self.pending.lock();
    let previous = pending.clone();
    let release = ordered.then(|| {
      let token = CancellationToken::new();
      *pending = Some(token.clone());
      token.drop_guard()
    });
    let deadline = Instant::now() + self.deadline;
    async move {
      let _release = release;
      timeout_at(deadline, async {
        if let Some(previous) = previous {
          previous.cancelled().await;
        }
        // Tokio polls a ready inner future before checking its deadline.
        // Never start an expired write, even if the cache answers inline.
        if Instant::now() >= deadline {
          return Err(LoaderError::Timeout);
        }
        work.await
      })
      .await
      .map_err(|_| LoaderError::Timeout)?
    }
  }

  pub async fn read(
    &self,
    target: String,
    metric: String,
    policy: String,
  ) -> Result<Stored, LoaderError> {
    let cache = self.storage.clone();
    let clock = self.clock.clone();
    self
      .run(false, async move {
        let global = epoch(cache.get(&format!("{PREFIX}epoch")).await?)?;
        let local = epoch(cache.get(&format!("{PREFIX}target:{target}")).await?)?;
        let key = format!("{PREFIX}{}", json!([global, local, target, metric, policy]));
        let record = cache
          .get(&key)
          .await?
          .and_then(|v| CountCacheRecord::parse(v, &policy, clock.now_ms()));
        Ok(Stored {
          record,
          write_key: key,
        })
      })
      .await
  }

  pub fn write(
    &self,
    key: String,
    value: CountCacheRecord,
    failed: impl FnOnce() + Send + 'static,
  ) {
    let Ok(permit) = self.writes.clone().try_acquire_owned() else {
      failed();
      return;
    };
    let cache = self.storage.clone();
    let clock = self.clock.clone();
    let future = self.run(true, async move {
      let ttl = if let Some(until) = value.retain_until {
        let remaining = until.saturating_sub(clock.now_ms());
        if remaining == 0 {
          return Ok(());
        }
        Duration::from_millis(remaining)
      } else {
        Duration::ZERO
      };
      cache.set(&key, json!(value), ttl).await
    });
    tokio::spawn(async move {
      let _permit = permit;
      if future.await.is_err() {
        failed();
      }
    });
  }

  pub fn invalidate(
    &self,
    target: Option<&str>,
  ) -> impl Future<Output = Result<(), LoaderError>> + Send + use<> {
    let key = match target {
      Some(target) => format!("{PREFIX}target:{target}"),
      None => format!("{PREFIX}epoch"),
    };
    let token = hex::encode(rand::random::<[u8; 16]>());
    let cache = self.storage.clone();
    self.run(true, async move {
      cache.set(&key, Value::String(token), Duration::ZERO).await
    })
  }
}

fn epoch(value: Option<Value>) -> Result<String, LoaderError> {
  match value {
    None => Ok(String::new()),
    Some(Value::String(value)) => Ok(value),
    Some(_) => Err(LoaderError::Invalid("invalid count cache epoch")),
  }
}

#[cfg(test)]
mod tests;
