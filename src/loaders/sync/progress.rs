use std::sync::{Arc, Weak};
use std::time::Duration;

use futures_util::StreamExt;
use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::time::Instant;

use super::{LoadStream, LoaderError, SyncMethodOptions, progress_timeout};
use crate::relay::protocol::{AuthPhaseGate, AuthPhaseGuard};

#[derive(Default)]
struct Phases {
  generation: u64,
  pending: usize,
  guard: Option<AuthPhaseGuard>,
  until: Option<Instant>,
}

impl Phases {
  fn clear(&mut self) {
    self.guard = None;
    self.pending = 0;
    self.until = None;
    self.generation = self.generation.wrapping_add(1);
  }

  fn expire(&mut self, now: Instant) {
    // Another challenge can begin after the sleep wakes but before the
    // monitor acquires the lock. Only expire the current deadline.
    if self.until.is_some_and(|until| until <= now) {
      self.clear();
    }
  }
}

// A relay can ask for auth more than once. All unresolved handlers share
// one pause. Its final post-handler timeout is the last one to expire.
pub(super) struct Progress {
  gate: AuthPhaseGate,
  auth_timeout: Option<Duration>,
  phases: Mutex<Phases>,
  changed: Notify,
}

struct Handler {
  owner: Weak<Progress>,
  generation: u64,
}

impl Drop for Handler {
  fn drop(&mut self) {
    if let Some(owner) = self.owner.upgrade() {
      let mut phases = owner.phases.lock();
      if phases.generation == self.generation {
        phases.pending -= 1;
        if phases.pending == 0 {
          phases.until = owner
            .auth_timeout
            .and_then(|timeout| Instant::now().checked_add(timeout));
          owner.changed.notify_one();
        }
      }
    }
  }
}

impl Progress {
  pub(super) fn install(options: &mut SyncMethodOptions) -> Arc<Self> {
    let auth = &mut options.auth;
    let owner = Arc::new(Self {
      gate: auth.gate.get_or_insert_default().clone(),
      auth_timeout: auth.auth_timeout,
      phases: Mutex::default(),
      changed: Notify::new(),
    });
    let parent = auth.on_auth_required.take();
    let weak = Arc::downgrade(&owner);
    auth.on_auth_required = Some(Arc::new(move |context| {
      let phase = weak.upgrade().map(|owner| {
        let mut phases = owner.phases.lock();
        phases.pending += 1;
        phases.guard.get_or_insert_with(|| owner.gate.enter());
        phases.until = None;
        owner.changed.notify_one();
        Handler {
          owner: weak.clone(),
          generation: phases.generation,
        }
      });
      let callback = parent.as_ref().map(|handler| handler(context));
      Box::pin(async move {
        let _phase = phase;
        match callback {
          Some(task) => task.await,
          None => Ok(()),
        }
      })
    }));
    owner
  }

  pub(super) fn close_auth(&self) {
    let mut phases = self.phases.lock();
    if phases.guard.is_some() {
      phases.clear();
      self.changed.notify_one();
    }
  }

  async fn wait(&self, remaining: Duration) {
    let watchdog = self.gate.sleep(remaining);
    tokio::pin!(watchdog);
    loop {
      let until = self.phases.lock().until;
      tokio::select! {
        () = &mut watchdog => return,
        () = self.changed.notified() => {},
        () = async {
          tokio::time::sleep_until(until.expect("pending auth deadline")).await
        }, if until.is_some() => {
          self.phases.lock().expire(Instant::now());
        }
      }
    }
  }
}

pub(super) fn monitor<T: Send + 'static>(
  mut source: LoadStream<T>,
  progress: Arc<Progress>,
  timeout: Option<Duration>,
  first: Option<Duration>,
) -> LoadStream<T> {
  Box::pin(async_stream::try_stream! {
    let Some(timeout) = progress_timeout(timeout)? else {
      while let Some(item) = source.next().await {
        yield item?;
      }
      return;
    };
    let initial = first.unwrap_or(timeout);
    let mut deadline = progress
      .gate
      .now()
      .checked_add(initial)
      .ok_or(LoaderError::Invalid("first_timeout"))?;
    let timer = progress.wait(initial);
    tokio::pin!(timer);
    loop {
      // Only move the logical deadline on progress. Even a large burst of
      // frames cannot allocate another timer until the previous one wakes.
      let item = tokio::select! {
        biased;
        value = source.next() => value,
        () = &mut timer => {
          let remaining = deadline.saturating_duration_since(progress.gate.now());
          if remaining.is_zero() {
            Some(Err(LoaderError::Timeout))
          } else {
            timer.set(progress.wait(remaining));
            continue;
          }
        }
      };
      let Some(item) = item else {
        break;
      };
      let value = item?;
      deadline = progress.gate.now() + timeout;
      progress.close_auth();
      yield value;
    }
  })
}

#[cfg(test)]
mod tests {
  use super::*;

  #[tokio::test(start_paused = true)]
  async fn a_stale_auth_deadline_cannot_close_a_newer_challenge() {
    let gate = AuthPhaseGate::new();
    let first = Instant::now();
    let second = first + Duration::from_secs(2);
    let mut phases = Phases {
      guard: Some(gate.enter()),
      until: Some(second),
      ..Default::default()
    };
    phases.expire(first);
    assert!(gate.active());
    assert_eq!(phases.until, Some(second));
    phases.expire(second);
    assert!(!gate.active());
    assert_eq!(phases.until, None);
  }
}
