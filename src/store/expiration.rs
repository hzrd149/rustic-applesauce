use std::{
  collections::{BTreeSet, HashMap},
  sync::Arc,
  time::Duration,
};

use parking_lot::Mutex;
use tokio::{runtime::Handle, task::AbortHandle, time::sleep_until};

use crate::{
  Event,
  helpers::{get_expiration_timestamp, unix_now},
  rx::{ObservableExt, Observer, Rx, Subject, Termination},
};

pub trait ExpirationManagerBackend: Send + Sync + 'static {
  fn expired(&self) -> Rx<String>;
  fn track(&self, event: &Event);
  fn forget(&self, id: &str);
  fn check(&self, event: &Event) -> bool;
  fn dispose(&self) {}
}

#[derive(Default)]
struct Schedule {
  due: BTreeSet<(u64, String)>,
  by_id: HashMap<String, u64>,
  timer: Option<(u64, AbortHandle)>,
  disposed: bool,
}

impl Schedule {
  fn forget(&mut self, id: &str) {
    if let Some(deadline) = self.by_id.remove(id) {
      self.due.remove(&(deadline, id.to_owned()));
    }
  }

  fn cancel(&mut self) {
    if let Some((_, timer)) = self.timer.take() {
      timer.abort();
    }
  }
}

impl Drop for Schedule {
  fn drop(&mut self) {
    self.cancel();
  }
}

struct Inner {
  schedule: Mutex<Schedule>,
  expired: Subject<String>,
  now: Arc<dyn Fn() -> u64 + Send + Sync>,
  backend: Option<Arc<dyn ExpirationManagerBackend>>,
}

#[derive(Clone)]
pub struct ExpirationManager(Arc<Inner>);

impl Default for ExpirationManager {
  fn default() -> Self {
    Self::new()
  }
}

impl ExpirationManager {
  pub fn new() -> Self {
    Self::with_clock(unix_now)
  }

  pub fn with_clock(now: impl Fn() -> u64 + Send + Sync + 'static) -> Self {
    Self(Arc::new(Inner {
      schedule: Mutex::default(),
      expired: Subject::shared(),
      now: Arc::new(now),
      backend: None,
    }))
  }

  pub fn with_backend(backend: impl ExpirationManagerBackend) -> Self {
    Self(Arc::new(Inner {
      schedule: Mutex::default(),
      expired: Subject::shared(),
      now: Arc::new(unix_now),
      backend: Some(Arc::new(backend)),
    }))
  }

  pub fn expired(&self) -> Rx<String> {
    match &self.0.backend {
      Some(backend) => backend.expired(),
      None => self.0.expired.clone().into_cloneable_boxed(),
    }
  }

  pub fn check(&self, event: &Event) -> bool {
    if let Some(backend) = &self.0.backend {
      return backend.check(event);
    }
    get_expiration_timestamp(event)
      .is_some_and(|deadline| deadline > 0 && deadline <= (self.0.now)())
  }

  pub fn track(&self, event: &Event) {
    if let Some(backend) = &self.0.backend {
      if !self.0.schedule.lock().disposed {
        backend.track(event);
      }
      return;
    }
    let now = (self.0.now)();
    let Some(deadline) = get_expiration_timestamp(event).filter(|time| *time > now) else {
      return;
    };
    let mut schedule = self.0.schedule.lock();
    if schedule.disposed {
      return;
    }
    schedule.forget(&event.id);
    schedule.by_id.insert(event.id.clone(), deadline);
    schedule.due.insert((deadline, event.id.clone()));
    self.arm(&mut schedule, now);
  }

  pub fn forget(&self, id: &str) {
    if let Some(backend) = &self.0.backend {
      if !self.0.schedule.lock().disposed {
        backend.forget(id);
      }
      return;
    }
    let now = (self.0.now)();
    let mut schedule = self.0.schedule.lock();
    schedule.forget(id);
    self.arm(&mut schedule, now);
  }

  // At most one timer is alive. It owns no strong reference to the manager,
  // so dropping the last handle can immediately release a far-future sleep.
  fn arm(&self, schedule: &mut Schedule, now: u64) {
    let next = schedule.due.first().map(|(deadline, _)| *deadline);
    if next == schedule.timer.as_ref().map(|(deadline, _)| *deadline) {
      return;
    }
    schedule.cancel();
    if let (Some(next), Ok(runtime)) = (next, Handle::try_current()) {
      // Re-read wall time even on long waits. A remote expiration can be
      // well beyond the host clock's representable Instant range.
      let wait = Duration::from_secs(next.saturating_sub(now).min(86_400));
      let until = tokio::time::Instant::now() + wait;
      let wake = self.wakeup();
      let task = runtime.spawn(async move {
        sleep_until(until).await;
        wake();
      });
      schedule.timer = Some((next, task.abort_handle()));
    }
  }

  pub(super) fn wakeup(&self) -> impl FnOnce() + Send + 'static {
    let weak = Arc::downgrade(&self.0);
    move || {
      if let Some(manager) = weak.upgrade() {
        Self(manager).expire_now();
      }
    }
  }

  pub fn expire_now(&self) -> Vec<String> {
    let now = (self.0.now)();
    let mut due = Vec::new();
    {
      let mut schedule = self.0.schedule.lock();
      schedule.cancel();
      while schedule
        .due
        .first()
        .is_some_and(|(deadline, _)| *deadline <= now)
      {
        let (_, id) = schedule
          .due
          .pop_first()
          .expect("checked non-empty deadline set");
        schedule.by_id.remove(&id);
        due.push(id);
      }
      self.arm(&mut schedule, now);
    }
    for id in &due {
      let _ = self.0.expired.clone().on_next(id.clone());
    }
    due
  }

  pub fn dispose(&self) {
    self.0.finish();
  }
}

impl Inner {
  fn finish(&self) {
    {
      let mut schedule = self.schedule.lock();
      if schedule.disposed {
        return;
      }
      schedule.cancel();
      schedule.disposed = true;
      schedule.due.clear();
      schedule.by_id.clear();
    }
    if let Some(backend) = &self.backend {
      backend.dispose();
    }
    self.expired.clone().on_termination(Termination::Completed);
  }
}

impl Drop for Inner {
  fn drop(&mut self) {
    self.finish();
  }
}
