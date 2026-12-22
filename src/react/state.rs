use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use tokio::runtime::Handle;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, interval_at};

use crate::rx::{ObservableExt, Rx, Subscription, Termination};
use crate::streams::Capacity;

pub type Snapshot<T, E = Infallible> = Result<Option<T>, E>;
type Updates<T, E> = watch::Receiver<Snapshot<T, E>>;

pub struct ObservableState<T, E = Infallible> {
  updates: Updates<T, E>,
  _subscription: Option<Subscription>,
  equal: fn(&T, &T) -> bool,
}

fn connect<T, E>(
  source: Rx<T, E>,
  equal: fn(&T, &T) -> bool,
  initial: Option<T>,
) -> (Updates<T, E>, Subscription)
where
  T: Send + Sync + 'static,
  E: Send + Sync + 'static,
{
  let (sender, mut updates) = watch::channel(Ok(initial));
  let errors = sender.clone();
  let subscription = source.subscribe_with_callback(
    move |value| {
      sender.send_if_modified(|current| {
        if let Ok(Some(previous)) = current
          && equal(previous, &value)
        {
          return false;
        }
        *current = Ok(Some(value));
        true
      });
    },
    move |termination| {
      if let Termination::Error(error) = termination {
        let _ = errors.send_replace(Err(error));
      }
    },
  );
  // A synchronous emission belongs to this render, not the next one.
  updates.mark_unchanged();
  (updates, subscription)
}

impl<T: Clone, E: Clone> ObservableState<T, E> {
  pub fn snapshot(&self) -> Snapshot<T, E> {
    self.updates.borrow().clone()
  }

  pub async fn changed(&mut self) -> Option<Snapshot<T, E>> {
    self.updates.changed().await.ok()?;
    Some(self.updates.borrow_and_update().clone())
  }
}

impl<T: Send + Sync + 'static, E: Send + Sync + 'static> ObservableState<T, E> {
  pub fn replace(&mut self, source: Rx<T, E>) {
    // Connect first. Each generation has its own channel so an in-flight
    // callback from the previous source cannot overwrite the new snapshot.
    *self = use_observable_state_by(source, self.equal);
  }
}

pub fn use_observable_state_by<T, E>(
  source: Rx<T, E>,
  equal: fn(&T, &T) -> bool,
) -> ObservableState<T, E>
where
  T: Send + Sync + 'static,
  E: Send + Sync + 'static,
{
  with_initial(source, equal, None)
}

pub(super) fn with_initial<T, E>(
  source: Rx<T, E>,
  equal: fn(&T, &T) -> bool,
  initial: Option<T>,
) -> ObservableState<T, E>
where
  T: Send + Sync + 'static,
  E: Send + Sync + 'static,
{
  let (updates, subscription) = connect(source, equal, initial);
  ObservableState {
    updates,
    _subscription: Some(subscription),
    equal,
  }
}

pub fn use_observable_state<T, E>(source: Rx<T, E>) -> ObservableState<T, E>
where
  T: PartialEq + Send + Sync + 'static,
  E: Send + Sync + 'static,
{
  use_observable_state_by(source, T::eq)
}

pub fn use_observable<T, E>(source: impl Into<Option<Rx<T, E>>>) -> ObservableState<T, E>
where
  T: PartialEq + Send + Sync + 'static,
  E: Send + Sync + 'static,
{
  match source.into() {
    Some(source) => use_observable_state(source),
    None => ObservableState {
      updates: watch::channel(Ok(None)).1,
      _subscription: None,
      equal: T::eq,
    },
  }
}

pub struct ObservableMemo<D, T, E = Infallible> {
  current: Option<(D, ObservableState<T, E>)>,
}

impl<D, T, E> Default for ObservableMemo<D, T, E> {
  fn default() -> Self {
    Self { current: None }
  }
}

impl<D, T, E> ObservableMemo<D, T, E> {
  pub fn state_mut(&mut self) -> Option<&mut ObservableState<T, E>> {
    self.current.as_mut().map(|(_, state)| state)
  }
}

pub fn use_observable_memo<D, T, E>(
  memo: &mut ObservableMemo<D, T, E>,
  dependencies: D,
  factory: impl FnOnce() -> Option<Rx<T, E>>,
) -> Snapshot<T, E>
where
  D: PartialEq,
  T: Clone + PartialEq + Send + Sync + 'static,
  E: Clone + Send + Sync + 'static,
{
  if let Some((previous, state)) = &memo.current
    && *previous == dependencies
  {
    return state.snapshot();
  }
  let state = use_observable(factory());
  let value = state.snapshot();
  memo.current = Some((dependencies, state));
  value
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EagerError<E> {
  #[error("Observable did not synchronously emit a value.")]
  NoSynchronousValue,
  #[error("{0}")]
  Source(E),
}

pub fn use_observable_eager_state<T, E>(
  source: Rx<T, E>,
) -> Result<ObservableState<T, E>, EagerError<E>>
where
  T: Clone + PartialEq + Send + Sync + 'static,
  E: Clone + Send + Sync + 'static,
{
  // observable-hooks probes once during render, then subscribes again at
  // commit. A cold source can yield a different second synchronous value.
  let initial = get_server_snapshot(source.clone())
    .map_err(EagerError::Source)?
    .ok_or(EagerError::NoSynchronousValue)?;
  let state = with_initial(source, T::eq, Some(initial));
  state.snapshot().map_err(EagerError::Source)?;
  Ok(state)
}

pub fn use_observable_eager_memo<D, T, E>(
  memo: &mut ObservableMemo<D, T, E>,
  dependencies: D,
  factory: impl FnOnce() -> Option<Rx<T, E>>,
) -> Result<Option<T>, EagerError<E>>
where
  D: PartialEq,
  T: Clone + PartialEq + Send + Sync + 'static,
  E: Clone + Send + Sync + 'static,
{
  if let Some((previous, state)) = &memo.current
    && *previous == dependencies
  {
    return state.snapshot().map_err(EagerError::Source);
  }
  let state = match (factory(), &memo.current) {
    (Some(source), None) => use_observable_eager_state(source)?,
    (Some(source), Some((_, previous))) => {
      with_initial(source, T::eq, previous.snapshot().ok().flatten())
    }
    (None, _) => use_observable(None),
  };
  let value = state.snapshot().map_err(EagerError::Source);
  memo.current = Some((dependencies, state));
  value
}

pub fn get_server_snapshot<T, E>(source: Rx<T, E>) -> Snapshot<T, E>
where
  T: Clone + PartialEq + Send + Sync + 'static,
  E: Clone + Send + Sync + 'static,
{
  use_observable_state(source).snapshot()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RenderError {
  #[error("provisional renders require a Tokio runtime")]
  NoRuntime,
  #[error("too many uncommitted renders")]
  Saturated,
}

type Uncommitted = HashMap<u64, (OwnedSemaphorePermit, Subscription)>;

#[derive(Default)]
struct Queue {
  next_id: u64,
  pending: Uncommitted,
  expiring: Uncommitted,
  timer: Option<JoinHandle<()>>,
}

#[derive(Clone)]
pub struct RenderScope {
  queue: Arc<Mutex<Queue>>,
  permits: Arc<Semaphore>,
}

impl RenderScope {
  pub fn new(capacity: Capacity) -> Self {
    Self {
      queue: Arc::default(),
      permits: Arc::new(Semaphore::new(capacity.get())),
    }
  }

  pub fn prepare<T, E>(&self, source: Rx<T, E>) -> Result<Prepared<T, E>, RenderError>
  where
    T: PartialEq + Send + Sync + 'static,
    E: Send + Sync + 'static,
  {
    let runtime = Handle::try_current().map_err(|_| RenderError::NoRuntime)?;
    let permit = self
      .permits
      .clone()
      .try_acquire_owned()
      .map_err(|_| RenderError::Saturated)?;
    let (updates, subscription) = connect(source.clone(), T::eq, None);
    let mut queue = self.queue.lock();
    let id = queue.next_id;
    queue.next_id = id.wrapping_add(1);
    queue.pending.insert(id, (permit, subscription));
    if queue.timer.as_ref().is_none_or(JoinHandle::is_finished) {
      let interval = Duration::from_secs(1);
      let mut ticks = interval_at(Instant::now() + interval, interval);
      let shared = self.queue.clone();
      queue.timer = Some(runtime.spawn(async move {
        loop {
          ticks.tick().await;
          // Promote unfinished renders once, then release them at the next
          // sweep. Never dispose user subscriptions under the queue lock.
          let (expired, done) = {
            let mut queue = shared.lock();
            let pending = std::mem::take(&mut queue.pending);
            let expired = std::mem::replace(&mut queue.expiring, pending);
            let done = queue.expiring.is_empty();
            if done {
              queue.timer = None;
            }
            (expired, done)
          };
          drop(expired);
          if done {
            break;
          }
        }
      }));
    }
    Ok(Prepared {
      source,
      updates,
      registration: Registration {
        id,
        queue: self.queue.clone(),
      },
    })
  }
}

struct Registration {
  id: u64,
  queue: Arc<Mutex<Queue>>,
}

impl Registration {
  fn take(&self) -> Option<Subscription> {
    let mut queue = self.queue.lock();
    queue
      .pending
      .remove(&self.id)
      .or_else(|| queue.expiring.remove(&self.id))
      .map(|(_, sub)| sub)
  }
}

impl Drop for Registration {
  fn drop(&mut self) {
    drop(self.take());
  }
}

pub struct Prepared<T, E = Infallible> {
  source: Rx<T, E>,
  updates: Updates<T, E>,
  registration: Registration,
}

impl<T: Clone, E: Clone> Prepared<T, E> {
  pub fn snapshot(&self) -> Snapshot<T, E> {
    self.updates.borrow().clone()
  }
}

impl<T, E> Prepared<T, E>
where
  T: PartialEq + Send + Sync + 'static,
  E: Send + Sync + 'static,
{
  pub fn commit(self) -> ObservableState<T, E> {
    // A resumed render may already have been swept. In that case the source
    // must supply a fresh snapshot through a new subscription.
    match self.registration.take() {
      Some(subscription) => ObservableState {
        updates: self.updates,
        _subscription: Some(subscription),
        equal: T::eq,
      },
      None => use_observable_state(self.source),
    }
  }
}

#[cfg(test)]
mod tests;
