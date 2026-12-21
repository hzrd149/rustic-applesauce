use std::convert::Infallible;
use std::sync::Arc;

use parking_lot::RwLock;
use tokio::sync::watch;
use tokio_stream::wrappers::WatchStream;

use super::{ObservableState, Snapshot};
use crate::react::state::with_initial;
use crate::rx::{ObservableExt, Observer, Rx, Subject, Subscription, Termination};

pub type ForceUpdate = Arc<dyn Fn() + Send + Sync>;

pub fn use_force_update() -> (ForceUpdate, WatchStream<i32>) {
  let (revision, updates) = watch::channel(0_i32);
  let request = Arc::new(move || revision.send_modify(|n| *n = n.wrapping_add(1)));
  (request, WatchStream::from_changes(updates))
}

pub type Callback<T> = Arc<dyn Fn(T) + Send + Sync>;

pub fn use_observable_callback<T>() -> (Callback<T>, Rx<T>)
where
  T: Clone + Send + 'static,
{
  use_observable_callback_with(std::convert::identity, std::convert::identity)
}

pub fn use_observable_callback_with<P, T, U, E>(
  select: impl Fn(P) -> T + Send + Sync + 'static,
  init: impl FnOnce(Rx<T>) -> Rx<U, E>,
) -> (Callback<P>, Rx<U, E>)
where
  T: Clone + Send + 'static,
{
  let events = Subject::<T>::shared();
  let output = init(events.clone().into_cloneable_boxed());
  let callback = Arc::new(move |params| {
    let _ = events.clone().on_next(select(params));
  });
  (callback, output)
}

struct Callbacks<T, E> {
  next: Callback<T>,
  finish: Callback<Termination<E>>,
}

type Current<T, E> = Arc<RwLock<Callbacks<T, E>>>;

pub struct HookSubscription<T, E = Infallible> {
  callbacks: Current<T, E>,
  subscription: Option<Subscription>,
}

impl<T: Send + 'static, E: Send + 'static> HookSubscription<T, E> {
  pub fn update(
    &self,
    next: impl Fn(T) + Send + Sync + 'static,
    finish: impl Fn(Termination<E>) + Send + Sync + 'static,
  ) {
    *self.callbacks.write() = Callbacks {
      next: Arc::new(next),
      finish: Arc::new(finish),
    };
  }

  pub fn replace(&mut self, source: Rx<T, E>) {
    self.unsubscribe();
    let callbacks = self.callbacks.clone();
    let end = callbacks.clone();
    // Read the latest handlers for every notification. Invoke them outside
    // the lock so they can replace their own handlers.
    self.subscription = Some(
      source
        .stop_on_disposal()
        .into_cloneable_boxed()
        .subscribe_with_callback(
          move |item| {
            let next = callbacks.read().next.clone();
            next(item);
          },
          move |termination| {
            let finish = end.read().finish.clone();
            finish(termination);
          },
        ),
    );
  }

  pub fn unsubscribe(&mut self) {
    self.subscription = None;
  }
}

pub fn use_subscription<T: Send + 'static, E: Send + 'static>(
  source: Rx<T, E>,
  next: impl Fn(T) + Send + Sync + 'static,
  finish: impl Fn(Termination<E>) + Send + Sync + 'static,
) -> HookSubscription<T, E> {
  let mut hook = HookSubscription {
    callbacks: Arc::new(RwLock::new(Callbacks {
      next: Arc::new(next),
      finish: Arc::new(finish),
    })),
    subscription: None,
  };
  hook.replace(source);
  hook
}

pub fn use_observable_get_state<T, U, E>(
  source: Rx<T, E>,
  initial: Option<U>,
  get: impl Fn(T) -> U + Send + Sync + 'static,
) -> ObservableState<U, E>
where
  T: Send + 'static,
  U: PartialEq + Send + Sync + 'static,
  E: Send + Sync + 'static,
{
  let get = Arc::new(get);
  let values = source.map(move |value| get(value)).into_cloneable_boxed();
  with_initial(values, U::eq, initial)
}

pub fn use_observable_pick_state<T, U, E>(
  source: Rx<T, E>,
  initial: Option<U>,
  pick: impl Fn(T) -> U + Send + Sync + 'static,
) -> ObservableState<U, E>
where
  T: Send + 'static,
  U: PartialEq + Send + Sync + 'static,
  E: Send + Sync + 'static,
{
  // Comparing the selected tuple ignores changes to every unselected field.
  use_observable_get_state(source, initial, pick)
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SuspenseError<E> {
  #[error("{0}")]
  Source(E),
  #[error("Suspender ended unexpectedly.")]
  Ended,
  #[error("Resource has been destroyed.")]
  Destroyed,
  #[error("Cannot reload a destroyed Observable Resource")]
  ReloadDestroyed,
}

type ResourceValue<T, E> = Snapshot<T, SuspenseError<E>>;
type ResourceSender<T, E> = watch::Sender<ResourceValue<T, E>>;

pub struct ObservableResource<T, E = Infallible> {
  source: Rx<T, E>,
  success: Arc<dyn Fn(&T) -> bool + Send + Sync>,
  updates: watch::Receiver<ResourceValue<T, E>>,
  live: Option<(Subscription, ResourceSender<T, E>)>,
}

fn fail_pending<T, E>(sender: &ResourceSender<T, E>, error: SuspenseError<E>) {
  sender.send_if_modified(|value| {
    if matches!(value, Ok(None)) {
      *value = Err(error);
      true
    } else {
      false
    }
  });
}

impl<T, E> ObservableResource<T, E>
where
  T: PartialEq + Send + Sync + 'static,
  E: Send + Sync + 'static,
{
  pub fn new(source: Rx<T, E>) -> Self {
    Self::with_predicate(source, |_| true)
  }

  pub fn with_predicate(
    source: Rx<T, E>,
    success: impl Fn(&T) -> bool + Send + Sync + 'static,
  ) -> Self {
    let (sender, updates) = watch::channel(Ok(None));
    let mut resource = Self {
      source,
      success: Arc::new(success),
      updates,
      live: None,
    };
    resource.connect(sender);
    resource
  }

  fn connect(&mut self, sender: ResourceSender<T, E>) {
    let success = self.success.clone();
    let values = sender.clone();
    let finish = sender.clone();
    let subscription = self
      .source
      .clone()
      .stop_on_disposal()
      .into_cloneable_boxed()
      .subscribe_with_callback(
        move |value| {
          let next = success(&value).then_some(value);
          values.send_if_modified(|current| {
            if let Ok(previous) = current
              && *previous == next
            {
              return false;
            }
            *current = Ok(next);
            true
          });
        },
        move |termination| match termination {
          Termination::Completed => fail_pending(&finish, SuspenseError::Ended),
          Termination::Error(error) => {
            let _ = finish.send_replace(Err(SuspenseError::Source(error)));
          }
        },
      );
    self.live = Some((subscription, sender));
  }

  pub fn reload(&mut self, source: Option<Rx<T, E>>) -> Result<(), SuspenseError<E>> {
    let (previous, sender) = self.live.take().ok_or(SuspenseError::ReloadDestroyed)?;
    drop(previous);
    if let Some(source) = source {
      self.source = source;
    }
    // A successful value stays visible during a reload. Errors return to a
    // pending state until the new source supplies a replacement.
    if sender.borrow().is_err() {
      let _ = sender.send_replace(Ok(None));
    }
    self.connect(sender);
    Ok(())
  }

  pub fn is_destroyed(&self) -> bool {
    self.live.is_none()
  }

  pub fn destroy(&mut self) {
    if let Some((subscription, sender)) = self.live.take() {
      drop(subscription);
      fail_pending(&sender, SuspenseError::Destroyed);
    }
  }
}

pub struct Suspense<T, E = Infallible> {
  updates: watch::Receiver<ResourceValue<T, E>>,
}

pub fn use_observable_suspense<T, E>(resource: &ObservableResource<T, E>) -> Suspense<T, E> {
  let mut updates = resource.updates.clone();
  updates.mark_unchanged();
  Suspense { updates }
}

impl<T: Clone, E: Clone> Suspense<T, E> {
  pub fn snapshot(&self) -> Snapshot<T, SuspenseError<E>> {
    self.updates.borrow().clone()
  }

  pub async fn changed(&mut self) -> Option<Snapshot<T, SuspenseError<E>>> {
    self.updates.changed().await.ok()?;
    Some(self.updates.borrow_and_update().clone())
  }

  pub async fn ready(&mut self) -> Result<T, SuspenseError<E>> {
    loop {
      if let Some(value) = self.updates.borrow_and_update().clone()? {
        return Ok(value);
      }
      self
        .updates
        .changed()
        .await
        .map_err(|_| SuspenseError::Destroyed)?;
    }
  }
}

#[cfg(test)]
mod tests;
