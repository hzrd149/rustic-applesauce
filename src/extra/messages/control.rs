use super::MessageError;
use crate::relay::protocol::RelayStatus;
use crate::rx::{self, BehaviorSubject, ObservableExt, Observer, Rx, Subscription, Termination};
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, Default)]
pub struct MessageOperationOptions {
  pub signal: CancellationToken,
}

#[derive(Clone, Debug, Default)]
pub struct ConversationIndexingOptions {
  pub signal: CancellationToken,
  pub since: Option<u64>,
  pub until: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MessageClientOperation {
  Read,
  Decrypt,
  Restore,
  Send,
  Sync,
  Storage,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessageClientError {
  pub operation: MessageClientOperation,
  pub event_id: Option<String>,
  pub error: MessageError,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessagesRelayStatus {
  pub url: String,
  pub connection: Option<RelayStatus>,
  pub error: Option<MessageError>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum MessageLifecycle {
  #[default]
  Idle,
  Running,
  Disposed,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RecipientSupport {
  Supported,
  Unsupported,
  #[default]
  Unknown,
}

pub(super) struct MessageActivity {
  count: Arc<AtomicUsize>,
  changed: BehaviorSubject<()>,
}

pub(super) struct Sending<'a>(&'a MessageActivity);

impl MessageActivity {
  pub(super) fn new() -> Self {
    Self {
      count: Arc::default(),
      changed: BehaviorSubject::shared(()),
    }
  }

  pub(super) fn busy(&self) -> Rx<bool> {
    let count = self.count.clone();
    self
      .changed
      .clone()
      .map(move |()| count.load(Ordering::Acquire) != 0)
      .into_cloneable_boxed()
  }

  pub(super) fn begin(&self) -> Sending<'_> {
    // A send may fail without yielding or overlap another operation. Emit
    // synchronously and read the current count when delivering each change.
    self.count.fetch_add(1, Ordering::AcqRel);
    let guard = Sending(self);
    let _ = self.changed.clone().on_next(());
    guard
  }

  #[cfg(test)]
  pub(super) fn count(&self) -> usize {
    self.count.load(Ordering::Acquire)
  }
}

impl Drop for Sending<'_> {
  fn drop(&mut self) {
    self.0.count.fetch_sub(1, Ordering::AcqRel);
    let _ = self.0.changed.clone().on_next(());
  }
}

#[derive(Default)]
struct Generation {
  signal: CancellationToken,
  running: bool,
  publishing: bool,
}

pub(crate) struct ReceiverControl {
  pub(crate) auto: watch::Sender<bool>,
  auto_changes: BehaviorSubject<bool>,
  _auto_updates: Subscription,
  lifecycle: BehaviorSubject<MessageLifecycle>,
  complete_on_dispose: bool,
  generation: Mutex<Generation>,
  pub(crate) destroyed: CancellationToken,
}

impl ReceiverControl {
  pub(crate) fn new(auto_unlock: bool) -> Self {
    let auto_changes = BehaviorSubject::shared(auto_unlock);
    // Keep every public emission synchronous. The gift-wrap worker only needs
    // to wake when the latest policy changes.
    let auto = watch::channel(auto_unlock).0;
    let worker = auto.clone();
    let auto_updates = auto_changes
      .clone()
      .into_cloneable_boxed()
      .subscribe_with_callback(
        move |enabled| {
          worker.send_if_modified(|current| std::mem::replace(current, enabled) != enabled);
        },
        drop,
      );
    Self {
      auto,
      auto_changes,
      _auto_updates: auto_updates,
      lifecycle: BehaviorSubject::shared(MessageLifecycle::Idle),
      complete_on_dispose: true,
      generation: Mutex::default(),
      destroyed: CancellationToken::new(),
    }
  }

  pub(super) fn for_client() -> Self {
    // Clients replay their final state to late subscribers. The underlying
    // receiver lifecycle instead completes when its resources are released.
    Self {
      complete_on_dispose: false,
      ..Self::new(false)
    }
  }

  pub(crate) fn context(&self) -> Result<CancellationToken, MessageError> {
    let generation = self.generation.lock();
    if self.destroyed.is_cancelled() {
      Err(MessageError::Disposed)
    } else {
      Ok(generation.signal.clone())
    }
  }

  pub(crate) fn lifecycle(&self) -> Rx<MessageLifecycle> {
    self
      .lifecycle
      .clone()
      .distinct_until_changed()
      .into_cloneable_boxed()
  }

  fn publish_lifecycle(&self) {
    // Observers may synchronously stop, restart, or dispose this receiver.
    // Deliver outside both locks, then reconcile any concurrent transition.
    let mut generation = self.generation.lock();
    if generation.publishing {
      return;
    }
    generation.publishing = true;
    loop {
      let next = if self.destroyed.is_cancelled() {
        MessageLifecycle::Disposed
      } else if generation.running {
        MessageLifecycle::Running
      } else {
        MessageLifecycle::Idle
      };
      if self.lifecycle.value() == next {
        generation.publishing = false;
        return;
      }
      drop(generation);
      let _ = self.lifecycle.clone().on_next(next);
      if next == MessageLifecycle::Disposed && self.complete_on_dispose {
        self
          .lifecycle
          .clone()
          .on_termination(Termination::Completed);
      }
      generation = self.generation.lock();
    }
  }

  pub(crate) fn auto_unlock(&self) -> Rx<bool> {
    self.auto_changes.clone().into_cloneable_boxed()
  }
  pub(crate) fn set_auto_unlock(&self, enabled: bool) -> Result<(), MessageError> {
    self.context()?;
    self.apply_auto_unlock(enabled);
    Ok(())
  }

  pub(crate) fn apply_auto_unlock(&self, enabled: bool) {
    let _ = self.auto_changes.clone().on_next(enabled);
  }

  pub(crate) fn begin(&self) -> Result<Option<CancellationToken>, MessageError> {
    let signal = {
      let mut generation = self.generation.lock();
      if self.destroyed.is_cancelled() {
        return Err(MessageError::Disposed);
      }
      if generation.running {
        return Ok(None);
      }
      generation.running = true;
      generation.signal.clone()
    };
    self.publish_lifecycle();
    Ok((!signal.is_cancelled()).then_some(signal))
  }

  pub(crate) fn start<T: Send + 'static, E: Send + 'static>(
    &self,
    background: &Mutex<Option<Subscription>>,
    source: Rx<T, E>,
  ) -> Result<(), MessageError> {
    let Some(signal) = self.begin()? else {
      return Ok(());
    };
    // A synchronous cache or relay callback can stop and restart this receiver.
    // Never call it under the lifecycle lock or replace a newer subscription.
    let subscription = source.subscribe_with_callback(drop, drop);
    let mut current = background.lock();
    if !signal.is_cancelled() {
      *current = Some(subscription);
    }
    Ok(())
  }

  fn cancel_generation(&self) {
    let mut generation = self.generation.lock();
    generation.running = false;
    std::mem::take(&mut generation.signal).cancel();
  }

  pub(crate) fn end(&self) {
    self.cancel_generation();
    self.publish_lifecycle();
  }

  pub(crate) fn stop(&self, background: &Mutex<Option<Subscription>>) {
    let subscription = {
      let mut current = background.lock();
      self.cancel_generation();
      current.take()
    };
    drop(subscription);
    self.publish_lifecycle();
  }

  pub(crate) fn dispose(&self, background: &Mutex<Option<Subscription>>) {
    self.destroyed.cancel();
    self.stop(background);
  }
}

pub(crate) fn until_cancelled<T: Send + 'static, E: Clone + Send + Sync + 'static>(
  source: Rx<T, E>,
  signal: CancellationToken,
) -> Rx<T, E> {
  rx::defer(move || {
    // A Tokio task cannot interrupt a synchronous producer. Check before
    // subscribing and on each notification, including terminal errors.
    if signal.is_cancelled() {
      return rx::empty().with_error_type().into_cloneable_boxed();
    }
    let active = signal.clone();
    let errors = signal.clone();
    let guarded = source
      .clone()
      .take_while(move |_| !active.is_cancelled())
      .catch(move |error| {
        if errors.is_cancelled() {
          rx::empty().with_error_type().into_cloneable_boxed()
        } else {
          rx::throw_error(error)
        }
      })
      .into_cloneable_boxed();
    let waiting = signal.clone();
    rx::take_until(
      guarded,
      rx::try_cold(move || {
        let signal = waiting.clone();
        futures_util::stream::once(async move {
          signal.cancelled().await;
          Ok(())
        })
      }),
    )
  })
}

async fn deadline(timeout: Option<Duration>) {
  match timeout {
    Some(duration) => tokio::time::sleep(duration).await,
    None => futures_util::future::pending().await,
  }
}

pub(crate) async fn bounded_work<T>(
  generation: &CancellationToken,
  signal: &CancellationToken,
  timeout: Option<Duration>,
  future: impl Future<Output = Result<T, MessageError>>,
) -> Result<T, MessageError> {
  tokio::select! {
    biased;
    _ = generation.cancelled() => Err(MessageError::Cancelled),
    _ = signal.cancelled() => Err(MessageError::Cancelled),
    _ = deadline(timeout) => Err(MessageError::Timeout),
    result = future => result,
  }
}
