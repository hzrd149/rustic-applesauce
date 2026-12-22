//! Demand-driven sharing for cold, finite streams.

use super::{BoxStream, Capacity, CapacityError, Source};
use futures_util::{Stream, StreamExt};
use std::fmt;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::sync::broadcast;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::wrappers::errors::BroadcastStreamRecvError;

/// Selects when a terminated or unobserved shared generation is discarded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResetPolicy {
  /// Discard the generation as part of the triggering state transition.
  Immediate,
  /// Retain the generation until another reset condition discards it.
  Never,
  /// Retain the generation for the supplied interval.
  Delayed(Duration),
}

/// Independent lifecycle policies for a [`Shared`] cold source.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShareConfig {
  capacity: Capacity,
  replay_latest: bool,
  reset_on_error: ResetPolicy,
  reset_on_complete: ResetPolicy,
  reset_on_ref_count_zero: ResetPolicy,
}

impl Default for ShareConfig {
  fn default() -> Self {
    Self::new(64)
  }
}

impl ShareConfig {
  /// Creates a bounded share configuration with immediate terminal resets and
  /// the transport-facing default 60-second zero-demand keep-alive.
  pub fn try_new(capacity: usize) -> Result<Self, CapacityError> {
    Ok(Self {
      capacity: Capacity::new(capacity)?,
      replay_latest: false,
      reset_on_error: ResetPolicy::Immediate,
      reset_on_complete: ResetPolicy::Immediate,
      reset_on_ref_count_zero: ResetPolicy::Delayed(Duration::from_secs(60)),
    })
  }

  /// Creates a bounded share configuration.
  ///
  /// # Panics
  ///
  /// Panics when `capacity` is outside the channel limits. Use [`try_new`](Self::try_new) for
  /// untrusted configuration.
  pub fn new(capacity: usize) -> Self {
    Self::try_new(capacity).expect("invalid share capacity")
  }

  /// Sets the policy applied after a source error.
  pub fn with_error_reset(mut self, policy: ResetPolicy) -> Self {
    self.reset_on_error = policy;
    self
  }

  /// Sets the policy applied after source completion.
  pub fn with_complete_reset(mut self, policy: ResetPolicy) -> Self {
    self.reset_on_complete = policy;
    self
  }

  /// Sets the policy applied when the final live view is dropped.
  pub fn with_ref_count_reset(mut self, policy: ResetPolicy) -> Self {
    self.reset_on_ref_count_zero = policy;
    self
  }

  /// Replays the most recent value from the live generation to each joining
  /// view before that view receives later live values.
  ///
  /// Replay remains bounded to one value and is cleared when its generation is
  /// discarded by one of the configured reset policies.
  pub fn with_replay_latest(mut self) -> Self {
    self.replay_latest = true;
    self
  }
}

enum Terminal<E> {
  Error(E),
  Complete,
}

/// Error observed by a shared view.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ShareError<E> {
  /// The cold source terminated with an error.
  Source(E),
  /// This bounded view fell behind the shared source.
  Lagged { missed: u64 },
}

impl<E: fmt::Display> fmt::Display for ShareError<E> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Source(error) => error.fmt(f),
      Self::Lagged { missed } => write!(f, "shared view lagged and missed {missed} values"),
    }
  }
}

impl<E: fmt::Debug + fmt::Display> std::error::Error for ShareError<E> {}

type Factory<T, E> = dyn Fn() -> BoxStream<Result<T, E>> + Send + Sync + 'static;

struct Generation<T, E> {
  id: u64,
  idle_token: u64,
  refs: usize,
  sender: Option<broadcast::Sender<T>>,
  latest: Option<T>,
  error: Arc<Mutex<Option<E>>>,
  source_task: JoinHandle<()>,
  idle_task: Option<JoinHandle<()>>,
  terminal_task: Option<JoinHandle<()>>,
}

impl<T, E> Drop for Generation<T, E> {
  fn drop(&mut self) {
    self.source_task.abort();
    for timer in [&self.idle_task, &self.terminal_task].into_iter().flatten() {
      timer.abort();
    }
  }
}

struct State<T, E> {
  next_id: u64,
  generation: Option<Generation<T, E>>,
}

struct Inner<T, E> {
  factory: Arc<Factory<T, E>>,
  config: ShareConfig,
  state: Mutex<State<T, E>>,
}

/// A cloneable, inert specification that shares one cold source generation.
pub struct Shared<T, E> {
  inner: Arc<Inner<T, E>>,
}

impl<T, E> Clone for Shared<T, E> {
  fn clone(&self) -> Self {
    Self {
      inner: Arc::clone(&self.inner),
    }
  }
}

impl<T, E> Shared<T, E>
where
  T: Clone + Send + 'static,
  E: Clone + Send + 'static,
{
  /// Creates an inert shared cold-source specification.
  pub fn new<F>(factory: F, config: ShareConfig) -> Result<Self, CapacityError>
  where
    F: Fn() -> BoxStream<Result<T, E>> + Send + Sync + 'static,
  {
    Ok(Self {
      inner: Arc::new(Inner {
        factory: Arc::new(factory),
        config,
        state: Mutex::new(State {
          next_id: 0,
          generation: None,
        }),
      }),
    })
  }

  /// Returns a view which acquires demand only on its first poll.
  pub fn events(&self) -> SharedView<T, E> {
    SharedView {
      inner: Arc::clone(&self.inner),
      state: ViewState::Cold,
      lease_generation: None,
    }
  }
}

impl<T, E> Source for Shared<T, E>
where
  T: Clone + Send + 'static,
  E: Clone + Send + 'static,
{
  type Event = Result<T, ShareError<E>>;

  fn events(&self) -> BoxStream<Self::Event> {
    Box::pin(Shared::events(self))
  }
}

enum ViewState<T, E> {
  Cold,
  Live {
    receiver: Option<BroadcastStream<T>>,
    pending_replay: Option<T>,
    error: Arc<Mutex<Option<E>>>,
  },
  Done,
}

/// One independently polled view of a [`Shared`] source.
pub struct SharedView<T: Clone + Send + 'static, E: Clone + Send + 'static> {
  inner: Arc<Inner<T, E>>,
  state: ViewState<T, E>,
  lease_generation: Option<u64>,
}

// Pending values are moved out on delivery. No pinned projection of a value
// is exposed, and BroadcastStream keeps its own future pinned internally.
impl<T: Clone + Send + 'static, E: Clone + Send + 'static> Unpin for SharedView<T, E> {}

impl<T, E> SharedView<T, E>
where
  T: Clone + Send + 'static,
  E: Clone + Send + 'static,
{
  // Duplex clients can attach before sending their first request, without
  // consuming (and potentially losing) an immediately available response.
  pub(crate) fn activate(&mut self) {
    if matches!(self.state, ViewState::Cold) {
      self.attach();
    }
  }

  fn attach(&mut self) {
    let mut state = self.inner.state.lock().expect("share state poisoned");
    if let Some(generation) = state.generation.as_mut() {
      generation.refs += 1;
      // Rejoining cancels an idle timeout, never a terminal deadline.
      generation.idle_token = generation.idle_token.wrapping_add(1);
      if let Some(task) = generation.idle_task.take() {
        task.abort();
      }
      self.state = ViewState::Live {
        receiver: generation
          .sender
          .as_ref()
          .map(|sender| BroadcastStream::new(sender.subscribe())),
        pending_replay: self
          .inner
          .config
          .replay_latest
          .then(|| generation.latest.clone())
          .flatten(),
        error: generation.error.clone(),
      };
      self.lease_generation = Some(generation.id);
      return;
    }

    state.next_id = state.next_id.wrapping_add(1);
    let id = state.next_id;
    let (sender, receiver) = broadcast::channel(self.inner.config.capacity.get());
    let error = Arc::new(Mutex::new(None));
    let source = (self.inner.factory)();
    // The generation owns this task. A strong reference across next().await
    // would keep a pending source alive after its last handle disappeared.
    let weak = Arc::downgrade(&self.inner);
    let task = tokio::spawn(async move {
      let mut source = source;
      loop {
        // A futures stream can remain ready indefinitely. Cooperate even
        // when there is no Tokio I/O to yield to subscribers and cancellation.
        tokio::task::consume_budget().await;
        let item = source.next().await;
        let Some(inner) = weak.upgrade() else {
          return;
        };
        match item {
          Some(Ok(value)) => Inner::fanout_item(&inner, id, value),
          Some(Err(error)) => {
            Inner::terminal(&inner, id, Terminal::Error(error));
            return;
          }
          None => {
            Inner::terminal(&inner, id, Terminal::Complete);
            return;
          }
        }
      }
    });
    state.generation = Some(Generation {
      id,
      idle_token: 0,
      refs: 1,
      sender: Some(sender),
      latest: None,
      error: error.clone(),
      source_task: task,
      idle_task: None,
      terminal_task: None,
    });
    self.state = ViewState::Live {
      receiver: Some(BroadcastStream::new(receiver)),
      pending_replay: None,
      error,
    };
    self.lease_generation = Some(id);
  }
}

impl<T, E> Stream for SharedView<T, E>
where
  T: Clone + Send + 'static,
  E: Clone + Send + 'static,
{
  type Item = Result<T, ShareError<E>>;

  fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
    let this = self.get_mut();
    this.activate();
    let ViewState::Live {
      receiver,
      pending_replay,
      error,
    } = &mut this.state
    else {
      return Poll::Ready(None);
    };
    if let Some(value) = pending_replay.take() {
      return Poll::Ready(Some(Ok(value)));
    }
    if let Some(receiver) = receiver {
      match Pin::new(receiver).poll_next(cx) {
        Poll::Ready(Some(Ok(value))) => return Poll::Ready(Some(Ok(value))),
        Poll::Ready(Some(Err(BroadcastStreamRecvError::Lagged(missed)))) => {
          return Poll::Ready(Some(Err(ShareError::Lagged { missed })));
        }
        Poll::Pending => return Poll::Pending,
        Poll::Ready(None) => {}
      }
    }
    let error = error.lock().expect("share error poisoned").clone();
    this.state = ViewState::Done;
    Poll::Ready(error.map(|error| Err(ShareError::Source(error))))
  }
}

impl<T: Clone + Send + 'static, E: Clone + Send + 'static> Drop for SharedView<T, E> {
  fn drop(&mut self) {
    if let Some(generation) = self.lease_generation.take() {
      Inner::release(&self.inner, generation);
    }
  }
}

impl<T, E> Inner<T, E>
where
  T: Clone + Send + 'static,
  E: Clone + Send + 'static,
{
  fn fanout_item(inner: &Arc<Self>, id: u64, value: T) {
    let mut state = inner.state.lock().expect("share state poisoned");
    let Some(generation) = state.generation.as_mut().filter(|value| value.id == id) else {
      return;
    };
    let Some(sender) = &generation.sender else {
      return;
    };
    if inner.config.replay_latest {
      generation.latest = Some(value.clone());
    }
    let _ = sender.send(value);
  }

  fn terminal(inner: &Arc<Self>, id: u64, terminal: Terminal<E>) {
    let mut state = inner.state.lock().expect("share state poisoned");
    let Some(generation) = state.generation.as_mut().filter(|value| value.id == id) else {
      return;
    };
    let policy = match terminal {
      Terminal::Error(error) => {
        *generation.error.lock().expect("share error poisoned") = Some(error);
        inner.config.reset_on_error
      }
      Terminal::Complete => inner.config.reset_on_complete,
    };
    // Closing the last sender wakes receivers after any buffered values.
    // Neither completion nor an error consumes a slot or inflates lag.
    let sender = generation.sender.take();
    Self::schedule_reset(inner, state, policy, None);
    drop(sender);
  }

  fn release(inner: &Arc<Self>, id: u64) {
    let mut state = inner.state.lock().expect("share state poisoned");
    let Some(generation) = state.generation.as_mut().filter(|value| value.id == id) else {
      return;
    };
    generation.refs = generation.refs.saturating_sub(1);
    if generation.refs == 0 {
      let token = generation.idle_token;
      let policy = inner.config.reset_on_ref_count_zero;
      Self::schedule_reset(inner, state, policy, Some(token));
    }
  }

  fn schedule_reset(
    inner: &Arc<Self>,
    mut state: MutexGuard<'_, State<T, E>>,
    policy: ResetPolicy,
    idle_token: Option<u64>,
  ) {
    match policy {
      ResetPolicy::Never => {}
      ResetPolicy::Immediate | ResetPolicy::Delayed(Duration::ZERO) => {
        let removed = state.generation.take();
        drop(state);
        drop(removed);
      }
      ResetPolicy::Delayed(delay) => {
        // Publish the timer while still holding the generation lock. A new
        // subscriber cannot slip between scheduling and storing its handle.
        let generation = state
          .generation
          .as_mut()
          .expect("reset requires a generation");
        let id = generation.id;
        let weak = Arc::downgrade(inner);
        let deadline = tokio::time::Instant::now() + delay;
        let task = tokio::spawn(async move {
          tokio::time::sleep_until(deadline).await;
          Self::reset(weak, id, idle_token);
        });
        if idle_token.is_some() {
          generation.idle_task = Some(task);
        } else {
          generation.terminal_task = Some(task);
        }
      }
    }
  }

  fn reset(weak: Weak<Self>, id: u64, idle_token: Option<u64>) {
    let Some(inner) = weak.upgrade() else {
      return;
    };
    let removed = {
      let mut state = inner.state.lock().expect("share state poisoned");
      let matches = state.generation.as_ref().is_some_and(|generation| {
        generation.id == id
          && idle_token.is_none_or(|token| generation.idle_token == token)
          && (generation.refs == 0 || generation.sender.is_none())
      });
      matches.then(|| state.generation.take()).flatten()
    };
    drop(removed);
  }
}

#[cfg(test)]
mod tests {
  use super::{Inner, ResetPolicy, ShareConfig, ShareError, Shared, Terminal};
  use crate::streams::{BoxStream, CapacityError, Source};
  use futures_util::stream;
  use futures_util::{FutureExt, StreamExt};
  use std::sync::Arc;
  use std::sync::atomic::{AtomicUsize, Ordering};
  use std::time::Duration;

  #[test]
  fn share_rejects_zero_capacity_and_reports_source_and_lag_errors_separately() {
    assert_eq!(ShareConfig::try_new(0), Err(CapacityError::Zero));
    assert_eq!(
      ShareConfig::try_new(usize::MAX),
      Err(CapacityError::TooLarge)
    );
    assert_eq!(ShareError::Source("closed").to_string(), "closed");
    assert_eq!(
      ShareError::<&str>::Lagged { missed: 3 }.to_string(),
      "shared view lagged and missed 3 values"
    );
  }

  #[tokio::test]
  async fn activating_before_poll_attaches_once_without_consuming_the_response() {
    let shared: Shared<u8, &str> =
      Shared::new(|| Box::pin(stream::iter([Ok(7)])), ShareConfig::new(4)).unwrap();
    let mut view = shared.events();
    view.activate();
    view.activate();
    assert_eq!(
      shared
        .inner
        .state
        .lock()
        .unwrap()
        .generation
        .as_ref()
        .unwrap()
        .refs,
      1
    );
    tokio::task::yield_now().await;
    assert_eq!(view.next().now_or_never(), Some(Some(Ok(7))));
    assert_eq!(view.next().await, None);
    view.activate();
    assert_eq!(view.next().await, None);
  }

  #[tokio::test]
  async fn a_ready_producer_yields_to_the_consumer_before_exhausting_its_source() {
    let produced = Arc::new(AtomicUsize::new(0));
    let counter = produced.clone();
    let shared: Shared<usize, &str> = Shared::new(
      move || {
        let counter = counter.clone();
        Box::pin(stream::iter(0..65_536).map(move |n| {
          counter.fetch_add(1, Ordering::SeqCst);
          Ok(n)
        }))
      },
      ShareConfig::new(64).with_ref_count_reset(ResetPolicy::Immediate),
    )
    .unwrap();
    let mut view = shared.events();
    assert!(view.next().await.is_some());
    let observed = produced.load(Ordering::SeqCst);
    assert!((1..65_536).contains(&observed));
    drop(view);
    tokio::task::yield_now().await;
    assert_eq!(produced.load(Ordering::SeqCst), observed);
  }

  #[tokio::test]
  async fn terminal_notifications_preserve_the_last_value_even_with_one_slot() {
    for terminal in [None, Some(Err("closed"))] {
      let shared: Shared<u8, &str> = Shared::new(
        move || Box::pin(stream::iter([Ok(7)].into_iter().chain(terminal))),
        ShareConfig::new(1),
      )
      .unwrap();
      let mut view = shared.events();
      assert_eq!(view.next().await, Some(Ok(7)));
      assert_eq!(
        view.next().await,
        terminal.map(|result| result.map_err(ShareError::Source))
      );
      assert_eq!(view.next().await, None);
    }
  }

  #[tokio::test]
  async fn lag_counts_only_overwritten_values_and_precedes_the_retained_error() {
    let shared: Shared<u8, &str> = Shared::new(
      || Box::pin(stream::iter([Ok(1), Ok(2), Ok(3), Err("closed")])),
      ShareConfig::new(1)
        .with_replay_latest()
        .with_error_reset(ResetPolicy::Never)
        .with_ref_count_reset(ResetPolicy::Never),
    )
    .unwrap();
    let mut view = shared.events();
    view.activate();
    let id = view.lease_generation.unwrap();
    tokio::task::yield_now().await;
    assert_eq!(
      view.next().await,
      Some(Err(ShareError::Lagged { missed: 2 }))
    );
    assert_eq!(view.next().await, Some(Ok(3)));
    assert_eq!(view.next().await, Some(Err(ShareError::Source("closed"))));
    assert_eq!(view.next().await, None);
    Inner::fanout_item(&shared.inner, id, 4);
    assert_eq!(
      shared.events().collect::<Vec<_>>().await,
      [Ok(3), Err(ShareError::Source("closed"))]
    );
  }

  #[tokio::test]
  async fn retained_share_replays_the_last_value_before_completion_or_error() {
    for terminal in [None, Some(Err("closed"))] {
      let expected = terminal.map(|result| result.map_err(ShareError::Source));
      let shared: Shared<u8, &str> = Shared::new(
        move || Box::pin(stream::iter([Ok(1), Ok(2)].into_iter().chain(terminal))),
        ShareConfig::new(4)
          .with_replay_latest()
          .with_complete_reset(ResetPolicy::Never)
          .with_error_reset(ResetPolicy::Never)
          .with_ref_count_reset(ResetPolicy::Never),
      )
      .unwrap();
      let mut first = Source::events(&shared);
      assert_eq!(first.next().await, Some(Ok(1)));
      assert_eq!(first.next().await, Some(Ok(2)));
      assert_eq!(first.next().await, expected);
      assert_eq!(first.next().await, None);
      drop(first);

      let mut late = shared.events();
      assert_eq!(late.next().now_or_never(), Some(Some(Ok(2))));
      assert_eq!(late.next().now_or_never(), Some(expected));
      assert_eq!(late.next().now_or_never(), Some(None));
    }
  }

  #[tokio::test(start_paused = true)]
  async fn late_views_do_not_extend_the_terminal_deadline() {
    let opens = Arc::new(AtomicUsize::new(0));
    let observed = opens.clone();
    let shared = Shared::new(
      move || {
        let id = observed.fetch_add(1, Ordering::SeqCst);
        Box::pin(stream::iter([Ok::<_, &'static str>(id)]))
      },
      ShareConfig::new(4)
        .with_complete_reset(ResetPolicy::Delayed(Duration::from_secs(5)))
        .with_ref_count_reset(ResetPolicy::Delayed(Duration::from_secs(20))),
    )
    .unwrap();
    assert_eq!(shared.events().collect::<Vec<_>>().await, [Ok(0)]);
    tokio::time::advance(Duration::from_secs(3)).await;
    let mut late = shared.events();
    assert_eq!(late.next().await, None);
    tokio::time::advance(Duration::from_secs(2)).await;
    tokio::task::yield_now().await;
    assert_eq!(shared.events().collect::<Vec<_>>().await, [Ok(1)]);
    assert_eq!(opens.load(Ordering::SeqCst), 2);
  }

  #[tokio::test]
  async fn stale_source_notifications_cannot_reach_a_replacement_generation() {
    let shared: Shared<u8, &str> = Shared::new(
      || Box::pin(stream::pending()),
      ShareConfig::new(4).with_ref_count_reset(ResetPolicy::Immediate),
    )
    .unwrap();
    let mut old = shared.events();
    assert!(old.next().now_or_never().is_none());
    let stale = old.lease_generation.unwrap();
    drop(old);
    let mut live = shared.events();
    assert!(live.next().now_or_never().is_none());
    let current = live.lease_generation.unwrap();
    assert_ne!(stale, current);
    // A task which has already polled its source may finish processing a
    // notification after its cancellation, even on a different runtime thread.
    Inner::fanout_item(&shared.inner, stale, 1);
    Inner::terminal(&shared.inner, stale, Terminal::Error("stale"));
    Inner::fanout_item(&shared.inner, current, 2);
    assert_eq!(live.next().now_or_never(), Some(Some(Ok(2))));
    assert!(live.next().now_or_never().is_none());
  }

  #[tokio::test]
  async fn retaining_a_session_does_not_outlive_its_final_owner() {
    let drops = Arc::new(AtomicUsize::new(0));
    let shared = Shared::new(
      pending_session(Arc::new(AtomicUsize::new(0)), drops.clone()),
      ShareConfig::new(4).with_ref_count_reset(ResetPolicy::Never),
    )
    .unwrap();
    let mut view = shared.events();
    assert!(view.next().now_or_never().is_none());
    drop(view);
    tokio::task::yield_now().await;
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    drop(shared);
    tokio::task::yield_now().await;
    assert_eq!(drops.load(Ordering::SeqCst), 1);
  }

  #[tokio::test]
  async fn a_source_can_release_the_last_owner_during_an_in_flight_poll() {
    let (tx, rx) = tokio::sync::oneshot::channel::<Shared<u8, &'static str>>();
    let receiver = std::sync::Mutex::new(Some(rx));
    let shared = Shared::new(
      move || {
        let owner = receiver.lock().unwrap().take().unwrap();
        Box::pin(stream::once(async move {
          drop(owner.await.unwrap());
          Ok(7)
        }))
      },
      ShareConfig::new(4).with_ref_count_reset(ResetPolicy::Never),
    )
    .unwrap();
    let mut view = shared.events();
    assert!(view.next().now_or_never().is_none());
    let owner = Arc::downgrade(&shared.inner);
    drop(view);
    assert!(tx.send(shared).is_ok());
    tokio::task::yield_now().await;
    assert!(owner.upgrade().is_none());
  }

  #[tokio::test(start_paused = true)]
  async fn an_expiring_idle_timer_cannot_shorten_a_renewed_lease() {
    let opens = Arc::new(AtomicUsize::new(0));
    let drops = Arc::new(AtomicUsize::new(0));
    let shared = Shared::new(
      pending_session(opens.clone(), drops.clone()),
      ShareConfig::default(),
    )
    .unwrap();
    drop(shared.events());
    assert_eq!(opens.load(Ordering::SeqCst), 0);
    let mut first = shared.events();
    assert!(first.next().now_or_never().is_none());
    let id = first.lease_generation.unwrap();
    let weak = Arc::downgrade(&shared.inner);
    drop(first);
    tokio::time::advance(Duration::from_secs(30)).await;
    let mut renewed = shared.events();
    assert!(renewed.next().now_or_never().is_none());
    drop(renewed);
    // Simulate a timer which had started its callback before abort().
    Inner::reset(weak.clone(), id, Some(0));
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::task::yield_now().await;
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    assert_eq!(opens.load(Ordering::SeqCst), 1);
    drop(shared);
    Inner::reset(weak.clone(), id, Some(1));
    assert!(weak.upgrade().is_none());
    tokio::task::yield_now().await;
    assert_eq!(drops.load(Ordering::SeqCst), 1);
  }

  #[tokio::test]
  async fn concurrent_first_demand_opens_one_cold_session() {
    let opens = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&opens);
    let shared = Shared::new(
      move || {
        observed.fetch_add(1, Ordering::SeqCst);
        Box::pin(stream::iter([Ok::<_, &'static str>(7)])) as BoxStream<_>
      },
      ShareConfig::new(8).with_ref_count_reset(ResetPolicy::Never),
    )
    .unwrap();
    let mut first = shared.events();
    let mut second = shared.events();

    let (left, right) = tokio::join!(first.next(), second.next());

    assert_eq!(left, Some(Ok(7)));
    assert_eq!(right, Some(Ok(7)));
    assert_eq!(opens.load(Ordering::SeqCst), 1);
  }

  #[tokio::test]
  async fn replay_latest_is_ref_counted_atomic_and_resets() {
    let opens = Arc::new(AtomicUsize::new(0));
    let sender = Arc::new(std::sync::Mutex::new(None));
    let observed_opens = Arc::clone(&opens);
    let observed_sender = Arc::clone(&sender);
    let shared: Shared<u8, &'static str> = Shared::new(
      move || {
        observed_opens.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<Result<u8, &'static str>>();
        *observed_sender.lock().unwrap() = Some(tx);
        Box::pin(tokio_stream::wrappers::UnboundedReceiverStream::new(rx)) as BoxStream<_>
      },
      ShareConfig::new(8)
        .with_replay_latest()
        .with_ref_count_reset(ResetPolicy::Immediate),
    )
    .unwrap();

    let mut first = shared.events();
    assert!(first.next().now_or_never().is_none());
    assert_eq!(opens.load(Ordering::SeqCst), 1);
    sender
      .lock()
      .unwrap()
      .as_ref()
      .unwrap()
      .send(Ok::<u8, &'static str>(7))
      .unwrap();
    assert_eq!(first.next().await, Some(Ok(7)));

    let mut joining = shared.events();
    assert_eq!(joining.next().now_or_never(), Some(Some(Ok(7))));

    drop(first);
    drop(joining);
    tokio::task::yield_now().await;
    let mut replacement = shared.events();
    assert!(replacement.next().now_or_never().is_none());
    assert_eq!(opens.load(Ordering::SeqCst), 2);
  }

  #[tokio::test]
  async fn final_view_immediate_reset_drops_session_tree_once() {
    struct Session(Arc<AtomicUsize>);
    impl Drop for Session {
      fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
      }
    }

    let drops = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&drops);
    let shared = Shared::new(
      move || {
        let session = Session(Arc::clone(&observed));
        Box::pin(async_stream::stream! {
          let _session = session;
          std::future::pending::<()>().await;
          yield Ok::<u8, &'static str>(0);
        }) as BoxStream<_>
      },
      ShareConfig::new(8).with_ref_count_reset(ResetPolicy::Immediate),
    )
    .unwrap();
    let mut first = shared.events();
    let mut second = shared.events();
    assert!(first.next().now_or_never().is_none());
    assert!(second.next().now_or_never().is_none());

    drop(first);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    drop(second);
    tokio::task::yield_now().await;
    assert_eq!(drops.load(Ordering::SeqCst), 1);
  }

  #[tokio::test]
  async fn terminal_reaches_current_views_before_fresh_generation() {
    let opens = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&opens);
    let shared: Shared<u8, &str> = Shared::new(
      move || {
        let generation = observed.fetch_add(1, Ordering::SeqCst);
        Box::pin(stream::iter(if generation == 0 {
          vec![Ok(1u8), Err("ended")]
        } else {
          vec![Ok(2u8)]
        })) as BoxStream<_>
      },
      ShareConfig::new(8),
    )
    .unwrap();
    let mut first = shared.events();
    let mut second = shared.events();

    let (left, right) = tokio::join!(first.next(), second.next());
    assert_eq!(left, Some(Ok(1)));
    assert_eq!(right, Some(Ok(1)));
    assert_eq!(first.next().await, Some(Err(ShareError::Source("ended"))));
    assert_eq!(second.next().await, Some(Err(ShareError::Source("ended"))));
    let mut later = shared.events();
    assert_eq!(later.next().await, Some(Ok(2)));
    drop(first);
    drop(second);
    assert_eq!(later.next().await, None);
    assert_eq!(opens.load(Ordering::SeqCst), 2);
  }

  #[tokio::test]
  async fn terminal_policy_is_independent_from_final_drop_policy() {
    let opens = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&opens);
    let shared = Shared::new(
      move || {
        observed.fetch_add(1, Ordering::SeqCst);
        Box::pin(stream::iter([Err::<u8, _>("ended")])) as BoxStream<_>
      },
      ShareConfig::new(8)
        .with_error_reset(ResetPolicy::Delayed(std::time::Duration::from_secs(60)))
        .with_ref_count_reset(ResetPolicy::Immediate),
    )
    .unwrap();
    let mut first = shared.events();

    assert_eq!(first.next().await, Some(Err(ShareError::Source("ended"))));
    drop(first);
    let mut later = shared.events();
    assert_eq!(later.next().await, Some(Err(ShareError::Source("ended"))));
    assert_eq!(opens.load(Ordering::SeqCst), 2);
  }

  #[tokio::test(start_paused = true)]
  async fn stale_terminal_timer_cannot_reset_replacement_generation() {
    let opens = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&opens);
    let shared = Shared::new(
      move || {
        let generation = observed.fetch_add(1, Ordering::SeqCst);
        if generation == 0 {
          Box::pin(stream::iter([Err::<u8, _>("ended")])) as BoxStream<_>
        } else {
          Box::pin(async_stream::stream! {
            std::future::pending::<()>().await;
            yield Ok::<u8, &'static str>(0);
          }) as BoxStream<_>
        }
      },
      ShareConfig::new(8)
        .with_error_reset(ResetPolicy::Delayed(std::time::Duration::from_secs(10)))
        .with_ref_count_reset(ResetPolicy::Immediate),
    )
    .unwrap();
    let mut first = shared.events();
    assert_eq!(first.next().await, Some(Err(ShareError::Source("ended"))));
    drop(first);
    let mut replacement = shared.events();
    assert!(replacement.next().now_or_never().is_none());

    tokio::time::advance(std::time::Duration::from_secs(10)).await;
    tokio::task::yield_now().await;
    let mut sibling = shared.events();
    assert!(sibling.next().now_or_never().is_none());
    assert_eq!(opens.load(Ordering::SeqCst), 2);
  }

  fn pending_session(
    opens: Arc<AtomicUsize>,
    drops: Arc<AtomicUsize>,
  ) -> impl Fn() -> BoxStream<Result<u8, &'static str>> + Send + Sync + 'static {
    move || {
      struct Session(Arc<AtomicUsize>);
      impl Drop for Session {
        fn drop(&mut self) {
          self.0.fetch_add(1, Ordering::SeqCst);
        }
      }
      opens.fetch_add(1, Ordering::SeqCst);
      let session = Session(Arc::clone(&drops));
      Box::pin(async_stream::stream! {
        let _session = session;
        std::future::pending::<()>().await;
        yield Ok(0);
      })
    }
  }

  #[tokio::test(start_paused = true)]
  async fn default_keep_alive_closes_after_sixty_seconds() {
    let opens = Arc::new(AtomicUsize::new(0));
    let drops = Arc::new(AtomicUsize::new(0));
    let shared = Shared::new(
      pending_session(Arc::clone(&opens), Arc::clone(&drops)),
      ShareConfig::default(),
    )
    .unwrap();
    let mut view = shared.events();
    assert!(view.next().now_or_never().is_none());
    drop(view);

    tokio::time::advance(std::time::Duration::from_secs(59)).await;
    tokio::task::yield_now().await;
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    assert_eq!(drops.load(Ordering::SeqCst), 1);
  }

  #[tokio::test(start_paused = true)]
  async fn demand_before_keep_alive_deadline_reuses_session() {
    let opens = Arc::new(AtomicUsize::new(0));
    let drops = Arc::new(AtomicUsize::new(0));
    let shared = Shared::new(
      pending_session(Arc::clone(&opens), Arc::clone(&drops)),
      ShareConfig::new(8),
    )
    .unwrap();
    let mut first = shared.events();
    assert!(first.next().now_or_never().is_none());
    drop(first);
    tokio::time::advance(std::time::Duration::from_secs(59)).await;

    let mut renewed = shared.events();
    assert!(renewed.next().now_or_never().is_none());
    tokio::time::advance(std::time::Duration::from_secs(2)).await;
    tokio::task::yield_now().await;
    assert_eq!(opens.load(Ordering::SeqCst), 1);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
  }

  #[tokio::test]
  async fn zero_keep_alive_resets_immediately() {
    let opens = Arc::new(AtomicUsize::new(0));
    let drops = Arc::new(AtomicUsize::new(0));
    let shared = Shared::new(
      pending_session(Arc::clone(&opens), Arc::clone(&drops)),
      ShareConfig::new(8).with_ref_count_reset(ResetPolicy::Delayed(std::time::Duration::ZERO)),
    )
    .unwrap();
    let mut first = shared.events();
    assert!(first.next().now_or_never().is_none());
    drop(first);
    tokio::task::yield_now().await;
    assert_eq!(drops.load(Ordering::SeqCst), 1);

    let mut replacement = shared.events();
    assert!(replacement.next().now_or_never().is_none());
    assert_eq!(opens.load(Ordering::SeqCst), 2);
  }
}
