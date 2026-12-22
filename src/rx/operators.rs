use std::collections::VecDeque;
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;
use std::time::Duration;

use futures_util::{
  StreamExt,
  future::BoxFuture,
  stream::{self, FuturesUnordered},
};
use rx_rust::disposable::{callback_disposal::CallbackDisposal, dispose_on_drop::DisposeOnDrop};
use rx_rust::observable::{Observable as RxObservable, ObservableTypes};
use rx_rust::operators::combining::{combine_latest::CombineLatest, merge::Merge};
use rx_rust::operators::creating::{
  create::Create, defer::Defer, empty::Empty, from_iter::FromIter, just::Just, never::Never,
  throw::Throw, timer::Timer,
};

use tokio::sync::mpsc;

use super::{
  BehaviorSubject, DeliveryError, Flow, ObservableExt, Observer, Rx, Termination, TokioScheduler,
};
use crate::streams::Capacity;

pub fn of<T: Clone + Send + Sync + 'static>(value: T) -> Rx<T> {
  Just::new(value).into_shared().into_cloneable_boxed()
}

pub fn from_iter<T, I>(values: I) -> Rx<T>
where
  T: Send + 'static,
  I: IntoIterator<Item = T> + Clone + Send + Sync + 'static,
{
  FromIter::new(values).into_shared().into_cloneable_boxed()
}

pub fn empty<T: 'static>() -> Rx<T> {
  Empty.with_item_type().into_shared().into_cloneable_boxed()
}

pub fn never<T: 'static>() -> Rx<T> {
  // rx-rust's Never immediately drops the observer, which prematurely runs
  // finalizers and closes channels owned by callback subscribers.
  Create::shared_boxed(|observer| {
    let guard = parking_lot::Mutex::new(observer);
    DisposeOnDrop::new(CallbackDisposal::new(move || drop(guard)))
  })
  .into_cloneable_boxed()
}

pub fn throw_error<T: 'static, E: Clone + Send + Sync + 'static>(error: E) -> Rx<T, E> {
  Throw::new(error)
    .with_item_type()
    .into_shared()
    .into_cloneable_boxed()
}

pub fn defer<T: 'static, E: 'static>(
  factory: impl Fn() -> Rx<T, E> + Send + Sync + 'static,
) -> Rx<T, E> {
  let factory = Arc::new(factory);
  Defer::new(move || factory()).into_cloneable_boxed()
}

pub(super) enum Projection<T, F> {
  Immediate(T),
  Pending(F),
}

pub(super) fn project_async<T, U, E, F, Fut>(
  source: Rx<T, E>,
  concurrency: Capacity,
  queue: Capacity,
  project: F,
) -> Rx<U, DeliveryError<E>>
where
  T: Send + 'static,
  U: Send + 'static,
  E: Send + 'static,
  F: Fn(T) -> Projection<U, Fut> + Send + Sync + 'static,
  Fut: Future<Output = U> + Send + 'static,
{
  let project = Arc::new(project);
  super::try_cold(move || {
    // Register before subscribe returns, so a hot source can emit immediately.
    // Source errors must interrupt even a full set of never-resolving jobs.
    let (sender, mut receiver) = mpsc::channel(queue.get());
    let (terminal, mut endings) = mpsc::channel(1);
    let lag = terminal.clone();
    let input = source.clone().subscribe_with_callback(
      move |item| {
        if sender.try_send(item).is_err() {
          let _ = lag.try_send(Err(DeliveryError::Lagged { missed: 1 }));
          Flow::Break(())
        } else {
          Flow::Continue(())
        }
      },
      move |termination| {
        let _ = terminal.try_send(match termination {
          Termination::Completed => Ok(()),
          Termination::Error(error) => Err(DeliveryError::Source(error)),
        });
      },
    );
    let project = project.clone();
    let mut jobs = FuturesUnordered::new();
    let mut ready = VecDeque::new();
    let mut drained = false;
    let mut complete = false;
    let mut failure = None;
    stream::poll_fn(move |cx| {
      let _active = &input;
      // A source can drop its observer without completing. Only an explicit
      // terminal notification closes a subscription.
      if let Poll::Ready(Some(end)) = endings.poll_recv(cx) {
        match end {
          Ok(()) => complete = true,
          Err(error) => failure = Some(error),
        }
      }
      // Start each job before admitting the next one. Already-ready promises
      // enter the FIFO in input order. Later completions follow wake order.
      // Both collections share one limit. Synchronous markers bypass the FIFO.
      loop {
        // A synchronous error follows any earlier immediate notifications
        // but cuts off pending promises, including already-ready results.
        if failure.is_none() {
          while let Poll::Ready(Some(value)) = jobs.poll_next_unpin(cx) {
            ready.push_back(value);
          }
        }
        if drained || jobs.len() + ready.len() >= concurrency.get() {
          break;
        }
        match receiver.poll_recv(cx) {
          Poll::Ready(Some(item)) => match project(item) {
            Projection::Immediate(value) => return Poll::Ready(Some(Ok(value))),
            Projection::Pending(job) => jobs.push(job),
          },
          Poll::Ready(None) => drained = true,
          Poll::Pending => break,
        }
      }
      if let Some(error) = failure.take() {
        return Poll::Ready(Some(Err(error)));
      }
      if let Some(value) = ready.pop_front() {
        return Poll::Ready(Some(Ok(value)));
      }
      if complete && drained && jobs.is_empty() {
        return Poll::Ready(None);
      }
      Poll::Pending
    })
  })
}

pub fn merge<T: Send + 'static, E: Send + 'static>(
  sources: impl IntoIterator<Item = Rx<T, E>>,
) -> Rx<T, E> {
  Merge::new_from_iter(sources.into_iter().collect::<Vec<_>>()).into_cloneable_boxed()
}

pub fn take_until<T, N, E>(source: Rx<T, E>, notifier: Rx<N, E>) -> Rx<T, E>
where
  T: Send + 'static,
  N: Send + 'static,
  E: Send + 'static,
{
  // RxJS stops on a notifier value or error. rx-rust also stops on a
  // notifier's silent completion, so keep that branch open until disposal.
  source
    .take_until(notifier.concat(Never.with_item_type().with_error_type()))
    .into_cloneable_boxed()
}

pub fn switch_map<T, R, E>(
  source: Rx<T, E>,
  project: impl Fn(T) -> Rx<R, E> + Send + Sync + 'static,
) -> Rx<R, E>
where
  T: Send + 'static,
  R: Send + 'static,
  E: Send + 'static,
{
  let project = Arc::new(project);
  source
    .switch_map(move |value| {
      // Projectors can acquire resources held by the previous branch.
      // Match RxJS by disposing that branch before invoking the projector.
      let project = project.clone();
      Defer::new(move || project(value))
    })
    .into_cloneable_boxed()
}

pub fn combine_latest<T: Clone + Send + 'static, E: Send + 'static>(
  sources: impl IntoIterator<Item = Rx<T, E>>,
) -> Rx<Vec<T>, E> {
  // RxJS waits for all sources to complete, even when an empty source makes
  // a complete tuple impossible. Mark an empty slot instead of ending early.
  let sources = sources.into_iter().collect::<Vec<_>>();
  Defer::new(move || {
    let marked = sources
      .into_iter()
      .map(|source| source.map(Some).default_if_empty(None));
    CombineLatest::new_from_iter(marked)
      .filter_map(|items| items.into_iter().collect::<Option<Vec<_>>>())
  })
  .into_cloneable_boxed()
}

pub fn defined<T: Send + 'static, E: Send + 'static>(source: Rx<Option<T>, E>) -> Rx<T, E> {
  source
    .filter_map(std::convert::identity)
    .into_cloneable_boxed()
}

pub fn catch_error_inline<T: Send + 'static, E: Send + 'static>(
  source: Rx<T, E>,
) -> Rx<Result<T, E>> {
  source
    .map(Ok)
    .catch(|error| Just::new(Err(error)))
    .into_cloneable_boxed()
}

pub fn with_immediate_value_or_default<T, E>(source: Rx<T, E>, default: T) -> Rx<T, E>
where
  T: Clone + Send + Sync + 'static,
  E: Send + 'static,
{
  // Merge subscribes left to right. An immediate terminal notification
  // closes the original subscription before the fallback can run.
  Defer::new(move || {
    let signalled = Arc::new(AtomicBool::new(false));
    let next = signalled.clone();
    let done = signalled.clone();
    source
      .do_before_next(move |_| next.store(true, Ordering::Release))
      .do_before_termination(move |_| done.store(true, Ordering::Release))
      .merge(Defer::new(move || {
        FromIter::new((!signalled.load(Ordering::Acquire)).then_some(default)).with_error_type()
      }))
  })
  .into_cloneable_boxed()
}

#[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
pub enum ValueError<E = Infallible> {
  #[error("no elements in sequence")]
  Empty,
  #[error("{0}")]
  Source(E),
}

pub async fn first_value_from<T: Send + 'static, E: Send + 'static>(
  source: Rx<T, E>,
) -> Result<T, ValueError<E>> {
  source
    .into_try_future()
    .await
    .map_err(ValueError::Source)?
    .ok_or(ValueError::Empty)
}

pub async fn last_value_from<T: Send + 'static, E: Send + 'static>(
  source: Rx<T, E>,
) -> Result<T, ValueError<E>> {
  source
    .last()
    .into_try_future()
    .await
    .map_err(ValueError::Source)?
    .ok_or(ValueError::Empty)
}

pub trait ObservableValue {
  type Output;
  fn current_or_next(self) -> Self::Output;
}

impl<T: Clone, E: Clone> ObservableValue for &BehaviorSubject<T, E> {
  type Output = T;

  fn current_or_next(self) -> T {
    self.value()
  }
}

impl<T: Clone, E: Clone> ObservableValue for BehaviorSubject<T, E> {
  type Output = T;

  fn current_or_next(self) -> T {
    self.value()
  }
}

impl<T: Send + 'static, E: Send + 'static> ObservableValue for Rx<T, E> {
  type Output = BoxFuture<'static, Result<T, ValueError<E>>>;

  fn current_or_next(self) -> Self::Output {
    Box::pin(first_value_from(self))
  }
}

pub fn get_observable_value<S: ObservableValue>(source: S) -> S::Output {
  source.current_or_next()
}

#[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
pub enum TimeoutError<E = Infallible> {
  #[error("{0}")]
  Elapsed(String),
  #[error("{0}")]
  Source(E),
}

pub fn simple_timeout<T, E>(
  source: Rx<T, E>,
  first: Duration,
  message: Option<String>,
) -> Rx<T, TimeoutError<E>>
where
  T: Send + 'static,
  E: Send + 'static,
{
  timeout_impl(source, Some(first), None, |_| false, message)
}

pub fn timeout_with_ignore<T, E>(
  source: Rx<T, E>,
  first: Option<Duration>,
  each: Option<Duration>,
  ignore: impl Fn(&T) -> bool + Send + Sync + 'static,
) -> Rx<T, TimeoutError<E>>
where
  T: Send + 'static,
  E: Send + 'static,
{
  timeout_impl(source, first, each, ignore, None)
}

pub fn timeout_with_ignore_or<T, E>(
  source: Rx<T, E>,
  first: Option<Duration>,
  each: Option<Duration>,
  ignore: impl Fn(&T) -> bool + Send + Sync + 'static,
  fallback: impl Fn() -> Rx<T, E> + Send + Sync + 'static,
) -> Rx<T, E>
where
  T: Send + 'static,
  E: Clone + Send + Sync + 'static,
{
  let fallback = Arc::new(fallback);
  timeout_with_ignore(source, first, each, ignore)
    .catch(move |error| match error {
      TimeoutError::Elapsed(_) => fallback(),
      TimeoutError::Source(error) => throw_error(error),
    })
    .into_cloneable_boxed()
}

fn timeout_impl<T, E>(
  source: Rx<T, E>,
  first: Option<Duration>,
  each: Option<Duration>,
  ignore: impl Fn(&T) -> bool + Send + Sync + 'static,
  message: Option<String>,
) -> Rx<T, TimeoutError<E>>
where
  T: Send + 'static,
  E: Send + 'static,
{
  let ignore = Arc::new(ignore);
  Defer::new(move || {
    // Every non-ignored value replaces the active timer. A None interval
    // disarms it without dropping the source or starting a second subscription.
    let alarm = BehaviorSubject::<Option<Duration>>::shared(first.or(each));
    let mut arm = alarm.clone();
    let mut disarm = alarm.clone();
    let values = source
      .do_before_next(move |value| {
        if !ignore(value) {
          let _ = arm.on_next(each);
        }
      })
      .do_before_termination(move |_| {
        let _ = disarm.on_next(None);
        disarm.on_termination(Termination::Completed);
      })
      .map_err(TimeoutError::Source);
    let expired = alarm
      .switch_map(|interval| match interval {
        Some(duration) => {
          Timer::new((), duration, TokioScheduler::current()).into_cloneable_boxed()
        }
        None => empty(),
      })
      .with_error_type::<TimeoutError<E>>()
      .flat_map(move |_| {
        Throw::new(TimeoutError::Elapsed(
          message.clone().unwrap_or_else(|| "Timeout".into()),
        ))
        .with_item_type()
      });
    values.merge(expired)
  })
  .into_cloneable_boxed()
}

pub struct ChainableObservable<T, E = Infallible> {
  pub observable: Rx<Option<T>, E>,
}

impl<T, E> Clone for ChainableObservable<T, E> {
  fn clone(&self) -> Self {
    Self {
      observable: self.observable.clone(),
    }
  }
}

impl<T, E> ObservableTypes for ChainableObservable<T, E> {
  type Item = Option<T>;
  type Error = E;
  type Mode = <Rx<Option<T>, E> as ObservableTypes>::Mode;
  type Disposal = <Rx<Option<T>, E> as ObservableTypes>::Disposal;
}

impl<T, E, O: Observer<Option<T>, E> + Send + 'static> RxObservable<O>
  for ChainableObservable<T, E>
{
  fn subscribe(self, observer: O) -> DisposeOnDrop<Self::Disposal> {
    self.observable.subscribe(observer)
  }
}

pub fn chainable<T, E>(observable: Rx<Option<T>, E>) -> ChainableObservable<T, E> {
  ChainableObservable { observable }
}

impl<T: Send + 'static, E: Send + 'static> ChainableObservable<T, E> {
  pub fn property<U: Send + 'static>(
    self,
    select: impl Fn(T) -> U + Send + Sync + 'static,
  ) -> ChainableObservable<U, E> {
    self.optional_property(move |item| Some(select(item)))
  }

  pub fn optional_property<U: Send + 'static>(
    self,
    select: impl Fn(T) -> Option<U> + Send + Sync + 'static,
  ) -> ChainableObservable<U, E> {
    let select = Arc::new(select);
    chainable(
      self
        .observable
        .map(move |value| value.and_then(|v| select(v)))
        .into_cloneable_boxed(),
    )
  }

  pub fn switch_property<U: Send + 'static>(
    self,
    select: impl Fn(T) -> Rx<Option<U>, E> + Send + Sync + 'static,
  ) -> ChainableObservable<U, E> {
    chainable(switch_map(self.observable, move |value| match value {
      Some(v) => select(v),
      None => Defer::new(|| Just::new(None).with_error_type().into_shared()).into_cloneable_boxed(),
    }))
  }

  pub async fn first(self) -> Result<T, ValueError<TimeoutError<E>>> {
    self.first_with(Duration::from_secs(10), None).await
  }

  pub async fn last(self) -> Result<T, ValueError<TimeoutError<E>>> {
    self.last_with(Duration::from_secs(10), None).await
  }

  pub async fn first_with(
    self,
    first: Duration,
    fallback: Option<T>,
  ) -> Result<T, ValueError<TimeoutError<E>>> {
    let result = first_value_from(simple_timeout(defined(self.observable), first, None)).await;
    fallback_on_timeout(result, fallback)
  }

  pub async fn last_with(
    self,
    first: Duration,
    fallback: Option<T>,
  ) -> Result<T, ValueError<TimeoutError<E>>> {
    let result = last_value_from(simple_timeout(defined(self.observable), first, None)).await;
    fallback_on_timeout(result, fallback)
  }
}

fn fallback_on_timeout<T, E>(
  result: Result<T, ValueError<TimeoutError<E>>>,
  fallback: Option<T>,
) -> Result<T, ValueError<TimeoutError<E>>> {
  match (&result, fallback) {
    (Err(ValueError::Source(TimeoutError::Elapsed(_))), Some(value)) => Ok(value),
    _ => result,
  }
}
