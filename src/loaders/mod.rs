use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{StreamExt, stream};
use tokio::time::Sleep;

use crate::rx::{self, DeliveryError, Rx};
use crate::streams::{BoxStream, Capacity};
use crate::{Event, Filter};

mod batch;
mod count;
mod dns;
pub mod helpers;
mod logging;
pub mod operators;
mod pointers;
mod pool;
mod social;
mod sync;
mod tags;
mod timeline;

pub use batch::{
  BatchLoaderOptions, InflightOptions, Loader, batch_loader, batch_loader_with_output,
};
pub use count::*;
pub use dns::*;
pub use logging::{LoaderLog, LoaderLogger};
pub use pointers::*;
pub use social::*;
pub use sync::*;
pub use tags::*;
pub use timeline::*;

pub type Load<T> = Rx<T, LoaderError>;
pub type LoadStream<T> = BoxStream<Result<T, LoaderError>>;
pub type Stage<I, O> = Arc<dyn Fn(Vec<I>) -> Load<O> + Send + Sync>;
pub type NostrRequest = Arc<dyn UpstreamPool>;
pub type CacheRequest = Arc<dyn Fn(Vec<Filter>) -> Load<CacheEmission> + Send + Sync>;

#[derive(Debug, Clone)]
pub enum LoaderAuthError {
  Message(String),
  Relay(Arc<dyn std::error::Error + Send + Sync>),
}

impl std::fmt::Display for LoaderAuthError {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    match self {
      Self::Message(message) => f.write_str(message),
      Self::Relay(error) => std::fmt::Display::fmt(error, f),
    }
  }
}

impl std::error::Error for LoaderAuthError {
  fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
    match self {
      Self::Message(_) => None,
      Self::Relay(error) => Some(error.as_ref()),
    }
  }
}

impl PartialEq for LoaderAuthError {
  fn eq(&self, other: &Self) -> bool {
    match (self, other) {
      (Self::Message(a), Self::Message(b)) => a == b,
      (Self::Relay(a), Self::Relay(b)) => Arc::ptr_eq(a, b),
      _ => false,
    }
  }
}

impl Eq for LoaderAuthError {}

impl From<String> for LoaderAuthError {
  fn from(value: String) -> Self {
    Self::Message(value)
  }
}

impl From<&str> for LoaderAuthError {
  fn from(value: &str) -> Self {
    value.to_owned().into()
  }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LoaderError {
  #[error("count failed: {0:?}")]
  Count(CountFailure),
  #[error("{0} must be positive and at most 2147483647 ms")]
  InvalidTimeout(String),
  #[error("events at a boundary second cannot be fully paged")]
  Boundary,
  #[error("request failed: {0}")]
  Request(String),
  #[error("authentication failed: {0}")]
  Authentication(#[source] LoaderAuthError),
  #[error("invalid option: {0}")]
  Invalid(&'static str),
  #[error("request timed out")]
  Timeout,
  #[error("loader capacity reached")]
  Saturated,
  #[error("subscriber missed {missed} values")]
  Lagged { missed: u64 },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CacheEmission {
  Event(Event),
  Release,
}

pub trait UpstreamPool: Send + Sync + 'static {
  fn request(&self, relays: Vec<String>, filters: Vec<Filter>) -> Load<Event>;
}

impl<F> UpstreamPool for F
where
  F: Fn(Vec<String>, Vec<Filter>) -> Load<Event> + Send + Sync + 'static,
{
  fn request(&self, relays: Vec<String>, filters: Vec<Filter>) -> Load<Event> {
    self(relays, filters)
  }
}

impl UpstreamPool for NostrRequest {
  fn request(&self, relays: Vec<String>, filters: Vec<Filter>) -> Load<Event> {
    self.as_ref().request(relays, filters)
  }
}

#[derive(Clone)]
pub enum Input<T> {
  Static(T),
  Live(Load<T>),
}

impl<T> From<T> for Input<T> {
  fn from(value: T) -> Self {
    Self::Static(value)
  }
}

impl<T> From<Load<T>> for Input<T> {
  fn from(value: Load<T>) -> Self {
    Self::Live(value)
  }
}

impl<T: Send + 'static> From<Rx<T>> for Input<T> {
  fn from(value: Rx<T>) -> Self {
    use crate::rx::ObservableExt;
    Self::Live(value.with_error_type().into_cloneable_boxed())
  }
}

impl<T: Clone + Send + 'static> Input<T> {
  fn into_stream(self) -> LoadStream<T> {
    match self {
      Self::Static(value) => Box::pin(stream::iter([Ok(value)])),
      Self::Live(source) => rx::primed(read(source)),
    }
  }
}

impl<T: Default> Default for Input<T> {
  fn default() -> Self {
    Self::Static(T::default())
  }
}

pub fn values<T: Clone + Send + Sync + 'static>(items: Vec<T>) -> Load<T> {
  use crate::rx::ObservableExt;
  rx::from_iter(items)
    .with_error_type()
    .into_cloneable_boxed()
}

pub fn read<T: Send + 'static>(source: Load<T>) -> LoadStream<T> {
  read_with_capacity(source, 4096)
}

fn read_with_capacity<T: Send + 'static>(source: Load<T>, capacity: usize) -> LoadStream<T> {
  let cap = Capacity::new(capacity).expect("positive stream capacity");
  Box::pin(rx::try_bounded(source, cap).map(|result| {
    result.map_err(|error| match error {
      DeliveryError::Source(e) => e,
      DeliveryError::Lagged { missed } => LoaderError::Lagged { missed },
    })
  }))
}

async fn deadline(timeout: Option<Duration>) {
  match timeout {
    Some(duration) => tokio::time::sleep(duration).await,
    None => std::future::pending().await,
  }
}

// Coalesce progress independently of lifecycle transitions. A burst can
// update thousands of counters before the same timer produces one snapshot.
#[derive(Default)]
struct ProgressTimer(Option<Pin<Box<Sleep>>>);

impl ProgressTimer {
  fn schedule(&mut self) {
    self
      .0
      .get_or_insert_with(|| Box::pin(tokio::time::sleep(Duration::from_millis(250))));
  }

  fn clear(&mut self) {
    self.0 = None;
  }

  async fn tick(&mut self) {
    match self.0.as_mut() {
      Some(timer) => timer.await,
      None => std::future::pending().await,
    }
  }
}

fn timed<T: Send + 'static>(source: LoadStream<T>, timeout: Option<Duration>) -> LoadStream<T> {
  Box::pin(async_stream::stream! {
    let timer = deadline(timeout);
    tokio::pin!(timer);
    let mut source = source;
    loop {
      tokio::select! {
        biased;
        () = &mut timer => { yield Err(LoaderError::Timeout); break; }
        item = source.next() => match item {
          Some(item) => yield item,
          None => break,
        }
      }
    }
  })
}

fn recent<K: std::hash::Hash + Eq>() -> lru::LruCache<K, ()> {
  lru::LruCache::new(std::num::NonZeroUsize::new(16_384).expect("positive event memory capacity"))
}

#[cfg(test)]
mod tests;
