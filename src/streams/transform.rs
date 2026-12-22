//! Stream transformer primitives — how one duplex layer wraps another.
//!
//! A transformer takes a [`Duplex`] and produces a new `Duplex` whose `Event`
//! type is a superset of the inner one. The rule this layer encodes is that a
//! transformer may *consume* the values it understands, but every value it does
//! not understand stays visible to the next layer as a **parent** value with its
//! concrete type intact — so no layer erases the one below it.

use super::{BoxStream, Duplex, SendError, Sender, Source};
use futures_util::StreamExt;
use futures_util::future::BoxFuture;

/// Type-preserving fan-out layer. Backends provide the bounded fan-out; this
/// wrapper makes that layer explicit and composes its parent event type.
#[derive(Clone)]
pub struct Multiplex<S> {
  inner: S,
}

impl<S> Multiplex<S> {
  /// Makes fan-out an explicit type-preserving layer.
  pub fn new(inner: S) -> Self {
    Self { inner }
  }

  /// Returns the socket wrapped by this layer.
  pub fn inner(&self) -> &S {
    &self.inner
  }
}

#[derive(Clone, Debug)]
/// Event union introduced by [`Multiplex`].
pub enum MultiplexEvent<E> {
  Parent(E),
}

#[derive(Clone, Debug)]
/// Parent-value union introduced by [`Multiplex`].
pub enum MultiplexParent<P> {
  Inner(P),
}

impl<S: Source> Source for Multiplex<S> {
  type Event = MultiplexEvent<S::Event>;

  fn events(&self) -> BoxStream<<Self as Source>::Event> {
    Box::pin(self.inner.events().map(MultiplexEvent::Parent))
  }
}

impl<S: Sender> Sender for Multiplex<S> {
  type Outbound = S::Outbound;

  fn send(&self, value: <Self as Sender>::Outbound) -> BoxFuture<'static, Result<(), SendError>> {
    self.inner.send(value)
  }

  fn try_send(&self, value: <Self as Sender>::Outbound) -> Result<(), SendError> {
    self.inner.try_send(value)
  }
}

impl<S: Duplex> Duplex for Multiplex<S> {
  fn shutdown(&self) {
    self.inner.shutdown();
  }
}

#[cfg(test)]
mod tests {
  use super::{BoxFuture, BoxStream, Duplex, Multiplex, MultiplexEvent, SendError, Sender, Source};
  use crate::streams::{Multicast, Shutdown, StreamError};
  use futures_util::{FutureExt, StreamExt};

  #[derive(Clone)]
  struct Loopback {
    messages: Multicast<u8>,
    shutdown: Shutdown,
  }

  impl Source for Loopback {
    type Event = Result<u8, StreamError>;

    fn events(&self) -> BoxStream<Self::Event> {
      self.messages.subscribe()
    }
  }

  impl Sender for Loopback {
    type Outbound = u8;

    fn send(&self, value: u8) -> BoxFuture<'static, Result<(), SendError>> {
      let this = self.clone();
      async move { this.try_send(value) }.boxed()
    }

    fn try_send(&self, value: u8) -> Result<(), SendError> {
      if self.shutdown.is_shutdown() {
        return Err(SendError::Stopped);
      }
      self.messages.send(value);
      Ok(())
    }
  }

  impl Duplex for Loopback {
    fn shutdown(&self) {
      self.shutdown.shutdown();
    }
  }

  #[tokio::test]
  async fn multiplex_forwards_writes_lag_and_shutdown_across_clones() {
    let mux = Multiplex::new(Loopback {
      messages: Multicast::new(1),
      shutdown: Shutdown::default(),
    });
    let clone = mux.clone();
    let mut fast = mux.events();
    let mut slow = clone.events();
    assert_eq!(mux.inner().messages.subscriber_count(), 2);

    mux.try_send(1).unwrap();
    let MultiplexEvent::Parent(first) = fast.next().await.unwrap();
    assert_eq!(first, Ok(1));
    clone.send(2).await.unwrap();
    let MultiplexEvent::Parent(second) = fast.next().await.unwrap();
    assert_eq!(second, Ok(2));
    let MultiplexEvent::Parent(lagged) = slow.next().await.unwrap();
    assert_eq!(lagged, Err(StreamError::Lagged { missed: 1 }));
    let MultiplexEvent::Parent(resumed) = slow.next().await.unwrap();
    assert_eq!(resumed, Ok(2));

    clone.shutdown();
    assert!(mux.inner().shutdown.is_shutdown());
    assert_eq!(mux.try_send(3), Err(SendError::Stopped));
    assert_eq!(mux.send(3).await, Err(SendError::Stopped));
  }
}
