use super::{RelayFactory, RelayPool, lock_pool};
use crate::relay::protocol::{Relay, TypedRelaySocket};
use crate::relay::support::liveness::{LivenessConnection, PoolLivenessSource};
use crate::streams::BoxStream;
use std::sync::Arc;

// Erase the source type after fixing the socket type. PoolLivenessSource has
// a generic observation method and so cannot be stored as a trait object.
pub trait PoolTracker<S: TypedRelaySocket>: Send + Sync + 'static {
  fn filter_relays(&self, urls: &[String]) -> Vec<String>;
  fn changes(&self) -> BoxStream<Vec<String>>;
  fn monitor(&self, url: &str, relay: &Relay<S>) -> LivenessConnection;
}

impl<S: TypedRelaySocket, T: PoolLivenessSource> PoolTracker<S> for T {
  fn filter_relays(&self, urls: &[String]) -> Vec<String> {
    self.filter(urls)
  }
  fn changes(&self) -> BoxStream<Vec<String>> {
    self.unhealthy_stream()
  }
  fn monitor(&self, url: &str, relay: &Relay<S>) -> LivenessConnection {
    self.observe_relay(url, relay)
  }
}

pub(super) type Trackers<S> = Arc<[Arc<dyn PoolTracker<S>>]>;

impl<F: RelayFactory> RelayPool<F> {
  pub fn with_liveness<T: PoolLivenessSource>(
    mut self,
    sources: impl IntoIterator<Item = T>,
  ) -> Self
  where
    <F::Socket as TypedRelaySocket>::ParentEvent: std::fmt::Debug + Sync,
  {
    let mut extra = Vec::new();
    let mut attachments = self.attachments.to_vec();
    for source in sources {
      // The source may retain the supplied pool. Attach before adding the
      // guard to this handle, and keep only weak links in shared pool state.
      if let Some(attachment) = source.attach_pool(&self) {
        let attachment = Arc::new(attachment);
        let mut state = lock_pool(&self.state);
        if state.shutdown {
          drop(state);
          attachment.disconnect();
        } else {
          state.attachments.retain(|entry| entry.strong_count() > 0);
          state.attachments.push(Arc::downgrade(&attachment));
          attachments.push(attachment);
        }
      }
      extra.push(Arc::new(source) as Arc<dyn PoolTracker<F::Socket>>);
    }
    self.attachments = attachments.into();
    self.liveness = self.liveness.iter().cloned().chain(extra).collect();
    self
  }

  pub fn liveness(&self) -> &[Arc<dyn PoolTracker<F::Socket>>] {
    &self.liveness
  }

  pub fn filter_relays(&self, relays: &[String]) -> Vec<String> {
    self
      .liveness
      .iter()
      .fold(relays.to_vec(), |current, source| {
        source.filter_relays(&current)
      })
  }
}
