use std::collections::BTreeMap;
use std::sync::Arc;

use futures_util::{StreamExt, stream};
use tokio_util::sync::CancellationToken;

use super::{LivenessConnection, RelayLiveness, RelayLivenessSource};
use crate::relay::protocol::RelayConnectionEvent;
use crate::relay::{
  Relay, RelayFactory, RelayIdentity, RelayMessage, RelayPool, RelayStatus, TypedRelaySocket,
};
use crate::streams::TaggedMerge;

impl RelayLiveness {
  pub fn observe_relay<S: TypedRelaySocket>(
    &self,
    url: &str,
    relay: &Relay<S>,
  ) -> LivenessConnection {
    let tracker = self.clone();
    let url = url.to_owned();
    let relay = relay.clone();
    Box::pin(async move {
      tracker.note_seen(&url);
      let mut messages = relay.passive_messages();
      let mut updates = relay.status();
      let mut lifecycle = relay.connection_events();
      let mut last = None::<RelayStatus>;
      loop {
        tokio::select! {
          biased;
          _ = tracker.0.closed.cancelled() => break,
          next = updates.next() => {
            let Some(status) = next else { break };
            if last.as_ref().is_some_and(|s| status.attempts > s.attempts) {
              tracker.record_failure(&url);
            } else if status.connected && !last.as_ref().is_some_and(|s| s.connected)
              && !tracker.get_state(&url).is_some_and(|s| s.failure_count > 0) {
              tracker.record_success(&url);
            }
            last = Some(status);
          },
          // All three views close with the relay. The status view owns
          // completion, so a drained notification channel cannot spin.
          Some(next) = lifecycle.next() => {
            if let Ok(RelayConnectionEvent::Close(reason)) = next {
              tracker.record_request_failure(&url, &reason, None)
            }
          },
          Some(next) = messages.next() => match next {
            Ok(RelayMessage::NegMsg { .. } | RelayMessage::NegErr { .. } | RelayMessage::Custom(_)) | Err(_) => {},
            Ok(_) => tracker.record_success(&url),
          }
        }
      }
    })
  }

  pub fn connect_to_pool<F: RelayFactory>(&self, pool: &RelayPool<F>) -> LivenessConnection {
    let tracker = self.clone();
    let id = pool.pool_id();
    let mut members = pool.relay_stream();
    Box::pin(async move {
      let cancel = Arc::new(CancellationToken::new());
      {
        let mut connections = tracker.0.connections.lock();
        if connections.contains_key(&id) {
          return;
        }
        connections.insert(id, cancel.clone());
      }
      let _connection = Attachment {
        tracker: &tracker,
        id,
        cancel: &cancel,
      };
      let mut observers = TaggedMerge::new();
      let mut active = BTreeMap::<RelayIdentity, u64>::new();
      loop {
        tokio::select! {
          biased;
          _ = tracker.0.closed.cancelled() => break,
          _ = cancel.cancelled() => break,
          snapshot = members.next() => {
            let Some(snapshot) = snapshot else { break };
            active.retain(|url, generation| {
              let keep = snapshot.get(url).is_some_and(|relay| relay.generation() == *generation);
              if !keep { observers.remove(url); }
              keep
            });
            for (url, relay) in snapshot {
              if active.insert(url.clone(), relay.generation()).is_none() {
                let observer = tracker.observe_relay(url.as_str(), relay.as_relay());
                observers.insert(url, stream::once(observer));
              }
            }
          }
          _ = observers.next(), if !observers.is_empty() => {}
        }
      }
    })
  }

  pub fn disconnect_from_pool<F: RelayFactory>(&self, pool: &RelayPool<F>) {
    if let Some(cancel) = self.0.connections.lock().remove(&pool.pool_id()) {
      cancel.cancel();
    }
  }
}

struct Attachment<'a> {
  tracker: &'a RelayLiveness,
  id: usize,
  cancel: &'a Arc<CancellationToken>,
}

impl Drop for Attachment<'_> {
  fn drop(&mut self) {
    // A replacement may have attached before a cancelled observer unwinds.
    self
      .tracker
      .0
      .connections
      .lock()
      .retain(|id, cancel| *id != self.id || !Arc::ptr_eq(self.cancel, cancel));
  }
}
