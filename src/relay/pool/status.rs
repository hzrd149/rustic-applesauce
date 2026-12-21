use super::{PoolTermination, PooledRelay, RelayFactory, RelayPool};
use crate::relay::identity::RelayIdentity;
use crate::relay::protocol::{RelayStatus, TypedRelaySocket};
use crate::rx::{self, Rx};
use crate::streams::{BoxStream, TaggedMerge};
use async_stream::stream;
use futures_util::{Stream, StreamExt};
use indexmap::IndexMap;
use std::collections::BTreeMap;
use std::convert::Infallible;

pub type RelayStatuses = BTreeMap<RelayIdentity, RelayStatus>;

impl<F: RelayFactory> RelayPool<F> {
  /// One current status per relay, without acquiring any connection leases.
  pub fn status(&self) -> Rx<RelayStatuses> {
    let pool = self.clone();
    let statuses = rx::cold(move || {
      let snapshots = pool
        .relay_stream()
        .map(|members| Ok::<_, Infallible>(members.into_iter().collect()));
      observe_status(snapshots, false)
        .map(|snapshot| snapshot.expect("pool membership changes are infallible"))
    });
    rx::share_replay(statuses, 1, true)
  }
}

pub(in crate::relay) fn observe_status<S, E>(
  membership: impl Stream<Item = Result<IndexMap<RelayIdentity, PooledRelay<S>>, E>> + Send + 'static,
  incremental: bool,
) -> BoxStream<Result<RelayStatuses, E>>
where
  S: TypedRelaySocket,
  E: Send + 'static,
{
  Box::pin(stream! {
    let mut membership = Box::pin(membership);
    let mut active = BTreeMap::<RelayIdentity, PooledRelay<S>>::new();
    let mut current = RelayStatuses::new();
    let mut changes = TaggedMerge::new();
    let mut open = true;
    loop {
      tokio::select! {
        biased;
        next = membership.next(), if open => {
          let Some(next) = next else {
            open = false;
            continue;
          };
          let next = match next {
            Ok(next) => next,
            Err(error) => { yield Err(error); return; }
          };
          // Group status starts each membership with an empty record and
          // accumulates each member's first state. Pool status is atomic.
          if incremental {
            current.clear();
            active.clear();
            changes = TaggedMerge::new();
            yield Ok(current.clone());
          }
          let removed = active.iter().filter_map(|(url, old)| {
            let retained = next.get(url).is_some_and(|handle| handle.same_instance(old));
            (!retained).then(|| url.clone())
          }).collect::<Vec<_>>();
          for url in removed {
            changes.remove(&url);
            let old = active.remove(&url).expect("removed generation was active");
            // Closing a relay first reports disconnect, then stops accepting
            // work. Preserve both changes even if the status watch coalesces
            // them before the membership notification reaches this task.
            if old.entry.termination.status() == Some(PoolTermination::Removed) {
              let mut status = current[&url].clone();
              if status.connected {
                status.connected = false;
                current.insert(url.clone(), status.clone());
                yield Ok(current.clone());
              }
              if status.ready {
                status.ready = false;
                status.authenticated = false;
                status.authenticated_as = None;
                status.authenticated_pubkeys.clear();
                status.authentications.clear();
                status.challenge = None;
                current.insert(url.clone(), status);
                yield Ok(current.clone());
              }
            }
            current.remove(&url);
          }
          for (url, relay) in next {
            if active.contains_key(&url) { continue; }
            // Subscribe before reading the initial status. An intervening
            // status update is either in this snapshot or in the next poll.
            changes.insert(url.clone(), relay.as_relay().status());
            current.insert(url.clone(), relay.as_relay().current_status());
            active.insert(url, relay);
            if incremental {
              yield Ok(current.clone());
            }
          }
          if !incremental {
            yield Ok(current.clone());
          }
        }
        value = changes.next(), if !changes.is_empty() => {
          if let Some(item) = value
            && current.get(&item.key) != Some(&item.value)
          {
            current.insert(item.key, item.value);
            yield Ok(current.clone());
          }
        }
        else => return,
      }
    }
  })
}
