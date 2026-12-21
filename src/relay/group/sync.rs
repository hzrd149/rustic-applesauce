use super::PoolRelayInput;
use super::live::{Cohort, CohortStream, Fanout};
use super::{LiveRelayGroup, RelayFailure, RelayGroupError};
use crate::Filter;
use crate::relay::identity::RelayIdentity;
use crate::relay::pool::{PooledRelayError, RelayFactory, RelayPool};
use crate::relay::protocol::TypedRelaySocket;
use crate::relay::support::negentropy::{RelaySyncOptions, SyncError, SyncMessage, SyncStore};
use crate::rx::{self, ObservableExt, Rx};
use crate::streams::BoxStream;
use async_stream::try_stream;
use futures_util::StreamExt;
use std::collections::BTreeSet;
use std::fmt::Debug;

#[derive(Clone, Debug)]
pub enum GroupSyncMessage<P> {
  Message(SyncMessage<P>),
  RelayFailed {
    from: RelayIdentity,
    error: RelayFailure,
  },
}

impl<P> GroupSyncMessage<P> {
  pub fn message(&self) -> Option<&SyncMessage<P>> {
    match self {
      Self::Message(message) => Some(message),
      Self::RelayFailed { .. } => None,
    }
  }

  pub fn failure(&self) -> Option<(&RelayIdentity, &RelayFailure)> {
    match self {
      Self::Message(_) => None,
      Self::RelayFailed { from, error } => Some((from, error)),
    }
  }

  pub fn is_auth_failure(&self) -> bool
  where
    P: Debug + Send + Sync + 'static,
  {
    let cause = self
      .failure()
      .and_then(|(_, error)| error.0.downcast_ref::<PooledRelayError<SyncError<P>>>());
    matches!(cause, Some(PooledRelayError::Relay(error)) if super::is_sync_auth_failure(error))
  }
}

pub type GroupSync<P> = Rx<GroupSyncMessage<P>, RelayGroupError>;

fn sync_messages<P: Send + 'static>(
  mut source: CohortStream<SyncMessage<P>>,
) -> BoxStream<Result<GroupSyncMessage<P>, RelayGroupError>> {
  Box::pin(try_stream! {
    let mut active = BTreeSet::new();
    while let Some(update) = source.next().await {
      match update? {
        Cohort::Changed {members, replaced} => {
          active.retain(|url| members.contains(url));
          active.extend(members.iter().filter(|url| replaced.contains(*url)).cloned());
        }
        Cohort::Finished(url) => {
          active.remove(&url);
        }
        Cohort::Delivery { from, outcome } => {
          yield match outcome {
            Ok(message) => GroupSyncMessage::Message(message),
            Err(error) => GroupSyncMessage::RelayFailed { from, error },
          };
        }
      }
      if active.is_empty() {return;}
    }
  })
}

impl<F: RelayFactory> LiveRelayGroup<F>
where
  <F::Socket as TypedRelaySocket>::ParentEvent: Debug + Sync,
{
  pub fn sync(
    &self,
    store: impl Into<SyncStore>,
    filter: Filter,
  ) -> GroupSync<<F::Socket as TypedRelaySocket>::ParentEvent> {
    self.sync_with_options(store, filter, RelaySyncOptions::default())
  }

  pub fn sync_with_options(
    &self,
    store: impl Into<SyncStore>,
    filter: Filter,
    options: RelaySyncOptions,
  ) -> GroupSync<<F::Socket as TypedRelaySocket>::ParentEvent> {
    let group = self.clone();
    let store = store.into();
    rx::try_cold(move || {
      let store = store.clone();
      let filter = filter.clone();
      let options = options.clone();
      sync_messages(
        group.fanout(Vec::new().into(), Fanout::Sync, move |relay, _| {
          relay.group_sync(store.clone(), filter.clone(), options.clone())
        }),
      )
    })
    .share()
    .into_cloneable_boxed()
  }
}

impl<F: RelayFactory> RelayPool<F>
where
  <F::Socket as TypedRelaySocket>::ParentEvent: Debug + Sync,
{
  pub fn sync<K>(
    &self,
    urls: impl PoolRelayInput<K>,
    store: impl Into<SyncStore>,
    filter: Filter,
  ) -> GroupSync<<F::Socket as TypedRelaySocket>::ParentEvent> {
    self.operation_group(urls, false).sync(store, filter)
  }

  pub fn sync_with_options<K>(
    &self,
    urls: impl PoolRelayInput<K>,
    store: impl Into<SyncStore>,
    filter: Filter,
    options: RelaySyncOptions,
  ) -> GroupSync<<F::Socket as TypedRelaySocket>::ParentEvent> {
    self
      .operation_group(urls, false)
      .sync_with_options(store, filter, options)
  }
}
