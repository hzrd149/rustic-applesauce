use super::{PooledRelay, PooledRelayError};
use crate::relay::protocol::{
  FilterInput as RelayFilterInput, PublishAck, RelayClientError, RelayCountOptions,
  RelayCountResponse, RelayPublishOptions, RelayReqMessage, RelayReqOptions, RelayRequestOptions,
  RelaySubscriptionOptions, SubscriptionEvent, TypedRelaySocket,
};
use crate::streams::OperationSpec;
use crate::{Event, Filter};
use std::time::Duration;

pub type PooledOperation<T, P> = OperationSpec<T, PooledRelayError<RelayClientError<P>>, ()>;

impl<S: TypedRelaySocket> PooledRelay<S> {
  pub fn raw_req(
    &self,
    filters: impl Into<RelayFilterInput<S>>,
    id: Option<String>,
  ) -> PooledOperation<RelayReqMessage, S::ParentEvent> {
    self.guard(self.entry.relay.raw_req(filters, id))
  }

  pub fn req_with_options(
    &self,
    filters: impl Into<RelayFilterInput<S>>,
    options: RelayReqOptions,
  ) -> PooledOperation<RelayReqMessage, S::ParentEvent> {
    self.guard(self.entry.relay.req_with_options(filters, options))
  }

  pub(in crate::relay) fn req_lifecycle(
    &self,
    filters: impl Into<RelayFilterInput<S>>,
    options: RelayRequestOptions,
    finite: bool,
  ) -> PooledOperation<RelayReqMessage, S::ParentEvent> {
    if finite {
      self.guard_finite(self.entry.relay.request_messages(
        filters.into(),
        options,
        crate::relay::protocol::RequestKind::Group,
      ))
    } else {
      self.guard(self.entry.relay.req_lifecycle(filters, options))
    }
  }

  pub fn request_with_options(
    &self,
    filters: impl Into<RelayFilterInput<S>>,
    options: RelayRequestOptions,
  ) -> PooledOperation<Event, S::ParentEvent> {
    self.guard_finite(self.entry.relay.request_with_options(filters, options))
  }

  pub fn subscription_with_options(
    &self,
    filters: impl Into<RelayFilterInput<S>>,
    options: RelaySubscriptionOptions,
  ) -> PooledOperation<SubscriptionEvent, S::ParentEvent> {
    self.guard(self.entry.relay.subscription_with_options(filters, options))
  }

  pub fn count(&self, filters: Vec<Filter>) -> PooledOperation<RelayCountResponse, S::ParentEvent> {
    self.guard(self.entry.relay.count(filters))
  }

  pub fn count_with_timeout(
    &self,
    filters: Vec<Filter>,
    timeout: Duration,
  ) -> PooledOperation<RelayCountResponse, S::ParentEvent> {
    self.guard(self.entry.relay.count_with_timeout(filters, timeout))
  }

  pub fn count_with_options(
    &self,
    filters: Vec<Filter>,
    options: RelayCountOptions,
  ) -> PooledOperation<RelayCountResponse, S::ParentEvent> {
    self.guard(self.entry.relay.count_with_options(filters, options))
  }

  pub fn event(&self, event: Event) -> PooledOperation<PublishAck, S::ParentEvent> {
    self.guard(self.entry.relay.event(event))
  }

  pub fn publish_with_options(
    &self,
    event: Event,
    options: RelayPublishOptions,
  ) -> PooledOperation<PublishAck, S::ParentEvent> {
    self.guard(self.entry.relay.publish_with_options(event, options))
  }
}

use crate::relay::support::negentropy::{
  NegentropyError, RelaySyncOptions, SyncError, SyncMessage, SyncStore,
};
use async_stream::try_stream;
use futures_util::StreamExt;

pub type PooledSync<P> = OperationSpec<SyncMessage<P>, PooledRelayError<SyncError<P>>, ()>;

impl<S: TypedRelaySocket> PooledRelay<S> {
  pub fn sync(
    &self,
    store: impl Into<SyncStore>,
    filter: Filter,
    mut options: RelaySyncOptions,
  ) -> PooledSync<S::ParentEvent> {
    options.relay = Some(self.identity().to_string());
    self.guard_finite(self.as_relay().sync(store, filter, options))
  }

  pub(in crate::relay) fn group_sync(
    &self,
    store: SyncStore,
    filter: Filter,
    mut options: RelaySyncOptions,
  ) -> PooledSync<S::ParentEvent> {
    let relay = self.as_relay().clone();
    options.relay = Some(self.identity().to_string());
    let sync = relay.sync(store, filter, options);
    self.guard_finite(OperationSpec::new(move || {
      let relay = relay.clone();
      let sync = sync.clone();
      let checked = try_stream! {
        if !relay.get_supported().await.is_some_and(|supported| supported.contains(&77)) {
          Err(SyncError::Negentropy(NegentropyError::Unsupported))?;
        }
        let mut work = sync.activate().boxed();
        while let Some(value) = work.next().await {
          yield value?;
        }
      };
      Ok(((), Box::pin(checked)))
    }))
  }
}
