use std::{
  collections::BTreeMap,
  ops::Deref,
  sync::{Arc, OnceLock},
};

#[cfg(test)]
mod tests;

use crate::{
  Event, Filter, StreamError,
  helpers::FilterSet,
  rx::{ObservableExt, Rx, ValueError, last_value_from},
  transport::{ManagedSocket, ManagedSocketSetupError, SocketDriver},
};

use super::{
  ClientMessage, FilterInput, NegentropyError, NegentropyOptions, NegentropyRound, Nip01Codec,
  PoolConfig, PoolConfigError, PoolDriver, PoolLivenessSource, PoolRemoval, PooledRelay,
  RelayClientFailure, RelayCountOptions, RelayCountResponse, RelayFactory, RelayIdentity,
  RelayIdentityError, RelayInformationCache, RelayMessage, RelayObservable, RelayOptions,
  RelayPoolError, RelayPublishOptions, RelayPublishResponse, RelayReqMessage, RelayReqOptions,
  RelayRequestOptions, RelaySubscriptionOptions, RelaySyncOptions, SubscriptionEvent, SyncError,
  SyncInventory, SyncMessage, SyncStore, TypedRelaySocket, WebSocketRelayFactory, protocol,
};

pub use super::{LiveRelayGroup as RelayGroup, LiveRequestOptions as GroupRequestOptions};
pub struct RelayPool<F: RelayFactory = WebSocketRelayFactory>(super::RelayPool<F>);

type WebSocket = Nip01Codec<ManagedSocket>;

// Keep the socket and its explicit driver shared with the operation API.
// Only the operation names that have different return types need a facade.
type Membership<S> = Arc<OnceLock<Result<PooledRelay<S>, RelayIdentityError>>>;

#[derive(Clone)]
pub struct Relay<S: TypedRelaySocket = WebSocket>(protocol::Relay<S>, Membership<S>);

impl Relay {
  pub fn new(url: impl Into<Arc<str>>) -> Result<(Self, SocketDriver), ManagedSocketSetupError> {
    Self::with_options(url, RelayOptions::default())
  }

  pub fn with_options(
    url: impl Into<Arc<str>>,
    options: RelayOptions,
  ) -> Result<(Self, SocketDriver), ManagedSocketSetupError> {
    protocol::Relay::websocket(url, options).map(|(relay, driver)| (relay.client(), driver))
  }
}

impl RelayPool {
  pub fn new() -> Result<(Self, PoolDriver<WebSocket>), PoolConfigError> {
    Self::with_options(PoolConfig::default())
  }

  pub fn with_options(
    config: PoolConfig,
  ) -> Result<(Self, PoolDriver<WebSocket>), PoolConfigError> {
    super::RelayPool::new(WebSocketRelayFactory, config).map(|(pool, driver)| (Self(pool), driver))
  }
}

impl<F: RelayFactory> super::RelayPool<F> {
  pub fn client(&self) -> RelayPool<F> {
    RelayPool(self.clone())
  }
}

impl<F: RelayFactory> Clone for RelayPool<F> {
  fn clone(&self) -> Self {
    self.0.client()
  }
}

impl<F: RelayFactory> Deref for RelayPool<F> {
  type Target = super::RelayPool<F>;

  fn deref(&self) -> &Self::Target {
    &self.0
  }
}

impl<F: RelayFactory> RelayPool<F> {
  pub fn with_information_cache(self, cache: Arc<dyn RelayInformationCache>) -> Self {
    Self(self.0.with_information_cache(cache))
  }

  pub fn with_liveness<T: PoolLivenessSource>(self, sources: impl IntoIterator<Item = T>) -> Self
  where
    <F::Socket as TypedRelaySocket>::ParentEvent: std::fmt::Debug + Sync,
  {
    Self(self.0.with_liveness(sources))
  }

  pub fn relay(&self, url: impl AsRef<str>) -> Result<Relay<F::Socket>, RelayPoolError<F::Error>> {
    self.0.relay(url).map(Relay::from_pooled)
  }

  pub fn remove_relay(&self, relay: &Relay<F::Socket>, close: bool) -> PoolRemoval {
    // Match the exact instance. An old handle must never close its replacement.
    let pooled = RelayIdentity::try_new(relay.url())
      .ok()
      .and_then(|id| self.0.current_relay(&id))
      .filter(|pooled| pooled.as_relay().same_instance(relay));
    match pooled {
      Some(pooled) => self.0.remove_relay(&pooled, close),
      None => PoolRemoval::NotPresent,
    }
  }

  fn clients(
    relays: BTreeMap<RelayIdentity, PooledRelay<F::Socket>>,
  ) -> BTreeMap<RelayIdentity, Relay<F::Socket>> {
    relays
      .into_iter()
      .map(|(id, pooled)| (id, Relay::from_pooled(pooled)))
      .collect()
  }

  pub fn relays(&self) -> BTreeMap<RelayIdentity, Relay<F::Socket>> {
    Self::clients(self.0.relays())
  }

  pub fn relays_observable(&self) -> Rx<BTreeMap<RelayIdentity, Relay<F::Socket>>> {
    self
      .0
      .relays_observable()
      .map(Self::clients)
      .into_cloneable_boxed()
  }

  pub fn added(&self) -> Rx<Relay<F::Socket>, StreamError> {
    self
      .0
      .added()
      .map(Relay::from_pooled)
      .into_cloneable_boxed()
  }

  pub fn removed(&self) -> Rx<Relay<F::Socket>, StreamError> {
    self
      .0
      .removed()
      .map(Relay::from_pooled)
      .into_cloneable_boxed()
  }
}

impl<S: TypedRelaySocket> protocol::Relay<S> {
  pub fn client(&self) -> Relay<S> {
    Relay(self.clone(), Default::default())
  }
}

impl<S: TypedRelaySocket> Deref for Relay<S> {
  type Target = protocol::Relay<S>;
  fn deref(&self) -> &Self::Target {
    &self.0
  }
}

impl<S: TypedRelaySocket> Relay<S> {
  pub(super) fn from_pooled(relay: PooledRelay<S>) -> Self {
    Self(
      relay.as_relay().clone(),
      Arc::new(OnceLock::from(Ok(relay))),
    )
  }

  pub(super) fn group_member(&self) -> Result<PooledRelay<S>, RelayIdentityError> {
    // A group must reuse the selected instance, even after its pool installed
    // a different connection at the same URL.
    self
      .1
      .get_or_init(|| PooledRelay::for_group(&self.0))
      .clone()
  }

  pub fn with_information_cache(self, cache: Arc<dyn RelayInformationCache>) -> Self {
    Self(self.0.with_information_cache(cache), self.1)
  }

  pub fn req(
    &self,
    filters: impl Into<FilterInput<S>>,
  ) -> RelayObservable<RelayReqMessage, S::ParentEvent> {
    self.req_with_options(filters, RelayReqOptions::default())
  }

  pub fn req_with_options(
    &self,
    filters: impl Into<FilterInput<S>>,
    options: impl Into<RelayReqOptions>,
  ) -> RelayObservable<RelayReqMessage, S::ParentEvent> {
    self.0.req_observable(filters, options)
  }

  pub fn req_with_id(
    &self,
    filters: impl Into<FilterInput<S>>,
    id: impl Into<String>,
  ) -> RelayObservable<RelayReqMessage, S::ParentEvent> {
    self.req_with_options(filters, Some(id.into()))
  }

  pub fn request(
    &self,
    filters: impl Into<FilterInput<S>>,
  ) -> RelayObservable<Event, S::ParentEvent> {
    self.0.request_observable(filters, None)
  }

  pub fn request_with_options(
    &self,
    filters: impl Into<FilterInput<S>>,
    options: RelayRequestOptions,
  ) -> RelayObservable<Event, S::ParentEvent> {
    self.0.request_observable(filters, Some(options))
  }

  pub fn request_with_id(
    &self,
    filters: impl Into<FilterInput<S>>,
    id: impl Into<String>,
  ) -> RelayObservable<Event, S::ParentEvent> {
    self.request_with_options(
      filters,
      RelayRequestOptions {
        id: Some(id.into()),
        ..self.request_options()
      },
    )
  }

  pub fn subscription(
    &self,
    filters: impl Into<FilterInput<S>>,
  ) -> RelayObservable<SubscriptionEvent, S::ParentEvent> {
    self.0.subscription_observable(filters, None)
  }

  pub fn subscription_with_options(
    &self,
    filters: impl Into<FilterInput<S>>,
    options: RelaySubscriptionOptions,
  ) -> RelayObservable<SubscriptionEvent, S::ParentEvent> {
    self.0.subscription_observable(filters, Some(options))
  }

  pub fn subscription_with_id(
    &self,
    filters: impl Into<FilterInput<S>>,
    id: impl Into<String>,
  ) -> RelayObservable<SubscriptionEvent, S::ParentEvent> {
    self.subscription_with_options(
      filters,
      RelaySubscriptionOptions {
        id: Some(id.into()),
        ..self.subscription_options()
      },
    )
  }

  pub fn count(
    &self,
    filters: impl Into<FilterSet>,
  ) -> RelayObservable<RelayCountResponse, S::ParentEvent> {
    self.0.count_observable(filters, None)
  }

  pub fn count_with_options(
    &self,
    filters: impl Into<FilterSet>,
    options: RelayCountOptions,
  ) -> RelayObservable<RelayCountResponse, S::ParentEvent> {
    self.0.count_observable(filters, Some(options))
  }

  pub fn count_with_id(
    &self,
    filters: impl Into<FilterSet>,
    id: impl Into<String>,
  ) -> RelayObservable<RelayCountResponse, S::ParentEvent> {
    self.count_with_options(
      filters,
      RelayCountOptions {
        id: Some(id.into()),
        ..self.count_options()
      },
    )
  }

  pub fn event(&self, event: Event) -> RelayObservable<RelayPublishResponse, S::ParentEvent> {
    self.0.event_observable(event)
  }

  pub async fn publish(
    &self,
    event: Event,
  ) -> Result<RelayPublishResponse, ValueError<RelayClientFailure<S::ParentEvent>>> {
    last_value_from(self.0.publish_observable(event, None)).await
  }

  pub async fn publish_with_options(
    &self,
    event: Event,
    options: RelayPublishOptions,
  ) -> Result<RelayPublishResponse, ValueError<RelayClientFailure<S::ParentEvent>>> {
    last_value_from(self.0.publish_observable(event, Some(options))).await
  }

  pub async fn auth(
    &self,
    event: Event,
  ) -> Result<RelayPublishResponse, ValueError<RelayClientFailure<S::ParentEvent>>> {
    last_value_from(self.0.auth_observable(event)).await
  }

  pub fn multiplex(
    &self,
    open: ClientMessage,
    close: Option<ClientMessage>,
    predicate: impl Fn(&RelayMessage) -> bool + Send + Sync + 'static,
  ) -> RelayObservable<RelayMessage, S::ParentEvent> {
    self.0.multiplex_observable(open, close, predicate)
  }

  pub fn negentropy(
    &self,
    store: impl Into<SyncInventory>,
    filter: Filter,
    options: NegentropyOptions,
  ) -> Rx<NegentropyRound, NegentropyError<S::ParentEvent>> {
    self.0.negentropy_observable(store, filter, options)
  }

  pub fn sync(
    &self,
    store: impl Into<SyncStore>,
    filter: Filter,
    options: RelaySyncOptions,
  ) -> Rx<SyncMessage<S::ParentEvent>, SyncError<S::ParentEvent>> {
    self.0.sync_observable(store, filter, options)
  }
}
