use super::MessageError;
use crate::loaders::{LoaderError, SyncLoaderMethods, SyncLoaderPool};
use crate::relay::protocol::{
  RelayAuthOptions, RelayAuthenticateOptions, RelayPublishOptions, RelayStatus,
  RelaySubscriptionOptions, TypedRelaySocket,
};
use crate::relay::{
  GroupCompletion, GroupSubscriptionOptions, LiveRequestOptions, RelayFactory, RelayPool,
};
use crate::rx::{self, ObservableExt, Rx};
use crate::signers::Signer;
use crate::store::EventStore;
use crate::{Event, Filter};
use async_trait::async_trait;
use std::fmt::Debug;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, thiserror::Error)]
#[error("{0}")]
pub struct MessageRelayError(#[source] pub Arc<dyn std::error::Error + Send + Sync>);

impl PartialEq for MessageRelayError {
  fn eq(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.0, &other.0)
  }
}
impl Eq for MessageRelayError {}

fn cause(error: impl std::error::Error + Send + Sync + 'static) -> MessageError {
  MessageRelayError(Arc::new(error)).into()
}

#[async_trait]
pub trait MessagePool: Send + Sync + 'static {
  fn request(&self, relays: Vec<String>, filters: Vec<Filter>) -> Rx<Event, MessageError>;
  fn request_all(&self, relays: Vec<String>, filters: Vec<Filter>) -> Rx<Event, MessageError> {
    self.request(relays, filters)
  }
  fn subscription(&self, relays: Vec<String>, filters: Vec<Filter>) -> Rx<Event, MessageError>;
  async fn publish(&self, relays: Vec<String>, event: Event) -> Result<(), MessageError>;

  fn sync_methods(self: Arc<Self>, _store: &EventStore) -> SyncLoaderMethods {
    SyncLoaderMethods::new(move |url, filters, options| {
      self
        .read_with_auth(vec![url], filters, false, options.auth)
        .map_err(as_loader_error)
        .into_cloneable_boxed()
    })
  }

  fn read_with_auth(
    &self,
    relays: Vec<String>,
    filters: Vec<Filter>,
    live: bool,
    _auth: RelayAuthOptions,
  ) -> Rx<Event, MessageError> {
    if live {
      self.subscription(relays, filters)
    } else {
      self.request(relays, filters)
    }
  }
  async fn publish_with_auth(
    &self,
    relays: Vec<String>,
    event: Event,
    _auth: RelayAuthOptions,
  ) -> Result<(), MessageError> {
    self.publish(relays, event).await
  }
  async fn publish_observed(
    &self,
    relays: Vec<String>,
    event: Event,
    auth: RelayAuthOptions,
  ) -> Result<Vec<String>, MessageError> {
    self
      .publish_with_auth(relays, event, auth)
      .await
      .map(|()| Vec::new())
  }
  fn relay_status(&self, _url: &str) -> Option<Rx<RelayStatus>> {
    None
  }
  async fn authenticate(
    &self,
    _url: &str,
    _signer: Arc<dyn Signer>,
    _signal: CancellationToken,
  ) -> Result<(), MessageError> {
    Err(MessageError::NoAuthRequest)
  }
}

#[async_trait]
impl<F: RelayFactory> MessagePool for RelayPool<F>
where
  <F::Socket as TypedRelaySocket>::ParentEvent: Debug + Sync,
{
  fn sync_methods(self: Arc<Self>, store: &EventStore) -> SyncLoaderMethods {
    self.as_ref().clone().into_sync_methods(store)
  }
  fn request(&self, relays: Vec<String>, filters: Vec<Filter>) -> Rx<Event, MessageError> {
    self.read_with_auth(relays, filters, false, RelayAuthOptions::default())
  }
  fn request_all(&self, relays: Vec<String>, filters: Vec<Filter>) -> Rx<Event, MessageError> {
    self
      .request_with_options(
        relays,
        filters,
        LiveRequestOptions {
          complete: GroupCompletion::custom(|| |_| Ok(false)),
          ..Default::default()
        },
      )
      .map_err(cause)
      .into_cloneable_boxed()
  }
  fn subscription(&self, relays: Vec<String>, filters: Vec<Filter>) -> Rx<Event, MessageError> {
    self.read_with_auth(relays, filters, true, RelayAuthOptions::default())
  }
  async fn publish(&self, relays: Vec<String>, event: Event) -> Result<(), MessageError> {
    MessagePool::publish_with_auth(self, relays, event, RelayAuthOptions::default()).await
  }
  fn read_with_auth(
    &self,
    relays: Vec<String>,
    filters: Vec<Filter>,
    live: bool,
    auth: RelayAuthOptions,
  ) -> Rx<Event, MessageError> {
    let subscription = GroupSubscriptionOptions {
      relay: Some(RelaySubscriptionOptions {
        auth,
        ..Default::default()
      }),
      ..Default::default()
    };
    let source = if live {
      self.subscription_with_options(relays, filters, subscription)
    } else {
      self.request_with_options(
        relays,
        filters,
        LiveRequestOptions {
          subscription,
          ..Default::default()
        },
      )
    };
    source.map_err(cause).into_cloneable_boxed()
  }
  async fn publish_with_auth(
    &self,
    relays: Vec<String>,
    event: Event,
    auth: RelayAuthOptions,
  ) -> Result<(), MessageError> {
    self.publish_observed(relays, event, auth).await.map(drop)
  }
  async fn publish_observed(
    &self,
    relays: Vec<String>,
    event: Event,
    auth: RelayAuthOptions,
  ) -> Result<Vec<String>, MessageError> {
    let results = self
      .publish_with_options(
        relays,
        event,
        RelayPublishOptions {
          auth,
          ..Default::default()
        },
      )
      .await
      .map_err(cause)?;
    let accepted: Vec<_> = results
      .into_iter()
      .filter(|answer| answer.ok)
      .map(|answer| answer.from.to_string())
      .collect();
    if accepted.is_empty() {
      Err(MessageError::Rejected)
    } else {
      Ok(accepted)
    }
  }
  fn relay_status(&self, url: &str) -> Option<Rx<RelayStatus>> {
    let relay = self.relay(url).ok()?;
    Some(rx::cold(move || relay.as_relay().status()))
  }
  async fn authenticate(
    &self,
    url: &str,
    signer: Arc<dyn Signer>,
    signal: CancellationToken,
  ) -> Result<(), MessageError> {
    let relay = self.relay(url).map_err(cause)?;
    let result = relay
      .as_relay()
      .authenticate_with_signer(
        signer.as_ref(),
        RelayAuthenticateOptions {
          signal,
          ..Default::default()
        },
      )
      .await
      .map_err(cause)?;
    if result.accepted {
      Ok(())
    } else {
      Err(MessageError::Rejected)
    }
  }
}

pub(crate) fn as_loader_error(error: MessageError) -> LoaderError {
  LoaderError::Request(error.to_string())
}
