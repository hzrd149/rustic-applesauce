use std::sync::Arc;

use async_trait::async_trait;
use futures_util::{Stream, TryStreamExt, future::BoxFuture};

use super::SignerError;
use crate::{Event, Filter, streams::BoxStream};

pub type NostrSubscription = BoxStream<Result<Event, SignerError>>;
pub type NostrSubscriptionMethod =
  dyn Fn(&[String], &[Filter]) -> Result<NostrSubscription, SignerError> + Send + Sync;
pub type NostrPublishMethod =
  dyn Fn(&[String], Event) -> BoxFuture<'static, Result<(), SignerError>> + Send + Sync;

/// A subscription is acquired before publishing its corresponding request.
/// Dropping the stream releases the subscription.
#[async_trait]
pub trait NostrPool: Send + Sync {
  /// Wait for the reply subscription before publishing a request. Pools
  /// that can observe the REQ write should override the synchronous default.
  async fn subscribe(
    &self,
    relays: &[String],
    filters: &[Filter],
  ) -> Result<NostrSubscription, SignerError> {
    self.subscription(relays, filters)
  }

  fn subscription(
    &self,
    relays: &[String],
    filters: &[Filter],
  ) -> Result<NostrSubscription, SignerError>;
  async fn publish(&self, relays: &[String], event: Event) -> Result<(), SignerError>;
}

#[derive(Clone, Default)]
pub struct NostrConnectionMethodsOptions {
  pub pool: Option<Arc<dyn NostrPool>>,
  pub subscription_method: Option<Arc<NostrSubscriptionMethod>>,
  pub publish_method: Option<Arc<NostrPublishMethod>>,
}

impl NostrConnectionMethodsOptions {
  // A publish observable is acknowledged on completion. Its intermediate
  // values carry no RPC result and can be dropped as they arrive.
  pub fn with_publish_stream<F, S, T>(mut self, publish: F) -> Self
  where
    F: Fn(&[String], Event) -> S + Send + Sync + 'static,
    S: Stream<Item = Result<T, SignerError>> + Send + 'static,
    T: Send + 'static,
  {
    self.publish_method = Some(Arc::new(move |relays, event| {
      let stream = publish(relays, event);
      Box::pin(stream.try_for_each(|_| async {
        tokio::task::consume_budget().await;
        Ok(())
      }))
    }));
    self
  }
}

// Keep the pool itself when only publishing is overridden. Wrapping its
// synchronous method in a closure would lose the readiness signal.
enum SubscriptionSource {
  Pool(Arc<dyn NostrPool>),
  Method(Arc<NostrSubscriptionMethod>),
}

struct ConnectionMethods {
  subscribe: SubscriptionSource,
  publish: Arc<NostrPublishMethod>,
}

#[async_trait]
impl NostrPool for ConnectionMethods {
  async fn subscribe(
    &self,
    relays: &[String],
    filters: &[Filter],
  ) -> Result<NostrSubscription, SignerError> {
    match &self.subscribe {
      SubscriptionSource::Pool(pool) => pool.subscribe(relays, filters).await,
      SubscriptionSource::Method(method) => method(relays, filters),
    }
  }

  fn subscription(
    &self,
    relays: &[String],
    filters: &[Filter],
  ) -> Result<NostrSubscription, SignerError> {
    match &self.subscribe {
      SubscriptionSource::Pool(pool) => pool.subscription(relays, filters),
      SubscriptionSource::Method(method) => method(relays, filters),
    }
  }

  async fn publish(&self, relays: &[String], event: Event) -> Result<(), SignerError> {
    (self.publish)(relays, event).await
  }
}

/// Explicit methods override the supplied pool. Missing capabilities fall back
/// independently, without mutable process-wide defaults.
pub fn get_connection_methods(
  options: NostrConnectionMethodsOptions,
  fallback: Option<NostrConnectionMethodsOptions>,
) -> Result<Arc<dyn NostrPool>, SignerError> {
  let mut subscribe = None;
  let mut publish = None;
  for methods in [Some(options), fallback].into_iter().flatten() {
    subscribe = subscribe.or(methods.subscription_method.map(SubscriptionSource::Method));
    publish = publish.or(methods.publish_method);
    if let Some(pool) = methods.pool {
      subscribe.get_or_insert_with(|| SubscriptionSource::Pool(pool.clone()));
      publish.get_or_insert_with(|| {
        Arc::new(move |relays, event| {
          let writer = pool.clone();
          let targets = relays.to_vec();
          Box::pin(async move { writer.publish(&targets, event).await })
        })
      });
    }
  }
  Ok(Arc::new(ConnectionMethods {
    subscribe: subscribe.ok_or(SignerError::Unavailable)?,
    publish: publish.ok_or(SignerError::Unavailable)?,
  }))
}
