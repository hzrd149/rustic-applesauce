use std::fmt::{Debug, Display};
use std::sync::Arc;

use futures_util::stream;

use crate::relay::{
  PooledRelay, PooledRelayError, RelayFactory, RelayPool, RelayRequestOptions, RelaySyncOptions,
  SyncMessage, TypedRelaySocket,
};
use crate::rx::{self, ObservableExt, rx_rust::operators::creating::defer::Defer};
use crate::store::EventStore;
use crate::{Event, Filter};

use super::{
  Load, LoaderAuthError, LoaderError, SyncLoaderMethods, SyncLoaderPool, SyncLoaderRelay,
  SyncMethodOptions, SyncResult, UpstreamPool,
};
use crate::relay::group::{is_request_auth_failure, is_sync_auth_failure};

impl<F: RelayFactory> UpstreamPool for RelayPool<F>
where
  <F::Socket as TypedRelaySocket>::ParentEvent: Debug + Sync,
{
  fn request(&self, relays: Vec<String>, filters: Vec<Filter>) -> Load<Event> {
    RelayPool::request(self, relays, filters)
      .map_err(request_error)
      .into_cloneable_boxed()
  }
}

pub(super) fn request_error(error: impl Display) -> LoaderError {
  LoaderError::Request(error.to_string())
}

pub(super) fn pooled_error<E: std::error::Error + Send + Sync + 'static>(
  error: PooledRelayError<E>,
  auth: fn(&E) -> bool,
) -> LoaderError {
  match error {
    PooledRelayError::Lagged { missed } => LoaderError::Lagged { missed },
    PooledRelayError::Relay(error) if auth(&error) => {
      LoaderError::Authentication(LoaderAuthError::Relay(Arc::new(error)))
    }
    other => request_error(other),
  }
}

fn max_limit(doc: serde_json::Value) -> Option<usize> {
  usize::try_from(doc.get("max_limit")?.as_u64()?).ok()
}

fn message<P: Debug>(message: SyncMessage<P>) -> SyncResult {
  match message {
    SyncMessage::Received { from, event } => SyncResult::Received { from, event },
    SyncMessage::Sent {
      from,
      event,
      response,
    } => SyncResult::Sent {
      from,
      event,
      response,
    },
    SyncMessage::SendFailed { from, event, error } => SyncResult::SendFailed {
      from,
      event,
      error: request_error(error),
    },
  }
}

pub(super) fn on_relay<P: SyncLoaderPool, T: Send + 'static>(
  pool: P,
  url: String,
  operation: impl Fn(P::Relay) -> Load<T> + Clone + Send + Sync + 'static,
) -> Load<T> {
  Defer::new(move || match pool.relay(&url) {
    Ok(relay) => operation(relay),
    Err(error) => rx::try_cold(move || stream::iter([Err(error.clone())])),
  })
  .into_cloneable_boxed()
}

impl<F: RelayFactory> SyncLoaderPool for RelayPool<F>
where
  <F::Socket as TypedRelaySocket>::ParentEvent: Debug + Sync,
{
  type Relay = PooledRelay<F::Socket>;

  fn relay(&self, url: &str) -> Result<Self::Relay, LoaderError> {
    RelayPool::relay(self, url).map_err(request_error)
  }

  fn filter_relays(&self, urls: &[String]) -> Vec<String> {
    RelayPool::filter_relays(self, urls)
  }
}

impl<S: TypedRelaySocket> SyncLoaderRelay for PooledRelay<S>
where
  S::ParentEvent: Debug + Sync,
{
  fn request(&self, filters: Vec<Filter>, options: SyncMethodOptions) -> Load<Event> {
    let request = self.request_with_options(
      filters,
      RelayRequestOptions {
        auth: options.auth,
        ..Default::default()
      },
    );
    rx::from_operation(request)
      .map_err(|error| pooled_error(error, is_request_auth_failure))
      .into_cloneable_boxed()
  }

  fn get_supported(&self) -> Load<Option<Vec<u64>>> {
    let relay = self.clone();
    rx::try_cold(move || {
      let relay = relay.clone();
      stream::once(async move { Ok(relay.as_relay().get_supported().await) })
    })
  }
  fn get_limitations(&self) -> Load<Option<usize>> {
    let relay = self.clone();
    rx::try_cold(move || {
      let relay = relay.clone();
      stream::once(async move {
        let limits = relay.as_relay().get_limitations().await;
        Ok(limits.and_then(max_limit))
      })
    })
  }
  fn sync(
    &self,
    store: &EventStore,
    filter: Filter,
    options: SyncMethodOptions,
  ) -> Load<SyncResult> {
    let settings = RelaySyncOptions {
      auth: options.auth,
      batch_size: options.batch_size.unwrap_or(500),
      receive_filter: options.receive_filter,
      ..Default::default()
    };
    let store = crate::store::AsyncEventStore::from(store.clone());
    rx::from_operation(PooledRelay::sync(self, store, filter, settings))
      .map(message)
      .map_err(|error| pooled_error(error, is_sync_auth_failure))
      .into_cloneable_boxed()
  }
}

pub(super) fn methods(pool: impl SyncLoaderPool, store: &EventStore) -> SyncLoaderMethods {
  let store = store.clone();
  let requests = pool.clone();
  let supported = pool.clone();
  let limits = pool.clone();
  let sync = pool.clone();
  SyncLoaderMethods {
    request: Arc::new(move |url, filters, options| {
      on_relay(requests.clone(), url, move |relay| {
        relay.request(filters.clone(), options.clone())
      })
    }),
    get_supported: Arc::new(move |url| {
      on_relay(supported.clone(), url, |relay| relay.get_supported())
    }),
    get_max_limit: Some(Arc::new(move |url| {
      on_relay(limits.clone(), url, |relay| relay.get_limitations())
    })),
    filter_relays: Some(Arc::new(move |urls| pool.filter_relays(urls))),
    sync: Some(Arc::new(move |url, filter, options| {
      let store = store.clone();
      on_relay(sync.clone(), url, move |relay| {
        relay.sync(&store, filter.clone(), options.clone())
      })
    })),
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::relay::{PublishAck, RelayClientError, SyncSendError};
  use std::error::Error as _;

  #[test]
  fn pool_errors_preserve_terminal_auth_lag_and_sync_message_provenance() {
    assert_eq!(max_limit(serde_json::json!({})), None);
    assert_eq!(max_limit(serde_json::json!({"max_limit":"500"})), None);
    type Error = RelayClientError<()>;
    let denied = PooledRelayError::Relay(Error::AuthRequired("denied".into()));
    let denied = pooled_error(denied, Error::is_terminal_auth);
    assert_eq!(denied, denied.clone());
    assert_eq!(
      denied.to_string(),
      "authentication failed: authentication required: denied"
    );
    let plain = LoaderAuthError::from("denied");
    assert!(plain.source().is_none());
    assert_eq!(plain.to_string(), "denied");
    assert_ne!(denied, LoaderError::Authentication(plain));
    let error = denied.source().unwrap().source().unwrap();
    assert_eq!(
      error.downcast_ref::<Error>(),
      Some(&Error::AuthRequired("denied".into()))
    );
    assert_eq!(
      pooled_error(
        PooledRelayError::Lagged { missed: 4 },
        Error::is_terminal_auth
      ),
      LoaderError::Lagged { missed: 4 }
    );
    assert_eq!(
      pooled_error(PooledRelayError::Removed, Error::is_terminal_auth),
      request_error(PooledRelayError::<Error>::Removed)
    );
    let event = Event {
      id: "x".into(),
      kind: 1,
      created_at: 1,
      pubkey: String::new(),
      tags: vec![],
      content: String::new(),
      sig: String::new(),
    };
    let from = "relay".to_owned();
    let received = message::<()>(SyncMessage::Received {
      from: from.clone(),
      event: event.clone(),
    });
    assert!(matches!(received, SyncResult::Received{from:r,event:e} if from==r&&e==event));
    let sent = message::<()>(SyncMessage::Sent {
      from: from.clone(),
      event: event.clone(),
      response: PublishAck {
        accepted: true,
        message: "".into(),
      },
    });
    assert!(
      matches!(sent, SyncResult::Sent{from:r,event:e,response} if from==r&&e==event&&response.accepted)
    );
    let failed = message::<()>(SyncMessage::SendFailed {
      from: from.clone(),
      event: event.clone(),
      error: SyncSendError::Empty,
    });
    assert!(
      matches!(failed,SyncResult::SendFailed{from:r,event:e,error:LoaderError::Request(_)} if from==r&&e==event)
    );
  }
}
