use std::fmt::Debug;

use async_trait::async_trait;
use futures_util::{FutureExt, StreamExt};

use super::{NostrPool, NostrSubscription};
use crate::{
  Event, Filter,
  relay::{
    RelayFactory, RelayPool, RelayPublishOptions, RetryPolicy, TypedRelaySocket,
    protocol::RelayEventVerdictError,
  },
  rx::{self, DeliveryError},
  signers::SignerError,
  streams::Capacity,
};

#[async_trait]
impl<F: RelayFactory> NostrPool for RelayPool<F>
where
  <F::Socket as TypedRelaySocket>::ParentEvent: Debug + Sync,
{
  fn subscription(
    &self,
    relays: &[String],
    filters: &[Filter],
  ) -> Result<NostrSubscription, SignerError> {
    let source = RelayPool::subscription(self, relays, filters.to_vec());
    let capacity =
      Capacity::new(self.config().operation_capacity()).expect("validated pool capacity");
    // The Rx bridge is lazy. Acquire its subscription before the caller can
    // publish an event, retaining an immediately available first response.
    let mut events = Box::pin(
      rx::try_bounded(source, capacity)
        .map(|event| event.map_err(subscription_error))
        .peekable(),
    );
    let _ = events.as_mut().peek().now_or_never();
    Ok(events)
  }

  async fn publish(&self, relays: &[String], event: Event) -> Result<(), SignerError> {
    // A missing acknowledgement can still mean the request was delivered.
    // Never automatically resubmit an operation with payment side effects.
    let options = RelayPublishOptions {
      retries: RetryPolicy::never(),
      ..Default::default()
    };
    let acks = RelayPool::publish_with_options(self, relays, event, options)
      .await
      .map_err(|_| SignerError::Unavailable)?;
    if acks.iter().any(|outcome| outcome.ok) {
      Ok(())
    } else if acks.iter().any(|outcome| {
      outcome
        .error
        .as_ref()
        .is_some_and(|error| error.0.is::<RelayEventVerdictError>())
    }) {
      Err(SignerError::Rejected)
    } else {
      Err(SignerError::Unavailable)
    }
  }
}

fn subscription_error(error: DeliveryError<crate::relay::RelayGroupError>) -> SignerError {
  match error {
    DeliveryError::Lagged { missed } => SignerError::Lagged { missed },
    DeliveryError::Source(_) => SignerError::Unavailable,
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::{
    relay::{PoolConfig, WebSocketRelayFactory},
    signers::verify_event,
    wallet_connect::{
      WALLET_INFO_KIND, WALLET_REQUEST_KIND, WalletConnect, WalletConnectError,
      WalletConnectOptions,
      factories::{WalletInfoFactory, WalletResponseFactory},
      tests::{key, response, signed_request, support},
    },
  };
  use std::{sync::Arc, time::Duration};

  use futures_util::SinkExt;
  use serde_json::{Value, json};
  use tokio::{net::TcpListener, sync::oneshot, time::timeout};
  use tokio_tungstenite::{accept_async, tungstenite::Message};

  #[tokio::test]
  async fn wallet_relay_pool_adapter_reports_invalid_urls_and_consumer_lag() {
    let (pool, _driver) = RelayPool::new(WebSocketRelayFactory, PoolConfig::default()).unwrap();
    let invalid = vec!["file:///unsupported".to_owned()];
    let mut sub = NostrPool::subscription(&pool, &invalid, &[Filter::default()]).unwrap();
    assert_eq!(
      timeout(Duration::from_secs(2), sub.next()).await.unwrap(),
      Some(Err(SignerError::Unavailable))
    );
    assert_eq!(
      NostrPool::publish(&pool, &invalid, signed_request().await).await,
      Err(SignerError::Unavailable)
    );
    assert_eq!(
      NostrPool::publish(&pool, &[], signed_request().await).await,
      Err(SignerError::Unavailable)
    );
    assert_eq!(
      subscription_error(DeliveryError::Lagged { missed: 13 }),
      SignerError::Lagged { missed: 13 }
    );
  }

  #[tokio::test]
  async fn wallet_connect_uses_one_loopback_relay_for_subscription_replies_and_rejections() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let (done, finish) = oneshot::channel();
    let server = tokio::spawn(async move {
      let (tcp, _) = listener.accept().await.unwrap();
      let mut ws = accept_async(tcp).await.unwrap();
      let frame = ws.next().await.unwrap().unwrap();
      let req: Value = serde_json::from_slice(&frame.into_data()).unwrap();
      assert_eq!(req[0], "REQ");
      assert_eq!(req[3]["kinds"], json!([WALLET_INFO_KIND]));
      assert_eq!(req[2]["#p"], json!([key(1).public_key()]));
      let info = WalletInfoFactory::create(&support(), None, None, None)
        .sign_with(Arc::new(key(2)))
        .await
        .unwrap();
      for frame in [json!(["EVENT", req[1], info]), json!(["EOSE", req[1]])] {
        ws.send(Message::Text(frame.to_string().into()))
          .await
          .unwrap();
      }
      for accept in [true, false] {
        let frame = ws.next().await.unwrap().unwrap();
        let event: Value = serde_json::from_slice(&frame.into_data()).unwrap();
        assert_eq!(event[0], "EVENT");
        let request: Event = serde_json::from_value(event[1].clone()).unwrap();
        assert_eq!(request.kind, WALLET_REQUEST_KIND);
        assert!(verify_event(&request));
        let ack = json!(["OK", request.id, accept, ""]);
        ws.send(Message::Text(ack.to_string().into()))
          .await
          .unwrap();
        if accept {
          let response = WalletResponseFactory::create(&request, response())
            .sign_with(Arc::new(key(2)))
            .await
            .unwrap();
          let frame = json!(["EVENT", req[1], response]);
          ws.send(Message::Text(frame.to_string().into()))
            .await
            .unwrap();
        }
      }
      finish.await.unwrap();
    });
    let (pool, driver) = RelayPool::new(WebSocketRelayFactory, PoolConfig::default()).unwrap();
    let driver = tokio::spawn(driver);
    let mut options = WalletConnectOptions::new(key(1), vec![url], Arc::new(pool.clone()));
    options.service = Some(key(2).public_key());
    options.timeout = Duration::from_secs(5);
    let wallet = WalletConnect::new(options).unwrap();
    assert_eq!(wallet.get_balance().await.unwrap().balance, 21_000);
    assert_eq!(
      wallet.get_balance().await,
      Err(WalletConnectError::Signer(SignerError::Rejected))
    );
    drop(wallet);
    done.send(()).unwrap();
    server.await.unwrap();
    pool.shutdown();
    timeout(Duration::from_secs(3), driver)
      .await
      .unwrap()
      .unwrap()
      .unwrap();
  }
}
