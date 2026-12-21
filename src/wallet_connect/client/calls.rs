use std::{num::NonZeroUsize, time::Duration};

use async_stream::try_stream;
use futures_util::StreamExt;
use lru::LruCache;
use serde_json::Value;
use tokio::time::timeout;

use super::{WalletConnect, preferred};
use crate::{
  helpers::CachedEvent,
  rx::{self, Rx},
  streams::BoxStream,
  wallet_connect::{
    WalletConnectError, WalletConnectError::Invalid, factories::WalletRequestFactory, helpers::*,
  },
};

type Responses<R = Value> = BoxStream<Result<WalletResponse<R>, WalletConnectError>>;

impl WalletConnect {
  fn replies(&self, message: WalletRequest) -> Responses {
    let client = self.clone();
    Box::pin(try_stream! {
      let service = client.service().ok_or(WalletConnectError::Disconnected)?;
      let encryption = preferred(client.get_support().await?);
      let request = WalletRequestFactory::create(service, message, encryption)
        .sign_with(client.signer.clone()).await?;
      let id = request.id.clone();
      let relays = client.relays();

      // An in-process wallet can answer before publish returns. Attach the
      // reply listener first and race the acknowledgement against the reply.
      let mut events = client.events.events();
      events.activate();
      let mut publish = client.pool.publish(&relays, request);
      let mut published = false;
      let mut seen = LruCache::new(NonZeroUsize::new(256).expect("positive reply capacity"));
      loop {
        let next = tokio::select! {
          biased;
          result = &mut publish, if !published => {
            published = true;
            result.map(|_| None).map_err(WalletConnectError::from)
          }
          value = events.next() => value.ok_or(WalletConnectError::Empty)
            .and_then(|item| item.map(Some).map_err(WalletConnectError::from)),
        };
        let Some(event) = next? else { continue; };
        if !is_valid_wallet_response(&event)
          || get_wallet_response_request_id(&event) != Some(&id)
          || seen.contains(&event.id)
        {
          continue;
        }
        if !client.verify_event(&event) {
          Err(Invalid("invalid response event signature"))?;
        }
        seen.put(event.id.clone(), ());
        let mut cached = CachedEvent::new(event);
        let method = nip47_encryption_method_to_nip07_encryption_method(encryption);
        let response = unlock_wallet_response(&mut cached, &*client.signer, Some(method)).await?;
        yield response.clone();
      }
    })
  }

  // The deadline begins before support negotiation. It applies through the
  // first reply only, so a caller can keep listening to a multi-result method.
  fn response_stream(&self, message: WalletRequest, duration: Option<Duration>) -> Responses {
    let mut replies = self.replies(message);
    let deadline = duration
      .filter(|value| !value.is_zero())
      .unwrap_or(self.default_timeout);
    Box::pin(try_stream! {
      let first = timeout(deadline, replies.next())
        .await.map_err(|_| WalletConnectError::Timeout)?;
      yield first.unwrap_or(Err(WalletConnectError::Empty))?;
      while let Some(response) = replies.next().await {
        yield response?;
      }
    })
  }

  pub fn generic_call(
    &self,
    method: impl Into<String>,
    params: Value,
    timeout: Option<Duration>,
  ) -> Rx<WalletResponse, WalletConnectError> {
    let client = self.clone();
    let message = WalletRequest {
      method: method.into(),
      params,
    };
    rx::try_cold(move || client.response_stream(message.clone(), timeout))
  }

  pub async fn generic_request(
    &self,
    method: &str,
    params: Value,
    timeout: Option<Duration>,
  ) -> Result<Value, WalletConnectError> {
    let message = WalletRequest {
      method: method.to_owned(),
      params,
    };
    self
      .response_stream(message, timeout)
      .next()
      .await
      .unwrap_or(Err(WalletConnectError::Empty))?
      .into_result(method)
  }

  pub fn call<M: WalletMethod>(
    &self,
    params: M,
  ) -> Rx<WalletResponse<M::Response>, WalletConnectError> {
    self.call_with_timeout(params, self.default_timeout)
  }

  pub fn call_with_timeout<M: WalletMethod>(
    &self,
    params: M,
    timeout: Duration,
  ) -> Rx<WalletResponse<M::Response>, WalletConnectError> {
    let client = self.clone();
    let params = std::sync::Arc::new(params);
    rx::try_cold(move || {
      let client = client.clone();
      let params = params.clone();
      try_stream! {
        let message = WalletRequest { method: M::NAME.to_owned(), params: serde_json::to_value(&*params)? };
        let mut replies = client.response_stream(message, Some(timeout));
        while let Some(response) = replies.next().await {
          let response = response?;
          yield WalletResponse {
            result_type: response.result_type,
            error: response.error,
            result: response.result.map(serde_json::from_value).transpose()?,
          };
        }
      }
    })
  }

  pub async fn request<M: WalletMethod>(
    &self,
    params: M,
  ) -> Result<M::Response, WalletConnectError> {
    self
      .request_with_timeout(params, self.default_timeout)
      .await
  }

  pub async fn request_with_timeout<M: WalletMethod>(
    &self,
    params: M,
    timeout: Duration,
  ) -> Result<M::Response, WalletConnectError> {
    let result = self
      .generic_request(M::NAME, serde_json::to_value(params)?, Some(timeout))
      .await?;
    Ok(serde_json::from_value(result)?)
  }

  pub(super) async fn multi(
    &self,
    method: &'static str,
    params: Value,
    count: usize,
  ) -> Result<Vec<Payment>, WalletConnectError> {
    if count == 0 {
      return Ok(Vec::new());
    }
    let message = WalletRequest {
      method: method.to_owned(),
      params,
    };
    // A live subscription never completes by itself. Stop after one result
    // per requested item, and bound a wallet that returns only a partial batch.
    timeout(self.default_timeout, async {
      let mut payments = Vec::new();
      let mut replies = self.replies(message);
      while payments.len() < count {
        let response = replies
          .next()
          .await
          .unwrap_or(Err(WalletConnectError::Empty))?;
        let result = response.into_result(method)?;
        payments.push(serde_json::from_value(result)?);
      }
      Ok(payments)
    })
    .await
    .map_err(|_| WalletConnectError::Timeout)?
  }

  pub async fn get_balance(&self) -> Result<Balance, WalletConnectError> {
    self.request(GetBalanceMethod {}).await
  }

  pub async fn get_info(&self) -> Result<WalletInfo, WalletConnectError> {
    self.request(GetInfoMethod {}).await
  }

  pub async fn list_transactions(
    &self,
    params: ListTransactionsMethod,
  ) -> Result<Transactions, WalletConnectError> {
    self.request(params).await
  }
}
