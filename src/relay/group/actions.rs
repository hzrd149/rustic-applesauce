use super::PoolRelayInput;
use super::live::{Cohort, CohortStream, Fanout};
use super::{FilterInput, LiveRelayGroup, PublishResponse, RelayCountOutcomes, RelayGroupError};
use crate::Event;
use crate::relay::pool::{RelayFactory, RelayPool};
use crate::relay::protocol::{
  PublishAck, RelayCountOptions, RelayCountResponse, RelayPublishOptions, TypedRelaySocket,
  next_subscription_id,
};
use crate::rx::{self, ObservableExt, Rx};
use crate::streams::BoxStream;
use async_stream::try_stream;
use futures_util::{StreamExt, TryStreamExt};
use std::fmt::Debug;

fn count_snapshots(
  mut source: CohortStream<RelayCountResponse>,
) -> BoxStream<Result<RelayCountOutcomes, RelayGroupError>> {
  Box::pin(try_stream! {
    let mut outcomes = RelayCountOutcomes::new();
    let mut emitted = false;
    let mut order = indexmap::IndexSet::new();
    while let Some(update) = source.next().await {
      match update? {
        Cohort::Changed { members, replaced } => {
          order = members;
          outcomes.retain(|url, _| !replaced.contains(url));
          outcomes.sort_by_key(|url, _| order.get_index_of(url));
          // Retractions replace the replay slot even when no outcomes remain.
          // An empty snapshot is filtered *after* replay for late observers.
          if emitted {
            yield outcomes.clone();
          }
        }
        Cohort::Delivery { from, outcome } => {
          outcomes.insert(from, outcome);
          outcomes.sort_by_key(|url, _| order.get_index_of(url));
          emitted = true;
          yield outcomes.clone();
        }
        Cohort::Finished(_) => continue,
      }
      if outcomes.len() == order.len() {
        return;
      }
    }
  })
}

fn publish_responses(
  mut source: CohortStream<PublishAck>,
) -> BoxStream<Result<PublishResponse, RelayGroupError>> {
  Box::pin(try_stream! {
    while let Some(update) = source.next().await {
      if let Cohort::Delivery { from, outcome } = update? {
        yield match outcome {
          Ok(ack) => {
            let response = ack.from_relay(from.as_str());
            PublishResponse {
              from,
              ok: response.ok,
              message: response.message,
              error: response.error.map(super::RelayFailure::new),
            }
          }
          Err(error) => PublishResponse {
            from,
            ok: false,
            message: error.to_string(),
            error: Some(error),
          }
        };
      }
    }
  })
}

impl<F: RelayFactory> LiveRelayGroup<F>
where
  <F::Socket as TypedRelaySocket>::ParentEvent: Debug + Sync,
{
  pub fn count(&self, filters: impl Into<FilterInput>) -> Rx<RelayCountOutcomes, RelayGroupError> {
    self.count_operation(filters.into(), None)
  }

  pub fn count_with_options(
    &self,
    filters: impl Into<FilterInput>,
    options: RelayCountOptions,
  ) -> Rx<RelayCountOutcomes, RelayGroupError> {
    self.count_operation(filters.into(), Some(options))
  }

  fn count_operation(
    &self,
    filters: FilterInput,
    options: Option<RelayCountOptions>,
  ) -> Rx<RelayCountOutcomes, RelayGroupError> {
    let group = self.clone();
    let id = options
      .as_ref()
      .and_then(|options| options.id.clone())
      .unwrap_or_else(next_subscription_id);
    rx::try_cold(move || {
      let options = options.clone();
      let id = id.clone();
      count_snapshots(
        group.fanout(filters.clone(), Fanout::Count, move |relay, filters| {
          let mut options = options.clone().unwrap_or_else(|| {
            let defaults = relay.as_relay().options();
            RelayCountOptions {
              timeout: Some(defaults.count_timeout),
              retries: defaults.publish_retry,
              ..Default::default()
            }
          });
          options.id = Some(id.clone());
          relay.count_with_options(filters, options)
        }),
      )
    })
    .replay(Some(1))
    .reset_on_error(false)
    .reset_on_complete(false)
    .ref_count()
    .filter(|value| !value.is_empty())
    .into_cloneable_boxed()
  }

  pub fn event(&self, event: Event) -> Rx<PublishResponse, RelayGroupError> {
    let group = self.clone();
    rx::try_cold(move || {
      let event = event.clone();
      let snapshot = group.fanout(Vec::new().into(), Fanout::Snapshot, move |relay, _| {
        relay.event(event.clone())
      });
      publish_responses(rx::primed(snapshot))
    })
    .share()
    .into_cloneable_boxed()
  }

  pub async fn publish(&self, event: Event) -> Result<Vec<PublishResponse>, RelayGroupError> {
    self.publish_operation(event, None).await
  }

  pub async fn publish_with_options(
    &self,
    event: Event,
    options: RelayPublishOptions,
  ) -> Result<Vec<PublishResponse>, RelayGroupError> {
    self.publish_operation(event, Some(options)).await
  }

  async fn publish_operation(
    &self,
    event: Event,
    options: Option<RelayPublishOptions>,
  ) -> Result<Vec<PublishResponse>, RelayGroupError> {
    publish_responses(
      self.fanout(Vec::new().into(), Fanout::Snapshot, move |relay, _| {
        let options = options.clone().unwrap_or_else(|| {
          let defaults = relay.as_relay().options();
          RelayPublishOptions {
            timeout: Some(defaults.publish_timeout),
            event_timeout: defaults.event_timeout,
            retries: defaults.publish_retry,
            ..Default::default()
          }
        });
        relay.publish_with_options(event.clone(), options)
      }),
    )
    .try_collect()
    .await
  }
}

impl<F: RelayFactory> RelayPool<F>
where
  <F::Socket as TypedRelaySocket>::ParentEvent: Debug + Sync,
{
  pub fn count<K>(
    &self,
    urls: impl PoolRelayInput<K>,
    filters: impl Into<FilterInput>,
  ) -> Rx<RelayCountOutcomes, RelayGroupError> {
    self.operation_group(urls, false).count(filters)
  }

  pub fn count_with_options<K>(
    &self,
    urls: impl PoolRelayInput<K>,
    filters: impl Into<FilterInput>,
    options: RelayCountOptions,
  ) -> Rx<RelayCountOutcomes, RelayGroupError> {
    self
      .operation_group(urls, false)
      .count_with_options(filters, options)
  }

  pub fn event<K>(
    &self,
    urls: impl PoolRelayInput<K>,
    event: Event,
  ) -> Rx<PublishResponse, RelayGroupError> {
    self.operation_group(urls, false).event(event)
  }

  pub async fn publish<K>(
    &self,
    urls: impl PoolRelayInput<K>,
    event: Event,
  ) -> Result<Vec<PublishResponse>, RelayGroupError> {
    self.operation_group(urls, false).publish(event).await
  }

  pub async fn publish_with_options<K>(
    &self,
    urls: impl PoolRelayInput<K>,
    event: Event,
    options: RelayPublishOptions,
  ) -> Result<Vec<PublishResponse>, RelayGroupError> {
    self
      .operation_group(urls, false)
      .publish_with_options(event, options)
      .await
  }
}
