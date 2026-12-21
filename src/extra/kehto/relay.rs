use super::*;
use crate::relay::{GroupReqMessage, RelayFactory, RelayPool, RelayReqMessage, TypedRelaySocket};
use async_trait::async_trait;
use std::collections::HashSet;

impl From<GroupReqMessage> for RelayMessage {
  fn from(value: GroupReqMessage) -> Self {
    match value {
      GroupReqMessage::Message(RelayReqMessage::Open { .. }) => Self::Open,
      GroupReqMessage::Message(RelayReqMessage::Event { from, event, .. }) => {
        Self::Event { from, event }
      }
      GroupReqMessage::Message(
        RelayReqMessage::Eose { from, .. } | RelayReqMessage::Closed { from, .. },
      ) => Self::Settled { from },
      GroupReqMessage::Error { from, .. } => Self::Settled {
        from: from.to_string(),
      },
    }
  }
}

#[async_trait]
impl<F: RelayFactory> KehtoPool for RelayPool<F>
where
  <F::Socket as TypedRelaySocket>::ParentEvent: std::fmt::Debug + Sync,
{
  fn req(&self, relays: Vec<String>, filters: Vec<Filter>) -> Rx<RelayMessage, KehtoError> {
    self
      .req(relays, filters)
      .map(RelayMessage::from)
      .map_err(failed)
      .into_cloneable_boxed()
  }

  fn request(&self, relays: Vec<String>, filters: Vec<Filter>) -> Rx<Event, KehtoError> {
    self
      .request(relays, filters)
      .map_err(failed)
      .into_cloneable_boxed()
  }

  fn count(&self, relays: Vec<String>, filters: Vec<Filter>) -> Rx<CountSnapshot, KehtoError> {
    self
      .count(relays, filters)
      .map(|responses| {
        responses
          .into_iter()
          .filter_map(|(from, result)| {
            let response = result.ok()?;
            Some((
              from.to_string(),
              CountOutcome {
                count: response.count,
                approximate: response.approximate,
              },
            ))
          })
          .collect()
      })
      .map_err(failed)
      .into_cloneable_boxed()
  }

  async fn publish(&self, relays: Vec<String>, event: Event) -> KehtoResult<Vec<PublishResponse>> {
    Ok(
      self
        .publish(relays, event)
        .await
        .map_err(failed)?
        .into_iter()
        .map(|response| PublishResponse {
          ok: response.ok,
          from: response.from.to_string(),
          message: response.message,
        })
        .collect(),
    )
  }

  fn unhealthy(&self) -> Rx<HashSet<String>> {
    self
      .liveness()
      .iter()
      .fold(configured(HashSet::new()), |previous, tracker| {
        let tracker = tracker.clone();
        previous
          .combine_latest(rx::cold(move || tracker.changes()))
          .map(|(mut set, more)| {
            set.extend(more);
            set
          })
          .into_cloneable_boxed()
      })
  }
}
