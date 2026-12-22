mod inventory;
mod order;
pub use inventory::*;

use std::sync::Arc;

use ::negentropy::Negentropy;
pub use ::negentropy::NegentropyStorageVector;
use async_stream::try_stream;
use futures_util::StreamExt;
use thiserror::Error;
use tokio_util::sync::CancellationToken;

use crate::Filter;
use crate::helpers::is_never_matching_filter;
use crate::relay::{
  ClientMessage, Relay, RelayClientError, RelayMessage, TypedRelaySocket, build_wire_filter,
  next_subscription_id, parse_closed_error,
};
use crate::rx::{self, ObservableExt, Rx};
use crate::streams::OperationSpec;

#[derive(Clone, Debug, Default)]
pub struct NegentropyOptions {
  pub id: Option<String>,
  pub frame_size_limit: u64,
  pub signal: Option<CancellationToken>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NegentropyRound {
  pub have: Vec<String>,
  pub need: Vec<String>,
}

#[derive(Clone, Debug, Error)]
pub enum NegentropyError<P = ()> {
  #[error("{0}")]
  Refused(String),
  #[error("Relay does not support NIP-77")]
  Unsupported,
  #[error(transparent)]
  Protocol(#[from] NegentropyProtocolError),
  #[error(transparent)]
  Relay(#[from] RelayClientError<P>),
}

impl<P> NegentropyError<P> {
  pub fn new(reason: impl Into<String>) -> Self {
    Self::Refused(reason.into())
  }

  pub fn reason(&self) -> Option<&str> {
    match self {
      Self::Refused(reason)
      | Self::Relay(RelayClientError::AuthRequired(reason) | RelayClientError::Closed(reason)) => {
        Some(reason)
      }
      _ => None,
    }
  }
}

type Negotiation<P> = OperationSpec<NegentropyRound, NegentropyError<P>, ()>;

fn empty_exchange<T: Send + 'static, E: Send + 'static>() -> OperationSpec<T, E, ()> {
  OperationSpec::new(|| Ok(((), Box::pin(futures_util::stream::empty()))))
}

#[derive(Clone)]
enum Inventory {
  Raw(Arc<NegentropyStorageVector>),
  Filtered(SyncInventory),
}

pub fn negentropy_sync<S: TypedRelaySocket>(
  storage: NegentropyStorageVector,
  relay: &Relay<S>,
  filter: Filter,
  options: NegentropyOptions,
) -> Rx<NegentropyRound, NegentropyError<S::ParentEvent>> {
  relay.shared_negotiation(Inventory::Raw(Arc::new(storage)), filter, options)
}

impl<S: TypedRelaySocket> Relay<S> {
  pub fn negentropy(
    &self,
    store: impl Into<SyncInventory>,
    filter: Filter,
    options: NegentropyOptions,
  ) -> Negotiation<S::ParentEvent> {
    if is_never_matching_filter(&filter) {
      return empty_exchange();
    }
    self.negotiate(Inventory::Filtered(store.into()), filter, options)
  }

  pub fn negentropy_observable(
    &self,
    store: impl Into<SyncInventory>,
    filter: Filter,
    options: NegentropyOptions,
  ) -> Rx<NegentropyRound, NegentropyError<S::ParentEvent>> {
    if is_never_matching_filter(&filter) {
      return rx::empty().with_error_type().into_cloneable_boxed();
    }
    self.shared_negotiation(Inventory::Filtered(store.into()), filter, options)
  }

  fn shared_negotiation(
    &self,
    inventory: Inventory,
    filter: Filter,
    mut options: NegentropyOptions,
  ) -> Rx<NegentropyRound, NegentropyError<S::ParentEvent>> {
    // Resubscribing to this observable restarts the exchange under its
    // original id. A new sync attempt creates a new negotiation instead.
    options.id.get_or_insert_with(next_subscription_id);
    rx::from_operation(self.negotiate(inventory, filter, options))
      .share()
      .into_cloneable_boxed()
  }

  fn negotiate(
    &self,
    inventory: Inventory,
    filter: Filter,
    options: NegentropyOptions,
  ) -> Negotiation<S::ParentEvent> {
    let relay = self.clone();
    OperationSpec::new(move || {
      let relay = relay.clone();
      let inventory = inventory.clone();
      let filter = filter.clone();
      let id = options.id.clone().unwrap_or_else(next_subscription_id);
      let limit = options.frame_size_limit;
      let signal = options.signal.clone().unwrap_or_default();
      let rounds = try_stream! {
        let raw = matches!(inventory, Inventory::Raw(_));
        let storage = match inventory {
          Inventory::Raw(storage) => storage,
          Inventory::Filtered(source) => {
            relay.wait_ready().await?;
            if relay
              .get_supported()
              .await
              .is_some_and(|nips| !nips.contains(&77))
            {
              Err(NegentropyError::Unsupported)?;
            }
            Arc::new(match source {
              SyncInventory::Pairs(pairs) => build_storage_vector(&pairs)?,
              SyncInventory::Store(store) => {
                let pairs = store.0.inventory(&filter).await.map_err(NegentropyProtocolError::from)?;
                build_storage_vector(&pairs)?
              }
            })
          }
        };
        let mut state =
          Negentropy::borrowed(&*storage, limit).map_err(NegentropyProtocolError::from)?;
        let initial = state.initiate().map_err(NegentropyProtocolError::from)?;
        let target = id.clone();
        let filter = if raw {
          filter
        } else {
          build_wire_filter(&filter)
        };
        let mut messages = relay
          .multiplex_with_route(
            ClientMessage::NegOpen {
              id: id.clone(),
              filter,
              message: hex::encode(initial),
            },
            Some(ClientMessage::NegClose { id: id.clone() }),
            Some(id.clone()),
            move |msg| matches!(
              msg,
              RelayMessage::NegMsg { id, .. } | RelayMessage::NegErr { id, .. } if id == &target
            ),
          )
          .activate()
          .boxed();
        loop {
          let incoming = messages.next().await.transpose();
          let message = match incoming {
            Ok(Some(RelayMessage::NegMsg { message, .. })) => message,
            Ok(Some(RelayMessage::NegErr { message, .. })) => {
              let error = if raw {
                None
              } else {
                parse_closed_error(&message)
              };
              Err(
                error
                  .map(NegentropyError::Relay)
                  .unwrap_or_else(|| NegentropyError::new(message)),
              )?
            }
            Err(RelayClientError::ReplyViewExhausted) | Ok(_) => Err(NegentropyError::new(
              "error: negotiation completed before terminal round",
            ))?,
            Err(err) => Err(NegentropyError::Relay(err))?,
          };
          let bytes = hex::decode(message).map_err(|_| NegentropyProtocolError::InvalidHex)?;
          let lists = order::peer_lists(&bytes)?;
          let mut have = Vec::new();
          let mut need = Vec::new();
          let next = state
            .reconcile_with_ids(&bytes, &mut have, &mut need)
            .map_err(NegentropyProtocolError::from)?;
          let round = NegentropyRound {
            have: have
              .into_iter()
              .map(|v| hex::encode(v.to_bytes()))
              .collect(),
            need: order::in_wire_order(lists, need),
          };
          let Some(next) = next else {
            drop(messages);
            yield round;
            break;
          };
          // Send the next frame before exposing progress. A slow consumer
          // can backpressure delivery without stalling the peer's reply.
          relay
            .send(ClientMessage::NegMsg {
              id: id.clone(),
              message: hex::encode(next),
            })
            .await
            .map_err(RelayClientError::Admission)?;
          yield round;
        }
      };
      Ok(((), Box::pin(rounds.take_until(signal.cancelled_owned()))))
    })
  }
}

mod sync;
pub use sync::*;

#[cfg(test)]
mod tests;
