//! Composable asynchronous streams for reading from and serving Nostr relays.
//!
//! [`streams`] holds the base read-only and duplex stream contracts every
//! other layer is written against. [`transport`] implements them over real
//! full-duplex connections. [`relay`] adds NIP-01 messages and typed,
//! first-poll-lazy client operation factories. Protocol-specific types remain
//! under their canonical module.
//!
//! Fixed relay groups are built with [`relay::RelayGroup`]; they keep every
//! per-relay result attached to its [`relay::RelayIdentity`] and require the
//! application to spawn or await the pool driver it owns.
//! [`relay::DynamicRelayGroup`] adds a replay-latest membership source while
//! retaining one operation-local child tree per consumer.

pub mod accounts;
pub mod actions;
pub mod casts;
pub mod common;
pub mod content;
pub mod core {
  pub use crate::{
    Event, Filter, casts, casts::*, factory as factories, factory::*, helpers, logger, logger::*,
    models, promise, rx::observable, rx::observable::*, store as event_store, store::*,
  };
}
/// Core Nostr event and filter value types.
pub mod event;
pub mod extra;
pub mod factory;
pub mod helpers;
pub mod loaders;
pub mod logger;
pub mod models;
pub mod promise;
pub mod react;
/// NIP-01 client protocol and operations.
pub mod relay;
pub mod rx;
pub mod signers;
pub mod sqlite;
pub mod store;
/// Base traits and primitives for read-only and duplex streams.
pub mod streams;
/// Protocol-neutral connection and socket building blocks.
pub mod transport;
pub mod wallet;
pub mod wallet_connect;

pub use casts::{Cast, EventCast, PubkeyCast, User, cast_event, cast_pubkey, cast_user};
pub use event::{Event, Filter, ReplaceKey, candidate_wins, compare_events_newest_first};
pub use factory::{EventFactory, EventTemplate};
pub use relay::{Relay, RelayClient, RelayGroup, RelayPool};
pub use rx::{Observable, ObservableExt, Rx};
pub use store::{AsyncEventStore, EventMemory, EventStore, RumorStore};
pub use streams::{Driver, Source, StreamError};
