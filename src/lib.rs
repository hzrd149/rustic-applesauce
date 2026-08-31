//! Composable asynchronous streams for reading from and serving Nostr relays.
//!
//! [`streams`] holds the base read-only and duplex stream contracts every
//! other layer is written against. [`transport`] implements them over real
//! full-duplex connections. [`relay`] adds NIP-01 messages, operation streams,
//! concrete backends, and serving.

/// Core Nostr event and filter value types.
pub mod event;
/// In-memory event storage implementations.
pub mod memory;
/// Functional streams derived from observable event stores.
pub mod models;
/// NIP-01 clients, servers, and relay backends.
pub mod relay;
/// Observable synchronous and asynchronous event-store traits.
pub mod store;
/// Base traits and primitives for read-only and duplex streams.
pub mod streams;
/// Protocol-neutral connection and socket building blocks.
pub mod transport;

// Compatibility module names retained after the source-tree reorganization.
pub use relay::backends::{jsonl, nak};
pub use relay::protocol as nip01;
pub use relay::server;
pub use transport::connection;
pub use transport::server as server_transport;
pub use transport::socket as layered;

pub use event::{Event, Filter, ReplaceKey, candidate_wins, compare_events_newest_first};
pub use memory::{AddOutcome, EventMemory};
pub use models::{
  ModelError, ModelResult, TimelineOptions, event, matching_events, replaceable, timeline,
};
pub use relay::*;
pub use store::{
  AsyncEventStore, AsyncEventStoreWrite, AsyncStore, AsyncStoreError, EventStoreBackend,
  StoreChange, StoreInsertOutcome, SyncEventStore, SyncEventStoreWrite, SyncStore, evictions,
  ingest, inserts,
};
pub use streams::{Driver, DriverError, Operation, OperationSpec, Source, StreamError};
pub use transport::*;
