//! Composable asynchronous streams for reading from and serving Nostr relays.
//!
//! [`streams`] holds the base read-only and duplex stream contracts every
//! other layer is written against. [`transport`] implements them over real
//! full-duplex connections. [`relay`] adds NIP-01 messages, operation streams,
//! typed client operations.

/// Core Nostr event and filter value types.
pub mod event;
/// NIP-01 client protocol and operations.
pub mod relay;
/// Base traits and primitives for read-only and duplex streams.
pub mod streams;
/// Protocol-neutral connection and socket building blocks.
pub mod transport;

pub use relay::protocol as nip01;
pub use transport::connection;

pub use event::{Event, Filter, ReplaceKey, candidate_wins, compare_events_newest_first};
pub use relay::*;
pub use streams::{Driver, DriverError, Operation, OperationSpec, Source, StreamError};
pub use transport::*;
