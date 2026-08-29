//! Bounded in-memory event stores and routing strategies.

mod event_memory;
mod routed_event_memory;

pub use event_memory::{AddOutcome, EventMemory};
pub use routed_event_memory::{
  BucketSelection, EventRouter, RebucketOutcome, RoutedAddOutcome, RoutedEventMemory,
};
