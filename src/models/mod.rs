//! Functional state streams derived from observable event stores.

mod event;
mod filters;
mod replaceable;
mod timeline;

use std::fmt;

use crate::AsyncEventStore;

pub use event::event;
pub use filters::matching_events;
pub use replaceable::replaceable;
pub use timeline::{TimelineOptions, timeline};

/// An error from a model snapshot or its live change stream.
#[derive(Debug)]
pub enum ModelError<E, S> {
  Store(E),
  Changes(S),
}

/// The common item result emitted by functional event-store models.
pub type ModelResult<T, S> =
  Result<T, ModelError<<S as AsyncEventStore>::Error, <S as AsyncEventStore>::StreamError>>;

impl<E: fmt::Display, S: fmt::Display> fmt::Display for ModelError<E, S> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Store(error) => write!(formatter, "event store error: {error}"),
      Self::Changes(error) => write!(formatter, "event change stream error: {error}"),
    }
  }
}

impl<E, S> std::error::Error for ModelError<E, S>
where
  E: std::error::Error + 'static,
  S: std::error::Error + 'static,
{
}

#[cfg(test)]
mod tests;
