//! Driver primitives — the explicit futures that make inert sockets run.

use futures_util::Future;
use std::fmt;
use std::pin::Pin;

/// A boxed explicit driver used when differently-shaped layers are composed.
/// Type-erased future for a composed layer driver.
pub type Driver = Pin<Box<dyn Future<Output = Result<(), DriverError>> + Send>>;

#[derive(Clone, Debug, PartialEq, Eq)]
/// Fatal error returned by a type-erased layer driver.
pub struct DriverError(pub String);

impl fmt::Display for DriverError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.0)
  }
}

impl std::error::Error for DriverError {}
