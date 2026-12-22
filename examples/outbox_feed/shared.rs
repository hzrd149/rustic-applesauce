//! The desktop example compiles these same reader modules without the HTTP adapter.

mod auth;
mod avatars;
mod feed;
pub mod fixture;
mod model;
mod reader;
mod sample;

pub use model::Settings;
pub use reader::{App, ReaderError};
