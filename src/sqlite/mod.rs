mod asynchronous;
pub mod helpers;
pub mod libsql;
pub mod native;
mod query;
mod relay;
mod statements;

pub use asynchronous::AsyncSqliteEventDatabase;
pub use helpers::*;
pub use libsql::{LibsqlClient, LibsqlEventDatabase, LibsqlEventDatabaseOptions, LibsqlResult};
pub use native::{NativeSqliteEventDatabase, NativeSqliteEventDatabaseOptions};
pub use query::{SqlResult, SqliteDatabase, SqliteQueryable};
pub use relay::{SqliteRelay, SqliteRelaySession};

#[derive(Debug, thiserror::Error)]
pub enum SqliteError {
  #[error("SQLite worker failed: {0}")]
  Worker(#[from] tokio::task::JoinError),
  #[error(transparent)]
  Database(#[from] rusqlite::Error),
  #[error(transparent)]
  Http(#[from] reqwest::Error),
  #[error("invalid libSQL endpoint")]
  InvalidEndpoint,
  #[error("invalid libSQL response: {0}")]
  InvalidResponse(&'static str),
  #[error("libSQL error: {message}")]
  Libsql {
    code: Option<String>,
    message: String,
  },
  #[error("value outside SQLite's signed 64-bit integer range")]
  OutOfRange(#[from] std::num::TryFromIntError),
  #[error("database is closed")]
  Closed,
  #[error("cannot close a connection in use")]
  Busy,
  #[error("Search is disabled")]
  SearchDisabled,
  #[error("Cannot delete with search")]
  SearchDelete,
}

type Result<T> = std::result::Result<T, SqliteError>;

fn removal_result(result: Result<bool>) -> Result<bool> {
  // Applesauce treats a closed handle as a no-op for single-id deletion.
  match result {
    Err(SqliteError::Closed) => Ok(false),
    other => other,
  }
}

#[cfg(test)]
mod tests;
