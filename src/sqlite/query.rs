use async_trait::async_trait;
use rusqlite::{Connection, params_from_iter, types::Value};

use super::{AsyncSqliteEventDatabase, LibsqlClient, Result, SqlQuery, native};

#[derive(Debug, PartialEq)]
pub struct SqlResult {
  pub rows: Vec<Vec<Value>>,
  pub rows_affected: usize,
}

#[async_trait]
pub trait SqliteQueryable: Send + Sync {
  async fn execute(&self, query: SqlQuery) -> Result<SqlResult>;

  async fn exec(&self, sql: &str) -> Result<()> {
    self.execute(SqlQuery::new(sql, [])).await.map(|_| ())
  }

  async fn run(&self, query: SqlQuery) -> Result<usize> {
    self.execute(query).await.map(|result| result.rows_affected)
  }

  async fn get(&self, query: SqlQuery) -> Result<Option<Vec<Value>>> {
    self
      .execute(query)
      .await
      .map(|result| result.rows.into_iter().next())
  }

  async fn all(&self, query: SqlQuery) -> Result<Vec<Vec<Value>>> {
    self.execute(query).await.map(|result| result.rows)
  }
}

#[async_trait]
pub trait SqliteDatabase: SqliteQueryable {
  async fn transaction_async<T, F>(&self, action: F) -> Result<T>
  where
    T: Send + 'static,
    F: FnOnce(&Connection) -> Result<T> + Send + 'static;
}

#[async_trait]
impl SqliteQueryable for LibsqlClient {
  async fn execute(&self, query: SqlQuery) -> Result<SqlResult> {
    self.execute(query).await
  }
}

#[async_trait]
impl SqliteQueryable for AsyncSqliteEventDatabase {
  async fn execute(&self, query: SqlQuery) -> Result<SqlResult> {
    self.with_connection(move |db| execute(db, query)).await
  }
}

#[async_trait]
impl SqliteDatabase for AsyncSqliteEventDatabase {
  async fn transaction_async<T, F>(&self, action: F) -> Result<T>
  where
    T: Send + 'static,
    F: FnOnce(&Connection) -> Result<T> + Send + 'static,
  {
    // All uses of the borrowed connection stay on one blocking worker.
    self
      .with_connection(move |db| native::atomic(db, action))
      .await
  }
}

pub(super) fn execute(db: &Connection, query: SqlQuery) -> Result<SqlResult> {
  let mut statement = db.prepare_cached(&query.sql)?;
  let columns = statement.column_count();
  let params = params_from_iter(query.params);
  if columns == 0 {
    let rows_affected = statement.execute(params)?;
    return Ok(SqlResult {
      rows: Vec::new(),
      rows_affected,
    });
  }
  let rows = statement.query_map(params, |row| {
    (0..columns)
      .map(|index| row.get(index))
      .collect::<rusqlite::Result<Vec<Value>>>()
  })?;
  let rows = rows.collect::<rusqlite::Result<Vec<_>>>()?;
  // SQLite RETURNING emits one row per direct insert, update or deletion.
  let rows_affected = if statement.readonly() { 0 } else { rows.len() };
  Ok(SqlResult {
    rows,
    rows_affected,
  })
}
