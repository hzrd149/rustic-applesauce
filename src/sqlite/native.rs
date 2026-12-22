use std::{cell::RefCell, path::Path, sync::Arc};

use parking_lot::{ReentrantMutex, RwLock};
use rusqlite::{Connection, OptionalExtension, Params, params, params_from_iter};

use super::{Result, SqliteError, helpers::*};
use crate::{
  Event, Filter,
  helpers::{get_replaceable_identifier, indexable_tags},
  store::{EventDatabase, SyncPair},
};

pub(super) fn atomic<T>(
  db: &Connection,
  action: impl FnOnce(&Connection) -> Result<T>,
) -> Result<T> {
  let tx = db.unchecked_transaction()?;
  let value = action(&tx)?;
  tx.commit()?;
  Ok(value)
}

fn execute(db: &Connection, sql: &str, params: impl Params) -> Result<usize> {
  db.prepare_cached(sql)?.execute(params).map_err(Into::into)
}

pub fn create_tables(db: &Connection, search: bool) -> Result<()> {
  db.set_prepared_statement_cache_capacity(256);
  db.pragma_update(None, "foreign_keys", true)?;
  atomic(db, |db| {
    for sql in super::statements::schema(search) {
      db.execute_batch(sql)?;
    }
    Ok(())
  })
}

pub fn insert_search_content(
  db: &Connection,
  event: &Event,
  formatter: &SearchContentFormatter,
) -> Result<()> {
  let content = formatter(event);
  execute(
    db,
    INSERT_SEARCH_CONTENT_STATEMENT.sql,
    params![
      event.id,
      content,
      event.kind,
      event.pubkey,
      event.created_at,
    ],
  )
  .map(|_| ())
}

pub fn delete_search_content(db: &Connection, id: &str) -> Result<()> {
  execute(db, DELETE_SEARCH_CONTENT_STATEMENT.sql, [id]).map(|_| ())
}

fn has_search_table(db: &Connection) -> Result<bool> {
  exists(
    db,
    "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name = 'events_search')",
    [],
  )
}

fn insert_row(
  db: &Connection,
  event: &Event,
  formatter: Option<&SearchContentFormatter>,
) -> Result<bool> {
  let tags = encode_tags(event);
  let inserted = execute(
    db,
    INSERT_EVENT_STATEMENT_WITH_IGNORE.sql,
    params![
      event.id,
      event.kind,
      event.pubkey,
      event.created_at,
      event.content,
      tags,
      event.sig,
      get_replaceable_identifier(event),
    ],
  )?;
  if inserted == 0 {
    return Ok(false);
  }
  let mut insert_tag = db.prepare_cached(INSERT_EVENT_TAG_STATEMENT_WITH_IGNORE.sql)?;
  for (name, value) in indexable_tags(event) {
    if !value.is_empty() {
      insert_tag.execute([&event.id, name, value])?;
    }
  }
  if let Some(formatter) = formatter {
    insert_search_content(db, event, formatter)?;
  }
  Ok(true)
}

pub fn insert_event(
  db: &Connection,
  event: &Event,
  formatter: Option<&SearchContentFormatter>,
) -> Result<bool> {
  atomic(db, |db| insert_row(db, event, formatter))
}

fn delete_row(db: &Connection, id: &str, search: bool) -> Result<bool> {
  // event_tags uses ON DELETE CASCADE. FTS5 needs the explicit delete in the same transaction.
  if search {
    delete_search_content(db, id)?;
  }
  execute(db, DELETE_EVENT_STATEMENT.sql, [id]).map(|changes| changes > 0)
}

pub fn delete_event(db: &Connection, id: &str) -> Result<bool> {
  atomic(db, |db| delete_row(db, id, has_search_table(db)?))
}

pub fn delete_events_by_filters(db: &Connection, filters: &[Filter]) -> Result<usize> {
  let Some(query) = build_delete_filters_query(filters)? else {
    return Ok(0);
  };
  atomic(db, |db| {
    if has_search_table(db)? {
      let sql = format!(
        "DELETE FROM events_search WHERE event_id IN (SELECT id FROM events {})",
        query.sql
      );
      execute(db, &sql, params_from_iter(&query.params))?;
    }
    let sql = format!("DELETE FROM events {}", query.sql);
    execute(db, &sql, params_from_iter(&query.params))
  })
}

fn exists(db: &Connection, sql: &str, params: impl Params) -> Result<bool> {
  db.prepare_cached(sql)?
    .query_row(params, |row| row.get(0))
    .map_err(Into::into)
}

pub fn has_event(db: &Connection, id: &str) -> Result<bool> {
  exists(db, HAS_EVENT_STATEMENT.sql, [id])
}

pub fn has_replaceable(db: &Connection, kind: u64, pubkey: &str, identifier: &str) -> Result<bool> {
  exists(
    db,
    HAS_REPLACEABLE_STATEMENT.sql,
    (kind, pubkey, identifier),
  )
}

fn fetch_event(db: &Connection, sql: &str, params: impl Params) -> Result<Option<Event>> {
  db.prepare_cached(sql)?
    .query_row(params, read_event_row)
    .optional()
    .map_err(Into::into)
}

pub fn get_event(db: &Connection, id: &str) -> Result<Option<Event>> {
  fetch_event(db, GET_EVENT_STATEMENT.sql, [id])
}

pub fn get_replaceable(
  db: &Connection,
  kind: u64,
  pubkey: &str,
  identifier: &str,
) -> Result<Option<Event>> {
  fetch_event(
    db,
    GET_REPLACEABLE_STATEMENT.sql,
    (kind, pubkey, identifier),
  )
}

pub fn get_replaceable_history(
  db: &Connection,
  kind: u64,
  pubkey: &str,
  identifier: &str,
) -> Result<Vec<Event>> {
  fetch_rows(
    db,
    GET_REPLACEABLE_HISTORY_STATEMENT.sql,
    (kind, pubkey, identifier),
    read_event_row,
  )
}

fn fetch_rows<T>(
  db: &Connection,
  sql: &str,
  params: impl Params,
  decode: fn(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
) -> Result<Vec<T>> {
  let mut statement = db.prepare_cached(sql)?;
  let rows = statement.query_map(params, decode)?;
  rows.collect::<rusqlite::Result<_>>().map_err(Into::into)
}

fn query<T>(
  db: &Connection,
  filters: &[Filter],
  projection: Projection,
  decode: fn(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
) -> Result<Vec<T>> {
  let Some(query) = build_filters_query(filters, projection)? else {
    return Ok(Vec::new());
  };
  fetch_rows(db, &query.sql, params_from_iter(&query.params), decode)
}

pub fn get_events_by_filters(db: &Connection, filters: &[Filter]) -> Result<Vec<Event>> {
  query(db, filters, Projection::Events, read_event_row)
}

pub fn get_sync_pairs(db: &Connection, filters: &[Filter]) -> Result<Vec<SyncPair>> {
  query(db, filters, Projection::SyncPairs, |row| {
    Ok(SyncPair {
      id: row.get(0)?,
      created_at: row.get(1)?,
    })
  })
}

pub fn search_events(db: &Connection, search: &str, mut options: Filter) -> Result<Vec<Event>> {
  let search = search.trim();
  if search.is_empty() {
    return Ok(Vec::new());
  }
  options.search = Some(search.into());
  get_events_by_filters(db, &[options])
}

pub fn rebuild_search_index(db: &Connection, formatter: &SearchContentFormatter) -> Result<()> {
  atomic(db, |db| {
    db.execute("DELETE FROM events_search", [])?;
    let mut statement = db.prepare_cached(GET_ALL_EVENTS_STATEMENT.sql)?;
    for event in statement.raw_query().mapped(read_event_row) {
      insert_search_content(db, &event?, formatter)?;
    }
    Ok(())
  })
}

#[derive(Clone)]
pub struct NativeSqliteEventDatabaseOptions {
  pub search: bool,
  pub search_content_formatter: Arc<SearchContentFormatter>,
}

impl Default for NativeSqliteEventDatabaseOptions {
  fn default() -> Self {
    Self {
      search: false,
      search_content_formatter: Arc::new(enhanced_search_content_formatter),
    }
  }
}

struct Database {
  // A custom search formatter can read the connection during indexing. Nested
  // writes fail at BEGIN, and a nested close returns Busy instead of deadlocking.
  connection: ReentrantMutex<RefCell<Option<Connection>>>,
  async_gate: Arc<tokio::sync::Mutex<()>>,
  search: bool,
  formatter: RwLock<Arc<SearchContentFormatter>>,
}

#[derive(Clone)]
pub struct NativeSqliteEventDatabase {
  inner: Arc<Database>,
}

impl NativeSqliteEventDatabase {
  pub fn new() -> Result<Self> {
    Self::open(":memory:")
  }

  pub fn open(path: impl AsRef<Path>) -> Result<Self> {
    Self::with_options(path, NativeSqliteEventDatabaseOptions::default())
  }

  pub fn with_options(
    path: impl AsRef<Path>,
    options: NativeSqliteEventDatabaseOptions,
  ) -> Result<Self> {
    Self::from_database(Connection::open(path)?, options)
  }

  pub fn from_database(db: Connection, options: NativeSqliteEventDatabaseOptions) -> Result<Self> {
    create_tables(&db, options.search)?;
    Ok(Self {
      inner: Arc::new(Database {
        connection: ReentrantMutex::new(RefCell::new(Some(db))),
        async_gate: Arc::default(),
        search: options.search,
        formatter: RwLock::new(options.search_content_formatter),
      }),
    })
  }

  pub(super) async fn async_permit(&self) -> tokio::sync::OwnedMutexGuard<()> {
    self.inner.async_gate.clone().lock_owned().await
  }

  pub fn with_connection<T>(&self, action: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
    let db = self.inner.connection.lock();
    let connection = db.borrow();
    action(connection.as_ref().ok_or(SqliteError::Closed)?)
  }

  pub fn initialize(&self) -> Result<()> {
    self.with_connection(|db| create_tables(db, self.inner.search))
  }

  pub fn close(&self) -> Result<()> {
    let db = self.inner.connection.lock();
    let mut connection = db.try_borrow_mut().map_err(|_| SqliteError::Busy)?;
    connection.take();
    Ok(())
  }

  pub fn add(&self, event: Event) -> Result<Event> {
    self.insert_event(&event)?;
    Ok(event)
  }

  pub fn insert_event(&self, event: &Event) -> Result<bool> {
    let formatter = self
      .inner
      .search
      .then(|| self.get_search_content_formatter());
    self.with_connection(|db| insert_event(db, event, formatter.as_deref()))
  }

  pub fn remove(&self, id: &str) -> Result<bool> {
    super::removal_result(self.try_remove(id))
  }

  pub fn try_remove(&self, id: &str) -> Result<bool> {
    self.with_connection(|db| delete_event(db, id))
  }

  pub fn remove_by_filters(&self, filters: &[Filter]) -> Result<usize> {
    self.with_connection(|db| delete_events_by_filters(db, filters))
  }

  pub fn has_event(&self, id: &str) -> Result<bool> {
    self.with_connection(|db| has_event(db, id))
  }

  pub fn get_event(&self, id: &str) -> Result<Option<Event>> {
    self.with_connection(|db| get_event(db, id))
  }

  pub fn has_replaceable(&self, kind: u64, pubkey: &str, identifier: Option<&str>) -> Result<bool> {
    self.with_connection(|db| has_replaceable(db, kind, pubkey, identifier.unwrap_or_default()))
  }

  pub fn get_replaceable(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Result<Option<Event>> {
    self.with_connection(|db| get_replaceable(db, kind, pubkey, identifier.unwrap_or_default()))
  }

  pub fn get_replaceable_history(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Result<Vec<Event>> {
    self.with_connection(|db| {
      get_replaceable_history(db, kind, pubkey, identifier.unwrap_or_default())
    })
  }

  pub fn get_by_filters(&self, filters: &[Filter]) -> Result<Vec<Event>> {
    check_filters(self.inner.search, filters)?;
    self.with_connection(|db| get_events_by_filters(db, filters))
  }

  pub fn get_sync_pairs(&self, filters: &[Filter]) -> Result<Vec<SyncPair>> {
    check_filters(self.inner.search, filters)?;
    self.with_connection(|db| get_sync_pairs(db, filters))
  }

  pub fn get_timeline(&self, filters: &[Filter]) -> Result<Vec<Event>> {
    self.get_by_filters(filters)
  }

  pub fn set_search_content_formatter(
    &self,
    formatter: impl Fn(&Event) -> String + Send + Sync + 'static,
  ) {
    *self.inner.formatter.write() = Arc::new(formatter);
  }

  pub fn get_search_content_formatter(&self) -> Arc<SearchContentFormatter> {
    self.inner.formatter.read().clone()
  }

  pub fn rebuild_search_index(&self) -> Result<()> {
    if !self.inner.search {
      return Err(SqliteError::SearchDisabled);
    }
    let formatter = self.get_search_content_formatter();
    self.with_connection(|db| rebuild_search_index(db, &*formatter))
  }
}

impl EventDatabase for NativeSqliteEventDatabase {
  type Error = SqliteError;

  fn has_event(&self, id: &str) -> Result<bool> {
    self.has_event(id)
  }

  fn get_event(&self, id: &str) -> Result<Option<Event>> {
    self.get_event(id)
  }

  fn has_replaceable(&self, kind: u64, pubkey: &str, identifier: Option<&str>) -> Result<bool> {
    self.has_replaceable(kind, pubkey, identifier)
  }

  fn get_replaceable(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Result<Option<Event>> {
    self.get_replaceable(kind, pubkey, identifier)
  }

  fn get_replaceable_history(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Result<Vec<Event>> {
    self.get_replaceable_history(kind, pubkey, identifier)
  }

  fn add(&self, event: Event) -> Result<Event> {
    self.add(event)
  }

  fn remove(&self, id: &str) -> Result<bool> {
    self.remove(id)
  }

  fn validate_removal(&self, filters: &[Filter]) -> Result<()> {
    build_delete_filters_query(filters).map(|_| ())
  }

  fn remove_by_filters(&self, filters: &[Filter]) -> Result<usize> {
    self.remove_by_filters(filters)
  }

  fn get_by_filters(&self, filters: &[Filter]) -> Result<Vec<Event>> {
    self.get_by_filters(filters)
  }

  fn get_timeline(&self, filters: &[Filter]) -> Result<Vec<Event>> {
    self.get_timeline(filters)
  }

  fn get_sync_pairs(&self, filters: &[Filter]) -> Result<Vec<SyncPair>> {
    self.get_sync_pairs(filters)
  }

  fn transaction(&self, add: Option<&Event>, remove: &[String]) -> Result<()> {
    let formatter = self
      .inner
      .search
      .then(|| self.get_search_content_formatter());
    self.with_connection(|db| {
      atomic(db, |db| {
        let search = !remove.is_empty() && has_search_table(db)?;
        for id in remove {
          delete_row(db, id, search)?;
        }
        if let Some(event) = add {
          insert_row(db, event, formatter.as_deref())?;
        }
        Ok(())
      })
    })
  }
}
