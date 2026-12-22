mod client;
pub use client::{LibsqlClient, LibsqlResult};

use std::{collections::HashSet, sync::Arc};

use parking_lot::RwLock;
use rusqlite::types::Value::{self, Integer, Text};

use super::{
  NativeSqliteEventDatabaseOptions, Result, SqliteError, helpers::*, statements::schema,
};
use crate::{
  Event, Filter,
  helpers::{get_replaceable_identifier, indexable_tags},
  store::SyncPair,
};

pub type LibsqlEventDatabaseOptions = NativeSqliteEventDatabaseOptions;

pub async fn create_tables(db: &LibsqlClient, search: bool) -> Result<()> {
  let queries = schema(search).map(|sql| SqlQuery::new(sql, [])).collect();
  db.batch(queries).await.map(|_| ())
}

fn search_query(
  event: &Event,
  formatter: &SearchContentFormatter,
  only_new: bool,
) -> Result<SqlQuery> {
  let mut params = vec![
    Text(event.id.clone()),
    Text(formatter(event)),
    Integer(event.kind.try_into()?),
    Text(event.pubkey.clone()),
    Integer(event.created_at.try_into()?),
  ];
  let sql = if only_new {
    params.push(Text(event.id.clone()));
    INSERT_NEW_SEARCH_CONTENT_STATEMENT.sql
  } else {
    INSERT_SEARCH_CONTENT_STATEMENT.sql
  };
  Ok(SqlQuery::new(sql, params))
}

pub async fn insert_search_content(
  db: &LibsqlClient,
  event: &Event,
  formatter: &SearchContentFormatter,
) -> Result<()> {
  let query = search_query(event, formatter, false)?;
  db.execute(query).await.map(|_| ())
}

pub async fn delete_search_content(db: &LibsqlClient, id: &str) -> Result<()> {
  db.execute(SqlQuery::new(
    DELETE_SEARCH_CONTENT_STATEMENT.sql,
    [Text(id.into())],
  ))
  .await
  .map(|_| ())
}

fn append_insert(
  writes: &mut Vec<SqlQuery>,
  event: &Event,
  formatter: Option<&SearchContentFormatter>,
) -> Result<usize> {
  if let Some(formatter) = formatter {
    writes.push(search_query(event, formatter, true)?);
  }
  let position = writes.len();
  writes.push(SqlQuery::new(
    INSERT_EVENT_STATEMENT_WITH_IGNORE.sql,
    [
      Text(event.id.clone()),
      Integer(event.kind.try_into()?),
      Text(event.pubkey.clone()),
      Integer(event.created_at.try_into()?),
      Text(event.content.clone()),
      Text(encode_tags(event)),
      Text(event.sig.clone()),
      Text(get_replaceable_identifier(event).into()),
    ],
  ));
  // Each distinct tag follows a successful insert. A duplicate event has
  // changes() = 0, so a replay cannot attach different tags to the original.
  let mut seen = HashSet::new();
  for (name, value) in indexable_tags(event) {
    if !value.is_empty() && seen.insert((name, value)) {
      writes.push(SqlQuery::new(
        "INSERT INTO event_tags(event_id, tag_name, tag_value) SELECT ?, ?, ? WHERE changes() > 0",
        [
          Text(event.id.clone()),
          Text(name.into()),
          Text(value.into()),
        ],
      ));
    }
  }
  Ok(position)
}

pub async fn insert_event(
  db: &LibsqlClient,
  event: &Event,
  formatter: Option<&SearchContentFormatter>,
) -> Result<bool> {
  let mut writes = Vec::new();
  let index = append_insert(&mut writes, event, formatter)?;
  db.batch(writes)
    .await
    .map(|results| results[index].rows_affected > 0)
}

async fn exists(db: &LibsqlClient, query: SqlQuery) -> Result<bool> {
  let result = db.execute(query).await?;
  match result.rows.first().and_then(|row| row.first()) {
    Some(Integer(count)) => Ok(*count > 0),
    None => Ok(false),
    _ => Err(SqliteError::InvalidResponse("expected an event count")),
  }
}

async fn has_search_table(db: &LibsqlClient) -> Result<bool> {
  exists(
    db,
    SqlQuery::new(
      "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name = 'events_search')",
      [],
    ),
  )
  .await
}

fn append_delete(writes: &mut Vec<SqlQuery>, id: &str, search: bool) -> usize {
  if search {
    writes.push(SqlQuery::new(
      DELETE_SEARCH_CONTENT_STATEMENT.sql,
      [Text(id.into())],
    ));
  }
  let position = writes.len();
  writes.push(SqlQuery::new(DELETE_EVENT_STATEMENT.sql, [Text(id.into())]));
  position
}

pub async fn delete_event(db: &LibsqlClient, id: &str) -> Result<bool> {
  let mut writes = Vec::new();
  let index = append_delete(&mut writes, id, has_search_table(db).await?);
  db.batch(writes)
    .await
    .map(|results| results[index].rows_affected > 0)
}

pub async fn delete_events_by_filters(db: &LibsqlClient, filters: &[Filter]) -> Result<usize> {
  let Some(query) = build_delete_filters_query(filters)? else {
    return Ok(0);
  };
  let mut writes = Vec::new();
  if has_search_table(db).await? {
    writes.push(SqlQuery::new(
      format!(
        "DELETE FROM events_search WHERE event_id IN (SELECT id FROM events {})",
        query.sql
      ),
      query.params.clone(),
    ));
  }
  let index = writes.len();
  writes.push(SqlQuery::new(
    format!("DELETE FROM events {}", query.sql),
    query.params,
  ));
  db.batch(writes)
    .await
    .map(|results| results[index].rows_affected)
}

fn row_to_pair(row: &[Value]) -> Result<SyncPair> {
  let [Text(id), Integer(created_at)] = row else {
    return Err(SqliteError::InvalidResponse("expected a sync pair"));
  };
  Ok(SyncPair {
    id: id.clone(),
    created_at: (*created_at).try_into()?,
  })
}

fn decode_event(row: &[Value]) -> Result<Event> {
  let [
    Text(id),
    Integer(kind),
    Text(pubkey),
    Integer(created_at),
    Text(content),
    tags,
    Text(sig),
    ..,
  ] = row
  else {
    return Err(SqliteError::InvalidResponse("expected an event"));
  };
  let tags = match tags {
    Value::Null => String::new(),
    Text(tags) => tags.clone(),
    _ => return Err(SqliteError::InvalidResponse("expected tags as JSON text")),
  };
  row_to_event(EventRow {
    id: id.clone(),
    kind: (*kind).try_into()?,
    pubkey: pubkey.clone(),
    created_at: (*created_at).try_into()?,
    content: content.clone(),
    tags,
    sig: sig.clone(),
  })
  .map_err(|_| SqliteError::InvalidResponse("invalid event tags"))
}

async fn query_rows<T>(
  db: &LibsqlClient,
  query: SqlQuery,
  decode: fn(&[Value]) -> Result<T>,
) -> Result<Vec<T>> {
  let result = db.execute(query).await?;
  result.rows.iter().map(|row| decode(row)).collect()
}

async fn query_event(db: &LibsqlClient, query: SqlQuery) -> Result<Option<Event>> {
  let result = db.execute(query).await?;
  result.rows.first().map(|row| decode_event(row)).transpose()
}

fn address_query(sql: &str, kind: u64, pubkey: &str, identifier: &str) -> Result<SqlQuery> {
  Ok(SqlQuery::new(
    sql,
    [
      Integer(kind.try_into()?),
      Text(pubkey.into()),
      Text(identifier.into()),
    ],
  ))
}

pub async fn has_event(db: &LibsqlClient, id: &str) -> Result<bool> {
  exists(
    db,
    SqlQuery::new(HAS_EVENT_STATEMENT.sql, [Text(id.into())]),
  )
  .await
}

pub async fn get_event(db: &LibsqlClient, id: &str) -> Result<Option<Event>> {
  query_event(
    db,
    SqlQuery::new(GET_EVENT_STATEMENT.sql, [Text(id.into())]),
  )
  .await
}

pub async fn has_replaceable(
  db: &LibsqlClient,
  kind: u64,
  pubkey: &str,
  identifier: &str,
) -> Result<bool> {
  exists(
    db,
    address_query(HAS_REPLACEABLE_STATEMENT.sql, kind, pubkey, identifier)?,
  )
  .await
}

pub async fn get_replaceable(
  db: &LibsqlClient,
  kind: u64,
  pubkey: &str,
  identifier: &str,
) -> Result<Option<Event>> {
  query_event(
    db,
    address_query(GET_REPLACEABLE_STATEMENT.sql, kind, pubkey, identifier)?,
  )
  .await
}

pub async fn get_replaceable_history(
  db: &LibsqlClient,
  kind: u64,
  pubkey: &str,
  identifier: &str,
) -> Result<Vec<Event>> {
  query_rows(
    db,
    address_query(
      GET_REPLACEABLE_HISTORY_STATEMENT.sql,
      kind,
      pubkey,
      identifier,
    )?,
    decode_event,
  )
  .await
}

pub async fn get_events_by_filters(db: &LibsqlClient, filters: &[Filter]) -> Result<Vec<Event>> {
  let Some(query) = build_filters_query(filters, Projection::Events)? else {
    return Ok(Vec::new());
  };
  query_rows(db, query, decode_event).await
}

pub async fn get_sync_pairs(db: &LibsqlClient, filters: &[Filter]) -> Result<Vec<SyncPair>> {
  let Some(query) = build_filters_query(filters, Projection::SyncPairs)? else {
    return Ok(Vec::new());
  };
  query_rows(db, query, row_to_pair).await
}

pub async fn search_events(
  db: &LibsqlClient,
  search: &str,
  mut options: Filter,
) -> Result<Vec<Event>> {
  let search = search.trim();
  if search.is_empty() {
    return Ok(Vec::new());
  }
  options.search = Some(search.into());
  get_events_by_filters(db, &[options]).await
}

pub async fn rebuild_search_index(
  db: &LibsqlClient,
  formatter: &SearchContentFormatter,
) -> Result<()> {
  let events = query_rows(
    db,
    SqlQuery::new(GET_ALL_EVENTS_STATEMENT.sql, []),
    decode_event,
  )
  .await?;
  // Keep the entire write in one batch. Only replace rows in this snapshot.
  // Concurrent additions keep their own search rows and deleted IDs stay deleted.
  let mut writes = vec![SqlQuery::new(
    "CREATE TEMP TABLE pending_search (id TEXT PRIMARY KEY, content TEXT NOT NULL)",
    [],
  )];
  for event in events {
    let content = formatter(&event);
    writes.push(SqlQuery::new(
      "INSERT INTO pending_search VALUES (?, ?)",
      [Text(event.id), Text(content)],
    ));
  }
  writes.extend([
    SqlQuery::new(
      "DELETE FROM events_search WHERE event_id IN (SELECT id FROM pending_search)
      OR NOT EXISTS (SELECT 1 FROM events WHERE events.id = events_search.event_id)",
      [],
    ),
    SqlQuery::new(
      "INSERT INTO events_search(event_id, content, kind, pubkey, created_at)
      SELECT e.id, p.content, e.kind, e.pubkey, e.created_at
      FROM pending_search p JOIN events e ON p.id = e.id",
      [],
    ),
    SqlQuery::new("DROP TABLE pending_search", []),
  ]);
  db.batch(writes).await.map(|_| ())
}

#[derive(Clone)]
pub struct LibsqlEventDatabase {
  pub db: LibsqlClient,
  search: bool,
  formatter: Arc<RwLock<Arc<SearchContentFormatter>>>,
}

impl LibsqlEventDatabase {
  pub fn new(db: LibsqlClient, options: LibsqlEventDatabaseOptions) -> Self {
    Self {
      db,
      search: options.search,
      formatter: Arc::new(RwLock::new(options.search_content_formatter)),
    }
  }

  pub async fn open(endpoint: &str, options: LibsqlEventDatabaseOptions) -> Result<Self> {
    Self::from_client(LibsqlClient::connect(endpoint).await?, options).await
  }

  pub async fn from_client(db: LibsqlClient, options: LibsqlEventDatabaseOptions) -> Result<Self> {
    let database = Self::new(db, options);
    database.initialize().await?;
    Ok(database)
  }

  pub async fn initialize(&self) -> Result<&Self> {
    create_tables(&self.db, self.search).await.map(|_| self)
  }

  pub async fn close(&self) -> Result<()> {
    self.db.close().await
  }

  fn formatter(&self) -> Option<Arc<SearchContentFormatter>> {
    self.search.then(|| self.get_search_content_formatter())
  }

  pub async fn add(&self, event: Event) -> Result<Event> {
    insert_event(&self.db, &event, self.formatter().as_deref()).await?;
    Ok(event)
  }

  pub async fn remove(&self, id: &str) -> Result<bool> {
    super::removal_result(self.try_remove(id).await)
  }

  pub async fn try_remove(&self, id: &str) -> Result<bool> {
    delete_event(&self.db, id).await
  }

  pub async fn remove_by_filters(&self, filters: &[Filter]) -> Result<usize> {
    delete_events_by_filters(&self.db, filters).await
  }

  pub async fn has_event(&self, id: &str) -> Result<bool> {
    has_event(&self.db, id).await
  }

  pub async fn get_event(&self, id: &str) -> Result<Option<Event>> {
    get_event(&self.db, id).await
  }

  pub async fn has_replaceable(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Result<bool> {
    has_replaceable(&self.db, kind, pubkey, identifier.unwrap_or_default()).await
  }

  pub async fn get_replaceable(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Result<Option<Event>> {
    get_replaceable(&self.db, kind, pubkey, identifier.unwrap_or_default()).await
  }

  pub async fn get_replaceable_history(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Result<Vec<Event>> {
    get_replaceable_history(&self.db, kind, pubkey, identifier.unwrap_or_default()).await
  }

  pub async fn get_by_filters(&self, filters: &[Filter]) -> Result<Vec<Event>> {
    check_filters(self.search, filters)?;
    get_events_by_filters(&self.db, filters).await
  }

  pub async fn get_timeline(&self, filters: &[Filter]) -> Result<Vec<Event>> {
    self.get_by_filters(filters).await
  }

  pub async fn get_sync_pairs(&self, filters: &[Filter]) -> Result<Vec<SyncPair>> {
    check_filters(self.search, filters)?;
    get_sync_pairs(&self.db, filters).await
  }

  pub fn set_search_content_formatter(
    &self,
    formatter: impl Fn(&Event) -> String + Send + Sync + 'static,
  ) {
    *self.formatter.write() = Arc::new(formatter);
  }

  pub fn get_search_content_formatter(&self) -> Arc<SearchContentFormatter> {
    self.formatter.read().clone()
  }

  pub async fn rebuild_search_index(&self) -> Result<()> {
    let formatter = self.formatter().ok_or(SqliteError::SearchDisabled)?;
    rebuild_search_index(&self.db, &*formatter).await
  }

  pub(super) async fn write_transaction(
    &self,
    add: Option<&Event>,
    remove: &[String],
  ) -> Result<()> {
    let search = !remove.is_empty() && has_search_table(&self.db).await?;
    let mut writes = Vec::new();
    for id in remove {
      append_delete(&mut writes, id, search);
    }
    if let Some(event) = add {
      append_insert(&mut writes, event, self.formatter().as_deref())?;
    }
    self.db.batch(writes).await.map(|_| ())
  }
}
