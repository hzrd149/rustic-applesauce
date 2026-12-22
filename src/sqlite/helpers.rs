use super::{Result, SqliteError};
use crate::{Event, Filter, helpers::is_never_matching_filter};
use rusqlite::{
  Row,
  types::{Type, Value},
};

pub use super::statements::*;

pub type FilterWithSearch = Filter;
pub type SearchContentFormatter = dyn Fn(&Event) -> String + Send + Sync;

pub(super) fn check_filters(search: bool, filters: &[Filter]) -> Result<()> {
  if !search && filters.iter().any(|f| f.search.is_some()) {
    return Err(SqliteError::SearchDisabled);
  }
  Ok(())
}

pub(super) fn encode_tags(event: &Event) -> String {
  serde_json::to_string(&event.tags).expect("arrays of strings always encode to JSON")
}

pub fn default_search_content_formatter(event: &Event) -> String {
  event.content.clone()
}

pub fn enhanced_search_content_formatter(event: &Event) -> String {
  let mut content = if event.kind == 0
    && let Ok(profile) = serde_json::from_str::<serde_json::Value>(&event.content)
    && profile.is_object()
  {
    ["name", "display_name", "about", "nip05", "lud16"]
      .into_iter()
      .filter_map(|field| profile[field].as_str())
      .filter(|value| !value.is_empty())
      .collect::<Vec<_>>()
      .join(" ")
  } else {
    default_search_content_formatter(event)
  };
  for tag in &event.tags {
    if let [name, value, ..] = &tag[..]
      && matches!(
        name.as_str(),
        "t" | "subject" | "title" | "summary" | "description" | "d"
      )
    {
      content.push(' ');
      content.push_str(value);
    }
  }
  content
}

pub fn row_to_event(row: EventRow) -> serde_json::Result<Event> {
  let tags = if row.tags.is_empty() {
    Vec::new()
  } else {
    serde_json::from_str(&row.tags)?
  };
  Ok(Event {
    id: row.id,
    pubkey: row.pubkey,
    kind: row.kind,
    created_at: row.created_at,
    tags,
    content: row.content,
    sig: row.sig,
  })
}

pub(super) fn read_event_row(row: &Row<'_>) -> rusqlite::Result<Event> {
  let index = row.as_ref().column_index("tags")?;
  row_to_event(EventRow {
    tags: row.get::<_, Option<String>>(index)?.unwrap_or_default(),
    id: row.get("id")?,
    pubkey: row.get("pubkey")?,
    kind: row.get("kind")?,
    created_at: row.get("created_at")?,
    content: row.get("content")?,
    sig: row.get("sig")?,
  })
  .map_err(|error| rusqlite::Error::FromSqlConversionFailure(index, Type::Text, Box::new(error)))
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Projection {
  #[default]
  Events,
  SyncPairs,
}

#[derive(Debug, PartialEq)]
pub struct SqlQuery {
  pub sql: String,
  pub params: Vec<Value>,
}

impl SqlQuery {
  pub fn new(sql: impl Into<String>, params: impl Into<Vec<Value>>) -> Self {
    Self {
      sql: sql.into(),
      params: params.into(),
    }
  }
}

#[derive(Debug, Default, PartialEq)]
pub struct FilterConditions {
  pub conditions: Vec<String>,
  pub params: Vec<Value>,
  pub search: bool,
}

fn placeholders(n: usize) -> String {
  vec!["?"; n].join(", ")
}

fn tag_conditions(filter: &Filter) -> FilterConditions {
  let mut result = FilterConditions::default();
  let mut tags = filter.tags.iter().collect::<Vec<_>>();
  // Bind mandatory tags first, then alternatives. Stable SQL shapes share a cached statement.
  tags.sort_unstable_by_key(|(name, _)| (!name.starts_with('&'), *name));
  for (key, values) in tags {
    let (and, name) = if let Some(name) = key.strip_prefix('&') {
      (true, name)
    } else if let Some(name) = key.strip_prefix('#') {
      (false, name)
    } else {
      continue;
    };
    let required = if and {
      None
    } else {
      filter.tags.get(&format!("&{name}"))
    };
    let values = values
      .iter()
      .filter(|value| !required.is_some_and(|required| required.contains(value)))
      .collect::<Vec<_>>();
    if values.is_empty() {
      continue;
    }
    let mut clause = format!(
      "events.id IN (SELECT event_id FROM event_tags WHERE tag_name = ? AND tag_value IN ({})",
      placeholders(values.len())
    );
    result.params.push(Value::Text(name.into()));
    result
      .params
      .extend(values.iter().map(|value| Value::Text((*value).clone())));
    if and {
      clause.push_str(" GROUP BY event_id HAVING count(DISTINCT tag_value) = ?");
      // The allocation for Vec<&String> fits in isize::MAX bytes.
      result.params.push(Value::Integer(values.len() as i64));
    }
    clause.push(')');
    result.conditions.push(clause);
  }
  result
}

pub fn build_filter_conditions(filter: &FilterWithSearch) -> Result<FilterConditions> {
  // Check raw lists before NIP-91 removes OR values already required by an AND list.
  if is_never_matching_filter(filter) {
    return Ok(FilterConditions {
      conditions: vec!["0".into()],
      ..Default::default()
    });
  }
  let mut out = FilterConditions::default();
  if let Some(search) = filter.search.as_ref().filter(|s| !s.trim().is_empty()) {
    // Binding prevents SQL injection. Quoting also treats FTS operators as literal input.
    out.conditions.push("events_search MATCH ?".into());
    out
      .params
      .push(Value::Text(format!("\"{}\"", search.replace('"', "\"\""))));
    out.search = true;
  }
  let tags = tag_conditions(filter);
  // Unary + forces SQLite to look up tag IDs first instead of scanning a kind index.
  let column = if tags.conditions.is_empty() {
    "events."
  } else {
    "+events."
  };
  if let Some(ids) = &filter.ids {
    out
      .conditions
      .push(format!("events.id IN ({})", placeholders(ids.len())));
    out.params.extend(ids.iter().cloned().map(Value::Text));
  }
  if let Some(kinds) = &filter.kinds {
    out
      .conditions
      .push(format!("{column}kind IN ({})", placeholders(kinds.len())));
    for &kind in kinds {
      out.params.push(Value::Integer(kind.try_into()?));
    }
  }
  if let Some(authors) = &filter.authors {
    out.conditions.push(format!(
      "{column}pubkey IN ({})",
      placeholders(authors.len())
    ));
    out.params.extend(authors.iter().cloned().map(Value::Text));
  }
  for (time, op) in [(filter.since, ">="), (filter.until, "<=")] {
    if let Some(time) = time {
      out.conditions.push(format!("{column}created_at {op} ?"));
      out.params.push(Value::Integer(time.try_into()?));
    }
  }
  out.conditions.extend(tags.conditions);
  out.params.extend(tags.params);
  Ok(out)
}

fn where_clause(parts: Vec<FilterConditions>) -> Option<SqlQuery> {
  if parts.is_empty() {
    return None;
  }
  // FTS5 cannot evaluate MATCH across arbitrary OR expressions. Run each match in
  // its own SELECT, then merge ids and retain their best rank before the global limit.
  let search = parts.iter().any(|part| part.search);
  let mut clauses = Vec::with_capacity(parts.len());
  let mut params = Vec::new();
  for part in parts {
    let clause = if part.conditions.is_empty() {
      "1=1".into()
    } else {
      part.conditions.join(" AND ")
    };
    let sql = if part.search {
      format!(
        "SELECT events.id, events_search.rank AS score FROM events
               JOIN events_search ON events.id = events_search.event_id WHERE {clause}"
      )
    } else if search {
      format!("SELECT events.id, 0 AS score FROM events WHERE {clause}")
    } else {
      format!("({clause})")
    };
    clauses.push(sql);
    params.extend(part.params);
  }
  let sql = if search {
    format!(
      "JOIN (SELECT id, min(score) AS score FROM ({}) GROUP BY id) hits
             ON events.id = hits.id",
      clauses.join(" UNION ALL ")
    )
  } else {
    format!("WHERE {}", clauses.join(" OR "))
  };
  Some(SqlQuery { sql, params })
}

pub fn build_filters_query(
  filters: &[FilterWithSearch],
  projection: Projection,
) -> Result<Option<SqlQuery>> {
  let mut rank = false;
  let mut parts = Vec::with_capacity(filters.len());
  for filter in filters {
    let part = build_filter_conditions(filter)?;
    if part.search {
      match filter.order.as_deref() {
        Some("rank") => rank = true,
        Some("created_at") => rank = false,
        _ => {}
      }
    }
    parts.push(part);
  }
  let Some(mut query) = where_clause(parts) else {
    return Ok(None);
  };
  let columns = match projection {
    Projection::Events => "events.*",
    Projection::SyncPairs => "events.id, events.created_at",
  };
  let order = if rank { "hits.score, " } else { "" };
  query.sql = format!(
    "SELECT {columns} FROM events {} ORDER BY {order}events.created_at DESC, events.id ASC",
    query.sql
  );
  if let Some(limit) = filters
    .iter()
    .filter_map(|f| f.limit)
    .min()
    .filter(|n| *n > 0)
  {
    query.sql.push_str(" LIMIT ?");
    query.params.push(Value::Integer(limit.try_into()?));
  }
  Ok(Some(query))
}

pub fn build_delete_filters_query(filters: &[FilterWithSearch]) -> Result<Option<SqlQuery>> {
  if filters.iter().any(|filter| filter.search.is_some()) {
    return Err(SqliteError::SearchDelete);
  }
  let parts = filters
    .iter()
    .map(build_filter_conditions)
    .collect::<Result<_>>()?;
  Ok(where_clause(parts))
}
