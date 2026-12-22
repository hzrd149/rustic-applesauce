use std::marker::PhantomData;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Statement<P = (), R = ()> {
  pub sql: &'static str,
  signature: PhantomData<fn(P) -> R>,
}

impl<P, R> Statement<P, R> {
  pub const fn new(sql: &'static str) -> Self {
    Self {
      sql,
      signature: PhantomData,
    }
  }
}

pub trait StatementSignature {
  type Params;
  type Output;
}

impl<P, R> StatementSignature for Statement<P, R> {
  type Params = P;
  type Output = R;
}

pub type StatementParams<T> = <T as StatementSignature>::Params;
pub type StatementResult<T> = <T as StatementSignature>::Output;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventRow {
  pub id: String,
  pub kind: u64,
  pub pubkey: String,
  pub created_at: u64,
  pub content: String,
  pub tags: String,
  pub sig: String,
}

type InsertEventParams = (String, u64, String, u64, String, String, String, String);
type AddressParams = (u64, String, String);

pub(super) fn schema(search: bool) -> impl Iterator<Item = &'static str> {
  [
    CREATE_EVENTS_TABLE_STATEMENT,
    CREATE_EVENT_TAGS_TABLE_STATEMENT,
  ]
  .into_iter()
  .chain(search.then_some(CREATE_SEARCH_TABLE_STATEMENT))
  .chain(CREATE_INDEXES_STATEMENTS.iter().copied())
  .map(|statement| statement.sql)
}

pub const CREATE_EVENTS_TABLE_STATEMENT: Statement = Statement::new(
  "
  CREATE TABLE IF NOT EXISTS events (
    id TEXT PRIMARY KEY,
    kind INTEGER NOT NULL,
    pubkey TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    content TEXT NOT NULL,
    tags TEXT,
    sig TEXT NOT NULL,
    identifier TEXT NOT NULL DEFAULT ''
  )",
);

pub const CREATE_EVENT_TAGS_TABLE_STATEMENT: Statement = Statement::new(
  "
  CREATE TABLE IF NOT EXISTS event_tags (
    event_id TEXT NOT NULL REFERENCES events(id) ON DELETE CASCADE,
    tag_name TEXT NOT NULL,
    tag_value TEXT NOT NULL,
    PRIMARY KEY (event_id, tag_name, tag_value)
  )",
);

pub const CREATE_SEARCH_TABLE_STATEMENT: Statement = Statement::new(
  "
  CREATE VIRTUAL TABLE IF NOT EXISTS events_search USING fts5(
    event_id UNINDEXED,
    content,
    kind UNINDEXED,
    pubkey UNINDEXED,
    created_at UNINDEXED
  )",
);

// Keep the same table and index names so databases can move between implementations.
pub const CREATE_INDEXES_STATEMENTS: &[Statement] = &[
  Statement::new("DROP INDEX IF EXISTS kind_idx"),
  Statement::new("DROP INDEX IF EXISTS pubkey_idx"),
  Statement::new("DROP INDEX IF EXISTS identifier_idx"),
  Statement::new("DROP INDEX IF EXISTS event_tags_event_id_idx"),
  Statement::new("DROP INDEX IF EXISTS event_tags_name_value_idx"),
  Statement::new("CREATE INDEX IF NOT EXISTS created_at_idx ON events(created_at)"),
  Statement::new("CREATE INDEX IF NOT EXISTS kind_created_at_idx ON events(kind, created_at)"),
  Statement::new("CREATE INDEX IF NOT EXISTS pubkey_created_at_idx ON events(pubkey, created_at)"),
  Statement::new(
    "CREATE INDEX IF NOT EXISTS pubkey_kind_created_at_idx ON events(pubkey, kind, created_at)",
  ),
  Statement::new(
    "CREATE INDEX IF NOT EXISTS replaceable_idx ON events(kind, pubkey, identifier, created_at)",
  ),
  Statement::new(
    "CREATE INDEX IF NOT EXISTS event_tags_name_value_event_idx ON event_tags(tag_name, tag_value, event_id)",
  ),
];

pub const INSERT_EVENT_STATEMENT: Statement<InsertEventParams> = Statement::new(
  "
  INSERT INTO events (id, kind, pubkey, created_at, content, tags, sig, identifier)
  VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
);
pub const INSERT_EVENT_STATEMENT_WITH_IGNORE: Statement<InsertEventParams> = Statement::new(
  "
  INSERT OR IGNORE INTO events (id, kind, pubkey, created_at, content, tags, sig, identifier)
  VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
);
pub const INSERT_EVENT_TAG_STATEMENT: Statement<[String; 3]> =
  Statement::new("INSERT INTO event_tags (event_id, tag_name, tag_value) VALUES (?, ?, ?)");
pub const INSERT_EVENT_TAG_STATEMENT_WITH_IGNORE: Statement<[String; 3]> = Statement::new(
  "INSERT OR IGNORE INTO event_tags (event_id, tag_name, tag_value) VALUES (?, ?, ?)",
);
pub const INSERT_SEARCH_CONTENT_STATEMENT: Statement<(String, String, u64, String, u64)> =
  Statement::new(
    "
  INSERT OR REPLACE INTO events_search (event_id, content, kind, pubkey, created_at)
  VALUES (?, ?, ?, ?, ?)",
  );
pub const INSERT_NEW_SEARCH_CONTENT_STATEMENT: Statement<(
  String,
  String,
  u64,
  String,
  u64,
  String,
)> = Statement::new(
  "
  INSERT INTO events_search (event_id, content, kind, pubkey, created_at)
  SELECT ?, ?, ?, ?, ? WHERE NOT EXISTS (SELECT 1 FROM events WHERE id = ?)",
);

pub const DELETE_EVENT_STATEMENT: Statement<[String; 1]> =
  Statement::new("DELETE FROM events WHERE id = ?");
pub const DELETE_EVENT_TAGS_STATEMENT: Statement<[String; 1]> =
  Statement::new("DELETE FROM event_tags WHERE event_id = ?");
pub const DELETE_SEARCH_CONTENT_STATEMENT: Statement<[String; 1]> =
  Statement::new("DELETE FROM events_search WHERE event_id = ?");

pub const HAS_EVENT_STATEMENT: Statement<[String; 1], usize> =
  Statement::new("SELECT count(*) AS count FROM events WHERE id = ?");
pub const HAS_REPLACEABLE_STATEMENT: Statement<AddressParams, usize> = Statement::new(
  "SELECT count(*) AS count FROM events WHERE kind = ? AND pubkey = ? AND identifier = ?",
);
pub const GET_EVENT_STATEMENT: Statement<[String; 1], EventRow> =
  Statement::new("SELECT * FROM events WHERE id = ?");
pub const GET_ALL_EVENTS_STATEMENT: Statement<(), EventRow> =
  Statement::new("SELECT * FROM events");
pub const GET_REPLACEABLE_STATEMENT: Statement<AddressParams, EventRow> = Statement::new(
  "
  SELECT * FROM events WHERE kind = ? AND pubkey = ? AND identifier = ?
  ORDER BY created_at DESC, id ASC LIMIT 1",
);
pub const GET_REPLACEABLE_HISTORY_STATEMENT: Statement<AddressParams, EventRow> = Statement::new(
  "
  SELECT * FROM events WHERE kind = ? AND pubkey = ? AND identifier = ?
  ORDER BY created_at DESC, id ASC",
);
