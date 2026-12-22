use super::native::*;
use super::*;
use crate::{Event, Filter, store::EventDatabase};
use rusqlite::{Connection, params_from_iter};
use std::sync::Arc;

mod libsql;

#[test]
fn sqlite_root_and_helpers_export_the_same_preparable_statements_and_converters() {
  use crate::sqlite::{self, helpers};
  let db = Connection::open_in_memory().unwrap();
  create_tables(&db, true).unwrap();
  macro_rules! statements {
    ($($name:ident => $count:expr),+ $(,)?) => {$({
      assert_eq!(sqlite::$name.sql,helpers::$name.sql);
      assert_eq!(db.prepare(sqlite::$name.sql).unwrap().parameter_count(),$count);
    })+};
  }
  statements!(
    CREATE_EVENTS_TABLE_STATEMENT=>0,
    CREATE_EVENT_TAGS_TABLE_STATEMENT=>0,
    CREATE_SEARCH_TABLE_STATEMENT=>0,
    DELETE_EVENT_STATEMENT=>1,
    DELETE_EVENT_TAGS_STATEMENT=>1,
    DELETE_SEARCH_CONTENT_STATEMENT=>1,
    GET_ALL_EVENTS_STATEMENT=>0,
    GET_EVENT_STATEMENT=>1,
    GET_REPLACEABLE_HISTORY_STATEMENT=>3,
    GET_REPLACEABLE_STATEMENT=>3,
    HAS_EVENT_STATEMENT=>1,
    HAS_REPLACEABLE_STATEMENT=>3,
    INSERT_EVENT_STATEMENT=>8,
    INSERT_EVENT_STATEMENT_WITH_IGNORE=>8,
    INSERT_EVENT_TAG_STATEMENT=>3,
    INSERT_EVENT_TAG_STATEMENT_WITH_IGNORE=>3,
    INSERT_NEW_SEARCH_CONTENT_STATEMENT=>6,
    INSERT_SEARCH_CONTENT_STATEMENT=>5,
  );
  assert_eq!(
    sqlite::CREATE_INDEXES_STATEMENTS,
    helpers::CREATE_INDEXES_STATEMENTS
  );
  let row = EventRow {
    id: "i".into(),
    kind: 1,
    pubkey: "p".into(),
    created_at: 1,
    content: "text".into(),
    tags: r#"[["t","rust"]]"#.into(),
    sig: "s".into(),
  };
  let note = sqlite::row_to_event(row.clone()).unwrap();
  assert_eq!(note, helpers::row_to_event(row).unwrap());
  assert_eq!(
    sqlite::default_search_content_formatter(&note),
    helpers::default_search_content_formatter(&note)
  );
  assert_eq!(
    sqlite::enhanced_search_content_formatter(&note),
    helpers::enhanced_search_content_formatter(&note)
  );
  let filters = filters(r##"[{"#t":["rust"]}]"##);
  assert_eq!(
    sqlite::build_filter_conditions(&filters[0]).unwrap(),
    helpers::build_filter_conditions(&filters[0]).unwrap()
  );
  assert_eq!(
    sqlite::build_filters_query(&filters, Projection::SyncPairs).unwrap(),
    helpers::build_filters_query(&filters, Projection::SyncPairs).unwrap()
  );
  assert_eq!(
    sqlite::build_delete_filters_query(&filters).unwrap(),
    helpers::build_delete_filters_query(&filters).unwrap()
  );
}

#[test]
fn native_exports_share_their_connection_with_a_store_backend() {
  use crate::sqlite::native;
  let db = Connection::open_in_memory().unwrap();
  native::create_tables(&db, true).unwrap();
  let note = event("one", 30023, 100, &[("d", "article")]);
  assert!(native::insert_event(&db, &note, None).unwrap());
  assert!(native::has_event(&db, "one").unwrap());
  assert_eq!(native::get_event(&db, "one").unwrap(), Some(note.clone()));
  assert!(native::has_replaceable(&db, 30023, "alice", "article").unwrap());
  assert_eq!(
    native::get_replaceable(&db, 30023, "alice", "article").unwrap(),
    Some(note.clone())
  );
  assert_eq!(
    native::get_replaceable_history(&db, 30023, "alice", "article").unwrap(),
    std::slice::from_ref(&note)
  );
  native::insert_search_content(&db, &note, &default_search_content_formatter).unwrap();
  assert_eq!(
    native::search_events(&db, "hello", Filter::default()).unwrap(),
    std::slice::from_ref(&note)
  );
  native::delete_search_content(&db, "one").unwrap();
  assert!(
    native::search_events(&db, "hello", Filter::default())
      .unwrap()
      .is_empty()
  );
  native::rebuild_search_index(&db, &enhanced_search_content_formatter).unwrap();
  let search = filters(r#"[{"search":"article"}]"#);
  assert_eq!(
    native::get_events_by_filters(&db, &search).unwrap(),
    std::slice::from_ref(&note)
  );
  assert_eq!(native::get_sync_pairs(&db, &search).unwrap()[0].id, note.id);
  assert!(!native::delete_event(&db, "absent").unwrap());
  assert_eq!(native::delete_events_by_filters(&db, &[]).unwrap(), 0);
  let db = native::NativeSqliteEventDatabase::from_database(
    db,
    NativeSqliteEventDatabaseOptions {
      search: true,
      ..Default::default()
    },
  )
  .unwrap();
  let backend: &dyn EventDatabase<Error = SqliteError> = &db;
  assert!(backend.has_event("one").unwrap());
  assert_eq!(backend.get_event("one").unwrap(), Some(note.clone()));
  assert!(
    backend
      .has_replaceable(30023, "alice", Some("article"))
      .unwrap()
  );
  assert_eq!(
    backend
      .get_replaceable(30023, "alice", Some("article"))
      .unwrap(),
    Some(note.clone())
  );
  assert_eq!(
    backend
      .get_replaceable_history(30023, "alice", Some("article"))
      .unwrap(),
    std::slice::from_ref(&note)
  );
  assert!(matches!(
    backend.remove_by_filters(&search),
    Err(SqliteError::SearchDelete)
  ));
  assert!(backend.remove("one").unwrap());
  assert_eq!(backend.add(note.clone()).unwrap(), note);
  assert_eq!(backend.remove_by_filters(&[Filter::default()]).unwrap(), 1);
}

#[tokio::test]
async fn async_database_exports_retain_indexed_lookups_and_search_delete_protection() {
  use crate::{sqlite, store::AsyncEventDatabase};
  let local = sqlite::AsyncSqliteEventDatabase::from_database(
    Connection::open_in_memory().unwrap(),
    Default::default(),
  )
  .await
  .unwrap();
  local.initialize().await.unwrap();
  let libsql = sqlite::LibsqlEventDatabase::open(":memory:", Default::default())
    .await
    .unwrap();
  let databases: [&dyn AsyncEventDatabase<Error = SqliteError>; 2] = [&local, &libsql];
  for db in databases {
    let profile = event("one", 0, 100, &[]);
    let note = event("two", 1, 200, &[("t", "cats")]);
    assert_eq!(db.add(profile.clone()).await.unwrap(), profile);
    assert_eq!(db.add(note.clone()).await.unwrap(), note);
    assert!(db.has_event("two").await.unwrap());
    assert_eq!(db.get_event("one").await.unwrap(), Some(profile.clone()));
    assert!(db.has_replaceable(0, "alice", None).await.unwrap());
    assert_eq!(
      db.get_replaceable(0, "alice", None).await.unwrap(),
      Some(profile.clone())
    );
    assert_eq!(
      db.get_replaceable_history(0, "alice", None).await.unwrap(),
      [profile]
    );
    let all = [Filter::default()];
    assert_eq!(ids(db.get_by_filters(&all).await.unwrap()), ["two", "one"]);
    assert_eq!(ids(db.get_timeline(&all).await.unwrap()), ["two", "one"]);
    assert_eq!(db.get_sync_pairs(&all).await.unwrap()[0].id, note.id);
    assert!(matches!(
      db.remove_by_filters(&filters(r#"[{"search":"hello"}]"#))
        .await,
      Err(SqliteError::SearchDelete)
    ));
    assert!(db.remove("two").await.unwrap());
    assert_eq!(db.remove_by_filters(&all).await.unwrap(), 1);
  }
}

fn event(id: &str, kind: u64, created_at: u64, tags: &[(&str, &str)]) -> Event {
  Event {
    id: id.into(),
    kind,
    created_at,
    pubkey: "alice".into(),
    content: format!("hello {id}"),
    sig: "unverified".into(),
    tags: tags
      .iter()
      .map(|(k, v)| vec![(*k).into(), (*v).into()])
      .collect(),
  }
}

fn ids(events: Vec<Event>) -> Vec<String> {
  events.into_iter().map(|event| event.id).collect()
}

fn filters(spec: &str) -> Vec<Filter> {
  serde_json::from_str(spec).unwrap()
}

fn searchable() -> NativeSqliteEventDatabase {
  NativeSqliteEventDatabase::with_options(
    ":memory:",
    NativeSqliteEventDatabaseOptions {
      search: true,
      ..Default::default()
    },
  )
  .unwrap()
}

fn count(db: &NativeSqliteEventDatabase, table: &str) -> i64 {
  db.with_connection(|connection| {
    Ok(
      connection.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
        row.get(0)
      })?,
    )
  })
  .unwrap()
}

#[test]
fn typed_statements_keep_parameter_and_row_types_for_custom_queries() {
  type Lookup = Statement<[String; 1], EventRow>;
  let lookup: Lookup = Statement::new(GET_EVENT_STATEMENT.sql);
  let params: StatementParams<Lookup> = ["id".into()];
  let raw: StatementResult<Lookup> = EventRow {
    id: params[0].clone(),
    kind: 1,
    pubkey: "alice".into(),
    created_at: 100,
    content: "hello id".into(),
    tags: r#"[["t","first"]]"#.into(),
    sig: "unverified".into(),
  };
  let note = row_to_event(raw).unwrap();
  let db = Connection::open_in_memory().unwrap();
  create_tables(&db, false).unwrap();
  assert!(insert_event(&db, &note, None).unwrap());
  assert_eq!(
    db.query_row(lookup.sql, params, read_event_row).unwrap(),
    note
  );
}

#[test]
fn shared_schema_distinguishes_strict_and_idempotent_inserts() {
  let db = Connection::open_in_memory().unwrap();
  create_tables(&db, false).unwrap();
  db.execute(
    INSERT_EVENT_STATEMENT.sql,
    ("e", 1, "p", 10, "content", "[]", "sig", ""),
  )
  .unwrap();
  let tag = ("e", "t", "rust");
  assert_eq!(db.execute(INSERT_EVENT_TAG_STATEMENT.sql, tag).unwrap(), 1);
  assert!(db.execute(INSERT_EVENT_TAG_STATEMENT.sql, tag).is_err());
  assert_eq!(
    db.execute(INSERT_EVENT_TAG_STATEMENT_WITH_IGNORE.sql, tag)
      .unwrap(),
    0
  );
  assert_eq!(
    db.execute(DELETE_EVENT_TAGS_STATEMENT.sql, ["e"]).unwrap(),
    1
  );
  assert!(delete_search_content(&db, "e").is_err());
  create_tables(&db, true).unwrap();
  delete_search_content(&db, "e").unwrap();
  assert_eq!(
    db.execute(
      INSERT_NEW_SEARCH_CONTENT_STATEMENT.sql,
      ("e", "hello", 1, "p", 10, "e")
    )
    .unwrap(),
    0
  );
  assert_eq!(
    db.execute(
      INSERT_NEW_SEARCH_CONTENT_STATEMENT.sql,
      ("x", "hello", 1, "p", 10, "x")
    )
    .unwrap(),
    1
  );
}

#[test]
fn preserves_first_event_and_tags_and_isolates_connections() {
  let first = NativeSqliteEventDatabase::new().unwrap();
  let second = NativeSqliteEventDatabase::open(":memory:").unwrap();
  let mut note = event(
    "one",
    1,
    100,
    &[
      ("a", "30023:pub:key"),
      ("r", "wss://server"),
      ("t", "meme"),
      ("t", "meme"),
      ("subject", "skip"),
      ("p", ""),
      ("K", "7"),
    ],
  );
  note.tags.push(vec![]);
  let original = note.clone();
  assert_eq!(first.add(note.clone()).unwrap(), original);
  note.content = "duplicate".into();
  note.tags.clear();
  assert_eq!(first.add(note).unwrap().id, "one");
  first.add(event("two", 1, 101, &[])).unwrap();
  assert_eq!(first.get_event("one").unwrap(), Some(original.clone()));
  assert_eq!(
    first.get_event("two").unwrap().unwrap().content,
    "hello two"
  );
  assert_eq!(second.get_event("one").unwrap(), None);
  assert_eq!(count(&first, "event_tags"), 4);
  for spec in [
    r##"[{"#a":["30023:pub:key"]}]"##,
    r##"[{"#r":["wss://server"]}]"##,
    r##"[{"#K":["7"]}]"##,
  ] {
    assert_eq!(
      first.get_by_filters(&filters(spec)).unwrap(),
      std::slice::from_ref(&original)
    );
  }
  assert!(first.has_event("one").unwrap());
  assert!(first.remove("one").unwrap());
  assert!(!first.remove("one").unwrap());
  assert!(!first.has_event("one").unwrap());
  assert_eq!(count(&first, "event_tags"), 0);
  assert!(first.has_event("two").unwrap());
}

#[test]
fn replacement_history_keeps_versions_and_distinct_addresses() {
  let db = NativeSqliteEventDatabase::new().unwrap();
  for e in [
    event("b", 0, 200, &[]),
    event("a", 0, 200, &[]),
    event("c", 0, 100, &[]),
    event("d", 30000, 800, &[("d", "first"), ("d", "second")]),
    event("e", 30000, 900, &[("d", "second")]),
  ] {
    db.add(e).unwrap();
  }
  assert_eq!(
    db.get_replaceable(0, "alice", None).unwrap().unwrap().id,
    "a"
  );
  assert_eq!(
    ids(db.get_replaceable_history(0, "alice", None).unwrap()),
    ["a", "b", "c"]
  );
  assert_eq!(
    db.get_replaceable(30000, "alice", Some("first"))
      .unwrap()
      .unwrap()
      .id,
    "d"
  );
  assert!(db.has_replaceable(30000, "alice", Some("second")).unwrap());
  assert!(!db.has_replaceable(30000, "alice", None).unwrap());
  assert_eq!(db.get_replaceable(0, "bob", None).unwrap(), None);
}

#[test]
fn query_combines_tag_constraints_consuming_and_values_before_or() {
  use rusqlite::types::Value::{Integer, Text};

  let db = NativeSqliteEventDatabase::new().unwrap();
  for e in [
    event(
      "a",
      1,
      2,
      &[
        ("t", "meme"),
        ("t", "cat"),
        ("t", "white"),
        ("p", "bob"),
        ("e", "A"),
      ],
    ),
    event("b", 1, 2, &[("t", "meme"), ("t", "cat"), ("t", "black")]),
    event("c", 1, 1, &[("t", "meme"), ("t", "cat")]),
    event("d", 1, 1, &[("t", "dog"), ("t", "bird")]),
    event("e", 1, 1, &[("t", "meme")]),
  ] {
    db.add(e).unwrap();
  }
  let cases = [
    (
      r##"[{"&t":["meme","cat"],"#t":["meme","cat","white","black"]}]"##,
      vec!["a", "b"],
    ),
    (
      r##"[{"&t":["meme","cat"],"#t":["meme","cat"]}]"##,
      vec!["a", "b", "c"],
    ),
    (r##"[{"&t":["meme","cat","black"]}]"##, vec!["b"]),
    (
      r##"[{"&t":["meme"],"&p":["bob"],"#e":["A","B"]}]"##,
      vec!["a"],
    ),
    (
      r##"[{"&t":["dog","bird"]},{"&t":["meme","cat"]}]"##,
      vec!["a", "b", "c", "d"],
    ),
    (r##"[{"&t":[],"#t":[],"other":["ignored"]}]"##, vec![]),
    (r#"[{"other":[]}]"#, vec!["a", "b", "c", "d", "e"]),
    (
      r##"[{"&t":["meme","cat"],"since":2,"until":2,"kinds":[1],"authors":["alice"]}]"##,
      vec!["a", "b"],
    ),
    (
      r##"[{"#t":["meme"],"since":1,"until":1,"ids":["c","d","e"],"kinds":[1,2]}]"##,
      vec!["c", "e"],
    ),
    (r##"[{"&t":["dog","cat"]}]"##, vec![]),
    (r##"[{"kinds":[999]}]"##, vec![]),
    (r##"[{"limit":3},{"kinds":[1],"limit":1}]"##, vec!["a"]),
    (r##"[{"limit":0}]"##, vec!["a", "b", "c", "d", "e"]),
    ("[]", vec![]),
  ];
  let first = &filters(cases[0].0)[0];
  assert_eq!(
    build_filter_conditions(first).unwrap().params,
    [
      Text("t".into()),
      Text("meme".into()),
      Text("cat".into()),
      Integer(2),
      Text("t".into()),
      Text("white".into()),
      Text("black".into()),
    ]
  );
  for (spec, expected) in cases {
    let filters = filters(spec);
    assert_eq!(ids(db.get_timeline(&filters).unwrap()), expected, "{spec}");
    let pairs = db.get_sync_pairs(&filters).unwrap();
    assert_eq!(
      pairs.into_iter().map(|pair| pair.id).collect::<Vec<_>>(),
      expected
    );
  }
}

#[test]
fn timeline_and_deletion_use_the_same_kind_author_time_and_tag_predicates() {
  for (spec, matching) in [
    (r#"[{"kinds":[0]}]"#, vec!["d", "a"]),
    (r#"[{"kinds":[1]}]"#, vec!["e", "c", "b"]),
    (r#"[{"authors":["alice"]}]"#, vec!["e", "b", "a"]),
    (r#"[{"kinds":[0,1],"authors":["bob"]}]"#, vec!["d", "c"]),
    (r#"[{"ids":["a","d"]}]"#, vec!["d", "a"]),
    (r#"[{"since":200,"until":400}]"#, vec!["d", "c", "b"]),
    (r##"[{"#t":["meme"]}]"##, vec!["e", "c", "a"]),
    (
      r##"[{"#t":["meme"],"since":400,"until":600,"authors":["alice"],"kinds":[1]}]"##,
      vec!["e"],
    ),
    (r##"[{"kinds":[1],"&t":["meme"]}]"##, vec!["e", "c"]),
    (r##"[{"&t":["cat","meme"]}]"##, vec!["e", "c", "a"]),
    (r#"[{"kinds":[999]}]"#, vec![]),
  ] {
    let db = searchable();
    for (id, kind, author, time, tag) in [
      ("c", 1, "bob", 300, "meme"),
      ("a", 0, "alice", 100, "meme"),
      ("d", 0, "bob", 400, "other"),
      ("b", 1, "alice", 200, "other"),
      ("e", 1, "alice", 500, "meme"),
    ] {
      let mut note = event(id, kind, time, &[("t", tag), ("t", tag), ("t", "cat")]);
      note.pubkey = author.into();
      db.add(note).unwrap();
    }
    let filter = filters(spec);
    assert_eq!(ids(db.get_by_filters(&filter).unwrap()), matching, "{spec}");
    assert_eq!(ids(db.get_timeline(&filter).unwrap()), matching, "{spec}");
    assert_eq!(
      db.remove_by_filters(&filter).unwrap(),
      matching.len(),
      "{spec}"
    );
    assert!(db.get_sync_pairs(&filter).unwrap().is_empty());
    let remaining = 5 - matching.len() as i64;
    assert_eq!(count(&db, "events"), remaining);
    assert_eq!(count(&db, "event_tags"), remaining * 2);
    assert_eq!(count(&db, "events_search"), remaining);
  }
}

#[test]
fn empty_selector_never_deletes_the_database_but_explicit_match_all_does() {
  let db = searchable();
  db.add(event("profile", 0, 0, &[])).unwrap();
  db.add(event("one", 1, 100, &[("t", "meme")])).unwrap();
  for spec in [
    "[]",
    r#"[{"ids":[]}]"#,
    r#"[{"kinds":[]}]"#,
    r#"[{"authors":[]}]"#,
    r##"[{"#t":[]}]"##,
    r#"[{"&t":[]}]"#,
    r##"[{"kinds":[]},{"#t":[]}]"##,
    r#"[{"kinds":[]},{"&t":[]}]"#,
    r##"[{"&t":["meme"],"#t":[]}]"##,
    r##"[{"&t":[],"#t":["meme"]}]"##,
  ] {
    let filters = filters(spec);
    assert!(db.get_by_filters(&filters).unwrap().is_empty(), "{spec}");
    assert!(db.get_sync_pairs(&filters).unwrap().is_empty(), "{spec}");
    assert_eq!(db.remove_by_filters(&filters).unwrap(), 0, "{spec}");
    assert_eq!(count(&db, "events"), 2);
    assert_eq!(count(&db, "event_tags"), 1);
    assert_eq!(count(&db, "events_search"), 2);
  }
  assert_eq!(
    ids(db.get_by_filters(&[Filter::default()]).unwrap()),
    ["one", "profile"]
  );
  assert_eq!(db.remove_by_filters(&[Filter::default()]).unwrap(), 2);
  for table in ["events", "event_tags", "events_search"] {
    assert_eq!(count(&db, table), 0);
  }
}

#[test]
fn empty_lists_preserve_other_filters_and_overlapping_nip91_tags() {
  let db = NativeSqliteEventDatabase::new().unwrap();
  db.add(event("profile", 0, 0, &[])).unwrap();
  db.add(event("tagged", 1, 100, &[("t", "meme")])).unwrap();
  db.add(event("note", 1, 200, &[])).unwrap();
  let overlap = filters(r##"[{"&t":["meme"],"#t":["meme"]}]"##);
  assert_eq!(ids(db.get_by_filters(&overlap).unwrap()), ["tagged"]);
  let mixed = filters(r#"[{"kinds":[]},{"ids":["note"]}]"#);
  assert_eq!(ids(db.get_by_filters(&mixed).unwrap()), ["note"]);
  assert_eq!(db.remove_by_filters(&mixed).unwrap(), 1);
  assert_eq!(
    ids(db.get_by_filters(&filters("[{}]")).unwrap()),
    ["tagged", "profile"]
  );
  let epoch = filters(r##"[{"#t":[]},{"until":0}]"##);
  assert_eq!(ids(db.get_by_filters(&epoch).unwrap()), ["profile"]);
}

#[test]
fn impossible_search_has_no_bindings_join_or_rank_and_deletes_stay_protected() {
  let filters = filters(
    r##"[{"#t":[],"search":"hello","order":"rank","since":18446744073709551615},{"ids":["one"]}]"##,
  );
  assert_eq!(
    build_filter_conditions(&filters[0]).unwrap(),
    FilterConditions {
      conditions: vec!["0".into()],
      ..Default::default()
    }
  );
  for projection in [Projection::Events, Projection::SyncPairs] {
    let query = build_filters_query(&filters, projection).unwrap().unwrap();
    assert!(query.sql.contains("WHERE (0) OR (events.id IN (?))"));
    assert!(!query.sql.contains("JOIN"));
    assert!(!query.sql.contains("hits.score"));
    assert_eq!(query.params, [rusqlite::types::Value::Text("one".into())]);
  }
  assert!(matches!(
    build_delete_filters_query(&filters),
    Err(SqliteError::SearchDelete)
  ));
}

#[tokio::test]
async fn async_sqlite_and_libsql_empty_lists_cannot_read_or_remove_existing_events() {
  use crate::store::AsyncEventDatabase;

  let local = AsyncSqliteEventDatabase::new().await.unwrap();
  let libsql = LibsqlEventDatabase::open(":memory:", Default::default())
    .await
    .unwrap();
  let databases: [&dyn AsyncEventDatabase<Error = SqliteError>; 2] = [&local, &libsql];
  for db in databases {
    db.add(event("one", 1, 100, &[("t", "meme")]))
      .await
      .unwrap();
    for spec in [
      r##"[{"#t":[]}]"##,
      r#"[{"ids":[]}]"#,
      r#"[{"authors":[]}]"#,
      r#"[{"kinds":[]},{"&t":[]}]"#,
      r#"[{"kinds":[]},{"authors":[]}]"#,
    ] {
      let filters = filters(spec);
      assert!(
        db.get_by_filters(&filters).await.unwrap().is_empty(),
        "{spec}"
      );
      assert!(
        db.get_sync_pairs(&filters).await.unwrap().is_empty(),
        "{spec}"
      );
      assert_eq!(db.remove_by_filters(&filters).await.unwrap(), 0, "{spec}");
      assert!(db.has_event("one").await.unwrap());
    }
  }
}

#[test]
fn deletes_use_or_across_filters_and_remove_all_secondary_rows() {
  let db = searchable();
  for (id, kind, author, when) in [
    ("a", 0, "alice", 100),
    ("b", 1, "alice", 110),
    ("c", 1, "bob", 120),
    ("d", 0, "bob", 130),
  ] {
    let mut e = event(id, kind, when, &[("t", "tag")]);
    e.pubkey = author.into();
    db.add(e).unwrap();
  }
  assert_eq!(
    db.remove_by_filters(&filters(r#"[{"ids":["missing"]}]"#))
      .unwrap(),
    0
  );
  let some = filters(
    r##"[{"kinds":[0],"authors":["alice"]},{"#t":["tag"],"since":110,"until":120,"authors":["bob"]}]"##,
  );
  assert_eq!(db.remove_by_filters(&some).unwrap(), 2);
  assert_eq!(
    ids(db.get_by_filters(&[Filter::default()]).unwrap()),
    ["d", "b"]
  );
  assert_eq!(count(&db, "event_tags"), 2);
  assert_eq!(count(&db, "events_search"), 2);
  assert!(db.remove("d").unwrap());
  assert_eq!(count(&db, "events_search"), 1);
  assert_eq!(
    db.remove_by_filters(&filters(r#"[{"ids":["b"]}]"#))
      .unwrap(),
    1
  );
  assert_eq!(count(&db, "events_search"), 0);
}

#[test]
fn fts_search_uses_literal_phrases_and_distinct_ranked_results() {
  let db = searchable();
  let mut note = event("a", 1, 100, &[("subject", "math"), ("t", "wood")]);
  note.content = "hello hello hello".into();
  db.add(note.clone()).unwrap();
  db.add(note.clone()).unwrap();
  let mut profile = event(
    "b",
    0,
    200,
    &[("description", "gardener"), ("d", "address")],
  );
  profile.content = r#"{"name":"Alice","display_name":"Display","about":"A garden","nip05":"alice@me.test","lud16":"lightning","ignored":"skip"}"#.into();
  assert_eq!(
    enhanced_search_content_formatter(&profile),
    "Alice Display A garden alice@me.test lightning gardener address"
  );
  db.add(profile).unwrap();
  let mut invalid = event(
    "c",
    0,
    300,
    &[("title", "name"), ("summary", "summary"), ("p", "ignored")],
  );
  invalid.tags.push(vec!["t".to_string()]);
  assert_eq!(
    enhanced_search_content_formatter(&invalid),
    "hello c name summary"
  );
  db.add(invalid).unwrap();
  assert_eq!(count(&db, "events_search"), 3);
  let matches =
    filters(r#"[{"search":"hello","order":"rank"},{"search":"hello","kinds":[1]},{"ids":["a"]}]"#);
  assert_eq!(ids(db.get_by_filters(&matches).unwrap()), ["a", "c"]);
  assert_eq!(db.get_sync_pairs(&matches).unwrap()[0].created_at, 100);
  let graph = filters(
    r#"[{"search":"wood","order":"rank"},{"search":"garden","order":"created_at"},{"ids":["c"]}]"#,
  );
  assert_eq!(ids(db.get_by_filters(&graph).unwrap()), ["c", "b", "a"]);
  for (term, expected) in [
    ("Alice Display", vec!["b"]),
    ("math", vec!["a"]),
    ("HELLO", vec!["c", "a"]),
    ("skip", vec![]),
    ("hello OR alice", vec![]),
    ("hello\" OR \"alice", vec![]),
    ("  ", vec![]),
  ] {
    let result = db
      .with_connection(|db| search_events(db, term, Filter::default()))
      .unwrap();
    assert_eq!(ids(result), expected, "term {term}");
  }
  assert!(matches!(
    db.remove_by_filters(&matches),
    Err(SqliteError::SearchDelete)
  ));
  db.set_search_content_formatter(default_search_content_formatter);
  assert_eq!(db.get_search_content_formatter()(&note), note.content);
  db.rebuild_search_index().unwrap();
  assert_eq!(count(&db, "events_search"), 3);
  assert!(
    db.get_by_filters(&filters(r#"[{"search":"wood"}]"#))
      .unwrap()
      .is_empty()
  );
  assert_eq!(
    ids(
      db.get_by_filters(&filters(r#"[{"search":"skip"}]"#))
        .unwrap()
    ),
    ["b"]
  );
}

#[test]
fn disabled_search_rejects_queries_and_rebuilds() {
  let db = NativeSqliteEventDatabase::new().unwrap();
  let filters = filters(r#"[{"search":" " }]"#);
  assert!(matches!(
    db.get_by_filters(&filters),
    Err(SqliteError::SearchDisabled)
  ));
  assert!(matches!(
    db.get_sync_pairs(&filters),
    Err(SqliteError::SearchDisabled)
  ));
  assert!(matches!(
    db.rebuild_search_index(),
    Err(SqliteError::SearchDisabled)
  ));
  assert!(matches!(
    db.remove_by_filters(&filters),
    Err(SqliteError::SearchDelete)
  ));
}

#[test]
fn sync_pairs_do_not_deserialize_the_event_and_failed_rebuild_rolls_back() {
  let db = searchable();
  db.add(event("one", 1, 200, &[])).unwrap();
  db.with_connection(|db| {
    db.execute("UPDATE events SET tags='malformed'", [])?;
    Ok(())
  })
  .unwrap();
  assert!(db.get_event("one").is_err());
  assert!(db.rebuild_search_index().is_err());
  assert_eq!(count(&db, "events_search"), 1);
  let pairs = db.get_sync_pairs(&[Filter::default()]).unwrap();
  assert_eq!(pairs[0].id, "one");
  assert_eq!(pairs[0].created_at, 200);
  db.with_connection(|db| {
    db.execute("UPDATE events SET tags=NULL", [])?;
    Ok(())
  })
  .unwrap();
  assert!(db.get_event("one").unwrap().unwrap().tags.is_empty());
}

#[test]
fn transaction_rolls_back_deletes_tags_and_search_if_indexing_fails() {
  let db = searchable();
  let old = event("old", 0, 100, &[("t", "one")]);
  let new = event("new", 0, 200, &[("t", "two")]);
  db.transaction(Some(&old), &[]).unwrap();
  db.with_connection(|db| {
    db.execute_batch(
      "CREATE TRIGGER reject_tag BEFORE INSERT ON event_tags
      BEGIN SELECT RAISE(ABORT, 'rejected'); END;",
    )?;
    Ok(())
  })
  .unwrap();
  assert!(
    db.transaction(Some(&new), std::slice::from_ref(&old.id))
      .is_err()
  );
  let all = EventDatabase::get_by_filters(&db, &[Filter::default()]).unwrap();
  assert_eq!(all, std::slice::from_ref(&old));
  assert_eq!(count(&db, "event_tags"), 1);
  assert_eq!(count(&db, "events_search"), 1);
  db.transaction(None, &[old.id]).unwrap();
  assert_eq!(count(&db, "event_tags"), 0);
  assert_eq!(count(&db, "events_search"), 0);
}

#[test]
fn schema_migration_replaces_obsolete_indexes_and_uses_covering_tag_index() {
  let db = Connection::open_in_memory().unwrap();
  db.execute(CREATE_EVENTS_TABLE_STATEMENT.sql, []).unwrap();
  db.execute_batch(
    "CREATE INDEX kind_idx ON events(kind); CREATE INDEX identifier_idx ON events(identifier);",
  )
  .unwrap();
  create_tables(&db, false).unwrap();
  let obsolete: i64 = db
    .query_row(
      "SELECT count(*) FROM sqlite_schema WHERE name IN ('kind_idx','identifier_idx')",
      [],
      |row| row.get(0),
    )
    .unwrap();
  assert_eq!(obsolete, 0);
  let plan = |query: SqlQuery| {
    db.prepare(&format!("EXPLAIN QUERY PLAN {}", query.sql))
      .unwrap()
      .query_map(params_from_iter(query.params), |row| {
        row.get::<_, String>(3)
      })
      .unwrap()
      .collect::<rusqlite::Result<Vec<_>>>()
      .unwrap()
      .join("\n")
  };
  let explain = |spec| {
    plan(
      build_filters_query(&filters(spec), Projection::Events)
        .unwrap()
        .unwrap(),
    )
  };
  assert!(explain(r#"[{"kinds":[1],"limit":20}]"#).contains("kind_created_at_idx"));
  let tagged = explain(r##"[{"#t":["value"],"kinds":[1],"limit":20}]"##);
  assert!(
    tagged.contains("event_tags_name_value_event_idx"),
    "{tagged}"
  );
  assert!(!tagged.contains("kind_created_at_idx"), "{tagged}");
  assert!(
    plan(SqlQuery {
      sql: GET_REPLACEABLE_STATEMENT.sql.into(),
      params: vec![0.into(), "alice".to_owned().into(), "".to_owned().into()]
    })
    .contains("replaceable_idx")
  );
}

#[test]
fn cached_statements_isolate_values_and_recover_after_eviction() {
  use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
  use std::sync::atomic::{AtomicUsize, Ordering};
  let mut db = Connection::open_in_memory().unwrap();
  create_tables(&db, false).unwrap();
  assert!(insert_event(&db, &event("000", 1, 1, &[]), None).unwrap());
  assert!(!insert_event(&db, &event("000", 1, 1, &[]), None).unwrap());
  let prepares = Arc::new(AtomicUsize::new(0));
  let count = prepares.clone();
  db.authorizer(Some(move |ctx: AuthContext<'_>| {
    if matches!(ctx.action, AuthAction::Select) {
      count.fetch_add(1, Ordering::Relaxed);
    }
    Authorization::Allow
  }))
  .unwrap();
  assert!(get_event(&db, "000").unwrap().is_some());
  assert!(get_event(&db, "001").unwrap().is_none());
  assert_eq!(prepares.load(Ordering::Relaxed), 1);
  for n in 1..=256 {
    let filter = Filter {
      ids: Some((0..n).map(|id| format!("{id:03}")).collect()),
      ..Default::default()
    };
    assert_eq!(ids(get_events_by_filters(&db, &[filter]).unwrap()), ["000"]);
  }
  assert_eq!(prepares.load(Ordering::Relaxed), 257);
  assert!(
    get_events_by_filters(&db, &filters(r#"[{"ids":["missing"]}]"#))
      .unwrap()
      .is_empty()
  );
  assert_eq!(prepares.load(Ordering::Relaxed), 257);
  assert!(get_event(&db, "000").unwrap().is_some());
  assert_eq!(prepares.load(Ordering::Relaxed), 258);
  assert!(
    get_events_by_filters(&db, &filters(r#"[{"ids":["000","001"]}]"#))
      .unwrap()
      .len()
      == 1
  );
  assert_eq!(prepares.load(Ordering::Relaxed), 259);
}

#[test]
fn bound_inputs_cannot_escape_sql_and_integer_overflow_is_rejected() {
  let db = NativeSqliteEventDatabase::new().unwrap();
  let input = "'); DROP TABLE events; --";
  db.add(event(input, 1, 1, &[("t", input)])).unwrap();
  let mut filter = Filter {
    ids: Some(vec![input.into()]),
    ..Default::default()
  };
  filter.tags.insert("#t".into(), vec![input.into()]);
  let query = build_filters_query(std::slice::from_ref(&filter), Projection::Events)
    .unwrap()
    .unwrap();
  assert!(!query.sql.contains(input));
  assert_eq!(ids(db.get_by_filters(&[filter]).unwrap()), [input]);
  assert!(db.add(event("overflow", 1, u64::MAX, &[])).is_err());
  assert!(matches!(
    build_filter_conditions(&Filter {
      since: Some(u64::MAX),
      ..Default::default()
    }),
    Err(SqliteError::OutOfRange(_))
  ));
  assert!(db.has_event(input).unwrap());
  let invalid = Filter {
    kinds: Some(vec![u64::MAX]),
    ..Default::default()
  };
  assert!(matches!(
    db.get_by_filters(std::slice::from_ref(&invalid)),
    Err(SqliteError::OutOfRange(_))
  ));
  assert!(matches!(
    db.remove_by_filters(&[Filter::default(), invalid]),
    Err(SqliteError::OutOfRange(_))
  ));
  assert!(db.has_event(input).unwrap());
  assert!(db.has_replaceable(u64::MAX, "alice", None).is_err());
  assert!(db.get_replaceable(u64::MAX, "alice", None).is_err());
  assert!(db.get_replaceable_history(u64::MAX, "alice", None).is_err());
  #[cfg(target_pointer_width = "64")]
  assert!(matches!(
    db.get_sync_pairs(&[Filter {
      limit: Some(usize::MAX),
      ..Default::default()
    }]),
    Err(SqliteError::OutOfRange(_))
  ));
}

#[test]
fn malformed_rows_surface_the_original_conversion_error() {
  let db = Connection::open_in_memory().unwrap();
  for query in [
    "SELECT 1",
    "SELECT X'00' AS tags",
    "SELECT '[]' AS tags, NULL AS id",
    "SELECT '[]' AS tags, 'i' AS id, NULL AS pubkey",
    "SELECT '[]' AS tags, 'i' AS id, 'p' AS pubkey, -1 AS kind",
    "SELECT '[]' AS tags, 'i' AS id, 'p' AS pubkey, 1 AS kind, -1 AS created_at",
    "SELECT '[]' AS tags, 'i' AS id, 'p' AS pubkey, 1 AS kind, 2 AS created_at, NULL AS content",
    "SELECT '[]' AS tags, 'i' AS id, 'p' AS pubkey, 1 AS kind, 2 AS created_at, 'c' AS content, NULL AS sig",
  ] {
    let error = db.query_row(query, [], read_event_row).unwrap_err();
    assert!(
      matches!(
        error,
        rusqlite::Error::InvalidColumnName(_)
          | rusqlite::Error::InvalidColumnType(..)
          | rusqlite::Error::IntegralValueOutOfRange(..)
      ),
      "{error}"
    );
  }
  create_tables(&db, false).unwrap();
  insert_event(&db, &event("one", 0, 200, &[]), None).unwrap();
  for update in [
    "UPDATE events SET id=NULL",
    "UPDATE events SET id='one', created_at=-1",
  ] {
    db.execute(update, []).unwrap();
    assert!(get_sync_pairs(&db, &[Filter::default()]).is_err());
  }
}

#[test]
fn incomplete_schemas_and_nested_transactions_fail_without_leaving_partial_rows() {
  let db = Connection::open_in_memory().unwrap();
  let note = event("one", 1, 200, &[("t", "rust")]);
  assert!(has_event(&db, &note.id).is_err());
  assert!(get_event(&db, &note.id).is_err());
  assert!(get_replaceable_history(&db, 0, "alice", "").is_err());
  assert!(get_events_by_filters(&db, &[Filter::default()]).is_err());
  assert!(rebuild_search_index(&db, &default_search_content_formatter).is_err());
  db.execute(CREATE_SEARCH_TABLE_STATEMENT.sql, []).unwrap();
  assert!(rebuild_search_index(&db, &default_search_content_formatter).is_err());
  db.execute(CREATE_EVENTS_TABLE_STATEMENT.sql, []).unwrap();
  assert!(insert_event(&db, &note, None).is_err());
  assert!(!has_event(&db, &note.id).unwrap());
  create_tables(&db, true).unwrap();
  db.execute_batch("BEGIN").unwrap();
  assert!(insert_event(&db, &note, None).is_err());
  assert!(!db.is_autocommit());
  db.execute_batch("ROLLBACK").unwrap();
  db.execute_batch("DROP TABLE events_search; CREATE TABLE events_search (bad TEXT)")
    .unwrap();
  assert!(insert_event(&db, &note, Some(&default_search_content_formatter)).is_err());
  assert!(!has_event(&db, &note.id).unwrap());
  insert_event(&db, &note, None).unwrap();
  assert!(rebuild_search_index(&db, &default_search_content_formatter).is_err());
  assert!(delete_event(&db, &note.id).is_err());
  assert!(delete_events_by_filters(&db, &[Filter::default()]).is_err());
  let handle = NativeSqliteEventDatabase::from_database(db, Default::default()).unwrap();
  assert!(
    handle
      .transaction(None, std::slice::from_ref(&note.id))
      .is_err()
  );
  assert!(handle.has_event(&note.id).unwrap());
  assert_eq!(count(&handle, "event_tags"), 1);
}

#[test]
fn rejected_pragma_or_schema_access_never_silently_disables_integrity_checks() {
  use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
  use std::sync::atomic::{AtomicBool, Ordering};

  let mut raw = Connection::open_in_memory().unwrap();
  let restricted = Arc::new(AtomicBool::new(true));
  let policy = restricted.clone();
  raw
    .authorizer(Some(move |context: AuthContext<'_>| {
      if policy.load(Ordering::Relaxed)
        && matches!(
          context.action,
          AuthAction::Pragma { .. } | AuthAction::Read { .. }
        )
      {
        Authorization::Deny
      } else {
        Authorization::Allow
      }
    }))
    .unwrap();
  assert!(create_tables(&raw, false).is_err());
  restricted.store(false, Ordering::Relaxed);
  let db = NativeSqliteEventDatabase::from_database(raw, Default::default()).unwrap();
  let note = db.add(event("first", 1, 100, &[("t", "rust")])).unwrap();
  restricted.store(true, Ordering::Relaxed);
  assert!(db.remove(&note.id).is_err());
  assert!(db.remove_by_filters(&[Filter::default()]).is_err());
  assert!(
    db.transaction(None, std::slice::from_ref(&note.id))
      .is_err()
  );
  restricted.store(false, Ordering::Relaxed);
  assert_eq!(db.get_event(&note.id).unwrap(), Some(note));
  assert_eq!(count(&db, "event_tags"), 1);
}

#[test]
fn deferred_failure_at_commit_reverts_the_event_tags_and_search_index() {
  let db = searchable();
  db.with_connection(|db| {
    db.execute_batch(
      "CREATE TABLE dependencies (
      ref TEXT REFERENCES events(id) DEFERRABLE INITIALLY DEFERRED
    );
    CREATE TRIGGER check_dependency AFTER INSERT ON events
      BEGIN INSERT INTO dependencies VALUES ('missing'); END;",
    )?;
    Ok(())
  })
  .unwrap();
  assert!(db.add(event("first", 1, 100, &[("t", "rust")])).is_err());
  for table in ["events", "event_tags", "events_search", "dependencies"] {
    assert_eq!(count(&db, table), 0);
  }
}

#[tokio::test]
async fn failed_async_setup_and_worker_failure_release_the_connection_permit() {
  assert!(AsyncSqliteEventDatabase::open("bad\0path").await.is_err());
  let malformed = Connection::open_in_memory().unwrap();
  malformed
    .execute("CREATE TABLE events(wrong TEXT)", [])
    .unwrap();
  assert!(
    AsyncSqliteEventDatabase::from_database(malformed, Default::default())
      .await
      .is_err()
  );
  let db = AsyncSqliteEventDatabase::new().await.unwrap();
  let result = db
    .with_connection::<()>(|_| panic!("worker interrupted"))
    .await;
  assert!(matches!(result,Err(SqliteError::Worker(e)) if e.is_panic()));
  let note = event("after", 1, 100, &[]);
  assert_eq!(db.add(note.clone()).await.unwrap(), note);
}

#[tokio::test]
async fn files_round_trip_between_async_and_synchronous_handles() {
  let path = std::env::temp_dir().join(format!("applesauce-{}.sqlite", rand::random::<u64>()));
  let options = NativeSqliteEventDatabaseOptions {
    search: true,
    ..Default::default()
  };
  let note = event("first", 1, 100, &[("t", "rust")]);
  {
    let db = NativeSqliteEventDatabase::with_options(&path, options.clone()).unwrap();
    db.add(note.clone()).unwrap();
  }
  let file = LibsqlEventDatabase::open(&format!("file:{}", path.display()), options.clone())
    .await
    .unwrap();
  assert_eq!(file.get_event(&note.id).await.unwrap(), Some(note.clone()));
  file.close().await.unwrap();
  let db = AsyncSqliteEventDatabase::with_options(&path, options.clone())
    .await
    .unwrap();
  let filter = filters(r##"[{"#t":["rust"],"search":"rust"}]"##);
  assert_eq!(
    db.get_by_filters(&filter).await.unwrap(),
    std::slice::from_ref(&note)
  );
  assert!(db.remove(&note.id).await.unwrap());
  db.close().await.unwrap();
  let reopened = NativeSqliteEventDatabase::with_options(&path, options).unwrap();
  for table in ["events", "event_tags", "events_search"] {
    assert_eq!(count(&reopened, table), 0);
  }
  reopened.close().unwrap();
  std::fs::remove_file(path).unwrap();
}

#[test]
fn handle_closure_and_reentrant_access_are_checked() {
  let db = searchable();
  let reader = db.clone();
  db.set_search_content_formatter(move |event| {
    assert!(reader.has_event(&event.id).unwrap());
    assert!(matches!(reader.close(), Err(SqliteError::Busy)));
    event.content.clone()
  });
  db.add(event("one", 1, 100, &[])).unwrap();
  db.set_search_content_formatter(default_search_content_formatter);
  let other = db.clone();
  db.close().unwrap();
  other.close().unwrap();
  assert!(matches!(
    other.get_by_filters(&[Filter::default()]),
    Err(SqliteError::Closed)
  ));
  assert!(matches!(
    db.add(event("two", 1, 200, &[])),
    Err(SqliteError::Closed)
  ));
  assert!(!db.remove("one").unwrap());
  assert!(matches!(db.try_remove("one"), Err(SqliteError::Closed)));
}

#[test]
fn formatter_configuration_can_capture_state() {
  let prefix = String::from("indexed ");
  let db = NativeSqliteEventDatabase::from_database(
    Connection::open_in_memory().unwrap(),
    NativeSqliteEventDatabaseOptions {
      search: true,
      search_content_formatter: Arc::new(move |event| format!("{prefix}{}", event.content)),
    },
  )
  .unwrap();
  db.add(event("one", 1, 100, &[])).unwrap();
  assert_eq!(
    ids(
      db.get_by_filters(&filters(r#"[{"search":"indexed"}]"#))
        .unwrap()
    ),
    ["one"]
  );
}

#[tokio::test]
async fn queryable_handles_share_bound_parameters_and_transaction_rollback() {
  use rusqlite::types::Value::{Integer, Text};

  async fn run_queries(db: &impl SqliteQueryable) {
    db.exec("CREATE TABLE notes (id INTEGER PRIMARY KEY, content TEXT)")
      .await
      .unwrap();
    let text = Text("test' content".into());
    assert_eq!(
      db.run(SqlQuery::new(
        "INSERT INTO notes VALUES (?, ?)",
        [Integer(1), text.clone()]
      ))
      .await
      .unwrap(),
      1
    );
    assert_eq!(
      db.get(SqlQuery::new(
        "SELECT content FROM notes WHERE id = ?",
        [Integer(1)]
      ))
      .await
      .unwrap(),
      Some(vec![text.clone()])
    );
    assert_eq!(
      db.get(SqlQuery::new(
        "SELECT content FROM notes WHERE id = ?",
        [Integer(2)]
      ))
      .await
      .unwrap(),
      None
    );
    assert_eq!(
      db.all(SqlQuery::new("SELECT * FROM notes", []))
        .await
        .unwrap(),
      [vec![Integer(1), text]]
    );
    let result = db
      .execute(SqlQuery::new(
        "UPDATE notes SET content=? WHERE id=1 RETURNING content",
        [Text("updated".into())],
      ))
      .await
      .unwrap();
    assert_eq!(result.rows_affected, 1);
    assert_eq!(result.rows, [vec![Text("updated".into())]]);
  }
  let local = AsyncSqliteEventDatabase::new().await.unwrap();
  run_queries(&local).await;
  assert_eq!(
    local
      .transaction_async(|db| { Ok(db.execute("INSERT INTO notes VALUES (?,?)", (2, "two"))?) })
      .await
      .unwrap(),
    1
  );
  assert!(
    local
      .transaction_async(|db| {
        db.execute("DELETE FROM notes", [])?;
        Ok(db.execute("INSERT INTO missing VALUES (1)", [])?)
      })
      .await
      .is_err()
  );
  assert_eq!(
    local
      .all(SqlQuery::new("SELECT id FROM notes ORDER BY id", []))
      .await
      .unwrap(),
    [vec![Integer(1)], vec![Integer(2)]]
  );
  run_queries(&LibsqlClient::connect(":memory:").await.unwrap()).await;
}

#[tokio::test]
async fn async_sqlite_initialization_is_idempotent_and_insert_reports_duplicates() {
  let db = AsyncSqliteEventDatabase::from_database(
    Connection::open_in_memory().unwrap(),
    Default::default(),
  )
  .await
  .unwrap();
  let mut note = event(
    "one",
    1,
    100,
    &[("t", "black"), ("t", "white"), ("t", "black")],
  );
  assert!(db.insert_event(note.clone()).await.unwrap());
  db.initialize().await.unwrap();
  assert!(!db.insert_event(note.clone()).await.unwrap());
  assert_eq!(db.add(note.clone()).await.unwrap(), note);
  note.id = "two".into();
  note.tags = vec![vec!["t".into(), "black".into()]];
  db.add(note).await.unwrap();
  let all = filters(r#"[{"&t":["black","white"]}]"#);
  assert_eq!(ids(db.get_by_filters(&all).await.unwrap()), ["one"]);
  assert_eq!(db.get_sync_pairs(&all).await.unwrap()[0].id, "one");
  assert!(
    db.get_by_filters(&filters(r##"[{"#t":["unknown"]}]"##))
      .await
      .unwrap()
      .is_empty()
  );
  assert!(db.remove("two").await.unwrap());
  for note in [event("old", 0, 100, &[]), event("new", 0, 200, &[])] {
    db.add(note).await.unwrap();
  }
  assert!(db.has_replaceable(0, "alice", None).await.unwrap());
  assert_eq!(
    db.get_replaceable(0, "alice", None)
      .await
      .unwrap()
      .unwrap()
      .id,
    "new"
  );
  assert_eq!(
    ids(db.get_replaceable_history(0, "alice", None).await.unwrap()),
    ["new", "old"]
  );
  assert_eq!(
    db.with_connection(
      |db| Ok(db.query_row("SELECT COUNT(*) FROM event_tags", [], |row| {
        row.get::<_, i64>(0)
      })?)
    )
    .await
    .unwrap(),
    2
  );
}

#[tokio::test]
async fn async_connection_serializes_concurrent_writes_and_projection_reads() {
  let db = AsyncSqliteEventDatabase::new().await.unwrap();
  let mut tasks = tokio::task::JoinSet::new();
  for i in 0..50 {
    let copy = db.clone();
    tasks.spawn(async move {
      copy
        .add(event(&i.to_string(), 1, i, &[("t", "bulk"), ("t", "bulk")]))
        .await
        .unwrap()
    });
  }
  let mut n = 0;
  while let Some(task) = tasks.join_next().await {
    let e = task.unwrap();
    assert!(db.has_event(&e.id).await.unwrap());
    assert_eq!(db.get_event(&e.id).await.unwrap(), Some(e));
    n += 1;
  }
  assert_eq!(n, 50);
  let include =
    filters(r##"[{"#t":["bulk"],"kinds":[1],"authors":["alice"],"since":0,"until":49}]"##);
  let events = db.get_by_filters(&include).await.unwrap();
  assert_eq!(events.len(), 50);
  assert_eq!(events[0].created_at, 49);
  assert_eq!(db.get_sync_pairs(&include).await.unwrap().len(), 50);
  assert!(matches!(
    db.get_by_filters(&filters(r#"[{"search":"bulk"}]"#)).await,
    Err(SqliteError::SearchDisabled)
  ));
  assert!(db.remove("3").await.unwrap());
  assert_eq!(db.remove_by_filters(&include).await.unwrap(), 49);
  assert_eq!(
    db.with_connection(
      |db| Ok(db.query_row("SELECT count(*) FROM event_tags", [], |row| {
        row.get::<_, i64>(0)
      })?)
    )
    .await
    .unwrap(),
    0
  );
  db.close().await.unwrap();
  assert!(!db.remove("unknown").await.unwrap());
  assert!(matches!(
    db.try_remove("unknown").await,
    Err(SqliteError::Closed)
  ));
  assert!(matches!(
    db.get_event("unknown").await,
    Err(SqliteError::Closed)
  ));
}

#[tokio::test]
async fn async_database_indexes_once_and_supports_custom_search() {
  use crate::store::AsyncEventDatabase;
  let db = AsyncSqliteEventDatabase::from_database(
    Connection::open_in_memory().unwrap(),
    NativeSqliteEventDatabaseOptions {
      search: true,
      ..Default::default()
    },
  )
  .await
  .unwrap();
  let first = event("one", 30023, 1, &[("d", "blog"), ("a", "30023:alice:blog")]);
  db.add(first.clone()).await.unwrap();
  db.add(first.clone()).await.unwrap();
  assert_eq!(
    db.with_connection(|db| Ok(
      db.query_row("SELECT count(*) FROM events_search", [], |row| row
        .get::<_, i64>(0))?
    ))
    .await
    .unwrap(),
    1
  );
  let after = event("two", 30023, 2, &[("d", "blog")]);
  db.transaction(Some(&after), &[]).await.unwrap();
  assert!(
    db.has_replaceable(30023, "alice", Some("blog"))
      .await
      .unwrap()
  );
  assert_eq!(
    db.get_replaceable(30023, "alice", Some("blog"))
      .await
      .unwrap()
      .unwrap(),
    after
  );
  assert_eq!(
    ids(
      db.get_replaceable_history(30023, "alice", Some("blog"))
        .await
        .unwrap()
    ),
    ["two", "one"]
  );
  let by_tag = filters(r##"[{"#a":["30023:alice:blog"]}]"##);
  assert_eq!(
    ids(
      AsyncEventDatabase::get_by_filters(&db, &by_tag)
        .await
        .unwrap()
    ),
    ["one"]
  );
  db.set_search_content_formatter(|event| format!("special {}", event.content));
  assert_eq!(
    db.get_search_content_formatter()(&first),
    "special hello one"
  );
  db.rebuild_search_index().await.unwrap();
  let query = filters(r#"[{"search":"special"}]"#);
  assert_eq!(ids(db.get_timeline(&query).await.unwrap()), ["two", "one"]);
  db.transaction(None, &["one".into()]).await.unwrap();
  assert_eq!(ids(db.get_timeline(&query).await.unwrap()), ["two"]);
  db.remove_by_filters(&[Filter::default()]).await.unwrap();
  assert_eq!(
    db.with_connection(|db| Ok(
      db.query_row("SELECT count(*) FROM events_search", [], |row| row
        .get::<_, i64>(0))?
    ))
    .await
    .unwrap(),
    0
  );
}

#[tokio::test]
async fn cancelling_a_queued_async_write_never_starts_it() {
  let connection = NativeSqliteEventDatabase::new().unwrap();
  let db = AsyncSqliteEventDatabase::from(connection.clone());
  let (entered, entered_rx) = tokio::sync::oneshot::channel();
  let (release, release_rx) = tokio::sync::oneshot::channel();
  // Separate adapters to the same connection must share the admission queue.
  let owner = AsyncSqliteEventDatabase::from(connection);
  let blocker = tokio::spawn(async move {
    owner
      .with_connection(move |_| {
        entered.send(()).unwrap();
        release_rx.blocking_recv().unwrap();
        Ok(())
      })
      .await
      .unwrap()
  });
  entered_rx.await.unwrap();
  {
    let mut queued = Box::pin(db.add(event("skip", 1, 1, &[])));
    assert!(futures_util::poll!(queued.as_mut()).is_pending());
  }
  release.send(()).unwrap();
  blocker.await.unwrap();
  assert!(!db.has_event("skip").await.unwrap());
}

#[tokio::test]
async fn stores_keep_sqlite_search_protection_and_limit_removals_to_the_selected_rows() {
  use crate::{
    factory::EventTemplate,
    signers::{PrivateKeySigner, Signer},
    store::{AsyncEventStore, EventStore, StoreError},
  };
  fn search_denied(error: StoreError) {
    let StoreError::Database(cause) = error else {
      panic!("unexpected error {error}");
    };
    assert!(matches!(
      cause.downcast_ref::<SqliteError>(),
      Some(SqliteError::SearchDelete)
    ));
  }
  let signer = PrivateKeySigner::from_bytes(&[1; 32]).unwrap();
  let mut notes = Vec::new();
  for created_at in [100, 200] {
    notes.push(
      signer
        .sign_event(EventTemplate {
          kind: 1,
          created_at,
          content: "hello".into(),
          ..Default::default()
        })
        .await
        .unwrap(),
    );
  }
  let search = filters(r#"[{"search":"hello"}]"#);
  let limited = filters(r#"[{"kinds":[1],"limit":1}]"#);
  let store = EventStore::with_database(Default::default(), searchable()).unwrap();
  for event in &notes {
    assert_eq!(store.try_add(event.clone()).unwrap().as_ref(), Some(event));
  }
  search_denied(store.try_remove_by_filters(&search).unwrap_err());
  assert_eq!(store.try_get_by_filters(&search).unwrap().len(), 2);
  assert_eq!(store.try_remove_by_filters(&limited).unwrap(), 1);
  assert_eq!(store.try_get_by_filters(&search).unwrap(), notes[..1]);

  let local = AsyncSqliteEventDatabase::from(searchable());
  let libsql = LibsqlEventDatabase::open(
    ":memory:",
    LibsqlEventDatabaseOptions {
      search: true,
      ..Default::default()
    },
  )
  .await
  .unwrap();
  for store in [
    AsyncEventStore::with_database(Default::default(), local)
      .await
      .unwrap(),
    AsyncEventStore::with_database(Default::default(), libsql)
      .await
      .unwrap(),
  ] {
    for event in &notes {
      assert_eq!(
        store.add(event.clone()).await.unwrap().as_ref(),
        Some(event)
      );
    }
    search_denied(store.remove_by_filters(&search).await.unwrap_err());
    assert_eq!(store.get_by_filters(&search).await.unwrap().len(), 2);
    assert_eq!(store.remove_by_filters(&limited).await.unwrap(), 1);
    assert_eq!(store.get_by_filters(&search).await.unwrap(), notes[..1]);
  }
}

#[tokio::test]
async fn store_replacements_and_deletions_commit_before_notifications() {
  use crate::{
    factory::EventTemplate,
    rx::ObservableExt,
    signers::{PrivateKeySigner, Signer},
    store::{EventStore, EventStoreOptions},
  };
  use parking_lot::Mutex;
  let signer = PrivateKeySigner::from_bytes(&[1; 32]).unwrap();
  for kind in [0, 3, 10000, 30000] {
    let db = searchable();
    let store = EventStore::with_database(EventStoreOptions::default(), db.clone()).unwrap();
    let mut template = EventTemplate {
      kind,
      created_at: 100,
      content: "hello".into(),
      tags: vec![vec!["p".into(), signer.public_key()]],
    };
    if kind == 30000 {
      template.tags.push(vec!["d".into(), "test".into()]);
    }
    let old = signer.sign_event(template.clone()).await.unwrap();
    template.created_at = 200;
    let new = signer.sign_event(template).await.unwrap();
    let removed = Arc::new(Mutex::new(Vec::new()));
    let recorded = removed.clone();
    let reader = db.clone();
    let _guard = store.removals().subscribe_with_callback(
      move |event| {
        assert!(!reader.has_event(&event.id).unwrap());
        recorded.lock().push(event.id);
      },
      |_| {},
    );
    assert_eq!(store.try_add(old.clone()).unwrap(), Some(old.clone()));
    assert_eq!(store.try_add(new.clone()).unwrap(), Some(new.clone()));
    assert_eq!(
      ids(store.get_timeline(&[Filter::default()])),
      std::slice::from_ref(&new.id)
    );
    assert_eq!(store.get_sync_pairs(&[Filter::default()])[0].id, new.id);
    assert!(!store.has_event(&old.id));
    assert_eq!(count(&db, "event_tags"), new.tags.len() as i64);
    assert_eq!(count(&db, "events_search"), 1);
    assert_eq!(removed.lock().as_slice(), [old.id]);
    store.dispose();
  }
  for tag in ["e", "a"] {
    let db = searchable();
    let store = EventStore::with_database(EventStoreOptions::default(), db.clone()).unwrap();
    let original = signer
      .sign_event(EventTemplate {
        kind: 30000,
        created_at: 100,
        tags: vec![vec!["d".into(), "test".into()]],
        ..Default::default()
      })
      .await
      .unwrap();
    let target = if tag == "e" {
      original.id.clone()
    } else {
      format!("30000:{}:test", original.pubkey)
    };
    let deletion = signer
      .sign_event(EventTemplate {
        kind: 5,
        created_at: 200,
        tags: vec![vec![tag.into(), target]],
        ..Default::default()
      })
      .await
      .unwrap();
    store.try_add(original.clone()).unwrap();
    store.try_add(deletion).unwrap();
    assert!(!db.has_event(&original.id).unwrap());
    assert!(!store.has_event(&original.id));
    assert_eq!(count(&db, "event_tags"), 0);
    assert_eq!(count(&db, "events_search"), 0);
    store.dispose();
  }
}

#[tokio::test]
async fn async_store_hydrates_existing_rows_and_rolls_back_rejected_replacements() {
  use crate::{
    factory::EventTemplate,
    signers::{PrivateKeySigner, Signer},
    store::AsyncEventStore,
  };
  let signer = PrivateKeySigner::from_bytes(&[1; 32]).unwrap();
  let mut template = EventTemplate {
    kind: 0,
    created_at: 100,
    content: r#"{"name":"Alice"}"#.into(),
    tags: vec![],
  };
  let original = signer.sign_event(template.clone()).await.unwrap();
  template.created_at = 200;
  template.content = r#"{"name":"Bob"}"#.into();
  let newer = signer.sign_event(template).await.unwrap();
  let db = AsyncSqliteEventDatabase::from(searchable());
  db.add(original.clone()).await.unwrap();
  let store = AsyncEventStore::with_database(Default::default(), db.clone())
    .await
    .unwrap();
  assert_eq!(
    store.get_event(&original.id).await.unwrap(),
    Some(original.clone())
  );
  db.with_connection(|db| {
    db.execute_batch(
      "CREATE TRIGGER reject BEFORE INSERT ON events BEGIN SELECT RAISE(FAIL,'reject'); END;",
    )?;
    Ok(())
  })
  .await
  .unwrap();
  assert!(store.add(newer.clone()).await.is_err());
  let by_name = filters(r#"[{"search":"alice"}]"#);
  assert_eq!(
    store.get_by_filters(&by_name).await.unwrap(),
    std::slice::from_ref(&original)
  );
  assert_eq!(
    store.get_sync_pairs(&by_name).await.unwrap()[0].id,
    original.id
  );
  db.with_connection(|db| {
    db.execute_batch("DROP TRIGGER reject")?;
    Ok(())
  })
  .await
  .unwrap();
  assert_eq!(store.add(newer.clone()).await.unwrap(), Some(newer.clone()));
  assert!(store.get_by_filters(&by_name).await.unwrap().is_empty());
  assert_eq!(
    store.get_timeline(&[Filter::default()]).await.unwrap(),
    std::slice::from_ref(&newer)
  );
  assert!(store.remove(&newer.id).await.unwrap());
  assert!(
    db.get_sync_pairs(&[Filter::default()])
      .await
      .unwrap()
      .is_empty()
  );
  store.dispose();
}

#[tokio::test]
async fn async_trait_uses_the_sqlite_projection_even_when_event_tags_are_unreadable() {
  use crate::store::AsyncEventDatabase;
  let db = AsyncSqliteEventDatabase::new().await.unwrap();
  db.add(event("e", 1, 100, &[])).await.unwrap();
  let all = [Filter::default()];
  assert_eq!(
    ids(AsyncEventDatabase::get_timeline(&db, &all).await.unwrap()),
    ["e"]
  );
  db.with_connection(|db| {
    db.execute("UPDATE events SET tags='malformed'", [])?;
    Ok(())
  })
  .await
  .unwrap();
  assert!(db.get_by_filters(&all).await.is_err());
  assert_eq!(
    AsyncEventDatabase::get_sync_pairs(&db, &all).await.unwrap()[0].id,
    "e"
  );
}

mod relay {
  use super::*;
  use crate::{
    factory::EventTemplate,
    relay::{ClientMessage, RelayMessage, decode_relay_message},
    signers::{PrivateKeySigner, Signer},
    store::EventStoreOptions,
    streams::Capacity,
  };
  use futures_util::{FutureExt, SinkExt, StreamExt};
  use std::time::Duration;
  use tokio::{
    io::{DuplexStream, duplex},
    time::timeout,
  };
  use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{Message, protocol::Role},
  };

  async fn signed(kind: u64, time: u64) -> Event {
    PrivateKeySigner::from_bytes(&[3; 32])
      .unwrap()
      .sign_event(EventTemplate {
        kind,
        created_at: time,
        content: "rust".into(),
        ..Default::default()
      })
      .await
      .unwrap()
  }

  async fn wait(session: &mut SqliteRelaySession) -> RelayMessage {
    timeout(Duration::from_secs(3), session.next_message())
      .await
      .unwrap()
      .unwrap()
  }

  async fn read(socket: &mut WebSocketStream<DuplexStream>) -> RelayMessage {
    let frame = timeout(Duration::from_secs(3), socket.next())
      .await
      .unwrap()
      .unwrap()
      .unwrap();
    decode_relay_message(frame.to_text().unwrap()).unwrap()
  }

  #[tokio::test]
  async fn sqlite_relay_sessions_replace_only_their_own_ids_and_report_duplicates() {
    let relay = SqliteRelay::new(searchable()).unwrap();
    let mut first = relay.session();
    let mut second = relay.session();
    let req = r#"["REQ","sub",{"kinds":[1]}]"#;
    assert!(
      matches!(first.handle_text(req).await.as_slice(), [RelayMessage::Eose{id}] if id=="sub")
    );
    let note = signed(1, 100).await;
    assert!(
      matches!(second.handle(ClientMessage::Event(note.clone())).await.as_slice(),
      [RelayMessage::Ok{event_id,accepted:true,message}] if *event_id==note.id && message.is_empty())
    );
    // A publish before the first live read must not fall through the snapshot/stream gap.
    assert!(
      matches!(wait(&mut first).await, RelayMessage::Event{id,event} if id=="sub" && event==note)
    );
    assert!(matches!(second.handle_text(req).await.as_slice(),
      [RelayMessage::Event{id,event},RelayMessage::Eose{..}] if id=="sub" && *event==note));
    assert!(
      matches!(first.handle(ClientMessage::Event(note.clone())).await.as_slice(),
      [RelayMessage::Ok{accepted:true,message,..}] if message.starts_with("duplicate:"))
    );
    assert!(second.next_message().now_or_never().is_none());
    first.handle_text(r#"["REQ","sub",{"kinds":[2]}]"#).await;
    let other = signed(1, 101).await;
    second.handle(ClientMessage::Event(other.clone())).await;
    assert!(
      matches!(wait(&mut second).await, RelayMessage::Event{id,event} if id=="sub" && event==other)
    );
    assert!(first.next_message().now_or_never().is_none());
    assert!(second.handle_text(r#"["CLOSE","sub"]"#).await.is_empty());
    assert!(second.next_message().await.is_none());
    let search = r#"["REQ","sub",{"search":"rust"}]"#;
    assert_eq!(first.handle_text(search).await.len(), 3);
    second
      .handle(ClientMessage::Event(signed(2, 102).await))
      .await;
    assert!(first.next_message().await.is_none());
  }

  #[tokio::test]
  async fn a_concurrent_publication_appears_exactly_once_on_either_side_of_eose() {
    let relay = SqliteRelay::new(searchable()).unwrap();
    for (time, write_first) in [(100, false), (101, true)] {
      let mut publisher = relay.session();
      let mut listener = relay.session();
      let note = signed(1, time).await;
      let publish = publisher.handle(ClientMessage::Event(note.clone()));
      let subscribe = listener.handle(ClientMessage::Req {
        id: "s".into(),
        filters: vec![Filter {
          since: Some(time),
          ..Default::default()
        }],
      });
      let (ack, mut snapshot) = if write_first {
        tokio::join!(biased; publish,subscribe)
      } else {
        let (snapshot, ack) = tokio::join!(biased; subscribe,publish);
        (ack, snapshot)
      };
      assert!(matches!(
        ack.as_slice(),
        [RelayMessage::Ok { accepted: true, .. }]
      ));
      assert_eq!(snapshot.pop(), Some(RelayMessage::Eose { id: "s".into() }));
      if !write_first {
        assert!(snapshot.is_empty());
        snapshot.push(wait(&mut listener).await);
      }
      assert_eq!(
        snapshot,
        [RelayMessage::Event {
          id: "s".into(),
          event: note
        }]
      );
      assert!(listener.next_message().now_or_never().is_none());
    }
  }

  #[tokio::test]
  async fn lag_terminates_only_the_affected_subscription() {
    let relay = SqliteRelay::with_options(
      searchable(),
      EventStoreOptions {
        change_capacity: Capacity::new(1).unwrap(),
        ..Default::default()
      },
      Capacity::new(1).unwrap(),
    )
    .unwrap();
    let mut client = relay.session();
    let mut publisher = relay.session();
    client.handle_text(r#"["REQ","sub",{}]"#).await;
    assert_eq!(
      client
        .handle_text(r#"["REQ","search",{"search":"rust"}]"#)
        .await,
      [RelayMessage::Eose {
        id: "search".into()
      }]
    );
    assert!(
      matches!(client.handle_text(r#"["REQ","over",{}]"#).await.as_slice(),[RelayMessage::Closed{id,..}] if id=="over")
    );
    for time in [100, 101] {
      publisher
        .handle(ClientMessage::Event(signed(1, time).await))
        .await;
    }
    assert!(
      matches!(wait(&mut client).await,RelayMessage::Closed{id,message} if id=="sub" && message.contains("missed 1"))
    );
    assert!(client.next_message().await.is_none());
    assert_eq!(client.handle_text(r#"["REQ","sub",{}]"#).await.len(), 3);
  }

  #[tokio::test]
  async fn invalid_requests_and_storage_errors_have_protocol_outcomes() {
    let db = NativeSqliteEventDatabase::new().unwrap();
    let mut client = SqliteRelay::new(db.clone()).unwrap().session();
    for (raw, expected) in [
      (
        r#"["REQ","foo",{"search":"foo"}]"#,
        "Error processing subscription",
      ),
      (r#"["REQ","foo",null]"#, "Error processing subscription"),
      ("[]", "Invalid message format"),
      (r#"["CLOSE",42]"#, "Invalid message format"),
      (r#"[42,"foo"]"#, "Invalid message format"),
      ("malformed", "Error processing message"),
      (r#"["COUNT","foo",{}]"#, "Unknown message type: COUNT"),
      (r#"["CUSTOM","foo"]"#, "Unknown message type: CUSTOM"),
      (
        r#"["NEG-OPEN","foo",{},"00"]"#,
        "Unknown message type: NEG-OPEN",
      ),
      (r#"["NEG-MSG","foo","00"]"#, "Unknown message type: NEG-MSG"),
      (r#"["NEG-CLOSE","foo"]"#, "Unknown message type: NEG-CLOSE"),
    ] {
      assert_eq!(
        client.handle_text(raw).await,
        [RelayMessage::Notice(expected.into())]
      );
    }
    assert_eq!(
      client
        .handle(ClientMessage::Auth(signed(22242, 1).await))
        .await,
      [RelayMessage::Notice("Unknown message type: AUTH".into())]
    );
    assert_eq!(
      client
        .handle(ClientMessage::Custom(vec!["CUSTOM".into()]))
        .await,
      [RelayMessage::Notice("Unknown message type: CUSTOM".into())]
    );
    assert!(
      matches!(client.handle_text(r#"["EVENT",{"id":"bad"}]"#).await.as_slice(),[RelayMessage::Ok{event_id,accepted:false,..}] if event_id=="bad")
    );
    assert!(
      matches!(client.handle(ClientMessage::Event(event("bad",1,100,&[]))).await.as_slice(),
      [RelayMessage::Ok{accepted:false,message,..}] if message.contains("rejected"))
    );
    db.with_connection(|db| {
      db.execute_batch(
        "CREATE TRIGGER reject BEFORE INSERT ON events BEGIN SELECT RAISE(ABORT, 'rejected'); END;",
      )?;
      Ok(())
    })
    .unwrap();
    assert!(
      matches!(client.handle(ClientMessage::Event(signed(1,200).await)).await.as_slice(),
      [RelayMessage::Ok{accepted:false,message,..}] if message.contains("failed to validate"))
    );
    db.close().unwrap();
    assert!(
      matches!(client.handle(ClientMessage::Event(signed(1,300).await)).await.as_slice(),
      [RelayMessage::Ok{accepted:false,message,..}] if message.contains("failed to process"))
    );
  }

  async fn sockets() -> (WebSocketStream<DuplexStream>, WebSocketStream<DuplexStream>) {
    let (a, b) = duplex(16384);
    let server = WebSocketStream::from_raw_socket(a, Role::Server, None).await;
    let client = WebSocketStream::from_raw_socket(b, Role::Client, None).await;
    (server, client)
  }

  #[tokio::test]
  async fn sqlite_websocket_delivers_stored_and_live_events_through_close() {
    let db = NativeSqliteEventDatabase::new().unwrap();
    let stored = signed(1, 100).await;
    db.add(stored.clone()).unwrap();
    let relay = SqliteRelay::new(db).unwrap();
    let (server, mut client) = sockets().await;
    let task = tokio::spawn(async move { relay.serve(server).await });
    client.send(Message::Pong(vec![1].into())).await.unwrap();
    client
      .send(Message::Binary(vec![255].into()))
      .await
      .unwrap();
    assert_eq!(
      read(&mut client).await,
      RelayMessage::Notice("Error processing message".into())
    );
    client
      .send(Message::Binary(br#"["REQ","sub",{}]"#.to_vec().into()))
      .await
      .unwrap();
    assert!(
      matches!(read(&mut client).await,RelayMessage::Event{id,event} if id=="sub" && event==stored)
    );
    assert!(matches!(read(&mut client).await,RelayMessage::Eose{id} if id=="sub"));
    let event = signed(1, 200).await;
    client
      .send(Message::Text(
        ClientMessage::Event(event.clone())
          .to_json()
          .unwrap()
          .into(),
      ))
      .await
      .unwrap();
    assert!(matches!(
      read(&mut client).await,
      RelayMessage::Ok { accepted: true, .. }
    ));
    assert!(
      matches!(read(&mut client).await,RelayMessage::Event{id,event:live} if id=="sub" && live==event)
    );
    client.close(None).await.unwrap();
    timeout(Duration::from_secs(3), task)
      .await
      .unwrap()
      .unwrap()
      .unwrap();
  }

  #[tokio::test]
  async fn sqlite_relay_surfaces_truncated_and_broken_websockets() {
    let relay = SqliteRelay::new(NativeSqliteEventDatabase::new().unwrap()).unwrap();
    let (mut server, mut client) = sockets().await;
    client.close(None).await.unwrap();
    assert!(matches!(server.next().await, Some(Ok(Message::Close(_)))));
    server.flush().await.unwrap();
    drop(client);
    relay.serve(server).await.unwrap();
    let (server, client) = sockets().await;
    drop(client);
    assert!(relay.serve(server).await.is_err());
    let (server, mut client) = sockets().await;
    client
      .send(Message::Text(r#"["REQ","sub",{}]"#.into()))
      .await
      .unwrap();
    drop(client);
    assert!(relay.serve(server).await.is_err());
  }
}
