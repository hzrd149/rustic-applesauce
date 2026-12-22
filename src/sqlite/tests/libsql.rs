use base64::{Engine, engine::general_purpose::STANDARD};
use parking_lot::Mutex;
use rusqlite::{
  Connection, params_from_iter,
  types::Value::{self, Integer, Text},
};
use serde_json::{Value as Json, json};
use std::sync::Arc;
use tokio::{
  io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
  net::TcpListener,
  task::JoinHandle,
};

use super::{event, filters, ids};
use crate::{
  Filter,
  sqlite::{
    LibsqlClient, LibsqlEventDatabase as Database, LibsqlEventDatabaseOptions as Options, SqlQuery,
    SqliteError, default_search_content_formatter, libsql,
  },
  store::AsyncEventDatabase,
};

fn searchable() -> Options {
  Options {
    search: true,
    ..Default::default()
  }
}

async fn count(db: &Database, table: &str) -> i64 {
  let result = db
    .db
    .execute(SqlQuery::new(format!("SELECT count(*) FROM {table}"), []))
    .await
    .unwrap();
  let Integer(total) = result.rows[0][0] else {
    panic!("expected a row count")
  };
  total
}

async fn exec(db: &Database, sql: &str) {
  db.db.execute(SqlQuery::new(sql, [])).await.unwrap();
}

#[tokio::test]
async fn libsql_file_batches_events_with_distinct_tags_and_single_search_rows() {
  let db = Database::open("file::memory:", searchable()).await.unwrap();
  let first = event(
    "one",
    30023,
    100,
    &[
      ("t", "meme"),
      ("t", "meme"),
      ("p", ""),
      ("a", "30023:alice:article"),
      ("d", "article"),
    ],
  );
  assert_eq!(db.add(first.clone()).await.unwrap(), first);
  assert!(db.has_event(&first.id).await.unwrap());
  assert_eq!(db.add(first.clone()).await.unwrap(), first);
  let mut replay = first.clone();
  replay.tags.push(vec!["t".into(), "new".into()]);
  assert!(
    !libsql::insert_event(&db.db, &replay, Some(&default_search_content_formatter))
      .await
      .unwrap()
  );
  assert_eq!(db.get_event("one").await.unwrap(), Some(first.clone()));
  assert_eq!(count(&db, "events_search").await, 1);
  assert_eq!(count(&db, "event_tags").await, 3);
  let filter = filters(r##"[{"#a":["30023:alice:article"],"search":"hello"}]"##);
  assert_eq!(
    db.get_by_filters(&filter).await.unwrap(),
    std::slice::from_ref(&first)
  );
  assert_eq!(db.get_sync_pairs(&filter).await.unwrap()[0].created_at, 100);
  let newer = event("two", 30023, 200, &[("d", "article")]);
  db.add(newer.clone()).await.unwrap();
  assert!(
    db.has_replaceable(30023, "alice", Some("article"))
      .await
      .unwrap()
  );
  assert_eq!(
    db.get_replaceable(30023, "alice", Some("article"))
      .await
      .unwrap(),
    Some(newer.clone())
  );
  assert_eq!(
    ids(
      db.get_replaceable_history(30023, "alice", Some("article"))
        .await
        .unwrap()
    ),
    ["two", "one"]
  );
  assert!(!db.has_replaceable(0, "alice", None).await.unwrap());
  assert_eq!(db.get_replaceable(0, "alice", None).await.unwrap(), None);
  assert!(
    db.get_replaceable_history(0, "alice", None)
      .await
      .unwrap()
      .is_empty()
  );
  assert_eq!(
    db.remove_by_filters(&filters(r##"[{"#t":["meme"]}]"##))
      .await
      .unwrap(),
    1
  );
  assert_eq!(count(&db, "events_search").await, 1);
  assert_eq!(count(&db, "event_tags").await, 1);
  assert!(db.remove("two").await.unwrap());
  assert!(!db.remove("two").await.unwrap());
  assert_eq!(count(&db, "events_search").await, 0);
  assert_eq!(count(&db, "event_tags").await, 0);
}

#[tokio::test]
async fn libsql_search_formatter_rebuild_and_store_transactions_are_atomic() {
  let client = LibsqlClient::connect(":memory:").await.unwrap();
  let db = Database::new(client, searchable());
  db.initialize().await.unwrap();
  let first = event("first", 1, 100, &[("t", "meme")]);
  db.transaction(Some(&first), &[]).await.unwrap();
  let all = [Filter::default()];
  assert_eq!(
    AsyncEventDatabase::get_by_filters(&db, &all).await.unwrap(),
    std::slice::from_ref(&first)
  );
  assert_eq!(
    AsyncEventDatabase::get_timeline(&db, &all).await.unwrap(),
    std::slice::from_ref(&first)
  );
  assert_eq!(
    AsyncEventDatabase::get_sync_pairs(&db, &all).await.unwrap()[0].id,
    "first"
  );
  db.set_search_content_formatter(|event| format!("custom {}", event.id));
  assert_eq!(db.get_search_content_formatter()(&first), "custom first");
  db.rebuild_search_index().await.unwrap();
  assert_eq!(
    db.get_timeline(&filters(r#"[{"search":"custom"}]"#))
      .await
      .unwrap(),
    std::slice::from_ref(&first)
  );
  assert!(
    libsql::search_events(&db.db, " ", Filter::default())
      .await
      .unwrap()
      .is_empty()
  );
  libsql::delete_search_content(&db.db, "first")
    .await
    .unwrap();
  assert_eq!(count(&db, "events_search").await, 0);
  libsql::insert_search_content(&db.db, &first, &default_search_content_formatter)
    .await
    .unwrap();
  assert_eq!(
    libsql::search_events(&db.db, " hello ", Filter::default())
      .await
      .unwrap(),
    std::slice::from_ref(&first)
  );
  let other = event("other", 1, 200, &[]);
  exec(
    &db,
    "CREATE TRIGGER reject BEFORE INSERT ON events BEGIN SELECT RAISE(FAIL,'denied'); END;",
  )
  .await;
  assert!(
    db.transaction(Some(&other), std::slice::from_ref(&first.id))
      .await
      .is_err()
  );
  assert_eq!(db.get_event("first").await.unwrap(), Some(first.clone()));
  assert_eq!(count(&db, "events_search").await, 1);
  exec(&db, "DROP TRIGGER reject").await;
  db.transaction(Some(&other), &[first.id]).await.unwrap();
  assert!(db.get_event("first").await.unwrap().is_none());
  assert_eq!(count(&db, "events_search").await, 1);
  db.transaction(None, &[other.id]).await.unwrap();
  assert_eq!(count(&db, "events").await, 0);
  assert_eq!(count(&db, "events_search").await, 0);
}

#[tokio::test]
async fn libsql_search_guards_and_numeric_boundaries_apply_before_writing() {
  let db = Database::open(":memory:", Default::default())
    .await
    .unwrap();
  let search = filters(r#"[{"search":"hello"}]"#);
  assert!(matches!(
    db.get_by_filters(&search).await,
    Err(SqliteError::SearchDisabled)
  ));
  assert!(matches!(
    db.get_sync_pairs(&search).await,
    Err(SqliteError::SearchDisabled)
  ));
  assert!(matches!(
    db.remove_by_filters(&search).await,
    Err(SqliteError::SearchDelete)
  ));
  assert!(matches!(
    db.rebuild_search_index().await,
    Err(SqliteError::SearchDisabled)
  ));
  assert!(db.get_by_filters(&[]).await.unwrap().is_empty());
  assert!(db.get_sync_pairs(&[]).await.unwrap().is_empty());
  assert_eq!(db.remove_by_filters(&[]).await.unwrap(), 0);
  let invalid = [Filter {
    kinds: Some(vec![u64::MAX]),
    ..Default::default()
  }];
  assert!(db.get_by_filters(&invalid).await.is_err());
  assert!(db.get_sync_pairs(&invalid).await.is_err());
  assert!(db.has_replaceable(u64::MAX, "alice", None).await.is_err());
  assert!(db.get_replaceable(u64::MAX, "alice", None).await.is_err());
  assert!(
    db.get_replaceable_history(u64::MAX, "alice", None)
      .await
      .is_err()
  );
  for bad in [
    event("bad", u64::MAX, 0, &[]),
    event("bad", 1, u64::MAX, &[]),
  ] {
    assert!(db.add(bad.clone()).await.is_err());
    assert!(db.transaction(Some(&bad), &[]).await.is_err());
    assert!(
      libsql::insert_event(&db.db, &bad, Some(&default_search_content_formatter))
        .await
        .is_err()
    );
    assert!(
      libsql::insert_search_content(&db.db, &bad, &default_search_content_formatter)
        .await
        .is_err()
    );
  }
  assert_eq!(count(&db, "events").await, 0);
  db.add(event("first", 1, 100, &[("p", "alice")]))
    .await
    .unwrap();
  assert!(db.remove("first").await.unwrap());
  db.add(event("second", 1, 200, &[])).await.unwrap();
  assert_eq!(db.remove_by_filters(&[Filter::default()]).await.unwrap(), 1);
  db.close().await.unwrap();
  assert!(matches!(
    db.get_event("missing").await,
    Err(SqliteError::Closed)
  ));
  assert!(!db.remove("first").await.unwrap());
  assert!(matches!(
    db.try_remove("first").await,
    Err(SqliteError::Closed)
  ));
  assert!(db.remove_by_filters(&[Filter::default()]).await.is_err());
  assert!(db.transaction(None, &["one".into()]).await.is_err());
  assert!(db.get_sync_pairs(&[Filter::default()]).await.is_err());
  assert!(
    libsql::rebuild_search_index(&db.db, &default_search_content_formatter)
      .await
      .is_err()
  );
  assert!(
    Database::from_client(db.db.clone(), Default::default())
      .await
      .is_err()
  );
}

#[tokio::test]
async fn libsql_reports_malformed_rows_without_decoding_tags_for_sync_pairs() {
  let db = Database::open(":memory:", Default::default())
    .await
    .unwrap();
  for sql in [
    "SELECT * FROM missing",
    "SELECT ?",
    "SELECT CAST(x'ff' AS TEXT)",
  ] {
    assert!(db.db.execute(SqlQuery::new(sql, [])).await.is_err());
  }
  let note = event("one", 1, 100, &[]);
  db.add(note.clone()).await.unwrap();
  for update in ["UPDATE events SET tags=NULL", "UPDATE events SET tags=''"] {
    exec(&db, update).await;
    assert_eq!(db.get_event("one").await.unwrap(), Some(note.clone()));
  }
  for update in [
    "UPDATE events SET tags=x'00'",
    "UPDATE events SET tags='malformed'",
    "UPDATE events SET tags='[]', kind=-1",
  ] {
    exec(&db, update).await;
    assert!(db.get_event("one").await.is_err());
    assert_eq!(
      db.get_sync_pairs(&[Filter::default()]).await.unwrap()[0].id,
      "one"
    );
  }
  for update in [
    "UPDATE events SET kind=1, created_at=-1",
    "UPDATE events SET id=NULL",
  ] {
    exec(&db, update).await;
    assert!(db.get_by_filters(&[Filter::default()]).await.is_err());
    assert!(db.get_sync_pairs(&[Filter::default()]).await.is_err());
  }
}

struct TestServer {
  endpoint: String,
  requests: Arc<Mutex<Vec<Json>>>,
  task: JoinHandle<()>,
}

impl Drop for TestServer {
  fn drop(&mut self) {
    self.task.abort();
  }
}

impl TestServer {
  async fn new(mut respond: impl FnMut(&Json) -> (u16, Json) + Send + 'static) -> Self {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/", listener.local_addr().unwrap());
    let requests = Arc::new(Mutex::new(Vec::new()));
    let received = requests.clone();
    let task = tokio::spawn(async move {
      loop {
        let (socket, _) = listener.accept().await.unwrap();
        let mut reader = BufReader::new(socket);
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        assert_eq!(line, "POST /v3/pipeline HTTP/1.1\r\n");
        let mut size = None;
        loop {
          line.clear();
          reader.read_line(&mut line).await.unwrap();
          if line == "\r\n" || line.is_empty() {
            break;
          }
          if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
            size = Some(value.trim().parse::<usize>().unwrap());
          }
        }
        let mut body = vec![0; size.unwrap()];
        reader.read_exact(&mut body).await.unwrap();
        let request: Json = serde_json::from_slice(&body).unwrap();
        let (status, response) = respond(&request);
        received.lock().push(request);
        let body = response.to_string();
        reader.get_mut().write_all(format!("HTTP/1.1 {status} test\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
      }
    });
    Self {
      endpoint,
      requests,
      task,
    }
  }

  fn client(&self) -> LibsqlClient {
    LibsqlClient::with_http(
      &self.endpoint,
      reqwest::Client::builder().no_proxy().build().unwrap(),
    )
    .unwrap()
  }
}

fn decode_param(param: &Json) -> Value {
  match param["type"].as_str().unwrap() {
    "text" => Text(param["value"].as_str().unwrap().into()),
    "integer" => Integer(param["value"].as_str().unwrap().parse().unwrap()),
    "float" => Value::Real(param["value"].as_f64().unwrap()),
    "blob" => Value::Blob(STANDARD.decode(param["base64"].as_str().unwrap()).unwrap()),
    "null" => Value::Null,
    _ => panic!("unsupported value"),
  }
}

fn encode_cell(cell: Value) -> Json {
  match cell {
    Text(value) => json!({"type":"text","value":value}),
    Integer(value) => json!({"type":"integer","value":value.to_string()}),
    Value::Real(value) => json!({"type":"float","value":value}),
    Value::Blob(value) => json!({"type":"blob","base64":STANDARD.encode(value)}),
    Value::Null => json!({"type":"null"}),
  }
}

fn execute(db: &Connection, stmt: &Json) -> rusqlite::Result<Json> {
  let mut statement = db.prepare(stmt["sql"].as_str().unwrap())?;
  let args = params_from_iter(
    stmt["args"]
      .as_array()
      .into_iter()
      .flatten()
      .map(decode_param),
  );
  let columns = statement.column_count();
  let (rows, changes) = if columns == 0 {
    (Vec::new(), statement.execute(args)?)
  } else {
    let mut rows = Vec::new();
    let mut cursor = statement.query(args)?;
    while let Some(row) = cursor.next()? {
      rows.push(
        (0..columns)
          .map(|i| encode_cell(row.get(i).unwrap()))
          .collect::<Vec<_>>(),
      );
    }
    (rows, 0)
  };
  Ok(json!({"rows":rows,"affected_row_count":changes}))
}

fn batch_response(results: Vec<Json>, errors: Vec<Json>) -> Json {
  json!({"baton":null,"results":[
    {"type":"ok","response":{"type":"batch","result":{"step_results":results,"step_errors":errors}}},
    {"type":"ok","response":{"type":"close"}}
  ]})
}

// Evaluate the actual SQL on SQLite, respecting the wire conditions that make
// the commit conditional and roll back a failed batch.
fn execute_request(db: &Connection, request: &Json) -> Json {
  assert!(request["baton"].is_null());
  assert_eq!(request["requests"][0]["type"], "batch");
  assert_eq!(request["requests"][1]["type"], "close");
  let mut results: Vec<Json> = Vec::new();
  let mut errors = Vec::new();
  for step in request["requests"][0]["batch"]["steps"].as_array().unwrap() {
    let condition = &step["condition"];
    let index = |cond: &Json| cond["step"].as_u64().unwrap() as usize;
    let enabled = match condition["type"].as_str() {
      None => true,
      Some("ok") => !results[index(condition)].is_null(),
      Some("not") => results[index(&condition["cond"])].is_null(),
      _ => panic!("unexpected batch condition"),
    };
    let (result, error) = if enabled {
      match execute(db, &step["stmt"]) {
        Ok(result) => (result, Json::Null),
        Err(error) => (
          Json::Null,
          json!({"message":error.to_string(),"code":"SQLITE_ERROR"}),
        ),
      }
    } else {
      (Json::Null, Json::Null)
    };
    results.push(result);
    errors.push(error);
  }
  assert!(db.is_autocommit());
  batch_response(results, errors)
}

#[tokio::test]
async fn http_pipeline_executes_one_write_batch_and_rolls_back_after_a_failed_step() {
  let sql = Connection::open_in_memory().unwrap();
  let server = TestServer::new(move |request| (200, execute_request(&sql, request))).await;
  let db = Database::from_client(server.client(), searchable())
    .await
    .unwrap();
  let note = event("one", 1, 100, &[("t", "a"), ("t", "b"), ("p", "alice")]);
  server.requests.lock().clear();
  assert_eq!(db.add(note.clone()).await.unwrap(), note);
  {
    let requests = server.requests.lock();
    assert_eq!(requests.len(), 1);
    let steps = requests[0]["requests"][0]["batch"]["steps"]
      .as_array()
      .unwrap();
    // Foreign keys, BEGIN, search, one event and three tags, COMMIT, ROLLBACK.
    assert_eq!(steps.len(), 9);
    assert_eq!(steps[3]["stmt"]["args"][0]["value"], "one");
    assert!(!steps[3]["stmt"]["sql"].as_str().unwrap().contains("one"));
  }
  db.add(note.clone()).await.unwrap();
  assert_eq!(count(&db, "events_search").await, 1);
  assert_eq!(
    db.get_by_filters(&filters(r##"[{"#t":["b"]}]"##))
      .await
      .unwrap(),
    std::slice::from_ref(&note)
  );
  assert_eq!(db.get_event("one").await.unwrap(), Some(note.clone()));
  exec(
    &db,
    "CREATE TRIGGER reject BEFORE INSERT ON event_tags BEGIN SELECT RAISE(FAIL,'denied'); END;",
  )
  .await;
  let failed = event("two", 1, 200, &[("t", "tag")]);
  assert!(
    matches!(db.transaction(Some(&failed),&["one".into()]).await,
    Err(SqliteError::Libsql{code:Some(code),message}) if code=="SQLITE_ERROR" && message.contains("denied"))
  );
  assert!(db.has_event("one").await.unwrap());
  assert!(!db.has_event("two").await.unwrap());
  db.rebuild_search_index().await.unwrap();
  assert_eq!(
    db.get_sync_pairs(&filters(r#"[{"search":"hello"}]"#))
      .await
      .unwrap()[0]
      .id,
    note.id
  );
  let values = vec![
    Integer(i64::MAX),
    Text("text".into()),
    Value::Null,
    Value::Blob(vec![0, 255]),
    Value::Real(0.25),
  ];
  let result = db
    .db
    .execute(SqlQuery::new("SELECT ?,?,?,?,?", values.clone()))
    .await
    .unwrap();
  assert_eq!(result.rows, [values]);
  assert_eq!(db.remove_by_filters(&[Filter::default()]).await.unwrap(), 1);
  assert_eq!(count(&db, "event_tags").await, 0);
  db.close().await.unwrap();
  assert!(matches!(
    db.has_event("one").await,
    Err(SqliteError::Closed)
  ));
}

#[tokio::test]
async fn libsql_endpoint_validation_and_transport_errors_have_distinct_outcomes() {
  for endpoint in [
    "bad",
    "ws://localhost",
    "https://user@localhost",
    "https://localhost/?options",
    "https://localhost/#fragment",
  ] {
    assert!(matches!(
      Database::open(endpoint, Default::default()).await,
      Err(SqliteError::InvalidEndpoint)
    ));
  }
  let encrypted = LibsqlClient::connect("libsql://example.invalid")
    .await
    .unwrap();
  encrypted.close().await.unwrap();
  assert!(matches!(
    libsql::get_event(&encrypted, "e").await,
    Err(SqliteError::Closed)
  ));
  let unavailable = TestServer::new(|_| (503, Json::Null)).await;
  assert!(
    matches!(libsql::get_event(&unavailable.client(),"e").await,Err(SqliteError::Http(error)) if error.status().unwrap().as_u16()==503)
  );
  let mut invalid = TestServer::new(|_| (200, Json::Null)).await;
  assert!(
    matches!(libsql::get_event(&invalid.client(),"e").await,Err(SqliteError::Http(error)) if error.is_decode())
  );
  let closed = invalid.client();
  invalid.task.abort();
  assert!((&mut invalid.task).await.unwrap_err().is_cancelled());
  assert!(
    matches!(libsql::get_event(&closed,"e").await,Err(SqliteError::Http(error)) if error.is_connect())
  );
}

#[tokio::test]
async fn libsql_wire_errors_skipped_statements_and_invalid_values_are_reported() {
  let error = json!({"type":"error","error":{"message":"denied"}});
  let ok = json!({"type":"ok","response":{"type":"close"}});
  let valid = batch_response(
    vec![json!({"rows":[],"affected_row_count":0})],
    vec![Json::Null],
  );
  let batch = &valid["results"][0];
  for reply in [
    json!({"results":[error,ok]}),
    json!({"results":[batch,error]}),
  ] {
    let server = TestServer::new(move |_| (200, reply.clone())).await;
    assert!(matches!(libsql::has_event(&server.client(),"one").await,
      Err(SqliteError::Libsql{message,..}) if message=="denied"));
  }
  let cell = |value: Json| {
    batch_response(
      vec![json!({"rows":[[value]],"affected_row_count":0})],
      vec![Json::Null],
    )
  };
  for reply in [
    json!({"results":[ok,ok]}),
    json!({"results":[batch,batch]}),
    batch_response(vec![], vec![]),
    batch_response(vec![], vec![Json::Null]),
    batch_response(vec![Json::Null], vec![Json::Null]),
    cell(json!({"type":"integer","value":"oops"})),
    cell(json!({"type":"blob","base64":"??"})),
    cell(json!({"type":"text","value":"oops"})),
  ] {
    let server = TestServer::new(move |_| (200, reply.clone())).await;
    assert!(matches!(
      libsql::has_event(&server.client(), "one").await,
      Err(SqliteError::InvalidResponse(_))
    ));
  }
  let server = TestServer::new(move |_| (200, valid.clone())).await;
  assert!(!libsql::has_event(&server.client(), "one").await.unwrap());
  let server = TestServer::new(|_| {
    (
      200,
      batch_response(vec![Json::Null; 5], vec![Json::Null; 5]),
    )
  })
  .await;
  assert!(matches!(
    server
      .client()
      .batch(vec![SqlQuery::new("SELECT 1", [])])
      .await,
    Err(SqliteError::InvalidResponse(_))
  ));
}
