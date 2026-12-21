use std::sync::{
  Arc,
  atomic::{AtomicBool, Ordering},
};

use base64::{Engine, engine::general_purpose::STANDARD};
use rusqlite::{Connection, types::Value};
use serde::Deserialize;
use serde_json::{Value as Json, json};
use url::Url;

use super::super::{
  AsyncSqliteEventDatabase, Result, SqlQuery, SqliteError, native, query::execute,
};

#[derive(Clone)]
pub struct LibsqlClient(Backend);

#[derive(Clone)]
enum Backend {
  Local(AsyncSqliteEventDatabase),
  Http(Arc<Http>),
}

struct Http {
  endpoint: Url,
  client: reqwest::Client,
  closed: AtomicBool,
}

pub use super::super::SqlResult as LibsqlResult;

impl From<AsyncSqliteEventDatabase> for LibsqlClient {
  fn from(database: AsyncSqliteEventDatabase) -> Self {
    Self(Backend::Local(database))
  }
}

impl LibsqlClient {
  pub async fn connect(endpoint: &str) -> Result<Self> {
    if endpoint == ":memory:" || endpoint.starts_with("file:") {
      return AsyncSqliteEventDatabase::open(endpoint)
        .await
        .map(Self::from);
    }
    reqwest::Client::builder()
      .redirect(reqwest::redirect::Policy::none())
      .build()
      .map_err(SqliteError::from)
      .and_then(|client| Self::with_http(endpoint, client))
  }

  pub fn with_http(endpoint: &str, client: reqwest::Client) -> Result<Self> {
    let endpoint = endpoint
      .strip_prefix("libsql://")
      .map_or_else(|| endpoint.to_owned(), |host| format!("https://{host}"));
    let mut url = Url::parse(&endpoint).map_err(|_| SqliteError::InvalidEndpoint)?;
    if !matches!(url.scheme(), "http" | "https")
      || !url.username().is_empty()
      || url.password().is_some()
      || url.query().is_some()
      || url.fragment().is_some()
    {
      return Err(SqliteError::InvalidEndpoint);
    }
    url.set_path(&format!("{}/v3/pipeline", url.path().trim_end_matches('/')));
    Ok(Self(Backend::Http(Arc::new(Http {
      endpoint: url,
      client,
      closed: AtomicBool::new(false),
    }))))
  }

  pub async fn close(&self) -> Result<()> {
    match &self.0 {
      Backend::Local(db) => db.close().await,
      Backend::Http(http) => {
        http.closed.store(true, Ordering::Release);
        Ok(())
      }
    }
  }

  pub async fn execute(&self, query: SqlQuery) -> Result<LibsqlResult> {
    let mut results = self.dispatch(vec![query], false).await?;
    results
      .pop()
      .ok_or(SqliteError::InvalidResponse("missing result"))
  }

  pub async fn batch(&self, statements: Vec<SqlQuery>) -> Result<Vec<LibsqlResult>> {
    self.dispatch(statements, true).await
  }

  async fn dispatch(&self, statements: Vec<SqlQuery>, write: bool) -> Result<Vec<LibsqlResult>> {
    match &self.0 {
      Backend::Local(db) => {
        db.with_connection(move |db| {
          let run = |db: &Connection| {
            statements
              .into_iter()
              .map(|query| execute(db, query))
              .collect()
          };
          if write {
            native::atomic(db, run)
          } else {
            run(db)
          }
        })
        .await
      }
      Backend::Http(http) => http.pipeline(statements, write).await,
    }
  }
}

fn encode(value: Value) -> Json {
  match value {
    Value::Null => json!({"type": "null"}),
    Value::Text(value) => json!({"type": "text", "value": value}),
    Value::Integer(value) => json!({"type": "integer", "value": value.to_string()}),
    Value::Real(value) => json!({"type": "float", "value": value}),
    Value::Blob(value) => json!({"type": "blob", "base64": STANDARD.encode(value)}),
  }
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
enum Cell {
  Null,
  Text { value: String },
  Integer { value: String },
  Float { value: f64 },
  Blob { base64: String },
}

impl Cell {
  fn decode(self) -> Result<Value> {
    match self {
      Self::Null => Ok(Value::Null),
      Self::Text { value } => Ok(Value::Text(value)),
      Self::Integer { value } => value
        .parse()
        .map(Value::Integer)
        .map_err(|_| SqliteError::InvalidResponse("invalid integer")),
      Self::Float { value } => Ok(Value::Real(value)),
      Self::Blob { base64 } => STANDARD
        .decode(base64)
        .map(Value::Blob)
        .map_err(|_| SqliteError::InvalidResponse("invalid blob")),
    }
  }
}

#[derive(Deserialize)]
struct StatementResult {
  rows: Vec<Vec<Cell>>,
  affected_row_count: usize,
}

impl StatementResult {
  fn decode(self) -> Result<LibsqlResult> {
    let rows = self
      .rows
      .into_iter()
      .map(|row| row.into_iter().map(Cell::decode).collect::<Result<_>>())
      .collect::<Result<_>>()?;
    Ok(LibsqlResult {
      rows,
      rows_affected: self.affected_row_count,
    })
  }
}

#[derive(Deserialize)]
struct RemoteError {
  code: Option<String>,
  message: String,
}

impl From<RemoteError> for SqliteError {
  fn from(error: RemoteError) -> Self {
    Self::Libsql {
      code: error.code,
      message: error.message,
    }
  }
}

#[derive(Deserialize)]
struct BatchResult {
  step_results: Vec<Option<StatementResult>>,
  step_errors: Vec<Option<RemoteError>>,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
enum Response {
  Batch { result: BatchResult },
  Close,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
enum Outcome {
  Ok { response: Response },
  Error { error: RemoteError },
}

impl Outcome {
  fn into_result(self) -> Result<Response> {
    match self {
      Self::Ok { response } => Ok(response),
      Self::Error { error } => Err(error.into()),
    }
  }
}

#[derive(Deserialize)]
struct Pipeline {
  results: [Outcome; 2],
}

impl Pipeline {
  fn decode(self, count: usize, write: bool) -> Result<Vec<LibsqlResult>> {
    let [batch, close] = self.results;
    let Response::Batch { result } = batch.into_result()? else {
      return Err(SqliteError::InvalidResponse("expected batch"));
    };
    if !matches!(close.into_result()?, Response::Close) {
      return Err(SqliteError::InvalidResponse("expected close"));
    }
    let expected = count + if write { 4 } else { 0 };
    if result.step_errors.len() != expected || result.step_results.len() != expected {
      return Err(SqliteError::InvalidResponse("wrong result count"));
    }
    if let Some(error) = result.step_errors.into_iter().flatten().next() {
      return Err(error.into());
    }
    // Successful writes have two setup steps, all statements, a COMMIT and a skipped ROLLBACK.
    let mut results = result.step_results;
    if write && (results.pop().flatten().is_some() || results.pop().flatten().is_none()) {
      return Err(SqliteError::InvalidResponse("transaction did not commit"));
    }
    results
      .into_iter()
      .skip(if write { 2 } else { 0 })
      .map(|result| {
        result
          .ok_or(SqliteError::InvalidResponse("skipped statement"))
          .and_then(StatementResult::decode)
      })
      .collect()
  }
}

fn batch_steps(statements: Vec<SqlQuery>, write: bool) -> Vec<Json> {
  let mut steps = Vec::new();
  if write {
    steps.push(json!({"stmt":{"sql":"PRAGMA foreign_keys = ON"}}));
    steps.push(json!({"condition":{"type":"ok","step":0},"stmt":{"sql":"BEGIN IMMEDIATE"}}));
  }
  for statement in statements {
    let args: Vec<_> = statement.params.into_iter().map(encode).collect();
    let mut step = json!({"stmt": {"sql":statement.sql, "args":args}});
    if write {
      step["condition"] = json!({"type":"ok","step":steps.len()-1});
    }
    steps.push(step);
  }
  if write {
    steps.push(json!({"condition":{"type":"ok","step":steps.len()-1},"stmt":{"sql":"COMMIT"}}));
    steps.push(json!({
      "condition":{"type":"not","cond":{"type":"ok","step":steps.len()-1}},
      "stmt":{"sql":"ROLLBACK"}
    }));
  }
  steps
}

impl Http {
  async fn pipeline(&self, statements: Vec<SqlQuery>, write: bool) -> Result<Vec<LibsqlResult>> {
    if self.closed.load(Ordering::Acquire) {
      return Err(SqliteError::Closed);
    }
    let count = statements.len();
    let steps = batch_steps(statements, write);
    let response = self
      .client
      .post(self.endpoint.clone())
      .json(&json!({"baton":null,"requests":[
        {"type":"batch","batch":{"steps":steps}},
        {"type":"close"}
      ]}))
      .send()
      .await?
      .error_for_status()?
      .json::<Pipeline>()
      .await?;
    response.decode(count, write)
  }
}
