use super::MessageError;
use crate::Event;
use futures_util::stream::BoxStream;
use parking_lot::Mutex;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConversationIndexEntry {
  pub id: String,
  pub last_message_id: String,
  pub last_activity: u64,
}

pub trait ConversationIndexStore: Send + Sync + 'static {
  fn get(&self, id: &str) -> Result<Option<ConversationIndexEntry>, MessageError>;
  fn set(&self, entry: ConversationIndexEntry) -> Result<(), MessageError>;
  fn list(&self) -> Result<Vec<ConversationIndexEntry>, MessageError>;
}

#[derive(Default)]
pub struct MemoryConversationIndexStore(Mutex<HashMap<String, ConversationIndexEntry>>);

impl MemoryConversationIndexStore {
  pub fn new() -> Self {
    Self::default()
  }
}

impl ConversationIndexStore for MemoryConversationIndexStore {
  fn get(&self, id: &str) -> Result<Option<ConversationIndexEntry>, MessageError> {
    Ok(self.0.lock().get(id).cloned())
  }

  fn set(&self, entry: ConversationIndexEntry) -> Result<(), MessageError> {
    self.0.lock().insert(entry.id.clone(), entry);
    Ok(())
  }

  fn list(&self) -> Result<Vec<ConversationIndexEntry>, MessageError> {
    let mut list: Vec<_> = self.0.lock().values().cloned().collect();
    list.sort_unstable_by(|a, b| {
      b.last_activity
        .cmp(&a.last_activity)
        .then_with(|| b.id.cmp(&a.id))
    });
    Ok(list)
  }
}

const PAGE_SIZE: usize = 50;

pub struct SqliteConversationIndexStore(Arc<Mutex<Connection>>);

impl SqliteConversationIndexStore {
  pub fn open(path: impl AsRef<Path>) -> Result<Self, MessageError> {
    let db = Connection::open(path)?;
    db.execute_batch(
      "CREATE TABLE IF NOT EXISTS conversations (
      id TEXT PRIMARY KEY NOT NULL, last_message_id TEXT NOT NULL, last_activity INTEGER NOT NULL
    );
    CREATE INDEX IF NOT EXISTS conversations_by_activity ON conversations(last_activity,id);",
    )?;
    Ok(Self(Arc::new(Mutex::new(db))))
  }

  pub fn list_stream(&self) -> BoxStream<'_, Result<ConversationIndexEntry, MessageError>> {
    Box::pin(async_stream::try_stream! {
      let mut after = None;
      loop {
        let db = self.0.clone();
        let page = tokio::task::spawn_blocking(move || read_page(&db.lock(), after))
          .await
          .or(Err(MessageError::Storage))??;
        // Release the statement and connection before yielding to a slow reader.
        after = page.last().filter(|_| page.len() == PAGE_SIZE)
          .map(|entry| (entry.last_activity, entry.id.clone()));
        for entry in page {
          yield entry;
        }
        if after.is_none() {
          break;
        }
      }
    })
  }

  pub fn close(self) {
    drop(self)
  }
}

fn read_page(
  db: &Connection,
  after: Option<(u64, String)>,
) -> rusqlite::Result<Vec<ConversationIndexEntry>> {
  let mut statement;
  let rows = if let Some((activity, id)) = after {
    // Both keys are descending. The exclusive pair also resumes inside a timestamp tie.
    statement = db.prepare_cached(
      "SELECT id, last_message_id, last_activity FROM conversations
       WHERE (last_activity, id) < (?1, ?2)
       ORDER BY last_activity DESC, id DESC LIMIT ?3",
    )?;
    statement.query_map(params![activity, id, PAGE_SIZE], row)
  } else {
    statement = db.prepare_cached(
      "SELECT id, last_message_id, last_activity FROM conversations
       ORDER BY last_activity DESC, id DESC LIMIT ?1",
    )?;
    statement.query_map([PAGE_SIZE], row)
  };
  rows.and_then(Iterator::collect)
}

fn row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ConversationIndexEntry> {
  Ok(ConversationIndexEntry {
    id: row.get(0)?,
    last_message_id: row.get(1)?,
    last_activity: row.get(2)?,
  })
}

impl ConversationIndexStore for SqliteConversationIndexStore {
  fn get(&self, id: &str) -> Result<Option<ConversationIndexEntry>, MessageError> {
    self
      .0
      .lock()
      .query_row(
        "SELECT id, last_message_id, last_activity FROM conversations WHERE id = ?1",
        [id],
        row,
      )
      .optional()
      .map_err(MessageError::from)
  }

  fn set(&self, entry: ConversationIndexEntry) -> Result<(), MessageError> {
    self.0.lock().execute(
      "INSERT OR REPLACE INTO conversations (id, last_message_id, last_activity) VALUES (?1,?2,?3)",
      params![entry.id,entry.last_message_id,entry.last_activity],
    ).map(|_| ()).map_err(MessageError::from)
  }

  fn list(&self) -> Result<Vec<ConversationIndexEntry>, MessageError> {
    let db = self.0.lock();
    let mut statement = db.prepare(
      "SELECT id, last_message_id, last_activity FROM conversations ORDER BY last_activity DESC, id DESC"
    )?;
    statement
      .query_map([], row)
      .and_then(|rows| rows.collect())
      .map_err(MessageError::from)
  }
}

pub fn record_conversation_message(
  index: &dyn ConversationIndexStore,
  id: &str,
  message: &Event,
) -> Result<Option<(ConversationIndexEntry, bool)>, MessageError> {
  let existing = index.get(id)?;
  if existing.as_ref().is_some_and(|entry| {
    message.created_at < entry.last_activity
      || message.created_at == entry.last_activity && message.id >= entry.last_message_id
  }) {
    return Ok(None);
  }
  let entry = ConversationIndexEntry {
    id: id.into(),
    last_message_id: message.id.clone(),
    last_activity: message.created_at,
  };
  index.set(entry.clone())?;
  Ok(Some((entry, existing.is_none())))
}

#[cfg(test)]
mod tests {
  use super::*;
  use futures_util::StreamExt;

  fn event(id: &str, created_at: u64) -> Event {
    Event {
      id: id.into(),
      created_at,
      kind: 4,
      pubkey: String::new(),
      tags: vec![],
      content: String::new(),
      sig: String::new(),
    }
  }

  #[tokio::test]
  async fn sqlite_index_stream_resumes_tied_timestamps_across_awaits() {
    let index = SqliteConversationIndexStore::open(":memory:").unwrap();
    let mut expected = Vec::new();
    for i in 0..120 {
      let entry = ConversationIndexEntry {
        id: format!("{:064x}", i + 1),
        last_message_id: "f".repeat(64),
        last_activity: 1000 - i / 7,
      };
      index.set(entry.clone()).unwrap();
      expected.push(entry);
    }
    // Both page boundaries split groups of seven equal timestamps.
    for group in expected.chunks_mut(7) {
      group.reverse();
    }
    let mut entries = index.list_stream();
    for entry in expected {
      assert_eq!(entries.next().await, Some(Ok(entry)));
      tokio::task::yield_now().await;
    }
    assert_eq!(entries.next().await, None);
  }

  #[tokio::test]
  async fn sqlite_index_stream_reads_one_page_on_demand_and_releases_the_connection() {
    let index = SqliteConversationIndexStore::open(":memory:").unwrap();
    assert_eq!(index.list_stream().next().await, None);
    let mut entries = index.list_stream();
    for i in 0..50 {
      record_conversation_message(&index, &format!("{i:02}"), &event("id", 1)).unwrap();
    }
    assert_eq!(entries.next().await.unwrap().unwrap().id, "49");
    // Newer inserts cannot shift the cursor. Older inserts are visible on the next page.
    record_conversation_message(&index, "newer", &event("id", 2)).unwrap();
    record_conversation_message(&index, "older", &event("id", 0)).unwrap();
    for i in (0..49).rev() {
      assert_eq!(entries.next().await.unwrap().unwrap().id, format!("{i:02}"));
    }
    assert_eq!(entries.next().await.unwrap().unwrap().id, "older");
    assert_eq!(entries.next().await, None);
  }

  #[tokio::test]
  async fn sqlite_index_stream_defers_later_page_errors_until_the_reader_reaches_them() {
    let index = SqliteConversationIndexStore::open(":memory:").unwrap();
    for i in 0..51 {
      record_conversation_message(&index, &i.to_string(), &event("id", i)).unwrap();
    }
    let mut entries = index.list_stream();
    assert_eq!(entries.next().await.unwrap().unwrap().last_activity, 50);
    index
      .0
      .lock()
      .execute_batch("DROP TABLE conversations")
      .unwrap();
    for stamp in (1..50).rev() {
      assert_eq!(entries.next().await.unwrap().unwrap().last_activity, stamp);
    }
    assert_eq!(entries.next().await, Some(Err(MessageError::Storage)));
    assert_eq!(entries.next().await, None);
  }

  #[test]
  fn both_indexes_order_ties_by_conversation_descending_and_lower_message_id_first() {
    let memory = MemoryConversationIndexStore::new();
    let native = SqliteConversationIndexStore::open(":memory:").unwrap();
    for store in [&memory as &dyn ConversationIndexStore, &native] {
      assert_eq!(store.get("0a").unwrap(), None);
      for id in ["0a", "0B", "0b", "1a"] {
        let added = record_conversation_message(store, id, &event("f", 10))
          .unwrap()
          .unwrap();
        assert!(added.1);
        assert!(
          record_conversation_message(store, id, &event("f", 10))
            .unwrap()
            .is_none()
        );
        let update = record_conversation_message(store, id, &event("a", 10))
          .unwrap()
          .unwrap();
        assert!(!update.1);
        assert_eq!(store.get(id).unwrap().unwrap().last_message_id, "a");
        assert!(
          record_conversation_message(store, id, &event("0", 9))
            .unwrap()
            .is_none()
        );
      }
      record_conversation_message(store, "22", &event("0", 20)).unwrap();
      assert_eq!(
        store
          .list()
          .unwrap()
          .iter()
          .map(|e| e.id.as_str())
          .collect::<Vec<_>>(),
        ["22", "1a", "0b", "0a", "0B"]
      );
    }
    native.close();
  }

  #[tokio::test]
  async fn native_index_preserves_records_and_handles_incompatible_schema_and_timestamps() {
    let path = std::env::temp_dir().join(format!("applesauce-index-{}.db", rand::random::<u64>()));
    assert!(SqliteConversationIndexStore::open(path.join("missing.db").as_path()).is_err());
    let index = SqliteConversationIndexStore::open(path.as_path()).unwrap();
    for i in 0..151 {
      record_conversation_message(&index, &i.to_string(), &event("id", i)).unwrap();
    }
    index.close();
    let index = SqliteConversationIndexStore::open(path.as_path()).unwrap();
    assert_eq!(index.list().unwrap().len(), 151);
    assert!(record_conversation_message(&index, "bad", &event("id", u64::MAX)).is_err());
    for sql in [
      "UPDATE conversations SET id=X'ff'",
      "UPDATE conversations SET id='key', last_message_id=X'ff'",
      "UPDATE conversations SET last_message_id='ok', last_activity=-1",
    ] {
      index
        .0
        .lock()
        .execute_batch(
          "DELETE FROM conversations; INSERT INTO conversations VALUES ('key','id',0);",
        )
        .unwrap();
      index.0.lock().execute_batch(sql).unwrap();
      assert!(index.list().is_err());
    }
    index
      .0
      .lock()
      .execute_batch("DROP TABLE conversations; CREATE TABLE conversations (id TEXT);")
      .unwrap();
    assert!(record_conversation_message(&index, "bad", &event("id", 0)).is_err());
    assert!(index.list().is_err());
    assert_eq!(
      index.list_stream().next().await,
      Some(Err(MessageError::Storage))
    );
    index.close();
    assert!(SqliteConversationIndexStore::open(path.as_path()).is_err());
    std::fs::remove_file(path).unwrap();
  }
}
