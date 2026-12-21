use std::{path::Path, sync::Arc};

use rusqlite::Connection;
use tokio::task::spawn_blocking;

use super::{
  NativeSqliteEventDatabase, NativeSqliteEventDatabaseOptions, Result, SearchContentFormatter,
};
use crate::{
  Event, Filter,
  store::{AsyncEventDatabase, EventDatabase, SyncPair},
};

#[derive(Clone)]
pub struct AsyncSqliteEventDatabase {
  db: NativeSqliteEventDatabase,
}

async fn blocking<T: Send + 'static>(
  action: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
  spawn_blocking(action).await?
}

impl AsyncSqliteEventDatabase {
  pub async fn new() -> Result<Self> {
    Self::open(":memory:").await
  }

  pub async fn open(path: impl AsRef<Path>) -> Result<Self> {
    Self::with_options(path, NativeSqliteEventDatabaseOptions::default()).await
  }

  pub async fn with_options(
    path: impl AsRef<Path>,
    options: NativeSqliteEventDatabaseOptions,
  ) -> Result<Self> {
    let path = path.as_ref().to_owned();
    blocking(move || NativeSqliteEventDatabase::with_options(path, options))
      .await
      .map(Into::into)
  }

  pub async fn from_database(
    connection: Connection,
    options: NativeSqliteEventDatabaseOptions,
  ) -> Result<Self> {
    blocking(move || NativeSqliteEventDatabase::from_database(connection, options))
      .await
      .map(Into::into)
  }

  pub(super) async fn dispatch<T: Send + 'static>(
    &self,
    action: impl FnOnce(&NativeSqliteEventDatabase) -> Result<T> + Send + 'static,
  ) -> Result<T> {
    // At most one blocking job per connection. Cancellation while waiting drops
    // the queued operation. A started transaction holds its permit through commit.
    let permit = self.db.async_permit().await;
    let db = self.db.clone();
    blocking(move || {
      let _permit = permit;
      action(&db)
    })
    .await
  }

  pub async fn with_connection<T: Send + 'static>(
    &self,
    action: impl FnOnce(&Connection) -> Result<T> + Send + 'static,
  ) -> Result<T> {
    self.dispatch(move |db| db.with_connection(action)).await
  }

  pub async fn initialize(&self) -> Result<()> {
    self.dispatch(NativeSqliteEventDatabase::initialize).await
  }

  pub async fn add(&self, event: Event) -> Result<Event> {
    self.dispatch(move |db| db.add(event)).await
  }

  pub async fn insert_event(&self, event: Event) -> Result<bool> {
    self.dispatch(move |db| db.insert_event(&event)).await
  }

  pub async fn remove(&self, id: &str) -> Result<bool> {
    super::removal_result(self.try_remove(id).await)
  }

  pub async fn try_remove(&self, id: &str) -> Result<bool> {
    let id = id.to_owned();
    self.dispatch(move |db| db.try_remove(&id)).await
  }

  pub async fn remove_by_filters(&self, filters: &[Filter]) -> Result<usize> {
    let filters = filters.to_vec();
    self
      .dispatch(move |db| db.remove_by_filters(&filters))
      .await
  }

  pub async fn has_event(&self, id: &str) -> Result<bool> {
    let id = id.to_owned();
    self.dispatch(move |db| db.has_event(&id)).await
  }

  pub async fn get_event(&self, id: &str) -> Result<Option<Event>> {
    let id = id.to_owned();
    self.dispatch(move |db| db.get_event(&id)).await
  }

  pub async fn has_replaceable(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Result<bool> {
    let pubkey = pubkey.to_owned();
    let identifier = identifier.map(str::to_owned);
    self
      .dispatch(move |db| db.has_replaceable(kind, &pubkey, identifier.as_deref()))
      .await
  }

  pub async fn get_replaceable(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Result<Option<Event>> {
    let pubkey = pubkey.to_owned();
    let identifier = identifier.map(str::to_owned);
    self
      .dispatch(move |db| db.get_replaceable(kind, &pubkey, identifier.as_deref()))
      .await
  }

  pub async fn get_replaceable_history(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Result<Vec<Event>> {
    let pubkey = pubkey.to_owned();
    let identifier = identifier.map(str::to_owned);
    self
      .dispatch(move |db| db.get_replaceable_history(kind, &pubkey, identifier.as_deref()))
      .await
  }

  pub async fn get_by_filters(&self, filters: &[Filter]) -> Result<Vec<Event>> {
    let filters = filters.to_vec();
    self.dispatch(move |db| db.get_by_filters(&filters)).await
  }

  pub async fn get_timeline(&self, filters: &[Filter]) -> Result<Vec<Event>> {
    self.get_by_filters(filters).await
  }

  pub async fn get_sync_pairs(&self, filters: &[Filter]) -> Result<Vec<SyncPair>> {
    let filters = filters.to_vec();
    self.dispatch(move |db| db.get_sync_pairs(&filters)).await
  }

  pub fn set_search_content_formatter(
    &self,
    formatter: impl Fn(&Event) -> String + Send + Sync + 'static,
  ) {
    self.db.set_search_content_formatter(formatter);
  }

  pub fn get_search_content_formatter(&self) -> Arc<SearchContentFormatter> {
    self.db.get_search_content_formatter()
  }

  pub async fn rebuild_search_index(&self) -> Result<()> {
    self
      .dispatch(NativeSqliteEventDatabase::rebuild_search_index)
      .await
  }

  pub async fn close(&self) -> Result<()> {
    self.dispatch(NativeSqliteEventDatabase::close).await
  }

  async fn write_transaction(&self, add: Option<&Event>, remove: &[String]) -> Result<()> {
    let add = add.cloned();
    let remove = remove.to_vec();
    self
      .dispatch(move |db| db.transaction(add.as_ref(), &remove))
      .await
  }
}

impl From<NativeSqliteEventDatabase> for AsyncSqliteEventDatabase {
  fn from(db: NativeSqliteEventDatabase) -> Self {
    Self { db }
  }
}

// Both drivers must dispatch through their own queries. In particular, a
// generic read-modify-write would split a remote batch and lose atomicity.
macro_rules! impl_async_database {
  ($database:ty) => {
    #[async_trait::async_trait]
    impl AsyncEventDatabase for $database {
      type Error = super::SqliteError;

      async fn has_event(&self, id: &str) -> Result<bool> {
        self.has_event(id).await
      }

      async fn get_event(&self, id: &str) -> Result<Option<Event>> {
        self.get_event(id).await
      }

      async fn has_replaceable(
        &self,
        kind: u64,
        pubkey: &str,
        identifier: Option<&str>,
      ) -> Result<bool> {
        self.has_replaceable(kind, pubkey, identifier).await
      }

      async fn get_replaceable(
        &self,
        kind: u64,
        pubkey: &str,
        identifier: Option<&str>,
      ) -> Result<Option<Event>> {
        self.get_replaceable(kind, pubkey, identifier).await
      }

      async fn get_replaceable_history(
        &self,
        kind: u64,
        pubkey: &str,
        identifier: Option<&str>,
      ) -> Result<Vec<Event>> {
        self.get_replaceable_history(kind, pubkey, identifier).await
      }

      async fn add(&self, event: Event) -> Result<Event> {
        self.add(event).await
      }

      async fn remove(&self, id: &str) -> Result<bool> {
        self.remove(id).await
      }

      fn validate_removal(&self, filters: &[Filter]) -> Result<()> {
        super::helpers::build_delete_filters_query(filters).map(|_| ())
      }

      async fn remove_by_filters(&self, filters: &[Filter]) -> Result<usize> {
        self.remove_by_filters(filters).await
      }

      async fn get_by_filters(&self, filters: &[Filter]) -> Result<Vec<Event>> {
        self.get_by_filters(filters).await
      }

      async fn get_timeline(&self, filters: &[Filter]) -> Result<Vec<Event>> {
        self.get_timeline(filters).await
      }

      async fn get_sync_pairs(&self, filters: &[Filter]) -> Result<Vec<SyncPair>> {
        self.get_sync_pairs(filters).await
      }

      async fn transaction(&self, add: Option<&Event>, remove: &[String]) -> Result<()> {
        self.write_transaction(add, remove).await
      }
    }
  };
}

impl_async_database!(AsyncSqliteEventDatabase);
impl_async_database!(super::LibsqlEventDatabase);
