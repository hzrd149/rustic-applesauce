use super::{MessageError, MessageFileStorage, MessageStorage};
use crate::rx::{self, Rx};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::{Mutex, watch};
use tokio_util::sync::CancellationToken;

#[derive(Clone, PartialEq, Eq)]
pub struct DraftFile {
  pub name: String,
  pub mime_type: String,
  pub last_modified: u64,
  pub bytes: Arc<[u8]>,
}

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageDraft {
  pub content: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub reply_to: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub expiration: Option<u64>,
  #[serde(skip)]
  pub files: Vec<DraftFile>,
}

impl MessageDraft {
  fn validate(&self) -> Result<(), MessageError> {
    if self.expiration.is_some_and(|time| time > (1 << 53) - 1) {
      Err(MessageError::InvalidData)
    } else {
      Ok(())
    }
  }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FileRecord {
  id: String,
  name: String,
  #[serde(rename = "type")]
  mime_type: String,
  last_modified: u64,
}

#[derive(Serialize, Deserialize)]
struct Record {
  version: u8,
  draft: MessageDraft,
  #[serde(default, deserialize_with = "saved_files")]
  files: Vec<FileRecord>,
}

fn saved_files<'de, D: serde::Deserializer<'de>>(input: D) -> Result<Vec<FileRecord>, D::Error> {
  serde_json::Value::deserialize(input).map(|value| {
    value
      .as_array()
      .into_iter()
      .flatten()
      .filter_map(|file| serde_json::from_value(file.clone()).ok())
      .collect()
  })
}

#[derive(Default)]
struct State {
  loaded: bool,
  saved: Vec<FileRecord>,
}

struct DraftInner {
  key: String,
  storage: Option<Arc<dyn MessageStorage>>,
  file_storage: Option<Arc<MessageFileStorage>>,
  state: Mutex<State>,
  drafts: watch::Sender<Option<Arc<MessageDraft>>>,
  closed: CancellationToken,
}

#[derive(Clone)]
pub struct ConversationDraftState(Arc<DraftInner>);

impl ConversationDraftState {
  pub fn new(
    key: String,
    storage: Option<Arc<dyn MessageStorage>>,
    file_storage: Option<Arc<MessageFileStorage>>,
  ) -> Self {
    Self(Arc::new(DraftInner {
      key,
      storage,
      file_storage,
      state: Mutex::new(State::default()),
      drafts: watch::channel(None).0,
      closed: CancellationToken::new(),
    }))
  }

  fn active(&self) -> Result<(), MessageError> {
    if self.0.closed.is_cancelled() {
      Err(MessageError::Disposed)
    } else {
      Ok(())
    }
  }

  fn file_key(&self, id: &str) -> String {
    format!("{}:file:{id}", self.0.key)
  }

  async fn read(&self) -> Result<Option<Record>, MessageError> {
    let Some(storage) = &self.0.storage else {
      return Ok(None);
    };
    let Some(value) = storage.get_item(&self.0.key).await? else {
      return Ok(None);
    };
    let value: serde_json::Value = serde_json::from_str(&value)?;
    if value["version"] != 1 {
      return Err(MessageError::DraftVersion);
    }
    let draft = &value["draft"];
    if ["replyTo", "expiration"]
      .iter()
      .any(|key| draft.get(*key).is_some_and(|v| v.is_null()))
      || draft
        .get("files")
        .is_some_and(|files| files.as_array().is_none_or(|a| !a.is_empty()))
    {
      return Err(MessageError::InvalidData);
    }
    let record: Record = serde_json::from_value(value)?;
    record.draft.validate()?;
    Ok(Some(record))
  }

  pub async fn load(&self) -> Result<Option<Arc<MessageDraft>>, MessageError> {
    let mut state = self.0.state.lock().await;
    self.active()?;
    if !state.loaded {
      let mut current = None;
      if let Some(mut record) = self.read().await? {
        let mut saved = Vec::new();
        if let Some(files) = &self.0.file_storage {
          for file in record.files {
            if let Some(bytes) = files.get_item(&self.file_key(&file.id)).await? {
              record.draft.files.push(DraftFile {
                name: file.name.clone(),
                mime_type: file.mime_type.clone(),
                last_modified: file.last_modified,
                bytes: bytes.into(),
              });
              saved.push(file);
            }
          }
        }
        state.saved = saved;
        current = Some(Arc::new(record.draft));
      }
      self.active()?;
      state.loaded = true;
      self.0.drafts.send_replace(current);
    }
    Ok(self.0.drafts.borrow().clone())
  }

  pub fn draft(&self) -> Rx<Option<Arc<MessageDraft>>, MessageError> {
    let this = self.clone();
    rx::try_cold(move || {
      let this = this.clone();
      async_stream::stream! {
        if let Err(error) = this.load().await {
          yield Err(error);
          return;
        }
        let mut changes = this.0.drafts.subscribe();
        let initial = changes.borrow_and_update().clone();
        yield Ok(initial);
        loop {
          tokio::select! {
            biased;
            _ = this.0.closed.cancelled() => break,
            _ = changes.changed() => {
              let current = changes.borrow_and_update().clone();
              yield Ok(current);
            }
          }
        }
      }
    })
  }

  async fn read_previous_files(&self, state: &mut State) {
    // An unparseable old draft can still be overwritten. It has no trustworthy
    // file identifiers to remove.
    if !state.loaded
      && self.0.file_storage.is_some()
      && let Ok(Some(record)) = self.read().await
    {
      state.saved = record.files;
    }
  }

  async fn remove_unused(&self, old: &[FileRecord], next: &[FileRecord]) {
    if let Some(files) = &self.0.file_storage {
      for file in old {
        if !next.iter().any(|entry| entry.id == file.id) {
          // Cleanup also runs on rollback and must preserve the original write error.
          let _ = files.remove_item(&self.file_key(&file.id)).await;
        }
      }
    }
  }

  async fn stage_files(
    &self,
    state: &State,
    draft: &MessageDraft,
  ) -> Result<Vec<FileRecord>, MessageError> {
    let mut next = Vec::new();
    if let (Some(_), Some(storage)) = (&self.0.storage, &self.0.file_storage) {
      let previous = self.0.drafts.borrow().clone();
      for file in &draft.files {
        let existing = previous.as_ref().and_then(|d| {
          d.files
            .iter()
            .zip(&state.saved)
            .find(|(old, _)| Arc::ptr_eq(&old.bytes, &file.bytes))
        });
        let id = if let Some((_, record)) = existing {
          record.id.clone()
        } else {
          let id = hex::encode(rand::random::<[u8; 16]>());
          if let Err(error) = storage
            .set_item(&self.file_key(&id), file.bytes.to_vec())
            .await
          {
            self.remove_unused(&next, &state.saved).await;
            return Err(error);
          }
          id
        };
        next.push(FileRecord {
          id,
          name: file.name.clone(),
          mime_type: file.mime_type.clone(),
          last_modified: file.last_modified,
        });
      }
    }
    Ok(next)
  }

  pub async fn set(&self, draft: MessageDraft) -> Result<(), MessageError> {
    let mut state = self.0.state.lock().await;
    self.active()?;
    draft.validate()?;
    self.read_previous_files(&mut state).await;
    let next = self.stage_files(&state, &draft).await?;
    if let Some(storage) = &self.0.storage {
      let record = Record {
        version: 1,
        draft: draft.clone(),
        files: next.clone(),
      };
      let serialized = serde_json::to_string(&record).expect("only scalar fields and arrays");
      if let Err(error) = storage.set_item(&self.0.key, serialized).await {
        self.remove_unused(&next, &state.saved).await;
        return Err(error);
      }
    }
    self.active()?;
    self.remove_unused(&state.saved, &next).await;
    state.saved = next;
    state.loaded = true;
    self.0.drafts.send_replace(Some(Arc::new(draft)));
    Ok(())
  }

  async fn remove(
    &self,
    expected: Option<&Arc<MessageDraft>>,
    signals: &[&CancellationToken],
  ) -> Result<bool, MessageError> {
    let mut state = self.0.state.lock().await;
    self.active()?;
    if signals.iter().any(|signal| signal.is_cancelled()) {
      return Err(MessageError::Cancelled);
    }
    if let Some(snapshot) = expected
      && !self
        .0
        .drafts
        .borrow()
        .as_ref()
        .is_some_and(|v| Arc::ptr_eq(snapshot, v))
    {
      return Ok(false);
    }
    self.read_previous_files(&mut state).await;
    if let Some(storage) = &self.0.storage {
      storage.remove_item(&self.0.key).await?;
    }
    self.active()?;
    self.remove_unused(&state.saved, &[]).await;
    state.saved.clear();
    state.loaded = true;
    self.0.drafts.send_replace(None);
    Ok(true)
  }

  pub async fn clear(&self) -> Result<(), MessageError> {
    self.remove(None, &[]).await.map(|_| ())
  }

  pub async fn clear_if_current(&self, snapshot: &Arc<MessageDraft>) -> Result<bool, MessageError> {
    self.remove(Some(snapshot), &[]).await
  }

  pub async fn clear_if_current_with_signal(
    &self,
    snapshot: &Arc<MessageDraft>,
    signal: &CancellationToken,
  ) -> Result<bool, MessageError> {
    self.remove(Some(snapshot), &[signal]).await
  }

  pub(super) async fn clear_after_preparation(
    &self,
    snapshot: &Arc<MessageDraft>,
    generation: &CancellationToken,
    signal: &CancellationToken,
  ) -> Result<bool, MessageError> {
    self.remove(Some(snapshot), &[generation, signal]).await
  }

  pub fn dispose(&self) {
    self.0.closed.cancel();
    self.0.drafts.send_replace(None);
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::extra::messages::MemoryMessageStorage;
  use crate::streams::Capacity;
  use async_trait::async_trait;
  use futures_util::StreamExt;
  use std::sync::atomic::{AtomicBool, Ordering};

  #[derive(Default)]
  struct ControlledStore<T> {
    inner: MemoryMessageStorage<T>,
    failure: AtomicBool,
    dispose: parking_lot::Mutex<Option<CancellationToken>>,
  }

  impl<T> ControlledStore<T> {
    fn check(&self) -> Result<(), MessageError> {
      if let Some(token) = self.dispose.lock().take() {
        token.cancel();
      }
      if self.failure.load(Ordering::Acquire) {
        Err(MessageError::Storage)
      } else {
        Ok(())
      }
    }
    fn fail(&self, value: bool) {
      self.failure.store(value, Ordering::Release)
    }
  }

  #[async_trait]
  impl<T: Clone + Send + 'static> MessageStorage<T> for ControlledStore<T> {
    async fn get_item(&self, key: &str) -> Result<Option<T>, MessageError> {
      self.check()?;
      self.inner.get_item(key).await
    }
    async fn set_item(&self, key: &str, value: T) -> Result<(), MessageError> {
      self.check()?;
      self.inner.set_item(key, value).await
    }
    async fn remove_item(&self, key: &str) -> Result<(), MessageError> {
      self.check()?;
      self.inner.remove_item(key).await
    }
  }

  fn sample() -> MessageDraft {
    MessageDraft {
      content: "résumé".into(),
      reply_to: Some("thread".into()),
      expiration: Some(12),
      files: vec![DraftFile {
        name: "demo.bin".into(),
        mime_type: "application/octet-stream".into(),
        last_modified: 125,
        bytes: Arc::from([1, 2, 3]),
      }],
    }
  }
  fn state() -> ConversationDraftState {
    ConversationDraftState::new("peer".into(), None, None)
  }
  #[tokio::test]
  async fn draft_replays_the_latest_snapshot_and_clears_only_the_current_revision() {
    let draft = state();
    let mut changes = rx::try_bounded(draft.draft(), Capacity::new(4).unwrap());
    assert!(changes.next().await.unwrap().unwrap().is_none());
    draft.set(sample()).await.unwrap();
    let first = changes.next().await.unwrap().unwrap().unwrap();
    draft.set(sample()).await.unwrap();
    let second = changes.next().await.unwrap().unwrap().unwrap();
    assert!(first == second);
    assert!(!draft.clear_if_current(&first).await.unwrap());
    let signal = CancellationToken::new();
    let queue = draft.0.state.lock().await;
    let (result, _) = tokio::join!(biased;draft.clear_if_current_with_signal(&second,&signal), async { signal.cancel();drop(queue); });
    assert_eq!(result, Err(MessageError::Cancelled));
    assert!(draft.clear_if_current(&second).await.unwrap());
    assert!(changes.next().await.unwrap().unwrap().is_none());
    draft.dispose();
    assert!(changes.next().await.is_none());
    assert_eq!(draft.clear().await, Err(MessageError::Disposed));
    assert_eq!(draft.set(sample()).await, Err(MessageError::Disposed));
    assert_eq!(draft.load().await.err(), Some(MessageError::Disposed));
    let mut changes = rx::try_bounded(draft.draft(), Capacity::new(1).unwrap());
    assert_eq!(
      changes.next().await.unwrap().err(),
      Some(rx::DeliveryError::Source(MessageError::Disposed))
    );
  }
  #[tokio::test]
  async fn draft_metadata_survives_reload_and_old_file_bytes_are_reused_or_removed() {
    let store = Arc::new(MemoryMessageStorage::default());
    let files = Arc::new(MemoryMessageStorage::default());
    let make =
      || ConversationDraftState::new("peer".into(), Some(store.clone()), Some(files.clone()));
    let initial = make();
    let mut full = sample();
    full.files.push(sample().files.pop().unwrap());
    initial.set(full.clone()).await.unwrap();
    let snapshot = store.get_item("peer").await.unwrap().unwrap();
    initial.set(full.clone()).await.unwrap();
    assert_eq!(store.get_item("peer").await.unwrap().unwrap(), snapshot);
    initial.dispose();
    let record: Record = serde_json::from_str(&snapshot).unwrap();
    let keys = record
      .files
      .iter()
      .map(|f| initial.file_key(&f.id))
      .collect::<Vec<_>>();
    assert_eq!(files.get_item(&keys[0]).await.unwrap(), Some(vec![1, 2, 3]));
    let restored = make();
    let mut saved = (*restored.load().await.unwrap().unwrap()).clone();
    assert!(saved == full);
    saved.files.pop();
    restored.set(saved).await.unwrap();
    assert!(files.get_item(&keys[1]).await.unwrap().is_none());
    assert!(files.get_item(&keys[0]).await.unwrap().is_some());
    make().set(MessageDraft::default()).await.unwrap();
    assert!(files.get_item(&keys[0]).await.unwrap().is_none());
    store.set_item("peer", snapshot).await.unwrap();
    assert!(make().load().await.unwrap().unwrap().files.is_empty());
    make().clear().await.unwrap();
    assert!(store.get_item("peer").await.unwrap().is_none());
  }

  #[tokio::test]
  async fn draft_restore_retries_after_storage_or_schema_failure_and_preserves_in_memory_edits() {
    let store = Arc::new(ControlledStore::default());
    let files = Arc::new(ControlledStore::default());
    let make =
      || ConversationDraftState::new("peer".into(), Some(store.clone()), Some(files.clone()));
    let draft = make();
    store.fail(true);
    assert_eq!(draft.load().await.err(), Some(MessageError::Storage));
    store.fail(false);
    for value in [
      "{",
      r#"{"version":2}"#,
      r#"{"version":1,"draft":{}}"#,
      r#"{"version":1,"draft":{"content":"","replyTo":null}}"#,
      r#"{"version":1,"draft":{"content":"","expiration":9007199254740992}}"#,
      r#"{"version":1,"draft":{"content":"","files":[1]}}"#,
    ] {
      store.set_item("peer", value.into()).await.unwrap();
      assert!(draft.load().await.is_err());
      assert_eq!(store.get_item("peer").await.unwrap().unwrap(), value);
    }
    store
      .set_item(
        "peer",
        r#"{"version":1,"draft":{"content":"before","files":[]},"files":[null]}"#.into(),
      )
      .await
      .unwrap();
    assert_eq!(draft.load().await.unwrap().unwrap().content, "before");
    assert_eq!(
      draft
        .set(MessageDraft {
          expiration: Some(u64::MAX),
          ..sample()
        })
        .await,
      Err(MessageError::InvalidData)
    );
    files.fail(true);
    assert_eq!(draft.set(sample()).await, Err(MessageError::Storage));
    files.fail(false);
    store.fail(true);
    assert_eq!(draft.set(sample()).await, Err(MessageError::Storage));
    assert_eq!(draft.clear().await, Err(MessageError::Storage));
    assert_eq!(draft.load().await.unwrap().unwrap().content, "before");
    store.fail(false);
    draft.set(sample()).await.unwrap();
    let restored = make();
    files.fail(true);
    assert_eq!(restored.load().await.err(), Some(MessageError::Storage));
    files.fail(false);
    assert!(*restored.load().await.unwrap().unwrap() == sample());
    let no_files = ConversationDraftState::new("peer".into(), Some(store.clone()), None);
    assert!(no_files.load().await.unwrap().unwrap().files.is_empty());
    let (first, second, third) =
      tokio::join!(biased;no_files.set(sample()), no_files.clear(), no_files.set(sample()));
    first.unwrap();
    second.unwrap();
    third.unwrap();
    assert!(*no_files.load().await.unwrap().unwrap() == sample());
    assert!(make().load().await.unwrap().unwrap().files.is_empty());
  }

  #[tokio::test]
  async fn disposing_during_storage_cancels_the_corresponding_draft_notification() {
    for step in 0..3 {
      let store = Arc::new(ControlledStore::default());
      let draft = ConversationDraftState::new("peer".into(), Some(store.clone()), None);
      *store.dispose.lock() = Some(draft.0.closed.clone());
      let result = match step {
        0 => draft.load().await.map(|_| ()),
        1 => draft.set(sample()).await,
        _ => draft.clear().await,
      };
      assert_eq!(result, Err(MessageError::Disposed));
    }
  }
}
