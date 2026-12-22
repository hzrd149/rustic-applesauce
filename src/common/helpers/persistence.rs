use super::{get_gift_wrap_seal, get_seal_rumor, link_gift_wrap};
pub use crate::helpers::{
  ENCRYPTED_CONTENT_FROM_CACHE_SYMBOL, EncryptedContentCache, get_or_decrypt_encrypted_content,
  is_encrypted_content_from_cache, mark_encrypted_content_from_cache, restore_encrypted_content,
  save_encrypted_content,
};
use crate::{
  Event,
  helpers::{
    CachedEvent, ContentError, can_have_encrypted_content, is_encrypted_content_unlocked,
    notify_event_update, set_plaintext,
  },
  rx::{self, ObservableExt, Observer, Rx, Subject, Termination},
  store::{EventStore, StoreChange},
  streams::{BoxStream, StreamError},
};
use futures_util::{StreamExt, future::BoxFuture};
use indexmap::IndexSet;
use lru::LruCache;
use std::{future::Future, num::NonZeroUsize, sync::Arc};
use tokio::task::JoinHandle;

pub type SharedContentCache = Arc<dyn EncryptedContentCache>;
pub enum ContentStorage {
  Fixed(SharedContentCache),
  Observable(Rx<SharedContentCache>),
}
impl<T: EncryptedContentCache + 'static> From<Arc<T>> for ContentStorage {
  fn from(storage: Arc<T>) -> Self {
    Self::Fixed(storage)
  }
}
impl From<SharedContentCache> for ContentStorage {
  fn from(storage: SharedContentCache) -> Self {
    Self::Fixed(storage)
  }
}
impl From<Rx<SharedContentCache>> for ContentStorage {
  fn from(storage: Rx<SharedContentCache>) -> Self {
    Self::Observable(storage)
  }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum PersistenceError {
  #[error("Missed {missed} encrypted content changes")]
  Lagged { missed: u64 },
  #[error("Could not cache event {id}: {error}")]
  Event {
    id: String,
    #[source]
    error: ContentError,
  },
}

#[must_use = "Dropping the handle unsubscribes from the event store"]
pub struct EncryptedContentPersistence {
  errors: Rx<PersistenceError>,
  task: JoinHandle<()>,
}
impl EncryptedContentPersistence {
  pub fn errors(&self) -> Rx<PersistenceError> {
    self.errors.clone()
  }
  pub fn dispose(self) {
    drop(self)
  }
}
impl Drop for EncryptedContentPersistence {
  fn drop(&mut self) {
    self.task.abort();
  }
}

type Fallback =
  Box<dyn Fn(Event) -> BoxFuture<'static, Result<Option<String>, ContentError>> + Send + Sync>;
// Each combineLatest branch in the TS helper retains one event. Keep only
// the IDs so that switching storage cannot resurrect a removed event.
#[derive(Default)]
struct Latest {
  lookup: Option<String>,
  write: Option<String>,
  gift: Option<String>,
}

struct Persistence {
  store: EventStore,
  fallback: Option<Fallback>,
  written: LruCache<String, ()>,
  latest: Latest,
}
impl Persistence {
  async fn read(
    &self,
    storage: &dyn EncryptedContentCache,
    event: &Event,
  ) -> Result<Option<(String, bool)>, ContentError> {
    if let Some(text) = storage.get_item(&event.id).await? {
      return Ok(Some((text, true)));
    }
    let Some(fallback) = &self.fallback else {
      return Ok(None);
    };
    Ok(fallback(event.clone()).await?.map(|text| (text, false)))
  }

  async fn write(
    &mut self,
    storage: &dyn EncryptedContentCache,
    event: &CachedEvent,
  ) -> Result<(), ContentError> {
    if !is_encrypted_content_from_cache(event)
      && !self.written.contains(&event.id)
      && save_encrypted_content(event, storage).await?
    {
      self.written.put(event.id.clone(), ());
    }
    Ok(())
  }

  fn track(&mut self, event: &Event, inserted: bool) -> Option<(CachedEvent, Option<CachedEvent>)> {
    if !can_have_encrypted_content(event.kind) {
      return None;
    }
    let current = self.store.get_cached_event(&event.id)?;
    if !is_encrypted_content_unlocked(&current) {
      if inserted {
        self.latest.lookup = Some(event.id.clone());
      }
      return Some((current, None));
    }
    if self.latest.lookup.as_ref() == Some(&current.id) {
      self.latest.lookup = None;
    }
    if !is_encrypted_content_from_cache(&current) && !self.written.contains(&current.id) {
      self.latest.write = Some(current.id.clone());
    }
    let seal = if current.kind == 1059 {
      get_gift_wrap_seal(&current)
    } else {
      None
    };
    if let Some(seal) = &seal
      && !is_encrypted_content_from_cache(seal)
      && !self.written.contains(&seal.id)
    {
      self.latest.gift = Some(current.id.clone());
    }
    Some((current, seal))
  }

  async fn sync(
    &mut self,
    storage: &dyn EncryptedContentCache,
    event: &Event,
    inserted: bool,
  ) -> Result<(), ContentError> {
    let Some((current, seal)) = self.track(event, inserted) else {
      return Ok(());
    };
    if !is_encrypted_content_unlocked(&current) {
      // A lookup can outlive a store entry, a relay-hint update or a manual
      // unlock. Re-read the current metadata before publishing the result.
      if inserted
        && let Some((text, restored)) = self.read(storage, &current).await?
        && let Some(mut latest) = self.store.get_cached_event(&event.id)
        && !is_encrypted_content_unlocked(&latest)
      {
        set_plaintext(&mut latest, text, restored);
      }
      return Ok(());
    }
    self.write(storage, &current).await?;
    let Some(mut seal) = seal else {
      return Ok(());
    };
    if !is_encrypted_content_unlocked(&seal) {
      let Some((text, restored)) = self.read(storage, &seal).await? else {
        return Ok(());
      };
      let Some(mut latest) = self.store.get_cached_event(&event.id) else {
        return Ok(());
      };
      if get_gift_wrap_seal(&latest)
        .is_none_or(|s| s.id != seal.id || is_encrypted_content_unlocked(&s))
      {
        return Ok(());
      }
      set_plaintext(&mut seal, text, restored);
      let mut rumor = get_seal_rumor(&seal).ok_or(ContentError::Malformed)?;
      link_gift_wrap(&mut latest, &mut seal, &mut rumor);
      notify_event_update(&latest);
    }
    self.write(storage, &seal).await
  }

  async fn apply(
    &mut self,
    storage: &dyn EncryptedContentCache,
    event: Event,
    inserted: bool,
    errors: &Subject<PersistenceError>,
  ) {
    if let Err(error) = self.sync(storage, &event, inserted).await {
      let _ = errors.clone().on_next(PersistenceError::Event {
        id: event.id,
        error,
      });
    }
  }

  async fn switch_storage(
    &mut self,
    storage: &dyn EncryptedContentCache,
    errors: &Subject<PersistenceError>,
  ) {
    self.written.clear();
    let pending = [
      self.latest.lookup.clone(),
      self.latest.write.clone(),
      self.latest.gift.clone(),
    ]
    .into_iter()
    .flatten()
    .collect::<IndexSet<_>>();
    for id in pending {
      if let Some(event) = self.store.get_event(&id) {
        let inserted = self.latest.lookup.as_ref() == Some(&id);
        self.apply(storage, event, inserted, errors).await;
      }
    }
  }

  async fn run(
    mut self,
    mut changes: BoxStream<Result<StoreChange, StreamError>>,
    mut sources: BoxStream<SharedContentCache>,
    errors: Subject<PersistenceError>,
  ) {
    let mut storage: Option<SharedContentCache> = None;
    let mut active = true;
    loop {
      let change = tokio::select! {
        biased;
        source = sources.next(), if active => {
          if let Some(source) = source {
            self.switch_storage(source.as_ref(), &errors).await;
            storage = Some(source);
          } else if storage.is_some() {
            active = false;
          } else {
            break;
          }
          continue;
        }
        next = changes.next() => next,
      };
      let (event, inserted) = match change {
        None => break,
        Some(Err(StreamError::Lagged { missed })) => {
          let _ = errors.clone().on_next(PersistenceError::Lagged { missed });
          continue;
        }
        Some(Ok(StoreChange::Remove(event))) => {
          self.written.pop(&event.id);
          continue;
        }
        Some(Ok(StoreChange::Insert(event))) => (event, true),
        Some(Ok(StoreChange::Update(event))) => (event, false),
      };
      if let Some(current) = storage.as_ref() {
        self.apply(current.as_ref(), event, inserted, &errors).await;
      } else {
        // While waiting for the first storage, combineLatest remembers only
        // the most recent event from each independent source.
        let _ = self.track(&event, inserted);
      }
    }
    errors.on_termination(Termination::Completed);
  }
}

fn start(
  store: &EventStore,
  storage: ContentStorage,
  fallback: Option<Fallback>,
) -> EncryptedContentPersistence {
  // Subscribe before spawning so a caller's next insert cannot outrun the worker.
  let changes = rx::primed(store.changes());
  let sources = rx::primed(match storage {
    ContentStorage::Fixed(cache) => rx::latest(rx::of(cache)),
    ContentStorage::Observable(source) => rx::latest(source),
  });
  let errors = Subject::shared();
  // A bounded deduplicator can repeat an old idempotent write after eviction.
  let worker = Persistence {
    store: store.clone(),
    fallback,
    latest: Latest::default(),
    written: LruCache::new(NonZeroUsize::new(4096).expect("positive capacity")),
  };
  let task = tokio::spawn(worker.run(changes, sources, errors.clone()));
  EncryptedContentPersistence {
    errors: errors.into_cloneable_boxed(),
    task,
  }
}

pub fn persist_encrypted_content(
  store: &EventStore,
  storage: impl Into<ContentStorage>,
) -> EncryptedContentPersistence {
  start(store, storage.into(), None)
}
pub fn persist_encrypted_content_with_fallback<F, Fut>(
  store: &EventStore,
  storage: impl Into<ContentStorage>,
  fallback: F,
) -> EncryptedContentPersistence
where
  F: Fn(Event) -> Fut + Send + Sync + 'static,
  Fut: Future<Output = Result<Option<String>, ContentError>> + Send + 'static,
{
  start(
    store,
    storage.into(),
    Some(Box::new(move |event| Box::pin(fallback(event)))),
  )
}
#[cfg(test)]
mod tests {
  use super::super::{
    event, get_gift_wrap_rumor,
    gift_wrap::fixtures::{gift_for, rumor},
    is_gift_wrap_unlocked, unlock_gift_wrap,
  };
  use super::*;
  use crate::{
    helpers::{get_encrypted_content, lock_encrypted_content, set_encrypted_content_cache},
    rx::BehaviorSubject,
    signers::PrivateKeySigner,
    store::EventStoreOptions,
    streams::Capacity,
  };
  use async_trait::async_trait;
  use futures_util::FutureExt;
  use parking_lot::Mutex;
  use std::{
    collections::HashMap,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
  };
  use tokio::time::timeout;

  #[derive(Default)]
  struct MemoryCache {
    values: Mutex<HashMap<String, String>>,
    read_gate: Mutex<Option<Arc<tokio::sync::Notify>>>,
    reads: AtomicUsize,
    writes: AtomicUsize,
  }
  #[async_trait]
  impl EncryptedContentCache for MemoryCache {
    async fn get_item(&self, key: &str) -> Result<Option<String>, ContentError> {
      self.reads.fetch_add(1, Ordering::SeqCst);
      if key.starts_with("error") {
        return Err(ContentError::Storage("offline".into()));
      }
      let value = self.values.lock().get(key).cloned();
      let gate = self.read_gate.lock().take();
      if let Some(gate) = gate {
        gate.notified().await;
      }
      Ok(value)
    }
    async fn set_item(&self, key: &str, value: &str) -> Result<(), ContentError> {
      self.writes.fetch_add(1, Ordering::SeqCst);
      if key.starts_with("error") {
        return Err(ContentError::Storage("readonly".into()));
      }
      self.values.lock().insert(key.into(), value.into());
      Ok(())
    }
  }

  fn encrypted(id: &str) -> Event {
    Event {
      id: id.into(),
      content: "ciphertext".into(),
      ..event(4, &[])
    }
  }
  async fn until(ready: impl Fn() -> bool) {
    timeout(Duration::from_secs(3), async {
      while !ready() {
        tokio::task::yield_now().await
      }
    })
    .await
    .expect("persistence activity");
  }

  #[tokio::test]
  async fn persistence_restores_before_fallback_and_distinguishes_empty_plaintext_from_a_miss() {
    let store = EventStore::unverified();
    let cache = Arc::<MemoryCache>::default();
    cache.values.lock().insert("old".into(), "".into());
    let persistence =
      persist_encrypted_content_with_fallback(&store, cache.clone(), |event| async move {
        assert_eq!(event.id, "new");
        Ok(Some("fallback".into()))
      });
    let mut changes = rx::primed(store.changes());
    store.add(encrypted("old")).unwrap();
    assert_eq!(
      timeout(Duration::from_secs(3), changes.next())
        .await
        .unwrap(),
      Some(Ok(StoreChange::Insert(encrypted("old"))))
    );
    until(|| {
      store
        .get_cached_event("old")
        .is_some_and(|e| is_encrypted_content_unlocked(&e))
    })
    .await;
    assert_eq!(
      timeout(Duration::from_secs(3), changes.next())
        .await
        .unwrap(),
      Some(Ok(StoreChange::Update(encrypted("old"))))
    );
    let restored = store.get_cached_event("old").unwrap();
    assert_eq!(get_encrypted_content(&restored), Some(""));
    assert!(is_encrypted_content_from_cache(&restored));
    store.add(encrypted("new")).unwrap();
    until(|| cache.writes.load(Ordering::SeqCst) == 1).await;
    let fallback = store.get_cached_event("new").unwrap();
    assert_eq!(get_encrypted_content(&fallback), Some("fallback"));
    assert!(!is_encrypted_content_from_cache(&fallback));
    assert_eq!(cache.values.lock()["new"], "fallback");
    assert_eq!(cache.reads.load(Ordering::SeqCst), 2);
    persistence.dispose();
    store.add(encrypted("later")).unwrap();
    tokio::task::yield_now().await;
    assert_eq!(cache.reads.load(Ordering::SeqCst), 2);
  }

  #[tokio::test]
  async fn persistence_writes_fresh_unlocks_once_and_observes_storage_changes() {
    let store = EventStore::unverified();
    let primary = Arc::<MemoryCache>::default();
    let secondary = Arc::<MemoryCache>::default();
    let storage = BehaviorSubject::<SharedContentCache>::shared(primary.clone());
    store.add(encrypted("fresh")).unwrap();
    let subscription = persist_encrypted_content(&store, storage.clone().into_cloneable_boxed());
    let mut message = store.get_cached_event("fresh").unwrap();
    set_encrypted_content_cache(&mut message, String::new());
    until(|| primary.writes.load(Ordering::SeqCst) == 1).await;
    assert_eq!(primary.values.lock()["fresh"], "");
    notify_event_update(&message);
    store.add(encrypted("missing")).unwrap();
    until(|| primary.reads.load(Ordering::SeqCst) == 1).await;
    assert_eq!(primary.writes.load(Ordering::SeqCst), 1);
    secondary
      .values
      .lock()
      .insert("missing".into(), "restored".into());
    let _ = storage.clone().on_next(secondary.clone());
    // Both branches must replay on a storage change without an event update.
    until(|| secondary.writes.load(Ordering::SeqCst) == 1).await;
    assert_eq!(secondary.reads.load(Ordering::SeqCst), 1);
    assert_eq!(
      get_encrypted_content(&store.get_cached_event("missing").unwrap()),
      Some("restored")
    );
    assert_eq!(secondary.values.lock()["fresh"], "");
    store.remove("fresh");
    store.add(encrypted("fresh")).unwrap();
    until(|| {
      store
        .get_cached_event("fresh")
        .is_some_and(|e| is_encrypted_content_from_cache(&e))
    })
    .await;
    store.dispose();
    until(|| subscription.task.is_finished()).await;
  }

  #[tokio::test]
  async fn persistence_exposes_lag_and_storage_errors_without_stopping_further_changes() {
    let store = EventStore::with_options(EventStoreOptions {
      verify_event: None,
      change_capacity: Capacity::new(1).unwrap(),
      ..Default::default()
    });
    let cache = Arc::<MemoryCache>::default();
    let storage: SharedContentCache = cache.clone();
    let subscription = persist_encrypted_content(&store, storage);
    let mut errors = rx::primed(rx::bounded(
      subscription.errors(),
      Capacity::new(4).unwrap(),
    ));
    store.add(encrypted("missed")).unwrap();
    store.add(encrypted("error")).unwrap();
    let next = timeout(Duration::from_secs(3), errors.next())
      .await
      .unwrap()
      .unwrap()
      .unwrap();
    assert_eq!(next, PersistenceError::Lagged { missed: 1 });
    let next = timeout(Duration::from_secs(3), errors.next())
      .await
      .unwrap()
      .unwrap()
      .unwrap();
    assert_eq!(
      next,
      PersistenceError::Event {
        id: "error".into(),
        error: ContentError::Storage("offline".into())
      }
    );
    cache.values.lock().insert("after".into(), "data".into());
    store.add(encrypted("after")).unwrap();
    until(|| {
      store
        .get_cached_event("after")
        .is_some_and(|e| is_encrypted_content_from_cache(&e))
    })
    .await;
    store.dispose();
    until(|| subscription.task.is_finished()).await;
  }

  #[tokio::test]
  async fn persistence_stores_both_envelopes_and_reconstructs_verified_gift_links() {
    let sender = PrivateKeySigner::new();
    let recipient = PrivateKeySigner::new();
    let original = rumor(&sender);
    let (mut gift, seal) = gift_for(&sender, &recipient, &original).await;
    let wire = gift.clone().into_event();
    unlock_gift_wrap(&mut gift, &recipient).await.unwrap();
    let cache = Arc::<MemoryCache>::default();
    let store = EventStore::unverified();
    let storage = BehaviorSubject::<SharedContentCache>::shared(cache.clone());
    let subscription = persist_encrypted_content(&store, storage.clone().into_cloneable_boxed());
    store.add_cached(gift).unwrap();
    until(|| cache.values.lock().len() == 2).await;
    assert!(cache.values.lock().contains_key(&wire.id));
    assert!(cache.values.lock().contains_key(&seal.id));
    let replacement = Arc::<MemoryCache>::default();
    let _ = storage.clone().on_next(replacement.clone());
    until(|| replacement.values.lock().len() == 2).await;
    assert_eq!(*cache.values.lock(), *replacement.values.lock());
    assert_eq!(replacement.writes.load(Ordering::SeqCst), 2);
    subscription.dispose();
    let restored = EventStore::unverified();
    let subscription = persist_encrypted_content(&restored, cache.clone());
    restored.add(wire.clone()).unwrap();
    until(|| {
      restored
        .get_cached_event(&wire.id)
        .as_ref()
        .is_some_and(is_gift_wrap_unlocked)
    })
    .await;
    let gift = restored.get_cached_event(&wire.id).unwrap();
    assert_eq!(get_gift_wrap_rumor(&gift).unwrap(), Event::from(original));
    assert!(is_encrypted_content_from_cache(&gift));
    assert!(is_encrypted_content_from_cache(
      &get_gift_wrap_seal(&gift).unwrap()
    ));
    assert_eq!(cache.writes.load(Ordering::SeqCst), 2);
    subscription.dispose();
  }

  #[tokio::test]
  async fn an_empty_storage_stream_completes_the_subscription() {
    let store = EventStore::unverified();
    let active = persist_encrypted_content(&store, rx::empty::<SharedContentCache>());
    until(|| active.task.is_finished()).await;
  }

  #[tokio::test]
  async fn a_delayed_cache_replays_pending_changes_when_the_first_storage_arrives() {
    let store = EventStore::unverified();
    let cache = Arc::<MemoryCache>::default();
    cache.values.lock().insert("pending".into(), "data".into());
    let mut storage = Subject::<SharedContentCache>::shared();
    let persistence = persist_encrypted_content(&store, storage.clone().into_cloneable_boxed());
    store.add(encrypted("pending")).unwrap();
    tokio::task::yield_now().await;
    assert_eq!(cache.reads.load(Ordering::SeqCst), 0);
    let _ = storage.on_next(cache.clone());
    until(|| {
      store
        .get_cached_event("pending")
        .is_some_and(|e| is_encrypted_content_from_cache(&e))
    })
    .await;
    assert_eq!(cache.reads.load(Ordering::SeqCst), 1);
    persistence.dispose();
  }

  #[tokio::test]
  async fn a_delayed_storage_combines_only_the_latest_lookup_and_latest_unlocked_event() {
    let store = EventStore::unverified();
    let cache = Arc::<MemoryCache>::default();
    cache.values.lock().insert("c".into(), "older".into());
    cache.values.lock().insert("d".into(), "restored".into());
    let mut storage = Subject::<SharedContentCache>::shared();
    let mut task = Box::pin(worker(&store, None).run(
      rx::primed(store.changes()),
      rx::primed(rx::latest(storage.clone().into_cloneable_boxed())),
      Subject::shared(),
    ));
    for (id, value) in [("a", "alpha"), ("b", "beta")] {
      let mut unlocked = CachedEvent::new(encrypted(id));
      set_encrypted_content_cache(&mut unlocked, value.into());
      store.add_cached(unlocked).unwrap();
    }
    store.add(encrypted("c")).unwrap();
    store.add(encrypted("d")).unwrap();
    // Poll to quiescence before emitting storage. The TS observable trace
    // performs get("d") and set("b", "beta") exactly once.
    assert!(task.as_mut().now_or_never().is_none());
    let _ = storage.on_next(cache.clone());
    assert!(task.as_mut().now_or_never().is_none());
    assert_eq!(cache.reads.load(Ordering::SeqCst), 1);
    assert_eq!(cache.writes.load(Ordering::SeqCst), 1);
    assert_eq!(cache.values.lock()["b"], "beta");
    assert!(!cache.values.lock().contains_key("a"));
    assert_eq!(
      get_encrypted_content(&store.get_cached_event("c").unwrap()),
      None
    );
    assert_eq!(
      get_encrypted_content(&store.get_cached_event("d").unwrap()),
      Some("restored")
    );
    store.dispose();
    task.await;
  }

  fn worker(store: &EventStore, fallback: Option<Fallback>) -> Persistence {
    Persistence {
      store: store.clone(),
      fallback,
      latest: Latest::default(),
      written: LruCache::new(NonZeroUsize::new(2).unwrap()),
    }
  }

  #[tokio::test]
  async fn persistence_does_not_replace_a_fresh_manual_unlock_when_a_slow_read_finishes() {
    let store = EventStore::unverified();
    let cache = MemoryCache::default();
    let gate = Arc::<tokio::sync::Notify>::default();
    cache
      .values
      .lock()
      .insert("slow".into(), "old plaintext".into());
    *cache.read_gate.lock() = Some(gate.clone());
    let wire = encrypted("slow");
    store.add(wire.clone()).unwrap();
    let mut worker = worker(&store, None);
    let mut pending = Box::pin(worker.sync(&cache, &wire, true));
    assert!(pending.as_mut().now_or_never().is_none());
    assert_eq!(cache.reads.load(Ordering::SeqCst), 1);
    let mut fresh = store.get_cached_event("slow").unwrap();
    set_encrypted_content_cache(&mut fresh, "new plaintext".into());
    gate.notify_one();
    pending.await.unwrap();
    let latest = store.get_cached_event("slow").unwrap();
    assert_eq!(get_encrypted_content(&latest), Some("new plaintext"));
    assert!(!is_encrypted_content_from_cache(&latest));
    worker.sync(&cache, &wire, false).await.unwrap();
    assert_eq!(cache.values.lock()["slow"], "new plaintext");
  }

  #[tokio::test]
  async fn storage_switching_never_replays_an_evicted_event_or_a_locked_metadata_update() {
    let store = EventStore::unverified();
    let cache = MemoryCache::default();
    let mut sync = worker(&store, None);
    let removed = encrypted("removed");
    store.add(removed.clone()).unwrap();
    sync.sync(&cache, &removed, false).await.unwrap();
    assert_eq!(cache.reads.load(Ordering::SeqCst), 0);
    sync.sync(&cache, &removed, true).await.unwrap();
    assert_eq!(cache.reads.load(Ordering::SeqCst), 1);
    store.remove(&removed.id);
    let replacement = MemoryCache::default();
    sync.switch_storage(&replacement, &Subject::shared()).await;
    assert_eq!(replacement.reads.load(Ordering::SeqCst), 0);
  }

  #[tokio::test]
  async fn persistence_ignores_removed_events_and_stale_or_unverifiable_seal_lookups() {
    let store = EventStore::unverified();
    let cache = MemoryCache::default();
    let mut sync = worker(&store, None);
    sync.sync(&cache, &event(1, &[]), true).await.unwrap();
    sync
      .sync(&cache, &encrypted("missing"), true)
      .await
      .unwrap();
    let mut invalid = CachedEvent::new(event(1059, &[]));
    set_encrypted_content_cache(&mut invalid, "invalid".into());
    store.add_cached(invalid.clone()).unwrap();
    sync.sync(&cache, &invalid, true).await.unwrap();
    assert_eq!(cache.reads.load(Ordering::SeqCst), 0);

    let mut unwritable = CachedEvent::new(encrypted("error-write"));
    set_encrypted_content_cache(&mut unwritable, "unlocked".into());
    store.add_cached(unwritable.clone()).unwrap();
    assert_eq!(
      sync.sync(&cache, &unwritable, false).await,
      Err(ContentError::Storage("readonly".into()))
    );
    assert!(!sync.written.contains(&unwritable.id));

    let sender = PrivateKeySigner::new();
    let recipient = PrivateKeySigner::new();
    let original = rumor(&sender);
    let (mut gift, seal) = gift_for(&sender, &recipient, &original).await;
    set_encrypted_content_cache(&mut gift, serde_json::to_string(&seal).unwrap());
    store.add_cached(gift.clone()).unwrap();
    sync.sync(&cache, &gift, false).await.unwrap();
    assert_eq!(cache.reads.load(Ordering::SeqCst), 1);
    cache
      .values
      .lock()
      .insert(seal.id.clone(), "invalid".into());
    assert_eq!(
      sync.sync(&cache, &gift, false).await,
      Err(ContentError::Malformed)
    );
    cache.values.lock().remove(&seal.id);
    let mut failing = worker(
      &store,
      Some(Box::new(|_| {
        Box::pin(async { Err(ContentError::Unsupported) })
      })),
    );
    assert_eq!(
      failing.sync(&cache, &gift, false).await,
      Err(ContentError::Unsupported)
    );
    for removed in [false, true] {
      let current = store.clone();
      let id = gift.id.clone();
      let mut sync = worker(
        &store,
        Some(Box::new(move |_| {
          if removed {
            current.remove(&id);
          } else {
            lock_encrypted_content(&mut current.get_cached_event(&id).unwrap());
          }
          Box::pin(async { Ok(Some("stale".into())) })
        })),
      );
      store.update_cached_event(gift.clone());
      sync.sync(&cache, &gift, false).await.unwrap();
      assert!(
        !store
          .get_cached_event(&gift.id)
          .as_ref()
          .is_some_and(is_gift_wrap_unlocked)
      );
    }
  }

  #[tokio::test]
  async fn direct_cache_helpers_and_store_persistence_share_keys_even_for_empty_content() {
    // Both names must resolve to the same function item, including the
    // opaque async return type. A wrapper with the same signature fails.
    fn same_function<T>(_: T, _: T) {
      assert_eq!(size_of::<T>(), 0);
    }
    same_function(
      crate::common::helpers::is_encrypted_content_from_cache,
      crate::helpers::is_encrypted_content_from_cache,
    );
    same_function(
      crate::common::helpers::mark_encrypted_content_from_cache,
      crate::helpers::mark_encrypted_content_from_cache,
    );
    same_function(
      crate::common::helpers::restore_encrypted_content,
      crate::helpers::restore_encrypted_content,
    );
    same_function(
      crate::common::helpers::save_encrypted_content,
      crate::helpers::save_encrypted_content,
    );
    assert_eq!(
      crate::common::helpers::ENCRYPTED_CONTENT_FROM_CACHE_SYMBOL,
      crate::helpers::ENCRYPTED_CONTENT_FROM_CACHE_SYMBOL
    );
    let cache = Arc::<MemoryCache>::default();
    let store = EventStore::unverified();
    let mut message = CachedEvent::new(encrypted("from-direct-read"));
    let attempts = AtomicUsize::new(0);
    let decrypt = |_: &Event| {
      attempts.fetch_add(1, Ordering::SeqCst);
      async { Ok(String::new()) }
    };
    assert_eq!(
      restore_encrypted_content(&mut message, cache.as_ref())
        .await
        .unwrap(),
      None
    );
    assert_eq!(
      get_or_decrypt_encrypted_content(&mut message, cache.as_ref(), decrypt)
        .await
        .unwrap(),
      ""
    );
    assert!(!is_encrypted_content_from_cache(&message));
    assert!(
      save_encrypted_content(&message, cache.as_ref())
        .await
        .unwrap()
    );
    let mut duplicate = CachedEvent::new(message.as_ref().clone());
    assert_eq!(
      restore_encrypted_content(&mut duplicate, cache.as_ref())
        .await
        .unwrap(),
      Some("")
    );
    assert!(
      duplicate
        .cache()
        .contains(ENCRYPTED_CONTENT_FROM_CACHE_SYMBOL)
    );
    let restored = [
      crate::common::helpers::get_or_decrypt_encrypted_content(
        &mut duplicate,
        cache.as_ref(),
        decrypt,
      ),
      crate::helpers::get_or_decrypt_encrypted_content(&mut message, cache.as_ref(), decrypt),
    ];
    for read in restored {
      assert_eq!(read.await.unwrap(), "");
    }
    let persistence = persist_encrypted_content(&store, cache.clone());
    store.add(duplicate.into_event()).unwrap();
    until(|| {
      store
        .get_cached_event("from-direct-read")
        .is_some_and(|e| is_encrypted_content_from_cache(&e))
    })
    .await;
    let mut from_store = store.get_cached_event("from-direct-read").unwrap();
    assert_eq!(
      crate::helpers::get_or_decrypt_encrypted_content(&mut from_store, cache.as_ref(), decrypt)
        .await
        .unwrap(),
      ""
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    persistence.dispose();
  }
}
