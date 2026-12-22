use super::*;

struct ApprovedOnly(DeleteManager);

impl DeleteManagerBackend for ApprovedOnly {
  fn deleted(&self) -> Rx<DeleteEventNotification> {
    self.0.deleted()
  }
  fn add(&self, event: &Event) -> Vec<DeleteEventNotification> {
    if event.content == "approved" {
      self.0.add(event)
    } else {
      Vec::new()
    }
  }
  fn check(&self, event: &Event) -> bool {
    self.0.check(event)
  }
}

#[test]
fn injected_delete_manager_can_reject_requests_without_losing_durable_rows() {
  let manager = DeleteManager::with_backend(ApprovedOnly(DeleteManager::default()));
  let db = FakeDatabase::default();
  let store = EventStore::with_database(
    EventStoreOptions {
      delete_manager: Some(manager.clone()),
      ..trusted()
    },
    db.clone(),
  )
  .unwrap();
  store.add(note(1));
  let request = deletion(2, vec![tag("e", &note(1).id)]);
  store.add(request.clone());
  assert_eq!(store.get_event(&note(1).id), Some(note(1)));
  let approved = Event {
    content: "approved".into(),
    ..request
  };
  store.add(approved);
  assert!(!store.has_event(&note(1).id));
  assert!(manager.check(&note(1)));
  assert_eq!(manager.filter(&[note(1), note(2)]), [note(2)]);
  assert_eq!(db.data.lock().size(), 0);
}

#[async_trait::async_trait]
impl AsyncDeleteManagerBackend for ApprovedOnly {
  fn deleted(&self) -> Rx<DeleteEventNotification> {
    self.0.deleted()
  }
  async fn add(&self, event: &Event) -> Vec<DeleteEventNotification> {
    DeleteManagerBackend::add(self, event)
  }
  async fn check(&self, event: &Event) -> bool {
    self.0.check(event)
  }
}

#[tokio::test(start_paused = true)]
async fn asynchronous_manager_reconciles_a_lagged_burst_and_blocks_deleted_replays() {
  let db = FakeDatabase::seeded(&[note(1), note(2), note(3), note(4), note(5)]);
  let manager = AsyncDeleteManager::with_backend(ApprovedOnly(DeleteManager::default()));
  let store = AsyncEventStore::with_database_and_delete_manager(
    EventStoreOptions {
      change_capacity: Capacity::new(1).unwrap(),
      ..trusted()
    },
    db.clone(),
    manager.clone(),
  )
  .await
  .unwrap();
  let mut changes = store.changes();
  assert!(changes.next().now_or_never().is_none());
  for i in 1..=4 {
    manager
      .add(&Event {
        content: "approved".into(),
        ..deletion(9 + i, vec![tag("e", &note(i).id)])
      })
      .await;
  }
  let first = tokio::time::timeout(Duration::from_secs(2), changes.next())
    .await
    .unwrap()
    .unwrap();
  assert!(matches!(first, Err(StreamError::Lagged { missed: 3 })));
  assert_eq!(
    db.data.lock().get_by_filters(&[Filter::default()]),
    [note(5)]
  );
  assert_eq!(manager.filter(&[note(2), note(5)]).await, [note(5)]);
  assert_eq!(store.add(note(1)).await.unwrap(), Some(note(1)));
  assert!(!store.update(note(1)).await.unwrap());
  assert!(
    !store
      .update(deletion(7, vec![tag("e", &note(5).id)]))
      .await
      .unwrap()
  );
  assert!(!store.has_event(&note(1).id).await.unwrap());
  assert_eq!(store.add(note(6)).await.unwrap(), Some(note(6)));
  let rejected = deletion(20, vec![tag("e", &note(5).id)]);
  store.add(rejected.clone()).await.unwrap();
  assert!(store.has_event(&note(5).id).await.unwrap());
  let mut removed = rx::bounded(store.removals(), Capacity::new(2).unwrap());
  assert!(removed.next().now_or_never().is_none());
  store
    .add(Event {
      content: "approved".into(),
      ..rejected
    })
    .await
    .unwrap();
  assert_eq!(
    tokio::time::timeout(Duration::from_secs(2), removed.next())
      .await
      .unwrap()
      .unwrap()
      .unwrap(),
    note(5)
  );
  assert!(!store.has_event(&note(5).id).await.unwrap());
}

#[tokio::test(start_paused = true)]
async fn unrelated_delete_burst_reconciles_without_writes_or_notifications() {
  let db = FakeDatabase::seeded(&[note(1)]);
  let manager = AsyncDeleteManager::with_backend(ApprovedOnly(DeleteManager::default()));
  let store = AsyncEventStore::with_database_and_delete_manager(
    EventStoreOptions {
      change_capacity: Capacity::new(1).unwrap(),
      ..trusted()
    },
    db.clone(),
    manager.clone(),
  )
  .await
  .unwrap();
  let (removals, _guard) = record(store.removals());
  db.pause_read.store(true, Ordering::Release);
  for i in 2..=4 {
    manager
      .add(&Event {
        content: "approved".into(),
        ..deletion(i + 10, vec![tag("e", &note(i).id)])
      })
      .await;
  }
  tokio::time::timeout(Duration::from_secs(2), db.admitted.notified())
    .await
    .unwrap();
  db.resume.notify_one();
  assert_eq!(
    store.get_by_filters(&[Filter::default()]).await.unwrap(),
    [note(1)]
  );
  assert_eq!(db.writes.load(Ordering::Acquire), 0);
  assert!(removals.lock().is_empty());
}

#[tokio::test(start_paused = true)]
async fn asynchronous_manager_reports_failed_lag_reconciliation_without_removing_rows() {
  for fail_read in [true, false] {
    let db = FakeDatabase::seeded(&[note(1), note(2), note(3)]);
    let manager = AsyncDeleteManager::with_backend(ApprovedOnly(DeleteManager::default()));
    let store = AsyncEventStore::with_database_and_delete_manager(
      EventStoreOptions {
        change_capacity: Capacity::new(1).unwrap(),
        ..trusted()
      },
      db.clone(),
      manager.clone(),
    )
    .await
    .unwrap();
    let mut errors = rx::bounded(store.errors(), Capacity::new(4).unwrap());
    assert!(errors.next().now_or_never().is_none());
    db.fail_reads.store(fail_read, Ordering::Release);
    db.fail_writes.store(!fail_read, Ordering::Release);
    for i in 1..=3 {
      manager
        .add(&Event {
          content: "approved".into(),
          ..deletion(9 + i, vec![tag("e", &note(i).id)])
        })
        .await;
    }
    let first = tokio::time::timeout(Duration::from_secs(2), errors.next())
      .await
      .unwrap()
      .unwrap()
      .unwrap();
    let expected = if fail_read {
      "read failed"
    } else {
      "write failed"
    };
    assert!(first.to_string().contains(expected), "{first}");
    assert_eq!(db.data.lock().size(), 3);
  }
}

#[tokio::test(start_paused = true)]
async fn pruning_does_not_cancel_expiration_or_announce_a_persistent_removal_early() {
  let now = Arc::new(AtomicU64::new(100));
  let options = || {
    let clock = now.clone();
    EventStoreOptions {
      expiration_manager: Some(ExpirationManager::with_clock(move || {
        clock.load(Ordering::Acquire)
      })),
      ..trusted()
    }
  };
  let db = FakeDatabase::default();
  let synchronous = EventStore::with_database(options(), db.clone()).unwrap();
  let (removed, _guard) = record(synchronous.removals());
  let async_db = FakeDatabase::default();
  let asynchronous = AsyncEventStore::with_database(options(), async_db.clone())
    .await
    .unwrap();
  let mut async_removed = rx::bounded(asynchronous.removals(), Capacity::new(2).unwrap());
  assert!(async_removed.next().now_or_never().is_none());
  let event = expiring(1, 101);
  assert!(synchronous.update(event.clone()));
  assert!(asynchronous.update(event.clone()).await.unwrap());
  assert_eq!(synchronous.prune(None), 1);
  assert_eq!(asynchronous.prune(None), 1);
  assert!(removed.lock().is_empty());
  assert!(async_removed.next().now_or_never().is_none());
  assert_eq!(db.data.lock().size(), 1);
  assert_eq!(async_db.data.lock().size(), 1);
  now.store(101, Ordering::Release);
  advance(Duration::from_secs(1)).await;
  assert_eq!(
    tokio::time::timeout(Duration::from_secs(2), async_removed.next())
      .await
      .unwrap()
      .unwrap()
      .unwrap(),
    event
  );
  assert_eq!(*removed.lock(), [event]);
  assert!(db.data.lock().is_empty());
  assert!(async_db.data.lock().is_empty());
}

#[tokio::test]
async fn custom_delete_policy_on_async_rumors_preserves_hash_checks() {
  let manager = AsyncDeleteManager::with_backend(ApprovedOnly(DeleteManager::default()));
  let db = FakeDatabase::default();
  let store =
    AsyncRumorStore::with_database_and_delete_manager(trusted(), db.clone(), manager.clone())
      .await
      .unwrap();
  let event = rumor(note(1));
  assert_eq!(store.add(note(1)).await.unwrap(), None);
  assert_eq!(store.add(event.clone()).await.unwrap(), Some(event.clone()));
  let rejected = rumor(deletion(2, vec![tag("e", &event.id)]));
  store.add(rejected.clone()).await.unwrap();
  assert!(!manager.check(&event).await);
  assert!(store.has_event(&event.id).await.unwrap());
  let approved = rumor(Event {
    content: "approved".into(),
    ..rejected
  });
  let mut removed = rx::bounded(store.removals(), Capacity::new(1).unwrap());
  assert!(removed.next().now_or_never().is_none());
  store.add(approved).await.unwrap();
  assert_eq!(
    tokio::time::timeout(Duration::from_secs(2), removed.next())
      .await
      .unwrap()
      .unwrap()
      .unwrap(),
    event
  );
  assert_eq!(db.data.lock().size(), 0);
}

struct ManualExpiration {
  ids: Subject<String>,
  tracking: Arc<Mutex<Vec<String>>>,
}

impl ExpirationManagerBackend for ManualExpiration {
  fn expired(&self) -> Rx<String> {
    self.ids.clone().into_cloneable_boxed()
  }
  fn check(&self, event: &Event) -> bool {
    event.created_at == 1
  }
  fn track(&self, event: &Event) {
    self.tracking.lock().push(event.id.clone());
  }
  fn forget(&self, id: &str) {
    self.tracking.lock().retain(|tracked| tracked != id);
  }
}

#[test]
fn custom_expiration_controls_admission_tracking_and_expiry() {
  let mut ids = Subject::shared();
  let tracking = Arc::new(Mutex::new(Vec::new()));
  let manager = ExpirationManager::with_backend(ManualExpiration {
    ids: ids.clone(),
    tracking: tracking.clone(),
  });
  let store = EventStore::with_options(EventStoreOptions {
    expiration_manager: Some(manager.clone()),
    ..trusted()
  });
  assert_eq!(store.add(note(1)), None);
  store.add(note(2));
  assert_eq!(*tracking.lock(), [note(2).id]);
  let _ = ids.on_next(note(2).id);
  assert!(!store.has_event(&note(2).id));
  assert!(tracking.lock().is_empty());
  store.dispose();
  manager.track(&note(3));
  manager.forget(&note(2).id);
  assert!(tracking.lock().is_empty());
}

#[tokio::test]
async fn shared_memory_database_retains_tie_order_and_survives_pruning_in_either_store() {
  let mut memory = EventMemory::new();
  let tied = Event {
    created_at: 1,
    ..note(2)
  };
  memory.add(note(1));
  memory.add(tied.clone());
  let db = memory.into_database();
  let filters = [Filter::default()];
  let store = EventStore::with_database(trusted(), db.clone()).unwrap();
  assert_eq!(store.get_sync_pairs(&filters).len(), 2);
  assert_eq!(store.size(), 0);
  assert_eq!(store.get_timeline(&filters), [tied.clone(), note(1)]);
  assert_eq!(store.prune(None), 2);
  assert_eq!(db.lock().size(), 2);
  assert_eq!(store.add(profile(3)), Some(profile(3)));
  let asynchronous = AsyncEventStore::with_database(trusted(), db.clone())
    .await
    .unwrap();
  assert_eq!(
    asynchronous.get_sync_pairs(&filters).await.unwrap().len(),
    3
  );
  assert_eq!(
    asynchronous.get_timeline(&filters).await.unwrap(),
    [profile(3), tied.clone(), note(1)]
  );
  assert_eq!(
    asynchronous.add(profile(4)).await.unwrap(),
    Some(profile(4))
  );
  assert_eq!(asynchronous.prune(None), 3);
  assert_eq!(db.lock().size(), 3);
  assert!(asynchronous.remove(&tied).await.unwrap());
  assert_eq!(db.lock().get_timeline(&filters), [profile(4), note(1)]);
  assert!(store.remove(&profile(4)));
  assert_eq!(db.lock().get_timeline(&filters), [note(1)]);
}

#[tokio::test]
async fn adapter_removal_guards_run_before_selecting_or_mutating_rows() {
  let db = FakeDatabase::seeded(&[note(1)]);
  let store = EventStore::with_database(trusted(), db.clone()).unwrap();
  let asynchronous = AsyncEventStore::with_database(trusted(), db.clone())
    .await
    .unwrap();
  db.fail_reads.store(true, Ordering::Release);
  let filters = [Filter {
    search: Some("matches".into()),
    ..Default::default()
  }];
  for error in [
    EventDatabase::remove_by_filters(&db, &filters)
      .unwrap_err()
      .to_string(),
    AsyncEventDatabase::remove_by_filters(&db, &filters)
      .await
      .unwrap_err()
      .to_string(),
    store
      .try_remove_by_filters(&filters)
      .unwrap_err()
      .to_string(),
    asynchronous
      .remove_by_filters(&filters)
      .await
      .unwrap_err()
      .to_string(),
  ] {
    assert!(error.ends_with("write selector denied"), "{error}");
  }
  assert_eq!(db.writes.load(Ordering::Acquire), 0);
  assert_eq!(db.data.lock().size(), 1);
  assert_eq!(store.size(), 0);
  assert_eq!(asynchronous.size(), 0);
}
