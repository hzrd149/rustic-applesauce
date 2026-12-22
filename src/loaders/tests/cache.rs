use super::*;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy)]
enum Key {
  Id,
  Address,
}

impl Key {
  fn input(self, key: &str) -> LoadablePointer {
    match self {
      Key::Id => LoadableEventPointer::from(key).into(),
      Key::Address => address(30078, "alice", Some(key)).into(),
    }
  }

  fn value(self, key: &str) -> Event {
    match self {
      Key::Id => event(key, 1),
      Key::Address => addressed(&address(30078, "alice", Some(key)), key, 1),
    }
  }
}

struct Branches {
  loader: UnifiedEventLoader,
  cache: Subject<CacheEmission, LoaderError>,
  relay: Subject<Event, LoaderError>,
  signal: CancellationToken,
  lookups: Arc<Mutex<Vec<Filter>>>,
  closed: Arc<AtomicUsize>,
}

fn tracked<T: Clone + Send + 'static>(
  source: &Subject<T, LoaderError>,
  closed: &Arc<AtomicUsize>,
) -> Load<T> {
  let closed = closed.clone();
  source
    .clone()
    .do_finally(move || {
      closed.fetch_add(1, Ordering::SeqCst);
    })
    .into_cloneable_boxed()
}

impl Branches {
  fn new(timeout: Duration) -> Self {
    let cache = Subject::shared();
    let relay = Subject::shared();
    let signal = CancellationToken::new();
    let closed = Arc::<AtomicUsize>::default();
    let lookups = Arc::new(Mutex::new(Vec::new()));
    let record = lookups.clone();
    let cached = tracked(&cache, &closed);
    let primary = tracked(&relay, &closed);
    let loader = create_unified_event_loader(
      move |_, filters: Vec<Filter>| {
        record.lock().extend(filters);
        primary.clone()
      },
      UnifiedEventLoaderOptions {
        batch: BatchLoaderOptions {
          buffer_time: Duration::from_millis(10),
          max_concurrent_batches: 1,
          signal: signal.clone(),
          ..Default::default()
        },
        stage_timeout: timeout,
        cache_request: Some(Arc::new(move |_| cached.clone())),
        extra_relays: vec!["wss://extra.test/".to_owned()].into(),
        ..Default::default()
      },
    );
    Self {
      loader,
      cache,
      relay,
      signal,
      lookups,
      closed,
    }
  }

  fn open(&self, key: Key, name: &str) -> LoadStream<Event> {
    open(self.loader.load(key.input(name)))
  }

  async fn flush(&self) {
    settle().await;
    advance(Duration::from_millis(10)).await;
    settle().await;
  }

  async fn release(&mut self) {
    let _ = self.cache.on_next(CacheEmission::Release);
    settle().await;
  }

  fn cached(&mut self, value: Event) {
    let _ = self.cache.on_next(CacheEmission::Event(value));
  }

  fn loaded(&mut self, value: Event) {
    let _ = self.relay.on_next(value);
  }

  async fn done(&self, count: usize) {
    settle().await;
    assert_eq!(self.closed.load(Ordering::SeqCst), count);
  }
}

const KEYS: [Key; 2] = [Key::Id, Key::Address];

#[tokio::test(start_paused = true)]
async fn blocking_cache_hits_release_only_the_remaining_ids_or_coordinates() {
  for key in KEYS {
    for explicit in [true, false] {
      let mut branches = Branches::new(Duration::from_secs(2));
      let mut first = branches.open(key, "cached");
      let mut second = branches.open(key, "missing");
      branches.flush().await;
      branches.cached(key.value("cached"));
      assert_eq!(first.next().await, Some(Ok(key.value("cached"))));
      assert!(branches.lookups.lock().is_empty());
      if explicit {
        branches.release().await;
      } else {
        branches
          .cache
          .clone()
          .on_termination(Termination::Completed);
        settle().await;
      }
      let filters = branches.lookups.lock().clone();
      assert_eq!(filters.len(), 1);
      assert!(filters[0].matches(&key.value("missing")));
      assert!(!filters[0].matches(&key.value("cached")));
      branches.loaded(key.value("missing"));
      branches
        .relay
        .clone()
        .on_termination(Termination::Completed);
      assert_eq!(first.next().await, None);
      assert_eq!(second.next().await, Some(Ok(key.value("missing"))));
      assert_eq!(second.next().await, None);
      branches.done(2).await;
    }

    let mut branches = Branches::new(Duration::from_secs(2));
    let mut first = branches.open(key, "only");
    branches.flush().await;
    branches.cached(key.value("only"));
    branches.release().await;
    assert_eq!(first.next().await, Some(Ok(key.value("only"))));
    assert_eq!(first.next().await, None);
    assert!(branches.lookups.lock().is_empty());
    branches.done(1).await;
  }
}

#[tokio::test(start_paused = true)]
async fn mixed_results_retire_the_optional_cache_and_advance_a_waiting_batch_in_either_order() {
  for key in KEYS {
    for early in [true, false] {
      let mut branches = Branches::new(Duration::from_secs(2));
      let mut first = branches.open(key, "a");
      let mut second = branches.open(key, "b");
      branches.flush().await;
      branches.release().await;
      let mut queued = branches.open(key, "c");
      branches.flush().await;
      branches.loaded(key.value("a"));
      assert_eq!(first.next().await, Some(Ok(key.value("a"))));
      if early {
        branches.cached(key.value("b"));
        settle().await;
      }
      branches
        .relay
        .clone()
        .on_termination(Termination::Completed);
      settle().await;
      if !early {
        branches.cached(key.value("b"));
      }
      assert_eq!(second.next().await, Some(Ok(key.value("b"))));
      assert_eq!(first.next().await, None);
      assert_eq!(second.next().await, None);
      // The relay completed a partial response, so its independent capped
      // request sequence makes one final attempt for the second target.
      branches.done(3).await;
      assert_eq!(branches.lookups.lock().len(), 2);
      assert!(branches.lookups.lock()[1].matches(&key.value("b")));
      branches.release().await;
      branches.cached(key.value("c"));
      assert_eq!(queued.next().await, Some(Ok(key.value("c"))));
      assert_eq!(queued.next().await, None);
      assert_eq!(branches.lookups.lock().len(), 3);
      assert!(branches.lookups.lock()[2].matches(&key.value("c")));
      branches.done(5).await;
    }
  }
}

#[tokio::test(start_paused = true)]
async fn a_late_cache_hit_keeps_primary_running_for_changes_but_deduplicates_same_versions() {
  for key in KEYS {
    let mut branches = Branches::new(Duration::from_secs(2));
    let mut first = branches.open(key, "old");
    branches.flush().await;
    branches.release().await;
    branches.release().await;
    branches.cached(key.value("old"));
    assert_eq!(first.next().await, Some(Ok(key.value("old"))));
    assert!(futures_util::FutureExt::now_or_never(first.next()).is_none());
    assert_eq!(branches.lookups.lock().len(), 1);
    branches.loaded(key.value("old"));
    if matches!(key, Key::Address) {
      let newer = Event {
        id: "new".into(),
        created_at: 2,
        ..key.value("old")
      };
      branches.loaded(newer.clone());
      assert_eq!(first.next().await, Some(Ok(newer)));
    }
    branches
      .relay
      .clone()
      .on_termination(Termination::Completed);
    assert_eq!(first.next().await, None);
    branches.done(2).await;
  }
}

#[tokio::test(start_paused = true)]
async fn cache_deadline_bounds_the_blocking_phase_and_unresolved_optional_work() {
  let deadline = Duration::from_millis(100);
  for key in KEYS {
    for explicit in [false, true] {
      let mut branches = Branches::new(deadline);
      let mut input = branches.open(key, "a");
      branches.flush().await;
      assert!(branches.lookups.lock().is_empty());
      if explicit {
        branches.release().await;
        branches
          .relay
          .clone()
          .on_termination(Termination::Completed);
        settle().await;
        assert!(futures_util::FutureExt::now_or_never(input.next()).is_none());
      }
      advance(deadline).await;
      settle().await;
      assert_eq!(branches.lookups.lock().len(), 1);
      if !explicit {
        branches.loaded(key.value("a"));
        branches
          .relay
          .clone()
          .on_termination(Termination::Completed);
        assert_eq!(input.next().await, Some(Ok(key.value("a"))));
      }
      assert_eq!(input.next().await, None);
      branches.done(2).await;
    }
  }
}

#[tokio::test(start_paused = true)]
async fn optional_cache_errors_leave_primary_alive_and_aborting_cancels_both() {
  for key in KEYS {
    for abort in [false, true] {
      let mut branches = Branches::new(Duration::from_secs(2));
      let mut input = branches.open(key, "a");
      branches.flush().await;
      branches.release().await;
      assert_eq!(branches.lookups.lock().len(), 1);
      branches.done(0).await;
      if abort {
        branches.signal.cancel();
      } else {
        branches
          .cache
          .clone()
          .on_termination(Termination::Error(LoaderError::Timeout));
        settle().await;
        branches.loaded(key.value("a"));
        branches
          .relay
          .clone()
          .on_termination(Termination::Completed);
        assert_eq!(input.next().await, Some(Ok(key.value("a"))));
      }
      assert_eq!(input.next().await, None);
      branches.done(2).await;
    }
  }
}
