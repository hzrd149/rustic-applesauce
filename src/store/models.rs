use std::{
  any::{Any, TypeId},
  collections::HashMap,
  sync::{Arc, OnceLock, Weak},
  time::Duration,
};

use futures_util::StreamExt;
use parking_lot::Mutex;
use rx_rust::{
  disposable::{
    DisposableExt, callback_disposal::CallbackDisposal, dispose_on_drop::DisposeOnDrop,
  },
  observable::Observable,
  operators::creating::create::Create,
};
use tokio::{
  runtime::Handle,
  task::AbortHandle,
  time::{Instant, sleep_until},
};

use super::{
  AsyncEventStore, EventLookup, EventStore, StoreChange, StoreError, Subscription,
  TimelineConfigError, TimelineOptions, timeline::observe_timeline,
};
use crate::{
  Event, Filter,
  helpers::{AddressPointer, EventPointer, compile_filters, get_replaceable_identifier},
  rx::{self, ObservableExt, Observer, Rx, Subject, Termination},
};

pub type EventModels = EventStore;
pub type Model<T> = Arc<dyn Fn(&EventStore) -> Rx<T> + Send + Sync>;

#[derive(Clone)]
pub struct ModelConstructor<Args, T> {
  name: String,
  identity: ConstructorIdentity,
  build: Arc<dyn Fn(Args) -> Model<T> + Send + Sync>,
  key: Arc<dyn Fn(&Args) -> String + Send + Sync>,
}

impl<Args: std::fmt::Debug, T> ModelConstructor<Args, T> {
  pub fn new(
    name: impl Into<String>,
    build: impl Fn(Args) -> Model<T> + Send + Sync + 'static,
  ) -> Self {
    Self {
      name: name.into(),
      identity: ConstructorIdentity::default(),
      build: Arc::new(build),
      key: Arc::new(|args| format!("{args:?}")),
    }
  }

  pub fn with_key(mut self, key: impl Fn(&Args) -> String + Send + Sync + 'static) -> Self {
    self.key = Arc::new(key);
    self
  }

  pub fn bind(&self, args: Args) -> Model<T> {
    (self.build)(args)
  }
}

// Constructor identity is scoped to the owning Arc, so separate functions
// with the same display name never accidentally share a model.
#[derive(Clone, Default)]
struct ConstructorIdentity(Arc<()>);

impl PartialEq for ConstructorIdentity {
  fn eq(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.0, &other.0)
  }
}
impl Eq for ConstructorIdentity {}
impl std::hash::Hash for ConstructorIdentity {
  fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
    std::hash::Hash::hash(&Arc::as_ptr(&self.0), state);
  }
}

type ModelKey = (TypeId, String, Option<ConstructorIdentity>);
type Erased = dyn Any + Send + Sync;

#[derive(Default)]
struct Registry {
  entries: Mutex<HashMap<ModelKey, Weak<Erased>>>,
  ids: OnceLock<rx::KeyedRouter<Change>>,
  addresses: OnceLock<rx::KeyedRouter<Change>>,
}

#[derive(Clone)]
pub(super) enum Change {
  Insert(Event),
  Remove(Event),
}

impl Change {
  pub(super) fn event(&self) -> &Event {
    let (Self::Insert(event) | Self::Remove(event)) = self;
    event
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Projection {
  Exact,
  AnyIdentifier,
  Current,
}

// Each observer tracks its own candidate. An older replacement can be
// suppressed by distinctUntilChanged even though it became the candidate
// used by the upstream removal listener.
struct Versions {
  candidate: Option<String>,
  timestamp: Option<u64>,
}

impl Versions {
  fn next(&mut self, change: Change, identifier: Option<&str>) -> Option<Option<Event>> {
    match change {
      Change::Insert(event) => {
        if identifier.is_some_and(|id| id != get_replaceable_identifier(&event)) {
          return None;
        }
        self.candidate = Some(event.id.clone());
        if self.timestamp.is_some_and(|time| event.created_at < time) {
          return None;
        }
        self.timestamp = Some(event.created_at);
        Some(Some(event))
      }
      Change::Remove(event) => {
        if self.candidate.as_ref() != Some(&event.id) {
          return None;
        }
        self.timestamp.take().map(|_| None)
      }
    }
  }
}

impl Registry {
  fn register<T: Clone + Send + Sync + 'static>(
    &self,
    model: Arc<CachedModel<T>>,
  ) -> Arc<CachedModel<T>> {
    let mut entries = self.entries.lock();
    if let Some(other) = entries.get(&model.key).and_then(Weak::upgrade) {
      // The discarded candidate may drop a model depending on this registry.
      drop(entries);
      return other
        .downcast::<CachedModel<T>>()
        .expect("model key includes result type");
    }
    entries.insert(
      model.key.clone(),
      Arc::downgrade(&(model.clone() as Arc<Erased>)),
    );
    model
  }
}

struct Warm(AbortHandle);

impl Drop for Warm {
  fn drop(&mut self) {
    self.0.abort();
  }
}

struct Session<T> {
  id: Arc<()>,
  consumers: usize,
  replay: rx::ReplaySubject<T>,
  connection: Option<Subscription>,
  completed: bool,
  expiry: Option<Warm>,
}

struct CachedModel<T> {
  source: Rx<T>,
  destroy: rx::ReplaySubject<()>,
  active: Mutex<Option<Session<T>>>,
  key: ModelKey,
  registry: Weak<Registry>,
  keep_warm: Duration,
}

impl<T> CachedModel<T> {
  fn unregister(&self) {
    if let Some(registry) = self.registry.upgrade() {
      let mut entries = registry.entries.lock();
      // An old handle can still replay while a new model occupies this key.
      if entries
        .get(&self.key)
        .is_some_and(|entry| std::ptr::addr_eq(entry.as_ptr(), self))
      {
        entries.remove(&self.key);
      }
    }
  }
}

impl<T> Drop for CachedModel<T> {
  fn drop(&mut self) {
    self.unregister();
  }
}

impl<T: Clone + Send + Sync + 'static> CachedModel<T> {
  fn observable(self: Arc<Self>) -> Rx<T> {
    let destroy = self.destroy.clone();
    let source = Create::shared_boxed(move |observer| {
      let (id, first, replay) = {
        let mut active = self.active.lock();
        let first = active.is_none();
        let session = active.get_or_insert_with(|| Session {
          id: Arc::new(()),
          consumers: 0,
          replay: rx::ReplaySubject::shared(Some(1)),
          connection: None,
          completed: false,
          expiry: None,
        });
        // A subscriber may cancel an idle timeout, but replaying a completed
        // observable never extends the original completion deadline.
        if !session.completed {
          session.expiry = None;
          session.consumers += 1;
        }
        (session.id.clone(), first, session.replay.clone())
      };
      let listener = replay.clone().subscribe(observer);
      if first {
        let owner = Arc::downgrade(&self);
        let token = id.clone();
        let connection = self
          .source
          .clone()
          .do_after_termination(move |_| {
            if let Some(model) = owner.upgrade() {
              model.leave(&token, true);
            }
          })
          .subscribe(replay);
        // Synchronous completion may already have retired this session.
        let mut active = self.active.lock();
        if let Some(session) = active.as_mut()
          && Arc::ptr_eq(&session.id, &id)
          && !session.completed
        {
          session.connection = Some(connection.map_inner(DisposableExt::into_send_boxed));
        }
      }
      listener.preceded_by(CallbackDisposal::new(move || self.leave(&id, false)))
    })
    .into_cloneable_boxed();
    rx::take_until(source, destroy.into_cloneable_boxed())
  }

  fn leave(self: &Arc<Self>, id: &Arc<()>, completed: bool) {
    let mut active = self.active.lock();
    let Some(session) = active
      .as_mut()
      .filter(|s| Arc::ptr_eq(&s.id, id) && !s.completed)
    else {
      return;
    };
    if completed {
      self.unregister();
      session.completed = true;
    } else {
      session.consumers -= 1;
      if session.consumers != 0 {
        return;
      }
    }
    let (Ok(runtime), Some(deadline), false) = (
      Handle::try_current(),
      Instant::now().checked_add(self.keep_warm),
      self.keep_warm.is_zero(),
    ) else {
      let expired = active.take();
      self.unregister();
      drop(active);
      drop(expired);
      return;
    };

    // The timer owns a live, idle model until the next observer or expiry.
    // Once completed, only the user's held observable needs the replay.
    let idle = (!completed).then(|| self.clone());
    let owner = Arc::downgrade(self);
    let timer = runtime.spawn(async move {
      sleep_until(deadline).await;
      if let Some(model) = idle.or_else(|| owner.upgrade()) {
        model.expire(tokio::task::id());
      }
    });
    session.expiry = Some(Warm(timer.abort_handle()));
  }

  fn expire(&self, timer: tokio::task::Id) {
    let mut active = self.active.lock();
    if active
      .as_ref()
      .and_then(|s| s.expiry.as_ref())
      .is_some_and(|warm| warm.0.id() == timer)
    {
      self.unregister();
      let expired = active.take();
      drop(active);
      // Disconnect outside the lock. A source may call this model on teardown.
      drop(expired);
    }
  }
}

#[derive(Clone)]
enum Snapshot {
  Pointer(EventLookup),
  Filters(Vec<Filter>),
  Timeline(Vec<Filter>),
}

impl Snapshot {
  fn read(self, store: &EventStore) -> Vec<Event> {
    match self {
      Self::Pointer(pointer) => store.get_by_pointer(&pointer).into_iter().collect(),
      Self::Filters(filters) if filters.is_empty() => Vec::new(),
      Self::Filters(filters) => store.get_by_filters(&filters),
      Self::Timeline(filters) => store.get_timeline(&filters),
    }
  }

  async fn fetch(self, store: &EventStore) -> Result<Vec<Event>, StoreError> {
    let backend = store.0.asynchronous.as_ref().expect("async model");
    let rows = match self {
      Self::Pointer(pointer) => {
        let rows = backend.database.get_by_filters(&[pointer.filter()]).await?;
        store.hydrate(rows);
        return Ok(store.get_by_pointer(&pointer).into_iter().collect());
      }
      Self::Filters(filters) => backend.database.get_by_filters(&filters).await?,
      Self::Timeline(filters) => backend.database.get_timeline(&filters).await?,
    };
    Ok(store.hydrate(rows))
  }
}

impl EventStore {
  pub fn models(&self) -> Vec<String> {
    let mut keys = self
      .extension::<Registry>()
      .entries
      .lock()
      .keys()
      .map(|(_, key, _)| key.clone())
      .collect::<Vec<_>>();
    keys.sort();
    keys
  }

  pub fn model_with<Args: std::fmt::Debug, T: Clone + Send + Sync + 'static>(
    &self,
    constructor: &ModelConstructor<Args, T>,
    args: Args,
  ) -> Rx<T> {
    let name = &constructor.name;
    let key = (constructor.key)(&args);
    self.model_keyed(
      format!("{name}:{key}"),
      Some(constructor.identity.clone()),
      |store| constructor.bind(args)(store),
    )
  }

  pub fn model<T, F>(&self, key: impl Into<String>, build: F) -> Rx<T>
  where
    T: Clone + Send + Sync + 'static,
    F: FnOnce(&Self) -> Rx<T>,
  {
    self.model_keyed(key.into(), None, build)
  }

  fn model_keyed<T, F>(
    &self,
    name: String,
    identity: Option<ConstructorIdentity>,
    build: F,
  ) -> Rx<T>
  where
    T: Clone + Send + Sync + 'static,
    F: FnOnce(&Self) -> Rx<T>,
  {
    let registry = self.extension::<Registry>();
    let key = (TypeId::of::<T>(), name, identity);
    let find = |entries: &HashMap<ModelKey, Weak<Erased>>| {
      entries.get(&key).and_then(Weak::upgrade).map(|value| {
        value
          .downcast::<CachedModel<T>>()
          .expect("model key includes result type")
      })
    };
    if let Some(model) = find(&registry.entries.lock()) {
      return model.observable();
    }
    // A user model may depend on another model, so run its constructor
    // outside the registry lock and resolve competing constructors below.
    let source = build(self)
      .take_until(self.0.destroy.clone())
      .into_cloneable_boxed();
    let model = Arc::new(CachedModel {
      source,
      destroy: self.0.destroy.clone(),
      active: Mutex::new(None),
      registry: Arc::downgrade(&registry),
      keep_warm: self.0.options.model_keep_warm,
      key,
    });
    registry.register(model).observable()
  }

  fn observe<T, F>(&self, snapshot: Snapshot, start: F) -> Rx<T>
  where
    T: Clone + Send + 'static,
    F: FnOnce(&Self, Subject<T>, Vec<Event>) -> Subscription + Clone + Send + Sync + 'static,
  {
    let store = self.clone();
    Create::shared_boxed(move |observer| {
      let _guard = store.0.writes.lock();
      let output = Subject::shared();
      let downstream = output.clone().subscribe(observer);
      let upstream = if store.is_disposed() {
        output.on_termination(Termination::Completed);
        None
      } else if let Some(backend) = &store.0.asynchronous
        && !matches!(&snapshot, Snapshot::Filters(filters) if filters.is_empty())
      {
        let gate = backend.gate.clone();
        let closed = backend.closed.clone();
        let view = store.clone();
        let installed = Arc::new(Mutex::new(None));
        let target = installed.clone();
        let task = backend.runtime.spawn(async move {
          // A single permit spans the snapshot and enrollment. Writers cannot
          // commit between the database read and installing the change listener.
          let snapshot = closed
            .run_until_cancelled(async {
              let permit = gate.lock().await;
              let initial = snapshot.fetch(&view).await;
              (permit, initial)
            })
            .await;
          let _guard = view.0.writes.lock();
          if let Some((_permit, initial)) = snapshot
            && !view.is_disposed()
          {
            let subscription = start(&view, output, view.report(initial));
            *target.lock() = Some(subscription);
          } else {
            output.on_termination(Termination::Completed);
          }
        });
        Some(DisposeOnDrop::new(
          CallbackDisposal::new(move || {
            task.abort();
            drop(installed);
          })
          .into_send_boxed(),
        ))
      } else {
        Some(start(&store, output, snapshot.read(&store)))
      };
      DisposeOnDrop::new((downstream, upstream))
    })
    .into_cloneable_boxed()
  }

  pub(super) fn load(&self, pointer: EventLookup) -> Option<Subscription> {
    let loader = self.0.loader.lock().clone()?;
    let source = loader(pointer.clone());
    let weak = Arc::downgrade(&self.0);
    if let Some(backend) = &self.0.asynchronous {
      let mut stream = rx::primed(rx::bounded(source, self.0.options.change_capacity));
      let task = backend.runtime.spawn(async move {
        while let Some(item) = stream.next().await {
          let Some(inner) = weak.upgrade() else { break };
          let view = EventStore(inner);
          let result = match item {
            Ok(event) if pointer.matches(&event) => AsyncEventStore(view.clone()).add(event).await,
            Ok(_) => continue,
            Err(crate::StreamError::Lagged { missed }) => Err(StoreError::LoaderLagged(missed)),
          };
          view.report(result);
        }
      });
      return Some(DisposeOnDrop::new(
        CallbackDisposal::new(move || task.abort()).into_send_boxed(),
      ));
    }
    Some(source.subscribe_with_callback(
      move |event| {
        if pointer.matches(&event)
          && let Some(inner) = weak.upgrade()
        {
          EventStore(inner).add(event);
        }
      },
      drop,
    ))
  }

  pub fn event(&self, id: &str) -> Rx<Option<Event>> {
    self.event_by_pointer(EventLookup::Event(EventPointer::from(id)))
  }

  pub fn addressable(&self, pointer: &AddressPointer) -> Rx<Option<Event>> {
    self.event_by_pointer(EventLookup::Address(pointer.clone()))
  }

  pub fn replaceable(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Rx<Option<Event>> {
    let pointer = EventLookup::Address(AddressPointer {
      kind,
      pubkey: pubkey.to_owned(),
      identifier: identifier.unwrap_or_default().to_owned(),
      relays: Vec::new(),
    });
    self.pointer_model(
      pointer,
      if identifier.is_some() {
        Projection::Exact
      } else {
        Projection::AnyIdentifier
      },
    )
  }

  pub fn event_by_pointer(&self, pointer: EventLookup) -> Rx<Option<Event>> {
    self.pointer_model(pointer, Projection::Exact)
  }

  // Follow the current database value after *every* removal, including
  // fallback to a previous version when the store retains its history.
  pub fn current_event(&self, pointer: EventLookup) -> Rx<Option<Event>> {
    self.pointer_model(pointer, Projection::Current)
  }

  pub(super) fn model_changes(&self) -> Rx<Change> {
    self
      .0
      .changes
      .clone()
      .filter_map(|change| match change {
        StoreChange::Insert(event) => Some(Change::Insert(event)),
        StoreChange::Remove(event) => Some(Change::Remove(event)),
        StoreChange::Update(_) => None,
      })
      .into_cloneable_boxed()
  }

  fn routed_changes(&self, query: &EventLookup) -> Rx<Change> {
    let registry = self.extension::<Registry>();
    match query {
      EventLookup::Event(pointer) => registry
        .ids
        .get_or_init(|| {
          rx::KeyedRouter::new(self.model_changes(), |change| change.event().id.clone())
        })
        .route(pointer.id.clone()),
      EventLookup::Address(pointer) => registry
        .addresses
        .get_or_init(|| {
          rx::KeyedRouter::new(self.model_changes(), |change| {
            let event = change.event();
            format!("{}:{}", event.kind, event.pubkey)
          })
        })
        .route(format!("{}:{}", pointer.kind, pointer.pubkey)),
    }
  }

  fn pointer_model(&self, pointer: EventLookup, projection: Projection) -> Rx<Option<Event>> {
    self.model(format!("event:{projection:?}:{pointer:?}"), move |store| {
      store.observe_pointer(pointer, projection)
    })
  }

  pub(crate) fn pointer_source(&self, pointer: EventLookup) -> Rx<Option<Event>> {
    self.observe_pointer(pointer, Projection::Exact)
  }

  fn observe_pointer(&self, pointer: EventLookup, projection: Projection) -> Rx<Option<Event>> {
    let source = self.observe(
      Snapshot::Pointer(pointer.clone()),
      move |store, mut output, initial| {
        let initial = initial.into_iter().next();
        let mut sink = output.clone();
        let complete = sink.clone();
        let view = store.clone();
        let query = pointer.clone();
        let mut versions = Versions {
          candidate: initial.as_ref().map(|event| event.id.clone()),
          timestamp: initial.as_ref().map(|event| event.created_at),
        };
        let mut removed = false;
        let changes = store.routed_changes(&pointer).subscribe_with_callback(
          move |change| {
            let value = match &query {
              _ if projection == Projection::Current => query
                .matches(change.event())
                .then(|| view.get_by_pointer(&query)),
              EventLookup::Address(address) => versions.next(
                change,
                (projection == Projection::Exact).then_some(address.identifier.as_str()),
              ),
              EventLookup::Event(_) => match change {
                Change::Insert(event) => Some(Some(event)),
                // EventModel subscribes to remove$.pipe(take(1)).
                Change::Remove(_) => (!std::mem::replace(&mut removed, true)).then_some(None),
              },
            };
            if let Some(value) = value {
              let _ = sink.on_next(value);
            }
          },
          move |end| complete.on_termination(end),
        );
        let missing = initial.is_none();
        let _ = output.on_next(initial);
        let loading = if missing && !store.is_disposed() {
          store.load(pointer)
        } else {
          None
        };
        changes
          .then(loading)
          .map_inner(DisposableExt::into_send_boxed)
      },
    );
    let source = source
      .distinct_until_changed_with_key_selector(|event| {
        event.as_ref().map(|event| event.id.clone())
      })
      .into_cloneable_boxed();
    rx::claim_latest(source, self.clone())
  }

  pub fn filters(&self, filters: &[Filter], only_new: bool) -> Rx<Event> {
    let filters = filters.to_vec();
    let snapshot = if only_new {
      Snapshot::Filters(Vec::new())
    } else {
      Snapshot::Filters(filters.clone())
    };
    let matches = Arc::new(compile_filters::<Event>(&filters));
    self.observe(snapshot, move |store, mut output, snapshot| {
      let mut sink = output.clone();
      let complete = sink.clone();
      let changes = store.inserts().subscribe_with_callback(
        move |event| {
          if matches(&event) {
            let _ = sink.on_next(event);
          }
        },
        move |end| complete.on_termination(end),
      );
      for event in snapshot {
        let _ = output.on_next(event);
      }
      changes
    })
  }

  pub fn timeline(&self, filters: &[Filter]) -> Rx<Vec<Event>> {
    self.timeline_with_options(filters, TimelineOptions::default())
  }

  pub fn timeline_with_options(
    &self,
    filters: &[Filter],
    options: impl Into<TimelineOptions>,
  ) -> Rx<Vec<Event>> {
    self
      .try_timeline_with_options(filters, options)
      .expect("invalid timeline batch window")
  }

  pub fn try_timeline_with_options(
    &self,
    filters: &[Filter],
    options: impl Into<TimelineOptions>,
  ) -> Result<Rx<Vec<Event>>, TimelineConfigError> {
    let options = options.into().validate()?;
    let mut canonical = serde_json::to_value(filters).expect("serializable filters");
    canonical.sort_all_objects();
    let key = format!("timeline:{canonical}:{options:?}");
    Ok(self.model(key, |store| store.timeline_source(filters, options)))
  }

  pub(crate) fn timeline_source(
    &self,
    filters: &[Filter],
    options: TimelineOptions,
  ) -> Rx<Vec<Event>> {
    let filters = filters.to_vec();
    self.observe(
      Snapshot::Timeline(filters.clone()),
      move |store, output, snapshot| observe_timeline(store, output, snapshot, filters, options),
    )
  }
}

#[cfg(test)]
mod tests;
