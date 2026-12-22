use std::{
  cmp::Reverse,
  collections::{BTreeMap, BTreeSet, HashMap, HashSet},
  hash::Hash,
  num::NonZeroUsize,
  sync::Arc,
};

use indexmap::{IndexMap, IndexSet};
use lru::LruCache;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use crate::{Event, Filter, ReplaceKey, compare_events_newest_first, helpers::CachedEvent};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncPair {
  pub id: String,
  pub created_at: u64,
}

// Only the id selects the canonical stored instance. A caller may hold an
// owned wire copy, a borrowed id, or a cache wrapper from another layer.
pub trait AsEventId {
  fn as_event_id(&self) -> &str;
}

impl AsEventId for str {
  fn as_event_id(&self) -> &str {
    self
  }
}

impl AsEventId for Event {
  fn as_event_id(&self) -> &str {
    &self.id
  }
}

impl AsEventId for crate::helpers::Rumor {
  fn as_event_id(&self) -> &str {
    &self.id
  }
}

impl<T: std::ops::Deref> AsEventId for T
where
  T::Target: AsEventId,
{
  fn as_event_id(&self) -> &str {
    self.deref().as_event_id()
  }
}

type Index<K> = HashMap<K, BTreeSet<u64>>;

type TagKey = (String, String);
type TagSet = Arc<IndexSet<u64>>;
const TAG_CAPACITY: usize = 10_000;

#[derive(Clone)]
struct ReadIndexes {
  // The event set is application data. Eviction must remove *all* its
  // indexes together, so only prune/remove may evict LRU entries.
  recency: LruCache<u64, ()>,
  tags: LruCache<TagKey, TagSet>,
}

struct Cache(Mutex<ReadIndexes>);

impl Clone for Cache {
  fn clone(&self) -> Self {
    Self(Mutex::new(self.0.lock().clone()))
  }
}

impl ReadIndexes {
  // Keep the requested sets alive independently of the LRU. A single query
  // may need more values than the cache can hold, including pre-existing sets.
  fn tag_sets<'a>(
    &mut self,
    keys: impl Iterator<Item = &'a TagKey>,
    event_at: impl Fn(u64) -> &'a Event,
  ) -> HashMap<TagKey, TagSet> {
    let mut result = HashMap::new();
    let mut missing = IndexMap::new();
    for key in keys {
      if let Some(bucket) = self.tags.get(key) {
        result.insert(key.clone(), bucket.clone());
      } else {
        missing.insert((key.0.as_str(), key.1.as_str()), IndexSet::new());
      }
    }
    if !missing.is_empty() {
      // Only cold keys need a scan. Build every AND and OR value in one pass.
      for (&pos, _) in self.recency.iter().rev() {
        for tag in crate::helpers::indexable_tags(event_at(pos)) {
          if let Some(bucket) = missing.get_mut(&tag) {
            bucket.insert(pos);
          }
        }
      }
      for ((name, value), bucket) in missing {
        let key = (name.to_owned(), value.to_owned());
        let positions = Arc::new(bucket);
        self.tags.put(key.clone(), positions.clone());
        result.insert(key, positions);
      }
    }
    result
  }
}

enum Bucket<'a> {
  Ordered(&'a BTreeSet<u64>),
  Dynamic(TagSet),
}

impl Bucket<'_> {
  fn len(&self) -> usize {
    match self {
      Self::Ordered(set) => set.len(),
      Self::Dynamic(set) => set.len(),
    }
  }

  fn contains(&self, pos: &u64) -> bool {
    match self {
      Self::Ordered(set) => set.contains(pos),
      Self::Dynamic(set) => set.contains(pos),
    }
  }

  fn positions(&self) -> Box<dyn Iterator<Item = &u64> + '_> {
    match self {
      Self::Ordered(set) => Box::new(set.iter()),
      Self::Dynamic(set) => Box::new(set.iter()),
    }
  }
}

type Condition<'a> = Vec<Bucket<'a>>;

fn weight(condition: &Condition<'_>) -> usize {
  condition.iter().map(Bucket::len).sum()
}

fn matches(conditions: &[Condition<'_>], position: &u64) -> bool {
  conditions
    .iter()
    .all(|sets| sets.iter().any(|set| set.contains(position)))
}

// Rust's equivalent of the two protected query hooks. Overriding one
// selector must also affect timelines and sync pairs, including one filter.
pub trait EventMemoryQuery: Send + Sync + 'static {
  fn select<'a>(&self, memory: &'a EventMemory, filter: &Filter) -> Vec<&'a Event> {
    memory.select(filter)
  }

  fn query<'a>(&self, memory: &'a EventMemory, filters: &[Filter]) -> Vec<&'a Event> {
    union(filters, |filter| self.select(memory, filter))
  }
}

fn union<'a>(filters: &[Filter], select: impl FnMut(&Filter) -> Vec<&'a Event>) -> Vec<&'a Event> {
  let mut seen = HashSet::new();
  filters
    .iter()
    .flat_map(select)
    .filter(|event| seen.insert(&event.id))
    .collect()
}

// One monotonically increasing key provides insertion order and a stable
// tiebreaker for time-index walks. Reads affect only the separate LRU.
#[derive(Clone)]
pub struct EventMemory {
  events: BTreeMap<u64, CachedEvent>,
  ids: HashMap<String, u64>,
  cache: Cache,
  authors: Index<String>,
  kinds: Index<u64>,
  kind_authors: Index<(u64, String)>,
  times: BTreeMap<u64, BTreeSet<u64>>,
  versions: HashMap<ReplaceKey, BTreeSet<(Reverse<u64>, String)>>,
  claims: HashMap<String, usize>,
  query: Option<Arc<dyn EventMemoryQuery>>,
  sequence: u64,
}

fn erase<K: Eq + Hash>(index: &mut Index<K>, key: &K, position: u64) {
  let bucket = index
    .get_mut(key)
    .expect("stored events have author, kind and composite index entries");
  bucket.remove(&position);
  if bucket.is_empty() {
    index.remove(key);
  }
}

fn tag_keys(event: &Event) -> impl Iterator<Item = (String, String)> + '_ {
  crate::helpers::indexable_tags(event).map(|(name, value)| (name.to_owned(), value.to_owned()))
}

impl Default for EventMemory {
  fn default() -> Self {
    Self {
      events: BTreeMap::new(),
      ids: HashMap::new(),
      cache: Cache(Mutex::new(ReadIndexes {
        recency: LruCache::unbounded(),
        tags: LruCache::sparse(NonZeroUsize::new(TAG_CAPACITY).expect("positive tag capacity")),
      })),
      authors: HashMap::new(),
      kinds: HashMap::new(),
      kind_authors: HashMap::new(),
      times: BTreeMap::new(),
      versions: HashMap::new(),
      claims: HashMap::new(),
      query: None,
      sequence: 0,
    }
  }
}

impl EventMemory {
  pub fn new() -> Self {
    Self::default()
  }

  pub fn into_database(self) -> Arc<Mutex<Self>> {
    Arc::new(Mutex::new(self))
  }

  pub fn with_query(query: impl EventMemoryQuery) -> Self {
    Self {
      query: Some(Arc::new(query)),
      ..Self::default()
    }
  }

  pub fn size(&self) -> usize {
    self.events.len()
  }

  pub fn is_empty(&self) -> bool {
    self.events.is_empty()
  }

  pub fn events(&self) -> impl Iterator<Item = &Event> {
    self
      .cache
      .0
      .lock()
      .recency
      .iter()
      .rev()
      .map(|(pos, _)| &*self.events[pos])
      .collect::<Vec<_>>()
      .into_iter()
  }

  // Wire data is immutable; only metadata may change within a stored id.
  pub fn update(&self, event: &Event) -> bool {
    self.peek(&event.id) == Some(event)
  }

  pub fn reset(&mut self) {
    *self = Self {
      query: self.query.take(),
      ..Self::default()
    };
  }

  pub fn has_event(&self, id: &str) -> bool {
    self.ids.contains_key(id)
  }

  pub fn get_event(&mut self, id: &str) -> Option<Event> {
    let key = self.ids.get(id)?;
    self.cache.0.get_mut().recency.promote(key);
    self.events.get(key).cloned().map(CachedEvent::into_event)
  }

  pub fn peek(&self, id: &str) -> Option<&Event> {
    self.events.get(self.ids.get(id)?).map(|event| &**event)
  }

  pub(super) fn cached(&mut self, id: &str) -> Option<&mut CachedEvent> {
    let pos = self.ids.get(id)?;
    self.cache.0.get_mut().recency.promote(pos);
    self.events.get_mut(pos)
  }

  pub(super) fn peek_cached_mut(&mut self, id: &str) -> Option<&mut CachedEvent> {
    self.events.get_mut(self.ids.get(id)?)
  }

  pub fn add(&mut self, event: Event) -> Event {
    self.add_cached(event.into())
  }

  pub(super) fn add_cached(&mut self, event: CachedEvent) -> Event {
    if let Some(previous) = self.get_event(&event.id) {
      return previous;
    }
    let position = self.sequence;
    self.sequence += 1;
    self.ids.insert(event.id.clone(), position);
    let cache = self.cache.0.get_mut();
    cache.recency.put(position, ());
    self
      .authors
      .entry(event.pubkey.clone())
      .or_default()
      .insert(position);
    self.kinds.entry(event.kind).or_default().insert(position);
    self
      .kind_authors
      .entry((event.kind, event.pubkey.clone()))
      .or_default()
      .insert(position);
    if !cache.tags.is_empty() {
      for key in tag_keys(&event) {
        if let Some(set) = cache.tags.get_mut(&key) {
          Arc::make_mut(set).insert(position);
        }
      }
    }
    self
      .times
      .entry(event.created_at)
      .or_default()
      .insert(position);
    if let Some(key) = event.replace_key() {
      self
        .versions
        .entry(key)
        .or_default()
        .insert((Reverse(event.created_at), event.id.clone()));
    }
    self.events.insert(position, event.clone());
    event.into_event()
  }

  pub fn remove(&mut self, event: &(impl AsEventId + ?Sized)) -> bool {
    let id = event.as_event_id();
    let Some(position) = self.ids.remove(id) else {
      return false;
    };
    let event = self
      .events
      .remove(&position)
      .expect("id index refers to a stored event");
    erase(&mut self.authors, &event.pubkey, position);
    erase(&mut self.kinds, &event.kind, position);
    erase(
      &mut self.kind_authors,
      &(event.kind, event.pubkey.clone()),
      position,
    );
    let cache = self.cache.0.get_mut();
    cache.recency.pop(&position);
    for key in tag_keys(&event) {
      if let Some(set) = cache.tags.get_mut(&key) {
        Arc::make_mut(set).shift_remove(&position);
        if set.is_empty() {
          cache.tags.pop(&key);
        }
      }
    }
    let bucket = self
      .times
      .get_mut(&event.created_at)
      .expect("all stored events have a timestamp index entry");
    bucket.remove(&position);
    if bucket.is_empty() {
      self.times.remove(&event.created_at);
    }
    if let Some(key) = event.replace_key()
      && let Some(versions) = self.versions.get_mut(&key)
    {
      versions.remove(&(Reverse(event.created_at), event.id.clone()));
      if versions.is_empty() {
        self.versions.remove(&key);
      }
    }
    self.claims.remove(id);
    true
  }

  pub fn remove_by_filters(&mut self, filters: &[Filter]) -> usize {
    let matches = self.get_sync_pairs(filters);
    for event in &matches {
      self.remove(&event.id);
    }
    matches.len()
  }

  pub fn has_replaceable(&self, kind: u64, pubkey: &str, identifier: Option<&str>) -> bool {
    self.versions.contains_key(&(
      kind,
      pubkey.to_owned(),
      identifier.unwrap_or_default().to_owned(),
    ))
  }

  pub fn get_replaceable(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Option<Event> {
    let key = (
      kind,
      pubkey.to_owned(),
      identifier.unwrap_or_default().to_owned(),
    );
    let (_, id) = self
      .versions
      .get(&key)?
      .first()
      .expect("empty histories are removed");
    self.peek(id).cloned()
  }

  pub fn get_replaceable_history(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
  ) -> Vec<Event> {
    let key = (
      kind,
      pubkey.to_owned(),
      identifier.unwrap_or_default().to_owned(),
    );
    self
      .versions
      .get(&key)
      .into_iter()
      .flatten()
      .filter_map(|(_, id)| self.peek(id).cloned())
      .collect()
  }

  pub fn iterate_authors<'a>(&'a self, authors: &'a [String]) -> impl Iterator<Item = &'a Event> {
    authors
      .iter()
      .filter_map(|author| self.authors.get(author))
      .flatten()
      .map(|pos| &*self.events[pos])
  }

  pub fn iterate_kinds<'a>(&'a self, kinds: &'a [u64]) -> impl Iterator<Item = &'a Event> {
    kinds
      .iter()
      .filter_map(|kind| self.kinds.get(kind))
      .flatten()
      .map(|pos| &*self.events[pos])
  }

  pub fn iterate_ids<'a>(&'a self, ids: &'a [String]) -> impl Iterator<Item = &'a Event> {
    ids.iter().filter_map(|id| {
      let pos = self.ids.get(id)?;
      self.cache.0.lock().recency.promote(pos);
      Some(&*self.events[pos])
    })
  }

  pub fn iterate_tag<'a>(
    &'a self,
    name: &'a str,
    values: &'a [String],
  ) -> impl Iterator<Item = &'a Event> {
    let keys: Vec<_> = values
      .iter()
      .map(|value| (name.to_owned(), value.clone()))
      .collect();
    let sets = self
      .cache
      .0
      .lock()
      .tag_sets(keys.iter(), |pos| &self.events[&pos]);
    keys
      .iter()
      .flat_map(|key| sets[key].iter())
      .map(|pos| &*self.events[pos])
      .collect::<Vec<_>>()
      .into_iter()
  }

  pub fn iterate_time(
    &self,
    since: Option<u64>,
    until: Option<u64>,
  ) -> impl Iterator<Item = &Event> {
    let start = since.unwrap_or_default();
    let end = until.unwrap_or(u64::MAX);
    (start <= end)
      .then(|| self.times.range(start..=end).rev())
      .into_iter()
      .flatten()
      .flat_map(|(_, bucket)| bucket.iter().rev())
      .map(|pos| &*self.events[pos])
  }

  fn tag_conditions(&self, filter: &Filter) -> Vec<Condition<'_>> {
    let mut groups = Vec::new();
    if filter.tags.is_empty() {
      return Vec::new();
    }
    let mut tag_names = Vec::new();
    for key in filter.tags.keys() {
      let Some(name) = key.strip_prefix(['#', '&']) else {
        continue;
      };
      if !crate::event::is_indexable_tag(name) {
        // An empty union makes the entire intersection unsatisfiable.
        return vec![Vec::new()];
      }
      tag_names.push(char::from(name.as_bytes()[0]));
    }
    tag_names.sort_unstable_by_key(|name| (name.is_ascii_uppercase(), *name));
    tag_names.dedup();
    for &name in &tag_names {
      if let Some(values) = filter.tags.get(&format!("&{name}")) {
        for value in values {
          groups.push(vec![(name.to_string(), value.clone())]);
        }
      }
    }
    for name in tag_names {
      if let Some(values) = filter.tags.get(&format!("#{name}")) {
        let required = filter.tags.get(&format!("&{name}"));
        let alternatives: Vec<_> = values
          .iter()
          .filter(|value| !required.is_some_and(|all| all.contains(value)))
          .map(|value| (name.to_string(), value.clone()))
          .collect();
        if !alternatives.is_empty() {
          groups.push(alternatives);
        }
      }
    }
    let sets = self
      .cache
      .0
      .lock()
      .tag_sets(groups.iter().flatten(), |pos| &self.events[&pos]);
    groups
      .iter()
      .map(|group| {
        group
          .iter()
          .map(|key| Bucket::Dynamic(sets[key].clone()))
          .collect()
      })
      .collect()
  }

  // Each condition is a union of index sets, intersected without copying.
  fn conditions(&self, filter: &Filter) -> Vec<Condition<'_>> {
    let mut conditions = Vec::new();
    if let Some(ids) = &filter.ids {
      let mut cache = self.cache.0.lock();
      let set = ids
        .iter()
        .filter_map(|id| {
          let pos = self.ids.get(id)?;
          cache.recency.promote(pos);
          Some(*pos)
        })
        .collect();
      conditions.push(vec![Bucket::Dynamic(Arc::new(set))]);
    }
    conditions.extend(self.tag_conditions(filter));
    if let (Some(kinds), Some(authors)) = (&filter.kinds, &filter.authors)
      && kinds.len().saturating_mul(authors.len()) <= 20
    {
      conditions.push(
        kinds
          .iter()
          .flat_map(|kind| {
            authors
              .iter()
              .filter_map(move |author| self.kind_authors.get(&(*kind, author.clone())))
          })
          .map(Bucket::Ordered)
          .collect(),
      );
    } else {
      if let Some(authors) = &filter.authors {
        conditions.push(
          authors
            .iter()
            .filter_map(|author| self.authors.get(author))
            .map(Bucket::Ordered)
            .collect(),
        );
      }
      if let Some(kinds) = &filter.kinds {
        conditions.push(
          kinds
            .iter()
            .filter_map(|kind| self.kinds.get(kind))
            .map(Bucket::Ordered)
            .collect(),
        );
      }
    }
    conditions.sort_by_key(weight);
    conditions
  }

  fn select(&self, filter: &Filter) -> Vec<&Event> {
    // Test the raw lists before NIP-91 removes AND values from OR lists.
    // A fully overlapping nonempty OR list still permits the AND match.
    if filter.search.as_ref().is_some_and(|s| !s.is_empty())
      || crate::helpers::is_never_matching_filter(filter)
    {
      return Vec::new();
    }
    let limit = filter.limit.filter(|n| *n > 0);
    let mut conditions = self.conditions(filter);
    let timed = filter.since.is_some() || filter.until.is_some();
    if conditions.is_empty() && limit.is_none() && !timed {
      return self.events().collect();
    }
    let since = filter.since.unwrap_or_default();
    let until = filter.until.unwrap_or(u64::MAX);
    let base = conditions.first().map_or(usize::MAX, weight);
    if base == 0 || since > until {
      return Vec::new();
    }
    let range = if timed {
      self
        .times
        .range(since..=until)
        .map(|(_, bucket)| bucket.len())
        .sum()
    } else {
      self.size()
    };

    // The pinned implementation uses the same cost estimate. This also
    // determines the encounter order exposed by unranked filtered reads.
    let probes = if limit.is_some() { 0 } else { base.min(range) };
    for condition in &mut conditions {
      if condition.len() > 1
        && probes.saturating_mul(condition.len()) > weight(condition).saturating_mul(2)
      {
        let union = condition
          .iter()
          .flat_map(Bucket::positions)
          .copied()
          .collect();
        *condition = vec![Bucket::Dynamic(Arc::new(union))];
      }
    }
    let time_first = range <= base
      || limit.is_some_and(|n| {
        let base = base as f64;
        2.0 * n as f64 * range as f64 / base < base * base.log2()
      });
    let mut selected: Vec<&Event> = Vec::new();
    if time_first {
      for event in self.iterate_time(filter.since, filter.until) {
        // Inspect the entire boundary second so the lowest id can win.
        if limit.is_some_and(|n| selected.len() >= n)
          && selected
            .last()
            .is_some_and(|last| last.created_at != event.created_at)
        {
          break;
        }
        if matches(&conditions, &self.ids[&event.id]) {
          selected.push(event);
        }
      }
    } else {
      let mut seen = HashSet::new();
      for pos in conditions[0].iter().flat_map(Bucket::positions) {
        let event = &self.events[pos];
        if (since..=until).contains(&event.created_at)
          && matches(&conditions[1..], pos)
          && (conditions[0].len() == 1 || seen.insert(*pos))
        {
          selected.push(event);
        }
      }
    }
    if let Some(limit) = limit
      && selected.len() > limit
    {
      selected.sort_unstable_by(|a, b| compare_events_newest_first(a, b));
      selected.truncate(limit);
    }
    selected
  }

  pub fn indexed_query(&self, filters: &[Filter]) -> Vec<&Event> {
    if let [filter] = filters {
      return self.select(filter);
    }
    union(filters, |filter| self.select(filter))
  }

  fn query(&self, filters: &[Filter]) -> Vec<&Event> {
    match &self.query {
      Some(query) => query.query(self, filters),
      None => self.indexed_query(filters),
    }
  }

  pub fn get_by_filters(&self, filters: &[Filter]) -> Vec<Event> {
    self.query(filters).into_iter().cloned().collect()
  }

  pub fn get_sync_pairs(&self, filters: &[Filter]) -> Vec<SyncPair> {
    self
      .query(filters)
      .into_iter()
      .map(|event| SyncPair {
        id: event.id.clone(),
        created_at: event.created_at,
      })
      .collect()
  }

  pub fn get_timeline(&self, filters: &[Filter]) -> Vec<Event> {
    let mut events = self.query(filters);
    events.sort_unstable_by(|a, b| {
      b.created_at
        .cmp(&a.created_at)
        .then_with(|| self.ids.get(&b.id).cmp(&self.ids.get(&a.id)))
    });
    events.into_iter().cloned().collect()
  }

  pub fn touch(&mut self, event: &Event) {
    if let Some(pos) = self.ids.get(&event.id) {
      self.cache.0.get_mut().recency.promote(pos);
    }
  }

  pub fn claim(&mut self, event: &Event) {
    if self.has_event(&event.id) {
      self.touch(event);
      *self.claims.entry(event.id.clone()).or_default() += 1;
    }
  }

  pub fn is_claimed(&self, event: &Event) -> bool {
    self.claims.contains_key(&event.id)
  }

  pub fn remove_claim(&mut self, event: &Event) {
    if let Some(count) = self.claims.get_mut(&event.id) {
      *count -= 1;
      if *count == 0 {
        self.claims.remove(&event.id);
      }
    }
  }

  pub fn clear_claim(&mut self, event: &Event) {
    self.claims.remove(&event.id);
  }

  pub fn unclaimed(&self) -> impl Iterator<Item = &Event> {
    self
      .events()
      .filter(|event| !self.claims.contains_key(&event.id))
  }

  pub fn prune(&mut self, limit: Option<usize>) -> usize {
    let ids: Vec<_> = self
      .unclaimed()
      .take(limit.filter(|v| *v > 0).unwrap_or(usize::MAX))
      .map(|event| event.id.clone())
      .collect();
    for id in &ids {
      self.remove(id);
    }
    ids.len()
  }
}

// Applications can provide preloaded memory to either store. The shared
// handle also keeps the database independent of the store's prunable cache.
impl super::EventDatabase for Arc<Mutex<EventMemory>> {
  type Error = std::convert::Infallible;
  fn get_by_filters(&self, filters: &[Filter]) -> Result<Vec<Event>, Self::Error> {
    Ok(self.lock().get_by_filters(filters))
  }
  fn get_timeline(&self, filters: &[Filter]) -> Result<Vec<Event>, Self::Error> {
    Ok(self.lock().get_timeline(filters))
  }
  fn get_sync_pairs(&self, filters: &[Filter]) -> Result<Vec<SyncPair>, Self::Error> {
    Ok(self.lock().get_sync_pairs(filters))
  }
  fn transaction(&self, add: Option<&Event>, remove: &[String]) -> Result<(), Self::Error> {
    let mut memory = self.lock();
    for id in remove {
      memory.remove(id);
    }
    if let Some(event) = add {
      memory.add(event.clone());
    }
    Ok(())
  }
}

#[async_trait::async_trait]
impl super::AsyncEventDatabase for Arc<Mutex<EventMemory>> {
  type Error = std::convert::Infallible;
  async fn get_by_filters(&self, filters: &[Filter]) -> Result<Vec<Event>, Self::Error> {
    super::EventDatabase::get_by_filters(self, filters)
  }
  async fn get_timeline(&self, filters: &[Filter]) -> Result<Vec<Event>, Self::Error> {
    super::EventDatabase::get_timeline(self, filters)
  }
  async fn get_sync_pairs(&self, filters: &[Filter]) -> Result<Vec<SyncPair>, Self::Error> {
    super::EventDatabase::get_sync_pairs(self, filters)
  }
  async fn transaction(&self, add: Option<&Event>, remove: &[String]) -> Result<(), Self::Error> {
    super::EventDatabase::transaction(self, add, remove)
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use std::cell::Cell;

  #[test]
  fn tag_indexes_share_one_cold_scan_across_eviction_and_update_after_inserts() {
    let mut memory = EventMemory::new();
    memory
      .cache
      .0
      .get_mut()
      .tags
      .resize(NonZeroUsize::new(1).unwrap());
    let a = Event {
      id: "a".into(),
      kind: 1,
      pubkey: "user".into(),
      created_at: 2,
      tags: vec![
        vec!["t".into(), "a".into()],
        vec!["t".into(), "b".into()],
        vec!["p".into(), "alice".into()],
      ],
      content: String::new(),
      sig: String::new(),
    };
    let b = Event {
      id: "b".into(),
      tags: vec![vec!["t".into(), "c".into()]],
      ..a.clone()
    };
    memory.add(a.clone());
    memory.add(b.clone());
    let keys = [
      ("t".to_owned(), "a".to_owned()),
      ("t".into(), "b".into()),
      ("p".into(), "alice".into()),
    ];
    let reads = Cell::new(0);
    {
      let mut cache = memory.cache.0.lock();
      let at = |pos| {
        reads.set(reads.get() + 1);
        &*memory.events[&pos]
      };
      let built = cache.tag_sets(keys.iter(), at);
      assert_eq!(built.len(), 3);
      assert_eq!(reads.get(), memory.size());
      assert_eq!(cache.tags.len(), 1);
      assert_eq!(cache.tag_sets(keys[2..].iter(), at).len(), 1);
      assert_eq!(reads.get(), memory.size());
    }
    let mixed = serde_json::from_str::<Filter>(r##"{"&t":["a","b"],"#p":["alice"]}"##).unwrap();
    assert_eq!(memory.get_by_filters(&[mixed]), std::slice::from_ref(&a));
    let topics = ["a".to_owned(), "c".to_owned()];
    assert_eq!(
      memory.iterate_tag("t", &topics).collect::<Vec<_>>(),
      [&a, &b]
    );
    let c = Event {
      id: "c".into(),
      ..b.clone()
    };
    memory.add(c.clone());
    assert_eq!(
      memory.iterate_tag("t", &topics[1..]).collect::<Vec<_>>(),
      [&b, &c]
    );
    for event in [&a, &b, &c] {
      assert!(memory.remove(&event.id));
    }
    assert!(memory.cache.0.lock().tags.is_empty());
    assert!(memory.authors.is_empty());
    assert!(memory.kinds.is_empty());
    assert!(memory.kind_authors.is_empty());
    assert!(memory.times.is_empty());
  }
}
