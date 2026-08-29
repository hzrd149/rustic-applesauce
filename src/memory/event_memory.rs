use crate::event::{Event, Filter, compare_events_newest_first};
use lru::LruCache;
use slotmap::{SlotMap, new_key_type};
use smallvec::SmallVec;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::num::NonZeroUsize;
use std::sync::Arc;

new_key_type! {
  struct EventKey;
}

type TagIndexKey = (String, String);

enum CandidateKeys {
  Unordered(Vec<EventKey>),
  NewestFirst,
}

/// The result of adding an event to [`EventMemory`].
#[derive(Debug)]
pub enum AddOutcome {
  /// The ID was already present. The existing event was touched and returned.
  Existing(Arc<Event>),
  /// The event was inserted, optionally evicting the least-recently-used event.
  Inserted {
    event: Arc<Event>,
    evicted: Option<Arc<Event>>,
  },
}

/// A count-bounded in-memory Nostr event LRU with indexed filter queries.
///
/// Kind, author, kind-author, ID, and timestamp indexes are maintained eagerly.
/// Tag-value indexes are created on first query and retained in their own
/// bounded LRU. All indexes store compact internal keys rather than events.
pub struct EventMemory {
  events: SlotMap<EventKey, Arc<Event>>,
  by_id: HashMap<String, EventKey>,
  recency: LruCache<EventKey, ()>,
  by_kind: HashMap<u64, HashSet<EventKey>>,
  by_author: HashMap<String, HashSet<EventKey>>,
  by_kind_author: HashMap<(u64, String), HashSet<EventKey>>,
  by_created_at: BTreeMap<u64, SmallVec<[EventKey; 1]>>,
  tag_indexes: LruCache<TagIndexKey, HashSet<EventKey>>,
}

impl EventMemory {
  /// Creates a store with required event and lazy tag-index capacities.
  pub fn new(max_events: NonZeroUsize, max_tag_indexes: NonZeroUsize) -> Self {
    Self {
      events: SlotMap::with_key(),
      by_id: HashMap::new(),
      recency: LruCache::new(max_events),
      by_kind: HashMap::new(),
      by_author: HashMap::new(),
      by_kind_author: HashMap::new(),
      by_created_at: BTreeMap::new(),
      tag_indexes: LruCache::new(max_tag_indexes),
    }
  }

  /// Returns the number of retained events.
  pub fn len(&self) -> usize {
    self.events.len()
  }

  /// Returns whether no events are retained.
  pub fn is_empty(&self) -> bool {
    self.events.is_empty()
  }

  /// Checks for an event ID without changing its LRU position.
  pub fn contains(&self, id: &str) -> bool {
    self.by_id.contains_key(id)
  }

  /// Gets an event by ID and moves it to the most-recently-used position.
  pub fn get(&mut self, id: &str) -> Option<Arc<Event>> {
    let key = *self.by_id.get(id)?;
    self.recency.get(&key)?;
    self.events.get(key).cloned()
  }

  /// Adds an event, touching duplicates and evicting at most one old event.
  pub fn add(&mut self, event: Arc<Event>) -> AddOutcome {
    if let Some(&key) = self.by_id.get(&event.id) {
      self.recency.get(&key);
      return AddOutcome::Existing(self.events[key].clone());
    }

    let key = self.events.insert(event.clone());
    self.by_id.insert(event.id.clone(), key);
    self.by_kind.entry(event.kind).or_default().insert(key);
    self
      .by_author
      .entry(event.pubkey.clone())
      .or_default()
      .insert(key);
    self
      .by_kind_author
      .entry((event.kind, event.pubkey.clone()))
      .or_default()
      .insert(key);
    self
      .by_created_at
      .entry(event.created_at)
      .or_default()
      .push(key);

    for tag in indexable_tags(&event) {
      if let Some(index) = self.tag_indexes.peek_mut(&tag) {
        index.insert(key);
      }
    }

    let evicted = self.recency.push(key, ()).and_then(|(evicted, ())| {
      (evicted != key)
        .then(|| self.remove_key(evicted, false))
        .flatten()
    });

    AddOutcome::Inserted { event, evicted }
  }

  /// Removes an event by ID from the store and every materialized index.
  pub fn remove(&mut self, id: &str) -> Option<Arc<Event>> {
    let key = *self.by_id.get(id)?;
    self.remove_key(key, true)
  }

  /// Queries using NIP-01 and NIP-91 filters and touches every returned event.
  ///
  /// Each filter is planned independently with AND semantics. Multiple filters
  /// use OR semantics, apply their limits independently, and deduplicate by ID.
  pub fn query(&mut self, filters: &[Filter]) -> Vec<Arc<Event>> {
    let mut matched = HashSet::new();

    for filter in filters {
      matched.extend(self.query_filter_keys(filter));
    }

    let mut keys: Vec<EventKey> = matched.into_iter().collect();
    self.sort_keys_newest_first(&mut keys);
    for key in keys.iter().rev() {
      self.recency.get(key);
    }
    keys
      .into_iter()
      .filter_map(|key| self.events.get(key).cloned())
      .collect()
  }

  /// Returns the number of currently materialized lazy tag indexes.
  pub fn tag_index_count(&self) -> usize {
    self.tag_indexes.len()
  }

  pub(super) fn query_unlimited_untouched(&mut self, filter: &Filter) -> Vec<Arc<Event>> {
    let mut filter = filter.clone();
    filter.limit = None;
    self
      .query_filter_keys(&filter)
      .into_iter()
      .filter_map(|key| self.events.get(key).cloned())
      .collect()
  }

  pub(super) fn touch(&mut self, id: &str) -> bool {
    self
      .by_id
      .get(id)
      .is_some_and(|key| self.recency.get(key).is_some())
  }

  pub(super) fn retained_events(&self) -> Vec<Arc<Event>> {
    self.events.values().cloned().collect()
  }

  fn query_filter_keys(&mut self, filter: &Filter) -> Vec<EventKey> {
    let limit = filter.limit.unwrap_or(usize::MAX);
    match self.candidate_keys(filter) {
      CandidateKeys::Unordered(mut keys) => {
        keys.retain(|key| {
          self
            .events
            .get(*key)
            .is_some_and(|event| filter.matches(event))
        });
        self.sort_keys_newest_first(&mut keys);
        keys.truncate(limit);
        keys
      }
      CandidateKeys::NewestFirst => self
        .by_created_at
        .iter()
        .rev()
        .flat_map(|(_, keys)| keys.iter().copied())
        .filter(|key| {
          self
            .events
            .get(*key)
            .is_some_and(|event| filter.matches(event))
        })
        .take(limit)
        .collect(),
    }
  }

  fn remove_key(&mut self, key: EventKey, remove_recency: bool) -> Option<Arc<Event>> {
    if remove_recency {
      self.recency.pop(&key);
    }
    let event = self.events.remove(key)?;
    self.by_id.remove(&event.id);
    remove_index_key(&mut self.by_kind, &event.kind, key);
    remove_index_key(&mut self.by_author, &event.pubkey, key);
    remove_index_key(
      &mut self.by_kind_author,
      &(event.kind, event.pubkey.clone()),
      key,
    );
    let remove_time_bucket = self
      .by_created_at
      .get_mut(&event.created_at)
      .is_some_and(|keys| {
        if let Some(position) = keys.iter().position(|candidate| *candidate == key) {
          keys.swap_remove(position);
        }
        keys.is_empty()
      });
    if remove_time_bucket {
      self.by_created_at.remove(&event.created_at);
    }
    for tag in indexable_tags(&event) {
      if let Some(index) = self.tag_indexes.peek_mut(&tag) {
        index.remove(&key);
      }
    }
    Some(event)
  }

  fn candidate_keys(&mut self, filter: &Filter) -> CandidateKeys {
    if let Some(limit) = filter.limit
      && filter.ids.is_none()
      && filter.authors.is_none()
      && filter.tags.values().all(Vec::is_empty)
      && filter.since.is_none()
      && filter.until.is_none()
    {
      let estimated = filter.kinds.as_ref().map_or(self.len(), |kinds| {
        kinds
          .iter()
          .filter_map(|kind| self.by_kind.get(kind))
          .map(HashSet::len)
          .sum()
      });
      if prefer_newest_scan(self.len(), estimated, limit) {
        return CandidateKeys::NewestFirst;
      }
    }

    let mut best: Option<HashSet<EventKey>> = None;

    if let Some(ids) = &filter.ids {
      consider(
        &mut best,
        ids
          .iter()
          .filter_map(|id| self.by_id.get(id).copied())
          .collect(),
      );
    }

    for (key, values) in filter.tags.iter().filter(|(key, _)| key.starts_with('&')) {
      let name = &key[1..];
      if name.chars().count() != 1 {
        continue;
      }
      for value in values {
        self.consider_tag(&mut best, name, value);
      }
    }

    for (key, values) in filter.tags.iter().filter(|(key, _)| key.starts_with('#')) {
      let name = &key[1..];
      if name.chars().count() != 1 {
        continue;
      }
      let and_values = filter.tags.get(&format!("&{name}"));
      let values: Vec<&String> = values
        .iter()
        .filter(|value| !and_values.is_some_and(|and_values| and_values.contains(value)))
        .collect();
      if values.is_empty() {
        continue;
      }
      let mut combined = HashSet::new();
      for value in values {
        combined.extend(self.tag_candidates(name, value));
      }
      consider(&mut best, combined);
    }

    if let (Some(kinds), Some(authors)) = (&filter.kinds, &filter.authors) {
      if let ([kind], [author]) = (kinds.as_slice(), authors.as_slice()) {
        match self.by_kind_author.get(&(*kind, author.clone())) {
          Some(keys) => consider_index(&mut best, keys),
          None => consider(&mut best, HashSet::new()),
        }
      } else {
        let mut combined = HashSet::new();
        for &kind in kinds {
          for author in authors {
            if let Some(keys) = self.by_kind_author.get(&(kind, author.clone())) {
              combined.extend(keys);
            }
          }
        }
        consider(&mut best, combined);
      }
    } else {
      if let Some(kinds) = &filter.kinds {
        if let [kind] = kinds.as_slice() {
          match self.by_kind.get(kind) {
            Some(keys) => consider_index(&mut best, keys),
            None => consider(&mut best, HashSet::new()),
          }
        } else {
          let mut combined = HashSet::new();
          for kind in kinds {
            if let Some(keys) = self.by_kind.get(kind) {
              combined.extend(keys);
            }
          }
          consider(&mut best, combined);
        }
      }
      if let Some(authors) = &filter.authors {
        if let [author] = authors.as_slice() {
          match self.by_author.get(author) {
            Some(keys) => consider_index(&mut best, keys),
            None => consider(&mut best, HashSet::new()),
          }
        } else {
          let mut combined = HashSet::new();
          for author in authors {
            if let Some(keys) = self.by_author.get(author) {
              combined.extend(keys);
            }
          }
          consider(&mut best, combined);
        }
      }
    }

    if filter.since.is_some() || filter.until.is_some() {
      let since = filter.since.unwrap_or(0);
      let until = filter.until.unwrap_or(u64::MAX);
      let time = self
        .by_created_at
        .range(since..=until)
        .flat_map(|(_, keys)| keys.iter().copied())
        .collect();
      consider(&mut best, time);
    }

    let broad_limited = filter.limit.is_some_and(|limit| {
      best
        .as_ref()
        .is_some_and(|keys| prefer_newest_scan(self.len(), keys.len(), limit))
    });

    match best {
      Some(best) if !broad_limited => CandidateKeys::Unordered(best.into_iter().collect()),
      _ => CandidateKeys::NewestFirst,
    }
  }

  fn tag_candidates(&mut self, name: &str, value: &str) -> HashSet<EventKey> {
    let index_key = (name.to_owned(), value.to_owned());
    self.ensure_tag_index(&index_key);
    self
      .tag_indexes
      .get(&index_key)
      .cloned()
      .unwrap_or_default()
  }

  fn consider_tag(&mut self, best: &mut Option<HashSet<EventKey>>, name: &str, value: &str) {
    let index_key = (name.to_owned(), value.to_owned());
    self.ensure_tag_index(&index_key);
    let index = self.tag_indexes.get(&index_key).unwrap();
    if best.as_ref().is_none_or(|best| index.len() < best.len()) {
      *best = Some(index.clone());
    }
  }

  fn ensure_tag_index(&mut self, index_key: &TagIndexKey) {
    if self.tag_indexes.contains(index_key) {
      return;
    }
    let (name, value) = index_key;
    let keys = self
      .events
      .iter()
      .filter_map(|(key, event)| event.has_tag_value(name, value).then_some(key))
      .collect();
    self.tag_indexes.put(index_key.clone(), keys);
  }

  fn sort_keys_newest_first(&self, keys: &mut [EventKey]) {
    keys.sort_unstable_by(|a, b| {
      let a = &self.events[*a];
      let b = &self.events[*b];
      compare_events_newest_first(a, b)
    });
  }
}

fn consider(best: &mut Option<HashSet<EventKey>>, candidate: HashSet<EventKey>) {
  if best
    .as_ref()
    .is_none_or(|best| candidate.len() < best.len())
  {
    *best = Some(candidate);
  }
}

fn consider_index(best: &mut Option<HashSet<EventKey>>, candidate: &HashSet<EventKey>) {
  if best
    .as_ref()
    .is_none_or(|best| candidate.len() < best.len())
  {
    *best = Some(candidate.clone());
  }
}

fn prefer_newest_scan(total: usize, candidate: usize, limit: usize) -> bool {
  let total = total as u128;
  let candidate = candidate as u128;
  let limit = limit as u128;
  candidate * candidate * 8 > total * limit
}

fn remove_index_key<K>(index: &mut HashMap<K, HashSet<EventKey>>, value: &K, key: EventKey)
where
  K: Eq + std::hash::Hash,
{
  let remove_bucket = index.get_mut(value).is_some_and(|keys| {
    keys.remove(&key);
    keys.is_empty()
  });
  if remove_bucket {
    index.remove(value);
  }
}

fn indexable_tags(event: &Event) -> HashSet<TagIndexKey> {
  event
    .tags
    .iter()
    .filter_map(|tag| {
      let name = tag.first()?;
      let value = tag.get(1)?;
      (name.chars().count() == 1).then(|| (name.clone(), value.clone()))
    })
    .collect()
}

#[cfg(test)]
mod tests {
  use super::{AddOutcome, EventMemory};
  use crate::event::{Event, Filter};
  use std::collections::HashMap;
  use std::num::NonZeroUsize;
  use std::sync::Arc;

  fn memory(capacity: usize) -> EventMemory {
    EventMemory::new(
      NonZeroUsize::new(capacity).unwrap(),
      NonZeroUsize::new(2).unwrap(),
    )
  }

  fn event(
    id: &str,
    author: &str,
    kind: u64,
    created_at: u64,
    tags: &[(&str, &str)],
  ) -> Arc<Event> {
    Arc::new(Event {
      id: id.into(),
      pubkey: author.into(),
      created_at,
      kind,
      tags: tags
        .iter()
        .map(|(name, value)| vec![(*name).into(), (*value).into()])
        .collect(),
      content: String::new(),
      sig: String::new(),
    })
  }

  fn ids(events: &[Arc<Event>]) -> Vec<&str> {
    events.iter().map(|event| event.id.as_str()).collect()
  }

  #[test]
  fn query_supports_or_filters_limits_and_deduplication() {
    let mut memory = memory(10);
    memory.add(event("old-note", "alice", 1, 10, &[]));
    memory.add(event("new-note", "alice", 1, 30, &[]));
    memory.add(event("reaction", "bob", 7, 20, &[]));

    let results = memory.query(&[
      Filter {
        authors: Some(vec!["alice".into()]),
        kinds: Some(vec![1]),
        limit: Some(1),
        ..Filter::default()
      },
      Filter {
        ids: Some(vec!["new-note".into(), "reaction".into()]),
        ..Filter::default()
      },
    ]);

    assert_eq!(ids(&results), ["new-note", "reaction"]);
  }

  #[test]
  fn nip91_query_intersects_tag_posting_lists() {
    let mut memory = memory(10);
    memory.add(event(
      "both",
      "alice",
      1,
      30,
      &[("t", "meme"), ("t", "cat")],
    ));
    memory.add(event("meme", "alice", 1, 20, &[("t", "meme")]));
    memory.add(event("cat", "alice", 1, 10, &[("t", "cat")]));

    let results = memory.query(&[Filter {
      tags: HashMap::from([("&t".into(), vec!["meme".into(), "cat".into()])]),
      ..Filter::default()
    }]);

    assert_eq!(ids(&results), ["both"]);
    assert_eq!(memory.tag_index_count(), 2);
  }

  #[test]
  fn lazy_tag_indexes_track_later_inserts() {
    let mut memory = memory(10);
    memory.add(event("first", "alice", 1, 10, &[("t", "rust")]));
    let filter = Filter {
      tags: HashMap::from([("#t".into(), vec!["rust".into()])]),
      ..Filter::default()
    };

    assert_eq!(ids(&memory.query(std::slice::from_ref(&filter))), ["first"]);
    memory.add(event("second", "bob", 1, 20, &[("t", "rust")]));
    assert_eq!(ids(&memory.query(&[filter])), ["second", "first"]);
  }

  #[test]
  fn query_results_refresh_event_recency() {
    let mut memory = memory(2);
    memory.add(event("old", "alice", 1, 10, &[]));
    memory.add(event("new", "bob", 1, 20, &[]));
    memory.query(&[Filter {
      ids: Some(vec!["old".into()]),
      ..Filter::default()
    }]);

    let outcome = memory.add(event("third", "carol", 1, 30, &[]));
    let AddOutcome::Inserted { evicted, .. } = outcome else {
      panic!("expected insertion");
    };
    assert_eq!(evicted.unwrap().id, "new");
    assert!(memory.contains("old"));
    assert!(!memory.contains("new"));
  }

  #[test]
  fn eviction_removes_event_from_materialized_indexes() {
    let mut memory = memory(2);
    memory.add(event("first", "alice", 1, 10, &[("t", "first")]));
    memory.add(event("second", "bob", 7, 20, &[("t", "second")]));
    let second_tag = Filter {
      tags: HashMap::from([("#t".into(), vec!["second".into()])]),
      ..Filter::default()
    };
    memory.query(std::slice::from_ref(&second_tag));
    memory.get("first");
    memory.add(event("third", "carol", 1, 30, &[]));

    assert!(memory.query(&[second_tag]).is_empty());
    assert!(
      memory
        .query(&[Filter {
          authors: Some(vec!["bob".into()]),
          ..Filter::default()
        }])
        .is_empty()
    );
  }

  #[test]
  fn time_range_includes_every_event_at_exact_bounds() {
    let mut memory = memory(10);
    memory.add(event("before", "alice", 1, 9, &[]));
    memory.add(event("exact-a", "alice", 1, 10, &[]));
    memory.add(event("exact-b", "bob", 1, 10, &[]));
    memory.add(event("after", "alice", 1, 11, &[]));

    let results = memory.query(&[Filter {
      since: Some(10),
      until: Some(10),
      ..Filter::default()
    }]);

    assert_eq!(ids(&results), ["exact-a", "exact-b"]);
  }

  #[test]
  fn lazy_tag_index_cache_stays_bounded() {
    let mut memory = memory(10);
    memory.add(event(
      "tags",
      "alice",
      1,
      10,
      &[("t", "one"), ("t", "two"), ("t", "three")],
    ));

    for value in ["one", "two", "three"] {
      memory.query(&[Filter {
        tags: HashMap::from([("#t".into(), vec![value.into()])]),
        ..Filter::default()
      }]);
    }

    assert_eq!(memory.tag_index_count(), 2);
  }
}
