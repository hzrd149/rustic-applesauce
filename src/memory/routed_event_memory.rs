use super::{AddOutcome, EventMemory};
use crate::event::{Event, Filter, compare_events_newest_first};
use lru::LruCache;
use std::collections::{HashMap, HashSet};
use std::hash::Hash;
use std::num::NonZeroUsize;
use std::sync::Arc;

/// Selects the existing buckets that may satisfy a filter.
///
/// Routers should return [`BucketSelection::All`] unless they can conservatively
/// identify every possible matching bucket. Queries never create missing
/// buckets.
pub enum BucketSelection<K> {
  All,
  Keys(Vec<K>),
}

/// Assigns events to one owned bucket key and optionally prunes filter queries.
pub trait EventRouter {
  type BucketKey: Clone + Eq + Hash;

  /// Returns the single bucket that owns `event`.
  fn route_event(&self, event: &Event) -> Self::BucketKey;

  /// Returns the buckets that may contain matches for `filter`.
  fn route_filter(&self, _filter: &Filter) -> BucketSelection<Self::BucketKey> {
    BucketSelection::All
  }
}

/// The result of adding an event to a [`RoutedEventMemory`].
#[derive(Debug)]
pub enum RoutedAddOutcome {
  /// The ID was already retained. The original event and its bucket were touched.
  Existing(Arc<Event>),
  /// The event was inserted and may have displaced local events or a whole bucket.
  Inserted {
    event: Arc<Event>,
    evicted: Vec<Arc<Event>>,
    bucket_created: bool,
    bucket_evicted: bool,
  },
}

/// Summary of explicitly rerouting retained events with the current router state.
#[derive(Debug, Default)]
pub struct RebucketOutcome {
  pub moved: usize,
  pub evicted: Vec<Arc<Event>>,
  pub buckets_created: usize,
  pub buckets_retired: usize,
}

/// A route-one collection of independently bounded [`EventMemory`] buckets.
///
/// Buckets are created only by [`RoutedEventMemory::add`] and are themselves
/// retained in a bounded LRU. Successful adds, gets, and final query results
/// touch bucket recency; merely scanning a bucket does not.
pub struct RoutedEventMemory<R, F>
where
  R: EventRouter,
  F: FnMut(&R::BucketKey) -> EventMemory,
{
  router: R,
  make_bucket: F,
  buckets: LruCache<R::BucketKey, EventMemory>,
  locations: HashMap<String, R::BucketKey>,
}

impl<R, F> RoutedEventMemory<R, F>
where
  R: EventRouter,
  F: FnMut(&R::BucketKey) -> EventMemory,
{
  pub fn new(max_buckets: NonZeroUsize, router: R, make_bucket: F) -> Self {
    Self {
      router,
      make_bucket,
      buckets: LruCache::new(max_buckets),
      locations: HashMap::new(),
    }
  }

  pub fn len(&self) -> usize {
    self.locations.len()
  }

  pub fn is_empty(&self) -> bool {
    self.locations.is_empty()
  }

  pub fn bucket_count(&self) -> usize {
    self.buckets.len()
  }

  pub fn contains(&self, id: &str) -> bool {
    self.locations.contains_key(id)
  }

  pub fn contains_bucket(&self, key: &R::BucketKey) -> bool {
    self.buckets.contains(key)
  }

  pub fn router(&self) -> &R {
    &self.router
  }

  /// Mutating routing state does not move retained events until `rebucket` runs.
  pub fn router_mut(&mut self) -> &mut R {
    &mut self.router
  }

  pub fn get(&mut self, id: &str) -> Option<Arc<Event>> {
    let key = self.locations.get(id)?.clone();
    self.buckets.get_mut(&key)?.get(id)
  }

  pub fn add(&mut self, event: Arc<Event>) -> RoutedAddOutcome {
    if let Some(key) = self.locations.get(&event.id).cloned() {
      if let Some(existing) = self
        .buckets
        .get_mut(&key)
        .and_then(|bucket| bucket.get(&event.id))
      {
        return RoutedAddOutcome::Existing(existing);
      }
      self.locations.remove(&event.id);
    }

    let key = self.router.route_event(&event);
    if self.buckets.contains(&key) {
      let outcome = self.buckets.get_mut(&key).unwrap().add(event);
      return self.finish_add(key, outcome, false, None);
    }

    let mut bucket = (self.make_bucket)(&key);
    assert!(
      bucket.is_empty(),
      "RoutedEventMemory bucket factories must return empty EventMemory instances"
    );
    let outcome = bucket.add(event);
    let displaced = self.buckets.push(key.clone(), bucket);
    self.finish_add(key, outcome, true, displaced)
  }

  pub fn remove(&mut self, id: &str) -> Option<Arc<Event>> {
    let key = self.locations.get(id)?.clone();
    let (event, empty) = {
      let bucket = self.buckets.peek_mut(&key)?;
      let event = bucket.remove(id)?;
      (event, bucket.is_empty())
    };
    self.locations.remove(id);
    if empty {
      self.buckets.pop(&key);
    }
    Some(event)
  }

  /// Removes a bucket and every event it owns without touching other buckets.
  pub fn remove_bucket(&mut self, key: &R::BucketKey) -> Vec<Arc<Event>> {
    let Some(bucket) = self.buckets.pop(key) else {
      return Vec::new();
    };
    self.forget_bucket(key, bucket)
  }

  /// Runs filters with global limits, ordering, deduplication, and LRU touching.
  pub fn query(&mut self, filters: &[Filter]) -> Vec<Arc<Event>> {
    let mut matched = HashMap::new();

    for filter in filters {
      let keys = self.selected_keys(filter);
      let mut candidates = HashMap::new();
      for key in keys {
        let Some(bucket) = self.buckets.peek_mut(&key) else {
          continue;
        };
        for event in bucket.query_unlimited_untouched(filter) {
          candidates.entry(event.id.clone()).or_insert(event);
        }
      }

      let mut candidates: Vec<Arc<Event>> = candidates.into_values().collect();
      sort_events_newest_first(&mut candidates);
      candidates.truncate(filter.limit.unwrap_or(usize::MAX));
      for event in candidates {
        matched.entry(event.id.clone()).or_insert(event);
      }
    }

    let mut results: Vec<Arc<Event>> = matched.into_values().collect();
    sort_events_newest_first(&mut results);
    for event in results.iter().rev() {
      let Some(key) = self.locations.get(&event.id).cloned() else {
        continue;
      };
      if let Some(bucket) = self.buckets.get_mut(&key) {
        bucket.touch(&event.id);
      }
    }
    results
  }

  /// Re-evaluates every retained event with the current router state.
  ///
  /// This is intended for routing policies such as live age tiers whose bucket
  /// assignment can change after insertion. Moves are inserted oldest-first so
  /// newer events win if the new layout exceeds its configured capacities.
  pub fn rebucket(&mut self) -> RebucketOutcome {
    let mut moves = Vec::new();
    for (source, bucket) in self.buckets.iter() {
      for event in bucket.retained_events() {
        let destination = self.router.route_event(&event);
        if destination != *source {
          moves.push((source.clone(), event));
        }
      }
    }
    moves.sort_unstable_by(|(_, a), (_, b)| {
      a.created_at
        .cmp(&b.created_at)
        .then_with(|| b.id.cmp(&a.id))
    });

    let mut outcome = RebucketOutcome {
      moved: moves.len(),
      ..RebucketOutcome::default()
    };

    for (source, event) in &moves {
      if let Some(bucket) = self.buckets.peek_mut(source) {
        bucket.remove(&event.id);
      }
      self.locations.remove(&event.id);
    }

    let empty: Vec<R::BucketKey> = self
      .buckets
      .iter()
      .filter_map(|(key, bucket)| bucket.is_empty().then_some(key.clone()))
      .collect();
    for key in empty {
      self.buckets.pop(&key);
      outcome.buckets_retired += 1;
    }

    for (_, event) in moves {
      match self.add(event) {
        RoutedAddOutcome::Existing(_) => {}
        RoutedAddOutcome::Inserted {
          evicted,
          bucket_created,
          bucket_evicted,
          ..
        } => {
          outcome.evicted.extend(evicted);
          outcome.buckets_created += usize::from(bucket_created);
          outcome.buckets_retired += usize::from(bucket_evicted);
        }
      }
    }

    outcome
  }

  fn selected_keys(&self, filter: &Filter) -> Vec<R::BucketKey> {
    match self.router.route_filter(filter) {
      BucketSelection::All => self.buckets.iter().map(|(key, _)| key.clone()).collect(),
      BucketSelection::Keys(keys) => {
        let mut unique = HashSet::new();
        keys
          .into_iter()
          .filter(|key| unique.insert(key.clone()) && self.buckets.contains(key))
          .collect()
      }
    }
  }

  fn finish_add(
    &mut self,
    key: R::BucketKey,
    outcome: AddOutcome,
    bucket_created: bool,
    displaced: Option<(R::BucketKey, EventMemory)>,
  ) -> RoutedAddOutcome {
    let mut evicted = Vec::new();
    let bucket_evicted = displaced.is_some();
    if let Some((displaced_key, bucket)) = displaced {
      evicted.extend(self.forget_bucket(&displaced_key, bucket));
    }

    match outcome {
      AddOutcome::Existing(event) => {
        self.locations.insert(event.id.clone(), key);
        RoutedAddOutcome::Existing(event)
      }
      AddOutcome::Inserted {
        event,
        evicted: local_eviction,
      } => {
        if let Some(local_eviction) = local_eviction {
          self.locations.remove(&local_eviction.id);
          evicted.push(local_eviction);
        }
        self.locations.insert(event.id.clone(), key);
        RoutedAddOutcome::Inserted {
          event,
          evicted,
          bucket_created,
          bucket_evicted,
        }
      }
    }
  }

  fn forget_bucket(&mut self, key: &R::BucketKey, bucket: EventMemory) -> Vec<Arc<Event>> {
    let events = bucket.retained_events();
    for event in &events {
      if self.locations.get(&event.id) == Some(key) {
        self.locations.remove(&event.id);
      }
    }
    events
  }
}

fn sort_events_newest_first(events: &mut [Arc<Event>]) {
  events.sort_unstable_by(|a, b| compare_events_newest_first(a, b));
}

#[cfg(test)]
mod tests {
  use super::{BucketSelection, EventRouter, RoutedAddOutcome, RoutedEventMemory};
  use crate::{Event, EventMemory, Filter};
  use std::num::NonZeroUsize;
  use std::sync::Arc;

  struct KindRouter;

  impl EventRouter for KindRouter {
    type BucketKey = u64;

    fn route_event(&self, event: &Event) -> Self::BucketKey {
      event.kind
    }

    fn route_filter(&self, filter: &Filter) -> BucketSelection<Self::BucketKey> {
      filter
        .kinds
        .clone()
        .map_or(BucketSelection::All, BucketSelection::Keys)
    }
  }

  struct WindowRouter {
    width: u64,
  }

  impl EventRouter for WindowRouter {
    type BucketKey = u64;

    fn route_event(&self, event: &Event) -> Self::BucketKey {
      event.created_at / self.width
    }
  }

  fn event(id: &str, kind: u64, created_at: u64) -> Arc<Event> {
    Arc::new(Event {
      id: id.into(),
      pubkey: "author".into(),
      created_at,
      kind,
      tags: Vec::new(),
      content: String::new(),
      sig: String::new(),
    })
  }

  fn memory(capacity: usize) -> EventMemory {
    EventMemory::new(
      NonZeroUsize::new(capacity).unwrap(),
      NonZeroUsize::new(4).unwrap(),
    )
  }

  fn ids(events: &[Arc<Event>]) -> Vec<&str> {
    events.iter().map(|event| event.id.as_str()).collect()
  }

  #[test]
  fn creates_buckets_lazily_and_evicts_the_least_recently_used_bucket() {
    let mut routed =
      RoutedEventMemory::new(NonZeroUsize::new(2).unwrap(), KindRouter, |_| memory(2));

    routed.add(event("one", 1, 10));
    routed.add(event("two", 2, 20));
    assert_eq!(routed.get("one").unwrap().id, "one");

    let RoutedAddOutcome::Inserted {
      evicted,
      bucket_created,
      bucket_evicted,
      ..
    } = routed.add(event("three", 3, 30))
    else {
      panic!("expected insertion");
    };

    assert!(bucket_created);
    assert!(bucket_evicted);
    assert_eq!(ids(&evicted), ["two"]);
    assert!(routed.contains("one"));
    assert!(!routed.contains("two"));
    assert!(routed.contains_bucket(&1));
    assert!(!routed.contains_bucket(&2));
    assert!(routed.contains_bucket(&3));

    assert!(
      routed
        .query(&[Filter {
          kinds: Some(vec![2]),
          ..Filter::default()
        }])
        .is_empty()
    );
    assert_eq!(routed.bucket_count(), 2);
  }

  #[test]
  fn local_eviction_cleans_the_global_location_directory() {
    let mut routed = RoutedEventMemory::new(NonZeroUsize::new(2).unwrap(), KindRouter, |kind| {
      memory(if *kind == 1 { 1 } else { 2 })
    });

    routed.add(event("old", 1, 10));
    let RoutedAddOutcome::Inserted {
      evicted,
      bucket_evicted,
      ..
    } = routed.add(event("new", 1, 20))
    else {
      panic!("expected insertion");
    };

    assert!(!bucket_evicted);
    assert_eq!(ids(&evicted), ["old"]);
    assert!(!routed.contains("old"));
    assert!(routed.contains("new"));
    assert_eq!(routed.len(), 1);
  }

  #[test]
  fn query_applies_limits_globally_and_touches_only_final_results() {
    let mut routed =
      RoutedEventMemory::new(NonZeroUsize::new(3).unwrap(), KindRouter, |_| memory(2));
    routed.add(event("old", 1, 10));
    routed.add(event("newest", 1, 30));
    routed.add(event("middle", 2, 20));

    let results = routed.query(&[Filter {
      limit: Some(2),
      ..Filter::default()
    }]);
    assert_eq!(ids(&results), ["newest", "middle"]);

    routed.add(event("latest", 1, 40));
    assert!(!routed.contains("old"));
    assert!(routed.contains("newest"));
    assert!(routed.contains("latest"));
  }

  #[test]
  fn query_results_refresh_bucket_recency_but_scanned_buckets_do_not() {
    let mut routed =
      RoutedEventMemory::new(NonZeroUsize::new(2).unwrap(), KindRouter, |_| memory(2));
    routed.add(event("one", 1, 10));
    routed.add(event("two", 2, 20));

    assert_eq!(
      ids(&routed.query(&[Filter {
        kinds: Some(vec![1]),
        ..Filter::default()
      }])),
      ["one"]
    );
    routed.add(event("three", 3, 30));

    assert!(routed.contains("one"));
    assert!(!routed.contains("two"));
  }

  #[test]
  fn duplicate_id_keeps_its_original_event_and_route() {
    let mut routed =
      RoutedEventMemory::new(NonZeroUsize::new(2).unwrap(), KindRouter, |_| memory(2));
    routed.add(event("same", 1, 10));

    let RoutedAddOutcome::Existing(existing) = routed.add(event("same", 2, 20)) else {
      panic!("expected duplicate");
    };

    assert_eq!(existing.kind, 1);
    assert_eq!(routed.bucket_count(), 1);
    assert!(routed.contains_bucket(&1));
    assert!(!routed.contains_bucket(&2));
  }

  #[test]
  fn rebucket_uses_updated_consumer_routing_logic() {
    let mut routed = RoutedEventMemory::new(
      NonZeroUsize::new(4).unwrap(),
      WindowRouter { width: 10 },
      |_| memory(10),
    );
    routed.add(event("five", 1, 5));
    routed.add(event("fifteen", 1, 15));
    routed.add(event("twenty-five", 1, 25));
    assert_eq!(routed.bucket_count(), 3);

    routed.router_mut().width = 20;
    let outcome = routed.rebucket();

    assert_eq!(outcome.moved, 2);
    assert!(outcome.evicted.is_empty());
    assert_eq!(routed.bucket_count(), 2);
    assert_eq!(routed.len(), 3);
    assert_eq!(
      ids(&routed.query(&[Filter::default()])),
      ["twenty-five", "fifteen", "five"]
    );
  }

  #[test]
  fn rebucket_reports_evictions_when_new_routes_exceed_bucket_capacity() {
    let mut routed = RoutedEventMemory::new(
      NonZeroUsize::new(2).unwrap(),
      WindowRouter { width: 20 },
      |_| memory(10),
    );
    routed.add(event("five", 1, 5));
    routed.add(event("fifteen", 1, 15));
    routed.add(event("twenty-five", 1, 25));
    routed.add(event("thirty-five", 1, 35));

    routed.router_mut().width = 10;
    let outcome = routed.rebucket();

    assert_eq!(outcome.moved, 3);
    assert_eq!(ids(&outcome.evicted), ["five", "fifteen"]);
    assert!(!routed.contains("five"));
    assert!(!routed.contains("fifteen"));
    assert!(routed.contains("twenty-five"));
    assert!(routed.contains("thirty-five"));
    assert_eq!(routed.bucket_count(), 2);
  }

  #[test]
  fn removing_a_bucket_cleans_every_location() {
    let mut routed =
      RoutedEventMemory::new(NonZeroUsize::new(2).unwrap(), KindRouter, |_| memory(3));
    routed.add(event("one", 1, 10));
    routed.add(event("another", 1, 20));

    let removed = routed.remove_bucket(&1);

    assert_eq!(ids(&removed), ["one", "another"]);
    assert!(routed.is_empty());
    assert_eq!(routed.bucket_count(), 0);
  }
}
