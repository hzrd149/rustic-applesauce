use crate::{
  Event, Filter,
  event::{EventPayload, StoreEvent, is_indexable_tag},
};
use indexmap::IndexSet;
use std::collections::{HashMap, HashSet};
use std::hash::Hash;

pub use crate::event::is_never_matching_filter;

pub const INDEXABLE_TAGS: &str = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";

pub fn indexable_tags<E: StoreEvent + ?Sized>(event: &E) -> impl Iterator<Item = (&str, &str)> {
  event.signing_payload().tags.iter().filter_map(|tag| {
    let [name, value, ..] = tag.as_slice() else {
      return None;
    };
    is_indexable_tag(name).then_some((name.as_str(), value.as_str()))
  })
}

pub fn get_indexable_tags<E: StoreEvent + ?Sized>(event: &E) -> IndexSet<String> {
  indexable_tags(event)
    .map(|(name, value)| format!("{name}:{value}"))
    .collect()
}

pub fn match_filter<E: StoreEvent + ?Sized>(filter: &Filter, event: &E) -> bool {
  filter.matches(event)
}
pub fn match_filters<E: StoreEvent + ?Sized>(filters: &[Filter], event: &E) -> bool {
  filters.iter().any(|f| f.matches(event))
}
pub fn has_and_tags(filter: &Filter) -> bool {
  filter
    .tags
    .iter()
    .any(|(key, values)| key.starts_with('&') && !values.is_empty())
}
pub fn add_and_tags_to_or_tags(filter: &Filter) -> Filter {
  filter.with_nip91_compatibility()
}

enum Membership<T> {
  Small(Vec<T>),
  Large(HashSet<T>),
}

impl<T: Eq + Hash + Clone> Membership<T> {
  fn new(values: &[T]) -> Self {
    if values.len() > 16 {
      Self::Large(values.iter().cloned().collect())
    } else {
      Self::Small(values.to_vec())
    }
  }

  fn contains(&self, value: &T) -> bool {
    match self {
      Self::Small(list) => list.contains(value),
      Self::Large(set) => set.contains(value),
    }
  }
}

struct TagCondition {
  name: String,
  all: HashSet<String>,
  any: Option<Membership<String>>,
}

impl TagCondition {
  fn matches(&self, event: &EventPayload<'_>) -> bool {
    if !is_indexable_tag(&self.name) {
      return false;
    }
    if !self.all.iter().all(|v| event.has_tag_value(&self.name, v)) {
      return false;
    }
    self.any.as_ref().is_none_or(|any| {
      event
        .tags
        .iter()
        .any(|t| t.first() == Some(&self.name) && t.get(1).is_some_and(|v| any.contains(v)))
    })
  }
}

pub trait FilterMatcher<E: StoreEvent + ?Sized = Event>:
  Fn(&E) -> bool + Send + Sync + 'static
{
}

impl<E: StoreEvent + ?Sized, F: Fn(&E) -> bool + Send + Sync + 'static> FilterMatcher<E> for F {}

// Snapshot all lists and compile overlapping AND/OR conditions only once.
// Rust 2024 precise capture lets callers freely mutate or drop the input.
pub fn compile_filter<E: StoreEvent + ?Sized>(filter: &Filter) -> impl FilterMatcher<E> + use<E> {
  let check = (!is_never_matching_filter(filter)).then(|| compile_possible_filter::<E>(filter));
  move |event: &E| check.as_ref().is_some_and(|check| check(event))
}

fn compile_possible_filter<E: StoreEvent + ?Sized>(
  filter: &Filter,
) -> impl FilterMatcher<E> + use<E> {
  let ids = filter.ids.as_deref().map(Membership::new);
  let authors = filter.authors.as_deref().map(Membership::new);
  let kinds = filter.kinds.as_deref().map(Membership::new);
  let since = filter.since.unwrap_or_default();
  let until = filter.until.unwrap_or(u64::MAX);
  let mut conditions = Vec::new();
  let names: HashSet<_> = filter
    .tags
    .keys()
    .filter_map(|k| k.strip_prefix(['#', '&']))
    .collect();
  for name in names {
    let all: HashSet<_> = filter
      .tags
      .get(&format!("&{name}"))
      .into_iter()
      .flatten()
      .cloned()
      .collect();
    let any: Vec<_> = filter
      .tags
      .get(&format!("#{name}"))
      .into_iter()
      .flatten()
      .filter(|v| !all.contains(*v))
      .cloned()
      .collect();
    conditions.push(TagCondition {
      name: name.into(),
      all,
      any: (!any.is_empty()).then(|| Membership::new(&any)),
    });
  }
  move |stored: &E| {
    let event = stored.signing_payload();
    ids.as_ref().is_none_or(|v| v.contains(stored.event_id()))
      && kinds.as_ref().is_none_or(|v| v.contains(&event.kind))
      && authors.as_ref().is_none_or(|v| v.contains(event.pubkey))
      && (since..=until).contains(&event.created_at)
      && conditions.iter().all(|condition| condition.matches(&event))
  }
}

pub fn compile_filters<E: StoreEvent + ?Sized>(
  filters: &[Filter],
) -> impl FilterMatcher<E> + use<E> {
  let matchers: Vec<_> = filters.iter().map(compile_filter::<E>).collect();
  move |event: &E| matchers.iter().any(|check| check(event))
}

fn union<'a, T: Clone + Hash + Eq + 'a>(lists: impl Iterator<Item = &'a Vec<T>>) -> Option<Vec<T>> {
  let mut union = lists.peekable();
  union.peek()?;
  Some(
    union
      .flatten()
      .collect::<IndexSet<_>>()
      .into_iter()
      .cloned()
      .collect(),
  )
}

pub fn merge_filters(filters: &[Filter]) -> Filter {
  let mut tags: HashMap<&str, IndexSet<&String>> = HashMap::new();
  for filter in filters {
    for (name, values) in &filter.tags {
      if name.starts_with(['#', '&']) {
        tags.entry(name).or_default().extend(values);
      }
    }
  }
  Filter {
    ids: union(filters.iter().filter_map(|f| f.ids.as_ref())),
    authors: union(filters.iter().filter_map(|f| f.authors.as_ref())),
    kinds: union(filters.iter().filter_map(|f| f.kinds.as_ref())),
    since: filters
      .iter()
      .filter_map(|f| f.since)
      .filter(|v| *v != 0)
      .min(),
    until: filters
      .iter()
      .filter_map(|f| f.until)
      .filter(|v| *v != 0)
      .max(),
    limit: filters
      .iter()
      .filter_map(|f| f.limit)
      .filter(|v| *v != 0)
      .max(),
    tags: tags
      .into_iter()
      .map(|(k, values)| (k.into(), values.into_iter().cloned().collect()))
      .collect(),
    ..Filter::default()
  }
}

pub fn is_filter_equal<T: PartialEq + ?Sized>(a: &T, b: &T) -> bool {
  a == b
}
