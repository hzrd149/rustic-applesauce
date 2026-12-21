use super::ProfilePointer;
use crate::Filter;
use indexmap::IndexMap;
use std::collections::{HashMap, HashSet};

pub type RelayScore = fn(&str, f64, usize) -> f64;

#[derive(Clone, Copy, Debug, Default)]
pub struct SelectOptimalRelaysOptions {
  pub max_connections: usize,
  pub max_relays_per_user: Option<usize>,
  pub score: Option<RelayScore>,
}

#[derive(Default)]
struct Coverage {
  // Positions stay in input order. Removing a user advances the first
  // occurrence, so ties are always broken against the remaining pool.
  users: Vec<(usize, usize)>,
  start: usize,
  popularity: usize,
  count: usize,
}

pub fn select_optimal_relays(
  users: &[ProfilePointer],
  options: &SelectOptimalRelaysOptions,
) -> Vec<ProfilePointer> {
  let cap = options
    .max_relays_per_user
    .filter(|count| *count != 0)
    .unwrap_or(usize::MAX);
  let mut coverage: IndexMap<&str, Coverage> = IndexMap::new();
  let mut active = Vec::with_capacity(users.len());
  let mut pool = 0usize;
  for (index, user) in users.iter().enumerate() {
    active.push(!user.relays.is_empty());
    if !user.relays.is_empty() {
      pool += 1;
    }
    for (position, relay) in user.relays.iter().enumerate() {
      let entry = coverage.entry(relay).or_default();
      entry.count += 1;
      entry.popularity += 1;
      if entry.users.last().is_none_or(|(last, _)| *last != index) {
        entry.users.push((index, position));
      }
    }
  }

  let mut chosen = Vec::new();
  let mut counts: HashMap<&str, usize> = HashMap::new();
  while pool > 0 && chosen.len() < options.max_connections {
    let candidate = coverage
      .iter()
      .filter(|(_, info)| info.count > 0)
      .map(|(&relay, info)| {
        let ratio = info.count as f64 / pool as f64;
        let score = options
          .score
          .map_or(ratio, |score| score(relay, ratio, info.popularity));
        (relay, score, info.users[info.start])
      })
      .filter(|(_, score, _)| !score.is_nan())
      .reduce(|best, next| {
        if next.1 > best.1 || (next.1 == best.1 && next.2 < best.2) {
          next
        } else {
          best
        }
      });
    let Some((relay, _, _)) = candidate else {
      break;
    };
    chosen.push(relay);
    let winner = coverage
      .swap_remove(relay)
      .expect("candidate is in the coverage map");
    for (index, _) in winner.users {
      if !active[index] {
        continue;
      }
      let user = &users[index];
      let total = counts.entry(&user.pubkey).or_default();
      *total += 1;
      if *total < cap {
        continue;
      }
      active[index] = false;
      pool -= 1;
      for other in &user.relays {
        if let Some(info) = coverage.get_mut(other.as_str()) {
          info.count -= 1;
          while info.start < info.users.len() && !active[info.users[info.start].0] {
            info.start += 1;
          }
        }
      }
    }
  }

  users
    .iter()
    .map(|user| {
      let relays = chosen
        .iter()
        .filter(|r| user.relays.iter().any(|url| url == **r))
        .take(cap)
        .map(|r| (*r).to_owned())
        .collect();
      ProfilePointer {
        pubkey: user.pubkey.clone(),
        relays,
      }
    })
    .collect()
}

pub fn set_fallback_relays(users: &[ProfilePointer], fallbacks: &[String]) -> Vec<ProfilePointer> {
  let mut result = users.to_vec();
  for user in &mut result {
    if user.relays.is_empty() {
      user.relays = fallbacks.to_vec();
    }
  }
  result
}

pub fn remove_blacklisted_relays(
  users: &[ProfilePointer],
  blacklist: &[String],
) -> Vec<ProfilePointer> {
  let blocked: HashSet<_> = blacklist.iter().collect();
  let mut result = users.to_vec();
  for user in &mut result {
    user.relays.retain(|url| !blocked.contains(url));
  }
  result
}

pub type OutboxMap = IndexMap<String, Vec<ProfilePointer>>;
pub type FilterMap<F = Filter> = IndexMap<String, F>;

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
pub enum FilterSet {
  One(Filter),
  Many(Vec<Filter>),
}

impl From<Filter> for FilterSet {
  fn from(filter: Filter) -> Self {
    Self::One(filter)
  }
}

impl From<Vec<Filter>> for FilterSet {
  fn from(filters: Vec<Filter>) -> Self {
    Self::Many(filters)
  }
}

impl From<FilterSet> for Vec<Filter> {
  fn from(value: FilterSet) -> Self {
    match value {
      FilterSet::One(filter) => vec![filter],
      FilterSet::Many(filters) => filters,
    }
  }
}

pub fn group_pubkeys_by_relay(users: &[ProfilePointer]) -> OutboxMap {
  let mut map = OutboxMap::new();
  for user in users {
    for relay in &user.relays {
      map.entry(relay.clone()).or_default().push(user.clone());
    }
  }
  map
}

pub use group_pubkeys_by_relay as create_outbox_map;

pub fn create_filter_map(map: &OutboxMap, base: &Filter) -> FilterMap {
  map
    .iter()
    .map(|(relay, users)| {
      let mut filter = base.clone();
      filter.authors = Some(users.iter().map(|p| p.pubkey.clone()).collect());
      (relay.clone(), filter)
    })
    .collect()
}
