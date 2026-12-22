//! Nostr event values, filter values, and their pure matching helpers.

use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::collections::HashMap;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
/// A signed Nostr event in NIP-01 wire format.
pub struct Event {
  pub id: String,
  pub pubkey: String,
  pub created_at: u64,
  pub kind: u64,
  pub tags: Vec<Vec<String>>,
  pub content: String,
  pub sig: String,
}

// NIP-01 hashes the same fields before signing, after signing, and in an
// unsigned NIP-59 rumor. Borrow them so a store can work with all three
// without cloning content or manufacturing a signature.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct EventPayload<'a> {
  pub pubkey: &'a String,
  pub created_at: u64,
  pub kind: u64,
  pub tags: &'a [Vec<String>],
  pub content: &'a str,
}

pub trait SignableEvent {
  fn signing_payload(&self) -> EventPayload<'_>;
}

pub trait StoreEvent: SignableEvent {
  fn event_id(&self) -> &String;
}

impl SignableEvent for Event {
  fn signing_payload(&self) -> EventPayload<'_> {
    EventPayload {
      pubkey: &self.pubkey,
      created_at: self.created_at,
      kind: self.kind,
      tags: &self.tags,
      content: &self.content,
    }
  }
}

impl StoreEvent for Event {
  fn event_id(&self) -> &String {
    &self.id
  }
}

impl<T: std::ops::Deref> SignableEvent for T
where
  T::Target: SignableEvent,
{
  fn signing_payload(&self) -> EventPayload<'_> {
    self.deref().signing_payload()
  }
}

impl<T: std::ops::Deref> StoreEvent for T
where
  T::Target: StoreEvent,
{
  fn event_id(&self) -> &String {
    self.deref().event_id()
  }
}

impl EventPayload<'_> {
  pub(crate) fn has_tag_value(&self, name: &str, value: &str) -> bool {
    tags_have_value(self.tags, name, value)
  }
}

pub(crate) fn tags_have_value(tags: &[Vec<String>], name: &str, value: &str) -> bool {
  tags
    .iter()
    .any(|tag| matches!(tag.as_slice(), [n, v, ..] if n == name && v == value))
}

/// Identifies one replaceable event slot as `(kind, pubkey, d_tag)`.
///
/// The `d_tag` is empty for replaceable kinds that are not addressable.
pub type ReplaceKey = (u64, String, String);

/// Orders events newest-first with the NIP-01 lower-ID tie break.
pub fn compare_events_newest_first(a: &Event, b: &Event) -> Ordering {
  b.created_at
    .cmp(&a.created_at)
    .then_with(|| a.id.cmp(&b.id))
}

/// Returns whether `candidate` wins the NIP-01 replacement ordering.
pub fn candidate_wins(candidate: &Event, current: &Event) -> bool {
  compare_events_newest_first(candidate, current).is_lt()
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
/// A NIP-01 filter with NIP-91 AND tags used to select events.
///
/// Fields within one filter are combined with logical AND. Values within a
/// field are combined with logical OR. NIP-01 OR tag keys use `#`, while
/// NIP-91 AND tag keys use `&`, such as `#p` or `&t`.
pub struct Filter {
  /// Exact event IDs accepted by this filter.
  #[serde(skip_serializing_if = "Option::is_none")]
  pub ids: Option<Vec<String>>,
  /// Exact author public keys accepted by this filter.
  #[serde(skip_serializing_if = "Option::is_none")]
  pub authors: Option<Vec<String>>,
  /// Event kinds accepted by this filter.
  #[serde(skip_serializing_if = "Option::is_none")]
  pub kinds: Option<Vec<u64>>,
  /// Earliest accepted `created_at` timestamp, inclusive.
  #[serde(skip_serializing_if = "Option::is_none")]
  pub since: Option<u64>,
  /// Latest accepted `created_at` timestamp, inclusive.
  #[serde(skip_serializing_if = "Option::is_none")]
  pub until: Option<u64>,
  /// Maximum number of newest events returned for this filter.
  #[serde(skip_serializing_if = "Option::is_none")]
  pub limit: Option<usize>,
  /// NIP-50 text query for relays and search-capable databases.
  #[serde(skip_serializing_if = "Option::is_none")]
  pub search: Option<String>,
  /// Ordering requested from a search-capable backend.
  #[serde(skip_serializing_if = "Option::is_none")]
  pub order: Option<String>,
  /// NIP-01 and NIP-91 constraints keyed by `#<tag-name>` or `&<tag-name>`.
  #[serde(flatten)]
  pub tags: HashMap<String, Vec<String>>,
}

pub fn is_never_matching_filter(filter: &Filter) -> bool {
  filter.ids.as_ref().is_some_and(Vec::is_empty)
    || filter.authors.as_ref().is_some_and(Vec::is_empty)
    || filter.kinds.as_ref().is_some_and(Vec::is_empty)
    || filter
      .tags
      .iter()
      .any(|(key, values)| key.starts_with(['#', '&']) && values.is_empty())
}

impl Filter {
  /// Returns whether `event` satisfies every constraint in this filter.
  ///
  /// `limit` does not affect matching; it is applied by the query operation
  /// after matching events have been sorted newest-first.
  pub fn matches<E: StoreEvent + ?Sized>(&self, stored: &E) -> bool {
    // Only the original lists count. A nonempty #tag completely covered by
    // its &tag constraint contributes no additional OR requirement.
    if is_never_matching_filter(self) {
      return false;
    }
    let event = stored.signing_payload();
    if self
      .ids
      .as_ref()
      .is_some_and(|ids| !ids.contains(stored.event_id()))
    {
      return false;
    }
    if self
      .authors
      .as_ref()
      .is_some_and(|authors| !authors.contains(event.pubkey))
    {
      return false;
    }
    if self
      .kinds
      .as_ref()
      .is_some_and(|kinds| !kinds.contains(&event.kind))
    {
      return false;
    }
    if self.since.is_some_and(|since| event.created_at < since) {
      return false;
    }
    if self.until.is_some_and(|until| event.created_at > until) {
      return false;
    }

    for (key, values) in self.tags.iter().filter(|(key, _)| key.starts_with('&')) {
      let name = &key[1..];
      if !is_indexable_tag(name) || !values.iter().all(|value| event.has_tag_value(name, value)) {
        return false;
      }
    }

    for (key, values) in self.tags.iter().filter(|(key, _)| key.starts_with('#')) {
      let name = &key[1..];
      let and_values = self.tags.iter().find_map(|(key, values)| {
        key
          .strip_prefix('&')
          .filter(|and_name| *and_name == name)
          .map(|_| values)
      });
      let mut values = values
        .iter()
        .filter(|value| !and_values.is_some_and(|and_values| and_values.contains(value)));
      let Some(first) = values.next() else {
        continue;
      };
      if !is_indexable_tag(name)
        || (!event.has_tag_value(name, first)
          && !values.any(|value| event.has_tag_value(name, value)))
      {
        return false;
      }
    }

    true
  }

  /// Returns a relay-compatible copy of this NIP-91 filter.
  ///
  /// Every `&tag` value is also added to its corresponding `#tag` list. Relays
  /// without NIP-91 can then return a broader OR result which clients can
  /// post-filter locally with [`Filter::matches`].
  pub fn with_nip91_compatibility(&self) -> Self {
    let mut compatible = self.clone();
    for (key, values) in self.tags.iter().filter(|(key, _)| key.starts_with('&')) {
      if values.is_empty() {
        continue;
      }
      let or_values = compatible
        .tags
        .entry(format!("#{}", &key[1..]))
        .or_default();
      for value in values {
        if !or_values.contains(value) {
          or_values.push(value.clone());
        }
      }
    }
    compatible
  }
}

pub(crate) fn is_indexable_tag(name: &str) -> bool {
  name.len() == 1 && name.as_bytes()[0].is_ascii_alphabetic()
}

impl Event {
  /// Returns whether this event contains `value` in a tag named `name`.
  pub fn has_tag_value(&self, name: &str, value: &str) -> bool {
    self.signing_payload().has_tag_value(name, value)
  }

  /// Returns the slot this event replaces, or `None` for append-only events.
  ///
  /// This supports kinds `0`, `3`, `10000..20000`, and addressable kinds
  /// `30000..40000`. Addressable event keys include their `d` tag value.
  pub fn replace_key(&self) -> Option<ReplaceKey> {
    let k = self.kind;
    if k == 0 || k == 3 || (10_000..20_000).contains(&k) {
      Some((k, self.pubkey.clone(), String::new()))
    } else if (30_000..40_000).contains(&k) {
      let d = self
        .tags
        .iter()
        .find(|t| t.first().is_some_and(|n| n == "d"))
        .and_then(|t| t.get(1))
        .cloned()
        .unwrap_or_default();
      Some((k, self.pubkey.clone(), d))
    } else {
      None
    }
  }

  /// Returns at most `n` content characters with newlines replaced by spaces.
  ///
  /// This counts Unicode characters rather than bytes, so truncation cannot
  /// split a UTF-8 code point.
  pub fn snippet(&self, n: usize) -> String {
    self
      .content
      .chars()
      .take(n)
      .collect::<String>()
      .replace('\n', " ")
  }
}

#[cfg(test)]
mod tests {
  use super::{Event, Filter};
  use std::collections::HashMap;

  fn event() -> Event {
    Event {
      id: "event-id".into(),
      pubkey: "author".into(),
      created_at: 100,
      kind: 1,
      tags: vec![vec!["p".into(), "mentioned".into()]],
      content: "hello".into(),
      sig: "signature".into(),
    }
  }

  #[test]
  fn filter_matches_all_constraints() {
    let filter = Filter {
      authors: Some(vec!["author".into()]),
      kinds: Some(vec![1]),
      since: Some(50),
      until: Some(150),
      tags: HashMap::from([("#p".into(), vec!["mentioned".into()])]),
      ..Filter::default()
    };

    assert!(filter.matches(&event()));
  }

  #[test]
  fn filter_rejects_when_one_constraint_fails() {
    let filter = Filter {
      kinds: Some(vec![0]),
      tags: HashMap::from([("#p".into(), vec!["mentioned".into()])]),
      ..Filter::default()
    };

    assert!(!filter.matches(&event()));
  }

  #[test]
  fn nip91_requires_every_and_value_and_remaining_or_value() {
    let mut event = event();
    event.tags.extend([
      vec!["t".into(), "meme".into()],
      vec!["t".into(), "cat".into()],
      vec!["t".into(), "black".into()],
    ]);
    let filter = Filter {
      tags: HashMap::from([
        ("&t".into(), vec!["meme".into(), "cat".into()]),
        (
          "#t".into(),
          vec!["meme".into(), "cat".into(), "black".into(), "white".into()],
        ),
      ]),
      ..Filter::default()
    };

    assert!(filter.matches(&event));
    event
      .tags
      .retain(|tag| tag.get(1).is_none_or(|value| value != "black"));
    assert!(!filter.matches(&event));
  }

  #[test]
  fn nip91_ignores_or_condition_when_and_removes_every_value() {
    let mut event = event();
    event.tags.push(vec!["t".into(), "meme".into()]);
    let filter = Filter {
      tags: HashMap::from([
        ("&t".into(), vec!["meme".into()]),
        ("#t".into(), vec!["meme".into()]),
      ]),
      ..Filter::default()
    };

    assert!(filter.matches(&event));
  }

  #[test]
  fn nip91_compatibility_copies_and_values_into_or_values() {
    let filter = Filter {
      tags: HashMap::from([
        ("&t".into(), vec!["meme".into(), "cat".into()]),
        ("#t".into(), vec!["black".into()]),
      ]),
      ..Filter::default()
    };

    let compatible = filter.with_nip91_compatibility();
    assert_eq!(compatible.tags["#t"], ["black", "meme", "cat"]);
  }
}
