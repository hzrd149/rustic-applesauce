use super::{Event, EventStore, Filter, ObservableExt, Rx, authored, tagged};
use crate::{
  common::helpers::{
    MessageError, create_conversation_identifier, get_conversation_identifier_from_message,
    get_conversation_participants, get_gift_wrap_rumor, get_legacy_message_correspondent,
    get_wrapped_message_parent, is_gift_wrap_unlocked, is_wrapped_message,
  },
  helpers::{CachedEvent, get_tag_value},
  rx::observable::{watch_event_updates, watch_events_updates},
};
use indexmap::IndexMap;
use std::collections::HashSet;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessageGroup {
  pub id: String,
  pub participants: Vec<String>,
  pub last_message: Event,
}

fn groups(messages: Vec<Event>) -> Vec<MessageGroup> {
  let mut result = IndexMap::new();
  // Both message models sort newest first, so the first entry wins each group.
  for message in messages {
    if let Ok(participants) = get_conversation_participants(&message) {
      let id = create_conversation_identifier(&participants);
      result.entry(id.clone()).or_insert(MessageGroup {
        id,
        participants,
        last_message: message,
      });
    }
  }
  result.into_values().collect()
}

#[test]
fn conversation_groups_skip_unrelated_kinds_without_losing_valid_messages() {
  use super::tests::{BOB, event};

  let valid = event(1, 4, &[&["p", BOB]]);
  let unrelated = event(2, 1, &[&["p", BOB]]);
  let grouped = groups(vec![unrelated, valid.clone()]);
  assert_eq!(grouped.len(), 1);
  assert_eq!(grouped[0].last_message, valid);
}

fn threads(mut messages: Vec<Event>) -> Vec<Event> {
  let parents: HashSet<_> = messages
    .iter()
    .flat_map(|m| {
      let refs = m
        .tags
        .iter()
        .filter(|tag| tag.first().is_some_and(|k| k == "e"))
        .filter_map(|tag| tag.get(1))
        .cloned();
      // Legacy messages can list multiple parents. A wrapped message's parent
      // is its first e tag.
      refs.take(if m.kind == 4 { usize::MAX } else { 1 })
    })
    .collect();
  messages.retain(|m| get_tag_value(m, "e").is_none_or(str::is_empty) && parents.contains(&m.id));
  messages
}

pub fn legacy_messages_groups(store: &EventStore, user: &str) -> Rx<Vec<MessageGroup>> {
  store
    .timeline(&[tagged(&[4], "p", user), authored(&[4], user)])
    .map(groups)
    .into_cloneable_boxed()
}

fn direct_messages(user: &str, peer: &str) -> [Filter; 2] {
  [(user, peer), (peer, user)].map(|(author, recipient)| {
    let mut filter = tagged(&[4], "p", recipient);
    filter.authors = Some(vec![author.to_owned()]);
    filter
  })
}

pub fn legacy_messages_group(store: &EventStore, user: &str, peer: &str) -> Rx<Vec<Event>> {
  store.timeline(&direct_messages(user, peer))
}

pub fn legacy_message_threads(store: &EventStore, user: &str, peer: &str) -> Rx<Vec<Event>> {
  legacy_messages_group(store, user, peer)
    .map(threads)
    .into_cloneable_boxed()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("legacy message has no correspondent")]
pub struct MissingCorrespondent;

pub fn legacy_message_replies(
  store: &EventStore,
  user: &str,
  message: &Event,
) -> Result<Rx<Vec<Event>>, MissingCorrespondent> {
  let peer = get_legacy_message_correspondent(message, user)
    .filter(|pk| !pk.is_empty())
    .ok_or(MissingCorrespondent)?;
  let mut filters = direct_messages(user, peer);
  for filter in &mut filters {
    filter.tags.insert("#e".into(), vec![message.id.clone()]);
  }
  Ok(store.timeline(&filters))
}

pub fn gift_wraps_model(store: &EventStore, user: &str, unlocked: Option<bool>) -> Rx<Vec<Event>> {
  let gifts = watch_events_updates(store.timeline(&[tagged(&[1059], "p", user)]), store);
  let Some(unlocked) = unlocked else {
    return gifts;
  };
  let store = store.clone();
  gifts
    .map(move |mut values| {
      values.retain(|event| {
        store
          .get_cached_event(&event.id)
          .as_ref()
          .is_some_and(is_gift_wrap_unlocked)
          == unlocked
      });
      values
    })
    .into_cloneable_boxed()
}

pub enum GiftWrapSource<'a> {
  Id(&'a str),
  Event(&'a Event),
  Cached(&'a CachedEvent),
}

impl<'a> From<&'a str> for GiftWrapSource<'a> {
  fn from(value: &'a str) -> Self {
    Self::Id(value)
  }
}
impl<'a> From<&'a String> for GiftWrapSource<'a> {
  fn from(value: &'a String) -> Self {
    Self::Id(value)
  }
}
impl<'a> From<&'a Event> for GiftWrapSource<'a> {
  fn from(value: &'a Event) -> Self {
    Self::Event(value)
  }
}
impl<'a> From<&'a CachedEvent> for GiftWrapSource<'a> {
  fn from(value: &'a CachedEvent) -> Self {
    Self::Cached(value)
  }
}

pub fn gift_wrap_rumor_model<'a>(
  store: &EventStore,
  gift: impl Into<GiftWrapSource<'a>>,
) -> Rx<Option<Event>> {
  observe_gift_rumor(store, gift.into())
}

fn observe_gift_rumor(store: &EventStore, gift: GiftWrapSource<'_>) -> Rx<Option<Event>> {
  let (source, detached) = match gift {
    GiftWrapSource::Id(id) => (store.event(id), None),
    GiftWrapSource::Event(event) => (super::once(Some(event.clone())), None),
    GiftWrapSource::Cached(cached) => (super::once(Some((**cached).clone())), Some(cached.clone())),
  };
  let source = watch_event_updates(source, store);
  let store = store.clone();
  source
    .map(move |event| {
      event
        .and_then(|e| store.get_cached_event(&e.id).filter(|cached| **cached == e))
        .as_ref()
        .or(detached.as_ref())
        .and_then(get_gift_wrap_rumor)
    })
    .into_cloneable_boxed()
}

pub fn wrapped_messages_model(store: &EventStore, user: &str) -> Rx<Vec<Event>> {
  let gifts = gift_wraps_model(store, user, None);
  let store = store.clone();
  let user = user.to_owned();
  gifts
    .map(move |events| {
      let mut unique = IndexMap::new();
      for gift in events {
        if let Some(cached) = store.get_cached_event(&gift.id)
          && let Some(rumor) = get_gift_wrap_rumor(&cached)
          && is_wrapped_message(&rumor)
          && get_conversation_participants(&rumor).is_ok_and(|peers| peers.contains(&user))
        {
          unique.insert(rumor.id.clone(), rumor);
        }
      }
      let mut messages: Vec<Event> = unique.into_values().collect();
      messages.sort_by_key(|event| std::cmp::Reverse(event.created_at));
      messages
    })
    .into_cloneable_boxed()
}

pub fn wrapped_messages_groups(store: &EventStore, user: &str) -> Rx<Vec<MessageGroup>> {
  wrapped_messages_model(store, user)
    .map(groups)
    .into_cloneable_boxed()
}

pub enum Participants<'a> {
  Identifier(&'a str),
  List(&'a [String]),
}

impl<'a> From<&'a str> for Participants<'a> {
  fn from(value: &'a str) -> Self {
    Self::Identifier(value)
  }
}

impl<'a> From<&'a [String]> for Participants<'a> {
  fn from(value: &'a [String]) -> Self {
    Self::List(value)
  }
}

impl Participants<'_> {
  fn conversation_id(self, user: &str) -> String {
    let mut peers = match self {
      Self::Identifier(value) => value.split(':').map(str::to_owned).collect(),
      Self::List(peers) => peers.to_vec(),
    };
    peers.push(user.to_owned());
    create_conversation_identifier(&peers)
  }
}

pub fn wrapped_messages_group<'a>(
  store: &EventStore,
  user: &str,
  participants: impl Into<Participants<'a>>,
) -> Rx<Vec<Event>> {
  let id = participants.into().conversation_id(user);
  wrapped_messages_model(store, user)
    .map(move |mut messages| {
      messages
        .retain(|m| get_conversation_identifier_from_message(m).is_ok_and(|value| value == id));
      messages
    })
    .into_cloneable_boxed()
}

pub fn wrapped_message_threads<'a>(
  store: &EventStore,
  user: &str,
  participants: impl Into<Participants<'a>>,
) -> Rx<Vec<Event>> {
  wrapped_messages_group(store, user, participants)
    .map(threads)
    .into_cloneable_boxed()
}

pub fn wrapped_message_replies(
  store: &EventStore,
  user: &str,
  message: &Event,
) -> Result<Rx<Vec<Event>>, MessageError> {
  let conversation = get_conversation_identifier_from_message(message)?;
  let parent = message.id.clone();
  Ok(
    wrapped_messages_group(store, user, conversation.as_str())
      .map(move |mut messages| {
        messages.retain(|m| get_wrapped_message_parent(m) == Some(parent.as_str()));
        messages
      })
      .into_cloneable_boxed(),
  )
}
