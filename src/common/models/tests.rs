use super::*;
use crate::{common::helpers as h, rx::Subscription, store::EventStoreOptions};
use parking_lot::Mutex;
use std::{sync::Arc, time::Duration};

pub(in crate::common) const ALICE: &str =
  "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
pub(in crate::common) const BOB: &str =
  "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
pub(in crate::common) const CAROL: &str =
  "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";

pub(in crate::common) fn tags(input: &[&[&str]]) -> Vec<Vec<String>> {
  input
    .iter()
    .map(|tag| tag.iter().map(|part| (*part).to_owned()).collect())
    .collect()
}

pub(in crate::common) fn event(n: u64, kind: u64, input: &[&[&str]]) -> Event {
  Event {
    created_at: n,
    kind,
    id: format!("{n:064x}"),
    pubkey: ALICE.into(),
    content: String::new(),
    sig: String::new(),
    tags: tags(input),
  }
}

pub(in crate::common) fn by(mut input: Event, pubkey: &str) -> Event {
  input.pubkey = pubkey.into();
  input
}

pub(in crate::common) fn text(mut input: Event, content: &str) -> Event {
  input.content = content.into();
  input
}

pub(in crate::common) fn comment(n: u64, root: &Event, parent: &Event) -> Event {
  event(
    n,
    h::COMMENT_KIND,
    &[
      &["E", &root.id, "", &root.pubkey],
      &["K", &root.kind.to_string()],
      &["e", &parent.id, "", &parent.pubkey],
      &["k", &parent.kind.to_string()],
    ],
  )
}

pub(in crate::common) fn seeded(events: &[&Event]) -> EventStore {
  let store = EventStore::with_options(EventStoreOptions {
    verify_event: None,
    model_keep_warm: Duration::ZERO,
    ..Default::default()
  });
  for event in events {
    assert!(store.add((*event).clone()).is_some(), "rejected {event:?}");
  }
  store
}

pub(in crate::common) struct Probe<T> {
  received: Arc<Mutex<Vec<T>>>,
  _subscription: Subscription,
}

impl<T> Probe<T> {
  #[track_caller]
  pub(in crate::common) fn last(&self) -> T
  where
    T: Clone,
  {
    self
      .received
      .lock()
      .last()
      .expect("expected an emission")
      .clone()
  }

  pub(in crate::common) fn values(&self) -> Vec<T> {
    std::mem::take(&mut *self.received.lock())
  }
}

pub(in crate::common) fn probe<T: Send + 'static>(source: Rx<T>) -> Probe<T> {
  let received = Arc::new(Mutex::new(Vec::new()));
  let values = received.clone();
  let subscription = source.subscribe_with_callback(move |value| values.lock().push(value), |_| {});
  Probe {
    received,
    _subscription: subscription,
  }
}

#[track_caller]
pub(in crate::common) fn snapshot<T: Send + Clone + 'static>(source: Rx<T>) -> T {
  probe(source).last()
}

mod channels;
mod git;
mod lists;
mod messages;
mod threads;
mod zaps;
