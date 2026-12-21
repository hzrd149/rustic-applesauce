use std::collections::HashSet;
use std::num::NonZeroUsize;
use std::sync::Arc;

use lru::LruCache;
use parking_lot::Mutex;
use rx_rust::operators::creating::defer::Defer;

use super::liveness::{RelayLivenessSource, canonical};
use crate::Event;
use crate::relay::SubscriptionEvent;
use crate::rx::{Branches, EventSink, ObservableExt, Observer, Rx, Subject};

pub fn only_events<E: Send + 'static>(source: Rx<SubscriptionEvent, E>) -> Rx<Event, E> {
  source
    .filter_map(|item| match item {
      SubscriptionEvent::Event(event) => Some(event),
      SubscriptionEvent::Eose | SubscriptionEvent::Closed { .. } => None,
    })
    .into_cloneable_boxed()
}

pub fn store_events<E: Send + 'static>(
  source: Rx<SubscriptionEvent, E>,
  store: impl EventSink,
) -> Rx<SubscriptionEvent, E> {
  source
    .do_before_next(move |item| {
      if let SubscriptionEvent::Event(event) = item {
        store.add(event.clone());
      }
    })
    .into_cloneable_boxed()
}

pub fn complete_on_eose<E: Send + Clone + 'static>(
  source: Rx<SubscriptionEvent, E>,
  inclusive: bool,
) -> Rx<SubscriptionEvent, E> {
  if !inclusive {
    return source
      .take_while(|v| !matches!(v, SubscriptionEvent::Eose))
      .into_cloneable_boxed();
  }
  Defer::new(move || {
    let stop = Subject::<(), E>::shared();
    let mut emit = stop.clone();
    source
      .do_after_next(move |item| {
        if matches!(item, SubscriptionEvent::Eose) {
          let _ = emit.on_next(());
        }
      })
      .take_until(stop)
  })
  .into_cloneable_boxed()
}

pub fn complete_when<T, E>(
  source: Rx<T, E>,
  operator: impl Fn(Rx<T, E>) -> Rx<bool, E> + Send + Sync + 'static,
) -> Rx<T, E>
where
  T: Clone + Send + 'static,
  E: Clone + Send + 'static,
{
  complete_when_checked(source, operator, |v| *v)
}

pub fn complete_when_checked<T, U, E>(
  source: Rx<T, E>,
  operator: impl Fn(Rx<T, E>) -> Rx<U, E> + Send + Sync + 'static,
  check: impl Fn(&U) -> bool + Send + Sync + 'static,
) -> Rx<T, E>
where
  T: Clone + Send + 'static,
  U: Send + 'static,
  E: Clone + Send + 'static,
{
  let operator = Arc::new(operator);
  let check = Arc::new(check);
  Defer::new(move || {
    let mut input = Subject::<T, E>::shared();
    let terminal = input.clone();
    // RxJS ignores a notifier completing without an item. rx-rust's
    // take_until also stops on completion, so hold that empty tail open.
    let stop = operator(input.clone().into_cloneable_boxed())
      .filter(move |value| check(value))
      .concat(crate::rx::never::<U>().with_error_type::<E>());
    source
      .do_before_next(move |item| {
        let _ = input.on_next(item.clone());
      })
      .do_before_termination(move |end| terminal.on_termination(end.clone()))
      .take_until(stop)
  })
  .into_cloneable_boxed()
}

pub fn reverse_switch_map<T, U, E>(
  source: Rx<T, E>,
  project: impl Fn(T, usize) -> Rx<U, E> + Send + Sync + 'static,
) -> Rx<U, E>
where
  T: Send + 'static,
  U: Send + 'static,
  E: Send + 'static,
{
  let project = Arc::new(project);
  Defer::new(move || {
    let mut previous = None;
    let mut index = 0;
    source.flat_map(move |value| {
      let next = project(value, index);
      index += 1;
      // The previous observer still forwards values during the next
      // subscribe call. Only these two subscriptions can overlap.
      let stop = Subject::<()>::shared();
      let previous = previous.replace(stop.clone());
      next
        .take_until(stop.with_error_type::<E>())
        .do_after_subscription(move || {
          if let Some(mut old) = previous {
            let _ = old.on_next(());
          }
        })
    })
  })
  .into_cloneable_boxed()
}

pub fn try_reverse_switch_map<T, U, E>(
  source: Rx<T, E>,
  project: impl Fn(T, usize) -> Result<Rx<U, E>, E> + Send + Sync + 'static,
) -> Rx<U, E>
where
  T: Send + 'static,
  U: Send + 'static,
  E: Clone + Send + Sync + 'static,
{
  reverse_switch_map(source, move |value, index| {
    project(value, index).unwrap_or_else(crate::rx::throw_error)
  })
}

pub trait RelayPointerHints {
  fn relays_mut(&mut self) -> Option<&mut Vec<String>>;
}

impl<T: crate::helpers::RelayHints> RelayPointerHints for T {
  fn relays_mut(&mut self) -> Option<&mut Vec<String>> {
    Some(crate::helpers::RelayHints::relays_mut(self))
  }
}

pub trait MailboxHints {
  fn inboxes_mut(&mut self) -> Option<&mut Vec<String>>;
  fn outboxes_mut(&mut self) -> Option<&mut Vec<String>>;
}

impl MailboxHints for crate::models::Mailboxes {
  fn inboxes_mut(&mut self) -> Option<&mut Vec<String>> {
    Some(&mut self.inboxes)
  }
  fn outboxes_mut(&mut self) -> Option<&mut Vec<String>> {
    Some(&mut self.outboxes)
  }
}

impl<T: MailboxHints> MailboxHints for Option<T> {
  fn inboxes_mut(&mut self) -> Option<&mut Vec<String>> {
    self.as_mut()?.inboxes_mut()
  }
  fn outboxes_mut(&mut self) -> Option<&mut Vec<String>> {
    self.as_mut()?.outboxes_mut()
  }
}

struct Exclusions {
  relays: HashSet<String>,
  eligibility: Mutex<LruCache<String, bool>>,
}

impl Exclusions {
  fn new(relays: Vec<String>) -> Self {
    Self {
      relays: relays.iter().map(|url| canonical(url)).collect(),
      eligibility: Mutex::new(LruCache::new(
        NonZeroUsize::new(1024).expect("positive capacity"),
      )),
    }
  }

  fn allows(&self, raw: &str) -> bool {
    if self.relays.is_empty() {
      return true;
    }
    let mut eligibility = self.eligibility.lock();
    if let Some(&cached) = eligibility.get(raw) {
      return cached;
    }
    let allowed = !self.relays.contains(&canonical(raw));
    if raw.len() <= 4096 {
      eligibility.put(raw.to_owned(), allowed);
    }
    allowed
  }
}

fn ignore_unhealthy<T: Clone + Send + 'static>(
  source: Rx<T>,
  liveness: impl RelayLivenessSource,
  apply: impl Fn(&mut T, &dyn Fn(&mut Vec<String>)) + Send + Sync + 'static,
) -> Rx<T> {
  let apply = Arc::new(apply);
  let exclusions = liveness
    .unhealthy_observable()
    .map(|urls| Arc::new(Exclusions::new(urls)));
  (source, exclusions.into_cloneable_boxed())
    .combine()
    .map(move |(mut value, decisions)| {
      apply(&mut value, &|hints| {
        hints.retain(|hint| {
          liveness.note_seen(hint);
          decisions.allows(hint)
        });
      });
      value
    })
    .into_cloneable_boxed()
}

pub fn ignore_unhealthy_relays(
  source: Rx<Vec<String>>,
  liveness: impl RelayLivenessSource,
) -> Rx<Vec<String>> {
  ignore_unhealthy(source, liveness, |values, filter| filter(values))
}

pub fn ignore_unhealthy_relays_on_pointers<T: RelayPointerHints + Clone + Send + 'static>(
  source: Rx<Vec<T>>,
  liveness: impl RelayLivenessSource,
) -> Rx<Vec<T>> {
  ignore_unhealthy(source, liveness, |values, filter| {
    for pointer in values {
      if let Some(relays) = pointer.relays_mut() {
        filter(relays);
      }
    }
  })
}

pub fn ignore_unhealthy_mailboxes<T: MailboxHints + Clone + Send + 'static>(
  source: Rx<T>,
  liveness: impl RelayLivenessSource,
) -> Rx<T> {
  ignore_unhealthy(source, liveness, |value, filter| {
    if let Some(inboxes) = value.inboxes_mut() {
      filter(inboxes);
    }
    if let Some(outboxes) = value.outboxes_mut() {
      filter(outboxes);
    }
  })
}

#[cfg(test)]
mod tests;

mod auth;
pub use auth::*;
