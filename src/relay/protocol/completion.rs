use super::{Relay, RelayReqMessage, RelayRequestCondition};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

#[derive(Clone)]
pub enum RelayCompletion {
  Timer(Duration),
  Predicate(RelayRequestCondition),
  AfterOpen(Box<Self>),
  Any(Vec<Self>),
  All(Vec<Self>),
}

impl RelayCompletion {
  pub fn predicate(predicate: impl Fn(&RelayReqMessage) -> bool + Send + Sync + 'static) -> Self {
    Self::Predicate(Arc::new(predicate))
  }

  pub(super) fn start(self) -> CompletionState {
    match self {
      Self::Timer(duration) => CompletionState::Timer(Instant::now().checked_add(duration)),
      Self::Predicate(test) => CompletionState::Predicate(test, false),
      Self::AfterOpen(rule) => CompletionState::AfterOpen(*rule, None),
      Self::Any(rules) => {
        CompletionState::Group(false, rules.into_iter().map(Self::start).collect())
      }
      Self::All(rules) => {
        CompletionState::Group(true, rules.into_iter().map(Self::start).collect())
      }
    }
  }
}

pub(super) enum CompletionState {
  Timer(Option<Instant>),
  Predicate(RelayRequestCondition, bool),
  AfterOpen(RelayCompletion, Option<Box<Self>>),
  Group(bool, Vec<Self>),
}

impl CompletionState {
  pub(super) fn update(
    &mut self,
    message: Option<&RelayReqMessage>,
    alarm: &mut Option<Instant>,
  ) -> bool {
    match self {
      // Deadlines beyond this platform's monotonic clock cannot expire.
      Self::Timer(None) => false,
      Self::Timer(Some(deadline)) => {
        if *deadline <= Instant::now() {
          return true;
        }
        *alarm = Some(alarm.map_or(*deadline, |next| next.min(*deadline)));
        false
      }
      Self::Predicate(test, value) => {
        if let Some(message) = message {
          *value = test(message);
        }
        *value
      }
      Self::AfterOpen(rule, current) => {
        if matches!(message, Some(RelayReqMessage::Open { .. })) {
          *current = Some(Box::new(rule.clone().start()));
          return current
            .as_mut()
            .is_some_and(|inner| inner.update(None, alarm));
        }
        current
          .as_mut()
          .is_some_and(|inner| inner.update(message, alarm))
      }
      Self::Group(all, rules) => {
        // Every input keeps its latest value independently, even if an
        // earlier input already determines this tick's result.
        let mut result = *all && !rules.is_empty();
        for input in rules {
          let current = input.update(message, alarm);
          result = if *all {
            result && current
          } else {
            result || current
          };
        }
        result
      }
    }
  }
}

pub(super) async fn alarm(deadline: Option<Instant>) {
  match deadline {
    Some(deadline) => tokio::time::sleep_until(deadline).await,
    None => std::future::pending().await,
  }
}

impl<S> Relay<S> {
  pub fn after_open(condition: RelayCompletion) -> RelayCompletion {
    RelayCompletion::AfterOpen(Box::new(condition))
  }

  pub fn complete_or(conditions: Vec<RelayCompletion>) -> RelayCompletion {
    RelayCompletion::Any(conditions)
  }

  pub fn complete_and(conditions: Vec<RelayCompletion>) -> RelayCompletion {
    RelayCompletion::All(conditions)
  }

  pub fn default_complete(timeout: Duration, after_open: Option<Duration>) -> RelayCompletion {
    Self::complete_or(vec![
      RelayCompletion::Timer(timeout),
      Self::after_open(RelayCompletion::Timer(
        after_open.unwrap_or(Duration::from_secs(10)),
      )),
    ])
  }
}
