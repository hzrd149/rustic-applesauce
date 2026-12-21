use super::{GroupConfigError, GroupReqMessage, RelayFailure, RelayGroupError};
use crate::relay::protocol::RelayReqMessage;
use crate::rx::{self, ObservableExt, Observer, Rx, Subject};
use crate::streams::{BoxStream, Capacity};
use futures_util::StreamExt;
use lru::LruCache;
use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CompleteAfterIdleOptions {
  pub grace: Duration,
  pub idle: Duration,
  pub progress: Duration,
  pub cap: Duration,
}

impl Default for CompleteAfterIdleOptions {
  fn default() -> Self {
    Self {
      grace: Duration::from_secs(3),
      idle: Duration::from_millis(1500),
      progress: Duration::from_secs(5),
      cap: Duration::from_secs(15),
    }
  }
}

type Decider = Box<
  dyn FnMut(&GroupReqMessage, &Progress, Instant) -> Result<Option<Instant>, RelayFailure> + Send,
>;

type BuildClock = Arc<dyn Fn() -> Decider + Send + Sync>;
type Messages = Rx<GroupReqMessage, RelayGroupError>;
type Decisions = Rx<bool, RelayGroupError>;
type Operator = Arc<dyn Fn(Messages, Capacity) -> Decisions + Send + Sync>;

#[derive(Clone)]
enum Policy {
  Clock(BuildClock),
  Operator(Operator),
}

/// A fresh completion operator is built for each subscription.
#[derive(Clone)]
pub struct GroupCompletion(Policy);

impl GroupCompletion {
  fn clock(build: BuildClock) -> Self {
    Self(Policy::Clock(build))
  }

  pub fn operator(build: impl Fn(Messages) -> Decisions + Send + Sync + 'static) -> Self {
    Self(Policy::Operator(Arc::new(move |source, _| build(source))))
  }

  pub fn custom<F, P>(build: F) -> Self
  where
    F: Fn() -> P + Send + Sync + 'static,
    P: FnMut(&GroupReqMessage) -> Result<bool, RelayFailure> + Send + 'static,
  {
    Self::clock(Arc::new(move || {
      let mut predicate = build();
      Box::new(move |message, _, now| Ok(predicate(message)?.then_some(now)))
    }))
  }

  /// Apply a policy to raw group messages until the first truthy decision.
  /// A completed source cannot shorten an already scheduled grace period.
  pub fn first_match(
    &self,
    source: Rx<GroupReqMessage, RelayGroupError>,
    capacity: Capacity,
  ) -> Rx<bool, RelayGroupError> {
    if let Policy::Operator(operator) = &self.0 {
      return operator(source, capacity)
        .filter(|done| *done)
        .take(1)
        .into_cloneable_boxed();
    }
    let policy = self.clone();
    rx::try_cold(move || {
      let mut messages = rx::primed(rx::try_bounded(source.clone(), capacity));
      let mut clock = CompletionClock::new(&policy, capacity);
      async_stream::try_stream! {
        let mut status = OpenRelays::default();
        let mut due = None;
        let timer = tokio::time::sleep(Duration::ZERO);
        tokio::pin!(timer);
        loop {
          let next = tokio::select! {
            biased;
            _ = &mut timer, if due.is_some() => {
              yield true;
              return;
            },
            message = messages.next() => message,
          };
          let Some(message) = next else {
            if due.is_some() {
              timer.await;
              yield true;
            }
            return;
          };
          let message = message?;
          let settled = status.observe(&message);
          if status.open.len() > capacity.get() {
            Err(GroupConfigError::TooManyMembers { capacity: capacity.get() })?;
          }
          let now = Instant::now();
          let next = clock.observe(&message, now, settled)?;
          if let Some(deadline) = next {
            if deadline <= now {
              yield true;
              return;
            }
            if due != next {
              timer.as_mut().reset(deadline);
            }
          }
          due = next;
        }
      }
    })
  }
}

impl Default for GroupCompletion {
  fn default() -> Self {
    complete_after_idle(Default::default())
  }
}

pub fn complete_after_first_relay(grace: Duration) -> GroupCompletion {
  GroupCompletion::clock(Arc::new(move || {
    Box::new(move |_, progress, _| Ok(progress.first.and_then(|start| start.checked_add(grace))))
  }))
}

/// Waits for the grace period, then the earliest idle, stalled-progress or
/// absolute cap deadline. Duplicate traffic only moves the idle deadline.
pub fn complete_after_idle(options: CompleteAfterIdleOptions) -> GroupCompletion {
  GroupCompletion::clock(Arc::new(move || {
    let mut due = None;
    Box::new(move |_, progress, now| {
      // The first truthy timer is retained by completeOnAll while another
      // condition is still pending. Later traffic cannot withdraw it.
      if due.is_some_and(|deadline| deadline <= now) {
        return Ok(due);
      }
      let Some(start) = progress.first else {
        return Ok(None);
      };
      let grace = start.checked_add(options.grace);
      let idle = progress
        .last_event
        .unwrap_or(start)
        .max(start)
        .checked_add(options.idle);
      let stalled = progress
        .last_progress
        .unwrap_or(start)
        .max(start)
        .checked_add(options.progress.max(options.idle));
      let quiet = idle.into_iter().chain(stalled).min();
      let after_grace = grace.zip(quiet).map(|(grace, quiet)| grace.max(quiet));
      due = after_grace
        .into_iter()
        .chain(start.checked_add(options.cap))
        .min();
      Ok(due)
    })
  }))
}

pub fn complete_on_all_eose() -> GroupCompletion {
  GroupCompletion::clock(Arc::new(|| {
    Box::new(|_, progress, now| Ok(progress.settled.then_some(now)))
  }))
}

pub fn complete_on_any(conditions: impl IntoIterator<Item = GroupCompletion>) -> GroupCompletion {
  combine(conditions, false)
}

pub fn complete_on_all(conditions: impl IntoIterator<Item = GroupCompletion>) -> GroupCompletion {
  combine(conditions, true)
}

fn combine(
  conditions: impl IntoIterator<Item = GroupCompletion>,
  require_all: bool,
) -> GroupCompletion {
  let conditions: Vec<_> = conditions.into_iter().collect();
  let clocks: Vec<_> = conditions
    .iter()
    .filter_map(|condition| match &condition.0 {
      Policy::Clock(build) => Some(build.clone()),
      Policy::Operator(_) => None,
    })
    .collect();
  if clocks.len() != conditions.len() {
    return GroupCompletion(Policy::Operator(Arc::new(move |source, capacity| {
      let shared = source.share().into_cloneable_boxed();
      let signals = conditions.iter().map(|condition| match &condition.0 {
        Policy::Clock(_) => condition.first_match(shared.clone(), capacity),
        Policy::Operator(operator) => operator(shared.clone(), capacity),
      });
      if require_all {
        rx::combine_latest(signals)
          .map(|values| values.into_iter().all(std::convert::identity))
          .into_cloneable_boxed()
      } else {
        rx::merge(signals)
      }
    })));
  }
  GroupCompletion::clock(Arc::new(move || {
    let mut deciders: Vec<_> = clocks.iter().map(|build| build()).collect();
    Box::new(move |message, progress, now| {
      let mut deadline: Option<Instant> = None;
      let mut pending = false;
      for decide in &mut deciders {
        match decide(message, progress, now)? {
          None => pending = true,
          Some(next) => {
            deadline = Some(match deadline {
              None => next,
              Some(current) if require_all => current.max(next),
              Some(current) => current.min(next),
            });
          }
        }
      }
      Ok(if require_all && pending {
        None
      } else {
        deadline
      })
    })
  }))
}

#[derive(Default)]
struct Progress {
  first: Option<Instant>,
  last_event: Option<Instant>,
  last_progress: Option<Instant>,
  settled: bool,
}

// completeOnAllEose observes wire status. A member still waiting for a filter
// has not opened a REQ and does not hold that completion operator open.
#[derive(Default)]
pub(super) struct OpenRelays {
  open: BTreeSet<String>,
  settled: bool,
}

impl OpenRelays {
  pub(super) fn remove(&mut self, url: &str) {
    self.open.remove(url);
  }

  pub(super) fn observe(&mut self, message: &GroupReqMessage) -> bool {
    match message {
      GroupReqMessage::Message(RelayReqMessage::Open { from, .. }) => {
        self.open.insert(from.clone());
        self.settled = false;
      }
      GroupReqMessage::Message(RelayReqMessage::Eose { from, .. }) => {
        self.remove(from);
        self.settled = self.open.is_empty();
      }
      GroupReqMessage::Error { from, .. } => {
        self.remove(from.as_str());
        self.settled = self.open.is_empty();
      }
      _ => {}
    }
    self.settled
  }
}

enum Active {
  Clock(Decider),
  Operator {
    input: Subject<GroupReqMessage, RelayGroupError>,
    decisions: BoxStream<Result<bool, rx::DeliveryError<RelayGroupError>>>,
  },
}

pub(super) struct CompletionClock {
  seen: LruCache<String, ()>,
  progress: Progress,
  active: Active,
}

impl CompletionClock {
  pub(super) fn new(completion: &GroupCompletion, capacity: Capacity) -> Self {
    Self {
      seen: LruCache::new(NonZeroUsize::new(capacity.get()).expect("validated capacity")),
      progress: Progress::default(),
      active: match &completion.0 {
        Policy::Clock(build) => Active::Clock(build()),
        Policy::Operator(operator) => {
          let input = Subject::<GroupReqMessage, RelayGroupError>::shared();
          let decisions = operator(input.clone().into_cloneable_boxed(), capacity);
          Active::Operator {
            input,
            decisions: Box::pin(rx::try_bounded(decisions, capacity).fuse()),
          }
        }
      },
    }
  }

  // Poll the feedback before the next relay message. Synchronous operators
  // therefore settle on the triggering message, and timers can fire even
  // when every relay is silent. Empty completion alone does not settle.
  pub(super) async fn signal(&mut self) -> Result<(), RelayGroupError> {
    if let Active::Operator { decisions, .. } = &mut self.active {
      while let Some(value) = decisions.next().await {
        if value? {
          return Ok(());
        }
      }
    }
    std::future::pending().await
  }

  pub(super) fn observe(
    &mut self,
    message: &GroupReqMessage,
    now: Instant,
    settled: bool,
  ) -> Result<Option<Instant>, RelayFailure> {
    self.progress.settled = settled;
    match message {
      GroupReqMessage::Message(RelayReqMessage::Eose { .. }) => {
        self.progress.first.get_or_insert(now);
      }
      GroupReqMessage::Message(RelayReqMessage::Event { event, .. }) => {
        self.progress.last_event = Some(now);
        // Remember ids from before the first EOSE as well. This bounded
        // window is independent of whether event delivery is deduplicated.
        if self.seen.put(event.id.clone(), ()).is_none() {
          self.progress.last_progress = Some(now);
        }
      }
      _ => {}
    }
    match &mut self.active {
      Active::Clock(decide) => decide(message, &self.progress, now),
      Active::Operator { input, .. } => {
        let _ = input.on_next(message.clone());
        Ok(None)
      }
    }
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::Event;

  fn message(id: Option<&str>) -> GroupReqMessage {
    GroupReqMessage::Message(match id {
      None => RelayReqMessage::Eose {
        from: "wss://fast/".into(),
        id: "1".into(),
      },
      Some(id) => RelayReqMessage::Event {
        from: "wss://slow/".into(),
        id: "2".into(),
        event: Event {
          id: id.into(),
          pubkey: "alice".into(),
          kind: 1,
          created_at: 0,
          tags: vec![],
          content: String::new(),
          sig: String::new(),
        },
      },
    })
  }

  fn deadline(policy: &GroupCompletion, entries: &[(u64, Option<&str>)]) -> Option<u128> {
    let mut clock = CompletionClock::new(policy, Capacity::new(100).unwrap());
    let start = Instant::now();
    let mut result = None;
    for &(ms, id) in entries {
      let at = start + Duration::from_millis(ms);
      if result.is_some_and(|deadline| at >= deadline) {
        break;
      }
      result = clock.observe(&message(id), at, false).unwrap();
    }
    result.map(|date| (date - start).as_millis())
  }

  #[test]
  fn progress_deadlines_match_upstream_virtual_time_vectors() {
    let idle = GroupCompletion::default();
    let a = Some("a");
    let b = Some("b");
    let c = Some("c");
    let d = Some("d");
    assert_eq!(
      deadline(
        &idle,
        &[
          (0, a),
          (100, None),
          (1000, a),
          (2000, a),
          (3000, a),
          (4000, a),
          (5000, a),
          (6000, a)
        ]
      ),
      Some(5100)
    );
    assert_eq!(
      deadline(
        &idle,
        &[(100, None), (1000, a), (2000, b), (3000, c), (4000, d)]
      ),
      Some(5500)
    );
    assert_eq!(
      deadline(
        &idle,
        &[
          (100, None),
          (2900, b),
          (4000, b),
          (5000, b),
          (6000, b),
          (7000, b),
          (8000, b)
        ]
      ),
      Some(7900)
    );
    assert_eq!(
      deadline(
        &idle,
        &[
          (100, None),
          (1000, a),
          (2000, a),
          (3000, a),
          (4000, a),
          (5000, b)
        ]
      ),
      Some(6500)
    );
    assert_eq!(deadline(&idle, &[(100, None), (2900, b)]), Some(4400));
    assert_eq!(deadline(&idle, &[(0, a), (10000, b)]), None);
    let custom = complete_after_idle(CompleteAfterIdleOptions {
      idle: Duration::from_secs(8),
      ..Default::default()
    });
    assert_eq!(
      deadline(&custom, &[(100, None), (1000, a), (2000, a)]),
      Some(9000)
    );
    let custom = complete_after_idle(CompleteAfterIdleOptions {
      grace: Duration::ZERO,
      idle: Duration::from_millis(100),
      ..Default::default()
    });
    assert_eq!(deadline(&custom, &[(0, None)]), Some(100));
    let mut clock = CompletionClock::new(&idle, Capacity::new(128).unwrap());
    let start = Instant::now();
    clock.observe(&message(None), start, false).unwrap();
    for i in 1..=15 {
      let due = clock
        .observe(
          &message(Some(&i.to_string())),
          start + Duration::from_secs(i),
          false,
        )
        .unwrap()
        .unwrap();
      assert!(due <= start + Duration::from_secs(15));
      if i == 15 {
        assert_eq!(due, start + Duration::from_secs(15));
      }
    }
  }

  #[test]
  fn composed_deadlines_are_activation_local_and_preserve_custom_errors() {
    let first = complete_after_first_relay(Duration::from_secs(1));
    let idle = complete_after_idle(Default::default());
    let any = complete_on_any([first.clone(), idle.clone()]);
    let all = complete_on_all([first.clone(), idle.clone()]);
    let entries = [(0, Some("a")), (100, None)];
    assert_eq!(deadline(&any, &entries), Some(1100));
    assert_eq!(deadline(&all, &entries), Some(3100));
    assert_eq!(
      deadline(&complete_on_all([first, complete_on_all_eose()]), &entries),
      None
    );
    let latched = complete_on_all([
      complete_after_idle(Default::default()),
      complete_after_first_relay(Duration::from_secs(5)),
    ]);
    assert_eq!(
      deadline(&latched, &[(0, None), (4500, Some("late"))]),
      Some(5000)
    );
    let twice = GroupCompletion::custom(|| {
      let mut calls = 0;
      move |_| {
        calls += 1;
        Ok(calls == 2)
      }
    });
    for _ in 0..2 {
      assert_eq!(deadline(&twice, &entries), Some(100));
    }
    let failure = GroupCompletion::custom(|| {
      |_| Err(RelayFailure::new(std::io::Error::other("policy failed")))
    });
    let mut clock = CompletionClock::new(
      &complete_on_any([failure, complete_on_all_eose()]),
      Capacity::new(1).unwrap(),
    );
    assert_eq!(
      clock
        .observe(&message(None), Instant::now(), true)
        .unwrap_err()
        .to_string(),
      "policy failed"
    );
  }

  fn raw(messages: Vec<GroupReqMessage>) -> Rx<GroupReqMessage, RelayGroupError> {
    rx::try_cold(move || futures_util::stream::iter(messages.clone().into_iter().map(Ok)))
  }

  #[tokio::test(start_paused = true)]
  async fn first_match_keeps_the_idle_deadline_even_when_raw_traffic_ends() {
    let capacity = Capacity::new(8).unwrap();
    let policy = complete_after_idle(CompleteAfterIdleOptions {
      grace: Duration::ZERO,
      idle: Duration::from_millis(100),
      ..Default::default()
    });
    let mut completed = rx::try_bounded(
      policy.first_match(raw(vec![message(None)]), capacity),
      capacity,
    );
    let start = Instant::now();
    assert!(completed.next().await.unwrap().unwrap());
    assert_eq!(start.elapsed(), Duration::from_millis(100));
    assert!(completed.next().await.is_none());
    let mut missing = rx::try_bounded(
      policy.first_match(raw(vec![message(Some("a"))]), capacity),
      capacity,
    );
    assert!(missing.next().await.is_none());
  }

  #[tokio::test(start_paused = true)]
  async fn burst_of_ten_thousand_events_keeps_the_same_grace_deadline() {
    use futures_util::FutureExt;
    for unique in [true, false] {
      let policy = GroupCompletion::default();
      let capacity = Capacity::new(10_001).unwrap();
      let mut source = Subject::<GroupReqMessage, RelayGroupError>::shared();
      let mut decisions = rx::try_bounded(
        policy.first_match(source.clone().into_cloneable_boxed(), capacity),
        capacity,
      );
      assert!(decisions.next().now_or_never().is_none());
      tokio::task::yield_now().await;
      let start = Instant::now();
      let _ = source.on_next(message(None));
      tokio::task::yield_now().await;
      tokio::time::advance(Duration::from_secs(1)).await;
      for i in 0..10_000 {
        let id = if unique { i.to_string() } else { "same".into() };
        let _ = source.on_next(message(Some(&id)));
      }
      assert!(decisions.next().await.unwrap().unwrap());
      assert_eq!(start.elapsed(), Duration::from_secs(3));
      assert!(decisions.next().await.is_none());
    }
  }

  #[tokio::test(start_paused = true)]
  async fn first_match_preserves_pending_deadlines_and_rejects_lag_and_upstream_errors() {
    use futures_util::FutureExt;
    let capacity = Capacity::new(2).unwrap();
    let mut subject = Subject::<GroupReqMessage, RelayGroupError>::shared();
    let policy = complete_after_first_relay(Duration::from_secs(2));
    let mut decisions = rx::try_bounded(
      policy.first_match(subject.clone().into_cloneable_boxed(), capacity),
      capacity,
    );
    assert!(decisions.next().now_or_never().is_none());
    let start = Instant::now();
    let _ = subject.on_next(message(None));
    let _ = subject.on_next(message(Some("b")));
    assert!(decisions.next().await.unwrap().unwrap());
    assert_eq!(start.elapsed(), Duration::from_secs(2));
    assert!(decisions.next().await.is_none());

    let mut flooded = rx::try_bounded(
      policy.first_match(subject.clone().into_cloneable_boxed(), capacity),
      capacity,
    );
    assert!(flooded.next().now_or_never().is_none());
    tokio::task::yield_now().await;
    for _ in 0..5 {
      let _ = subject.on_next(message(None));
    }
    assert_eq!(
      flooded.next().await.unwrap().unwrap_err().to_string(),
      "group subscriber lagged and missed 3 values"
    );
    let source = rx::throw_error(RelayGroupError::Controlled);
    let mut failed = rx::try_bounded(policy.first_match(source, capacity), capacity);
    assert_eq!(
      failed.next().await.unwrap().unwrap_err().to_string(),
      RelayGroupError::Controlled.to_string()
    );
  }

  #[tokio::test(start_paused = true)]
  async fn all_eose_operator_tracks_open_successful_and_failed_relays() {
    let open = |url: &str| {
      GroupReqMessage::Message(RelayReqMessage::Open {
        from: url.into(),
        id: "1".into(),
        filters: vec![],
      })
    };
    let source = raw(vec![
      open("wss://fast/"),
      open("wss://slow/"),
      message(None),
      message(Some("x")),
      GroupReqMessage::Error {
        from: crate::relay::RelayIdentity::try_new("wss://slow/").unwrap(),
        error: RelayFailure::new(std::io::Error::other("offline")),
      },
    ]);
    let capacity = Capacity::new(8).unwrap();
    let mut result = rx::try_bounded(
      complete_on_all_eose().first_match(source, capacity),
      capacity,
    );
    assert!(result.next().await.unwrap().unwrap());
    assert!(result.next().await.is_none());
    let mut excess = rx::try_bounded(
      complete_on_all_eose().first_match(
        raw(vec![open("wss://fast/"), open("wss://slow/")]),
        Capacity::new(1).unwrap(),
      ),
      capacity,
    );
    assert_eq!(
      excess.next().await.unwrap().unwrap_err().to_string(),
      GroupConfigError::TooManyMembers { capacity: 1 }.to_string()
    );
  }
}
