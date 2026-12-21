use super::{Event, EventStore, ObservableExt, Rx, authored, matching, related, tagged};
use crate::{
  common::helpers::{
    ZAP_GOAL_KIND, ZapGoalProgress, get_zap_goal_progress, is_valid_zap, is_valid_zap_goal,
  },
  helpers::RelationTarget,
};

pub fn event_zaps_model<'a>(
  store: &EventStore,
  target: impl Into<RelationTarget<'a>>,
) -> Rx<Vec<Event>> {
  related(store, &[9735], target.into())
    .map(|mut events| {
      events.retain(is_valid_zap);
      events
    })
    .into_cloneable_boxed()
}

pub fn sent_zaps_model(store: &EventStore, pubkey: &str) -> Rx<Vec<Event>> {
  matching(store, authored(&[9735], pubkey), is_valid_zap)
}

pub fn received_zaps_model(store: &EventStore, pubkey: &str) -> Rx<Vec<Event>> {
  matching(store, tagged(&[9735], "p", pubkey), is_valid_zap)
}

pub fn user_goals_model(store: &EventStore, pubkey: &str) -> Rx<Vec<Event>> {
  matching(store, authored(&[ZAP_GOAL_KIND], pubkey), is_valid_zap_goal)
}

pub fn goal_zaps_model<'a>(
  store: &EventStore,
  goal: impl Into<RelationTarget<'a>>,
) -> Rx<Vec<Event>> {
  match goal.into() {
    RelationTarget::Event(event) => event_zaps_model(store, &event.id),
    target => event_zaps_model(store, target),
  }
}

pub fn goal_progress_model<'a>(
  store: &EventStore,
  goal: impl Into<RelationTarget<'a>>,
) -> Rx<Option<ZapGoalProgress>> {
  let goal = goal.into();
  super::lookup(store, goal)
    .combine_latest(goal_zaps_model(store, goal))
    .map(|(goal, zaps)| goal.and_then(|event| get_zap_goal_progress(&event, &zaps)))
    .into_cloneable_boxed()
}
