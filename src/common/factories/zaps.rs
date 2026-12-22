use super::*;
use op::{zap, zap_goal as goal, zap_request as request};

pub type ZapFactory = EventFactory<Kind<9735>>;
pub type ZapRequestFactory = EventFactory<Kind<9734>>;
pub type ZapGoalFactory = EventFactory<Kind<9041>>;

impl ZapFactory {
  pub fn create(request: &Event, bolt11: &str) -> Self {
    Self::blank().request(request).bolt11(bolt11)
  }
  pub fn request(self, request: &Event) -> Self {
    let request = request.clone();
    self.try_transform(move |draft| zap::set_request(draft, &request))
  }
  strings!(bolt11=>zap::set_bolt11,preimage=>zap::set_preimage);
}

impl ZapRequestFactory {
  pub fn create(event: &Event, amount: u64, relays: Vec<String>) -> Self {
    Self::blank()
      .event_target(event, None)
      .amount(amount)
      .relays(relays)
  }
  pub fn profile(
    profile: impl Into<ProfilePointer>,
    amount: u64,
    relays: Vec<String>,
    hint: Option<String>,
  ) -> Self {
    Self::blank()
      .amount(amount)
      .relays(relays)
      .profile_target(profile, hint)
  }
  pub fn event(event: &Event, amount: u64, relays: Vec<String>, hint: Option<String>) -> Self {
    Self::blank()
      .amount(amount)
      .relays(relays)
      .event_target(event, hint)
  }
  pub fn relays(self, urls: Vec<String>) -> Self {
    self.transform(move |draft| request::set_relays(draft, &urls))
  }
  pub fn event_target(self, event: &Event, hint: Option<String>) -> Self {
    let event = event.clone();
    self.transform(move |draft| request::set_event_target(draft, &event, hint.as_deref()))
  }
  pub fn profile_target(self, profile: impl Into<ProfilePointer>, hint: Option<String>) -> Self {
    let profile = profile.into();
    self.transform(move |draft| request::set_profile_target(draft, &profile, hint.as_deref()))
  }
  fields!(amount:u64=>request::set_amount);
  strings!(lnurl=>request::set_lnurl);
  pub fn message(self, text: impl Into<String>) -> Self {
    self.content(text)
  }
}

impl ZapGoalFactory {
  pub fn create(description: &str, amount: u64, relays: Vec<String>) -> Self {
    Self::blank()
      .content(description)
      .amount(amount)
      .relays(relays)
  }
  fields!(amount:u64=>goal::set_amount,closed_at:u64=>goal::set_closed_at);
  strings!(image=>goal::set_image,summary=>goal::set_summary);
  pub fn relays(self, urls: Vec<String>) -> Self {
    self.transform(move |draft| goal::set_relays(draft, &urls))
  }
  pub fn beneficiaries(self, beneficiaries: Vec<ZapSplit>) -> Self {
    self.transform(move |draft| goal::set_beneficiaries(draft, &beneficiaries))
  }
  pub fn goal(self, goal_id: &str, relay: Option<String>) -> Self {
    let goal_id = goal_id.to_owned();
    self.transform(move |draft| goal::set_goal_tag(draft, &goal_id, relay.as_deref()))
  }
  zap_method!();
}
