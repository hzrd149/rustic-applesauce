use super::*;
use crate::common::helpers as common;
use crate::factory::EncryptionMethod;
use op::{app_data, app_handler, app_recommendation, napplet_handlers as handlers, report};
pub use op::{
  napplet_handlers::NappletHandlerInput,
  report::{ReportEventTarget, ReportTarget},
};
use serde_json::Value;

checked_factories! { AppDataFactory = 30078; }
factories! {
  AppHandlerFactory = 31990, common::is_valid_app_handler;
  AppRecommendationFactory = 31989, common::is_valid_app_recommendation;
  NappletHandlersFactory = 31129, common::is_valid_napplet_handlers;
  ReportFactory = 1984;
}

impl AppDataFactory {
  pub fn create(identifier: &str, data: Value, encryption: Option<EncryptionMethod>) -> Self {
    let mut draft = blank_event_template(30078);
    app_data::set_identifier(&mut draft, identifier);
    Self::typed(draft).data(data, encryption)
  }

  pub fn data(self, data: Value, encryption: Option<EncryptionMethod>) -> Self {
    app_data::set_content(self, data, encryption)
  }
}

impl AppHandlerFactory {
  pub fn create(identifier: Option<&str>) -> Self {
    let mut draft = blank_event_template(31990);
    if let Some(id) = identifier.filter(|s| !s.is_empty()) {
      op::set(&mut draft, "d", id);
    }
    Self::typed(draft)
  }
  pub fn metadata(self, metadata: Option<Value>) -> Self {
    self.transform(move |draft| app_handler::set_handler_metadata(draft, metadata.as_ref()))
  }
  fields!(kind:u64=>app_handler::add_handler_kind,remove_kind:u64=>app_handler::remove_handler_kind);
  pub fn link(self, platform: &str, url: &str, entity: Option<&str>) -> Self {
    let (platform, url, entity) = (
      platform.to_owned(),
      url.to_owned(),
      entity.map(str::to_owned),
    );
    self.transform(move |draft| {
      app_handler::set_handler_link(draft, &platform, &url, entity.as_deref())
    })
  }
  pub fn remove_link(self, platform: &str, entity: Option<&str>) -> Self {
    let (platform, entity) = (platform.to_owned(), entity.map(str::to_owned));
    self
      .transform(move |draft| app_handler::remove_handler_link(draft, &platform, entity.as_deref()))
  }
  pub fn latest(self, site: Option<AddressPointer>) -> Self {
    self.try_transform(move |draft| app_handler::set_handler_latest(draft, site.as_ref()))
  }
  pub fn next(self, site: Option<AddressPointer>) -> Self {
    self.try_transform(move |draft| app_handler::set_handler_next(draft, site.as_ref()))
  }
}

impl AppRecommendationFactory {
  pub fn create(kind: u64) -> Self {
    let mut draft = blank_event_template(31989);
    op::set(&mut draft, "d", kind);
    Self::typed(draft)
  }
  pub fn handler(self, handler: AddressPointer, platform: Option<String>) -> Self {
    self.try_transform(move |draft| {
      app_recommendation::add_recommended_handler(draft, &handler, platform.as_deref())
    })
  }
  pub fn remove_handler(self, handler: AddressPointer, platform: Option<String>) -> Self {
    self.try_transform(move |draft| {
      app_recommendation::remove_recommended_handler(draft, &handler, platform.as_deref().map(Some))
    })
  }
  pub fn remove_default_handler(self, handler: AddressPointer) -> Self {
    self.try_transform(move |draft| {
      app_recommendation::remove_recommended_handler(draft, &handler, Some(None))
    })
  }
}

fn identity(tags: &Tags, intent: &str) -> Outcome<String> {
  let archetype = tags
    .iter()
    .find(|t| op::named(t, "d"))
    .map_or("", |t| op::field(t, 1));
  let id = if intent.starts_with("napplet:") {
    intent.to_owned()
  } else {
    format!("napplet:{archetype}/{intent}")
  };
  if common::parse_napplet_convention(&id).is_none_or(|v| v.archetype != archetype) {
    return Err(FactoryError::Invalid(
      "Invalid napplet intent for this archetype",
    ));
  }
  Ok(id)
}

impl NappletHandlersFactory {
  pub fn create(archetype: &str) -> Self {
    let mut draft = blank_event_template(31129);
    op::set(&mut draft, "d", archetype);
    Self::typed(draft)
  }
  pub fn handler(self, input: impl Into<NappletHandlerInput>, hidden: bool) -> Self {
    let input = input.into();
    edit_tags(self, hidden, move |tags| {
      handlers::add_napplet_handler_tag(tags, &input)
    })
  }
  pub fn prefer_handler(self, input: impl Into<NappletHandlerInput>, hidden: bool) -> Self {
    let input = input.into();
    edit_tags(self, hidden, move |tags| {
      handlers::prefer_napplet_handler_tag(tags, &input)
    })
  }
  pub fn remove_handler(self, input: impl Into<NappletHandlerInput>, hidden: bool) -> Self {
    let input = input.into();
    edit_tags(self, hidden, move |tags| {
      handlers::remove_napplet_handler_tag(tags, &input)
    })
  }
  fn for_intent(
    self,
    intent: &str,
    hidden: bool,
    operation: impl Fn(&mut Tags, &str) -> Outcome + Send + Sync + 'static,
  ) -> Self {
    let intent = intent.to_owned();
    if hidden {
      self.try_modify_hidden_tags_with_public(move |public, hidden| {
        operation(hidden, &identity(public, &intent)?)
      })
    } else {
      self.try_transform(move |draft| {
        let id = identity(&draft.tags, &intent)?;
        operation(&mut draft.tags, &id)
      })
    }
  }
  pub fn intent_handler(
    self,
    intent: &str,
    input: impl Into<NappletHandlerInput>,
    hidden: bool,
  ) -> Self {
    let input = input.into();
    self.for_intent(intent, hidden, move |tags, id| {
      handlers::add_napplet_intent_handler_tag(tags, id, &input)
    })
  }
  pub fn prefer_intent_handler(
    self,
    intent: &str,
    input: impl Into<NappletHandlerInput>,
    hidden: bool,
  ) -> Self {
    let input = input.into();
    self.for_intent(intent, hidden, move |tags, id| {
      handlers::prefer_napplet_intent_handler_tag(tags, id, &input)
    })
  }
  pub fn remove_intent_handler(
    self,
    intent: &str,
    input: Option<NappletHandlerInput>,
    hidden: bool,
  ) -> Self {
    self.for_intent(intent, hidden, move |tags, id| {
      handlers::remove_napplet_intent_handler_tag(tags, id, input.as_ref())
    })
  }
  pub fn clear(self) -> Self {
    self
      .modify_public_tags(handlers::clear_napplet_handler_tags)
      .content("")
  }
}

impl ReportFactory {
  pub fn create(target: impl Into<ReportTarget>, reason: &str) -> Self {
    match target.into() {
      ReportTarget::User(pubkey) => Self::blank().report_user(pubkey, reason),
      ReportTarget::Event(target) => Self::blank().report_event(target, reason),
    }
  }
  pub fn blob(hash: &str, event: impl Into<ReportEventTarget>, reason: &str) -> Self {
    Self::blank().report_blob(hash, event, reason)
  }
  pub fn report_user(self, key: impl Into<String>, reason: &str) -> Self {
    let (key, reason) = (key.into(), reason.to_owned());
    self.try_transform(move |draft| report::add_report_user(draft, &key, &reason))
  }
  pub fn report_event(self, event: impl Into<ReportEventTarget>, reason: &str) -> Self {
    let (event, reason) = (event.into(), reason.to_owned());
    self.try_transform(move |draft| report::add_report_event(draft, &event, &reason))
  }
  pub fn report_blob(self, hash: &str, event: impl Into<ReportEventTarget>, reason: &str) -> Self {
    let (hash, event, reason) = (hash.to_owned(), event.into(), reason.to_owned());
    self.try_transform(move |draft| report::add_report_blob(draft, &hash, &event, &reason))
  }
  pub fn remove_target(self, target: common::ReportTargetType, value: &str) -> Self {
    let value = value.to_owned();
    self.transform(move |draft| report::remove_report_target(draft, target, &value))
  }
  try_strings!(server=>report::add_report_server);
  strings!(remove_server=>report::remove_report_server);
}
