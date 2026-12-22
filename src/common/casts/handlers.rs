use super::*;
use crate::{
  helpers::{ContentError, ProfileContent, get_profile_content, has_hidden_tags},
  rx::{combine_latest, switch_map},
  signers::Signer,
};

event_cast!(AppHandler, h::is_valid_app_handler);
event_cast!(AppRecommendation, h::is_valid_app_recommendation);
event_cast!(NappletHandlers, ListCast, h::is_valid_napplet_handlers);

impl AppHandler {
  fields! {
    identifier: &str = h::get_handler_identifier,
    name: String = h::get_handler_name,
    description: Option<String> = h::get_handler_description,
    metadata: Option<ProfileContent> = get_profile_content,
    supported_kinds: Vec<u64> = h::get_handler_supported_kinds,
    latest_pointer: Option<AddressPointer> = h::get_handler_latest_pointer,
    next_pointer: Option<AddressPointer> = h::get_handler_next_pointer,
    platforms: Vec<String> = h::get_handler_platforms,
  }

  pub fn pointer(&self) -> AddressPointer {
    pointer(&self.event)
  }
  pub fn picture(&self) -> Option<String> {
    h::get_handler_picture(&self.event, None)
  }

  pub fn links(&self, platform: Option<&str>) -> Vec<h::HandlerLink> {
    h::get_handler_links(&self.event, platform.unwrap_or("web"))
  }

  pub fn link_template(&self, platform: Option<&str>, kind: Option<&str>) -> Option<&str> {
    h::get_handler_link_template(&self.event, platform.unwrap_or("web"), kind)
  }

  pub fn link(
    &self,
    target: impl Into<h::HandlerPointer>,
    platform: Option<&str>,
  ) -> Option<String> {
    h::create_handler_link(&self.event, target, platform.unwrap_or("web"), true)
  }

  pub fn metadata_stream(&self) -> Rx<Option<ProfileContent>> {
    self.reference("metadata", |store| match self.metadata() {
      Some(profile) => of(Some(profile)),
      None => store
        .replaceable(0, &self.event.pubkey, None)
        .map(|event| event.as_ref().and_then(get_profile_content))
        .into_cloneable_boxed(),
    })
  }

  pub fn latest(&self) -> Rx<Option<NamedNsite>> {
    self.reference("latest", |store| address_cast(store, self.latest_pointer()))
  }

  pub fn next(&self) -> Rx<Option<NamedNsite>> {
    self.reference("next", |store| address_cast(store, self.next_pointer()))
  }

  timelines! { nsites: Nsite = app_nsites_model }
}

impl AppRecommendation {
  fields! {
    supported_kind: Option<u64> = h::get_recommendation_kind,
    handlers: Vec<h::RecommendedHandler> = h::get_recommended_handlers,
  }

  pub fn handlers_stream(&self) -> Rx<Vec<Option<AppHandler>>> {
    self.reference("handlers", |store| {
      let handlers = self.handlers();
      if handlers.is_empty() {
        of(Vec::new())
      } else {
        combine_latest(
          handlers
            .into_iter()
            .map(|h| address_cast(store, Some(h.pointer))),
        )
      }
    })
  }
}

fn napplets(store: &EventStore, refs: Vec<h::NappletHandlerRef>) -> Rx<Vec<Option<Napplet>>> {
  if refs.is_empty() {
    return of(Vec::new());
  }
  combine_latest(
    refs
      .iter()
      .map(|p| cast_event_stream(m::handler_napplet(store, p), store)),
  )
}

impl NappletHandlers {
  fields! {
    archetype: &str = h::get_napplet_handlers_archetype,
    public_entries: h::NappletHandlerEntries = h::get_public_napplet_handlers,
  }

  pub fn hidden_entries(&self) -> Option<h::NappletHandlerEntries> {
    h::get_hidden_napplet_handlers(&self.cached())
  }

  pub fn hidden_entries_stream(&self) -> Rx<Option<h::NappletHandlerEntries>> {
    self.reference("hidden_entries", |_| {
      self
        .changes()
        .map(|e| h::get_hidden_napplet_handlers(&e))
        .into_cloneable_boxed()
    })
  }

  pub fn has_hidden(&self) -> bool {
    has_hidden_tags(&self.event)
  }
  pub fn unlocked(&self) -> bool {
    h::is_hidden_napplet_handlers_unlocked(&self.cached())
  }

  pub async fn unlock(
    &self,
    signer: &dyn Signer,
  ) -> Result<h::NappletHandlerEntries, ContentError> {
    h::get_hidden_napplet_handlers(&self.decrypt(signer).await?).ok_or(ContentError::Malformed)
  }

  fn identity(&self, intent: &str) -> Result<String, CastError> {
    if intent.starts_with("napplet:") {
      Ok(intent.to_owned())
    } else {
      h::create_napplet_convention(self.archetype(), intent)
        .ok_or_else(|| CastError::InvalidEvent(format!("invalid napplet convention {intent}")))
    }
  }

  pub fn candidates(&self, intent: &str) -> Result<Vec<h::NappletHandlerCandidate>, CastError> {
    Ok(h::get_napplet_handler_candidates(
      &self.cached(),
      &self.identity(intent)?,
    ))
  }

  pub fn handlers(&self) -> Rx<Vec<Option<Napplet>>> {
    self.reference("handlers", |store| {
      let store = store.clone();
      let public = self.public_entries().handlers;
      switch_map(self.hidden_entries_stream(), move |hidden| {
        let mut refs = hidden.unwrap_or_default().handlers;
        refs.extend_from_slice(&public);
        napplets(&store, refs)
      })
    })
  }

  pub fn candidates_stream(&self, intent: &str) -> Result<Rx<Vec<Option<Napplet>>>, CastError> {
    let identity = self.identity(intent)?;
    Ok(self.reference(format!("candidates:{identity}"), |store| {
      let store = store.clone();
      switch_map(self.changes(), move |event| {
        let refs = h::get_napplet_handler_candidates(&event, &identity)
          .into_iter()
          .map(|candidate| candidate.r#ref)
          .collect();
        napplets(&store, refs)
      })
    }))
  }
}

impl User {
  pub fn app_handlers(&self) -> Rx<Vec<AppHandler>> {
    self.reference("app_handlers", |store| {
      cast_timeline_stream(m::user_app_handlers_model(store, self.pubkey()), store)
    })
  }

  pub fn app_recommendations(&self) -> Rx<Vec<AppRecommendation>> {
    self.reference("app_recommendations", |store| {
      cast_timeline_stream(
        m::user_app_recommendations_model(store, self.pubkey()),
        store,
      )
    })
  }

  pub fn napplet_handlers_stream(&self) -> Rx<Vec<NappletHandlers>> {
    self.reference("napplet_handlers", |_| {
      self.cast_timeline(&[m::authored(&[h::NAPPLET_HANDLERS_KIND], self.pubkey())])
    })
  }

  pub fn napplet_handlers(&self, archetype: &str) -> Rx<Option<NappletHandlers>> {
    self.reference(format!("napplet_handlers:{archetype}"), |store| {
      cast_event_stream(self.addressable(h::NAPPLET_HANDLERS_KIND, archetype), store)
    })
  }
}
