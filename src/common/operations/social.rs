use super::*;
use crate::factory::operations::tag;

pub mod highlight {
  use super::*;
  use common::HighlightAttribution;
  pub type AttributionRole = common::HighlightAttributionRole;

  #[derive(Clone, Debug)]
  pub enum HighlightSource {
    Event(Event),
    Address(AddressPointer),
    Pointer(EventPointer),
    Url(String),
  }
  impl From<&Event> for HighlightSource {
    fn from(e: &Event) -> Self {
      Self::Event(e.clone())
    }
  }
  impl From<AddressPointer> for HighlightSource {
    fn from(p: AddressPointer) -> Self {
      Self::Address(p)
    }
  }
  impl From<EventPointer> for HighlightSource {
    fn from(p: EventPointer) -> Self {
      Self::Pointer(p)
    }
  }
  impl From<&str> for HighlightSource {
    fn from(s: &str) -> Self {
      Self::Url(s.into())
    }
  }
  impl From<String> for HighlightSource {
    fn from(s: String) -> Self {
      Self::Url(s)
    }
  }

  pub fn set_highlight_content(draft: &mut Draft, content: &str) {
    draft.content = content.into();
  }
  pub fn set_source(draft: &mut Draft, source: &HighlightSource) {
    match source {
      HighlightSource::Event(event) => {
        tag::add_event_pointer_tag(
          &mut draft.tags,
          &core::get_event_pointer_for_event(event, vec![]),
          None,
          true,
        );
        if let Some(address) = core::get_address_pointer_for_event(event, vec![]) {
          tag::add_address_pointer_tag(&mut draft.tags, &address, None, true);
        }
      }
      HighlightSource::Address(address) => {
        tag::add_address_pointer_tag(&mut draft.tags, address, None, true)
      }
      HighlightSource::Pointer(pointer) => {
        tag::add_event_pointer_tag(&mut draft.tags, pointer, None, true)
      }
      HighlightSource::Url(url) => set(draft, "r", url),
    }
  }
  pub fn add_attribution(draft: &mut Draft, attribution: &HighlightAttribution) {
    let pointer = ProfilePointer {
      pubkey: attribution.pubkey.clone(),
      relays: attribution.relays.clone(),
    };
    let role = if attribution.role.is_empty() {
      "mention"
    } else {
      &attribution.role
    };
    draft.tags = core::ensure_marked_profile_pointer_tag(&draft.tags, &pointer, role);
  }
  pub fn set_attributions(draft: &mut Draft, attributions: &[HighlightAttribution]) {
    for attr in attributions {
      add_attribution(draft, attr);
    }
  }
  setters!(set_context:&str=>"context",set_comment:&str=>"comment");
}

fn hints(url: Option<&str>) -> Vec<String> {
  url
    .filter(|s| !s.is_empty())
    .map(str::to_owned)
    .into_iter()
    .collect()
}

fn tag_author(draft: &mut Draft, pubkey: &str, hint: Option<&str>) {
  let profile = ProfilePointer {
    pubkey: pubkey.into(),
    relays: hints(hint),
  };
  draft.tags = core::ensure_profile_pointer_tag(&draft.tags, &profile);
}

pub mod reaction {
  use super::*;
  use crate::factory::Emoji;
  use gift_wrap::Rumor;

  #[derive(Clone, Debug, PartialEq, Eq)]
  pub enum Reaction {
    Text(String),
    Emoji(Emoji),
  }
  impl Default for Reaction {
    fn default() -> Self {
      Self::Text("+".into())
    }
  }
  impl From<String> for Reaction {
    fn from(value: String) -> Self {
      Self::Text(value)
    }
  }
  impl From<&str> for Reaction {
    fn from(value: &str) -> Self {
      Self::Text(value.into())
    }
  }
  impl From<Emoji> for Reaction {
    fn from(value: Emoji) -> Self {
      Self::Emoji(value)
    }
  }

  #[derive(Clone, Debug, Default, PartialEq, Eq)]
  pub struct ReactionParent {
    pub id: String,
    pub pubkey: String,
    pub kind: u64,
    pub identifier: Option<String>,
  }
  impl From<&Event> for ReactionParent {
    fn from(event: &Event) -> Self {
      Self {
        id: event.id.clone(),
        pubkey: event.pubkey.clone(),
        kind: event.kind,
        identifier: event
          .tags
          .iter()
          .find(|t| named(t, "d"))
          .and_then(|t| t.get(1))
          .cloned(),
      }
    }
  }
  impl From<&Rumor> for ReactionParent {
    fn from(rumor: &Rumor) -> Self {
      Self {
        id: rumor.id.clone(),
        pubkey: rumor.pubkey.clone(),
        kind: rumor.template.kind,
        identifier: rumor
          .template
          .tags
          .iter()
          .find(|t| named(t, "d"))
          .and_then(|t| t.get(1))
          .cloned(),
      }
    }
  }
  pub fn set_reaction(draft: &mut Draft, reaction: &Reaction) {
    draft.content = match reaction {
      Reaction::Text(text) => text.clone(),
      Reaction::Emoji(emoji) => format!(":{}:", emoji.shortcode),
    };
  }
  pub fn set_reaction_parent(
    draft: &mut Draft,
    parent: &ReactionParent,
    event_hint: Option<&str>,
    author_hint: Option<&str>,
  ) {
    let pointer = EventPointer {
      id: parent.id.clone(),
      relays: hints(event_hint),
      ..Default::default()
    };
    draft.tags = core::ensure_event_pointer_tag(&draft.tags, &pointer);
    tag_author(draft, &parent.pubkey, author_hint);
    if core::is_addressable_kind(parent.kind)
      && let Some(id) = parent.identifier.as_ref().filter(|s| !s.is_empty())
    {
      let address = AddressPointer {
        kind: parent.kind,
        pubkey: parent.pubkey.clone(),
        identifier: id.clone(),
        relays: pointer.relays,
      };
      draft.tags = core::ensure_address_pointer_tag(&draft.tags, &address);
    }
    draft.tags = core::ensure_k_tag(&draft.tags, parent.kind);
  }

  pub async fn set_reaction_parent_with(
    draft: &mut Draft,
    parent: &ReactionParent,
    resolve_event: impl AsyncFnOnce(&str) -> Outcome<Option<String>>,
    resolve_author: impl AsyncFnOnce(&str) -> Outcome<Option<String>>,
  ) -> Outcome {
    let event_hint = resolve_event(&parent.id).await?;
    let author_hint = resolve_author(&parent.pubkey).await?;
    set_reaction_parent(draft, parent, event_hint.as_deref(), author_hint.as_deref());
    Ok(())
  }
}

pub mod share {
  use super::*;

  pub fn set_share_kind(draft: &mut Draft, event: &Event) {
    draft.kind = if event.kind == 1 { 6 } else { 16 };
  }
  pub fn embed_shared_event(draft: &mut Draft, event: &Event) {
    draft.content =
      serde_json::to_string(event).expect("An event contains only JSON strings and integers");
  }
  pub fn set_share_tags(
    draft: &mut Draft,
    event: &Event,
    event_hint: Option<&str>,
    author_hint: Option<&str>,
  ) {
    let pointer = core::get_event_pointer_for_event(event, hints(event_hint));
    draft.tags = core::ensure_event_pointer_tag(&draft.tags, &pointer);
    if core::is_addressable_kind(event.kind) {
      let address = AddressPointer {
        kind: event.kind,
        pubkey: event.pubkey.clone(),
        identifier: core::get_replaceable_identifier(event).to_owned(),
        relays: pointer.relays,
      };
      draft.tags = core::ensure_address_pointer_tag(&draft.tags, &address);
    }
    tag_author(draft, &event.pubkey, author_hint);
    draft.tags = core::ensure_k_tag(&draft.tags, event.kind);
  }

  pub async fn set_share_tags_with(
    draft: &mut Draft,
    event: &Event,
    resolve_event: impl AsyncFnOnce(&str) -> Outcome<Option<String>>,
    resolve_author: impl AsyncFnOnce(&str) -> Outcome<Option<String>>,
  ) -> Outcome {
    let event_hint = resolve_event(&event.id).await?;
    let author_hint = resolve_author(&event.pubkey).await?;
    set_share_tags(draft, event, event_hint.as_deref(), author_hint.as_deref());
    Ok(())
  }
}
