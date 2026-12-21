use super::*;
pub use crate::common::helpers::HighlightAttribution;
use op::{highlight, reaction, share};
pub use op::{
  highlight::{AttributionRole, HighlightSource},
  reaction::{Reaction, ReactionParent},
};

pub type HighlightFactory = EventFactory<Kind<9802>>;
pub type ReactionFactory = EventFactory<Kind<7>>;
pub type ShareFactory = EventFactory<Kind<6>>;

impl HighlightFactory {
  pub fn create(content: &str, source: impl Into<HighlightSource>) -> Self {
    Self::blank().highlight(content).source(source)
  }
  strings!(highlight=>highlight::set_highlight_content,context=>highlight::set_context,comment=>highlight::set_comment);
  pub fn source(self, source: impl Into<HighlightSource>) -> Self {
    let source = source.into();
    self.transform(move |draft| highlight::set_source(draft, &source))
  }
  pub fn add_attribution(self, value: HighlightAttribution) -> Self {
    self.transform(move |draft| highlight::add_attribution(draft, &value))
  }
  pub fn attributions(self, values: Vec<HighlightAttribution>) -> Self {
    self.transform(move |draft| highlight::set_attributions(draft, &values))
  }
  zap_method!();
}

impl ReactionFactory {
  pub fn create(event: impl Into<ReactionParent>, reaction: impl Into<Reaction>) -> Self {
    Self::blank().react_to(event).reaction(reaction)
  }
  pub fn like(event: &Event) -> Self {
    Self::create(event, Reaction::default())
  }
  pub fn dislike(event: &Event) -> Self {
    Self::create(event, "-")
  }
  pub fn react_to(self, event: impl Into<ReactionParent>) -> Self {
    let parent = event.into();
    self.transform(move |draft| reaction::set_reaction_parent(draft, &parent, None, None))
  }
  pub fn reaction(self, value: impl Into<Reaction>) -> Self {
    let value = value.into();
    self.transform(move |draft| {
      reaction::set_reaction(draft, &value);
      if let Reaction::Emoji(emoji) = &value {
        crate::factory::operations::include_emojis(draft, std::slice::from_ref(emoji));
      }
    })
  }
}

impl ShareFactory {
  pub fn create(event: &Event) -> Self {
    Self::blank().set_event(event)
  }
  pub fn share(event: &Event) -> Self {
    Self::create(event)
  }
  pub fn set_event(self, event: &Event) -> Self {
    let event = event.clone();
    self.transform(move |draft| {
      share::set_share_kind(draft, &event);
      share::embed_shared_event(draft, &event);
      share::set_share_tags(draft, &event, None, None);
    })
  }
  zap_method!();
}
