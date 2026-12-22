use std::sync::{Arc, LazyLock, Weak};

use super::{blossom_uris, emojis, galleries, hashtags, imeta_links, links, nostr_mentions};
use crate::{
  Event,
  content::nast::{Node, Root, SourceEvent, eol_metadata},
  factory::{CachedTemplate, EventTemplate},
  helpers::{CachedEvent, ValueCache},
};

pub const TEXT_NOTE_CONTENT_SYMBOL: &str = "text-note-content";
const CUSTOM_TREES: &str = "text-custom-content";

pub enum Source<'a> {
  Text(&'a str),
  Event(&'a Event),
  Template(&'a EventTemplate),
  CachedEvent(&'a mut CachedEvent),
  CachedTemplate(&'a mut CachedTemplate),
}

impl<'a> From<&'a str> for Source<'a> {
  fn from(text: &'a str) -> Self {
    Self::Text(text)
  }
}

impl<'a> From<&'a String> for Source<'a> {
  fn from(text: &'a String) -> Self {
    Self::Text(text)
  }
}

impl<'a> From<&'a Event> for Source<'a> {
  fn from(event: &'a Event) -> Self {
    Self::Event(event)
  }
}

impl<'a> From<&'a EventTemplate> for Source<'a> {
  fn from(template: &'a EventTemplate) -> Self {
    Self::Template(template)
  }
}

impl<'a> From<&'a mut CachedEvent> for Source<'a> {
  fn from(event: &'a mut CachedEvent) -> Self {
    Self::CachedEvent(event)
  }
}

impl<'a> From<&'a mut CachedTemplate> for Source<'a> {
  fn from(template: &'a mut CachedTemplate) -> Self {
    Self::CachedTemplate(template)
  }
}

impl Source<'_> {
  fn cache(&mut self) -> Option<&mut ValueCache> {
    match self {
      Self::CachedEvent(event) => Some(event.cache_mut()),
      Self::CachedTemplate(template) => Some(template.cache_mut()),
      _ => None,
    }
  }

  fn tree(&self, content: Option<&str>) -> Root {
    let (text, event) = match self {
      Self::Text(text) => (*text, None),
      Self::Event(event) => (
        event.content.as_str(),
        Some(SourceEvent::Event((*event).clone())),
      ),
      Self::Template(template) => (
        template.content.as_str(),
        Some(SourceEvent::Template((*template).clone())),
      ),
      Self::CachedEvent(event) => return Source::Event(event).tree(content),
      Self::CachedTemplate(template) => return Source::Template(template.template()).tree(content),
    };
    let value = content.filter(|v| !v.is_empty()).unwrap_or(text);
    let mut root = Root::new(vec![Node::text(value)]);
    root.event = event;
    root
  }
}

pub fn create_event_content_tree<'a>(source: impl Into<Source<'a>>, content: Option<&str>) -> Root {
  source.into().tree(content)
}

pub use create_event_content_tree as create_text_note_ats;

type Transformer = Arc<dyn Fn(&mut Root) + Send + Sync>;
type CachedTrees = Vec<(Weak<()>, Arc<Root>)>;

#[derive(Clone, Default)]
pub struct Transformers {
  id: Arc<()>,
  steps: Vec<Transformer>,
}

impl Transformers {
  pub fn new(steps: &[fn(&mut Root)]) -> Self {
    let mut transformers = Self::default();
    for &step in steps {
      transformers.steps.push(Arc::new(step));
    }
    transformers
  }

  pub fn with(mut self, step: impl Fn(&mut Root) + Send + Sync + 'static) -> Self {
    self.id = Arc::new(());
    self.steps.push(Arc::new(step));
    self
  }

  pub fn apply(&self, tree: &mut Root) {
    for step in &self.steps {
      step(tree);
    }
  }
}

pub static TEXT_NOTE_TRANSFORMERS: LazyLock<Transformers> = LazyLock::new(|| {
  Transformers::new(&[
    blossom_uris,
    links,
    nostr_mentions,
    galleries,
    emojis,
    hashtags,
    eol_metadata,
    imeta_links,
  ])
});

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CacheKey {
  #[default]
  Default,
  Disabled,
  Named(&'static str),
}

pub fn get_parsed_content<'a>(source: impl Into<Source<'a>>) -> Arc<Root> {
  get_parsed_content_with(source, None, &TEXT_NOTE_TRANSFORMERS, CacheKey::Default)
}

pub fn get_parsed_content_with<'a>(
  source: impl Into<Source<'a>>,
  content: Option<&str>,
  transformers: &Transformers,
  key: CacheKey,
) -> Arc<Root> {
  parse(source.into(), content, transformers, key)
}

fn parse(
  mut source: Source<'_>,
  content: Option<&str>,
  transformers: &Transformers,
  key: CacheKey,
) -> Arc<Root> {
  let key = match key {
    CacheKey::Default if content.is_some() => CacheKey::Disabled,
    CacheKey::Default if Arc::ptr_eq(&transformers.id, &TEXT_NOTE_TRANSFORMERS.id) => {
      CacheKey::Named(TEXT_NOTE_CONTENT_SYMBOL)
    }
    other => other,
  };
  let id = Arc::downgrade(&transformers.id);
  if let Some(cache) = source.cache() {
    let hit = match key {
      CacheKey::Named(name) => cache.get::<Arc<Root>>(name),
      CacheKey::Default => cache
        .get::<CachedTrees>(CUSTOM_TREES)
        .and_then(|trees| trees.iter().find(|(k, _)| k.ptr_eq(&id)))
        .map(|(_, root)| root),
      CacheKey::Disabled => None,
    };
    if let Some(root) = hit {
      return Arc::clone(root);
    }
  }
  let mut tree = source.tree(content);
  transformers.apply(&mut tree);
  let root = Arc::new(tree);
  if let Some(cache) = source.cache() {
    match key {
      CacheKey::Named(name) => cache.set(name, Arc::clone(&root)),
      CacheKey::Default => {
        let mut trees = cache
          .get::<CachedTrees>(CUSTOM_TREES)
          .cloned()
          .unwrap_or_default();
        // An event keeps its custom trees while the associated pipeline is
        // live. Dropping that pipeline frees its slot on the next insertion.
        trees.retain(|(k, _)| k.strong_count() > 0);
        trees.push((id, Arc::clone(&root)));
        cache.set(CUSTOM_TREES, trees);
      }
      CacheKey::Disabled => {}
    }
  }
  root
}

pub fn remove_parsed_text_content<'a>(source: impl Into<Source<'a>>) -> bool {
  source
    .into()
    .cache()
    .is_some_and(|cache| cache.remove(TEXT_NOTE_CONTENT_SYMBOL))
}
