use std::sync::Arc;

pub use super::super::helpers::ComponentMap;
use super::super::helpers::{LinkRenderer, Rendered, build_link_renderer, render_nast};
use crate::content::{
  nast::{Root, SourceEvent, truncate_content},
  text::{CacheKey, Source, TEXT_NOTE_TRANSFORMERS, Transformers, get_parsed_content_with},
};

pub type RenderedNodes<R> = Arc<[Rendered<R>]>;

struct RenderedTree<R> {
  root: Arc<Root>,
  keys: Vec<&'static str>,
  output: RenderedNodes<R>,
}

pub struct RenderMemo<R>(Option<RenderedTree<R>>);

impl<R> Default for RenderMemo<R> {
  fn default() -> Self {
    Self(None)
  }
}

pub fn use_render_nast<R>(
  memo: &mut RenderMemo<R>,
  root: Option<Arc<Root>>,
  components: &ComponentMap<R>,
) -> Option<RenderedNodes<R>> {
  let Some(root) = root else {
    memo.0 = None;
    return None;
  };
  // Applesauce memoizes by tree identity and ordered component names.
  if let Some(tree) = &memo.0
    && Arc::ptr_eq(&tree.root, &root)
    && components.keys().eq(tree.keys.iter().copied())
  {
    return Some(tree.output.clone());
  }
  let output: RenderedNodes<R> = render_nast(&root, components).into();
  memo.0 = Some(RenderedTree {
    root,
    keys: components.keys().collect(),
    output: output.clone(),
  });
  Some(output)
}

pub struct RenderOptions<R> {
  pub cache_key: CacheKey,
  pub transformers: Option<Arc<Transformers>>,
  pub link_renderers: Option<Arc<[LinkRenderer<R>]>>,
  pub content: Option<String>,
  pub max_length: Option<usize>,
}

impl<R> Default for RenderOptions<R> {
  fn default() -> Self {
    Self {
      cache_key: CacheKey::Default,
      transformers: None,
      link_renderers: None,
      content: None,
      max_length: None,
    }
  }
}

struct Parsed {
  // The parsed root already owns the event, so only raw strings need storage.
  text: Option<String>,
  content: Option<String>,
  cache_key: CacheKey,
  cached: bool,
  transformers: Option<Arc<Transformers>>,
  root: Arc<Root>,
  truncated: Option<(usize, Arc<Root>)>,
}

impl Parsed {
  fn uses_cache<R>(source: &Source<'_>, options: &RenderOptions<R>) -> bool {
    matches!(source, Source::CachedEvent(_) | Source::CachedTemplate(_))
      && match options.cache_key {
        CacheKey::Disabled => false,
        CacheKey::Default => options.content.is_none(),
        CacheKey::Named(_) => true,
      }
  }

  fn matches<R>(&self, source: &Source<'_>, options: &RenderOptions<R>) -> bool {
    // Equal wire events can have different private parse caches. Ask the
    // input's cache for its tree before deciding whether to reuse a render.
    if self.cached || Self::uses_cache(source, options) {
      return false;
    }
    if self.content != options.content || self.cache_key != options.cache_key {
      return false;
    }
    match (&self.transformers, &options.transformers) {
      (Some(before), Some(now)) if Arc::ptr_eq(before, now) => {}
      (None, None) => {}
      _ => return false,
    }
    match (source, &self.root.event) {
      (Source::Text(value), _) => self.text.as_deref() == Some(*value),
      (Source::Event(value), Some(SourceEvent::Event(previous))) => *value == previous,
      (Source::CachedEvent(value), Some(SourceEvent::Event(previous))) => {
        value.as_ref() == previous
      }
      (Source::Template(value), Some(SourceEvent::Template(previous))) => *value == previous,
      (Source::CachedTemplate(value), Some(SourceEvent::Template(previous))) => {
        value.template() == previous
      }
      _ => false,
    }
  }

  fn parse<R>(source: Source<'_>, options: &RenderOptions<R>) -> Self {
    let cached = Self::uses_cache(&source, options);
    let text = match &source {
      Source::Text(text) => Some((*text).to_owned()),
      _ => None,
    };
    let transformers = options
      .transformers
      .as_deref()
      .unwrap_or(&TEXT_NOTE_TRANSFORMERS);
    let root = get_parsed_content_with(
      source,
      options.content.as_deref(),
      transformers,
      options.cache_key,
    );
    Self {
      text,
      content: options.content.clone(),
      cache_key: options.cache_key,
      cached,
      transformers: options.transformers.clone(),
      root,
      truncated: None,
    }
  }

  fn view(&mut self, max_length: Option<usize>) -> Arc<Root> {
    let Some(length) = max_length.filter(|n| *n > 0) else {
      self.truncated = None;
      return self.root.clone();
    };
    if let Some((previous, tree)) = &self.truncated
      && *previous == length
    {
      return tree.clone();
    }
    let tree = truncate_content(&self.root, length);
    let view = if tree.truncated {
      Arc::new(tree)
    } else {
      self.root.clone()
    };
    self.truncated = Some((length, view.clone()));
    view
  }
}

pub struct RenderedContent<R> {
  parsed: Option<Parsed>,
  rendered: RenderMemo<R>,
}

impl<R> Default for RenderedContent<R> {
  fn default() -> Self {
    Self {
      parsed: None,
      rendered: RenderMemo::default(),
    }
  }
}

pub fn use_rendered_content<R: From<String> + 'static>(
  memo: &mut RenderedContent<R>,
  source: Option<Source<'_>>,
  components: &ComponentMap<R>,
  options: &RenderOptions<R>,
) -> Option<RenderedNodes<R>> {
  let Some(source) = source.filter(|input| !matches!(input, Source::Text(""))) else {
    *memo = RenderedContent::default();
    return None;
  };
  let mut parsed = match memo.parsed.take() {
    Some(previous) if previous.matches(&source, options) => previous,
    previous => {
      let mut fresh = Parsed::parse(source, options);
      if let Some(previous) = previous
        && Arc::ptr_eq(&previous.root, &fresh.root)
      {
        fresh.truncated = previous.truncated;
      }
      fresh
    }
  };
  let tree = parsed.view(options.max_length);
  memo.parsed = Some(parsed);
  let custom = options.link_renderers.as_ref().map(|handlers| {
    components
      .clone()
      .with("link", build_link_renderer(handlers.clone()))
  });
  use_render_nast(
    &mut memo.rendered,
    Some(tree),
    custom.as_ref().unwrap_or(components),
  )
}

#[cfg(test)]
mod tests;
