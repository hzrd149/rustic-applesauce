use std::{collections::HashMap, error::Error, sync::Arc};

use indexmap::IndexMap;
use url::Url;

use crate::content::nast::{Content, Link, Node, Root};

#[derive(Clone, Copy, Debug)]
pub struct ExtraProps<'a> {
  pub node: &'a Node,
}

type Component<R> = Arc<dyn Fn(ExtraProps<'_>) -> Option<R> + Send + Sync>;

pub struct ComponentMap<R>(Arc<IndexMap<&'static str, Component<R>>>);

impl<R> Default for ComponentMap<R> {
  fn default() -> Self {
    Self(Arc::default())
  }
}

impl<R> Clone for ComponentMap<R> {
  fn clone(&self) -> Self {
    Self(self.0.clone())
  }
}

impl<R> ComponentMap<R> {
  pub fn with(
    mut self,
    kind: &'static str,
    component: impl Fn(ExtraProps<'_>) -> Option<R> + Send + Sync + 'static,
  ) -> Self {
    Arc::make_mut(&mut self.0).insert(kind, Arc::new(component));
    self
  }

  pub(super) fn keys(&self) -> impl Iterator<Item = &'static str> + '_ {
    self.0.keys().copied()
  }
}

pub type LinkRenderer<R> =
  Arc<dyn Fn(&Url, &Link) -> Result<Option<R>, Box<dyn Error + Send + Sync>> + Send + Sync>;

pub fn build_link_renderer<R: From<String> + 'static>(
  handlers: impl Into<Arc<[LinkRenderer<R>]>>,
) -> impl Fn(ExtraProps<'_>) -> Option<R> + Send + Sync + 'static {
  let handlers = handlers.into();
  move |ExtraProps { node }| {
    let Content::Link(link) = &node.content else {
      return None;
    };
    if let Ok(url) = Url::parse(&link.href) {
      for render in &*handlers {
        if let Ok(Some(value)) = render(&url, link) {
          return Some(value);
        }
      }
    }
    Some(R::from(link.value.clone()))
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Rendered<R> {
  pub key: String,
  pub value: R,
}

pub fn render_nast<R>(root: &Root, components: &ComponentMap<R>) -> Vec<Rendered<R>> {
  let mut indexes = HashMap::<_, usize>::new();
  root
    .children
    .iter()
    .filter_map(|node| {
      let kind = node.kind();
      let index = indexes.entry(kind).or_default();
      let current = *index;
      *index += 1;
      let value = components.0.get(kind)?(ExtraProps { node })?;
      Some(Rendered {
        key: format!("{kind}-{current}"),
        value,
      })
    })
    .collect()
}
