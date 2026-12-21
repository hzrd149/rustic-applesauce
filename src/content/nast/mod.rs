use std::{fmt, sync::Arc};

use serde::Serialize;

use crate::{
  Event,
  common::helpers::{FileMetadataFields, ParsedBlossomUri, ParsedInvoice},
  factory::EventTemplate,
  helpers::DecodeResult,
  wallet::helpers::Token,
};

mod replace;
pub use replace::{Find, Replacement, Rule, find_and_replace};
pub(super) use replace::{replace_value, visit};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct CommonData {
  pub eol: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Text {
  #[serde(serialize_with = "str::serialize")]
  pub value: Arc<str>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Link {
  pub value: String,
  pub href: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub metadata: Option<Box<FileMetadataFields>>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Gallery {
  pub links: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Mention {
  pub decoded: DecodeResult,
  pub encoded: String,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Hashtag {
  pub name: String,
  pub hashtag: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub tag: Option<Vec<String>>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Emoji {
  pub code: String,
  pub raw: String,
  pub url: String,
  pub tag: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct BlossomUri {
  pub raw: String,
  #[serde(flatten)]
  pub parsed: ParsedBlossomUri,
}

#[derive(Clone, PartialEq, Serialize)]
pub struct CashuToken {
  #[serde(serialize_with = "serialize_cashu_token")]
  pub token: Token,
  pub raw: String,
}

fn serialize_cashu_token<S: serde::Serializer>(
  token: &Token,
  serializer: S,
) -> Result<S::Ok, S::Error> {
  token.to_cashu_json().serialize(serializer)
}

// The encoded token also contains the proof secrets.
impl fmt::Debug for CashuToken {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("CashuToken")
      .field("token", &self.token)
      .finish_non_exhaustive()
  }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct LightningInvoice {
  pub invoice: String,
  pub parsed: ParsedInvoice,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum Content {
  Text(Text),
  Link(Link),
  Gallery(Gallery),
  Mention(Mention),
  Hashtag(Hashtag),
  Emoji(Emoji),
  Blossom(BlossomUri),
  Cashu(CashuToken),
  Lightning(LightningInvoice),
  Root,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Node {
  #[serde(flatten)]
  pub content: Content,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub data: Option<CommonData>,
  #[serde(skip_serializing_if = "Vec::is_empty")]
  pub children: Vec<Node>,
}

impl Node {
  pub fn kind(&self) -> &'static str {
    match self.content {
      Content::Text(_) => "text",
      Content::Link(_) => "link",
      Content::Gallery(_) => "gallery",
      Content::Mention(_) => "mention",
      Content::Hashtag(_) => "hashtag",
      Content::Emoji(_) => "emoji",
      Content::Blossom(_) => "blossom",
      Content::Cashu(_) => "cashu",
      Content::Lightning(_) => "lightning",
      Content::Root => "root",
    }
  }

  pub fn new(content: Content) -> Self {
    Self {
      content,
      data: None,
      children: Vec::new(),
    }
  }

  pub fn text(value: impl Into<Arc<str>>) -> Self {
    Self::new(Content::Text(Text {
      value: value.into(),
    }))
  }

  pub fn nested(children: Vec<Node>) -> Self {
    Self {
      children,
      ..Self::new(Content::Root)
    }
  }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(untagged)]
pub enum SourceEvent {
  Event(Event),
  Template(EventTemplate),
}

impl SourceEvent {
  pub fn tags(&self) -> &[Vec<String>] {
    match self {
      Self::Event(event) => &event.tags,
      Self::Template(template) => &template.tags,
    }
  }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct Root {
  #[serde(rename = "type")]
  kind: RootKind,
  pub children: Vec<Node>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub event: Option<SourceEvent>,
  #[serde(skip_serializing_if = "std::ops::Not::not")]
  pub truncated: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
enum RootKind {
  #[default]
  #[serde(rename = "root")]
  Root,
}

impl Root {
  pub fn new(children: Vec<Node>) -> Self {
    Self {
      children,
      ..Self::default()
    }
  }
}

pub fn eol_metadata(tree: &mut Root) {
  let mut last = true;
  let mut next_starts_line = false;
  for node in tree.children.iter_mut().rev() {
    let ends_line = matches!(&node.content, Content::Text(t) if t.value.ends_with('\n'));
    if last || next_starts_line || ends_line {
      node.data.get_or_insert_default().eol = true;
    }
    next_starts_line = matches!(&node.content, Content::Text(t) if t.value.starts_with('\n'));
    last = false;
  }
}

pub const DEFAULT_TRUNCATE_LENGTH: usize = 256;

fn width(value: &str) -> usize {
  value.encode_utf16().count()
}

fn node_width(content: &Content) -> usize {
  match content {
    Content::Hashtag(t) => 1 + width(&t.hashtag),
    Content::Mention(_) => 10,
    Content::Cashu(t) => width(&t.raw),
    Content::Blossom(t) => width(&t.raw),
    Content::Gallery(t) => t.links.iter().map(|link| width(link)).sum(),
    Content::Link(t) => width(&t.value),
    Content::Text(t) => width(&t.value),
    Content::Emoji(_) => 1,
    Content::Lightning(_) | Content::Root => 0,
  }
}

fn truncate_text(value: &str, budget: usize) -> &str {
  // JS counts UTF-16 code units. A Rust str must end on a scalar boundary.
  let mut units = 0;
  let mut cut = 0;
  for (offset, ch) in value.char_indices() {
    if units > budget && ch == '\n' {
      return &value[..offset];
    }
    units += ch.len_utf16();
    if units <= budget {
      cut = offset + ch.len_utf8();
    }
  }
  &value[..cut]
}

pub fn truncate_content(tree: &Root, max_length: usize) -> Root {
  let mut remaining = max_length;
  for (index, node) in tree.children.iter().enumerate() {
    let len = node_width(&node.content);
    if len > remaining {
      let mut children = tree.children[..index].to_vec();
      if let Content::Text(text) = &node.content {
        children.push(Node::text(truncate_text(&text.value, remaining)));
      }
      return Root {
        children,
        event: tree.event.clone(),
        truncated: true,
        ..Root::default()
      };
    }
    remaining -= len;
  }
  tree.clone()
}
