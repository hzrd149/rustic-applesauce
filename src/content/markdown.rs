use ::markdown::{ParseOptions, mdast::Node, message::Message, to_mdast};
use regex::Captures;
use serde::Serialize;
use serde_json::{Value, json};

use super::nast::{CashuToken, Replacement, replace_value};
use crate::{
  common::helpers::{ParsedBlossomUri, parse_blossom_uri},
  helpers::{DecodeResult, Pattern, Tokens, decode_pointer},
  wallet::helpers::decode_token,
};

// MDAST extensions attach arbitrary "data" to links. Keeping the tree in its
// JSON form also preserves fields added by earlier, unrelated remark plugins.
pub type Mdast = Value;

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(tag = "type", rename = "link")]
pub struct MdastLink<D> {
  pub data: D,
  pub url: String,
  pub children: Vec<Mdast>,
}

pub type BlossomMdastLink = MdastLink<ParsedBlossomUri>;
pub type NostrMention = MdastLink<DecodeResult>;
pub type CashuMdastLink = MdastLink<CashuToken>;

impl BlossomMdastLink {
  pub fn from_uri(raw: &str) -> Option<Self> {
    Some(Self {
      data: parse_blossom_uri(raw)?,
      url: raw.to_owned(),
      children: vec![text(raw)],
    })
  }
}

pub fn parse(input: &str) -> Result<Mdast, Message> {
  to_mdast(input, &ParseOptions::default()).map(|tree| from_mdast(input, tree))
}

pub fn from_mdast(input: &str, mut tree: Node) -> Mdast {
  if !input.is_ascii() {
    // markdown-rs counts bytes. Remark counts UTF-16 code units for both
    // offset and column. Only multibyte scalars change the running delta.
    let mut offsets = vec![(0, 0)];
    let mut delta = 0;
    for (byte, ch) in input.char_indices() {
      if !ch.is_ascii() {
        delta += ch.len_utf8() - ch.len_utf16();
        offsets.push((byte + ch.len_utf8(), delta));
      }
    }
    convert_positions(&mut tree, &offsets);
  }
  json!(tree)
}

fn convert_positions(node: &mut Node, offsets: &[(usize, usize)]) {
  let utf16 = |byte: usize| {
    let end = offsets.partition_point(|(start, _)| *start <= byte);
    byte - offsets[end - 1].1
  };
  if let Some(position) = node.position_mut() {
    for point in [&mut position.start, &mut position.end] {
      let line_start = point.offset.saturating_sub(point.column.saturating_sub(1));
      point.offset = utf16(point.offset);
      point.column = point
        .offset
        .saturating_sub(utf16(line_start))
        .saturating_add(1);
    }
  }
  if let Some(children) = node.children_mut() {
    for child in children {
      convert_positions(child, offsets);
    }
  }
}

fn text(value: &str) -> Mdast {
  json!({"type": "text", "value":value})
}

fn visit(tree: &mut Mdast, find: Pattern, build: fn(&Captures<'_>) -> Option<Mdast>) {
  let Some(children) = tree.get_mut("children").and_then(Value::as_array_mut) else {
    return;
  };
  let mut output = Vec::with_capacity(children.len());
  for mut node in children.drain(..) {
    if node.get("type").and_then(Value::as_str) == Some("text")
      && let Some(input) = node.get("value").and_then(Value::as_str)
      && let Some(replacement) = replace_value(
        input,
        find.into(),
        true,
        |caps| build(caps).map_or(Replacement::Reject, Replacement::Node),
        text,
      )
    {
      output.extend(replacement);
    } else {
      visit(&mut node, find, build);
      output.push(node);
    }
  }
  *children = output;
}

pub fn remark_blossom_uris(tree: &mut Mdast) {
  visit(tree, Tokens::BLOSSOM, |caps| {
    BlossomMdastLink::from_uri(&caps[0]).map(|link| json!(link))
  });
}

pub fn remark_nostr_mentions(tree: &mut Mdast) {
  visit(tree, Tokens::NOSTR_LINK, |caps| {
    let encoded = &caps[1];
    Some(json!(NostrMention {
      data: decode_pointer(encoded)?,
      url: format!("nostr:{encoded}"),
      children: Vec::new(),
    }))
  });
}

pub fn remark_cashu_tokens(tree: &mut Mdast) {
  visit(tree, Tokens::CASHU, |caps| {
    let raw = &caps[1];
    Some(json!(CashuMdastLink {
      data: CashuToken {
        token: decode_token(raw).ok()?,
        raw: raw.to_owned()
      },
      url: format!("cashu:{raw}"),
      children: vec![text(raw)],
    }))
  });
}
