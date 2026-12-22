use regex::Captures;
use std::collections::{HashMap, VecDeque};

use super::nast::{
  self, BlossomUri, Content, Emoji, Gallery, Hashtag, Link, Mention, Node, Replacement, Root, Rule,
  SourceEvent,
};
pub use super::nast::{CashuToken, LightningInvoice};
use crate::{
  common::helpers::{
    get_emoji_tag, get_hashtag_tag, get_media_attachments_from_tags, parse_blossom_uri,
    parse_bolt11,
  },
  helpers::{
    IMAGE_EXT, Pattern, Tokens, decode_pointer, get_url_filename, regexp::space, serialize_url,
  },
  wallet::helpers::decode_token,
};

mod processor;
pub use processor::*;

fn transform(
  tree: &mut Root,
  pattern: Pattern,
  mut build: impl FnMut(&Captures<'_>, &[Vec<String>]) -> Option<Content>,
) {
  let tags = tree
    .event
    .as_ref()
    .map(SourceEvent::tags)
    .unwrap_or_default();
  let mut rule = Rule::new(pattern, |caps| match build(caps, tags) {
    Some(node) => Replacement::Node(Node::new(node)),
    None => Replacement::Reject,
  });
  nast::visit(&mut tree.children, &mut rule);
}

pub fn blossom_uris(tree: &mut Root) {
  transform(tree, Tokens::BLOSSOM, |caps, _| {
    parse_blossom_uri(&caps[0]).map(|parsed| {
      Content::Blossom(BlossomUri {
        raw: caps[0].to_owned(),
        parsed,
      })
    })
  });
}

pub fn links(tree: &mut Root) {
  transform(tree, Tokens::LINK, |caps, _| {
    Some(Content::Link(Link {
      href: serialize_url(&caps[0]).ok()?,
      value: caps[0].to_owned(),
      metadata: None,
    }))
  });
}

pub fn nostr_mentions(tree: &mut Root) {
  transform(tree, Tokens::NOSTR_LINK, |caps, _| {
    Some(Content::Mention(Mention {
      decoded: decode_pointer(&caps[1])?,
      encoded: caps[1].to_owned(),
    }))
  });
}

pub fn emojis(tree: &mut Root) {
  if tree.event.is_none() {
    return;
  }
  transform(tree, Tokens::EMOJI, |caps, tags| {
    let tag = get_emoji_tag(tags, &caps[1])?;
    Some(Content::Emoji(Emoji {
      code: tag[1].to_lowercase(),
      url: tag[2].clone(),
      raw: caps[0].to_owned(),
      tag: tag.to_vec(),
    }))
  });
}

pub fn hashtags(tree: &mut Root) {
  transform(tree, Tokens::HASHTAG, |caps, tags| {
    let tag = get_hashtag_tag(tags, &caps[1]);
    Some(Content::Hashtag(Hashtag {
      name: caps[1].to_owned(),
      hashtag: tag.map_or(&caps[1], |t| t[1].as_str()).to_lowercase(),
      tag: tag.map(<[String]>::to_vec),
    }))
  });
}

pub fn cashu_tokens(tree: &mut Root) {
  transform(tree, Tokens::CASHU, |caps, _| {
    Some(Content::Cashu(CashuToken {
      token: decode_token(&caps[1]).ok()?,
      raw: caps[1].to_owned(),
    }))
  });
}

pub fn lightning_invoices(tree: &mut Root) {
  transform(tree, Tokens::LIGHTNING, |caps, _| {
    Some(Content::Lightning(LightningInvoice {
      invoice: caps[1].to_owned(),
      parsed: parse_bolt11(&caps[1]).ok()?,
    }))
  });
}

pub fn imeta_links(tree: &mut Root) {
  let Some(event) = &tree.event else { return };
  let attachments = get_media_attachments_from_tags(event.tags());
  let by_url: HashMap<_, _> = attachments
    .into_iter()
    .filter_map(|attachment| {
      let href = serialize_url(attachment.url.as_ref()?).ok()?;
      Some((href, attachment))
    })
    .collect();

  for node in &mut tree.children {
    if let Content::Link(link) = &mut node.content
      && let Some(metadata) = by_url.get(&link.href)
    {
      link.metadata = Some(Box::new(metadata.clone()));
    }
  }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GalleriesOptions {
  pub include_blossom: bool,
}

pub fn galleries(tree: &mut Root) {
  galleries_with(tree, IMAGE_EXT, GalleriesOptions::default());
}

pub fn galleries_with(tree: &mut Root, types: &[&str], options: GalleriesOptions) {
  let mut ranges = VecDeque::new();
  let mut start = 0;
  let mut end = 0;
  let mut resume = 0;
  let mut links = Vec::new();
  for (i, node) in tree.children.iter().enumerate() {
    if i < resume {
      continue;
    }
    let url = match &node.content {
      Content::Link(link) => get_url_filename(&link.href)
        .filter(|name| types.iter().any(|ext| name.ends_with(ext)))
        .map(|_| &link.href),
      Content::Blossom(blob) if options.include_blossom => {
        let ext = format!(".{}", blob.parsed.ext.to_ascii_lowercase());
        types.contains(&ext.as_str()).then_some(&blob.raw)
      }
      Content::Text(t) if !t.value.chars().all(space) => None,
      // Applesauce skips mentions and other non-text nodes when scanning,
      // then replaces the entire range between the first and last image.
      _ => continue,
    };
    if let Some(url) = url {
      if links.is_empty() {
        start = i;
      }
      end = i;
      links.push(url.clone());
    } else if links.len() > 1 {
      ranges.push_back((start, end, std::mem::take(&mut links)));
      // JS resumes at the old end index in the shortened array. Translate
      // that cursor into the original indices so we can compact just once.
      resume = end + (end - start);
    } else {
      links.clear();
    }
  }
  if links.len() > 1 {
    ranges.push_back((start, end, links));
  }
  if ranges.is_empty() {
    return;
  }

  let mut index = 0;
  tree.children.retain_mut(|node| {
    let i = index;
    index += 1;
    let Some((start, end, links)) = ranges.front_mut() else {
      return true;
    };
    if i < *end {
      return i < *start;
    }
    *node = Node::new(Content::Gallery(Gallery {
      links: std::mem::take(links),
    }));
    ranges.pop_front();
    true
  });
}
