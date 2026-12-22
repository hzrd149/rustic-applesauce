use super::*;
use crate::factory::{Emoji, TextContentOptions};
use crate::signers::{PrivateKeySigner, Signer};
use std::sync::Arc;

macro_rules! tags {
  ($([$($part:expr),+ $(,)?]),* $(,)?) => {
    vec![$(vec![$(($part).to_string()),+]),*]
  };
}

fn event(kind: u64) -> Event {
  Event {
    kind,
    created_at: 1,
    tags: vec![],
    content: String::new(),
    id: "a".repeat(64),
    pubkey: "b".repeat(64),
    sig: "0".repeat(128),
  }
}

fn from_draft(draft: EventTemplate) -> Event {
  Event {
    tags: draft.tags,
    content: draft.content,
    created_at: draft.created_at,
    ..event(draft.kind)
  }
}

fn address(kind: u64, identifier: &str) -> AddressPointer {
  AddressPointer {
    kind,
    identifier: identifier.to_owned(),
    pubkey: "b".repeat(64),
    relays: vec![],
  }
}

fn emoji() -> Emoji {
  Emoji {
    shortcode: "apple".into(),
    url: "https://cdn/a.png".into(),
    address: None,
  }
}

mod lists;

mod apps;
mod badges;
mod git;
mod groups;
mod manifests;
mod media;
mod messages;
mod options;
mod relay_hints;
mod schedule;
mod social;
mod streams;
mod typed;
mod zaps;
