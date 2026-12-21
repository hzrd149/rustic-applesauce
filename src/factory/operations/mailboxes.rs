use crate::factory::{EventTemplate, FactoryError, Tags};
use crate::helpers::normalize_url;

use super::tag;

#[derive(Clone, Copy)]
enum Direction {
  Inbox,
  Outbox,
}

impl Direction {
  fn marker(self) -> &'static str {
    match self {
      Self::Inbox => "read",
      Self::Outbox => "write",
    }
  }

  fn opposite(self) -> &'static str {
    match self {
      Self::Inbox => "write",
      Self::Outbox => "read",
    }
  }
}

fn position(tags: &Tags, normalized: &str) -> Option<usize> {
  tags
    .iter()
    .position(|t| tag::named(t, "r") && t.get(1).is_some_and(|url| tag::same_url(url, normalized)))
}

fn add(tags: &mut Tags, url: String, direction: Direction) {
  if let Some(index) = position(tags, &url) {
    if tags[index]
      .get(2)
      .is_some_and(|s| s == direction.opposite())
    {
      tags[index] = vec!["r".into(), url];
    }
  } else {
    tags.push(vec!["r".into(), url, direction.marker().into()]);
  }
}

fn remove(tags: &mut Tags, url: String, direction: Direction) {
  if let Some(index) = position(tags, &url) {
    if tags[index].len() == 2 {
      tags[index] = vec!["r".into(), url, direction.opposite().into()];
    } else {
      tags.remove(index);
    }
  }
}

fn set(tags: &mut Tags, urls: &[String], direction: Direction) -> Result<(), FactoryError> {
  let normalized = urls
    .iter()
    .map(|s| normalize_url(s))
    .collect::<Result<Vec<_>, _>>()?;
  tags.retain_mut(|t| {
    if !tag::named(t, "r") || t.len() < 2 {
      return true;
    }
    if t.len() == 2 {
      t.push(direction.opposite().into());
    }
    t[2] != direction.marker()
  });
  for url in normalized {
    add(tags, url, direction);
  }
  Ok(())
}

pub fn add_inbox_relay(draft: &mut EventTemplate, url: &str) -> Result<(), FactoryError> {
  add(&mut draft.tags, normalize_url(url)?, Direction::Inbox);
  Ok(())
}

pub fn add_outbox_relay(draft: &mut EventTemplate, url: &str) -> Result<(), FactoryError> {
  add(&mut draft.tags, normalize_url(url)?, Direction::Outbox);
  Ok(())
}

pub fn remove_inbox_relay(draft: &mut EventTemplate, url: &str) -> Result<(), FactoryError> {
  remove(&mut draft.tags, normalize_url(url)?, Direction::Inbox);
  Ok(())
}

pub fn remove_outbox_relay(draft: &mut EventTemplate, url: &str) -> Result<(), FactoryError> {
  remove(&mut draft.tags, normalize_url(url)?, Direction::Outbox);
  Ok(())
}

pub fn add_mailbox_relay(draft: &mut EventTemplate, url: &str) -> Result<(), FactoryError> {
  tag::add_relay_tag(&mut draft.tags, url, "r", true)
}

pub fn remove_mailbox_relay(draft: &mut EventTemplate, url: &str) {
  tag::remove_relay_tag(&mut draft.tags, url, "r");
}

pub fn set_inbox_relays(draft: &mut EventTemplate, urls: &[String]) -> Result<(), FactoryError> {
  set(&mut draft.tags, urls, Direction::Inbox)
}

pub fn set_outbox_relays(draft: &mut EventTemplate, urls: &[String]) -> Result<(), FactoryError> {
  set(&mut draft.tags, urls, Direction::Outbox)
}
