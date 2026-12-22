use rustic_applesauce::helpers::{DecodeResult, decode_pointer, normalize_relay_url};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

// Only these relays can be dialed, regardless of hints in an author's events.
#[derive(Clone, Debug)]
pub struct Source {
  pub pubkey: String,
  pub lookup: Vec<String>,
  pub allowed: Vec<String>,
}

// Trust the operator's relay list, never a URL supplied by a remote event.
// The first three are the lookup relays used by the Applesauce examples.
const LOOKUP: &[&str] = &[
  "wss://purplepag.es/",
  "wss://indexer.coracle.social/",
  "wss://relay.vertexlab.io/",
];
const READ: &[&str] = &[
  "wss://relay.damus.io/",
  "wss://nos.lol/",
  "wss://relay.primal.net/",
  "wss://relay.nostr.band/",
  "wss://relay.snort.social/",
  "wss://nostr.wine/",
  "wss://relay.nostr.bg/",
  "wss://nostr.mom/",
  "wss://relay.nostr.net/",
  "wss://offchain.pub/",
  "wss://nostr.land/",
  "wss://relay.noswhere.com/",
];

pub fn public_relays(extra: Vec<String>) -> Result<Vec<String>, &'static str> {
  let mut allowed: Vec<_> = READ.iter().map(|s| s.to_string()).collect();
  for url in extra {
    let relay = normalize_relay_url(&url).map_err(|_| "Invalid relay URL")?;
    if !url.starts_with("wss://") || url.contains(['@', '#', '?']) {
      return Err("Extra relays need a wss:// URL without credentials, queries or fragments.");
    }
    if !allowed.contains(&relay) {
      allowed.push(relay);
    }
  }
  Ok(allowed)
}

// A raw 32-byte value could be either a public or a private key. Require
// the explicit public encoding at both the HTTP and command-line boundaries.
pub fn read_only_key(input: &str) -> Result<String, &'static str> {
  let input = input.trim().strip_prefix("nostr:").unwrap_or(input.trim());
  if input.starts_with("npub1")
    && let Some(DecodeResult::Npub(pubkey)) = decode_pointer(input)
  {
    return Ok(pubkey);
  }
  Err("Enter a valid npub public key.")
}

impl Source {
  pub fn public(pubkey: String, allowed: &[String]) -> Self {
    Self {
      pubkey,
      lookup: LOOKUP.iter().map(|s| s.to_string()).collect(),
      allowed: allowed.to_vec(),
    }
  }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
  pub live: bool,
  pub max_connections: usize,
  pub max_per_author: usize,
  pub fallbacks: Vec<String>,
  pub days: u64,
}

impl Settings {
  pub fn new(source: &Source) -> Self {
    Self {
      live: true,
      max_connections: source.allowed.len().min(12),
      max_per_author: 2,
      // A single outage should still leave a route for authors without an outbox.
      fallbacks: source.allowed.iter().take(2).cloned().collect(),
      days: 1,
    }
  }

  pub fn validate(&self, source: &Source) -> Result<(), &'static str> {
    if !(1..=source.allowed.len()).contains(&self.max_connections)
      || !(1..=4).contains(&self.max_per_author)
    {
      return Err("Relay limits are out of range.");
    }
    if !(1..=7).contains(&self.days) {
      return Err("Choose one to seven days of history.");
    }
    let mut unique = HashSet::new();
    if !self
      .fallbacks
      .iter()
      .all(|url| source.allowed.contains(url) && unique.insert(url))
    {
      return Err("Select distinct fallback relays from the list.");
    }
    Ok(())
  }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct Snapshot {
  pub owner: Person,
  pub total_follows: usize,
  pub failed_lookups: usize,
  pub people: Vec<Person>,
  pub relays: Vec<Route>,
  pub notes: Vec<Note>,
  pub loading: bool,
  pub error: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Person {
  pub pubkey: String,
  pub npub: String,
  pub name: String,
  pub about: String,
  pub picture: Option<String>,
  pub outboxes: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct Route {
  pub url: String,
  pub authors: Vec<String>,
  pub connected: bool,
  pub requests: usize,
  pub unhealthy: bool,
  pub partial: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Note {
  pub id: String,
  pub pubkey: String,
  pub content: String,
  pub created_at: u64,
  pub relays: Vec<String>,
  pub reply: bool,
}
