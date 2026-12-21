use super::*;
use crate::{Event, Filter};
use serde_json::{Value, json};

fn event(kind: u64) -> Event {
  Event {
    id: "b".repeat(64),
    pubkey: "a".repeat(64),
    created_at: 1_732_999_999,
    kind,
    tags: Vec::new(),
    content: "hello rumor".into(),
    sig: "c".repeat(128),
  }
}

fn strings(values: &[&str]) -> Vec<String> {
  values.iter().map(|value| value.to_string()).collect()
}

fn filter(fields: Value) -> Filter {
  serde_json::from_value(fields).unwrap()
}

fn enable_hidden_contacts(event: &mut CachedEvent) {
  let mut registry = EncryptionRegistry::default();
  registry.set_hidden_tags_encryption_method(3, EncryptionMethod::Nip04);
  registry.apply(event);
}

mod cache;
mod encrypted;
mod event_cache;
mod events;
mod filters;
mod keys;
mod pipeline;
mod pointers;
mod profiles;
mod tags;
mod urls;
