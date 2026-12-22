use std::sync::Arc;

use futures_util::StreamExt;
use parking_lot::Mutex;

use super::*;
use crate::{
  Event,
  factory::{EventTemplate, blank_event_template},
  rx::{self, DeliveryError},
  signers::{PrivateKeySigner, Signer},
  store::EventStore,
  streams::Capacity,
};

mod runner;

fn runner() -> ActionRunner {
  ActionRunner::new(EventStore::new(), Arc::new(PrivateKeySigner::new()))
}

async fn collect(runner: &ActionRunner, action: Action) -> Result<Vec<Event>, ActionError> {
  let mut stream = rx::try_bounded(runner.exec(action), Capacity::new(128).unwrap());
  let mut output = Vec::new();
  while let Some(value) = stream.next().await {
    match value {
      Ok(event) => output.push(event),
      Err(DeliveryError::Source(error)) => return Err(error),
      Err(DeliveryError::Lagged { missed }) => panic!("test missed {missed} events"),
    }
  }
  Ok(output)
}

mod profile;

async fn one(runner: &ActionRunner, action: Action) -> Event {
  let mut output = collect(runner, action).await.unwrap();
  assert_eq!(output.len(), 1);
  let event = output.pop().unwrap();
  assert!(crate::signers::verify_event(&event));
  event
}

async fn signed(runner: &ActionRunner, kind: u64, tags: Vec<Vec<String>>, content: &str) -> Event {
  runner
    .signer
    .sign_event(EventTemplate {
      kind,
      created_at: crate::helpers::unix_now(),
      tags,
      content: content.to_owned(),
    })
    .await
    .unwrap()
}

async fn published(runner: &ActionRunner, action: Action) -> Vec<(Event, Option<Vec<String>>)> {
  let output = Arc::new(Mutex::new(Vec::new()));
  let runner = runner.clone().with_sync_publisher({
    let output = output.clone();
    move |event, relays| output.lock().push((event, relays))
  });
  runner.run(action).await.unwrap();
  std::mem::take(&mut *output.lock())
}

async fn routed(runner: &ActionRunner, action: Action) -> (Event, Option<Vec<String>>) {
  let mut output = published(runner, action).await;
  assert_eq!(output.len(), 1);
  output.pop().unwrap()
}

fn private_tags(runner: &ActionRunner, event: &Event) -> Vec<Vec<String>> {
  let cached = runner.events.get_cached_event(&event.id).unwrap();
  crate::helpers::parse_hidden_tags(crate::helpers::get_encrypted_content(&cached).unwrap())
    .unwrap()
}

fn has(event: &Event, name: &str, value: &str) -> bool {
  event
    .tags
    .iter()
    .any(|tag| tag.first().is_some_and(|s| s == name) && tag.get(1).is_some_and(|s| s == value))
}

fn address(kind: u64, id: &str) -> crate::helpers::AddressPointer {
  crate::helpers::AddressPointer {
    kind,
    identifier: id.into(),
    pubkey: "a".repeat(64),
    relays: vec![],
  }
}

fn emoji() -> crate::factory::Emoji {
  crate::factory::Emoji {
    shortcode: "wave".into(),
    url: "https://example.com/wave.png".into(),
    address: None,
  }
}
mod apps;
mod lists;
mod messages;
