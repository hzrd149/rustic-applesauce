use rustic_applesauce::{
  Event, EventStore, ObservableExt, Rx,
  common::helpers::get_nip10_references,
  helpers::{
    OutboxMap, get_display_name, get_outboxes, get_profile_content, get_profile_picture,
    npub_encode,
  },
  relay::{RelayLiveness, client::RelayPool},
  rx::{self, Branches},
};

use crate::model::{Note, Person, Route};

pub(super) fn activity(
  pool: RelayPool,
  maps: Rx<OutboxMap>,
  health: &RelayLiveness,
  allowed: Vec<String>,
) -> Rx<Vec<Route>> {
  let unhealthy = health
    .unhealthy_observable()
    .map(move |mut urls| {
      urls.retain(|url| allowed.contains(url));
      urls
    })
    .distinct_until_changed()
    .into_cloneable_boxed();
  let selected = (maps, unhealthy).combine();
  rx::switch_map(selected, move |(mut map, unhealthy)| {
    for url in &unhealthy {
      map.entry(url.clone()).or_default();
    }
    if map.is_empty() {
      return rx::of(vec![]);
    }
    let mut views = Vec::new();
    for (url, users) in map {
      let route = Route {
        authors: users.into_iter().map(|p| p.pubkey).collect(),
        unhealthy: unhealthy.contains(&url),
        url,
        ..Default::default()
      };
      let Ok(relay) = pool.relay(&route.url) else {
        views.push(rx::of(Route {
          unhealthy: true,
          ..route
        }));
        continue;
      };
      let activity = (relay.connected_observable(), relay.reqs_observable()).combine();
      views.push(
        activity
          .map(move |(connected, requests)| Route {
            connected,
            requests: requests.len(),
            ..route.clone()
          })
          .into_cloneable_boxed(),
      );
    }
    views.combine()
  })
}

pub(super) fn profile(store: &EventStore, key: &str) -> Person {
  let metadata = store.get_replaceable(0, key, None);
  let about = metadata
    .as_ref()
    .and_then(get_profile_content)
    .and_then(|v| v["about"].as_str().map(|s| s.chars().take(512).collect()));
  let name = get_display_name(&metadata, None).unwrap_or_else(|| key.chars().take(12).collect());
  Person {
    pubkey: key.to_owned(),
    npub: npub_encode(key).unwrap_or_default(),
    name: name.chars().take(80).collect(),
    picture: get_profile_picture(&metadata, None)
      .filter(|url| url.starts_with("https://") && url.len() <= 2_048),
    about: about.unwrap_or_default(),
    outboxes: store
      .get_replaceable(10002, key, None)
      .as_ref()
      .map(get_outboxes)
      .unwrap_or_default()
      .into_iter()
      .filter(|url| url.len() <= 256)
      .take(16)
      .collect(),
  }
}

pub(super) fn note(store: &EventStore, event: &Event) -> Note {
  Note {
    id: event.id.clone(),
    pubkey: event.pubkey.clone(),
    created_at: event.created_at,
    content: event.content.chars().take(4_096).collect(),
    relays: store.get_seen_relays(&event.id),
    reply: get_nip10_references(event)
      .reply
      .is_some_and(|p| p.e.is_some() || p.a.is_some()),
  }
}

#[cfg(test)]
mod tests {
  use std::sync::Arc;

  use rustic_applesauce::{common::factories::NoteFactory, signers::PrivateKeySigner};

  use super::*;

  #[tokio::test]
  async fn a_reply_can_reference_an_article_by_address_alone() {
    let signer = Arc::new(PrivateKeySigner::from_bytes(&[1; 32]).unwrap());
    let address = format!("30023:{}:article", signer.public_key());
    let event = NoteFactory::create("A reply")
      .modify_public_tags(move |tags| {
        tags.push(vec!["a".into(), address.clone(), "".into(), "reply".into()])
      })
      .sign_with(signer)
      .await
      .unwrap();
    assert!(note(&EventStore::new(), &event).reply);
  }

  #[tokio::test]
  async fn a_route_is_unavailable_after_the_pool_shuts_down() {
    let (pool, driver) = RelayPool::new().unwrap();
    pool.shutdown();
    driver.await.unwrap();
    let url = "wss://relay.example/".to_owned();
    let routes = OutboxMap::from([(url.clone(), vec![])]);
    let view = activity(pool, rx::of(routes), &RelayLiveness::default(), vec![url]);
    let rows = rx::first_value_from(view).await.unwrap();
    assert!(rows[0].unhealthy);
    assert!(!rows[0].connected);
  }
}
