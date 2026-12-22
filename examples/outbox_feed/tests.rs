use std::{collections::HashSet, time::Duration};

use futures_util::StreamExt;
use rustic_applesauce::{EventStore, helpers::ProfilePointer, relay::RelayLiveness, rx};
use tokio::{sync::watch, time::timeout};

use crate::{
  feed, fixture,
  model::{Settings, Snapshot, Source},
  sample::{LIVE, PEOPLE, POSTS},
};

// Each reader gets a fresh set of signed events and loopback WebSocket relays.
async fn with_feed(
  network: &fixture::Fixture,
  check: impl AsyncFnOnce(watch::Sender<Settings>, watch::Receiver<Snapshot>),
) {
  timeout(Duration::from_secs(15), async {
    let (controls, settings) = watch::channel(Settings::new(&network.source));
    let (output, updates) = watch::channel(Snapshot::default());
    let reader = tokio::spawn(feed::run(network.source.clone(), settings, output));
    check(controls, updates).await;
    // Dropping the browser's channels releases the reader and all relay requests.
    reader.await.unwrap().unwrap();
    network.idle().await;
  })
  .await
  .expect("the loopback feed timed out");
}

async fn snapshot(
  updates: &mut watch::Receiver<Snapshot>,
  ready: impl Fn(&Snapshot) -> bool,
) -> Snapshot {
  let state = updates
    .wait_for(|state| state.error.is_some() || (!state.loading && ready(state)))
    .await
    .expect("reader stopped before the feed settled");
  assert_eq!(state.error, None);
  state.clone()
}

fn subscribed(state: &Snapshot) -> bool {
  !state.relays.is_empty() && state.relays.iter().all(|r| r.connected && r.requests > 0)
}

#[tokio::test]
async fn write_relays_and_fallbacks_follow_the_readers_limits() {
  let network = fixture::start().await.unwrap();
  with_feed(&network, async |controls, mut updates| {
    let urls = &network.source.allowed;
    let state = snapshot(&mut updates, |s| {
      s.people.len() == PEOPLE.len() - 1 && s.relays.len() == urls.len()
    })
    .await;
    assert_eq!(state.owner.pubkey, network.source.pubkey);
    assert_eq!(state.total_follows, PEOPLE.len() - 1);
    let author = |i: usize| state.people.iter().find(|p| p.name == PEOPLE[i].0).unwrap();
    // Author 1 also advertises relay 4 for reads. Author 12 has no write relay.
    assert_eq!(author(1).outboxes, urls[..2]);
    assert!(author(12).outboxes.is_empty());
    let fallback = state.relays.iter().find(|r| r.url == urls[0]).unwrap();
    assert!(fallback.authors.contains(&author(12).pubkey));

    controls.send_modify(|s| s.max_per_author = 1);
    let assignments = snapshot(&mut updates, |s| {
      s.relays.iter().map(|r| r.authors.len()).sum::<usize>() == state.people.len()
    })
    .await;
    let routed = assignments.relays.iter().flat_map(|r| &r.authors);
    let followed = state.people.iter().map(|person| &person.pubkey);
    assert_eq!(routed.collect::<HashSet<_>>(), followed.collect());

    controls.send_modify(|s| s.max_connections = 1);
    let limited = snapshot(&mut updates, |s| s.relays.len() == 1).await;
    assert_eq!(limited.relays[0].url, urls[0]);
    assert_eq!(limited.relays[0].authors.len(), 7);
    controls.send_modify(|s| s.fallbacks.clear());
    let explicit = snapshot(&mut updates, |s| {
      s.relays.len() == 1 && s.relays[0].authors.len() == 6
    })
    .await;
    assert!(!explicit.relays[0].authors.contains(&author(12).pubkey));
  })
  .await;
}

#[tokio::test]
async fn unavailable_outboxes_use_only_healthy_fallbacks_and_recover() {
  let network = fixture::start().await.unwrap();
  let source = &network.source;
  let first = &source.allowed[0];
  let second = &source.allowed[1];
  let primary = &source.allowed[2];
  let contact = ProfilePointer {
    pubkey: source.pubkey.clone(),
    relays: vec![primary.clone()],
  };
  let health = RelayLiveness::default();
  let store = EventStore::new();
  let mut maps = rx::latest(feed::outbox_map(
    vec![contact],
    &store,
    &health,
    source.allowed.clone(),
    rx::of(Settings::new(source)),
  ));
  let mut next = async || {
    timeout(Duration::from_secs(2), maps.next())
      .await
      .unwrap()
      .unwrap()
  };
  let advertised = next().await;
  assert_eq!(advertised.len(), 1);
  assert!(advertised.contains_key(primary));
  health.record_failure(primary);
  let backups = next().await;
  assert!(backups.contains_key(first) && backups.contains_key(second));
  health.record_failure(first);
  let remaining = next().await;
  assert_eq!(remaining.len(), 1);
  assert_eq!(remaining[second][0].pubkey, source.pubkey);
  health.record_failure(second);
  assert!(next().await.is_empty());
  health.record_success(primary);
  assert!(next().await.contains_key(primary));
  store.dispose();
  health.destroy();
}

#[tokio::test]
async fn one_failed_history_route_still_shows_notes_and_the_outage() {
  let mut network = fixture::start().await.unwrap();
  let healthy = network.source.allowed[0].clone();
  let offline = format!("{healthy}/offline");
  network.source.allowed = vec![offline.clone(), healthy.clone()];
  with_feed(&network, async |_controls, mut updates| {
    let feed = snapshot(&mut updates, |s| {
      !s.notes.is_empty() && s.relays.iter().any(|r| r.url == offline && r.unhealthy)
    })
    .await;
    assert!(feed.notes.iter().all(|note| note.relays.contains(&healthy)));
  })
  .await;
}

#[tokio::test]
async fn an_empty_feed_reports_when_every_history_route_failed() {
  let mut network = fixture::start().await.unwrap();
  network.source.allowed = vec![format!("{}/offline", network.source.lookup[0])];
  with_feed(&network, async |controls, mut updates| {
    // Isolate finite history from any terminal error on the live stream.
    controls.send_modify(|s| s.live = false);
    let feed = updates.wait_for(|s| s.error.is_some()).await.unwrap();
    assert!(feed.notes.is_empty());
    assert_eq!(
      feed.error.as_deref(),
      Some("None of the selected relays could load this feed.")
    );
  })
  .await;
}

#[tokio::test]
async fn large_follow_lists_load_in_batches_even_if_one_lookup_fails() {
  let mut network = fixture::start().await.unwrap();
  network.many_contacts().await;
  // The fixture closes connections to unknown paths.
  let unavailable = format!("{}/offline", network.source.lookup[0]);
  network.source.lookup.insert(0, unavailable);

  with_feed(&network, async |_controls, mut updates| {
    let feed = snapshot(&mut updates, |s| !s.notes.is_empty()).await;
    assert_eq!(feed.total_follows, 305);
    assert_eq!(feed.people.len(), 305);
    assert_eq!(feed.failed_lookups, 0);
    // The sample mixes real profiles with unnamed follows.
    for &(name, _, _) in &PEOPLE[1..] {
      assert!(feed.people.iter().any(|person| person.name == name));
    }
  })
  .await;
}

async fn discovery_error(source: Source) -> String {
  let (_controls, input) = watch::channel(Settings::new(&source));
  let (output, _updates) = watch::channel(Snapshot::default());
  timeout(Duration::from_secs(5), feed::run(source, input, output))
    .await
    .unwrap()
    .unwrap_err()
    .to_string()
}

#[tokio::test]
async fn an_unknown_key_and_an_unavailable_lookup_have_different_errors() {
  let network = fixture::start().await.unwrap();
  let mut unknown = network.source.clone();
  unknown.pubkey = "00".repeat(32);
  assert!(
    discovery_error(unknown)
      .await
      .contains("No verified follow list")
  );

  let mut unavailable = network.source.clone();
  unavailable.lookup[0].push_str("/offline");
  assert!(
    discovery_error(unavailable)
      .await
      .contains("couldn't load the follow list")
  );
}

// This relay refuses the first profile batch. Only one author advertises it
// explicitly. Everyone else relies on the reader's fallback.
async fn restricted_relay(count: usize) -> (Source, tokio::task::JoinHandle<()>) {
  use std::sync::Arc;

  use futures_util::SinkExt;
  use rustic_applesauce::{
    common::factories::{ContactsFactory, NoteFactory},
    factory::{MailboxesFactory, ProfileFactory},
    relay::{ClientMessage, RelayMessage, decode_client_message},
    signers::PrivateKeySigner,
  };
  use tokio::net::TcpListener;
  use tokio_tungstenite::{accept_async, tungstenite::Message};

  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let url = format!("ws://{}/", listener.local_addr().unwrap());
  let owner = Arc::new(PrivateKeySigner::from_bytes(&[1; 32]).unwrap());
  let source = Source {
    pubkey: owner.public_key(),
    lookup: vec![url.clone()],
    allowed: vec![url],
  };
  let writer = Arc::new(PrivateKeySigner::from_bytes(&[2; 32]).unwrap());
  let author = writer.public_key();
  let follows = ContactsFactory::create()
    .modify_public_tags(move |tags| {
      for index in 1..=count {
        let key = if index == 1_000 {
          author.clone()
        } else {
          format!("{index:064x}")
        };
        tags.push(vec!["p".into(), key]);
      }
    })
    .sign_with(owner)
    .await
    .unwrap();
  let profile = ProfileFactory::create()
    .name("Last author")
    .sign_with(writer.clone())
    .await
    .unwrap();
  let mailbox = MailboxesFactory::create()
    .outboxes(&source.allowed)
    .sign_with(writer.clone())
    .await
    .unwrap();
  let note = NoteFactory::create("At the end of the list")
    .sign_with(writer)
    .await
    .unwrap();
  let relay = tokio::spawn(async move {
    let (client, _) = listener.accept().await.unwrap();
    let mut ws = accept_async(client).await.unwrap();
    while let Some(Ok(Message::Text(text))) = ws.next().await {
      assert!(text.len() < 64 * 1024);
      let ClientMessage::Req { id, filters } = decode_client_message(&text).unwrap() else {
        continue;
      };
      let authors = filters[0].authors.as_ref().unwrap();
      let metadata = filters[0].kinds.as_ref().unwrap().contains(&10002);
      assert!(authors.len() <= if metadata { 100 } else { 500 });
      let reply = if metadata && authors.contains(&format!("{:064x}", 1)) {
        RelayMessage::Closed {
          id,
          message: "restricted: profile requests disabled".into(),
        }
      } else {
        for event in [&follows, &profile, &mailbox, &note] {
          if filters[0].matches(event) {
            let response = RelayMessage::Event {
              id: id.clone(),
              event: event.clone(),
            };
            ws.send(Message::text(response.to_json().unwrap()))
              .await
              .unwrap();
          }
        }
        RelayMessage::Eose { id }
      };
      ws.send(Message::text(reply.to_json().unwrap()))
        .await
        .unwrap();
    }
  });
  (source, relay)
}

#[tokio::test]
async fn a_denied_profile_batch_is_distinct_from_a_missing_follow_list() {
  let (source, relay) = restricted_relay(1).await;
  let error = discovery_error(source).await;
  relay.await.unwrap();
  assert!(error.contains("couldn't load profiles and write relays"));
}

#[tokio::test]
async fn a_partial_profile_failure_keeps_the_thousandth_author_in_the_feed() {
  let (source, relay) = restricted_relay(1_005).await;
  let (controls, input) = watch::channel(Settings::new(&source));
  let (output, mut updates) = watch::channel(Snapshot::default());
  let reader = tokio::spawn(feed::run(source, input, output));
  let feed = timeout(
    Duration::from_secs(12),
    snapshot(&mut updates, |s| {
      !s.notes.is_empty() && s.relays.iter().any(|r| r.requests >= 2)
    }),
  )
  .await
  .unwrap();
  assert_eq!(feed.total_follows, 1_005);
  assert_eq!(feed.people.len(), 1_000);
  assert_eq!(feed.failed_lookups, 100);
  assert_eq!(feed.people[999].name, "Last author");
  assert_eq!(feed.notes[0].pubkey, feed.people[999].pubkey);
  assert_eq!(feed.relays[0].authors.len(), 1_000);

  // Shrinking a route across the page boundary must close the second REQ.
  controls.send_modify(|settings| settings.fallbacks.clear());
  let narrow = timeout(
    Duration::from_secs(5),
    snapshot(&mut updates, |s| {
      s.relays
        .iter()
        .any(|r| r.authors.len() == 1 && r.requests == 1)
    }),
  )
  .await
  .unwrap();
  assert_eq!(narrow.relays[0].authors[0], feed.people[999].pubkey);
  drop(controls);
  drop(updates);
  reader.await.unwrap().unwrap();
  relay.await.unwrap();
}

#[tokio::test]
async fn cancelling_a_live_reader_releases_its_relay_subscriptions() {
  let network = fixture::start().await.unwrap();
  let (_controls, input) = watch::channel(Settings::new(&network.source));
  let (output, mut updates) = watch::channel(Snapshot::default());
  let reader = tokio::spawn(feed::run(network.source.clone(), input, output));
  timeout(Duration::from_secs(15), async {
    snapshot(&mut updates, |s| !s.notes.is_empty() && subscribed(s)).await;
    // Switching profiles cancels the old reader with both channels still open.
    reader.abort();
    assert!(reader.await.unwrap_err().is_cancelled());
    network.idle().await;
  })
  .await
  .expect("the cancelled feed kept a relay subscription open");
}

#[tokio::test]
async fn signed_mailboxes_cannot_expand_the_allowed_network() {
  let mut network = fixture::start().await.unwrap();
  // Keep the signed NIP-65 lists unchanged but withhold their second busiest relay.
  let excluded = network.source.allowed.remove(1);
  with_feed(&network, async |_controls, mut updates| {
    let allowed = &network.source.allowed;
    let feed = snapshot(&mut updates, |s| {
      s.relays.len() == allowed.len() && s.relays.iter().all(|r| r.connected) && !s.notes.is_empty()
    })
    .await;
    assert!(feed.relays.iter().all(|r| allowed.contains(&r.url)));
    assert!(feed.notes.iter().all(|n| !n.relays.contains(&excluded)));
  })
  .await;
}

#[tokio::test]
async fn a_full_live_window_keeps_only_the_newest_distinct_notes() {
  let network = fixture::start().await.unwrap();
  // A history page cannot split a single second. The overlapping live
  // catch-up delivers the remaining events from that same second.
  let second = rustic_applesauce::helpers::unix_now() - 3;
  for _ in 0..252 {
    network.post_at(second).await;
  }
  with_feed(&network, async |_controls, mut updates| {
    let full = snapshot(&mut updates, |s| {
      s.notes.len() == 250 && subscribed(s) && s.relays.iter().any(|r| r.partial)
    })
    .await;
    let ids: HashSet<_> = full.notes.iter().map(|note| &note.id).collect();
    assert_eq!(ids.len(), 250);
    let newest = network.post().await;
    let replaced = snapshot(&mut updates, |s| {
      s.notes.len() == 250 && s.notes[0].id == newest.id
    })
    .await;
    assert!(
      replaced
        .notes
        .windows(2)
        .all(|pair| pair[0].created_at >= pair[1].created_at)
    );
    assert!(
      replaced
        .notes
        .iter()
        .all(|note| LIVE.iter().any(|(_, text)| *text == note.content))
    );
  })
  .await;
}

#[tokio::test]
async fn overlapping_history_and_live_delivery_share_one_timeline_and_backfill_after_pause() {
  let network = fixture::start().await.unwrap();
  with_feed(&network, async |controls, mut updates| {
    let recent = POSTS.iter().filter(|(_, age, _)| *age < 86_400).count();
    assert!(recent > 0 && recent < POSTS.len());
    let first = snapshot(&mut updates, |s| {
      s.notes.len() == recent && s.notes.iter().any(|n| n.relays.len() == 2)
    })
    .await;
    assert_eq!(first.notes.iter().filter(|n| n.reply).count(), 2);
    for note in &first.notes {
      assert!(!note.relays.is_empty());
      for url in &note.relays {
        assert!(
          first
            .relays
            .iter()
            .any(|r| r.url == *url && r.authors.contains(&note.pubkey))
        );
      }
    }

    controls.send_modify(|s| s.days = 7);
    let all = snapshot(&mut updates, |s| {
      s.notes.len() == POSTS.len() && subscribed(s)
    })
    .await;
    // The sample is ordered newest first, with identical copies on overlapping relays.
    for (note, &(author, _, body)) in all.notes.iter().zip(POSTS) {
      let person = all.people.iter().find(|p| p.pubkey == note.pubkey).unwrap();
      assert_eq!(person.name, PEOPLE[author].0);
      assert_eq!(note.content, body);
    }

    network.post().await;
    snapshot(&mut updates, |s| {
      s.notes.iter().any(|n| n.content == LIVE[0].1)
    })
    .await;
    controls.send_modify(|s| s.live = false);
    snapshot(&mut updates, |s| s.relays.iter().all(|r| r.requests == 0)).await;
    network.idle().await;
    network.post().await;
    assert_eq!(updates.borrow().notes.len(), POSTS.len() + 1);

    controls.send_modify(|s| s.live = true);
    let resumed = snapshot(&mut updates, |s| {
      s.notes.iter().any(|n| n.content == LIVE[1].1)
    })
    .await;
    assert_eq!(resumed.notes.len(), POSTS.len() + 2);
  })
  .await;
}
