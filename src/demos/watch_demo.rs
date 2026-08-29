use futures_util::StreamExt;
use nostr_streams::{AsyncStore, Event, EventMemory, SyncStore, ingest, nak_req, replaceable};
use std::num::NonZeroUsize;
use std::time::Duration;

const FIATJAF: &str = "3bf0c63fcb93463407af97a5e5ee64fa883d107ef9e558472c4eb9aaaefa459d";

pub async fn run() {
  println!("=== watch: latest-value for replaceable events (BehaviorSubject-style) ===");
  println!("[store] synchronous memory is owned by one asynchronous worker");

  let memory = EventMemory::new(
    NonZeroUsize::new(10_000).unwrap(),
    NonZeroUsize::new(64).unwrap(),
  );
  let store = AsyncStore::new(SyncStore::new(memory, 32));

  let key = (0, FIATJAF.to_string(), String::new());
  let early = replaceable(store.clone(), key.clone());
  futures_util::pin_mut!(early);
  println!("[watch:early] subscribed before any data — expect None first, then Some(event)");

  let fetch = tokio::spawn(ingest(
    store.clone(),
    nak_req(
      &["-k", "0", "-a", FIATJAF],
      &["wss://purplepag.es", "wss://nos.lol"],
      false,
    ),
  ));

  while let Ok(Some(item)) = tokio::time::timeout(Duration::from_secs(20), early.next()).await {
    match item {
      Ok(None) => println!("[watch:early] current value: None (profile not loaded yet)"),
      Ok(Some(event)) => {
        print_profile("watch:early", &event);
        break;
      }
      Err(error) => {
        println!("[watch:early] {error}");
        break;
      }
    }
  }

  let fetched = fetch.await.ok().and_then(Result::ok).unwrap_or(0);
  println!("[ingest] joined — {fetched} events fetched from relays");

  let late = replaceable(store, key);
  futures_util::pin_mut!(late);
  if let Some(Ok(Some(event))) = late.next().await {
    print_profile("watch:late", &event);
    println!("[watch:late] served instantly from the store snapshot — no network involved");
  } else {
    println!("[watch:late] no cached value");
  }

  println!("[demo] dropping the functional stream unsubscribes it");
}

fn print_profile(tag: &str, event: &Event) {
  let name = serde_json::from_str::<serde_json::Value>(&event.content)
    .ok()
    .and_then(|v| v.get("name").and_then(|n| n.as_str()).map(String::from));
  println!(
    "[{tag}] kind={} created_at={} name={name:?} content=\"{}\"",
    event.kind,
    event.created_at,
    event.snippet(80)
  );
}
