use futures_util::StreamExt;
use nostr_streams::{
  AsyncEventStore, AsyncStore, EventMemory, Filter, StoreChange, SyncStore, ingest, nak_req,
};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio_stream::wrappers::{BroadcastStream, errors::BroadcastStreamRecvError};

type MemoryStore = AsyncStore<SyncStore<EventMemory>>;

pub async fn run() {
  println!("=== broadcast: lossy fan-out (Subject-style, no backpressure) ===");
  println!("[store] broadcast ring capacity is 32 — a slow subscriber will Lag and lose events");

  let memory = EventMemory::new(
    NonZeroUsize::new(10_000).unwrap(),
    NonZeroUsize::new(64).unwrap(),
  );
  let store = AsyncStore::new(SyncStore::new(memory, 32));
  let _firehose = tokio::spawn(ingest(
    store.clone(),
    nak_req(
      &["-k", "1"],
      &["wss://nos.lol", "wss://relay.damus.io"],
      true,
    ),
  ));
  println!("[demo] firehose (—-stream, never completes) ingesting into the store");
  println!("[demo] subscribers get only NEW events from here on — no replay, like a hot Subject");

  let fast_ok = count_subscriber();
  let slow_ok = count_subscriber();
  let slow_missed = count_subscriber();

  let fast = spawn_fast(store.subscribe().await.unwrap(), fast_ok.clone());
  let slow = spawn_slow(
    store.clone(),
    store.subscribe().await.unwrap(),
    slow_ok.clone(),
    slow_missed.clone(),
  );
  let _ = (fast, slow);

  tokio::time::sleep(Duration::from_secs(15)).await;

  let fast_n = fast_ok.load(Ordering::Relaxed);
  let slow_n = slow_ok.load(Ordering::Relaxed);
  let missed_n = slow_missed.load(Ordering::Relaxed);
  println!(
    "[demo] after 15s: fast subscriber received {fast_n} events, slow subscriber only {slow_n} (missed {missed_n})"
  );
  println!(
    "[demo] the slow subscriber's misses are recoverable: the store kept everything, store.query() is the catch-up path"
  );
}

fn count_subscriber() -> std::sync::Arc<AtomicU64> {
  std::sync::Arc::new(AtomicU64::new(0))
}

fn spawn_fast(
  mut stream: BroadcastStream<StoreChange>,
  counter: std::sync::Arc<AtomicU64>,
) -> tokio::task::JoinHandle<()> {
  tokio::spawn(async move {
    while let Some(item) = stream.next().await {
      if let Ok(StoreChange::Inserted(event)) = item {
        let n = counter.fetch_add(1, Ordering::Relaxed) + 1;
        if n.is_multiple_of(50) {
          println!(
            "[fast] {n} events so far, latest: \"{}\"",
            event.snippet(48)
          );
        }
      }
    }
  })
}

fn spawn_slow(
  store: MemoryStore,
  mut stream: BroadcastStream<StoreChange>,
  counter: std::sync::Arc<AtomicU64>,
  missed: std::sync::Arc<AtomicU64>,
) -> tokio::task::JoinHandle<()> {
  tokio::spawn(async move {
    println!("[slow] starting 2s late and sleeping 700ms per event — guaranteed to lag");
    tokio::time::sleep(Duration::from_secs(2)).await;
    while let Some(item) = stream.next().await {
      match item {
        Ok(StoreChange::Inserted(_event)) => {
          counter.fetch_add(1, Ordering::Relaxed);
          tokio::time::sleep(Duration::from_millis(700)).await;
        }
        Ok(StoreChange::Evicted(_)) => {}
        Err(BroadcastStreamRecvError::Lagged(lost)) => {
          let total = missed.fetch_add(lost, Ordering::Relaxed) + lost;
          println!("[slow] LAGGED — just missed {lost} events ({total} total)");
          for event in store
            .query(&[Filter {
              kinds: Some(vec![1]),
              limit: Some(3),
              ..Filter::default()
            }])
            .await
            .unwrap_or_default()
          {
            println!(
              "[slow]   recovery query: created_at={} content=\"{}\"",
              event.created_at,
              event.snippet(48)
            );
          }
        }
      }
    }
  })
}
