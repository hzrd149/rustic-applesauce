use futures_util::StreamExt;
use nostr_streams::{
  AsyncEventStoreWrite, AsyncStore, Event, EventMemory, Filter, MultiplexSocket, NakConfig, Relay,
  ReqEvent, StoreInsertOutcome, SyncStore, TimelineOptions, nak_socket, timeline,
};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

pub async fn run(url: Option<String>) {
  let url = url.unwrap_or_else(|| "wss://nos.lol".into());
  println!("=== timeline watch fed by a nak relay: {url} ===");
  println!("[demo] requires `nak` on PATH");

  let memory = EventMemory::new(
    NonZeroUsize::new(10_000).unwrap(),
    NonZeroUsize::new(64).unwrap(),
  );
  let store = AsyncStore::new(SyncStore::new(memory, 64));
  let filter = Filter {
    kinds: Some(vec![1]),
    limit: Some(10),
    ..Filter::default()
  };

  // Observe first, then read the snapshot, so inserts cannot fall between those operations.
  let revisions = timeline(
    store.clone(),
    vec![filter.clone()],
    TimelineOptions::default(),
  );
  futures_util::pin_mut!(revisions);
  if let Some(revision) = revisions.next().await {
    match revision {
      Ok(events) => print_timeline(0, &events),
      Err(error) => {
        println!("[timeline] failed to read initial snapshot: {error}");
        return;
      }
    }
  }

  let (socket, driver) = nak_socket(url, NakConfig::default());
  let driver = tokio::spawn(driver);
  let relay = Relay::new(MultiplexSocket::new(socket));
  let request = relay.request(vec![filter]);
  futures_util::pin_mut!(request);

  let deadline = tokio::time::sleep(Duration::from_secs(30));
  tokio::pin!(deadline);
  let mut request_done = false;
  let mut inserted = 0usize;
  let mut timeline_updates = 0usize;

  loop {
    if request_done && timeline_updates == inserted {
      break;
    }

    tokio::select! {
      biased;
      revision = revisions.next(), if timeline_updates < inserted => {
        match revision {
          Some(Ok(events)) => {
            timeline_updates += 1;
            print_timeline(timeline_updates, &events);
          }
          Some(Err(error)) => {
            println!("[timeline] watch failed: {error}");
            break;
          }
          None => {
            println!("[timeline] watch ended unexpectedly");
            break;
          }
        }
      }
      item = request.next(), if !request_done => match item {
        Some(ReqEvent::Event(event)) => {
          println!(
            "[relay -> store] kind={} id={} content={:?}",
            event.kind,
            short_id(&event.id),
            event.snippet(64),
          );
          match store.insert(Arc::new(event)).await {
            Ok(StoreInsertOutcome::Inserted { .. }) => inserted += 1,
            Ok(StoreInsertOutcome::Existing(event)) => {
              println!("[store] duplicate ignored: {}", short_id(&event.id));
            }
            Err(error) => {
              println!("[store] insert failed: {error}");
              break;
            }
          }
        }
        Some(ReqEvent::Parent(parent)) => println!("[nak] {parent:?}"),
        Some(ReqEvent::Opened { id, .. }) => println!("[relay] request opened: {id}"),
        Some(ReqEvent::Eose) => println!("[relay] EOSE"),
        Some(ReqEvent::Closed(message)) => println!("[relay] CLOSED: {message}"),
        Some(ReqEvent::Notice(message)) => println!("[relay] NOTICE: {message}"),
        Some(ReqEvent::DecodeError(error)) => println!("[relay] decode error: {error}"),
        Some(ReqEvent::CapabilityMissing(capability)) => {
          println!("[relay] capability unavailable from nak: {capability:?}");
        }
        Some(ReqEvent::Error(error)) => println!("[relay] request error: {error}"),
        Some(ReqEvent::Completed) | None => request_done = true,
      },
      _ = &mut deadline => {
        println!("[demo] timed out after 30 seconds");
        break;
      }
    }
  }

  println!("[demo] {inserted} new events inserted; {timeline_updates} live revisions observed");
  relay.shutdown();
  match driver.await {
    Ok(Ok(())) => println!("[driver] stopped cleanly"),
    Ok(Err(error)) => println!("[driver] {error}"),
    Err(error) => println!("[driver] task failed: {error}"),
  }
}

fn print_timeline(revision: usize, events: &[Arc<Event>]) {
  println!(
    "[timeline #{revision}] {} notes, newest first{}",
    events.len(),
    if events.len() > 3 { " (showing 3)" } else { "" },
  );
  for event in events.iter().take(3) {
    println!(
      "  {}  {}  {:?}",
      event.created_at,
      short_id(&event.id),
      event.snippet(64),
    );
  }
}

fn short_id(id: &str) -> &str {
  id.get(..12).unwrap_or(id)
}
