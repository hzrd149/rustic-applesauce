use futures_util::StreamExt;
use nostr_streams::{Event, nak_req};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::mpsc;

pub async fn run() {
  println!("=== backpressure: bounded mpsc fan-out — slowest subscriber wins ===");
  println!("[demo] one producer, two subscribers, each on a bounded(4) mpsc channel");
  println!("[demo] producer awaits every send, so it cannot outrun the slowest receiver");

  let (tx_fast, mut rx_fast) = mpsc::channel::<Event>(4);
  let (tx_slow, mut rx_slow) = mpsc::channel::<Event>(4);

  let produced = std::sync::Arc::new(AtomicU64::new(0));
  let fast_count = std::sync::Arc::new(AtomicU64::new(0));
  let slow_count = std::sync::Arc::new(AtomicU64::new(0));

  let producer = {
    let produced = produced.clone();
    let mut stream = nak_req(
      &["-k", "1"],
      &["wss://nos.lol", "wss://relay.damus.io"],
      true,
    );
    tokio::spawn(async move {
      while let Some(event) = stream.next().await {
        if tx_fast.send(event.clone()).await.is_err() {
          break;
        }
        if tx_slow.send(event).await.is_err() {
          break;
        }
        let n = produced.fetch_add(1, Ordering::Relaxed) + 1;
        if n.is_multiple_of(10) {
          println!("[producer] produced {n}");
        }
      }
    })
  };

  let fast = {
    let fast_count = fast_count.clone();
    tokio::spawn(async move {
      while let Some(event) = rx_fast.recv().await {
        let n = fast_count.fetch_add(1, Ordering::Relaxed) + 1;
        if n.is_multiple_of(25) {
          println!("[fast] received {n}: \"{}\"", event.snippet(40));
        }
      }
    })
  };

  let slow = {
    let slow_count = slow_count.clone();
    tokio::spawn(async move {
      while let Some(event) = rx_slow.recv().await {
        let n = slow_count.fetch_add(1, Ordering::Relaxed) + 1;
        if n.is_multiple_of(5) {
          println!("[slow] processed {n} (sleeping 300ms per event)");
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        let _ = event;
      }
    })
  };

  tokio::time::sleep(Duration::from_secs(15)).await;
  drop((producer, fast, slow));

  let p = produced.load(Ordering::Relaxed);
  let f = fast_count.load(Ordering::Relaxed);
  let s = slow_count.load(Ordering::Relaxed);
  println!("[demo] after 15s: produced={p} fast={f} slow={s}");
  println!(
    "[demo] all three are nearly equal: send().await stalled the producer on the slow channel,"
  );
  println!(
    "[demo] and the fast subscriber was head-of-line blocked behind it (no loss, but no speed either)"
  );
  println!(
    "[demo] contrast with the broadcast demo: lossy for the slow one, full rate for the fast one"
  );
}
