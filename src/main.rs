mod demos;

#[tokio::main]
async fn main() {
  let mut args = std::env::args().skip(1);
  let demo = args.next().unwrap_or_default();
  let options: Vec<String> = args.collect();
  let mut positional = Vec::new();
  let mut bind = "[::]:7777".to_owned();
  let mut index = 0;
  while index < options.len() {
    if options[index] == "--bind"
      && let Some(value) = options.get(index + 1)
    {
      bind = value.clone();
      index += 2;
      continue;
    }
    if !options[index].starts_with("--") {
      positional.push(options[index].clone());
    }
    index += 1;
  }
  let endpoint = positional.first().cloned();
  let publish = options.iter().any(|arg| arg == "--publish");

  match demo.as_str() {
    "completion" => demos::completion::run().await,
    "watch" => demos::watch_demo::run().await,
    "broadcast" => demos::broadcast_demo::run().await,
    "backpressure" => demos::backpressure_demo::run().await,
    "relay-websocket" => demos::relay_websocket::run(endpoint, publish).await,
    "relay-unix" => demos::relay_unix::run().await,
    "relay-nak" => demos::relay_nak::run(endpoint, publish).await,
    "timeline-nak" => demos::timeline_nak::run(endpoint).await,
    "relay-jsonl" => demos::relay_jsonl::run(endpoint, publish).await,
    "serve-jsonl" => demos::serve_jsonl::run(endpoint, bind).await,
    "serve-nak" => demos::serve_nak::run(endpoint, bind).await,
    _ => {
      println!("nostr stream primitives playground (backed by the `nak` CLI)");
      println!();
      println!("usage: cargo run -- <demo> [endpoint] [--publish] [--bind addr]");
      println!();
      println!(
        "  completion     finite REQ — EOSE ends nak, EOF becomes None, fuse keeps it sticky"
      );
      println!(
        "  watch          replaceable state as snapshot + insert/eviction functional stream"
      );
      println!(
        "  broadcast      lossy fan-out via broadcast channel — Lagged + store.query() recovery"
      );
      println!(
        "  backpressure   bounded mpsc fan-out — send().await stalls the producer, slowest wins"
      );
      println!(
        "  relay-websocket [url] [--publish]  layered WebSocket request (default: wss://nos.lol)"
      );
      println!("  relay-unix                         self-contained Unix request + publish");
      println!("  relay-nak [url] [--publish]        layered `nak req` / `nak event` backend");
      println!("  timeline-nak [url]                 watch a store timeline fed by `nak req`");
      println!("  relay-jsonl [path] [--publish]     append-only event file backend");
      println!(
        "  serve-jsonl [path] [--bind addr]   WebSocket relay backed by a JSONL file (default: [::]:7777)"
      );
      println!(
        "  serve-nak [url] [--bind addr]      WebSocket relay backed by `nak` (default: [::]:7777)"
      );
    }
  }

  tokio::time::sleep(std::time::Duration::from_millis(300)).await;
}
