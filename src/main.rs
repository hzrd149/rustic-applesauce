mod demos;

use rustic_applesauce::relay::PoolConfig;

#[tokio::main]
async fn main() {
  let mut args = std::env::args().skip(1);
  let demo = args.next().unwrap_or_default();
  let options: Vec<String> = args.collect();
  let endpoint = options.iter().find(|arg| !arg.starts_with("--")).cloned();
  let count = options
    .iter()
    .find_map(|arg| arg.strip_prefix("--count="))
    .and_then(|value| value.parse().ok())
    .unwrap_or(5);
  let seconds = options
    .iter()
    .find_map(|arg| arg.strip_prefix("--seconds="))
    .and_then(|value| value.parse().ok());

  match demo.as_str() {
    "relay-websocket" => demos::relay_websocket::run(endpoint, seconds).await,
    "relay-group" => demos::relay_group::run(endpoint, count, PoolConfig::default()).await,
    _ => {
      println!("Nostr client stream demo");
      println!();
      println!("usage: cargo run -- <demo> [url] [options]");
      println!();
      println!(
        "  relay-websocket [url] [--seconds=N]  live reconnecting subscription (default: wss://nos.lol, until Ctrl-C)"
      );
      println!(
        "  relay-group [monitor] [--count=N]  one request across N random NIP-66 relays (default: wss://relay.nostr.watch, 5)"
      );
    }
  }

  tokio::time::sleep(std::time::Duration::from_millis(300)).await;
}
