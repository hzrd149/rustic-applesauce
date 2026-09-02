mod demos;

#[tokio::main]
async fn main() {
  // tokio-tungstenite enables rustls without a crypto provider feature, so the
  // process-level default must be installed before any TLS handshake happens.
  rustls::crypto::ring::default_provider()
    .install_default()
    .expect("install rustls ring crypto provider");

  let mut args = std::env::args().skip(1);
  let demo = args.next().unwrap_or_default();
  let options: Vec<String> = args.collect();
  let endpoint = options.iter().find(|arg| !arg.starts_with("--")).cloned();
  let publish = options.iter().any(|arg| arg == "--publish");

  match demo.as_str() {
    "relay-websocket" => demos::relay_websocket::run(endpoint, publish).await,
    _ => {
      println!("Nostr client stream demo");
      println!();
      println!("usage: cargo run -- relay-websocket [url] [--publish]");
      println!();
      println!("  relay-websocket [url] [--publish]  WebSocket request (default: wss://nos.lol)");
    }
  }

  tokio::time::sleep(std::time::Duration::from_millis(300)).await;
}
