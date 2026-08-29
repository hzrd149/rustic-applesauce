use super::relay_common::{print_publish, print_request};
use futures_util::{SinkExt, StreamExt};
use nostr_streams::{
  ConnectionConfig, Event, Filter, MultiplexSocket, Nip01Codec, Relay, unix_socket,
};
use serde_json::{Value, json};
use std::path::PathBuf;
use std::time::Duration;
use tokio::net::UnixListener;
use tokio_util::codec::{Framed, LinesCodec};

pub async fn run() {
  let path = demo_socket_path();
  let _ = std::fs::remove_file(&path);
  let listener = match UnixListener::bind(&path) {
    Ok(listener) => listener,
    Err(error) => {
      println!("[server] could not bind {}: {error}", path.display());
      return;
    }
  };
  println!("=== layered Unix relay: {} ===", path.display());
  println!("[demo] an in-process NIP-01 server makes this demo self-contained");
  let server = tokio::spawn(run_server(listener));

  let (socket, driver) = unix_socket(&path, ConnectionConfig::default());
  let driver = tokio::spawn(driver);
  let relay = Relay::new(Nip01Codec::new(MultiplexSocket::new(socket)));
  let filter = Filter {
    kinds: Some(vec![1]),
    limit: Some(1),
    ..Filter::default()
  };

  let event = tokio::time::timeout(
    Duration::from_secs(10),
    print_request(relay.request(vec![filter])),
  )
  .await
  .ok()
  .flatten();
  if let Some(event) = event {
    println!("[demo] publishing the returned event over the same multiplexed socket");
    if tokio::time::timeout(Duration::from_secs(10), print_publish(relay.publish(event)))
      .await
      .is_err()
    {
      println!("[demo] publish timed out");
    }
  } else {
    println!("[demo] request returned no event or timed out");
  }

  relay.shutdown();
  let _ = driver.await;
  let _ = server.await;
  let _ = std::fs::remove_file(&path);
  println!("[demo] local socket removed; demo complete");
}

async fn run_server(listener: UnixListener) {
  let Ok((stream, _)) = listener.accept().await else {
    return;
  };
  let mut lines = Framed::new(stream, LinesCodec::new());
  while let Some(Ok(line)) = lines.next().await {
    let Ok(message) = serde_json::from_str::<Value>(&line) else {
      println!("[server] ignored invalid JSON: {line}");
      continue;
    };
    match message
      .as_array()
      .and_then(|values| values.first())
      .and_then(Value::as_str)
    {
      Some("REQ") => {
        let Some(id) = message.get(1).and_then(Value::as_str) else {
          continue;
        };
        println!("[server] received REQ {id}");
        let event = demo_event();
        let _ = lines.send(json!(["EVENT", id, event]).to_string()).await;
        let _ = lines.send(json!(["EOSE", id]).to_string()).await;
      }
      Some("CLOSE") => println!("[server] received CLOSE"),
      Some("EVENT") => {
        let event_id = message
          .get(1)
          .and_then(|event| event.get("id"))
          .and_then(Value::as_str)
          .unwrap_or("unknown");
        println!("[server] received EVENT {event_id}");
        let _ = lines
          .send(json!(["OK", event_id, true, "stored by demo relay"]).to_string())
          .await;
        break;
      }
      label => println!("[server] ignored message {label:?}"),
    }
  }
}

fn demo_event() -> Event {
  Event {
    id: "local-demo-event".into(),
    pubkey: "local-demo-author".into(),
    created_at: 1,
    kind: 1,
    tags: vec![],
    content: "hello from the local Unix relay".into(),
    sig: "local-demo-signature".into(),
  }
}

fn demo_socket_path() -> PathBuf {
  std::env::temp_dir().join(format!("nostr-streams-demo-{}.sock", std::process::id()))
}
