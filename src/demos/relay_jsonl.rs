use super::relay_common::{print_publish, print_request};
use nostr_streams::{Event, Filter, JsonlConfig, MultiplexSocket, Relay, jsonl_socket};
use std::path::PathBuf;
use std::time::Duration;

pub async fn run(path: Option<String>, publish: bool) {
  let temporary = path.is_none();
  let path = path.map(PathBuf::from).unwrap_or_else(|| {
    std::env::temp_dir().join(format!("nostr-streams-demo-{}.jsonl", std::process::id()))
  });
  if temporary {
    let _ = std::fs::remove_file(&path);
  }
  println!("=== layered JSONL relay: {} ===", path.display());
  println!("[demo] each line is one Nostr event; requests scan and subscriptions tail");

  let (socket, driver) = jsonl_socket(&path, JsonlConfig::default());
  let driver = tokio::spawn(driver);
  let relay = Relay::new(MultiplexSocket::new(socket));

  if temporary || publish {
    println!("[demo] appending a synthetic event");
    let event = Event {
      id: format!("jsonl-demo-{}", std::process::id()),
      pubkey: "jsonl-demo-author".into(),
      created_at: 1,
      kind: 1,
      tags: vec![],
      content: "hello from the JSONL relay".into(),
      sig: "jsonl-demo-signature".into(),
    };
    if tokio::time::timeout(Duration::from_secs(5), print_publish(relay.publish(event)))
      .await
      .is_err()
    {
      println!("[demo] publish timed out");
    }
  }

  let filter = Filter {
    limit: Some(20),
    ..Filter::default()
  };
  if tokio::time::timeout(
    Duration::from_secs(10),
    print_request(relay.request(vec![filter])),
  )
  .await
  .is_err()
  {
    println!("[demo] request timed out");
  }

  relay.shutdown();
  let _ = driver.await;
  if temporary {
    let _ = std::fs::remove_file(&path);
    println!("[demo] temporary JSONL file removed");
  }
}
