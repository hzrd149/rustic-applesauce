use super::relay_common::{print_publish, print_request};
use rustic_applesauce::Filter;
use rustic_applesauce::relay::{Nip01Codec, Relay};
use rustic_applesauce::transport::{ConnectionConfig, managed_socket};
use std::time::Duration;

pub async fn run(url: Option<String>, publish: bool) {
  let url = url.unwrap_or_else(|| "wss://nos.lol".into());
  println!("=== layered WebSocket relay: {url} ===");
  println!("[demo] parent connection states and decoded NIP-01 values share one operation stream");

  let (socket, driver) = match managed_socket(url, ConnectionConfig::default()) {
    Ok(stack) => stack,
    Err(error) => {
      eprintln!("[demo] WebSocket setup failed: {error}");
      return;
    }
  };
  let driver = tokio::spawn(driver);
  let relay = Relay::new(Nip01Codec::new(socket));
  let filter = Filter {
    kinds: Some(vec![1]),
    limit: Some(1),
    ..Filter::default()
  };

  let event = match tokio::time::timeout(
    Duration::from_secs(30),
    print_request(relay.request(vec![filter]).activate()),
  )
  .await
  {
    Ok(event) => event,
    Err(_) => {
      println!("[demo] request timed out after 30 seconds");
      None
    }
  };

  if publish {
    if let Some(event) = event {
      println!("[demo] --publish: republishing the fetched, already-signed event");
      if tokio::time::timeout(
        Duration::from_secs(15),
        print_publish(relay.publish(event).activate()),
      )
      .await
      .is_err()
      {
        println!("[demo] publish timed out after 15 seconds");
      }
    } else {
      println!("[demo] --publish skipped because no event was returned");
    }
  }

  relay.shutdown();
  match driver.await {
    Ok(Ok(())) => println!("[driver] stopped cleanly"),
    Ok(Err(error)) => println!("[driver] {error}"),
    Err(error) => println!("[driver] task failed: {error}"),
  }
}
