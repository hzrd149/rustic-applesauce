use super::relay_common::{print_publish, print_request};
use nostr_streams::{Filter, MultiplexSocket, NakConfig, Relay, nak_socket};
use std::time::Duration;

pub async fn run(url: Option<String>, publish: bool) {
  let url = url.unwrap_or_else(|| "wss://nos.lol".into());
  println!("=== layered nak relay: {url} ===");
  println!(
    "[demo] requires `nak` on PATH; process lifecycle values remain visible as parent events"
  );

  let (socket, driver) = nak_socket(url, NakConfig::default());
  let driver = tokio::spawn(driver);
  let relay = Relay::new(MultiplexSocket::new(socket));
  let filter = Filter {
    kinds: Some(vec![1]),
    limit: Some(1),
    ..Filter::default()
  };

  let event = match tokio::time::timeout(
    Duration::from_secs(30),
    print_request(relay.request(vec![filter])),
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
      println!(
        "[demo] --publish: republishing the fetched, already-signed event through `nak event`"
      );
      if tokio::time::timeout(Duration::from_secs(20), print_publish(relay.publish(event)))
        .await
        .is_err()
      {
        println!("[demo] publish timed out after 20 seconds");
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
