use super::*;
use crate::{
  loaders::{
    SyncLoadRequest, SyncLoaderOptions, SyncRelayMethod, SyncRelayState, create_sync_loader,
  },
  relay::{PoolConfig, WebSocketPool, WebSocketRelayFactory, decode_client_message},
};
use futures_util::SinkExt;
use tokio::{net::TcpListener, time::timeout};
use tokio_tungstenite::{accept_async, tungstenite::Message};

const COUNT: u64 = 2_500;

// Feed complete WebSocket frames back-to-back. The server does no per-event
// flushing, so the socket can outrun the default 256-slot broadcast ring.
async fn serve(listener: TcpListener, negotiate: bool) {
  let mut peer = peer(1..=COUNT);
  let mut wire = accept_async(listener.accept().await.unwrap().0)
    .await
    .unwrap();
  while let Some(Ok(Message::Text(raw))) = wire.next().await {
    let reply = match decode_client_message(&raw).unwrap() {
      ClientMessage::NegOpen { id, message, .. } | ClientMessage::NegMsg { id, message } => {
        if negotiate {
          let response = peer.reconcile(&hex::decode(message).unwrap()).unwrap();
          json!(["NEG-MSG", id, hex::encode(response)])
        } else {
          json!(["NEG-ERR", id, "unsupported"])
        }
      }
      ClientMessage::Req { id, filters } => {
        let filter = &filters[0];
        let numbers = match &filter.ids {
          Some(ids) => ids
            .iter()
            .map(|id| u64::from_str_radix(id, 16).unwrap())
            .collect::<Vec<_>>(),
          None => (1..=filter.until.unwrap_or(COUNT))
            .rev()
            .take(filter.limit.unwrap())
            .collect(),
        };
        for number in numbers {
          let event = json!(["EVENT", id, item(number)]);
          wire.feed(Message::text(event.to_string())).await.unwrap();
        }
        json!(["EOSE", id])
      }
      _ => continue,
    };
    wire.send(Message::text(reply.to_string())).await.unwrap();
  }
}

async fn load(negotiate: bool) {
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let url = format!("ws://{}/", listener.local_addr().unwrap());
  let server = tokio::spawn(serve(listener, negotiate));
  let (pool, driver) = WebSocketPool::new(WebSocketRelayFactory, PoolConfig::default()).unwrap();
  let pool = pool.with_information_cache(Arc::new(Info(true)));
  let driver = tokio::spawn(driver);
  let store = EventStore::unverified();
  let loader = create_sync_loader(SyncLoaderOptions::new(pool.clone(), store.clone()));
  let run = loader.load(SyncLoadRequest::new(vec![url], Filter::default()));
  let capacity = Capacity::new(COUNT as usize + 1).unwrap();
  let mut events = rx::try_bounded(run.events, capacity);
  let statuses = rx::try_bounded(run.status, capacity);
  let mut seen = BTreeSet::new();
  let collect = async {
    while let Some(event) = events.next().await {
      let event = event.unwrap();
      assert!(store.has_event(&event.id));
      assert!(seen.insert(event.created_at));
      if seen.len() % 100 == 1 {
        tokio::time::sleep(Duration::from_millis(1)).await;
      }
    }
  };
  let ((), statuses) = tokio::join!(collect, statuses.collect::<Vec<_>>());
  let status = statuses.last().unwrap().as_ref().unwrap();
  let relay = status.relays.values().next().unwrap();
  assert_eq!(relay.state, SyncRelayState::Complete, "{relay:?}");
  assert_eq!(
    relay.method,
    Some(if negotiate {
      SyncRelayMethod::Negentropy
    } else {
      SyncRelayMethod::Request
    })
  );
  assert_eq!(seen, (1..=COUNT).collect());
  pool.shutdown();
  driver.await.unwrap().unwrap();
  server.await.unwrap();
}

#[tokio::test]
async fn sync_delivers_every_event_across_concurrent_downloads() {
  timeout(Duration::from_secs(30), load(true)).await.unwrap();
}

#[tokio::test]
async fn sync_delivers_every_event_through_paginated_fallback() {
  timeout(Duration::from_secs(30), load(false)).await.unwrap();
}
