use std::{fmt::Debug, path::PathBuf, sync::Arc, time::Duration};

use futures_util::{SinkExt, StreamExt};
use rustic_applesauce::{
  Event, Filter,
  accounts::PrivateKeyAccount,
  casts::{EventCast, cast_user},
  factory::EventFactory,
  helpers::Kind,
  relay::{Relay, RelayReqMessage, RelayReqOptions, client::RelayPool},
  rx::{self, ObservableExt},
  signers::verify_event,
  sqlite::NativeSqliteEventDatabase,
  store::{EventStore, EventStoreOptions},
  streams::{BoxStream, Capacity},
};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};

struct DatabaseFile(PathBuf);

impl Drop for DatabaseFile {
  fn drop(&mut self) {
    let _ = std::fs::remove_file(&self.0);
  }
}

async fn profile(account: &Arc<PrivateKeyAccount>, created_at: u64, name: &str) -> Event {
  let event = EventFactory::from_kind(Kind::Metadata.as_u16().into())
    .created(created_at)
    .content(json!({"name": name}).to_string())
    .sign_with(account.clone())
    .await
    .unwrap();
  assert_eq!(event.pubkey, account.pubkey());
  assert!(verify_event(&event));
  event
}

async fn receive(peer: &mut WebSocketStream<TcpStream>) -> Value {
  let frame = peer.next().await.unwrap().unwrap();
  serde_json::from_str(frame.to_text().unwrap()).unwrap()
}

async fn send(peer: &mut WebSocketStream<TcpStream>, frame: Value) {
  peer.send(Message::text(frame.to_string())).await.unwrap();
}

async fn next<T, E: Debug>(stream: &mut BoxStream<Result<T, E>>) -> T {
  stream.next().await.expect("stream ended early").unwrap()
}

#[tokio::test]
async fn verified_profiles_survive_live_replacement_subscription_restart_and_sqlite_reopen() {
  tokio::time::timeout(Duration::from_secs(15), roundtrip())
    .await
    .expect("local WebSocket round trip timed out");
}

async fn roundtrip() {
  let account = Arc::new(PrivateKeyAccount::from_bytes(&[7; 32]).unwrap());
  let stored = profile(&account, 1_700_000_000, "Alice").await;
  let updated = profile(&account, 1_700_000_001, "Alice Cooper").await;
  let mut forged = profile(&account, 1_700_000_002, "Impostor").await;
  forged.sig = "0".repeat(128);
  assert!(!verify_event(&forged));

  let file = DatabaseFile(std::env::temp_dir().join(format!(
    "applesauce-roundtrip-{}.sqlite",
    rand::random::<u128>()
  )));
  let db = NativeSqliteEventDatabase::open(&file.0).unwrap();
  let options = EventStoreOptions {
    model_keep_warm: Duration::ZERO,
    ..Default::default()
  };
  let store = EventStore::with_database(options.clone(), db.clone()).unwrap();
  assert_eq!(store.try_add(forged.clone()).unwrap(), None);
  let user = cast_user(account.pubkey(), &store).unwrap();
  let capacity = Capacity::new(8).unwrap();
  let mut profiles = rx::bounded(store.profile(user.pubkey()), capacity);

  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let url = format!("ws://{}/", listener.local_addr().unwrap());
  let (pool, driver) = RelayPool::new().unwrap();
  let driver = tokio::spawn(driver);
  let relay = pool.relay(&url).unwrap();
  let filter = Filter {
    authors: Some(vec![user.pubkey().into()]),
    kinds: Some(vec![0]),
    ..Default::default()
  };
  let request = Relay::req_with_options(
    &relay,
    filter.clone(),
    RelayReqOptions::default().with_verification(),
  );
  let sink = store.clone();
  let source = rx::from_operation(request)
    .do_before_next(move |message| {
      if let RelayReqMessage::Event { from, event, .. } = message {
        sink.add_from(event.clone(), from);
      }
    })
    .into_cloneable_boxed();
  let shared = rx::share_replay(source, 1, true);
  let mut first = rx::try_bounded(shared.clone(), capacity);
  assert!(relay.reqs().is_empty());
  assert!(!relay.connected());
  let (mut peer, opened) = tokio::join!(
    async {
      let (stream, _) = listener.accept().await.unwrap();
      accept_async(stream).await.unwrap()
    },
    next(&mut first)
  );
  let req = receive(&mut peer).await;
  let id = req[1].as_str().unwrap();
  assert_eq!(
    req,
    json!(["REQ", id, {"authors":[account.pubkey()], "kinds":[0]}])
  );
  assert_eq!(
    opened,
    RelayReqMessage::Open {
      from: url.clone(),
      id: id.into(),
      filters: vec![filter.clone()],
    }
  );

  // The invalid signature has a real event ID and a newer timestamp. It must
  // neither reach the observer nor displace a valid profile.
  send(&mut peer, json!(["EVENT", id, forged])).await;
  send(&mut peer, json!(["EVENT", id, stored])).await;
  send(&mut peer, json!(["EOSE", id])).await;
  assert_eq!(
    next(&mut first).await,
    RelayReqMessage::Event {
      from: url.clone(),
      id: id.into(),
      event: stored.clone(),
    }
  );
  let eose = RelayReqMessage::Eose {
    from: url.clone(),
    id: id.into(),
  };
  assert_eq!(next(&mut first).await, eose);
  assert_eq!(next(&mut profiles).await, Some(json!({"name":"Alice"})));
  assert!(db.has_event(&stored.id).unwrap());
  assert!(!db.has_event(&forged.id).unwrap());

  // A late observer gets the current marker without a second wire REQ.
  let mut live = rx::try_bounded(shared.clone(), capacity);
  assert_eq!(next(&mut live).await, eose);
  assert_eq!(relay.reqs().len(), 1);
  drop(first);
  // The publish acknowledgement and live update share one pooled socket.
  let publisher = pool.relay(&url).unwrap();
  let (published, ()) = tokio::join!(publisher.publish(updated.clone()), async {
    let frame = receive(&mut peer).await;
    assert_eq!(frame, json!(["EVENT", updated]));
    let event: Event = serde_json::from_value(frame[1].clone()).unwrap();
    assert!(verify_event(&event));
    send(&mut peer, json!(["EVENT", id, event])).await;
    send(&mut peer, json!(["OK", event.id, true, "saved"])).await;
  });
  let published = published.unwrap();
  assert!(published.ok);
  assert_eq!(published.from, url);
  assert_eq!(published.message, "saved");
  assert_eq!(
    next(&mut live).await,
    RelayReqMessage::Event {
      from: url.clone(),
      id: id.into(),
      event: updated.clone(),
    }
  );
  assert_eq!(
    next(&mut profiles).await,
    Some(json!({"name":"Alice Cooper"}))
  );
  let current = EventCast::new(store.get_event(&updated.id).unwrap(), &store);
  assert_eq!(current.author().unwrap(), user);
  assert_eq!(current.seen(), std::slice::from_ref(&url));
  assert!(!db.has_event(&stored.id).unwrap());
  assert_eq!(db.get_event(&updated.id).unwrap().as_ref(), Some(&updated));

  drop(live);
  assert_eq!(receive(&mut peer).await, json!(["CLOSE", id]));
  assert!(relay.reqs().is_empty());
  let mut restarted = rx::try_bounded(shared, capacity);
  let reopened = next(&mut restarted).await;
  let req = receive(&mut peer).await;
  let new_id = req[1].as_str().unwrap();
  assert_ne!(new_id, id);
  assert_eq!(req, json!(["REQ", new_id, filter]));
  assert_eq!(
    reopened,
    RelayReqMessage::Open {
      from: url.clone(),
      id: new_id.into(),
      filters: vec![filter],
    }
  );
  send(&mut peer, json!(["EOSE", new_id])).await;
  assert_eq!(
    next(&mut restarted).await,
    RelayReqMessage::Eose {
      from: url,
      id: new_id.into()
    }
  );
  drop(restarted);
  assert_eq!(receive(&mut peer).await, json!(["CLOSE", new_id]));
  assert!(pool.shutdown());
  driver.await.unwrap().unwrap();

  drop((profiles, current, user));
  store.dispose();
  drop(store);
  db.close().unwrap();
  let db = NativeSqliteEventDatabase::open(&file.0).unwrap();
  let restored = EventStore::with_database(options, db.clone()).unwrap();
  let mut profiles = rx::bounded(restored.profile(account.pubkey()), capacity);
  assert_eq!(
    next(&mut profiles).await,
    Some(json!({"name":"Alice Cooper"}))
  );
  assert_eq!(
    restored.get_replaceable(0, account.pubkey(), None),
    Some(updated)
  );
  assert!(!restored.has_event(&forged.id));
  drop(profiles);
  restored.dispose();
  db.close().unwrap();
}

#[path = "parity/relay.rs"]
mod relay_trace;
