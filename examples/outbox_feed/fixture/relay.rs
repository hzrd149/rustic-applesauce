//! Read-only NIP-01 loopback relays. Each path has its own history and subscriptions.

use std::{sync::Arc, time::Duration};

use futures_util::{Stream, StreamExt, TryStreamExt, future::ready, stream};
use parking_lot::Mutex;
use rustic_applesauce::{
  Event, EventMemory, Filter,
  relay::{ClientMessage, RelayMessage, decode_client_message},
};
use tokio::{
  net::{TcpListener, TcpStream},
  sync::{broadcast, oneshot},
  time::timeout,
};
use tokio_stream::{
  StreamMap,
  wrappers::{BroadcastStream, errors::BroadcastStreamRecvError},
};
use tokio_tungstenite::{
  accept_hdr_async_with_config,
  tungstenite::{Message, handshake::server::Request, protocol::WebSocketConfig},
};

use super::{PATHS, Result};

type Network = Arc<[Relay; PATHS.len()]>;
const MAX_REQUESTS: usize = 32;

pub(super) struct Relay {
  history: Mutex<EventMemory>,
  live: broadcast::Sender<Event>,
}

impl Relay {
  pub(super) fn new() -> Self {
    Self {
      history: Mutex::new(EventMemory::new()),
      live: broadcast::channel(32).0,
    }
  }

  pub(super) fn insert(&self, event: Event) {
    let mut history = self.history.lock();
    // The sample signs discovery updates in order. Offer only the latest
    // version and protect it when pruning the oldest unclaimed notes.
    let discovery = matches!(event.kind, 0 | 3 | 10002);
    if discovery && let Some(old) = history.get_replaceable(event.kind, &event.pubkey, None) {
      history.remove(&old);
    }
    history.add(event.clone());
    if discovery {
      history.claim(&event);
    }
    if history.size() > 256 {
      history.prune(Some(1));
    }
    let _ = self.live.send(event);
  }

  fn request(
    &self,
    filters: Vec<Filter>,
  ) -> (
    Vec<Event>,
    impl Stream<Item = std::result::Result<Event, BroadcastStreamRecvError>> + use<>,
  ) {
    // A NIP-01 limit of zero asks for live events only.
    let historical: Vec<_> = filters
      .iter()
      .filter(|f| f.limit != Some(0))
      .cloned()
      .collect();
    // Subscribe and snapshot under the same lock as insert. A concurrent post
    // lands on exactly one side of EOSE even with overlapping history requests.
    let history = self.history.lock();
    let page = history.get_timeline(&historical);
    let live = BroadcastStream::new(self.live.subscribe()).filter(move |message| {
      ready(match message {
        Ok(event) => filters.iter().any(|f| f.matches(event)),
        Err(_) => true,
      })
    });
    (page, live)
  }

  #[cfg(test)]
  pub(super) async fn idle(&self) {
    self.live.closed().await;
  }
}

pub(super) async fn serve(listener: TcpListener, relays: Network, stopping: oneshot::Receiver<()>) {
  // All sockets belong to this task. Dropping the fixture cancels them together.
  let sockets = stream::try_unfold(listener, |listener| async move {
    listener
      .accept()
      .await
      .map(|(socket, _)| Some((socket, listener)))
  });
  let clients = sockets.try_for_each_concurrent(32, |socket| async {
    // A disconnected or malformed peer ends only its own session.
    let _ = client(socket, &relays).await;
    Ok(())
  });
  tokio::select! { _ = stopping => {}, _ = clients => {} }
}

async fn client(socket: TcpStream, relays: &Network) -> Result<()> {
  let mut index = None;
  let config = WebSocketConfig::default()
    .max_frame_size(Some(64 * 1024))
    .max_message_size(Some(64 * 1024));
  #[expect(
    clippy::result_large_err,
    reason = "tungstenite fixes the handshake callback error to an HTTP response"
  )]
  let handshake = accept_hdr_async_with_config(
    socket,
    |request: &Request, response| {
      index = PATHS.iter().position(|&path| path == request.uri().path());
      Ok(response)
    },
    Some(config),
  );
  let ws = timeout(Duration::from_secs(5), handshake).await??;
  let relay = &relays[index.ok_or("unknown example relay")?];
  let (tx, mut rx) = ws.split();
  let replies = async_stream::try_stream! {
    let mut requests = StreamMap::<String, _>::new();
    loop {
      let incoming = tokio::select! {
        incoming = rx.next() => incoming,
        Some((id, delivery)) = requests.next(), if !requests.is_empty() => {
          let reply = match delivery {
            Ok(event) => RelayMessage::Event { id, event },
            Err(lag) => {
              requests.remove(&id);
              RelayMessage::Closed { id, message: format!("{lag}") }
            }
          };
          yield reply;
          continue;
        }
      };
      let Some(frame) = incoming else { break };
      let Message::Text(text) = frame? else { continue };
      match decode_client_message(&text).map_err(std::io::Error::other)? {
        ClientMessage::Req { id, .. }
          if requests.len() >= MAX_REQUESTS && !requests.contains_key(&id) => {
          yield RelayMessage::Closed { id, message: "restricted: too many subscriptions".into() };
        }
        ClientMessage::Req { id, filters } => {
          let (page, live) = relay.request(filters);
          requests.insert(id.clone(), live);
          for event in page {
            yield RelayMessage::Event { id: id.clone(), event };
          }
          yield RelayMessage::Eose { id };
        }
        ClientMessage::Close { id } => {
          requests.remove(&id);
        }
        _ => yield RelayMessage::Notice("Read-only example relay".into()),
      }
    }
  };
  replies
    .and_then(|reply| {
      ready(
        reply
          .to_json()
          .map(Message::text)
          .map_err(std::io::Error::other)
          .map_err(Into::into),
      )
    })
    .forward(tx)
    .await
    .map_err(Into::into)
}

#[cfg(test)]
#[tokio::test]
async fn live_only_requests_report_lag_and_history_retains_discovery() {
  use futures_util::SinkExt;
  use rustic_applesauce::{common::factories::NoteFactory, relay::decode_relay_message};
  use tokio_tungstenite::connect_async;

  timeout(Duration::from_secs(5), async {
    let sample = super::start().await.unwrap();
    let (mut socket, _) = connect_async(&sample.source.allowed[0]).await.unwrap();
    socket
      .send(Message::Ping(Default::default()))
      .await
      .unwrap();
    assert!(matches!(socket.next().await, Some(Ok(Message::Pong(_)))));
    let (mut tx, mut rx) = socket.split();
    let mut receive = async || {
      let frame = rx.next().await.expect("relay closed").unwrap();
      decode_relay_message(frame.to_text().unwrap()).unwrap()
    };
    let note = sample.sign(1, NoteFactory::create("local only")).await;
    let write = ClientMessage::Event(note).to_json().unwrap();
    tx.send(Message::text(write)).await.unwrap();
    assert!(matches!(receive().await, RelayMessage::Notice(_)));

    for index in 0..=MAX_REQUESTS {
      let query = format!(r#"["REQ","{index}",{{"limit":0}}]"#);
      tx.send(Message::text(query)).await.unwrap();
      let reply = receive().await;
      if index < MAX_REQUESTS {
        assert!(matches!(reply, RelayMessage::Eose { id } if id == index.to_string()));
      } else {
        assert!(matches!(reply, RelayMessage::Closed { id, .. } if id == index.to_string()));
      }
    }

    // Sign and insert a burst on this test's single runtime thread.
    for i in 0..256 {
      sample.publish(1, NoteFactory::create(i.to_string())).await;
    }
    for _ in 0..MAX_REQUESTS {
      assert!(matches!(receive().await, RelayMessage::Closed { .. }));
    }
    tx.send(Message::Close(None)).await.unwrap();
    assert!(matches!(rx.next().await, Some(Ok(Message::Close(_)))));
    let page = sample.relays[0].request(vec![Filter::default()]).0;
    assert_eq!(page.len(), 256);
    assert_eq!(
      page.iter().filter(|e| e.kind != 1).count(),
      sample.authors.len() * 2 + 1
    );
    let (mut observer, _) = connect_async(&sample.source.allowed[1]).await.unwrap();
    drop(sample);
    assert!(matches!(observer.next().await, None | Some(Err(_))));
  })
  .await
  .expect("fixture stopped responding")
}

#[cfg(test)]
#[tokio::test]
async fn unknown_paths_and_incomplete_upgrades_release_the_connection() {
  use tokio::io::{AsyncReadExt, AsyncWriteExt};
  use tokio_tungstenite::connect_async;

  let sample = super::start().await.unwrap();
  let url = &sample.source.allowed[0];
  let (mut unknown, _) = connect_async(format!("{url}/missing")).await.unwrap();
  assert!(matches!(unknown.next().await, None | Some(Err(_))));

  let addr = url
    .strip_prefix("ws://")
    .unwrap()
    .split('/')
    .next()
    .unwrap();
  let mut invalid = TcpStream::connect(addr).await.unwrap();
  invalid.write_all(b"invalid request\r\n\r\n").await.unwrap();
  assert_eq!(invalid.read(&mut [0]).await.unwrap(), 0);

  let mut silent = TcpStream::connect(addr).await.unwrap();
  tokio::time::pause();
  let eof = timeout(Duration::from_secs(10), silent.read(&mut [0]))
    .await
    .unwrap()
    .unwrap();
  assert_eq!(eof, 0);
}
