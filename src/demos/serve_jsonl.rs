use futures_util::StreamExt;
use nostr_streams::{
  AllowAll, JsonlConfig, MultiplexSocket, Nip01ServerCodec, Relay, RelayHandler, Socket,
  WebSocketAcceptEvent, WebSocketServerConfig, jsonl_socket, serve_relay, websocket_server,
};
use std::path::PathBuf;

pub async fn run(path: Option<String>, bind: String) {
  let temporary = path.is_none();
  let path = path.map(PathBuf::from).unwrap_or_else(|| {
    std::env::temp_dir().join(format!("nostr-streams-server-{}.jsonl", std::process::id()))
  });
  if temporary {
    let _ = std::fs::remove_file(&path);
  }

  let (backend, backend_driver) = jsonl_socket(&path, JsonlConfig::default());
  let relay = Relay::new(MultiplexSocket::new(backend));
  let handler = RelayHandler::new(relay.clone());
  let backend_driver = tokio::spawn(backend_driver);
  let mut server = match websocket_server(&bind, WebSocketServerConfig::default()).await {
    Ok(server) => server,
    Err(error) => {
      eprintln!("failed to bind {bind}: {error}");
      relay.shutdown();
      let _ = backend_driver.await;
      return;
    }
  };
  println!(
    "JSONL relay server listening on ws://{}",
    server.local_addr()
  );
  println!("event file: {}", path.display());

  let mut connections = tokio::task::JoinSet::new();
  loop {
    tokio::select! {
      _ = tokio::signal::ctrl_c() => break,
      incoming = server.next() => match incoming {
        Some(WebSocketAcceptEvent::Accepted(accepted)) => {
          println!("[{}] connected: {}", accepted.connection_id, accepted.peer_addr);
          let connection_id = accepted.connection_id;
          let socket = accepted.socket;
          let mut driver = accepted.driver;
          let mut session = serve_relay(Nip01ServerCodec::new(socket.clone()), handler.clone(), AllowAll);
          connections.spawn(async move {
            loop {
              tokio::select! {
                result = &mut driver => {
                  if let Err(error) = result {
                    eprintln!("[{connection_id}] driver error: {error}");
                  }
                  break;
                }
                event = session.next() => match event {
                  Some(event) => println!("[{connection_id}] {event:?}"),
                  None => break,
                }
              }
            }
            socket.shutdown();
          });
        }
        Some(WebSocketAcceptEvent::AcceptError(error)) => eprintln!("accept error: {error}"),
        Some(WebSocketAcceptEvent::HandshakeError { peer_addr, error }) => {
          eprintln!("handshake error from {peer_addr}: {error}");
        }
        None => break,
      }
    }
  }

  connections.abort_all();
  while connections.join_next().await.is_some() {}
  relay.shutdown();
  let _ = backend_driver.await;
  if temporary {
    let _ = std::fs::remove_file(&path);
  }
}
