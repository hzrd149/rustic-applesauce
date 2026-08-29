use futures_util::StreamExt;
use nostr_streams::{
  AllowAll, MultiplexParent, MultiplexSocket, NakConfig, NakProcessEvent, Nip01ServerCodec, Relay,
  RelayAdapterConfig, RelayHandler, Socket, TerminalOutcome, WebSocketAcceptEvent,
  WebSocketServerConfig, nak_socket, serve_relay, websocket_server,
};

pub async fn run(url: Option<String>, bind: String) {
  let url = url.unwrap_or_else(|| "wss://nos.lol".into());
  let (backend, backend_driver) = nak_socket(url.clone(), NakConfig::default());
  let relay = Relay::new(MultiplexSocket::new(backend));
  let config = RelayAdapterConfig::default()
    .snapshot_then_follow()
    .split_unsupported_filters(true)
    .with_terminal_mapper(nak_terminal);
  let handler = RelayHandler::with_config(relay.clone(), config);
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
    "nak-backed relay server listening on ws://{}",
    server.local_addr()
  );
  println!("upstream relay: {url}");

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
}

fn nak_terminal(parent: &MultiplexParent<NakProcessEvent>) -> Option<TerminalOutcome> {
  match parent {
    MultiplexParent::Source(NakProcessEvent::Exited { success: true, .. }) => {
      Some(TerminalOutcome::Succeeded(String::new()))
    }
    MultiplexParent::Source(NakProcessEvent::Exited { code, .. }) => Some(TerminalOutcome::Failed(
      format!("error: nak exited with status {code:?}"),
    )),
    MultiplexParent::Source(NakProcessEvent::SpawnError { error, .. }) => {
      Some(TerminalOutcome::Failed(format!("error: {error}")))
    }
    _ => None,
  }
}
