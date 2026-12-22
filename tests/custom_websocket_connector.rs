use futures_util::{SinkExt, StreamExt, future::BoxFuture};
use rustic_applesauce::transport::{
  BoxTransport, ConnectionConfig, ConnectionError, ConnectionEvent, SocketFrame,
  TransportConnector, WebSocketConfig, WebSocketError, managed_socket_with_connector,
  websocket::adapt_stream,
};
use std::{fmt, sync::Arc, time::Duration};
use tokio::{net::TcpListener, time::timeout};
use tokio_tungstenite::{
  accept_hdr_async, connect_async_with_config,
  tungstenite::{
    Message,
    client::IntoClientRequest,
    handshake::server::{Callback, ErrorResponse, Request, Response},
  },
};

struct Connector;

struct CheckOrigin;

impl Callback for CheckOrigin {
  fn on_request(self, request: &Request, response: Response) -> Result<Response, ErrorResponse> {
    assert_eq!(request.headers()["Origin"], "https://client.example");
    Ok(response)
  }
}

fn setup(error: impl fmt::Display) -> ConnectionError {
  ConnectionError::Connect(error.to_string())
}

impl TransportConnector for Connector {
  fn connect(&self, url: Arc<str>) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>> {
    self.connect_with_config(url, WebSocketConfig::default())
  }

  fn connect_with_config(
    &self,
    url: Arc<str>,
    config: WebSocketConfig,
  ) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>> {
    Box::pin(async move {
      let mut request = url.as_ref().into_client_request().map_err(setup)?;
      request
        .headers_mut()
        .insert("Origin", "https://client.example".parse().unwrap());
      let limits = config.try_tungstenite().map_err(setup)?;
      let (socket, _) = connect_async_with_config(request, Some(limits), false)
        .await
        .map_err(setup)?;
      Ok(adapt_stream(socket))
    })
  }
}

#[test]
fn handshake_limits_are_checked_before_conversion() {
  let mut config = WebSocketConfig {
    max_message_size: 128,
    max_frame_size: 64,
    write_buffer_size: 16,
    max_write_buffer_size: 32,
    ..Default::default()
  };
  let limits = config.try_tungstenite().unwrap();
  assert_eq!(limits.max_message_size, Some(128));
  assert_eq!(limits.max_frame_size, Some(64));
  assert_eq!(limits.write_buffer_size, 16);
  assert_eq!(limits.max_write_buffer_size, 32);
  config.max_write_buffer_size = config.write_buffer_size;
  assert_eq!(
    config.try_tungstenite().unwrap_err(),
    WebSocketError::MaxWriteBufferBelowWriteBuffer
  );
}

#[tokio::test]
async fn a_custom_handshake_reuses_managed_io_and_message_limits() {
  timeout(Duration::from_secs(5), round_trip()).await.unwrap();
}

async fn round_trip() {
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let url = format!("ws://{}/", listener.local_addr().unwrap());
  let mut config = ConnectionConfig::default();
  config.websocket.max_message_size = 8;
  let (socket, driver) = managed_socket_with_connector(url, config, Arc::new(Connector)).unwrap();
  let mut events = socket.subscribe();
  let driver = tokio::spawn(driver);
  let stream = listener.accept().await.unwrap().0;
  let mut peer = accept_hdr_async(stream, CheckOrigin).await.unwrap();
  events.wait_open().await.unwrap();
  assert_eq!(
    events.next().await.unwrap().unwrap(),
    ConnectionEvent::Opened
  );

  peer.send(Message::Ping(vec![1].into())).await.unwrap();
  assert_eq!(
    peer.next().await.unwrap().unwrap(),
    Message::Pong(vec![1].into())
  );
  peer.send(Message::text("ready")).await.unwrap();
  assert_eq!(
    events.next().await.unwrap().unwrap(),
    ConnectionEvent::Frame {
      frame: Arc::new(SocketFrame::Text("ready".into())),
    }
  );
  events.send(SocketFrame::Binary(vec![2])).await.unwrap();
  assert_eq!(
    peer.next().await.unwrap().unwrap(),
    Message::Binary(vec![2].into())
  );

  peer.send(Message::text("too large")).await.unwrap();
  assert!(
    matches!(events.next().await, Some(Ok(ConnectionEvent::Disconnected { cause, .. }))
    if matches!(&*cause, ConnectionError::Read(_)))
  );
  drop(peer);
  socket.shutdown();
  driver.await.unwrap().unwrap();
}
