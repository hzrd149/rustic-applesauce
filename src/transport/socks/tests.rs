use super::*;
use crate::transport::connection::SocketFrame;
use futures_util::{SinkExt, StreamExt};
use parking_lot::Mutex;
use std::net::SocketAddr;
use tokio::io::{AsyncReadExt, AsyncWriteExt, copy_bidirectional};
use tokio::net::TcpListener;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;

/// SOCKS5 address type, requested host, and requested port.
pub(crate) type Target = (u8, String, u16);

const IPV4: u8 = 1;
pub(crate) const DOMAIN: u8 = 3;
const IPV6: u8 = 4;

/// Sends every accepted CONNECT to `upstream`, or refuses it without one.
pub(crate) struct FakeProxy {
  pub(crate) address: SocketAddr,
  targets: Arc<Mutex<Vec<Target>>>,
}

async fn bytes(tcp: &mut TcpStream, length: usize) -> Vec<u8> {
  let mut bytes = vec![0; length];
  tcp.read_exact(&mut bytes).await.unwrap();
  bytes
}

async fn text(tcp: &mut TcpStream) -> String {
  let length = tcp.read_u8().await.unwrap();
  String::from_utf8(bytes(tcp, length.into()).await).unwrap()
}

impl FakeProxy {
  pub(crate) async fn start(
    login: Option<(&'static str, &'static str)>,
    upstream: Option<SocketAddr>,
  ) -> Self {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let targets = Arc::new(Mutex::new(Vec::new()));
    let log = targets.clone();
    tokio::spawn(async move {
      loop {
        let (tcp, _) = listener.accept().await.unwrap();
        tokio::spawn(Self::serve(tcp, login, upstream, log.clone()));
      }
    });
    Self { address, targets }
  }

  async fn serve(
    mut tcp: TcpStream,
    login: Option<(&'static str, &'static str)>,
    upstream: Option<SocketAddr>,
    log: Arc<Mutex<Vec<Target>>>,
  ) {
    assert_eq!(tcp.read_u8().await.unwrap(), 5);
    let methods = tcp.read_u8().await.unwrap();
    let methods = bytes(&mut tcp, methods.into()).await;
    if let Some((username, password)) = login {
      assert!(methods.contains(&2));
      tcp.write_all(&[5, 2]).await.unwrap();
      assert_eq!(tcp.read_u8().await.unwrap(), 1);
      let given = (text(&mut tcp).await, text(&mut tcp).await);
      let accepted = given == (username.into(), password.into());
      tcp.write_all(&[1, u8::from(!accepted)]).await.unwrap();
      if !accepted {
        return;
      }
    } else {
      assert!(methods.contains(&0));
      tcp.write_all(&[5, 0]).await.unwrap();
    }
    assert_eq!(bytes(&mut tcp, 3).await, [5, 1, 0]);
    let kind = tcp.read_u8().await.unwrap();
    let host = match kind {
      IPV4 => std::net::Ipv4Addr::from(tcp.read_u32().await.unwrap()).to_string(),
      IPV6 => std::net::Ipv6Addr::from(tcp.read_u128().await.unwrap()).to_string(),
      _ => text(&mut tcp).await,
    };
    let port = tcp.read_u16().await.unwrap();
    log.lock().push((kind, host, port));
    let status = if upstream.is_some() { 0 } else { 5 };
    tcp
      .write_all(&[5, status, 0, 1, 0, 0, 0, 0, 0, 0])
      .await
      .unwrap();
    if let Some(upstream) = upstream {
      let mut server = TcpStream::connect(upstream).await.unwrap();
      let _ = copy_bidirectional(&mut tcp, &mut server).await;
    }
  }

  pub(crate) fn connector(&self) -> SocksConnector {
    SocksConnector::new(format!("socks5h://{}", self.address)).unwrap()
  }

  pub(crate) fn targets(&self) -> Vec<Target> {
    self.targets.lock().clone()
  }
}

/// Serves NIP-11 and a minimal relay on one port and records request headers.
/// `/hop` redirects to the supplied location.
pub(crate) struct FakeRelay {
  pub(crate) address: SocketAddr,
  heads: Arc<Mutex<Vec<String>>>,
}

impl FakeRelay {
  pub(crate) async fn start(redirect: String) -> Self {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let heads = Arc::new(Mutex::new(Vec::new()));
    let log = heads.clone();
    tokio::spawn(async move {
      loop {
        let (tcp, _) = listener.accept().await.unwrap();
        tokio::spawn(Self::serve(tcp, redirect.clone(), log.clone()));
      }
    });
    Self { address, heads }
  }

  async fn serve(mut tcp: TcpStream, redirect: String, log: Arc<Mutex<Vec<String>>>) {
    let mut head = vec![0; 4096];
    let length = tcp.peek(&mut head).await.unwrap();
    let head = String::from_utf8_lossy(&head[..length]).to_lowercase();
    log.lock().push(head.clone());
    if head.contains("upgrade: websocket") {
      let mut socket = accept_async(tcp).await.unwrap();
      while let Some(Ok(frame)) = socket.next().await {
        let request: Vec<serde_json::Value> =
          serde_json::from_slice(&frame.into_data()).unwrap_or_default();
        if request.first().is_some_and(|kind| kind == "REQ") {
          let reply = serde_json::json!(["EOSE", request[1]]).to_string();
          socket.send(Message::Text(reply.into())).await.unwrap();
        }
      }
      return;
    }
    let body = r#"{"name":"proxied","supported_nips":[1]}"#;
    let status = if head.starts_with("get /hop") {
      format!("302 Found\r\nlocation: {redirect}")
    } else {
      "200 OK".into()
    };
    let _ = tcp.read(&mut [0; 4096]).await;
    let length = body.len();
    let response =
      format!("HTTP/1.1 {status}\r\ncontent-length: {length}\r\nconnection: close\r\n\r\n{body}");
    tcp.write_all(response.as_bytes()).await.unwrap();
  }

  pub(crate) fn heads(&self) -> Vec<String> {
    self.heads.lock().clone()
  }
}

async fn open(connector: &SocksConnector, url: &str) -> Result<BoxTransport, ConnectionError> {
  connector.connect(url.into()).await
}

async fn information(connector: &SocksConnector, url: &str) -> reqwest::Result<String> {
  let client = connector.http_client().unwrap().build().unwrap();
  client.get(url).send().await?.text().await
}

#[test]
fn socks_urls_are_validated_and_credentials_stay_hidden() {
  for (url, host, port) in [
    ("socks5://127.0.0.1:9050", "127.0.0.1", 9050),
    ("socks5h://[::1]:9150", "::1", 9150),
    ("socks5h://proxy.test", "proxy.test", 1080),
  ] {
    let connector = SocksConnector::new(url).unwrap();
    assert_eq!((connector.host.as_str(), connector.port), (host, port));
    assert_eq!(connector.url.scheme(), "socks5h");
    assert_eq!(connector.credentials, None);
  }
  let connector = SocksConnector::new("socks5://us%40er:p%3Ass@proxy.test").unwrap();
  assert_eq!(connector.credentials, Some(("us@er".into(), "p:ss".into())));
  assert_eq!(
    format!("{connector:?}"),
    r#"SocksConnector { host: "proxy.test", port: 1080, authenticated: true, onion_only: false }"#
  );

  let long = format!("socks5://user:{}@proxy.test", "x".repeat(256));
  for (url, error, message) in [
    ("127.0.0.1", SocksProxyError::InvalidUrl, "invalid SOCKS"),
    // Accepted by the URL parser but not by the HTTP client's URI parser.
    (
      "socks5://pro{xy",
      SocksProxyError::InvalidUrl,
      "invalid SOCKS",
    ),
    (
      "http://proxy.test",
      SocksProxyError::UnsupportedScheme,
      "scheme",
    ),
    ("socks5:proxy", SocksProxyError::MissingHost, "host"),
    (
      "socks5://user@proxy.test",
      SocksProxyError::InvalidCredentials,
      "255 bytes",
    ),
    (
      "socks5://:pass@proxy.test",
      SocksProxyError::InvalidCredentials,
      "255 bytes",
    ),
    (
      "socks5://%ff:pass@proxy.test",
      SocksProxyError::InvalidCredentials,
      "255 bytes",
    ),
    (&long, SocksProxyError::InvalidCredentials, "255 bytes"),
  ] {
    assert_eq!(SocksConnector::new(url).unwrap_err(), error, "{url}");
    assert!(error.to_string().contains(message));
  }
}

#[tokio::test]
async fn socks_proxy_resolves_names_and_preserves_the_relay_authority() {
  let relay = FakeRelay::start(String::new()).await;
  let proxy = FakeProxy::start(None, Some(relay.address)).await;
  let connector = proxy.connector();
  for url in [
    "ws://something.onion/inbox",
    "ws://relay.invalid:7777",
    "ws://192.0.2.1",
    "ws://[2001:db8::1]:81",
  ] {
    let mut socket = open(&connector, url).await.unwrap();
    socket
      .send(SocketFrame::Text(r#"["REQ","a",{}]"#.into()))
      .await
      .unwrap();
    assert_eq!(
      socket.next().await,
      Some(Ok(SocketFrame::Text(r#"["EOSE","a"]"#.into())))
    );
  }
  information(&connector, "http://something.onion/")
    .await
    .unwrap();
  assert_eq!(
    proxy.targets(),
    [
      (DOMAIN, "something.onion".into(), 80),
      (DOMAIN, "relay.invalid".into(), 7777),
      (IPV4, "192.0.2.1".into(), 80),
      (IPV6, "2001:db8::1".into(), 81),
      (DOMAIN, "something.onion".into(), 80),
    ]
  );
  let heads = relay.heads();
  assert!(heads[0].starts_with("get /inbox http/1.1"));
  assert!(heads[0].contains("host: something.onion\r\n"));
  assert!(heads[1].contains("host: relay.invalid:7777\r\n"));
}

#[tokio::test]
async fn socks_credentials_authenticate_websocket_and_http_connections() {
  let relay = FakeRelay::start(String::new()).await;
  let proxy = FakeProxy::start(Some(("us@er", "p:ss")), Some(relay.address)).await;
  let with = |login: &str| {
    let url = format!("socks5://{login}@{}", proxy.address);
    SocksConnector::new(url).unwrap()
  };
  let valid = with("us%40er:p%3Ass");
  assert!(open(&valid, "ws://something.onion").await.is_ok());
  let body = information(&valid, "http://something.onion/").await;
  assert!(body.unwrap().contains("proxied"));
  assert_eq!(proxy.targets().len(), 2);

  let invalid = with("us%40er:secret");
  let error = open(&invalid, "ws://something.onion").await.err().unwrap();
  assert!(error.to_string().contains("SOCKS proxy"));
  assert!(!error.to_string().contains("secret"));
  let error = information(&invalid, "http://something.onion/")
    .await
    .unwrap_err();
  assert!(!format!("{error:?}").contains("secret"));
  assert_eq!(proxy.targets().len(), 2);
}

#[tokio::test]
async fn socks_failures_never_fall_back_to_a_direct_connection() {
  let relay = FakeRelay::start(String::new()).await;
  let refusing = FakeProxy::start(None, None).await.connector();
  // Reserve a port, then release it so nothing is listening.
  let unused = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let address = unused.local_addr().unwrap();
  drop(unused);
  let unreachable = SocksConnector::new(format!("socks5://{address}")).unwrap();
  for connector in [refusing, unreachable] {
    let error = open(&connector, &format!("ws://{}", relay.address)).await;
    assert!(matches!(error.err(), Some(ConnectionError::Connect(_))));
    let error = information(&connector, &format!("http://{}", relay.address)).await;
    assert!(error.is_err());
    // The first address passes the handshake parser but not the URL parser.
    for url in ["ws://999.999.999.999", "http://something.onion"] {
      assert!(open(&connector, url).await.is_err());
    }
  }
  assert!(relay.heads().is_empty());
}

#[tokio::test]
async fn onion_only_proxies_onion_hosts_and_connects_directly_to_others() {
  let direct = FakeRelay::start("http://Other.Onion./".into()).await;
  let onion = FakeRelay::start(format!("http://{}/", direct.address)).await;
  let proxy = FakeProxy::start(None, Some(onion.address)).await;
  let connector = proxy.connector().onion_only();

  open(&connector, &format!("ws://{}", direct.address))
    .await
    .unwrap();
  assert!(proxy.targets().is_empty());
  open(&connector, "ws://Something.ONION.").await.unwrap();
  assert_eq!(proxy.targets().len(), 1);

  // Each redirect is routed by its own host, in both directions.
  information(&connector, "http://something.onion/hop")
    .await
    .unwrap();
  assert_eq!((proxy.targets().len(), direct.heads().len()), (2, 2));
  information(&connector, &format!("http://{}/hop", direct.address))
    .await
    .unwrap();
  assert_eq!((proxy.targets().len(), direct.heads().len()), (3, 3));
  assert_eq!(onion.heads().len(), 3);
}
