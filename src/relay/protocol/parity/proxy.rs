use super::*;
use crate::relay::{PoolConfig, RelayConnector, RelayPool, RelayPoolError, WebSocketRelayFactory};
use crate::transport::socks::tests::{DOMAIN, FakeProxy, FakeRelay};
use crate::transport::{BoxTransport, SocksConnector, TransportConnector};

const ONION: &str = "ws://something.onion/";

struct NoInformation(SocksConnector);

impl TransportConnector for NoInformation {
  fn connect(&self, url: Arc<str>) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>> {
    self.0.connect(url)
  }

  fn http_client(&self) -> Result<reqwest::ClientBuilder, ConnectionError> {
    Err(ConnectionError::Connect("no HTTP route".into()))
  }
}

#[test]
fn socks_options_set_tor_timeouts_and_hide_the_connector() {
  let proxy = SocksConnector::new("socks5://user:secret@127.0.0.1").unwrap();
  let options = RelayOptions::default().with_socks_proxy(proxy.clone());
  assert_eq!(options, options.clone());
  assert_ne!(options, RelayOptions::default().with_socks_proxy(proxy));
  assert_eq!(options.connect_timeout, Some(SECOND * 60));
  assert_eq!(options.event_timeout, SECOND * 60);
  assert_eq!(options.count_timeout, SECOND * 60);
  assert_eq!(options.publish_timeout, SECOND * 90);
  let debug = format!("{options:?}");
  assert!(debug.contains("RelayConnector(..)") && !debug.contains("secret"));

  let pool = PoolConfig::default().with_relay_options(options);
  assert_eq!(pool.connection_config().connect_timeout, SECOND * 60);
}

#[tokio::test]
async fn relay_websocket_and_information_both_use_the_configured_connector() {
  let server = FakeRelay::start(String::new()).await;
  let proxy = FakeProxy::start(None, Some(server.address)).await;
  let options = RelayOptions::default().with_socks_proxy(proxy.connector());
  let (relay, driver) = Relay::websocket(ONION, options).unwrap();
  let driver = tokio::spawn(driver);
  let result = relay
    .request(vec![Filter::default()])
    .activate()
    .next()
    .await;
  assert!(matches!(result, Some(Ok(RequestEvent::Eose))));
  assert_eq!(relay.get_supported().await, Some(vec![1]));
  assert_eq!(
    proxy.targets(),
    vec![(DOMAIN, "something.onion".to_owned(), 80); 2]
  );
  relay.close();
  driver.await.unwrap().unwrap();
}

#[tokio::test]
async fn pooled_relays_share_the_connector_and_reject_a_different_one() {
  let server = FakeRelay::start(String::new()).await;
  let proxy = FakeProxy::start(None, Some(server.address)).await;
  let options = RelayOptions::default().with_socks_proxy(proxy.connector());
  let config = PoolConfig::default().with_relay_options(options);
  let (pool, driver) = RelayPool::new(WebSocketRelayFactory, config.clone()).unwrap();
  let driver = tokio::spawn(driver);
  let relay = pool.relay(ONION).unwrap();
  let result = relay
    .request(vec![Filter::default()])
    .activate()
    .next()
    .await;
  assert!(matches!(result, Some(Ok(RequestEvent::Eose))));
  assert_eq!(relay.as_relay().get_supported().await, Some(vec![1]));
  assert_eq!(proxy.targets().len(), 2);

  assert!(pool.relay_with_config(ONION, config).is_ok());
  let other = RelayOptions::default().with_socks_proxy(proxy.connector());
  let other = PoolConfig::default().with_relay_options(other);
  assert!(matches!(
    pool.relay_with_config(ONION, other),
    Err(RelayPoolError::ConfigurationConflict { .. })
  ));
  pool.shutdown();
  driver.await.unwrap().unwrap();
}

#[tokio::test]
async fn relay_information_is_not_fetched_directly_when_the_connector_refuses() {
  let server = FakeRelay::start(String::new()).await;
  let url = format!("ws://{}/", server.address);
  let proxy = FakeProxy::start(None, Some(server.address)).await;
  let options = RelayOptions {
    connector: Some(RelayConnector::new(NoInformation(proxy.connector()))),
    ..Default::default()
  };
  let (relay, driver) = Relay::websocket(url, options).unwrap();
  let driver = tokio::spawn(driver);
  assert_eq!(relay.get_information().await, None);
  assert!(server.heads().is_empty());
  let result = relay
    .request(vec![Filter::default()])
    .activate()
    .next()
    .await;
  assert!(matches!(result, Some(Ok(RequestEvent::Eose))));
  assert_eq!(proxy.targets().len(), 1);
  relay.close();
  driver.await.unwrap().unwrap();
}
