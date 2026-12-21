use futures_util::future::BoxFuture;
use rustic_applesauce::relay::{
  Nip01Codec, PoolConfig, Relay, RelayFactory, RelayIdentity, WebSocketRelayFactory,
  WebSocketRelayFactoryError,
};
use rustic_applesauce::streams::{Driver, DriverError};
use rustic_applesauce::transport::{
  BoxTransport, ColdWebSocket, ConnectionError, ManagedSocket, ManagedSocketSetupError,
  TransportConnector, WebSocketConfig, managed_socket_with_connector,
};
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use url::{Host, Url};

// An explicit monitor is a user-selected endpoint. Its advertisements are
// untrusted, even when the advertised event has a valid signature.
#[derive(Clone)]
pub(super) struct DiscoveryFactory {
  monitor: Option<RelayIdentity>,
  allow_loopback: bool,
}

impl DiscoveryFactory {
  pub(super) fn new(monitor: Option<&str>) -> Self {
    let monitor = monitor.and_then(|url| RelayIdentity::try_new(url).ok());
    let allow_loopback = monitor
      .as_ref()
      .and_then(|identity| Url::parse(identity.as_str()).ok())
      .is_some_and(|url| url.host().as_ref().is_some_and(loopback));
    Self {
      monitor,
      allow_loopback,
    }
  }

  pub(super) fn candidate(&self, raw: &str) -> Option<RelayIdentity> {
    // Bound the bytes retained per advertisement as well as the event count.
    if raw.len() > 2048 {
      return None;
    }
    self.destination(raw)?;
    RelayIdentity::try_new(raw).ok()
  }

  fn destination(&self, raw: &str) -> Option<Destination> {
    let url = Url::parse(raw).ok()?;
    let host = url.host()?;
    let port = url.port_or_known_default()?;
    if !matches!(url.scheme(), "ws" | "wss") || port == 0 {
      return None;
    }
    let local = loopback(&host);
    let allowed = if local {
      self.allow_loopback
    } else {
      match host {
        Host::Ipv4(ip) => public_address(ip.into()),
        Host::Ipv6(ip) => public_address(ip.into()),
        Host::Domain(domain) => public_domain(domain),
      }
    };
    if !allowed {
      return None;
    }
    Some(Destination {
      host: host.to_string().trim_matches(['[', ']']).to_owned(),
      port,
      local,
    })
  }
}

fn loopback(host: &Host<&str>) -> bool {
  match host {
    Host::Domain(name) => name.trim_end_matches('.') == "localhost",
    Host::Ipv4(ip) => ip.is_loopback(),
    Host::Ipv6(ip) => IpAddr::V6(*ip).to_canonical().is_loopback(),
  }
}

fn public_domain(domain: &str) -> bool {
  let domain = domain.trim_end_matches('.');
  let Some((_, suffix)) = domain.rsplit_once('.') else {
    return false;
  };
  !domain.split('.').any(str::is_empty)
    && !matches!(
      suffix,
      "alt"
        | "arpa"
        | "example"
        | "i2p"
        | "internal"
        | "invalid"
        | "local"
        | "localhost"
        | "onion"
        | "test"
    )
}

// Exclude special-use prefixes from the IANA IPv4/IPv6 registries, including
// transition mechanisms that can tunnel traffic to a different IPv4 target.
fn public_address(ip: IpAddr) -> bool {
  match ip.to_canonical() {
    IpAddr::V4(ip) => !matches!(
      ip.octets(),
      [0 | 10 | 127 | 224..=255, ..]
        | [100, 64..=127, ..]
        | [169, 254, ..]
        | [172, 16..=31, ..]
        | [192, 0, 0 | 2, _]
        | [192, 31, 196, _]
        | [192, 52, 193, _]
        | [192, 88, 99, _]
        | [192, 168, ..]
        | [192, 175, 48, _]
        | [198, 18 | 19, ..]
        | [198, 51, 100, _]
        | [203, 0, 113, _]
    ),
    IpAddr::V6(ip) => {
      matches!(ip.segments(), [0x2000..=0x3fff, ..])
        && !matches!(
          ip.segments(),
          [0x2001, 0..=0x1ff | 0xdb8, ..]
            | [0x2002, ..]
            | [0x2620, 0x4f, 0x8000, ..]
            | [0x3fff, 0..=0xfff, ..]
        )
    }
  }
}

#[derive(Clone)]
struct Destination {
  host: String,
  port: u16,
  local: bool,
}

impl Destination {
  fn approved(&self, addresses: impl Iterator<Item = SocketAddr>) -> Vec<SocketAddr> {
    addresses
      .filter(|address| {
        if self.local {
          address.ip().to_canonical().is_loopback()
        } else {
          public_address(address.ip())
        }
      })
      .collect()
  }
}

impl TransportConnector for Destination {
  fn connect(&self, url: Arc<str>) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>> {
    self.connect_with_config(url, WebSocketConfig::default())
  }

  fn connect_with_config(
    &self,
    url: Arc<str>,
    config: WebSocketConfig,
  ) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>> {
    let target = self.clone();
    Box::pin(async move {
      let spec = ColdWebSocket::with_config(url, config)
        .map_err(|error| ConnectionError::Connect(error.to_string()))?;
      // Recheck each dial, pin the approved answers, and retain the original
      // authority for both the HTTP Host header and TLS verification.
      let addresses = tokio::net::lookup_host((target.host.as_str(), target.port))
        .await
        .map_err(|error| ConnectionError::Connect(error.to_string()))?;
      let approved = target.approved(addresses);
      if approved.is_empty() {
        return Err(ConnectionError::Connect(
          "no permitted relay address".into(),
        ));
      }
      spec
        .connect_to(&approved)
        .await
        .map_err(|error| ConnectionError::Connect(error.to_string()))
    })
  }
}

impl RelayFactory for DiscoveryFactory {
  type Socket = Nip01Codec<ManagedSocket>;
  type Error = WebSocketRelayFactoryError;

  fn create(
    &self,
    identity: &RelayIdentity,
    config: &PoolConfig,
  ) -> Result<(Relay<Self::Socket>, Driver), Self::Error> {
    if Some(identity) == self.monitor.as_ref() {
      return WebSocketRelayFactory.create(identity, config);
    }
    let destination = self.destination(identity.as_str()).ok_or_else(|| {
      WebSocketRelayFactoryError::Setup(ManagedSocketSetupError::InvalidUrl(
        "blocked relay destination".into(),
      ))
    })?;
    let (socket, driver) = managed_socket_with_connector(
      identity.as_str(),
      config.connection_config().clone(),
      Arc::new(destination),
    )
    .map_err(WebSocketRelayFactoryError::Setup)?;
    let relay = Relay::with_config(Nip01Codec::new(socket), config.relay_config());
    let driver: Driver = Box::pin(async move { driver.await.map_err(DriverError::from) });
    Ok((relay, driver))
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use rustic_applesauce::transport::ConnectionConfig;
  use std::time::Duration;
  use tokio::net::TcpListener;

  #[test]
  fn public_monitors_cannot_select_special_addresses_or_private_names() {
    let default = DiscoveryFactory::new(None);
    for rejected in [
      "not a URL",
      "mailto:relay@example.org",
      "nostr://relay.org",
      "https://relay.org",
      "wss://relay.org:0",
      "ws://localhost",
      "ws://localhost.",
      "ws://service.localhost",
      "ws://intranet",
      "ws://gateway.home.arpa",
      "ws://relay.local",
      "ws://relay.alt",
      "ws://relay.internal",
      "ws://relay.example",
      "ws://relay.invalid",
      "ws://relay.test",
      "ws://hidden.ONION.",
      "ws://hidden.i2p",
      "ws://foo..org",
      "ws://user:pass@example.org",
      "ws://127.1",
      "ws://0x7f000001",
      "ws://[::1]",
      "ws://[::ffff:169.254.169.254]",
      "ws://[::ffff:127.0.0.1]",
      "ws://[fc00::1]",
      "ws://[fe80::1]",
      "ws://[::]",
      "ws://[ff02::1]",
      "ws://[64:ff9b::a00:1]",
      "ws://[2001:10::1]",
      "ws://[2001:db8::1]",
      "ws://[2002:a00:1::]",
      "ws://[2620:4f:8000::7]",
      "ws://[3fff::1]",
      "ws://0.0.0.0",
      "ws://10.1.1.1",
      "ws://100.64.0.1",
      "ws://169.254.169.254",
      "ws://172.31.0.2",
      "ws://192.0.0.1",
      "ws://192.0.2.3",
      "ws://192.31.196.3",
      "ws://192.52.193.3",
      "ws://192.88.99.3",
      "ws://192.168.9.9",
      "ws://192.175.48.3",
      "ws://198.18.0.4",
      "ws://198.19.0.4",
      "ws://198.51.100.1",
      "ws://203.0.113.1",
      "ws://224.0.0.1",
      "ws://255.255.255.255",
    ] {
      assert!(default.candidate(rejected).is_none(), "{rejected}");
    }
    assert!(
      default
        .candidate(&format!("wss://relay.org/{}", "a".repeat(2048)))
        .is_none()
    );
    for accepted in [
      "wss://relay.nostr.watch",
      "wss://8.8.8.8",
      "ws://172.15.255.255",
      "ws://172.32.0.1",
      "ws://100.128.0.1",
      "ws://[2606:4700:4700::1111]:8080",
    ] {
      assert!(default.candidate(accepted).is_some(), "{accepted}");
    }
  }

  #[test]
  fn only_an_explicit_loopback_monitor_can_select_loopback_relays() {
    for monitor in ["ws://127.0.0.1:1234", "ws://[::1]", "ws://localhost"] {
      let local = DiscoveryFactory::new(Some(monitor));
      assert!(local.candidate("ws://[::1]").is_some());
      assert!(local.candidate("ws://127.0.0.1").is_some());
      assert!(local.candidate("ws://10.0.0.1").is_none());
    }
    let public = DiscoveryFactory::new(Some("wss://relay.nostr.watch"));
    let private = RelayIdentity::try_new("ws://127.0.0.1:8888").unwrap();
    assert!(public.create(&private, &PoolConfig::default()).is_err());
    let invalid = PoolConfig::default().with_connection_config(ConnectionConfig {
      event_capacity: 0,
      ..ConnectionConfig::default()
    });
    let identity = public.candidate("ws://8.8.8.8").unwrap();
    assert!(public.create(&identity, &invalid).is_err());
    assert!(public.create(&identity, &PoolConfig::default()).is_ok());
    let monitor = RelayIdentity::try_new("wss://relay.nostr.watch").unwrap();
    assert!(public.create(&monitor, &PoolConfig::default()).is_ok());
  }

  #[test]
  fn dns_answers_are_scoped_to_the_original_hostname() {
    let local: SocketAddr = "[::1]:80".parse().unwrap();
    let public: SocketAddr = "8.8.8.8:80".parse().unwrap();
    let private: SocketAddr = "[::ffff:192.168.1.1]:80".parse().unwrap();
    let factory = DiscoveryFactory::new(Some("ws://localhost"));
    for (url, expected) in [("ws://relay.org", public), ("ws://localhost", local)] {
      let destination = factory.destination(url).unwrap();
      assert_eq!(destination.port, 80);
      assert_eq!(
        destination.approved([private, local, public].into_iter()),
        [expected]
      );
    }
  }

  #[tokio::test]
  async fn a_bad_endpoint_or_no_approved_address_fails_before_the_handshake() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut target = Destination {
      host: "127.0.0.1".into(),
      port: listener.local_addr().unwrap().port(),
      local: false,
    };
    let url = Arc::<str>::from("ws://relay.org/");
    assert!(target.connect("invalid".into()).await.is_err());
    assert!(matches!(
      target.connect(url.clone()).await,
      Err(ConnectionError::Connect(message)) if message == "no permitted relay address"
    ));
    target.host.push('\0');
    assert!(target.connect(url.clone()).await.is_err());
    target.host.pop();
    target.local = true;
    let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
      tokio::join!(target.connect(url), async {
        drop(listener.accept().await.unwrap());
      })
    })
    .await
    .expect("loopback handshake did not finish");
    assert!(matches!(
      result,
      Err(ConnectionError::Connect(message)) if message.starts_with("WebSocket connection failed:")
    ));
  }
}
