//! SOCKS5 proxy support for WebSocket and relay information connections.

use crate::transport::connection::{BoxTransport, ConnectionError, TransportConnector};
use crate::transport::websocket::{ColdWebSocket, WebSocketConfig, WebSocketError};
use futures_util::future::BoxFuture;
use percent_encoding::percent_decode_str;
use std::fmt;
use std::sync::Arc;
use tokio::net::TcpStream;
use tokio_socks::tcp::Socks5Stream;
use tokio_tungstenite::tungstenite::http::Uri;
use url::Url;

#[cfg(test)]
pub(crate) mod tests;

/// Why a SOCKS5 proxy URL was rejected. Messages never include the URL,
/// because it may contain credentials.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SocksProxyError {
  /// The text is not a valid absolute URL.
  InvalidUrl,
  /// The scheme is not `socks5` or `socks5h`.
  UnsupportedScheme,
  /// The URL does not name a proxy host.
  MissingHost,
  /// The username and password must both be 1 to 255 bytes of UTF-8.
  InvalidCredentials,
}

impl fmt::Display for SocksProxyError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(match self {
      Self::InvalidUrl => "invalid SOCKS proxy URL",
      Self::UnsupportedScheme => "SOCKS proxy URL scheme must be socks5 or socks5h",
      Self::MissingHost => "SOCKS proxy URL must include a host",
      Self::InvalidCredentials => {
        "SOCKS proxy username and password must both be 1 to 255 bytes of UTF-8"
      }
    })
  }
}

impl std::error::Error for SocksProxyError {}

/// Connects through a SOCKS5 proxy such as a local Tor daemon.
///
/// Every host uses the proxy unless [`onion_only`](Self::onion_only) is set.
/// The proxy resolves hostnames, so proxied hosts are never looked up locally.
/// A failed proxy connection is an error and is never retried directly.
#[derive(Clone)]
pub struct SocksConnector {
  url: Url,
  host: String,
  port: u16,
  credentials: Option<(String, String)>,
  onion_only: bool,
}

impl SocksConnector {
  /// Parses a `socks5://` or `socks5h://` proxy URL without connecting.
  ///
  /// Both schemes resolve hostnames through the proxy. The port defaults to
  /// 1080, and credentials in the URL must be percent-encoded.
  pub fn new(url: impl AsRef<str>) -> Result<Self, SocksProxyError> {
    let mut url = Url::parse(url.as_ref()).map_err(|_| SocksProxyError::InvalidUrl)?;
    if !matches!(url.scheme(), "socks5" | "socks5h") {
      return Err(SocksProxyError::UnsupportedScheme);
    }
    let host = url
      .host_str()
      .unwrap_or_default()
      .trim_matches(['[', ']'])
      .to_owned();
    if host.is_empty() {
      return Err(SocksProxyError::MissingHost);
    }
    // Reqwest connects directly when a proxy URL is not also a valid URI, so
    // such a URL must never get past this point.
    if url.as_str().parse::<Uri>().is_err() {
      return Err(SocksProxyError::InvalidUrl);
    }
    let credentials = credentials(&url)?;
    // Reqwest resolves hostnames locally for `socks5`, but not for `socks5h`.
    let _ = url.set_scheme("socks5h");
    let port = url.port().unwrap_or(1080);
    Ok(Self {
      url,
      host,
      port,
      credentials,
      onion_only: false,
    })
  }

  /// Uses the proxy only for `.onion` hosts and connects directly to others.
  ///
  /// Relays outside Tor then see the user's IP address.
  pub fn onion_only(mut self) -> Self {
    self.onion_only = true;
    self
  }

  /// The single routing decision shared by WebSocket and HTTP connections.
  fn proxies(&self, host: &str) -> bool {
    let host = host.strip_suffix('.').unwrap_or(host);
    !self.onion_only || host.to_ascii_lowercase().ends_with(".onion")
  }

  async fn dial(
    self,
    endpoint: Arc<str>,
    config: WebSocketConfig,
  ) -> Result<BoxTransport, WebSocketError> {
    let spec = ColdWebSocket::with_config(endpoint.clone(), config)?;
    let url =
      Url::parse(&endpoint).map_err(|error| WebSocketError::InvalidEndpoint(error.to_string()))?;
    let host = url.host_str().unwrap_or_default();
    if !self.proxies(host) {
      return spec.connect().await;
    }
    let tcp = TcpStream::connect((self.host.as_str(), self.port))
      .await
      .map_err(proxy_error)?;
    let target = (
      host.trim_matches(['[', ']']),
      url.port_or_known_default().unwrap_or_default(),
    );
    let stream = match &self.credentials {
      Some((username, password)) => {
        Socks5Stream::connect_with_password_and_socket(tcp, target, username, password).await
      }
      None => Socks5Stream::connect_with_socket(tcp, target).await,
    }
    .map_err(proxy_error)?;
    spec.handshake(stream.into_inner()).await
  }
}

fn proxy_error(error: impl fmt::Display) -> WebSocketError {
  WebSocketError::Connect(format!("SOCKS proxy: {error}"))
}

fn credentials(url: &Url) -> Result<Option<(String, String)>, SocksProxyError> {
  if url.username().is_empty() && url.password().is_none() {
    return Ok(None);
  }
  let decode = |value: &str| {
    percent_decode_str(value)
      .decode_utf8()
      .ok()
      .filter(|value| (1..=255).contains(&value.len()))
      .map(|value| value.into_owned())
  };
  decode(url.username())
    .zip(decode(url.password().unwrap_or_default()))
    .map(Some)
    .ok_or(SocksProxyError::InvalidCredentials)
}

impl fmt::Debug for SocksConnector {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("SocksConnector")
      .field("host", &self.host)
      .field("port", &self.port)
      .field("authenticated", &self.credentials.is_some())
      .field("onion_only", &self.onion_only)
      .finish()
  }
}

impl TransportConnector for SocksConnector {
  fn connect(&self, url: Arc<str>) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>> {
    self.connect_with_config(url, WebSocketConfig::default())
  }

  fn connect_with_config(
    &self,
    url: Arc<str>,
    config: WebSocketConfig,
  ) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>> {
    let dial = self.clone().dial(url, config);
    Box::pin(async move {
      dial
        .await
        .map_err(|error| ConnectionError::Connect(error.to_string()))
    })
  }

  fn http_client(&self) -> Result<reqwest::ClientBuilder, ConnectionError> {
    let connector = self.clone();
    // Reqwest asks again for every redirect, so each hop follows the same rule.
    let proxy = reqwest::Proxy::custom(move |url| {
      connector
        .proxies(url.host_str().unwrap_or_default())
        .then(|| connector.url.clone())
    });
    Ok(reqwest::Client::builder().proxy(proxy))
  }
}
