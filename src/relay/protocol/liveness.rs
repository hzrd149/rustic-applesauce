use super::{
  BoxStream, ClientMessage, Filter, ManagedSocket, Nip01Codec, Relay, RelayEvent, RelayMessage,
  RelayOptions, TypedRelaySocket, next_subscription_id, state::unix_ms,
};
use crate::transport::connection::{
  ConnectionConfig, ConnectionError, ManagedSocketSetupError, SocketDriver,
  managed_socket_with_connector,
};
use async_stream::stream;
use futures_util::StreamExt;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("Connection to {url} failed: {cause}")]
pub struct RelayConnectionError {
  pub url: String,
  #[source]
  pub cause: ConnectionError,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RelayConnectionClosedError {
  pub url: String,
  pub code: u16,
  pub reason: String,
  pub was_clean: bool,
}

impl RelayConnectionClosedError {
  pub(super) fn from_cause(url: &str, cause: Option<&ConnectionError>, retry: bool) -> Self {
    let (code, reason) = match cause {
      Some(ConnectionError::RemoteClose { code, reason }) => (*code, reason.clone()),
      Some(error) => (1006, error.to_string()),
      None => (if retry { 1006 } else { 1000 }, String::new()),
    };
    Self {
      url: url.to_owned(),
      code,
      reason,
      was_clean: !retry,
    }
  }
}

impl fmt::Display for RelayConnectionClosedError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    if self.reason.is_empty() {
      write!(f, "Connection to {} closed ({})", self.url, self.code)
    } else {
      write!(
        f,
        "Connection to {} closed ({}: {})",
        self.url, self.code, self.reason
      )
    }
  }
}

impl std::error::Error for RelayConnectionClosedError {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RelayConnectionEvent {
  Open,
  Closing,
  Close(RelayConnectionClosedError),
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RelayReconnectTimer {
  #[default]
  Exponential,
  Fixed(Duration),
}

impl RelayReconnectTimer {
  pub fn delay(&self, attempts: u32) -> Duration {
    match self {
      Self::Exponential => {
        Duration::from_secs_f64(1.5_f64.powi(attempts.min(15) as i32).min(300.0))
      }
      Self::Fixed(delay) => *delay,
    }
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RelayUnresponsive {
  pub url: String,
  pub last_message_at: u64,
  pub now: u64,
  pub attempts: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnresponsiveAction {
  Reconnect,
  Close,
  Ignore,
}

pub type UnresponsiveHandler = Arc<dyn Fn(RelayUnresponsive) -> UnresponsiveAction + Send + Sync>;

impl Relay<Nip01Codec<ManagedSocket>> {
  pub fn websocket(
    url: impl Into<Arc<str>>,
    options: RelayOptions,
  ) -> Result<(Self, SocketDriver), ManagedSocketSetupError> {
    let mut config = ConnectionConfig {
      idle_timeout: options.keep_alive,
      ..Default::default()
    };
    if let Some(timeout) = options.connect_timeout {
      config.connect_timeout = timeout;
    }
    let (socket, driver) = managed_socket_with_connector(url, config, options.transport())?;
    Ok((Self::with_options(Nip01Codec::new(socket), options), driver))
  }
}

struct Ping<S: TypedRelaySocket> {
  socket: S,
  id: String,
}

impl<S: TypedRelaySocket> Drop for Ping<S> {
  fn drop(&mut self) {
    let _ = self.socket.close_req(self.id.clone());
  }
}

impl<S: TypedRelaySocket> Relay<S> {
  pub fn create_reconnect_timer() -> RelayReconnectTimer {
    RelayReconnectTimer::default()
  }

  pub fn set_on_unresponsive(&self, handler: Option<UnresponsiveHandler>) {
    *self.runtime.on_unresponsive.lock() = handler;
  }

  pub fn error(&self) -> Option<RelayConnectionError> {
    self.runtime.current(|s| s.error.clone())
  }

  fn unresponsive(&self) {
    let status = self.current_status();
    let handler = self.runtime.on_unresponsive.lock().clone();
    let action = handler.map_or(UnresponsiveAction::Reconnect, |handler| {
      handler(RelayUnresponsive {
        url: status.url,
        last_message_at: status.last_message_at,
        now: unix_ms(),
        attempts: status.attempts,
      })
    });
    if action == UnresponsiveAction::Ignore {
      return;
    }
    self.runtime.change_status(|s| {
      s.error = Some(RelayConnectionError {
        url: self.url().to_owned(),
        cause: ConnectionError::Read(format!(
          "Relay ping timeout after {:?}",
          self.options().ping_timeout
        )),
      });
      true
    });
    if action == UnresponsiveAction::Close {
      self.close();
    } else {
      self.socket.reconnect();
    }
  }

  async fn ping_while_active(&self) {
    // All active subscriptions compete for one ownership guard. Cancelling
    // the owner passes responsibility to the next active subscription.
    let _owner = self.runtime.ping_owner.lock().await;
    let frequency = self.options().ping_frequency.max(Duration::from_millis(1));
    while !self.runtime.current(|s| s.closed) {
      tokio::time::sleep(frequency).await;
      if !self.runtime.current(|s| {
        s.status.connected && s.last_frame.is_none_or(|last| last.elapsed() >= frequency)
      }) {
        continue;
      }
      let id = format!("ping:{}", next_subscription_id());
      let mut messages = self.passive_messages();
      let request = ClientMessage::Req {
        id: id.clone(),
        filters: vec![Filter {
          ids: Some(vec!["a".repeat(64)]),
          limit: Some(0),
          ..Default::default()
        }],
      };
      if self.send(request).await.is_err() {
        continue;
      }
      let _ping = Ping {
        socket: self.socket.clone(),
        id: id.clone(),
      };
      let response = async {
        while let Some(Ok(message)) = messages.next().await {
          if matches!(message, RelayMessage::Eose { id: ref received } | RelayMessage::Closed { id: ref received, .. } if received == &id)
          {
            break;
          }
        }
      };
      if tokio::time::timeout(self.options().ping_timeout, response)
        .await
        .is_err()
      {
        self.unresponsive();
      }
    }
  }

  pub(super) fn monitor(
    &self,
    mut events: BoxStream<RelayEvent<S::ParentEvent>>,
  ) -> BoxStream<RelayEvent<S::ParentEvent>> {
    if !self.options().enable_ping {
      return events;
    }
    let relay = self.clone();
    Box::pin(stream! {
      let pings = relay.ping_while_active();
      tokio::pin!(pings);
      loop {
        tokio::select! {
          _ = &mut pings => return,
          event = events.next() => match event {
            Some(event) => yield event,
            None => return,
          }
        }
      }
    })
  }
}
