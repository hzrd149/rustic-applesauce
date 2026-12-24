use super::log::{ConnectionLog, RelayLog};
use super::{
  AuthRequirement, BoxStream, Event, Filter, ParentSignal, Relay, RelayClientError,
  RelayConnectionClosedError, RelayConnectionError, RelayConnectionEvent, RelayEvent, RelayMessage,
  RelayPublishResponse, RelayReconnectTimer, RetryPolicy, StreamError, TypedRelaySocket,
  UnresponsiveHandler,
};
use crate::relay::support::{AUTH_LOG_TEXT_LIMIT, truncate_for_log};
use crate::rx::{BehaviorSubject, Observer, Termination};
use crate::transport::{
  ConnectionError, SocksConnector, TokioWebSocketConnector, TransportConnector,
};
use async_stream::stream;
use futures_util::StreamExt;
use futures_util::task::{ArcWake, waker_ref};
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt;
use std::sync::{Arc, Weak};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{Mutex as AsyncMutex, Notify, broadcast, watch};
use tokio::time::Instant;
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::wrappers::errors::BroadcastStreamRecvError;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RelayStatus {
  pub url: String,
  pub connected: bool,
  pub ready: bool,
  pub authenticated: bool,
  pub authenticated_as: Option<String>,
  pub authenticated_pubkeys: Vec<String>,
  pub authentications: BTreeMap<String, RelayAuthState>,
  pub challenge: Option<String>,
  pub last_message_at: u64,
  pub attempts: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RelayAuthState {
  pub event: Event,
  pub response: Option<RelayPublishResponse>,
}

/// A shared transport connector for new relays. Clones compare equal.
#[derive(Clone)]
pub struct RelayConnector(Arc<dyn TransportConnector>);

impl RelayConnector {
  pub fn new(connector: impl TransportConnector) -> Self {
    Self(Arc::new(connector))
  }

  pub(super) fn http_client(&self) -> Result<reqwest::ClientBuilder, ConnectionError> {
    self.0.http_client()
  }
}

impl fmt::Debug for RelayConnector {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    // Connectors may hold proxy credentials.
    f.write_str("RelayConnector(..)")
  }
}

impl PartialEq for RelayConnector {
  fn eq(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.0, &other.0)
  }
}

impl Eq for RelayConnector {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RelayOptions {
  /// Opens the relay's WebSocket and configures its NIP-11 requests. `None`
  /// connects directly.
  ///
  /// This is applied when [`Relay::websocket`] or
  /// [`WebSocketRelayFactory`](crate::relay::WebSocketRelayFactory) creates the
  /// socket. Other [`RelayFactory`](crate::relay::RelayFactory) types must apply
  /// it through [`transport`](Self::transport), and [`Relay::with_runtime_options`] cannot change the
  /// connector of an existing socket.
  pub connector: Option<RelayConnector>,
  /// Maximum duration of one connection attempt. `None` keeps the
  /// [`ConnectionConfig`](crate::transport::ConnectionConfig) value.
  pub connect_timeout: Option<Duration>,
  pub keep_alive: Duration,
  pub enable_ping: bool,
  pub ping_frequency: Duration,
  pub ping_timeout: Duration,
  pub reconnect_timer: RelayReconnectTimer,
  pub information_cache_ms: u64,
  pub notice_limit: usize,
  pub count_timeout: Duration,
  pub event_timeout: Duration,
  pub publish_timeout: Duration,
  pub subscription_reconnect: RetryPolicy,
  pub request_reconnect: RetryPolicy,
  pub publish_retry: RetryPolicy,
}

impl Default for RelayOptions {
  fn default() -> Self {
    Self {
      connector: None,
      connect_timeout: None,
      keep_alive: Duration::from_secs(30),
      enable_ping: false,
      ping_frequency: Duration::from_secs(29),
      ping_timeout: Duration::from_secs(20),
      reconnect_timer: RelayReconnectTimer::default(),
      information_cache_ms: super::DEFAULT_INFORMATION_CACHE_MS,
      notice_limit: 100,
      count_timeout: Duration::from_secs(10),
      event_timeout: Duration::from_secs(10),
      publish_timeout: Duration::from_secs(30),
      subscription_reconnect: RetryPolicy::default(),
      request_reconnect: RetryPolicy::default(),
      publish_retry: RetryPolicy::default(),
    }
  }
}

impl RelayOptions {
  /// Routes the WebSocket and NIP-11 requests through a SOCKS5 proxy.
  ///
  /// This also raises the timeouts to suit Tor: 60 seconds to connect and for
  /// event and count replies, and 90 seconds for a whole publish. Change the
  /// fields afterwards to override them.
  ///
  /// ```
  /// use rustic_applesauce::relay::RelayOptions;
  /// use rustic_applesauce::transport::SocksConnector;
  ///
  /// let tor = SocksConnector::new("socks5h://127.0.0.1:9050")?;
  /// let options = RelayOptions::default().with_socks_proxy(tor);
  /// # Ok::<(), rustic_applesauce::transport::SocksProxyError>(())
  /// ```
  pub fn with_socks_proxy(mut self, proxy: SocksConnector) -> Self {
    self.connector = Some(RelayConnector::new(proxy));
    self.connect_timeout = Some(Duration::from_secs(60));
    // Operation deadlines include the time spent opening the connection.
    self.event_timeout = Duration::from_secs(60);
    self.count_timeout = Duration::from_secs(60);
    self.publish_timeout = Duration::from_secs(90);
    self
  }

  /// Returns the configured connector, or the direct connector without one.
  ///
  /// Custom [`RelayFactory`](crate::relay::RelayFactory) types can pass this to
  /// [`managed_socket_with_connector`](crate::transport::managed_socket_with_connector).
  pub fn transport(&self) -> Arc<dyn TransportConnector> {
    match &self.connector {
      Some(connector) => connector.0.clone(),
      None => Arc::new(TokioWebSocketConnector),
    }
  }
}

#[derive(Default)]
pub(super) struct Snapshot {
  pub status: RelayStatus,
  pub reqs: BTreeMap<String, Vec<Filter>>,
  pub notices: VecDeque<String>,
  pub notice_revision: u64,
  pub challenge_revision: u64,
  pub closed: bool,
  pub connection: Arc<()>,
  pub latest: Option<RelayAuthState>,
  pub latest_attempt: Option<Arc<()>>,
  pub attempts: HashMap<String, Arc<()>>,
  pub auth_order: Vec<String>,
  pub last_frame: Option<Instant>,
  pub error: Option<RelayConnectionError>,
  pub ready_after: Option<Instant>,
  pub clean_disconnect: bool,
}

impl Snapshot {
  fn clear_peer_state(&mut self) {
    self.connection = Arc::new(());
    self.status.authenticated = false;
    self.status.authenticated_pubkeys.clear();
    self.status.authentications.clear();
    self.status.authenticated_as = None;
    self.status.challenge = None;
    self.last_frame = None;
    self.notices.clear();
    self.latest = None;
    self.latest_attempt = None;
    self.attempts.clear();
    self.auth_order.clear();
  }

  fn reset(&mut self, closed: bool) {
    self.clear_peer_state();
    self.status.connected = false;
    self.status.ready = !closed;
    self.ready_after = None;
    self.clean_disconnect = false;
    self.closed = closed;
    self.reqs.clear();
  }

  pub(super) fn missing(&self, requirement: &AuthRequirement) -> Option<Vec<String>> {
    match requirement {
      AuthRequirement::Pubkeys(keys) => Some(
        keys
          .iter()
          .filter(|key| !self.status.authenticated_pubkeys.contains(key))
          .cloned()
          .collect(),
      ),
      _ => None,
    }
  }

  pub(super) fn satisfies(&self, requirement: &AuthRequirement) -> bool {
    match requirement {
      AuthRequirement::Any => self.status.authenticated,
      AuthRequirement::Disabled => true,
      AuthRequirement::Pubkeys(keys) => keys
        .iter()
        .all(|key| self.status.authenticated_pubkeys.contains(key)),
    }
  }
}

enum Observation {
  Opened,
  Disconnected {
    retry: bool,
    cause: Option<crate::transport::connection::ConnectionError>,
  },
  Message(RelayMessage),
  Lagged(StreamError),
  Ignore,
}

type ObservationCursor = Mutex<BoxStream<Observation>>;

impl Observation {
  fn from_event<P: ParentSignal>(event: RelayEvent<P>) -> Self {
    match event {
      RelayEvent::Message(message) => Self::Message(message),
      RelayEvent::Parent(parent) if parent.opened() => Self::Opened,
      RelayEvent::Parent(parent) if parent.terminal() => Self::Disconnected {
        retry: parent.reconnectable(),
        cause: parent.connection_failure(),
      },
      RelayEvent::Parent(parent) => parent.stream_error().map_or(Self::Ignore, Self::Lagged),
      RelayEvent::DecodeError(_) => Self::Ignore,
    }
  }
}

#[derive(Default)]
struct Wake(Notify);

#[derive(Default)]
struct Notifications {
  log: Option<ConnectionLog>,
  requests_cleared: bool,
}

impl ArcWake for Wake {
  fn wake_by_ref(arc_self: &Arc<Self>) {
    arc_self.0.notify_waiters();
  }
}

pub(super) struct RelayRuntime {
  pub url: String,
  pub log: RelayLog,
  pub information: tokio::sync::OnceCell<Option<super::RelayInformation>>,
  pub information_cache: Mutex<Option<Arc<dyn super::RelayInformationCache>>>,
  pub options: RelayOptions,
  pub state: watch::Sender<Snapshot>,
  pub status_changed: BehaviorSubject<()>,
  pub reqs_changed: BehaviorSubject<()>,
  // One passive, demand-free transport cursor, shared by every clone. An
  // active operation or a status/message subscriber drives the same cursor.
  // This avoids duplicate notifications and never spawns a hidden task.
  passive: Option<ObservationCursor>,
  active: Mutex<Weak<ObservationCursor>>,
  wake: Arc<Wake>,
  messages: broadcast::Sender<Result<RelayMessage, StreamError>>,
  lifecycle: broadcast::Sender<Result<RelayConnectionEvent, StreamError>>,
  pub ping_owner: AsyncMutex<()>,
  pub on_unresponsive: Mutex<Option<UnresponsiveHandler>>,
  auth_turns: Mutex<HashMap<String, Weak<AsyncMutex<()>>>>,
}

impl RelayRuntime {
  pub(super) fn new<S: TypedRelaySocket>(
    socket: &S,
    url: String,
    options: RelayOptions,
    information_cache: Option<Arc<dyn super::RelayInformationCache>>,
  ) -> Arc<Self> {
    let mut snapshot = Snapshot::default();
    snapshot.status.url = url.clone();
    snapshot.status.ready = true;
    Arc::new(Self {
      log: RelayLog::new(crate::logger::logger(), &url),
      url,
      information: Default::default(),
      information_cache: Mutex::new(information_cache),
      options,
      state: watch::channel(snapshot).0,
      status_changed: BehaviorSubject::shared(()),
      reqs_changed: BehaviorSubject::shared(()),
      passive: socket.observe_relay().map(|stream| {
        let observations: BoxStream<_> = Box::pin(stream.map(Observation::from_event).fuse());
        Mutex::new(observations)
      }),
      active: Mutex::default(),
      wake: Arc::new(Wake::default()),
      messages: broadcast::channel(256).0,
      lifecycle: broadcast::channel(64).0,
      ping_owner: AsyncMutex::new(()),
      on_unresponsive: Mutex::default(),
      auth_turns: Mutex::default(),
    })
  }

  pub(super) fn turn(&self, id: &str) -> Arc<AsyncMutex<()>> {
    let mut turns = self.auth_turns.lock();
    turns.retain(|_, slot| slot.strong_count() > 0);
    if let Some(turn) = turns.get(id).and_then(Weak::upgrade) {
      return turn;
    }
    let turn = Arc::new(AsyncMutex::new(()));
    turns.insert(id.to_owned(), Arc::downgrade(&turn));
    turn
  }

  fn active_observer<S: TypedRelaySocket>(&self, socket: &S) -> Option<Arc<ObservationCursor>> {
    if self.passive.is_some() {
      return None;
    }
    let mut slot = self.active.lock();
    if let Some(cursor) = slot.upgrade() {
      return Some(cursor);
    }
    let incoming = socket.observe_while_active()?;
    let observer: BoxStream<_> = Box::pin(incoming.map(Observation::from_event).fuse());
    let cursor = Arc::new(Mutex::new(observer));
    *slot = Arc::downgrade(&cursor);
    Some(cursor)
  }

  pub(super) fn change_status(&self, update: impl FnOnce(&mut Snapshot) -> bool) {
    if self.state.send_if_modified(update) {
      let _ = self.status_changed.clone().on_next(());
    }
  }

  pub(super) fn update_req(&self, id: &str, filters: Option<Vec<Filter>>) {
    let updated = self.state.send_if_modified(|s| {
      if let Some(filters) = filters {
        s.reqs.insert(id.to_owned(), filters);
        true
      } else {
        s.reqs.remove(id).is_some()
      }
    });
    if updated {
      let _ = self.reqs_changed.clone().on_next(());
    }
  }

  fn dispatch(&self, notifications: Notifications) {
    let _ = self.status_changed.clone().on_next(());
    if notifications.requests_cleared {
      let _ = self.reqs_changed.clone().on_next(());
    }
    if let Some(line) = notifications.log {
      self.log.connection(line);
    }
  }

  fn record(&self, event: Observation) -> Notifications {
    if self.state.borrow().closed {
      return Notifications::default();
    }
    let mut requests_cleared = false;
    let log = match &event {
      Observation::Opened => Some(ConnectionLog::Open),
      Observation::Disconnected { .. } => {
        let state = self.state.borrow();
        Some(ConnectionLog::Close {
          accepted: state.status.authenticated_pubkeys.len(),
          challenge: state.status.challenge.is_some(),
        })
      }
      Observation::Message(RelayMessage::Auth(challenge)) if self.log.auth.enabled() => Some(
        ConnectionLog::Challenge(truncate_for_log(challenge, AUTH_LOG_TEXT_LIMIT)),
      ),
      _ => None,
    };
    match event {
      Observation::Opened => {
        self.state.send_modify(|s| {
          // A replacement may open without a separate close notification.
          // Keep the live request registry, but forget the prior peer.
          if s.status.connected {
            s.clear_peer_state();
          }
          s.status.connected = true;
          s.clean_disconnect = false;
          s.status.attempts = 0;
          s.status.ready = true;
          s.ready_after = None;
          s.error = None;
        });
        let _ = self.lifecycle.send(Ok(RelayConnectionEvent::Open));
      }
      Observation::Disconnected { retry, cause } => {
        let close = RelayConnectionClosedError::from_cause(&self.url, cause.as_ref(), retry);
        let changed = self.state.send_if_modified(|s| {
          // A socket error and the subsequent close describe the same
          // failure while its reconnect timer is still pending.
          if retry && s.ready_after.is_some_and(|time| time > Instant::now()) {
            return false;
          }
          requests_cleared = !s.reqs.is_empty();
          s.reset(false);
          s.clean_disconnect = !retry;
          if retry {
            s.status.attempts = s.status.attempts.saturating_add(1);
            let delay = self.options.reconnect_timer.delay(s.status.attempts);
            if !delay.is_zero() {
              s.status.ready = false;
              s.ready_after = Instant::now().checked_add(delay);
            }
            s.error = cause.map(|cause| RelayConnectionError {
              url: self.url.clone(),
              cause,
            });
          }
          true
        });
        if changed {
          let _ = self.lifecycle.send(Ok(RelayConnectionEvent::Close(close)));
        }
      }
      Observation::Lagged(error) => {
        // The missing segment may have contained a disconnect. Never reuse
        // old authentication credentials after losing transport continuity.
        self.state.send_modify(|s| {
          requests_cleared = !s.reqs.is_empty();
          s.reset(false);
        });
        let _ = self.lifecycle.send(Err(error.clone()));
        let _ = self.messages.send(Err(error));
      }
      Observation::Message(message) => {
        let now = unix_ms();
        self.state.send_if_modified(|s| {
          s.last_frame = Some(Instant::now());
          let changed = !s.status.connected || s.status.last_message_at != now;
          s.status.last_message_at = now;
          s.status.connected = true;
          s.clean_disconnect = false;
          match &message {
            RelayMessage::Notice(notice) if self.options.notice_limit > 0 => {
              if s.notices.len() == self.options.notice_limit {
                s.notices.pop_front();
              }
              s.notices.push_back(notice.clone());
              s.notice_revision = s.notice_revision.wrapping_add(1);
              true
            }
            RelayMessage::Auth(challenge) => {
              s.status.challenge = Some(challenge.clone());
              s.challenge_revision = s.challenge_revision.wrapping_add(1);
              true
            }
            _ => changed,
          }
        });
        let _ = self.messages.send(Ok(message));
      }
      Observation::Ignore => {}
    }
    Notifications {
      log,
      requests_cleared,
    }
  }

  pub(super) fn refresh(&self) {
    let active = self
      .passive
      .is_none()
      .then(|| self.active.lock().upgrade())
      .flatten();
    if let Some(passive) = self.passive.as_ref().or(active.as_deref()) {
      let mut stream = passive.lock();
      let waker = waker_ref(&self.wake);
      let mut cx = Context::from_waker(&waker);
      while let Poll::Ready(Some(observation)) = stream.as_mut().poll_next(&mut cx) {
        let next = self.record(observation);
        // Callbacks can read the relay during delivery. Never invoke them
        // with the passive transport cursor or the state write lock held.
        parking_lot::MutexGuard::unlocked(&mut stream, || self.dispatch(next));
      }
    }
    if self.state.borrow().ready_after.is_some() {
      self.change_status(|s| {
        if s.ready_after.is_some_and(|time| Instant::now() >= time) {
          s.ready_after = None;
          s.status.ready = true;
          return true;
        }
        false
      });
    }
  }

  pub(super) fn current<T>(&self, read: impl FnOnce(&Snapshot) -> T) -> T {
    self.refresh();
    read(&self.state.borrow())
  }

  pub(super) fn changes<T, F>(self: &Arc<Self>, read: F) -> BoxStream<T>
  where
    T: Clone + PartialEq + Send + 'static,
    F: Fn(&Snapshot) -> T + Send + 'static,
  {
    let runtime = self.clone();
    let mut changes = self.state.subscribe();
    Box::pin(stream! {
      let mut last = None;
      loop {
        // Register before draining. An incoming frame between the drain and
        // awaiting either channel must still wake this subscriber.
        let wake = runtime.wake.0.notified();
        tokio::pin!(wake);
        wake.as_mut().enable();
        runtime.refresh();
        let (current, closed, ready_after) = {
          let snapshot = changes.borrow_and_update();
          (read(&snapshot), snapshot.closed, snapshot.ready_after)
        };
        if last.as_ref() != Some(&current) {
          last = Some(current.clone());
          yield current;
        }
        if closed {
          return;
        }
        tokio::select! {
          _ = wake => {},
          _ = changes.changed() => {},
          _ = super::completion::alarm(ready_after) => {},
        }
      }
    })
  }

  fn notifications<T: Clone + Send + 'static>(
    self: &Arc<Self>,
    channel: &broadcast::Sender<Result<T, StreamError>>,
  ) -> BoxStream<Result<T, StreamError>> {
    self.refresh();
    let mut input = BroadcastStream::new(channel.subscribe());
    let mut state = self.state.subscribe();
    let runtime = self.clone();
    Box::pin(stream! {
      loop {
        let wake = runtime.wake.0.notified();
        tokio::pin!(wake);
        wake.as_mut().enable();
        runtime.refresh();
        let closed = state.borrow_and_update().closed;
        tokio::select! {
          biased;
          Some(message) = input.next() => yield match message {
            Ok(value) => value,
            Err(BroadcastStreamRecvError::Lagged(missed)) => Err(StreamError::Lagged { missed }),
          },
          _ = std::future::ready(()), if closed => return,
          _ = wake => {},
          _ = state.changed() => {},
        }
      }
    })
  }

  pub(super) async fn wait_ready<P>(self: &Arc<Self>) -> Result<(), RelayClientError<P>> {
    let mut ready = self.changes(|s| s.status.ready);
    while let Some(value) = ready.next().await {
      if value {
        return Ok(());
      }
    }
    Err(RelayClientError::Cancelled)
  }

  pub(super) fn close(&self) {
    let mut requests_cleared = false;
    let closed = self.state.send_if_modified(|s| {
      if s.closed {
        return false;
      }
      let _ = self.lifecycle.send(Ok(RelayConnectionEvent::Closing));
      if s.status.connected {
        let close = RelayConnectionClosedError::from_cause(&self.url, None, false);
        let _ = self.lifecycle.send(Ok(RelayConnectionEvent::Close(close)));
      }
      requests_cleared = !s.reqs.is_empty();
      s.reset(true);
      true
    });
    if closed {
      let mut status = self.status_changed.clone();
      let _ = status.on_next(());
      status.on_termination(Termination::Completed);
      let mut changes = self.reqs_changed.clone();
      if requests_cleared {
        let _ = changes.on_next(());
      }
      changes.on_termination(Termination::Completed);
    }
  }
}

pub(super) fn unix_ms() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .unwrap_or_default()
    .as_millis() as u64
}

impl<S: TypedRelaySocket> Relay<S> {
  pub(in crate::relay) async fn wait_ready(&self) -> Result<(), RelayClientError<S::ParentEvent>> {
    self.runtime.wait_ready().await
  }

  pub fn with_options(socket: S, options: RelayOptions) -> Self {
    let runtime = RelayRuntime::new(&socket, socket.relay_url().to_owned(), options, None);
    Self {
      socket,
      runtime,
      group_entry: Default::default(),
      config: Default::default(),
    }
  }

  pub fn with_runtime_options(mut self, options: RelayOptions) -> Self {
    let cache = self.runtime.information_cache.lock().clone();
    self.runtime = RelayRuntime::new(&self.socket, self.url().to_owned(), options, cache);
    self.group_entry = Default::default();
    self
  }

  pub fn with_url(mut self, url: impl Into<String>) -> Self {
    let url = url.into();
    if url != self.runtime.url {
      let cache = self.runtime.information_cache.lock().clone();
      self.runtime = RelayRuntime::new(&self.socket, url, self.runtime.options.clone(), cache);
      self.group_entry = Default::default();
    }
    self
  }

  pub fn url(&self) -> &str {
    &self.runtime.url
  }

  pub fn options(&self) -> &RelayOptions {
    &self.runtime.options
  }

  pub fn status(&self) -> BoxStream<RelayStatus> {
    self.runtime.changes(|s| s.status.clone())
  }

  pub fn current_status(&self) -> RelayStatus {
    self.runtime.current(|s| s.status.clone())
  }

  pub fn ready(&self) -> bool {
    self.runtime.current(|s| s.status.ready)
  }

  pub fn set_ready(&self, ready: bool) {
    self.runtime.change_status(|s| {
      let changed = !s.closed && s.status.ready != ready;
      if changed {
        s.status.ready = ready;
        s.ready_after = None;
      }
      changed
    });
  }

  pub fn connected(&self) -> bool {
    self.runtime.current(|s| s.status.connected)
  }

  pub fn challenge(&self) -> Option<String> {
    self.runtime.current(|s| s.status.challenge.clone())
  }

  pub fn notices(&self) -> Vec<String> {
    self
      .runtime
      .current(|s| s.notices.iter().cloned().collect())
  }

  pub fn reqs(&self) -> BTreeMap<String, Vec<Filter>> {
    self.runtime.current(|s| s.reqs.clone())
  }

  pub fn authenticated(&self) -> bool {
    self.runtime.current(|s| s.status.authenticated)
  }

  pub fn auth_satisfied(&self, requirement: &AuthRequirement) -> bool {
    self.runtime.current(|s| s.satisfies(requirement))
  }

  pub fn authentications(&self) -> BTreeMap<String, RelayAuthState> {
    self.runtime.current(|s| s.status.authentications.clone())
  }

  pub fn authentication(&self) -> Option<Event> {
    self
      .runtime
      .current(|s| s.latest.as_ref().map(|a| a.event.clone()))
  }

  pub fn authentication_response(&self) -> Option<RelayPublishResponse> {
    self
      .runtime
      .current(|s| s.latest.as_ref().and_then(|a| a.response.clone()))
  }

  pub fn authenticated_as(&self) -> Option<String> {
    self.runtime.current(|s| s.status.authenticated_as.clone())
  }

  pub fn authenticated_pubkeys(&self) -> Vec<String> {
    self
      .runtime
      .current(|s| s.status.authenticated_pubkeys.clone())
  }

  pub fn is_authenticated(&self, pubkey: &str) -> bool {
    self.runtime.current(|s| {
      s.status
        .authenticated_pubkeys
        .iter()
        .any(|key| key == pubkey)
    })
  }

  pub fn is_authenticated_for(&self, pubkeys: &[String]) -> bool {
    self.runtime.current(|s| {
      pubkeys
        .iter()
        .all(|key| s.status.authenticated_pubkeys.contains(key))
    })
  }

  pub fn last_message_at(&self) -> u64 {
    self.runtime.current(|s| s.status.last_message_at)
  }

  pub fn passive_messages(&self) -> BoxStream<Result<RelayMessage, StreamError>> {
    self.runtime.notifications(&self.runtime.messages)
  }

  pub fn connection_events(&self) -> BoxStream<Result<RelayConnectionEvent, StreamError>> {
    self.runtime.notifications(&self.runtime.lifecycle)
  }

  pub fn observed_events(&self) -> BoxStream<RelayEvent<S::ParentEvent>> {
    let runtime = self.runtime.clone();
    let events = self.socket.relay_events();
    let active = runtime.active_observer(&self.socket);
    self.monitor(Box::pin(events.inspect(move |event| {
      if runtime.passive.is_some() || active.is_some() {
        runtime.refresh();
      } else {
        runtime.dispatch(runtime.record(Observation::from_event(event.clone())));
      }
    })))
  }

  pub fn close(&self) {
    self.shutdown();
  }
}
