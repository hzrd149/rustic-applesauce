use super::*;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use tokio::time::{Instant, timeout};

const NO_PROTOCOL: KehtoError = KehtoError::Invalid("No available DM protocol");
const CHANGED: KehtoError = KehtoError::Invalid("Account changed or DM service closed");
const COMPONENT: &AsciiSet = &NON_ALPHANUMERIC
  .remove(b'-')
  .remove(b'_')
  .remove(b'.')
  .remove(b'!')
  .remove(b'~')
  .remove(b'*')
  .remove(b'\'')
  .remove(b'(')
  .remove(b')');
fn encode(id: &str) -> String {
  utf8_percent_encode(id, COMPONENT).to_string()
}

fn participants(keys: impl IntoIterator<Item = String>) -> Vec<String> {
  keys
    .into_iter()
    .collect::<BTreeSet<_>>()
    .into_iter()
    .collect()
}

fn direct(keys: Vec<String>) -> String {
  let kind = if keys.len() > 2 { "group" } else { "direct" };
  format!("{kind}:{}", keys.join(","))
}

fn native(protocol: &str, conversation: &DmProtocolConversation) -> String {
  let kind = match conversation.kind {
    DmConversationKind::Direct => "direct",
    DmConversationKind::Group => "group",
  };
  format!("{kind}:{}:{}", encode(protocol), encode(&conversation.id))
}

fn parse_native(id: Option<&str>) -> KehtoResult<Option<(String, String)>> {
  let Some((kind, rest)) = id.and_then(|id| id.split_once(':')) else {
    return Ok(None);
  };
  let Some((protocol, id)) = rest
    .split_once(':')
    .filter(|(p, _)| !p.is_empty() && matches!(kind, "direct" | "group"))
  else {
    return Ok(None);
  };
  let decode = |s: &str| {
    percent_decode_str(s)
      .decode_utf8()
      .map(|s| s.into_owned())
      .map_err(failed)
  };
  Ok(Some((decode(protocol)?, decode(id)?)))
}

#[derive(Clone, Debug)]
pub struct DmProtocolFailure {
  pub protocol: String,
  pub operation: &'static str,
  pub error: KehtoError,
}

type FailureHook = Arc<dyn Fn(DmProtocolFailure) + Send + Sync>;

#[derive(Clone)]
pub struct KehtoDmOptions {
  pub protocols: Vec<DmProtocolAdapter>,
  pub route_send: DmSendRouter,
  pub routing_timeout: Duration,
  pub operation_timeout: Duration,
  pub history_max_age: Duration,
  pub history_wait: Duration,
  pub retry_delay: Duration,
  pub on_protocol_error: Option<FailureHook>,
  pub get_window_id: Option<Arc<dyn Fn() -> Option<String> + Send + Sync>>,
  pub capacity: Capacity,
}

impl Default for KehtoDmOptions {
  fn default() -> Self {
    Self {
      protocols: Vec::new(),
      route_send: default_dm_router(),
      routing_timeout: Duration::from_secs(4),
      operation_timeout: Duration::from_secs(120),
      history_max_age: Duration::from_secs(30),
      history_wait: Duration::from_secs(1),
      retry_delay: Duration::from_secs(1),
      on_protocol_error: None,
      get_window_id: None,
      capacity: Capacity::new(1024).expect("positive event capacity"),
    }
  }
}

#[derive(Clone)]
pub struct DmServiceOptions {
  pub adapter: MultiProtocolDmAdapter,
}

pub fn create_dm_options(config: KehtoDmOptions) -> KehtoResult<DmServiceOptions> {
  Ok(DmServiceOptions {
    adapter: create_multi_protocol_dm_adapter(config)?,
  })
}

#[derive(Clone)]
struct Stored {
  message: DmMessage,
  participants: Vec<String>,
  routing: DmRoutingMessage,
}

#[derive(Default)]
struct History {
  messages: IndexMap<String, Stored>,
  loaded_at: Option<Instant>,
  loading: Option<watch::Receiver<Option<KehtoResult<()>>>>,
}

struct ActiveProtocol {
  id: String,
  session: DmSession,
  retired: ApprovalSignal,
  history: Mutex<History>,
}

impl ActiveProtocol {
  fn store(&self, message: DmProtocolMessage) -> KehtoResult<DmMessage> {
    let owner = self.session.owner_pubkey();
    if !message.participants.iter().any(|key| key == owner) {
      return Err(KehtoError::Invalid("DM message excludes its owner"));
    }
    let participants = participants(message.participants);
    let id = encode(&message.id);
    let (conversation_id, id) = match &message.conversation {
      Some(group) => (
        native(&self.id, group),
        format!("{}:{id}", encode(&group.id)),
      ),
      None => (direct(participants.clone()), id),
    };
    let routing = DmRoutingMessage {
      protocol: self.id.clone(),
      id: message.id,
      sender_pubkey: message.sender_pubkey.clone(),
      created_at: message.created_at,
    };
    let message = DmMessage {
      id: format!("{}:{id}", encode(&self.id)),
      conversation_id,
      sender_pubkey: message.sender_pubkey,
      created_at: message.created_at,
      status: message.status,
      content: message.content,
    };
    self.history.lock().messages.insert(
      message.id.clone(),
      Stored {
        message: message.clone(),
        participants,
        routing,
      },
    );
    Ok(message)
  }

  fn report(&self, hook: &Option<FailureHook>, operation: &'static str, error: KehtoError) {
    if let Some(hook) = hook {
      let failure = DmProtocolFailure {
        protocol: self.id.clone(),
        operation,
        error,
      };
      // A diagnostic callback must not tear down the other receivers in a merged feed.
      let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| hook(failure)));
    }
  }

  async fn history(
    self: &Arc<Self>,
    config: &KehtoDmOptions,
    window_id: Option<String>,
  ) -> KehtoResult<()> {
    let mut receiver = {
      let mut history = self.history.lock();
      // A stopped runtime can drop a load before it writes a result. Its
      // current readers observe closure, and later readers may start a new load.
      if let Some(active) = &history.loading
        && active.has_changed().is_ok()
      {
        active.clone()
      } else if history
        .loaded_at
        .is_some_and(|time| time.elapsed() < config.history_max_age)
      {
        return Ok(());
      } else {
        // Readers have independent deadlines. A short wait must not cancel another page's load.
        let (done, receiver) = watch::channel(None);
        history.loading = Some(receiver.clone());
        let this = self.clone();
        let capacity = config.capacity;
        let deadline = config.operation_timeout;
        tokio::spawn(async move {
          let signal = this.retired.child_token();
          let _cancel = signal.clone().drop_guard();
          let read = async {
            let source = this.session.messages(DmReadContext {
              history: true,
              operation: DmOperationContext {
                window_id,
                signal: signal.clone(),
              },
            });
            let mut messages = rx::try_bounded(source, capacity);
            while let Some(message) = messages.next().await {
              this.store(message.map_err(KehtoError::from)?)?;
            }
            Ok(())
          };
          let result = tokio::select! {
            biased;
            _=signal.cancelled()=>Err(CHANGED),
            result=timeout(deadline,read)=>result.unwrap_or(Err(KehtoError::Timeout)),
          };
          let mut history = this.history.lock();
          history.loading = None;
          if result.is_ok() {
            history.loaded_at = Some(Instant::now());
          }
          done.send_replace(Some(result));
        });
        receiver
      }
    };
    match timeout(config.history_wait, receiver.wait_for(Option::is_some)).await {
      Err(_) => Ok(()),
      Ok(result) => result
        .map_err(|_| KehtoError::Closed)?
        .clone()
        .unwrap_or(Err(KehtoError::Closed)),
    }
  }
}

struct Sessions {
  active: Vec<Option<Arc<ActiveProtocol>>>,
  changed: ApprovalSignal,
}

struct State {
  config: KehtoDmOptions,
  sessions: Mutex<Sessions>,
  live: Mutex<HashMap<String, ApprovalSignal>>,
  next: AtomicU64,
  closed: ApprovalSignal,
  closing: AtomicBool,
}

#[derive(Clone)]
pub struct MultiProtocolDmAdapter(Arc<State>);

pub fn create_multi_protocol_dm_adapter(
  config: KehtoDmOptions,
) -> KehtoResult<MultiProtocolDmAdapter> {
  let mut ids = HashSet::new();
  for protocol in &config.protocols {
    if protocol.id.is_empty() || !ids.insert(&protocol.id) {
      return Err(KehtoError::Invalid(
        "DM protocol ids must be nonempty and unique",
      ));
    }
  }
  let sessions = Sessions {
    active: vec![None; config.protocols.len()],
    changed: ApprovalSignal::new(),
  };
  Ok(MultiProtocolDmAdapter(Arc::new(State {
    config,
    sessions: Mutex::new(sessions),
    live: Default::default(),
    next: AtomicU64::new(1),
    closed: ApprovalSignal::new(),
    closing: AtomicBool::new(false),
  })))
}

impl State {
  fn replace(&self, index: usize, next: Option<DmSession>) {
    let mut sessions = self.sessions.lock();
    if self.closed.is_cancelled() {
      return;
    }
    let current = &mut sessions.active[index];
    if match (current.as_ref(), next.as_ref()) {
      (Some(a), Some(b)) => Arc::ptr_eq(&a.session, b),
      (None, None) => true,
      _ => false,
    } {
      return;
    }
    let retired = current.take();
    *current = next.map(|session| {
      Arc::new(ActiveProtocol {
        id: self.config.protocols[index].id.clone(),
        session,
        retired: self.closed.child_token(),
        history: Default::default(),
      })
    });
    let previous = std::mem::take(&mut sessions.changed);
    drop(sessions);
    previous.cancel();
    if let Some(retired) = retired {
      retired.retired.cancel();
    }
  }

  fn close(&self) {
    if self.closing.swap(true, Ordering::AcqRel) {
      return;
    }
    self.closed.cancel();
    self.sessions.lock().changed.cancel();
    let subscriptions = std::mem::take(&mut *self.live.lock());
    for signal in subscriptions.into_values() {
      signal.cancel();
    }
    for protocol in &self.config.protocols {
      protocol.close();
    }
  }
}
impl Drop for State {
  fn drop(&mut self) {
    self.close();
  }
}

struct Snapshot {
  _subscriptions: Vec<rx::Subscription>,
  protocols: Vec<Arc<ActiveProtocol>>,
  context: DmOperationContext,
}

impl Drop for Snapshot {
  fn drop(&mut self) {
    self.context.signal.cancel();
  }
}

impl Snapshot {
  async fn run<T>(&self, work: impl Future<Output = KehtoResult<T>>) -> KehtoResult<T> {
    tokio::select! {
      biased;
      _=self.context.signal.cancelled()=>Err(CHANGED),
      result=work=>if self.context.signal.is_cancelled(){Err(CHANGED)}else{result},
    }
  }

  fn latest(&self, id: &str, incoming: bool) -> Option<DmRoutingMessage> {
    let mut latest: Option<DmRoutingMessage> = None;
    for protocol in &self.protocols {
      let history = protocol.history.lock();
      for stored in history
        .messages
        .values()
        .filter(|item| item.message.conversation_id == id)
      {
        let item = &stored.routing;
        if incoming && item.sender_pubkey == protocol.session.owner_pubkey() {
          continue;
        }
        if latest
          .as_ref()
          .is_none_or(|old| (item.created_at, &item.id) > (old.created_at, &old.id))
        {
          latest = Some(item.clone());
        }
      }
    }
    latest
  }
}

fn page<T>(items: Vec<T>, query: &DmQuery, default_limit: usize) -> (Vec<T>, Option<String>) {
  let offset = query
    .cursor
    .as_deref()
    .and_then(|value| value.parse::<usize>().ok())
    .unwrap_or_default();
  let end = offset.saturating_add(query.limit.unwrap_or(default_limit));
  let cursor = (end < items.len()).then(|| end.to_string());
  (
    items.into_iter().skip(offset).take(end - offset).collect(),
    cursor,
  )
}

impl MultiProtocolDmAdapter {
  fn window_id(&self) -> Option<String> {
    self.0.config.get_window_id.as_ref().and_then(|get| get())
  }

  async fn snapshot(&self, window_id: Option<String>) -> KehtoResult<Snapshot> {
    let state = &self.0;
    if state.closed.is_cancelled() {
      return Err(KehtoError::Closed);
    }
    // A snapshot owns its listeners, including while waiting for the first value.
    // Timeouts and cancelled futures release them without invalidating other readers.
    let (observed, mut initialized) = watch::channel(HashSet::new());
    let subscriptions = state
      .config
      .protocols
      .iter()
      .enumerate()
      .map(|(index, protocol)| {
        let observer = Arc::downgrade(state);
        let observed = observed.clone();
        protocol.session.clone().subscribe_with_callback(
          move |session| {
            if let Some(state) = observer.upgrade() {
              state.replace(index, session);
              observed.send_if_modified(|indices| indices.insert(index));
            }
          },
          drop,
        )
      })
      .collect();
    tokio::select! {
      biased;
      _=state.closed.cancelled()=>return Err(KehtoError::Closed),
      _=timeout(state.config.routing_timeout,initialized.wait_for(|indices|indices.len()==state.config.protocols.len()))=>{}
    }
    let slots = state.sessions.lock();
    let loaded = initialized.borrow();
    let protocols: Vec<_> = slots
      .active
      .iter()
      .enumerate()
      .filter(|(index, _)| loaded.contains(index))
      .filter_map(|(_, entry)| entry.clone())
      .collect();
    if let Some(first) = protocols.first()
      && protocols
        .iter()
        .any(|entry| entry.session.owner_pubkey() != first.session.owner_pubkey())
    {
      return Err(KehtoError::Invalid(
        "DM protocols must share the same owner identity",
      ));
    }
    Ok(Snapshot {
      _subscriptions: subscriptions,
      protocols,
      context: DmOperationContext {
        window_id,
        signal: slots.changed.child_token(),
      },
    })
  }

  async fn history(&self, window_id: Option<String>) -> KehtoResult<Vec<Stored>> {
    let snapshot = self.snapshot(window_id).await?;
    let config = &self.0.config;
    snapshot
      .run(async {
        let loaded = join_all(
          snapshot
            .protocols
            .iter()
            .map(|protocol| protocol.history(config, snapshot.context.window_id.clone())),
        )
        .await;
        let mut errors = Vec::new();
        let mut messages = Vec::new();
        for (protocol, result) in snapshot.protocols.iter().zip(loaded) {
          if let Err(error) = result {
            protocol.report(&config.on_protocol_error, "history", error.clone());
            errors.push(error);
          }
          messages.extend(protocol.history.lock().messages.values().cloned());
        }
        if errors.len() == snapshot.protocols.len()
          && let Some(error) = errors.into_iter().next()
        {
          return Err(error);
        }
        Ok(messages)
      })
      .await
  }

  pub async fn conversations_for(
    &self,
    query: DmQuery,
    window_id: Option<String>,
  ) -> KehtoResult<DmConversations> {
    let mut entries: IndexMap<String, DmConversation> = IndexMap::new();
    for stored in self.history(window_id).await? {
      let message = stored.message;
      let id = message.conversation_id;
      let entry = entries.entry(id.clone()).or_insert_with(|| DmConversation {
        kind: if id.starts_with("group:") {
          DmConversationKind::Group
        } else {
          DmConversationKind::Direct
        },
        id,
        participants: vec![],
        unread: 0,
        updated_at: 0,
      });
      entry.participants = stored
        .participants
        .into_iter()
        .map(|pubkey| DmParticipant { pubkey })
        .collect();
      entry.updated_at = entry.updated_at.max(message.created_at);
      if message.status == DmMessageStatus::Received {
        entry.unread += 1;
      }
    }
    let mut conversations: Vec<_> = entries.into_values().collect();
    conversations.sort_by_key(|item| std::cmp::Reverse(item.updated_at));
    let (conversations, cursor) = page(conversations, &query, 50);
    Ok(DmConversations {
      conversations,
      cursor,
    })
  }

  pub async fn messages_for(
    &self,
    query: DmQuery,
    window_id: Option<String>,
  ) -> KehtoResult<DmMessages> {
    let mut messages: Vec<_> = self
      .history(window_id)
      .await?
      .into_iter()
      .map(|stored| stored.message)
      .filter(|message| Some(&message.conversation_id) == query.conversation_id.as_ref())
      .collect();
    messages.sort_by_key(|item| item.created_at);
    let (messages, cursor) = page(messages, &query, 100);
    Ok(DmMessages { messages, cursor })
  }

  pub async fn send_for(
    &self,
    mut request: DmSendRequest,
    window_id: Option<String>,
  ) -> KehtoResult<DmMessage> {
    let snapshot = self.snapshot(window_id).await?;
    let owner = snapshot
      .protocols
      .first()
      .ok_or(NO_PROTOCOL)?
      .session
      .owner_pubkey();
    request.recipients = request
      .recipients
      .into_iter()
      .collect::<IndexSet<_>>()
      .into_iter()
      .collect();
    if request.recipients.is_empty() {
      return Err(KehtoError::Invalid("Invalid recipients"));
    }
    let conversation = direct(participants(
      request.recipients.iter().cloned().chain([owner.to_owned()]),
    ));
    let native_id = parse_native(request.conversation_id.as_deref())?;
    if let Some((id, _)) = &native_id {
      if !snapshot.protocols.iter().any(|entry| entry.id == *id) {
        return Err(KehtoError::Invalid(
          "Conversation belongs to an unavailable DM protocol",
        ));
      }
    } else if request
      .conversation_id
      .as_ref()
      .is_some_and(|id| !id.is_empty() && id != &conversation)
    {
      return Err(KehtoError::Invalid(
        "Conversation does not match recipients",
      ));
    }
    let config = &self.0.config;
    let context = &snapshot.context;
    let mut translated = request.clone();
    translated.conversation_id = native_id.as_ref().map(|(_, id)| id.clone());
    let work = async {
      let discoveries = join_all(snapshot.protocols.iter().map(|protocol| async {
        let candidate = if native_id.as_ref().is_some_and(|(id, _)| id != &protocol.id) {
          DmProtocolAvailability::default()
        } else {
          timeout(
            config.routing_timeout,
            protocol.session.discover(&translated, context),
          )
          .await
          .ok()
          .and_then(Result::ok)
          .unwrap_or_default()
        };
        (protocol.id.clone(), candidate)
      }))
      .await;
      let history_id = request.conversation_id.as_deref().unwrap_or(&conversation);
      let routing = DmRoutingContext {
        request: request.clone(),
        owner_pubkey: owner.into(),
        protocols: discoveries.into_iter().collect(),
        last_message: snapshot.latest(history_id, false),
        last_incoming_message: snapshot.latest(history_id, true),
        signal: context.signal.clone(),
      };
      let selected = timeout(config.routing_timeout, (config.route_send)(routing.clone()))
        .await
        .map_err(|_| KehtoError::Timeout)??;
      let protocol = snapshot
        .protocols
        .iter()
        .find(|entry| entry.id == selected)
        .filter(|_| {
          routing
            .protocols
            .get(&selected)
            .is_some_and(|candidate| candidate.can_send)
        })
        .ok_or_else(|| KehtoError::Failure(format!("Ineligible DM protocol: {selected}")))?;
      let prepared = protocol.session.prepare_send(&translated, context).await?;
      let validate = |message: &DmProtocolMessage| {
        let actual = if let Some(group) = &message.conversation {
          native(&selected, group)
        } else {
          direct(participants(message.participants.clone()))
        };
        if context.signal.is_cancelled() {
          return Err(CHANGED);
        }
        if request
          .conversation_id
          .as_ref()
          .is_some_and(|id| !id.is_empty() && id != &actual)
        {
          return Err(KehtoError::Invalid(
            "Prepared message does not match conversation",
          ));
        }
        if message.conversation.is_none() && actual != conversation {
          return Err(KehtoError::Invalid(
            "Prepared message does not match recipients",
          ));
        }
        Ok(())
      };
      if let Some(preview) = &prepared.message {
        validate(preview)?;
      }
      if context.signal.is_cancelled() {
        return Err(CHANGED);
      }
      let message = prepared.publish().await?;
      validate(&message)?;
      protocol.store(message)
    };
    snapshot
      .run(async {
        timeout(config.operation_timeout, work)
          .await
          .unwrap_or(Err(KehtoError::Timeout))
      })
      .await
  }

  pub async fn subscribe_for(
    &self,
    query: DmQuery,
    receive: DmReceiver,
    window_id: Option<String>,
  ) -> KehtoResult<String> {
    self
      .subscribe_scoped(query, window_id, move |_| receive)
      .await
  }

  pub(super) async fn subscribe_scoped(
    &self,
    query: DmQuery,
    window_id: Option<String>,
    register: impl FnOnce(&str) -> DmReceiver,
  ) -> KehtoResult<String> {
    let snapshot = self.snapshot(window_id).await?;
    if snapshot.protocols.is_empty() {
      return Err(NO_PROTOCOL);
    }
    let id = format!("dm-{}", self.0.next.fetch_add(1, Ordering::Relaxed));
    {
      let mut live = self.0.live.lock();
      if live.len() >= self.0.config.capacity.get() {
        return Err(KehtoError::Saturated);
      }
      live.insert(id.clone(), snapshot.context.signal.clone());
    }
    let receive = register(&id);
    self.start_live(id.clone(), snapshot, query, receive);
    Ok(id)
  }

  fn start_live(
    &self,
    registration: String,
    snapshot: Snapshot,
    query: DmQuery,
    receive: DmReceiver,
  ) {
    let signal = snapshot.context.signal.clone();
    // The host can reject delivery of the registration acknowledgement.
    // In that case release the receiver now and never start its readers.
    if signal.is_cancelled() {
      self.0.live.lock().remove(&registration);
      return;
    }
    let capacity = self.0.config.capacity;
    let retry = self.0.config.retry_delay;
    let hook = self.0.config.on_protocol_error.clone();
    let state = Arc::downgrade(&self.0);
    // Attach every hot source before returning its subscription ID. Timers
    // and message delivery stay in the cancellable worker.
    let mut streams = futures_util::stream::SelectAll::new();
    for protocol in &snapshot.protocols {
      let protocol = protocol.clone();
      let context = DmReadContext {
        history: false,
        operation: snapshot.context.clone(),
      };
      let hook = hook.clone();
      streams.push(rx::primed(async_stream::stream! {
        loop {
          let input=protocol.session.messages(context.clone());
          let mut messages=rx::try_bounded(input,capacity);
          loop {
            let Some(next)=messages.next().await else{return;};
            match next.map_err(KehtoError::from).and_then(|item|protocol.store(item)) {
              Ok(message)=>yield message,
              Err(error)=>{
                protocol.report(&hook,"subscribe",error);
                break;
              }
            }
          }
          drop(messages);
          tokio::time::sleep(retry).await;
        }
      }));
    }
    tokio::spawn(async move {
      let _lifetime = snapshot;
      let mut seen = lru::LruCache::new(
        std::num::NonZeroUsize::new(capacity.get()).expect("validated capacity"),
      );
      loop {
        let item = tokio::select! {
          biased;
          _=signal.cancelled()=>break,
          item=streams.next()=>item,
        };
        let Some(message) = item else {
          break;
        };
        if query
          .conversation_id
          .as_ref()
          .is_some_and(|id| !id.is_empty() && *id != message.conversation_id)
        {
          continue;
        }
        if seen.put(message.id.clone(), message.clone()).as_ref() != Some(&message)
          && std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| receive(message))).is_err()
        {
          // A failed consumer must still release the stream and its subscription ID.
          break;
        }
      }
      if let Some(state) = state.upgrade() {
        state.live.lock().remove(&registration);
      }
    });
  }
}

#[async_trait]
impl DmAdapter for MultiProtocolDmAdapter {
  async fn status(&self) -> KehtoResult<DmStatus> {
    if self.0.closed.is_cancelled() {
      return Ok(DmStatus::default());
    }
    let snapshot = self.snapshot(self.window_id()).await?;
    let available = !snapshot.protocols.is_empty();
    Ok(DmStatus {
      available,
      owner_pubkey: snapshot
        .protocols
        .first()
        .map(|active| active.session.owner_pubkey().into()),
      implementations: snapshot
        .protocols
        .iter()
        .map(|entry| entry.id.clone())
        .collect(),
      capabilities: if available {
        ["send", "receive", "subscribe", "history"]
          .into_iter()
          .map(String::from)
          .collect()
      } else {
        vec![]
      },
    })
  }
  async fn conversations(&self, query: DmQuery) -> KehtoResult<DmConversations> {
    self.conversations_for(query, self.window_id()).await
  }
  async fn messages(&self, query: DmQuery) -> KehtoResult<DmMessages> {
    self.messages_for(query, self.window_id()).await
  }
  async fn send(&self, request: DmSendRequest) -> KehtoResult<DmMessage> {
    self.send_for(request, self.window_id()).await
  }
  async fn subscribe(&self, query: DmQuery, receive: DmReceiver) -> KehtoResult<String> {
    self.subscribe_for(query, receive, self.window_id()).await
  }
  fn unsubscribe(&self, id: &str) {
    if let Some(signal) = self.0.live.lock().remove(id) {
      signal.cancel();
    }
  }
  fn close(&self) {
    self.0.close();
  }
}
