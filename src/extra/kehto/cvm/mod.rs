use super::*;
use crate::signers::{PrivateKeySigner, verify_event};
use indexmap::IndexSet;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{
  Weak,
  atomic::{AtomicU64, Ordering},
};
use tokio::sync::{OnceCell, broadcast};
use url::Url;

mod progress;
use progress::{Progress, ProgressAction};

const DISPOSED: KehtoError = KehtoError::Invalid("CVM transport disposed");
const SESSION_CLOSED: KehtoError = KehtoError::Invalid("session closed");
const RELAY_TIMEOUT: KehtoError = KehtoError::Invalid("relay timeout");

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct KehtoCvmOptions {
  pub default_relays: Vec<String>,
  pub timeout_ms: Option<u64>,
  pub client_info: Option<Value>,
  pub stream_idle_timeout_ms: Option<u64>,
  pub stream_probe_timeout_ms: Option<u64>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct CvmServer {
  pub pubkey: String,
  pub relays: Vec<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub name: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub description: Option<String>,
  #[serde(skip_serializing_if = "Vec::is_empty")]
  pub capabilities: Vec<String>,
  pub payment_required: bool,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct CvmDiscoverQuery {
  pub relays: Vec<String>,
  pub limit: Option<usize>,
  pub search: Option<String>,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct CvmRequestOptions {
  pub timeout_ms: Option<u64>,
  pub initialize: bool,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct CvmEvent {
  pub server: CvmServer,
  pub message: Value,
}

pub(super) fn validated_timeout(ms: Option<u64>) -> KehtoResult<Duration> {
  let ms = ms.unwrap_or(30_000);
  if !(1..=300_000).contains(&ms) {
    return Err(KehtoError::Invalid("invalid CVM timeoutMs"));
  }
  Ok(Duration::from_millis(ms))
}

fn canonical_relay(input: &str) -> KehtoResult<String> {
  let url = Url::parse(input).map_err(|_| KehtoError::Invalid("invalid relay"))?;
  if !matches!(url.scheme(), "ws" | "wss")
    || !url.username().is_empty()
    || url.password().is_some()
    || url.path() != "/"
    || url.query().is_some()
    || url.fragment().is_some()
  {
    return Err(KehtoError::Invalid("invalid relay"));
  }
  Ok(url.origin().ascii_serialization())
}

#[derive(Clone)]
pub struct KehtoCvmTransport(Arc<Transport>);

pub struct CvmServiceOptions {
  pub transport: KehtoCvmTransport,
}

struct Transport {
  context: KehtoContext,
  options: KehtoCvmOptions,
  signer: Arc<dyn Signer>,
  owner: String,
  verify: TransportVerifier,
  sessions: Mutex<HashMap<String, Arc<Session>>>,
  notifications: broadcast::Sender<CvmEvent>,
  disposed: ApprovalSignal,
  sequence: AtomicU64,
  transfers: Arc<tokio::sync::Semaphore>,
}

struct Session {
  server: CvmServer,
  initialized: OnceCell<()>,
  pending: Mutex<HashMap<String, Pending>>,
  responses: broadcast::Sender<Value>,
  closed: ApprovalSignal,
  failure: Arc<Mutex<Option<KehtoError>>>,
}

impl Drop for Session {
  fn drop(&mut self) {
    self.closed.cancel();
  }
}

struct Pending {
  original: Value,
  token: Option<Value>,
}

struct RequestLease<'a> {
  session: &'a Session,
  correlation: String,
}

impl Drop for RequestLease<'_> {
  fn drop(&mut self) {
    self.session.pending.lock().remove(&self.correlation);
  }
}

pub type TransportVerifier = Arc<dyn Fn(&Event) -> bool + Send + Sync>;

pub fn create_cvm_transport(
  context: &KehtoContext,
  options: KehtoCvmOptions,
) -> KehtoResult<KehtoCvmTransport> {
  validated_timeout(options.timeout_ms)?;
  Ok(standalone_transport(context, options))
}

fn standalone_transport(context: &KehtoContext, options: KehtoCvmOptions) -> KehtoCvmTransport {
  let signer = Arc::new(PrivateKeySigner::new());
  authenticated_transport(
    context,
    options,
    signer.public_key(),
    signer,
    Arc::new(verify_event),
  )
}

pub(super) fn authenticated_transport(
  context: &KehtoContext,
  options: KehtoCvmOptions,
  owner: String,
  signer: Arc<dyn Signer>,
  verify: TransportVerifier,
) -> KehtoCvmTransport {
  KehtoCvmTransport(Arc::new(Transport {
    context: context.clone(),
    options,
    signer,
    owner,
    verify,
    sessions: Default::default(),
    notifications: broadcast::channel(context.capacity.get()).0,
    disposed: ApprovalSignal::new(),
    sequence: AtomicU64::new(0),
    transfers: Arc::new(tokio::sync::Semaphore::new(8)),
  }))
}

pub fn create_cvm_options(
  context: &KehtoContext,
  options: KehtoCvmOptions,
) -> KehtoResult<CvmServiceOptions> {
  Ok(CvmServiceOptions {
    transport: create_cvm_transport(context, options)?,
  })
}

async fn read_envelope(signer: &dyn Signer, key: &str, server: &str, wire: Event) -> Option<Value> {
  if signer.get_public_key().await.ok()? != key {
    return None;
  }
  let plaintext = signer
    .nip44_decrypt(&wire.pubkey, &wire.content)
    .await
    .ok()?;
  if signer.get_public_key().await.ok()? != key {
    return None;
  }
  let inner: Event = serde_json::from_str(&plaintext).ok()?;
  if inner.kind != 25910
    || inner.pubkey != server
    || !verify_event(&inner)
    || !tags(&inner, "p").any(|recipient| recipient == key)
  {
    return None;
  }
  serde_json::from_str(&inner.content).ok()
}

async fn seal_event(recipient: &str, signed: &Event) -> Result<Event, SignerError> {
  let sender = PrivateKeySigner::new();
  let mut draft = crate::factory::blank_event_template(21059);
  draft.tags.push(vec!["p".into(), recipient.to_owned()]);
  draft.content = sender
    .nip44_encrypt(
      recipient,
      &serde_json::to_string(signed).expect("an event is JSON"),
    )
    .await?;
  sender.sign_event(draft).await
}

fn typed_progress(message: &Value) -> bool {
  message["method"] == "notifications/progress"
    && matches!(
      message["params"]["cvm"]["type"].as_str(),
      Some("oversized-transfer" | "open-stream")
    )
}

impl Session {
  fn create(transport: &Transport, key: String, relays: Vec<String>) -> Arc<Self> {
    let session = Arc::new(Self {
      server: CvmServer {
        pubkey: key.clone(),
        relays: relays.clone(),
        ..Default::default()
      },
      initialized: OnceCell::new(),
      pending: Default::default(),
      responses: broadcast::channel(transport.context.capacity.get()).0,
      closed: transport.disposed.child_token(),
      failure: Arc::default(),
    });
    let signer = transport.signer.clone();
    let mut filter = Filter {
      kinds: Some(vec![1059, 21059]),
      ..Default::default()
    };
    let owner = transport.owner.clone();
    let verify = transport.verify.clone();
    filter.tags.insert("#p".into(), vec![owner.clone()]);
    let store = transport.context.event_store.clone();
    let mut cached = rx::primed(rx::bounded(
      store.filters(std::slice::from_ref(&filter), false),
      transport.context.capacity,
    ));
    let mut live = rx::primed(rx::try_bounded(
      transport.context.pool.req(relays, vec![filter.clone()]),
      transport.context.capacity,
    ));
    let notifications = transport.notifications.clone();
    let weak = Arc::downgrade(&session);
    let closed = session.closed.clone();
    let failure = session.failure.clone();
    // The session owns this subscription. Its last handle releases the task even without explicit close.
    tokio::spawn(async move {
      let mut seen = lru::LruCache::new(std::num::NonZeroUsize::new(512).expect("positive bound"));
      let mut listening = true;
      loop {
        let incoming = tokio::select! {
          biased;
          _=closed.cancelled()=>break,
          Some(result)=cached.next()=>result.map(|event|(event,None)).map_err(KehtoError::from),
          network=live.next(),if listening=>match network {
            Some(Ok(RelayMessage::Event{event,from}))=>Ok((event,Some(from))),
            Some(Ok(_))=>continue,
            Some(Err(error))=>Err(error.into()),
            None=>{listening=false;continue;}
          },
        };
        let (wire, from) = match incoming {
          Ok(item) => item,
          Err(error) => {
            *failure.lock() = Some(error);
            closed.cancel();
            break;
          }
        };
        // A forged copy must not hide a later verified event with the same id.
        if !filter.matches(&wire) || seen.contains(&wire.id) || !verify(&wire) {
          continue;
        }
        seen.put(wire.id.clone(), ());
        if let Some(from) = from {
          store.add_from(wire.clone(), &from);
        }
        if let Some(message) = read_envelope(signer.as_ref(), &owner, &key, wire).await
          && let Some(session) = weak.upgrade()
        {
          session.route(message, &notifications);
        }
      }
    });
    session
  }

  fn route(&self, message: Value, notifications: &broadcast::Sender<CvmEvent>) {
    if typed_progress(&message)
      || message["id"]
        .as_str()
        .is_some_and(|id| self.pending.lock().contains_key(id))
    {
      let _ = self.responses.send(message);
    } else if message.get("method").is_some() {
      let _ = notifications.send(CvmEvent {
        server: self.server.clone(),
        message,
      });
    }
  }
}

async fn next_response(inbound: &mut broadcast::Receiver<Value>) -> KehtoResult<Value> {
  inbound.recv().await.map_err(|error| match error {
    broadcast::error::RecvError::Lagged(n) => KehtoError::Lagged(n),
    broadcast::error::RecvError::Closed => SESSION_CLOSED,
  })
}

impl KehtoCvmTransport {
  fn ensure_active(&self) -> KehtoResult<()> {
    if self.0.disposed.is_cancelled() {
      return Err(DISPOSED);
    }
    Ok(())
  }

  fn relays(&self, hints: &[String]) -> KehtoResult<Vec<String>> {
    let relays = if hints.is_empty() {
      &self.0.options.default_relays
    } else {
      hints
    };
    Ok(
      relays
        .iter()
        .map(|s| canonical_relay(s))
        .collect::<KehtoResult<IndexSet<_>>>()?
        .into_iter()
        .collect(),
    )
  }

  pub fn plan_discover(&self, query: &CvmDiscoverQuery) -> KehtoResult<Vec<String>> {
    self.relays(&query.relays)
  }
  pub fn plan_request(&self, server: &CvmServer) -> KehtoResult<Vec<String>> {
    let relays = self.relays(&server.relays)?;
    if relays.is_empty() {
      return Err(KehtoError::Invalid("server not found"));
    }
    Ok(relays)
  }

  pub async fn discover(
    &self,
    query: &CvmDiscoverQuery,
    signal: &ApprovalSignal,
  ) -> KehtoResult<Vec<CvmServer>> {
    self.ensure_active()?;
    let relays = self.plan_discover(query)?;
    if relays.is_empty() {
      return Ok(vec![]);
    }
    let limit = query.limit.filter(|n| *n > 0);
    let filter = Filter {
      kinds: Some(vec![11316, 11317]),
      limit: Some(limit.map(|n| n.saturating_mul(4)).unwrap_or(100)),
      ..Default::default()
    };
    let options = QueryThroughStoreOptions {
      signal: signal.clone(),
      timeout: Some(self.0.context.timeout.min(Duration::from_secs(6))),
      ..Default::default()
    };
    let events = tokio::select! {
      biased;
      _=self.0.disposed.cancelled()=>return Err(DISPOSED),
      result=query_through_store(&self.0.context,relays.clone(),vec![filter],&options)=>result?,
    };
    let search = query
      .search
      .as_ref()
      .map(|text| text.to_lowercase())
      .unwrap_or_default();
    let tools: HashMap<_, _> = events
      .iter()
      .filter(|e| e.kind == 11317)
      .map(|e| (&e.pubkey, e))
      .collect();
    Ok(
      events
        .iter()
        .filter(|e| e.kind == 11316)
        .filter_map(|event| {
          let name = tag(event, "name").unwrap_or_default();
          let about = tag(event, "about").unwrap_or_default();
          if !format!("{name} {about}").to_lowercase().contains(&search) {
            return None;
          }
          let capabilities = tools
            .get(&event.pubkey)
            .into_iter()
            .flat_map(|e| e.tags.iter())
            .filter(|t| t.first().is_some_and(|name| name == "i"))
            .filter_map(|t| t.get(2).cloned())
            .collect();
          Some(CvmServer {
            pubkey: event.pubkey.clone(),
            relays: relays.clone(),
            name: (!name.is_empty()).then(|| name.into()),
            description: (!about.is_empty()).then(|| about.into()),
            capabilities,
            payment_required: false,
          })
        })
        .take(limit.unwrap_or(usize::MAX))
        .collect(),
    )
  }

  fn session(&self, server: &CvmServer) -> KehtoResult<Arc<Session>> {
    let mut sessions = self.0.sessions.lock();
    self.ensure_active()?;
    if let Some(session) = sessions.get(&server.pubkey) {
      if !session.closed.is_cancelled() {
        return Ok(session.clone());
      }
      sessions.remove(&server.pubkey);
    }
    if sessions.len() >= self.0.context.capacity.get() {
      return Err(KehtoError::Saturated);
    }
    if !helpers::is_hex_key(&server.pubkey) {
      return Err(KehtoError::Invalid("invalid server key"));
    }
    let relays = self.plan_request(server)?;
    let session = Session::create(&self.0, server.pubkey.clone(), relays);
    sessions.insert(server.pubkey.clone(), session.clone());
    Ok(session)
  }

  async fn send(
    &self,
    session: &Session,
    message: &Value,
    signal: &ApprovalSignal,
  ) -> KehtoResult<()> {
    let recipient = &session.server.pubkey;
    let mut inner = crate::factory::blank_event_template(25910);
    inner.content = message.to_string();
    inner.tags = vec![vec!["p".into(), recipient.clone()]];
    for capability in [
      "support_encryption",
      "support_encryption_ephemeral",
      "support_oversized_transfer",
      "support_open_stream",
    ] {
      inner.tags.push(vec![capability.into()]);
    }
    if self.0.signer.get_public_key().await? != self.0.owner {
      return Err(KehtoError::IdentityChanged);
    }
    let signed = self.0.signer.sign_event(inner.clone()).await?;
    if self.0.signer.get_public_key().await? != self.0.owner
      || signed.pubkey != self.0.owner
      || signed.kind != inner.kind
      || signed.created_at != inner.created_at
      || signed.tags != inner.tags
      || signed.content != inner.content
      || !(self.0.verify)(&signed)
    {
      return Err(KehtoError::Invalid("signer changed the account event"));
    }
    let event = seal_event(recipient, &signed).await?;
    if !(self.0.verify)(&event) {
      return Err(KehtoError::Invalid("invalid transport event"));
    }
    let responses = approved(
      signal,
      self
        .0
        .context
        .pool
        .publish(session.server.relays.clone(), event.clone()),
    )
    .await?;
    super::pool::require_acceptance(responses)?;
    self.0.context.event_store.add(event);
    Ok(())
  }

  async fn correlated(
    &self,
    session: &Session,
    mut message: Value,
    signal: &ApprovalSignal,
  ) -> KehtoResult<Value> {
    let correlation = format!(
      "cvm-{}-{:016x}",
      self.0.sequence.fetch_add(1, Ordering::Relaxed),
      rand::random::<u64>()
    );
    let original = message["id"].clone();
    if !original.is_string() && !original.is_number() {
      return Err(KehtoError::Invalid("invalid MCP request id"));
    }
    message["id"] = json!(correlation);
    let mut token = message["params"]["_meta"]["progressToken"].clone();
    if !token.is_string() && !token.is_number() {
      token = Value::Null;
    }
    if message["method"] == "tools/call" {
      if !message["params"].is_object() {
        message["params"] = json!({});
      }
      if !message["params"]["_meta"].is_object() {
        message["params"]["_meta"] = json!({});
      }
      if token.is_null() {
        token = json!(correlation);
      }
      message["params"]["_meta"]["progressToken"] = token.clone();
    }
    let token = (!token.is_null()).then_some(token);
    {
      let mut pending = session.pending.lock();
      if pending.len() >= self.0.context.capacity.get() {
        return Err(KehtoError::Saturated);
      }
      if token.is_some() && pending.values().any(|entry| entry.token == token) {
        return Err(KehtoError::Invalid("duplicate progress token"));
      }
      pending.insert(
        correlation.clone(),
        Pending {
          original: original.clone(),
          token: token.clone(),
        },
      );
    }
    let _lease = RequestLease {
      session,
      correlation: correlation.clone(),
    };
    let mut inbound = session.responses.subscribe();
    self.send(session, &message, signal).await?;
    let mut progress = Progress::new(&self.0.options, token, self.0.transfers.clone());
    loop {
      let message = tokio::select! {
        biased;
        response=next_response(&mut inbound)=>response?,
        _=progress.tick()=>Value::Null,
      };
      for action in progress.process(message) {
        match action {
          ProgressAction::Publish(control) => self.send(session, &control, signal).await?,
          ProgressAction::Event(message) => {
            let _ = self.0.notifications.send(CvmEvent {
              server: session.server.clone(),
              message,
            });
          }
          ProgressAction::Response(mut response) if response["id"] == correlation => {
            response["id"] = original;
            return Ok(response);
          }
          ProgressAction::Response(_) => {}
        }
      }
    }
  }

  async fn execute(
    &self,
    server: &CvmServer,
    message: Value,
    options: &CvmRequestOptions,
    signal: &ApprovalSignal,
    expects_reply: bool,
  ) -> KehtoResult<Value> {
    self.ensure_active()?;
    if signal.is_cancelled() {
      return Err(KehtoError::Revoked);
    }
    let timeout = validated_timeout(options.timeout_ms.or(self.0.options.timeout_ms))?;
    let session = self.session(server)?;
    let work = async {
      if options.initialize {
        session.initialized.get_or_try_init(||async {
          let client=self.0.options.client_info.clone().unwrap_or_else(||json!({"name":"kehto-cvm","version":"1.0.0"}));
          let init=json!({"jsonrpc":"2.0","id":"init","method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":client}});
          self.correlated(&session,init,signal).await?;
          self.send(&session,&json!({"jsonrpc":"2.0","method":"notifications/initialized"}),signal).await
        }).await?;
      }
      if expects_reply {
        self.correlated(&session, message, signal).await
      } else {
        self.send(&session, &message, signal).await?;
        Ok(Value::Null)
      }
    };
    tokio::select! {
      biased;
      _=self.0.disposed.cancelled()=>Err(DISPOSED),
      _=session.closed.cancelled()=>Err(session.failure.lock().clone().unwrap_or(SESSION_CLOSED)),
      _=signal.cancelled()=>Err(KehtoError::Revoked),
      result=tokio::time::timeout(timeout,work)=>result.map_err(|_|RELAY_TIMEOUT)?,
    }
  }

  pub async fn request(
    &self,
    server: &CvmServer,
    message: Value,
    options: &CvmRequestOptions,
    signal: &ApprovalSignal,
  ) -> KehtoResult<Value> {
    self.execute(server, message, options, signal, true).await
  }
  pub async fn publish(
    &self,
    server: &CvmServer,
    message: Value,
    options: &CvmRequestOptions,
    signal: &ApprovalSignal,
  ) -> KehtoResult<()> {
    self
      .execute(server, message, options, signal, false)
      .await
      .map(drop)
  }
  pub async fn cancel(
    &self,
    server: &CvmServer,
    mut message: Value,
    options: &CvmRequestOptions,
    signal: &ApprovalSignal,
  ) -> KehtoResult<bool> {
    let original = &message["params"]["requestId"];
    let correlation = self
      .0
      .sessions
      .lock()
      .get(&server.pubkey)
      .and_then(|session| {
        session
          .pending
          .lock()
          .iter()
          .find(|(_, entry)| &entry.original == original)
          .map(|(key, _)| key.clone())
      });
    let Some(correlation) = correlation else {
      return Ok(false);
    };
    message["params"]["requestId"] = json!(correlation);
    self.publish(server, message, options, signal).await?;
    Ok(true)
  }

  pub fn on_event(&self) -> Rx<CvmEvent, KehtoError> {
    let weak = Arc::downgrade(&self.0);
    rx::try_cold(move || {
      let registration = Weak::upgrade(&weak).map(|transport| {
        (
          transport.notifications.subscribe(),
          transport.disposed.clone(),
        )
      });
      async_stream::stream! {
        if let Some((mut events,disposed))=registration {
          loop {
            tokio::select! {
              biased;
              _=disposed.cancelled()=>break,
              response=events.recv()=>match response {
                Ok(event)=>yield Ok(event),
                Err(broadcast::error::RecvError::Lagged(n))=>yield Err(KehtoError::Lagged(n)),
                Err(broadcast::error::RecvError::Closed)=>break,
              }
            }
          }
        }
      }
    })
  }
  pub fn close(&self, server: &CvmServer) {
    if let Some(session) = self.0.sessions.lock().remove(&server.pubkey) {
      session.closed.cancel();
    }
  }

  pub fn dispose(&self) {
    self.0.disposed.cancel();
    self.0.sessions.lock().clear();
  }
}

#[derive(Clone, Debug)]
pub struct CvmAccess {
  pub window_id: String,
  pub operation: String,
  pub server: Option<String>,
  pub relays: Vec<String>,
}

pub type CvmAuthorization =
  Arc<dyn Fn(CvmAccess) -> BoxFuture<'static, KehtoResult<ApprovalSignal>> + Send + Sync>;

struct Window {
  transport: KehtoCvmTransport,
  requests: Mutex<lru::LruCache<(String, String), ()>>,
}

#[derive(Default)]
struct ServiceState {
  windows: HashMap<String, Arc<Window>>,
  authorize: Option<CvmAuthorization>,
  disposed: bool,
}

#[derive(Clone)]
pub struct KehtoCvmService {
  ctx: KehtoContext,
  options: KehtoCvmOptions,
  state: Arc<Mutex<ServiceState>>,
}

pub fn create_kehto_cvm_service(
  ctx: &KehtoContext,
  options: KehtoCvmOptions,
) -> KehtoResult<KehtoCvmService> {
  validated_timeout(options.timeout_ms)?;
  Ok(KehtoCvmService {
    ctx: ctx.clone(),
    options,
    state: Default::default(),
  })
}

impl KehtoCvmService {
  pub fn on_registered(&self, authorize: CvmAuthorization) {
    self.state.lock().authorize = Some(authorize);
  }
  pub fn on_unregistered(&self) {
    self.dispose();
  }
  pub fn on_window_destroyed(&self, window_id: &str) {
    let removed = self.state.lock().windows.remove(window_id);
    if let Some(window) = removed {
      window.transport.dispose();
    }
  }
  pub fn on_permission_revoked(&self, window_id: &str) {
    self.on_window_destroyed(window_id);
  }
  pub fn dispose(&self) {
    let windows = {
      let mut state = self.state.lock();
      state.disposed = true;
      state.authorize = None;
      std::mem::take(&mut state.windows)
    };
    for window in windows.into_values() {
      window.transport.dispose();
    }
  }

  fn window(&self, id: &str) -> KehtoResult<Option<Arc<Window>>> {
    let mut state = self.state.lock();
    if state.disposed {
      return Ok(None);
    }
    if let Some(window) = state.windows.get(id) {
      return Ok(Some(window.clone()));
    }
    if state.windows.len() >= self.ctx.capacity.get() {
      return Err(KehtoError::Saturated);
    }
    // The configured deadline was validated at service creation.
    let transport = standalone_transport(&self.ctx, self.options.clone());
    let limit = std::num::NonZeroUsize::new(self.ctx.capacity.get()).expect("validated capacity");
    let window = Arc::new(Window {
      transport,
      requests: Mutex::new(lru::LruCache::new(limit)),
    });
    state.windows.insert(id.to_owned(), window.clone());
    Ok(Some(window))
  }

  async fn authorize(&self, access: CvmAccess) -> KehtoResult<ApprovalSignal> {
    let authorize = self.state.lock().authorize.clone();
    if let Some(callback) = authorize {
      callback(access).await
    } else {
      Ok(ApprovalSignal::new())
    }
  }

  async fn dispatch(
    &self,
    window: &Window,
    id: &str,
    operation: &str,
    request: &Value,
  ) -> KehtoResult<Value> {
    let transport = &window.transport;
    let mut access = CvmAccess {
      window_id: id.into(),
      operation: operation.into(),
      server: None,
      relays: vec![],
    };
    match operation {
      "cvm.registry.has" => return Ok(json!({"has":false})),
      "cvm.discover" => {
        let query: CvmDiscoverQuery =
          serde_json::from_value(request.get("query").cloned().unwrap_or_else(|| json!({})))
            .map_err(failed)?;
        access.relays = transport.plan_discover(&query)?;
        let signal = self.authorize(access).await?;
        return Ok(json!({"servers":transport.discover(&query,&signal).await?}));
      }
      "cvm.request" | "cvm.close" => {}
      _ => return Err(KehtoError::Invalid("unsupported method")),
    }
    let server: CvmServer = serde_json::from_value(request["server"].clone())
      .map_err(|_| KehtoError::Invalid("invalid request"))?;
    if !helpers::is_hex_key(&server.pubkey) {
      return Err(KehtoError::Invalid("invalid request"));
    }
    if operation == "cvm.close" {
      transport.close(&server);
      let mut requests = window.requests.lock();
      let keys: Vec<_> = requests
        .iter()
        .filter(|((key, _), _)| key == &server.pubkey)
        .map(|(key, _)| key.clone())
        .collect();
      for key in keys {
        requests.pop(&key);
      }
      return Ok(json!({}));
    }
    let options: CvmRequestOptions =
      serde_json::from_value(request.get("options").cloned().unwrap_or_else(|| json!({})))
        .map_err(|_| KehtoError::Invalid("invalid timeout"))?;
    let message = request["message"].clone();
    if message["jsonrpc"] != "2.0" || !message["method"].is_string() {
      return Err(KehtoError::Invalid("invalid message"));
    }
    access.relays = transport.plan_request(&server)?;
    access.server = Some(server.pubkey.clone());
    let signal = self.authorize(access).await?;
    if let Some(id) = message.get("id") {
      let claim = (server.pubkey.clone(), id.to_string());
      if window.requests.lock().put(claim, ()).is_some() {
        return Err(KehtoError::Invalid("invalid message"));
      }
      let response = transport
        .request(&server, message, &options, &signal)
        .await?;
      Ok(json!({"message":response}))
    } else {
      if message["method"] == "notifications/cancelled" {
        transport
          .cancel(&server, message, &options, &signal)
          .await?;
      } else {
        transport
          .publish(&server, message, &options, &signal)
          .await?;
      }
      Ok(json!({}))
    }
  }

  pub async fn handle_message(&self, window_id: &str, request: &Value) -> Option<Value> {
    let operation = request["type"].as_str()?;
    if !operation.starts_with("cvm.") {
      return None;
    }
    let id = request["id"].as_str().unwrap_or_default();
    let mut response = match self.window(window_id) {
      Ok(Some(window)) => {
        let result = tokio::select! {
          biased;
          _=window.transport.0.disposed.cancelled()=>return None,
          result=self.dispatch(&window,window_id,operation,request)=>result,
        };
        if !self
          .state
          .lock()
          .windows
          .get(window_id)
          .is_some_and(|active| Arc::ptr_eq(active, &window))
        {
          return None;
        }
        result.unwrap_or_else(|error| json!({"error":error.to_string()}))
      }
      Ok(None) => return None,
      Err(error) => json!({"error":error.to_string()}),
    };
    response["type"] = json!(format!("{operation}.result"));
    response["id"] = json!(id);
    Some(response)
  }
}

#[cfg(test)]
mod tests;
