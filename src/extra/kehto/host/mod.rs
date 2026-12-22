use super::*;
use crate::{
  common::helpers::{
    get_blossom_servers_from_list, get_napplet_artifact_hash, get_napplet_identifier,
    get_napplet_servers, is_valid_napplet, normalize_blossom_server,
  },
  signers::verify_event,
};
use async_trait::async_trait;
use indexmap::IndexSet;
use parking_lot::Mutex;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::sync::Weak;
use tokio::sync::{OnceCell, watch};

mod adapter;
mod services;
pub use adapter::*;
pub use services::*;

const HOST_DESTROYED: KehtoError = KehtoError::Invalid("Kehto host is destroyed");
const INSTANCE_DESTROYED: KehtoError = KehtoError::Invalid("Napplet instance is destroyed");
const READY_TIMEOUT: KehtoError = KehtoError::Invalid("Napplet initialization timed out");

#[async_trait]
pub trait NappletArtifactCache: Send + Sync {
  async fn get(&self, hash: &str) -> KehtoResult<Option<Vec<u8>>>;
  async fn put(&self, hash: &str, bytes: Vec<u8>) -> KehtoResult<()>;
}

pub struct MemoryArtifactCache(Mutex<lru::LruCache<String, Vec<u8>>>);
impl MemoryArtifactCache {
  pub fn new(capacity: std::num::NonZeroUsize) -> Self {
    Self(Mutex::new(lru::LruCache::new(capacity)))
  }
}
#[async_trait]
impl NappletArtifactCache for MemoryArtifactCache {
  async fn get(&self, hash: &str) -> KehtoResult<Option<Vec<u8>>> {
    Ok(self.0.lock().get(hash).cloned())
  }
  async fn put(&self, hash: &str, bytes: Vec<u8>) -> KehtoResult<()> {
    self.0.lock().put(hash.into(), bytes);
    Ok(())
  }
}

pub type FetchBlob =
  Arc<dyn Fn(String, Vec<String>) -> BoxFuture<'static, KehtoResult<Vec<u8>>> + Send + Sync>;

#[derive(Clone, Default)]
pub struct KehtoResolveOptions {
  pub cache: Option<Arc<dyn NappletArtifactCache>>,
  pub fetch_blob: Option<FetchBlob>,
}

#[derive(Clone)]
pub struct KehtoHostOptions {
  pub services: ServiceRegistry,
  pub shell: KehtoShellOverrides,
  pub cache: Option<Arc<dyn NappletArtifactCache>>,
  pub fetch: Option<ResourceProtocol>,
  pub ready_timeout: Duration,
}
impl Default for KehtoHostOptions {
  fn default() -> Self {
    Self {
      services: Default::default(),
      shell: Default::default(),
      cache: None,
      fetch: None,
      ready_timeout: Duration::from_secs(10),
    }
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ArtifactSource {
  Cache,
  Fetch,
}

#[derive(Clone, Debug)]
pub struct ResolvedNapplet {
  pub manifest: Event,
  pub d_tag: String,
  pub aggregate_hash: String,
  pub index_html: Arc<str>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PermissionPrincipal {
  pub manifest_key: String,
  pub artifact_hash: String,
}

impl ResolvedNapplet {
  pub fn principal(&self) -> PermissionPrincipal {
    let manifest_key = if self.manifest.kind == 5129 {
      self.manifest.id.clone()
    } else {
      format!(
        "{}:{}:{}",
        self.manifest.kind, self.manifest.pubkey, self.d_tag
      )
    };
    PermissionPrincipal {
      manifest_key,
      artifact_hash: self.aggregate_hash.clone(),
    }
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShellEnvironment {
  pub domains: Vec<String>,
  pub services: Vec<String>,
}

#[derive(Clone, Debug)]
pub struct FrameDocument {
  pub window_id: String,
  pub html: Arc<str>,
  pub sandbox: &'static str,
  pub allow: &'static str,
  pub referrer_policy: &'static str,
  pub frame_policy: &'static str,
  pub environment: ShellEnvironment,
  pub principal: PermissionPrincipal,
}

// Browser integrations inject the shell SDK and bind a dedicated message port during installation.
pub trait NappletFrame: Send + Sync + 'static {
  fn is_connected(&self) -> bool;
  fn install(&self, document: FrameDocument, port: KehtoFramePort) -> KehtoResult<()>;
  fn deliver(&self, message: &Value) -> bool;
  fn clear(&self) -> KehtoResult<()>;
}

#[derive(Clone)]
pub struct KehtoFrame {
  frame: Arc<dyn NappletFrame>,
  owner: Arc<Mutex<Option<String>>>,
}

impl KehtoFrame {
  pub fn new(frame: impl NappletFrame) -> Self {
    Self {
      frame: Arc::new(frame),
      owner: Default::default(),
    }
  }
  pub fn window_id(&self) -> Option<String> {
    self.owner.lock().clone()
  }
}

#[derive(Clone)]
pub struct KehtoFramePort(Weak<Instance>);

impl KehtoFramePort {
  pub fn loaded(&self) -> KehtoResult<()> {
    let instance = self.0.upgrade().ok_or(INSTANCE_DESTROYED)?;
    let reloaded = {
      let mut state = instance.state.lock();
      let reloaded = state.loaded;
      state.loaded = true;
      reloaded
    };
    if reloaded {
      instance.destroy(INSTANCE_DESTROYED)
    } else {
      instance.finish_ready();
      Ok(())
    }
  }

  pub async fn receive(&self, message: Value) -> KehtoResult<bool> {
    let Some(instance) = self.0.upgrade() else {
      return Ok(false);
    };
    let host = instance.host.upgrade().ok_or(HOST_DESTROYED)?;
    let Some(operation) = message["type"].as_str() else {
      return Ok(false);
    };
    if instance.dead.is_cancelled() || host.closed.is_cancelled() {
      return Ok(false);
    }
    let _slot = instance
      .inflight
      .try_acquire()
      .map_err(|_| KehtoError::Saturated)?;
    let overrides = &host.adapter.shell;
    if let Some(callback) = &overrides.on_napplet_message {
      callback(&instance.id, &message);
    }
    if operation == "shell.ready" {
      let admission = instance.admission.get_or_init(|| instance.admit(&host));
      let admitted = tokio::select! {
        biased;
        _=instance.dead.cancelled()=>return Ok(false),
        result=admission=>*result,
      };
      if !admitted {
        instance.destroy(INSTANCE_DESTROYED)?;
        return Ok(false);
      }
      instance.state.lock().initialized = true;
      instance.finish_ready();
      return Ok(!instance.dead.is_cancelled());
    }
    instance.when_ready().await?;
    if overrides
      .filter_napplet_message
      .as_ref()
      .is_some_and(|filter| !filter(&instance.id, &message))
      || !instance.eligible(&host, &message)
    {
      return Ok(false);
    }
    let domain = operation.split('.').next().unwrap_or_default();
    let Some(service) = host.adapter.services.get(domain) else {
      return Ok(false);
    };
    let call = ServiceCall::new(&instance, &host, operation);
    let response = tokio::select! {
      biased;
      _=instance.dead.cancelled()=>return Ok(false),
      response=service.handle_message(&call,&message)=>response,
    };
    let mut reply = match response {
      Ok(None) => return Ok(true),
      Ok(Some(reply)) => reply,
      Err(error) => json!({"error":error.to_string(),"ok":false}),
    };
    if !reply.is_object() {
      return Err(KehtoError::Invalid("invalid service response"));
    }
    if reply.get("type").is_none() {
      reply["type"] = json!(format!("{operation}.result"));
    }
    reply["id"] = message["id"].clone();
    Ok(instance.send(&reply))
  }
}

struct Host {
  adapter: KehtoShellAdapter,
  cache: Option<Arc<dyn NappletArtifactCache>>,
  fetch: Option<ResourceProtocol>,
  ready_timeout: Duration,
  instances: Mutex<HashMap<String, Arc<Instance>>>,
  blocked: Mutex<HashSet<(String, String, String)>>,
  closed: ApprovalSignal,
  identity: Mutex<Option<rx::Subscription>>,
}

#[derive(Clone)]
pub struct KehtoHost(Arc<Host>);

pub fn create_kehto_host(ctx: &KehtoContext, options: KehtoHostOptions) -> KehtoResult<KehtoHost> {
  if options.ready_timeout.is_zero()
    || tokio::time::Instant::now()
      .checked_add(options.ready_timeout)
      .is_none()
  {
    return Err(KehtoError::Invalid(
      "readyTimeout must be positive and finite",
    ));
  }
  let adapter = create_kehto_shell_adapter(
    ctx,
    KehtoShellAdapterOptions {
      services: options.services,
      overrides: options.shell,
    },
  );
  let host = KehtoHost(Arc::new(Host {
    adapter,
    cache: options.cache,
    fetch: options.fetch,
    ready_timeout: options.ready_timeout,
    instances: Default::default(),
    blocked: Default::default(),
    closed: ApprovalSignal::new(),
    identity: Default::default(),
  }));
  let weak = Arc::downgrade(&host.0);
  let mut seen = false;
  *host.0.identity.lock() = Some(
    ctx
      .account
      .clone()
      .map(|account| account.map(|a| a.pubkey).unwrap_or_default())
      .distinct_until_changed()
      .into_cloneable_boxed()
      .subscribe_with_callback(
        move |key| {
          if std::mem::replace(&mut seen, true)
            && let Some(host) = weak.upgrade()
          {
            let instances: Vec<_> = host.instances.lock().values().cloned().collect();
            let change = json!({"type":"identity.changed","pubkey":key});
            for instance in instances {
              instance.send(&change);
            }
          }
        },
        drop,
      ),
  );
  for service in host.0.adapter.services.values() {
    service.on_registered(KehtoRuntime(Arc::downgrade(&host.0)));
  }
  Ok(host)
}

impl Host {
  async fn fetch_artifact(
    &self,
    manifest: &Event,
    hash: &str,
    servers: &[String],
  ) -> KehtoResult<Vec<u8>> {
    let ctx = &self.adapter.ctx;
    let list = if servers.is_empty() {
      ctx.lookup(10063, &manifest.pubkey, None).await
    } else {
      ctx
        .event_store
        .get_replaceable(10063, &manifest.pubkey, None)
    };
    let mut candidates = servers
      .iter()
      .filter_map(|s| normalize_blossom_server(s).ok())
      .collect::<IndexSet<_>>();
    if let Some(list) = list {
      candidates.extend(get_blossom_servers_from_list(&list));
    }
    let mut resource = create_resource_options(ctx);
    resource.fetcher = self.fetch.clone();
    resource.pubkey = configured(None);
    if !candidates.is_empty() {
      resource.fallback_servers = configured(candidates.into_iter().map(String::from).collect());
    }
    let init = ResourceFetchInit {
      signal: self.closed.clone(),
      authorize_network: None,
    };
    let data = resource
      .fetch(&format!("blossom:{hash}"), &init)
      .await
      .map_err(failed)?;
    Ok(data.bytes)
  }

  async fn resolve(
    &self,
    event: &Event,
    options: &KehtoResolveOptions,
  ) -> KehtoResult<(ResolvedNapplet, ArtifactSource)> {
    let hash =
      get_napplet_artifact_hash(event).ok_or(KehtoError::Invalid("missing artifact hash"))?;
    if !is_valid_napplet(event) || !verify_event(event) {
      return Err(KehtoError::Invalid("invalid napplet manifest"));
    }
    let cache = options.cache.as_ref().or(self.cache.as_ref());
    let mut source = ArtifactSource::Cache;
    let cached = if let Some(cache) = cache {
      cache.get(hash).await?
    } else {
      None
    };
    let valid = |bytes: &Vec<u8>| hex::encode(Sha256::digest(bytes)) == hash;
    let bytes = if let Some(bytes) = cached.filter(valid) {
      bytes
    } else {
      source = ArtifactSource::Fetch;
      let servers = get_napplet_servers(event);
      let bytes = if let Some(fetch) = &options.fetch_blob {
        fetch(hash.into(), servers).await?
      } else {
        self.fetch_artifact(event, hash, &servers).await?
      };
      if !valid(&bytes) {
        return Err(KehtoError::Invalid("artifact hash mismatch"));
      }
      if let Some(cache) = cache {
        cache.put(hash, bytes.clone()).await?;
      }
      bytes
    };
    let html =
      String::from_utf8(bytes).map_err(|_| KehtoError::Invalid("artifact is not UTF-8"))?;
    Ok((
      ResolvedNapplet {
        manifest: event.clone(),
        d_tag: get_napplet_identifier(event).unwrap_or_default().into(),
        aggregate_hash: hash.into(),
        index_html: html.into(),
      },
      source,
    ))
  }

  fn destroy(&self) -> KehtoResult<()> {
    if self.closed.is_cancelled() {
      return Ok(());
    }
    self.closed.cancel();
    self.identity.lock().take();
    let instances = std::mem::take(&mut *self.instances.lock());
    let results = instances
      .into_values()
      .map(|instance| instance.cleanup(self, INSTANCE_DESTROYED));
    cleanup(results.chain(std::iter::once_with(|| {
      self.adapter.stop(Default::default())
    })))
  }
}

impl Drop for Host {
  fn drop(&mut self) {
    let _ = self.destroy();
  }
}

impl KehtoHost {
  pub fn bridge(&self) -> &KehtoShellAdapter {
    &self.0.adapter
  }
  pub fn is_registered(&self, id: &str) -> bool {
    self
      .0
      .instances
      .lock()
      .get(id)
      .is_some_and(|instance| instance.state.lock().frame.is_some())
  }

  pub fn block(&self, account: &str, d_tag: &str, hash: &str) {
    self
      .0
      .blocked
      .lock()
      .insert((account.to_owned(), d_tag.to_owned(), hash.to_owned()));
  }

  pub fn revoke_napplet(&self, id: &str) -> KehtoResult<()> {
    let instance = self
      .0
      .instances
      .lock()
      .get(id)
      .cloned()
      .ok_or(KehtoError::NotFound)?;
    instance.destroy(INSTANCE_DESTROYED)
  }

  pub async fn resolve(
    &self,
    event: &Event,
    options: &KehtoResolveOptions,
  ) -> KehtoResult<KehtoNappletInstance> {
    let (resolved, source) = tokio::select! {
      biased;
      _=self.0.closed.cancelled()=>return Err(HOST_DESTROYED),
      result=self.0.resolve(event,options)=>result?,
    };
    let mut instances = self.0.instances.lock();
    if self.0.closed.is_cancelled() {
      return Err(HOST_DESTROYED);
    }
    if instances.len() >= self.0.adapter.ctx.capacity.get() {
      return Err(KehtoError::Saturated);
    }
    let mut random = rand::random::<[u8; 16]>();
    random[6] = random[6] & 0x0f | 0x40;
    random[8] = random[8] & 0x3f | 0x80;
    let key = hex::encode(random);
    let id = format!(
      "napp-{}-{}-{}-{}-{}",
      &key[..8],
      &key[8..12],
      &key[12..16],
      &key[16..20],
      &key[20..]
    );
    let instance = Arc::new(Instance {
      id: id.clone(),
      host: Arc::downgrade(&self.0),
      resolved,
      source,
      state: Default::default(),
      admission: OnceCell::new(),
      ready: watch::channel(None).0,
      pending: Default::default(),
      upload_requests: Default::default(),
      upload_status: Default::default(),
      dead: ApprovalSignal::new(),
      inflight: tokio::sync::Semaphore::new(self.0.adapter.ctx.capacity.get()),
    });
    instances.insert(id, instance.clone());
    Ok(KehtoNappletInstance(instance))
  }

  pub fn destroy(&self) -> KehtoResult<()> {
    self.0.destroy()
  }
}

#[derive(Default)]
struct MountState {
  frame: Option<KehtoFrame>,
  environment: Option<ShellEnvironment>,
  initialized: bool,
  loaded: bool,
}

struct Instance {
  host: Weak<Host>,
  id: String,
  resolved: ResolvedNapplet,
  source: ArtifactSource,
  state: Mutex<MountState>,
  admission: OnceCell<bool>,
  ready: watch::Sender<Option<KehtoResult<()>>>,
  dead: ApprovalSignal,
  inflight: tokio::sync::Semaphore,
  pending: PendingWork,
  upload_requests: Mutex<HashSet<String>>,
  upload_status: Mutex<HashMap<String, Value>>,
}

#[derive(Clone)]
pub struct KehtoNappletInstance(Arc<Instance>);

impl Instance {
  fn finish_ready(&self) {
    let state = self.state.lock();
    if !self.dead.is_cancelled() && state.loaded && state.initialized {
      self.ready.send_if_modified(|value| {
        if value.is_some() {
          return false;
        }
        *value = Some(Ok(()));
        true
      });
    }
  }

  async fn when_ready(&self) -> KehtoResult<()> {
    let mut ready = self.ready.subscribe();
    ready
      .wait_for(Option::is_some)
      .await
      .expect("the instance retains the readiness sender")
      .clone()
      .expect("the readiness predicate requires a result")
  }

  async fn admit(&self, host: &Host) -> bool {
    let (frame, environment) = {
      let state = self.state.lock();
      (state.frame.clone(), state.environment.clone())
    };
    let (Some(frame), Some(env)) = (frame, environment) else {
      return false;
    };
    if let Some(admit) = host
      .adapter
      .shell
      .permissions
      .as_ref()
      .and_then(|p| p.admit.as_ref())
    {
      let available: Vec<_> = env
        .domains
        .iter()
        .filter(|name| *name != "shell")
        .cloned()
        .collect();
      if !admit(AdmissionRequest {
        window_id: self.id.clone(),
        optional: available.clone(),
        available,
        required: Vec::new(),
      })
      .await
      .unwrap_or(false)
      {
        return false;
      }
    }
    let init =
      json!({"type":"shell.init","capabilities":{"domains":env.domains},"services":env.services});
    self.eligible(host, &init) && frame.frame.is_connected() && frame.frame.deliver(&init)
  }

  fn eligible(&self, host: &Host, message: &Value) -> bool {
    if self.dead.is_cancelled() || host.closed.is_cancelled() {
      return false;
    }
    let operation = message["type"].as_str().unwrap_or_default();
    let domain = operation.split('.').next().unwrap_or_default();
    let allowed = self
      .state
      .lock()
      .environment
      .as_ref()
      .is_some_and(|env| env.domains.iter().any(|name| name == domain));
    let identity = (
      host.adapter.get_user_pubkey().unwrap_or_default(),
      self.resolved.d_tag.clone(),
      self.resolved.aggregate_hash.clone(),
    );
    allowed && !host.blocked.lock().contains(&identity)
  }

  fn send(&self, message: &Value) -> bool {
    if !matches!(&*self.ready.borrow(), Some(Ok(()))) {
      return false;
    }
    let Some(host) = self.host.upgrade() else {
      return false;
    };
    if !self.eligible(&host, message)
      || host
        .adapter
        .shell
        .can_send
        .as_ref()
        .is_some_and(|f| !f(&self.id, message))
    {
      return false;
    }
    let frame = self.state.lock().frame.clone();
    frame.is_some_and(|frame| frame.frame.is_connected() && frame.frame.deliver(message))
  }

  fn cleanup(&self, host: &Host, reason: KehtoError) -> KehtoResult<()> {
    self.dead.cancel();
    self.upload_requests.lock().clear();
    self.upload_status.lock().clear();
    self.ready.send_if_modified(|state| {
      if state.is_some() {
        return false;
      }
      *state = Some(Err(reason));
      true
    });
    let Some(frame) = self.state.lock().frame.take() else {
      return Ok(());
    };
    let mut results: Vec<_> = host
      .adapter
      .services
      .values()
      .map(|service| service.on_window_destroyed(&self.id))
      .collect();
    if let Some(hook) = &host.adapter.shell.on_napplet_revoked {
      hook(&self.id);
    }
    results.push(frame.frame.clear());
    frame.owner.lock().take();
    results.push(host.adapter.close_scoped_relay(&self.id));
    cleanup(results)
  }

  fn destroy(&self, reason: KehtoError) -> KehtoResult<()> {
    if let Some(host) = self.host.upgrade() {
      let registered = host.instances.lock().remove(&self.id);
      if registered.is_some() {
        return self.cleanup(&host, reason);
      }
    }
    Ok(())
  }
}

impl KehtoNappletInstance {
  pub fn window_id(&self) -> &str {
    &self.0.id
  }
  pub fn resolved(&self) -> &ResolvedNapplet {
    &self.0.resolved
  }
  pub fn source(&self) -> ArtifactSource {
    self.0.source
  }
  pub fn destroyed(&self) -> bool {
    self.0.dead.is_cancelled()
  }
  pub fn environment(&self) -> Option<ShellEnvironment> {
    self.0.state.lock().environment.clone()
  }
  pub fn window(&self) -> Option<KehtoFrame> {
    self.0.state.lock().frame.clone()
  }
  pub fn send(&self, message: &Value) -> bool {
    self.0.send(message)
  }
  pub async fn when_ready(&self) -> KehtoResult<()> {
    self.0.when_ready().await
  }
  pub fn destroy(&self) -> KehtoResult<()> {
    self.0.destroy(INSTANCE_DESTROYED)
  }

  pub fn mount(&self, frame: &KehtoFrame) -> KehtoResult<()> {
    let host = self.0.host.upgrade().ok_or(HOST_DESTROYED)?;
    if host.closed.is_cancelled() {
      return Err(HOST_DESTROYED);
    }
    if self.destroyed() {
      return Err(INSTANCE_DESTROYED);
    }
    if !frame.frame.is_connected() {
      return Err(KehtoError::Invalid("Napplet iframe must be connected"));
    }
    let adapter = &host.adapter;
    let mut domains: IndexSet<String> = ["shell", "relay", "identity"]
      .into_iter()
      .map(str::to_owned)
      .collect();
    domains.extend(adapter.services.keys().cloned());
    if let Some(granted) = &adapter.shell.domains {
      domains.retain(|d| granted.contains(d));
    }
    if !domains.contains("shell") {
      return Err(KehtoError::Invalid("Napplet environment must grant shell"));
    }
    let environment = ShellEnvironment {
      services: adapter
        .services
        .keys()
        .filter(|d| domains.contains(*d))
        .cloned()
        .collect(),
      domains: domains.into_iter().collect(),
    };
    {
      let mut state = self.0.state.lock();
      if let Some(current) = &state.frame {
        if Arc::ptr_eq(&current.owner, &frame.owner) {
          return Ok(());
        }
        return Err(KehtoError::Invalid("Napplet instance is already mounted"));
      }
      let mut owner = frame.owner.lock();
      if owner.is_some() {
        return Err(KehtoError::Invalid("Napplet iframe is already registered"));
      }
      if self.destroyed() {
        return Err(INSTANCE_DESTROYED);
      }
      *owner = Some(self.0.id.clone());
      state.frame = Some(frame.clone());
      state.environment = Some(environment.clone());
    }
    let document = FrameDocument {
      window_id: self.0.id.clone(),
      html: self.0.resolved.index_html.clone(),
      sandbox: "allow-scripts",
      allow: "gamepad 'none'; hid 'none'; usb 'none'",
      referrer_policy: "no-referrer",
      frame_policy: "frame-src 'none'",
      environment,
      principal: self.0.resolved.principal(),
    };
    let port = KehtoFramePort(Arc::downgrade(&self.0));
    if let Err(error) = frame.frame.install(document, port) {
      self.0.destroy(error.clone())?;
      return Err(error);
    }
    let weak = Arc::downgrade(&self.0);
    let mut ready = self.0.ready.subscribe();
    let timeout = host.ready_timeout;
    tokio::spawn(async move {
      if tokio::time::timeout(timeout, ready.wait_for(Option::is_some))
        .await
        .is_err()
        && let Some(instance) = weak.upgrade()
      {
        let _ = instance.destroy(READY_TIMEOUT);
      }
    });
    Ok(())
  }
}
