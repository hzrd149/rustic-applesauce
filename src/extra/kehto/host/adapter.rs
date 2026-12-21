use super::*;
use serde::Serialize;
use std::collections::{BTreeMap, HashMap};

pub type ServiceRegistry = BTreeMap<String, Arc<dyn KehtoService>>;
pub type KehtoCleanup = Box<dyn FnOnce() -> KehtoResult<()> + Send>;
pub type MessageObserver = Arc<dyn Fn(&str, &Value) + Send + Sync>;
pub type MessageFilter = Arc<dyn Fn(&str, &Value) -> bool + Send + Sync>;
pub type RevocationHook = Arc<dyn Fn(&str) + Send + Sync>;
pub type ScopedRelayHook = Arc<dyn Fn(&str) -> KehtoResult<()> + Send + Sync>;
pub type ScopedPublisher = Arc<dyn Fn(&str, &Event) -> bool + Send + Sync>;
pub type SelectTier = Arc<dyn Fn(&[Filter]) -> Vec<String> + Send + Sync>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PermissionDecision {
  Allow,
  Ask,
  Deny,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PermissionRequirement {
  pub category: String,
  pub scope: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PermissionRequest {
  pub window_id: String,
  pub principal: PermissionPrincipal,
  pub operation: String,
  pub missing: Vec<PermissionRequirement>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdmissionRequest {
  pub window_id: String,
  pub available: Vec<String>,
  pub required: Vec<String>,
  pub optional: Vec<String>,
}

pub type Admission =
  Arc<dyn Fn(AdmissionRequest) -> BoxFuture<'static, KehtoResult<bool>> + Send + Sync>;
pub type DecisionHook = Arc<dyn Fn(&PermissionRequest) -> PermissionDecision + Send + Sync>;
pub type PermissionPrompt =
  Arc<dyn Fn(PermissionRequest) -> BoxFuture<'static, KehtoResult<bool>> + Send + Sync>;

#[derive(Default, Clone)]
pub struct KehtoPermissions {
  pub admit: Option<Admission>,
  pub prompt: Option<PermissionPrompt>,
  pub default_decision: Option<DecisionHook>,
}

impl KehtoPermissions {
  pub fn decide(&self, request: &PermissionRequest) -> PermissionDecision {
    if request.missing.iter().all(|r| r.category == "interface") {
      PermissionDecision::Allow
    } else {
      self
        .default_decision
        .as_ref()
        .map(|callback| callback(request))
        .unwrap_or(PermissionDecision::Ask)
    }
  }
  pub(super) async fn approve(&self, request: PermissionRequest) -> KehtoResult<()> {
    let granted = match self.decide(&request) {
      PermissionDecision::Allow => true,
      PermissionDecision::Deny => false,
      PermissionDecision::Ask => self.prompt.as_ref().ok_or(KehtoError::Denied)?(request).await?,
    };
    if granted {
      Ok(())
    } else {
      Err(KehtoError::Denied)
    }
  }
}

#[derive(Default, Clone)]
pub struct KehtoShellOverrides {
  pub domains: Option<Vec<String>>,
  pub permissions: Option<KehtoPermissions>,
  pub on_napplet_message: Option<MessageObserver>,
  pub on_napplet_revoked: Option<RevocationHook>,
  pub filter_napplet_message: Option<MessageFilter>,
  pub can_send: Option<MessageFilter>,
  pub open_scoped_relay: Option<ScopedRelayHook>,
  pub close_scoped_relay: Option<ScopedRelayHook>,
  pub publish_to_scoped_relay: Option<ScopedPublisher>,
  pub select_relay_tier: Option<SelectTier>,
}

#[derive(Default, Clone)]
pub struct KehtoShellAdapterOptions {
  pub services: ServiceRegistry,
  pub overrides: KehtoShellOverrides,
}

#[derive(Clone, Debug, Default)]
pub struct KehtoStopOptions {
  pub services: Option<bool>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RelayConfig {
  pub discovery: Vec<String>,
  #[serde(rename = "super")]
  pub super_relays: Vec<String>,
  pub outbox: Vec<String>,
}

#[derive(Clone, Default)]
struct Snapshot {
  account: Option<KehtoAccount>,
  fallback: Vec<String>,
  selection: KehtoRelaySelection,
}

struct Lifecycle {
  snapshots: Option<rx::Subscription>,
  subscriptions: HashMap<String, KehtoCleanup>,
}

#[derive(Clone)]
pub struct KehtoShellAdapter {
  pub(super) ctx: KehtoContext,
  pub services: ServiceRegistry,
  pub shell: KehtoShellOverrides,
  pub relay_pool: KehtoRelayPool,
  snapshot: Arc<Mutex<Snapshot>>,
  lifecycle: Arc<Mutex<Lifecycle>>,
}

pub fn create_kehto_shell_adapter(
  ctx: &KehtoContext,
  options: KehtoShellAdapterOptions,
) -> KehtoShellAdapter {
  let snapshot = Arc::new(Mutex::new(Snapshot::default()));
  let sink = snapshot.clone();
  let snapshots = ctx
    .account
    .clone()
    .start_with([None])
    .combine_latest(ctx.fallback_relays.clone().start_with([Vec::new()]))
    .combine_latest(relay_selection(ctx).start_with([KehtoRelaySelection::default()]))
    .into_cloneable_boxed()
    .subscribe_with_callback(
      move |((account, fallback), selection)| {
        *sink.lock() = Snapshot {
          account,
          fallback,
          selection,
        };
      },
      drop,
    );
  KehtoShellAdapter {
    ctx: ctx.clone(),
    services: options.services,
    shell: options.overrides,
    relay_pool: create_kehto_relay_pool(ctx),
    snapshot,
    lifecycle: Arc::new(Mutex::new(Lifecycle {
      snapshots: Some(snapshots),
      subscriptions: Default::default(),
    })),
  }
}

pub(super) fn cleanup(results: impl IntoIterator<Item = KehtoResult<()>>) -> KehtoResult<()> {
  let errors = results
    .into_iter()
    .filter_map(Result::err)
    .map(|e| e.to_string())
    .collect::<Vec<_>>();
  if errors.is_empty() {
    Ok(())
  } else {
    Err(KehtoError::Failure(format!(
      "Kehto cleanup failed ({})",
      errors.join(", ")
    )))
  }
}

impl KehtoShellAdapter {
  pub fn get_user_pubkey(&self) -> Option<String> {
    self
      .snapshot
      .lock()
      .account
      .as_ref()
      .map(|a| a.pubkey.clone())
  }
  pub fn get_signer(&self, window_id: Option<String>) -> Option<KehtoSigner> {
    let active = self.snapshot.lock().account.clone();
    create_kehto_signer(active.map(|a| a.signer), &self.ctx, window_id)
  }
  pub fn get_relay_config(&self) -> RelayConfig {
    let current = self.snapshot.lock().clone();
    let owner = current.account.as_ref().map(|a| a.pubkey.as_str());
    RelayConfig {
      discovery: vec![],
      super_relays: vec![],
      outbox: select_write_relays(&self.ctx.event_store, owner, &current.fallback),
    }
  }
  pub fn select_relay_tier(&self, filters: &[Filter]) -> Vec<String> {
    if let Some(select) = &self.shell.select_relay_tier {
      return select(filters);
    }
    let current = self.snapshot.lock().clone();
    select_relay_tier(
      &self.ctx.event_store,
      filters,
      current.account.as_ref().map(|a| a.pubkey.as_str()),
      &current.fallback,
      &current.selection,
    )
  }
  pub fn verify_event(&self, event: &Event) -> bool {
    self
      .ctx
      .event_store
      .options()
      .verify_event
      .is_none_or(|verify| verify(event))
  }
  pub fn is_available(&self, domain: &str) -> bool {
    self.services.contains_key(domain)
  }
  pub fn upload_rails(&self) -> Vec<String> {
    if self.is_available("upload") {
      vec!["blossom".into()]
    } else {
      Vec::new()
    }
  }

  pub fn track_subscription(&self, key: String, cleanup: KehtoCleanup) -> KehtoResult<()> {
    let previous = {
      let mut state = self.lifecycle.lock();
      if state.snapshots.is_none() {
        Some(cleanup)
      } else if state.subscriptions.len() >= self.ctx.capacity.get()
        && !state.subscriptions.contains_key(&key)
      {
        return Err(KehtoError::Saturated);
      } else {
        state.subscriptions.insert(key, cleanup)
      }
    };
    if let Some(cleanup) = previous {
      cleanup()?;
    }
    Ok(())
  }
  pub fn untrack_subscription(&self, key: &str) -> KehtoResult<()> {
    let cleanup = self.lifecycle.lock().subscriptions.remove(key);
    if let Some(cleanup) = cleanup {
      cleanup()?;
    }
    Ok(())
  }
  pub fn open_scoped_relay(&self, id: &str) -> KehtoResult<()> {
    self
      .shell
      .open_scoped_relay
      .as_ref()
      .map_or(Ok(()), |open| open(id))
  }
  pub fn close_scoped_relay(&self, id: &str) -> KehtoResult<()> {
    self
      .shell
      .close_scoped_relay
      .as_ref()
      .map_or(Ok(()), |close| close(id))
  }
  pub fn publish_to_scoped_relay(&self, id: &str, event: &Event) -> bool {
    self
      .shell
      .publish_to_scoped_relay
      .as_ref()
      .is_some_and(|send| send(id, event))
  }

  pub fn stop(&self, options: KehtoStopOptions) -> KehtoResult<()> {
    let (snapshots, subscriptions) = {
      let mut state = self.lifecycle.lock();
      let Some(snapshots) = state.snapshots.take() else {
        return Ok(());
      };
      (snapshots, std::mem::take(&mut state.subscriptions))
    };
    drop(snapshots);
    let services = self
      .services
      .values()
      .filter(|_| options.services != Some(false))
      .map(|service| service.on_unregistered());
    cleanup(
      subscriptions
        .into_values()
        .map(|drop_subscription| drop_subscription())
        .chain(services),
    )
  }
}
