use super::*;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde::de::DeserializeOwned;
use url::Url;

mod nip19;
mod upload;

#[async_trait]
pub trait KehtoService: Send + Sync {
  async fn handle_message(&self, call: &ServiceCall, message: &Value)
  -> KehtoResult<Option<Value>>;
  fn on_registered(&self, _runtime: KehtoRuntime) {}
  fn on_window_destroyed(&self, _window_id: &str) -> KehtoResult<()> {
    Ok(())
  }
  fn on_unregistered(&self) -> KehtoResult<()> {
    Ok(())
  }
}

#[derive(Clone)]
pub struct KehtoRuntime(pub(super) Weak<Host>);

impl KehtoRuntime {
  pub fn operation(&self, window_id: &str, operation: &str) -> KehtoResult<ServiceCall> {
    let host = self.0.upgrade().ok_or(HOST_DESTROYED)?;
    let instance = host
      .instances
      .lock()
      .get(window_id)
      .cloned()
      .ok_or(INSTANCE_DESTROYED)?;
    Ok(ServiceCall::new(&instance, &host, operation))
  }
}

#[derive(Clone)]
pub struct ServiceCall {
  pub window_id: String,
  pub operation: String,
  pub signal: ApprovalSignal,
  pub permissions: Option<KehtoPermissions>,
  pub principal: PermissionPrincipal,
  instance: Weak<Instance>,
  capacity: Capacity,
}

type WorkKey = (String, String);
pub(super) type PendingWork = Mutex<HashMap<WorkKey, Arc<ApprovalSignal>>>;

struct Registration {
  key: WorkKey,
  signal: Arc<ApprovalSignal>,
  instance: Weak<Instance>,
}

impl Drop for Registration {
  fn drop(&mut self) {
    self.signal.cancel();
    if let Some(instance) = self.instance.upgrade() {
      let mut pending = instance.pending.lock();
      if pending
        .get(&self.key)
        .is_some_and(|active| Arc::ptr_eq(active, &self.signal))
      {
        pending.remove(&self.key);
      }
    }
  }
}

impl ServiceCall {
  pub(super) fn new(instance: &Arc<Instance>, host: &Host, operation: &str) -> Self {
    Self {
      window_id: instance.id.clone(),
      operation: operation.into(),
      signal: instance.dead.child_token(),
      principal: instance.resolved.principal(),
      permissions: host.adapter.shell.permissions.clone(),
      instance: Arc::downgrade(instance),
      capacity: host.adapter.ctx.capacity,
    }
  }

  pub fn send(&self, message: &Value) -> bool {
    self
      .instance
      .upgrade()
      .is_some_and(|instance| instance.send(message))
  }

  fn start(&self, domain: &str, id: &str) -> KehtoResult<Registration> {
    if id.is_empty() {
      return Err(INVALID);
    }
    let instance = self.instance.upgrade().ok_or(INSTANCE_DESTROYED)?;
    let key = (domain.to_owned(), id.to_owned());
    let signal = Arc::new(self.signal.child_token());
    let mut pending = instance.pending.lock();
    if pending.contains_key(&key) {
      return Err(KehtoError::Invalid("duplicate request"));
    }
    if pending.len() >= self.capacity.get() {
      return Err(KehtoError::Saturated);
    }
    pending.insert(key.clone(), signal.clone());
    Ok(Registration {
      key,
      signal,
      instance: self.instance.clone(),
    })
  }

  fn cancel(&self, domain: &str, id: &str) {
    if let Some(instance) = self.instance.upgrade() {
      let pending = instance
        .pending
        .lock()
        .remove(&(domain.to_owned(), id.to_owned()));
      if let Some(signal) = pending {
        signal.cancel();
      }
    }
  }

  pub async fn authorize(&self, relays: &[String], resources: &[String]) -> KehtoResult<()> {
    let Some(permissions) = &self.permissions else {
      return Ok(());
    };
    let mut missing = Vec::new();
    for scope in resources.iter().collect::<IndexSet<_>>() {
      missing.push(PermissionRequirement {
        category: "resource".into(),
        scope: scope.clone(),
      });
    }
    let mut origins = IndexSet::new();
    for relay in relays {
      let url = Url::parse(relay).map_err(|_| INVALID)?;
      if !matches!(url.scheme(), "ws" | "wss" | "https" | "http") || url.host().is_none() {
        return Err(INVALID);
      }
      origins.insert(url.origin().ascii_serialization());
    }
    for scope in origins {
      missing.push(PermissionRequirement {
        category: "network".into(),
        scope,
      });
    }
    let request = PermissionRequest {
      window_id: self.window_id.clone(),
      principal: self.principal.clone(),
      operation: self.operation.clone(),
      missing,
    };
    approved(&self.signal, permissions.approve(request)).await
  }

  async fn plan(
    &self,
    relays: Vec<String>,
    resources: &[String],
  ) -> KehtoResult<ApprovedActionPlan> {
    self.authorize(&relays, resources).await?;
    Ok(ApprovedActionPlan {
      window_id: Some(self.window_id.clone()),
      relays: self.permissions.as_ref().map(|_| relays),
      signal: self.signal.clone(),
    })
  }
}

const INVALID: KehtoError = KehtoError::Invalid("invalid request");
fn field<'a>(message: &'a Value, name: &str) -> KehtoResult<&'a str> {
  message[name]
    .as_str()
    .filter(|s| !s.is_empty())
    .ok_or(INVALID)
}
fn parse<T: DeserializeOwned>(value: &Value) -> KehtoResult<T> {
  serde_json::from_value(value.clone()).map_err(|_| INVALID)
}
fn options<T: DeserializeOwned + Default>(message: &Value) -> KehtoResult<T> {
  message
    .get("options")
    .map(parse)
    .unwrap_or_else(|| Ok(T::default()))
}
fn success(mut result: Value) -> Option<Value> {
  result["ok"] = json!(true);
  Some(result)
}

#[async_trait]
impl KehtoService for KehtoCvmService {
  fn on_registered(&self, runtime: KehtoRuntime) {
    self.on_registered(Arc::new(move |access| {
      let runtime = runtime.clone();
      Box::pin(async move {
        let call = runtime.operation(&access.window_id, &access.operation)?;
        call
          .authorize(
            &access.relays,
            &access.server.into_iter().collect::<Vec<_>>(),
          )
          .await?;
        Ok(call.signal)
      })
    }));
  }
  fn on_window_destroyed(&self, id: &str) -> KehtoResult<()> {
    self.on_window_destroyed(id);
    Ok(())
  }
  fn on_unregistered(&self) -> KehtoResult<()> {
    self.on_unregistered();
    Ok(())
  }
  async fn handle_message(
    &self,
    call: &ServiceCall,
    message: &Value,
  ) -> KehtoResult<Option<Value>> {
    Ok(self.handle_message(&call.window_id, message).await)
  }
}

#[async_trait]
impl KehtoService for KehtoIdentityService {
  fn on_unregistered(&self) -> KehtoResult<()> {
    self.dispose();
    Ok(())
  }
  async fn handle_message(
    &self,
    _call: &ServiceCall,
    message: &Value,
  ) -> KehtoResult<Option<Value>> {
    self.handle_message(message).await
  }
}

#[async_trait]
impl KehtoService for KehtoCountOptions {
  async fn handle_message(
    &self,
    call: &ServiceCall,
    message: &Value,
  ) -> KehtoResult<Option<Value>> {
    if call.operation != "count.query" {
      return Ok(None);
    }
    let filters: Vec<Filter> = parse(&message["filters"])?;
    let relays = self.plan_count(&filters).await?;
    call.authorize(&relays, &[]).await?;
    Ok(success(json!(
      self.count(filters, Some(relays), &call.signal).await?
    )))
  }
}

#[async_trait]
impl KehtoService for KehtoCommonService {
  fn on_unregistered(&self) -> KehtoResult<()> {
    self.dispose();
    Ok(())
  }
  async fn handle_message(
    &self,
    call: &ServiceCall,
    message: &Value,
  ) -> KehtoResult<Option<Value>> {
    use CommonRelayOperation::*;
    let target: ReportTarget;
    let (operation, resources) = match call.operation.as_str() {
      "common.encodeNip19" => {
        call.authorize(&[], &[]).await?;
        return Ok(success(nip19::encode(&message["input"])?));
      }
      "common.decodeNip19" => {
        call.authorize(&[], &[]).await?;
        return Ok(success(nip19::decode(&message["value"])?));
      }
      "common.getProfile" => {
        let key = field(message, "target")?;
        (Profile(key), vec![key.to_owned()])
      }
      "common.follows" => (Follows, vec![]),
      "common.follow" => (Follow, parse::<Vec<String>>(&message["pubkeys"])?),
      "common.unfollow" => (Unfollow, parse::<Vec<String>>(&message["pubkeys"])?),
      "common.react" => {
        let id = field(message, "targetEventId")?;
        (React(id), vec![id.to_owned()])
      }
      "common.report" => {
        target = parse(&message["target"])?;
        let resource = match &target {
          ReportTarget::Event { id, .. } => id,
          ReportTarget::Pubkey { pubkey } => pubkey,
        };
        (Report(&target), vec![resource.clone()])
      }
      _ => return Ok(None),
    };
    let relays = if call.permissions.is_some() {
      self.plan_relays(operation).await?
    } else {
      vec![]
    };
    let plan = call.plan(relays, &resources).await?;
    Ok(success(match operation {
      Profile(key) => json!(self.get_profile(key, &plan).await?),
      Follows => json!({"pubkeys":self.follows(&plan).await?}),
      Follow => json!({"event":self.follow(&resources,&plan).await?}),
      Unfollow => json!({"event":self.unfollow(&resources,&plan).await?}),
      React(id) => {
        json!({"event":self.react(id,field(message,"reaction")?,message["customEmojiHref"].as_str(),&plan).await?})
      }
      Report(target) => {
        json!({"event":self.report(target,field(message,"reason")?,message["text"].as_str().unwrap_or_default(),&plan).await?})
      }
    }))
  }
}

#[async_trait]
impl KehtoService for KehtoListsService {
  fn on_unregistered(&self) -> KehtoResult<()> {
    self.dispose();
    Ok(())
  }
  async fn handle_message(
    &self,
    call: &ServiceCall,
    message: &Value,
  ) -> KehtoResult<Option<Value>> {
    let add = match call.operation.as_str() {
      "lists.supported" => return Ok(Some(json!({"lists":self.supported()}))),
      "lists.add" => true,
      "lists.remove" => false,
      _ => return Ok(None),
    };
    let list = parse(&message["list"])?;
    let items: Vec<ListItem> = parse(&message["items"])?;
    let options = options(message)?;
    let result: Result<ListMutationResult, ListError> = async {
      let (relays, resources) = if call.permissions.is_some() {
        let route = self.plan_mutation(&list, &items).await?;
        (route.relays, vec![route.resource])
      } else {
        (Vec::new(), Vec::new())
      };
      let plan = call.plan(relays, &resources).await?;
      if add {
        self.add(&list, &items, &options, &plan).await
      } else {
        self.remove(&list, &items, &options, &plan).await
      }
    }
    .await;
    Ok(match result {
      Ok(change) => success(json!(change)),
      Err(error) => {
        let mut response = json!(error);
        response["ok"] = json!(false);
        Some(response)
      }
    })
  }
}

fn stream_outbox(
  call: &ServiceCall,
  id: &str,
  registration: Registration,
  source: Rx<RelayEventResult, KehtoError>,
) {
  let call = call.clone();
  let sub_id = id.to_owned();
  let mut stream = rx::primed(rx::try_bounded(source, call.capacity));
  tokio::spawn(async move {
    let mut closed = json!({"type":"outbox.closed","subId":sub_id});
    loop {
      let next = tokio::select! {
        biased;
        _=registration.signal.cancelled()=>return,
        next=stream.next()=>next,
      };
      match next {
        None => break,
        Some(Ok(event)) => {
          if !call.send(&json!({"type":"outbox.event","subId":sub_id,"result":event})) {
            return;
          }
        }
        Some(Err(error)) => {
          closed["reason"] = json!(KehtoError::from(error).to_string());
          break;
        }
      }
    }
    call.send(&closed);
  });
}

#[async_trait]
impl KehtoService for KehtoOutboxRouter {
  async fn handle_message(
    &self,
    call: &ServiceCall,
    message: &Value,
  ) -> KehtoResult<Option<Value>> {
    if call.permissions.is_none()
      && message["options"]["relays"]
        .as_array()
        .is_some_and(|r| !r.is_empty())
    {
      return Err(KehtoError::Denied);
    }
    let op = call.operation.as_str();
    let result = match op {
      "outbox.resolveRelays" => {
        let target = &message["target"];
        let direction = target
          .get("direction")
          .map(parse)
          .transpose()?
          .unwrap_or_default();
        if !target.is_object() {
          return Err(INVALID);
        }
        let authors = if let Some(key) = target["pubkey"].as_str().filter(|key| !key.is_empty()) {
          vec![key.to_owned()]
        } else {
          target["authors"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect()
        };
        json!({"plan":self.resolve_relays(&authors,direction).await?})
      }
      "outbox.close" => {
        let id = field(message, "subId")?;
        call.cancel("outbox", id);
        json!({"type":"outbox.closed","subId":id})
      }
      "outbox.publish" => {
        let mut options: OutboxPublishOptions = options(message)?;
        options.window_id = Some(call.window_id.clone());
        let mut input = message["event"].clone();
        if !input.is_object() {
          return Err(INVALID);
        }
        if input.get("created_at").is_none() {
          input["created_at"] = json!(0);
        }
        let template = parse(&input)?;
        let plan = self.plan_publish(&options).await?;
        call
          .authorize(&plan.relays, std::slice::from_ref(&plan.author))
          .await?;
        json!(
          self
            .publish_with_plan(template, &plan, &call.signal)
            .await?
        )
      }
      "outbox.query" | "outbox.subscribe" | "outbox.getEvent" => {
        let mut options: OutboxQueryOptions = options(message)?;
        let filters: Vec<Filter> = if op == "outbox.getEvent" {
          let id = field(message, "eventId")?;
          if call.permissions.is_none() {
            return Ok(Some(
              json!({"result":self.get_event_with_options(id,&options).await?}),
            ));
          }
          options.authors = options
            .author
            .iter()
            .filter(|author| !author.is_empty())
            .cloned()
            .collect();
          options.limit = Some(1);
          vec![Filter {
            ids: Some(vec![id.into()]),
            authors: (!options.authors.is_empty()).then(|| options.authors.clone()),
            ..Default::default()
          }]
        } else if message["filters"].is_object() {
          vec![parse(&message["filters"])?]
        } else {
          parse(&message["filters"])?
        };
        if filters.is_empty() {
          return Err(INVALID);
        }
        if op == "outbox.subscribe" {
          let sub = field(message, "subId")?;
          let registration = call.start("outbox", sub)?;
          let source = if call.permissions.is_some() {
            let plan = self.plan_read(&filters, &options).await?;
            call.authorize(&plan.relays, &[]).await?;
            self.subscribe_with_plan(filters, &plan)
          } else {
            self.subscribe(filters, &options)
          };
          stream_outbox(call, sub, registration, source);
          return Ok(None);
        }
        let plan = self.plan_read(&filters, &options).await?;
        call.authorize(&plan.relays, &[]).await?;
        let results = self
          .query_with_plan(filters, &options, &plan, &call.signal)
          .await?;
        if op == "outbox.query" {
          json!({"events":results})
        } else {
          json!({"result":results.first().ok_or(KehtoError::NotFound)?})
        }
      }
      _ => return Ok(None),
    };
    Ok(Some(result))
  }
}

#[async_trait]
impl KehtoService for KehtoResourceService {
  async fn handle_message(
    &self,
    call: &ServiceCall,
    message: &Value,
  ) -> KehtoResult<Option<Value>> {
    let id = field(message, "id")?;
    let batch = match call.operation.as_str() {
      "resource.info" => return Ok(Some(json!({"info":self.resource_info()}))),
      "resource.cancel" => {
        call.cancel("resource", id);
        return Ok(None);
      }
      "resource.bytes" => false,
      "resource.bytesMany" => true,
      _ => return Ok(None),
    };
    let urls = if batch {
      let Some(urls) = parse::<Vec<String>>(&message["urls"])
        .ok()
        .filter(|urls| !urls.is_empty())
      else {
        return Ok(Some(
          json!({"type":"resource.bytesMany.error","error":"invalid-request",
            "message":"resource.bytesMany requires a non-empty urls array"}),
        ));
      };
      if urls.len() > call.capacity.get() {
        return Ok(Some(
          json!({"type":"resource.bytesMany.error","error":"too-large",
          "message":format!("resource.bytesMany exceeds {} URLs",call.capacity.get())}),
        ));
      }
      urls
    } else {
      let Some(url) = message["url"].as_str() else {
        return Ok(Some(
          json!({"type":"resource.bytes.error","error":"invalid-request",
          "message":"resource.bytes requires a URL"}),
        ));
      };
      vec![url.to_owned()]
    };
    let registration = call.start("resource", id)?;
    let call = call.clone();
    let init = ResourceFetchInit {
      signal: (*registration.signal).clone(),
      authorize_network: Some(Arc::new(move |url| {
        let call = call.clone();
        Box::pin(async move {
          call
            .authorize(&[url.to_string()], &[])
            .await
            .map_err(|_| ResourceServiceError::Authorization)?;
          Ok(call.signal)
        })
      })),
    };
    let mut items = Vec::new();
    for url in urls {
      let result = self.fetch(&url, &init).await;
      if init.signal.is_cancelled() {
        return Ok(None);
      }
      // The Kehto shell SDK decodes a padded base64 string, including in batch replies.
      let ok = result.is_ok();
      let mut item = match result {
        Ok(data) => json!({"blob":STANDARD.encode(data.bytes),"mime":data.mime_type}),
        Err(error) => json!({"error":json!(error)["code"],"message":error.to_string()}),
      };
      if !batch {
        if !ok {
          item["type"] = json!("resource.bytes.error");
        }
        return Ok(Some(item));
      }
      item["ok"] = json!(ok);
      item["url"] = json!(url);
      items.push(item);
    }
    Ok(Some(json!({"items":items})))
  }
}

#[cfg(test)]
mod tests;
