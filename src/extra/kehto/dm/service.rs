use super::*;
use serde_json::{Value, json};

#[derive(Clone)]
pub struct KehtoDmService {
  pub adapter: MultiProtocolDmAdapter,
  owners: Arc<Mutex<HashMap<String, String>>>,
}

pub fn create_kehto_dm_service(
  ctx: &KehtoContext,
  options: Option<KehtoDmOptions>,
) -> KehtoResult<KehtoDmService> {
  if !ctx.decrypt {
    return Err(KehtoError::Invalid(
      "The DM service exposes message content to napplets. Set decrypt to true to enable it",
    ));
  }
  let config = options.unwrap_or_else(|| KehtoDmOptions {
    protocols: vec![
      create_wrapped_message_protocol(ctx),
      create_legacy_message_protocol(ctx),
    ],
    routing_timeout: ctx.timeout,
    capacity: ctx.capacity,
    ..Default::default()
  });
  let DmServiceOptions { adapter } = create_dm_options(config)?;
  Ok(KehtoDmService {
    adapter,
    owners: Default::default(),
  })
}

struct Registration {
  owners: Arc<Mutex<HashMap<String, String>>>,
  id: String,
}
impl Registration {
  fn deliver(&self, call: &ServiceCall, message: DmMessage) {
    if self.owners.lock().get(&self.id) == Some(&call.window_id) {
      call.send(&json!({"type":"dm.message","subscriptionId":self.id,"message":message}));
    }
  }
}
impl Drop for Registration {
  fn drop(&mut self) {
    self.owners.lock().remove(&self.id);
  }
}

#[async_trait]
impl KehtoService for KehtoDmService {
  fn on_window_destroyed(&self, id: &str) -> KehtoResult<()> {
    let ids = self
      .owners
      .lock()
      .iter()
      .filter(|(_, owner)| *owner == id)
      .map(|(key, _)| key.clone())
      .collect::<Vec<_>>();
    for subscription in ids {
      self.owners.lock().remove(&subscription);
      self.adapter.unsubscribe(&subscription);
    }
    Ok(())
  }
  fn on_unregistered(&self) -> KehtoResult<()> {
    self.owners.lock().clear();
    self.adapter.close();
    Ok(())
  }
  async fn handle_message(
    &self,
    call: &ServiceCall,
    message: &Value,
  ) -> KehtoResult<Option<Value>> {
    let window = Some(call.window_id.clone());
    let operation = call.operation.as_str();
    // Validate the request before asking a permission-enabled host to plan it.
    if call.permissions.is_some() && operation == "dm.send" {
      let valid = message["recipients"].as_array().is_some_and(|peers| {
        !peers.is_empty()
          && peers.iter().all(|peer| {
            peer.as_str().is_some_and(|key| {
              helpers::is_hex_key(key) && !key.bytes().any(|b| b.is_ascii_uppercase())
            })
          })
      });
      if !valid || message["content"].as_str().is_none_or(str::is_empty) {
        return Err(KehtoError::Invalid("invalid recipient"));
      }
    }
    // The multi-protocol adapter cannot pre-commit every recipient's relay set.
    if call.permissions.is_some()
      && matches!(
        operation,
        "dm.messages" | "dm.conversations" | "dm.send" | "dm.subscribe"
      )
    {
      return Err(KehtoError::Invalid("unavailable"));
    }
    let query = || serde_json::from_value::<DmQuery>(message.clone()).map_err(failed);
    let response = match operation {
      "dm.status" => json!(self.adapter.status().await?),
      "dm.messages" => json!(self.adapter.messages_for(query()?, window).await?),
      "dm.conversations" => json!(self.adapter.conversations_for(query()?, window).await?),
      "dm.send" => {
        let request = serde_json::from_value(message.clone()).map_err(failed)?;
        json!({"ok":true,"message":self.adapter.send_for(request,window).await?})
      }
      "dm.subscribe" => {
        self
          .adapter
          .subscribe_scoped(query()?, window, |id| {
            let registration = Registration {
              owners: self.owners.clone(),
              id: id.to_owned(),
            };
            self
              .owners
              .lock()
              .insert(id.to_owned(), call.window_id.clone());
            if !call
              .send(&json!({"type":"dm.subscribe.result","id":message["id"],"subscriptionId":id}))
            {
              self.adapter.unsubscribe(id);
            }
            let target = call.clone();
            Arc::new(move |message| registration.deliver(&target, message))
          })
          .await?;
        return Ok(None);
      }
      "dm.unsubscribe" => {
        let id = message["subscriptionId"].as_str().unwrap_or_default();
        {
          let mut owners = self.owners.lock();
          if owners.get(id) != Some(&call.window_id) {
            return Err(KehtoError::Invalid("subscription not found"));
          }
          owners.remove(id);
        }
        self.adapter.unsubscribe(id);
        json!({"ok":true})
      }
      _ => return Ok(None),
    };
    Ok(Some(response))
  }
}
#[cfg(test)]
mod tests;
