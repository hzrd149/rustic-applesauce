use super::*;
use tokio::sync::{broadcast, oneshot};

pub type DmDiscovery = Arc<
  dyn Fn(DmSendRequest, DmOperationContext) -> BoxFuture<'static, KehtoResult<DmProtocolAvailability>>
    + Send
    + Sync,
>;
pub type SharedDmAdapter = Arc<dyn DmAdapter>;

pub struct DmAdapterProtocolOptions {
  pub id: String,
  pub adapter: Rx<Option<SharedDmAdapter>>,
  pub discover: Option<DmDiscovery>,
  pub supports_groups: Option<bool>,
  pub close_adapter: bool,
  pub capacity: Capacity,
}

impl DmAdapterProtocolOptions {
  pub fn new(id: impl Into<String>, adapter: SharedDmAdapter) -> Self {
    Self {
      id: id.into(),
      adapter: configured(Some(adapter)),
      discover: None,
      supports_groups: None,
      close_adapter: true,
      capacity: Capacity::new(1024).expect("positive event capacity"),
    }
  }
}

#[derive(Default)]
struct Conversations {
  by_id: HashMap<String, DmConversation>,
  direct: HashMap<BTreeSet<String>, String>,
}

#[derive(Clone)]
struct AdapterSession {
  adapter: SharedDmAdapter,
  conversations: Arc<Mutex<Conversations>>,
  owner: String,
  groups: bool,
  discover: Option<DmDiscovery>,
  capacity: Capacity,
}

struct NativeSubscription {
  id: String,
  adapter: SharedDmAdapter,
}
impl Drop for NativeSubscription {
  fn drop(&mut self) {
    self.adapter.unsubscribe(&self.id);
  }
}

impl AdapterSession {
  async fn conversations(
    &self,
    context: &DmOperationContext,
    until: Option<&str>,
  ) -> KehtoResult<Vec<String>> {
    let mut ids = Vec::new();
    let mut cursors = HashSet::new();
    let mut query = DmQuery::default();
    loop {
      let page = approved(&context.signal, self.adapter.conversations(query.clone())).await?;
      for conversation in page.conversations {
        let id = conversation.id.clone();
        let mut index = self.conversations.lock();
        if conversation.kind == DmConversationKind::Direct {
          let key = conversation
            .participants
            .iter()
            .map(|p| p.pubkey.clone())
            .chain([self.owner.clone()])
            .collect();
          index.direct.insert(key, id.clone());
        }
        index.by_id.insert(id.clone(), conversation);
        if until == Some(&id) {
          return Ok(ids);
        }
        ids.push(id);
      }
      let Some(next) = page.cursor.filter(|cursor| !cursor.is_empty()) else {
        return Ok(ids);
      };
      if !cursors.insert(next.clone()) {
        return Err(KehtoError::Invalid(
          "DM adapter repeated a conversation cursor",
        ));
      }
      query.cursor = Some(next);
    }
  }

  async fn normalize(
    &self,
    message: DmMessage,
    context: &DmOperationContext,
    recipients: &[String],
  ) -> KehtoResult<DmProtocolMessage> {
    let id = message.conversation_id;
    if !self.conversations.lock().by_id.contains_key(&id) {
      self.conversations(context, Some(&id)).await?;
    }
    let index = self.conversations.lock();
    let conversation = index.by_id.get(&id);
    let peers = conversation
      .map(|c| {
        c.participants
          .iter()
          .map(|p| p.pubkey.clone())
          .collect::<Vec<_>>()
      })
      .unwrap_or_else(|| recipients.to_vec());
    let participants: Vec<_> = std::iter::once(self.owner.clone())
      .chain(peers)
      .collect::<IndexSet<_>>()
      .into_iter()
      .collect();
    if conversation.is_none() && participants.len() < 2 && !recipients.contains(&self.owner) {
      return Err(KehtoError::Invalid(
        "DM adapter did not provide conversation participants",
      ));
    }
    let group = conversation.map_or_else(
      || id.starts_with("group:"),
      |c| c.kind == DmConversationKind::Group,
    );
    Ok(DmProtocolMessage {
      id: message.id,
      sender_pubkey: message.sender_pubkey,
      created_at: message.created_at,
      content: message.content,
      status: message.status,
      participants,
      conversation: group.then_some(DmProtocolConversation {
        id,
        kind: DmConversationKind::Group,
      }),
    })
  }

  async fn live(&self) -> KehtoResult<(NativeSubscription, broadcast::Receiver<DmMessage>)> {
    let (events, receiver) = broadcast::channel(self.capacity.get());
    let (ready, pending) = oneshot::channel();
    let adapter = self.adapter.clone();
    tokio::spawn(async move {
      let callback = Arc::new(move |message| {
        let _ = events.send(message);
      });
      let result = adapter.subscribe(DmQuery::default(), callback).await;
      // Even if cancellation wins during setup, the returned handle still runs its teardown.
      let _ = ready.send(result.map(|id| NativeSubscription { adapter, id }));
    });
    let subscription = pending.await.map_err(|_| KehtoError::Closed)??;
    Ok((subscription, receiver))
  }
}

#[async_trait]
impl DmProtocolSession for AdapterSession {
  fn owner_pubkey(&self) -> &str {
    &self.owner
  }

  async fn discover(
    &self,
    request: &DmSendRequest,
    context: &DmOperationContext,
  ) -> KehtoResult<DmProtocolAvailability> {
    if !self.groups
      && request
        .recipients
        .iter()
        .filter(|key| *key != &self.owner)
        .count()
        > 1
    {
      return Ok(DmProtocolAvailability::default());
    }
    if let Some(discover) = &self.discover {
      return discover(request.clone(), context.clone()).await;
    }
    Ok(DmProtocolAvailability {
      can_send: true,
      ..Default::default()
    })
  }

  fn messages(&self, context: DmReadContext) -> Rx<DmProtocolMessage, KehtoError> {
    let session = self.clone();
    rx::try_cold(move || {
      let session = session.clone();
      let context = context.clone();
      async_stream::try_stream! {
        if context.history {
          for id in session.conversations(&context,None).await?{
            let mut query=DmQuery {conversation_id:Some(id),..Default::default()};
            let mut cursors=HashSet::new();
            loop {
              let page=approved(&context.signal,session.adapter.messages(query.clone())).await?;
              for message in page.messages {yield session.normalize(message,&context,&[]).await?;}
              let Some(next)=page.cursor.filter(|cursor|!cursor.is_empty())else{break;};
              if !cursors.insert(next.clone()){Err(KehtoError::Invalid("DM adapter repeated a message cursor"))?;}
              query.cursor=Some(next);
            }
          }
        }else{
          let (_registration,mut receiver)=approved(&context.signal,session.live()).await?;
          loop {
            let item=tokio::select!{
              biased;
              _=context.signal.cancelled()=>break,
              result=receiver.recv()=>result,
            };
            match item {
              Ok(message)=>yield session.normalize(message,&context,&[]).await?,
              Err(broadcast::error::RecvError::Lagged(count))=>Err(KehtoError::Lagged(count))?,
              Err(broadcast::error::RecvError::Closed)=>break,
            }
          }
        }
      }
    })
  }

  async fn prepare_send(
    &self,
    request: &DmSendRequest,
    context: &DmOperationContext,
  ) -> KehtoResult<DmPreparedSend> {
    if context.signal.is_cancelled() {
      return Err(KehtoError::Revoked);
    }
    let mut request = request.clone();
    if request.conversation_id.is_none() {
      let key = request
        .recipients
        .iter()
        .cloned()
        .chain([self.owner.clone()])
        .collect::<BTreeSet<_>>();
      request.conversation_id = self.conversations.lock().direct.get(&key).cloned();
    }
    let session = self.clone();
    let context = context.clone();
    Ok(DmPreparedSend::new(None, move || {
      let request = request.clone();
      let session = session.clone();
      let context = context.clone();
      async move {
        let peers = request.recipients.clone();
        let message = approved(&context.signal, session.adapter.send(request)).await?;
        session.normalize(message, &context, &peers).await
      }
    }))
  }
}

#[derive(Clone)]
struct Adapter(SharedDmAdapter);
impl PartialEq for Adapter {
  fn eq(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.0, &other.0)
  }
}

pub fn create_dm_adapter_protocol(options: DmAdapterProtocolOptions) -> DmProtocolAdapter {
  let DmAdapterProtocolOptions {
    id,
    adapter,
    discover,
    supports_groups,
    close_adapter,
    capacity,
  } = options;
  let adapters = Arc::new(Mutex::new(Vec::<Adapter>::new()));
  let tracked = adapters.clone();
  let current = Arc::new(Mutex::new(None::<Arc<AdapterSession>>));
  let mut seen = false;
  let session = adapter
    .map(|next| next.map(Adapter))
    .distinct_until_changed()
    .switch_map(move |next| {
      let invalidate = std::mem::replace(&mut seen, true);
      let Some(next) = next else {
        current.lock().take();
        return configured(None);
      };
      if close_adapter {
        let mut all = tracked.lock();
        if !all.contains(&next) {
          all.push(next.clone());
        }
      }
      let current = current.clone();
      let discover = discover.clone();
      rx::cold(move || {
        let current = current.clone();
        let discover = discover.clone();
        let adapter = next.0.clone();
        futures_util::stream::once(async move {
          let status = adapter.status().await.ok().filter(|s| s.available)?;
          let owner = status.owner_pubkey.filter(|s| !s.is_empty())?;
          let mut session = current.lock();
          if let Some(existing) = session.as_ref()
            && existing.owner == owner
            && Arc::ptr_eq(&adapter, &existing.adapter)
          {
            return Some(existing.clone() as DmSession);
          }
          let groups =
            supports_groups.unwrap_or_else(|| status.capabilities.iter().any(|c| c == "group"));
          let next = Arc::new(AdapterSession {
            adapter,
            conversations: Default::default(),
            owner,
            groups,
            discover,
            capacity,
          });
          *session = Some(next.clone());
          Some(next as DmSession)
        })
      })
      .start_with(invalidate.then_some(None))
      .into_cloneable_boxed()
    })
    .into_cloneable_boxed();
  DmProtocolAdapter::new(id, session).with_close(move || {
    let owned = std::mem::take(&mut *adapters.lock());
    for adapter in owned {
      adapter.0.close();
    }
  })
}
#[cfg(test)]
mod tests;
