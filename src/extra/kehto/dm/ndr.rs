use super::*;
use crate::extra::messages::ndr::{
  NdrClientLifecycle, NdrDeliveryState, NdrMessage, NdrMessagesClient, NdrMessagesClientOptions,
  NdrSendRequest, get_ndr_group_id,
};
use nostr_double_ratchet::CHAT_MESSAGE_KIND;

#[derive(Clone)]
pub enum NdrClientSource {
  Client(Rx<Option<NdrMessagesClient>>),
  Owned(Box<NdrMessagesClientOptions>),
}

#[derive(Clone)]
pub struct NdrMessageProtocolOptions {
  pub client: NdrClientSource,
  pub approval: DmApprovalOptions,
  pub discovery_timeout: Duration,
}

impl NdrMessageProtocolOptions {
  pub fn new(client: NdrClientSource) -> Self {
    Self {
      client,
      approval: Default::default(),
      discovery_timeout: Duration::from_secs(3),
    }
  }
}

#[derive(Clone)]
pub struct NdrMessageProtocol {
  pub client: Rx<Option<NdrMessagesClient>>,
  pub adapter: DmProtocolAdapter,
}
impl std::ops::Deref for NdrMessageProtocol {
  type Target = DmProtocolAdapter;
  fn deref(&self) -> &Self::Target {
    &self.adapter
  }
}

type Outcome = watch::Receiver<Option<KehtoResult<DmProtocolMessage>>>;

#[derive(Default)]
struct Publication(Mutex<Option<Outcome>>);

#[derive(Clone)]
struct NdrSession {
  client: NdrMessagesClient,
  approval: DmApprovalOptions,
  discovery_timeout: Duration,
  preparations: Arc<DmPreparationCache<Arc<Publication>>>,
}

enum Target {
  Direct(String),
  Group(String),
}
impl Target {
  fn id(&self) -> String {
    match self {
      Self::Direct(peer) => peer.clone(),
      Self::Group(id) => format!("group:{id}"),
    }
  }
}

impl NdrSession {
  fn normalize(&self, message: NdrMessage) -> KehtoResult<DmProtocolMessage> {
    let id = message.conversation_id;
    let group = get_ndr_group_id(&id);
    let members = if let Some(group) = group {
      self
        .client
        .history()
        .group(group)
        .ok_or(KehtoError::Invalid("NDR group roster is unavailable"))?
        .data
        .members
    } else {
      vec![id.clone()]
    };
    let participants = std::iter::once(self.client.pubkey().to_owned())
      .chain(members)
      .collect::<IndexSet<_>>()
      .into_iter()
      .collect();
    let conversation = group.is_some().then_some(DmProtocolConversation {
      id,
      kind: DmConversationKind::Group,
    });
    let status = match message.delivery {
      NdrDeliveryState::Received => DmMessageStatus::Received,
      NdrDeliveryState::Delivered | NdrDeliveryState::Seen => DmMessageStatus::Delivered,
      _ => DmMessageStatus::Sent,
    };
    Ok(DmProtocolMessage {
      id: message.id,
      content: message.content,
      created_at: message.created_at,
      sender_pubkey: message.sender,
      participants,
      conversation,
      status,
    })
  }

  fn target(&self, request: &DmSendRequest) -> KehtoResult<Target> {
    let owner = self.client.pubkey();
    if let Some(group) = request
      .conversation_id
      .as_deref()
      .and_then(get_ndr_group_id)
    {
      let record = self
        .client
        .history()
        .group(group)
        .filter(|r| !r.removed && r.data.accepted != Some(false))
        .ok_or(KehtoError::Invalid("NDR group is not joined"))?;
      let participants = request
        .recipients
        .iter()
        .map(String::as_str)
        .chain([owner])
        .collect::<HashSet<_>>();
      if participants.len() != record.data.members.len()
        || record
          .data
          .members
          .iter()
          .any(|key| !participants.contains(key.as_str()))
      {
        return Err(KehtoError::Invalid("NDR group does not match recipients"));
      }
      return Ok(Target::Group(group.to_owned()));
    }
    let peers = request
      .recipients
      .iter()
      .filter(|key| *key != owner)
      .collect::<BTreeSet<_>>();
    if peers.len() != 1 {
      return Err(KehtoError::Invalid(
        "NDR direct messages require one other recipient",
      ));
    }
    let peer = *peers.first().expect("checked one peer");
    if request
      .conversation_id
      .as_ref()
      .is_some_and(|id| !id.is_empty() && id != peer)
    {
      return Err(KehtoError::Invalid(
        "NDR conversation does not match recipients",
      ));
    }
    Ok(Target::Direct(peer.clone()))
  }

  async fn publish(
    &self,
    request: DmSendRequest,
    publication: Arc<Publication>,
  ) -> KehtoResult<DmProtocolMessage> {
    // Approval may take long enough for the group membership to change.
    let target = self.target(&request)?;
    let mut result = {
      let mut pending = publication.0.lock();
      pending
        .get_or_insert_with(|| {
          // A send may already have advanced a device's ratchet when an acknowledgement is lost.
          // Retain ambiguous failures as well as successes across retries.
          let (done, result) = watch::channel(None);
          let session = self.clone();
          tokio::spawn(async move {
            let input = NdrSendRequest {
              content: request.content,
              ..Default::default()
            };
            let sent = match target {
              Target::Direct(peer) => session.client.conversation(&peer).send(input).await,
              Target::Group(id) => session.client.group(&id).send(input).await,
            };
            done.send_replace(Some(
              sent
                .map_err(failed)
                .and_then(|message| session.normalize(message)),
            ));
          });
          result
        })
        .clone()
    };
    result
      .wait_for(Option::is_some)
      .await
      .map_err(|_| KehtoError::Closed)?
      .clone()
      .unwrap_or(Err(KehtoError::Closed))
  }
}

#[async_trait]
impl DmProtocolSession for NdrSession {
  fn owner_pubkey(&self) -> &str {
    self.client.pubkey()
  }

  async fn discover(
    &self,
    request: &DmSendRequest,
    context: &DmOperationContext,
  ) -> KehtoResult<DmProtocolAvailability> {
    approved(&context.signal, async {
      let Ok(target) = self.target(request) else {
        return Ok(Default::default());
      };
      let availability = |can_send, support| DmProtocolAvailability {
        can_send,
        support,
        ..Default::default()
      };
      match target {
        Target::Group(id) => first(self.client.group(&id).can_send(), self.discovery_timeout)
          .await
          .map(|enabled| availability(enabled, DmProtocolSupport::Supported)),
        Target::Direct(peer) => {
          let found = settle(
            self.client.conversation(&peer).peer_devices(),
            self.discovery_timeout,
          )
          .await;
          let support = match found {
            Some(devices) if devices.is_empty() => DmProtocolSupport::Unsupported,
            Some(_) => DmProtocolSupport::Supported,
            None => DmProtocolSupport::Unknown,
          };
          first(self.client.state(), self.discovery_timeout)
            .await
            .map(|state| {
              availability(
                state.can_send_private_messages && support != DmProtocolSupport::Unsupported,
                support,
              )
            })
        }
      }
    })
    .await
  }

  fn messages(&self, context: DmReadContext) -> Rx<DmProtocolMessage, KehtoError> {
    let session = self.clone();
    rx::try_cold(move || {
      let context = context.clone();
      let session = session.clone();
      async_stream::try_stream! {
        let history=session.client.history();
        let mut changes=rx::latest(history.changes());
        let mut seen=HashMap::new();
        while tokio::select!{biased;_=context.signal.cancelled()=>false,item=changes.next()=>item.is_some()}{
          for conversation in history.conversations(){
            for row in history.messages(&conversation.id){
              let message=session.normalize(row)?;
              let key=(message.conversation.as_ref().map(|g|g.id.clone()),message.id.clone());
              if seen.insert(key,message.clone()).as_ref()!=Some(&message){yield message;}
            }
          }
          if context.history{break;}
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
    let target = self.target(request)?;
    let key = serde_json::json!([context.window_id, target.id()]).to_string();
    let publication = self
      .preparations
      .prepare(request, Some(&key), || async {
        let template = EventTemplate {
          kind: CHAT_MESSAGE_KIND.into(),
          created_at: helpers::unix_now(),
          content: request.content.clone(),
          tags: request
            .recipients
            .iter()
            .map(|peer| vec!["p".into(), peer.clone()])
            .collect(),
        };
        approve_message(&self.approval, template, context).await?;
        Ok(Arc::new(Publication::default()))
      })
      .await?;
    let session = self.clone();
    let signal = context.signal.clone();
    let request = request.clone();
    Ok(DmPreparedSend::new(None, move || {
      let signal = signal.clone();
      let session = session.clone();
      let request = request.clone();
      let publication = publication.clone();
      async move { approved(&signal, session.publish(request, publication)).await }
    }))
  }
}

pub fn create_ndr_message_protocol(
  options: NdrMessageProtocolOptions,
) -> KehtoResult<NdrMessageProtocol> {
  let NdrMessageProtocolOptions {
    client,
    approval,
    discovery_timeout,
  } = options;
  let (source, owned) = match client {
    NdrClientSource::Client(stream) => (stream, None),
    NdrClientSource::Owned(settings) => {
      let client = NdrMessagesClient::new(*settings).map_err(failed)?;
      let start = client.clone();
      let stream = rx::cold(move || {
        let client = start.clone();
        async_stream::stream! {
          yield Some(client.clone());
          if client.start().await.is_err(){
            yield None;
            client.dispose();
          }
        }
      });
      (stream, Some(client))
    }
  };
  let (stream, invalidate) = until_closed(source);
  let client = rx::share_replay(
    stream.distinct_until_changed().into_cloneable_boxed(),
    1,
    false,
  );
  let current = Arc::new(Mutex::new(None::<Arc<NdrSession>>));
  let session = rx::switch_map(client.clone(), move |next| {
    let Some(client) = next else {
      current.lock().take();
      return configured(None);
    };
    let active = {
      let mut current = current.lock();
      if let Some(active) = current.as_ref().filter(|s| s.client == client) {
        active.clone()
      } else {
        let session = Arc::new(NdrSession {
          client: client.clone(),
          approval: approval.clone(),
          discovery_timeout,
          preparations: Default::default(),
        });
        *current = Some(session.clone());
        session
      }
    };
    client
      .lifecycle()
      .distinct_until_changed()
      .map(move |phase| (phase == NdrClientLifecycle::Ready).then(|| active.clone() as DmSession))
      .into_cloneable_boxed()
  });
  let adapter = DmProtocolAdapter::new("ndr", session).with_close(move || {
    invalidate();
    if let Some(client) = &owned {
      client.dispose();
    }
  });
  Ok(NdrMessageProtocol { adapter, client })
}

#[cfg(test)]
mod tests;
