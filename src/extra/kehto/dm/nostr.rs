use super::*;
use crate::common::helpers::{
  get_conversation_participants, is_valid_legacy_message, is_wrapped_message,
};
use crate::extra::messages::{
  LegacyMessageHistoryOptions, LegacyMessageSendRequest, LegacyMessagesClient,
  LegacyMessagesClientOptions, LegacyReadMessagesOptions, MessageError, MessageLifecycle,
  MessageOperationOptions, MessagePool, MessageRelayError, PreparedLegacyMessage,
  PreparedWrappedMessage, RecipientSupport, WrappedMessageHistoryOptions,
  WrappedMessageSendRequest, WrappedMessagesClient, WrappedMessagesClientOptions,
};
use futures_util::FutureExt;
use std::sync::atomic::AtomicUsize;

#[derive(Clone)]
pub struct NostrMessageProtocolOptions {
  pub context: KehtoContext,
  pub decryption_timeout: Option<Duration>,
  pub action_timeout: Duration,
  pub mirror_expiration: bool,
}

impl From<&KehtoContext> for NostrMessageProtocolOptions {
  fn from(ctx: &KehtoContext) -> Self {
    Self {
      context: ctx.clone(),
      decryption_timeout: None,
      action_timeout: Duration::from_secs(120),
      mirror_expiration: false,
    }
  }
}

#[derive(Clone)]
pub struct DmApprovalOptions {
  pub approve: Option<KehtoApproval>,
  pub action_timeout: Duration,
}
impl Default for DmApprovalOptions {
  fn default() -> Self {
    Self {
      approve: None,
      action_timeout: Duration::from_secs(120),
    }
  }
}

pub async fn approve_message(
  config: &DmApprovalOptions,
  template: EventTemplate,
  context: &DmOperationContext,
) -> KehtoResult<()> {
  let approve = config.approve.as_ref().ok_or(KehtoError::NoApproval)?;
  approved(&context.signal, async {
    let accepted = tokio::time::timeout(
      config.action_timeout,
      approve(KehtoSignRequest {
        template,
        window_id: context.window_id.clone(),
      }),
    )
    .await
    .map_err(|_| KehtoError::Timeout)?;
    if context.signal.is_cancelled() {
      return Err(KehtoError::Revoked);
    }
    if !accepted {
      return Err(KehtoError::Denied);
    }
    Ok(())
  })
  .await
}

pub fn create_client_protocol(
  config: &NostrMessageProtocolOptions,
  id: impl Into<String>,
  create: impl Fn(KehtoAccount) -> Option<DmSession> + Send + Sync + 'static,
) -> DmProtocolAdapter {
  let retained = Arc::new(Mutex::new(None::<(KehtoAccount, Option<DmSession>)>));
  let current = retained.clone();
  let create = Arc::new(create);
  let stream = config
    .context
    .account
    .clone()
    .distinct_until_changed()
    .switch_map(move |next| {
      let old = current.lock().take();
      if let Some((account, session)) = &old
        && Some(account) == next.as_ref()
      {
        *current.lock() = old.clone();
        return configured(session.clone());
      }
      let session = next.as_ref().and_then(|account| create(account.clone()));
      *current.lock() = next.map(|account| (account, session.clone()));
      // Notify subscribers first, so retiring a client cannot finish a stale operation.
      configured(session)
        .do_finally(move || {
          if let Some((_, Some(previous))) = old {
            previous.dispose();
          }
        })
        .into_cloneable_boxed()
    })
    .into_cloneable_boxed();
  DmProtocolAdapter::new(id, stream).with_close(move || {
    let session = retained.lock().take();
    if let Some((_, Some(old))) = session {
      old.dispose();
    }
  })
}

#[derive(Clone)]
pub(crate) struct KehtoMessagePool(pub Arc<dyn KehtoPool>);
fn relay_error(error: KehtoError) -> MessageError {
  MessageRelayError(Arc::new(error)).into()
}
#[async_trait]
impl MessagePool for KehtoMessagePool {
  fn request(&self, relays: Vec<String>, filters: Vec<Filter>) -> Rx<Event, MessageError> {
    self
      .0
      .request(relays, filters)
      .map_err(relay_error)
      .into_cloneable_boxed()
  }

  fn subscription(&self, relays: Vec<String>, filters: Vec<Filter>) -> Rx<Event, MessageError> {
    self
      .0
      .req(relays, filters)
      .filter_map(|message| match message {
        RelayMessage::Event { event, .. } => Some(event),
        _ => None,
      })
      .map_err(relay_error)
      .into_cloneable_boxed()
  }

  async fn publish(&self, relays: Vec<String>, event: Event) -> Result<(), MessageError> {
    let results = self.0.publish(relays, event).await.map_err(relay_error)?;
    super::super::pool::require_acceptance(results)
      .map(drop)
      .map_err(relay_error)
  }
}

impl From<RecipientSupport> for DmProtocolSupport {
  fn from(value: RecipientSupport) -> Self {
    match value {
      RecipientSupport::Supported => Self::Supported,
      RecipientSupport::Unsupported => Self::Unsupported,
      RecipientSupport::Unknown => Self::Unknown,
    }
  }
}

#[derive(Clone)]
enum Client {
  Legacy(LegacyMessagesClient),
  Wrapped(WrappedMessagesClient),
}

impl Client {
  fn owner(&self) -> &str {
    match self {
      Self::Legacy(client) => client.pubkey(),
      Self::Wrapped(client) => client.pubkey(),
    }
  }
  async fn start(&self) -> Result<(), MessageError> {
    match self {
      Self::Legacy(client) => client.start(),
      Self::Wrapped(client) => client.start().await,
    }
  }
  fn stop(&self) {
    match self {
      Self::Legacy(client) => client.stop(),
      Self::Wrapped(client) => client.stop(),
    }
  }
  fn dispose(&self) {
    match self {
      Self::Legacy(client) => client.dispose(),
      Self::Wrapped(client) => client.dispose(),
    }
  }

  fn normalize(&self, event: Event) -> KehtoResult<DmProtocolMessage> {
    let participants = get_conversation_participants(&event).map_err(failed)?;
    let content = match self {
      Self::Legacy(client) => client
        .plaintext(&event.id)
        .ok_or(KehtoError::Invalid("Legacy message has not been decrypted"))?,
      Self::Wrapped(_) => event.content,
    };
    let status = if event.pubkey == self.owner() {
      DmMessageStatus::Sent
    } else {
      DmMessageStatus::Received
    };
    Ok(DmProtocolMessage {
      id: event.id,
      content,
      created_at: event.created_at,
      participants,
      sender_pubkey: event.pubkey,
      conversation: None,
      status,
    })
  }
}

#[derive(Clone)]
enum Prepared {
  Legacy(PreparedLegacyMessage),
  Wrapped(PreparedWrappedMessage),
}

impl Prepared {
  fn message(&self) -> Event {
    match self {
      Self::Legacy(prepared) => prepared.message.clone(),
      Self::Wrapped(prepared) => prepared.message.clone(),
    }
  }
  async fn publish(&self, options: MessageOperationOptions) -> Result<Event, MessageError> {
    match self {
      Self::Legacy(prepared) => prepared.publish_with_options(options).await,
      Self::Wrapped(prepared) => prepared.publish_with_options(options).await,
    }
  }
}

struct Loading {
  client: Client,
  readers: AtomicUsize,
  starting: tokio::sync::Mutex<()>,
}
struct Reader(Arc<Loading>);
impl Reader {
  async fn start(loading: Arc<Loading>) -> KehtoResult<Self> {
    let _start = loading.starting.lock().await;
    let first = loading.readers.fetch_add(1, Ordering::AcqRel) == 0;
    let reader = Self(loading.clone());
    if first {
      loading.client.start().await.map_err(failed)?;
    }
    Ok(reader)
  }
}
impl Drop for Reader {
  fn drop(&mut self) {
    if self.0.readers.fetch_sub(1, Ordering::AcqRel) == 1 {
      self.0.client.stop();
    }
  }
}

struct NostrSession {
  client: Client,
  approval: DmApprovalOptions,
  preparations: DmPreparationCache<Prepared>,
  loading: Option<Arc<Loading>>,
  capacity: Capacity,
}

impl NostrSession {
  fn create(
    client: Client,
    approval: DmApprovalOptions,
    manage: bool,
    capacity: Capacity,
  ) -> DmSession {
    let loading = manage.then(|| {
      Arc::new(Loading {
        client: client.clone(),
        readers: AtomicUsize::new(0),
        starting: Default::default(),
      })
    });
    Arc::new(Self {
      client,
      approval,
      preparations: Default::default(),
      loading,
      capacity,
    })
  }

  fn recipient(&self, request: &DmSendRequest) -> KehtoResult<String> {
    if request.recipients.is_empty()
      || request
        .recipients
        .iter()
        .any(|key| !helpers::is_hex_key(key))
    {
      return Err(KehtoError::Invalid("Invalid recipients"));
    }
    let peers = request
      .recipients
      .iter()
      .filter(|peer| *peer != self.client.owner())
      .collect::<IndexSet<_>>();
    if peers.len() > 1 {
      return Err(KehtoError::Invalid("Legacy messages require one recipient"));
    }
    Ok(
      peers
        .first()
        .map_or_else(|| self.client.owner().to_owned(), |key| (*key).clone()),
    )
  }
}

#[async_trait]
impl DmProtocolSession for NostrSession {
  fn owner_pubkey(&self) -> &str {
    self.client.owner()
  }

  async fn discover(
    &self,
    request: &DmSendRequest,
    context: &DmOperationContext,
  ) -> KehtoResult<DmProtocolAvailability> {
    approved(&context.signal, async {
      Ok(match &self.client {
        Client::Legacy(client) => {
          let item = client
            .discover(&self.recipient(request)?)
            .await
            .map_err(failed)?;
          DmProtocolAvailability {
            support: item.support.into(),
            has_fallback: item.has_fallback,
            can_send: client.signer().is_some_and(|s| s.supports_nip04()) && item.can_send,
            recipients: vec![DmRecipientSupport {
              recipient: item.recipient,
              support: item.support.into(),
              relays: item.relays,
            }],
          }
        }
        Client::Wrapped(client) => {
          let result = client.discover(&request.recipients).await.map_err(failed)?;
          DmProtocolAvailability {
            support: result.support.into(),
            can_send: result.can_send,
            has_fallback: false,
            recipients: result
              .recipients
              .into_iter()
              .map(|item| DmRecipientSupport {
                recipient: item.recipient,
                support: item.support.into(),
                relays: item.relays.unwrap_or_default(),
              })
              .collect(),
          }
        }
      })
    })
    .await
  }

  fn messages(&self, context: DmReadContext) -> Rx<DmProtocolMessage, KehtoError> {
    let client = self.client.clone();
    let loading = self.loading.clone();
    let capacity = self.capacity;
    rx::try_cold(move || {
      let client = client.clone();
      let context = context.clone();
      let managed = loading.is_some();
      let live = loading
        .clone()
        .filter(|_| !context.history && !context.signal.is_cancelled());
      let cancellation = context.signal.clone();
      // Subscribe to the store first. Starting a receiver may publish immediately,
      // and the live stream must remain readable while startup is pending.
      let read = rx::primed(async_stream::try_stream! {
        let signal=context.signal.clone();
        if signal.is_cancelled(){return;}
        match &client {
          Client::Legacy(legacy)=>{
            if context.history {
              legacy.load_history(LegacyMessageHistoryOptions{signal:signal.clone(),..Default::default()}).await.map_err(failed)?;
            }
            if managed{
              let mut events=rx::try_bounded(legacy.read_messages(LegacyReadMessagesOptions {history:context.history,signal}),capacity);
              while let Some(event)=events.next().await {yield client.normalize(event.map_err(failed)?)?;}
            }else{
              let mut events=rx::bounded(legacy.messages(),capacity);
              let mut seen=HashSet::new();
              while let Some(batch)=tokio::select!{biased;_=signal.cancelled()=>None,event=events.next()=>event}{
                for event in batch?{
                  if is_valid_legacy_message(&event)&&legacy.plaintext(&event.id).is_some()&&seen.insert(event.id.clone()){
                    yield client.normalize(event)?;
                  }
                }
                if context.history {break;}
              }
            }
          }
          Client::Wrapped(wrapped)=>{
            if context.history {
              wrapped.load_history(WrappedMessageHistoryOptions {signal:signal.clone(),..Default::default()}).await.map_err(failed)?;
              wrapped.unlock(None,MessageOperationOptions {signal}).await.map_err(failed)?;
              for event in wrapped.rumor_store().get_by_filters(&wrapped.message_filters()){
                if is_wrapped_message(&event){yield client.normalize(event)?;}
              }
            }else {
              let mut events=rx::bounded(wrapped.rumor_store().filters(&wrapped.message_filters(), false),capacity);
              while let Some(next)=tokio::select!{biased;_=signal.cancelled()=>None,event=events.next()=>event}{
                let event=next?;
                if is_wrapped_message(&event){yield client.normalize(event)?;}
              }
            }
          }
        }
      });
      let Some(loading) = live else {
        return read;
      };
      let start = rx::primed(futures_util::stream::once(async move {
        let _reader = Reader::start(loading).await?;
        std::future::pending::<KehtoResult<DmProtocolMessage>>().await
      }));
      rx::primed(
        futures_util::stream::select(read, start).take_until(cancellation.cancelled_owned()),
      )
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
    let options = MessageOperationOptions {
      signal: context.signal.clone(),
    };
    let prepared = self
      .preparations
      .prepare(request, context.window_id.as_deref(), || async {
        let (kind, recipients) = match &self.client {
          Client::Legacy(_) => (4, vec![self.recipient(request)?]),
          Client::Wrapped(_) => (
            14,
            request
              .recipients
              .iter()
              .cloned()
              .collect::<IndexSet<_>>()
              .into_iter()
              .collect(),
          ),
        };
        let template = EventTemplate {
          kind,
          created_at: helpers::unix_now(),
          content: request.content.clone(),
          tags: recipients
            .iter()
            .map(|recipient| vec!["p".into(), recipient.clone()])
            .collect(),
        };
        approve_message(&self.approval, template, context).await?;
        match &self.client {
          Client::Legacy(client) => {
            let input = LegacyMessageSendRequest {
              recipient: recipients[0].clone(),
              content: request.content.clone(),
              ..Default::default()
            };
            client
              .prepare_send_with_options(input, options.clone())
              .await
              .map(Prepared::Legacy)
              .map_err(failed)
          }
          Client::Wrapped(client) => {
            let input = WrappedMessageSendRequest {
              recipients,
              content: request.content.clone(),
              ..Default::default()
            };
            client
              .prepare_send_with_options(input, options.clone())
              .await
              .map(Prepared::Wrapped)
              .map_err(failed)
          }
        }
      })
      .await?;
    let preview = self.client.normalize(prepared.message())?;
    let client = self.client.clone();
    Ok(DmPreparedSend::new(Some(preview.clone()), move || {
      let client = client.clone();
      let preview = preview.clone();
      let prepared = prepared.clone();
      let options = options.clone();
      async move {
        match prepared.publish(options).await {
          Ok(event) => client.normalize(event),
          Err(MessageError::Incomplete(error)) => {
            // A partial publication still refers to the same prepared rumor.
            let protocol_message = preview;
            let publications = error
              .publications
              .iter()
              .map(|record| DmPublicationResult {
                recipient: record.recipient.clone(),
                event_id: record.event_id.clone(),
                accepted: record.accepted,
                error: record.error.clone(),
              })
              .collect();
            Err(KehtoError::DmPublication(Arc::new(
              DmPublicationError::new(protocol_message, publications),
            )))
          }
          Err(error) => Err(failed(error)),
        }
      }
    }))
  }

  fn dispose(&self) {
    self.preparations.clear();
    if self.loading.is_some() {
      self.client.dispose();
    }
  }
}

fn from_account(config: NostrMessageProtocolOptions, wrapped: bool) -> DmProtocolAdapter {
  let id = if wrapped { "nip17" } else { "nip04" };
  let settings = config.clone();
  create_client_protocol(&config, id, move |account| {
    let context = &settings.context;
    let pool = Arc::new(KehtoMessagePool(context.pool.clone()));
    let decryption_cache = rx::first_value_from(context.decryption_cache.clone())
      .now_or_never()
      .and_then(Result::ok)
      .flatten();
    let client = if wrapped {
      if !account.signer.supports_nip44() {
        return None;
      }
      let mut options =
        WrappedMessagesClientOptions::new(account.pubkey, context.event_store.clone(), pool);
      options.signer = Some(account.signer);
      options.auto_unlock = true;
      options.fallback_stream = Some(context.fallback_relays.clone());
      options.timeout = context.timeout;
      if let Some(timeout) = settings.decryption_timeout {
        options.decryption_timeout = timeout;
      }
      options.decryption_cache = decryption_cache;
      options.action_timeout = settings.action_timeout;
      Client::Wrapped(WrappedMessagesClient::new(options).ok()?)
    } else {
      if !account.signer.supports_nip04() {
        return None;
      }
      let mut options =
        LegacyMessagesClientOptions::new(account.pubkey, context.event_store.clone(), pool);
      options.signer = Some(account.signer);
      options.auto_unlock = true;
      options.fallback_stream = Some(context.fallback_relays.clone());
      options.timeout = context.timeout;
      options.decryption_timeout = settings.decryption_timeout;
      options.decryption_cache = decryption_cache;
      options.action_timeout = settings.action_timeout;
      options.mirror_expiration = settings.mirror_expiration;
      Client::Legacy(LegacyMessagesClient::new(options).ok()?)
    };
    Some(NostrSession::create(
      client,
      DmApprovalOptions {
        approve: context.approve.clone(),
        action_timeout: settings.action_timeout,
      },
      true,
      context.capacity,
    ))
  })
}

pub fn create_wrapped_message_protocol(
  config: impl Into<NostrMessageProtocolOptions>,
) -> DmProtocolAdapter {
  from_account(config.into(), true)
}

#[derive(Clone)]
pub enum LegacyMessageProtocolOptions {
  Client {
    client: Rx<Option<LegacyMessagesClient>>,
    approval: DmApprovalOptions,
  },
  Owned {
    client_options: Box<LegacyMessagesClientOptions>,
    approval: DmApprovalOptions,
  },
}

#[derive(Clone)]
pub struct LegacyMessageProtocol {
  pub client: Rx<Option<LegacyMessagesClient>>,
  pub adapter: DmProtocolAdapter,
}
impl std::ops::Deref for LegacyMessageProtocol {
  type Target = DmProtocolAdapter;
  fn deref(&self) -> &Self::Target {
    &self.adapter
  }
}

pub trait LegacyProtocolSource {
  type Protocol;
  fn into_protocol(self) -> Self::Protocol;
}

impl LegacyProtocolSource for &KehtoContext {
  type Protocol = DmProtocolAdapter;
  fn into_protocol(self) -> Self::Protocol {
    from_account(self.into(), false)
  }
}

impl LegacyProtocolSource for NostrMessageProtocolOptions {
  type Protocol = DmProtocolAdapter;
  fn into_protocol(self) -> Self::Protocol {
    from_account(self, false)
  }
}

fn start_owned(client: LegacyMessagesClient) -> Rx<Option<LegacyMessagesClient>> {
  rx::defer(move || {
    let active = client.start().is_ok();
    if !active {
      client.dispose();
    }
    configured(active.then(|| client.clone()))
  })
}

impl LegacyProtocolSource for LegacyMessageProtocolOptions {
  type Protocol = KehtoResult<LegacyMessageProtocol>;
  fn into_protocol(self) -> Self::Protocol {
    let (source, owned, approval) = match self {
      Self::Client { client, approval } => (client, None, approval),
      Self::Owned {
        client_options,
        approval,
      } => {
        let client = LegacyMessagesClient::new(*client_options).map_err(failed)?;
        let source = start_owned(client.clone());
        (source, Some(client), approval)
      }
    };
    let (stream, invalidate) = until_closed(source);
    let client = rx::share_replay(
      stream.distinct_until_changed().into_cloneable_boxed(),
      1,
      false,
    );
    let session = rx::switch_map(client.clone(), move |client| {
      let Some(client) = client else {
        return configured(None);
      };
      let approval = approval.clone();
      client
        .lifecycle()
        .distinct_until_changed()
        .map(move |lifecycle| {
          (lifecycle == MessageLifecycle::Running).then(|| {
            NostrSession::create(
              Client::Legacy(client.clone()),
              approval.clone(),
              false,
              Capacity::new(1024).expect("positive event capacity"),
            )
          })
        })
        .into_cloneable_boxed()
    });
    let adapter =
      DmProtocolAdapter::new("nip04", rx::share_replay(session, 1, false)).with_close(move || {
        invalidate();
        if let Some(client) = &owned {
          client.dispose();
        }
      });
    Ok(LegacyMessageProtocol { client, adapter })
  }
}

pub fn create_legacy_message_protocol<C: LegacyProtocolSource>(config: C) -> C::Protocol {
  config.into_protocol()
}
#[cfg(test)]
mod tests;
