use super::super::legacy::{advertised, direct_message_relays};
use super::super::{
  MessageError, MessageOperationOptions, RecipientSupport, bounded_work, with_fallback,
};
use super::WrappedMessagesClient;
use crate::Event;
use crate::common::factories::{
  FileMessageFactory, GiftWrapFactory, GiftWrapOptions, WrappedMessageFactory,
};
use crate::common::helpers::{FileMetadataFields, get_gift_wrap_seal};
use crate::factory::{Emoji, TextContentOptions};
use crate::helpers::{
  CachedEvent, Rumor, add_seen_relay, get_event_hash, is_hex_key, save_encrypted_content, unix_now,
};
use crate::rx::{self, ObservableExt};
use futures_util::future::join_all;
use indexmap::IndexSet;
use parking_lot::Mutex;
use std::fmt;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Default)]
pub struct WrappedMessageSendRequest {
  pub recipients: Vec<String>,
  pub content: String,
  pub emojis: Vec<Emoji>,
  pub file: Option<FileMetadataFields>,
  pub reply_to: Option<String>,
  pub expiration: Option<u64>,
  pub envelope_expiration: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WrappedMessageRecipientSupport {
  pub recipient: String,
  pub support: RecipientSupport,
  pub relays: Option<Vec<String>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WrappedMessageAvailability {
  pub can_send: bool,
  pub support: RecipientSupport,
  pub recipients: Vec<WrappedMessageRecipientSupport>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WrappedPublicationState {
  Prepared,
  Publishing,
  Accepted,
  Failed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WrappedMessagePublicationResult {
  pub recipient: String,
  pub event_id: String,
  pub accepted: bool,
  pub error: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WrappedMessagePublicationError {
  pub rumor: Event,
  pub publications: Vec<WrappedMessagePublicationResult>,
}

impl WrappedMessagePublicationError {
  pub fn new(rumor: Event, publications: Vec<WrappedMessagePublicationResult>) -> Self {
    Self {
      rumor,
      publications,
    }
  }
}
impl fmt::Display for WrappedMessagePublicationError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let accepted = self.publications.iter().filter(|p| p.accepted).count();
    write!(
      f,
      "DM publication incomplete: {accepted}/{} envelopes accepted",
      self.publications.len()
    )
  }
}
impl std::error::Error for WrappedMessagePublicationError {}

struct Publication {
  event: CachedEvent,
  relays: Vec<String>,
  result: Mutex<WrappedMessagePublicationResult>,
}

struct Delivery {
  client: WrappedMessagesClient,
  rumor: Event,
  generation: CancellationToken,
  publications: Vec<Publication>,
  gate: tokio::sync::Mutex<()>,
}
#[derive(Clone)]
pub struct PreparedWrappedMessage {
  pub message: Event,
  delivery: Arc<Delivery>,
}

impl PreparedWrappedMessage {
  pub fn publications(&self) -> Vec<WrappedMessagePublicationResult> {
    self
      .delivery
      .publications
      .iter()
      .map(|p| p.result.lock().clone())
      .collect()
  }
  pub async fn publish(&self) -> Result<Event, MessageError> {
    self.publish_with_options(Default::default()).await
  }
  pub async fn publish_with_options(
    &self,
    options: MessageOperationOptions,
  ) -> Result<Event, MessageError> {
    let delivery = &self.delivery;
    let client = &delivery.client;
    client.context()?;
    let _guard = delivery.gate.try_lock().map_err(|_| MessageError::Busy)?;
    if delivery.generation.is_cancelled() || options.signal.is_cancelled() {
      return Err(MessageError::Cancelled);
    }
    let _busy = client.0.sending.begin();
    client.set_state(&delivery.rumor.id, WrappedPublicationState::Publishing);
    let result = bounded_work(
      &delivery.generation,
      &options.signal,
      None,
      self.publish_pending(&options.signal),
    )
    .await;
    match &result {
      Ok(rumor) => client.set_state(&rumor.id, WrappedPublicationState::Accepted),
      Err(error) => {
        client.set_state(&delivery.rumor.id, WrappedPublicationState::Failed);
        client.report(
          super::super::MessageClientOperation::Send,
          error.clone(),
          None,
        );
      }
    }
    result
  }
  async fn publish_pending(&self, signal: &CancellationToken) -> Result<Event, MessageError> {
    let client = &self.delivery.client;
    for publication in &self.delivery.publications {
      if signal.is_cancelled() || self.delivery.generation.is_cancelled() {
        return Err(MessageError::Cancelled);
      }
      if publication.result.lock().accepted {
        continue;
      }
      let mut gift = publication.event.clone();
      let result = client
        .pool()
        .publish_observed(
          publication.relays.clone(),
          gift.as_ref().clone(),
          client.0.auth.options.clone(),
        )
        .await;
      match result {
        Err(error) => publication.result.lock().error = Some(error.to_string()),
        Ok(urls) => {
          for url in urls {
            add_seen_relay(&mut gift, &url);
          }
          client.event_store().add_cached(gift.clone());
          let to_self = {
            let mut state = publication.result.lock();
            state.accepted = true;
            state.error = None;
            state.recipient == client.pubkey()
          };
          // Relay acceptance and local cache restoration have separate outcomes.
          if to_self {
            let _ = client
              .receiver()
              .unlock(
                Some(&gift),
                MessageOperationOptions {
                  signal: self.delivery.generation.clone(),
                },
              )
              .await;
          }
        }
      }
    }
    let results = self.publications();
    if results.iter().any(|r| !r.accepted) {
      return Err(MessageError::Incomplete(Arc::new(
        WrappedMessagePublicationError::new(self.delivery.rumor.clone(), results),
      )));
    }
    Ok(self.delivery.rumor.clone())
  }
}

impl WrappedMessagesClient {
  async fn support(&self, recipient: String) -> WrappedMessageRecipientSupport {
    let source = advertised(self.event_store(), &recipient, 10050, direct_message_relays)
      .map(|value| value.map(Some))
      .into_cloneable_boxed();
    let relays = rx::first_value_from(with_fallback(source, None, self.0.options.timeout))
      .await
      .unwrap_or_default();
    let support = match &relays {
      Some(urls) if !urls.is_empty() => RecipientSupport::Supported,
      Some(_) => RecipientSupport::Unsupported,
      None => RecipientSupport::Unknown,
    };
    WrappedMessageRecipientSupport {
      recipient,
      support,
      relays,
    }
  }
  async fn destinations(
    &self,
    recipients: &[String],
  ) -> Result<WrappedMessageAvailability, MessageError> {
    if recipients.is_empty() || recipients.iter().any(|key| !is_hex_key(key)) {
      return Err(MessageError::InvalidPubkey);
    }
    let recipients = recipients
      .iter()
      .cloned()
      .chain(std::iter::once(self.pubkey().to_owned()))
      .collect::<IndexSet<_>>();
    let recipients = join_all(recipients.into_iter().map(|key| self.support(key))).await;
    let can_send = recipients
      .iter()
      .all(|r| r.support == RecipientSupport::Supported);
    let support = if can_send {
      RecipientSupport::Supported
    } else if recipients
      .iter()
      .any(|r| r.support == RecipientSupport::Unsupported)
    {
      RecipientSupport::Unsupported
    } else {
      RecipientSupport::Unknown
    };
    Ok(WrappedMessageAvailability {
      can_send,
      support,
      recipients,
    })
  }
  pub async fn discover(
    &self,
    recipients: &[String],
  ) -> Result<WrappedMessageAvailability, MessageError> {
    self
      .discover_with_options(recipients, Default::default())
      .await
  }
  pub async fn discover_with_options(
    &self,
    recipients: &[String],
    options: MessageOperationOptions,
  ) -> Result<WrappedMessageAvailability, MessageError> {
    let generation = self.context()?;
    bounded_work(
      &generation,
      &options.signal,
      None,
      self.destinations(recipients),
    )
    .await
  }
  pub async fn prepare_send(
    &self,
    request: WrappedMessageSendRequest,
  ) -> Result<PreparedWrappedMessage, MessageError> {
    self
      .prepare_send_with_options(request, Default::default())
      .await
  }
  pub async fn prepare_send_with_options(
    &self,
    request: WrappedMessageSendRequest,
    options: MessageOperationOptions,
  ) -> Result<PreparedWrappedMessage, MessageError> {
    let generation = self.context()?;
    bounded_work(
      &generation,
      &options.signal,
      Some(self.0.options.action_timeout),
      self.prepare(request, generation.clone()),
    )
    .await
  }

  async fn prepare(
    &self,
    request: WrappedMessageSendRequest,
    generation: CancellationToken,
  ) -> Result<PreparedWrappedMessage, MessageError> {
    let signer = self
      .signer()
      .filter(|s| s.supports_nip44())
      .ok_or(MessageError::SignerUnavailable)?;
    if signer.get_public_key().await? != self.pubkey() {
      return Err(MessageError::SignerMismatch);
    }
    let participants = request
      .recipients
      .into_iter()
      .collect::<IndexSet<_>>()
      .into_iter()
      .collect::<Vec<_>>();
    let destinations = self.destinations(&participants).await?;
    if !destinations.can_send {
      return Err(MessageError::NoRelays);
    }
    let emojis = if request.emojis.is_empty() {
      self.emojis()
    } else {
      request.emojis
    };
    let now = unix_now();
    let template = if let Some(file) = request.file {
      let mut factory = FileMessageFactory::create(participants, file);
      if let Some(id) = request.reply_to {
        factory = factory.reply_to(id);
      }
      factory
        .created(now)
        .expiration(request.expiration)
        .stamp_with(signer.clone())
        .await
    } else {
      let mut factory = WrappedMessageFactory::create(participants, &request.content).text(
        request.content,
        TextContentOptions {
          emojis,
          ..Default::default()
        },
      );
      if let Some(id) = request.reply_to {
        factory = factory.reply_to(id);
      }
      factory
        .created(now)
        .expiration(request.expiration)
        .stamp_with(signer.clone())
        .await
    }?;
    let rumor = Rumor {
      id: get_event_hash(&template),
      pubkey: template.pubkey,
      template: template.template,
    };
    let mut publications = Vec::new();
    for target in destinations.recipients {
      let event = GiftWrapFactory::wrap_event(
        signer.as_ref(),
        &target.recipient,
        rumor.clone(),
        GiftWrapOptions {
          expiration: request.envelope_expiration,
          ..Default::default()
        },
      )
      .await?;
      if target.recipient == self.pubkey() {
        self.cache_self(&event).await;
      }
      publications.push(Publication {
        result: Mutex::new(WrappedMessagePublicationResult {
          recipient: target.recipient,
          event_id: event.id.clone(),
          accepted: false,
          error: None,
        }),
        relays: target.relays.unwrap_or_default(),
        event,
      });
    }
    let message: Event = rumor.into();
    self.set_state(&message.id, WrappedPublicationState::Prepared);
    Ok(PreparedWrappedMessage {
      message: message.clone(),
      delivery: Arc::new(Delivery {
        client: self.clone(),
        rumor: message,
        generation,
        publications,
        gate: Default::default(),
      }),
    })
  }
  async fn cache_self(&self, event: &CachedEvent) {
    if let Some(cache) = &self.0.options.decryption_cache {
      for layer in std::iter::once(event.clone()).chain(get_gift_wrap_seal(event)) {
        if let Err(error) = save_encrypted_content(&layer, cache.as_ref()).await {
          self.report(
            super::super::MessageClientOperation::Storage,
            error.into(),
            Some(layer.id.clone()),
          );
        }
      }
    }
  }
  pub async fn send(&self, request: WrappedMessageSendRequest) -> Result<Event, MessageError> {
    self.send_with_options(request, Default::default()).await
  }
  pub async fn send_with_options(
    &self,
    request: WrappedMessageSendRequest,
    options: MessageOperationOptions,
  ) -> Result<Event, MessageError> {
    self
      .prepare_send_with_options(request, options.clone())
      .await?
      .publish_with_options(options)
      .await
  }
}
