use std::{fmt, ops::Deref, sync::Arc};

use async_trait::async_trait;
use futures_util::{StreamExt, future::BoxFuture, stream};
use parking_lot::Mutex;
use thiserror::Error;
use tokio::sync::mpsc;

use crate::{
  Event,
  casts::{CastError, User, cast_user},
  factory::{EventFactory, EventTemplate, FactoryError, UnsignedEvent},
  helpers::{CachedEvent, EncryptionRegistry},
  rx::{self, ObservableExt, Rx},
  signers::{Signer, SignerError},
  store::EventStore,
};

const MAX_CONCURRENT_PUBLISHES: usize = 16;

#[derive(Clone, Debug, Eq, PartialEq, Error)]
pub enum ActionError {
  #[error("{0}")]
  Invalid(&'static str),
  #[error("{0}")]
  Operation(String),
  #[error("Event kind {0} is not a bookmark list or bookmark set")]
  InvalidBookmarkList(u64),
  #[error("Event kind {0} can not be pinned")]
  InvalidPinKind(u64),
  #[error("missing publish method, use ActionRunner::exec")]
  MissingPublisher,
  #[error("publish failed: {0}")]
  Publish(String),
  #[error("action subscription closed")]
  Closed,
  #[error("signer does not match the current action's account")]
  AccountChanged,
  #[error(transparent)]
  Signer(#[from] SignerError),
  #[error(transparent)]
  Factory(#[from] FactoryError),
  #[error(transparent)]
  Cast(#[from] CastError),
}

pub type ActionBuilder<Args> = Arc<dyn Fn(Args) -> Action + Send + Sync>;
type Invoke = dyn Fn(ActionContext) -> BoxFuture<'static, Result<(), ActionError>> + Send + Sync;

#[derive(Clone)]
pub struct Action(Arc<Invoke>);

impl Action {
  pub fn new<Fut>(run: impl Fn(ActionContext) -> Fut + Send + Sync + 'static) -> Self
  where
    Fut: Future<Output = Result<(), ActionError>> + Send + 'static,
  {
    Self(Arc::new(move |ctx| Box::pin(run(ctx))))
  }
}

#[async_trait]
pub trait PublishMethod: Send + Sync {
  async fn publish(&self, event: Event, relays: Option<Vec<String>>) -> Result<(), ActionError>;
}

#[async_trait]
impl<F, Fut> PublishMethod for F
where
  F: Fn(Event, Option<Vec<String>>) -> Fut + Send + Sync,
  Fut: Future<Output = Result<(), ActionError>> + Send,
{
  async fn publish(&self, event: Event, relays: Option<Vec<String>>) -> Result<(), ActionError> {
    self(event, relays).await
  }
}

#[derive(Clone)]
enum Publisher {
  Upstream(Arc<dyn PublishMethod>),
  Subscription(mpsc::Sender<CachedEvent>),
}

#[derive(Clone)]
pub struct ActionRunner {
  pub events: EventStore,
  pub signer: Arc<dyn Signer>,
  pub save_to_store: bool,
  publisher: Option<Publisher>,
  encryption: Option<Arc<EncryptionRegistry>>,
  context: Arc<Mutex<Option<ActionContext>>>,
}

pub use ActionRunner as ActionHub;

#[derive(Clone)]
pub struct ActionContext(Arc<ActionContextFields>);

pub struct ActionContextFields {
  pub events: EventStore,
  pub pubkey: String,
  pub user: User,
  pub signer: Arc<dyn Signer>,
  runner: ActionRunner,
}

impl Deref for ActionContext {
  type Target = ActionContextFields;

  fn deref(&self) -> &Self::Target {
    &self.0
  }
}

impl ActionRunner {
  pub fn new(events: EventStore, signer: Arc<dyn Signer>) -> Self {
    Self {
      events,
      signer,
      save_to_store: true,
      publisher: None,
      encryption: None,
      context: Arc::default(),
    }
  }

  fn detached(mut self) -> Self {
    self.context = Arc::default();
    self
  }

  pub fn with_encryption_registry(mut self, registry: impl Into<Arc<EncryptionRegistry>>) -> Self {
    self.encryption = Some(registry.into());
    self.detached()
  }

  pub fn with_publish_method(mut self, publisher: Arc<dyn PublishMethod>) -> Self {
    self.publisher = Some(Publisher::Upstream(publisher));
    self.detached()
  }

  pub fn with_publisher<Fut>(
    self,
    publish: impl Fn(Event, Option<Vec<String>>) -> Fut + Send + Sync + 'static,
  ) -> Self
  where
    Fut: Future<Output = Result<(), ActionError>> + Send + 'static,
  {
    self.with_publish_method(Arc::new(publish))
  }

  pub fn with_sync_publisher(
    self,
    publish: impl Fn(Event, Option<Vec<String>>) + Send + Sync + 'static,
  ) -> Self {
    self.with_publisher(move |event, relays| {
      publish(event, relays);
      std::future::ready(Ok(()))
    })
  }

  pub fn with_observable_publisher<T, E>(
    self,
    publish: impl Fn(Event, Option<Vec<String>>) -> Rx<T, E> + Send + Sync + 'static,
  ) -> Self
  where
    T: Send + 'static,
    E: fmt::Display + Send + 'static,
  {
    self.with_publisher(move |event, relays| {
      let result = publish(event, relays);
      async move {
        rx::last_value_from(result)
          .await
          .map(drop)
          .map_err(|error| ActionError::Publish(error.to_string()))
      }
    })
  }

  pub async fn context(&self) -> Result<ActionContext, ActionError> {
    let pubkey = match self.signer.get_known_public_key() {
      Some(key) => key,
      None => self.signer.get_public_key().await?,
    };
    let mut cached = self.context.lock();
    // A proxy can change accounts without changing its own identity.
    if let Some(ctx) = cached.as_ref()
      && ctx.pubkey == pubkey
      && ctx.events.ptr_eq(&self.events)
      && Arc::ptr_eq(&ctx.signer, &self.signer)
      && ctx.runner.save_to_store == self.save_to_store
    {
      return Ok(ctx.clone());
    }
    let context = ActionContext(Arc::new(ActionContextFields {
      events: self.events.clone(),
      user: cast_user(pubkey.as_str(), &self.events)?,
      pubkey,
      signer: self.signer.clone(),
      // Keep the publisher available to escaped contexts without a strong
      // reference from the cached context back to its own cache.
      runner: self.clone().detached(),
    }));
    *cached = Some(context.clone());
    Ok(context)
  }

  pub async fn publish(
    &self,
    event: Event,
    relays: Option<Vec<String>>,
  ) -> Result<(), ActionError> {
    self.publish_cached(event.into(), relays).await
  }

  pub async fn publish_cached(
    &self,
    event: CachedEvent,
    relays: Option<Vec<String>>,
  ) -> Result<(), ActionError> {
    let publisher = self
      .publisher
      .as_ref()
      .ok_or(ActionError::MissingPublisher)?;
    // Local observers see the signed event, including any private cache, before
    // relay acknowledgement. Only wire fields reach the publisher.
    match publisher {
      Publisher::Upstream(upstream) => {
        if self.save_to_store {
          self.events.add_cached(event.clone());
        }
        upstream.publish(event.into_event(), relays).await
      }
      Publisher::Subscription(sender) => {
        let permit = sender.reserve().await.map_err(|_| ActionError::Closed)?;
        if self.save_to_store {
          self.events.add_cached(event.clone());
        }
        permit.send(event);
        Ok(())
      }
    }
  }

  pub async fn publish_many(
    &self,
    events: Vec<Event>,
    relays: Option<Vec<String>>,
  ) -> Result<(), ActionError> {
    self
      .publisher
      .as_ref()
      .ok_or(ActionError::MissingPublisher)?;
    let mut replies = stream::iter(events)
      .map(|event| self.publish(event, relays.clone()))
      .buffered(MAX_CONCURRENT_PUBLISHES);
    let mut result = Ok(());
    while let Some(reply) = replies.next().await {
      result = result.and(reply);
    }
    result
  }

  pub async fn run(&self, action: Action) -> Result<(), ActionError> {
    self.context().await?.run(action).await
  }

  pub fn exec(&self, action: Action) -> Rx<Event, ActionError> {
    self
      .exec_cached(action)
      .map(CachedEvent::into_event)
      .into_cloneable_boxed()
  }

  pub fn exec_cached(&self, action: Action) -> Rx<CachedEvent, ActionError> {
    let runner = self.clone();
    rx::try_cold(move || {
      let action = action.clone();
      let (sender, mut events) = mpsc::channel(1);
      let mut runner = runner.clone().detached();
      runner.publisher = Some(Publisher::Subscription(sender));
      async_stream::stream! {
        // Poll the action inside the subscription. Dropping it cancels signing
        // and all nested actions without orphaning a background task.
        let running = runner.run(action);
        tokio::pin!(running);
        let result = loop {
          tokio::select! {
            biased;
            done = &mut running => break done,
            Some(event) = events.recv() => yield Ok(event),
          }
        };
        events.close();
        while let Some(event) = events.recv().await {
          yield Ok(event);
        }
        if let Err(error) = result {
          yield Err(error);
        }
      }
    })
  }
}

impl ActionContext {
  pub fn ptr_eq(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.0, &other.0)
  }

  pub async fn sign_factory<K>(
    &self,
    factory: EventFactory<K>,
  ) -> Result<CachedEvent, ActionError> {
    let factory = match &self.runner.encryption {
      Some(registry) => factory.with_encryption_registry(registry.clone()),
      None => factory,
    };
    let event = factory.sign_cached_with(self.signer.clone()).await?;
    if event.pubkey != self.pubkey {
      return Err(ActionError::AccountChanged);
    }
    Ok(event)
  }

  pub async fn sign(&self, draft: EventTemplate) -> Result<Event, ActionError> {
    let event = self.signer.sign_event(draft).await?;
    if event.pubkey != self.pubkey {
      return Err(ActionError::AccountChanged);
    }
    Ok(event)
  }

  pub async fn sign_unsigned(&self, draft: UnsignedEvent) -> Result<Event, ActionError> {
    if draft.pubkey != self.pubkey {
      return Err(ActionError::AccountChanged);
    }
    self.sign(draft.template).await
  }

  pub async fn publish(
    &self,
    event: Event,
    relays: Option<Vec<String>>,
  ) -> Result<(), ActionError> {
    self.runner.publish(event, relays).await
  }

  pub async fn publish_cached(
    &self,
    event: CachedEvent,
    relays: Option<Vec<String>>,
  ) -> Result<(), ActionError> {
    self.runner.publish_cached(event, relays).await
  }

  pub async fn publish_many(
    &self,
    events: Vec<Event>,
    relays: Option<Vec<String>>,
  ) -> Result<(), ActionError> {
    self.runner.publish_many(events, relays).await
  }

  pub async fn run(&self, action: Action) -> Result<(), ActionError> {
    (action.0)(self.clone()).await
  }
}
