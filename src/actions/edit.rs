use std::{sync::Arc, time::Duration};

use super::{Action, ActionContext, ActionError};
use crate::{
  Event,
  casts::User,
  factory::{EventFactory, to_event_template},
  helpers::{AddressPointer, get_outboxes, relay_set},
  rx,
};

pub(super) enum Target {
  New,
  Current(u64, Option<String>),
  Local(u64),
  Exact(Event),
  Address(AddressPointer),
  LocalAddress(AddressPointer),
}

#[derive(Clone, Copy)]
pub(super) enum Route {
  Default,
  Outboxes,
  OutboxesAfterSigning,
  Mailboxes { include_old: bool },
}

pub(super) async fn lookup(user: &User, kind: u64, id: Option<&str>) -> Option<Event> {
  rx::chainable(user.replaceable(kind, id))
    .first_with(Duration::from_secs(1), None)
    .await
    .ok()
}

impl Target {
  async fn resolve(&self, ctx: &ActionContext) -> Option<Event> {
    match self {
      Self::New => None,
      Self::Current(kind, id) => lookup(&ctx.user, *kind, id.as_deref()).await,
      Self::Local(kind) => ctx.events.get_replaceable(*kind, &ctx.pubkey, None),
      Self::Exact(event) => Some(event.clone()),
      Self::Address(address) => rx::first_value_from(rx::simple_timeout(
        ctx.events.addressable(address),
        Duration::from_secs(1),
        None,
      ))
      .await
      .ok()
      .flatten(),
      Self::LocalAddress(address) => {
        ctx
          .events
          .get_replaceable(address.kind, &address.pubkey, Some(&address.identifier))
      }
    }
  }
}

impl ActionContext {
  pub(super) async fn outboxes(&self) -> Option<Vec<String>> {
    lookup(&self.user, 10002, None)
      .await
      .as_ref()
      .map(get_outboxes)
  }
}

pub(super) type Build = Result<Option<EventFactory>, ActionError>;

pub(super) fn send<K>(factory: EventFactory<K>) -> Build {
  Ok(Some(factory.erase_marker()))
}

pub(super) fn fresh(event: Option<&Event>, message: &'static str) -> Result<(), ActionError> {
  match event {
    Some(_) => Err(ActionError::Invalid(message)),
    None => Ok(()),
  }
}

// Current targets come from exact kind and identifier lookups. Preserve
// the previous event's clock and fields, including its encrypted content.
pub(super) fn upsert<K>(
  event: Option<&Event>,
  create: impl FnOnce() -> EventFactory<K>,
) -> EventFactory<K> {
  event.map_or_else(create, |current| {
    EventFactory::typed(to_event_template(current))
  })
}

pub(super) fn edit(
  target: Target,
  route: Route,
  build: impl Fn(Option<&Event>) -> Build + Send + Sync + 'static,
) -> Action {
  build_action(Arc::new(target), route, Arc::new(build))
}

type Builder = dyn Fn(Option<&Event>) -> Build + Send + Sync;

fn build_action(target: Arc<Target>, route: Route, build: Arc<Builder>) -> Action {
  Action::new(move |ctx| {
    let target = target.clone();
    let build = build.clone();
    async move {
      let (event, mut relays) = match route {
        Route::Outboxes => tokio::join!(target.resolve(&ctx), ctx.outboxes()),
        _ => (target.resolve(&ctx).await, None),
      };
      let Some(mut factory) = build(event.as_ref())? else {
        return Ok(());
      };
      if let Some(cached) = event
        .as_ref()
        .and_then(|event| ctx.events.get_cached_event(&event.id))
      {
        factory = factory.inherit_content_cache(&cached);
      }
      let signed = ctx.sign_factory(factory).await?;
      if let Route::OutboxesAfterSigning = route {
        relays = ctx.outboxes().await;
      }
      if let Route::Mailboxes { include_old } = route {
        let mut next = get_outboxes(&signed);
        if include_old && let Some(previous) = event {
          next.extend(get_outboxes(&previous));
        }
        relays = Some(relay_set(next));
      }
      ctx.publish_cached(signed, relays).await
    }
  })
}

pub(super) fn update(
  kind: u64,
  build: impl Fn(Option<&Event>) -> Build + Send + Sync + 'static,
) -> Action {
  edit(Target::Current(kind, None), Route::Outboxes, build)
}

// Creation first waits for an existing list. The one-second outbox lookup
// starts only after a new list has actually been signed.
pub(super) fn create_list(
  kind: u64,
  duplicate: &'static str,
  create: impl Fn() -> Build + Send + Sync + 'static,
) -> Action {
  edit(
    Target::Current(kind, None),
    Route::OutboxesAfterSigning,
    move |event| {
      fresh(event, duplicate)?;
      create()
    },
  )
}
