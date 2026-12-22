use super::*;
use crate::helpers::merge_relay_sets;
use futures_util::stream;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RelaySidecar {
  pub relay_hints: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RelayEventResult {
  pub event: Event,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub sidecar: Option<RelaySidecar>,
}

pub fn to_relay_event_result(store: &EventStore, event: Event) -> RelayEventResult {
  let relay_hints = store.get_seen_relays(&event.id);
  let sidecar = (!relay_hints.is_empty()).then_some(RelaySidecar { relay_hints });
  RelayEventResult { event, sidecar }
}

#[derive(Default, Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Direction {
  #[default]
  Read,
  Write,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PlanSource {
  Policy,
  Fallback,
  Nip65,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OutboxRelayPlan {
  pub relays: Vec<String>,
  pub source: PlanSource,
  #[serde(skip_serializing_if = "Vec::is_empty")]
  pub missing_authors: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct KehtoPublishPlan {
  pub relays: Vec<String>,
  pub required_relays: Vec<String>,
  pub source: PlanSource,
  pub author: String,
  pub window_id: Option<String>,
}

#[derive(Default, Clone, Debug, Eq, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct OutboxPublishOptions {
  pub to_outbox: Option<bool>,
  pub to_inboxes: Vec<String>,
  pub relays: Vec<String>,
  #[serde(skip)]
  pub window_id: Option<String>,
}

#[derive(Default, Clone, Debug, Eq, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct OutboxQueryOptions {
  pub author: Option<String>,
  pub authors: Vec<String>,
  pub relays: Vec<String>,
  pub limit: Option<usize>,
  pub timeout_ms: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OutboxPublishResult {
  pub ok: bool,
  pub event: Event,
  pub event_id: String,
  pub relays: BTreeMap<String, bool>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub error: Option<String>,
}

async fn load_relay_lists(ctx: &KehtoContext, authors: &[String]) {
  stream::iter(
    authors
      .iter()
      .filter(|author| !ctx.event_store.has_replaceable(10002, author, None))
      .cloned()
      .collect::<Vec<_>>(),
  )
  .for_each_concurrent(ctx.capacity.get(), |author| async move {
    ctx.lookup(10002, &author, None).await;
  })
  .await;
}

fn with_hints(ctx: &KehtoContext, relays: &[String], hints: &[String]) -> Vec<String> {
  let hints = if ctx.allow_relay_hints { hints } else { &[] };
  merge_relay_sets(relays.iter().chain(hints))
}

pub async fn plan_outbox_relays(
  ctx: &KehtoContext,
  pubkeys: &[String],
  direction: Direction,
) -> KehtoResult<OutboxRelayPlan> {
  let account = ctx.current().await?;
  let owner = account.as_ref().map(|a| a.pubkey.as_str());
  let fallback = ctx.fallback().await?;
  let selection = ctx.selection().await?;
  let store = &ctx.event_store;
  if pubkeys.is_empty() {
    let relays = match direction {
      Direction::Read => select_read_relays(store, &[], owner, &fallback, &selection),
      Direction::Write => select_write_relays(store, owner, &fallback),
    };
    return Ok(OutboxRelayPlan {
      relays,
      source: PlanSource::Policy,
      missing_authors: vec![],
    });
  }
  load_relay_lists(ctx, pubkeys).await;
  let missing_authors: Vec<_> = pubkeys
    .iter()
    .filter(|author| !store.has_replaceable(10002, author, None))
    .cloned()
    .collect();
  let selected = match direction {
    Direction::Read => select_read_relays(
      store,
      &[Filter {
        authors: Some(pubkeys.to_vec()),
        ..Default::default()
      }],
      owner,
      &fallback,
      &selection,
    ),
    Direction::Write => merge_relay_sets(
      pubkeys
        .iter()
        .flat_map(|key| get_stored_inboxes(store, key)),
    ),
  };
  Ok(OutboxRelayPlan {
    relays: if selected.is_empty() {
      fallback
    } else {
      selected
    },
    source: if missing_authors.len() == pubkeys.len() {
      PlanSource::Fallback
    } else {
      PlanSource::Nip65
    },
    missing_authors,
  })
}

pub async fn plan_outbox_read(
  ctx: &KehtoContext,
  filters: &[Filter],
  options: &OutboxQueryOptions,
) -> KehtoResult<OutboxRelayPlan> {
  let mut plan =
    plan_outbox_relays(ctx, &authors(filters, &options.authors), Direction::Read).await?;
  plan.relays = with_hints(ctx, &plan.relays, &options.relays);
  Ok(plan)
}

pub async fn plan_outbox_publish(
  ctx: &KehtoContext,
  options: &OutboxPublishOptions,
) -> KehtoResult<KehtoPublishPlan> {
  let account = ctx.current().await?.ok_or(KehtoError::NoSigner)?;
  let outbox = options.to_outbox.unwrap_or(true);
  let mut destinations = vec![];
  if outbox {
    load_relay_lists(ctx, std::slice::from_ref(&account.pubkey)).await;
    destinations = select_write_relays(
      &ctx.event_store,
      Some(&account.pubkey),
      &ctx.fallback().await?,
    );
  }
  load_relay_lists(ctx, &options.to_inboxes).await;
  // A recipient without NIP-65 data must never be silently redirected to fallback relays.
  destinations.extend(
    options
      .to_inboxes
      .iter()
      .flat_map(|id| get_stored_inboxes(&ctx.event_store, id)),
  );
  let required_relays = merge_relay_sets(destinations);
  let relays = with_hints(ctx, &required_relays, &options.relays);
  if relays.is_empty() || ((outbox || !options.to_inboxes.is_empty()) && required_relays.is_empty())
  {
    return Err(KehtoError::NoRelays);
  }
  Ok(KehtoPublishPlan {
    relays,
    required_relays,
    source: PlanSource::Policy,
    author: account.pubkey,
    window_id: options.window_id.clone(),
  })
}

fn read_relays(
  ctx: &KehtoContext,
  filters: &[Filter],
  options: &OutboxQueryOptions,
) -> Rx<Vec<String>> {
  let keys = authors(filters, &options.authors);
  let mut lists = configured(());
  for key in &keys {
    lists = lists
      .combine_latest(ctx.event_store.replaceable(10002, key, None))
      .map(|_| ())
      .into_cloneable_boxed();
  }
  let store = ctx.event_store.clone();
  let current = ctx.account.clone().switch_map(move |account| {
    let Some(owner) = account.map(|a| a.pubkey) else {
      return configured(None);
    };
    store
      .replaceable(10002, &owner, None)
      .map(move |_| Some(owner.clone()))
      .into_cloneable_boxed()
  });
  let context = ctx.clone();
  let hints = options.relays.clone();
  let filters = [Filter {
    authors: Some(keys),
    ..Default::default()
  }];
  lists
    .combine_latest(current)
    .combine_latest(ctx.fallback_relays.clone())
    .combine_latest(relay_selection(ctx))
    .map(move |((((), owner), fallback), selection)| {
      let relays = select_read_relays(
        &context.event_store,
        &filters,
        owner.as_deref(),
        &fallback,
        &selection,
      );
      with_hints(&context, &relays, &hints)
    })
    .distinct_until_changed_with_key_selector(|relays| {
      relays.iter().cloned().collect::<BTreeSet<_>>()
    })
    .into_cloneable_boxed()
}

#[derive(Clone)]
pub struct KehtoOutboxRouter(KehtoContext);

pub fn create_outbox_router(ctx: &KehtoContext) -> KehtoOutboxRouter {
  KehtoOutboxRouter(ctx.clone())
}

pub use create_outbox_router as create_kehto_outbox_service;

impl KehtoOutboxRouter {
  pub async fn resolve_relays(
    &self,
    pubkeys: &[String],
    direction: Direction,
  ) -> KehtoResult<OutboxRelayPlan> {
    plan_outbox_relays(&self.0, pubkeys, direction).await
  }

  pub async fn plan_read(
    &self,
    filters: &[Filter],
    options: &OutboxQueryOptions,
  ) -> KehtoResult<OutboxRelayPlan> {
    plan_outbox_read(&self.0, filters, options).await
  }

  pub async fn plan_publish(
    &self,
    options: &OutboxPublishOptions,
  ) -> KehtoResult<KehtoPublishPlan> {
    plan_outbox_publish(&self.0, options).await
  }

  pub async fn get_event(
    &self,
    id: &str,
    timeout: Option<Duration>,
  ) -> KehtoResult<RelayEventResult> {
    self
      .lookup_event(
        helpers::EventPointer::from(id),
        timeout.unwrap_or(self.0.timeout),
      )
      .await
  }

  pub async fn get_event_with_options(
    &self,
    id: &str,
    options: &OutboxQueryOptions,
  ) -> KehtoResult<RelayEventResult> {
    let pointer = helpers::EventPointer {
      id: id.into(),
      author: options.author.clone(),
      relays: if self.0.allow_relay_hints {
        options.relays.clone()
      } else {
        Vec::new()
      },
      kind: None,
    };
    let timeout = options
      .timeout_ms
      .map(Duration::from_millis)
      .unwrap_or(self.0.timeout);
    self.lookup_event(pointer, timeout).await
  }

  async fn lookup_event(
    &self,
    pointer: helpers::EventPointer,
    timeout: Duration,
  ) -> KehtoResult<RelayEventResult> {
    let event = settle(
      self
        .0
        .event_store
        .event_by_pointer(crate::store::EventLookup::Event(pointer)),
      timeout,
    )
    .await
    .ok_or(KehtoError::NotFound)?;
    Ok(to_relay_event_result(
      &self.0.event_store,
      decrypt_for_napplet(&self.0, event).await,
    ))
  }

  pub async fn query_with_plan(
    &self,
    filters: Vec<Filter>,
    options: &OutboxQueryOptions,
    plan: &OutboxRelayPlan,
    signal: &ApprovalSignal,
  ) -> KehtoResult<Vec<RelayEventResult>> {
    let query = QueryThroughStoreOptions {
      limit: options.limit.unwrap_or(500),
      timeout: options.timeout_ms.map(Duration::from_millis),
      signal: signal.clone(),
    };
    approved(signal, async {
      let events = query_through_store(&self.0, plan.relays.clone(), filters, &query).await?;
      let mut results = Vec::with_capacity(events.len());
      for event in events {
        let event = decrypt_for_napplet(&self.0, event).await;
        results.push(to_relay_event_result(&self.0.event_store, event));
      }
      Ok(results)
    })
    .await
  }

  pub async fn query(
    &self,
    filters: Vec<Filter>,
    options: &OutboxQueryOptions,
  ) -> KehtoResult<Vec<RelayEventResult>> {
    let plan = self.plan_read(&filters, options).await?;
    self
      .query_with_plan(filters, options, &plan, &ApprovalSignal::new())
      .await
  }

  pub async fn publish_with_plan(
    &self,
    template: EventTemplate,
    plan: &KehtoPublishPlan,
    signal: &ApprovalSignal,
  ) -> KehtoResult<OutboxPublishResult> {
    approved(signal, async {
      let current = self
        .0
        .current()
        .await?
        .filter(|a| a.pubkey == plan.author)
        .ok_or(KehtoError::IdentityChanged)?;
      let event = self
        .0
        .sign(&current, template, plan.window_id.clone(), 0)
        .await?;
      if signal.is_cancelled() {
        return Err(KehtoError::Revoked);
      }
      let mut out = OutboxPublishResult {
        ok: false,
        event_id: event.id.clone(),
        event,
        relays: BTreeMap::new(),
        error: None,
      };
      match publish_through_store(&self.0, plan.relays.clone(), out.event.clone()).await {
        Ok(replies) => {
          out.relays = replies.into_iter().map(|p| (p.from, p.ok)).collect();
          out.ok = plan.required_relays.is_empty()
            || plan
              .required_relays
              .iter()
              .any(|url| out.relays.get(url) == Some(&true));
          if !out.ok {
            out.error = Some("rejected".into());
          }
        }
        Err(err) => out.error = Some(err.to_string()),
      }
      Ok(out)
    })
    .await
  }

  pub async fn publish(
    &self,
    template: EventTemplate,
    options: &OutboxPublishOptions,
  ) -> KehtoResult<OutboxPublishResult> {
    let plan = self.plan_publish(options).await?;
    self
      .publish_with_plan(template, &plan, &ApprovalSignal::new())
      .await
  }

  pub fn subscribe_with_plan(
    &self,
    filters: Vec<Filter>,
    plan: &OutboxRelayPlan,
  ) -> Rx<RelayEventResult, KehtoError> {
    self.live(filters, configured(plan.relays.clone()))
  }

  pub fn subscribe(
    &self,
    filters: Vec<Filter>,
    options: &OutboxQueryOptions,
  ) -> Rx<RelayEventResult, KehtoError> {
    let routes = read_relays(&self.0, &filters, options);
    self.live(filters, routes)
  }

  fn live(
    &self,
    filters: Vec<Filter>,
    routes: Rx<Vec<String>>,
  ) -> Rx<RelayEventResult, KehtoError> {
    let context = self.0.clone();
    let route_context = context.clone();
    let source = rx::switch_map(
      routes.with_error_type().into_cloneable_boxed(),
      move |relays| subscribe_through_store(&route_context, relays, filters.clone()),
    );
    rx::try_cold(move || {
      let context = context.clone();
      let mut events = rx::primed(rx::try_bounded(source.clone(), context.capacity));
      async_stream::try_stream! {
        let mut seen = lru::LruCache::new(NonZeroUsize::new(context.capacity.get()).expect("validated capacity"));
        while let Some(message) = events.next().await {
          if let StoreMessage::Event(event) = message.map_err(KehtoError::from)? {
            if seen.put(event.id.clone(), ()).is_some() { continue; }
            let event = decrypt_for_napplet(&context, event).await;
            yield to_relay_event_result(&context.event_store, event);
          }
        }
      }
    })
  }
}
