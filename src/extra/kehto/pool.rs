use super::*;
use crate::helpers::{
  ProfilePointer, SelectOptimalRelaysOptions, get_inboxes, get_outboxes, merge_relay_sets,
  select_optimal_relays, set_fallback_relays,
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RelayMessage {
  Open,
  Event { from: String, event: Event },
  Settled { from: String },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PublishResponse {
  pub from: String,
  pub ok: bool,
  pub message: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CountOutcome {
  pub count: u64,
  pub approximate: Option<bool>,
}

pub type CountSnapshot = BTreeMap<String, CountOutcome>;

#[async_trait]
pub trait KehtoPool: Send + Sync + 'static {
  fn req(&self, relays: Vec<String>, filters: Vec<Filter>) -> Rx<RelayMessage, KehtoError>;
  fn request(&self, relays: Vec<String>, filters: Vec<Filter>) -> Rx<Event, KehtoError>;
  fn count(&self, relays: Vec<String>, filters: Vec<Filter>) -> Rx<CountSnapshot, KehtoError>;
  async fn publish(&self, relays: Vec<String>, event: Event) -> KehtoResult<Vec<PublishResponse>>;
  fn unhealthy(&self) -> Rx<HashSet<String>> {
    configured(HashSet::new())
  }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StoreMessage {
  Event(Event),
  Eose,
}

pub type RelayHealthFilter = Arc<dyn Fn(Vec<String>) -> Vec<String> + Send + Sync>;

#[derive(Clone)]
pub struct KehtoRelaySelectionOptions {
  pub max_connections: Rx<usize>,
  pub max_relays_per_user: Rx<usize>,
  pub filter_relays: Option<RelayHealthFilter>,
}

impl Default for KehtoRelaySelectionOptions {
  fn default() -> Self {
    Self {
      max_connections: configured(12),
      max_relays_per_user: configured(3),
      filter_relays: None,
    }
  }
}

#[derive(Clone)]
pub struct KehtoRelaySelection {
  pub max_connections: usize,
  pub max_relays_per_user: usize,
  pub unhealthy: HashSet<String>,
  pub filter_relays: Option<RelayHealthFilter>,
}

impl Default for KehtoRelaySelection {
  fn default() -> Self {
    Self {
      max_connections: 12,
      max_relays_per_user: 3,
      unhealthy: HashSet::new(),
      filter_relays: None,
    }
  }
}

pub fn relay_selection(context: &KehtoContext) -> Rx<KehtoRelaySelection> {
  let filter_relays = context.relay_selection.filter_relays.clone();
  context
    .relay_selection
    .max_connections
    .clone()
    .combine_latest(context.relay_selection.max_relays_per_user.clone())
    .combine_latest(context.pool.unhealthy())
    .map(
      move |((max_connections, max_relays_per_user), unhealthy)| KehtoRelaySelection {
        filter_relays: filter_relays.clone(),
        max_connections,
        max_relays_per_user,
        unhealthy,
      },
    )
    .into_cloneable_boxed()
}

pub fn get_stored_inboxes(store: &EventStore, pubkey: &str) -> Vec<String> {
  store
    .get_replaceable(10002, pubkey, None)
    .as_ref()
    .map(get_inboxes)
    .unwrap_or_default()
}

pub fn get_stored_outboxes(store: &EventStore, pubkey: &str) -> Vec<String> {
  store
    .get_replaceable(10002, pubkey, None)
    .as_ref()
    .map(get_outboxes)
    .unwrap_or_default()
}

pub fn select_write_relays(
  store: &EventStore,
  pubkey: Option<&str>,
  fallback: &[String],
) -> Vec<String> {
  let outboxes = pubkey
    .map(|key| get_stored_outboxes(store, key))
    .unwrap_or_default();
  if outboxes.is_empty() {
    fallback.to_vec()
  } else {
    outboxes
  }
}

pub(super) fn authors(filters: &[Filter], extra: &[String]) -> Vec<String> {
  extra
    .iter()
    .chain(filters.iter().flat_map(|f| f.authors.iter().flatten()))
    .cloned()
    .collect::<indexmap::IndexSet<_>>()
    .into_iter()
    .collect()
}

pub fn select_read_relays(
  store: &EventStore,
  filters: &[Filter],
  pubkey: Option<&str>,
  fallback: &[String],
  selection: &KehtoRelaySelection,
) -> Vec<String> {
  let inboxes = pubkey
    .map(|key| get_stored_inboxes(store, key))
    .unwrap_or_default();
  let defaults = merge_relay_sets(inboxes.iter().chain(fallback));
  let users: Vec<_> = authors(filters, &[])
    .into_iter()
    .map(|author| {
      let mut relays = get_stored_outboxes(store, &author);
      relays.retain(|url| !selection.unhealthy.contains(url));
      if let Some(filter) = &selection.filter_relays {
        relays = filter(relays);
      }
      ProfilePointer {
        pubkey: author,
        relays,
      }
    })
    .collect();
  if users.is_empty() {
    return defaults;
  }
  let selected = select_optimal_relays(
    &set_fallback_relays(&users, &defaults),
    &SelectOptimalRelaysOptions {
      max_connections: selection.max_connections,
      max_relays_per_user: Some(selection.max_relays_per_user),
      score: None,
    },
  );
  merge_relay_sets(selected.into_iter().flat_map(|user| user.relays))
}

pub fn select_relay_tier(
  store: &EventStore,
  filters: &[Filter],
  pubkey: Option<&str>,
  fallback: &[String],
  selection: &KehtoRelaySelection,
) -> Vec<String> {
  if filters.is_empty() {
    select_write_relays(store, pubkey, fallback)
  } else {
    select_read_relays(store, filters, pubkey, fallback, selection)
  }
}

pub fn subscribe_through_store(
  context: &KehtoContext,
  relays: Vec<String>,
  filters: Vec<Filter>,
) -> Rx<StoreMessage, KehtoError> {
  let context = context.clone();
  rx::try_cold(move || {
    let context = context.clone();
    // Subscribe to the store before the live relay, in this same call stack.
    // Hot relay observers can emit immediately after subscribe returns.
    let mut updates = rx::primed(rx::bounded(
      context.event_store.filters(&filters, false),
      context.capacity,
    ));
    let canonical =
      |url: &String| helpers::normalize_relay_url(url).unwrap_or_else(|_| url.clone());
    let mut pending = relays.iter().map(canonical).collect::<HashSet<_>>();
    let mut live = rx::primed(rx::try_bounded(
      context.pool.req(relays.clone(), filters.clone()),
      context.capacity,
    ));
    async_stream::try_stream! {
      let mut eose = false;
      let mut active = true;
      let deadline = tokio::time::sleep(context.timeout);
      tokio::pin!(deadline);
      loop {
        // Store inserts are synchronous. Drain their notifications before forwarding EOSE.
        let step = tokio::select! {
          biased;
          update = updates.next() => match update {
            Some(item) => item.map(StoreMessage::Event).map(Some).map_err(KehtoError::from),
            None => break,
          },
          _ = async { if !pending.is_empty() { deadline.as_mut().await; } }, if !eose => {
            eose = true;
            Ok(Some(StoreMessage::Eose))
          }
          incoming = live.next(), if active => {
            if let Some(Err(rx::DeliveryError::Lagged { missed })) = incoming {
              Err(KehtoError::Lagged(missed))
            } else {
            match incoming {
              Some(Ok(RelayMessage::Open)) => {}
              Some(Ok(RelayMessage::Event { from, event })) => {
                context.event_store.add_from(event, &from);
              }
              Some(Ok(RelayMessage::Settled { from })) => {
                pending.remove(&canonical(&from));
              }
              Some(Err(_)) | None => {
                active = false;
                pending.clear();
              }
            }
            Ok(None)
            }
          }
        };
        if let Some(item) = step? { yield item; }
      }
    }
  })
}

#[derive(Clone)]
pub struct QueryThroughStoreOptions {
  pub limit: usize,
  pub timeout: Option<Duration>,
  pub signal: ApprovalSignal,
}

impl Default for QueryThroughStoreOptions {
  fn default() -> Self {
    Self {
      limit: 500,
      timeout: None,
      signal: ApprovalSignal::new(),
    }
  }
}

pub async fn query_through_store(
  context: &KehtoContext,
  relays: Vec<String>,
  filters: Vec<Filter>,
  options: &QueryThroughStoreOptions,
) -> KehtoResult<Vec<Event>> {
  let mut context = context.clone();
  if let Some(timeout) = options.timeout {
    context.timeout = timeout;
  }
  approved(&options.signal, async {
    let source = subscribe_through_store(&context, relays, filters.clone());
    let mut items = rx::try_bounded(source, context.capacity);
    while let Some(item) = items.next().await {
      if item? == StoreMessage::Eose {
        break;
      }
    }
    let mut events = context.event_store.get_by_filters(&filters);
    events.sort_by(crate::compare_events_newest_first);
    events.truncate(options.limit);
    Ok(events)
  })
  .await
}

pub(super) fn require_acceptance(
  responses: Vec<PublishResponse>,
) -> KehtoResult<Vec<PublishResponse>> {
  if responses.iter().any(|r| r.ok) {
    return Ok(responses);
  }
  Err(KehtoError::Failure(
    responses
      .into_iter()
      .next()
      .map(|first| first.message)
      .unwrap_or_else(|| "No relay accepted the event".into()),
  ))
}

pub async fn publish_through_store(
  context: &KehtoContext,
  relays: Vec<String>,
  event: Event,
) -> KehtoResult<Vec<PublishResponse>> {
  context.event_store.add(event.clone());
  require_acceptance(context.pool.publish(relays, event).await?)
}

#[derive(Clone)]
pub struct KehtoRelayPool(KehtoContext);

pub fn create_kehto_relay_pool(context: &KehtoContext) -> KehtoRelayPool {
  KehtoRelayPool(context.clone())
}

impl KehtoRelayPool {
  pub fn subscription(
    &self,
    relays: Vec<String>,
    filters: Vec<Filter>,
  ) -> Rx<StoreMessage, KehtoError> {
    let context = self.0.clone();
    let source = subscribe_through_store(&context, relays, filters);
    rx::try_cold(move || {
      let context = context.clone();
      let mut stream = rx::primed(rx::try_bounded(source.clone(), context.capacity));
      async_stream::try_stream! {
        while let Some(item) = stream.next().await {
          yield match item.map_err(KehtoError::from)? {
            StoreMessage::Event(event) => StoreMessage::Event(decrypt_for_napplet(&context, event).await),
            StoreMessage::Eose => StoreMessage::Eose,
          };
        }
      }
    })
  }

  pub fn request(&self, relays: Vec<String>, filters: Vec<Filter>) -> Rx<Event, KehtoError> {
    let context = self.0.clone();
    rx::try_cold(move || {
      let context = context.clone();
      let mut stream = rx::primed(rx::try_bounded(
        context.pool.request(relays.clone(), filters.clone()),
        context.capacity,
      ));
      async_stream::try_stream! {
        while let Some(item) = stream.next().await {
          if let Some(event) = context.event_store.add(item.map_err(KehtoError::from)?) {
            yield decrypt_for_napplet(&context, event).await;
          }
        }
      }
    })
  }

  pub async fn publish(&self, relays: Vec<String>, event: Event) -> KehtoResult<()> {
    publish_through_store(&self.0, relays, event).await?;
    Ok(())
  }
}
