use super::{GroupConfig, GroupConfigError, RelayFailure, RelayGroupError, RelayOutcome};
use crate::Filter;
use crate::relay::client::Relay as RelayClient;
use crate::relay::identity::RelayIdentity;
use crate::relay::pool::{
  PooledRelay, RelayFactory, RelayPool, RelayStatuses, WebSocketRelayFactory, observe_status,
};
use crate::relay::protocol::{Relay, TypedRelaySocket};
use crate::rx::{self, ObservableExt, Rx};
use crate::streams::{BoxStream, Capacity, OperationSpec, TaggedMerge};
use async_stream::{stream, try_stream};
use futures_util::{StreamExt, stream::SelectAll};
use indexmap::{IndexMap, IndexSet};
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::sync::Arc;
use tokio::sync::watch;
use tokio_stream::wrappers::WatchStream;

type FilterFactory<T> = Arc<dyn Fn(&RelayIdentity) -> RelayOutcome<T> + Send + Sync>;
type HandleFactory<T> = Arc<dyn Fn(&dyn std::any::Any) -> RelayOutcome<T> + Send + Sync>;
type LocalFilters<S> =
  Arc<dyn Fn(&RelayIdentity, &Relay<S>) -> RelayOutcome<Rx<Vec<Filter>>> + Send + Sync>;

pub(super) fn input_rx<T: Send + 'static, E: Error + Send + Sync + 'static>(
  source: Rx<T, E>,
) -> Rx<T, RelayFailure> {
  source.map_err(RelayFailure::new).into_cloneable_boxed()
}

fn input_stream<T: Send + 'static>(
  source: Rx<T, RelayFailure>,
  capacity: Capacity,
) -> BoxStream<Result<T, RelayGroupError>> {
  Box::pin(rx::try_bounded(source, capacity).map(|next| {
    next.map_err(|error| match error {
      rx::DeliveryError::Lagged { missed } => crate::StreamError::Lagged { missed }.into(),
      rx::DeliveryError::Source(cause) => cause.into(),
    })
  }))
}

/// A shared filter, an observable filter list, or a relay-local projection.
#[derive(Clone)]
pub enum FilterInput {
  Filters(Vec<Filter>),
  Observable(Rx<Vec<Filter>, RelayFailure>),
  ByRelay(FilterFactory<Vec<Filter>>),
  ByHandle(HandleFactory<Vec<Filter>>),
  ObservableByHandle(HandleFactory<Rx<Vec<Filter>>>),
  ObservableByRelay(FilterFactory<Rx<Vec<Filter>>>),
}

impl FilterInput {
  pub fn for_relay<S: TypedRelaySocket>(
    factory: impl Fn(&Relay<S>) -> RelayOutcome<Vec<Filter>> + Send + Sync + 'static,
  ) -> Self {
    Self::ByHandle(Self::erase_handle(factory))
  }

  pub fn observable_for_relay<S: TypedRelaySocket>(
    factory: impl Fn(&Relay<S>) -> RelayOutcome<Rx<Vec<Filter>>> + Send + Sync + 'static,
  ) -> Self {
    Self::ObservableByHandle(Self::erase_handle(factory))
  }

  fn erase_handle<S: TypedRelaySocket, T>(
    factory: impl Fn(&Relay<S>) -> RelayOutcome<T> + Send + Sync + 'static,
  ) -> HandleFactory<T> {
    Arc::new(move |handle| {
      let relay = handle
        .downcast_ref::<Relay<S>>()
        .ok_or_else(|| RelayFailure::new(GroupConfigError::IncompatibleSocket))?;
      factory(relay)
    })
  }
}

impl From<Vec<Filter>> for FilterInput {
  fn from(value: Vec<Filter>) -> Self {
    Self::Filters(value)
  }
}

impl From<Filter> for FilterInput {
  fn from(value: Filter) -> Self {
    Self::Filters(vec![value])
  }
}

impl From<crate::helpers::FilterSet> for FilterInput {
  fn from(value: crate::helpers::FilterSet) -> Self {
    Self::Filters(Vec::from(value))
  }
}

impl<T, E> From<Rx<T, E>> for FilterInput
where
  T: Into<crate::helpers::FilterSet> + Send + 'static,
  E: Error + Send + Sync + 'static,
{
  fn from(value: Rx<T, E>) -> Self {
    let source = value
      .map(|value| Vec::from(value.into()))
      .into_cloneable_boxed();
    Self::Observable(input_rx(source))
  }
}

#[derive(Clone)]
pub enum GroupRelayInput<S: TypedRelaySocket> {
  Static(Vec<PooledRelay<S>>),
  Observable(Rx<Vec<PooledRelay<S>>, RelayFailure>),
}

impl<S: TypedRelaySocket> From<Vec<PooledRelay<S>>> for GroupRelayInput<S> {
  fn from(relays: Vec<PooledRelay<S>>) -> Self {
    Self::Static(relays)
  }
}

impl<S: TypedRelaySocket, E: Error + Send + Sync + 'static> From<Rx<Vec<PooledRelay<S>>, E>>
  for GroupRelayInput<S>
{
  fn from(relays: Rx<Vec<PooledRelay<S>>, E>) -> Self {
    Self::Observable(input_rx(relays))
  }
}

#[derive(Clone)]
enum Member<S: TypedRelaySocket> {
  Url,
  Selected(RelayOutcome<PooledRelay<S>>),
}

impl<S: TypedRelaySocket> Member<S> {
  fn relay<F: RelayFactory<Socket = S>>(
    &self,
    identity: &RelayIdentity,
    pool: &RelayPool<F>,
  ) -> RelayOutcome<PooledRelay<S>> {
    match self {
      Self::Selected(relay) => relay.clone(),
      Self::Url => pool
        .relay_identity(identity.clone())
        .map_err(RelayFailure::new),
    }
  }

  fn matches(&self, relay: &PooledRelay<S>, current: Option<&PooledRelay<S>>) -> bool {
    match self {
      Self::Selected(pinned) => pinned
        .as_ref()
        .is_ok_and(|handle| handle.same_instance(relay)),
      Self::Url => current.is_some_and(|handle| handle.same_instance(relay)),
    }
  }
}

// Two pools can each own a different relay at the same URL. Keep those
// handles distinct for manual membership and project them per operation.
#[derive(Clone, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
struct MemberKey {
  identity: RelayIdentity,
  instance: Option<usize>,
}

impl MemberKey {
  fn url(identity: RelayIdentity) -> Self {
    Self {
      identity,
      instance: None,
    }
  }

  fn handle<S: TypedRelaySocket>(relay: &PooledRelay<S>) -> Self {
    Self {
      identity: relay.identity().clone(),
      instance: Some(relay.instance_key()),
    }
  }
}

type Members<S> = IndexMap<MemberKey, Member<S>>;
type MembershipStream<S> = BoxStream<Result<Members<S>, RelayGroupError>>;
// Register each member before its first local filter arrives. Otherwise a
// sibling failing synchronously could settle the entire operation too early.
type Target<S> = RelayOutcome<(PooledRelay<S>, Option<Vec<Filter>>)>;
type Targets<S> = IndexMap<MemberKey, Target<S>>;
type TargetStream<S> = BoxStream<Result<Targets<S>, RelayGroupError>>;

#[derive(Clone)]
enum Membership<S: TypedRelaySocket> {
  Manual(watch::Sender<Members<S>>),
  Controlled(Rx<Result<Members<S>, RelayGroupError>, RelayFailure>),
  Invalid(RelayGroupError),
}

impl<S: TypedRelaySocket> Membership<S> {
  fn stream(&self, capacity: Capacity) -> MembershipStream<S> {
    match self {
      Self::Manual(members) => Box::pin(WatchStream::new(members.subscribe()).map(Ok)),
      Self::Controlled(source) => {
        Box::pin(input_stream(source.clone(), capacity).map(Result::flatten))
      }
      Self::Invalid(error) => Box::pin(futures_util::stream::iter([Err(error.clone())])),
    }
  }

  fn sender(&self) -> Result<&watch::Sender<Members<S>>, RelayGroupError> {
    match self {
      Self::Manual(sender) => Ok(sender),
      _ => Err(RelayGroupError::Controlled),
    }
  }
}

fn normalize<S: TypedRelaySocket>(
  urls: impl IntoIterator<Item = impl AsRef<str>>,
  capacity: Capacity,
) -> Result<Members<S>, RelayGroupError> {
  let mut members = Members::new();
  for url in urls {
    members.insert(MemberKey::url(RelayIdentity::try_new(url)?), Member::Url);
    if members.len() > capacity.get() {
      return Err(
        GroupConfigError::TooManyMembers {
          capacity: capacity.get(),
        }
        .into(),
      );
    }
  }
  Ok(members)
}

fn normalize_handles<S: TypedRelaySocket>(
  relays: impl IntoIterator<Item = Result<PooledRelay<S>, crate::relay::RelayIdentityError>>,
  capacity: Capacity,
) -> Result<Members<S>, RelayGroupError> {
  let mut members = Members::new();
  for relay in relays {
    let relay = relay?;
    members.insert(MemberKey::handle(&relay), Member::Selected(Ok(relay)));
    if members.len() > capacity.get() {
      return Err(
        GroupConfigError::TooManyMembers {
          capacity: capacity.get(),
        }
        .into(),
      );
    }
  }
  Ok(members)
}

fn client_members<S: TypedRelaySocket>(
  clients: Vec<RelayClient<S>>,
  capacity: Capacity,
) -> Result<Members<S>, RelayGroupError> {
  normalize_handles(clients.iter().map(RelayClient::group_member), capacity)
}

/// A mutable or externally controlled relay group. Each operation owns its
/// own keyed children and only replaces the ones whose input changed.
pub struct LiveRelayGroup<F: RelayFactory = WebSocketRelayFactory> {
  pub(super) pool: RelayPool<F>,
  pub(super) config: GroupConfig,
  membership: Membership<F::Socket>,
  follow_liveness: bool,
}

impl<F: RelayFactory> Clone for LiveRelayGroup<F> {
  fn clone(&self) -> Self {
    Self {
      pool: self.pool.clone(),
      config: self.config.clone(),
      membership: self.membership.clone(),
      follow_liveness: self.follow_liveness,
    }
  }
}

/// The type parameter distinguishes an ordinary iterator from an observable.
/// Callers can supply either input directly without collecting a new list.
pub trait PoolRelayInput<Kind> {
  fn resolve<F: RelayFactory>(
    self,
    pool: &RelayPool<F>,
    live: bool,
  ) -> Result<LiveRelayGroup<F>, RelayGroupError>;
}

impl<I> PoolRelayInput<Vec<String>> for I
where
  I: IntoIterator,
  I::Item: AsRef<str>,
{
  fn resolve<F: RelayFactory>(
    self,
    pool: &RelayPool<F>,
    live: bool,
  ) -> Result<LiveRelayGroup<F>, RelayGroupError> {
    let config = GroupConfig::default();
    let mut members = normalize(self, config.membership_capacity())?;
    if !live {
      LiveRelayGroup::filter_members(pool, &mut members);
    }
    Ok(LiveRelayGroup::manual(pool.clone(), config, members, live))
  }
}

impl<E: std::error::Error + Send + Sync + 'static> PoolRelayInput<Rx<Vec<String>, E>>
  for Rx<Vec<String>, E>
{
  fn resolve<F: RelayFactory>(
    self,
    pool: &RelayPool<F>,
    live: bool,
  ) -> Result<LiveRelayGroup<F>, RelayGroupError> {
    let mut group = pool.group_observable(self);
    group.follow_liveness = live;
    Ok(group)
  }
}

impl<F: RelayFactory> RelayPool<F> {
  pub fn group<K>(
    &self,
    urls: impl PoolRelayInput<K>,
  ) -> Result<LiveRelayGroup<F>, RelayGroupError> {
    let group = urls.resolve(self, false)?;
    group.pin_static_relays();
    Ok(group)
  }

  pub fn live_group<K>(
    &self,
    urls: impl PoolRelayInput<K>,
  ) -> Result<LiveRelayGroup<F>, RelayGroupError> {
    urls.resolve(self, true)
  }

  pub fn group_observable<E: std::error::Error + Send + Sync + 'static>(
    &self,
    urls: Rx<Vec<String>, E>,
  ) -> LiveRelayGroup<F> {
    LiveRelayGroup::from_observable(self.clone(), urls)
  }

  pub(super) fn operation_group<K>(
    &self,
    urls: impl PoolRelayInput<K>,
    live: bool,
  ) -> LiveRelayGroup<F> {
    // A cold operation does not allocate its relay handles before activation.
    let group = urls.resolve(self, live);
    group.unwrap_or_else(|error| LiveRelayGroup {
      pool: self.clone(),
      config: Default::default(),
      membership: Membership::Invalid(error),
      follow_liveness: false,
    })
  }
}

impl<F: RelayFactory> LiveRelayGroup<F> {
  // An explicitly constructed static group owns the selected instances.
  // Replacing a pool entry later must not silently migrate this group.
  fn pin_static_relays(&self) {
    if let Membership::Manual(sender) = &self.membership {
      let mut members = sender.borrow().clone();
      for (key, member) in &mut members {
        *member = Member::Selected(member.relay(&key.identity, &self.pool));
      }
      sender.send_replace(members);
    }
  }

  pub fn new(
    pool: RelayPool<F>,
    urls: impl IntoIterator<Item = impl AsRef<str>>,
  ) -> Result<Self, RelayGroupError> {
    Self::with_config(pool, urls, GroupConfig::default())
  }

  pub fn with_config(
    pool: RelayPool<F>,
    urls: impl IntoIterator<Item = impl AsRef<str>>,
    config: GroupConfig,
  ) -> Result<Self, RelayGroupError> {
    let members = normalize(urls, config.membership_capacity())?;
    Ok(Self::manual(pool, config, members, false))
  }

  fn manual(
    pool: RelayPool<F>,
    config: GroupConfig,
    members: Members<F::Socket>,
    follow_liveness: bool,
  ) -> Self {
    Self {
      pool,
      config,
      membership: Membership::Manual(watch::channel(members).0),
      follow_liveness,
    }
  }

  pub fn from_relays(
    pool: RelayPool<F>,
    input: impl Into<GroupRelayInput<F::Socket>>,
  ) -> Result<Self, RelayGroupError> {
    Self::from_input(pool, input.into())
  }

  pub fn from_clients(
    pool: &RelayPool<F>,
    clients: Vec<RelayClient<F::Socket>>,
  ) -> Result<Self, RelayGroupError> {
    let config = GroupConfig::default();
    let members = client_members(clients, config.membership_capacity())?;
    Ok(Self::manual(pool.clone(), config, members, false))
  }

  pub fn from_client_observable<E: Error + Send + Sync + 'static>(
    pool: &RelayPool<F>,
    clients: Rx<Vec<RelayClient<F::Socket>>, E>,
  ) -> Self {
    let config = GroupConfig::default();
    let capacity = config.membership_capacity();
    let source = input_rx(clients)
      .map(move |next| client_members(next, capacity))
      .into_cloneable_boxed();
    Self {
      pool: pool.clone(),
      config,
      membership: Membership::Controlled(source),
      follow_liveness: false,
    }
  }

  fn from_input(
    pool: RelayPool<F>,
    input: GroupRelayInput<F::Socket>,
  ) -> Result<Self, RelayGroupError> {
    let config = GroupConfig::default();
    let capacity = config.membership_capacity();
    let membership = match input {
      GroupRelayInput::Static(relays) => Membership::Manual(
        watch::channel(normalize_handles(relays.into_iter().map(Ok), capacity)?).0,
      ),
      GroupRelayInput::Observable(relays) => Membership::Controlled(
        relays
          .map(move |next| normalize_handles(next.into_iter().map(Ok), capacity))
          .into_cloneable_boxed(),
      ),
    };
    Ok(Self {
      pool,
      config,
      membership,
      follow_liveness: false,
    })
  }

  pub fn from_observable<E: std::error::Error + Send + Sync + 'static>(
    pool: RelayPool<F>,
    urls: Rx<Vec<String>, E>,
  ) -> Self {
    Self::from_urls(pool, input_rx(urls), false)
  }

  pub(super) fn from_urls(
    pool: RelayPool<F>,
    urls: Rx<Vec<String>, RelayFailure>,
    follow_liveness: bool,
  ) -> Self {
    let config = GroupConfig::default();
    let capacity = config.membership_capacity();
    let membership = Membership::Controlled(
      urls
        .map(move |next| normalize(next, capacity))
        .into_cloneable_boxed(),
    );
    Self {
      pool,
      config,
      membership,
      follow_liveness,
    }
  }

  pub fn relays(&self) -> Result<Vec<RelayIdentity>, RelayGroupError> {
    Ok(
      self
        .membership
        .sender()?
        .borrow()
        .keys()
        .map(|key| key.identity.clone())
        .collect(),
    )
  }

  pub fn relay_handles(&self) -> Result<Vec<PooledRelay<F::Socket>>, RelayGroupError> {
    let members = self.membership.sender()?.borrow().clone();
    members
      .iter()
      .map(|(key, member)| {
        member
          .relay(&key.identity, &self.pool)
          .map_err(RelayGroupError::from)
      })
      .collect()
  }

  pub fn clients(&self) -> Result<Vec<RelayClient<F::Socket>>, RelayGroupError> {
    Ok(
      self
        .relay_handles()?
        .into_iter()
        .map(RelayClient::from_pooled)
        .collect(),
    )
  }

  pub fn has_client(&self, relay: &RelayClient<F::Socket>) -> Result<bool, RelayGroupError> {
    self.has_relay(&relay.group_member()?)
  }

  pub fn add_client(&self, relay: &RelayClient<F::Socket>) -> Result<bool, RelayGroupError> {
    self.add_relay(relay.group_member()?)
  }

  pub fn remove_client(&self, relay: &RelayClient<F::Socket>) -> Result<bool, RelayGroupError> {
    self.remove_relay(&relay.group_member()?)
  }

  pub fn has_relay(&self, relay: &PooledRelay<F::Socket>) -> Result<bool, RelayGroupError> {
    let current = self.pool.current_relay(relay.identity());
    Ok(
      self
        .membership
        .sender()?
        .borrow()
        .iter()
        .any(|(key, member)| {
          &key.identity == relay.identity() && member.matches(relay, current.as_ref())
        }),
    )
  }

  pub fn has(&self, url: impl AsRef<str>) -> Result<bool, RelayGroupError> {
    let identity = RelayIdentity::try_new(url)?;
    Ok(
      self
        .membership
        .sender()?
        .borrow()
        .keys()
        .any(|key| key.identity == identity),
    )
  }

  pub fn add(&self, url: impl AsRef<str>) -> Result<bool, RelayGroupError> {
    self.insert(RelayIdentity::try_new(url)?, None)
  }

  pub fn add_relay(&self, relay: PooledRelay<F::Socket>) -> Result<bool, RelayGroupError> {
    self.insert(relay.identity().clone(), Some(relay))
  }

  fn insert(
    &self,
    identity: RelayIdentity,
    handle: Option<PooledRelay<F::Socket>>,
  ) -> Result<bool, RelayGroupError> {
    let capacity = self.config.membership_capacity().get();
    let current = self.pool.current_relay(&identity);
    let mut full = false;
    let changed = self.membership.sender()?.send_if_modified(|members| {
      let duplicate = members.iter().any(|(key, existing)| {
        key.identity == identity
          && handle
            .as_ref()
            .is_none_or(|relay| existing.matches(relay, current.as_ref()))
      });
      if duplicate {
        return false;
      }
      if members.len() >= capacity {
        full = true;
        return false;
      }
      let (key, member) = match handle {
        Some(relay) => (MemberKey::handle(&relay), Member::Selected(Ok(relay))),
        None => (MemberKey::url(identity), Member::Url),
      };
      members.insert(key, member);
      true
    });
    if full {
      Err(GroupConfigError::TooManyMembers { capacity }.into())
    } else {
      Ok(changed)
    }
  }

  pub fn remove(&self, url: impl AsRef<str>) -> Result<bool, RelayGroupError> {
    let identity = RelayIdentity::try_new(url)?;
    Ok(self.membership.sender()?.send_if_modified(|members| {
      let count = members.len();
      members.retain(|key, _| key.identity != identity);
      members.len() != count
    }))
  }

  pub fn remove_relay(&self, relay: &PooledRelay<F::Socket>) -> Result<bool, RelayGroupError> {
    let current = self.pool.current_relay(relay.identity());
    Ok(self.membership.sender()?.send_if_modified(|members| {
      let count = members.len();
      members.retain(|key, member| {
        &key.identity != relay.identity() || !member.matches(relay, current.as_ref())
      });
      members.len() != count
    }))
  }

  pub fn status(&self) -> Rx<RelayStatuses, RelayGroupError> {
    let group = self.clone();
    let source = rx::try_cold(move || {
      let membership = group
        .targets(Vec::new().into(), Fanout::Live)
        .map(move |next| {
          next?
            .into_iter()
            .map(|(key, target)| {
              let (relay, _) = target?;
              Ok((key.identity, relay))
            })
            .collect()
        });
      observe_status(membership, true)
    });
    rx::share_replay(source, 1, true)
  }

  fn filter_members(pool: &RelayPool<F>, members: &mut Members<F::Socket>) {
    if pool.liveness().is_empty() {
      return;
    }
    let urls = members
      .keys()
      .map(|key| key.identity.to_string())
      .collect::<Vec<_>>();
    let allowed = pool
      .filter_relays(&urls)
      .into_iter()
      .collect::<BTreeSet<_>>();
    members.retain(|url, _| allowed.contains(url.identity.as_str()));
  }

  // Membership, filter and liveness updates are sampled before any child
  // is polled. A generation with unchanged filters is retained throughout.
  fn targets(&self, input: FilterInput, mode: Fanout) -> TargetStream<F::Socket> {
    let local = |open: LocalFilters<F::Socket>| {
      rx::primed(local_filter_streams(
        self.targets(Vec::new().into(), mode),
        open,
        self.config.membership_capacity(),
      ))
    };
    // Both kinds of relay-local factory are evaluated once per admitted
    // generation. Adding an unrelated member must not recreate its siblings.
    let (initial, updates) = match input {
      FilterInput::ByRelay(build) => return local(Arc::new(move |url, _| build(url).map(rx::of))),
      FilterInput::ByHandle(build) => {
        return local(Arc::new(move |_, relay| build(relay).map(rx::of)));
      }
      FilterInput::ObservableByRelay(open) => return local(Arc::new(move |url, _| open(url))),
      FilterInput::ObservableByHandle(open) => return local(Arc::new(move |_, relay| open(relay))),
      FilterInput::Filters(value) => (Some(value), None),
      FilterInput::Observable(rx) => (None, Some(rx)),
    };
    let group = self.clone();
    // Install both hot inputs in the defer factory. Moving their first polls
    // into the Tokio task loses synchronous next/complete pairs from Subjects.
    let mut source = rx::primed(group.membership.stream(group.config.membership_capacity()));
    let mut filters =
      updates.map(|source| rx::primed(input_stream(source, group.config.membership_capacity())));
    Box::pin(try_stream! {
      let mut health = SelectAll::new();
      if group.follow_liveness {
        for tracker in group.pool.liveness() {
          health.push(tracker.changes());
        }
      }
      let mut current_filters = initial;
      let mut latest = None;
      let mut selected = Members::new();
      let mut source_open = true;
      loop {
        let membership_changed = tokio::select! {
          biased;
          next = source.next(), if source_open => match next {
            Some(data) => data.map(|value| {
              latest = Some(value);
              true
            }),
            None => {
              source_open = false;
              if latest.is_none() {
                return;
              }
              continue;
            }
          },
          next = async { filters.as_mut().expect("filter stream enabled").next().await }, if filters.is_some() => match next {
            Some(data) => data.map(|value| {
              current_filters = Some(value);
              false
            }),
            None => {
              filters = None;
              if current_filters.is_none() {
                return;
              }
              continue;
            }
          },
          _ = health.next(), if !health.is_empty() => Ok(true),
          else => return,
        }?;
        let Some(members) = &latest else { continue };
        if membership_changed {
          selected = project_members(members, mode);
          // A manual one-shot group was filtered once when it was created.
          if group.follow_liveness || matches!(group.membership, Membership::Controlled(_)) {
            Self::filter_members(&group.pool, &mut selected);
          }
        }
        if selected.is_empty() {
          yield Targets::new();
          continue;
        }
        let Some(filters) = &current_filters else { continue };
        let mut plans = Targets::new();
        for (key, local) in &selected {
          let selected = local.relay(&key.identity, &group.pool)
            .map(|relay| (relay, Some(filters.clone())));
          plans.insert(key.clone(), selected);
        }
        yield plans;
      }
    })
  }
}

fn local_filter_streams<S: TypedRelaySocket>(
  mut source: TargetStream<S>,
  open: LocalFilters<S>,
  capacity: Capacity,
) -> TargetStream<S> {
  Box::pin(try_stream! {
    let mut plans = Targets::new();
    let mut current = BTreeMap::<MemberKey, PooledRelay<S>>::new();
    let mut local = TaggedMerge::new();
    let mut source_open = true;
    loop {
      let membership = tokio::select! {
        biased;
        next = source.next(), if source_open => {
          let Some(next) = next else {
            source_open = false;
            continue;
          };
          next
        },
        next = local.next(), if !local.is_empty() => {
          if let Some(item) = next {
            let relay = current[&item.key].clone();
            let update = match item.value {
              Ok(filters) => Ok((relay, Some(filters))),
              Err(error) => {
                local.remove(&item.key);
                Err(RelayFailure::new(error))
              }
            };
            plans.insert(item.key, update);
            yield plans.clone();
          }
          continue;
        },
        else => return,
      }?;
      current.retain(|url, old| {
        let retained = membership.get(url).is_some_and(|plan| {
          plan.as_ref().is_ok_and(|(relay, _)| old.same_instance(relay))
        });
        if !retained {
          local.remove(url);
        }
        retained
      });
      let mut next = Targets::new();
      for (key, target) in membership {
        let plan = if current.contains_key(&key) {
          plans[&key].clone()
        } else {
          target.and_then(|(relay, _)| {
            current.insert(key.clone(), relay.clone());
            let stream = open(&key.identity, relay.as_relay())?;
            local.insert(key.clone(), rx::primed(rx::bounded(stream, capacity)));
            Ok((relay,None))
          })
        };
        next.insert(key, plan);
      }
      plans = next;
      yield plans.clone();
    }
  })
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Fanout {
  Live,
  Raw,
  Count,
  Snapshot,
  Sync,
}

fn project_members<S: TypedRelaySocket>(members: &Members<S>, mode: Fanout) -> Members<S> {
  if matches!(mode, Fanout::Raw | Fanout::Snapshot) {
    return members.clone();
  }
  let mut projected = Members::new();
  for (key, member) in members {
    // All normalized operations select the last instance. Only COUNT
    // also moves that URL to the position of its final occurrence.
    let key = MemberKey::url(key.identity.clone());
    if mode == Fanout::Count {
      projected.shift_remove(&key);
    }
    projected.insert(key, member.clone());
  }
  projected
}

pub(super) enum Cohort<T> {
  Changed {
    members: IndexSet<RelayIdentity>,
    replaced: BTreeSet<RelayIdentity>,
  },
  Delivery {
    from: RelayIdentity,
    outcome: RelayOutcome<T>,
  },
  Finished(RelayIdentity),
}

pub(super) type CohortStream<T> = BoxStream<Result<Cohort<T>, RelayGroupError>>;

type Prepared<S, T> = BTreeMap<usize, (PooledRelay<S>, OperationSpec<T, RelayFailure, ()>)>;

impl<F: RelayFactory> LiveRelayGroup<F> {
  // A hot directory may publish several changes before the executor runs.
  // Attach each new filter listener in the membership callback. Keep only the
  // current cohort, and leave transport activation to the ordinary fanout.
  pub(super) fn dynamic_fanout<T: Send + 'static>(
    &self,
    mode: Fanout,
    build: impl Fn(&PooledRelay<F::Socket>) -> OperationSpec<T, RelayFailure, ()>
    + Send
    + Sync
    + 'static,
  ) -> CohortStream<T> {
    let mut group = self.clone();
    let prepared = Arc::new(parking_lot::Mutex::new(Prepared::<F::Socket, T>::new()));
    let build = Arc::new(build);
    let resolve = {
      let prepared = prepared.clone();
      move |relay: &PooledRelay<F::Socket>| {
        let current = prepared
          .lock()
          .get(&relay.instance_key())
          .map(|(_, operation)| operation.clone());
        current.unwrap_or_else(|| build(relay))
      }
    };
    if let Membership::Controlled(source) = &self.membership {
      let prepare = resolve.clone();
      let pool = self.pool.clone();
      let source = source.clone().map(move |mut next| {
        if let Ok(members) = &mut next {
          *members = project_members(members, mode);
          let mut selected = members.clone();
          Self::filter_members(&pool, &mut selected);
          let mut registry = Prepared::new();
          for (key, member) in selected {
            let selected = member.relay(&key.identity, &pool);
            if let Ok(relay) = &selected {
              let operation = prepare(relay);
              registry.insert(relay.instance_key(), (relay.clone(), operation));
            }
            // Preserve the generation and any admission failure through the
            // scheduler handoff, without invoking a fallible factory twice.
            members.insert(key, Member::Selected(selected));
          }
          // Listener disposal may call user code. Keep it outside the lock.
          let old = std::mem::replace(&mut *prepared.lock(), registry);
          drop(old);
        }
        next
      });
      group.membership = Membership::Controlled(source.into_cloneable_boxed());
    }
    rx::primed(group.fanout(Vec::new().into(), mode, move |relay, _| resolve(relay)))
  }

  /// Installs a complete replacement cohort before polling any newly admitted
  /// child. This makes synchronous failures and removed-generation races safe.
  pub(super) fn fanout<T, E, Build>(
    &self,
    input: FilterInput,
    mode: Fanout,
    build: Build,
  ) -> CohortStream<T>
  where
    T: Send + 'static,
    E: Into<RelayFailure> + Send + Sync + 'static,
    Build: Fn(&PooledRelay<F::Socket>, Vec<Filter>) -> OperationSpec<T, E, ()> + Send + 'static,
  {
    let mut targets = Some(self.targets(input, mode));
    Box::pin(stream! {
      let mut current = BTreeMap::<MemberKey, Target<F::Socket>>::new();
      let mut order = IndexSet::new();
      let mut active = TaggedMerge::new();
      let mut initial = true;
      loop {
        tokio::select! {
          biased;
          next = async {targets.as_mut().expect("targets active").next().await}, if targets.is_some() => {
            let Some(next) = next else {
              targets = None;
              continue;
            };
            let next = match next {
              Ok(next) => next,
              Err(error) => {
                yield Err(error);
                return;
              }
            };
            // Publish uses take(1) semantics. Release the membership
            // subscription now, even when the acknowledgements take longer.
            targets = targets.filter(|_| mode != Fanout::Snapshot);
            let reordered = !order.iter().eq(next.keys());
            order = next.keys().cloned().collect();
            let mut replaced = BTreeSet::new();
            current.retain(|url, _| {
              if next.contains_key(url) {
                return true;
              }
              active.remove(url);
              replaced.insert(url.identity.clone());
              false
            });
            for (url, selected) in next {
              match selected {
                Ok((relay, filters)) => {
                  if let Some(Ok((old, previous))) = current.get(&url)
                    && old.same_instance(&relay) && previous == &filters
                  {
                    continue;
                  }
                  if let Some(value) = &filters {
                    let child = build(&relay, value.clone()).activate()
                      .map(|item| Some(item.map_err(Into::into)))
                      .chain(futures_util::stream::iter([None]));
                    active.insert(url.clone(), child);
                  } else {
                    active.remove(&url);
                  }
                  current.insert(url.clone(), Ok((relay, filters)));
                }
                Err(error) => {
                  if let Some(Err(previous)) = current.get(&url)
                    && Arc::ptr_eq(&previous.0, &error.0)
                  {
                    continue;
                  }
                  current.insert(url.clone(), Err(error.clone()));
                  active.insert(url.clone(), futures_util::stream::iter([Some(Err(error)), None]));
                }
              }
              replaced.insert(url.identity);
            }
            if initial || reordered || !replaced.is_empty() {
              initial = false;
              yield Ok(Cohort::Changed { members: order.iter().map(|key| key.identity.clone()).collect(), replaced });
            }
          },
          next = active.next(), if !active.is_empty() => {
            if let Some(item) = next {
              yield Ok(match item.value {
                Some(outcome) => Cohort::Delivery { from: item.key.identity, outcome },
                None => {
                  // Sync removes completed entries. A later membership
                  // notification may start them again while siblings run.
                  if mode == Fanout::Sync { current.remove(&item.key); }
                  Cohort::Finished(item.key.identity)
                },
              });
            }
          },
          else => return,
        }
      }
    })
  }
}
