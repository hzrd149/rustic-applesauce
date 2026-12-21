use super::{Event, EventStore, ObservableExt, Rx, authored, by_address, matching, once, tagged};
use crate::{
  common::helpers::{
    APP_HANDLER_KIND, APP_RECOMMENDATION_KIND, NAPPLET_HANDLERS_KIND, NappletHandlerRef,
    get_napplet_handler_ref_key, get_public_napplet_handlers, get_recommended_handlers,
    is_valid_app_handler, is_valid_app_recommendation, is_valid_napplet, is_valid_napplet_handlers,
    is_valid_napplet_snapshot, napplet_supports_convention,
  },
  helpers::{ProfilePointer, get_replaceable_address_from_pointer},
  rx::{combine_latest, switch_map},
};
use indexmap::{IndexMap, IndexSet};

#[derive(Clone, Debug, PartialEq)]
pub struct RankedAppHandler {
  pub handler: Event,
  pub recommenders: Vec<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RecommendedNappletHandler {
  pub napplet: Event,
  pub r#ref: NappletHandlerRef,
  pub recommenders: Vec<String>,
}

pub fn app_handlers_model(store: &EventStore, kind: u64) -> Rx<Vec<Event>> {
  matching(
    store,
    tagged(&[APP_HANDLER_KIND], "k", &kind.to_string()),
    is_valid_app_handler,
  )
}

pub fn app_recommendations_model(
  store: &EventStore,
  kind: u64,
  authors: Option<&[String]>,
) -> Rx<Vec<Event>> {
  let mut filter = tagged(&[APP_RECOMMENDATION_KIND], "d", &kind.to_string());
  filter.authors = authors.map(<[String]>::to_vec);
  matching(store, filter, is_valid_app_recommendation)
}

pub fn user_app_handlers_model(
  store: &EventStore,
  user: impl Into<ProfilePointer>,
) -> Rx<Vec<Event>> {
  let pubkey = &user.into().pubkey;
  matching(
    store,
    authored(&[APP_HANDLER_KIND], pubkey),
    is_valid_app_handler,
  )
}

pub fn user_app_recommendations_model(
  store: &EventStore,
  user: impl Into<ProfilePointer>,
) -> Rx<Vec<Event>> {
  let pubkey = &user.into().pubkey;
  matching(
    store,
    authored(&[APP_RECOMMENDATION_KIND], pubkey),
    is_valid_app_recommendation,
  )
}

pub fn napplet_handlers_model(
  store: &EventStore,
  archetype: &str,
  authors: Option<&[String]>,
) -> Rx<Vec<Event>> {
  let mut filter = tagged(&[NAPPLET_HANDLERS_KIND], "d", archetype);
  filter.authors = authors.map(<[String]>::to_vec);
  matching(store, filter, is_valid_napplet_handlers)
}

// The first reference retains its relay hints. Stable sorting preserves the
// order of equal scores and a single author can contribute only one vote.
fn rank<P, T>(
  recommendations: Vec<Event>,
  references: impl Fn(&Event) -> Vec<(String, P)>,
  resolve: impl Fn(P, Vec<String>) -> Rx<Option<T>>,
) -> Rx<Vec<T>>
where
  T: Clone + Send + Sync + 'static,
{
  let mut votes = IndexMap::<String, (P, IndexSet<String>)>::new();
  for recommendation in recommendations {
    for (key, pointer) in references(&recommendation) {
      votes
        .entry(key)
        .or_insert((pointer, IndexSet::new()))
        .1
        .insert(recommendation.pubkey.clone());
    }
  }
  if votes.is_empty() {
    return once(Vec::new());
  }
  votes.sort_by_key(|_, (_, pubkeys)| std::cmp::Reverse(pubkeys.len()));
  let sources: Vec<_> = votes
    .into_values()
    .map(|(pointer, authors)| resolve(pointer, authors.into_iter().collect()))
    .collect();
  combine_latest(sources)
    .map(|values| values.into_iter().flatten().collect())
    .into_cloneable_boxed()
}

pub fn recommended_app_handlers_model(
  store: &EventStore,
  kind: u64,
  authors: Option<&[String]>,
) -> Rx<Vec<RankedAppHandler>> {
  let recommendations = app_recommendations_model(store, kind, authors);
  let store = store.clone();
  switch_map(recommendations, move |events| {
    rank(
      events,
      |event| {
        get_recommended_handlers(event)
          .into_iter()
          .map(|handler| {
            (
              get_replaceable_address_from_pointer(&handler.pointer),
              handler.pointer,
            )
          })
          .collect()
      },
      |pointer, recommenders| {
        by_address(&store, &pointer)
          .map(move |event| {
            event
              .filter(is_valid_app_handler)
              .map(|handler| RankedAppHandler {
                handler,
                recommenders: recommenders.clone(),
              })
          })
          .into_cloneable_boxed()
      },
    )
  })
}

pub(in crate::common) fn handler_napplet(
  store: &EventStore,
  reference: &NappletHandlerRef,
) -> Rx<Option<Event>> {
  match reference {
    NappletHandlerRef::Snapshot(pointer) => store
      .event_by_pointer(crate::store::EventLookup::Event(pointer.clone()))
      .map(|event| event.filter(is_valid_napplet_snapshot))
      .into_cloneable_boxed(),
    NappletHandlerRef::Address(pointer) => by_address(store, pointer)
      .map(|event| event.filter(is_valid_napplet))
      .into_cloneable_boxed(),
  }
}

pub fn recommended_napplet_handlers_model(
  store: &EventStore,
  archetype: &str,
  authors: Option<&[String]>,
  identity: Option<&str>,
) -> Rx<Vec<RecommendedNappletHandler>> {
  let preferences = napplet_handlers_model(store, archetype, authors);
  let store = store.clone();
  let identity = identity.map(str::to_owned);
  switch_map(preferences, move |events| {
    rank(
      events,
      |event| {
        let entries = get_public_napplet_handlers(event);
        identity
          .as_ref()
          .and_then(|id| entries.intents.get(id))
          .into_iter()
          .flatten()
          .cloned()
          .chain(entries.handlers)
          .map(|reference| (get_napplet_handler_ref_key(&reference), reference))
          .collect()
      },
      |reference, recommenders| {
        let identity = identity.clone();
        handler_napplet(&store, &reference)
          .map(move |event| {
            event
              .filter(|e| {
                identity
                  .as_deref()
                  .is_none_or(|id| napplet_supports_convention(e, id))
              })
              .map(|napplet| RecommendedNappletHandler {
                napplet,
                r#ref: reference.clone(),
                recommenders: recommenders.clone(),
              })
          })
          .into_cloneable_boxed()
      },
    )
  })
}
