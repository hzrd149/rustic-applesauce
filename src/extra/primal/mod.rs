use std::ops::Deref;
use std::sync::Arc;

use futures_util::StreamExt;
use serde_json::json;

use crate::Event;
use crate::helpers::is_event;
use crate::relay::{
  ClientMessage, Nip01Codec, Relay, RelayClientError, RelayClientFailure, RelayConfig,
  RelayMessage, RelayObservable, RelayOptions, TypedRelaySocket, next_subscription_id,
  parse_closed_error,
};
use crate::rx::{self, ObservableExt, ValueError};
use crate::streams::OperationSpec;
use crate::transport::{ManagedSocket, ManagedSocketSetupError, SocketDriver};

mod requests;
pub use requests::*;

pub const DEFAULT_PRIMAL_RELAY: &str = "wss://cache2.primal.net/v1";
pub type PrimalTimeline<P> = Result<Vec<Event>, ValueError<RelayClientFailure<P>>>;

#[derive(Clone)]
pub struct PrimalCache<S: TypedRelaySocket = Nip01Codec<ManagedSocket>>(Relay<S>);

impl PrimalCache {
  pub fn new() -> Result<(Self, SocketDriver), ManagedSocketSetupError> {
    Self::with_options(DEFAULT_PRIMAL_RELAY, RelayOptions::default())
  }

  pub fn with_options(
    url: impl Into<Arc<str>>,
    options: RelayOptions,
  ) -> Result<(Self, SocketDriver), ManagedSocketSetupError> {
    let (relay, driver) = Relay::websocket(url, options)?;
    Ok((Self(relay), driver))
  }
}

impl<S: TypedRelaySocket> From<Relay<S>> for PrimalCache<S> {
  fn from(relay: Relay<S>) -> Self {
    Self(relay)
  }
}

impl<S: TypedRelaySocket> Deref for PrimalCache<S> {
  type Target = Relay<S>;

  fn deref(&self) -> &Self::Target {
    &self.0
  }
}

macro_rules! timeline_methods {
  ($($method:ident($($arg:ident: $ty:ty),* $(,)?) => $request:expr;)+) => {
    $(
      pub async fn $method(&self, $($arg: $ty),*) -> PrimalTimeline<S::ParentEvent> {
        self.timeline_request($request.into()).await
      }
    )+
  };
}

macro_rules! limited_methods {
  ($($method:ident => $args:ident),+ $(,)?) => {
    $(
      pub async fn $method(&self, limit: Option<u64>) -> PrimalTimeline<S::ParentEvent> {
        let args = $args { limit: Some(limit.unwrap_or(20)) };
        self.timeline_request(args.into()).await
      }
    )+
  };
}

impl<S: TypedRelaySocket> PrimalCache<S> {
  pub fn cache_request(
    &self,
    request: impl Into<CacheRequest>,
  ) -> RelayObservable<Event, S::ParentEvent> {
    let relay = self.0.clone();
    let url = relay.url().to_owned();
    let filter = json!({"cache": request.into()});
    let policy = relay.options().request_reconnect;
    let timeout = RelayConfig::default().request_timeout;

    // The cache extension embeds a tuple and an object in a REQ filter,
    // outside the homogeneous NIP-01 tag arrays represented by Filter.
    let operation = OperationSpec::new(move || {
      let relay = relay.clone();
      let filter = filter.clone();
      let source = async_stream::stream! {
        let mut retries = 0;
        'connect: loop {
          let id = next_subscription_id();
          let open = ClientMessage::Custom(vec![json!("REQ"), json!(id), filter.clone()]);
          let close = ClientMessage::Close { id: id.clone() };
          let mut responses = relay.multiplex(open, Some(close), move |message| {
            matches!(message,
              RelayMessage::Event { id: source, .. }
              | RelayMessage::Eose { id: source }
              | RelayMessage::Closed { id: source, .. } if source == &id
            )
          }).activate();
          loop {
            match responses.next().await.transpose() {
              Ok(Some(RelayMessage::Event { event, .. })) => {
                if policy.reset_on_success {
                  retries = 0;
                }
                yield Ok(event);
              }
              Ok(Some(RelayMessage::Closed { message, .. })) => {
                if let Some(error) = parse_closed_error(&message) {
                  yield Err(error);
                }
                return;
              }
              Ok(_) => return, // EOSE or a clean completion
              Err(error) if error.is_reconnectable() && retries < policy.retries => {
                drop(responses);
                retries += 1;
                policy.wait(retries).await;
                continue 'connect;
              }
              Err(error) => {
                yield Err(error);
                return;
              }
            }
          }
        }
      };
      Ok(((), Box::pin(source)))
    });

    rx::from_operation(operation.timeout(timeout, RelayClientError::Timeout(timeout)))
      .map_err(move |error| error.at(url.clone()))
      .share()
      .into_cloneable_boxed()
  }

  async fn timeline_request(&self, request: CacheRequest) -> PrimalTimeline<S::ParentEvent> {
    let profiles_only = matches!(request, CacheRequest::UserSearch(_));
    let events = self
      .cache_request(request)
      .filter(move |event| !profiles_only || event.kind == 0 && is_event(&json!(event)))
      .into_cloneable_boxed();
    rx::last_value_from(rx::map_events_to_timeline(events)).await
  }

  limited_methods! {
    explore_global_trending_24h => ExploreGlobalTrending24h,
    explore_global_most_zapped_4h => ExploreGlobalMostZapped4h,
    scored_users => ScoredUsers,
    scored_users_24h => ScoredUsers24h,
    get_recommended_users => GetRecommendedUsers,
    get_suggested_users => GetSuggestedUsers,
    trending_hashtags => TrendingHashtags,
    trending_hashtags_4h => TrendingHashtags4h,
    trending_hashtags_7d => TrendingHashtags7d,
    trending_images => TrendingImages,
    trending_images_4h => TrendingImages4h,
  }

  timeline_methods! {
    explore_legend_counts(pubkey: impl Into<String>) => ExploreLegendCounts::new(pubkey.into());
    explore(params: Explore) => params;
    scored(params: Scored) => params;
    get_default_relays() => GetDefaultRelays::default();
    user_search(query: impl Into<String>, limit: Option<u64>) => UserSearch {
      limit: Some(limit.unwrap_or(10)), ..UserSearch::new(query.into())
    };
    trusted_users(limit: Option<u64>, extended_response: Option<bool>) => TrustedUsers {
      limit: Some(limit.unwrap_or(500)), extended_response: Some(extended_response.unwrap_or(true)),
    };
    user_profile_scored_content(params: UserProfileScoredContent) => params;
    user_profile_scored_media_thumbnails(params: UserProfileScoredMediaThumbnails) => params;
    search(params: Search) => params;
    advanced_search(params: AdvancedSearch) => params;
    advanced_feed(params: AdvancedFeed) => params;
    feed_directive(params: FeedDirective) => params;
    feed_directive_2(params: FeedDirective2) => params;
    get_advanced_feeds() => GetAdvancedFeeds::default();
    get_notifications(params: GetNotifications) => params;
    set_notifications_seen(pubkey: impl Into<String>, until: u64) => SetNotificationsSeen::new(pubkey.into(),until);
    get_notifications_seen(pubkey: impl Into<String>) => GetNotificationsSeen::new(pubkey.into());
    relays() => Relays::default();
    report_user(pubkey: impl Into<String>, reason: impl Into<String>) => ReportUser::new(pubkey.into(),reason.into());
    report_note(event_id: impl Into<String>, reason: impl Into<String>) => ReportNote::new(event_id.into(),reason.into());
    get_filterlist() => GetFilterlist::default();
    check_filterlist(pubkeys: Vec<String>) => CheckFilterlist::new(pubkeys);
    broadcast_reply(event: Event) => BroadcastReply::new(event);
    broadcast_events(events: Vec<Event>, relays: Vec<String>) => BroadcastEvents::new(events, relays);
    note_mentions(params: NoteMentions) => params;
    note_mentions_count(event_id: impl Into<String>) => NoteMentionsCount::new(event_id.into());
    get_media_metadata(urls: Vec<String>) => GetMediaMetadata::new(urls);
  }
}

#[cfg(test)]
mod tests;
