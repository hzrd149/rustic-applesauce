use super::*;
use crate::relay::support::test_socket::{FakeSocket, Signal, item};
use crate::relay::{RelayReconnectTimer, RetryPolicy};
use crate::streams::SendError;
use parking_lot::Mutex;
use serde_json::Value;
use std::time::Duration;

fn fixture() -> (FakeSocket, PrimalCache<FakeSocket>) {
  let (socket, relay) = FakeSocket::new();
  (
    socket,
    PrimalCache::from(relay.with_url("wss://primal.example/")),
  )
}

async fn frame(socket: &FakeSocket) -> ClientMessage {
  for _ in 0..100 {
    if !socket.empty() {
      break;
    }
    tokio::task::yield_now().await;
  }
  socket.take()
}

async fn request(socket: &FakeSocket, expected: Value) -> String {
  let message = frame(socket).await;
  let raw: Value = serde_json::from_str(&message.to_json().unwrap()).unwrap();
  let id = raw[1].as_str().unwrap();
  assert!(!id.is_empty());
  assert_eq!(raw, json!(["REQ", id, {"cache": expected}]));
  let decoded: CacheRequest = serde_json::from_value(raw[2]["cache"].clone()).unwrap();
  assert_eq!(json!(decoded), expected);
  id.to_owned()
}

async fn closed(socket: &FakeSocket, id: &str) {
  assert_eq!(frame(socket).await, ClientMessage::Close { id: id.into() });
}

async fn empty_timeline(
  socket: &FakeSocket,
  future: impl Future<Output = PrimalTimeline<Signal>>,
  expected: Value,
) {
  let (timeline, id) = tokio::join!(future, async {
    let id = request(socket, expected).await;
    socket.eose(&id);
    id
  });
  assert!(timeline.unwrap().is_empty());
  closed(socket, &id).await;
}

#[test]
fn primal_constructor_uses_the_pinned_endpoint_and_relay_options_without_connecting() {
  let (cache, _driver) = PrimalCache::new().unwrap();
  assert_eq!(DEFAULT_PRIMAL_RELAY, "wss://cache2.primal.net/v1");
  assert_eq!(cache.url(), DEFAULT_PRIMAL_RELAY);
  let options = RelayOptions {
    request_reconnect: RetryPolicy::never(),
    ..Default::default()
  };
  let (custom, _driver) = PrimalCache::with_options("wss://primal.example", options).unwrap();
  assert_eq!(custom.url(), "wss://primal.example");
  assert_eq!(custom.options().request_reconnect, RetryPolicy::never());
  assert!(matches!(
    PrimalCache::with_options("invalid", RelayOptions::default()),
    Err(ManagedSocketSetupError::InvalidUrl(_))
  ));
}

#[tokio::test]
async fn primal_discovery_calls_match_pinned_method_names_and_optional_limit_defaults() {
  let (socket, cache) = fixture();
  macro_rules! limits {
    ($($method:ident, $ty:ident, $wire:literal;)+) => {
      $(
        assert_eq!(json!(CacheRequest::from($ty::default())),json!([$wire,{}]));
        empty_timeline(&socket,cache.$method(None),json!([$wire,{"limit":20}])).await;
        empty_timeline(&socket,cache.$method(Some(0)),json!([$wire,{"limit":0}])).await;
      )+
    };
  }
  limits! {
    explore_global_trending_24h, ExploreGlobalTrending24h, "explore_global_trending_24h";
    explore_global_most_zapped_4h, ExploreGlobalMostZapped4h, "explore_global_mostzapped_4h";
    scored_users, ScoredUsers, "scored_users";
    scored_users_24h, ScoredUsers24h, "scored_users_24h";
    get_recommended_users, GetRecommendedUsers, "get_recommended_users";
    get_suggested_users, GetSuggestedUsers, "get_suggested_users";
    trending_hashtags, TrendingHashtags, "trending_hashtags";
    trending_hashtags_4h, TrendingHashtags4h, "trending_hashtags_4h";
    trending_hashtags_7d, TrendingHashtags7d, "trending_hashtags_7d";
    trending_images, TrendingImages, "trending_images";
    trending_images_4h, TrendingImages4h, "trending_images_4h";
  }
  empty_timeline(
    &socket,
    cache.explore_legend_counts("p"),
    json!(["explore_legend_counts",{"pubkey":"p"}]),
  )
  .await;
  let explore = Explore {
    group_by_pubkey: Some(false),
    ..Explore::new(Timeframe::Popular)
  };
  empty_timeline(
    &socket,
    cache.explore(explore),
    json!(["explore",{"timeframe":"popular","group_by_pubkey":false}]),
  )
  .await;
  empty_timeline(
    &socket,
    cache.scored(Scored::new(Timeframe::Trending)),
    json!(["scored",{"timeframe":"trending"}]),
  )
  .await;
  assert_eq!(json!(TrustedUsers::default()), json!({}));
  empty_timeline(
    &socket,
    cache.trusted_users(None, None),
    json!(["trusted_users",{"limit":500,"extended_response":true}]),
  )
  .await;
  empty_timeline(
    &socket,
    cache.trusted_users(Some(7), Some(false)),
    json!(["trusted_users",{"limit":7,"extended_response":false}]),
  )
  .await;
}

#[tokio::test]
async fn primal_feed_profile_and_search_calls_preserve_typed_filters_and_omit_absent_fields() {
  let (socket, cache) = fixture();
  let content = UserProfileScoredContent {
    since: Some(1),
    ..UserProfileScoredContent::new("p".into())
  };
  empty_timeline(
    &socket,
    cache.user_profile_scored_content(content),
    json!(["user_profile_scored_content",{"pubkey":"p","since":1}]),
  )
  .await;
  empty_timeline(
    &socket,
    cache.user_profile_scored_media_thumbnails(UserProfileScoredMediaThumbnails::new("p".into())),
    json!(["user_profile_scored_media_thumbnails",{"pubkey":"p"}]),
  )
  .await;
  empty_timeline(
    &socket,
    cache.search(Search::new("find".into())),
    json!(["search",{"query":"find"}]),
  )
  .await;
  let advanced = AdvancedSearch {
    sort: Some(SearchSort::Latest),
    ..AdvancedSearch::new("find".into())
  };
  empty_timeline(
    &socket,
    cache.advanced_search(advanced),
    json!(["advanced_search",{"query":"find","sort":"latest"}]),
  )
  .await;
  assert!(
    serde_json::from_value::<AdvancedSearch>(json!({"query":"find","sort":"random"})).is_err()
  );
  assert!(serde_json::from_value::<Explore>(json!({"timeframe":"latest"})).is_err());
  for malformed in [
    json!(["search"]),
    json!(["search", {}]),
    json!(["unknown", {}]),
  ] {
    assert!(serde_json::from_value::<CacheRequest>(malformed).is_err());
  }
  empty_timeline(
    &socket,
    cache.advanced_feed(AdvancedFeed::new("feed".into())),
    json!(["advanced_feed",{"feed_type":"feed"}]),
  )
  .await;
  empty_timeline(
    &socket,
    cache.feed_directive(FeedDirective::new("p".into(), "feed".into())),
    json!(["feed_directive",{"pubkey":"p","feed_type":"feed"}]),
  )
  .await;
  empty_timeline(
    &socket,
    cache.feed_directive_2(FeedDirective2::new("p".into(), "feed".into())),
    json!(["feed_directive_2",{"pubkey":"p","feed_type":"feed"}]),
  )
  .await;
  empty_timeline(
    &socket,
    cache.get_advanced_feeds(),
    json!(["get_advanced_feeds", {}]),
  )
  .await;
  empty_timeline(
    &socket,
    cache.get_default_relays(),
    json!(["get_default_relays", {}]),
  )
  .await;
  empty_timeline(&socket, cache.relays(), json!(["relays", {}])).await;
}

#[tokio::test]
async fn primal_notifications_mentions_and_broadcasts_preserve_exact_payloads() {
  let (socket, cache) = fixture();
  empty_timeline(
    &socket,
    cache.get_notifications(GetNotifications::new("p".into())),
    json!(["get_notifications",{"pubkey":"p"}]),
  )
  .await;
  empty_timeline(
    &socket,
    cache.get_notifications_seen("p"),
    json!(["get_notifications_seen",{"pubkey":"p"}]),
  )
  .await;
  empty_timeline(
    &socket,
    cache.set_notifications_seen("p", 12),
    json!(["set_notifications_seen",{"pubkey":"p","until":12}]),
  )
  .await;
  empty_timeline(
    &socket,
    cache.report_user("p", "why"),
    json!(["report_user",{"pubkey":"p","reason":"why"}]),
  )
  .await;
  empty_timeline(
    &socket,
    cache.report_note("id", "why"),
    json!(["report_note",{"event_id":"id","reason":"why"}]),
  )
  .await;
  empty_timeline(
    &socket,
    cache.get_filterlist(),
    json!(["get_filterlist", {}]),
  )
  .await;
  empty_timeline(
    &socket,
    cache.check_filterlist(vec!["p".into()]),
    json!(["check_filterlist",{"pubkeys":["p"]}]),
  )
  .await;
  empty_timeline(
    &socket,
    cache.broadcast_reply(item(1)),
    json!(["broadcast_reply",{"event":item(1)}]),
  )
  .await;
  empty_timeline(
    &socket,
    cache.broadcast_events(vec![item(1)], vec!["wss://a".into()]),
    json!(["broadcast_events",{"events":[item(1)],"relays":["wss://a"]}]),
  )
  .await;
  let mentions = NoteMentions {
    identifier: Some("d".into()),
    ..NoteMentions::default()
  };
  empty_timeline(
    &socket,
    cache.note_mentions(mentions),
    json!(["note_mentions",{"identifier":"d"}]),
  )
  .await;
  empty_timeline(
    &socket,
    cache.note_mentions_count("id"),
    json!(["note_mentions_count",{"event_id":"id"}]),
  )
  .await;
  empty_timeline(
    &socket,
    cache.get_media_metadata(vec!["https://a".into()]),
    json!(["get_media_metadata",{"urls":["https://a"]}]),
  )
  .await;
}

#[tokio::test]
async fn primal_user_search_filters_malformed_and_non_profile_events_before_timeline_sorting() {
  let (socket, cache) = fixture();
  let profile = |n| Event {
    kind: 0,
    sig: "ab".repeat(64),
    ..item(n)
  };
  let (timeline, id) = tokio::join!(cache.user_search("n", None), async {
    let id = request(&socket, json!(["user_search",{"query":"n","limit":10}])).await;
    socket.emit("unrelated", profile(9));
    socket.eose("unrelated");
    socket.emit(&id, Event { kind: 0, ..item(3) });
    socket.emit(
      &id,
      Event {
        kind: 1,
        ..profile(4)
      },
    );
    socket.emit(&id, profile(1));
    socket.emit(&id, profile(2));
    socket.eose(&id);
    id
  });
  assert_eq!(timeline.unwrap(), vec![profile(2), profile(1)]);
  closed(&socket, &id).await;
  empty_timeline(
    &socket,
    cache.user_search("n", Some(6)),
    json!(["user_search",{"query":"n","limit":6}]),
  )
  .await;
}

#[tokio::test]
async fn primal_cache_requests_are_lazy_shared_correlated_and_close_on_last_disposal() {
  let (socket, cache) = fixture();
  let source = cache.cache_request(CacheRequest::from(Explore::new(Timeframe::Recent)));
  assert!(socket.empty());
  let received = Arc::new(Mutex::new(Vec::new()));
  let subscribe = || {
    let received = received.clone();
    source
      .clone()
      .subscribe_with_callback(move |event| received.lock().push(event), drop)
  };
  let first = subscribe();
  let second = subscribe();
  let id = request(&socket, json!(["explore",{"timeframe":"recent"}])).await;
  socket.emit("unrelated", item(3));
  socket.emit(&id, item(2));
  tokio::task::yield_now().await;
  assert_eq!(*received.lock(), vec![item(2), item(2)]);
  drop(first);
  assert!(socket.empty());
  socket.emit(&id, item(4));
  tokio::task::yield_now().await;
  assert_eq!(received.lock().last(), Some(&item(4)));
  drop(second);
  closed(&socket, &id).await;
}

#[tokio::test(start_paused = true)]
async fn primal_retries_reconnectable_errors_resets_on_events_and_bounds_the_whole_request() {
  let (socket, _) = FakeSocket::new();
  let options = RelayOptions {
    request_reconnect: RetryPolicy::immediate(1),
    reconnect_timer: RelayReconnectTimer::Fixed(Duration::ZERO),
    ..Default::default()
  };
  let cache = PrimalCache::from(Relay::with_options(socket.clone(), options));
  *socket.fail.lock() = Some(SendError::NotOpen);
  let (timeline, id) = tokio::join!(cache.relays(), async {
    let first = request(&socket, json!(["relays", {}])).await;
    socket.emit(&first, item(3));
    socket.signal(Signal::Lost);
    let second = request(&socket, json!(["relays", {}])).await;
    assert_ne!(first, second);
    socket.emit(&second, item(5));
    socket.eose(&second);
    second
  });
  assert_eq!(timeline.unwrap(), vec![item(5), item(3)]);
  closed(&socket, &id).await;

  let (error, id) = tokio::join!(cache.relays(), async {
    let id = request(&socket, json!(["relays", {}])).await;
    tokio::time::advance(Duration::from_secs(29)).await;
    socket.emit(&id, item(1));
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(2)).await;
    id
  });
  assert!(
    matches!(error,Err(ValueError::Source(RelayClientFailure{error:RelayClientError::Timeout(d),..})) if d == Duration::from_secs(30))
  );
  closed(&socket, &id).await;
}

#[tokio::test]
async fn primal_errors_keep_the_relay_url_and_distinguish_normal_closed_responses() {
  let (socket, cache) = fixture();
  *socket.fail.lock() = Some(SendError::Failed("rejected".into()));
  let Err(ValueError::Source(failure)) = cache.relays().await else {
    panic!("expected admission failure")
  };
  assert_eq!(failure.url, "wss://primal.example/");
  assert!(matches!(
    failure.error,
    RelayClientError::Admission(SendError::Failed(_))
  ));
  for reason in ["blocked: policy", "finished"] {
    let (result, id) = tokio::join!(cache.relays(), async {
      let id = request(&socket, json!(["relays", {}])).await;
      socket.message(RelayMessage::Closed {
        id: id.clone(),
        message: reason.into(),
      });
      id
    });
    if reason == "finished" {
      assert!(result.unwrap().is_empty());
    } else {
      assert!(
        matches!(result,Err(ValueError::Source(RelayClientFailure{error:RelayClientError::Closed(message),..})) if message==reason)
      );
    }
    closed(&socket, &id).await;
  }
}
