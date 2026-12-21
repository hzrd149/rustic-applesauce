use crate::Event;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Timeframe {
  Popular,
  Trending,
  Recent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SearchSort {
  Latest,
  Popular,
  Trending,
}

// Each API method has one typed argument object. Only optional properties
// follow the semicolon and absent properties are omitted on the wire.
macro_rules! requests {
  ($($name:ident ($method:literal) {
    $($field:ident : $required:ty),* ;
    $($option:ident : $optional:ty),* $(,)?
  })+) => {
    $(
      #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
      pub struct $name {
        $(pub $field: $required,)*
        $(#[serde(skip_serializing_if = "Option::is_none")]
          pub $option: Option<$optional>,)*
      }

      impl $name {
        pub fn new($($field: $required),*) -> Self {
          Self {
            $($field,)*
            $($option: None,)*
          }
        }
      }

      requests!(@default $name $($field)*);

      impl From<$name> for CacheRequest {
        fn from(args: $name) -> Self {
          Self::$name(args)
        }
      }
    )+

    #[derive(Clone, Debug, PartialEq, Eq)]
    pub enum CacheRequest {
      $($name($name),)+
    }

    impl Serialize for CacheRequest {
      fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
          $(Self::$name(args) => ($method, args).serialize(serializer),)+
        }
      }
    }

    impl<'de> Deserialize<'de> for CacheRequest {
      fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let (method, args) = <(String, serde_json::Value)>::deserialize(deserializer)?;
        match method.as_str() {
          $($method => serde_json::from_value(args).map(Self::$name).map_err(D::Error::custom),)+
          _ => Err(D::Error::unknown_variant(&method, &[$($method,)+])),
        }
      }
    }
  };
  (@default $name:ident) => {
    impl Default for $name {
      fn default() -> Self {
        Self::new()
      }
    }
  };
  (@default $name:ident $($field:ident)+) => {};
}

requests! {
  ExploreLegendCounts("explore_legend_counts") { pubkey: String; }
  Explore("explore") {
    timeframe: Timeframe;
    pubkeys: Vec<String>, limit: u64, created_after: u64, since: u64, until: u64, offset: u64,
    group_by_pubkey: bool, user_pubkey: String, include_top_zaps: bool, apply_humaness_check: bool,
    gm_mode: bool,
  }
  ExploreGlobalTrending24h("explore_global_trending_24h") { ; limit: u64 }
  ExploreGlobalMostZapped4h("explore_global_mostzapped_4h") { ; limit: u64 }
  Scored("scored") {
    timeframe: Timeframe;
    pubkeys: Vec<String>, limit: u64, created_after: u64, since: u64, until: u64, offset: u64,
    group_by_pubkey: bool, user_pubkey: String, include_top_zaps: bool, apply_humaness_check: bool,
    gm_mode: bool,
  }
  ScoredUsers("scored_users") { ; limit: u64 }
  ScoredUsers24h("scored_users_24h") { ; limit: u64 }
  GetDefaultRelays("get_default_relays") { ; }
  GetRecommendedUsers("get_recommended_users") { ; limit: u64 }
  GetSuggestedUsers("get_suggested_users") { ; limit: u64 }
  UserProfileScoredContent("user_profile_scored_content") {
    pubkey: String;
    limit: u64, created_after: u64, since: u64, until: u64, offset: u64,
  }
  UserProfileScoredMediaThumbnails("user_profile_scored_media_thumbnails") {
    pubkey: String;
    limit: u64, created_after: u64, since: u64, until: u64, offset: u64,
  }
  Search("search") { query: String; limit: u64, since: u64, until: u64, offset: u64 }
  AdvancedSearch("advanced_search") {
    query: String; limit: u64, since: u64, until: u64, offset: u64, sort: SearchSort,
  }
  AdvancedFeed("advanced_feed") {
    feed_type: String; limit: u64, since: u64, until: u64, offset: u64,
  }
  Relays("relays") { ; }
  GetNotifications("get_notifications") {
    pubkey: String; limit: u64, since: u64, until: u64, offset: u64,
  }
  SetNotificationsSeen("set_notifications_seen") { pubkey: String, until: u64; }
  GetNotificationsSeen("get_notifications_seen") { pubkey: String; }
  UserSearch("user_search") { query: String; limit: u64 }
  FeedDirective("feed_directive") {
    pubkey: String, feed_type: String; limit: u64, since: u64, until: u64, offset: u64,
  }
  FeedDirective2("feed_directive_2") {
    pubkey: String, feed_type: String; limit: u64, since: u64, until: u64, offset: u64,
  }
  GetAdvancedFeeds("get_advanced_feeds") { ; }
  TrendingHashtags("trending_hashtags") { ; limit: u64 }
  TrendingHashtags4h("trending_hashtags_4h") { ; limit: u64 }
  TrendingHashtags7d("trending_hashtags_7d") { ; limit: u64 }
  TrendingImages("trending_images") { ; limit: u64 }
  TrendingImages4h("trending_images_4h") { ; limit: u64 }
  ReportUser("report_user") { pubkey: String, reason: String; }
  ReportNote("report_note") { event_id: String, reason: String; }
  GetFilterlist("get_filterlist") { ; }
  CheckFilterlist("check_filterlist") { pubkeys: Vec<String>; }
  BroadcastReply("broadcast_reply") { event: Event; }
  BroadcastEvents("broadcast_events") { events: Vec<Event>, relays: Vec<String>; }
  TrustedUsers("trusted_users") { ; limit: u64, extended_response: bool }
  NoteMentions("note_mentions") {
    ; event_id: String, pubkey: String, identifier: String, limit: u64, offset: u64, user_pubkey: String,
  }
  NoteMentionsCount("note_mentions_count") { event_id: String; }
  GetMediaMetadata("get_media_metadata") { urls: Vec<String>; }
}
