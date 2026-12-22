use super::{ListEvent, decimal, part, text, value, values};
use crate::{
  Event,
  helpers::{CachedEvent, ContentError, set_cached_value, unlock_hidden_tags},
  signers::Signer,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::LazyLock;

pub const EXTERNAL_IDENTITIES_KIND: u64 = 10011;
pub const EXTERNAL_IDENTITIES_SYMBOL: &str = "external-identities";

#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ExternalIdentity {
  pub platform: String,
  pub identity: String,
  pub proof: String,
}
pub fn is_valid_external_identities(event: &Event) -> bool {
  event.kind == EXTERNAL_IDENTITIES_KIND
}
pub fn get_external_identity_from_tag(tag: &[String]) -> Option<ExternalIdentity> {
  if part(tag, 0) != Some("i") {
    return None;
  }
  let (platform, identity) = part(tag, 1)?.split_once(':')?;
  if platform.is_empty() || identity.is_empty() {
    return None;
  }
  Some(ExternalIdentity {
    platform: platform.into(),
    identity: identity.into(),
    proof: part(tag, 2)?.into(),
  })
}
pub fn create_external_identity_tag(identity: &ExternalIdentity) -> Vec<String> {
  vec![
    "i".into(),
    format!("{}:{}", identity.platform, identity.identity),
    identity.proof.clone(),
  ]
}
pub fn get_external_identities(event: &Event) -> Vec<ExternalIdentity> {
  if !is_valid_external_identities(event) {
    return vec![];
  }
  event
    .tags
    .iter()
    .filter_map(|t| get_external_identity_from_tag(t))
    .collect()
}
pub fn get_external_identity_proof_url(identity: &ExternalIdentity) -> Option<String> {
  let ExternalIdentity {
    platform,
    identity,
    proof,
  } = identity;
  Some(match platform.as_str() {
    "github" => format!("https://gist.github.com/{identity}/{proof}"),
    "twitter" => format!("https://twitter.com/{identity}/status/{proof}"),
    "mastodon" => format!("https://{identity}/{proof}"),
    "telegram" => format!("https://t.me/{proof}"),
    "bluesky" => format!("https://bsky.app/profile/{identity}/post/{proof}"),
    "discord" => format!("https://discord.com/channels/{proof}"),
    _ => return None,
  })
}

pub const TRUSTED_PROVIDER_LIST_KIND: u64 = 10040;
pub const USER_ASSERTION_KIND: u64 = 30382;
pub const EVENT_ASSERTION_KIND: u64 = 30383;
pub const ADDRESS_ASSERTION_KIND: u64 = 30384;
pub const IDENTIFIER_ASSERTION_KIND: u64 = 30385;
pub const TRUSTED_PROVIDERS_PUBLIC_SYMBOL: &str = "trusted-providers-public";
pub const TRUSTED_PROVIDERS_HIDDEN_SYMBOL: &str = "trusted-providers-hidden";
const USER_TAGS: &[&str] = &[
  "rank",
  "followers",
  "first_created_at",
  "post_cnt",
  "reply_cnt",
  "reactions_cnt",
  "zap_amt_recd",
  "zap_amt_sent",
  "zap_cnt_recd",
  "zap_cnt_sent",
  "zap_avg_amt_day_recd",
  "zap_avg_amt_day_sent",
  "reports_cnt_recd",
  "reports_cnt_sent",
  "t",
  "active_hours_start",
  "active_hours_end",
];
const EVENT_TAGS: &[&str] = &[
  "rank",
  "comment_cnt",
  "quote_cnt",
  "repost_cnt",
  "reaction_cnt",
  "zap_cnt",
  "zap_amount",
];
pub static TRUSTED_ASSERTION_TAGS: LazyLock<HashMap<u64, &'static [&'static str]>> =
  LazyLock::new(|| {
    HashMap::from([
      (USER_ASSERTION_KIND, USER_TAGS),
      (EVENT_ASSERTION_KIND, EVENT_TAGS),
      (ADDRESS_ASSERTION_KIND, EVENT_TAGS),
      (
        IDENTIFIER_ASSERTION_KIND,
        &["rank", "comment_cnt", "reaction_cnt"][..],
      ),
    ])
  });

#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TrustedProvider {
  pub kind: u64,
  pub tag: String,
  pub service_pubkey: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub relay: Option<String>,
}
pub fn is_valid_trusted_provider_list(event: &Event) -> bool {
  event.kind == TRUSTED_PROVIDER_LIST_KIND
}
pub fn parse_provider_tag(tag: &[String]) -> Option<TrustedProvider> {
  let (kind, assertion_tag) = part(tag, 0)?.split_once(':')?;
  if assertion_tag.is_empty() {
    return None;
  }
  Some(TrustedProvider {
    kind: decimal(kind)?,
    tag: assertion_tag.into(),
    service_pubkey: part(tag, 1)?.into(),
    relay: part(tag, 2).map(str::to_owned),
  })
}
pub fn create_provider_tag(provider: &TrustedProvider) -> Vec<String> {
  let mut tag = vec![
    format!("{}:{}", provider.kind, provider.tag),
    provider.service_pubkey.clone(),
  ];
  if let Some(relay) = provider.relay.as_ref().filter(|s| !s.is_empty()) {
    tag.push(relay.clone());
  }
  tag
}
fn providers(tags: &[Vec<String>]) -> Vec<TrustedProvider> {
  tags.iter().filter_map(|t| parse_provider_tag(t)).collect()
}
pub fn get_public_providers(event: &Event) -> Vec<TrustedProvider> {
  providers(&event.tags)
}
pub fn get_hidden_providers(event: &impl ListEvent) -> Option<Vec<TrustedProvider>> {
  event.hidden_tags().map(providers)
}
pub fn is_hidden_providers_unlocked(event: &impl ListEvent) -> bool {
  event.hidden_tags().is_some()
}
pub async fn unlock_hidden_providers(
  event: &mut CachedEvent,
  signer: &dyn Signer,
) -> Result<Vec<TrustedProvider>, ContentError> {
  let hidden = providers(unlock_hidden_tags(event, signer).await?);
  set_cached_value(event, TRUSTED_PROVIDERS_HIDDEN_SYMBOL, hidden.clone());
  Ok(hidden)
}
pub fn get_all_providers(event: &impl ListEvent) -> Vec<TrustedProvider> {
  let mut result = get_public_providers(event.as_event());
  if let Some(hidden) = get_hidden_providers(event) {
    result.extend(hidden)
  }
  result
}
pub fn get_providers_for_assertion(
  event: &impl ListEvent,
  kind: u64,
  tag: &str,
) -> Vec<TrustedProvider> {
  get_all_providers(event)
    .into_iter()
    .filter(|p| p.kind == kind && p.tag == tag)
    .collect()
}
pub fn is_valid_user_assertion(event: &Event) -> bool {
  event.kind == USER_ASSERTION_KIND && text(event, "d").is_some()
}
pub fn get_assertion_subject(event: &Event) -> Option<&str> {
  value(event, "d")
}
pub fn get_assertion_topics(event: &Event) -> Vec<String> {
  values(event, "t")
}

fn integer_tag(event: &Event, name: &str) -> Option<i64> {
  let input = text(event, name)?.trim_start();
  let sign = usize::from(input.starts_with(['+', '-']));
  let digits = input[sign..].bytes().take_while(u8::is_ascii_digit).count();
  input[..sign + digits].parse().ok()
}

pub fn get_assertion_rank(event: &Event) -> Option<i64> {
  integer_tag(event, "rank")
}
pub fn get_assertion_follower_count(event: &Event) -> Option<i64> {
  integer_tag(event, "followers")
}
pub fn get_assertion_first_created_at(event: &Event) -> Option<i64> {
  integer_tag(event, "first_created_at")
}
pub fn get_assertion_post_count(event: &Event) -> Option<i64> {
  integer_tag(event, "post_cnt")
}
pub fn get_assertion_reply_count(event: &Event) -> Option<i64> {
  integer_tag(event, "reply_cnt")
}
pub fn get_assertion_reactions_count(event: &Event) -> Option<i64> {
  integer_tag(event, "reactions_cnt")
}
pub fn get_assertion_zap_amount_received(event: &Event) -> Option<i64> {
  integer_tag(event, "zap_amt_recd")
}
pub fn get_assertion_zap_amount_sent(event: &Event) -> Option<i64> {
  integer_tag(event, "zap_amt_sent")
}
pub fn get_assertion_zap_count_received(event: &Event) -> Option<i64> {
  integer_tag(event, "zap_cnt_recd")
}
pub fn get_assertion_zap_count_sent(event: &Event) -> Option<i64> {
  integer_tag(event, "zap_cnt_sent")
}
pub fn get_assertion_zap_avg_amount_day_received(event: &Event) -> Option<i64> {
  integer_tag(event, "zap_avg_amt_day_recd")
}
pub fn get_assertion_zap_avg_amount_day_sent(event: &Event) -> Option<i64> {
  integer_tag(event, "zap_avg_amt_day_sent")
}
pub fn get_assertion_reports_received(event: &Event) -> Option<i64> {
  integer_tag(event, "reports_cnt_recd")
}
pub fn get_assertion_reports_sent(event: &Event) -> Option<i64> {
  integer_tag(event, "reports_cnt_sent")
}
pub fn get_assertion_activity_hours_start(event: &Event) -> Option<i64> {
  integer_tag(event, "active_hours_start")
}
pub fn get_assertion_activity_hours_end(event: &Event) -> Option<i64> {
  integer_tag(event, "active_hours_end")
}
#[cfg(test)]
mod tests {
  use super::super::event;
  use super::*;
  use crate::{
    helpers::{get_cached_value, lock_hidden_tags, set_hidden_tags_cache},
    signers::PrivateKeySigner,
  };
  #[test]
  fn external_identity_tags_keep_embedded_colons_and_skip_invalid_proofs() {
    let mut list = event(
      EXTERNAL_IDENTITIES_KIND,
      &[
        &["i", "github:alice", "123"],
        &["i", "mastodon:server:8080/@user", "456"],
        &["i", "invalid", "id"],
        &["i", ":name", "id"],
        &["i", "platform:", "id"],
        &["i", "platform:name", ""],
        &["p", "github:bob", "ignored"],
      ],
    );
    assert_eq!(EXTERNAL_IDENTITIES_KIND, 10011);
    assert!(is_valid_external_identities(&list));
    let identities = get_external_identities(&list);
    assert_eq!(identities.len(), 2);
    assert_eq!(identities[1].identity, "server:8080/@user");
    assert_eq!(create_external_identity_tag(&identities[0]), list.tags[0]);
    assert_eq!(
      get_external_identity_from_tag(&list.tags[0]),
      Some(identities[0].clone())
    );
    for (platform, url) in [
      ("github", "https://gist.github.com/alice/123"),
      ("twitter", "https://twitter.com/alice/status/123"),
      ("mastodon", "https://alice/123"),
      ("telegram", "https://t.me/123"),
      ("bluesky", "https://bsky.app/profile/alice/post/123"),
      ("discord", "https://discord.com/channels/123"),
    ] {
      assert_eq!(
        get_external_identity_proof_url(&ExternalIdentity {
          platform: platform.into(),
          ..identities[0].clone()
        })
        .as_deref(),
        Some(url)
      );
    }
    assert!(get_external_identity_proof_url(&ExternalIdentity::default()).is_none());
    list.kind = 0;
    assert!(!is_valid_external_identities(&list));
    assert!(get_external_identities(&list).is_empty());
  }

  #[tokio::test]
  async fn provider_lists_join_public_and_decrypted_services_without_caching_a_locked_view() {
    let user = PrivateKeySigner::new();
    assert_eq!(parse_provider_tag(&[]), None);
    assert_eq!(get_external_identity_from_tag(&["i".into()]), None);
    let mut list = event(
      TRUSTED_PROVIDER_LIST_KIND,
      &[
        &["30382:rank", "a", "wss://service.example"],
        &["30383:rank", "b"],
        &["other"],
        &["bad:rank", "c"],
        &["30382:", "d"],
        &["30382:rank", ""],
      ],
    );
    assert_eq!(TRUSTED_PROVIDER_LIST_KIND, 10040);
    assert!(is_valid_trusted_provider_list(&list));
    list.pubkey = user.public_key();
    list.content = user
      .nip44_encrypt(
        &list.pubkey,
        r#"[["30382:rank","hidden"],["30382:count:all","other"]]"#,
      )
      .await
      .unwrap();
    let public = get_public_providers(&list);
    assert_eq!(public.len(), 2);
    assert_eq!(parse_provider_tag(&list.tags[0]), Some(public[0].clone()));
    assert_eq!(create_provider_tag(&public[0]), list.tags[0]);
    assert_eq!(create_provider_tag(&public[1]), list.tags[1]);
    let mut cached = CachedEvent::new(list);
    assert_eq!(get_all_providers(&cached), public);
    assert_eq!(get_hidden_providers(&cached), None);
    assert!(!is_hidden_providers_unlocked(&cached));
    let hidden = unlock_hidden_providers(&mut cached, &user).await.unwrap();
    assert!(is_hidden_providers_unlocked(&cached));
    assert_eq!(get_hidden_providers(&cached).as_ref(), Some(&hidden));
    assert_eq!(
      get_cached_value::<Vec<TrustedProvider>>(&cached, TRUSTED_PROVIDERS_HIDDEN_SYMBOL),
      Some(&hidden)
    );
    assert_eq!(hidden[1].tag, "count:all");
    assert_eq!(
      get_all_providers(&cached),
      [
        public[0].clone(),
        public[1].clone(),
        hidden[0].clone(),
        hidden[1].clone()
      ]
    );
    assert_eq!(
      get_providers_for_assertion(&cached, USER_ASSERTION_KIND, "rank"),
      [public[0].clone(), hidden[0].clone()]
    );
    assert!(get_hidden_providers(&cached.clone().into_event()).is_none());
    lock_hidden_tags(&mut cached);
    assert!(!is_hidden_providers_unlocked(&cached));
    assert!(!cached.cache().contains(TRUSTED_PROVIDERS_HIDDEN_SYMBOL));
    set_hidden_tags_cache(&mut cached, vec![]).unwrap();
    assert!(
      unlock_hidden_providers(&mut cached, &user)
        .await
        .unwrap()
        .is_empty()
    );
  }

  #[test]
  fn user_assertions_parse_signed_integer_prefixes_and_keep_topic_order() {
    let mut data = event(
      USER_ASSERTION_KIND,
      &[
        &["d", "subject"],
        &["t", "one"],
        &["t", "two"],
        &["rank", "-1.5"],
        &["followers", "+2peers"],
        &["first_created_at", "3"],
        &["post_cnt", "4"],
        &["reply_cnt", "5"],
        &["reactions_cnt", "6"],
        &["zap_amt_recd", "7"],
        &["zap_amt_sent", "8"],
        &["zap_cnt_recd", "9"],
        &["zap_cnt_sent", "10"],
        &["zap_avg_amt_day_recd", "11"],
        &["zap_avg_amt_day_sent", "12"],
        &["reports_cnt_recd", "13"],
        &["reports_cnt_sent", "14"],
        &["active_hours_start", "15"],
        &["active_hours_end", "16"],
      ],
    );
    assert_eq!(USER_ASSERTION_KIND, 30382);
    assert_eq!(EVENT_ASSERTION_KIND, 30383);
    assert_eq!(ADDRESS_ASSERTION_KIND, 30384);
    assert_eq!(IDENTIFIER_ASSERTION_KIND, 30385);
    assert!(is_valid_user_assertion(&data));
    assert_eq!(TRUSTED_ASSERTION_TAGS[&USER_ASSERTION_KIND].len(), 17);
    assert_eq!(
      TRUSTED_ASSERTION_TAGS[&EVENT_ASSERTION_KIND],
      TRUSTED_ASSERTION_TAGS[&ADDRESS_ASSERTION_KIND]
    );
    assert_eq!(
      TRUSTED_ASSERTION_TAGS[&IDENTIFIER_ASSERTION_KIND],
      ["rank", "comment_cnt", "reaction_cnt"]
    );
    assert_eq!(get_assertion_subject(&data), Some("subject"));
    assert_eq!(get_assertion_topics(&data), ["one", "two"]);
    assert_eq!(get_assertion_rank(&data), Some(-1));
    assert_eq!(get_assertion_follower_count(&data), Some(2));
    assert_eq!(get_assertion_first_created_at(&data), Some(3));
    assert_eq!(get_assertion_post_count(&data), Some(4));
    assert_eq!(get_assertion_reply_count(&data), Some(5));
    assert_eq!(get_assertion_reactions_count(&data), Some(6));
    assert_eq!(get_assertion_zap_amount_received(&data), Some(7));
    assert_eq!(get_assertion_zap_amount_sent(&data), Some(8));
    assert_eq!(get_assertion_zap_count_received(&data), Some(9));
    assert_eq!(get_assertion_zap_count_sent(&data), Some(10));
    assert_eq!(get_assertion_zap_avg_amount_day_received(&data), Some(11));
    assert_eq!(get_assertion_zap_avg_amount_day_sent(&data), Some(12));
    assert_eq!(get_assertion_reports_received(&data), Some(13));
    assert_eq!(get_assertion_reports_sent(&data), Some(14));
    assert_eq!(get_assertion_activity_hours_start(&data), Some(15));
    assert_eq!(get_assertion_activity_hours_end(&data), Some(16));
    data.tags[3][1] = "bad".into();
    assert_eq!(get_assertion_rank(&data), None);
    data.tags.clear();
    assert!(!is_valid_user_assertion(&data));
    assert_eq!(get_assertion_rank(&data), None);
  }
}
