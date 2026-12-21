use super::*;
use crate::{
  helpers::{ContentError, ProfilePointer, has_hidden_content, merge_relay_sets},
  rx::switch_map,
  signers::Signer,
};
use std::{
  sync::Arc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

event_cast!(
  TrustedProviderList,
  ListCast,
  h::is_valid_trusted_provider_list
);
event_cast!(UserAssertion, h::is_valid_user_assertion);

#[derive(Clone, Debug)]
pub struct AssertionProvider(Arc<PubkeyCast>);

impl PartialEq for AssertionProvider {
  fn eq(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.0, &other.0)
  }
}
impl Eq for AssertionProvider {}

impl std::ops::Deref for AssertionProvider {
  type Target = PubkeyCast;
  fn deref(&self) -> &Self::Target {
    &self.0
  }
}

macro_rules! assertion_values {
  ($($method:ident : $ty:ty = $getter:ident),+ $(,)?) => {
    $(pub fn $method(&self, pubkey: &str) -> Rx<Option<$ty>> {
      self.get_user_assertion(pubkey)
        .map(|value| value.and_then(|a| a.$getter())).into_cloneable_boxed()
    })+
  };
}

macro_rules! assertion_groups {
  ($($method:ident : $ty:ty = $getter:ident),+ $(,)?) => {
    $(pub fn $method(&self, pubkey: &str) -> Rx<Option<$ty>> {
      self.get_user_assertion(pubkey)
        .map(|value| value.map(|a| a.$getter())).into_cloneable_boxed()
    })+
  };
}

impl AssertionProvider {
  // Share the store's weak pubkey cache so relay hints and stores remain isolated.
  pub fn cache(store: &EventStore) -> Arc<crate::casts::PubkeyCache> {
    PubkeyCast::cache(store)
  }

  pub fn new(pointer: impl Into<ProfilePointer>, store: &EventStore) -> Result<Self, CastError> {
    cast_pubkey(pointer, store).map(Self)
  }

  pub fn provider_relays(&self) -> &[String] {
    &self.pointer.relays
  }

  pub fn relays(&self) -> Rx<Vec<String>> {
    let hints = self.provider_relays().to_vec();
    self
      .store
      .mailboxes(self.pubkey())
      .map(move |mailboxes| {
        let outboxes = mailboxes.map(|m| m.outboxes).unwrap_or_default();
        merge_relay_sets(hints.iter().chain(&outboxes))
      })
      .into_cloneable_boxed()
  }

  pub fn get_user_assertion(&self, pubkey: &str) -> Rx<Option<UserAssertion>> {
    self.reference(format!("user_assertion:{pubkey}"), |store| {
      let store = store.clone();
      let provider = self.pubkey().to_owned();
      let subject = pubkey.to_owned();
      switch_map(self.relays(), move |relays| {
        address_cast(
          &store,
          Some(AddressPointer {
            kind: h::USER_ASSERTION_KIND,
            pubkey: provider.clone(),
            identifier: subject.clone(),
            relays,
          }),
        )
      })
    })
  }

  assertion_values! {
    get_user_rank: i64 = rank,
    get_user_follower_count: i64 = follower_count,
    get_user_post_count: i64 = post_count,
    get_user_reply_count: i64 = reply_count,
    get_user_reactions_count: i64 = reactions_count,
    get_user_reports_received: i64 = reports_received,
    get_user_reports_sent: i64 = reports_sent,
    get_user_first_post_time: SystemTime = first_post_time,
  }

  assertion_groups! {
    get_user_zaps_received: AssertionZaps = zaps_received,
    get_user_zaps_sent: AssertionZaps = zaps_sent,
    get_user_topics: Vec<String> = topics,
    get_user_activity_window: ActivityWindow = activity_window,
  }
}

fn providers(
  entries: impl IntoIterator<Item = h::TrustedProvider>,
  kind: u64,
  tag: &str,
  store: &EventStore,
) -> Vec<AssertionProvider> {
  entries
    .into_iter()
    .filter(|p| p.kind == kind && p.tag == tag)
    .filter_map(|p| {
      AssertionProvider::new(
        ProfilePointer {
          pubkey: p.service_pubkey,
          relays: p.relay.into_iter().collect(),
        },
        store,
      )
      .ok()
    })
    .collect()
}

pub fn cast_trusted_providers(
  event: &impl h::ListEvent,
  kind: u64,
  tag: &str,
  store: &EventStore,
) -> Vec<AssertionProvider> {
  providers(h::get_all_providers(event), kind, tag, store)
}

macro_rules! user_providers {
  ($($method:ident => $tag:literal),+ $(,)?) => {
    $(pub fn $method(&self) -> Rx<Vec<AssertionProvider>> {
      self.providers_for(h::USER_ASSERTION_KIND, $tag)
    })+
  };
}

impl TrustedProviderList {
  fields! { public_providers: Vec<h::TrustedProvider> = h::get_public_providers }

  pub fn hidden_providers(&self) -> Option<Vec<h::TrustedProvider>> {
    h::get_hidden_providers(&self.cached())
  }

  pub fn hidden_providers_stream(&self) -> Rx<Option<Vec<h::TrustedProvider>>> {
    self.reference("hidden_providers", |_| {
      self
        .changes()
        .map(|event| h::get_hidden_providers(&event))
        .into_cloneable_boxed()
    })
  }

  pub fn has_hidden(&self) -> bool {
    has_hidden_content(&self.event)
  }

  pub fn unlocked(&self) -> bool {
    h::is_hidden_providers_unlocked(&self.cached())
  }

  pub async fn unlock(&self, signer: &dyn Signer) -> Result<Vec<h::TrustedProvider>, ContentError> {
    h::get_hidden_providers(&self.decrypt(signer).await?).ok_or(ContentError::Malformed)
  }

  pub fn providers_for(&self, kind: u64, tag: &str) -> Rx<Vec<AssertionProvider>> {
    self.reference(format!("providers:{kind}:{tag}"), |store| {
      let public = self.public_providers();
      let store = store.clone();
      let tag = tag.to_owned();
      self
        .hidden_providers_stream()
        .map(move |hidden| {
          providers(
            public.iter().cloned().chain(hidden.unwrap_or_default()),
            kind,
            &tag,
            &store,
          )
        })
        .into_cloneable_boxed()
    })
  }

  user_providers! {
    user_rank => "rank",
    user_followers => "followers",
    user_first_created_at => "first_created_at",
    user_post_count => "post_cnt",
    user_reply_count => "reply_cnt",
    user_reactions_count => "reactions_cnt",
    user_zap_amount_received => "zap_amt_recd",
    user_zap_amount_sent => "zap_amt_sent",
    user_zap_count_received => "zap_cnt_recd",
    user_zap_count_sent => "zap_cnt_sent",
    user_zap_avg_amount_day_received => "zap_avg_amt_day_recd",
    user_zap_avg_amount_day_sent => "zap_avg_amt_day_sent",
    user_reports_received => "reports_cnt_recd",
    user_reports_sent => "reports_cnt_sent",
    user_topics => "t",
    user_activity_hours_start => "active_hours_start",
    user_activity_hours_end => "active_hours_end",
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AssertionZaps {
  pub count: Option<i64>,
  pub amount: Option<i64>,
  pub avg_per_day: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActivityWindow {
  pub start: Option<i64>,
  pub end: Option<i64>,
}

impl UserAssertion {
  fields! {
    rank: Option<i64> = h::get_assertion_rank,
    follower_count: Option<i64> = h::get_assertion_follower_count,
    first_created_at: Option<i64> = h::get_assertion_first_created_at,
    post_count: Option<i64> = h::get_assertion_post_count,
    reply_count: Option<i64> = h::get_assertion_reply_count,
    reactions_count: Option<i64> = h::get_assertion_reactions_count,
    reports_received: Option<i64> = h::get_assertion_reports_received,
    reports_sent: Option<i64> = h::get_assertion_reports_sent,
    topics: Vec<String> = h::get_assertion_topics,
  }

  pub fn subject_pubkey(&self) -> &str {
    get_replaceable_identifier(&self.event)
  }

  pub fn subject(&self) -> Rx<Result<User, CastError>> {
    self.reference("subject", |store| {
      of(cast_user(self.subject_pubkey(), store))
    })
  }

  pub fn provider(&self) -> Result<AssertionProvider, CastError> {
    AssertionProvider::new(&self.event, &self.store)
  }

  pub fn zaps_received(&self) -> AssertionZaps {
    AssertionZaps {
      count: h::get_assertion_zap_count_received(&self.event),
      amount: h::get_assertion_zap_amount_received(&self.event),
      avg_per_day: h::get_assertion_zap_avg_amount_day_received(&self.event),
    }
  }

  pub fn zaps_sent(&self) -> AssertionZaps {
    AssertionZaps {
      count: h::get_assertion_zap_count_sent(&self.event),
      amount: h::get_assertion_zap_amount_sent(&self.event),
      avg_per_day: h::get_assertion_zap_avg_amount_day_sent(&self.event),
    }
  }

  pub fn activity_window(&self) -> ActivityWindow {
    ActivityWindow {
      start: h::get_assertion_activity_hours_start(&self.event),
      end: h::get_assertion_activity_hours_end(&self.event),
    }
  }

  pub fn first_post_time(&self) -> Option<SystemTime> {
    let timestamp = self.first_created_at()?;
    let duration = Duration::from_secs(timestamp.unsigned_abs());
    if timestamp.is_negative() {
      UNIX_EPOCH.checked_sub(duration)
    } else {
      UNIX_EPOCH.checked_add(duration)
    }
  }
}
