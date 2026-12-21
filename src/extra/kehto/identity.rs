use super::*;
use crate::{
  common::helpers::{
    self as common_helpers, LEGACY_PROFILE_BADGES_IDENTIFIER, LEGACY_PROFILE_BADGES_KIND,
    PROFILE_BADGES_KIND,
  },
  store::EventLookup,
};
use indexmap::IndexSet;
use parking_lot::Mutex;
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::LazyLock;

pub static KEHTO_IDENTITY_LIST_KINDS: LazyLock<BTreeMap<&'static str, u64>> = LazyLock::new(|| {
  BTreeMap::from([
    ("bookmarks", 10003),
    ("pins", 10001),
    ("interests", 10015),
    ("communities", 10004),
    ("emojis", 10030),
  ])
});

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct IdentityZap {
  pub event_id: String,
  pub sender: String,
  pub amount: u64,
  pub content: Option<String>,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct IdentityBadge {
  pub id: String,
  pub name: Option<String>,
  pub image: Option<String>,
  pub awarded_by: String,
}

pub type BlockedProvider =
  Arc<dyn Fn(String, Value) -> BoxFuture<'static, KehtoResult<Vec<String>>> + Send + Sync>;

pub struct IdentitySigner {
  ctx: KehtoContext,
  retired: ApprovalSignal,
}

impl IdentitySigner {
  fn new(ctx: &KehtoContext) -> Arc<Self> {
    Arc::new(Self {
      ctx: ctx.clone(),
      retired: ApprovalSignal::new(),
    })
  }

  pub async fn get_public_key(&self) -> KehtoResult<String> {
    Ok(
      self
        .ctx
        .current()
        .await?
        .map(|a| a.pubkey)
        .unwrap_or_default(),
    )
  }

  pub async fn get_relays(&self) -> KehtoResult<BTreeMap<String, RelayPermissions>> {
    let signer = self.ctx.current().await?.map(|a| a.signer);
    match create_kehto_signer(signer, &self.ctx, None) {
      Some(signer) => signer.get_relays().await,
      None => Ok(BTreeMap::new()),
    }
  }
}

#[derive(Clone)]
pub struct KehtoIdentityService {
  ctx: KehtoContext,
  signer: Arc<Mutex<Arc<IdentitySigner>>>,
  tracking: Arc<Mutex<Option<rx::Subscription>>>,
  pub blocked_provider: Option<BlockedProvider>,
  pub use_mutes_for_blocks: bool,
}

pub fn create_identity_options(ctx: &KehtoContext) -> KehtoIdentityService {
  KehtoIdentityService {
    ctx: ctx.clone(),
    signer: Arc::new(Mutex::new(IdentitySigner::new(ctx))),
    tracking: Default::default(),
    blocked_provider: None,
    use_mutes_for_blocks: false,
  }
}
pub use create_identity_options as create_kehto_identity_service;

impl KehtoIdentityService {
  pub fn get_signer(&self) -> Arc<IdentitySigner> {
    let mut tracking = self.tracking.lock();
    if tracking.is_none() {
      let current = self.signer.clone();
      let ctx = self.ctx.clone();
      let mut seen = false;
      *tracking = Some(
        self
          .ctx
          .account
          .clone()
          .map(|account| account.map(|a| a.pubkey))
          .distinct_until_changed()
          .into_cloneable_boxed()
          .subscribe_with_callback(
            move |_| {
              if std::mem::replace(&mut seen, true) {
                let previous = std::mem::replace(&mut *current.lock(), IdentitySigner::new(&ctx));
                previous.retired.cancel();
              }
            },
            |_| {},
          ),
      );
    }
    self.signer.lock().clone()
  }

  pub fn dispose(&self) {
    self.tracking.lock().take();
    let previous = std::mem::replace(&mut *self.signer.lock(), IdentitySigner::new(&self.ctx));
    previous.retired.cancel();
  }

  pub async fn get_profile(&self, pubkey: &str) -> Option<NapProfile> {
    self
      .ctx
      .lookup(0, pubkey, None)
      .await
      .as_ref()
      .map(to_nap_profile)
  }

  pub async fn get_follows(&self, pubkey: &str) -> Vec<String> {
    self
      .ctx
      .lookup(3, pubkey, None)
      .await
      .iter()
      .flat_map(|e| tags(e, "p"))
      .map(str::to_owned)
      .collect()
  }

  pub async fn get_mutes(&self, pubkey: &str) -> Vec<String> {
    self
      .ctx
      .lookup(10000, pubkey, None)
      .await
      .iter()
      .flat_map(|e| tags(e, "p"))
      .map(str::to_owned)
      .collect::<IndexSet<_>>()
      .into_iter()
      .collect()
  }

  pub async fn get_blocked(
    &self,
    pubkey: &str,
    message: &Value,
  ) -> KehtoResult<Option<Vec<String>>> {
    if let Some(provider) = &self.blocked_provider {
      return provider(pubkey.to_owned(), message.clone()).await.map(Some);
    }
    if self.use_mutes_for_blocks {
      Ok(Some(self.get_mutes(pubkey).await))
    } else {
      Ok(None)
    }
  }

  pub async fn get_list(&self, list_type: &str, pubkey: &str) -> Vec<String> {
    let Some(&kind) = KEHTO_IDENTITY_LIST_KINDS.get(list_type) else {
      return Vec::new();
    };
    let allowed: &[&str] = match list_type {
      "bookmarks" => &["e", "a", "t", "r"],
      "pins" => &["e"],
      "interests" => &["t", "a"],
      "communities" => &["a"],
      _ => &["emoji", "a"],
    };
    self
      .ctx
      .lookup(kind, pubkey, None)
      .await
      .into_iter()
      .flat_map(|e| e.tags)
      .filter(|t| {
        t.first()
          .is_some_and(|name| allowed.contains(&name.as_str()))
      })
      .filter_map(|t| t.get(1).filter(|v| !v.is_empty()).cloned())
      .collect()
  }

  pub async fn get_zaps(&self, pubkey: &str) -> KehtoResult<Vec<IdentityZap>> {
    let mut filter = Filter {
      kinds: Some(vec![9735]),
      ..Default::default()
    };
    filter.tags.insert("#p".into(), vec![pubkey.to_owned()]);
    let store = &self.ctx.event_store;
    let mut relays = get_stored_inboxes(store, pubkey);
    if relays.is_empty() {
      let owner = self.ctx.current().await?;
      relays = select_read_relays(
        store,
        std::slice::from_ref(&filter),
        owner.as_ref().map(|a| a.pubkey.as_str()),
        &self.ctx.fallback().await?,
        &self.ctx.selection().await?,
      );
    }
    let options = QueryThroughStoreOptions {
      limit: 100,
      ..Default::default()
    };
    let receipts = query_through_store(&self.ctx, relays, vec![filter], &options).await?;
    Ok(
      receipts
        .into_iter()
        .map(|receipt| IdentityZap {
          sender: common_helpers::get_zap_sender(&receipt).unwrap_or_default(),
          amount: common_helpers::get_zap_amount(&receipt).unwrap_or_default(),
          content: common_helpers::get_zap_request(&receipt).map(|event| event.content),
          event_id: receipt.id,
        })
        .collect(),
    )
  }

  pub async fn get_badges(&self, pubkey: &str) -> Vec<IdentityBadge> {
    let store = &self.ctx.event_store;
    let modern = store.replaceable(PROFILE_BADGES_KIND, pubkey, None);
    let legacy = store.replaceable(
      LEGACY_PROFILE_BADGES_KIND,
      pubkey,
      Some(LEGACY_PROFILE_BADGES_IDENTIFIER),
    );
    let selected = modern
      .combine_latest(legacy)
      .map(|(a, b)| common_helpers::compare_profile_badge_events(a.as_ref(), b.as_ref()).cloned())
      .into_cloneable_boxed();
    let Some(event) = settle(selected, self.ctx.timeout).await else {
      return Vec::new();
    };
    let slots = common_helpers::get_profile_badge_slots(&event);
    futures_util::stream::iter(slots)
      .map(|slot| async move {
        let (definition, award) = tokio::join!(
          settle(store.addressable(&slot.badge), self.ctx.timeout),
          settle(
            store.event_by_pointer(EventLookup::Event(slot.award)),
            self.ctx.timeout
          )
        );
        let badge = definition?;
        Some(IdentityBadge {
          name: common_helpers::get_badge_name(&badge).map(str::to_owned),
          image: common_helpers::get_badge_image(&badge).map(|image| image.url),
          awarded_by: award.map(|event| event.pubkey).unwrap_or_default(),
          id: badge.id,
        })
      })
      .buffered(self.ctx.capacity.get())
      .filter_map(std::future::ready)
      .collect()
      .await
  }

  pub async fn handle_message(&self, message: &Value) -> KehtoResult<Option<Value>> {
    let signer = self.get_signer();
    let operation = message["type"].as_str().unwrap_or_default();
    let id = message["id"].as_str().unwrap_or_default();
    let request = async {
      let key = signer.get_public_key().await?;
      let mut result = match operation {
        "identity.getPublicKey" => json!({"pubkey":key}),
        "identity.getRelays" => json!({"relays":signer.get_relays().await?}),
        "identity.getProfile" => json!({"profile":self.get_profile(&key).await}),
        "identity.getFollows" => json!({"pubkeys":self.get_follows(&key).await}),
        "identity.getMutes" => json!({"pubkeys":self.get_mutes(&key).await}),
        "identity.getBlocked" => {
          json!({"pubkeys":self.get_blocked(&key,message).await?.unwrap_or_default()})
        }
        "identity.getList" => {
          json!({"entries":self.get_list(message["listType"].as_str().unwrap_or_default(),&key).await})
        }
        "identity.getZaps" => json!({"zaps":self.get_zaps(&key).await?}),
        "identity.getBadges" => json!({"badges":self.get_badges(&key).await}),
        _ => return Ok(None),
      };
      result["type"] = json!(format!("{operation}.result"));
      result["id"] = json!(id);
      Ok((!signer.retired.is_cancelled()).then_some(result))
    };
    tokio::select! {
      biased;
      _=signer.retired.cancelled()=>Ok(None),
      result=request=>result,
    }
  }
}
