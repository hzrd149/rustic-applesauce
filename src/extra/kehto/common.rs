use super::*;
use crate::{
  factory::{
    blank_event_template,
    operations::tag::{add_profile_pointer_tag, remove_profile_pointer_tag},
    to_event_template,
  },
  helpers::{ProfilePointer, merge_relay_sets},
};
use indexmap::IndexSet;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

#[derive(Clone, Debug, Default)]
pub struct ApprovedActionPlan {
  pub window_id: Option<String>,
  pub relays: Option<Vec<String>>,
  pub signal: ApprovalSignal,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum ReportTarget {
  Pubkey { pubkey: String },
  Event { id: String, pubkey: Option<String> },
}

#[derive(Clone, Copy)]
pub enum CommonRelayOperation<'a> {
  Profile(&'a str),
  Follows,
  Follow,
  Unfollow,
  React(&'a str),
  Report(&'a ReportTarget),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NapProfile {
  pub name: Option<String>,
  pub display_name: Option<String>,
  pub about: Option<String>,
  pub picture: Option<String>,
  pub banner: Option<String>,
  pub nip05: Option<String>,
  pub lud16: Option<String>,
  pub website: Option<String>,
}

pub fn to_nap_profile(event: &Event) -> NapProfile {
  let profile = helpers::get_profile_content(event).unwrap_or_default();
  let field = |key: &str| profile[key].as_str().map(str::to_owned);
  NapProfile {
    name: field("name"),
    display_name: helpers::get_display_name(event, None),
    about: field("about"),
    picture: field("picture"),
    banner: field("banner"),
    nip05: field("nip05"),
    lud16: field("lud16"),
    website: field("website"),
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ProfileResult {
  pub pubkey: String,
  pub profile: Option<NapProfile>,
  pub result: Option<RelayEventResult>,
}

pub fn to_pubkey(target: &str) -> KehtoResult<String> {
  helpers::normalize_to_pubkey(target).ok_or(KehtoError::Invalid("invalid pubkey"))
}

type State = (Option<KehtoAccount>, Vec<String>);
struct Tracking {
  receiver: watch::Receiver<Option<State>>,
  _subscription: rx::Subscription,
}

#[derive(Default, Clone)]
pub(super) struct PlanningSnapshot(Arc<Mutex<Option<Tracking>>>);

impl PlanningSnapshot {
  pub(super) async fn read(&self, ctx: &KehtoContext) -> KehtoResult<State> {
    let mut receiver = self
      .0
      .lock()
      .get_or_insert_with(|| {
        let (sender, receiver) = watch::channel(None);
        let subscription =
          rx::Branches::combine((ctx.account.clone(), ctx.fallback_relays.clone()))
            .subscribe_with_callback(
              move |value| {
                sender.send_replace(Some(value));
              },
              |_| {},
            );
        Tracking {
          receiver,
          _subscription: subscription,
        }
      })
      .receiver
      .clone();
    tokio::time::timeout(ctx.timeout, receiver.wait_for(Option::is_some))
      .await
      .map_err(|_| KehtoError::Timeout)?
      .ok()
      .and_then(|state| state.clone())
      .ok_or(KehtoError::Closed)
  }

  pub(super) fn dispose(&self) {
    self.0.lock().take();
  }
}

#[derive(Clone)]
pub struct CommonContext {
  pub config: KehtoContext,
  snapshot: PlanningSnapshot,
  contacts: Arc<tokio::sync::Mutex<()>>,
}

pub type KehtoCommonService = CommonContext;
pub fn create_common_context(ctx: &KehtoContext) -> CommonContext {
  CommonContext {
    config: ctx.clone(),
    snapshot: PlanningSnapshot::default(),
    contacts: Default::default(),
  }
}
pub use create_common_context as create_common_options;
pub use create_common_options as create_kehto_common_service;

impl CommonContext {
  pub fn dispose(&self) {
    self.snapshot.dispose();
  }

  pub async fn plan_relays(&self, op: CommonRelayOperation<'_>) -> KehtoResult<Vec<String>> {
    let (active, fallback) = self.snapshot.read(&self.config).await?;
    let owner = active.as_ref().map(|a| a.pubkey.as_str());
    let store = &self.config.event_store;
    let read = |author: Option<String>| {
      select_read_relays(
        store,
        &[Filter {
          authors: author.map(|key| vec![key]),
          ..Default::default()
        }],
        owner,
        &fallback,
        &Default::default(),
      )
    };
    if let CommonRelayOperation::Profile(target) = op {
      return Ok(read(Some(to_pubkey(target)?)));
    }
    let key = owner.ok_or(KehtoError::NoSigner)?;
    let outboxes = select_write_relays(store, owner, &fallback);
    let additional = match op {
      CommonRelayOperation::Follows => return Ok(read(Some(key.to_owned()))),
      CommonRelayOperation::React(id) => store
        .get_event(id)
        .map(|event| get_stored_inboxes(store, &event.pubkey))
        .unwrap_or_else(|| read(None)),
      CommonRelayOperation::Report(ReportTarget::Event { id, pubkey: None })
        if !store.has_event(id) =>
      {
        read(None)
      }
      _ => return Ok(outboxes),
    };
    Ok(merge_relay_sets(outboxes.into_iter().chain(additional)))
  }

  pub async fn write_relays(&self, pubkey: &str) -> KehtoResult<Vec<String>> {
    let relays = self
      .config
      .lookup(10002, pubkey, None)
      .await
      .as_ref()
      .map(helpers::get_outboxes)
      .unwrap_or_default();
    if relays.is_empty() {
      self.config.fallback().await
    } else {
      Ok(relays)
    }
  }

  pub async fn load_event(&self, id: &str, plan: &ApprovedActionPlan) -> KehtoResult<Event> {
    let store = &self.config.event_store;
    if let Some(relays) = &plan.relays {
      if !store.has_event(id) {
        self
          .config
          .load_from_plan(
            plan,
            relays,
            Filter {
              ids: Some(vec![id.to_owned()]),
              ..Default::default()
            },
          )
          .await?;
      }
      store.get_event(id)
    } else {
      settle(store.event(id), self.config.timeout).await
    }
    .ok_or(KehtoError::NotFound)
  }

  pub async fn load_replaceable(
    &self,
    kind: u64,
    pubkey: &str,
    plan: &ApprovedActionPlan,
  ) -> KehtoResult<Option<Event>> {
    self.config.load_replaceable(kind, pubkey, None, plan).await
  }

  async fn publish(
    &self,
    account: &KehtoAccount,
    draft: EventTemplate,
    plan: &ApprovedActionPlan,
    target: Option<&str>,
  ) -> KehtoResult<Event> {
    let event = self.config.sign_action(account, draft, plan).await?;
    let relays = if let Some(relays) = &plan.relays {
      relays.clone()
    } else if let Some(author) = target {
      let (outboxes, mailboxes) = tokio::join!(
        self.write_relays(&account.pubkey),
        self.config.lookup(10002, author, None)
      );
      let inboxes = mailboxes
        .as_ref()
        .map(helpers::get_inboxes)
        .unwrap_or_default();
      merge_relay_sets(outboxes?.into_iter().chain(inboxes))
    } else {
      self.write_relays(&account.pubkey).await?
    };
    self.config.publish_action(event, relays, plan).await
  }

  pub async fn get_profile(
    &self,
    target: &str,
    plan: &ApprovedActionPlan,
  ) -> KehtoResult<ProfileResult> {
    let pubkey = to_pubkey(target)?;
    let event = approved(&plan.signal, self.load_replaceable(0, &pubkey, plan)).await?;
    Ok(ProfileResult {
      pubkey,
      profile: event.as_ref().map(to_nap_profile),
      result: event.map(|event| to_relay_event_result(&self.config.event_store, event)),
    })
  }

  pub async fn follows(&self, plan: &ApprovedActionPlan) -> KehtoResult<Vec<String>> {
    approved(
      &plan.signal,
      self.config.with_account(|account| async move {
        let event = self.load_replaceable(3, &account.pubkey, plan).await?;
        Ok(
          event
            .iter()
            .flat_map(|e| tags(e, "p"))
            .map(str::to_owned)
            .collect(),
        )
      }),
    )
    .await
  }

  pub async fn follow(
    &self,
    contacts: &[String],
    plan: &ApprovedActionPlan,
  ) -> KehtoResult<Option<Event>> {
    self.modify_contacts(contacts, plan, false).await
  }

  pub async fn unfollow(
    &self,
    contacts: &[String],
    plan: &ApprovedActionPlan,
  ) -> KehtoResult<Option<Event>> {
    self.modify_contacts(contacts, plan, true).await
  }

  async fn modify_contacts(
    &self,
    contacts: &[String],
    plan: &ApprovedActionPlan,
    remove: bool,
  ) -> KehtoResult<Option<Event>> {
    let normalized = contacts
      .iter()
      .map(|key| to_pubkey(key))
      .collect::<KehtoResult<IndexSet<_>>>()?;
    approved(
      &plan.signal,
      self.config.with_account(|account| async move {
        if normalized.is_empty() {
          return Ok(None);
        }
        // Serialize read-modify-publish so a second batch starts from the signed predecessor.
        let _guard = self.contacts.lock().await;
        let existing = self.load_replaceable(3, &account.pubkey, plan).await?;
        let mut draft = existing
          .as_ref()
          .map(to_event_template)
          .unwrap_or_else(|| blank_event_template(3));
        for pubkey in normalized {
          if remove {
            remove_profile_pointer_tag(&mut draft.tags, &pubkey);
          } else {
            add_profile_pointer_tag(
              &mut draft.tags,
              &ProfilePointer {
                pubkey,
                relays: vec![],
              },
              None,
              true,
            );
          }
        }
        self.publish(&account, draft, plan, None).await.map(Some)
      }),
    )
    .await
  }

  pub async fn react(
    &self,
    id: &str,
    reaction: &str,
    href: Option<&str>,
    plan: &ApprovedActionPlan,
  ) -> KehtoResult<Event> {
    approved(
      &plan.signal,
      self.config.with_account(|account| async move {
        let parent = self.load_event(id, plan).await?;
        let mut draft = blank_event_template(7);
        draft.tags.push(vec!["e".into(), parent.id.clone()]);
        draft.tags.push(vec!["p".into(), parent.pubkey.clone()]);
        if helpers::is_addressable_kind(parent.kind)
          && let Some(d) = tag(&parent, "d").filter(|d| !d.is_empty())
        {
          draft.tags.push(vec![
            "a".into(),
            format!("{}:{}:{d}", parent.kind, parent.pubkey),
          ]);
        }
        draft.tags.push(vec!["k".into(), parent.kind.to_string()]);
        if let Some(url) = href.filter(|url| !url.is_empty()) {
          let shortcode = reaction.strip_prefix(':').unwrap_or(reaction);
          let shortcode = shortcode.strip_suffix(':').unwrap_or(shortcode);
          draft
            .tags
            .push(vec!["emoji".into(), shortcode.into(), url.into()]);
          draft.content = format!(":{shortcode}:");
        } else {
          draft.content = reaction.into();
        }
        self
          .publish(&account, draft, plan, Some(&parent.pubkey))
          .await
      }),
    )
    .await
  }

  pub async fn report(
    &self,
    target: &ReportTarget,
    reason: &str,
    text: &str,
    plan: &ApprovedActionPlan,
  ) -> KehtoResult<Event> {
    approved(
      &plan.signal,
      self.config.with_account(|account| async move {
        if !matches!(
          reason,
          "nudity" | "malware" | "profanity" | "illegal" | "spam" | "impersonation" | "other"
        ) {
          return Err(KehtoError::Invalid("Invalid report reason"));
        }
        let mut draft = blank_event_template(1984);
        match target {
          ReportTarget::Pubkey { pubkey } => {
            draft
              .tags
              .push(vec!["p".into(), to_pubkey(pubkey)?, reason.into()])
          }
          ReportTarget::Event { id, pubkey } => {
            if !helpers::is_hex_key(id) || id != &id.to_ascii_lowercase() {
              return Err(KehtoError::Invalid(
                "Expected a 32-byte lowercase hex report target",
              ));
            }
            let author = match pubkey {
              Some(key) => to_pubkey(key)?,
              None => to_pubkey(&self.load_event(id, plan).await?.pubkey)?,
            };
            draft.tags.push(vec!["p".into(), author]);
            draft.tags.push(vec!["e".into(), id.clone(), reason.into()]);
          }
        }
        draft.content = text.into();
        self.publish(&account, draft, plan, None).await
      }),
    )
    .await
  }
}

#[derive(Clone)]
pub struct ProfileService(CommonContext);
pub fn create_profile_service(context: &CommonContext) -> ProfileService {
  ProfileService(context.clone())
}
impl ProfileService {
  pub async fn get_profile(
    &self,
    target: &str,
    plan: &ApprovedActionPlan,
  ) -> KehtoResult<ProfileResult> {
    self.0.get_profile(target, plan).await
  }
}

#[derive(Clone)]
pub struct ContactsService(CommonContext);
pub fn create_contacts_service(context: &CommonContext) -> ContactsService {
  ContactsService(context.clone())
}
impl ContactsService {
  pub async fn follows(&self, plan: &ApprovedActionPlan) -> KehtoResult<Vec<String>> {
    self.0.follows(plan).await
  }
  pub async fn follow(
    &self,
    contacts: &[String],
    plan: &ApprovedActionPlan,
  ) -> KehtoResult<Option<Event>> {
    self.0.follow(contacts, plan).await
  }
  pub async fn unfollow(
    &self,
    contacts: &[String],
    plan: &ApprovedActionPlan,
  ) -> KehtoResult<Option<Event>> {
    self.0.unfollow(contacts, plan).await
  }
}

#[derive(Clone)]
pub struct ReactionService(CommonContext);
pub fn create_reaction_service(context: &CommonContext) -> ReactionService {
  ReactionService(context.clone())
}
impl ReactionService {
  pub async fn react(
    &self,
    id: &str,
    reaction: &str,
    href: Option<&str>,
    plan: &ApprovedActionPlan,
  ) -> KehtoResult<Event> {
    self.0.react(id, reaction, href, plan).await
  }
}

#[derive(Clone)]
pub struct ReportService(CommonContext);
pub fn create_report_service(context: &CommonContext) -> ReportService {
  ReportService(context.clone())
}
impl ReportService {
  pub async fn report(
    &self,
    target: &ReportTarget,
    reason: &str,
    text: &str,
    plan: &ApprovedActionPlan,
  ) -> KehtoResult<Event> {
    self.0.report(target, reason, text, plan).await
  }
}

impl KehtoContext {
  async fn load_from_plan(
    &self,
    plan: &ApprovedActionPlan,
    relays: &[String],
    filter: Filter,
  ) -> KehtoResult<()> {
    let options = QueryThroughStoreOptions {
      signal: plan.signal.clone(),
      ..Default::default()
    };
    query_through_store(self, relays.to_vec(), vec![filter], &options).await?;
    Ok(())
  }

  pub(super) async fn load_replaceable(
    &self,
    kind: u64,
    pubkey: &str,
    identifier: Option<&str>,
    plan: &ApprovedActionPlan,
  ) -> KehtoResult<Option<Event>> {
    if let Some(relays) = &plan.relays {
      if !self.event_store.has_replaceable(kind, pubkey, identifier) {
        let mut filter = Filter {
          kinds: Some(vec![kind]),
          authors: Some(vec![pubkey.to_owned()]),
          ..Default::default()
        };
        if let Some(id) = identifier {
          filter.tags.insert("#d".into(), vec![id.to_owned()]);
        }
        self.load_from_plan(plan, relays, filter).await?;
      }
      Ok(self.event_store.get_replaceable(kind, pubkey, identifier))
    } else {
      Ok(self.lookup(kind, pubkey, identifier).await)
    }
  }

  pub(super) async fn sign_action(
    &self,
    account: &KehtoAccount,
    mut template: EventTemplate,
    plan: &ApprovedActionPlan,
  ) -> KehtoResult<Event> {
    let approve = self.approve.as_ref().ok_or(KehtoError::NoApproval)?;
    let request = KehtoSignRequest {
      window_id: plan.window_id.clone(),
      template: template.clone(),
    };
    if !approve(request).await {
      return Err(KehtoError::Denied);
    }
    // A synchronous prompt can switch accounts. Poll the outer revocation guards before each side effect.
    tokio::task::yield_now().await;
    template.created_at = helpers::unix_now().max(template.created_at);
    let event = approved(&plan.signal, async {
      Ok(account.signer.sign_event(template).await?)
    })
    .await?;
    if event.pubkey != account.pubkey {
      return Err(KehtoError::IdentityChanged);
    }
    Ok(event)
  }

  pub(super) async fn publish_action(
    &self,
    event: Event,
    relays: Vec<String>,
    plan: &ApprovedActionPlan,
  ) -> KehtoResult<Event> {
    tokio::task::yield_now().await;
    approved(
      &plan.signal,
      publish_through_store(self, relays, event.clone()),
    )
    .await?;
    Ok(event)
  }
}
