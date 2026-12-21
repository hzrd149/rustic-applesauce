use super::common::PlanningSnapshot;
use super::*;
use crate::factory::{
  CachedTemplate, blank_event_template,
  operations::{
    set_hidden_content,
    tag::{add_name_value_tag, remove_name_value_tag, set_singleton_tag},
  },
  to_event_template,
};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use std::sync::LazyLock;
use zeroize::Zeroizing;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListSupport {
  pub kind: u64,
  pub r#type: String,
  pub addressable: bool,
  pub private_items: bool,
  pub supported_item_types: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct KehtoListDefinition {
  #[serde(flatten)]
  pub support: ListSupport,
  pub tags: IndexMap<String, String>,
}

impl KehtoListDefinition {
  pub fn new(
    kind: u64,
    name: &str,
    tags: &[(&str, &str)],
    addressable: bool,
    private_items: bool,
  ) -> Self {
    let tags: IndexMap<String, String> = tags
      .iter()
      .map(|(item, tag)| (item.to_string(), tag.to_string()))
      .collect();
    Self {
      support: ListSupport {
        kind,
        r#type: name.into(),
        addressable,
        private_items,
        supported_item_types: tags.keys().cloned().collect(),
      },
      tags,
    }
  }
}

pub static KEHTO_LISTS: LazyLock<Vec<KehtoListDefinition>> = LazyLock::new(|| {
  let list = KehtoListDefinition::new;
  let bookmarks = &[
    ("event", "e"),
    ("address", "a"),
    ("hashtag", "t"),
    ("url", "r"),
  ];
  vec![
    list(3, "follow-list", &[("pubkey", "p")], false, false),
    list(
      10000,
      "mute-list",
      &[
        ("pubkey", "p"),
        ("hashtag", "t"),
        ("word", "word"),
        ("event", "e"),
      ],
      false,
      true,
    ),
    list(10001, "pinned-notes", &[("event", "e")], false, true),
    list(10003, "bookmarks", bookmarks, false, true),
    list(10004, "communities", &[("address", "a")], false, true),
    list(10005, "public-chats", &[("event", "e")], false, true),
    list(10006, "blocked-relays", &[("relay", "relay")], false, true),
    list(10007, "search-relays", &[("relay", "relay")], false, true),
    list(10009, "simple-groups", &[("group", "group")], false, true),
    list(
      10012,
      "favorite-relays",
      &[("relay", "relay"), ("address", "a")],
      false,
      true,
    ),
    list(
      10015,
      "interests",
      &[("hashtag", "t"), ("address", "a")],
      false,
      true,
    ),
    list(10030, "emojis", &[("address", "a")], false, true),
    list(10050, "dm-relays", &[("relay", "relay")], false, true),
    list(
      10063,
      "blossom-servers",
      &[("server", "server")],
      false,
      true,
    ),
    list(30000, "follow-sets", &[("pubkey", "p")], true, true),
    list(30002, "relay-sets", &[("relay", "relay")], true, true),
    list(30003, "bookmark-sets", bookmarks, true, true),
    list(
      30004,
      "curation-sets",
      &[("event", "e"), ("address", "a")],
      true,
      true,
    ),
    list(30015, "interest-sets", &[("hashtag", "t")], true, true),
  ]
});

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListRef {
  pub kind: Option<u64>,
  pub r#type: Option<String>,
  pub identifier: Option<String>,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ListVisibility {
  #[default]
  Public,
  Private,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListItem {
  pub item_type: String,
  pub value: String,
  #[serde(default)]
  pub visibility: ListVisibility,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListOptions {
  pub create: Option<bool>,
  pub title: Option<String>,
  pub description: Option<String>,
  pub image: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ListsMutationPlan {
  pub relays: Vec<String>,
  pub resource: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct ListMutationResult {
  #[serde(skip_serializing_if = "Option::is_none")]
  pub event_id: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub event: Option<Event>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub added: Option<usize>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub removed: Option<usize>,
  pub skipped: usize,
}

#[derive(Debug, Clone, Error, Serialize, PartialEq, Eq)]
#[error("{reason}")]
pub struct ListError {
  pub error: &'static str,
  pub reason: String,
  #[serde(skip_serializing_if = "Vec::is_empty")]
  pub supported: Vec<ListSupport>,
}

impl From<KehtoError> for ListError {
  fn from(error: KehtoError) -> Self {
    let code = match error {
      KehtoError::NoSigner => "no-signer",
      KehtoError::NotFound => "not-found",
      _ => "failed",
    };
    Self {
      error: code,
      reason: error.to_string(),
      supported: vec![],
    }
  }
}

#[derive(Clone)]
pub struct KehtoListsService {
  ctx: KehtoContext,
  snapshot: PlanningSnapshot,
  lists: Arc<[KehtoListDefinition]>,
  changes: Arc<tokio::sync::Mutex<()>>,
}

pub fn create_lists_options(ctx: &KehtoContext) -> KehtoListsService {
  KehtoListsService {
    ctx: ctx.clone(),
    snapshot: PlanningSnapshot::default(),
    lists: KEHTO_LISTS.clone().into(),
    changes: Default::default(),
  }
}
pub use create_lists_options as create_kehto_lists_service;

struct ItemTag {
  name: String,
  value: String,
  hidden: bool,
}

impl KehtoListsService {
  pub fn with_lists(mut self, lists: Vec<KehtoListDefinition>) -> Self {
    self.lists = lists.into();
    self
  }

  pub fn supported(&self) -> Vec<ListSupport> {
    self.lists.iter().map(|d| d.support.clone()).collect()
  }
  pub fn dispose(&self) {
    self.snapshot.dispose();
  }

  fn invalid(&self, error: &'static str, reason: impl Into<String>) -> ListError {
    ListError {
      error,
      reason: reason.into(),
      supported: self.supported(),
    }
  }

  fn resolve<'a>(
    &self,
    list: &'a ListRef,
  ) -> Result<(&KehtoListDefinition, Option<&'a str>), ListError> {
    let def = self
      .lists
      .iter()
      .find(|def| match list.kind {
        Some(kind) => def.support.kind == kind,
        None => list.r#type.as_ref() == Some(&def.support.r#type),
      })
      .ok_or_else(|| self.invalid("unsupported-list", "list kind or type is not supported"))?;
    let identifier = list.identifier.as_deref().filter(|id| !id.is_empty());
    match (def.support.addressable, identifier) {
      (true, None) => Err(self.invalid(
        "missing-identifier",
        "addressable lists require an identifier",
      )),
      (false, Some(_)) => Err(self.invalid(
        "invalid-list-ref",
        "replaceable lists do not accept an identifier",
      )),
      _ => Ok((def, identifier)),
    }
  }

  fn item_tag(&self, def: &KehtoListDefinition, item: &ListItem) -> Result<ItemTag, ListError> {
    let item_type = &item.item_type;
    let list = &def.support.r#type;
    let name = def.tags.get(item_type).ok_or_else(|| {
      self.invalid(
        "unsupported-item",
        format!("{item_type} is not supported by {list}"),
      )
    })?;
    let hidden = item.visibility == ListVisibility::Private;
    if hidden && !def.support.private_items {
      return Err(self.invalid(
        "private-items-unsupported",
        format!("{list} does not support private items"),
      ));
    }
    let invalid = |msg| self.invalid("invalid-item", msg);
    let value = item.value.trim();
    let value = match item_type.as_str() {
      "pubkey" => helpers::normalize_to_pubkey(value)
        .ok_or_else(|| invalid("pubkey values must be hex, npub or nprofile"))?,
      "event" if !helpers::is_hex_key(value) => {
        return Err(invalid("event values must be 32-byte hex"));
      }
      "event" => value.to_lowercase(),
      "address" => {
        let mut parts = value.splitn(3, ':');
        let kind = parts.next().unwrap_or_default();
        if kind.is_empty()
          || !kind.bytes().all(|c| c.is_ascii_digit())
          || !parts.next().is_some_and(helpers::is_hex_key)
          || parts.next().is_none()
        {
          return Err(invalid("address values must be kind:pubkey:d"));
        }
        value.into()
      }
      "relay" => {
        if !helpers::is_safe_relay_url(value) {
          return Err(invalid("relay values must be ws or wss URLs"));
        }
        helpers::normalize_url(value).map_err(|_| invalid("invalid relay URL"))?
      }
      "hashtag" => value.strip_prefix('#').unwrap_or(value).to_lowercase(),
      _ if value.is_empty() => return Err(invalid("list item value is empty")),
      _ => value.into(),
    };
    Ok(ItemTag {
      name: name.clone(),
      value,
      hidden,
    })
  }

  pub async fn plan_mutation(
    &self,
    list: &ListRef,
    items: &[ListItem],
  ) -> Result<ListsMutationPlan, ListError> {
    let (definition, identifier) = self.resolve(list)?;
    for item in items {
      self.item_tag(definition, item)?;
    }
    let (account, fallback) = self.snapshot.read(&self.ctx).await?;
    let owner = account.ok_or(KehtoError::NoSigner)?.pubkey;
    let relays = select_write_relays(&self.ctx.event_store, Some(&owner), &fallback);
    if relays.is_empty() {
      return Err(KehtoError::Invalid("no relays to publish the list to").into());
    }
    Ok(ListsMutationPlan {
      relays,
      resource: format!(
        "{}:{owner}:{}",
        definition.support.kind,
        identifier.unwrap_or_default()
      ),
    })
  }

  pub async fn add(
    &self,
    list: &ListRef,
    items: &[ListItem],
    options: &ListOptions,
    plan: &ApprovedActionPlan,
  ) -> Result<ListMutationResult, ListError> {
    self.mutate(list, items, options, plan, true).await
  }
  pub async fn remove(
    &self,
    list: &ListRef,
    items: &[ListItem],
    options: &ListOptions,
    plan: &ApprovedActionPlan,
  ) -> Result<ListMutationResult, ListError> {
    self.mutate(list, items, options, plan, false).await
  }

  async fn mutate(
    &self,
    list: &ListRef,
    items: &[ListItem],
    options: &ListOptions,
    plan: &ApprovedActionPlan,
    add: bool,
  ) -> Result<ListMutationResult, ListError> {
    let (definition, identifier) = self.resolve(list)?;
    let tags = items
      .iter()
      .map(|item| self.item_tag(definition, item))
      .collect::<Result<Vec<_>, _>>()?;
    let kind = definition.support.kind;
    let result = approved(
      &plan.signal,
      self.ctx.with_account(|account| async move {
        let _guard = self.changes.lock().await;
        let existing = self
          .ctx
          .load_replaceable(kind, &account.pubkey, identifier, plan)
          .await?;
        if existing.is_none() && add && options.create == Some(false) {
          return Err(KehtoError::NotFound);
        }
        let mut draft = existing
          .as_ref()
          .map(to_event_template)
          .unwrap_or_else(|| blank_event_template(kind));
        let mut private = Zeroizing::new(Vec::new());
        if tags.iter().any(|tag| tag.hidden)
          && let Some(event) = existing.filter(|e| !e.content.is_empty())
        {
          let mut cached = helpers::CachedEvent::new(event);
          *private = helpers::unlock_hidden_tags(&mut cached, account.signer.as_ref())
            .await
            .map_err(failed)?
            .to_vec();
        }
        if let Some(id) = identifier {
          set_singleton_tag(&mut draft.tags, vec!["d".into(), id.to_owned()], true);
        }
        let mut changed = 0;
        let mut changed_private = false;
        for item in tags {
          let destination = if item.hidden {
            &mut *private
          } else {
            &mut draft.tags
          };
          let present = destination
            .iter()
            .any(|t| t.first() == Some(&item.name) && t.get(1) == Some(&item.value));
          if present == add {
            continue;
          }
          if add {
            add_name_value_tag(destination, vec![item.name, item.value], false);
          } else {
            remove_name_value_tag(destination, &item.name, &item.value);
          }
          changed_private |= item.hidden;
          changed += 1;
        }
        let mut result = ListMutationResult {
          added: add.then_some(changed),
          removed: (!add).then_some(changed),
          skipped: items.len() - changed,
          ..Default::default()
        };
        if changed == 0 {
          return Ok(result);
        }
        for (name, value) in [
          ("title", &options.title),
          ("description", &options.description),
          ("image", &options.image),
        ] {
          if let Some(s) = value.as_ref().filter(|s| !s.is_empty()) {
            set_singleton_tag(&mut draft.tags, vec![name.into(), s.clone()], true);
          }
        }
        if changed_private {
          if !helpers::can_have_hidden_tags(kind) {
            return Err(KehtoError::Invalid(
              "list kind does not support encrypted tags",
            ));
          }
          let plaintext =
            Zeroizing::new(serde_json::to_string(&*private).expect("string tags encode to JSON"));
          let mut template = CachedTemplate::new(draft);
          set_hidden_content(&mut template, &plaintext, account.signer.as_ref(), None)
            .await
            .map_err(failed)?;
          draft = template.into_template();
        }
        let event = self.ctx.sign_action(&account, draft, plan).await?;
        let relays = if let Some(routes) = &plan.relays {
          routes.clone()
        } else {
          let outboxes = get_stored_outboxes(&self.ctx.event_store, &account.pubkey);
          if outboxes.is_empty() {
            self.ctx.fallback().await?
          } else {
            outboxes
          }
        };
        let event = self.ctx.publish_action(event, relays, plan).await?;
        result.event_id = Some(event.id.clone());
        result.event = Some(event);
        Ok(result)
      }),
    )
    .await?;
    Ok(result)
  }
}
