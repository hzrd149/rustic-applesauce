mod storage;
mod types;

pub use storage::*;
pub use types::*;

use crate::extra::messages::MessageError;
use crate::helpers::unix_now;
use crate::rx::{BehaviorSubject, ObservableExt, Observer, Rx};
use indexmap::{IndexMap, IndexSet};
use parking_lot::RwLock;
use serde::Serialize;
use serde_json::{Value, from_value};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;

const MESSAGES: &str = "app/messages/";
const REACTIONS: &str = "app/reactions/";
const RECEIPTS: &str = "app/receipts/";
const READ: &str = "app/read/";
const GROUPS: &str = "app/groups/";
const TTLS: &str = "app/ttl/";
const LABELS: &str = "app/labels/";

pub fn get_ndr_group_conversation_id(group_id: &str) -> String {
  format!("group:{group_id}")
}

pub fn get_ndr_group_id(conversation_id: &str) -> Option<&str> {
  conversation_id.strip_prefix("group:")
}

#[derive(Serialize)]
#[serde(untagged)]
enum Record {
  Message(Box<StoredNdrMessage>),
  Reaction(StoredNdrReaction),
  Receipt(NdrDeliveryState),
  Read(u64),
  Group(Box<NdrGroupRecord>),
  Ttl(Option<u64>),
  Label(String),
}

impl Record {
  // The key carries the type. This keeps JSON interoperable with existing app/ records.
  fn decode(key: &str, value: Value) -> Result<Option<Self>, MessageError> {
    let record = if key.starts_with(MESSAGES) {
      Self::Message(from_value(value)?)
    } else if key.starts_with(REACTIONS) {
      Self::Reaction(from_value(value)?)
    } else if key.starts_with(RECEIPTS) {
      Self::Receipt(from_value(value)?)
    } else if key.starts_with(READ) {
      Self::Read(from_value(value)?)
    } else if key.starts_with(GROUPS) {
      Self::Group(from_value(value)?)
    } else if key.starts_with(TTLS) {
      Self::Ttl(from_value(value)?)
    } else if key.starts_with(LABELS) {
      Self::Label(from_value(value)?)
    } else {
      return Ok(None);
    };
    Ok(Some(record))
  }
}

type Records = IndexMap<String, Record>;
type MessageView = dyn Fn(&str, Vec<NdrMessage>) -> Vec<NdrMessage> + Send + Sync;

struct History {
  storage: Arc<dyn NdrStorage>,
  // Serialize read-modify-write operations, but never hold the mirror lock over I/O.
  writes: Mutex<()>,
  records: RwLock<Records>,
  revision: BehaviorSubject<u64>,
  now: Arc<dyn Fn() -> u64 + Send + Sync>,
}

#[derive(Clone)]
pub struct NdrHistory {
  inner: Arc<History>,
  view: Arc<MessageView>,
}

impl NdrHistory {
  pub fn new(storage: Arc<dyn NdrStorage>) -> Self {
    Self::with_clock(storage, unix_now)
  }

  pub fn with_clock(
    storage: Arc<dyn NdrStorage>,
    now: impl Fn() -> u64 + Send + Sync + 'static,
  ) -> Self {
    Self {
      inner: Arc::new(History {
        storage,
        writes: Mutex::new(()),
        records: RwLock::default(),
        revision: BehaviorSubject::shared(0),
        now: Arc::new(now),
      }),
      view: Arc::new(|_, messages| messages),
    }
  }

  pub fn with_message_view(
    mut self,
    view: impl Fn(&str, Vec<NdrMessage>) -> Vec<NdrMessage> + Send + Sync + 'static,
  ) -> Self {
    self.view = Arc::new(view);
    self
  }

  pub fn changes(&self) -> Rx<u64> {
    self.inner.revision.clone().into_cloneable_boxed()
  }

  fn changed(&self) {
    let mut revision = self.inner.revision.clone();
    let _ = revision.on_next(revision.value().wrapping_add(1));
  }

  async fn write(&self, key: String, record: Record) -> Result<(), MessageError> {
    // The closed Record enum contains only JSON-native fields.
    self
      .inner
      .storage
      .put(&key, serde_json::json!(&record))
      .await?;
    self.inner.records.write().insert(key, record);
    Ok(())
  }

  async fn remove(&self, key: &str) -> Result<(), MessageError> {
    self.inner.storage.del(key).await?;
    self.inner.records.write().shift_remove(key);
    Ok(())
  }

  async fn remove_matching(
    &self,
    matches: impl Fn(&str, &Record) -> bool,
  ) -> Result<usize, MessageError> {
    let keys: Vec<_> = self
      .inner
      .records
      .read()
      .iter()
      .filter(|(key, value)| matches(key, value))
      .map(|(key, _)| key.clone())
      .collect();
    for key in &keys {
      self.remove(key).await?;
    }
    if !keys.is_empty() {
      self.changed();
    }
    Ok(keys.len())
  }

  pub async fn restore(&self) -> Result<(), MessageError> {
    let _write = self.inner.writes.lock().await;
    let mut records = Records::new();
    for key in self.inner.storage.list("app/").await? {
      if let Some(value) = self.inner.storage.get(&key).await?
        && let Some(record) = Record::decode(&key, value)?
      {
        records.insert(key, record);
      }
    }
    *self.inner.records.write() = records;
    self.purge().await?;
    self.changed();
    Ok(())
  }

  pub async fn add_message(&self, message: StoredNdrMessage) -> Result<bool, MessageError> {
    let _write = self.inner.writes.lock().await;
    let key = format!("{MESSAGES}{}/{}", message.conversation_id, message.id);
    if self.inner.records.read().contains_key(&key) {
      return Ok(false);
    }
    self.write(key, Record::Message(Box::new(message))).await?;
    self.changed();
    Ok(true)
  }

  pub async fn advance_delivery(
    &self,
    id: &str,
    delivery: NdrDeliveryState,
  ) -> Result<(), MessageError> {
    let _write = self.inner.writes.lock().await;
    let suffix = format!("/{id}");
    let found = self
      .inner
      .records
      .read()
      .iter()
      .find_map(|(key, record)| match record {
        Record::Message(message) if key.ends_with(&suffix) => Some((key.clone(), message.clone())),
        _ => None,
      });
    if let Some((key, mut message)) = found
      && message.delivery != NdrDeliveryState::Received
      && delivery > message.delivery
    {
      message.delivery = delivery;
      self.write(key, Record::Message(message)).await?;
      self.changed();
    }
    Ok(())
  }

  pub async fn add_reaction(
    &self,
    conversation_id: &str,
    reaction: StoredNdrReaction,
  ) -> Result<(), MessageError> {
    let _write = self.inner.writes.lock().await;
    let key = format!("{REACTIONS}{conversation_id}/{}", reaction.id);
    if !self.inner.records.read().contains_key(&key) {
      self.write(key, Record::Reaction(reaction)).await?;
      self.changed();
    }
    Ok(())
  }

  pub async fn add_receipt(
    &self,
    conversation_id: &str,
    ids: &[String],
    receipt: NdrDeliveryState,
  ) -> Result<(), MessageError> {
    if !matches!(
      receipt,
      NdrDeliveryState::Delivered | NdrDeliveryState::Seen
    ) {
      return Err(MessageError::InvalidMessage);
    }
    let _write = self.inner.writes.lock().await;
    let mut updated = false;
    for id in ids {
      let key = format!("{RECEIPTS}{conversation_id}/{id}");
      if matches!(self.inner.records.read().get(&key), Some(Record::Receipt(previous)) if *previous >= receipt)
      {
        continue;
      }
      self.write(key, Record::Receipt(receipt)).await?;
      updated = true;
    }
    if updated {
      self.changed();
    }
    Ok(())
  }

  pub async fn mark_read(&self, conversation_id: &str, until: u64) -> Result<(), MessageError> {
    let _write = self.inner.writes.lock().await;
    if self.last_read(conversation_id) < until {
      self
        .write(format!("{READ}{conversation_id}"), Record::Read(until))
        .await?;
      self.changed();
    }
    Ok(())
  }

  pub fn last_read(&self, conversation_id: &str) -> u64 {
    read_time(&self.inner.records.read(), conversation_id)
  }

  async fn clear(&self, conversation_id: &str) -> Result<(), MessageError> {
    let prefixes = [MESSAGES, REACTIONS, RECEIPTS].map(|p| format!("{p}{conversation_id}/"));
    let marker = format!("{READ}{conversation_id}");
    self
      .remove_matching(|key, _| {
        key == marker || prefixes.iter().any(|prefix| key.starts_with(prefix))
      })
      .await?;
    Ok(())
  }

  pub async fn clear_conversation(&self, conversation_id: &str) -> Result<(), MessageError> {
    let _write = self.inner.writes.lock().await;
    self.clear(conversation_id).await
  }

  async fn purge(&self) -> Result<usize, MessageError> {
    let now = (self.inner.now)();
    self.remove_matching(|_, record| matches!(record, Record::Message(m) if m.expires_at.is_some_and(|at| at <= now))).await
  }

  pub async fn purge_expired(&self) -> Result<usize, MessageError> {
    let _write = self.inner.writes.lock().await;
    self.purge().await
  }

  pub fn messages(&self, conversation_id: &str) -> Vec<NdrMessage> {
    let now = (self.inner.now)();
    let rows = {
      let records = self.inner.records.read();
      read_messages(conversation_id, now, &records, records.iter())
    };
    (self.view)(conversation_id, rows)
  }

  pub fn conversations(&self) -> Vec<NdrConversationSummary> {
    let now = (self.inner.now)();
    let records = self.inner.records.read();
    let mut ids = IndexSet::new();
    let mut roots: HashMap<&str, Vec<_>> = HashMap::new();
    // A group id or message id may contain slashes. Partition only on the first
    // segment, then match the full prefix, including the trailing slash.
    for (key, record) in records.iter() {
      let path = if let Some(path) = key.strip_prefix(MESSAGES) {
        ids.insert(root_id(path));
        path
      } else if let Some(path) = key.strip_prefix(REACTIONS) {
        path
      } else {
        continue;
      };
      roots.entry(root_id(path)).or_default().push((key, record));
    }
    let groups: IndexMap<_, _> = records
      .values()
      .filter_map(|record| match record {
        Record::Group(group) => Some((
          get_ndr_group_conversation_id(&group.data.id),
          group.data.created_at / 1000,
        )),
        _ => None,
      })
      .collect();
    ids.extend(groups.keys().map(String::as_str));
    let snapshots: Vec<_> = ids
      .into_iter()
      .map(|id| {
        let partition = roots.get(root_id(id)).into_iter().flatten().copied();
        let rows = read_messages(id, now, &records, partition);
        (id.to_owned(), rows, read_time(&records, id))
      })
      .collect();
    drop(records);

    let mut summaries: Vec<_> = snapshots
      .into_iter()
      .map(|(id, rows, last_read)| {
        let messages = (self.view)(&id, rows);
        let unread = messages
          .iter()
          .filter(|m| m.delivery == NdrDeliveryState::Received && m.created_at > last_read)
          .count();
        let group_id = get_ndr_group_id(&id).map(str::to_owned);
        let kind = if group_id.as_ref().is_some_and(|id| !id.is_empty()) {
          NdrConversationType::Group
        } else {
          NdrConversationType::Direct
        };
        NdrConversationSummary {
          id,
          kind,
          group_id,
          last_message: messages.into_iter().next(),
          unread,
        }
      })
      .collect();
    summaries.sort_by_key(|summary| {
      std::cmp::Reverse(
        summary
          .last_message
          .as_ref()
          .map(|m| m.created_at)
          .or_else(|| {
            groups
              .get(&summary.id)
              .copied()
              .filter(|_| summary.kind == NdrConversationType::Group)
          })
          .unwrap_or_default(),
      )
    });
    summaries
  }

  pub fn group(&self, id: &str) -> Option<NdrGroupRecord> {
    match self.inner.records.read().get(&format!("{GROUPS}{id}")) {
      Some(Record::Group(group)) => Some(*group.clone()),
      _ => None,
    }
  }

  pub fn groups(&self) -> Vec<NdrGroupRecord> {
    self
      .inner
      .records
      .read()
      .values()
      .filter_map(|record| match record {
        Record::Group(group) => Some(*group.clone()),
        _ => None,
      })
      .collect()
  }

  pub async fn put_group(&self, record: NdrGroupRecord) -> Result<(), MessageError> {
    let _write = self.inner.writes.lock().await;
    self
      .write(
        format!("{GROUPS}{}", record.data.id),
        Record::Group(Box::new(record)),
      )
      .await?;
    self.changed();
    Ok(())
  }

  pub async fn remove_group(&self, id: &str) -> Result<(), MessageError> {
    let _write = self.inner.writes.lock().await;
    self.remove(&format!("{GROUPS}{id}")).await?;
    self.clear(&get_ndr_group_conversation_id(id)).await?;
    self.changed();
    Ok(())
  }

  pub fn ttl(&self, peer: &str) -> Option<u64> {
    match self.inner.records.read().get(&format!("{TTLS}{peer}")) {
      Some(Record::Ttl(ttl)) => *ttl,
      _ => None,
    }
  }

  pub async fn set_ttl(&self, peer: &str, ttl: Option<u64>) -> Result<(), MessageError> {
    let _write = self.inner.writes.lock().await;
    self
      .write(format!("{TTLS}{peer}"), Record::Ttl(ttl))
      .await?;
    self.changed();
    Ok(())
  }

  pub fn label(&self, identity: &str) -> Option<String> {
    match self
      .inner
      .records
      .read()
      .get(&format!("{LABELS}{identity}"))
    {
      Some(Record::Label(label)) => Some(label.clone()),
      _ => None,
    }
  }

  pub async fn set_label(&self, identity: &str, label: Option<String>) -> Result<(), MessageError> {
    let _write = self.inner.writes.lock().await;
    let key = format!("{LABELS}{identity}");
    if let Some(label) = label.filter(|label| !label.is_empty()) {
      self.write(key, Record::Label(label)).await?;
    } else {
      self.remove(&key).await?;
    }
    self.changed();
    Ok(())
  }
}

fn root_id(id: &str) -> &str {
  id.split_once('/').map_or(id, |(root, _)| root)
}

fn read_time(records: &Records, conversation_id: &str) -> u64 {
  match records.get(&format!("{READ}{conversation_id}")) {
    Some(Record::Read(at)) => *at,
    _ => 0,
  }
}

fn read_messages<'a>(
  conversation_id: &str,
  now: u64,
  records: &Records,
  scoped: impl Iterator<Item = (&'a String, &'a Record)>,
) -> Vec<NdrMessage> {
  let message_prefix = format!("{MESSAGES}{conversation_id}/");
  let reaction_prefix = format!("{REACTIONS}{conversation_id}/");
  let mut reactions: HashMap<&str, IndexMap<String, Vec<String>>> = HashMap::new();
  let mut messages = Vec::new();
  for (key, record) in scoped {
    match record {
      Record::Reaction(r) if key.starts_with(&reaction_prefix) => {
        let senders = reactions
          .entry(&r.target)
          .or_default()
          .entry(r.content.clone())
          .or_default();
        if !senders.contains(&r.sender) {
          senders.push(r.sender.clone());
        }
      }
      Record::Message(m)
        if key.starts_with(&message_prefix) && m.expires_at.is_none_or(|at| at > now) =>
      {
        messages.push(NdrMessage::from(*m.clone()));
      }
      _ => {}
    }
  }
  for message in &mut messages {
    if let Some(reactions) = reactions.get(message.id.as_str()) {
      message.reactions = reactions.clone();
    }
    if message.delivery != NdrDeliveryState::Received
      && let Some(Record::Receipt(receipt)) =
        records.get(&format!("{RECEIPTS}{conversation_id}/{}", message.id))
    {
      message.delivery = message.delivery.max(*receipt);
    }
  }
  messages.sort_by(|a, b| {
    b.created_at
      .cmp(&a.created_at)
      .then_with(|| a.id.cmp(&b.id))
  });
  messages
}

#[cfg(test)]
mod tests;
