use super::{Event, EventStore, Filter, ObservableExt, Rx, authored, once, related, tagged};
use crate::{
  common::helpers::{
    COMMENT_KIND, CommentPointer, ThreadReference, ThreadReferences, get_comment_reply_pointer,
    get_comment_root_pointer, get_nip10_references,
  },
  helpers::{
    AddressPointer, EventPointer, RelationTarget, get_address_pointer_for_event,
    get_event_pointer_for_event, get_event_uid, get_replaceable_address_from_pointer,
    is_address_pointer_same, is_event_pointer_same,
  },
};
use indexmap::{IndexMap, IndexSet};
use std::collections::HashMap;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Thread {
  pub root: Option<String>,
  pub all: IndexMap<String, ThreadItem>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ThreadItem {
  pub event: Event,
  pub refs: ThreadReferences,
  pub parent: Option<String>,
  pub replies: IndexSet<String>,
}

impl ThreadItem {
  pub fn root<'a>(&self, thread: &'a Thread) -> Option<&'a ThreadItem> {
    thread
      .all
      .get(&self.refs.root.as_ref().and_then(parent_uid)?)
  }
}

impl Thread {
  pub fn root(&self) -> Option<&ThreadItem> {
    self.all.get(self.root.as_ref()?)
  }

  pub fn parent(&self, item: &ThreadItem) -> Option<&ThreadItem> {
    self.all.get(item.parent.as_ref()?)
  }

  pub fn replies<'a>(&'a self, item: &'a ThreadItem) -> impl Iterator<Item = &'a ThreadItem> {
    item.replies.iter().filter_map(|id| self.all.get(id))
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ThreadModelOptions {
  pub kinds: Vec<u64>,
  pub comments: bool,
}

impl Default for ThreadModelOptions {
  fn default() -> Self {
    Self {
      kinds: vec![1],
      comments: true,
    }
  }
}

pub(in crate::common) fn comment_reference(pointer: CommentPointer) -> Option<ThreadReference> {
  match pointer {
    CommentPointer::Event(p) => Some(ThreadReference {
      e: Some(EventPointer {
        id: p.id,
        kind: Some(p.kind),
        author: p.pubkey,
        relays: p.relay.into_iter().collect(),
      }),
      a: None,
    }),
    CommentPointer::Address(p) => Some(ThreadReference {
      e: None,
      a: Some(AddressPointer {
        kind: p.kind,
        pubkey: p.pubkey,
        identifier: p.identifier,
        relays: p.relay.into_iter().collect(),
      }),
    }),
    CommentPointer::External(_) => None,
  }
}

fn references(event: &Event) -> ThreadReferences {
  if event.kind == COMMENT_KIND {
    ThreadReferences {
      root: get_comment_root_pointer(event).and_then(comment_reference),
      reply: get_comment_reply_pointer(event).and_then(comment_reference),
    }
  } else {
    get_nip10_references(event)
  }
}

fn target_reference(target: RelationTarget<'_>) -> ThreadReference {
  let (e, a) = match target {
    RelationTarget::Id(id) => (
      Some(EventPointer {
        id: id.into(),
        ..Default::default()
      }),
      None,
    ),
    RelationTarget::Event(event) => (
      Some(get_event_pointer_for_event(event, vec![])),
      get_address_pointer_for_event(event, vec![]),
    ),
    RelationTarget::EventPointer(p) => (Some(p.clone()), None),
    RelationTarget::AddressPointer(p) => (None, Some(p.clone())),
  };
  ThreadReference { e, a }
}

fn parent_uid(reference: &ThreadReference) -> Option<String> {
  reference.e.as_ref().map(|p| p.id.clone()).or_else(|| {
    reference
      .a
      .as_ref()
      .map(get_replaceable_address_from_pointer)
  })
}

pub fn thread_model<'a>(
  store: &EventStore,
  root: impl Into<RelationTarget<'a>>,
  options: ThreadModelOptions,
) -> Rx<Thread> {
  let target = target_reference(root.into());
  // Share the accumulated thread, not the stream of individual events.
  // A late observer should receive the current snapshot in a single emission.
  store.model(
    format!("common:thread:{target:?}:{options:?}"),
    move |store| observe_thread(store, target, options),
  )
}

fn observe_thread(
  store: &EventStore,
  target: ThreadReference,
  options: ThreadModelOptions,
) -> Rx<Thread> {
  let (uid, root_filter, reply_tag, comment_tag) = match (target.a, target.e) {
    (Some(pointer), _) => {
      let mut filter = authored(&[pointer.kind], &pointer.pubkey);
      if (30_000..40_000).contains(&pointer.kind) {
        filter
          .tags
          .insert("#d".into(), vec![pointer.identifier.clone()]);
      }
      (
        get_replaceable_address_from_pointer(&pointer),
        filter,
        "a",
        "A",
      )
    }
    (None, event) => {
      let id = event.unwrap_or_default().id;
      let filter = Filter {
        ids: Some(vec![id.clone()]),
        ..Filter::default()
      };
      (id, filter, "e", "E")
    }
  };
  let mut filters = vec![root_filter, tagged(&options.kinds, reply_tag, &uid)];
  if options.comments {
    filters.push(tagged(&[COMMENT_KIND], comment_tag, &uid));
  }

  // Keep links as stable event identifiers. A snapshot never retains other snapshots,
  // even when a relay sends a circular or self-referencing thread.
  let mut pending = HashMap::<String, IndexSet<String>>::new();
  store
    .filters(&filters, false)
    .scan(Thread::default(), move |mut thread, event| {
      let key = get_event_uid(&event);
      if thread.all.contains_key(&key) {
        return thread;
      }
      if key == uid {
        thread.root = Some(key.clone());
      }
      let refs = references(&event);
      let replies = pending.remove(&key).unwrap_or_default();
      for child in &replies {
        // A pending edge is recorded in the same scan step as its child.
        // No item is removed during the lifetime of a thread snapshot.
        thread.all[child].parent = Some(key.clone());
      }
      let mut parent = None;
      if let Some(id) = refs.reply.as_ref().and_then(parent_uid)
        && id != key
      {
        if let Some(item) = thread.all.get_mut(&id) {
          item.replies.insert(key.clone());
          parent = Some(id);
        } else {
          pending.entry(id).or_default().insert(key.clone());
        }
      }
      thread.all.insert(
        key,
        ThreadItem {
          event,
          refs,
          parent,
          replies,
        },
      );
      thread
    })
    .into_cloneable_boxed()
}

// Applesauce checks for an id first. Events and NIP-22 pointers carry a
// pubkey, but only NIP-19 pointers supply the optional author constraint.
fn reply_reference(id: String, kind: u64) -> ThreadReference {
  ThreadReference {
    e: Some(EventPointer {
      id,
      kind: Some(kind),
      ..Default::default()
    }),
    a: None,
  }
}

pub fn replies_model<'a>(
  store: &EventStore,
  parent: impl Into<RelationTarget<'a>>,
  override_kinds: Option<&[u64]>,
) -> Rx<Vec<Event>> {
  direct_replies(store, parent.into(), override_kinds)
}

fn direct_replies(
  store: &EventStore,
  target: RelationTarget<'_>,
  override_kinds: Option<&[u64]>,
) -> Rx<Vec<Event>> {
  let reference = match target {
    RelationTarget::Event(event) => reply_reference(event.id.clone(), event.kind),
    _ => target_reference(target),
  };
  let include_notes = reference.e.as_ref().is_some_and(|p| p.kind == Some(1));
  let kinds = override_kinds.unwrap_or(if include_notes {
    &[1, COMMENT_KIND]
  } else {
    &[COMMENT_KIND]
  });
  related(store, kinds, target)
    .map(move |mut values| {
      values.retain(|reply| {
        let pointer = match reply.kind {
          1 => get_nip10_references(reply).reply,
          COMMENT_KIND => match get_comment_reply_pointer(reply) {
            Some(CommentPointer::External(_)) => return true,
            Some(CommentPointer::Event(p)) => Some(reply_reference(p.id, p.kind)),
            pointer => pointer.and_then(comment_reference),
          },
          _ => return false,
        };
        pointer.is_some_and(|p| {
          reference
            .e
            .as_ref()
            .zip(p.e.as_ref())
            .is_some_and(|(a, b)| is_event_pointer_same(a, b))
            || reference
              .a
              .as_ref()
              .zip(p.a.as_ref())
              .is_some_and(|(a, b)| is_address_pointer_same(a, b))
        })
      });
      values
    })
    .into_cloneable_boxed()
}

pub enum CommentParent<'a> {
  Event(&'a Event),
  Pointer(&'a CommentPointer),
}

impl<'a> From<&'a Event> for CommentParent<'a> {
  fn from(event: &'a Event) -> Self {
    Self::Event(event)
  }
}

impl<'a> From<&'a CommentPointer> for CommentParent<'a> {
  fn from(pointer: &'a CommentPointer) -> Self {
    Self::Pointer(pointer)
  }
}

pub fn comments_model<'a>(
  store: &EventStore,
  parent: impl Into<CommentParent<'a>>,
) -> Rx<Vec<Event>> {
  observe_comments(store, parent.into())
}

fn observe_comments(store: &EventStore, parent: CommentParent<'_>) -> Rx<Vec<Event>> {
  match parent {
    CommentParent::Event(event) => related(store, &[COMMENT_KIND], event.into()),
    CommentParent::Pointer(CommentPointer::Event(p)) => {
      store.timeline(&[tagged(&[COMMENT_KIND], "e", &p.id)])
    }
    CommentParent::Pointer(CommentPointer::Address(p)) => {
      let value = format!("{}:{}:{}", p.kind, p.pubkey, p.identifier);
      store.timeline(&[tagged(&[COMMENT_KIND], "a", &value)])
    }
    CommentParent::Pointer(CommentPointer::External(_)) => once(Vec::new()),
  }
}

pub fn reactions_model(store: &EventStore, event: &Event) -> Rx<Vec<Event>> {
  related(store, &[7], event.into())
}

pub fn shares_model(store: &EventStore, event: &Event) -> Rx<Vec<Event>> {
  related(store, &[6, 16], event.into())
}

pub fn stream_chat_messages_model<'a>(
  store: &EventStore,
  stream: impl Into<RelationTarget<'a>>,
) -> Rx<Vec<Event>> {
  related(store, &[1311], stream.into())
}

impl EventStore {
  pub fn comments<'a>(&self, parent: impl Into<CommentParent<'a>>) -> Rx<Vec<Event>> {
    comments_model(self, parent)
  }
  pub fn reactions(&self, event: &Event) -> Rx<Vec<Event>> {
    reactions_model(self, event)
  }
  pub fn thread<'a>(&self, root: impl Into<RelationTarget<'a>>) -> Rx<Thread> {
    thread_model(self, root, ThreadModelOptions::default())
  }
}
