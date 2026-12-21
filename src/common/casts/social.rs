use super::*;
use crate::helpers::{add_relay_hints_to_pointer, get_event_pointer_from_q_tag, is_q_tag};
use std::time::{Duration, SystemTime};

event_cast!(Note, |e: &Event| e.kind == 1);
event_cast!(Comment, h::is_valid_comment);
event_cast!(Reaction, |e: &Event| e.kind == 7);
event_cast!(Article, h::is_valid_article);
event_cast!(ForumThread, h::is_valid_forum_thread);
event_cast!(Share, h::is_valid_share);
event_cast!(Zap, h::is_valid_zap);
event_cast!(ZapGoal, h::is_valid_zap_goal);

impl Note {
  fields! {
    references: h::ThreadReferences = h::get_nip10_references,
    client: Option<h::ClientTag> = h::get_client_tag,
  }

  pub fn is_reply(&self) -> bool {
    self
      .references()
      .reply
      .is_some_and(|p| p.a.is_some() || p.e.is_some())
  }

  pub fn is_root(&self) -> bool {
    let refs = self.references();
    refs.reply.is_none() && refs.root.is_none()
  }

  pub fn quote_pointers(&self) -> Vec<EventPointer> {
    self
      .event
      .tags
      .iter()
      .filter(|tag| is_q_tag(tag))
      .filter_map(|tag| get_event_pointer_from_q_tag(tag))
      .collect()
  }

  pub fn client_stream(&self) -> Rx<Option<AppHandler>> {
    self.reference("client", |store| {
      address_cast(store, self.client().and_then(|client| client.pointer))
    })
  }

  pub fn thread_root(&self) -> Rx<Option<Event>> {
    self.reference("thread_root", |store| {
      resolve(store, self.references().root.and_then(|r| link(r.a, r.e)))
    })
  }

  pub fn replying_to(&self) -> Rx<Option<Event>> {
    self.reference("replying_to", |store| {
      resolve(store, self.references().reply.and_then(|r| link(r.a, r.e)))
    })
  }

  pub fn replies(&self) -> Rx<Vec<Note>> {
    self.reference("replies", |store| {
      cast_timeline_stream(m::replies_model(store, &self.event, Some(&[1])), store)
    })
  }

  pub fn reports(&self) -> Rx<Vec<Report>> {
    self.reference("reports", |store| {
      cast_timeline_stream(
        store.timeline(&[m::tagged(&[h::REPORT_KIND], "e", self.id())]),
        store,
      )
    })
  }

  timelines! {
    comments: Comment = comments_model,
    zaps: Zap = event_zaps_model,
    shares: Share = shares_model,
    reactions: Reaction = reactions_model,
  }
}

fn resolve_comment(store: &EventStore, pointer: Option<h::CommentPointer>) -> Rx<Option<Event>> {
  // NIP-22 may carry both an address and an event id. The id selects
  // a particular revision, even if a newer version is already present.
  if let Some(h::CommentPointer::Address(h::CommentAddressPointer {
    id: Some(id),
    pubkey,
    kind,
    relay,
    ..
  })) = pointer
  {
    return store.event_by_pointer(EventLookup::Event(EventPointer {
      id,
      author: Some(pubkey),
      kind: Some(kind),
      relays: relay.into_iter().collect(),
    }));
  }
  resolve(
    store,
    pointer
      .and_then(m::comment_reference)
      .and_then(|r| link(r.a, r.e)),
  )
}

impl Comment {
  fields! {
    root_pointer: Option<h::CommentPointer> = h::get_comment_root_pointer,
    reply_pointer: Option<h::CommentPointer> = h::get_comment_reply_pointer,
  }

  pub fn root(&self) -> Rx<Option<Event>> {
    self.reference("root", |store| resolve_comment(store, self.root_pointer()))
  }

  pub fn parent(&self) -> Rx<Option<Event>> {
    self.reference("parent", |store| {
      resolve_comment(store, self.reply_pointer())
    })
  }

  timelines! {
    replies: Comment = comments_model,
    zaps: Zap = event_zaps_model,
    reactions: Reaction = reactions_model,
  }
}

impl Reaction {
  pub fn content(&self) -> &str {
    if self.event.content.is_empty() {
      "+"
    } else {
      &self.event.content
    }
  }

  fields! {
    emoji: Option<h::Emoji> = h::get_reaction_emoji,
    event_pointer: Option<EventPointer> = h::get_reaction_event_pointer,
    address_pointer: Option<AddressPointer> = h::get_reaction_address_pointer,
  }

  pub fn reacted_pointer(&self) -> Option<EventLookup> {
    link(self.address_pointer(), self.event_pointer())
  }

  pub fn reacted_to(&self) -> Rx<Option<Event>> {
    self.reference("reacted_to", |store| {
      let seen = self.seen();
      let target = self.reacted_pointer().map(|target| match target {
        EventLookup::Event(event) => EventLookup::Event(add_relay_hints_to_pointer(&event, &seen)),
        EventLookup::Address(address) => {
          EventLookup::Address(add_relay_hints_to_pointer(&address, &seen))
        }
      });
      resolve(store, target)
    })
  }

  pub fn reacted_event(&self) -> Rx<Option<Event>> {
    self.reacted_to()
  }
}

impl Article {
  fields! {
    title: Option<&str> = h::get_article_title,
    image: Option<&str> = h::get_article_image,
    summary: Option<&str> = h::get_article_summary,
    published: u64 = h::get_article_published,
  }

  pub fn published_date(&self) -> Option<SystemTime> {
    SystemTime::UNIX_EPOCH.checked_add(Duration::from_secs(self.published()))
  }

  addressable!();
  timelines! { reactions: Reaction = reactions_model }
}

impl ForumThread {
  fields! { title: Option<&str> = h::get_forum_thread_title }
  pub fn content(&self) -> &str {
    &self.event.content
  }
  timelines! {
    replies: Comment = comments_model,
    reactions: Reaction = reactions_model,
  }
}

impl Share {
  fields! {
    embedded: Option<Event> = h::get_embeded_shared_event,
    shared_address_pointer: Option<AddressPointer> = h::get_shared_address_pointer,
    shared_event_pointer: Option<EventPointer> = h::get_shared_event_pointer,
  }

  pub fn shared_kind(&self) -> Option<u64> {
    self.shared_event_pointer().and_then(|p| p.kind)
  }

  pub fn shared_pointer(&self) -> Option<EventLookup> {
    link(self.shared_address_pointer(), self.shared_event_pointer())
  }

  pub fn shared(&self) -> Rx<Option<Event>> {
    self.reference("shared", |store| resolve(store, self.shared_pointer()))
  }

  timelines! { reactions: Reaction = reactions_model }
}

impl Zap {
  fields! {
    payment: Option<h::ParsedInvoice> = h::get_zap_payment,
    amount: Option<u64> = h::get_zap_amount,
    preimage: Option<&str> = h::get_zap_preimage,
    request: Option<Event> = h::get_zap_request,
    address_pointer: Option<AddressPointer> = h::get_zap_address_pointer,
    event_pointer: Option<EventPointer> = h::get_zap_event_pointer,
  }

  pub fn sender(&self) -> Result<User, CastError> {
    h::get_zap_sender(&self.event)
      .ok_or(CastError::InvalidPubkey)
      .and_then(|sender| cast_user(sender, &self.store))
  }

  pub fn recipient(&self) -> Result<User, CastError> {
    h::get_zap_recipient(&self.event)
      .ok_or(CastError::InvalidPubkey)
      .and_then(|recipient| cast_user(recipient, &self.store))
  }

  pub fn event_stream(&self) -> Rx<Option<Event>> {
    self.reference("event", |store| {
      resolve(store, link(self.address_pointer(), self.event_pointer()))
    })
  }
}

impl ZapGoal {
  fields! {
    amount: Option<u64> = h::get_zap_goal_amount,
    relays: Vec<String> = h::get_zap_goal_relays,
    closed_at: Option<u64> = h::get_zap_goal_closed_at,
    image: Option<&str> = h::get_zap_goal_image,
    summary: Option<&str> = h::get_zap_goal_summary,
    beneficiaries: Option<Vec<h::ZapSplit>> = h::get_zap_goal_beneficiaries,
  }

  pub fn description(&self) -> &str {
    &self.event.content
  }

  pub fn zaps(&self) -> Rx<Vec<Event>> {
    self.reference("zaps", |store| m::event_zaps_model(store, &self.event))
  }

  pub fn progress(&self) -> Rx<Option<h::ZapGoalProgress>> {
    self.reference("progress", |_| {
      let goal = self.event.clone();
      self
        .zaps()
        .map(move |zaps| h::get_zap_goal_progress(&goal, &zaps))
        .into_cloneable_boxed()
    })
  }
}
