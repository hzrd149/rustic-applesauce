use super::*;
use crate::{
  common::casts::Note,
  helpers::{get_address_pointer_for_event, get_event_pointer_for_event},
};

#[test]
fn direct_replies_respect_author_hints_and_kind_overrides() {
  let parent = text(event(1, 1, &[]), "Parent");
  let reply = event(2, 1, &[&["e", &parent.id, "", "reply"]]);
  let hinted = event(3, 1, &[&["e", &parent.id, "", "reply", ALICE]]);
  let wrong = event(4, 1, &[&["e", &parent.id, "", "reply", BOB]]);
  let broadcast = event(5, 42, &[&["e", &parent.id, "", "reply"]]);
  let store = seeded(&[&parent, &reply, &hinted, &wrong, &broadcast]);
  let note = Note::new(parent.clone(), &store).unwrap();
  let notes: Vec<_> = snapshot(note.replies())
    .iter()
    .map(|note| note.event.clone())
    .collect();
  assert_eq!(notes, [wrong, hinted.clone(), reply.clone()]);
  let pointer = get_event_pointer_for_event(&parent, vec![]);
  assert_eq!(
    snapshot(replies_model(&store, &pointer, None)),
    [hinted, reply]
  );
  assert_eq!(snapshot(replies_model(&store, &parent, Some(&[1]))), notes);
  assert!(snapshot(replies_model(&store, &parent, Some(&[42]))).is_empty());
  assert!(snapshot(replies_model(&store, &parent, Some(&[]))).is_empty());
  let channel = seeded(&[&parent, &broadcast]);
  assert!(snapshot(replies_model(&channel, &parent, Some(&[1]))).is_empty());
  let alternate = by(parent.clone(), BOB);
  let comment = comment(6, &parent, &alternate);
  channel.add(comment.clone()).unwrap();
  assert_eq!(snapshot(replies_model(&channel, &pointer, None)), [comment]);
}

#[test]
fn thread_links_out_of_order_notes_and_comments_at_every_depth() {
  let root = event(1, 1, &[]);
  let reply = event(2, 1, &[&["e", &root.id, "", "root"]]);
  let nested = event(
    3,
    1,
    &[&["e", &root.id, "", "root"], &["e", &reply.id, "", "reply"]],
  );
  let top = comment(4, &root, &root);
  let child = comment(5, &root, &top);
  let mixed = comment(6, &root, &reply);
  let store = seeded(&[&nested, &child]);
  let updates = probe(store.thread(&root.id));
  assert!(updates.last().root().is_none());
  for e in [&root, &reply, &top, &mixed] {
    store.add(e.clone()).unwrap();
  }
  let thread = updates.last();
  let late = probe(store.thread(&root.id));
  assert_eq!(late.values(), std::slice::from_ref(&thread));
  let item = thread.root().unwrap();
  assert_eq!(item.event, root);
  assert!(item.root(&thread).is_none());
  assert!(thread.parent(item).is_none());
  assert_eq!(
    thread
      .replies(item)
      .map(|child| &child.event)
      .collect::<Vec<_>>(),
    [&reply, &top]
  );
  for (child, parent) in [
    (&reply, &root),
    (&nested, &reply),
    (&top, &root),
    (&child, &top),
    (&mixed, &reply),
  ] {
    let entry = &thread.all[&child.id];
    assert_eq!(entry.root(&thread), Some(item));
    assert_eq!(&thread.parent(entry).unwrap().event, parent);
    assert!(thread.all[&parent.id].replies.contains(&child.id));
  }
  assert_eq!(
    thread.all[&child.id]
      .refs
      .root
      .as_ref()
      .unwrap()
      .e
      .as_ref()
      .unwrap()
      .id,
    root.id
  );
  let options = ThreadModelOptions {
    comments: false,
    ..Default::default()
  };
  let pointer = get_event_pointer_for_event(&root, vec![]);
  let notes = snapshot(thread_model(&store, &pointer, options));
  assert_eq!(notes.all.len(), 3);
  assert!(!notes.all.contains_key(&top.id));
  let comments = snapshot(replies_model(&store, &root, None));
  assert_eq!(comments, [top.clone(), reply]);
  let pointer = h::get_comment_reply_pointer(&top).unwrap();
  assert_eq!(snapshot(store.comments(&pointer)), [top]);
}

#[test]
fn addressed_threads_keep_original_identity_across_replacements() {
  let article = event(1, 30023, &[&["d", "article-id"]]);
  let pointer = get_address_pointer_for_event(&article, vec![]).unwrap();
  let address = format!("30023:{ALICE}:article-id");
  let answer = event(
    2,
    1111,
    &[
      &["A", &address],
      &["K", "30023"],
      &["a", &address],
      &["k", "30023"],
    ],
  );
  let versioned = event(
    3,
    1111,
    &[
      &["E", &article.id],
      &["K", "30023"],
      &["e", &article.id],
      &["k", "30023"],
    ],
  );
  let store = seeded(&[&article, &answer, &versioned]);
  assert_eq!(
    snapshot(comments_model(&store, &article)),
    [versioned, answer.clone()]
  );
  assert_eq!(
    snapshot(store.comments(&h::get_comment_reply_pointer(&answer).unwrap())),
    std::slice::from_ref(&answer)
  );
  assert_eq!(
    snapshot(replies_model(&store, &pointer, None)),
    std::slice::from_ref(&answer)
  );
  let stream = probe(store.thread(&pointer));
  assert_eq!(stream.last().root().unwrap().event, article);
  assert_eq!(
    stream.last().all[&answer.id].parent.as_ref(),
    Some(&address)
  );
  let replacement = event(4, 30023, &[&["d", "article-id"]]);
  store.add(replacement.clone()).unwrap();
  assert_eq!(stream.last().all.len(), 2);
  assert_eq!(snapshot(comments_model(&store, &replacement)), [answer]);
  let profile = text(event(5, 0, &[]), "{}");
  store.add(profile.clone()).unwrap();
  assert_eq!(
    snapshot(store.thread(&profile)).root().unwrap().event,
    profile
  );
}

#[test]
fn external_comment_roots_and_self_references_do_not_form_parent_cycles() {
  let root = event(1, 1, &[]);
  let external = event(
    2,
    1111,
    &[
      &["E", &root.id],
      &["K", "1"],
      &["i", "https://example.test/"],
      &["e", &root.id],
    ],
  );
  let self_reply = event(
    3,
    1,
    &[
      &["e", &root.id, "", "root"],
      &["e", &event(3, 1, &[]).id, "", "reply"],
    ],
  );
  let store = seeded(&[&root, &external, &self_reply]);
  let pointer = h::get_comment_reply_pointer(&external).unwrap();
  assert!(matches!(pointer, h::CommentPointer::External(_)));
  assert!(snapshot(store.comments(&pointer)).is_empty());
  assert_eq!(
    snapshot(replies_model(&store, &root, None)),
    std::slice::from_ref(&external)
  );
  let thread = snapshot(store.thread(&root));
  assert!(thread.all[&external.id].parent.is_none());
  assert!(thread.all[&self_reply.id].parent.is_none());
}

#[test]
fn reaction_share_and_stream_models_follow_address_and_id_tags() {
  let stream = event(1, 30311, &[&["d", "live"]]);
  let address = format!("30311:{ALICE}:live");
  let reaction = event(2, 7, &[&["a", &address]]);
  let share = event(3, 6, &[&["e", &stream.id]]);
  let repost = event(4, 16, &[&["a", &address]]);
  let message = event(5, 1311, &[&["a", &address]]);
  let unrelated = event(6, 1311, &[&["e", &share.id]]);
  let store = seeded(&[&stream, &reaction, &share, &repost, &message, &unrelated]);
  assert_eq!(
    snapshot(store.reactions(&stream)),
    std::slice::from_ref(&reaction)
  );
  assert_eq!(snapshot(reactions_model(&store, &stream)), [reaction]);
  assert_eq!(snapshot(shares_model(&store, &stream)), [repost, share]);
  assert_eq!(
    snapshot(stream_chat_messages_model(&store, &stream)),
    [message]
  );
}
