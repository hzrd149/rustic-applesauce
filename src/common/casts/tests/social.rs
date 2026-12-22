use super::*;
use crate::{factory::EventTemplate, helpers::naddr_encode};
use std::time::{Duration, UNIX_EPOCH};

#[test]
fn notes_and_comments_resolve_roots_parents_quotes_clients_and_direct_replies() {
  let app = event(1, 31990, &[&["d", "client"], &["k", "1"]]);
  let root = event(2, 1, &[]);
  let reply = by(event(3, 1, &[&["e", &root.id, "", "reply"]]), BOB);
  let leaf = event(
    4,
    1,
    &[
      &["e", &root.id, "", "root", ALICE],
      &["e", &reply.id, "", "reply", BOB],
      &["q", CAROL, "wss://source.test", ALICE],
      &["q", "invalid"],
      &["client", "Reader", &format!("31990:{ALICE}:client")],
    ],
  );
  let top = comment(5, &root, &root);
  let nested = comment(6, &root, &top);
  let like = event(7, 7, &[&["e", &top.id]]);
  let store = seeded(&[&app, &root, &reply, &leaf, &top, &nested, &like]);
  let base = cast_event::<Note>(root.clone(), &store).unwrap();
  assert!(base.is_root());
  assert!(!base.is_reply());
  assert_eq!(snapshot(base.thread_root()), None);
  assert_eq!(snapshot(base.replying_to()), None);
  assert_eq!(snapshot(base.client_stream()), None);
  let replies = snapshot(base.replies());
  assert_eq!(replies.len(), 1);
  assert_eq!(replies[0].event, reply);
  let note = snapshot(replies[0].replies()).pop().unwrap();
  assert_eq!(note.event, leaf);
  assert!(note.is_reply());
  assert!(!note.is_root());
  assert_eq!(
    note
      .references()
      .reply
      .unwrap()
      .e
      .unwrap()
      .author
      .as_deref(),
    Some(BOB)
  );
  assert_eq!(snapshot(note.thread_root()), Some(root.clone()));
  assert_eq!(snapshot(note.replying_to()), Some(reply));
  assert_eq!(note.quote_pointers().len(), 1);
  assert_eq!(note.quote_pointers()[0].id, CAROL);
  assert_eq!(note.quote_pointers()[0].author.as_deref(), Some(ALICE));
  assert_eq!(note.client().unwrap().name, "Reader");
  assert_eq!(snapshot(note.client_stream()).unwrap().event, app);
  let comments = snapshot(base.comments());
  assert_eq!(comments.len(), 1);
  assert_eq!(comments[0].event, top);
  assert_eq!(snapshot(comments[0].reactions())[0].event, like);
  assert!(snapshot(comments[0].zaps()).is_empty());
  let child = snapshot(comments[0].replies()).pop().unwrap();
  assert_eq!(child.event, nested);
  assert!(matches!(
    child.root_pointer(),
    Some(h::CommentPointer::Event(_))
  ));
  assert!(matches!(
    child.reply_pointer(),
    Some(h::CommentPointer::Event(_))
  ));
  assert_eq!(snapshot(child.root()), Some(root));
  assert_eq!(snapshot(child.parent()), Some(top));
  let external = Comment::new(
    event(
      8,
      1111,
      &[
        &["I", "https://example.test"],
        &["i", "https://example.test"],
      ],
    ),
    &store,
  )
  .unwrap();
  assert_eq!(snapshot(external.root()), None);
  assert_eq!(snapshot(external.parent()), None);
}

#[test]
fn articles_and_reactions_follow_addressable_revisions_and_relay_hints() {
  let article = text(
    event(
      1,
      30023,
      &[
        &["d", "story"],
        &["title", "Story"],
        &["image", "cover"],
        &["summary", "Excerpt"],
        &["published_at", "1234"],
      ],
    ),
    "Long story",
  );
  let address = format!("30023:{ALICE}:story");
  let comment = event(
    2,
    1111,
    &[
      &["A", &address, "wss://hint.test"],
      &["K", "30023"],
      &["a", &address],
      &["k", "30023"],
    ],
  );
  let reaction = text(
    event(
      3,
      7,
      &[
        &["e", &article.id],
        &["a", &address],
        &["p", ALICE],
        &["k", "30023"],
        &["emoji", "heart", "https://example.com/heart.png"],
      ],
    ),
    ":heart:",
  );
  let share = event(
    4,
    16,
    &[&["e", &article.id], &["a", &address], &["k", "30023"]],
  );
  let store = seeded(&[&article, &comment, &share]);
  store.add_from(reaction.clone(), "wss://seen.test").unwrap();
  let cast = cast_event::<Article>(article.clone(), &store).unwrap();
  assert_eq!(cast.title(), Some("Story"));
  assert_eq!(cast.image(), Some("cover"));
  assert_eq!(cast.summary(), Some("Excerpt"));
  assert_eq!(cast.published(), 1234);
  assert_eq!(
    cast.published_date(),
    Some(UNIX_EPOCH + Duration::from_secs(1234))
  );
  assert_eq!(cast.pointer().identifier, "story");
  assert_eq!(cast.address(), naddr_encode(&cast.pointer()));
  assert!(cast.address().unwrap().starts_with("naddr1"));
  let hints = probe(cast.pointer_stream());
  let encoded = probe(cast.address_stream());
  assert_eq!(hints.last(), cast.pointer());
  store
    .add(event(5, 10002, &[&["r", "wss://out.test", "write"]]))
    .unwrap();
  assert_eq!(hints.last().relays, ["wss://out.test/"]);
  assert_eq!(encoded.last(), naddr_encode(&hints.last()));
  let note = cast_event::<Comment>(comment, &store).unwrap();
  assert_eq!(snapshot(note.root()), Some(article.clone()));
  let parent = probe(note.parent());
  let versioned = Comment::new(
    event(
      7,
      1111,
      &[
        &["A", &address],
        &["K", "30023"],
        &["E", &article.id],
        &["a", &address],
        &["k", "30023"],
        &["e", CAROL],
      ],
    ),
    &store,
  )
  .unwrap();
  assert_eq!(snapshot(versioned.root()), Some(article.clone()));
  assert_eq!(snapshot(versioned.parent()), None);
  let reactions = snapshot(cast.reactions());
  assert_eq!(reactions.len(), 1);
  let view = &reactions[0];
  assert_eq!(view.event, reaction);
  assert_eq!(view.content(), ":heart:");
  assert_eq!(view.emoji().unwrap().shortcode, "heart");
  assert_eq!(view.event_pointer().unwrap().id, article.id);
  assert_eq!(view.address_pointer().unwrap().identifier, "story");
  assert!(matches!(
    view.reacted_pointer(),
    Some(EventLookup::Address(_))
  ));
  let target = probe(view.reacted_to());
  assert_eq!(snapshot(view.reacted_event()), Some(article.clone()));
  let repost = cast_event::<Share>(share, &store).unwrap();
  assert_eq!(repost.shared_kind(), Some(30023));
  assert_eq!(repost.shared_event_pointer().unwrap().id, article.id);
  assert_eq!(repost.shared_address_pointer().unwrap(), cast.pointer());
  assert!(matches!(
    repost.shared_pointer(),
    Some(EventLookup::Address(_))
  ));
  assert_eq!(repost.embedded(), None);
  let link = probe(repost.shared());
  assert_eq!(link.last(), Some(article));
  let updated = text(
    event(6, 30023, &[&["d", "story"], &["title", "Second edition"]]),
    "Updated",
  );
  store.add(updated.clone()).unwrap();
  assert_eq!(target.last(), Some(updated.clone()));
  assert_eq!(parent.last(), Some(updated.clone()));
  assert_eq!(link.last(), Some(updated));
}

#[test]
fn forum_threads_read_title_and_content_and_link_comments_and_reactions() {
  let forum = text(event(1, 11, &[&["title", "GM"]]), "Good morning");
  let reply = comment(2, &forum, &forum);
  let reaction = event(3, 7, &[&["e", &forum.id]]);
  let store = seeded(&[&forum, &reply, &reaction]);
  let view = cast_event::<ForumThread>(forum.clone(), &store).unwrap();
  assert_eq!(view.title(), Some("GM"));
  assert_eq!(view.content(), "Good morning");
  assert_eq!(snapshot(view.replies())[0].event, reply);
  let liked = snapshot(view.reactions()).pop().unwrap();
  assert_eq!(liked.event, reaction);
  assert_eq!(liked.content(), "+");
  assert_eq!(snapshot(liked.reacted_to()), Some(forum));
  assert!(ForumThread::new(event(4, 1, &[]), &store).is_err());
  let empty = Reaction::new(event(5, 7, &[]), &store).unwrap();
  assert_eq!(snapshot(empty.reacted_to()), None);
}

#[tokio::test]
async fn shares_check_embedded_events_and_note_timelines_link_signed_zap_requests() {
  let signer = PrivateKeySigner::from_bytes(&[9; 32]).unwrap();
  let note = signer
    .sign_event(EventTemplate {
      created_at: 1,
      kind: 1,
      content: "Signed".into(),
      tags: vec![],
    })
    .await
    .unwrap();
  let repost = text(
    event(2, 6, &[&["e", &note.id], &["p", &note.pubkey]]),
    &serde_json::to_string(&note).unwrap(),
  );
  let reaction = event(3, 7, &[&["e", &repost.id]]);
  let like = event(4, 7, &[&["e", &note.id]]);
  let request = signer
    .sign_event(EventTemplate {
      created_at: 5,
      kind: 9734,
      content: "Thanks".into(),
      tags: tags(&[
        &["e", &note.id],
        &["p", &note.pubkey],
        &["relays", "wss://hint.test"],
      ]),
    })
    .await
    .unwrap();
  let receipt = event(
    6,
    9735,
    &[
      &["e", &note.id],
      &["p", &note.pubkey],
      &["bolt11", h::INVOICE],
      &["description", &serde_json::to_string(&request).unwrap()],
    ],
  );
  let store = seeded(&[&note, &repost, &reaction, &like, &receipt]);
  let base = Note::new(note.clone(), &store).unwrap();
  let shared = snapshot(base.shares()).pop().unwrap();
  assert_eq!(shared.event, repost);
  assert_eq!(shared.embedded(), Some(note.clone()));
  assert_eq!(snapshot(shared.shared()), Some(note));
  assert_eq!(snapshot(shared.reactions())[0].event, reaction);
  assert_eq!(snapshot(base.reactions())[0].event, like);
  assert_eq!(snapshot(base.zaps())[0].event, receipt);
}
