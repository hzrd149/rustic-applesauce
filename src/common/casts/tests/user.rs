use super::*;

#[test]
fn user_references_share_cast_streams_and_follow_contact_and_mailbox_changes() {
  let store = seeded(&[]);
  let note = event(1, 1, &[]);
  let view = cast_event::<Note>(note.clone(), &store).unwrap();
  let same = cast_event::<Note>(note.clone(), &store).unwrap();
  assert_eq!(view, same);
  let replies = probe(view.replies());
  assert!(replies.last().is_empty());
  let cached = same.reference::<Vec<Note>>("replies", |_| panic!("reply stream rebuilt"));
  let user = view.author().unwrap();
  let inboxes = probe(user.inboxes());
  let outboxes = probe(user.outboxes());
  let mailboxes = probe(user.mailboxes());
  let nested = probe(
    crate::common::observable::chainable(user.mailboxes())
      .property(|boxes| boxes.inboxes)
      .observable,
  );
  let contacts = probe(user.contacts());
  let also_user = same.author().unwrap();
  assert_eq!(user, also_user);
  let cached_inboxes =
    also_user.reference::<Option<Vec<String>>>("inboxes", |_| panic!("mailbox stream rebuilt"));
  assert_eq!(inboxes.last(), None);
  assert_eq!(nested.last(), None);
  assert_eq!(outboxes.last(), None);
  assert!(contacts.last().is_empty());
  let reply = by(event(2, 1, &[&["e", &note.id, "", "reply"]]), BOB);
  store.add(reply.clone()).unwrap();
  assert_eq!(replies.last()[0].event, reply);
  assert_eq!(snapshot(cached), replies.last());
  store
    .add(event(3, 3, &[&["p", BOB], &["p", CAROL]]))
    .unwrap();
  assert_eq!(contacts.last()[0].pubkey(), BOB);
  assert_eq!(contacts.last()[1].pubkey(), CAROL);
  store
    .add(event(
      4,
      10002,
      &[
        &["r", "wss://read.test", "read"],
        &["r", "wss://write.test", "write"],
        &["r", "wss://both.test"],
      ],
    ))
    .unwrap();
  assert_eq!(
    inboxes.last().unwrap(),
    ["wss://read.test/", "wss://both.test/"]
  );
  assert_eq!(snapshot(cached_inboxes), inboxes.last());
  assert_eq!(nested.last(), inboxes.last());
  assert_eq!(
    outboxes.last().unwrap(),
    ["wss://write.test/", "wss://both.test/"]
  );
  assert_eq!(mailboxes.last().unwrap().outboxes, user.pointer().relays);
  assert_eq!(contacts.last().len(), 2);
  store.add(event(5, 3, &[&["p", CAROL]])).unwrap();
  assert_eq!(contacts.last().len(), 1);
  assert_eq!(contacts.last()[0].pubkey(), CAROL);
}

#[test]
fn user_list_views_resolve_replaceable_events_and_filter_by_author() {
  let store = seeded(&[]);
  let user = cast_user(ALICE, &store).unwrap();
  let favorites = probe(user.favorite_emojis());
  let direct = probe(user.direct_message_relays());
  let blossom = probe(user.blossom_servers());
  assert_eq!(favorites.last(), None);
  assert_eq!(direct.last(), None);
  assert_eq!(blossom.last(), None);
  let repository = format!("30617:{ALICE}:applesauce");
  let pack = format!("30030:{ALICE}:animals");
  for wire in [
    event(1, 10000, &[&["p", BOB]]),
    event(2, 10003, &[&["e", CAROL]]),
    event(3, 10012, &[&["relay", "wss://fav.test"]]),
    event(4, 10030, &[&["a", &pack]]),
    event(5, 10017, &[&["p", BOB]]),
    event(6, 10018, &[&["a", &repository]]),
    event(7, 10011, &[&["i", "github:john", "abc"]]),
    event(8, 10317, &[&["g", "wss://grasp.example"]]),
    event(9, 10007, &[&["relay", "wss://search.test"]]),
    event(10, 10086, &[&["relay", "wss://indexer.example"]]),
    event(11, 10006, &[&["relay", "wss://blocked.test"]]),
    event(12, 10009, &[&["group", "lobby", "wss://group.test"]]),
    event(13, 10040, &[&["30382:rank", CAROL]]),
    event(14, 10050, &[&["relay", "wss://private.test"]]),
    event(15, 10063, &[&["server", "https://blossom.test"]]),
    event(16, 30617, &[&["d", "applesauce"]]),
    by(event(17, 30617, &[&["d", "other"]]), BOB),
    by(event(18, 10030, &[]), BOB),
  ] {
    store.add(wire).unwrap();
  }
  assert!(snapshot(user.mutes()).unwrap().pubkeys().contains(BOB));
  assert_eq!(snapshot(user.bookmarks()).unwrap().notes()[0].id, CAROL);
  assert_eq!(
    snapshot(user.favorite_relays()).unwrap().relays(),
    ["wss://fav.test/"]
  );
  assert_eq!(
    favorites.last().unwrap().pack_pointers()[0].identifier,
    "animals"
  );
  assert_eq!(snapshot(user.git_authors()).unwrap().pubkeys(), [BOB]);
  assert_eq!(
    snapshot(user.favorite_git_repos())
      .unwrap()
      .repository_pointers()[0]
      .identifier,
    "applesauce"
  );
  let identities = snapshot(user.identities()).unwrap().identities();
  assert_eq!(identities.len(), 1);
  assert_eq!(identities[0].platform, "github");
  assert_eq!(identities[0].identity, "john");
  assert_eq!(identities[0].proof, "abc");
  assert_eq!(
    snapshot(user.grasp_servers()).unwrap().servers(),
    ["wss://grasp.example/"]
  );
  assert_eq!(
    snapshot(user.search_relays()).unwrap().relays(),
    ["wss://search.test/"]
  );
  assert_eq!(
    snapshot(user.lookup_relay_list()).unwrap().relays(),
    ["wss://indexer.example/"]
  );
  assert_eq!(
    snapshot(user.blocked_relays()).unwrap().relays(),
    ["wss://blocked.test/"]
  );
  assert_eq!(snapshot(user.groups()).unwrap().groups()[0].id, "lobby");
  assert_eq!(
    snapshot(user.trusted_providers())
      .unwrap()
      .public_providers()[0]
      .service_pubkey,
    CAROL
  );
  assert_eq!(direct.last().unwrap(), ["wss://private.test/"]);
  assert_eq!(blossom.last().unwrap()[0].as_str(), "https://blossom.test/");
  let repositories = snapshot(user.git_repositories());
  assert_eq!(repositories.len(), 1);
  assert_eq!(repositories[0].identifier(), "applesauce");
  store.add(event(19, 10030, &[])).unwrap();
  assert!(favorites.last().unwrap().pack_pointers().is_empty());
}
