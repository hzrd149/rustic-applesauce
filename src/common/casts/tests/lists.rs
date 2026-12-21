use super::*;
use crate::helpers::{
  CachedEvent, ContentError, EncryptionRegistry, lock_hidden_tags, set_hidden_tags_cache,
};

#[tokio::test]
async fn malformed_ciphertext_never_unlocks_lists_or_exposes_partial_private_entries() {
  let signer = PrivateKeySigner::from_bytes(&[8; 32]).unwrap();
  let pk = signer.get_public_key().await.unwrap();
  let store = seeded(&[]);
  macro_rules! rejects {
    ($($cast:ident = $kind:literal),+ $(,)?) => {$({
      let wire = text(by(event($kind, $kind, &[&["d", "profile"]]), &pk), "broken");
      let cast = $cast::new(wire, &store).unwrap();
      assert!(cast.unlock(&signer).await.is_err(), "{}", stringify!($cast));
      assert!(!cast.unlocked());
    })+};
  }
  rejects!(
    BookmarksList = 10003,
    BookmarksSet = 30003,
    GroupsList = 10009,
    FavoriteEmojis = 10030,
    GitAuthors = 10017,
    FavoriteGitRepos = 10018,
    NappletHandlers = 31129,
    TrustedProviderList = 10040,
  );
}

#[tokio::test]
async fn bookmark_list_and_set_maintain_hidden_state_and_resolve_valid_targets_in_order() {
  let note = event(1, 1, &[]);
  let article = text(
    event(2, 30023, &[&["d", "news"], &["title", "News"]]),
    "Article",
  );
  let unrelated = event(3, 7, &[]);
  let coordinate = format!("30023:{ALICE}:news");
  let store = seeded(&[&note, &article, &unrelated]);
  macro_rules! check {
    ($cast:ident, $kind:literal, $n:literal) => {{
      let (event, signer) = private_list(
        $n,
        $kind,
        &[
          &["d", "reading"],
          &["e", &note.id],
          &["e", &unrelated.id],
          &["e", BOB],
          &["a", &coordinate],
        ],
        &[&["e", &note.id], &["a", &coordinate]],
      )
      .await;
      store.add(event.clone()).unwrap();
      let view = $cast::new(event.clone(), &store).unwrap();
      assert_eq!(view.bookmarks().len(), 4);
      assert_eq!(view.notes().len(), 3);
      assert_eq!(view.articles()[0].identifier, "news");
      let notes = snapshot(view.notes_stream());
      assert_eq!(notes.len(), 1);
      assert_eq!(notes[0].event, note);
      assert_eq!(snapshot(view.articles_stream())[0].event, article);
      assert!(view.has_hidden());
      assert!(!view.unlocked());
      assert_eq!(view.hidden(), None);
      let changes = probe(view.hidden_stream());
      let hidden_notes = probe(view.hidden_notes());
      let hidden_articles = probe(view.hidden_articles());
      assert_eq!(changes.last(), None);
      assert_eq!(hidden_notes.last(), None);
      assert_eq!(hidden_articles.last(), None);
      let decrypted = view.unlock(&signer).await.unwrap();
      assert!(view.unlocked());
      assert_eq!(view.hidden(), Some(decrypted.clone()));
      assert_eq!(changes.last(), Some(decrypted));
      assert_eq!(hidden_notes.last().unwrap()[0].event, note);
      assert_eq!(hidden_articles.last().unwrap()[0].event, article);
      let mut cached = store.get_cached_event(&event.id).unwrap();
      set_hidden_tags_cache(&mut cached, vec![]).unwrap();
      assert_eq!(hidden_notes.last(), Some(vec![]));
      assert_eq!(hidden_articles.last(), Some(vec![]));
      lock_hidden_tags(&mut cached);
      assert_eq!(changes.last(), None);
      assert!(!view.unlocked());
    }};
  }
  check!(BookmarksList, 10003, 4);
  check!(BookmarksSet, 30003, 5);
}

#[tokio::test]
async fn relay_lists_normalize_urls_and_keep_public_and_hidden_entries_separate() {
  let store = seeded(&[]);
  macro_rules! check {
    ($cast:ident, $kind:literal, $n:literal, $default:literal) => {{
      let signer = PrivateKeySigner::from_bytes(&[8; 32]).unwrap();
      let pk = signer.get_public_key().await.unwrap();
      let hidden = r#"[["relay","wss://private.test"]]"#;
      let encrypted = match encryption_method($kind).unwrap_or(EncryptionMethod::Nip44) {
        EncryptionMethod::Nip44 => signer.nip44_encrypt(&pk, hidden).await,
        EncryptionMethod::Nip04 => signer.nip04_encrypt(&pk, hidden).await,
      }
      .unwrap();
      let wire = text(
        by(
          event(
            $n,
            $kind,
            &[
              &["relay", "wss://public.test"],
              &["relay", "wss://public.test/"],
            ],
          ),
          &pk,
        ),
        &encrypted,
      );
      let view = $cast::new(wire.clone(), &store).unwrap();
      assert_eq!(view.has_hidden(), $default);
      assert_eq!(view.relays(), ["wss://public.test/"]);
      assert_eq!(view.hidden(), Vec::<String>::new());
      assert!(!view.unlocked());
      let mut cached = CachedEvent::from(wire);
      if !$default {
        assert_eq!(view.unlock(&signer).await, Err(ContentError::Unsupported));
        let mut registry = EncryptionRegistry::default();
        registry.set_hidden_tags_encryption_method($kind, EncryptionMethod::Nip44);
        registry.apply(&mut cached);
      }
      store.add_cached(cached).unwrap();
      let updates = probe(view.hidden_stream());
      assert!(updates.last().is_empty());
      assert_eq!(view.unlock(&signer).await.unwrap(), ["wss://private.test/"]);
      assert_eq!(updates.last(), view.hidden());
      assert!(view.unlocked());
    }};
  }
  check!(FavoriteRelays, 10012, 1, false);
  check!(SearchRelays, 10007, 2, true);
  check!(BlockedRelays, 10006, 3, false);
  check!(LookupRelayList, 10086, 4, true);
}

#[tokio::test]
async fn detached_list_casts_keep_private_metadata_local_and_reject_wrong_signers() {
  let (mute, signer) = private_list(
    1,
    10000,
    &[
      &["p", BOB],
      &["e", ALICE],
      &["word", "noise"],
      &["t", "cats"],
    ],
    &[&["p", CAROL]],
  )
  .await;
  let store = seeded(&[]);
  let cast = cast_event::<Mutes>(mute.clone(), &store).unwrap();
  let same = cast_event::<Mutes>(mute.clone(), &store).unwrap();
  assert_eq!(cast, same);
  assert!(format!("{cast:?}").contains(&mute.id));
  assert!(cast.has_hidden());
  assert!(!cast.unlocked());
  assert!(cast.hidden().is_none());
  assert!(cast.pubkeys().contains(BOB));
  assert!(cast.hashtags().contains("cats"));
  assert!(cast.words().contains("noise"));
  assert!(cast.threads().contains(ALICE));
  assert_eq!(cast.mutes().threads.len(), 1);
  let private = probe(cast.hidden_stream());
  assert!(private.values().is_empty());
  let other = PrivateKeySigner::from_bytes(&[3; 32]).unwrap();
  assert!(cast.unlock(&other).await.is_err());
  assert!(private.values().is_empty());
  let hidden = cast.unlock(&signer).await.unwrap();
  assert_eq!(private.last(), hidden);
  assert!(hidden.pubkeys.contains(CAROL));
  assert!(same.unlocked());
  assert_eq!(same.hidden(), Some(hidden));
  assert!(!store.has_event(&mute.id));
  assert_eq!(snapshot(store.mutes(mute.pubkey.as_str())), None);
}

#[tokio::test]
async fn group_memberships_separate_public_and_private_relay_groups() {
  let (list, signer) = private_list(
    1,
    10009,
    &[&["group", "public", "wss://open.test", "Lobby"]],
    &[&["group", "private", "wss://hidden.test", "Team"]],
  )
  .await;
  let store = seeded(&[&list]);
  let view = GroupsList::new(list, &store).unwrap();
  assert!(view.has_hidden());
  assert!(!view.unlocked());
  assert_eq!(view.groups()[0].id, "public");
  assert_eq!(view.hidden(), None);
  let hidden = probe(view.hidden_stream());
  assert_eq!(hidden.last(), None);
  let groups = view.unlock(&signer).await.unwrap();
  assert_eq!(groups[0].name.as_deref(), Some("Team"));
  assert_eq!(groups[0].relay, "wss://hidden.test");
  assert!(view.unlocked());
  assert_eq!(hidden.last(), Some(groups));
  assert_eq!(hidden.last(), view.hidden());
}

#[tokio::test]
async fn favorite_emojis_resolve_pack_metadata_and_switch_hidden_packs_after_unlock() {
  let animal = event(
    1,
    30030,
    &[
      &["d", "animals"],
      &["title", "Animals"],
      &["description", "Animal emoji pack"],
      &["emoji", "cat", "https://cdn.example.com/cat.png"],
    ],
  );
  let greeting = event(2, 30030, &[&["d", "greetings"], &["title", "Greetings"]]);
  let public = format!("30030:{ALICE}:animals");
  let hidden = format!("30030:{ALICE}:greetings");
  let (list, signer) = private_list(
    3,
    10030,
    &[
      &["emoji", "cat", "https://cdn.example.com/cat.png", &public],
      &["a", &public],
    ],
    &[
      &["emoji", "wave", "https://cdn.example.com/wave.png", &hidden],
      &["a", &hidden],
    ],
  )
  .await;
  let store = seeded(&[&animal, &greeting, &list]);
  let pack = cast_event::<EmojiPack>(animal, &store).unwrap();
  assert_eq!(pack.identifier(), "animals");
  assert_eq!(pack.name(), Some("Animals"));
  assert_eq!(pack.title(), Some("Animals"));
  assert_eq!(pack.description(), Some("Animal emoji pack"));
  assert_eq!(pack.emojis()[0].shortcode, "cat");
  assert_eq!(pack.emojis()[0].url, "https://cdn.example.com/cat.png");
  let view = cast_event::<FavoriteEmojis>(list, &store).unwrap();
  assert_eq!(
    view.emojis()[0].address.as_ref().unwrap().identifier,
    "animals"
  );
  assert_eq!(view.pack_pointers().len(), 1);
  assert_eq!(view.pack_pointers()[0].kind, 30030);
  assert_eq!(snapshot(view.packs()), [pack]);
  assert!(view.has_hidden());
  assert!(!view.unlocked());
  assert_eq!(view.hidden_emojis(), None);
  assert_eq!(view.hidden_pack_pointers(), None);
  let private = probe(view.hidden_stream());
  let packs = probe(view.hidden_packs());
  assert_eq!(packs.last(), None);
  let unlocked = view.unlock(&signer).await.unwrap();
  assert_eq!(private.last(), Some(unlocked));
  assert!(view.unlocked());
  let emojis = view.hidden_emojis().unwrap();
  assert_eq!(emojis[0].shortcode, "wave");
  assert_eq!(emojis[0].url, "https://cdn.example.com/wave.png");
  assert_eq!(emojis[0].address.as_ref().unwrap().identifier, "greetings");
  assert_eq!(
    view.hidden_pack_pointers().unwrap()[0].identifier,
    "greetings"
  );
  assert_eq!(packs.last().unwrap()[0].event, greeting);
  assert!(
    snapshot(
      FavoriteEmojis::new(event(4, 10030, &[]), &store)
        .unwrap()
        .packs()
    )
    .is_empty()
  );
}

#[tokio::test]
async fn git_lists_resolve_private_repositories_and_serve_local_author_keys() {
  let (authors, signer) = private_list(1, 10017, &[&["p", ALICE]], &[&["p", BOB]]).await;
  let store = seeded(&[]);
  let cast = GitAuthors::new(authors, &store).unwrap();
  assert_eq!(cast.authors()[0].pubkey, ALICE);
  assert_eq!(cast.pubkeys(), [ALICE]);
  assert!(cast.has_hidden());
  assert!(!cast.unlocked());
  let changes = probe(cast.hidden_stream());
  assert!(changes.last().is_empty());
  let private = cast.unlock(&signer).await.unwrap();
  assert!(cast.unlocked());
  assert_eq!(changes.last(), private);
  assert_eq!(cast.hidden()[0].pubkey, BOB);
  let public_repo = event(2, 30617, &[&["d", "applesauce"]]);
  let private_repo = event(3, 30617, &[&["d", "hidden"]]);
  let (list, signer) = private_list(
    4,
    10018,
    &[
      &["a", &format!("30617:{ALICE}:applesauce")],
      &["a", &format!("30617:{ALICE}:missing")],
    ],
    &[&["a", &format!("30617:{ALICE}:hidden")]],
  )
  .await;
  let mailboxes = by(
    event(5, 10002, &[&["r", "wss://example.test", "write"]]),
    &list.pubkey,
  );
  let store = seeded(&[&public_repo, &private_repo, &list]);
  let cast = FavoriteGitRepos::new(list.clone(), &store).unwrap();
  assert_eq!(cast.repository_pointers()[0].identifier, "applesauce");
  let public = probe(cast.repositories());
  assert_eq!(public.last()[0].as_ref().unwrap().event, public_repo);
  assert_eq!(public.last()[1], None);
  store.add(mailboxes).unwrap();
  assert_eq!(public.last()[0].as_ref().unwrap().event, public_repo);
  assert!(cast.has_hidden());
  assert!(!cast.unlocked());
  let pointers = probe(cast.hidden_pointers());
  let repositories = probe(cast.hidden_repositories());
  assert!(pointers.last().is_empty());
  let mut cached = store.get_cached_event(&list.id).unwrap();
  crate::helpers::unlock_hidden_tags(&mut cached, &signer)
    .await
    .unwrap();
  assert_eq!(cast.hidden()[0].identifier, "hidden");
  assert_eq!(repositories.last()[0].as_ref().unwrap().event, private_repo);
  assert!(cast.unlocked());
  assert_eq!(pointers.last(), cast.hidden());
  assert_eq!(cast.unlock(&signer).await.unwrap(), cast.hidden());
}

#[tokio::test]
async fn lists_merge_decryption_with_concurrent_arrivals_without_discarding_relay_hints() {
  use crate::signers::SignerError;

  struct InsertingSigner {
    store: EventStore,
    wire: Event,
    unlock_first: bool,
  }

  #[async_trait::async_trait]
  impl Signer for InsertingSigner {
    fn supports_nip44(&self) -> bool {
      true
    }

    async fn get_public_key(&self) -> Result<String, SignerError> {
      Ok(self.wire.pubkey.clone())
    }

    async fn nip44_decrypt(&self, pubkey: &str, ciphertext: &str) -> Result<String, SignerError> {
      assert_eq!(pubkey, self.wire.pubkey);
      assert_eq!(ciphertext, self.wire.content);
      self
        .store
        .add_from(self.wire.clone(), "wss://origin.test/")
        .unwrap();
      if self.unlock_first {
        let mut current = self.store.get_cached_event(&self.wire.id).unwrap();
        set_hidden_tags_cache(&mut current, tags(&[&["p", CAROL]])).unwrap();
      }
      Ok(serde_json::to_string(&tags(&[&["p", BOB]])).unwrap())
    }
  }

  for (present, unlock_first) in [(false, false), (true, false), (true, true)] {
    let store = seeded(&[]);
    let wire = text(event(1, 10017, &[]), "ciphertext");
    if present {
      store.add_from(wire.clone(), "wss://prior.test/").unwrap();
    }
    let signer = InsertingSigner {
      store: store.clone(),
      wire: wire.clone(),
      unlock_first,
    };
    assert_eq!(signer.get_public_key().await.unwrap(), ALICE);
    let list = GitAuthors::new(wire.clone(), &store).unwrap();
    let hidden = probe(list.hidden_stream());
    assert!(hidden.last().is_empty());
    let authors = list.unlock(&signer).await.unwrap();
    assert_eq!(authors[0].pubkey, if unlock_first { CAROL } else { BOB });
    assert_eq!(authors, hidden.last());
    assert_eq!(
      hidden
        .values()
        .into_iter()
        .filter(|v| !v.is_empty())
        .count(),
      1
    );
    let seen = store.get_seen_relays(&wire.id);
    assert!(seen.iter().any(|relay| relay == "wss://origin.test/"));
    assert_eq!(
      seen.iter().any(|relay| relay == "wss://prior.test/"),
      present
    );
  }
}
