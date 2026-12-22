use super::*;
use crate::{
  common::helpers::{BookmarkPointer, ReadListTags},
  helpers::{
    CachedEvent, ContentError, EVENT_STORE_SYMBOL, ProfilePointer, add_relay_hints_to_pointer,
    has_hidden_tags, is_hidden_tags_unlocked, merge_cached_event, notify_event_update,
    remove_cached_value, unlock_hidden_tags,
  },
  rx::{BehaviorSubject, Observer, combine_latest, defined, merge, switch_map},
  signers::Signer,
};
use std::collections::HashSet;

// A cast may be created from an event that hasn't been inserted into a store.
// Keep decrypted metadata local in that case, and never insert an event just
// because a caller read or unlocked it.
#[derive(Clone)]
pub struct ListCast(EventCast, BehaviorSubject<CachedEvent>);

impl PartialEq for ListCast {
  fn eq(&self, other: &Self) -> bool {
    self.0 == other.0
  }
}
impl Eq for ListCast {}

impl std::fmt::Debug for ListCast {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    self.0.fmt(f)
  }
}

impl std::ops::Deref for ListCast {
  type Target = EventCast;
  fn deref(&self) -> &Self::Target {
    &self.0
  }
}

impl Cast for ListCast {
  fn new(event: Event, store: &EventStore) -> Result<Self, CastError> {
    let local = BehaviorSubject::shared(CachedEvent::from(event.clone()));
    Ok(Self(EventCast::new(event, store), local))
  }
  fn base_mut(&mut self) -> &mut EventCast {
    &mut self.0
  }
}

impl ListCast {
  pub(super) fn cached(&self) -> CachedEvent {
    self
      .store
      .get_cached_event(self.id())
      .filter(|value| **value == self.event)
      .unwrap_or_else(|| self.1.value())
  }

  pub(super) fn changes(&self) -> Rx<CachedEvent> {
    self.reference("list_changes", |store| {
      let store = store.clone();
      let updates = store.updates();
      let event = self.event.clone();
      let local = self
        .1
        .clone()
        .map({
          let store = store.clone();
          move |value| {
            store
              .get_cached_event(&value.id)
              .filter(|stored| **stored == *value)
              .unwrap_or(value)
          }
        })
        .into_cloneable_boxed();
      let changed = updates
        .filter_map(move |value| {
          if value == event {
            store.get_cached_event(&value.id)
          } else {
            None
          }
        })
        .into_cloneable_boxed();
      merge(vec![changed, local])
    })
  }

  pub(super) async fn decrypt(&self, signer: &dyn Signer) -> Result<CachedEvent, ContentError> {
    let mut cached = self.cached();
    if is_hidden_tags_unlocked(&cached) {
      return Ok(cached);
    }
    // The signer may take long enough for the event to arrive or acquire
    // more relay hints. Validate the plaintext locally, then update the
    // current copy only if its wire fields still match.
    remove_cached_value(&mut cached, EVENT_STORE_SYMBOL);
    unlock_hidden_tags(&mut cached, signer).await?;
    if let Some(mut current) = self
      .store
      .get_cached_event(self.id())
      .filter(|value| **value == self.event)
    {
      if merge_cached_event(&mut current, &cached) {
        notify_event_update(&current);
      }
      Ok(current)
    } else {
      let _ = self.1.clone().on_next(cached.clone());
      Ok(cached)
    }
  }
}

macro_rules! hidden_list {
  () => {
    pub fn has_hidden(&self) -> bool {
      has_hidden_tags(&self.event)
    }
    pub fn unlocked(&self) -> bool {
      is_hidden_tags_unlocked(&self.cached())
    }
  };
}

pub(super) fn cast_sequence<C: Cast>(
  store: &EventStore,
  pointers: impl IntoIterator<Item = EventLookup>,
  empty: bool,
) -> Rx<Vec<C>> {
  let sources: Vec<_> = pointers
    .into_iter()
    .map(|p| store.event_by_pointer(p))
    .collect();
  if empty && sources.is_empty() {
    return of(Vec::new());
  }
  let events = combine_latest(sources)
    .map(|items| items.into_iter().flatten().collect())
    .into_cloneable_boxed();
  cast_timeline_stream(events, store)
}

fn note_pointer(bookmark: BookmarkPointer) -> Option<EventPointer> {
  if let BookmarkPointer::Event(p) = bookmark {
    Some(p)
  } else {
    None
  }
}

fn article_pointer(bookmark: BookmarkPointer) -> Option<AddressPointer> {
  if let BookmarkPointer::Address(p) = bookmark {
    Some(p)
  } else {
    None
  }
}

fn hidden_sequence<T, C>(
  store: &EventStore,
  source: Rx<Option<T>>,
  pointers: fn(T) -> Vec<EventLookup>,
) -> Rx<Option<Vec<C>>>
where
  T: Send + 'static,
  C: Cast,
{
  let store = store.clone();
  switch_map(source, move |entries| match entries {
    None => of(None),
    Some(entries) => cast_sequence(&store, pointers(entries), true)
      .map(Some)
      .into_cloneable_boxed(),
  })
}

macro_rules! bookmarks {
  ($name:ident, $validate:path) => {
    event_cast!($name, ListCast, $validate);

    impl $name {
      hidden_list!();
      fields! { bookmarks: Vec<BookmarkPointer> = h::get_bookmarks }

      pub fn articles(&self) -> Vec<AddressPointer> {
        self
          .bookmarks()
          .into_iter()
          .filter_map(article_pointer)
          .collect()
      }

      pub fn notes(&self) -> Vec<EventPointer> {
        self
          .bookmarks()
          .into_iter()
          .filter_map(note_pointer)
          .collect()
      }

      pub fn notes_stream(&self) -> Rx<Vec<Note>> {
        self.reference("notes", |store| {
          cast_sequence(
            store,
            self.notes().into_iter().map(EventLookup::Event),
            false,
          )
        })
      }

      pub fn articles_stream(&self) -> Rx<Vec<Article>> {
        self.reference("articles", |store| {
          cast_sequence(
            store,
            self.articles().into_iter().map(EventLookup::Address),
            false,
          )
        })
      }

      pub fn hidden(&self) -> Option<Vec<BookmarkPointer>> {
        h::get_hidden_bookmarks(&self.cached())
      }

      pub fn hidden_stream(&self) -> Rx<Option<Vec<BookmarkPointer>>> {
        self.reference("hidden", |_| {
          self
            .changes()
            .map(|e| h::get_hidden_bookmarks(&e))
            .into_cloneable_boxed()
        })
      }

      pub fn hidden_notes(&self) -> Rx<Option<Vec<Note>>> {
        self.reference("hidden_notes", |store| {
          hidden_sequence(store, self.hidden_stream(), |items| {
            items
              .into_iter()
              .filter_map(note_pointer)
              .map(EventLookup::Event)
              .collect()
          })
        })
      }

      pub fn hidden_articles(&self) -> Rx<Option<Vec<Article>>> {
        self.reference("hidden_articles", |store| {
          hidden_sequence(store, self.hidden_stream(), |items| {
            items
              .into_iter()
              .filter_map(article_pointer)
              .map(EventLookup::Address)
              .collect()
          })
        })
      }

      pub async fn unlock(
        &self,
        signer: &dyn Signer,
      ) -> Result<Vec<BookmarkPointer>, ContentError> {
        h::get_hidden_bookmarks(&self.decrypt(signer).await?).ok_or(ContentError::Malformed)
      }
    }
  };
}

bookmarks!(BookmarksList, h::is_valid_bookmark_list);
bookmarks!(BookmarksSet, h::is_valid_bookmark_set);

macro_rules! relay_list {
  ($name:ident, $validate:path) => {
    event_cast!($name, ListCast, $validate);
    impl $name {
      hidden_list!();
      pub fn relays(&self) -> Vec<String> {
        h::get_relays_from_list(&self.event, ReadListTags::Public)
      }
      pub fn hidden(&self) -> Vec<String> {
        h::get_relays_from_list(&self.cached(), ReadListTags::Hidden)
      }
      pub fn hidden_stream(&self) -> Rx<Vec<String>> {
        self.reference("hidden", |_| {
          self
            .changes()
            .map(|event| h::get_relays_from_list(&event, ReadListTags::Hidden))
            .into_cloneable_boxed()
        })
      }
      pub async fn unlock(&self, signer: &dyn Signer) -> Result<Vec<String>, ContentError> {
        Ok(h::get_relays_from_list(
          &self.decrypt(signer).await?,
          ReadListTags::Hidden,
        ))
      }
    }
  };
}

relay_list!(FavoriteRelays, h::is_valid_favorite_relays_list);
relay_list!(SearchRelays, h::is_valid_search_relays_list);
relay_list!(BlockedRelays, h::is_valid_blocked_relays_list);
relay_list!(LookupRelayList, h::is_valid_lookup_relay_list);

event_cast!(Mutes, ListCast, h::is_valid_mute_list);
event_cast!(GroupsList, ListCast, |event: &Event| event.kind
  == h::GROUPS_LIST_KIND);
event_cast!(FavoriteEmojis, ListCast, h::is_valid_favorite_emoji_packs);
event_cast!(GitAuthors, ListCast, h::is_valid_git_authors_list);
event_cast!(
  FavoriteGitRepos,
  ListCast,
  h::is_valid_favorite_git_repos_list
);

impl Mutes {
  hidden_list!();
  fields! { mutes: h::MutedThings = h::get_public_muted_things }

  pub fn hashtags(&self) -> HashSet<String> {
    self.mutes().hashtags
  }
  pub fn words(&self) -> HashSet<String> {
    self.mutes().words
  }
  pub fn pubkeys(&self) -> HashSet<String> {
    self.mutes().pubkeys
  }
  pub fn threads(&self) -> HashSet<String> {
    self.mutes().threads
  }

  pub fn hidden(&self) -> Option<h::MutedThings> {
    h::get_hidden_muted_things(&self.cached())
  }

  pub fn hidden_stream(&self) -> Rx<h::MutedThings> {
    self.reference("hidden", |_| {
      defined(
        self
          .changes()
          .map(|e| h::get_hidden_muted_things(&e))
          .into_cloneable_boxed(),
      )
    })
  }

  pub async fn unlock(&self, signer: &dyn Signer) -> Result<h::MutedThings, ContentError> {
    h::get_hidden_muted_things(&self.decrypt(signer).await?).ok_or(ContentError::Malformed)
  }
}

impl GroupsList {
  hidden_list!();
  fields! { groups: Vec<h::GroupPointer> = h::get_public_groups }
  pub fn hidden(&self) -> Option<Vec<h::GroupPointer>> {
    h::get_hidden_groups(&self.cached())
  }
  pub fn hidden_stream(&self) -> Rx<Option<Vec<h::GroupPointer>>> {
    self.reference("hidden", |_| {
      self
        .changes()
        .map(|e| h::get_hidden_groups(&e))
        .into_cloneable_boxed()
    })
  }
  pub async fn unlock(&self, signer: &dyn Signer) -> Result<Vec<h::GroupPointer>, ContentError> {
    h::get_hidden_groups(&self.decrypt(signer).await?).ok_or(ContentError::Malformed)
  }
}

#[derive(Clone, Debug, PartialEq)]
pub struct HiddenFavoriteEmojiPacks {
  pub emojis: Vec<h::Emoji>,
  pub pack_pointers: Vec<AddressPointer>,
}

fn hidden_emojis(event: &CachedEvent) -> Option<HiddenFavoriteEmojiPacks> {
  h::get_hidden_favorite_emojis(event)
    .zip(h::get_hidden_favorite_emoji_pack_pointers(event))
    .map(|(emojis, pack_pointers)| HiddenFavoriteEmojiPacks {
      emojis,
      pack_pointers,
    })
}

impl FavoriteEmojis {
  hidden_list!();
  pub fn emojis(&self) -> Vec<h::Emoji> {
    h::get_favorite_emojis(&self.event, ReadListTags::Public)
  }

  pub fn pack_pointers(&self) -> Vec<AddressPointer> {
    h::get_favorite_emoji_pack_pointers(&self.event, ReadListTags::Public)
  }

  pub fn hidden_emojis(&self) -> Option<Vec<h::Emoji>> {
    h::get_hidden_favorite_emojis(&self.cached())
  }
  pub fn hidden_pack_pointers(&self) -> Option<Vec<AddressPointer>> {
    h::get_hidden_favorite_emoji_pack_pointers(&self.cached())
  }

  pub fn hidden_stream(&self) -> Rx<Option<HiddenFavoriteEmojiPacks>> {
    self.reference("hidden", |_| {
      self
        .changes()
        .map(|e| hidden_emojis(&e))
        .into_cloneable_boxed()
    })
  }

  pub fn packs(&self) -> Rx<Vec<EmojiPack>> {
    self.reference("packs", |store| {
      cast_sequence(
        store,
        self.pack_pointers().into_iter().map(EventLookup::Address),
        true,
      )
    })
  }

  pub fn hidden_packs(&self) -> Rx<Option<Vec<EmojiPack>>> {
    self.reference("hidden_packs", |store| {
      hidden_sequence(store, self.hidden_stream(), |hidden| {
        hidden
          .pack_pointers
          .into_iter()
          .map(EventLookup::Address)
          .collect()
      })
    })
  }

  pub async fn unlock(
    &self,
    signer: &dyn Signer,
  ) -> Result<HiddenFavoriteEmojiPacks, ContentError> {
    hidden_emojis(&self.decrypt(signer).await?).ok_or(ContentError::Malformed)
  }
}

impl GitAuthors {
  hidden_list!();
  pub fn authors(&self) -> Vec<ProfilePointer> {
    h::get_git_authors(&self.event, ReadListTags::Public)
  }

  pub fn pubkeys(&self) -> Vec<String> {
    self.authors().into_iter().map(|a| a.pubkey).collect()
  }

  pub fn hidden(&self) -> Vec<ProfilePointer> {
    h::get_git_authors(&self.cached(), ReadListTags::Hidden)
  }

  pub fn hidden_stream(&self) -> Rx<Vec<ProfilePointer>> {
    self.reference("hidden", |_| {
      self
        .changes()
        .map(|e| h::get_git_authors(&e, ReadListTags::Hidden))
        .into_cloneable_boxed()
    })
  }

  pub async fn unlock(&self, signer: &dyn Signer) -> Result<Vec<ProfilePointer>, ContentError> {
    Ok(h::get_git_authors(
      &self.decrypt(signer).await?,
      ReadListTags::Hidden,
    ))
  }
}

impl FavoriteGitRepos {
  hidden_list!();
  pub fn repository_pointers(&self) -> Vec<AddressPointer> {
    h::get_favorite_git_repos_pointers(&self.event, ReadListTags::Public)
  }

  fn resolve_repositories(
    &self,
    pointers: Rx<Vec<AddressPointer>>,
  ) -> Rx<Vec<Option<GitRepository>>> {
    let store = self.store.clone();
    let input = store
      .mailboxes(&self.event.pubkey)
      .combine_latest(pointers)
      .into_cloneable_boxed();
    switch_map(input, move |(mailboxes, pointers)| {
      combine_latest(pointers.into_iter().map(|pointer| {
        let hinted = match &mailboxes {
          Some(m) => add_relay_hints_to_pointer(&pointer, &m.outboxes),
          None => pointer,
        };
        address_cast(&store, Some(hinted))
      }))
    })
  }

  pub fn repositories(&self) -> Rx<Vec<Option<GitRepository>>> {
    self.reference("repositories", |_| {
      self.resolve_repositories(of(self.repository_pointers()))
    })
  }

  pub fn hidden(&self) -> Vec<AddressPointer> {
    h::get_favorite_git_repos_pointers(&self.cached(), ReadListTags::Hidden)
  }

  pub fn hidden_pointers(&self) -> Rx<Vec<AddressPointer>> {
    self.reference("hidden_pointers", |_| {
      self
        .changes()
        .map(|e| h::get_favorite_git_repos_pointers(&e, ReadListTags::Hidden))
        .into_cloneable_boxed()
    })
  }

  pub fn hidden_repositories(&self) -> Rx<Vec<Option<GitRepository>>> {
    self.reference("hidden_repositories", |_| {
      self.resolve_repositories(self.hidden_pointers())
    })
  }

  pub async fn unlock(&self, signer: &dyn Signer) -> Result<Vec<AddressPointer>, ContentError> {
    Ok(h::get_favorite_git_repos_pointers(
      &self.decrypt(signer).await?,
      ReadListTags::Hidden,
    ))
  }
}
