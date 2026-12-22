use super::*;
use crate::{
  helpers::ProfilePointer,
  models::{Mailboxes, contacts_model},
  rx::switch_map,
};
use url::Url;

macro_rules! user_lists {
  ($($method:ident : $cast:ident = $kind:expr),+ $(,)?) => {
    $(pub fn $method(&self) -> Rx<Option<$cast>> {
      self.reference(stringify!($method), |store| cast_event_stream(self.list($kind), store))
    })+
  };
}

impl User {
  pub fn reports(&self) -> Rx<Vec<Report>> {
    self.reference("reports", |store| {
      let target = m::tagged(&[h::REPORT_KIND], "p", self.pubkey());
      cast_timeline_stream(store.timeline(&[target]), store)
    })
  }

  pub fn reports_sent(&self) -> Rx<Vec<Report>> {
    self.reference("reports_sent", |_| {
      self.cast_timeline(&[m::authored(&[h::REPORT_KIND], self.pubkey())])
    })
  }

  pub fn profile(&self) -> Rx<Option<Profile>> {
    self.reference("profile", |store| {
      cast_event_stream(self.replaceable(0, None), store)
    })
  }

  pub fn contacts(&self) -> Rx<Vec<User>> {
    self.reference("contacts", |store| {
      let query = store.clone();
      let store = store.clone();
      let pubkey = self.pubkey().to_owned();
      switch_map(self.outboxes(), move |relays| {
        contacts_model(
          &query,
          ProfilePointer {
            pubkey: pubkey.clone(),
            relays: relays.unwrap_or_default(),
          },
        )
      })
      .map(move |entries| {
        entries
          .into_iter()
          .filter_map(|pointer| cast_user(pointer, &store).ok())
          .collect()
      })
      .into_cloneable_boxed()
    })
  }

  pub fn mailboxes(&self) -> Rx<Option<Mailboxes>> {
    self.reference("mailboxes", |store| store.mailboxes(self.pubkey()))
  }

  pub fn outboxes(&self) -> Rx<Option<Vec<String>>> {
    self.reference("outboxes", |_| {
      self
        .mailboxes()
        .map(|boxes| boxes.map(|m| m.outboxes))
        .into_cloneable_boxed()
    })
  }

  pub fn inboxes(&self) -> Rx<Option<Vec<String>>> {
    self.reference("inboxes", |_| {
      self
        .mailboxes()
        .map(|boxes| boxes.map(|m| m.inboxes))
        .into_cloneable_boxed()
    })
  }

  fn list(&self, kind: u64) -> Rx<Option<Event>> {
    let store = self.store.clone();
    let pubkey = self.pubkey().to_owned();
    switch_map(self.outboxes(), move |relays| {
      store.addressable(&AddressPointer {
        kind,
        pubkey: pubkey.clone(),
        identifier: String::new(),
        relays: relays.unwrap_or_default(),
      })
    })
  }

  user_lists! {
    mutes: Mutes = 10000,
    bookmarks: BookmarksList = 10003,
    favorite_relays: FavoriteRelays = h::FAVORITE_RELAYS_KIND,
    favorite_emojis: FavoriteEmojis = h::FAVORITE_EMOJI_PACKS_KIND,
    git_authors: GitAuthors = h::GIT_AUTHORS_KIND,
    favorite_git_repos: FavoriteGitRepos = h::FAVORITE_GIT_REPOS_KIND,
    identities: ExternalIdentities = h::EXTERNAL_IDENTITIES_KIND,
    grasp_servers: GitGraspList = h::GIT_GRASP_LIST_KIND,
    search_relays: SearchRelays = 10007,
    lookup_relay_list: LookupRelayList = h::LOOKUP_RELAY_LIST_KIND,
    blocked_relays: BlockedRelays = 10006,
    groups: GroupsList = h::GROUPS_LIST_KIND,
    trusted_providers: TrustedProviderList = h::TRUSTED_PROVIDER_LIST_KIND,
  }

  pub fn git_repositories(&self) -> Rx<Vec<GitRepository>> {
    self.reference("git_repositories", |_| {
      self.cast_timeline(&[m::authored(&[h::GIT_REPOSITORY_KIND], self.pubkey())])
    })
  }

  pub fn direct_message_relays(&self) -> Rx<Option<Vec<String>>> {
    self.reference("direct_message_relays", |_| {
      self
        .list(10050)
        .map(|event| event.map(|e| h::get_relays_from_list(&e, h::ReadListTags::Public)))
        .into_cloneable_boxed()
    })
  }

  pub fn blossom_servers(&self) -> Rx<Option<Vec<Url>>> {
    self.reference("blossom_servers", |_| {
      self
        .list(h::BLOSSOM_SERVER_LIST_KIND)
        .map(|event| event.as_ref().map(h::get_blossom_servers_from_list))
        .into_cloneable_boxed()
    })
  }
}
