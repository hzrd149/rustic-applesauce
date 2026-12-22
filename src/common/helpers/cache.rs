use super::*;
use crate::helpers::{
  AddressPointer, CachedEvent, ContentError, EventPointer, ProfilePointer, get_cached_value,
  is_hidden_tags_unlocked, set_cached_value,
};
use std::collections::HashMap;
use std::sync::Arc;

// Plain Event getters stay allocation-free when they return wire fields.
// A CachedEvent can additionally retain immutable derived objects until the
// underlying plaintext is changed or locked.
macro_rules! cached {
  (vec, $name:ident,$key:expr,$ty:ty) => {
    pub fn $name(&mut self) -> &[$ty] {
      self.memo($key, |event| $name(event))
    }
  };
  (opt, $name:ident,$key:expr,$ty:ty) => {
    pub fn $name(&mut self) -> Option<&$ty> {
      self.memo($key, |event| $name(event)).as_ref()
    }
  };
  (optional_vec, $name:ident,$key:expr,$ty:ty) => {
    pub fn $name(&mut self) -> Option<&[$ty]> {
      self.memo($key, |event| $name(event)).as_deref()
    }
  };
  (value, $name:ident,$key:expr,$ty:ty) => {
    pub fn $name(&mut self) -> &$ty {
      self.memo($key, |event| $name(event))
    }
  };
}

impl CachedEvent {
  pub fn get_calendar_event_geohash(&mut self) -> Option<&str> {
    self
      .memo(CALENDAR_EVENT_GEOHASH_SYMBOL, |e| {
        get_calendar_event_geohash(e).map(str::to_owned)
      })
      .as_deref()
  }
  cached!(
    vec,
    get_recommended_handlers,
    "app-recommendation-handlers",
    RecommendedHandler
  );
  cached!(
    opt,
    get_file_message_metadata,
    "file-message-metadata",
    FileMetadataFields
  );
  cached!(
    vec,
    get_message_attachments,
    "message-attachments",
    FileMetadataFields
  );
  cached!(
    opt,
    get_handler_latest_pointer,
    "app-handler-latest",
    AddressPointer
  );
  cached!(
    opt,
    get_handler_next_pointer,
    "app-handler-next",
    AddressPointer
  );
  cached!(vec, get_handler_supported_kinds, "app-handler-kinds", u64);
  cached!(vec, get_nsite_files, "nsite-files", NsiteFile);
  cached!(vec, get_nsite_servers, "nsite-servers", String);
  cached!(vec, get_nsite_app_pointers, "nsite-apps", AddressPointer);
  cached!(
    value,
    get_computed_nsite_aggregate_hash,
    "nsite-aggregate-hash",
    String
  );
  cached!(vec, get_napplet_archetypes, "napplet-archetypes", String);
  cached!(vec, get_napplet_intents, "napplet-intents", NappletIntent);
  cached!(
    vec,
    get_napplet_required_domains,
    "napplet-required-domains",
    String
  );
  cached!(
    vec,
    get_napplet_optional_domains,
    "napplet-optional-domains",
    String
  );
  cached!(vec, get_napplet_servers, "napplet-servers", String);
  cached!(opt, get_group_metadata, "group-metadata", GroupMetadata);
  cached!(optional_vec, get_group_admins, "group-admins", GroupAdmin);
  cached!(optional_vec, get_group_members, "group-members", String);
  cached!(optional_vec, get_group_roles, "group-roles", GroupRole);
  cached!(
    opt,
    get_group_join_request_info,
    "join-request",
    GroupJoinRequestInfo
  );
  cached!(
    opt,
    get_group_leave_request_info,
    "leave-request",
    GroupLeaveRequestInfo
  );
  cached!(opt, get_group_put_user_info, "put-user", GroupPutUserInfo);
  cached!(
    opt,
    get_group_remove_user_info,
    "remove-user",
    GroupRemoveUserInfo
  );
  cached!(
    opt,
    get_group_edit_metadata_info,
    "edit-metadata",
    GroupEditMetadataInfo
  );
  cached!(
    opt,
    get_group_delete_event_info,
    "delete-event",
    GroupDeleteEventInfo
  );
  cached!(
    opt,
    get_group_create_group_info,
    "create-group",
    GroupCreateGroupInfo
  );
  cached!(
    opt,
    get_group_delete_group_info,
    "delete-group",
    GroupDeleteGroupInfo
  );
  cached!(
    opt,
    get_group_create_invite_info,
    "create-invite",
    GroupCreateInviteInfo
  );
  cached!(vec, get_bookmarks, BOOKMARK_PUBLIC_SYMBOL, BookmarkPointer);
  cached!(
    vec,
    get_calendar_event_hashtags,
    CALENDAR_EVENT_HASHTAGS_SYMBOL,
    String
  );
  cached!(
    vec,
    get_calendar_event_locations,
    CALENDAR_EVENT_LOCATIONS_SYMBOL,
    String
  );
  cached!(
    vec,
    get_calendar_event_participants,
    CALENDAR_EVENT_PARTICIPANTS_SYMBOL,
    CalendarEventParticipant
  );
  cached!(
    vec,
    get_calendar_event_references,
    CALENDAR_EVENT_REFERENCES_SYMBOL,
    String
  );
  cached!(
    opt,
    get_comment_reply_pointer,
    COMMENT_REPLY_POINTER_SYMBOL,
    CommentPointer
  );
  cached!(
    opt,
    get_comment_root_pointer,
    COMMENT_ROOT_POINTER_SYMBOL,
    CommentPointer
  );
  cached!(
    vec,
    get_external_identities,
    EXTERNAL_IDENTITIES_SYMBOL,
    ExternalIdentity
  );
  cached!(
    vec,
    get_media_attachments,
    MEDIA_ATTACHMENTS_SYMBOL,
    MediaAttachment
  );
  cached!(vec, get_git_grasp_servers, GIT_GRASP_SERVERS_SYMBOL, String);
  cached!(vec, get_git_issue_labels, GIT_ISSUE_LABELS_SYMBOL, String);
  cached!(vec, get_git_patch_labels, GIT_PATCH_LABELS_SYMBOL, String);
  cached!(opt, get_git_patch_subject, GIT_PATCH_SUBJECT_SYMBOL, String);
  cached!(
    vec,
    get_git_pull_request_clone_urls,
    GIT_PULL_REQUEST_CLONE_URLS_SYMBOL,
    String
  );
  cached!(
    vec,
    get_git_pull_request_labels,
    GIT_PULL_REQUEST_LABELS_SYMBOL,
    String
  );
  cached!(
    vec,
    get_git_repository_clone_urls,
    GIT_REPOSITORY_CLONE_URLS_SYMBOL,
    String
  );
  cached!(
    vec,
    get_git_repository_hashtags,
    GIT_REPOSITORY_HASHTAGS_SYMBOL,
    String
  );
  cached!(
    vec,
    get_git_repository_maintainers,
    GIT_REPOSITORY_MAINTAINERS_SYMBOL,
    String
  );
  cached!(
    opt,
    get_git_repository_reference,
    GIT_REPOSITORY_REFERENCE_SYMBOL,
    AddressPointer
  );
  cached!(
    vec,
    get_git_repository_relays,
    GIT_REPOSITORY_RELAYS_SYMBOL,
    String
  );
  cached!(
    opt,
    get_git_repository_upstream,
    GIT_REPOSITORY_UPSTREAM_SYMBOL,
    AddressPointer
  );
  cached!(
    vec,
    get_git_repository_web_urls,
    GIT_REPOSITORY_WEB_URLS_SYMBOL,
    String
  );
  cached!(vec, get_public_groups, GROUPS_PUBLIC_SYMBOL, GroupPointer);
  cached!(
    value,
    get_public_muted_things,
    MUTE_PUBLIC_SYMBOL,
    MutedThings
  );
  cached!(
    value,
    get_public_napplet_handlers,
    NAPPLET_HANDLERS_PUBLIC_SYMBOL,
    NappletHandlerEntries
  );
  cached!(
    opt,
    parse_nostr_web_token_claims,
    NOSTR_WEB_TOKEN_CLAIMS_SYMBOL,
    NostrWebTokenClaims
  );
  cached!(vec, get_poll_options, POLL_OPTIONS_SYMBOL, PollOption);
  cached!(
    opt,
    get_reaction_address_pointer,
    REACTION_ADDRESS_POINTER_SYMBOL,
    AddressPointer
  );
  cached!(
    opt,
    get_reaction_event_pointer,
    REACTION_EVENT_POINTER_SYMBOL,
    EventPointer
  );
  cached!(opt, get_reported, PARSED_REPORT_SYMBOL, Reported);
  cached!(
    value,
    get_nip10_references,
    NIP10_THREAD_REFS_SYMBOL,
    ThreadReferences
  );
  cached!(
    vec,
    get_public_providers,
    TRUSTED_PROVIDERS_PUBLIC_SYMBOL,
    TrustedProvider
  );
  cached!(
    opt,
    get_user_status_pointer,
    USER_STATUS_POINTER_SYMBOL,
    UserStatusPointer
  );
}

type Scoped<T> = HashMap<ReadListTags, Arc<[T]>>;
fn scoped<T: Send + Sync + 'static>(
  event: &mut CachedEvent,
  key: &'static str,
  scope: ReadListTags,
  compute: impl FnOnce(&CachedEvent, ReadListTags) -> Vec<T>,
) -> Arc<[T]> {
  // Never memoize an absent private view. It can become available through
  // a different helper that unlocks the underlying list.
  if scope != ReadListTags::Public && !is_hidden_tags_unlocked(event) {
    return compute(event, scope).into();
  }
  let existing = get_cached_value::<Scoped<T>>(event, key);
  if let Some(view) = existing.and_then(|table| table.get(&scope)) {
    return view.clone();
  }
  let mut table = existing.cloned().unwrap_or_default();
  let view: Arc<[T]> = compute(event, scope).into();
  table.insert(scope, view.clone());
  set_cached_value(event, key, table);
  view
}
impl CachedEvent {
  pub fn get_address_pointers_from_list(&mut self, scope: ReadListTags) -> Arc<[AddressPointer]> {
    scoped(
      self,
      LIST_ADDRESS_POINTERS_SYMBOL,
      scope,
      get_address_pointers_from_list,
    )
  }
  pub fn get_event_pointers_from_list(&mut self, scope: ReadListTags) -> Arc<[EventPointer]> {
    scoped(
      self,
      LIST_EVENT_POINTERS_SYMBOL,
      scope,
      get_event_pointers_from_list,
    )
  }
  pub fn get_profile_pointers_from_list(&mut self, scope: ReadListTags) -> Arc<[ProfilePointer]> {
    scoped(
      self,
      LIST_PROFILE_POINTERS_SYMBOL,
      scope,
      get_profile_pointers_from_list,
    )
  }
  pub fn get_relays_from_list(&mut self, scope: ReadListTags) -> Arc<[String]> {
    scoped(self, LIST_RELAYS_SYMBOL, scope, get_relays_from_list)
  }
}

// Borrowing the unlocked projection also prevents relocking this snapshot
// while a caller is using its derived private data.
macro_rules! hidden_view {
  ($view:ident,$field:ident,$ty:ty,$name:ident,$predicate:ident,$key:ident) => {
    pub struct $view<'a> {
      pub event: &'a CachedEvent,
      pub $field: &'a $ty,
    }

    impl CachedEvent {
      pub fn $predicate(&mut self) -> bool {
        self.$name().is_some()
      }
      pub fn $name(&mut self) -> Option<&$ty> {
        if !is_hidden_tags_unlocked(self) {
          return None;
        }
        Some(self.memo($key, |e| $name(e).expect("hidden tags present")))
      }
    }

    impl<'a> TryFrom<&'a mut CachedEvent> for $view<'a> {
      type Error = ContentError;
      fn try_from(event: &'a mut CachedEvent) -> Result<Self, Self::Error> {
        event.$name().ok_or(ContentError::Malformed)?;
        Ok(Self {
          event,
          $field: get_cached_value(event, $key).expect("memoized projection"),
        })
      }
    }
  };
}
hidden_view!(
  UnlockedBookmarks,
  bookmarks,
  Vec<BookmarkPointer>,
  get_hidden_bookmarks,
  is_hidden_bookmarks_unlocked,
  BOOKMARK_HIDDEN_SYMBOL
);
hidden_view!(
  UnlockedGroups,
  groups,
  Vec<GroupPointer>,
  get_hidden_groups,
  is_hidden_groups_unlocked,
  GROUPS_HIDDEN_SYMBOL
);
hidden_view!(
  UnlockedMutes,
  mutes,
  MutedThings,
  get_hidden_muted_things,
  is_hidden_mutes_unlocked,
  MUTE_HIDDEN_SYMBOL
);
hidden_view!(
  UnlockedNappletHandlers,
  handlers,
  NappletHandlerEntries,
  get_hidden_napplet_handlers,
  is_hidden_napplet_handlers_unlocked,
  NAPPLET_HANDLERS_HIDDEN_SYMBOL
);
hidden_view!(
  UnlockedTrustedProviderList,
  providers,
  Vec<TrustedProvider>,
  get_hidden_providers,
  is_hidden_providers_unlocked,
  TRUSTED_PROVIDERS_HIDDEN_SYMBOL
);

#[cfg(test)]
mod tests {
  use super::*;
  use crate::helpers::{lock_hidden_tags, set_hidden_tags_cache};

  #[tokio::test]
  async fn hidden_views_reject_malformed_plaintext_without_caching_a_derived_value() {
    let signer = crate::signers::PrivateKeySigner::new();
    macro_rules! rejects {
      ($kind:expr, $unlock:ident, $symbol:ident) => {{
        let mut cached = CachedEvent::new(event($kind, &[]));
        crate::helpers::set_encrypted_content_cache(&mut cached, "not a tag array".into());
        assert!(matches!(
          $unlock(&mut cached, &signer).await,
          Err(ContentError::Malformed)
        ));
        assert!(!cached.cache().contains($symbol));
      }};
    }
    rejects!(10003, unlock_hidden_bookmarks, BOOKMARK_HIDDEN_SYMBOL);
    rejects!(10009, unlock_hidden_groups, GROUPS_HIDDEN_SYMBOL);
    rejects!(10000, unlock_hidden_mutes, MUTE_HIDDEN_SYMBOL);
    rejects!(
      31129,
      unlock_hidden_napplet_handlers,
      NAPPLET_HANDLERS_HIDDEN_SYMBOL
    );
    rejects!(
      10040,
      unlock_hidden_providers,
      TRUSTED_PROVIDERS_HIDDEN_SYMBOL
    );
  }

  #[test]
  fn common_cache_keys_store_derived_values_off_the_wire_and_reuse_them() {
    let key = "a".repeat(64);
    let mut raw = event(
      30617,
      &[
        &["d", "repo"],
        &["t", "feature"],
        &["g", "abc"],
        &["location", "venue"],
        &["r", "doc"],
        &["a", &format!("30617:{key}:repo")],
        &["u", &format!("30617:{key}:parent")],
        &["e", &key],
        &["p", &key],
        &["imeta", "url https://image.example/a.png"],
        &["option", "a", "A"],
        &["group", "group", "relay.example"],
        &["30382:rank", &key],
        &["web", "https://example.com"],
        &["clone", "https://git.example"],
        &["relays", "wss://relay.example"],
      ],
    );
    raw.content = "Subject: [PATCH] improve".into();
    let mut cached = CachedEvent::new(raw.clone());
    macro_rules! check {
      ($getter:ident,$symbol:expr,$expected:expr) => {
        assert!(!cached.cache().contains($symbol));
        assert_eq!(cached.$getter(), $expected);
        assert!(cached.cache().contains($symbol));
        assert_eq!(cached.$getter(), $expected);
      };
    }
    check!(
      get_recommended_handlers,
      "app-recommendation-handlers",
      get_recommended_handlers(&raw)
    );
    check!(
      get_file_message_metadata,
      "file-message-metadata",
      get_file_message_metadata(&raw).as_ref()
    );
    check!(
      get_message_attachments,
      "message-attachments",
      get_message_attachments(&raw)
    );
    check!(
      get_handler_latest_pointer,
      "app-handler-latest",
      get_handler_latest_pointer(&raw).as_ref()
    );
    check!(
      get_handler_next_pointer,
      "app-handler-next",
      get_handler_next_pointer(&raw).as_ref()
    );
    check!(
      get_handler_supported_kinds,
      "app-handler-kinds",
      get_handler_supported_kinds(&raw)
    );
    check!(get_nsite_files, "nsite-files", get_nsite_files(&raw));
    check!(get_nsite_servers, "nsite-servers", get_nsite_servers(&raw));
    check!(
      get_nsite_app_pointers,
      "nsite-apps",
      get_nsite_app_pointers(&raw)
    );
    check!(
      get_computed_nsite_aggregate_hash,
      "nsite-aggregate-hash",
      &get_computed_nsite_aggregate_hash(&raw)
    );
    check!(
      get_napplet_archetypes,
      "napplet-archetypes",
      get_napplet_archetypes(&raw)
    );
    check!(
      get_napplet_intents,
      "napplet-intents",
      get_napplet_intents(&raw)
    );
    check!(
      get_napplet_required_domains,
      "napplet-required-domains",
      get_napplet_required_domains(&raw)
    );
    check!(
      get_napplet_optional_domains,
      "napplet-optional-domains",
      get_napplet_optional_domains(&raw)
    );
    check!(
      get_napplet_servers,
      "napplet-servers",
      get_napplet_servers(&raw)
    );
    check!(
      get_group_metadata,
      "group-metadata",
      get_group_metadata(&raw).as_ref()
    );
    check!(
      get_group_admins,
      "group-admins",
      get_group_admins(&raw).as_deref()
    );
    check!(
      get_group_members,
      "group-members",
      get_group_members(&raw).as_deref()
    );
    check!(
      get_group_roles,
      "group-roles",
      get_group_roles(&raw).as_deref()
    );
    check!(
      get_group_join_request_info,
      "join-request",
      get_group_join_request_info(&raw).as_ref()
    );
    check!(
      get_group_leave_request_info,
      "leave-request",
      get_group_leave_request_info(&raw).as_ref()
    );
    check!(
      get_group_put_user_info,
      "put-user",
      get_group_put_user_info(&raw).as_ref()
    );
    check!(
      get_group_remove_user_info,
      "remove-user",
      get_group_remove_user_info(&raw).as_ref()
    );
    check!(
      get_group_edit_metadata_info,
      "edit-metadata",
      get_group_edit_metadata_info(&raw).as_ref()
    );
    check!(
      get_group_delete_event_info,
      "delete-event",
      get_group_delete_event_info(&raw).as_ref()
    );
    check!(
      get_group_create_group_info,
      "create-group",
      get_group_create_group_info(&raw).as_ref()
    );
    check!(
      get_group_delete_group_info,
      "delete-group",
      get_group_delete_group_info(&raw).as_ref()
    );
    check!(
      get_group_create_invite_info,
      "create-invite",
      get_group_create_invite_info(&raw).as_ref()
    );
    check!(get_bookmarks, BOOKMARK_PUBLIC_SYMBOL, get_bookmarks(&raw));
    check!(
      get_calendar_event_geohash,
      CALENDAR_EVENT_GEOHASH_SYMBOL,
      get_calendar_event_geohash(&raw)
    );
    check!(
      get_calendar_event_hashtags,
      CALENDAR_EVENT_HASHTAGS_SYMBOL,
      get_calendar_event_hashtags(&raw)
    );
    check!(
      get_calendar_event_locations,
      CALENDAR_EVENT_LOCATIONS_SYMBOL,
      get_calendar_event_locations(&raw)
    );
    check!(
      get_calendar_event_participants,
      CALENDAR_EVENT_PARTICIPANTS_SYMBOL,
      get_calendar_event_participants(&raw)
    );
    check!(
      get_calendar_event_references,
      CALENDAR_EVENT_REFERENCES_SYMBOL,
      get_calendar_event_references(&raw)
    );
    check!(
      get_comment_reply_pointer,
      COMMENT_REPLY_POINTER_SYMBOL,
      get_comment_reply_pointer(&raw).as_ref()
    );
    check!(
      get_comment_root_pointer,
      COMMENT_ROOT_POINTER_SYMBOL,
      get_comment_root_pointer(&raw).as_ref()
    );
    check!(
      get_external_identities,
      EXTERNAL_IDENTITIES_SYMBOL,
      get_external_identities(&raw)
    );
    check!(
      get_media_attachments,
      MEDIA_ATTACHMENTS_SYMBOL,
      get_media_attachments(&raw)
    );
    check!(
      get_git_grasp_servers,
      GIT_GRASP_SERVERS_SYMBOL,
      get_git_grasp_servers(&raw)
    );
    check!(
      get_git_issue_labels,
      GIT_ISSUE_LABELS_SYMBOL,
      get_git_issue_labels(&raw)
    );
    check!(
      get_git_patch_labels,
      GIT_PATCH_LABELS_SYMBOL,
      get_git_patch_labels(&raw)
    );
    check!(
      get_git_patch_subject,
      GIT_PATCH_SUBJECT_SYMBOL,
      get_git_patch_subject(&raw).as_ref()
    );
    check!(
      get_git_pull_request_clone_urls,
      GIT_PULL_REQUEST_CLONE_URLS_SYMBOL,
      get_git_pull_request_clone_urls(&raw)
    );
    check!(
      get_git_pull_request_labels,
      GIT_PULL_REQUEST_LABELS_SYMBOL,
      get_git_pull_request_labels(&raw)
    );
    check!(
      get_git_repository_clone_urls,
      GIT_REPOSITORY_CLONE_URLS_SYMBOL,
      get_git_repository_clone_urls(&raw)
    );
    check!(
      get_git_repository_hashtags,
      GIT_REPOSITORY_HASHTAGS_SYMBOL,
      get_git_repository_hashtags(&raw)
    );
    check!(
      get_git_repository_maintainers,
      GIT_REPOSITORY_MAINTAINERS_SYMBOL,
      get_git_repository_maintainers(&raw)
    );
    check!(
      get_git_repository_reference,
      GIT_REPOSITORY_REFERENCE_SYMBOL,
      get_git_repository_reference(&raw).as_ref()
    );
    check!(
      get_git_repository_relays,
      GIT_REPOSITORY_RELAYS_SYMBOL,
      get_git_repository_relays(&raw)
    );
    check!(
      get_git_repository_upstream,
      GIT_REPOSITORY_UPSTREAM_SYMBOL,
      get_git_repository_upstream(&raw).as_ref()
    );
    check!(
      get_git_repository_web_urls,
      GIT_REPOSITORY_WEB_URLS_SYMBOL,
      get_git_repository_web_urls(&raw)
    );
    check!(
      get_public_groups,
      GROUPS_PUBLIC_SYMBOL,
      get_public_groups(&raw)
    );
    check!(
      get_public_muted_things,
      MUTE_PUBLIC_SYMBOL,
      &get_public_muted_things(&raw)
    );
    check!(
      get_public_napplet_handlers,
      NAPPLET_HANDLERS_PUBLIC_SYMBOL,
      &get_public_napplet_handlers(&raw)
    );
    check!(
      parse_nostr_web_token_claims,
      NOSTR_WEB_TOKEN_CLAIMS_SYMBOL,
      parse_nostr_web_token_claims(&raw).as_ref()
    );
    check!(
      get_poll_options,
      POLL_OPTIONS_SYMBOL,
      get_poll_options(&raw)
    );
    check!(
      get_reaction_address_pointer,
      REACTION_ADDRESS_POINTER_SYMBOL,
      get_reaction_address_pointer(&raw).as_ref()
    );
    check!(
      get_reaction_event_pointer,
      REACTION_EVENT_POINTER_SYMBOL,
      get_reaction_event_pointer(&raw).as_ref()
    );
    check!(
      get_reported,
      PARSED_REPORT_SYMBOL,
      get_reported(&raw).as_ref()
    );
    check!(
      get_nip10_references,
      NIP10_THREAD_REFS_SYMBOL,
      &get_nip10_references(&raw)
    );
    check!(
      get_public_providers,
      TRUSTED_PROVIDERS_PUBLIC_SYMBOL,
      get_public_providers(&raw)
    );
    check!(
      get_user_status_pointer,
      USER_STATUS_POINTER_SYMBOL,
      get_user_status_pointer(&raw).as_ref()
    );
    assert_eq!(
      serde_json::to_value(&cached).unwrap(),
      serde_json::to_value(&raw).unwrap()
    );
    assert!(CachedEvent::new(cached.into_event()).cache().is_empty());
  }

  #[test]
  fn cached_list_projections_distinguish_public_hidden_and_combined_scopes() {
    let id = "a".repeat(64);
    let tags = event(
      10003,
      &[
        &["e", &id],
        &["p", &id],
        &["a", &format!("30023:{id}:article")],
        &["relay", "wss://relay.test"],
      ],
    );
    let mut cached = CachedEvent::new(tags.clone());
    macro_rules! check {
      ($getter:ident,$symbol:ident) => {
        assert_eq!(cached.$getter(ReadListTags::All).len(), 1);
        assert!(cached.$getter(ReadListTags::Hidden).is_empty());
        assert!(!cached.cache().contains($symbol));
        let public = cached.$getter(ReadListTags::Public);
        assert!(cached.cache().contains($symbol));
        assert!(Arc::ptr_eq(&public, &cached.$getter(ReadListTags::Public)));
        set_hidden_tags_cache(
          &mut cached,
          event(
            10003,
            &[
              &["e", &id],
              &["p", &id],
              &["a", &format!("30023:{id}:hidden")],
              &["relay", "wss://other.test"],
            ],
          )
          .tags,
        )
        .unwrap();
        assert_eq!(cached.$getter(ReadListTags::Hidden).len(), 1);
        let all = cached.$getter(ReadListTags::All);
        assert_eq!(all.len(), 2);
        assert!(Arc::ptr_eq(&all, &cached.$getter(ReadListTags::All)));
        assert!(
          CachedEvent::new(cached.clone().into_event())
            .cache()
            .is_empty()
        );
        lock_hidden_tags(&mut cached);
        assert!(!cached.cache().contains($symbol));
      };
    }
    check!(get_address_pointers_from_list, LIST_ADDRESS_POINTERS_SYMBOL);
    check!(get_event_pointers_from_list, LIST_EVENT_POINTERS_SYMBOL);
    check!(get_profile_pointers_from_list, LIST_PROFILE_POINTERS_SYMBOL);
    check!(get_relays_from_list, LIST_RELAYS_SYMBOL);
  }

  #[test]
  fn private_cache_keys_are_written_only_after_unlock_and_invalidated_on_lock() {
    macro_rules! check {
      ($getter:ident,$predicate:ident,$symbol:ident,$kind:expr,$view:ident,$field:ident) => {{
        let mut cached = CachedEvent::new(event($kind, &[]));
        assert!(!cached.$predicate());
        assert!(cached.$getter().is_none());
        assert!(!cached.cache().contains($symbol));
        assert!($view::try_from(&mut cached).is_err());
        set_hidden_tags_cache(&mut cached, vec![]).unwrap();
        let expected = $getter(&cached).unwrap();
        assert!(!cached.cache().contains($symbol));
        assert!(cached.$predicate());
        assert!(cached.cache().contains($symbol));
        assert_eq!(cached.$getter(), Some(&expected));
        let projection = $view::try_from(&mut cached).unwrap();
        assert_eq!(projection.$field, &expected);
        assert!(projection.event.cache().contains($symbol));
        assert!(
          CachedEvent::new(cached.clone().into_event())
            .cache()
            .is_empty()
        );
        lock_hidden_tags(&mut cached);
        assert!(!cached.cache().contains($symbol));
      }};
    }
    check!(
      get_hidden_bookmarks,
      is_hidden_bookmarks_unlocked,
      BOOKMARK_HIDDEN_SYMBOL,
      10003,
      UnlockedBookmarks,
      bookmarks
    );
    check!(
      get_hidden_groups,
      is_hidden_groups_unlocked,
      GROUPS_HIDDEN_SYMBOL,
      10009,
      UnlockedGroups,
      groups
    );
    check!(
      get_hidden_muted_things,
      is_hidden_mutes_unlocked,
      MUTE_HIDDEN_SYMBOL,
      10000,
      UnlockedMutes,
      mutes
    );
    check!(
      get_hidden_napplet_handlers,
      is_hidden_napplet_handlers_unlocked,
      NAPPLET_HANDLERS_HIDDEN_SYMBOL,
      31129,
      UnlockedNappletHandlers,
      handlers
    );
    check!(
      get_hidden_providers,
      is_hidden_providers_unlocked,
      TRUSTED_PROVIDERS_HIDDEN_SYMBOL,
      10040,
      UnlockedTrustedProviderList,
      providers
    );
  }
}
