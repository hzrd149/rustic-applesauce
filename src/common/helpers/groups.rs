use super::{ListEvent, first, named, part, text, value, values};
use crate::{
  Event,
  helpers::{CachedEvent, ContentError, normalize_url, set_cached_value, unlock_hidden_tags},
  signers::Signer,
};
use indexmap::{IndexMap, IndexSet};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;

pub const GROUPS_LIST_KIND: u64 = 10009;
pub const GROUP_MESSAGE_KIND: u64 = 9;
pub const GROUP_THREAD_KIND: u64 = 11;
pub const GROUP_METADATA_KIND: u64 = 39000;
pub const GROUP_ADMINS_KIND: u64 = 39001;
pub const GROUP_MEMBERS_KIND: u64 = 39002;
pub const GROUP_ROLES_KIND: u64 = 39003;
pub const JOIN_REQUEST_KIND: u64 = 9021;
pub const LEAVE_REQUEST_KIND: u64 = 9022;
pub const PUT_USER_KIND: u64 = 9000;
pub const REMOVE_USER_KIND: u64 = 9001;
pub const EDIT_METADATA_KIND: u64 = 9002;
pub const DELETE_EVENT_KIND: u64 = 9005;
pub const CREATE_GROUP_KIND: u64 = 9007;
pub const DELETE_GROUP_KIND: u64 = 9008;
pub const CREATE_INVITE_KIND: u64 = 9009;
pub const GROUPS_PUBLIC_SYMBOL: &str = "groups-public";
pub const GROUPS_HIDDEN_SYMBOL: &str = "groups-hidden";

#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct GroupPointer {
  pub id: String,
  pub relay: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub name: Option<String>,
}
pub fn decode_group_pointer(input: &str) -> Option<GroupPointer> {
  let (relay, id) = input.split_once('\'').unwrap_or((input, ""));
  if relay.is_empty() {
    return None;
  }
  let url = if relay.starts_with("ws:") || relay.starts_with("wss:") {
    Cow::Borrowed(relay)
  } else {
    Cow::Owned(format!("wss://{relay}"))
  };
  let relay = normalize_url(&url).ok()?;
  if relay
    .split_once('#')
    .is_some_and(|(_, hash)| !hash.is_empty())
  {
    return None;
  }
  Some(GroupPointer {
    relay,
    id: if id.is_empty() { "_" } else { id }.into(),
    name: None,
  })
}
pub fn encode_group_pointer(pointer: &GroupPointer) -> String {
  let normalized = decode_group_pointer(&format!("{}'_", pointer.relay));
  let relay = match normalized.as_ref().map(|p| p.relay.as_str()) {
    Some(url) => match url.strip_prefix("wss://") {
      Some(host) => match host.split_once('/') {
        Some((authority, "" | "?" | "#" | "?#")) => {
          authority.rsplit('@').next().unwrap_or(authority)
        }
        _ => host,
      },
      None => url,
    },
    None => &pointer.relay,
  };
  format!("{relay}'{}", pointer.id)
}
pub fn get_group_pointer_from_h_tag(tag: &[String], hint: Option<&str>) -> Option<GroupPointer> {
  Some(GroupPointer {
    id: part(tag, 1)?.into(),
    relay: part(tag, 2).or(hint.filter(|s| !s.is_empty()))?.into(),
    name: None,
  })
}
pub fn get_group_pointer_from_group_tag(tag: &[String]) -> GroupPointer {
  GroupPointer {
    id: tag.get(1).cloned().unwrap_or_default(),
    relay: tag.get(2).cloned().unwrap_or_default(),
    name: tag.get(3).cloned(),
  }
}
fn groups(tags: &[Vec<String>]) -> Vec<GroupPointer> {
  named(tags, "group")
    .map(get_group_pointer_from_group_tag)
    .collect()
}
pub fn get_public_groups(event: &Event) -> Vec<GroupPointer> {
  groups(&event.tags)
}
pub fn get_hidden_groups(event: &impl ListEvent) -> Option<Vec<GroupPointer>> {
  event.hidden_tags().map(groups)
}
pub fn is_hidden_groups_unlocked(event: &impl ListEvent) -> bool {
  event.hidden_tags().is_some()
}
pub async fn unlock_hidden_groups(
  event: &mut CachedEvent,
  signer: &dyn Signer,
) -> Result<Vec<GroupPointer>, ContentError> {
  let hidden = groups(unlock_hidden_tags(event, signer).await?);
  set_cached_value(event, GROUPS_HIDDEN_SYMBOL, hidden.clone());
  Ok(hidden)
}
pub fn get_group_id(event: &Event) -> Option<&str> {
  value(event, "h")
}
pub fn get_group_pointer(event: &Event, relay: Option<&str>) -> Option<GroupPointer> {
  get_group_pointer_from_h_tag(first(&event.tags, "h")?, relay)
}
pub fn get_group_pointer_from_metadata(event: &Event, relay: &str) -> GroupPointer {
  GroupPointer {
    id: text(event, "d").unwrap_or("_").into(),
    relay: relay.into(),
    name: value(event, "name").map(str::to_owned),
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupMetadata {
  pub id: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub name: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub picture: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub about: Option<String>,
  pub is_public: bool,
  pub is_private: bool,
  pub is_open: bool,
  pub is_closed: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct GroupAdmin {
  pub pubkey: String,
  pub roles: Vec<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct GroupRole {
  pub name: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub description: Option<String>,
}

fn metadata(event: &Event) -> GroupMetadata {
  GroupMetadata {
    id: text(event, "d").unwrap_or("_").into(),
    name: value(event, "name").map(str::to_owned),
    picture: value(event, "picture").map(str::to_owned),
    about: value(event, "about").map(str::to_owned),
    is_public: first(&event.tags, "public").is_some(),
    is_private: first(&event.tags, "private").is_some(),
    is_open: first(&event.tags, "open").is_some(),
    is_closed: first(&event.tags, "closed").is_some(),
  }
}
pub fn get_group_metadata(event: &Event) -> Option<GroupMetadata> {
  (event.kind == GROUP_METADATA_KIND).then(|| metadata(event))
}
pub fn get_group_admins(event: &Event) -> Option<Vec<GroupAdmin>> {
  if event.kind != GROUP_ADMINS_KIND {
    return None;
  }
  let mut admins = IndexMap::<String, Vec<String>>::new();
  for t in named(&event.tags, "p") {
    let Some(pubkey) = part(t, 1) else { continue };
    let roles = t[2..].iter().filter(|s| !s.is_empty()).cloned();
    if let Some(existing) = admins.get_mut(pubkey) {
      *existing = existing
        .drain(..)
        .chain(roles)
        .collect::<IndexSet<_>>()
        .into_iter()
        .collect();
    } else {
      admins.insert(pubkey.into(), roles.collect());
    }
  }
  Some(
    admins
      .into_iter()
      .map(|(pubkey, roles)| GroupAdmin { pubkey, roles })
      .collect(),
  )
}
pub fn get_group_members(event: &Event) -> Option<Vec<String>> {
  (event.kind == GROUP_MEMBERS_KIND).then(|| values(event, "p"))
}
pub fn get_group_roles(event: &Event) -> Option<Vec<GroupRole>> {
  if event.kind != GROUP_ROLES_KIND {
    return None;
  }
  Some(
    named(&event.tags, "role")
      .filter_map(|t| {
        Some(GroupRole {
          name: part(t, 1)?.into(),
          description: t.get(2).cloned(),
        })
      })
      .collect(),
  )
}

#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupJoinRequestInfo {
  pub group_id: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub reason: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub invite_code: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupLeaveRequestInfo {
  pub group_id: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub reason: Option<String>,
}
pub type GroupCreateGroupInfo = GroupLeaveRequestInfo;
pub type GroupDeleteGroupInfo = GroupLeaveRequestInfo;
pub type GroupCreateInviteInfo = GroupLeaveRequestInfo;
#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupPutUserInfo {
  pub group_id: String,
  pub pubkey: String,
  #[serde(default, skip_serializing_if = "Vec::is_empty")]
  pub roles: Vec<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub reason: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupRemoveUserInfo {
  pub group_id: String,
  pub pubkey: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub reason: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupEditMetadataInfo {
  pub group_id: String,
  pub metadata_fields: GroupMetadataFields,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub reason: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupMetadataFields {
  #[serde(skip_serializing_if = "Option::is_none")]
  pub name: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub picture: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub about: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub is_public: Option<bool>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub is_private: Option<bool>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub is_open: Option<bool>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub is_closed: Option<bool>,
}
#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupDeleteEventInfo {
  pub group_id: String,
  pub event_id: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub reason: Option<String>,
}

fn operation(event: &Event, kind: u64) -> Option<GroupLeaveRequestInfo> {
  if event.kind != kind {
    return None;
  }
  Some(GroupLeaveRequestInfo {
    group_id: text(event, "h")?.into(),
    reason: (!event.content.is_empty()).then(|| event.content.clone()),
  })
}
pub fn get_group_join_request_info(event: &Event) -> Option<GroupJoinRequestInfo> {
  let GroupLeaveRequestInfo { group_id, reason } = operation(event, JOIN_REQUEST_KIND)?;
  Some(GroupJoinRequestInfo {
    group_id,
    reason,
    invite_code: value(event, "code").map(str::to_owned),
  })
}
pub fn get_group_leave_request_info(event: &Event) -> Option<GroupLeaveRequestInfo> {
  operation(event, LEAVE_REQUEST_KIND)
}
pub fn get_group_put_user_info(event: &Event) -> Option<GroupPutUserInfo> {
  let GroupLeaveRequestInfo { group_id, reason } = operation(event, PUT_USER_KIND)?;
  let pubkey = text(event, "p")?.into();
  let roles = named(&event.tags, "p")
    .flat_map(|t| t.iter().skip(2))
    .cloned()
    .collect();
  Some(GroupPutUserInfo {
    group_id,
    reason,
    pubkey,
    roles,
  })
}
pub fn get_group_remove_user_info(event: &Event) -> Option<GroupRemoveUserInfo> {
  let GroupLeaveRequestInfo { group_id, reason } = operation(event, REMOVE_USER_KIND)?;
  Some(GroupRemoveUserInfo {
    group_id,
    reason,
    pubkey: text(event, "p")?.into(),
  })
}
pub fn get_group_edit_metadata_info(event: &Event) -> Option<GroupEditMetadataInfo> {
  let GroupLeaveRequestInfo { group_id, reason } = operation(event, EDIT_METADATA_KIND)?;
  let fields = metadata(event);
  let metadata_fields = GroupMetadataFields {
    name: fields.name,
    picture: fields.picture,
    about: fields.about,
    is_public: fields.is_public.then_some(true),
    is_private: fields.is_private.then_some(true),
    is_open: fields.is_open.then_some(true),
    is_closed: fields.is_closed.then_some(true),
  };
  Some(GroupEditMetadataInfo {
    group_id,
    reason,
    metadata_fields,
  })
}
pub fn get_group_delete_event_info(event: &Event) -> Option<GroupDeleteEventInfo> {
  let GroupLeaveRequestInfo { group_id, reason } = operation(event, DELETE_EVENT_KIND)?;
  Some(GroupDeleteEventInfo {
    group_id,
    reason,
    event_id: text(event, "e")?.into(),
  })
}
pub fn get_group_create_group_info(event: &Event) -> Option<GroupCreateGroupInfo> {
  operation(event, CREATE_GROUP_KIND)
}
pub fn get_group_delete_group_info(event: &Event) -> Option<GroupDeleteGroupInfo> {
  operation(event, DELETE_GROUP_KIND)
}
pub fn get_group_create_invite_info(event: &Event) -> Option<GroupCreateInviteInfo> {
  operation(event, CREATE_INVITE_KIND)
}
pub fn check_group_membership(events: &[Event], pubkey: &str) -> Option<bool> {
  events
    .iter()
    .filter(|e| matches!(e.kind, PUT_USER_KIND | REMOVE_USER_KIND) && value(e, "p") == Some(pubkey))
    .min_by_key(|e| std::cmp::Reverse(e.created_at))
    .map(|e| e.kind == PUT_USER_KIND)
}
#[cfg(test)]
mod tests {
  use super::super::event;
  use super::*;
  use crate::{
    helpers::{get_cached_value, lock_hidden_tags},
    signers::PrivateKeySigner,
  };

  #[test]
  fn group_pointers_round_trip_hosts_ports_paths_ipv6_and_apostrophes() {
    for (relay, canonical) in [
      ("relay.example.com", "wss://relay.example.com/"),
      ("wss://relay.example.com", "wss://relay.example.com/"),
      ("ws://relay.example.com", "ws://relay.example.com/"),
      (
        "wss://relay.example.com:8443",
        "wss://relay.example.com:8443/",
      ),
      ("ws://localhost:4869", "ws://localhost:4869/"),
      ("wss://[::1]:7447", "wss://[::1]:7447/"),
      (
        "wss://relay.example.com/socket?token=abc",
        "wss://relay.example.com/socket?token=abc",
      ),
    ] {
      for id in ["group123", "room'with'apostrophes", ""] {
        let pointer = GroupPointer {
          id: id.into(),
          relay: relay.into(),
          name: None,
        };
        let parsed = decode_group_pointer(&encode_group_pointer(&pointer)).unwrap();
        assert_eq!(parsed.relay, canonical);
        assert_eq!(parsed.id, if id.is_empty() { "_" } else { id });
      }
    }
    assert_eq!(decode_group_pointer("relay.example.com").unwrap().id, "_");
    for invalid in [
      "'group123",
      "relay.example.com/#section'group123",
      "wss://relay.example.com/path#section'group123",
      "invalid space'name",
    ] {
      assert!(decode_group_pointer(invalid).is_none());
    }
    assert_eq!(
      encode_group_pointer(&GroupPointer {
        relay: "invalid space".into(),
        id: "name".into(),
        name: None
      }),
      "invalid space'name"
    );
    assert_eq!(
      encode_group_pointer(&GroupPointer {
        relay: "wss://user@relay.example.com".into(),
        id: "x".into(),
        name: None
      }),
      "relay.example.com'x"
    );
  }

  #[tokio::test]
  async fn hidden_groups_are_derived_after_core_unlock_and_discarded_on_relock() {
    let user = PrivateKeySigner::new();
    let mut bookmark = event(
      GROUPS_LIST_KIND,
      &[&["group", "public", "relay.example.com", "Public"]],
    );
    assert_eq!(GROUPS_LIST_KIND, 10009);
    bookmark.pubkey = user.public_key();
    bookmark.content = user
      .nip04_encrypt(
        &bookmark.pubkey,
        r#"[["group","group123","wss://relay.example.com","Group 123"]]"#,
      )
      .await
      .unwrap();
    let mut cached = CachedEvent::new(bookmark);
    assert_eq!(
      get_public_groups(&cached),
      [get_group_pointer_from_group_tag(&cached.tags[0])]
    );
    assert_eq!(get_hidden_groups(&cached), None);
    assert!(!is_hidden_groups_unlocked(&cached));
    unlock_hidden_tags(&mut cached, &user).await.unwrap();
    let groups = unlock_hidden_groups(&mut cached, &user).await.unwrap();
    assert_eq!(
      groups,
      [GroupPointer {
        id: "group123".into(),
        relay: "wss://relay.example.com".into(),
        name: Some("Group 123".into())
      }]
    );
    assert_eq!(get_hidden_groups(&cached).as_ref(), Some(&groups));
    assert_eq!(
      get_cached_value::<Vec<GroupPointer>>(&cached, GROUPS_HIDDEN_SYMBOL),
      Some(&groups)
    );
    assert!(is_hidden_groups_unlocked(&cached));
    lock_hidden_tags(&mut cached);
    assert!(get_hidden_groups(&cached).is_none());
  }

  #[test]
  fn relay_group_metadata_keeps_role_order_visibility_and_explicit_hints() {
    assert_eq!((GROUP_MESSAGE_KIND, GROUP_THREAD_KIND), (9, 11));
    let chat = event(GROUP_MESSAGE_KIND, &[&["h", "general"]]);
    assert_eq!(get_group_id(&chat), Some("general"));
    assert_eq!(get_group_pointer(&chat, None), None);
    let link = get_group_pointer(&chat, Some("relay.example.com")).unwrap();
    assert_eq!(link.relay, "relay.example.com");
    let thread = event(
      GROUP_THREAD_KIND,
      &[&["h", "general", "wss://explicit.com"]],
    );
    assert_eq!(
      get_group_pointer_from_h_tag(&thread.tags[0], Some("hint"))
        .unwrap()
        .relay,
      "wss://explicit.com"
    );
    let mut group = event(
      GROUP_METADATA_KIND,
      &[
        &["d", "general"],
        &["name", "General"],
        &["picture", "cover"],
        &["about", "About"],
        &["public"],
        &["closed"],
      ],
    );
    assert_eq!(GROUP_METADATA_KIND, 39000);
    let meta = get_group_metadata(&group).unwrap();
    assert_eq!(meta.id, "general");
    assert_eq!(meta.name.as_deref(), Some("General"));
    assert_eq!(meta.picture.as_deref(), Some("cover"));
    assert_eq!(meta.about.as_deref(), Some("About"));
    assert!(meta.is_public && !meta.is_private && !meta.is_open && meta.is_closed);
    assert_eq!(
      get_group_pointer_from_metadata(&group, "relay").name,
      meta.name
    );
    group.tags.remove(0);
    assert_eq!(get_group_pointer_from_metadata(&group, "relay").id, "_");
    assert!(get_group_metadata(&chat).is_none());
    assert!(get_group_admins(&group).is_none());
    assert!(get_group_members(&group).is_none());
    assert!(get_group_roles(&group).is_none());
    assert_eq!(
      (GROUP_ADMINS_KIND, GROUP_MEMBERS_KIND, GROUP_ROLES_KIND),
      (39001, 39002, 39003)
    );
    let mut users = event(
      GROUP_ADMINS_KIND,
      &[
        &["p", "alice", "admin", ""],
        &["p", "bob"],
        &["p", "alice", "admin", "moderator"],
        &["p", ""],
      ],
    );
    let admins = get_group_admins(&users).unwrap();
    assert_eq!(admins[0].roles, ["admin", "moderator"]);
    assert_eq!(
      admins[1],
      GroupAdmin {
        pubkey: "bob".into(),
        roles: vec![]
      }
    );
    users.kind = GROUP_MEMBERS_KIND;
    assert_eq!(
      get_group_members(&users).unwrap(),
      ["alice", "bob", "alice"]
    );
    let roles = event(
      GROUP_ROLES_KIND,
      &[
        &["role", "lead", "Lead role"],
        &["role", "guest"],
        &["role", ""],
      ],
    );
    assert_eq!(
      get_group_roles(&roles).unwrap(),
      [
        GroupRole {
          name: "lead".into(),
          description: Some("Lead role".into())
        },
        GroupRole {
          name: "guest".into(),
          description: None
        }
      ]
    );
  }

  #[test]
  fn group_moderation_commands_require_group_and_target_and_use_latest_membership() {
    let mut action = event(
      JOIN_REQUEST_KIND,
      &[
        &["h", "room"],
        &["code", "invite"],
        &["p", "alice", "member", "mod"],
        &["e", "event"],
        &["name", "New name"],
        &["private"],
        &["open"],
      ],
    );
    assert_eq!((JOIN_REQUEST_KIND, LEAVE_REQUEST_KIND), (9021, 9022));
    assert_eq!(
      (
        PUT_USER_KIND,
        REMOVE_USER_KIND,
        EDIT_METADATA_KIND,
        DELETE_EVENT_KIND
      ),
      (9000, 9001, 9002, 9005)
    );
    assert_eq!(
      (CREATE_GROUP_KIND, DELETE_GROUP_KIND, CREATE_INVITE_KIND),
      (9007, 9008, 9009)
    );
    action.content = "hi".into();
    let join = get_group_join_request_info(&action).unwrap();
    assert_eq!(join.group_id, "room");
    assert_eq!(join.invite_code.as_deref(), Some("invite"));
    assert_eq!(join.reason.as_deref(), Some("hi"));
    assert!(get_group_leave_request_info(&action).is_none());
    action.kind = LEAVE_REQUEST_KIND;
    assert_eq!(
      get_group_leave_request_info(&action)
        .unwrap()
        .reason
        .as_deref(),
      Some("hi")
    );
    action.kind = PUT_USER_KIND;
    let add = action.clone();
    let info = get_group_put_user_info(&add).unwrap();
    assert_eq!(info.pubkey, "alice");
    assert_eq!(info.roles, ["member", "mod"]);
    action.kind = REMOVE_USER_KIND;
    action.created_at += 1;
    let remove = action.clone();
    assert_eq!(get_group_remove_user_info(&remove).unwrap().pubkey, "alice");
    assert_eq!(
      check_group_membership(&[remove.clone(), add.clone()], "alice"),
      Some(false)
    );
    assert_eq!(check_group_membership(&[add], "alice"), Some(true));
    assert_eq!(check_group_membership(&[remove], "bob"), None);
    action.kind = EDIT_METADATA_KIND;
    let edit = get_group_edit_metadata_info(&action).unwrap();
    assert_eq!(
      serde_json::to_value(edit.metadata_fields).unwrap(),
      serde_json::json!({"name":"New name","isPrivate":true,"isOpen":true})
    );
    action.kind = DELETE_EVENT_KIND;
    assert_eq!(
      get_group_delete_event_info(&action).unwrap().event_id,
      "event"
    );
    action.kind = CREATE_GROUP_KIND;
    assert_eq!(
      get_group_create_group_info(&action).unwrap().group_id,
      "room"
    );
    action.kind = DELETE_GROUP_KIND;
    assert_eq!(
      get_group_delete_group_info(&action).unwrap().group_id,
      "room"
    );
    action.kind = CREATE_INVITE_KIND;
    action.content.clear();
    assert_eq!(get_group_create_invite_info(&action).unwrap().reason, None);
    assert!(get_group_put_user_info(&event(PUT_USER_KIND, &[&["h", "only"]])).is_none());
    assert!(get_group_delete_event_info(&event(DELETE_EVENT_KIND, &[&["e", "only"]])).is_none());
  }

  #[test]
  fn malformed_group_commands_and_missing_targets_do_not_grant_membership() {
    let bare = event(GROUP_MESSAGE_KIND, &[]);
    assert!(get_group_pointer(&bare, Some("relay")).is_none());
    assert!(get_group_pointer_from_h_tag(&["h".into()], Some("relay")).is_none());
    assert!(get_group_join_request_info(&bare).is_none());
    assert!(get_group_put_user_info(&bare).is_none());
    assert!(get_group_remove_user_info(&bare).is_none());
    assert!(get_group_edit_metadata_info(&bare).is_none());
    assert!(get_group_remove_user_info(&event(REMOVE_USER_KIND, &[&["h", "general"]])).is_none());
    assert!(get_group_delete_event_info(&event(DELETE_EVENT_KIND, &[&["h", "general"]])).is_none());
  }
}
