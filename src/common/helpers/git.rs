use super::{
  ListEvent, ReadListTags, first, get_address_pointers_from_list, get_profile_pointers_from_list,
  named, part, text, value, values,
};
use crate::{
  Event,
  event::compare_events_newest_first,
  helpers::{
    AddressPointer, EventPointer, ProfilePointer, get_address_pointer_from_a_tag,
    get_event_pointer_from_e_tag, is_hex_key, merge_relay_sets,
  },
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::LazyLock;

pub const GIT_GRASP_LIST_KIND: u64 = 10317;
pub const GIT_AUTHORS_KIND: u64 = 10017;
pub const FAVORITE_GIT_REPOS_KIND: u64 = 10018;
pub const GIT_REPOSITORY_KIND: u64 = 30617;
pub const REPOSITORY_ANNOUNCEMENT_KIND: u64 = GIT_REPOSITORY_KIND;
pub const GIT_ISSUE_KIND: u64 = 1621;
pub const GIT_PATCH_KIND: u64 = 1617;
pub const GIT_PULL_REQUEST_KIND: u64 = 1618;
pub const GIT_PULL_REQUEST_UPDATE_KIND: u64 = 1619;
pub const GIT_STATUS_OPEN_KIND: u64 = 1630;
pub const GIT_STATUS_APPLIED_KIND: u64 = 1631;
pub const GIT_STATUS_CLOSED_KIND: u64 = 1632;
pub const GIT_STATUS_DRAFT_KIND: u64 = 1633;
pub const GIT_STATUS_KINDS: [u64; 4] = [
  GIT_STATUS_OPEN_KIND,
  GIT_STATUS_APPLIED_KIND,
  GIT_STATUS_CLOSED_KIND,
  GIT_STATUS_DRAFT_KIND,
];

pub const GIT_GRASP_SERVERS_SYMBOL: &str = "git-grasp-servers";
pub const GIT_ISSUE_LABELS_SYMBOL: &str = "git-issue-labels";
pub const GIT_PATCH_LABELS_SYMBOL: &str = "git-patch-labels";
pub const GIT_PATCH_SUBJECT_SYMBOL: &str = "git-patch-subject";
pub const GIT_PULL_REQUEST_CLONE_URLS_SYMBOL: &str = "git-pull-request-clone-urls";
pub const GIT_PULL_REQUEST_LABELS_SYMBOL: &str = "git-pull-request-labels";
pub const GIT_REPOSITORY_WEB_URLS_SYMBOL: &str = "git-repository-web-urls";
pub const GIT_REPOSITORY_CLONE_URLS_SYMBOL: &str = "git-repository-clone-urls";
pub const GIT_REPOSITORY_RELAYS_SYMBOL: &str = "git-repository-relays";
pub const GIT_REPOSITORY_MAINTAINERS_SYMBOL: &str = "git-repository-maintainers";
pub const GIT_REPOSITORY_HASHTAGS_SYMBOL: &str = "git-repository-hashtags";
pub const GIT_REPOSITORY_REFERENCE_SYMBOL: &str = "git-repository-reference";
pub const GIT_REPOSITORY_UPSTREAM_SYMBOL: &str = "git-repository-upstream";

pub type GitRepositoryPointer = AddressPointer;

pub fn is_git_commit_id(value: &str) -> bool {
  matches!(value.len(), 40 | 64) && value.bytes().all(|b| b.is_ascii_hexdigit())
}

pub fn is_valid_git_grasp_list(event: &Event) -> bool {
  event.kind == GIT_GRASP_LIST_KIND
}
pub fn get_git_grasp_servers(event: &Event) -> Vec<String> {
  if !is_valid_git_grasp_list(event) {
    return vec![];
  }
  merge_relay_sets(values(event, "g"))
}
pub fn is_valid_git_authors_list(event: &Event) -> bool {
  event.kind == GIT_AUTHORS_KIND
}
pub fn is_valid_favorite_git_repos_list(event: &Event) -> bool {
  event.kind == FAVORITE_GIT_REPOS_KIND
}
pub fn get_git_authors(list: &impl ListEvent, scope: ReadListTags) -> Vec<ProfilePointer> {
  get_profile_pointers_from_list(list, scope)
}
pub fn get_favorite_git_repos_pointers(
  list: &impl ListEvent,
  scope: ReadListTags,
) -> Vec<GitRepositoryPointer> {
  get_address_pointers_from_list(list, scope)
    .into_iter()
    .filter(|p| p.kind == REPOSITORY_ANNOUNCEMENT_KIND)
    .collect()
}

pub fn is_valid_git_repository(event: &Event) -> bool {
  event.kind == GIT_REPOSITORY_KIND && text(event, "d").is_some()
}
pub fn get_git_repository_identifier(event: &Event) -> Option<&str> {
  text(event, "d").filter(|_| event.kind == GIT_REPOSITORY_KIND)
}
pub fn get_git_repository_name(event: &Event) -> Option<&str> {
  text(event, "name").filter(|_| is_valid_git_repository(event))
}
pub fn get_git_repository_description(event: &Event) -> Option<&str> {
  text(event, "description").filter(|_| is_valid_git_repository(event))
}

fn repository_values<'a>(event: &'a Event, name: &'a str) -> impl Iterator<Item = &'a String> {
  let valid = is_valid_git_repository(event);
  named(&event.tags, name)
    .filter(move |t| valid && part(t, 1).is_some())
    .flat_map(|t| &t[1..])
}

pub fn get_git_repository_web_urls(event: &Event) -> Vec<String> {
  repository_values(event, "web").cloned().collect()
}
pub fn get_git_repository_clone_urls(event: &Event) -> Vec<String> {
  repository_values(event, "clone").cloned().collect()
}
pub fn get_git_repository_hashtags(event: &Event) -> Vec<String> {
  repository_values(event, "t").cloned().collect()
}
pub fn get_git_repository_relays(event: &Event) -> Vec<String> {
  merge_relay_sets(repository_values(event, "relays"))
}
pub fn get_git_repository_earliest_unique_commit(event: &Event) -> Option<&str> {
  if !is_valid_git_repository(event) {
    return None;
  }
  named(&event.tags, "r")
    .find(|t| part(t, 2) == Some("euc"))?
    .get(1)
    .map(String::as_str)
}
pub fn get_git_repository_maintainers(event: &Event) -> Vec<String> {
  if !is_valid_git_repository(event) {
    return vec![];
  }
  let mut keys: Vec<_> = repository_values(event, "maintainers")
    .filter(|s| is_hex_key(s))
    .cloned()
    .collect();
  if !keys.contains(&event.pubkey) {
    keys.insert(0, event.pubkey.clone());
  }
  keys
}
fn repository_pointer(tag: &[String]) -> Option<GitRepositoryPointer> {
  get_address_pointer_from_a_tag(tag)
    .filter(|p| p.kind == GIT_REPOSITORY_KIND && !p.identifier.is_empty())
}
pub fn get_git_repository_reference(event: &Event) -> Option<GitRepositoryPointer> {
  get_git_repository_reference_from_tags(&event.tags)
}
pub(crate) fn get_git_repository_reference_from_tags(
  tags: &[Vec<String>],
) -> Option<GitRepositoryPointer> {
  named(tags, "a").find_map(repository_pointer)
}
pub fn get_git_repository_upstream(event: &Event) -> Option<GitRepositoryPointer> {
  if !is_valid_git_repository(event) {
    return None;
  }
  let tag = named(&event.tags, "u").find(|tag| part(tag, 1).is_some())?;
  let mut pointer = repository_pointer(tag)?;
  pointer.pubkey.make_ascii_lowercase();
  Some(pointer)
}

pub fn is_valid_git_issue(event: &Event) -> bool {
  event.kind == GIT_ISSUE_KIND && get_git_repository_reference(event).is_some()
}
pub fn get_git_issue_subject(event: &Event) -> Option<&str> {
  text(event, "subject")
}
pub fn get_git_issue_labels(event: &Event) -> Vec<String> {
  values(event, "t")
}

pub fn is_valid_git_patch(event: &Event) -> bool {
  event.kind == GIT_PATCH_KIND && get_git_repository_reference(event).is_some()
}
fn is_root_label(label: &str) -> bool {
  matches!(label, "root" | "root-revision")
}
pub fn is_git_patch_root(event: &Event) -> bool {
  named(&event.tags, "t").any(|t| part(t, 1).is_some_and(is_root_label))
}
pub fn is_git_patch_root_revision(event: &Event) -> bool {
  named(&event.tags, "t").any(|t| part(t, 1) == Some("root-revision"))
}
pub fn get_git_patch_subject(event: &Event) -> Option<String> {
  let mut lines = event.content.lines();
  let first = lines.find_map(|line| line.strip_prefix("Subject:"))?;
  let mut full = first.trim_start_matches([' ', '\t']).to_owned();
  for continuation in lines.take_while(|line| line.starts_with([' ', '\t'])) {
    full.push(' ');
    full.push_str(continuation.trim_start_matches([' ', '\t']));
  }
  let subject = full
    .strip_prefix('[')
    .and_then(|s| s.split_once(']'))
    .map_or(full.as_str(), |(_, s)| s)
    .trim();
  (!subject.is_empty()).then(|| subject.to_owned())
}
pub fn get_git_patch_labels(event: &Event) -> Vec<String> {
  values(event, "t")
    .into_iter()
    .filter(|s| !is_root_label(s))
    .collect()
}
pub fn get_git_patch_commit(event: &Event) -> Option<&str> {
  text(event, "commit")
}
pub fn get_git_patch_parent_commit(event: &Event) -> Option<&str> {
  text(event, "parent-commit")
}
pub fn get_git_patch_commit_signature(event: &Event) -> Option<&str> {
  value(event, "commit-pgp-sig")
}
pub fn get_git_patch_previous_pointer(event: &Event) -> Option<EventPointer> {
  let tag = named(&event.tags, "e").find(|t| part(t, 3) == Some("reply"))?;
  let mut pointer = get_event_pointer_from_e_tag(tag)?;
  pointer.author = tag.get(4).filter(|s| is_hex_key(s)).cloned();
  Some(pointer)
}

#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitPatchCommitter {
  pub name: String,
  pub email: String,
  pub timestamp: u64,
  pub timezone_offset: i64,
}

pub fn get_git_patch_committer(event: &Event) -> Option<GitPatchCommitter> {
  let tag = first(&event.tags, "committer")?;
  let timestamp = part(tag, 3)?.trim().parse::<f64>().ok()?;
  let offset = part(tag, 4)?.trim().parse::<f64>().ok()?;
  if !(0.0..=9_007_199_254_740_991.0).contains(&timestamp)
    || timestamp.fract() != 0.0
    || offset.fract() != 0.0
  {
    return None;
  }
  Some(GitPatchCommitter {
    name: tag[1].clone(),
    email: tag[2].clone(),
    timestamp: timestamp as u64,
    timezone_offset: offset as i64,
  })
}

pub fn get_git_pull_request_subject(event: &Event) -> Option<&str> {
  text(event, "subject")
}
pub fn get_git_pull_request_labels(event: &Event) -> Vec<String> {
  values(event, "t")
}
pub fn get_git_pull_request_tip_commit(event: &Event) -> Option<&str> {
  text(event, "c")
}
pub fn get_git_pull_request_clone_urls(event: &Event) -> Vec<String> {
  named(&event.tags, "clone")
    .flat_map(|t| &t[1..])
    .filter(|s| !s.trim().is_empty())
    .cloned()
    .collect()
}
pub fn get_git_pull_request_branch_name(event: &Event) -> Option<&str> {
  text(event, "branch-name")
}
pub fn get_git_pull_request_merge_base(event: &Event) -> Option<&str> {
  text(event, "merge-base")
}
pub fn get_git_pull_request_update_tip_commit(event: &Event) -> Option<&str> {
  get_git_pull_request_tip_commit(event)
}
pub fn get_git_pull_request_update_clone_urls(event: &Event) -> Vec<String> {
  get_git_pull_request_clone_urls(event)
}
pub fn get_git_pull_request_update_target(event: &Event) -> Option<&str> {
  text(event, "E").filter(|s| is_hex_key(s))
}
pub fn get_git_pull_request_update_author(event: &Event) -> Option<&str> {
  text(event, "P").filter(|s| is_hex_key(s))
}
pub fn get_git_pull_request_patch_id(event: &Event) -> Option<&str> {
  text(event, "e").filter(|s| is_hex_key(s))
}
pub fn get_git_pull_request_update_pointer(event: &Event) -> Option<EventPointer> {
  let mut pointer = get_event_pointer_from_e_tag(first(&event.tags, "E")?)?;
  pointer.author = get_git_pull_request_update_author(event).map(str::to_owned);
  Some(pointer)
}
pub fn get_git_pull_request_patch_pointer(event: &Event) -> Option<EventPointer> {
  get_event_pointer_from_e_tag(first(&event.tags, "e")?)
}
fn has_fetchable_tip(event: &Event) -> bool {
  get_git_pull_request_tip_commit(event).is_some_and(is_git_commit_id)
    && !get_git_pull_request_clone_urls(event).is_empty()
    && get_git_pull_request_merge_base(event).is_none_or(is_git_commit_id)
}
pub fn is_valid_git_pull_request(event: &Event) -> bool {
  event.kind == GIT_PULL_REQUEST_KIND
    && get_git_repository_reference(event).is_some()
    && has_fetchable_tip(event)
}
pub fn is_valid_git_pull_request_update(event: &Event) -> bool {
  event.kind == GIT_PULL_REQUEST_UPDATE_KIND
    && get_git_pull_request_update_target(event).is_some()
    && get_git_pull_request_update_author(event).is_some()
    && has_fetchable_tip(event)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitPullRequestState {
  pub event: Event,
  pub tip_commit: String,
  pub clone_urls: Vec<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub merge_base: Option<String>,
}
pub fn get_git_pull_request_state(event: &Event) -> Option<GitPullRequestState> {
  Some(GitPullRequestState {
    tip_commit: get_git_pull_request_tip_commit(event)?.to_owned(),
    event: event.clone(),
    clone_urls: get_git_pull_request_clone_urls(event),
    merge_base: get_git_pull_request_merge_base(event).map(str::to_owned),
  })
}

#[derive(Clone, Copy, Debug, Default, Hash, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GitStatus {
  #[default]
  Open,
  Applied,
  Closed,
  Draft,
}
pub static GIT_STATUS_KIND_MAP: LazyLock<HashMap<GitStatus, u64>> = LazyLock::new(|| {
  HashMap::from([
    (GitStatus::Open, GIT_STATUS_OPEN_KIND),
    (GitStatus::Applied, GIT_STATUS_APPLIED_KIND),
    (GitStatus::Closed, GIT_STATUS_CLOSED_KIND),
    (GitStatus::Draft, GIT_STATUS_DRAFT_KIND),
  ])
});
pub fn is_valid_git_status(event: &Event) -> bool {
  GIT_STATUS_KINDS.contains(&event.kind) && get_git_status_root_id(event).is_some()
}
pub fn get_git_status_type(event: &Event) -> Option<GitStatus> {
  match event.kind {
    GIT_STATUS_OPEN_KIND => Some(GitStatus::Open),
    GIT_STATUS_APPLIED_KIND => Some(GitStatus::Applied),
    GIT_STATUS_CLOSED_KIND => Some(GitStatus::Closed),
    GIT_STATUS_DRAFT_KIND => Some(GitStatus::Draft),
    _ => None,
  }
}
pub fn get_git_status_root_id(event: &Event) -> Option<&str> {
  let tags = || named(&event.tags, "e");
  let root = tags()
    .find(|t| part(t, 3) == Some("root"))
    .or_else(|| tags().find(|t| part(t, 3).is_none()))?;
  part(root, 1).filter(|s| is_hex_key(s))
}
pub fn get_git_status_applied_patch_ids(event: &Event) -> Vec<String> {
  values(event, "q")
    .into_iter()
    .filter(|s| is_hex_key(s))
    .collect()
}
pub fn get_git_status_merge_commit(event: &Event) -> Option<&str> {
  text(event, "merge-commit")
}
pub fn get_git_status_accepted_revision_id(event: &Event) -> Option<&str> {
  let reply = named(&event.tags, "e").find(|t| part(t, 3) == Some("reply"))?;
  part(reply, 1).filter(|s| is_hex_key(s))
}
pub fn get_git_status_applied_commits(event: &Event) -> Vec<String> {
  named(&event.tags, "applied-as-commits")
    .flat_map(|t| &t[1..])
    .filter(|s| is_git_commit_id(s))
    .cloned()
    .collect()
}
pub fn get_git_current_status_event(
  root: &Event,
  statuses: &[Event],
  maintainers: &[String],
) -> Option<Event> {
  statuses
    .iter()
    .filter(|s| {
      GIT_STATUS_KINDS.contains(&s.kind)
        && get_git_status_root_id(s) == Some(&root.id)
        && (s.pubkey == root.pubkey || maintainers.contains(&s.pubkey))
    })
    .min_by(|a, b| compare_events_newest_first(a, b))
    .cloned()
}
pub fn get_git_current_status(
  root: &Event,
  statuses: &[Event],
  maintainers: &[String],
) -> GitStatus {
  get_git_current_status_event(root, statuses, maintainers)
    .as_ref()
    .and_then(get_git_status_type)
    .unwrap_or_default()
}
#[cfg(test)]
mod tests {
  use super::super::event;
  use super::*;
  use crate::helpers::{CachedEvent, set_hidden_tags_cache};

  #[test]
  fn git_grasp_lists_keep_canonical_websocket_servers() {
    let mut list = event(
      GIT_GRASP_LIST_KIND,
      &[
        &["g", "wss://grasp.example"],
        &["g", "ws://localhost:7334"],
        &["g", "https://grasp.example"],
        &["g", "not a url"],
      ],
    );
    assert_eq!(GIT_GRASP_LIST_KIND, 10317);
    assert!(is_valid_git_grasp_list(&list));
    assert_eq!(
      get_git_grasp_servers(&list),
      ["wss://grasp.example/", "ws://localhost:7334/"]
    );
    list.kind = 1;
    assert!(!is_valid_git_grasp_list(&list));
    assert!(get_git_grasp_servers(&list).is_empty());
  }

  #[test]
  fn git_authors_and_favorite_repositories_see_unlocked_lists_first() {
    let public = "a".repeat(64);
    let hidden = "b".repeat(64);
    let mut authors = CachedEvent::new(event(
      GIT_AUTHORS_KIND,
      &[&["p", &public, "wss://relay.example"]],
    ));
    assert_eq!(GIT_AUTHORS_KIND, 10017);
    assert!(is_valid_git_authors_list(&authors));
    assert!(!is_valid_favorite_git_repos_list(&authors));
    assert_eq!(
      get_git_authors(&authors, ReadListTags::Public)[0].pubkey,
      public
    );
    assert!(get_git_authors(&authors, ReadListTags::Hidden).is_empty());
    set_hidden_tags_cache(&mut authors, vec![vec!["p".into(), hidden.clone()]]).unwrap();
    assert_eq!(
      get_git_authors(&authors, ReadListTags::Hidden)[0].pubkey,
      hidden
    );
    assert_eq!(
      get_git_authors(&authors, ReadListTags::All)
        .iter()
        .map(|p| &p.pubkey)
        .collect::<Vec<_>>(),
      [&hidden, &public]
    );
    let mut repos = CachedEvent::new(event(
      FAVORITE_GIT_REPOS_KIND,
      &[
        &["a", &format!("30617:{public}:applesauce")],
        &["a", &format!("30023:{public}:article")],
      ],
    ));
    assert_eq!(FAVORITE_GIT_REPOS_KIND, 10018);
    assert_eq!(REPOSITORY_ANNOUNCEMENT_KIND, 30617);
    assert!(is_valid_favorite_git_repos_list(&repos));
    assert!(!is_valid_git_authors_list(&repos));
    assert_eq!(
      get_favorite_git_repos_pointers(&repos, ReadListTags::Public).len(),
      1
    );
    set_hidden_tags_cache(
      &mut repos,
      vec![vec!["a".into(), format!("30617:{hidden}:hidden")]],
    )
    .unwrap();
    assert_eq!(
      get_favorite_git_repos_pointers(&repos, ReadListTags::All)
        .into_iter()
        .map(|p| p.identifier)
        .collect::<Vec<_>>(),
      ["hidden", "applesauce"]
    );
  }

  #[test]
  fn git_announcements_validate_metadata_and_preserve_upstream_coordinates() {
    let key = "A".repeat(64);
    let mut repo = event(
      GIT_REPOSITORY_KIND,
      &[
        &["d", "applesauce"],
        &["name", "Applesauce"],
        &["description", "Nostr tools"],
        &["web", "https://site.test", "https://other.test"],
        &["web", "", "ignored"],
        &["clone", "https://git.example/applesauce.git"],
        &["relays", "wss://relay.example", "https://mirror.example"],
        &["r", "doc"],
        &["r", "abc123", "euc"],
        &["maintainers", "bad"],
        &["t", "typescript"],
        &[
          "u",
          &format!("30617:{key}:up:stream"),
          "wss://relay.example.com",
        ],
      ],
    );
    assert_eq!(GIT_REPOSITORY_KIND, 30617);
    assert!(is_valid_git_repository(&repo));
    assert_eq!(get_git_repository_identifier(&repo), Some("applesauce"));
    assert_eq!(get_git_repository_name(&repo), Some("Applesauce"));
    assert_eq!(get_git_repository_description(&repo), Some("Nostr tools"));
    assert_eq!(
      get_git_repository_web_urls(&repo),
      ["https://site.test", "https://other.test"]
    );
    assert_eq!(
      get_git_repository_clone_urls(&repo),
      ["https://git.example/applesauce.git"]
    );
    assert_eq!(
      get_git_repository_relays(&repo),
      ["wss://relay.example/", "wss://mirror.example/"]
    );
    assert_eq!(
      get_git_repository_earliest_unique_commit(&repo),
      Some("abc123")
    );
    assert_eq!(get_git_repository_maintainers(&repo), [repo.pubkey.clone()]);
    assert_eq!(get_git_repository_hashtags(&repo), ["typescript"]);
    let upstream = get_git_repository_upstream(&repo).unwrap();
    assert_eq!(upstream.identifier, "up:stream");
    assert_eq!(upstream.pubkey, key.to_lowercase());
    assert_eq!(upstream.relays, ["wss://relay.example.com/"]);
    repo.tags.last_mut().unwrap().pop();
    assert!(
      get_git_repository_upstream(&repo)
        .unwrap()
        .relays
        .is_empty()
    );
    for invalid in [
      format!("30023:{key}:wrong"),
      "30617:bad:applesauce".into(),
      format!("30617:{key}:"),
    ] {
      repo.tags.last_mut().unwrap()[1] = invalid;
      assert_eq!(get_git_repository_upstream(&repo), None);
    }
    repo
      .tags
      .push(vec!["maintainers".into(), key.clone(), repo.pubkey.clone()]);
    assert_eq!(
      get_git_repository_maintainers(&repo),
      [key, repo.pubkey.clone()]
    );
    repo.tags.remove(0);
    assert!(!is_valid_git_repository(&repo));
    assert!(get_git_repository_maintainers(&repo).is_empty());
    assert!(get_git_repository_web_urls(&repo).is_empty());
    assert!(get_git_repository_earliest_unique_commit(&repo).is_none());
    assert!(get_git_repository_upstream(&repo).is_none());
  }

  #[test]
  fn git_issues_and_patch_mail_preserve_subjects_revisions_and_committer_details() {
    let author = "a".repeat(64);
    let address = format!("30617:{author}:applesauce");
    let issue = event(
      GIT_ISSUE_KIND,
      &[
        &["a", "invalid"],
        &["a", &address, "wss://relay.example.com"],
        &["subject", "Bug"],
        &["t", "bug"],
      ],
    );
    assert_eq!(GIT_ISSUE_KIND, 1621);
    assert!(is_valid_git_issue(&issue));
    assert!(!is_valid_git_issue(&event(GIT_ISSUE_KIND, &[])));
    assert_eq!(
      get_git_repository_reference(&issue),
      Some(AddressPointer {
        kind: 30617,
        pubkey: author.clone(),
        identifier: "applesauce".into(),
        relays: vec!["wss://relay.example.com/".into()]
      })
    );
    assert_eq!(get_git_issue_subject(&issue), Some("Bug"));
    assert_eq!(get_git_issue_labels(&issue), ["bug"]);
    let mut patch = event(
      GIT_PATCH_KIND,
      &[
        &["a", &address],
        &["t", "root"],
        &["t", "fix"],
        &["commit", "abcdef"],
        &["parent-commit", "abc"],
        &["commit-pgp-sig", ""],
        &["committer", "A", "a@b", "100", "-60"],
        &["e", &issue.id, "wss://relay.example.com", "reply", &author],
      ],
    );
    assert_eq!(GIT_PATCH_KIND, 1617);
    assert!(is_valid_git_patch(&patch));
    assert!(is_git_patch_root(&patch));
    assert!(!is_git_patch_root_revision(&patch));
    assert!(get_git_patch_subject(&patch).is_none());
    patch.content = "From: A\r\nSubject: [PATCH 2/2] Fix the\r\n\tthing\r\n\r\npatch body".into();
    assert_eq!(
      get_git_patch_subject(&patch).as_deref(),
      Some("Fix the thing")
    );
    patch.content = "Subject: [PATCH]".into();
    assert_eq!(get_git_patch_subject(&patch), None);
    patch.content = "Subject:\tSubject without prefix".into();
    assert_eq!(
      get_git_patch_subject(&patch).as_deref(),
      Some("Subject without prefix")
    );
    patch.tags[1][1] = "root-revision".into();
    assert!(is_git_patch_root_revision(&patch));
    assert!(is_git_patch_root(&patch));
    assert_eq!(get_git_patch_labels(&patch), ["fix"]);
    assert_eq!(get_git_patch_commit(&patch), Some("abcdef"));
    assert_eq!(get_git_patch_parent_commit(&patch), Some("abc"));
    assert_eq!(get_git_patch_commit_signature(&patch), Some(""));
    assert_eq!(
      get_git_patch_previous_pointer(&patch),
      Some(EventPointer {
        id: issue.id,
        author: Some(author),
        relays: vec!["wss://relay.example.com/".into()],
        ..Default::default()
      })
    );
    assert!(get_git_patch_previous_pointer(&event(1617, &[&["e", "bad", "", "reply"]])).is_none());
    assert_eq!(
      get_git_patch_committer(&patch),
      Some(GitPatchCommitter {
        name: "A".into(),
        email: "a@b".into(),
        timestamp: 100,
        timezone_offset: -60
      })
    );
    for (time, zone) in [
      ("bad", "0"),
      ("100", "0.1"),
      ("1.2", "0"),
      ("-1", "0"),
      ("9007199254740992", "0"),
      ("100", ""),
    ] {
      assert!(
        get_git_patch_committer(&event(1617, &[&["committer", "A", "a@b", time, zone]])).is_none()
      );
    }
  }

  #[test]
  fn git_pull_request_updates_require_fetchable_tips_and_keep_safe_hints() {
    let id = "d".repeat(64);
    let author = "a".repeat(64);
    let tip = "C".repeat(40);
    let address = format!("30617:{author}:applesauce");
    let url = "https://git.example/a.git";
    let mut pr = event(
      GIT_PULL_REQUEST_KIND,
      &[
        &["a", &address],
        &["subject", "Feature"],
        &["c", &tip],
        &["clone", "", url, " "],
        &["branch-name", "main"],
        &["t", "feature"],
        &["merge-base", &id],
      ],
    );
    assert_eq!(GIT_PULL_REQUEST_KIND, 1618);
    assert!(is_git_commit_id(&tip) && is_git_commit_id(&id));
    assert!(!is_git_commit_id(&"z".repeat(40)));
    assert!(!is_git_commit_id("bad"));
    assert!(is_valid_git_pull_request(&pr));
    assert_eq!(get_git_pull_request_subject(&pr), Some("Feature"));
    assert_eq!(get_git_pull_request_tip_commit(&pr), Some(tip.as_str()));
    assert_eq!(get_git_pull_request_clone_urls(&pr), [url]);
    assert_eq!(get_git_pull_request_branch_name(&pr), Some("main"));
    assert_eq!(get_git_pull_request_labels(&pr), ["feature"]);
    assert_eq!(get_git_pull_request_merge_base(&pr), Some(id.as_str()));
    let state = get_git_pull_request_state(&pr).unwrap();
    assert_eq!(
      (
        state.event,
        state.tip_commit,
        state.merge_base,
        state.clone_urls
      ),
      (pr.clone(), tip.clone(), Some(id.clone()), vec![url.into()])
    );
    for index in [2, 3, 6] {
      let mut bad = pr.clone();
      bad.tags[index].truncate(1);
      bad.tags[index].push(if index == 3 { "  " } else { "bad" }.into());
      assert!(!is_valid_git_pull_request(&bad));
    }
    pr.kind = GIT_PULL_REQUEST_UPDATE_KIND;
    assert_eq!(GIT_PULL_REQUEST_UPDATE_KIND, 1619);
    assert!(!is_valid_git_pull_request_update(&pr));
    pr.tags.extend(
      event(
        1,
        &[
          &["E", &id, "wss://relay.example.com"],
          &["P", &author],
          &["e", &id, "wss://patch.example.com"],
        ],
      )
      .tags,
    );
    assert!(is_valid_git_pull_request_update(&pr));
    assert_eq!(
      get_git_pull_request_update_author(&pr),
      Some(author.as_str())
    );
    assert_eq!(get_git_pull_request_update_target(&pr), Some(id.as_str()));
    assert_eq!(
      get_git_pull_request_update_tip_commit(&pr),
      Some(tip.as_str())
    );
    assert_eq!(get_git_pull_request_update_clone_urls(&pr), [url]);
    assert_eq!(get_git_pull_request_patch_id(&pr), Some(id.as_str()));
    assert_eq!(
      get_git_pull_request_update_pointer(&pr),
      Some(EventPointer {
        id: id.clone(),
        author: Some(author),
        relays: vec!["wss://relay.example.com/".into()],
        ..Default::default()
      })
    );
    assert_eq!(
      get_git_pull_request_patch_pointer(&pr),
      Some(EventPointer {
        id,
        relays: vec!["wss://patch.example.com/".into()],
        ..Default::default()
      })
    );
    pr.tags[8][1] = "bad".into();
    assert!(!is_valid_git_pull_request_update(&pr));
    pr.tags[7][1] = "bad".into();
    assert!(get_git_pull_request_update_target(&pr).is_none());
  }

  #[test]
  fn git_status_prefers_latest_authorized_root_and_lowest_id_on_ties() {
    let root = event(GIT_ISSUE_KIND, &[]);
    let patch = "f".repeat(64);
    let tip = "c".repeat(40);
    let mut applied = event(
      GIT_STATUS_APPLIED_KIND,
      &[
        &["e", &patch, "", "reply"],
        &["e", &root.id, "", "root"],
        &["q", &patch],
        &["q", "bad"],
        &["applied-as-commits", "bad", &tip, &patch],
        &["merge-commit", &tip],
      ],
    );
    assert_eq!(GIT_STATUS_KINDS, [1630, 1631, 1632, 1633]);
    for (status, kind) in [
      (GitStatus::Open, GIT_STATUS_OPEN_KIND),
      (GitStatus::Applied, GIT_STATUS_APPLIED_KIND),
      (GitStatus::Closed, GIT_STATUS_CLOSED_KIND),
      (GitStatus::Draft, GIT_STATUS_DRAFT_KIND),
    ] {
      assert_eq!(GIT_STATUS_KIND_MAP[&status], kind);
      assert_eq!(get_git_status_type(&event(kind, &[])), Some(status));
    }
    assert!(is_valid_git_status(&applied));
    assert!(!is_valid_git_status(&event(GIT_STATUS_OPEN_KIND, &[])));
    assert!(!is_valid_git_status(&event(
      GIT_STATUS_OPEN_KIND,
      &[&["e", &root.id, "", "reply"]]
    )));
    assert_eq!(get_git_status_type(&root), None);
    assert_eq!(get_git_status_root_id(&applied), Some(root.id.as_str()));
    assert_eq!(
      get_git_status_accepted_revision_id(&applied),
      Some(patch.as_str())
    );
    assert_eq!(
      get_git_status_applied_patch_ids(&applied),
      std::slice::from_ref(&patch)
    );
    assert_eq!(
      get_git_status_applied_commits(&applied),
      [tip.clone(), patch.clone()]
    );
    assert_eq!(get_git_status_merge_commit(&applied), Some(tip.as_str()));
    assert_eq!(get_git_current_status(&root, &[], &[]), GitStatus::Open);
    let mut closed = event(GIT_STATUS_CLOSED_KIND, &[&["e", &root.id]]);
    closed.id = "1".repeat(64);
    let mut draft = closed.clone();
    draft.id = "2".repeat(64);
    draft.kind = GIT_STATUS_DRAFT_KIND;
    applied.pubkey = patch.clone();
    applied.created_at += 1;
    let statuses = [draft, closed.clone(), applied.clone()];
    assert_eq!(
      get_git_current_status_event(&root, &statuses, &[]),
      Some(closed)
    );
    assert_eq!(
      get_git_current_status(&root, &statuses, &[]),
      GitStatus::Closed
    );
    assert_eq!(
      get_git_current_status(&root, &statuses, &[patch]),
      GitStatus::Applied
    );
  }

  #[test]
  fn optional_git_tags_reject_partial_mail_and_missing_update_coordinates() {
    let repo = event(GIT_REPOSITORY_KIND, &[&["d", "project"]]);
    assert!(get_git_repository_earliest_unique_commit(&repo).is_none());
    assert!(get_git_repository_upstream(&repo).is_none());
    let patch = event(GIT_PATCH_KIND, &[]);
    assert_eq!(get_git_patch_previous_pointer(&patch), None);
    assert_eq!(get_git_patch_committer(&patch), None);
    for tag in [
      &["committer", "name", "mail"][..],
      &["committer", "name", "mail", "0", "not-a-number"],
    ] {
      assert_eq!(
        get_git_patch_committer(&event(GIT_PATCH_KIND, &[tag])),
        None
      );
    }
    let update = event(GIT_PULL_REQUEST_UPDATE_KIND, &[]);
    assert_eq!(get_git_pull_request_update_pointer(&update), None);
    assert_eq!(get_git_pull_request_patch_pointer(&update), None);
    assert_eq!(get_git_pull_request_state(&update), None);
    assert_eq!(
      get_git_pull_request_update_pointer(&event(GIT_PULL_REQUEST_UPDATE_KIND, &[&["E", "bad"]])),
      None
    );
    assert_eq!(
      get_git_status_accepted_revision_id(&event(GIT_STATUS_OPEN_KIND, &[])),
      None
    );
  }
}
