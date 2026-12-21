use super::*;
use indexmap::IndexSet;
use std::collections::HashSet;

fn check_commit(commit: &str) -> Outcome {
  if !common::is_git_commit_id(commit) {
    return Err(FactoryError::Invalid("Invalid Git commit id"));
  }
  Ok(())
}
fn check_id(id: &str) -> Outcome {
  if !core::is_hex_key(id) {
    return Err(FactoryError::Invalid("Invalid patch id"));
  }
  Ok(())
}

pub fn replace_git_commit_references(tags: &mut Tags, name: &str, commits: &[String]) {
  let mut old = tags
    .iter()
    .filter(|t| named(t, name))
    .flat_map(|t| t.iter().skip(1))
    .cloned()
    .collect::<HashSet<_>>();
  // Keep the repository reference when it has the same value as an applied commit.
  // Each old commit owns just the last matching discovery tag.
  tags.reverse();
  tags.retain(|t| !named(t, name) && !(named(t, "r") && t.get(1).is_some_and(|id| old.remove(id))));
  tags.reverse();
  let ids = commits.iter().collect::<IndexSet<_>>();
  if !ids.is_empty() {
    let mut tag = vec![name.to_owned()];
    tag.extend(ids.iter().copied().cloned());
    tags.push(tag);
    tags.extend(ids.into_iter().map(|id| pair("r", id)));
  }
}

fn single_commit(draft: &mut Draft, name: &str, commit: Option<&str>) -> Outcome {
  if let Some(value) = commit {
    check_commit(value)?;
  }
  let commits = commit.map(str::to_owned);
  replace_git_commit_references(&mut draft.tags, name, commits.as_slice());
  Ok(())
}

fn unique_tags(name: &str, values: &[String]) -> Tags {
  values
    .iter()
    .collect::<IndexSet<_>>()
    .into_iter()
    .map(|value| pair(name, value))
    .collect()
}

pub(crate) fn repository_commit(event: &Event) -> Option<&str> {
  let commit = event
    .tags
    .iter()
    .find(|t| named(t, "commit"))
    .and_then(|t| t.get(1));
  let repeated = event
    .tags
    .iter()
    .filter(|t| named(t, "r") && t.get(1) == commit)
    .nth(1)
    .is_some();
  event
    .tags
    .iter()
    .find(|t| named(t, "r") && (t.get(1) != commit || repeated))
    .and_then(|t| t.get(1))
    .map(String::as_str)
    .filter(|s| !s.is_empty())
}

pub mod git_thread {
  use super::*;

  pub(super) fn repository_tags(pointer: &AddressPointer) -> Tags {
    vec![
      core::create_a_tag_from_address_pointer(pointer),
      pair("p", &pointer.pubkey),
    ]
  }

  pub fn create_git_repository_tags(repo: &Address) -> Outcome<Tags> {
    if let Address::Event(event) = repo
      && !common::is_valid_git_repository(event)
    {
      return Err(FactoryError::Invalid("Expected a git repository event"));
    }
    let pointer = repo.pointer()?;
    if pointer.kind != common::GIT_REPOSITORY_KIND
      || pointer.identifier.is_empty()
      || !core::is_hex_key(&pointer.pubkey)
    {
      return Err(FactoryError::Invalid("Expected a git repository pointer"));
    }
    let mut tags = repository_tags(&pointer);
    if let Address::Event(event) = repo
      && let Some(commit) =
        common::get_git_repository_earliest_unique_commit(event).filter(|id| !id.is_empty())
    {
      tags.push(pair("r", commit));
    }
    Ok(tags)
  }

  pub fn set_git_thread_repository(draft: &mut Draft, repo: &Address) -> Outcome {
    replace_repository(draft, create_git_repository_tags(repo)?);
    Ok(())
  }

  pub(super) fn replace_repository(draft: &mut Draft, mut repository: Tags) {
    let owner = &repository[1][1];
    let old_owner = common::get_git_repository_reference_from_tags(&draft.tags).map(|p| p.pubkey);
    let known = draft
      .tags
      .iter()
      .filter(|t| named(t, "r"))
      .filter_map(|t| t.get(1))
      .collect::<HashSet<_>>();
    let mut commits = Vec::new();
    for tag in &draft.tags {
      if matches!(
        field(tag, 0),
        "commit" | "c" | "merge-commit" | "applied-as-commits"
      ) {
        let ids = tag.iter().skip(1).collect::<IndexSet<_>>();
        commits.extend(
          ids
            .into_iter()
            .filter(|id| known.contains(*id))
            .map(|id| pair("r", id)),
        );
      }
    }
    draft.tags.retain(|t| match field(t, 0) {
      "a" | "r" => false,
      "p" => t.get(1) != old_owner.as_ref() && t.get(1) != Some(owner),
      _ => true,
    });
    draft.tags.append(&mut commits);
    draft.tags.append(&mut repository);
  }
}

pub mod git_issue {
  use super::*;
  pub use git_thread::{
    create_git_repository_tags, set_git_thread_repository as set_git_issue_repository,
  };
  pub fn set_git_issue_subject(draft: &mut Draft, subject: Option<&str>) {
    optional(draft, "subject", subject);
  }
  pub fn add_git_issue_label(draft: &mut Draft, label: &str) {
    remove_git_issue_label(draft, label);
    draft.tags.push(pair("t", label));
  }
  pub fn remove_git_issue_label(draft: &mut Draft, label: &str) {
    remove(&mut draft.tags, "t", label);
  }
  pub fn set_git_issue_labels(draft: &mut Draft, labels: &[String]) {
    clear(&mut draft.tags, "t");
    draft.tags.extend(unique_tags("t", labels));
  }
}

pub mod git_patch {
  use super::*;

  #[derive(Clone, Copy, Debug, PartialEq, Eq)]
  pub enum GitPatchRoot {
    Root,
    RootRevision,
  }

  fn marker(value: &str) -> bool {
    matches!(value, "root" | "root-revision")
  }
  pub fn set_git_patch_root(draft: &mut Draft, root: Option<GitPatchRoot>) {
    draft
      .tags
      .retain(|t| !named(t, "t") || !marker(field(t, 1)));
    if let Some(root) = root {
      let label = match root {
        GitPatchRoot::Root => "root",
        GitPatchRoot::RootRevision => "root-revision",
      };
      draft.tags.push(pair("t", label));
    }
  }
  pub fn set_git_patch_labels(draft: &mut Draft, labels: &[String]) {
    draft.tags.retain(|t| !named(t, "t") || marker(field(t, 1)));
    draft.tags.extend(
      unique_tags("t", labels)
        .into_iter()
        .filter(|t| !marker(field(t, 1))),
    );
  }
  pub fn set_git_patch_previous(draft: &mut Draft, previous: Option<&EventPointer>) -> Outcome {
    if let Some(patch) = previous {
      check_id(&patch.id)?;
    }
    draft
      .tags
      .retain(|tag| !named(tag, "e") || field(tag, 3) != "reply");
    if let Some(patch) = previous {
      let mut tag = vec![
        "e".into(),
        patch.id.clone(),
        patch.relays.first().cloned().unwrap_or_default(),
        "reply".into(),
      ];
      tag.extend(patch.author.as_ref().filter(|s| !s.is_empty()).cloned());
      draft.tags.push(tag);
    }
    Ok(())
  }
  pub fn set_git_patch_commit(draft: &mut Draft, commit: Option<&str>) -> Outcome {
    single_commit(draft, "commit", commit)
  }
  pub fn set_git_patch_parent_commit(draft: &mut Draft, commit: Option<&str>) -> Outcome {
    if let Some(commit) = commit {
      check_commit(commit)?;
    }
    optional(draft, "parent-commit", commit);
    Ok(())
  }
  pub fn set_git_patch_commit_signature(draft: &mut Draft, signature: Option<&str>) {
    optional(draft, "commit-pgp-sig", signature);
  }
  pub fn set_git_patch_committer(
    draft: &mut Draft,
    committer: Option<&common::GitPatchCommitter>,
  ) -> Outcome {
    if let Some(c) = committer {
      if c.timestamp > 9_007_199_254_740_991 {
        return Err(FactoryError::Invalid("Invalid committer timestamp"));
      }
      singleton(
        &mut draft.tags,
        vec![
          "committer".into(),
          c.name.clone(),
          c.email.clone(),
          c.timestamp.to_string(),
          c.timezone_offset.to_string(),
        ],
      );
    } else {
      clear(&mut draft.tags, "committer");
    }
    Ok(())
  }
}

pub mod git_pull_request {
  use super::*;

  #[derive(Clone, Debug)]
  pub enum GitPatchTarget {
    Id(String),
    Event(Event),
  }

  impl From<&str> for GitPatchTarget {
    fn from(id: &str) -> Self {
      Self::Id(id.into())
    }
  }
  impl From<String> for GitPatchTarget {
    fn from(id: String) -> Self {
      Self::Id(id)
    }
  }
  impl From<&Event> for GitPatchTarget {
    fn from(event: &Event) -> Self {
      Self::Event(event.clone())
    }
  }

  pub fn set_git_pull_request_tip_commit(draft: &mut Draft, commit: &str) -> Outcome {
    check_commit(commit)?;
    set(draft, "c", commit);
    Ok(())
  }
  pub fn set_git_pull_request_clone_urls(draft: &mut Draft, urls: &[String]) -> Outcome {
    if urls.is_empty() || urls.iter().any(|url| url.trim().is_empty()) {
      return Err(FactoryError::Invalid("Expected at least one clone URL"));
    }
    clear(&mut draft.tags, "clone");
    let mut tag = vec!["clone".into()];
    tag.extend(urls.iter().collect::<IndexSet<_>>().into_iter().cloned());
    draft.tags.push(tag);
    Ok(())
  }
  pub fn set_git_pull_request_branch_name(draft: &mut Draft, name: Option<&str>) {
    optional(draft, "branch-name", name);
  }
  pub fn set_git_pull_request_merge_base(draft: &mut Draft, commit: Option<&str>) -> Outcome {
    if let Some(commit) = commit {
      check_commit(commit)?;
    }
    optional(draft, "merge-base", commit);
    Ok(())
  }
  pub fn set_git_pull_request_patch(draft: &mut Draft, patch: Option<&GitPatchTarget>) -> Outcome {
    let id = match patch {
      Some(GitPatchTarget::Event(event)) => {
        if !common::is_valid_git_patch(event) || !common::is_git_patch_root(event) {
          return Err(FactoryError::Invalid("Expected a root patch"));
        }
        Some(event.id.as_str())
      }
      Some(GitPatchTarget::Id(id)) => Some(id.as_str()),
      None => None,
    };
    if let Some(id) = id {
      check_id(id)?;
    }
    optional(draft, "e", id);
    Ok(())
  }
  pub fn set_git_pull_request_update_target(
    draft: &mut Draft,
    pr: &Event,
    relay: Option<&str>,
  ) -> Outcome {
    if !common::is_valid_git_pull_request(pr)
      || !core::is_hex_key(&pr.id)
      || !core::is_hex_key(&pr.pubkey)
    {
      return Err(FactoryError::Invalid("Expected a valid pull request"));
    }
    let repository = common::get_git_repository_reference(pr)
      .expect("A valid pull request references a repository");
    git_thread::replace_repository(draft, git_thread::repository_tags(&repository));
    let owner = repository.pubkey;
    let old_author = draft
      .tags
      .iter()
      .find(|t| named(t, "P"))
      .and_then(|t| t.get(1))
      .cloned();
    draft.tags.retain(|t| match field(t, 0) {
      "E" | "P" | "r" => false,
      "p" => t.get(1) != old_author.as_ref() || field(t, 1) == owner,
      _ => true,
    });
    if let Some(tag) = pr.tags.iter().find(|t| named(t, "r"))
      && !field(tag, 1).is_empty()
    {
      draft.tags.push(pair("r", field(tag, 1)));
    }
    ensure_author(&mut draft.tags, &pr.pubkey);
    draft.tags.push(vec![
      "E".into(),
      pr.id.clone(),
      relay.unwrap_or_default().into(),
    ]);
    draft.tags.push(pair("P", &pr.pubkey));
    Ok(())
  }
}

fn ensure_author(tags: &mut Tags, pubkey: &str) {
  if !tags.iter().any(|t| matches(t, "p", pubkey)) {
    tags.push(pair("p", pubkey));
  }
}

pub mod git_status {
  use super::*;

  #[derive(Clone, Debug)]
  pub enum AppliedPatch {
    Id(String),
    Pointer(EventPointer),
  }
  impl From<&str> for AppliedPatch {
    fn from(id: &str) -> Self {
      Self::Id(id.into())
    }
  }
  impl From<String> for AppliedPatch {
    fn from(id: String) -> Self {
      Self::Id(id)
    }
  }
  impl From<EventPointer> for AppliedPatch {
    fn from(p: EventPointer) -> Self {
      Self::Pointer(p)
    }
  }

  fn reference<'a>(tags: &'a [Tag], marker: &str) -> Option<&'a Tag> {
    tags.iter().find(|t| named(t, "e") && field(t, 3) == marker)
  }
  fn root_target(event: &Event) -> bool {
    common::is_valid_git_issue(event)
      || common::is_valid_git_pull_request(event)
      || (common::is_valid_git_patch(event)
        && common::is_git_patch_root(event)
        && !common::is_git_patch_root_revision(event))
  }
  fn ref_tag(event: &Event, relay: Option<&str>, marker: &str) -> Tag {
    vec![
      "e".into(),
      event.id.clone(),
      relay.unwrap_or_default().into(),
      marker.into(),
      event.pubkey.clone(),
    ]
  }

  pub fn set_git_status_root(draft: &mut Draft, root: &Event, relay: Option<&str>) -> Outcome {
    if !root_target(root) || !core::is_hex_key(&root.id) || !core::is_hex_key(&root.pubkey) {
      return Err(FactoryError::Invalid(
        "Expected an issue, pull request or original root patch",
      ));
    }
    let repo = common::get_git_repository_reference(root)
      .expect("A valid status target references a repository");
    let old_root = reference(&draft.tags, "root");
    let changed = old_root.is_some_and(|tag| field(tag, 1) != root.id);
    let old_people = [
      common::get_git_repository_reference_from_tags(&draft.tags).map(|p| p.pubkey),
      old_root.and_then(|t| t.get(4)).cloned(),
      reference(&draft.tags, "reply")
        .and_then(|t| t.get(4))
        .cloned(),
    ];
    // Moving to a new thread invalidates its accepted revision and applied commits.
    draft.tags.retain(|tag| match field(tag, 0) {
      "a" | "r" => false,
      "e" => field(tag, 3) != "root" && !(changed && field(tag, 3) == "reply"),
      "q" | "merge-commit" | "applied-as-commits" => !changed,
      "p" => !changed || !old_people.iter().any(|key| key.as_ref() == tag.get(1)),
      _ => true,
    });
    draft.tags.push(ref_tag(root, relay, "root"));
    draft
      .tags
      .push(core::create_a_tag_from_address_pointer(&repo));
    if let Some(commit) = repository_commit(root) {
      draft.tags.push(pair("r", commit));
    }
    ensure_author(&mut draft.tags, &root.pubkey);
    ensure_author(&mut draft.tags, &repo.pubkey);
    let commits = draft
      .tags
      .iter()
      .filter(|t| matches!(field(t, 0), "merge-commit" | "applied-as-commits"))
      .flat_map(|t| t.iter().skip(1))
      .map(|id| pair("r", id))
      .collect::<Vec<_>>();
    draft.tags.extend(commits);
    Ok(())
  }

  pub fn set_git_status_applied_patches(draft: &mut Draft, patches: &[AppliedPatch]) -> Outcome {
    let mut tags = Vec::with_capacity(patches.len());
    for patch in patches {
      let tag = match patch {
        AppliedPatch::Id(id) => pair("q", id),
        AppliedPatch::Pointer(pointer) => {
          let mut tag = vec![
            "q".into(),
            pointer.id.clone(),
            pointer.relays.first().cloned().unwrap_or_default(),
          ];
          tag.extend(pointer.author.as_ref().filter(|s| !s.is_empty()).cloned());
          tag
        }
      };
      check_id(&tag[1])?;
      tags.push(tag);
    }
    clear(&mut draft.tags, "q");
    draft.tags.extend(tags);
    Ok(())
  }

  pub fn set_git_status_accepted_revision(
    draft: &mut Draft,
    revision: Option<&Event>,
    relay: Option<&str>,
  ) -> Outcome {
    let root = reference(&draft.tags, "root");
    let repo = common::get_git_repository_reference_from_tags(&draft.tags);
    if let Some(event) = revision {
      if !common::is_valid_git_patch(event)
        || !common::is_git_patch_root_revision(event)
        || !core::is_hex_key(&event.id)
        || !core::is_hex_key(&event.pubkey)
      {
        return Err(FactoryError::Invalid("Expected a revision root patch"));
      }
      let previous = reference(&event.tags, "reply").and_then(|tag| tag.get(1));
      if root.is_none_or(|tag| tag.get(1) != previous) {
        return Err(FactoryError::Invalid(
          "Revision must reference the status root",
        ));
      }
      let original = repo.as_ref().map(|p| (&p.pubkey, &p.identifier));
      let current = common::get_git_repository_reference(event);
      if original != current.as_ref().map(|p| (&p.pubkey, &p.identifier)) {
        return Err(FactoryError::Invalid(
          "Revision must belong to the status repository",
        ));
      }
    }
    let author = root.and_then(|tag| tag.get(4)).cloned();
    let owner = repo.as_ref().map(|p| &p.pubkey);
    let previous = reference(&draft.tags, "reply")
      .and_then(|tag| tag.get(4))
      .cloned();
    draft.tags.retain(|tag| match field(tag, 0) {
      "e" => field(tag, 3) != "reply",
      "p" => {
        tag.get(1) != previous.as_ref() || tag.get(1) == author.as_ref() || tag.get(1) == owner
      }
      _ => true,
    });
    if let Some(revision) = revision {
      draft.tags.push(ref_tag(revision, relay, "reply"));
      ensure_author(&mut draft.tags, &revision.pubkey);
    }
    Ok(())
  }
  pub fn set_git_status_merge_commit(draft: &mut Draft, commit: Option<&str>) -> Outcome {
    single_commit(draft, "merge-commit", commit)
  }
  pub fn set_git_status_applied_commits(draft: &mut Draft, commits: &[String]) -> Outcome {
    for commit in commits {
      check_commit(commit)?;
    }
    replace_git_commit_references(&mut draft.tags, "applied-as-commits", commits);
    Ok(())
  }
}
