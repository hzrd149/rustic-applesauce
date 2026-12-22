use super::*;
use crate::common::helpers as common;
use op::{git_issue as issue, git_patch as patch, git_pull_request as pr, git_status as status};

fn repo() -> AddressPointer {
  address(30617, "repo")
}
fn urls() -> Vec<String> {
  vec!["git@example.com:repo.git".into()]
}
fn ids() -> (String, String, String) {
  ("a".repeat(40), "b".repeat(40), "c".repeat(40))
}

#[tokio::test]
async fn git_repository_flattens_lists_normalizes_hints_and_preserves_tag_order() {
  let mut upstream = address(30617, "origin");
  upstream.relays = vec!["bad".into(), "wss://hint.example.com".into()];
  let announcement = from_draft(
    GitRepositoryFactory::create("repo")
      .name("Project")
      .description("Description")
      .set_web_urls(vec!["web".into()])
      .add_web_url("source")
      .add_web_url("source")
      .set_clone_urls(urls())
      .add_clone("https://git")
      .set_relays(vec!["wss://one".into()])
      .add_relay("wss://two")
      .earliest_unique_commit("abc123")
      .set_maintainers(vec!["a".into()])
      .maintainer("b")
      .set_hashtags(vec!["Topic".into()])
      .hashtag("#Git")
      .upstream(Some(upstream.clone()))
      .await
      .unwrap(),
  );
  assert_eq!(announcement.kind, 30617);
  let coord = format!("30617:{}:origin", upstream.pubkey);
  assert_eq!(
    announcement.tags,
    tags![
      ["d", "repo"],
      ["name", "Project"],
      ["description", "Description"],
      ["web", "web", "source"],
      ["clone", "git@example.com:repo.git", "https://git"],
      ["relays", "wss://one/", "wss://two/"],
      ["r", "abc123", "euc"],
      ["maintainers", "a", "b"],
      ["t", "topic"],
      ["t", "git"],
      ["u", coord, "wss://hint.example.com/"]
    ]
  );
  let edited = GitRepositoryFactory::modify(&announcement)
    .unwrap()
    .identifier("renamed")
    .name(None)
    .description(None)
    .remove_web_url("web")
    .remove_clone("https://git")
    .remove_relay("wss://two")
    .earliest_unique_commit(None)
    .remove_maintainer("a")
    .remove_hashtag("TOPIC")
    .upstream(None)
    .await
    .unwrap();
  assert_eq!(
    edited.tags,
    tags![
      ["d", "renamed"],
      ["t", "git"],
      ["web", "source"],
      ["clone", "git@example.com:repo.git"],
      ["relays", "wss://one/"],
      ["maintainers", "b"]
    ]
  );
  let mut duplicates = event(30617);
  duplicates.tags = tags![["d", "repo"], ["web", "1"], ["web", "2"], ["u", "old"]];
  let flat = GitRepositoryFactory::modify(&duplicates)
    .unwrap()
    .add_web_url("2")
    .set_clone_urls(vec![])
    .upstream(Some(address(30617, "origin")))
    .await
    .unwrap();
  assert_eq!(
    flat.tags,
    tags![["d", "repo"], ["web", "1", "2"], ["u", coord]]
  );
  let fresh = || GitRepositoryFactory::create("repo");
  assert!(fresh().add_relay("bad").await.is_err());
  assert!(fresh().remove_relay("bad").await.is_err());
  assert!(fresh().set_relays(vec!["bad".into()]).await.is_err());
  assert!(
    fresh()
      .upstream(Some(address(30023, "article")))
      .await
      .is_err()
  );
  assert!(fresh().upstream(Some(address(30617, ""))).await.is_err());
  assert!(GitRepositoryFactory::modify(&event(30617)).is_err());
}

#[tokio::test]
async fn git_issues_keep_unrelated_tags_when_switching_repositories() {
  let announcement = from_draft(
    GitRepositoryFactory::create("repo")
      .earliest_unique_commit("abc")
      .await
      .unwrap(),
  );
  let original = from_draft(
    GitIssueFactory::create(&announcement, None, "Body")
      .labels(vec!["bug".into(), "bug".into()])
      .await
      .unwrap(),
  );
  assert_eq!(original.kind, 1621);
  assert_eq!(original.content, "Body");
  assert_eq!(
    original.tags,
    tags![
      ["a", format!("30617:{}:repo", announcement.pubkey)],
      ["p", announcement.pubkey],
      ["r", "abc"],
      ["t", "bug"]
    ]
  );
  let mut changed = GitIssueFactory::modify(&original)
    .unwrap()
    .subject("Bug")
    .add_label("fix")
    .remove_label("bug")
    .await
    .unwrap();
  assert_eq!(changed.tags[3..], tags![["subject", "Bug"], ["t", "fix"]]);
  assert_eq!(original.tags[3], ["t", "bug"]);
  changed
    .tags
    .extend(tags![["p", "unrelated"], ["custom", "keep"]]);
  let mut other = address(30617, "other");
  other.pubkey = "c".repeat(64);
  issue::set_git_issue_repository(&mut changed, &other.clone().into()).unwrap();
  assert_eq!(
    changed.tags,
    tags![
      ["subject", "Bug"],
      ["t", "fix"],
      ["p", "unrelated"],
      ["custom", "keep"],
      ["a", format!("30617:{}:other", other.pubkey)],
      ["p", other.pubkey]
    ]
  );
}

#[tokio::test]
async fn git_patches_preserve_repository_commits_and_series_metadata() {
  let (a, b, c) = ids();
  let announcement = from_draft(
    GitRepositoryFactory::create("repo")
      .earliest_unique_commit(a.as_str())
      .await
      .unwrap(),
  );
  let committer = GitPatchCommitter {
    name: "Alice".into(),
    email: "alice@example.com".into(),
    timestamp: 100,
    timezone_offset: -60,
  };
  let root = from_draft(
    GitPatchFactory::create(&announcement, "Subject: [PATCH] Fix")
      .commit(a.as_str())
      .parent_commit(b.as_str())
      .committer(Some(committer.clone()))
      .commit_signature("")
      .labels(vec!["fix".into(), "fix".into(), "root-revision".into()])
      .await
      .unwrap(),
  );
  assert_eq!(root.kind, 1617);
  assert_eq!(common::get_git_patch_committer(&root), Some(committer));
  assert_eq!(common::get_git_patch_commit_signature(&root), Some(""));
  assert_eq!(common::get_git_patch_labels(&root), ["fix"]);
  assert_eq!(common::get_git_patch_parent_commit(&root), Some(b.as_str()));
  assert_eq!(
    root.tags.iter().filter(|t| op::matches(t, "r", &a)).count(),
    2
  );
  let next = from_draft(GitPatchFactory::next(&root, "Next").unwrap().await.unwrap());
  let revision = from_draft(
    GitPatchFactory::revision(&root, "Revision")
      .unwrap()
      .labels(vec!["new".into(), "new".into(), "root".into()])
      .await
      .unwrap(),
  );
  assert_eq!(
    common::get_git_patch_previous_pointer(&next).unwrap().id,
    root.id
  );
  assert_eq!(
    common::get_git_patch_previous_pointer(&revision)
      .unwrap()
      .id,
    root.id
  );
  assert!(!common::is_git_patch_root(&next));
  assert!(next.tags.contains(&op::pair("r", &a)));
  assert_eq!(revision.tags[revision.tags.len() - 1], ["t", "new"]);
  assert!(common::is_git_patch_root_revision(&revision));
  assert!(GitPatchFactory::revision(&revision, "bad").is_err());
  assert!(GitPatchFactory::revision(&next, "bad").is_err());
  let changed = GitPatchFactory::modify(&root)
    .unwrap()
    .commit(b.as_str())
    .await
    .unwrap();
  for id in [&a, &b] {
    assert!(changed.tags.contains(&op::pair("r", id)));
  }
  let cleared = GitPatchFactory::modify(&root)
    .unwrap()
    .commit(None)
    .parent_commit(None)
    .committer(None)
    .commit_signature(None)
    .await
    .unwrap();
  assert_eq!(
    cleared.tags,
    tags![
      ["a", format!("30617:{}:repo", root.pubkey)],
      ["p", root.pubkey],
      ["r", a],
      ["t", "root"],
      ["t", "fix"]
    ]
  );
  let mut other = from_draft(
    GitRepositoryFactory::create("other")
      .earliest_unique_commit(c.as_str())
      .await
      .unwrap(),
  );
  other.pubkey = "d".repeat(64);
  let moved = GitPatchFactory::modify(&root)
    .unwrap()
    .repository(&other)
    .commit(b.as_str())
    .await
    .unwrap();
  assert!(!moved.tags.contains(&op::pair("r", &a)));
  assert!(!moved.tags.contains(&op::pair("p", &root.pubkey)));
  for id in [&b, &c] {
    assert!(moved.tags.contains(&op::pair("r", id)));
  }
  let mut draft = blank_event_template(1617);
  patch::set_git_patch_previous(
    &mut draft,
    Some(&EventPointer {
      relays: vec!["relay".into()],
      ..root.id.clone().into()
    }),
  )
  .unwrap();
  assert_eq!(draft.tags, tags![["e", root.id, "relay", "reply"]]);
  patch::set_git_patch_previous(&mut draft, Some(&root.id.as_str().into())).unwrap();
  assert_eq!(draft.tags, tags![["e", root.id, "", "reply"]]);
  patch::set_git_patch_previous(&mut draft, None).unwrap();
  assert!(draft.tags.is_empty());
}

#[tokio::test]
async fn git_pull_requests_and_updates_track_author_repository_and_fetch_state() {
  let (a, b, _) = ids();
  let announcement = from_draft(
    GitRepositoryFactory::create("repo")
      .earliest_unique_commit(a.as_str())
      .await
      .unwrap(),
  );
  let patch = from_draft(GitPatchFactory::create(repo(), "Fix").await.unwrap());
  let mut original = from_draft(
    GitPullRequestFactory::create(&announcement, "Fix", &a, urls(), "Body")
      .branch_name("fix")
      .merge_base(b.as_str())
      .patch(Some((&patch).into()))
      .add_label("bug")
      .await
      .unwrap(),
  );
  original.pubkey = "c".repeat(64);
  assert!(common::is_valid_git_pull_request(&original));
  assert_eq!(
    common::get_git_pull_request_patch_id(&original),
    Some(patch.id.as_str())
  );
  assert_eq!(
    common::get_git_pull_request_branch_name(&original),
    Some("fix")
  );
  assert_eq!(
    common::get_git_pull_request_merge_base(&original),
    Some(b.as_str())
  );
  assert_eq!(common::get_git_pull_request_labels(&original), ["bug"]);
  let modified = GitPullRequestFactory::modify(&original)
    .unwrap()
    .tip_commit(&b)
    .clone_urls(vec!["new".into(), "new".into()])
    .branch_name(None)
    .merge_base(None)
    .patch(None)
    .subject(None)
    .labels(vec!["feature".into()])
    .add_label("bug")
    .remove_label("bug")
    .await
    .unwrap();
  assert_eq!(modified.kind, 1618);
  assert_eq!(
    modified.tags[3..],
    tags![["c", b], ["clone", "new"], ["t", "feature"]]
  );
  let update = from_draft(
    GitPullRequestUpdateFactory::create(&original, &b, urls())
      .merge_base(a.as_str())
      .await
      .unwrap(),
  );
  assert!(common::is_valid_git_pull_request_update(&update));
  assert_eq!(
    update.tags[2..6],
    tags![
      ["r", a],
      ["p", original.pubkey],
      ["E", original.id, ""],
      ["P", original.pubkey]
    ]
  );
  let mut other_repo = address(30617, "other");
  other_repo.pubkey = "d".repeat(64);
  let mut other = from_draft(
    GitPullRequestFactory::create(repo(), "Fix", &a, urls(), "Body")
      .repository(other_repo.clone())
      .patch(Some(patch.id.clone().into()))
      .await
      .unwrap(),
  );
  other.id = "e".repeat(64);
  let changed = GitPullRequestUpdateFactory::modify(&update)
    .unwrap()
    .target(&other, Some("relay".into()))
    .tip_commit(&a)
    .merge_base(None)
    .await
    .unwrap();
  assert_eq!(changed.kind, 1619);
  assert_eq!(
    changed.tags,
    tags![
      ["c", a],
      ["clone", "git@example.com:repo.git"],
      ["a", format!("30617:{}:other", other_repo.pubkey)],
      ["p", other_repo.pubkey],
      ["p", other.pubkey],
      ["E", other.id, "relay"],
      ["P", other.pubkey]
    ]
  );
}

#[tokio::test]
async fn git_status_factories_only_modify_their_concrete_kinds() {
  let mut root = from_draft(
    GitIssueFactory::create(repo(), Some("Bug"), "Body")
      .await
      .unwrap(),
  );
  root.pubkey = "c".repeat(64);
  macro_rules! status_case {
    ($factory:ident,$kind:literal) => {
      let event = from_draft($factory::create(&root, "Reason").await.unwrap());
      assert_eq!(event.kind, $kind);
      assert_eq!(event.content, "Reason");
      assert!(common::is_valid_git_status(&event));
      assert_eq!(
        event.tags,
        tags![
          ["e", root.id, "", "root", root.pubkey],
          ["a", format!("30617:{}:repo", repo().pubkey)],
          ["p", root.pubkey],
          ["p", repo().pubkey]
        ]
      );
      let changed = $factory::modify(&event)
        .unwrap()
        .content("Changed")
        .await
        .unwrap();
      assert_eq!(changed.kind, event.kind);
      assert_eq!(changed.content, "Changed");
      assert_eq!(
        GitOpenStatusFactory::modify(&event).is_ok(),
        event.kind == 1630
      );
      assert_eq!(
        GitAppliedStatusFactory::modify(&event).is_ok(),
        event.kind == 1631
      );
      assert_eq!(
        GitClosedStatusFactory::modify(&event).is_ok(),
        event.kind == 1632
      );
      assert_eq!(
        GitDraftStatusFactory::modify(&event).is_ok(),
        event.kind == 1633
      );
    };
  }
  status_case!(GitOpenStatusFactory, 1630);
  status_case!(GitAppliedStatusFactory, 1631);
  status_case!(GitClosedStatusFactory, 1632);
  status_case!(GitDraftStatusFactory, 1633);
}

#[tokio::test]
async fn git_applied_status_clears_only_changes_scoped_to_retired_root() {
  let (a, b, c) = ids();
  let announcement = from_draft(
    GitRepositoryFactory::create("repo")
      .earliest_unique_commit(a.as_str())
      .await
      .unwrap(),
  );
  let root = from_draft(
    GitPatchFactory::create(&announcement, "Patch")
      .commit(a.as_str())
      .await
      .unwrap(),
  );
  let mut revision = from_draft(
    GitPatchFactory::revision(&root, "Revision")
      .unwrap()
      .await
      .unwrap(),
  );
  revision.id = "c".repeat(64);
  revision.pubkey = "d".repeat(64);
  let pointer = EventPointer {
    relays: vec!["hint".into()],
    ..(&revision).into()
  };
  let applied = from_draft(
    GitAppliedStatusFactory::create(&root, "Reason")
      .accepted_revision(Some(&revision), Some("revision".into()))
      .applied_patches(vec![pointer.into(), root.id.clone().into()])
      .applied_commits(vec![a.clone(), b.clone(), a.clone()])
      .merge_commit(a.as_str())
      .await
      .unwrap(),
  );
  assert_eq!(
    common::get_git_status_accepted_revision_id(&applied),
    Some(revision.id.as_str())
  );
  assert_eq!(
    common::get_git_status_applied_commits(&applied),
    [&a, &b].map(Clone::clone)
  );
  assert!(
    applied
      .tags
      .contains(&tags![["q", revision.id, "hint", revision.pubkey]][0])
  );
  assert!(applied.tags.contains(&op::pair("q", &root.id)));
  assert_eq!(
    applied
      .tags
      .iter()
      .filter(|tag| op::matches(tag, "r", &a))
      .count(),
    3
  );
  assert_eq!(
    applied
      .tags
      .iter()
      .filter(|tag| op::matches(tag, "p", &root.pubkey))
      .count(),
    1
  );
  let current = GitAppliedStatusFactory::modify(&applied)
    .unwrap()
    .root(&root, Some("root".into()))
    .await
    .unwrap();
  assert_eq!(
    current
      .tags
      .iter()
      .filter(|tag| op::matches(tag, "r", &a))
      .count(),
    3
  );
  assert!(
    current
      .tags
      .contains(&tags![["e", root.id, "root", "root", root.pubkey]][0])
  );
  let cleared = GitAppliedStatusFactory::modify(&applied)
    .unwrap()
    .accepted_revision(None, None)
    .applied_patches(vec![])
    .applied_commits(vec![])
    .merge_commit(None)
    .await
    .unwrap();
  assert_eq!(
    cleared.tags,
    tags![
      ["e", root.id, "", "root", root.pubkey],
      ["a", format!("30617:{}:repo", repo().pubkey)],
      ["r", a],
      ["p", root.pubkey]
    ]
  );
  let mut other_repo = address(30617, "other");
  other_repo.pubkey = "e".repeat(64);
  let mut other = from_draft(GitPatchFactory::create(other_repo, "Other").await.unwrap());
  other.id = "f".repeat(64);
  other.pubkey = "e".repeat(64);
  let changed = GitAppliedStatusFactory::modify(&applied)
    .unwrap()
    .root(&other, None)
    .await
    .unwrap();
  assert_eq!(
    changed.tags,
    tags![
      ["e", other.id, "", "root", other.pubkey],
      ["a", format!("30617:{}:other", other.pubkey)],
      ["p", other.pubkey]
    ]
  );
  assert!(
    GitAppliedStatusFactory::create(&other, "")
      .accepted_revision(Some(&revision), None)
      .await
      .is_err()
  );
  other.id.clone_from(&root.id);
  assert!(
    GitAppliedStatusFactory::create(&other, "")
      .accepted_revision(Some(&revision), None)
      .await
      .is_err()
  );
  assert!(
    GitAppliedStatusFactory::create(&revision, "")
      .await
      .is_err()
  );
  assert!(
    GitAppliedStatusFactory::create(&root, "")
      .accepted_revision(Some(&root), None)
      .await
      .is_err()
  );
  let mut draft = blank_event_template(1631);
  status::set_git_status_merge_commit(&mut draft, Some(&a)).unwrap();
  status::set_git_status_merge_commit(&mut draft, Some(&b)).unwrap();
  assert_eq!(draft.tags, tags![["merge-commit", b], ["r", b]]);
  status::set_git_status_applied_commits(&mut draft, &[b.clone(), c]).unwrap();
  status::set_git_status_merge_commit(&mut draft, None).unwrap();
  assert!(draft.tags.contains(&op::pair("r", &b)));
  status::set_git_status_applied_commits(&mut draft, std::slice::from_ref(&a)).unwrap();
  assert_eq!(draft.tags, tags![["applied-as-commits", a], ["r", a]]);
}

#[tokio::test]
async fn git_operations_reject_bad_inputs_before_replacing_existing_tags() {
  let note = event(1);
  let mut draft = blank_event_template(1618);
  let long = "f".repeat(64);
  pr::set_git_pull_request_tip_commit(&mut draft, &long).unwrap();
  let invalid = "bad";
  assert!(patch::set_git_patch_commit(&mut draft, Some(invalid)).is_err());
  assert!(patch::set_git_patch_parent_commit(&mut draft, Some(invalid)).is_err());
  assert!(patch::set_git_patch_previous(&mut draft, Some(&invalid.into())).is_err());
  let committer = GitPatchCommitter {
    name: String::new(),
    email: String::new(),
    timestamp: u64::MAX,
    timezone_offset: 0,
  };
  assert!(patch::set_git_patch_committer(&mut draft, Some(&committer)).is_err());
  assert!(pr::set_git_pull_request_tip_commit(&mut draft, invalid).is_err());
  assert!(pr::set_git_pull_request_merge_base(&mut draft, Some(invalid)).is_err());
  assert!(pr::set_git_pull_request_clone_urls(&mut draft, &[" ".into()]).is_err());
  assert!(pr::set_git_pull_request_clone_urls(&mut draft, &[]).is_err());
  assert!(pr::set_git_pull_request_patch(&mut draft, Some(&invalid.into())).is_err());
  assert!(pr::set_git_pull_request_patch(&mut draft, Some(&(&note).into())).is_err());
  assert!(pr::set_git_pull_request_update_target(&mut draft, &note, None).is_err());
  assert!(status::set_git_status_merge_commit(&mut draft, Some(invalid)).is_err());
  assert!(status::set_git_status_applied_commits(&mut draft, &[invalid.into()]).is_err());
  assert!(status::set_git_status_applied_patches(&mut draft, &[invalid.into()]).is_err());
  assert!(status::set_git_status_root(&mut draft, &note, None).is_err());
  assert_eq!(draft.tags, tags![["c", long]]);
  assert!(GitIssueFactory::create(&note, None, "").await.is_err());
  assert!(GitIssueFactory::create("invalid", None, "").await.is_err());
  assert!(
    GitIssueFactory::create(address(30617, ""), None, "")
      .await
      .is_err()
  );
  let mut invalid_repo = repo();
  invalid_repo.pubkey = "bad".into();
  assert!(
    GitIssueFactory::create(invalid_repo, None, "")
      .await
      .is_err()
  );
  assert!(GitIssueFactory::modify(&event(1621)).is_err());
  assert!(GitPatchFactory::modify(&note).is_err());
  assert!(GitPatchFactory::next(&note, "bad").is_err());
  assert!(GitPullRequestFactory::modify(&note).is_err());
  assert!(GitPullRequestUpdateFactory::modify(&note).is_err());
  assert!(GitClosedStatusFactory::modify(&note).is_err());
}

#[tokio::test]
async fn git_continuations_do_not_invent_repository_commits_or_drop_unknown_status_tags() {
  let root = from_draft(GitPatchFactory::create(repo(), "Patch").await.unwrap());
  let child = GitPatchFactory::next(&root, "Next").unwrap().await.unwrap();
  assert!(!child.tags.iter().any(|tag| op::named(tag, "r")));
  let mut draft = blank_event_template(1630);
  draft.tags = tags![["unknown", "retain"]];
  status::set_git_status_root(&mut draft, &root, None).unwrap();
  assert_eq!(draft.tags[0], ["unknown", "retain"]);
}
