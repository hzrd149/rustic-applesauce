use super::*;
use crate::{
  common::{
    casts::{
      GitGraspList, GitIssue, GitPatch, GitPullRequest, GitPullRequestUpdate, GitRepository,
      GitThread,
    },
    helpers::GitStatus,
  },
  helpers::get_address_pointer_for_event,
};
use tokio::time::advance;

const WEB: &str = "https://git.example/repo.git";
const FORK: &str = "git@example.com:fork.git";
const FIRST: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const SECOND: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const THIRD: &str = "cccccccccccccccccccccccccccccccccccccccc";

fn repository() -> Event {
  event(
    1,
    30617,
    &[
      &["d", "applesauce"],
      &["name", "Applesauce"],
      &["description", "A test repository"],
      &["maintainers", BOB],
      &["web", "https://git.example/"],
      &["clone", WEB],
      &["relays", "wss://git.example"],
      &["t", "rust"],
      &["r", FIRST, "euc"],
      &[
        "u",
        &format!("30617:{CAROL}:upstream-repo"),
        "wss://relay.example.com/",
      ],
    ],
  )
}

fn address() -> String {
  format!("30617:{ALICE}:applesauce")
}

fn patch(n: u64, previous: Option<&Event>, label: Option<&str>) -> Event {
  let mut patch = by(event(n, 1617, &[&["a", &address()]]), BOB);
  if let Some(label) = label {
    patch.tags.extend(tags(&[&["t", label]]));
  }
  if let Some(previous) = previous {
    patch
      .tags
      .extend(tags(&[&["e", &previous.id, "", "reply", &previous.pubkey]]));
  }
  text(patch, "Subject: [PATCH] Root")
}

fn pull_request(n: u64, root: &Event) -> Event {
  by(
    event(
      n,
      1618,
      &[
        &["a", &address()],
        &["c", FIRST],
        &["clone", WEB],
        &["subject", "PR"],
        &["branch-name", "fix"],
        &["merge-base", SECOND],
        &["t", "build"],
        &["e", &root.id],
      ],
    ),
    CAROL,
  )
}

fn update(n: u64, pr: &Event, tip: &str, url: &str) -> Event {
  by(
    event(
      n,
      1619,
      &[
        &["E", &pr.id],
        &["P", &pr.pubkey],
        &["c", tip],
        &["clone", url],
      ],
    ),
    &pr.pubkey,
  )
}

fn status(n: u64, kind: u64, root: &Event, pubkey: &str) -> Event {
  by(event(n, kind, &[&["e", &root.id, "", "root"]]), pubkey)
}

#[test]
fn repository_views_resolve_people_metadata_and_related_threads() {
  let repo = repository();
  let pointer = get_address_pointer_for_event(&repo, vec![]).unwrap();
  let upstream = by(event(2, 30617, &[&["d", "upstream-repo"]]), CAROL);
  let issue = by(event(3, 1621, &[&["a", &address()]]), CAROL);
  let patch = patch(4, None, Some("root"));
  let pr = pull_request(5, &patch);
  let reaction = event(6, 7, &[&["a", &address()]]);
  let follower = by(event(7, 10018, &[&["a", &address()]]), BOB);
  let store = seeded(&[&repo, &upstream, &issue, &patch, &pr, &reaction, &follower]);
  let cast = GitRepository::new(repo.clone(), &store).unwrap();
  assert_eq!(cast.identifier(), "applesauce");
  assert_eq!(cast.pointer(), pointer);
  assert_eq!(cast.name(), Some("Applesauce"));
  assert_eq!(cast.description(), Some("A test repository"));
  assert_eq!(cast.web_urls(), ["https://git.example/"]);
  assert_eq!(cast.clone_urls(), [WEB]);
  assert_eq!(cast.relays(), ["wss://git.example/"]);
  assert_eq!(cast.hashtags(), ["rust"]);
  assert_eq!(cast.earliest_unique_commit(), Some(FIRST));
  assert_eq!(cast.maintainer_pubkeys(), [ALICE, BOB]);
  assert_eq!(cast.maintainers()[1].pubkey(), BOB);
  assert_eq!(
    cast.upstream().unwrap().relays,
    ["wss://relay.example.com/"]
  );
  assert_eq!(snapshot(cast.upstream_stream()).unwrap().event, upstream);
  assert_eq!(snapshot(cast.followers())[0].pubkey(), BOB);
  assert_eq!(snapshot(cast.reactions())[0].event, reaction);
  assert_eq!(snapshot(cast.patches())[0].event, patch);
  let issues = snapshot(cast.issues());
  assert_eq!(issues.len(), 1);
  assert_eq!(issues[0].title(), "");
  assert_eq!(snapshot(cast.pull_requests())[0].title(), "PR");
  assert_eq!(
    snapshot(git_repository_issues_model(&store, &pointer)),
    std::slice::from_ref(&issue)
  );
  assert_eq!(
    snapshot(git_repository_patches_model(&store, &pointer)),
    [patch]
  );
  assert_eq!(
    snapshot(git_repository_pull_requests_model(&store, &pointer)),
    [pr]
  );
  let cast = GitIssue::new(issue.clone(), &store).unwrap();
  assert_eq!(cast.repository_pointer(), Some(pointer));
  assert_eq!(cast.repository_address(), Some(address()));
  assert_eq!(snapshot(cast.repository()).unwrap().event, repo);
  assert_eq!(snapshot(cast.maintainers()), [ALICE, BOB]);
  assert_eq!(snapshot(cast.updated_at()), issue.created_at);
  assert_eq!(snapshot(cast.status()), GitStatus::Open);
  assert_eq!(snapshot(cast.status_event()), None);

  let mut labeled = issue.clone();
  labeled
    .tags
    .extend(tags(&[&["subject", "Fault"], &["t", "bug"]]));
  let cast = GitIssue::new(labeled, &store).unwrap();
  assert_eq!(cast.subject(), Some("Fault"));
  assert_eq!(cast.title(), "Fault");
  assert_eq!(cast.labels(), ["bug"]);
  let bare = GitThread::new(text(event(10, 1621, &[]), "  Title  \nBody"), &store).unwrap();
  assert_eq!(bare.title(), "Title");
  assert_eq!(bare.repository_pointer(), None);
  assert!(snapshot(bare.maintainers()).is_empty());
  let no_repo = seeded(&[]);
  assert_eq!(
    snapshot(GitIssue::new(issue, &no_repo).unwrap().maintainers()),
    [ALICE]
  );
  let grasp =
    GitGraspList::new(event(11, 10317, &[&["g", "wss://grasp.example"]]), &store).unwrap();
  assert_eq!(grasp.servers(), ["wss://grasp.example/"]);
}

#[test]
fn patch_series_are_sorted_by_dependency_then_time_and_id() {
  let root = patch(100, None, Some("root"));
  let second = patch(101, Some(&root), None);
  let revision = patch(200, Some(&root), Some("root-revision"));
  let mut revised = patch(201, Some(&revision), None);
  revised.tags.extend(tags(&[
    &["t", "fix"],
    &["commit", SECOND],
    &["parent-commit", FIRST],
    &["committer", "Alice", "alice@example.test", "123", "-60"],
    &["commit-pgp-sig", "signed"],
  ]));
  let other = by(patch(300, Some(&root), Some("root-revision")), CAROL);
  let store = seeded(&[&root, &second, &revision, &revised, &other]);
  let cast = GitPatch::new(revised.clone(), &store).unwrap();
  assert_eq!(cast.subject().as_deref(), Some("Root"));
  assert_eq!(cast.title(), "Root");
  assert_eq!(cast.labels(), ["fix"]);
  assert!(!cast.is_root());
  assert!(!cast.is_root_revision());
  assert_eq!(cast.commit(), Some(SECOND));
  assert_eq!(cast.parent_commit(), Some(FIRST));
  assert_eq!(cast.committer().unwrap().timezone_offset, -60);
  assert_eq!(cast.commit_signature(), Some("signed"));
  assert_eq!(cast.previous_pointer().unwrap().id, revision.id);
  assert_eq!(snapshot(cast.previous()).unwrap().event, revision);
  assert_eq!(snapshot(cast.series_root()).unwrap().event, revision);
  assert_eq!(snapshot(cast.original_root()).unwrap().event, root);
  let series = snapshot(cast.series());
  assert_eq!(series.len(), 2);
  assert_eq!(series[0].event, revision);
  assert_eq!(series[1].event, revised);
  let revisions = snapshot(cast.revisions());
  assert_eq!(revisions[0].event, other);
  assert_eq!(revisions[1].event, revision);
  assert_eq!(
    snapshot(git_patch_revisions_model(&store, &revised)),
    [other, revision]
  );
  assert_eq!(
    snapshot(git_patch_series_model(&store, &second)),
    [root.clone(), second.clone()]
  );
  let mut sibling = patch(103, Some(&root), None);
  sibling.created_at = second.created_at;
  let early = patch(90, Some(&second), None);
  let later = patch(104, Some(&root), None);
  let store = seeded(&[&root, &second, &sibling, &early, &later]);
  assert_eq!(
    snapshot(git_patch_series_model(&store, &second)),
    [root, second, sibling, later, early]
  );
  assert_eq!(
    GitPatch::new(text(revised, "Fallback title\nbody"), &store)
      .unwrap()
      .title(),
    "Fallback title"
  );
}

#[test]
fn patch_series_accept_secondary_repository_tags_but_ancestry_checks_the_primary_repository() {
  let root = patch(100, None, Some("root"));
  let mut child = patch(101, Some(&root), None);
  child
    .tags
    .insert(0, vec!["a".into(), format!("30617:{ALICE}:other")]);
  let store = seeded(&[&root, &child]);
  assert_eq!(snapshot(git_patch_series_root_model(&store, &child)), None);
  assert_eq!(
    snapshot(git_patch_series_model(&store, &root)),
    [root, child]
  );
}

#[tokio::test(start_paused = true)]
async fn patch_status_tracks_accepted_revisions_and_authorized_reopens() {
  let root = patch(100, None, Some("root"));
  let revision = patch(200, Some(&root), Some("root-revision"));
  let member = patch(201, Some(&revision), None);
  let other = by(patch(300, Some(&root), Some("root-revision")), CAROL);
  let store = seeded(&[&root, &revision, &member, &other]);
  let accepted = GitPatch::new(member.clone(), &store).unwrap();
  let rejected = GitPatch::new(other, &store).unwrap();
  let state = probe(accepted.status());
  let another = probe(rejected.status());
  assert_eq!(state.last(), GitStatus::Open);
  store.add(status(400, 1632, &root, ALICE)).unwrap();
  advance(Duration::from_millis(16)).await;
  tokio::task::yield_now().await;
  assert_eq!(state.last(), GitStatus::Closed);
  let mut applied = status(500, 1631, &root, ALICE);
  applied
    .tags
    .extend(tags(&[&["e", &revision.id, "", "reply"]]));
  store.add(applied.clone()).unwrap();
  advance(Duration::from_millis(16)).await;
  tokio::task::yield_now().await;
  assert_eq!(state.last(), GitStatus::Applied);
  assert_eq!(another.last(), GitStatus::Closed);
  assert_eq!(snapshot(accepted.status_event()), Some(applied));
  assert_eq!(
    snapshot(git_patch_status_model(&store, &root, &[ALICE.into()])),
    GitStatus::Applied
  );
  store.add(status(600, 1630, &root, CAROL)).unwrap();
  advance(Duration::from_millis(16)).await;
  tokio::task::yield_now().await;
  assert_eq!(state.last(), GitStatus::Applied);
  store.add(status(700, 1630, &root, BOB)).unwrap();
  advance(Duration::from_millis(16)).await;
  tokio::task::yield_now().await;
  assert_eq!(another.last(), GitStatus::Open);
  let mut applied = status(800, 1631, &root, ALICE);
  applied.tags.extend(tags(&[&["q", &member.id]]));
  store.add(applied).unwrap();
  advance(Duration::from_millis(16)).await;
  tokio::task::yield_now().await;
  assert_eq!(state.last(), GitStatus::Applied);
  assert_eq!(another.last(), GitStatus::Closed);
}

#[tokio::test(start_paused = true)]
async fn patch_ancestry_resolves_immediately_and_rejects_cycles_and_foreign_parents() {
  let root = patch(100, None, Some("root"));
  let revision = patch(200, Some(&root), Some("root-revision"));
  let store = seeded(&[&revision]);
  let probe = probe(git_patch_original_root_model(&store, &revision));
  assert_eq!(probe.last(), None);
  store.add(root.clone()).unwrap();
  assert_eq!(probe.last(), Some(root.clone()));
  assert!(store.remove(&root.id));
  assert_eq!(probe.last(), None);
  store.add(root.clone()).unwrap();
  let a = patch(301, Some(&event(302, 1617, &[])), None);
  let b = patch(302, Some(&a), None);
  store.add(a.clone()).unwrap();
  store.add(b).unwrap();
  assert_eq!(snapshot(git_patch_original_root_model(&store, &a)), None);
  let mut wrong = patch(303, Some(&root), None);
  wrong.tags[0][1] = format!("30617:{ALICE}:other");
  assert_eq!(
    snapshot(git_patch_original_root_model(&store, &wrong)),
    None
  );
  let unlinked = patch(304, None, None);
  assert_eq!(
    snapshot(git_patch_original_root_model(&store, &unlinked)),
    None
  );
  assert!(snapshot(git_patch_series_model(&store, &unlinked)).is_empty());
  assert!(snapshot(git_patch_revisions_model(&store, &unlinked)).is_empty());
  assert_eq!(
    snapshot(git_patch_status_event_model(&store, &unlinked, &[])),
    None
  );
  assert_eq!(
    snapshot(git_patch_series_root_model(&store, &event(305, 1617, &[]))),
    None
  );
  assert_eq!(
    snapshot(git_patch_original_root_model(
      &store,
      &event(306, 1621, &[&["a", &address()]])
    )),
    None
  );
}

#[test]
fn patch_activity_uses_valid_review_comments_and_revisions() {
  let root = patch(100, None, Some("root"));
  let revision = patch(300, Some(&root), Some("root-revision"));
  let store = seeded(&[&root, &revision]);
  let cast = GitPatch::new(root.clone(), &store).unwrap();
  assert_eq!(snapshot(cast.updated_at()), 300);
  let review = comment(500, &root, &root);
  store.add(review.clone()).unwrap();
  store.add(event(600, 1111, &[&["E", &root.id]])).unwrap();
  let mut wrong = comment(700, &root, &root);
  wrong.tags[1][1] = "1".into();
  store.add(wrong).unwrap();
  assert_eq!(snapshot(cast.comments())[0].event, review);
  assert_eq!(snapshot(git_thread_comments_model(&store, &root)), [review]);
  assert_eq!(snapshot(cast.updated_at()), 500);
}

#[test]
fn pull_request_updates_keep_fetchable_state_atomic_and_drop_stale_merge_bases() {
  let repo = repository();
  let root = patch(2, None, Some("root"));
  let pr = pull_request(100, &root);
  let store = seeded(&[&repo, &root, &pr]);
  let cast = GitPullRequest::new(pr.clone(), &store).unwrap();
  assert_eq!(cast.subject(), Some("PR"));
  assert_eq!(cast.labels(), ["build"]);
  assert_eq!(cast.tip_commit(), Some(FIRST));
  assert_eq!(cast.clone_urls(), [WEB]);
  assert_eq!(cast.merge_base(), Some(SECOND));
  assert_eq!(cast.branch_name(), Some("fix"));
  assert_eq!(cast.patch_id(), Some(root.id.as_str()));
  assert_eq!(cast.patch_pointer().unwrap().id, root.id);
  assert_eq!(snapshot(cast.patch()).unwrap().event, root);
  let state = probe(cast.state());
  let first = state.last().unwrap();
  assert_eq!(first.tip_commit, FIRST);
  assert_eq!(first.clone_urls, [WEB]);
  assert_eq!(first.merge_base.as_deref(), Some(SECOND));
  assert_eq!(snapshot(cast.updated_at()), 100);
  let mut good = update(200, &pr, SECOND, FORK);
  good.tags.extend(tags(&[&["merge-base", THIRD]]));
  store.add(good.clone()).unwrap();
  assert_eq!(state.last().unwrap().event, good);
  assert_eq!(
    snapshot(git_pull_request_state_model(&store, &pr)),
    state.last()
  );
  assert_eq!(snapshot(cast.latest_clone_urls()), [FORK]);
  assert_eq!(snapshot(cast.latest_merge_base()).as_deref(), Some(THIRD));
  store
    .add(event(300, 1619, &[&["E", &pr.id], &["P", CAROL]]))
    .unwrap();
  store.add(by(update(400, &pr, THIRD, WEB), BOB)).unwrap();
  store.add(update(50, &pr, THIRD, WEB)).unwrap();
  let mut wrong = update(450, &pr, THIRD, WEB);
  wrong.tags[1][1] = BOB.into();
  store.add(wrong).unwrap();
  assert_eq!(snapshot(cast.latest_tip_commit()).as_deref(), Some(SECOND));
  assert_eq!(
    snapshot(git_pull_request_updates_model(&store, &pr)),
    std::slice::from_ref(&good)
  );
  let updates = snapshot(cast.updates());
  assert_eq!(updates.len(), 1);
  assert_eq!(updates[0].event, good);
  assert_eq!(snapshot(cast.updated_at()), 200);
  let view = GitPullRequestUpdate::new(good, &store).unwrap();
  assert_eq!(view.pull_request_id(), Some(pr.id.as_str()));
  assert_eq!(view.pull_request_pointer().unwrap().id, pr.id);
  assert_eq!(view.pull_request_author(), Some(CAROL));
  assert_eq!(view.tip_commit(), Some(SECOND));
  assert_eq!(view.merge_base(), Some(THIRD));
  assert_eq!(view.clone_urls(), [FORK]);
  assert_eq!(snapshot(view.pull_request()).unwrap().event, pr);
  store.add(update(500, &pr, THIRD, WEB)).unwrap();
  assert_eq!(state.last().unwrap().tip_commit, THIRD);
  assert_eq!(snapshot(cast.latest_merge_base()), None);
  assert_eq!(snapshot(cast.latest_tip_commit()).as_deref(), Some(THIRD));
  let mut untitled = pr;
  untitled.tags.retain(|tag| tag[0] != "subject");
  assert_eq!(
    GitPullRequest::new(text(untitled, "Fallback"), &store)
      .unwrap()
      .title(),
    "Fallback"
  );
}

#[test]
fn thread_status_and_activity_switch_to_new_maintainers() {
  let repo = repository();
  let pr = pull_request(100, &patch(1, None, Some("root")));
  let store = seeded(&[&pr]);
  let cast = GitPullRequest::new(pr.clone(), &store).unwrap();
  let current = probe(cast.status());
  let activity = probe(cast.updated_at());
  assert_eq!(current.last(), GitStatus::Open);
  assert_eq!(activity.last(), 100);
  store.add(update(150, &pr, SECOND, WEB)).unwrap();
  assert_eq!(activity.last(), 150);
  let applied = status(200, 1631, &pr, BOB);
  store.add(applied.clone()).unwrap();
  assert_eq!(current.last(), GitStatus::Open);
  store.add(repo).unwrap();
  assert_eq!(current.last(), GitStatus::Applied);
  assert_eq!(snapshot(cast.status_event()), Some(applied.clone()));
  assert_eq!(activity.last(), 200);
  let stranger = "d".repeat(64);
  store.add(status(300, 1632, &pr, &stranger)).unwrap();
  assert_eq!(
    snapshot(git_status_model(&store, &pr, &[BOB.into()])),
    GitStatus::Applied
  );
  assert_eq!(
    snapshot(git_status_event_model(&store, &pr, &[BOB.into()])),
    Some(applied)
  );
  store.add(comment(400, &pr, &pr)).unwrap();
  assert_eq!(activity.last(), 400);
  assert_eq!(snapshot(cast.comments()).len(), 1);
}
