use super::*;
use crate::common::helpers as common;
pub use common::{GitPatchCommitter, GitRepositoryPointer};
use op::{
  git_issue as issue, git_patch as patch, git_pull_request as pr, git_status as status,
  git_thread as thread,
};
pub use op::{git_patch::GitPatchRoot, git_pull_request::GitPatchTarget, git_status::AppliedPatch};

#[derive(Clone, Copy, Debug)]
pub struct GitThread<const KIND: u64>;
#[derive(Clone, Copy, Debug)]
pub struct GitPullRequestFetch<const KIND: u64>;
#[derive(Clone, Copy, Debug)]
pub struct GitStatusTarget<const KIND: u64>;

pub type GitThreadFactory<const N: u64> = EventFactory<GitThread<N>>;
pub type GitPullRequestFetchFactory<const N: u64> = EventFactory<GitPullRequestFetch<N>>;
pub type GitStatusTargetFactory<const N: u64> = EventFactory<GitStatusTarget<N>>;

pub type GitIssueFactory = GitThreadFactory<1621>;
pub type GitPatchFactory = GitThreadFactory<1617>;
pub type GitPullRequestFactory = GitPullRequestFetchFactory<1618>;
pub type GitPullRequestUpdateFactory = GitPullRequestFetchFactory<1619>;
pub type GitOpenStatusFactory = GitStatusTargetFactory<1630>;
pub type GitAppliedStatusFactory = GitStatusTargetFactory<1631>;
pub type GitClosedStatusFactory = GitStatusTargetFactory<1632>;
pub type GitDraftStatusFactory = GitStatusTargetFactory<1633>;

macro_rules! optional_commits {
  ($($method:ident => $op:path),+) => {
    $(pub fn $method<'a>(self,commit:impl Into<Option<&'a str>>)->Self {
      let commit=commit.into().map(str::to_owned);
      self.try_transform(move|draft|$op(draft,commit.as_deref()))
    })+
  };
}

macro_rules! thread_methods {
  () => {
    pub fn repository(self,repo:impl Into<Address>)->Self {
      let repo=repo.into();
      self.try_transform(move|draft|thread::set_git_thread_repository(draft,&repo))
    }
    optional_strings!(subject=>issue::set_git_issue_subject);
    strings!(add_label=>issue::add_git_issue_label,remove_label=>issue::remove_git_issue_label);
  };
}

fn thread_labels(draft: &mut EventTemplate, labels: &[String]) {
  if draft.kind == common::GIT_PATCH_KIND {
    patch::set_git_patch_labels(draft, labels);
  } else {
    issue::set_git_issue_labels(draft, labels);
  }
}
impl<const N: u64> GitThreadFactory<N> {
  thread_methods!();
  pub fn labels(self, labels: Vec<String>) -> Self {
    self.transform(move |draft| thread_labels(draft, &labels))
  }
}
impl GitIssueFactory {
  pub fn create(repo: impl Into<Address>, subject: Option<&str>, content: &str) -> Self {
    Self::typed(blank_event_template(common::GIT_ISSUE_KIND))
      .repository(repo)
      .subject(subject)
      .content(content)
  }
  pub fn modify(event: &Event) -> Outcome<Self> {
    edit(event, common::is_valid_git_issue(event))
  }
}

impl GitPatchFactory {
  pub fn create(repo: impl Into<Address>, content: &str) -> Self {
    Self::typed(blank_event_template(common::GIT_PATCH_KIND))
      .repository(repo)
      .content(content)
      .root()
  }
  fn continuation(previous: &Event, content: &str, marker: Option<GitPatchRoot>) -> Outcome<Self> {
    if !common::is_valid_git_patch(previous) {
      return Err(FactoryError::Invalid("Expected a valid patch"));
    }
    let repo = common::get_git_repository_reference(previous)
      .expect("A valid patch references a repository");
    let mut factory = Self::create(repo, content)
      .series_marker(marker)
      .previous(Some(previous.into()));
    if let Some(commit) = op::repository_commit(previous) {
      let commit = commit.to_owned();
      factory = factory.modify_public_tags(move |tags| tags.push(op::pair("r", &commit)));
    }
    Ok(factory)
  }
  pub fn next(previous: &Event, content: &str) -> Outcome<Self> {
    Self::continuation(previous, content, None)
  }
  pub fn revision(original: &Event, content: &str) -> Outcome<Self> {
    if !common::is_git_patch_root(original) || common::is_git_patch_root_revision(original) {
      return Err(FactoryError::Invalid("Expected an original root patch"));
    }
    Self::continuation(original, content, Some(GitPatchRoot::RootRevision))
  }
  pub fn modify(event: &Event) -> Outcome<Self> {
    edit(event, common::is_valid_git_patch(event))
  }
  pub fn root(self) -> Self {
    self.series_marker(Some(GitPatchRoot::Root)).previous(None)
  }
  fields!(series_marker:Option<GitPatchRoot> =>patch::set_git_patch_root);
  pub fn previous(self, patch: Option<EventPointer>) -> Self {
    self.try_transform(move |draft| patch::set_git_patch_previous(draft, patch.as_ref()))
  }
  optional_commits!(commit=>patch::set_git_patch_commit,parent_commit=>patch::set_git_patch_parent_commit);
  optional_strings!(commit_signature=>patch::set_git_patch_commit_signature);
  pub fn committer(self, committer: Option<GitPatchCommitter>) -> Self {
    self.try_transform(move |draft| patch::set_git_patch_committer(draft, committer.as_ref()))
  }
}

impl<const N: u64> GitPullRequestFetchFactory<N> {
  try_strings!(tip_commit=>pr::set_git_pull_request_tip_commit);
  pub fn clone_urls(self, urls: Vec<String>) -> Self {
    self.try_transform(move |draft| pr::set_git_pull_request_clone_urls(draft, &urls))
  }
  optional_commits!(merge_base=>pr::set_git_pull_request_merge_base);
}
impl GitPullRequestFactory {
  pub fn create(
    repo: impl Into<Address>,
    subject: &str,
    tip_commit: &str,
    clone_urls: Vec<String>,
    content: &str,
  ) -> Self {
    Self::typed(blank_event_template(common::GIT_PULL_REQUEST_KIND))
      .repository(repo)
      .subject(subject)
      .tip_commit(tip_commit)
      .clone_urls(clone_urls)
      .content(content)
  }
  pub fn modify(event: &Event) -> Outcome<Self> {
    edit(event, common::is_valid_git_pull_request(event))
  }
  thread_methods!();
  pub fn labels(self, values: Vec<String>) -> Self {
    self.transform(move |draft| issue::set_git_issue_labels(draft, &values))
  }
  optional_strings!(branch_name=>pr::set_git_pull_request_branch_name);
  pub fn patch(self, patch: Option<GitPatchTarget>) -> Self {
    self.try_transform(move |draft| pr::set_git_pull_request_patch(draft, patch.as_ref()))
  }
}
impl GitPullRequestUpdateFactory {
  pub fn create(pr: &Event, tip_commit: &str, clone_urls: Vec<String>) -> Self {
    Self::typed(blank_event_template(common::GIT_PULL_REQUEST_UPDATE_KIND))
      .target(pr, None)
      .tip_commit(tip_commit)
      .clone_urls(clone_urls)
  }
  pub fn modify(event: &Event) -> Outcome<Self> {
    edit(event, common::is_valid_git_pull_request_update(event))
  }
  pub fn target(self, pr: &Event, relay: Option<String>) -> Self {
    let pr = pr.clone();
    self.try_transform(move |draft| {
      pr::set_git_pull_request_update_target(draft, &pr, relay.as_deref())
    })
  }
}

impl<const N: u64> GitStatusTargetFactory<N> {
  pub fn create(root: &Event, content: &str) -> Self {
    Self::typed(blank_event_template(N))
      .root(root, None)
      .content(content)
  }
  pub fn modify(event: &Event) -> Outcome<Self> {
    edit(event, event.kind == N && common::is_valid_git_status(event))
  }
  pub fn root(self, root: &Event, relay: Option<String>) -> Self {
    let root = root.clone();
    self.try_transform(move |draft| status::set_git_status_root(draft, &root, relay.as_deref()))
  }
}
impl GitAppliedStatusFactory {
  pub fn accepted_revision(self, revision: Option<&Event>, relay: Option<String>) -> Self {
    let revision = revision.cloned();
    self.try_transform(move |draft| {
      status::set_git_status_accepted_revision(draft, revision.as_ref(), relay.as_deref())
    })
  }
  pub fn applied_patches(self, patches: Vec<AppliedPatch>) -> Self {
    self.try_transform(move |draft| status::set_git_status_applied_patches(draft, &patches))
  }
  pub fn applied_commits(self, commits: Vec<String>) -> Self {
    self.try_transform(move |draft| status::set_git_status_applied_commits(draft, &commits))
  }
  optional_commits!(merge_commit=>status::set_git_status_merge_commit);
}
