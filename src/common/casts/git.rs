use super::*;
use crate::{helpers::get_replaceable_address_from_pointer, rx::switch_map};

event_cast!(GitGraspList, h::is_valid_git_grasp_list);
event_cast!(GitRepository, h::is_valid_git_repository);
event_cast!(GitThread, |_: &Event| true);
event_cast!(GitIssue, GitThread, h::is_valid_git_issue);
event_cast!(GitPatch, GitThread, h::is_valid_git_patch);
event_cast!(GitPullRequest, GitThread, h::is_valid_git_pull_request);
event_cast!(GitPullRequestUpdate, h::is_valid_git_pull_request_update);

impl GitGraspList {
  fields! { servers: Vec<String> = h::get_git_grasp_servers }
}

impl GitRepository {
  fields! {
    name: Option<&str> = h::get_git_repository_name,
    description: Option<&str> = h::get_git_repository_description,
    web_urls: Vec<String> = h::get_git_repository_web_urls,
    clone_urls: Vec<String> = h::get_git_repository_clone_urls,
    relays: Vec<String> = h::get_git_repository_relays,
    earliest_unique_commit: Option<&str> = h::get_git_repository_earliest_unique_commit,
    maintainer_pubkeys: Vec<String> = h::get_git_repository_maintainers,
    hashtags: Vec<String> = h::get_git_repository_hashtags,
    upstream: Option<AddressPointer> = h::get_git_repository_upstream,
  }

  pub fn identifier(&self) -> &str {
    get_replaceable_identifier(&self.event)
  }

  pub fn pointer(&self) -> AddressPointer {
    pointer(&self.event)
  }

  pub fn maintainers(&self) -> Vec<User> {
    self
      .maintainer_pubkeys()
      .into_iter()
      .filter_map(|pk| cast_user(pk, &self.store).ok())
      .collect()
  }

  pub fn upstream_stream(&self) -> Rx<Option<GitRepository>> {
    self.reference("upstream", |store| address_cast(store, self.upstream()))
  }

  pub fn followers(&self) -> Rx<Vec<User>> {
    self.reference("followers", |store| {
      let coordinate = get_replaceable_address_from_pointer(&self.pointer());
      let filter = m::tagged(&[h::FAVORITE_GIT_REPOS_KIND], "a", &coordinate);
      let store = store.clone();
      store
        .timeline(&[filter])
        .map(move |lists| {
          lists
            .iter()
            .filter_map(|list| cast_user(list, &store).ok())
            .collect()
        })
        .into_cloneable_boxed()
    })
  }

  timelines! { reactions: Reaction = reactions_model }

  pub fn issues(&self) -> Rx<Vec<GitIssue>> {
    self.reference("issues", |store| {
      cast_timeline_stream(
        m::git_repository_issues_model(store, &self.pointer()),
        store,
      )
    })
  }

  pub fn pull_requests(&self) -> Rx<Vec<GitPullRequest>> {
    self.reference("pull_requests", |store| {
      cast_timeline_stream(
        m::git_repository_pull_requests_model(store, &self.pointer()),
        store,
      )
    })
  }

  pub fn patches(&self) -> Rx<Vec<GitPatch>> {
    self.reference("patches", |store| {
      cast_timeline_stream(
        m::git_repository_patches_model(store, &self.pointer()),
        store,
      )
    })
  }
}

impl GitThread {
  fields! { repository_pointer: Option<AddressPointer> = h::get_git_repository_reference }
  timelines! { comments: Comment = git_thread_comments_model }

  pub fn repository_address(&self) -> Option<String> {
    self
      .repository_pointer()
      .as_ref()
      .map(get_replaceable_address_from_pointer)
  }

  pub fn title(&self) -> &str {
    self.event.content.lines().next().unwrap_or_default().trim()
  }

  pub fn repository(&self) -> Rx<Option<GitRepository>> {
    self.reference("repository", |store| {
      address_cast(store, self.repository_pointer())
    })
  }

  pub fn maintainers(&self) -> Rx<Vec<String>> {
    self.reference("maintainers", |store| {
      let Some(pointer) = self.repository_pointer() else {
        return of(Vec::new());
      };
      store
        .addressable(&pointer)
        .map(move |repo| {
          repo
            .as_ref()
            .map(h::get_git_repository_maintainers)
            .unwrap_or_else(|| vec![pointer.pubkey.clone()])
        })
        .into_cloneable_boxed()
    })
  }

  fn with_maintainers<T: Clone + Send + Sync + 'static>(
    &self,
    name: &str,
    model: fn(&EventStore, &Event, &[String]) -> Rx<T>,
  ) -> Rx<T> {
    self.reference(name, |store| {
      let store = store.clone();
      let event = self.event.clone();
      switch_map(self.maintainers(), move |keys| model(&store, &event, &keys))
    })
  }

  pub fn status(&self) -> Rx<h::GitStatus> {
    self.with_maintainers("status", m::git_status_model)
  }

  pub fn status_event(&self) -> Rx<Option<Event>> {
    self.with_maintainers("status_event", m::git_status_event_model)
  }

  fn activity(&self) -> Rx<Vec<Event>> {
    match self.kind() {
      h::GIT_PATCH_KIND => m::git_patch_revisions_model(&self.store, &self.event),
      h::GIT_PULL_REQUEST_KIND => m::git_pull_request_updates_model(&self.store, &self.event),
      _ => of(Vec::new()),
    }
  }

  pub fn updated_at(&self) -> Rx<u64> {
    self.reference("updated_at", |store| {
      let created = self.event.created_at;
      let status = if self.kind() == h::GIT_PATCH_KIND {
        self.with_maintainers("patch_status_event", m::git_patch_status_event_model)
      } else {
        self.status_event()
      };
      status
        .combine_latest(m::git_thread_comments_model(store, &self.event))
        .combine_latest(self.activity())
        .map(move |((status, comments), activity)| {
          status
            .into_iter()
            .chain(comments)
            .chain(activity)
            .fold(created, |ts, event| ts.max(event.created_at))
        })
        .into_cloneable_boxed()
    })
  }
}

impl GitIssue {
  fields! {
    subject: Option<&str> = h::get_git_issue_subject,
    labels: Vec<String> = h::get_git_issue_labels,
  }
  pub fn title(&self) -> &str {
    self.subject().unwrap_or_else(|| self.0.title())
  }
}

impl GitPatch {
  fields! {
    subject: Option<String> = h::get_git_patch_subject,
    labels: Vec<String> = h::get_git_patch_labels,
    is_root: bool = h::is_git_patch_root,
    is_root_revision: bool = h::is_git_patch_root_revision,
    commit: Option<&str> = h::get_git_patch_commit,
    parent_commit: Option<&str> = h::get_git_patch_parent_commit,
    previous_pointer: Option<EventPointer> = h::get_git_patch_previous_pointer,
    committer: Option<h::GitPatchCommitter> = h::get_git_patch_committer,
    commit_signature: Option<&str> = h::get_git_patch_commit_signature,
  }

  pub fn title(&self) -> String {
    self.subject().unwrap_or_else(|| self.0.title().to_owned())
  }

  pub fn previous(&self) -> Rx<Option<GitPatch>> {
    self.reference("previous", |store| {
      event_cast_by_id(store, self.previous_pointer())
    })
  }

  pub fn series_root(&self) -> Rx<Option<GitPatch>> {
    self.reference("series_root", |store| {
      cast_event_stream(m::git_patch_series_root_model(store, &self.event), store)
    })
  }

  pub fn original_root(&self) -> Rx<Option<GitPatch>> {
    self.reference("original_root", |store| {
      cast_event_stream(m::git_patch_original_root_model(store, &self.event), store)
    })
  }

  timelines! {
    series: GitPatch = git_patch_series_model,
    revisions: GitPatch = git_patch_revisions_model,
  }

  pub fn status(&self) -> Rx<h::GitStatus> {
    self.with_maintainers("patch_status", m::git_patch_status_model)
  }

  pub fn status_event(&self) -> Rx<Option<Event>> {
    self.with_maintainers("patch_status_event", m::git_patch_status_event_model)
  }
}

impl GitPullRequestUpdate {
  fields! {
    pull_request_id: Option<&str> = h::get_git_pull_request_update_target,
    tip_commit: Option<&str> = h::get_git_pull_request_update_tip_commit,
    clone_urls: Vec<String> = h::get_git_pull_request_update_clone_urls,
    merge_base: Option<&str> = h::get_git_pull_request_merge_base,
    pull_request_author: Option<&str> = h::get_git_pull_request_update_author,
    pull_request_pointer: Option<EventPointer> = h::get_git_pull_request_update_pointer,
  }

  pub fn pull_request(&self) -> Rx<Option<GitPullRequest>> {
    self.reference("pull_request", |store| {
      event_cast_by_id(store, self.pull_request_pointer())
    })
  }
}

impl GitPullRequest {
  fields! {
    subject: Option<&str> = h::get_git_pull_request_subject,
    labels: Vec<String> = h::get_git_pull_request_labels,
    tip_commit: Option<&str> = h::get_git_pull_request_tip_commit,
    clone_urls: Vec<String> = h::get_git_pull_request_clone_urls,
    branch_name: Option<&str> = h::get_git_pull_request_branch_name,
    merge_base: Option<&str> = h::get_git_pull_request_merge_base,
    patch_id: Option<&str> = h::get_git_pull_request_patch_id,
    patch_pointer: Option<EventPointer> = h::get_git_pull_request_patch_pointer,
  }

  pub fn title(&self) -> &str {
    self.subject().unwrap_or_else(|| self.0.title())
  }

  pub fn patch(&self) -> Rx<Option<GitPatch>> {
    self.reference("patch", |store| {
      event_cast_by_id(store, self.patch_pointer())
    })
  }

  pub fn state(&self) -> Rx<Option<h::GitPullRequestState>> {
    self.reference("state", |store| {
      m::git_pull_request_state_model(store, &self.event)
    })
  }

  timelines! { updates: GitPullRequestUpdate = git_pull_request_updates_model }

  pub fn latest_tip_commit(&self) -> Rx<Option<String>> {
    self.reference("latest_tip_commit", |_| {
      self
        .state()
        .map(|state| state.map(|s| s.tip_commit))
        .into_cloneable_boxed()
    })
  }

  pub fn latest_clone_urls(&self) -> Rx<Vec<String>> {
    self.reference("latest_clone_urls", |_| {
      self
        .state()
        .map(|state| state.map(|s| s.clone_urls).unwrap_or_default())
        .into_cloneable_boxed()
    })
  }

  pub fn latest_merge_base(&self) -> Rx<Option<String>> {
    self.reference("latest_merge_base", |_| {
      self
        .state()
        .map(|state| state.and_then(|s| s.merge_base))
        .into_cloneable_boxed()
    })
  }
}

#[test]
fn git_thread_releases_previous_maintainer_view_before_building_its_replacement() {
  use crate::common::models::tests::{ALICE, BOB, CAROL, event, probe, seeded};

  #[derive(Default)]
  struct ActiveView(parking_lot::Mutex<Vec<String>>);

  let store = seeded(&[]);
  let active = store.extension::<ActiveView>();
  let issue = event(1, 1621, &[&["a", &format!("30617:{ALICE}:repo")]]);
  let thread = GitThread::new(issue, &store).unwrap();
  let view = thread.with_maintainers("test_view", |store, _, keys| {
    let active = store.extension::<ActiveView>();
    // The model acquires its resource at construction, before subscription.
    assert!(active.0.lock().is_empty());
    active.0.lock().extend_from_slice(keys);
    // Never drops its observer immediately. The subscription itself stays live.
    crate::rx::never::<()>()
      .do_after_disposal(move || active.0.lock().clear())
      .into_cloneable_boxed()
  });
  assert!(active.0.lock().is_empty());
  let subscription = probe(view);
  assert_eq!(active.0.lock().as_slice(), [ALICE]);
  for revision in 2..=33 {
    let delegate = if revision % 2 == 0 { BOB } else { CAROL };
    store
      .add(event(
        revision,
        30617,
        &[&["d", "repo"], &["maintainers", delegate]],
      ))
      .unwrap();
    assert_eq!(active.0.lock().as_slice(), [ALICE, delegate]);
  }
  drop(subscription);
  assert!(active.0.lock().is_empty());
}
