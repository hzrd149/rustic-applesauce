use super::{Event, EventStore, ObservableExt, Rx, matching, once, tagged};
use crate::{
  common::helpers::{
    COMMENT_KIND, CommentPointer, GIT_ISSUE_KIND, GIT_PATCH_KIND, GIT_PULL_REQUEST_KIND,
    GIT_PULL_REQUEST_UPDATE_KIND, GIT_STATUS_KINDS, GitPullRequestState, GitStatus,
    get_comment_root_pointer, get_git_current_status_event, get_git_patch_previous_pointer,
    get_git_pull_request_state, get_git_pull_request_update_author,
    get_git_pull_request_update_target, get_git_repository_reference,
    get_git_status_accepted_revision_id, get_git_status_applied_patch_ids, get_git_status_type,
    is_git_patch_root, is_git_patch_root_revision, is_valid_comment, is_valid_git_patch,
    is_valid_git_pull_request_update,
  },
  helpers::{AddressPointer, get_replaceable_address_from_pointer, is_address_pointer_same},
  rx::switch_map,
};
use std::collections::{HashMap, HashSet};

pub fn git_status_event_model(
  store: &EventStore,
  root: &Event,
  maintainers: &[String],
) -> Rx<Option<Event>> {
  let statuses = store.timeline(&[tagged(&GIT_STATUS_KINDS, "e", &root.id)]);
  let root = root.clone();
  let maintainers = maintainers.to_vec();
  statuses
    .map(move |events| get_git_current_status_event(&root, &events, &maintainers))
    .into_cloneable_boxed()
}

pub fn git_status_model(store: &EventStore, root: &Event, maintainers: &[String]) -> Rx<GitStatus> {
  git_status_event_model(store, root, maintainers)
    .map(|event| {
      event
        .as_ref()
        .and_then(get_git_status_type)
        .unwrap_or(GitStatus::Open)
    })
    .into_cloneable_boxed()
}

pub fn git_thread_comments_model(store: &EventStore, root: &Event) -> Rx<Vec<Event>> {
  let filter = tagged(&[COMMENT_KIND], "E", &root.id);
  let id = root.id.clone();
  let kind = root.kind;
  matching(store, filter, move |event| {
    is_valid_comment(event)
      && matches!(
        get_comment_root_pointer(event),
        Some(CommentPointer::Event(p)) if p.id == id && p.kind == kind
      )
  })
}

pub fn git_pull_request_updates_model(store: &EventStore, pr: &Event) -> Rx<Vec<Event>> {
  let filter = tagged(&[GIT_PULL_REQUEST_UPDATE_KIND], "E", &pr.id);
  let pr = pr.clone();
  matching(store, filter, move |update| {
    is_valid_git_pull_request_update(update)
      && get_git_pull_request_update_target(update) == Some(pr.id.as_str())
      && get_git_pull_request_update_author(update) == Some(pr.pubkey.as_str())
      && update.pubkey == pr.pubkey
      && update.created_at >= pr.created_at
  })
}

pub fn git_pull_request_state_model(
  store: &EventStore,
  pr: &Event,
) -> Rx<Option<GitPullRequestState>> {
  let pr = pr.clone();
  git_pull_request_updates_model(store, &pr)
    .map(move |updates| get_git_pull_request_state(updates.first().unwrap_or(&pr)))
    .into_cloneable_boxed()
}

fn repository_timeline(store: &EventStore, repo: &AddressPointer, kind: u64) -> Rx<Vec<Event>> {
  store.timeline(&[tagged(
    &[kind],
    "a",
    &get_replaceable_address_from_pointer(repo),
  )])
}

pub fn git_repository_issues_model(store: &EventStore, repo: &AddressPointer) -> Rx<Vec<Event>> {
  repository_timeline(store, repo, GIT_ISSUE_KIND)
}

pub fn git_repository_pull_requests_model(
  store: &EventStore,
  repo: &AddressPointer,
) -> Rx<Vec<Event>> {
  repository_timeline(store, repo, GIT_PULL_REQUEST_KIND)
}

pub fn git_repository_patches_model(store: &EventStore, repo: &AddressPointer) -> Rx<Vec<Event>> {
  repository_timeline(store, repo, GIT_PATCH_KIND)
    .map(|mut patches| {
      patches.retain(is_git_patch_root);
      patches
    })
    .into_cloneable_boxed()
}

fn in_repo(event: &Event, repo: &AddressPointer) -> bool {
  is_valid_git_patch(event)
    && get_git_repository_reference(event).is_some_and(|p| is_address_pointer_same(&p, repo))
}

// Walk by id instead of recursively subscribing to an untrusted, possibly
// cyclic chain. Only a missing ancestor needs an individual loader subscription.
fn patch_root(store: &EventStore, patch: &Event, original: bool) -> Rx<Option<Event>> {
  let Some(repo) = get_git_repository_reference(patch) else {
    return once(None);
  };
  if !is_valid_git_patch(patch) {
    return once(None);
  }
  if is_git_patch_root(patch) && (!original || !is_git_patch_root_revision(patch)) {
    return once(Some(patch.clone()));
  }
  // An individual event lookup resolves immediately, including when a missing
  // ancestor arrives. The regular, batched repository timeline would lag it.
  let filter = tagged(
    &[GIT_PATCH_KIND],
    "a",
    &get_replaceable_address_from_pointer(&repo),
  );
  let patches = store.timeline_with_options(
    &[filter],
    crate::store::TimelineOptions {
      batch_window: None,
      ..Default::default()
    },
  );
  let patch = patch.clone();
  let store = store.clone();
  switch_map(patches, move |events| {
    let index: HashMap<_, _> = events
      .iter()
      .map(|event| (event.id.as_str(), event))
      .collect();
    let mut visited = HashSet::new();
    let mut current = &patch;
    while visited.insert(&current.id) && in_repo(current, &repo) {
      if is_git_patch_root(current) && (!original || !is_git_patch_root_revision(current)) {
        return once(Some(current.clone()));
      }
      let Some(previous) = get_git_patch_previous_pointer(current) else {
        break;
      };
      let Some(parent) = index.get(previous.id.as_str()) else {
        return store
          .event_by_pointer(crate::store::EventLookup::Event(previous))
          .map(|_| None)
          .into_cloneable_boxed();
      };
      current = parent;
    }
    once(None)
  })
  .distinct_until_changed()
  .into_cloneable_boxed()
}

pub fn git_patch_series_root_model(store: &EventStore, patch: &Event) -> Rx<Option<Event>> {
  patch_root(store, patch, false)
}

pub fn git_patch_original_root_model(store: &EventStore, patch: &Event) -> Rx<Option<Event>> {
  patch_root(store, patch, true)
}

fn series(root: &Event, events: Vec<Event>) -> Vec<Event> {
  let mut children = HashMap::<String, Vec<Event>>::new();
  for event in events {
    // The repository timeline already matched an address. A patch can
    // target several repositories, and this one needn't be its first tag.
    if event.id != root.id
      && !is_git_patch_root(&event)
      && is_valid_git_patch(&event)
      && let Some(previous) = get_git_patch_previous_pointer(&event)
    {
      children.entry(previous.id).or_default().push(event);
    }
  }
  let mut result = vec![root.clone()];
  let mut first = 0;
  loop {
    let mut next: Vec<_> = result[first..]
      .iter()
      .filter_map(|event| children.remove(&event.id))
      .flatten()
      .collect();
    if next.is_empty() {
      return result;
    }
    next.sort_by(|a, b| {
      a.created_at
        .cmp(&b.created_at)
        .then_with(|| a.id.cmp(&b.id))
    });
    first = result.len();
    result.extend(next);
  }
}

pub fn git_patch_series_model(store: &EventStore, patch: &Event) -> Rx<Vec<Event>> {
  let roots = git_patch_series_root_model(store, patch);
  let store = store.clone();
  switch_map(roots, move |root| {
    let Some((root, repo)) =
      root.and_then(|r| get_git_repository_reference(&r).map(|repo| (r, repo)))
    else {
      return once(Vec::new());
    };
    repository_timeline(&store, &repo, GIT_PATCH_KIND)
      .map(move |events| series(&root, events))
      .into_cloneable_boxed()
  })
}

pub fn git_patch_revisions_model(store: &EventStore, patch: &Event) -> Rx<Vec<Event>> {
  let roots = git_patch_original_root_model(store, patch);
  let store = store.clone();
  switch_map(roots, move |root| {
    let Some((root, repo)) =
      root.and_then(|r| get_git_repository_reference(&r).map(|repo| (r, repo)))
    else {
      return once(Vec::new());
    };
    matching(
      &store,
      tagged(&[GIT_PATCH_KIND], "e", &root.id),
      move |event| {
        is_git_patch_root_revision(event)
          && in_repo(event, &repo)
          && get_git_patch_previous_pointer(event).is_some_and(|p| p.id == root.id)
      },
    )
  })
}

pub fn git_patch_status_event_model(
  store: &EventStore,
  patch: &Event,
  maintainers: &[String],
) -> Rx<Option<Event>> {
  let roots = git_patch_original_root_model(store, patch);
  let store = store.clone();
  let maintainers = maintainers.to_vec();
  switch_map(roots, move |root| match root {
    Some(root) => git_status_event_model(&store, &root, &maintainers),
    None => once(None),
  })
}

pub fn git_patch_status_model(
  store: &EventStore,
  patch: &Event,
  maintainers: &[String],
) -> Rx<GitStatus> {
  git_patch_series_root_model(store, patch)
    .combine_latest(git_patch_status_event_model(store, patch, maintainers))
    .combine_latest(git_patch_series_model(store, patch))
    .map(|((root, status), series)| {
      let Some(status) = status else {
        return GitStatus::Open;
      };
      let kind = get_git_status_type(&status).unwrap_or(GitStatus::Open);
      let Some(root) = root.filter(is_git_patch_root_revision) else {
        return kind;
      };
      if kind != GitStatus::Applied {
        return kind;
      }
      let applied = get_git_status_applied_patch_ids(&status);
      if get_git_status_accepted_revision_id(&status) == Some(root.id.as_str())
        || series.iter().any(|e| applied.contains(&e.id))
      {
        GitStatus::Applied
      } else {
        GitStatus::Closed
      }
    })
    .into_cloneable_boxed()
}
