use super::*;

fn state(key: usize, authors: &[&str]) -> FilterState {
  FilterState::new(
    key,
    0,
    Filter {
      authors: Some(authors.iter().copied().map(String::from).collect()),
      ..Default::default()
    },
  )
}

fn visible() -> Window {
  Window {
    visible: Range::new(100, 200),
    horizon: 1000,
    prefetch: 0,
  }
}

#[test]
fn timeline_author_groups_merge_only_their_common_history_and_keep_uncovered_gaps() {
  let mut a = state(1, &["a"]);
  let mut b = state(2, &["b"]);
  a.covered = vec![Range::new(0, 40), Range::new(60, 100), Range::new(120, 250)];
  b.covered = vec![Range::new(50, 90), Range::new(115, 260)];
  a.merge(b);
  assert_eq!(a.covered, [Range::new(60, 90), Range::new(120, 250)]);
  assert_eq!(a.filter.authors.unwrap(), ["a", "b"]);
}

#[test]
fn timeline_prefetch_stops_at_the_count_of_known_events_in_each_direction() {
  let mut a = state(1, &["a"]);
  a.covered = vec![Range::new(50, 300)];
  a.times = vec![15, 65, 66, 100, 200, 205, 208, 250, 350];
  let window = Window {
    prefetch: 2,
    ..visible()
  };
  assert_eq!(a.target(window), Range::new(65, 208));
  let window = Window {
    prefetch: 3,
    ..visible()
  };
  assert_eq!(a.target(window), Range::new(0, 250));
}

#[tokio::test(start_paused = true)]
async fn timeline_retries_only_the_failed_groups_and_stops_work_for_future_windows() {
  let mut branch = Branch::default();
  let original = state(1, &["a"]).filter;
  branch.reconcile(vec![original.clone()], None);
  let window = visible();
  assert!(branch.start(window, 10, 75).is_some());
  let expanded = state(1, &["a", "b"]).filter;
  assert!(!branch.reconcile(vec![expanded], Some(window)));
  assert_eq!(
    branch.finish(window, Some(&LoaderError::Timeout), Duration::from_secs(2)),
    75
  );
  let (retry, _) = branch.start(window, 10, 80).unwrap();
  assert_eq!(retry.len(), 1);
  assert_eq!(retry[0].authors.as_ref().unwrap(), &["b"]);
  let future = Window {
    visible: Range::new(1002, 1000),
    ..window
  };
  assert!(branch.change_window(future));
  assert!(branch.start(future, 10, 80).is_none());
  tokio::time::advance(Duration::from_secs(2)).await;
  branch.change_window(window);
  let (both, _) = branch.start(window, 10, 90).unwrap();
  assert_eq!(both.len(), 2);
  assert_eq!(both[0].authors, original.authors);
}

#[test]
fn unstarted_author_filters_can_be_extended_without_restarting_other_loads() {
  let mut branch = Branch::default();
  let window = visible();
  branch.reconcile(vec![state(1, &["a"]).filter], None);
  branch.reconcile(vec![state(1, &["a", "b"]).filter], None);
  let (first, _) = branch.start(window, 10, 1).unwrap();
  assert_eq!(first.len(), 1);
  assert_eq!(first[0].authors.as_ref().unwrap(), &["a", "b"]);
  branch.reconcile(vec![state(1, &["a", "b", "c"]).filter], Some(window));
  branch.reconcile(vec![state(1, &["a", "b", "c", "d"]).filter], Some(window));
  let reports = branch.statuses("test", window);
  assert_eq!(reports.len(), 2);
  assert_eq!(reports[0].filter.authors.as_ref().unwrap(), &["a", "b"]);
  assert_eq!(reports[1].filter.authors.as_ref().unwrap(), &["c", "d"]);
}
