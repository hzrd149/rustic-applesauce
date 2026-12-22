use std::collections::{HashMap, HashSet};
use std::time::Duration;

use indexmap::IndexSet;
use tokio::time::Instant;

use super::{
  TimelineReason as Reason, TimelineState as State, TimelineStatus, TimelineWindow as Range,
};
use crate::helpers::compile_filter;
use crate::loaders::LoaderError;
use crate::{Event, Filter};

type Matches = Box<dyn Fn(&Event) -> bool + Send + Sync>;

impl Range {
  fn overlaps(self, other: Self) -> bool {
    self.since <= other.until && other.since <= self.until
  }
  fn contains(self, other: Self) -> bool {
    self.since <= other.since && self.until >= other.until
  }

  fn gaps(self, covered: &[Self]) -> Vec<Self> {
    let mut since = self.since;
    let mut gaps = Vec::new();
    for part in covered {
      if part.until < since {
        continue;
      }
      if part.since > self.until {
        break;
      }
      if part.since > since {
        gaps.push(Self {
          since,
          until: part.since - 1,
        });
      }
      since = part.until + 1;
    }
    if since <= self.until {
      gaps.push(Self {
        since,
        until: self.until,
      });
    }
    gaps
  }
}

fn cover(ranges: &mut Vec<Range>, range: Range) {
  if range.since > range.until {
    return;
  }
  let first = ranges.partition_point(|part| part.until + 1 < range.since);
  let last = ranges.partition_point(|part| part.since <= range.until + 1);
  let mut merged = range;
  if last > first {
    merged.since = merged.since.min(ranges[first].since);
    merged.until = merged.until.max(ranges[last - 1].until);
  }
  ranges.splice(first..last, [merged]);
}

fn intersect(left: &[Range], right: &[Range]) -> Vec<Range> {
  let mut result = Vec::new();
  let (mut i, mut j) = (0, 0);
  while i < left.len() && j < right.len() {
    let (a, b) = (left[i], right[j]);
    if a.overlaps(b) {
      result.push(Range {
        since: a.since.max(b.since),
        until: a.until.min(b.until),
      });
    }
    if a.until < b.until {
      i += 1;
    } else {
      j += 1;
    }
  }
  result
}

#[cfg(test)]
mod tests;

fn same_shape(left: &Filter, right: &Filter) -> bool {
  left.authors.is_some()
    && right.authors.is_some()
    && Filter {
      authors: None,
      ..left.clone()
    } == Filter {
      authors: None,
      ..right.clone()
    }
}

#[derive(Clone, Copy)]
pub(super) struct Window {
  pub visible: Range,
  pub horizon: u64,
  pub prefetch: usize,
}

#[derive(Clone)]
struct Failure {
  range: Range,
  error: LoaderError,
  retry_at: Instant,
}

struct FilterState {
  key: usize,
  owner: usize,
  filter: Filter,
  matches: Matches,
  covered: Vec<Range>,
  boundaries: HashMap<u64, HashSet<String>>,
  blocked: HashSet<u64>,
  failures: Vec<Failure>,
  ids: HashSet<String>,
  times: Vec<u64>,
  ahead: Option<Range>,
}

impl FilterState {
  fn new(key: usize, owner: usize, filter: Filter) -> Self {
    Self {
      key,
      owner,
      matches: Box::new(compile_filter(&filter)),
      filter,
      covered: vec![],
      boundaries: HashMap::new(),
      blocked: HashSet::new(),
      failures: vec![],
      ids: HashSet::new(),
      times: vec![],
      ahead: None,
    }
  }

  fn authors(&mut self, authors: Vec<String>) {
    self.filter.authors = Some(authors);
    self.matches = Box::new(compile_filter(&self.filter));
  }

  fn merge(&mut self, mut other: Self) {
    let mut authors = self.filter.authors.take().expect("grouped author filter");
    authors.extend(other.filter.authors.take().expect("grouped author filter"));
    self.authors(authors);
    self.covered = intersect(&self.covered, &other.covered);
    self.boundaries.clear();
    self.blocked.extend(other.blocked);
    self.failures.extend(other.failures);
    self.ids.extend(other.ids);
    self.times.extend(other.times);
    self.times.sort_unstable();
    self.ahead = None;
  }

  fn enclosing(&self, window: Range) -> Option<Range> {
    self.covered.iter().copied().find(|r| r.contains(window))
  }

  fn target(&mut self, window: Window) -> Range {
    let Window {
      visible,
      horizon,
      prefetch: n,
    } = window;
    if visible.since > visible.until {
      return visible;
    }
    let Some(part) = self.enclosing(visible).filter(|_| n > 0) else {
      return visible;
    };
    let below = self.times.partition_point(|t| *t < visible.since);
    let bottom = self.times.partition_point(|t| *t < part.since);
    let since = if below - bottom >= n {
      self.times[below - n]
    } else {
      0
    };
    let above = self.times.partition_point(|t| *t <= visible.until);
    let top = self.times.partition_point(|t| *t <= part.until);
    let until = if top - above >= n {
      self.times[above + n - 1]
    } else if part.until >= horizon {
      horizon
    } else {
      // A stable estimate keeps small viewport changes from continuously
      // issuing tiny forward requests. Reanchor at half the estimate.
      let ahead = self.ahead.get_or_insert_with(|| {
        let from = bottom.max(top.saturating_sub(n));
        let known = top - from;
        let estimate = if known > 1 {
          let span = u128::from(part.until - self.times[from]);
          (span * n as u128)
            .div_ceil(known as u128)
            .min(u64::MAX as u128) as u64
        } else {
          visible.until - visible.since
        };
        Range {
          since: part.until,
          until: part.until.saturating_add(estimate.max(60)),
        }
      });
      horizon.min(part.until.max(ahead.until))
    };
    Range {
      since: since.min(visible.since),
      until: until.max(visible.until),
    }
  }

  fn status(&mut self, source: &str, window: Window, prefetch: bool) -> TimelineStatus {
    let visible = window.visible;
    let mut buffer = self.target(window);
    if buffer.since == 0
      && let Some(part) = self.enclosing(visible)
    {
      buffer.since = part.since;
    }
    let failure = self
      .failures
      .iter()
      .find(|failure| failure.range.overlaps(visible));
    let blocked = self
      .blocked
      .iter()
      .any(|t| visible.since <= *t && *t <= visible.until);
    let (state, reason, error) = if let Some(failure) = failure {
      (
        State::Incomplete,
        Some(Reason::Request),
        Some(failure.error.clone()),
      )
    } else if !visible.gaps(&self.covered).is_empty() {
      (State::Loading, None, None)
    } else if blocked {
      (
        State::Incomplete,
        Some(Reason::Boundary),
        Some(LoaderError::Boundary),
      )
    } else if prefetch {
      (State::Prefetching, None, None)
    } else {
      (State::Covered, None, None)
    };
    TimelineStatus {
      source: source.into(),
      filter: self.filter.clone(),
      window: visible,
      buffer,
      state,
      reason,
      error,
    }
  }

  fn gaps(&mut self, window: Window) -> Vec<Range> {
    let mut gaps = self.target(window).gaps(&self.covered);
    for failure in &self.failures {
      gaps = gaps
        .into_iter()
        .flat_map(|gap| gap.gaps(&[failure.range]))
        .collect();
    }
    gaps
  }

  fn query(&self, range: Range, limit: usize) -> (Filter, Page) {
    let previous = self.covered.iter().rfind(|part| part.until < range.since);
    let since = previous.map(|part| part.until + 1);
    let query = Range {
      since: since.unwrap_or(0),
      until: range.until,
    };
    let filter = Filter {
      since,
      until: Some(query.until),
      limit: Some(limit),
      ..self.filter.clone()
    };
    let page = Page {
      key: self.key,
      query,
      matches: Box::new(compile_filter(&filter)),
      boundary: self
        .boundaries
        .get(&range.until)
        .cloned()
        .unwrap_or_default(),
      oldest: None,
      ids: HashSet::new(),
      fresh: false,
    };
    (filter, page)
  }

  fn record(&mut self, event: &Event, page: &mut Page) -> bool {
    if event.created_at > page.query.until || !(page.matches)(event) || !(self.matches)(event) {
      return false;
    }
    if self.ids.insert(event.id.clone()) {
      let i = self.times.partition_point(|t| *t < event.created_at);
      self.times.insert(i, event.created_at);
    }
    page.fresh |= !page.boundary.contains(&event.id);
    if page.oldest.is_none_or(|t| event.created_at < t) {
      page.oldest = Some(event.created_at);
      page.ids.clear();
    }
    if page.oldest == Some(event.created_at) {
      page.ids.insert(event.id.clone());
    }
    true
  }

  fn commit(&mut self, mut page: Page, capped: bool) {
    let until = page.query.until;
    self.boundaries.remove(&until);
    match page.oldest {
      None => cover(&mut self.covered, page.query),
      Some(_) if !page.fresh && !capped => cover(&mut self.covered, page.query),
      Some(_) if !page.fresh => {
        self.blocked.insert(until);
        cover(
          &mut self.covered,
          Range {
            since: until,
            until,
          },
        );
      }
      Some(oldest) => {
        cover(
          &mut self.covered,
          Range {
            since: oldest.saturating_add(1),
            until,
          },
        );
        if oldest == until {
          page.ids.extend(page.boundary);
        }
        self.boundaries.insert(oldest, page.ids);
      }
    }
  }
}

struct Page {
  key: usize,
  query: Range,
  matches: Matches,
  boundary: HashSet<String>,
  oldest: Option<u64>,
  ids: HashSet<String>,
  fresh: bool,
}

struct Active {
  range: Range,
  prefetch: bool,
  pages: Vec<Page>,
  returned: usize,
  started_at: u64,
}

#[derive(Default)]
pub(super) struct Branch {
  states: Vec<FilterState>,
  active: Option<Active>,
  next_key: usize,
  largest: usize,
  failures: u32,
  waiting: Option<(Instant, u64)>,
}

impl Branch {
  fn busy(&self, key: usize) -> bool {
    self
      .active
      .as_ref()
      .is_some_and(|job| job.pages.iter().any(|page| page.key == key))
  }

  fn consolidate(&mut self, window: Window) {
    let busy: HashSet<_> = self
      .active
      .iter()
      .flat_map(|job| job.pages.iter().map(|p| p.key))
      .collect();
    let ready = |state: &mut FilterState| {
      !busy.contains(&state.key)
        && state.filter.authors.is_some()
        && state.target(window).gaps(&state.covered).is_empty()
    };
    for i in 0..self.states.len() {
      if i >= self.states.len() {
        break;
      }
      if !ready(&mut self.states[i]) {
        continue;
      }
      for j in (i + 1..self.states.len()).rev() {
        if self.states[i].owner == self.states[j].owner && ready(&mut self.states[j]) {
          let other = self.states.remove(j);
          self.states[i].merge(other);
        }
      }
    }
  }

  pub fn reconcile(&mut self, next: Vec<Filter>, window: Option<Window>) -> bool {
    let mut remaining = std::mem::take(&mut self.states);
    let mut result = Vec::new();
    for (owner, mut filter) in next.into_iter().enumerate() {
      if let Some(position) = remaining.iter().position(|state| state.filter == filter) {
        let mut same = remaining.remove(position);
        same.owner = owner;
        result.push(same);
        continue;
      }
      if let Some(authors) = &filter.authors {
        let mut wanted: IndexSet<_> = authors.iter().cloned().collect();
        let start = result.len();
        let mut i = 0;
        while i < remaining.len() {
          let state = &remaining[i];
          if !same_shape(&state.filter, &filter) {
            i += 1;
            continue;
          }
          let current = state
            .filter
            .authors
            .as_ref()
            .expect("matching author filters");
          let kept: Vec<_> = current
            .iter()
            .filter(|author| wanted.shift_remove(*author))
            .cloned()
            .collect();
          if kept.is_empty() {
            i += 1;
            continue;
          }
          let mut group = remaining.remove(i);
          group.authors(kept);
          group.owner = owner;
          result.push(group);
        }
        if wanted.is_empty() {
          continue;
        }
        if let Some(empty) = result[start..]
          .iter_mut()
          .find(|group| group.covered.is_empty() && !self.busy(group.key))
        {
          let mut authors = empty
            .filter
            .authors
            .take()
            .expect("matching author filters");
          authors.extend(wanted);
          empty.authors(authors);
          continue;
        }
        filter.authors = Some(wanted.into_iter().collect());
      }
      self.next_key += 1;
      result.push(FilterState::new(self.next_key, owner, filter));
    }
    self.states = result;
    let cancelled = self.active.as_ref().is_some_and(|job| {
      job
        .pages
        .iter()
        .all(|page| !self.states.iter().any(|state| state.key == page.key))
    });
    if cancelled {
      self.active = None;
    }
    if let Some(window) = window {
      self.consolidate(window);
    }
    cancelled
  }

  pub fn change_window(&mut self, window: Window) -> bool {
    for state in &mut self.states {
      if state
        .ahead
        .is_some_and(|ahead| window.visible.until > ahead.since + (ahead.until - ahead.since) / 2)
      {
        state.ahead = None;
      }
    }
    self.expire();
    let Some(active) = &self.active else {
      return false;
    };
    let mut target = window.visible;
    if window.visible.since <= window.visible.until {
      for state in &mut self.states {
        let part = state.target(window);
        target.since = target.since.min(part.since);
        target.until = target.until.max(part.until);
      }
    }
    let preempt = active.prefetch
      && self.states.iter().any(|s| {
        window
          .visible
          .gaps(&s.covered)
          .iter()
          .any(|g| !g.overlaps(active.range))
      });
    let cancelled = target.since > target.until || !active.range.overlaps(target) || preempt;
    if cancelled {
      self.active = None;
    }
    cancelled
  }

  pub fn expire(&mut self) {
    let now = Instant::now();
    for state in &mut self.states {
      state.failures.retain(|f| f.retry_at > now);
    }
  }

  pub fn retry_at(&self) -> Option<Instant> {
    self
      .states
      .iter()
      .flat_map(|state| state.failures.iter())
      .map(|f| f.retry_at)
      .min()
  }

  pub fn statuses(&mut self, source: &str, window: Window) -> Vec<TimelineStatus> {
    let prefetch = self.active.as_ref().is_some_and(|job| job.prefetch);
    self
      .states
      .iter_mut()
      .map(|state| state.status(source, window, prefetch))
      .collect()
  }

  pub fn start(
    &mut self,
    window: Window,
    limit: usize,
    now_ms: u64,
  ) -> Option<(Vec<Filter>, Instant)> {
    if self.active.is_some() || window.visible.since > window.visible.until {
      return None;
    }
    let mut gaps = Vec::new();
    for (i, state) in self.states.iter_mut().enumerate() {
      for range in state.gaps(window) {
        gaps.push((i, range));
      }
    }
    let prefetch = !gaps.iter().any(|(_, gap)| gap.overlaps(window.visible));
    gaps.retain(|(i, gap)| {
      if prefetch {
        window.visible.gaps(&self.states[*i].covered).is_empty()
      } else {
        gap.overlaps(window.visible)
      }
    });
    gaps.sort_by_key(|(_, gap)| gap.since);
    let &(_, range) = if prefetch {
      gaps
        .iter()
        .rfind(|(_, gap)| gap.until < window.visible.since)
        .or_else(|| {
          gaps
            .iter()
            .find(|(_, gap)| gap.since > window.visible.until)
        })
    } else {
      gaps.last()
    }?;
    let (filters, pages) = gaps
      .into_iter()
      .filter(|(_, r)| *r == range)
      .map(|(i, _)| self.states[i].query(range, limit))
      .unzip();
    let (started, started_at) = *self.waiting.get_or_insert_with(|| (Instant::now(), now_ms));
    self.active = Some(Active {
      range,
      prefetch,
      pages,
      returned: 0,
      started_at,
    });
    Some((filters, started))
  }

  pub fn receive(&mut self, event: &Event) -> bool {
    self.waiting = None;
    let job = self.active.as_mut().expect("active page");
    job.returned += 1;
    let mut matching = false;
    for page in &mut job.pages {
      if let Some(state) = self.states.iter_mut().find(|s| s.key == page.key) {
        matching |= state.record(event, page);
      }
    }
    matching
  }

  pub fn finish(
    &mut self,
    window: Window,
    error: Option<&LoaderError>,
    retry_delay: Duration,
  ) -> u64 {
    self.waiting = None;
    let job = self.active.take().expect("active page");
    if let Some(error) = error {
      let delay = retry_delay
        .saturating_mul(1 << self.failures.min(31))
        .min(Duration::from_secs(300));
      self.failures = self.failures.saturating_add(1);
      let failure = Failure {
        range: job.range,
        error: error.clone(),
        retry_at: Instant::now() + delay,
      };
      for state in &mut self.states {
        if job.pages.iter().any(|p| p.key == state.key) {
          state.failures.push(failure.clone());
        }
      }
    } else {
      self.failures = 0;
      let capped = job.returned >= self.largest;
      self.largest = self.largest.max(job.returned);
      for page in job.pages {
        if let Some(state) = self.states.iter_mut().find(|s| s.key == page.key) {
          state.commit(page, capped);
        }
      }
    }
    self.consolidate(window);
    job.started_at
  }
}
