use super::*;
use crate::{
  candidate_wins,
  common::{
    casts::cast_event,
    helpers::{
      get_relay_discovery_network_type, get_relay_discovery_url, is_valid_relay_discovery,
    },
  },
};
use Nip66RelayStatus::{Offline, Online, Unknown};

#[derive(Default)]
pub(super) struct Snapshot {
  states: BTreeMap<String, Nip66RelayState>,
  pub(super) errors: BTreeMap<String, String>,
  pub(super) next_expiry: Option<u64>,
}

impl Snapshot {
  fn lookup(&self, url: &str) -> Option<&Nip66RelayState> {
    self.states.get(&normalize_url(url).ok()?)
  }

  pub(super) fn status(&self, url: &str) -> Nip66RelayStatus {
    self.lookup(url).map_or(Unknown, |s| s.state)
  }

  pub(super) fn get(&self, url: &str) -> Nip66RelayState {
    self.lookup(url).cloned().unwrap_or_default()
  }

  fn matching(&self, include: impl Fn(Nip66RelayStatus) -> bool) -> Vec<String> {
    self
      .states
      .iter()
      .filter(|(_, s)| include(s.state))
      .map(|(url, _)| url.clone())
      .collect()
  }
  pub(super) fn online(&self) -> Vec<String> {
    self.matching(|s| s == Online)
  }
  pub(super) fn healthy(&self) -> Vec<String> {
    self.matching(|s| s != Offline)
  }
  pub(super) fn unhealthy(&self) -> Vec<String> {
    self.matching(|s| s == Offline)
  }
}

type Reports = BTreeMap<String, Vec<Report>>;

#[derive(Default)]
pub(super) struct Evidence {
  reports: Arc<Reports>,
  errors: BTreeMap<String, String>,
  refresh_at: Option<u64>,
  revision: u64,
}

struct Report {
  monitor: String,
  event_id: String,
  observed_at: u64,
  reading: Option<Reading>,
  cadence: Option<(u64, u64)>,
}

// The default decoder needs only the validated RTT. Retain the full cast
// only for monitors that supply a decoder, called on each fresh projection.
enum Reading {
  Metric(Nip66RelayStatus),
  Provider(Box<RelayDiscovery>, InterpretReport),
}

impl Reading {
  fn status(&self, capability: Nip66Capability) -> Nip66RelayStatus {
    match self {
      Self::Metric(state) => *state,
      Self::Provider(report, decode) => decode(report, capability).unwrap_or(Unknown),
    }
  }
}

impl Report {
  fn window(&self, horizon: u64, age: u64) -> (u64, u64) {
    let observed = self.observed_at;
    let lifetime = self
      .cadence
      .filter(|(announced, _)| *announced <= horizon)
      .map_or(age, |(_, lifetime)| lifetime);
    (observed, observed.saturating_add(lifetime))
  }
}

impl Tracker {
  pub(super) fn snapshot(&self) -> Arc<Snapshot> {
    let now = (self.clock)();
    let current = self.changes.borrow().clone();
    if current.next_expiry.is_some_and(|end| now >= end) && !self.closed.is_cancelled() {
      self.refresh(now, |e| e.refresh_at.is_some_and(|end| now >= end));
      self.changes.borrow().clone()
    } else {
      current
    }
  }

  pub(super) fn set_error(&self, key: &str, error: Option<String>) {
    self.refresh((self.clock)(), |evidence| {
      if evidence.errors.get(key) == error.as_ref() {
        return false;
      }
      if let Some(message) = error {
        evidence.errors.insert(key.to_owned(), message);
      } else {
        evidence.errors.remove(key);
      }
      true
    });
  }

  fn refresh(&self, now: u64, update: impl FnOnce(&mut Evidence) -> bool) {
    // Provider decoders may read this tracker or update the store. Run them
    // without holding locks, and never let a slow projection replace a newer one.
    let (reports, errors, revision) = {
      let mut evidence = self.evidence.lock();
      if !update(&mut evidence) {
        return;
      }
      evidence.refresh_at = None;
      evidence.revision = evidence.revision.wrapping_add(1);
      (
        evidence.reports.clone(),
        evidence.errors.clone(),
        evidence.revision,
      )
    };
    let snapshot = self.project(&reports, errors, now);
    let mut evidence = self.evidence.lock();
    if evidence.revision == revision && !self.closed.is_cancelled() {
      evidence.refresh_at = snapshot.next_expiry;
      self.changes.send_replace(Arc::new(snapshot));
      // BehaviorSubject replays synchronously, including to a subscriber
      // created by another observer. Never hold the write lock here.
      drop(evidence);
      let _ = self.notifications.clone().on_next(());
    }
  }

  pub(super) fn replace_reports(&self, events: Vec<Event>) {
    let mut lifetimes = HashMap::new();
    let mut latest: BTreeMap<String, BTreeMap<String, Event>> = BTreeMap::new();
    for event in events {
      if event.kind == RELAY_MONITOR_ANNOUNCEMENT_KIND {
        if let Ok(announcement) = RelayMonitor::new(event, &self.store)
          && let Some(frequency) = announcement.frequency().filter(|f| *f > 0)
        {
          lifetimes.insert(
            announcement.event.pubkey.clone(),
            (
              announcement.event.created_at.saturating_mul(1000),
              frequency.saturating_mul(3000).min(self.options.max_age),
            ),
          );
        }
        continue;
      }
      if !is_valid_relay_discovery(&event) {
        continue;
      }
      let Some(url) = get_relay_discovery_url(&event).and_then(|url| normalize_url(url).ok())
      else {
        continue;
      };
      if !url.starts_with("ws://") && !url.starts_with("wss://") {
        continue;
      }
      let reports = latest.entry(url).or_default();
      if reports
        .get(&event.pubkey)
        .is_none_or(|current| candidate_wins(&event, current))
      {
        reports.insert(event.pubkey.clone(), event);
      }
    }
    let decoders: HashMap<_, _> = self
      .options
      .monitors
      .iter()
      .filter_map(|m| Some((m.pubkey.as_str(), m.interpret_report.as_ref()?)))
      .collect();
    let tag = format!("rtt-{}", self.options.capability.as_str());
    let mut reports = BTreeMap::new();
    for (url, by_author) in latest {
      let host = get_url_hostname(&url).unwrap_or_default();
      let mut observations = Vec::new();
      for (monitor, event) in by_author {
        let network = get_relay_discovery_network_type(&event).unwrap_or("clearnet");
        let matches_network = network == self.options.network.as_str()
          && (!host.ends_with(".onion") || network == "tor")
          && (!host.ends_with(".i2p") || network == "i2p");
        let observed_at = event.created_at.saturating_mul(1000);
        let event_id = event.id.clone();
        let reading = if !matches_network {
          None
        } else if let Some(decoder) = decoders.get(monitor.as_str()) {
          cast_event::<RelayDiscovery>(event, &self.store)
            .ok()
            .map(|report| Reading::Provider(Box::new(report), Arc::clone(decoder)))
        } else {
          let state = if get_tag_value(&event, &tag).is_some_and(non_negative_number) {
            Online
          } else {
            Unknown
          };
          Some(Reading::Metric(state))
        };
        observations.push(Report {
          cadence: lifetimes.get(&monitor).copied(),
          monitor,
          event_id,
          observed_at,
          reading,
        });
      }
      reports.insert(url, observations);
    }
    self.refresh((self.clock)(), |evidence| {
      evidence.reports = Arc::new(reports);
      true
    });
  }

  fn project(&self, reports: &Reports, errors: BTreeMap<String, String>, now: u64) -> Snapshot {
    let horizon = now.saturating_add(self.options.max_clock_skew);
    let mut next = Snapshot {
      errors,
      ..Default::default()
    };
    let mut active = HashSet::new();
    // Fresh evidence for another network still establishes that a monitor
    // is publishing, even though its reachability verdict does not apply.
    for report in reports.values().flatten() {
      let (observed, expires) = report.window(horizon, self.options.max_age);
      if observed <= horizon && expires > now {
        active.insert(&report.monitor);
        next.next_expiry = Some(next.next_expiry.unwrap_or(u64::MAX).min(expires));
      }
    }
    for (url, group) in reports {
      let mut observations = Vec::new();
      for report in group {
        let (observed_at, expires_at) = report.window(horizon, self.options.max_age);
        let Some(reading) = &report.reading else {
          continue;
        };
        if observed_at > horizon {
          continue;
        }
        let mut state = if expires_at <= now {
          if !self.options.stale_as_offline || !active.contains(&report.monitor) {
            continue;
          }
          Offline
        } else {
          reading.status(self.options.capability)
        };
        if state == Offline && next.errors.contains_key(&report.monitor) {
          state = Unknown;
        }
        observations.push(Nip66RelayObservation {
          monitor: report.monitor.clone(),
          event_id: report.event_id.clone(),
          state,
          observed_at,
          expires_at,
        });
      }
      let state = if observations.iter().any(|o| o.state == Online) {
        Online
      } else if observations.iter().filter(|o| o.state == Offline).count() >= self.quorum {
        Offline
      } else {
        Unknown
      };
      next.states.insert(
        url.clone(),
        Nip66RelayState {
          state,
          observations,
        },
      );
    }
    next
  }
}

// Number(value) accepts non-decimal string literals too. Require the whole
// field to parse so a malformed metric cannot produce positive evidence.
pub(super) fn non_negative_number(text: &str) -> bool {
  let text = text.trim_matches(|c: char| c.is_whitespace() && c != '\u{85}' || c == '\u{feff}');
  for (prefix, radix) in [("0x", 16), ("0b", 2), ("0o", 8)] {
    if text
      .get(..2)
      .is_some_and(|s| s.eq_ignore_ascii_case(prefix))
    {
      let digits = &text[2..];
      return !digits.is_empty()
        && digits
          .chars()
          .try_fold(0., |n, digit| {
            Some(n * f64::from(radix) + f64::from(digit.to_digit(radix)?))
          })
          .is_some_and(f64::is_finite);
    }
  }
  text.parse::<f64>().is_ok_and(|n| n.is_finite() && n >= 0.)
}
