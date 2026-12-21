use super::*;
use crate::{helpers::add_relay_hints_to_pointer, rx::combine_latest};
use h::{ReportReason, ReportTargetType, Reported};
use indexmap::IndexSet;

event_cast!(Report, h::is_valid_report);
event_cast!(RelayDiscovery, h::is_valid_relay_discovery);
event_cast!(RelayMonitor, h::is_valid_relay_monitor_announcement);

impl Report {
  fields! {
    targets: Vec<h::ReportTarget> = h::get_report_targets,
    reported: Option<Reported> = h::get_reported,
    servers: Vec<String> = h::get_report_servers,
  }

  pub fn reported_users(&self) -> Vec<User> {
    self
      .targets()
      .into_iter()
      .filter(|target| target.r#type == ReportTargetType::User)
      .filter_map(|target| cast_user(target.value, &self.store).ok())
      .collect()
  }

  pub fn is_blob_report(&self) -> bool {
    self
      .targets()
      .iter()
      .any(|target| target.r#type == ReportTargetType::Blob)
  }

  pub fn reported_event_pointers(&self) -> Vec<EventPointer> {
    let ids: IndexSet<_> = self
      .event
      .tags
      .iter()
      .filter_map(|tag| match &tag[..] {
        [key, id, ..] if key == "e" && h::is_report_identifier(id) => Some(id),
        _ => None,
      })
      .collect();
    let seen = self.seen();
    ids
      .into_iter()
      .map(|id| {
        add_relay_hints_to_pointer(
          &EventPointer {
            id: id.clone(),
            ..Default::default()
          },
          &seen,
        )
      })
      .collect()
  }

  pub fn reported_events(&self) -> Rx<Vec<Option<Event>>> {
    self.reference("reported_events", |store| {
      let pointers = self.reported_event_pointers();
      if pointers.is_empty() {
        of(Vec::new())
      } else {
        combine_latest(
          pointers
            .into_iter()
            .map(|p| store.event_by_pointer(EventLookup::Event(p))),
        )
      }
    })
  }

  pub fn is_user_report(&self) -> bool {
    matches!(self.reported(), Some(Reported::User(_)))
  }
  pub fn is_event_report(&self) -> bool {
    matches!(self.reported(), Some(Reported::Event(_)))
  }

  pub fn reason(&self) -> Option<ReportReason> {
    self.reported().and_then(|report| match report {
      Reported::User(report) => report.reason,
      Reported::Event(report) => report.reason,
    })
  }

  pub fn comment(&self) -> Option<String> {
    self.reported().and_then(|report| match report {
      Reported::User(report) => report.comment,
      Reported::Event(report) => report.comment,
    })
  }

  pub fn reported_pubkey(&self) -> Option<String> {
    self.reported().map(|report| match report {
      Reported::User(report) => report.pubkey,
      Reported::Event(report) => report.pubkey,
    })
  }

  pub fn reported_user(&self) -> Option<User> {
    self
      .reported_pubkey()
      .and_then(|pubkey| cast_user(pubkey, &self.store).ok())
  }

  pub fn reported_event_id(&self) -> Option<String> {
    self.reported().and_then(|report| match report {
      Reported::User(_) => None,
      Reported::Event(report) => Some(report.id),
    })
  }

  pub fn reported_event(&self) -> Rx<Option<Event>> {
    self.reference("reported_event", |store| match self.reported_event_id() {
      Some(id) => store.event(&id),
      None => of(None),
    })
  }

  pub fn blobs(&self) -> Option<Vec<String>> {
    self.reported().and_then(|report| match report {
      Reported::User(_) => None,
      Reported::Event(report) => Some(report.blobs),
    })
  }
}

impl RelayDiscovery {
  fields! {
    url: Option<&str> = h::get_relay_discovery_url,
    network_type: Option<&str> = h::get_relay_discovery_network_type,
    types: Vec<String> = h::get_relay_discovery_types,
    attributes: Vec<String> = h::get_relay_discovery_attributes,
    supported_nips: Vec<String> = h::get_relay_discovery_supported_nips,
    requirements: Vec<String> = h::get_relay_discovery_requirements,
    topics: Vec<String> = h::get_relay_discovery_topics,
    accepted_kinds: Vec<String> = h::get_relay_discovery_accepted_kinds,
    geohash: Option<&str> = h::get_relay_discovery_geohash,
    geohashes: Vec<String> = h::get_relay_discovery_geohashes,
  }

  pub fn rtt_open(&self) -> Option<u64> {
    h::get_relay_discovery_rtt(&self.event, "open")
  }
  pub fn rtt_read(&self) -> Option<u64> {
    h::get_relay_discovery_rtt(&self.event, "read")
  }
  pub fn rtt_write(&self) -> Option<u64> {
    h::get_relay_discovery_rtt(&self.event, "write")
  }
}

impl RelayMonitor {
  fields! {
    frequency: Option<u64> = h::get_monitor_frequency,
    timeouts: Vec<h::MonitorTimeout> = h::get_monitor_timeouts,
    checks: Vec<String> = h::get_monitor_checks,
    geohash: Option<&str> = h::get_monitor_geohash,
  }

  pub fn relay_status(&self, relay: &str) -> Rx<Option<RelayDiscovery>> {
    let source = self
      .store
      .replaceable(h::RELAY_DISCOVERY_KIND, &self.event.pubkey, Some(relay));
    cast_event_stream(source, &self.store)
  }
}
