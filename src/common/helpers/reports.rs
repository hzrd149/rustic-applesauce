use super::{first, named, part, values};
use crate::{
  Event,
  helpers::{
    AddressPointer, EventPointer, ProfilePointer, get_address_pointer_from_a_tag,
    get_event_pointer_from_e_tag, get_profile_pointer_from_p_tag, get_replaceable_identifier,
  },
};
use serde::{Deserialize, Serialize};

pub const USER_STATUS_KIND: u64 = 30315;
pub const USER_STATUS_POINTER_SYMBOL: &str = "user-status-pointer";
pub type UserStatusType = String;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", content = "data")]
pub enum UserStatusPointer {
  #[serde(rename = "nevent")]
  Event(EventPointer),
  #[serde(rename = "nprofile")]
  Profile(ProfilePointer),
  #[serde(rename = "naddr")]
  Address(AddressPointer),
  #[serde(rename = "url")]
  Url(String),
}
impl From<EventPointer> for UserStatusPointer {
  fn from(p: EventPointer) -> Self {
    Self::Event(p)
  }
}
impl From<AddressPointer> for UserStatusPointer {
  fn from(p: AddressPointer) -> Self {
    Self::Address(p)
  }
}
impl From<ProfilePointer> for UserStatusPointer {
  fn from(p: ProfilePointer) -> Self {
    Self::Profile(p)
  }
}
impl From<String> for UserStatusPointer {
  fn from(s: String) -> Self {
    Self::Url(s)
  }
}
impl From<&str> for UserStatusPointer {
  fn from(s: &str) -> Self {
    Self::Url(s.into())
  }
}

pub fn is_valid_user_status(event: &Event) -> bool {
  event.kind == USER_STATUS_KIND && first(&event.tags, "d").is_some()
}
pub fn get_user_status_type(event: &Event) -> &str {
  get_replaceable_identifier(event)
}
pub fn is_user_status_cleared(event: &Event) -> bool {
  event.content.trim().is_empty()
}
pub fn get_user_status_pointer(event: &Event) -> Option<UserStatusPointer> {
  let tag = |name: &'static str| named(&event.tags, name).find(|t| part(t, 1).is_some());
  if let Some(p) = tag("p").and_then(get_profile_pointer_from_p_tag) {
    return Some(p.into());
  }
  if let Some(e) = tag("e").and_then(get_event_pointer_from_e_tag) {
    return Some(e.into());
  }
  if let Some(a) = tag("a").and_then(get_address_pointer_from_a_tag) {
    return Some(a.into());
  }
  Some(tag("r")?[1].as_str().into())
}

pub const REPORT_KIND: u64 = 1984;
pub const PARSED_REPORT_SYMBOL: &str = "parsed-report";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ReportReason {
  Nudity,
  Malware,
  Profanity,
  Illegal,
  Spam,
  Impersonation,
  Other,
}

fn parse_reason(tag: &[String]) -> Option<ReportReason> {
  Some(match part(tag, 2)? {
    "nudity" => ReportReason::Nudity,
    "malware" => ReportReason::Malware,
    "profanity" => ReportReason::Profanity,
    "illegal" => ReportReason::Illegal,
    "spam" => ReportReason::Spam,
    "impersonation" => ReportReason::Impersonation,
    "other" => ReportReason::Other,
    _ => return None,
  })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ReportTargetType {
  User,
  Event,
  Blob,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReportTarget {
  pub r#type: ReportTargetType,
  pub value: String,
  pub reason: ReportReason,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReportedUser {
  pub event: Event,
  pub pubkey: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub reason: Option<ReportReason>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub comment: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReportedEvent {
  pub event: Event,
  pub pubkey: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub reason: Option<ReportReason>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub comment: Option<String>,
  pub id: String,
  pub blobs: Vec<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum Reported {
  User(ReportedUser),
  Event(ReportedEvent),
}

pub fn is_report_identifier(value: &str) -> bool {
  value.len() == 64
    && value
      .bytes()
      .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
}
fn report_tags<'a>(event: &'a Event, name: &'a str) -> impl Iterator<Item = &'a [String]> {
  named(&event.tags, name).filter(|tag| part(tag, 1).is_some_and(is_report_identifier))
}
pub fn get_report_targets(event: &Event) -> Vec<ReportTarget> {
  if event.kind != REPORT_KIND {
    return vec![];
  }
  event
    .tags
    .iter()
    .filter_map(|tag| {
      let r#type = match part(tag, 0)? {
        "p" => ReportTargetType::User,
        "e" => ReportTargetType::Event,
        "x" => ReportTargetType::Blob,
        _ => return None,
      };
      let value = part(tag, 1).filter(|s| is_report_identifier(s))?.to_owned();
      Some(ReportTarget {
        r#type,
        value,
        reason: parse_reason(tag)?,
      })
    })
    .collect()
}
pub fn get_reported(event: &Event) -> Option<Reported> {
  if event.kind != REPORT_KIND {
    return None;
  }
  let user = report_tags(event, "p").next()?;
  let pubkey = user[1].clone();
  let comment = (!event.content.is_empty()).then(|| event.content.trim().to_owned());
  if let Some(target) = report_tags(event, "e").next() {
    let reason = parse_reason(target).or_else(|| report_tags(event, "x").find_map(parse_reason));
    let blobs = report_tags(event, "x").map(|t| t[1].clone()).collect();
    Some(Reported::Event(ReportedEvent {
      event: event.clone(),
      pubkey,
      comment,
      reason,
      id: target[1].clone(),
      blobs,
    }))
  } else {
    Some(Reported::User(ReportedUser {
      event: event.clone(),
      pubkey,
      comment,
      reason: parse_reason(user),
    }))
  }
}
pub fn get_report_servers(event: &Event) -> Vec<String> {
  values(event, "server")
}
pub fn is_valid_report(event: &Event) -> bool {
  if event.kind != REPORT_KIND || report_tags(event, "p").next().is_none() {
    return false;
  }
  let targets = get_report_targets(event);
  !targets.is_empty()
    && (!targets.iter().any(|t| t.r#type == ReportTargetType::Blob)
      || report_tags(event, "e").next().is_some())
}
#[cfg(test)]
mod tests {
  use super::super::event;
  use super::*;

  #[test]
  fn user_status_distinguishes_cleared_values_and_resolves_links_in_precedence_order() {
    let key = "f".repeat(64);
    let mut status = event(USER_STATUS_KIND, &[]);
    assert_eq!(USER_STATUS_KIND, 30315);
    assert!(!is_valid_user_status(&status));
    assert!(is_user_status_cleared(&status));
    status.tags.push(vec!["d".into(), "music".into()]);
    assert!(is_valid_user_status(&status));
    assert!(!is_valid_user_status(&event(1, &[&["d", "music"]])));
    assert_eq!(get_user_status_type(&status), "music");
    status.content = "   \n".into();
    assert!(is_user_status_cleared(&status));
    status.content = "Playing".into();
    assert!(!is_user_status_cleared(&status));
    assert!(get_user_status_pointer(&status).is_none());
    status
      .tags
      .push(vec!["r".into(), "https://radio.example".into()]);
    assert_eq!(
      get_user_status_pointer(&status),
      Some(UserStatusPointer::from("https://radio.example".to_owned()))
    );
    status
      .tags
      .push(vec!["a".into(), format!("30023:{key}:track")]);
    assert!(
      matches!(get_user_status_pointer(&status),Some(UserStatusPointer::Address(a)) if a.identifier=="track")
    );
    status.tags.push(vec!["e".into(), status.id.clone()]);
    assert!(
      matches!(get_user_status_pointer(&status),Some(UserStatusPointer::Event(e)) if e.id==status.id)
    );
    status.tags.push(vec![
      "p".into(),
      key.clone(),
      "wss://relay.example.com".into(),
    ]);
    assert_eq!(
      get_user_status_pointer(&status),
      Some(UserStatusPointer::Profile(ProfilePointer {
        pubkey: key,
        relays: vec!["wss://relay.example.com/".into()]
      }))
    );
  }

  #[test]
  fn reports_distinguish_target_reasons_and_accept_blob_only_reasons_with_parent_events() {
    let key = "a".repeat(64);
    let id = "b".repeat(64);
    let hash = "c".repeat(64);
    let mut report = event(
      REPORT_KIND,
      &[
        &["p", &key, "spam"],
        &["e", &id, "illegal"],
        &["x", &hash, "malware"],
        &["x", "bad", "spam"],
        &["other"],
      ],
    );
    assert_eq!(REPORT_KIND, 1984);
    report.content = "  explanation   ".into();
    assert!(is_valid_report(&report));
    assert!(is_report_identifier(&key));
    assert!(!is_report_identifier(&key.to_uppercase()));
    assert_eq!(
      get_report_targets(&report),
      [
        ReportTarget {
          r#type: ReportTargetType::User,
          value: key.clone(),
          reason: ReportReason::Spam
        },
        ReportTarget {
          r#type: ReportTargetType::Event,
          value: id.clone(),
          reason: ReportReason::Illegal
        },
        ReportTarget {
          r#type: ReportTargetType::Blob,
          value: hash.clone(),
          reason: ReportReason::Malware
        }
      ]
    );
    assert_eq!(
      get_reported(&report),
      Some(Reported::Event(ReportedEvent {
        event: report.clone(),
        id,
        pubkey: key,
        blobs: vec![hash],
        comment: Some("explanation".into()),
        reason: Some(ReportReason::Illegal)
      }))
    );
    report.tags[1].pop();
    report.tags[0].pop();
    assert!(
      matches!(get_reported(&report),Some(Reported::Event(r)) if r.reason==Some(ReportReason::Malware))
    );
    report.tags.remove(1);
    assert!(!is_valid_report(&report));
    report.kind = 1;
    assert!(!is_valid_report(&report));
    assert_eq!(get_reported(&report), None);
    assert!(get_report_targets(&report).is_empty());
  }

  #[test]
  fn profile_reports_keep_media_server_urls_and_ignore_unknown_reasons() {
    let key = "d".repeat(64);
    let server = "https://example.com/file.jpg";
    let mut report = event(1984, &[&["p", &key, "impersonation"], &["server", server]]);
    assert_eq!(get_report_servers(&report), [server]);
    for (input, expected) in [
      ("impersonation", Some(ReportReason::Impersonation)),
      ("profanity", Some(ReportReason::Profanity)),
      ("nudity", Some(ReportReason::Nudity)),
      ("other", Some(ReportReason::Other)),
      ("unknown", None),
    ] {
      report.tags[0][2] = input.into();
      assert_eq!(is_valid_report(&report), expected.is_some());
      assert_eq!(
        get_reported(&report),
        Some(Reported::User(ReportedUser {
          event: report.clone(),
          pubkey: key.clone(),
          comment: None,
          reason: expected
        }))
      );
    }
    assert!(!is_valid_report(&event(1984, &[&["e", &key, "spam"]])));
    assert!(!is_valid_report(&event(1984, &[&["p", "", "spam"]])));
    assert!(!is_valid_report(&event(
      1984,
      &[&["p", &key], &["e", &key]]
    )));
  }

  #[test]
  fn absent_reported_authors_and_empty_tags_do_not_create_profile_reports() {
    let incomplete = event(REPORT_KIND, &[&[], &["e", &"a".repeat(64), "spam"]]);
    assert_eq!(get_reported(&incomplete), None);
    assert_eq!(get_report_targets(&incomplete).len(), 1);
    assert!(!is_valid_report(&incomplete));
  }
}
