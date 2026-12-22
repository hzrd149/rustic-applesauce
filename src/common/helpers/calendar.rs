use super::{decimal, named, part, text, value, values};
use crate::{
  Event,
  helpers::{
    AddressPointer, EventPointer, ProfilePointer, create_p_tag_from_profile_pointer,
    get_address_pointer_from_a_tag, get_event_pointer_from_e_tag, get_profile_pointer_from_p_tag,
    parse_unsigned_integer_prefix,
  },
};
use indexmap::IndexSet;
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::cmp::Reverse;
use std::sync::LazyLock;
use time::{
  Date, Duration, OffsetDateTime, UtcOffset, format_description::well_known::Rfc3339,
  macros::format_description,
};

pub const DATE_BASED_CALENDAR_EVENT_KIND: u64 = 31922;
pub const TIME_BASED_CALENDAR_EVENT_KIND: u64 = 31923;
pub const CALENDAR_EVENT_RSVP_KIND: u64 = 31925;
pub const CALENDAR_EVENT_LOCATIONS_SYMBOL: &str = "calendar-event-locations";
pub const CALENDAR_EVENT_PARTICIPANTS_SYMBOL: &str = "calendar-event-participants";
pub const CALENDAR_EVENT_HASHTAGS_SYMBOL: &str = "calendar-event-hashtags";
pub const CALENDAR_EVENT_REFERENCES_SYMBOL: &str = "calendar-event-references";
pub const CALENDAR_EVENT_GEOHASH_SYMBOL: &str = "calendar-event-geohash";

pub fn get_calendar_title(event: &Event) -> Option<&str> {
  value(event, "title")
}
pub fn get_calendar_address_pointers(event: &Event) -> Vec<AddressPointer> {
  named(&event.tags, "a")
    .filter_map(get_address_pointer_from_a_tag)
    .collect()
}
pub fn is_valid_date_based_calendar_event(event: &Event) -> bool {
  event.kind == DATE_BASED_CALENDAR_EVENT_KIND
}
pub fn is_valid_time_based_calendar_event(event: &Event) -> bool {
  event.kind == TIME_BASED_CALENDAR_EVENT_KIND
}

#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct CalendarEventParticipant {
  pub pubkey: String,
  #[serde(default, skip_serializing_if = "Vec::is_empty")]
  pub relays: Vec<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub role: Option<String>,
}
impl From<CalendarEventParticipant> for ProfilePointer {
  fn from(participant: CalendarEventParticipant) -> Self {
    Self {
      pubkey: participant.pubkey,
      relays: participant.relays,
    }
  }
}
impl From<&CalendarEventParticipant> for ProfilePointer {
  fn from(participant: &CalendarEventParticipant) -> Self {
    Self {
      pubkey: participant.pubkey.clone(),
      relays: participant.relays.clone(),
    }
  }
}
pub fn get_calendar_event_title(event: &Event) -> Option<&str> {
  text(event, "title").or_else(|| value(event, "name"))
}
pub fn get_calendar_event_summary(event: &Event) -> Option<&str> {
  value(event, "summary")
}
pub fn get_calendar_event_image(event: &Event) -> Option<&str> {
  value(event, "image")
}

pub(crate) fn parse_calendar_datetime(input: &str) -> Option<OffsetDateTime> {
  let input = input.trim();
  let date_format = format_description!("[year]-[month]-[day]");
  if let Ok(date) = Date::parse(input, date_format) {
    return Some(date.midnight().assume_utc());
  }
  static ISO: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
      r"(?i)^([0-9]{4})(?:-([0-9]{2})(?:-([0-9]{2}))?)?",
      r"(?:[t ]([0-9]{2}):([0-9]{2})(?::([0-9]{2})(?:\.([0-9]+))?)?",
      r"(?:z|([+-])([0-9]{2}):?([0-9]{2}))?)?$",
    ))
    .expect("ISO calendar date pattern")
  });
  let parts = ISO.captures(input)?;
  let month = parts.get(2).map_or("01", |m| m.as_str());
  let day = parts.get(3).map_or("01", |m| m.as_str());
  let mut hour = parts.get(4).map_or("00", |m| m.as_str());
  let minute = parts.get(5).map_or("00", |m| m.as_str());
  let second = parts.get(6).map_or("00", |m| m.as_str());
  let fraction = parts.get(7).map_or("0", |m| m.as_str());
  let fraction = &fraction[..fraction.len().min(3)];
  if !("01"..="31").contains(&day) || second == "60" {
    return None;
  }
  // JS normalizes day 29..31 into the next month and accepts 24:00 only
  // at midnight. Start from day one so leap years use calendar arithmetic.
  let first = Date::parse(&format!("{}-{month}-01", &parts[1]), date_format).ok()?;
  let mut days = i64::from(day.as_bytes()[0] - b'0') * 10 + i64::from(day.as_bytes()[1] - b'0') - 1;
  if hour == "24" {
    if minute != "00" || second != "00" || fraction.bytes().any(|b| b != b'0') {
      return None;
    }
    days += 1;
    hour = "00";
  }
  let date = first.checked_add(Duration::days(days))?;
  let offset = parts.get(8).map_or_else(
    || "Z".to_owned(),
    |sign| format!("{}{}:{}", sign.as_str(), &parts[9], &parts[10]),
  );
  OffsetDateTime::parse(
    &format!("{date}T{hour}:{minute}:{second}.{fraction}{offset}"),
    &Rfc3339,
  )
  .ok()?
  .checked_to_offset(UtcOffset::UTC)
}

fn calendar_time(event: &Event, name: &str) -> Option<u64> {
  let input = text(event, name)?;
  match event.kind {
    DATE_BASED_CALENDAR_EVENT_KIND => parse_calendar_datetime(input)?
      .unix_timestamp()
      .try_into()
      .ok(),
    TIME_BASED_CALENDAR_EVENT_KIND => parse_unsigned_integer_prefix(input),
    _ => None,
  }
}
pub fn get_calendar_event_start(event: &Event) -> Option<u64> {
  calendar_time(event, "start")
}
pub fn get_calendar_event_end(event: &Event) -> Option<u64> {
  calendar_time(event, "end")
}
pub fn get_calendar_event_start_timezone(event: &Event) -> Option<&str> {
  value(event, "start_tzid").filter(|_| !is_valid_date_based_calendar_event(event))
}
pub fn get_calendar_event_end_timezone(event: &Event) -> Option<&str> {
  value(event, "end_tzid").filter(|_| !is_valid_date_based_calendar_event(event))
}
pub fn get_calendar_event_locations(event: &Event) -> Vec<String> {
  values(event, "location")
}
pub fn get_calendar_event_geohash(event: &Event) -> Option<&str> {
  named(&event.tags, "g")
    .filter_map(|t| part(t, 1))
    .min_by_key(|s| Reverse(s.encode_utf16().count()))
}
pub fn get_calendar_event_participants(event: &Event) -> Vec<CalendarEventParticipant> {
  named(&event.tags, "p")
    .filter_map(|t| {
      let ProfilePointer { pubkey, relays } = get_profile_pointer_from_p_tag(t)?;
      Some(CalendarEventParticipant {
        pubkey,
        relays,
        role: part(t, 3).map(str::to_owned),
      })
    })
    .collect()
}
pub fn create_calendar_event_participant_tag(
  participant: &CalendarEventParticipant,
) -> Vec<String> {
  let mut tag = create_p_tag_from_profile_pointer(&participant.into());
  if let Some(role) = participant.role.as_ref().filter(|s| !s.is_empty()) {
    tag.resize(3, String::new());
    tag.push(role.clone());
  }
  tag
}
fn tag_values(event: &Event, name: &str) -> Vec<String> {
  named(&event.tags, name)
    .filter_map(|tag| tag.get(1).cloned())
    .collect()
}
pub fn get_calendar_event_hashtags(event: &Event) -> Vec<String> {
  tag_values(event, "t")
}
pub fn get_calendar_event_references(event: &Event) -> Vec<String> {
  tag_values(event, "r")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RsvpStatus {
  Accepted,
  Declined,
  Tentative,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RsvpFreeBusy {
  Free,
  Busy,
}
pub fn get_rsvp_status(event: &Event) -> Option<RsvpStatus> {
  match text(event, "status")? {
    "accepted" => Some(RsvpStatus::Accepted),
    "declined" => Some(RsvpStatus::Declined),
    "tentative" => Some(RsvpStatus::Tentative),
    _ => None,
  }
}
pub fn get_rsvp_free_busy(event: &Event) -> Option<RsvpFreeBusy> {
  if get_rsvp_status(event) == Some(RsvpStatus::Declined) {
    return None;
  }
  match text(event, "fb")? {
    "free" => Some(RsvpFreeBusy::Free),
    "busy" => Some(RsvpFreeBusy::Busy),
    _ => None,
  }
}
fn first_pair<'a>(event: &'a Event, name: &'a str) -> Option<&'a [String]> {
  named(&event.tags, name).find(|t| t.len() >= 2)
}
pub fn get_rsvp_address_pointer(event: &Event) -> Option<AddressPointer> {
  get_address_pointer_from_a_tag(first_pair(event, "a")?)
}
pub fn get_rsvp_event_pointer(event: &Event) -> Option<EventPointer> {
  get_event_pointer_from_e_tag(first_pair(event, "e")?)
}
pub fn get_rsvp_profile_pointer(event: &Event) -> Option<ProfilePointer> {
  get_profile_pointer_from_p_tag(first_pair(event, "p")?)
}

pub const POLL_KIND: u64 = 1068;
pub const POLL_RESPONSE_KIND: u64 = 1018;
pub const POLL_OPTIONS_SYMBOL: &str = "poll-options";
#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct PollOption {
  pub id: String,
  pub label: String,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PollType {
  #[default]
  SingleChoice,
  MultipleChoice,
}

pub fn get_poll_question(event: &Event) -> &str {
  &event.content
}
pub fn get_poll_options(event: &Event) -> Vec<PollOption> {
  named(&event.tags, "option")
    .filter(|t| t.len() >= 3)
    .map(|t| PollOption {
      id: t[1].clone(),
      label: t[2].clone(),
    })
    .collect()
}
pub fn get_poll_relays(event: &Event) -> Vec<String> {
  tag_values(event, "relay")
}
pub fn get_poll_type(event: &Event) -> PollType {
  if text(event, "polltype") == Some("multiplechoice") {
    PollType::MultipleChoice
  } else {
    PollType::SingleChoice
  }
}
pub fn get_poll_ends_at(event: &Event) -> Option<u64> {
  decimal(text(event, "endsAt")?)
}
pub fn get_poll_response_poll_id(event: &Event) -> Option<&str> {
  value(event, "e")
}
pub fn get_poll_response_options(event: &Event) -> Vec<String> {
  tag_values(event, "response")
}
pub fn get_poll_response_votes(poll: &Event, response: &Event) -> Option<Vec<String>> {
  if get_poll_response_poll_id(response) != Some(&poll.id) {
    return None;
  }
  let options = get_poll_options(poll)
    .into_iter()
    .map(|o| o.id)
    .collect::<IndexSet<_>>();
  let votes = get_poll_response_options(response)
    .into_iter()
    .filter(|v| options.contains(v));
  match get_poll_type(poll) {
    PollType::SingleChoice => {
      let mut votes = votes;
      let first = votes.next()?;
      votes.next().is_none().then_some(vec![first])
    }
    PollType::MultipleChoice => Some(votes.collect::<IndexSet<_>>().into_iter().collect()),
  }
}
#[cfg(test)]
mod tests {
  use super::super::event;
  use super::*;

  #[test]
  fn calendar_dates_use_utc_midnight_and_time_events_preserve_zone_tags() {
    let mut note = event(
      DATE_BASED_CALENDAR_EVENT_KIND,
      &[
        &["name", "Deprecated"],
        &["title", "Schedule"],
        &["summary", "Details"],
        &["image", "cover"],
        &["start", "2024-02-29"],
        &["end", "2024-03-01T01:00:00+01:00"],
        &["start_tzid", "UTC"],
        &["end_tzid", "Europe/Paris"],
        &["location", "A"],
        &["location", ""],
        &["location", "B"],
        &["g", "abc"],
        &["g", "abc12"],
        &["g", "def34"],
        &["r", "doc"],
        &["t", "meetup"],
      ],
    );
    assert_eq!(DATE_BASED_CALENDAR_EVENT_KIND, 31922);
    assert!(is_valid_date_based_calendar_event(&note));
    assert_eq!(get_calendar_title(&note), Some("Schedule"));
    assert_eq!(get_calendar_event_title(&note), Some("Schedule"));
    assert_eq!(get_calendar_event_summary(&note), Some("Details"));
    assert_eq!(get_calendar_event_image(&note), Some("cover"));
    assert_eq!(get_calendar_event_start(&note), Some(1709164800));
    assert_eq!(get_calendar_event_end(&note), Some(1709251200));
    assert_eq!(get_calendar_event_start_timezone(&note), None);
    assert_eq!(get_calendar_event_end_timezone(&note), None);
    assert_eq!(get_calendar_event_locations(&note), ["A", "B"]);
    assert_eq!(get_calendar_event_references(&note), ["doc"]);
    assert_eq!(get_calendar_event_hashtags(&note), ["meetup"]);
    assert_eq!(get_calendar_event_geohash(&note), Some("abc12"));
    note.tags[4][1] = "invalid".into();
    assert_eq!(get_calendar_event_start(&note), None);
    note.tags[4][1] = "1730".into();
    note.tags[5][1] = "1850".into();
    note.kind = TIME_BASED_CALENDAR_EVENT_KIND;
    assert_eq!(TIME_BASED_CALENDAR_EVENT_KIND, 31923);
    assert!(is_valid_time_based_calendar_event(&note));
    assert_eq!(get_calendar_event_start(&note), Some(1730));
    assert_eq!(get_calendar_event_end(&note), Some(1850));
    note.tags[4][1] = "0x6C2".into();
    assert_eq!(get_calendar_event_start(&note), Some(1730));
    assert_eq!(get_calendar_event_start_timezone(&note), Some("UTC"));
    assert_eq!(get_calendar_event_end_timezone(&note), Some("Europe/Paris"));
    note.tags.remove(1);
    assert_eq!(get_calendar_event_title(&note), Some("Deprecated"));
    note.kind = 1;
    assert_eq!(get_calendar_event_start(&note), None);
  }

  #[test]
  fn calendar_participants_keep_positional_roles_and_rsvps_suppress_declined_availability() {
    let key = "a".repeat(64);
    let id = "b".repeat(64);
    let mut note = event(
      CALENDAR_EVENT_RSVP_KIND,
      &[
        &["p", &key, "", "host"],
        &["p", &id, "wss://example.com/"],
        &["p", "bad"],
        &["a", &format!("31923:{key}:meetup")],
        &["e", &id],
        &["status", "accepted"],
        &["fb", "busy"],
        &["a", "invalid"],
      ],
    );
    assert_eq!(CALENDAR_EVENT_RSVP_KIND, 31925);
    let participants = get_calendar_event_participants(&note);
    assert_eq!(participants.len(), 2);
    assert_eq!(participants[0].role.as_deref(), Some("host"));
    let profile = ProfilePointer::from(participants[1].clone());
    assert_eq!(profile, ProfilePointer::from(&participants[1]));
    assert_eq!(profile.pubkey, id);
    assert_eq!(profile.relays, ["wss://example.com/"]);
    assert_eq!(
      create_calendar_event_participant_tag(&participants[0]),
      note.tags[0]
    );
    assert_eq!(
      create_calendar_event_participant_tag(&participants[1]),
      note.tags[1]
    );
    assert_eq!(get_rsvp_status(&note), Some(RsvpStatus::Accepted));
    assert_eq!(get_rsvp_free_busy(&note), Some(RsvpFreeBusy::Busy));
    assert_eq!(get_rsvp_profile_pointer(&note).unwrap().pubkey, key);
    assert_eq!(get_rsvp_event_pointer(&note).unwrap().id, id);
    let address = get_rsvp_address_pointer(&note).unwrap();
    assert_eq!(address.identifier, "meetup");
    assert_eq!(get_calendar_address_pointers(&note), [address]);
    note.tags[5][1] = "declined".into();
    assert_eq!(get_rsvp_free_busy(&note), None);
    note.tags[5][1] = "tentative".into();
    note.tags[6][1] = "free".into();
    assert_eq!(get_rsvp_status(&note), Some(RsvpStatus::Tentative));
    assert_eq!(get_rsvp_free_busy(&note), Some(RsvpFreeBusy::Free));
    note.tags[5][1] = "invalid".into();
    note.tags[6][1] = "invalid".into();
    assert_eq!(get_rsvp_status(&note), None);
    assert_eq!(get_rsvp_free_busy(&note), None);
  }

  #[test]
  fn poll_votes_filter_unknown_choices_before_applying_cardinality_and_deduplication() {
    let mut poll = event(
      POLL_KIND,
      &[
        &["option", "a", "Rust"],
        &["option", "b", "TS"],
        &["option", "bad"],
        &["relay", "wss://example.net"],
        &["endsAt", "12345"],
      ],
    );
    poll.content = "Favorite language?".into();
    assert_eq!(POLL_KIND, 1068);
    assert_eq!(POLL_RESPONSE_KIND, 1018);
    assert_eq!(get_poll_question(&poll), "Favorite language?");
    assert_eq!(
      get_poll_options(&poll),
      [
        PollOption {
          id: "a".into(),
          label: "Rust".into()
        },
        PollOption {
          id: "b".into(),
          label: "TS".into()
        }
      ]
    );
    assert_eq!(get_poll_relays(&poll), ["wss://example.net"]);
    assert_eq!(get_poll_ends_at(&poll), Some(12345));
    assert_eq!(get_poll_type(&poll), PollType::SingleChoice);
    let mut response = event(
      POLL_RESPONSE_KIND,
      &[&["e", &poll.id], &["response", "b"], &["response", "bad"]],
    );
    assert_eq!(get_poll_response_poll_id(&response), Some(poll.id.as_str()));
    assert_eq!(get_poll_response_options(&response), ["b", "bad"]);
    assert_eq!(get_poll_response_votes(&poll, &response).unwrap(), ["b"]);
    response.tags.push(vec!["response".into(), "b".into()]);
    assert_eq!(get_poll_response_votes(&poll, &response), None);
    response.tags.push(vec!["response".into(), "a".into()]);
    poll
      .tags
      .push(vec!["polltype".into(), "multiplechoice".into()]);
    assert_eq!(get_poll_type(&poll), PollType::MultipleChoice);
    assert_eq!(
      get_poll_response_votes(&poll, &response).unwrap(),
      ["b", "a"]
    );
    response.tags.remove(0);
    assert_eq!(get_poll_response_votes(&poll, &response), None);
    poll.tags.clear();
    assert!(get_poll_options(&poll).is_empty());
    assert!(get_poll_relays(&poll).is_empty());
    assert!(get_poll_ends_at(&poll).is_none());
  }

  #[test]
  fn missing_calendar_links_times_and_empty_single_votes_have_no_value() {
    let rsvp = event(CALENDAR_EVENT_RSVP_KIND, &[]);
    assert_eq!(get_rsvp_status(&rsvp), None);
    assert_eq!(get_rsvp_free_busy(&rsvp), None);
    assert_eq!(get_rsvp_event_pointer(&rsvp), None);
    assert_eq!(get_rsvp_address_pointer(&rsvp), None);
    assert_eq!(get_rsvp_profile_pointer(&rsvp), None);
    assert_eq!(
      get_calendar_event_start(&event(TIME_BASED_CALENDAR_EVENT_KIND, &[])),
      None
    );
    let poll = event(POLL_KIND, &[&["option", "a", "A"]]);
    assert_eq!(
      get_poll_response_votes(
        &poll,
        &event(POLL_RESPONSE_KIND, &[&["e", &poll.id], &["response", "b"]])
      ),
      None
    );
  }

  #[test]
  fn calendar_datetime_normalizes_short_dates_offsets_and_month_rollover_like_js() {
    // ISO inputs evaluated in the pinned Node runtime with TZ=UTC.
    for (input, expected_ms) in [
      ("2025", 1735689600000_i128),
      ("2025-03", 1740787200000),
      ("2025-02-31", 1740960000000),
      ("2025-04-31T23:00:00-03:00", 1746151200000),
      ("2025-04-30T24:00:00Z", 1746057600000),
      ("2025-01-01T04:30:00+0530", 1735686000000),
      ("2024-02-29T04:05", 1709179500000),
      ("2024-02-29T04:05:06.78901Z", 1709179506789),
    ] {
      let time = parse_calendar_datetime(input).unwrap();
      assert_eq!(
        time.unix_timestamp_nanos(),
        expected_ms * 1_000_000,
        "{input}"
      );
      assert_eq!(time.offset(), UtcOffset::UTC);
    }
    for input in [
      "",
      "invalid",
      "2025-04-30T24:00:00.001Z",
      "2025-00-01",
      "2025-02-32",
      "2025-01-01T10:60",
      "2025-01-01T00:00:60",
      "2025-02-01T25:00",
      "9999-12-31T24:00Z",
    ] {
      assert_eq!(parse_calendar_datetime(input), None, "{input}");
    }
  }
}
