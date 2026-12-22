use super::*;
use op::calendar_event;

#[tokio::test]
async fn calendar_adds_unique_addresses_and_rsvps_retain_event_and_author() {
  let target = address(31922, "meeting");
  let mut meeting = event(31922);
  meeting.tags = tags![["d", "meeting"]];
  let coord = format!("31922:{}:meeting", target.pubkey);
  let calendar = CalendarFactory::create("Agenda")
    .add_event(target.clone())
    .add_event(&meeting)
    .add_hashtag("News")
    .hashtags(vec!["work".into()])
    .await
    .unwrap();
  assert_eq!(
    calendar.tags[1..],
    tags![
      ["title", "Agenda"],
      ["a", coord],
      ["t", "news"],
      ["t", "work"]
    ]
  );
  let removed = CalendarFactory::modify(&from_draft(calendar))
    .unwrap()
    .remove_event(target.clone())
    .await
    .unwrap();
  assert!(!removed.tags.iter().any(|t| t[0] == "a"));
  let basic = CalendarEventRSVPFactory::create(target, "tentative", None)
    .await
    .unwrap();
  assert_eq!(
    basic.tags[1..],
    tags![["a", coord], ["p", meeting.pubkey], ["status", "tentative"]]
  );
  let rsvp = CalendarEventRSVPFactory::modify(&from_draft(basic))
    .unwrap()
    .calendar_event(&meeting, Some("wss://hint.com"))
    .status("accepted")
    .free_busy("busy")
    .await
    .unwrap();
  assert_eq!(
    rsvp.tags[1..],
    tags![
      ["a", coord, "wss://hint.com/"],
      ["p", meeting.pubkey, "wss://hint.com/"],
      ["status", "accepted"],
      ["e", meeting.id, "wss://hint.com/"],
      ["fb", "busy"]
    ]
  );
  assert!(
    CalendarEventRSVPFactory::create(address(30023, "x"), "accepted", None)
      .await
      .is_err()
  );
}

fn host() -> CalendarEventParticipant {
  CalendarEventParticipant {
    pubkey: "host".into(),
    relays: vec![],
    role: Some("organizer".into()),
  }
}

#[tokio::test]
async fn date_and_time_calendar_factories_normalize_utc_and_preserve_zones() {
  let link = "https://bücher.example/a//b";
  let day = DateBasedCalendarEventFactory::create("Lunch")
    .identifier("meet")
    .description("Coffee")
    .summary("Menu")
    .image("pic")
    .location("one")
    .location("two")
    .remove_location("one")
    .participant(host())
    .remove_participant("other")
    .geohash("ab")
    .reference_link(link)
    .remove_reference_link(link)
    .add_hashtag("Foo")
    .hashtags(vec!["BAR".into()])
    .start_date("2026-03-08T23:30:59-05:00")
    .end_date("2026-03-10")
    .await
    .unwrap();
  assert_eq!(day.content, "Coffee");
  assert_eq!(day.tags[0][1].len(), 21);
  assert_eq!(
    day.tags[1..],
    tags![
      ["title", "Lunch"],
      ["summary", "Menu"],
      ["image", "pic"],
      ["location", "two"],
      ["p", "host", "", "organizer"],
      ["g", "a"],
      ["g", "ab"],
      ["t", "foo"],
      ["t", "bar"],
      ["start", "2026-03-09"],
      ["end", "2026-03-10"]
    ]
  );
  let mut draft = DateBasedCalendarEventFactory::modify(&from_draft(day))
    .unwrap()
    .await
    .unwrap();
  calendar_event::remove_geohash(&mut draft);
  calendar_event::clear_locations(&mut draft);
  assert!(
    !draft
      .tags
      .iter()
      .any(|t| matches!(t[0].as_str(), "g" | "location"))
  );
  assert!(calendar_event::set_geohash(&mut draft, &"x".repeat(129)).is_err());
  assert!(calendar_event::set_start_date(&mut draft, "2025-02-32").is_err());
  assert!(calendar_event::add_reference_link(&mut draft, "invalid").is_err());
  let participant = host();
  calendar_event::remove_participant(&mut draft, &participant);
  assert!(!draft.tags.iter().any(|tag| tag[0] == "p"));
  let timed = TimeBasedCalendarEventFactory::create("Lunch")
    .identifier("meet")
    .description("Coffee")
    .summary("Menu")
    .image("pic")
    .location("one")
    .remove_location("one")
    .participant(host())
    .remove_participant(participant)
    .geohash("a")
    .reference_link(link)
    .remove_reference_link("https://elsewhere.org")
    .add_hashtag("Foo")
    .hashtags(vec!["BAR".into()])
    .start_time(123, Some("UTC"))
    .end_time(456, Some("Europe/Paris"))
    .await
    .unwrap();
  assert_eq!(timed.tags[0][1].len(), 21);
  assert_eq!(
    timed.tags[1..],
    tags![
      ["title", "Lunch"],
      ["summary", "Menu"],
      ["image", "pic"],
      ["g", "a"],
      ["r", "https://xn--bcher-kva.example/a//b"],
      ["t", "foo"],
      ["t", "bar"],
      ["start", "123"],
      ["start_tzid", "UTC"],
      ["end", "456"],
      ["end_tzid", "Europe/Paris"]
    ]
  );
  let edited = TimeBasedCalendarEventFactory::modify(&from_draft(timed))
    .unwrap()
    .start_time(999, None)
    .end_time(1000, None)
    .await
    .unwrap();
  assert_eq!(edited.tags[9], ["start_tzid", "UTC"]);
}

#[tokio::test]
async fn poll_options_and_responses_replace_only_their_own_tags() {
  let poll = PollFactory::create(
    "Tea?",
    vec![PollOption {
      id: "one".into(),
      label: "Yes".into(),
    }],
  )
  .add_option("two", "No")
  .poll_type("singlechoice")
  .ends_at(567)
  .relays(vec!["a".into()])
  .add_relay("b")
  .zap_split(ZapOptions::default())
  .await
  .unwrap();
  assert_eq!(poll.content, "Tea?");
  assert_eq!(
    poll.tags,
    tags![
      ["option", "one", "Yes"],
      ["alt", "A poll"],
      ["option", "two", "No"],
      ["polltype", "singlechoice"],
      ["endsAt", "567"],
      ["relay", "a"],
      ["relay", "b"]
    ]
  );
  let vote = PollResponseFactory::create(&from_draft(poll), vec!["one".into(), "two".into()])
    .choice("two")
    .comment("vote")
    .await
    .unwrap();
  assert_eq!(vote.content, "vote");
  assert_eq!(vote.tags, tags![["e", "a".repeat(64)], ["response", "two"]]);
  assert_eq!(
    PollResponseFactory::single("id", "one").await.unwrap().tags,
    tags![["e", "id"], ["response", "one"]]
  );
}

#[tokio::test]
async fn calendar_edits_reject_invalid_addresses_end_dates_and_reference_urls() {
  assert!(
    CalendarFactory::create("Agenda")
      .add_event("bad")
      .await
      .is_err()
  );
  assert!(
    CalendarFactory::create("Agenda")
      .remove_event("bad")
      .await
      .is_err()
  );
  assert!(
    CalendarEventRSVPFactory::create("bad", "accepted", None)
      .await
      .is_err()
  );
  assert!(
    DateBasedCalendarEventFactory::create("Lunch")
      .end_date("bad")
      .await
      .is_err()
  );
  assert!(
    DateBasedCalendarEventFactory::create("Lunch")
      .remove_reference_link("bad")
      .await
      .is_err()
  );
}

#[tokio::test]
async fn calendar_dates_accept_native_values_and_match_js_day_and_second_rollover() {
  use time::macros::{date, datetime};
  let day = DateBasedCalendarEventFactory::create("overnight")
    .start_date(date!(2024 - 02 - 29))
    .end_date(datetime!(2024-02-29 23:30 -03:00))
    .await
    .unwrap();
  assert_eq!(
    day.tags[2..],
    tags![["start", "2024-02-29"], ["end", "2024-03-01"]]
  );
  let mut draft = EventTemplate::default();
  for (input, expected) in [
    ("2025", "2025-01-01"),
    ("2025-02", "2025-02-01"),
    ("2025-02-29", "2025-03-01"),
    ("2025-02-31", "2025-03-03"),
    ("2025-04-31T23:00:00-03:00", "2025-05-02"),
    ("2025-04-30T24:00:00Z", "2025-05-01"),
    ("2025-01-01T04:30:00+0530", "2024-12-31"),
  ] {
    calendar_event::set_start_date(&mut draft, input.to_owned()).unwrap();
    assert_eq!(draft.tags, tags![["start", expected]]);
  }
  let timed = TimeBasedCalendarEventFactory::create("rounding")
    .start_time(datetime!(1970-01-01 0:00:01.499 UTC), None)
    .end_time(datetime!(1970-01-01 0:00:01.500 UTC), Some("UTC"))
    .await
    .unwrap();
  assert_eq!(
    timed.tags[2..],
    tags![["start", 1], ["end", 2], ["end_tzid", "UTC"]]
  );
}
