use super::*;

pub mod calendar {
  use super::*;

  setters!(set_title:&str => "title");

  pub fn add_event(draft: &mut Draft, event: &Address) -> Outcome {
    let pointer = event.pointer()?;
    remove(
      &mut draft.tags,
      "a",
      &core::get_replaceable_address_from_pointer(&pointer),
    );
    draft
      .tags
      .push(core::create_a_tag_from_address_pointer(&pointer));
    Ok(())
  }

  pub fn remove_event(draft: &mut Draft, event: &Address) -> Outcome {
    let pointer = event.pointer()?;
    remove(
      &mut draft.tags,
      "a",
      &core::get_replaceable_address_from_pointer(&pointer),
    );
    Ok(())
  }
}

pub mod geohash {
  use super::*;

  pub fn set_geohash(draft: &mut Draft, value: &str) -> Outcome {
    // All prefixes become independent tags. Bound the quadratic expansion of untrusted data.
    if value.len() > 128 {
      return Err(FactoryError::Invalid("Geohash is too long to expand"));
    }
    remove_geohash(draft);
    for (i, c) in value.char_indices() {
      draft.tags.push(pair("g", &value[..i + c.len_utf8()]));
    }
    Ok(())
  }
  pub fn remove_geohash(draft: &mut Draft) {
    draft
      .tags
      .retain(|t| !named(t, "g") && !field(t, 1).is_empty());
  }
}

pub mod calendar_event {
  pub use super::geohash::{remove_geohash, set_geohash};
  use super::*;
  use common::CalendarEventParticipant;
  use time::{Date, OffsetDateTime, UtcOffset};

  setters!(set_title:&str=>"title",set_image:&str=>"image",set_summary:&str=>"summary");

  pub fn add_participant(draft: &mut Draft, p: &CalendarEventParticipant) {
    include(
      &mut draft.tags,
      common::create_calendar_event_participant_tag(p),
    );
  }

  pub fn remove_participant(draft: &mut Draft, participant: impl Into<ProfilePointer>) {
    remove(&mut draft.tags, "p", &participant.into().pubkey);
  }

  pub fn add_location(draft: &mut Draft, value: &str) {
    include(&mut draft.tags, pair("location", value));
  }
  pub fn remove_location(draft: &mut Draft, value: &str) {
    remove(&mut draft.tags, "location", value);
  }
  pub fn clear_locations(draft: &mut Draft) {
    clear(&mut draft.tags, "location");
  }

  pub fn add_reference_link(draft: &mut Draft, url: &str) -> Outcome {
    include(&mut draft.tags, pair("r", core::serialize_url(url)?));
    Ok(())
  }
  pub fn remove_reference_link(draft: &mut Draft, url: &str) -> Outcome {
    remove(&mut draft.tags, "r", &core::serialize_url(url)?);
    Ok(())
  }

  #[derive(Clone, Debug)]
  pub enum CalendarDate {
    Text(String),
    Day(Date),
    Instant(OffsetDateTime),
  }
  impl From<&str> for CalendarDate {
    fn from(value: &str) -> Self {
      Self::Text(value.to_owned())
    }
  }
  impl From<String> for CalendarDate {
    fn from(value: String) -> Self {
      Self::Text(value)
    }
  }
  impl From<Date> for CalendarDate {
    fn from(value: Date) -> Self {
      Self::Day(value)
    }
  }
  impl From<OffsetDateTime> for CalendarDate {
    fn from(value: OffsetDateTime) -> Self {
      Self::Instant(value)
    }
  }
  fn set_date(draft: &mut Draft, name: &str, value: CalendarDate) -> Outcome {
    let date = match value {
      CalendarDate::Text(input) => {
        common::parse_calendar_datetime(&input).map(OffsetDateTime::date)
      }
      CalendarDate::Day(day) => Some(day),
      CalendarDate::Instant(value) => value
        .checked_to_offset(UtcOffset::UTC)
        .map(OffsetDateTime::date),
    }
    .ok_or(FactoryError::Invalid(
      "Expected a valid ISO calendar date or timestamp",
    ))?;
    set(draft, name, date);
    Ok(())
  }
  pub fn set_start_date(draft: &mut Draft, value: impl Into<CalendarDate>) -> Outcome {
    set_date(draft, "start", value.into())
  }
  pub fn set_end_date(draft: &mut Draft, value: impl Into<CalendarDate>) -> Outcome {
    set_date(draft, "end", value.into())
  }

  pub fn set_start_time(
    draft: &mut Draft,
    time: impl Into<stream::StreamTime>,
    timezone: Option<&str>,
  ) {
    set(draft, "start", time.into().encode());
    if let Some(tz) = timezone.filter(|s| !s.is_empty()) {
      set(draft, "start_tzid", tz);
    }
  }
  pub fn set_end_time(
    draft: &mut Draft,
    time: impl Into<stream::StreamTime>,
    timezone: Option<&str>,
  ) {
    set(draft, "end", time.into().encode());
    if let Some(tz) = timezone.filter(|s| !s.is_empty()) {
      set(draft, "end_tzid", tz);
    }
  }
}

pub mod calendar_rsvp {
  use super::*;

  setters!(set_status:&str=>"status",set_free_busy:&str=>"fb");

  pub fn set_calendar_event(draft: &mut Draft, input: &Address, relay: Option<&str>) -> Outcome {
    let mut address = input.pointer()?;
    if !matches!(address.kind, 31922 | 31923) {
      return Err(FactoryError::Invalid(
        "Expected a kind 31922 or 31923 calendar event",
      ));
    }
    let mut profile = ProfilePointer::from(address.pubkey.clone());
    let mut event = if let Address::Event(event) = input {
      Some(EventPointer::from(event))
    } else {
      None
    };
    if let Some(relay) = relay.filter(|s| !s.is_empty()) {
      let hints = [relay.to_owned()];
      address = core::add_relay_hints_to_pointer(&address, &hints);
      profile = core::add_relay_hints_to_pointer(&profile, &hints);
      event = event.map(|p| core::add_relay_hints_to_pointer(&p, &hints));
    }
    singleton(
      &mut draft.tags,
      core::create_a_tag_from_address_pointer(&address),
    );
    if let Some(event) = event {
      singleton(
        &mut draft.tags,
        core::create_e_tag_from_event_pointer(&event),
      );
    }
    singleton(
      &mut draft.tags,
      core::create_p_tag_from_profile_pointer(&profile),
    );
    Ok(())
  }
}

pub mod poll {
  use super::*;
  use crate::factory::{TextContentOptions, operations::set_short_text_content};
  use common::PollOption;

  pub fn set_question(draft: &mut Draft, question: &str, options: &TextContentOptions) {
    set_short_text_content(draft, question, options);
  }
  pub fn add_option(draft: &mut Draft, id: &str, label: &str) {
    draft
      .tags
      .push(vec!["option".to_owned(), id.to_owned(), label.to_owned()]);
  }
  pub fn set_options(draft: &mut Draft, options: &[PollOption]) {
    clear(&mut draft.tags, "option");
    for o in options {
      add_option(draft, &o.id, &o.label);
    }
  }
  setters!(set_type:&str=>"polltype",set_ends_at:u64=>"endsAt");

  pub fn add_relay(draft: &mut Draft, relay: &str) {
    draft.tags.push(pair("relay", relay));
  }
  pub fn set_relays(draft: &mut Draft, relays: &[String]) {
    replace_pairs(&mut draft.tags, "relay", relays);
  }
}

pub mod poll_response {
  use super::*;

  pub fn set_poll_event(draft: &mut Draft, poll: &EventPointer) {
    remove(&mut draft.tags, "e", &poll.id);
    draft.tags.push(core::create_e_tag_from_event_pointer(poll));
  }
  pub fn set_choices(draft: &mut Draft, options: &[String]) {
    replace_pairs(&mut draft.tags, "response", options);
  }
  pub fn set_choice(draft: &mut Draft, option: &str) {
    set_choices(draft, &[option.into()]);
  }
}
