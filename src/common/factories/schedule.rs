use super::*;
pub use crate::common::helpers::{CalendarEventParticipant, PollOption};
use crate::factory::{MetaTagOptions, TextContentOptions};
pub use calendar_event::CalendarDate;
use op::{calendar, calendar_event, calendar_rsvp, poll, poll_response};

checked_factories! {
  CalendarFactory = 31924;
  DateBasedCalendarEventFactory = 31922;
  TimeBasedCalendarEventFactory = 31923;
  CalendarEventRSVPFactory = 31925;
}

impl CalendarFactory {
  pub fn create(title: &str) -> Self {
    Self::blank().title(title)
  }
  strings!(title=>calendar::set_title);
  pub fn add_event(self, event: impl Into<Address>) -> Self {
    let event = event.into();
    self.try_transform(move |draft| calendar::add_event(draft, &event))
  }
  pub fn remove_event(self, event: impl Into<Address>) -> Self {
    let event = event.into();
    self.try_transform(move |draft| calendar::remove_event(draft, &event))
  }
  hashtag_methods!();
}

macro_rules! calendar_event_methods {
  () => {
    pub fn create(title:&str)->Self {Self::blank().title(title)}
    pub fn identifier(self,value:impl Into<String>)->Self {
      let value=value.into();
      self.transform(move |draft|crate::factory::operations::include_replaceable_identifier(draft,Some(&value)))
    }
    pub fn description(self,content:impl Into<String>)->Self {self.content(content)}
    pub fn participant(self,participant:CalendarEventParticipant)->Self {
      self.transform(move |draft|calendar_event::add_participant(draft,&participant))
    }
    pub fn remove_participant(self,participant:impl Into<ProfilePointer>)->Self {
      let pointer = participant.into();
      self.transform(move |draft|calendar_event::remove_participant(draft,&pointer))
    }
    strings!(
      title=>calendar_event::set_title,summary=>calendar_event::set_summary,
      image=>calendar_event::set_image,location=>calendar_event::add_location,
      remove_location=>calendar_event::remove_location
    );
    try_strings!(
      geohash=>calendar_event::set_geohash,reference_link=>calendar_event::add_reference_link,
      remove_reference_link=>calendar_event::remove_reference_link
    );
    hashtag_methods!();
  }
}

impl DateBasedCalendarEventFactory {
  calendar_event_methods!();
  pub fn start_date(self, value: impl Into<CalendarDate>) -> Self {
    let value = value.into();
    self.try_transform(move |draft| calendar_event::set_start_date(draft, value.clone()))
  }
  pub fn end_date(self, value: impl Into<CalendarDate>) -> Self {
    let value = value.into();
    self.try_transform(move |draft| calendar_event::set_end_date(draft, value.clone()))
  }
}

impl TimeBasedCalendarEventFactory {
  calendar_event_methods!();
  pub fn start_time(self, time: impl Into<StreamTime>, timezone: Option<&str>) -> Self {
    let time = time.into();
    let tz = timezone.map(str::to_owned);
    self.transform(move |draft| calendar_event::set_start_time(draft, time, tz.as_deref()))
  }
  pub fn end_time(self, time: impl Into<StreamTime>, timezone: Option<&str>) -> Self {
    let time = time.into();
    let tz = timezone.map(str::to_owned);
    self.transform(move |draft| calendar_event::set_end_time(draft, time, tz.as_deref()))
  }
}

impl CalendarEventRSVPFactory {
  pub fn create(event: impl Into<Address>, status: &str, relay: Option<&str>) -> Self {
    Self::blank().calendar_event(event, relay).status(status)
  }
  pub fn calendar_event(self, pointer: impl Into<Address>, relay: Option<&str>) -> Self {
    let pointer = pointer.into();
    let relay = relay.map(str::to_owned);
    self.try_transform(move |draft| {
      calendar_rsvp::set_calendar_event(draft, &pointer, relay.as_deref())
    })
  }
  strings!(status=>calendar_rsvp::set_status,free_busy=>calendar_rsvp::set_free_busy);
}

pub type PollFactory = EventFactory<Kind<1068>>;
pub type PollResponseFactory = EventFactory<Kind<1018>>;

impl PollFactory {
  pub fn create(question: &str, options: Vec<PollOption>) -> Self {
    Self::with_options(
      question,
      options,
      TextContentOptions::default(),
      MetaTagOptions::default(),
    )
  }
  pub fn with_options(
    question: &str,
    options: Vec<PollOption>,
    text: TextContentOptions,
    mut meta: MetaTagOptions,
  ) -> Self {
    meta.alt.get_or_insert_with(|| "A poll".into());
    Self::blank()
      .question(question, text)
      .options(options)
      .meta(meta)
  }
  pub fn question(self, question: &str, options: TextContentOptions) -> Self {
    let question = question.to_owned();
    self.transform(move |draft| poll::set_question(draft, &question, &options))
  }
  pub fn options(self, options: Vec<PollOption>) -> Self {
    self.transform(move |draft| poll::set_options(draft, &options))
  }
  pub fn add_option(self, id: &str, label: &str) -> Self {
    let (id, label) = (id.to_owned(), label.to_owned());
    self.transform(move |draft| poll::add_option(draft, &id, &label))
  }
  pub fn relays(self, urls: Vec<String>) -> Self {
    self.transform(move |draft| poll::set_relays(draft, &urls))
  }
  strings!(poll_type=>poll::set_type,add_relay=>poll::add_relay);
  fields!(ends_at:u64=>poll::set_ends_at);
  zap_method!();
}

impl PollResponseFactory {
  pub fn create(poll: impl Into<EventPointer>, choices: Vec<String>) -> Self {
    Self::blank().poll(poll).choices(choices)
  }
  pub fn single(poll: impl Into<EventPointer>, choice: &str) -> Self {
    Self::blank().poll(poll).choice(choice)
  }
  pub fn poll(self, poll: impl Into<EventPointer>) -> Self {
    let pointer = poll.into();
    self.transform(move |draft| poll_response::set_poll_event(draft, &pointer))
  }
  pub fn choices(self, choices: Vec<String>) -> Self {
    self.transform(move |draft| poll_response::set_choices(draft, &choices))
  }
  pub fn comment(self, comment: impl Into<String>) -> Self {
    self.content(comment)
  }
  strings!(choice=>poll_response::set_choice);
}
