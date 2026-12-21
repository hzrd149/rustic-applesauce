use super::{Action, ActionError, edit::*};
use crate::{
  Event,
  common::factories::{
    Address, BookmarkListFactory, BookmarkSetFactory, BookmarkTarget, CalendarFactory,
    FollowSetFactory, List, ListFactory, MuteListFactory, PinListFactory, RelaySetFactory, Values,
  },
  factory::{EventFactory, to_event_template},
  helpers::{AddressPointer, EventPointer, ProfilePointer, get_replaceable_identifier},
};

pub const ALLOWED_PIN_KINDS: [u64; 2] = [1, 30023];

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ListMetadata {
  pub title: Option<String>,
  pub description: Option<String>,
  pub image: Option<String>,
}

#[derive(Clone, Debug)]
pub struct SetOptions<T> {
  pub description: Option<String>,
  pub image: Option<String>,
  pub public: Vec<T>,
  pub hidden: Vec<T>,
}

impl<T> Default for SetOptions<T> {
  fn default() -> Self {
    Self {
      description: None,
      image: None,
      public: vec![],
      hidden: vec![],
    }
  }
}

#[derive(Debug, Clone)]
pub enum SetId {
  Identifier(String),
  Event(Event),
}

impl From<&str> for SetId {
  fn from(value: &str) -> Self {
    Self::Identifier(value.to_owned())
  }
}
impl From<String> for SetId {
  fn from(value: String) -> Self {
    Self::Identifier(value)
  }
}
impl From<&Event> for SetId {
  fn from(event: &Event) -> Self {
    Self::Event(event.clone())
  }
}

impl SetId {
  fn identifier(self) -> String {
    match self {
      Self::Identifier(id) => id,
      Self::Event(event) => get_replaceable_identifier(&event).to_owned(),
    }
  }
}

#[derive(Debug, Clone)]
pub enum ListReference {
  Event(Event),
  Address(AddressPointer),
}

impl From<&Event> for ListReference {
  fn from(value: &Event) -> Self {
    Self::Event(value.clone())
  }
}

impl From<AddressPointer> for ListReference {
  fn from(value: AddressPointer) -> Self {
    Self::Address(value)
  }
}

impl ListReference {
  fn target(self, address: fn(AddressPointer) -> Target) -> Target {
    match self {
      Self::Address(pointer) => address(pointer),
      Self::Event(event) => Target::Exact(event),
    }
  }
}

pub fn set_list_metadata(list: impl Into<ListReference>, info: ListMetadata) -> Action {
  let target = list.into().target(Target::LocalAddress);
  edit(target, Route::Default, move |event| {
    let event = event.ok_or(ActionError::Invalid("Can't find list"))?;
    send(
      ListFactory::typed(to_event_template(event))
        .title(info.title.as_deref())
        .description(info.description.as_deref())
        .image(info.image.as_deref()),
    )
  })
}

fn metadata<const KIND: u64, T>(
  mut factory: EventFactory<List<KIND, T>>,
  info: &ListMetadata,
) -> EventFactory<List<KIND, T>> {
  if let Some(title) = info.title.as_deref().filter(|s| !s.is_empty()) {
    factory = factory.title(title);
  }
  if let Some(description) = info.description.as_deref().filter(|s| !s.is_empty()) {
    factory = factory.description(description);
  }
  if let Some(image) = info.image.as_deref().filter(|s| !s.is_empty()) {
    factory = factory.image(image);
  }
  factory
}

macro_rules! set_actions {
  (
    $kind:literal, $factory:ident, $value:ty, $error:literal,
    $create:ident, $update:ident, $add:ident => $add_item:ident, $remove:ident => $remove_item:ident
  ) => {
    pub fn $create(title: impl Into<String>, options: SetOptions<$value>) -> Action {
      let title = title.into();
      let info = ListMetadata {
        title: None,
        description: options.description,
        image: options.image,
      };
      edit(Target::New, Route::OutboxesAfterSigning, move |_| {
        let mut factory = metadata($factory::create().title(title.as_str()), &info);
        if !options.public.is_empty() {
          factory = factory.$add_item(options.public.clone(), false);
        }
        if !options.hidden.is_empty() {
          factory = factory.$add_item(options.hidden.clone(), true);
        }
        send(factory)
      })
    }

    pub fn $update(id: impl Into<String>, info: ListMetadata) -> Action {
      edit(
        Target::Current($kind, Some(id.into())),
        Route::Outboxes,
        move |event| {
          let event = event.ok_or(ActionError::Invalid($error))?;
          send(metadata($factory::typed(to_event_template(event)), &info))
        },
      )
    }

    pub fn $add(items: impl Into<Values<$value>>, id: impl Into<SetId>, hidden: bool) -> Action {
      let items = items.into();
      edit(
        Target::Current($kind, Some(id.into().identifier())),
        Route::Outboxes,
        move |event| {
          let factory = upsert(event, $factory::create);
          send(factory.$add_item(items.clone(), hidden))
        },
      )
    }

    pub fn $remove(items: impl Into<Values<$value>>, id: impl Into<SetId>, hidden: bool) -> Action {
      let items = items.into();
      edit(
        Target::Current($kind, Some(id.into().identifier())),
        Route::Outboxes,
        move |event| {
          let factory = upsert(event, $factory::create);
          send(factory.$remove_item(items.clone(), hidden))
        },
      )
    }
  };
}

set_actions!(
  30000, FollowSetFactory, ProfilePointer, "Follow set not found",
  create_follow_set, update_follow_set_information,
  add_user_to_follow_set => add_user, remove_user_from_follow_set => remove_user
);
set_actions!(
  30002, RelaySetFactory, String, "Relay set not found",
  create_relay_set, update_relay_set_information,
  add_relay_to_relay_set => add_relay, remove_relay_from_relay_set => remove_relay
);

fn bookmark(target: BookmarkTarget, id: Option<SetId>, hidden: bool, add: bool) -> Action {
  match id {
    None | Some(SetId::Event(Event { kind: 10003, .. })) => update(10003, move |event| {
      let factory = upsert(event, BookmarkListFactory::create);
      send(if add {
        factory.bookmark_event(target.clone(), hidden)
      } else {
        factory.unbookmark_event(target.clone(), hidden)
      })
    }),
    Some(SetId::Event(event)) if event.kind != 30003 => {
      let kind = event.kind;
      Action::new(move |_| async move { Err(ActionError::InvalidBookmarkList(kind)) })
    }
    Some(id) => edit(
      Target::Current(30003, Some(id.identifier())),
      Route::Outboxes,
      move |event| {
        let factory = upsert(event, BookmarkSetFactory::create);
        send(if add {
          factory.bookmark_event(target.clone(), hidden)
        } else {
          factory.unbookmark_event(target.clone(), hidden)
        })
      },
    ),
  }
}

pub fn bookmark_event(
  target: impl Into<BookmarkTarget>,
  id: Option<SetId>,
  hidden: bool,
) -> Action {
  bookmark(target.into(), id, hidden, true)
}

pub fn unbookmark_event(
  target: impl Into<BookmarkTarget>,
  id: Option<SetId>,
  hidden: bool,
) -> Action {
  bookmark(target.into(), id, hidden, false)
}

pub fn create_bookmark_list(bookmarks: Vec<Event>) -> Action {
  create_list(10003, "Bookmark list already exists", move || {
    let mut factory = BookmarkListFactory::create();
    for bookmark in &bookmarks {
      factory = factory.bookmark_event(bookmark, false);
    }
    send(factory)
  })
}

pub fn create_bookmark_set(
  title: impl Into<String>,
  description: impl Into<String>,
  options: SetOptions<Event>,
) -> Action {
  let title = title.into();
  let description = description.into();
  edit(Target::New, Route::OutboxesAfterSigning, move |_| {
    let mut factory = BookmarkSetFactory::create()
      .title(title.as_str())
      .description(description.as_str());
    if let Some(image) = options.image.as_deref().filter(|s| !s.is_empty()) {
      factory = factory.image(image);
    }
    for event in &options.public {
      factory = factory.bookmark_event(event, false);
    }
    for event in &options.hidden {
      factory = factory.bookmark_event(event, true);
    }
    send(factory)
  })
}

pub fn pin_note(note: &Event) -> Action {
  let note = note.clone();
  update(10001, move |event| {
    if !ALLOWED_PIN_KINDS.contains(&note.kind) {
      return Err(ActionError::InvalidPinKind(note.kind));
    }
    let factory = upsert(event, PinListFactory::create);
    send(factory.pin_event(&note, false))
  })
}

pub fn unpin_note(note: &Event) -> Action {
  let note = note.clone();
  update(10001, move |event| {
    let factory = upsert(event, PinListFactory::create);
    send(factory.unpin_event(&note, false))
  })
}

fn mute(build: impl Fn(MuteListFactory) -> MuteListFactory + Send + Sync + 'static) -> Action {
  update(10000, move |event| {
    send(build(upsert(event, MuteListFactory::create)))
  })
}

pub fn mute_user(pubkey: impl Into<ProfilePointer>, hidden: bool) -> Action {
  let pointer = pubkey.into();
  mute(move |factory| factory.add_user(pointer.clone(), hidden))
}
pub fn unmute_user(pubkey: impl Into<ProfilePointer>, hidden: bool) -> Action {
  let pointer = pubkey.into();
  mute(move |factory| factory.remove_user(pointer.clone(), hidden))
}
pub fn mute_thread(thread: impl Into<EventPointer>, hidden: bool) -> Action {
  let pointer = thread.into();
  mute(move |factory| factory.mute_thread(pointer.clone(), hidden))
}
pub fn unmute_thread(thread: impl Into<EventPointer>, hidden: bool) -> Action {
  let pointer = thread.into();
  mute(move |factory| factory.unmute_thread(pointer.clone(), hidden))
}
pub fn mute_word(word: impl Into<String>, hidden: bool) -> Action {
  let word = word.into();
  mute(move |factory| factory.mute_word(&word, hidden))
}
pub fn unmute_word(word: impl Into<String>, hidden: bool) -> Action {
  let word = word.into();
  mute(move |factory| factory.unmute_word(&word, hidden))
}
pub fn mute_hashtag(hashtag: impl Into<String>, hidden: bool) -> Action {
  let hashtag = hashtag.into();
  mute(move |factory| factory.mute_hashtag(&hashtag, hidden))
}
pub fn unmute_hashtag(hashtag: impl Into<String>, hidden: bool) -> Action {
  let hashtag = hashtag.into();
  mute(move |factory| factory.unmute_hashtag(&hashtag, hidden))
}

fn change_calendar(calendar: ListReference, event: Address, add: bool) -> Action {
  let target = calendar.target(Target::Address);
  edit(target, Route::Outboxes, move |calendar| {
    let event = event.pointer()?;
    if !matches!(event.kind, 31922 | 31923) {
      return Err(ActionError::Invalid("Event is not a calendar event"));
    }
    let calendar = calendar.ok_or(ActionError::Invalid("Calendar event not found"))?;
    let factory = CalendarFactory::modify(calendar)?;
    send(if add {
      factory.add_event(event)
    } else {
      factory.remove_event(event)
    })
  })
}

pub fn add_event_to_calendar(
  calendar: impl Into<ListReference>,
  event: impl Into<Address>,
) -> Action {
  change_calendar(calendar.into(), event.into(), true)
}
pub fn remove_event_from_calendar(
  calendar: impl Into<ListReference>,
  event: impl Into<Address>,
) -> Action {
  change_calendar(calendar.into(), event.into(), false)
}
pub fn create_calendar(title: impl Into<String>, events: Vec<Address>) -> Action {
  let title = title.into();
  edit(Target::New, Route::OutboxesAfterSigning, move |_| {
    let mut factory = CalendarFactory::create(&title);
    for event in &events {
      factory = factory.add_event(event.clone());
    }
    send(factory)
  })
}
