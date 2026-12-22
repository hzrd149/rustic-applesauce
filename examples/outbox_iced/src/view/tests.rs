//! Exercise actual Iced widgets and draw them off-screen. No external UI automation.

use std::sync::Arc;

use iced::{Size, widget::Id};
use iced_test::{Simulator, simulator};
use rustic_applesauce::helpers::{npub_encode, unix_now};

use super::*;
use crate::{
  Options,
  model::{Note, Person, Route, Snapshot},
  reader::{Edit, Filter},
  storage::Storage,
  tests::{reader_app, sample},
};

fn ui(app: &App, width: f32, height: f32) -> Simulator<'_, Message> {
  Simulator::with_size(
    iced::Settings {
      default_font: BODY,
      ..Default::default()
    },
    Size::new(width, height),
    view(app),
  )
}

fn desktop(app: &App) -> Simulator<'_, Message> {
  ui(app, 1100.0, 800.0)
}

fn click(app: &mut App, label: &str) {
  let mut sim = desktop(app);
  sim.click(label).unwrap();
  let actions: Vec<_> = sim.into_messages().collect();
  assert!(!actions.is_empty(), "the button should respond to {label}");
  for action in actions {
    let _ = app.update(action);
  }
}

fn read(app: &mut App, action: Action) {
  let _ = app.update(Message::Read(action));
}

fn show(app: &mut App, panel: Panel, label: &str) {
  read(app, Action::Show(panel));
  assert!(desktop(app).find(label).is_ok(), "missing {label}");
}

fn frame(app: &mut App, feed: Snapshot) {
  let _ = app.update(Message::Snapshot(app.generation, Arc::new(feed)));
}

#[test]
fn inputs_open_a_read_only_feed_and_sign_out() {
  let (mut app, _) = App::boot(Options::default(), Storage(None));
  let mut compact = ui(&app, 480.0, 480.0);
  assert!(compact.find("Connect remote signer").is_ok());
  compact.click(Id::new("npub")).unwrap();
  compact.typewrite("invalid");
  let messages: Vec<_> = compact.into_messages().collect();
  for message in messages {
    let _ = app.update(message);
  }
  assert_eq!(app.login.npub, "invalid");
  click(&mut app, "Open feed");
  assert!(desktop(&app).find("Enter a valid npub public key.").is_ok());
  let public = npub_encode(&"11".repeat(32)).unwrap();
  let _ = app.update(Message::Npub(public));
  click(&mut app, "Open feed");
  assert!(
    desktop(&app)
      .find("Looking up follows and write relays…")
      .is_ok()
  );
  click(&mut app, "Read only");
  click(&mut app, "Sign out");
  assert!(desktop(&app).find("Your Nostr feed").is_ok());
}

#[test]
fn remote_pairing_is_scannable_and_cancelable_before_a_response() {
  let (mut app, _) = App::boot(Options::default(), Storage(None));
  click(&mut app, "Connect remote signer");
  assert!(desktop(&app).find("Connecting to signer relays…").is_ok());
  let _ = app.update(Message::Pairing(
    app.generation,
    Some("nostrconnect://test".into()),
  ));
  let mut sim = desktop(&app);
  let copy = sim.find("Copy pairing link").unwrap().bounds();
  sim.point_at(copy.center());
  sim.snapshot(&app.theme()).unwrap();
  assert!(sim.find("Copy pairing link").is_ok());
  sim.click(Id::new("bunker")).unwrap();
  sim.typewrite("bunker://");
  let actions: Vec<_> = sim.into_messages().collect();
  for action in actions {
    let _ = app.update(action);
  }
  assert_eq!(app.login.bunker, "bunker://");
  click(&mut app, "Connect");
  let _ = app.update(Message::Signed(
    app.generation,
    Err("Signer rejected.".into()),
  ));
  assert!(desktop(&app).find("Try a new QR code").is_ok());
  click(&mut app, "Back");
  assert!(app.login.bunker.is_empty() && app.login.pairing.is_none());
}

#[test]
fn wide_and_compact_readers_expose_the_same_controls() {
  let mut app = reader_app(Storage(None));
  let mut sim = desktop(&app);
  assert!(sim.find("Connected").is_ok());
  assert!(sim.find("Covered").is_ok());
  sim.click(Id::new("query")).unwrap();
  sim.typewrite("sunrise");
  sim.snapshot(&app.theme()).unwrap();
  let actions: Vec<_> = sim.into_messages().collect();
  for action in actions {
    let _ = app.update(action);
  }
  assert_eq!(app.reader.as_ref().unwrap().query, "sunrise");
  click(&mut app, "Replies");
  assert!(
    desktop(&app)
      .find("No matches. Try another filter.")
      .is_ok()
  );
  click(&mut app, "People");
  assert!(desktop(&app).find("2 outboxes").is_ok());
  click(&mut app, "Saved");
  assert!(
    desktop(&app)
      .find("Bookmark a note to read it here.")
      .is_ok()
  );
  click(&mut app, "Feed");
  click(&mut app, "Live");
  assert!(!app.reader.as_ref().unwrap().session.settings().live);
  click(&mut app, "Paused");
  click(&mut app, "Originals");
  assert!(app.reader.as_ref().unwrap().filter == Filter::Originals);
  read(&mut app, Action::Save("aa".repeat(32)));
  let _ = app.update(Message::Notify("Saved locally"));
  app.dark = true;
  let mut sim = ui(&app, 480.0, 640.0);
  assert!(sim.find("Saved locally").is_ok());
  assert!(sim.find("Connected").is_err());
  assert!(sim.find(Id::new("query")).is_ok());
  sim.snapshot(&app.theme()).unwrap();
  drop(sim);
  click(&mut app, "Relays");
  assert!(ui(&app, 480.0, 640.0).find("Connected").is_ok());
}

#[test]
fn note_author_and_relay_details_keep_delivery_routes_visible() {
  let mut app = reader_app(Storage(None));
  let mut feed = sample();
  let person = feed.people[0].pubkey.clone();
  let note = feed.notes[0].id.clone();
  let relay = feed.relays[0].url.clone();
  show(&mut app, Panel::Account, &feed.owner.npub);
  read(&mut app, Action::Dismiss);
  click(&mut app, "Maya Chen");
  assert!(desktop(&app).find("Selected relays").is_ok());
  click(&mut app, "View notes");
  assert_eq!(app.reader.as_ref().unwrap().query, feed.people[0].npub);
  read(&mut app, Action::Navigate(Page::Feed));
  show(&mut app, Panel::Note(note), "Delivered by");
  show(
    &mut app,
    Panel::Note("gone".into()),
    "This note left the feed.",
  );
  show(
    &mut app,
    Panel::Person("unknown".into()),
    "This profile is no longer in the feed.",
  );
  show(
    &mut app,
    Panel::Relay("wss://outside.invalid/".into()),
    "Outside the current selection",
  );
  show(
    &mut app,
    Panel::Relay(relay.clone()),
    "Following on this relay · 1",
  );
  show(&mut app, Panel::About, "Read the Applesauce example");
  feed.people[0].outboxes.clear();
  feed.people[0].about.clear();
  feed.relays[0].connected = false;
  feed.relays[0].partial = true;
  feed.relays[0].authors.resize(28, person.clone());
  let mut other = feed.people[0].clone();
  other.pubkey = "different".into();
  feed.people.push(other);
  feed.owner.npub.clear();
  frame(&mut app, feed.clone());
  app.reader.as_mut().unwrap().remote = true;
  show(
    &mut app,
    Panel::Person(person),
    "No published relays. Fallbacks can provide coverage.",
  );
  show(&mut app, Panel::Account, "Sign out");
  show(&mut app, Panel::Relay(relay.clone()), "Show more");
  feed.relays[0].unhealthy = true;
  feed.relays[0].url = "wss://outside.invalid/".into();
  frame(&mut app, feed);
  show(
    &mut app,
    Panel::Relay("wss://outside.invalid/".into()),
    "Unavailable · 1 open request",
  );
  read(&mut app, Action::Dismiss);
  assert!(app.reader.as_ref().unwrap().panel.is_none());
}

#[test]
fn empty_errors_pending_limits_and_new_notes_are_distinct() {
  let mut app = reader_app(Storage(None));
  frame(&mut app, Snapshot::default());
  assert!(
    desktop(&app)
      .find("No notes yet. Try changing the relay selection.")
      .is_ok()
  );
  click(&mut app, "People");
  assert!(desktop(&app).find("This profile follows no one.").is_ok());
  click(&mut app, "Feed");
  frame(
    &mut app,
    Snapshot {
      error: Some("No follow list".into()),
      ..Default::default()
    },
  );
  click(&mut app, "Retry");
  let mut feed = sample();
  feed.failed_lookups = 2;
  feed.total_follows = 1_200;
  feed.notes[1].created_at = 0;
  let selected = feed.relays[0].clone();
  feed.relays.resize(7, selected);
  feed.relays[1].authors = vec!["unknown".into()];
  frame(&mut app, feed.clone());
  assert!(desktop(&app).find("View all 7 relays").is_ok());
  let new = Note {
    id: "new".into(),
    created_at: unix_now() + 1,
    ..feed.notes[0].clone()
  };
  feed.notes.insert(0, new.clone());
  frame(&mut app, feed.clone());
  assert!(desktop(&app).find("1 new note").is_ok());
  feed.notes.insert(
    0,
    Note {
      id: "fresh".into(),
      ..new.clone()
    },
  );
  frame(&mut app, feed.clone());
  click(&mut app, "2 new notes");
  assert!(desktop(&app).find("Load older notes").is_ok());
  let session = &app.reader.as_ref().unwrap().session;
  let mut settings = session.settings();
  settings.days = 7;
  session.configure(settings).unwrap();
  assert!(desktop(&app).find("Last 7 days").is_ok());
  feed.notes.resize(250, new);
  feed.notes.push(Note::default());
  frame(&mut app, feed);
  assert!(desktop(&app).find("Show more").is_ok());
  app.reader.as_mut().unwrap().visible = 250;
  assert!(desktop(&app).find("Latest 250 notes").is_ok());
}

#[test]
fn settings_allow_explicitly_changing_limits_and_fallback_membership() {
  let mut app = reader_app(Storage(None));
  let mut settings = app.reader.as_ref().unwrap().session.settings();
  settings.max_connections = 5;
  show(&mut app, Panel::Settings(settings), "Relay settings");
  let mut sim = desktop(&app);
  let label = sim.find("Connection limit").unwrap().bounds();
  sim.point_at((label.x + 25.0, label.y + label.height + 15.0));
  sim.simulate(simulator::click());
  let hint = sim
    .find("Use these when someone has no available write relay.")
    .unwrap()
    .bounds();
  sim.point_at((hint.x + 8.0, hint.y + hint.height + 23.0));
  sim.simulate(simulator::click());
  sim.snapshot(&app.theme()).unwrap();
  let actions: Vec<_> = sim.into_messages().collect();
  assert!(
    actions
      .iter()
      .any(|a| matches!(a, Message::Read(Action::Change(Edit::Limit(_)))))
  );
  assert!(
    actions
      .iter()
      .any(|a| matches!(a, Message::Read(Action::Change(Edit::Fallback(_)))))
  );
  for action in actions {
    let _ = app.update(action);
  }
  click(&mut app, "Apply settings");
  assert_ne!(
    app
      .reader
      .as_ref()
      .unwrap()
      .session
      .settings()
      .max_connections,
    5
  );
}

#[test]
fn unicode_handles_and_router_identifiers_are_display_safe() {
  assert_eq!(short("A👩‍🎤B", 2), "A👩‍🎤…");
  assert_eq!(short_key("note1abc"), "note1abc");
  assert_eq!(network::name("wss://example.org/path/"), "example.org/path");
  let mut reader = reader_app(Storage(None)).reader.unwrap();
  let p = Palette::new(false);
  let mut feed = sample();
  feed.people.resize(28, Person::default());
  feed.relays.push(Route::default());
  reader.receive(Arc::new(feed));
  reader.page = Page::People;
  let mut sim = iced_test::simulator(timeline::timeline(&reader, Size::new(700.0, 700.0), p));
  assert!(sim.find("Show more").is_ok());
}
