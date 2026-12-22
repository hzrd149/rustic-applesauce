use std::{
  hash::{DefaultHasher, Hash, Hasher},
  time::Duration,
};

use futures_util::{Stream, StreamExt};
use iced_test::{
  futures::subscription,
  runtime::{Action as Effect, task},
};
use rustic_applesauce::helpers::{npub_encode, unix_now};
use tokio::time::timeout;

use super::*;
use model::{Note, Person, Route, Snapshot};
use reader::{Edit, Filter, Panel};
use session::Session;

fn key() -> String {
  npub_encode(&"11".repeat(32)).unwrap()
}

fn parse(args: &[&str]) -> Result<Options, &'static str> {
  Options::parse(args.iter().map(|arg| arg.to_string()))
}

pub(super) fn sample() -> Snapshot {
  let pubkey = "22".repeat(32);
  let name = "Maya Chen";
  let relay = "wss://nos.lol/";
  Snapshot {
    owner: Person {
      name: "Reader".into(),
      npub: key(),
      ..Default::default()
    },
    people: vec![Person {
      name: name.into(),
      pubkey: pubkey.clone(),
      npub: npub_encode(&pubkey).unwrap(),
      outboxes: vec![relay.into(), "wss://outside.invalid/".into()],
      about: "Photographer".into(),
      ..Default::default()
    }],
    total_follows: 1,
    relays: vec![Route {
      url: relay.into(),
      authors: vec![pubkey.clone()],
      connected: true,
      requests: 1,
      ..Default::default()
    }],
    notes: vec![
      Note {
        id: "aa".repeat(32),
        pubkey: pubkey.clone(),
        created_at: unix_now() - 150,
        content: "Sunrise #Lake https://example.org/lake.WebP?x=1".into(),
        relays: vec![
          relay.into(),
          "wss://nostr.land/".into(),
          "wss://example.org/".into(),
        ],
        reply: false,
      },
      Note {
        id: "bb".repeat(32),
        pubkey,
        created_at: unix_now() - 4000,
        content: "A reply nostr:note1abc".into(),
        reply: true,
        relays: vec![relay.into()],
      },
    ],
    ..Default::default()
  }
}

pub(super) fn reader_app(storage: Storage) -> App {
  let (mut app, _) = App::boot(parse(&["--pubkey", &key()]).unwrap(), storage);
  let _ = app.update(Message::Snapshot(app.generation, Arc::new(sample())));
  app
}

fn read(app: &mut App, action: Action) {
  let _ = app.update(Message::Read(action));
}

pub(super) fn dispatch(app: &mut App, effect: Effect<Message>) {
  if let Effect::Output(message) = effect {
    let _ = app.update(message);
  }
}

async fn run(app: &mut App, message: Message) {
  let mut actions = task::into_stream(app.update(message)).unwrap();
  while let Some(action) = actions.next().await {
    dispatch(app, action);
  }
}

#[test]
fn cli_requires_a_public_identity_and_an_explicit_secure_relay() {
  for args in [
    &["--relay"][..],
    &["--pubkey"],
    &["--other"],
    &["--relay", "ws://localhost"],
    &["--pubkey", "x", "--check"],
  ] {
    assert!(parse(args).is_err());
  }
  let (check, task) = App::boot(parse(&["--check"]).unwrap(), Storage(None));
  assert!(check.reader.is_none());
  assert!(task.units() > 0);
  let (mut app, _) = App::boot(
    parse(&["--relay", "wss://relay.example.org"]).unwrap(),
    Storage(None),
  );
  assert_eq!(app.subscription().units(), 1);
  let _ = app.update(Message::Npub("11".repeat(32)));
  let _ = app.update(Message::Open);
  assert!(app.login.error.is_some());
  assert!(app.reader.is_none());
  let _ = app.update(Message::Npub(format!("nostr:{}", key())));
  let _ = app.update(Message::Open);
  let reader = app.reader.as_ref().unwrap();
  assert!(!reader.remote);
  assert!(
    reader
      .session
      .source
      .allowed
      .contains(&"wss://relay.example.org/".to_string())
  );
  assert_eq!(app.subscription().units(), 3);
}

#[tokio::test]
async fn closing_or_replacing_a_pairing_discards_queued_credentials() {
  let (mut app, _) = App::boot(Options::default(), Storage(None));
  let held = app.update(Message::Pair(false));
  let id = app.generation;
  let _ = app.update(Message::Pairing(id, Some("nostrconnect://test".into())));
  assert!(app.login.pairing.is_some());
  let _ = app.update(Message::Escape);
  assert!(task::into_stream(held).unwrap().next().await.is_none());
  let _ = app.update(Message::Pairing(id, Some("stale".into())));
  let _ = app.update(Message::Signed(id, Ok(key())));
  assert!(!app.login.waiting() && app.reader.is_none() && app.login.pairing.is_none());
  let _ = app.update(Message::Bunker("invalid link".into()));
  // Both the result and the closed QR channel may be queued in one UI frame.
  let queued = task::into_stream(app.update(Message::Pair(true)))
    .unwrap()
    .collect::<Vec<_>>()
    .await;
  assert_eq!(queued.len(), 2);
  for effect in queued {
    dispatch(&mut app, effect);
  }
  assert!(app.login.error.is_some() && app.login.bunker.is_empty());
  let _ = app.update(Message::Pair(false));
  let _ = app.update(Message::Pairing(app.generation, Some("a".repeat(8_000))));
  assert!(app.login.error.is_some() && !app.login.waiting());
  let _ = app.update(Message::Pair(false));
  let _ = app.update(Message::Signed(app.generation, Ok(key())));
  assert!(app.reader.as_ref().unwrap().remote);
  assert!(!app.login.waiting());
  let _ = app.update(Message::SignOut);
  assert!(app.reader.is_none());
}

#[test]
fn searches_preserve_the_filtered_page_until_a_hash_or_profile_is_selected() {
  let mut app = reader_app(Storage(None));
  let notes = |a: &App| a.reader.as_ref().unwrap().notes().0.len();
  assert_eq!(notes(&app), 2);
  read(&mut app, Action::Filter(Filter::Media));
  assert_eq!(notes(&app), 1);
  read(&mut app, Action::Filter(Filter::Originals));
  assert!(!app.reader.as_ref().unwrap().notes().0[0].0.reply);
  read(&mut app, Action::Filter(Filter::Replies));
  assert!(app.reader.as_ref().unwrap().notes().0[0].0.reply);
  read(&mut app, Action::Navigate(Page::People));
  let person = sample().people.remove(0);
  for query in ["MaYa", &person.npub, &person.pubkey] {
    read(&mut app, Action::Search(query.into()));
    assert_eq!(app.reader.as_ref().unwrap().people().count(), 1);
  }
  read(&mut app, Action::Search("unknown".into()));
  assert_eq!(app.reader.as_ref().unwrap().people().count(), 0);
  let _ = app.update(Message::Link("#lake".into()));
  assert!(app.reader.as_ref().unwrap().page == Page::Feed);
  assert_eq!(notes(&app), 1);
  let _ = app.update(Message::Escape);
  assert_eq!(notes(&app), 2);
  read(&mut app, Action::Navigate(Page::Relays));
  read(&mut app, Action::Search("sunrise".into()));
  assert_eq!(notes(&app), 1);
  read(&mut app, Action::Navigate(Page::Relays));
  assert!(app.update(Message::Search).units() > 0);
  assert!(app.reader.as_ref().unwrap().page == Page::Feed);
  read(&mut app, Action::More);
  assert!(app.reader.as_ref().unwrap().visible > 24);
  read(&mut app, Action::Older);
  assert_eq!(app.reader.as_ref().unwrap().session.settings().days, 2);
}

#[test]
fn live_arrivals_wait_above_the_reading_position_and_ignore_old_sessions() {
  let mut app = reader_app(Storage(None));
  let id = app.generation;
  let mut next = sample();
  let note = Note {
    id: "new".into(),
    created_at: unix_now(),
    ..next.notes[0].clone()
  };
  next.notes.insert(0, note);
  let _ = app.update(Message::Snapshot(id, Arc::new(next)));
  let (visible, incoming) = app.reader.as_ref().unwrap().notes();
  assert_eq!((visible.len(), incoming), (2, 1));
  read(&mut app, Action::New);
  assert_eq!(app.reader.as_ref().unwrap().notes().0.len(), 3);
  let _ = app.update(Message::Retry);
  let _ = app.update(Message::Snapshot(id, Arc::new(sample())));
  assert!(app.reader.as_ref().unwrap().feed.notes.is_empty());
  let mut fresh = sample();
  fresh.notes[0].created_at = unix_now() + 1;
  let _ = app.update(Message::Snapshot(app.generation, Arc::new(fresh)));
  assert_eq!(app.reader.as_ref().unwrap().notes().0.len(), 2);
  let _ = app.update(Message::SignOut);
  let _ = app.update(Message::Snapshot(id, Arc::new(sample())));
  assert!(app.reader.is_none());
}

#[test]
fn delayed_controls_after_dismiss_or_sign_out_are_inert() {
  let mut app = reader_app(Storage(None));
  assert!(app.update(Message::Search).units() > 0);
  let settings = app.reader.as_ref().unwrap().session.settings();
  read(&mut app, Action::Change(Edit::Apply));
  assert_eq!(app.reader.as_ref().unwrap().session.settings(), settings);
  let _ = app.update(Message::SignOut);
  for message in [
    Message::Read(Action::ToggleLive),
    Message::Retry,
    Message::Search,
    Message::LoadPortrait(0, "missing".into()),
    Message::Portrait(0, "missing".into(), None),
  ] {
    assert_eq!(app.update(message).units(), 0);
  }
  assert!(app.reader.is_none());
}

#[test]
fn failed_writes_leave_the_previous_saved_file_untouched() {
  let output = tempfile::tempdir().unwrap();
  let storage = Storage(Some(output.path().into()));
  storage.save("saved.json", &42).unwrap();
  let invalid = std::collections::BTreeMap::from([((1, 2), 3)]);
  assert!(storage.save("saved.json", &invalid).is_err());
  assert!(
    storage
      .save("saved.json", &"x".repeat(8 * 1024 * 1024))
      .is_err()
  );
  let file_as_dir = Storage(Some(output.path().join("saved.json")));
  assert!(file_as_dir.save("blocked", &42).is_err());
  std::fs::create_dir(output.path().join("existing")).unwrap();
  assert!(storage.save("existing", &42).is_err());
  assert_eq!(storage.load::<usize>("saved.json"), 42);
  assert_eq!(std::fs::read_dir(output.path()).unwrap().count(), 2);
}

#[test]
fn routing_drafts_apply_together_and_reject_untrusted_fallbacks() {
  let mut app = reader_app(Storage(None));
  let original = app.reader.as_ref().unwrap().session.settings();
  let draft = Panel::Settings(original.clone());
  let first = original.fallbacks[0].clone();
  read(&mut app, Action::Show(draft.clone()));
  read(&mut app, Action::Change(Edit::Limit(3)));
  let _ = app.update(Message::Escape);
  assert_eq!(app.reader.as_ref().unwrap().session.settings(), original);
  read(&mut app, Action::Show(draft.clone()));
  read(
    &mut app,
    Action::Change(Edit::Fallback("ws://untrusted".into())),
  );
  assert!(
    app
      .update(Message::Read(Action::Change(Edit::Apply)))
      .units()
      > 0
  );
  assert_eq!(app.reader.as_ref().unwrap().session.settings(), original);
  read(&mut app, Action::Show(draft));
  for option in [
    Edit::Limit(4),
    Edit::PerAuthor(1),
    Edit::Fallback(first),
    Edit::Fallback("wss://nostr.land/".into()),
    Edit::Apply,
  ] {
    read(&mut app, Action::Change(option));
  }
  let result = app.reader.as_ref().unwrap().session.settings();
  assert_eq!((result.max_connections, result.max_per_author), (4, 1));
  assert_eq!(result.fallbacks, ["wss://nos.lol/", "wss://nostr.land/"]);
}

#[tokio::test]
async fn explicit_bookmarks_and_theme_survive_restart_without_signing_in() {
  let output = tempfile::tempdir().unwrap();
  let storage = || Storage(Some(output.path().into()));
  let mut app = reader_app(storage());
  let sample = sample();
  let id = sample.notes[0].id.clone();
  let _ = app.update(Message::Theme);
  run(&mut app, Message::Read(Action::Save(id.clone()))).await;
  assert_eq!(app.notice, Some("Note saved"));
  drop(app);
  let (mut reopened, _) = App::boot(Options::default(), storage());
  assert!(reopened.reader.is_none() && reopened.dark);
  reopened.open(&npub_encode(&"33".repeat(32)).unwrap(), false);
  assert!(reopened.reader.as_ref().unwrap().saved.is_empty());
  reopened.open(&key(), false);
  read(&mut reopened, Action::Navigate(Page::Saved));
  read(&mut reopened, Action::Search("Lake".into()));
  let reader = reopened.reader.as_ref().unwrap();
  assert!(reader.is_saved(&id));
  assert_eq!(reader.notes().0[0].0, &sample.notes[0]);
  assert_eq!(reader.note(&id), Some(&sample.notes[0]));
  assert_eq!(
    reader.person(&sample.people[0].pubkey),
    Some(&sample.people[0])
  );
  run(&mut reopened, Message::Read(Action::Save(id))).await;
  assert_eq!(reopened.notice, Some("Removed from saved"));
  assert!(reader_app(storage()).reader.unwrap().saved.is_empty());
  std::fs::write(output.path().join("dark.json"), "malformed").unwrap();
  assert!(!reader_app(storage()).dark);
}

#[tokio::test(start_paused = true)]
async fn full_or_unavailable_storage_never_erases_an_earlier_bookmark() {
  let mut app = reader_app(Storage(None));
  let id = sample().notes[0].id.clone();
  let _ = app.update(Message::Theme);
  assert_eq!(app.notice, Some("Changes will only last for this session."));
  run(&mut app, Message::Read(Action::Save("missing".into()))).await;
  assert_eq!(app.notice, Some("This note left the feed."));
  run(&mut app, Message::Read(Action::Save(id.clone()))).await;
  assert_eq!(app.notice, Some("Changes will only last for this session."));
  let saved = &mut app.reader.as_mut().unwrap().saved;
  saved.resize(100, saved[0].clone());
  run(
    &mut app,
    Message::Read(Action::Save(sample().notes[1].id.clone())),
  )
  .await;
  assert_eq!(app.notice, Some("Remove a saved note to make room."));
  assert!(app.reader.as_ref().unwrap().is_saved(&id));
  let _ = app.update(Message::Hide(1));
  assert!(app.notice.is_some());
  run(&mut app, Message::Copy(id)).await;
  assert!(app.notice.is_none());
  let _ = app.update(Message::Link("file:///invalid".into()));
  assert_eq!(app.notice, Some("Could not open this link."));
}

#[tokio::test(start_paused = true)]
async fn subscriptions_refresh_relative_times_without_changing_the_reader_identity() {
  let mut app = reader_app(Storage(None));
  let hash = |app: &App| {
    let mut hasher = DefaultHasher::new();
    app.reader.as_ref().unwrap().session.hash(&mut hasher);
    hasher.finish()
  };
  let id = hash(&app);
  read(&mut app, Action::ToggleLive);
  assert_eq!(hash(&app), id);
  let timer = subscription::into_recipes(app.subscription())
    .pop()
    .unwrap();
  let mut events = timer.stream(futures_util::stream::empty().boxed());
  let _ = app.update(events.next().await.unwrap());
  let _ = app.update(Message::Retry);
  assert_ne!(hash(&app), id);
}

#[test]
fn shortcuts_respect_text_input_capture_and_native_modifiers() {
  use keyboard::{
    Key, Modifiers as Mods,
    key::{Code, Named, Physical},
  };
  let window = window::Id::unique();
  let press = |key: Key, modifiers, status| {
    shortcut(
      iced::Event::Keyboard(keyboard::Event::KeyPressed {
        modified_key: key.clone(),
        key,
        physical_key: Physical::Code(Code::KeyF),
        location: keyboard::Location::Standard,
        modifiers,
        text: None,
        repeat: false,
      }),
      status,
      window,
    )
  };
  let ignored = event::Status::Ignored;
  let captured = event::Status::Captured;
  assert!(shortcut(iced::Event::Window(window::Event::Focused), ignored, window).is_none());
  assert!(matches!(
    press(Key::Named(Named::Escape), Mods::NONE, ignored),
    Some(Message::Escape)
  ));
  assert!(matches!(
    press(Key::Character("f".into()), Mods::COMMAND, captured),
    Some(Message::Search)
  ));
  assert!(press(Key::Character("f".into()), Mods::NONE, ignored).is_none());
  assert!(press(Key::Character("/".into()), Mods::NONE, captured).is_none());
  assert!(matches!(
    press(Key::Character("/".into()), Mods::NONE, ignored),
    Some(Message::Search)
  ));
  let mut app = reader_app(Storage(None));
  for mods in [Mods::NONE, Mods::SHIFT] {
    assert!(
      app
        .update(press(Key::Named(Named::Tab), mods, ignored).unwrap())
        .units()
        > 0
    );
  }
}

async fn until(
  events: &mut (impl Stream<Item = Message> + Unpin),
  ready: impl Fn(&Snapshot) -> bool,
) -> Arc<Snapshot> {
  loop {
    if let Message::Snapshot(_, frame) = events.next().await.unwrap()
      && ready(&frame)
    {
      return frame;
    }
  }
}

#[tokio::test]
async fn signed_loopback_feed_pauses_catches_up_and_drains_on_close() {
  timeout(Duration::from_secs(20), async {
    let network = fixture::start().await.unwrap();
    let session = Session::new(1, network.source.clone());
    let mut events = Box::pin(session.events());
    let first = until(&mut events, |s| {
      !s.loading
        && s.notes.len() == sample::POSTS.iter().filter(|post| post.1 < 86_400).count()
        && !s.relays.is_empty()
        && s.relays.iter().all(|route| route.requests > 0)
    })
    .await;
    assert_eq!(first.people.len(), sample::PEOPLE.len() - 1);
    let mut settings = session.settings();
    settings.live = false;
    session.configure(settings.clone()).unwrap();
    until(&mut events, |s| {
      s.relays.iter().all(|route| route.requests == 0)
    })
    .await;
    let note = network.post().await;
    settings.live = true;
    session.configure(settings).unwrap();
    let resumed = until(&mut events, |s| s.notes.iter().any(|n| n.id == note.id)).await;
    assert_eq!(resumed.notes.iter().filter(|n| n.id == note.id).count(), 1);
    drop(events);
    network.idle().await;
  })
  .await
  .unwrap();
}

#[tokio::test]
async fn missing_contacts_report_a_terminal_failure_and_large_lists_are_batched() {
  timeout(Duration::from_secs(20), async {
    let network = fixture::start().await.unwrap();
    let mut unknown = network.source.clone();
    unknown.pubkey = "00".repeat(32);
    let session = Session::new(2, unknown);
    let mut events = Box::pin(session.events());
    let error = until(&mut events, |s| s.error.is_some()).await;
    assert!(!error.loading);
    assert!(events.next().await.is_none());
    network.many_contacts().await;
    let session = Session::new(3, network.source.clone());
    let mut events = Box::pin(session.events());
    let frame = until(&mut events, |s| s.people.len() == 305).await;
    assert_eq!(frame.total_follows, 305);
    drop(session);
    let _ = events.count().await;
    network.idle().await;
  })
  .await
  .unwrap();
}
