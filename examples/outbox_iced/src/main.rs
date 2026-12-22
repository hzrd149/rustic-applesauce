//! Run with cargo run --locked --manifest-path examples/outbox_iced/Cargo.toml.

// Compile the browser example's outbox algorithm directly. No HTTP adapter,
// JavaScript runtime or external browser is involved in loading the feed.
#[path = "../../outbox_feed"]
mod shared {
  pub mod avatars;
  pub mod feed;
  #[cfg(test)]
  pub mod fixture;
  pub mod model;
  #[cfg(test)]
  pub mod sample;
}

mod login;
mod portraits;
mod reader;
mod session;
mod signer;
mod storage;
mod view;

#[cfg(test)]
mod tests;

use std::{env, sync::Arc, time::Duration};

use iced::{
  Size, Subscription, Task, Theme, clipboard, event, keyboard, widget::operation, window,
};
use login::Login;
use reader::{Action, Page, Reader};
use shared::{feed, model};
#[cfg(test)]
use shared::{fixture, sample};
use storage::Storage;

fn main() -> Result<(), Box<dyn std::error::Error>> {
  Options::parse(env::args().skip(1))
    .map_err(Into::into)
    .and_then(launch)
}

fn launch(options: Options) -> Result<(), Box<dyn std::error::Error>> {
  let visible = !options.check;
  iced::application(
    move || App::boot(options.clone(), Storage::local()),
    App::update,
    view::view,
  )
  .title("Outbox")
  .default_font(view::BODY)
  .window(window::Settings {
    visible,
    size: Size::new(1180.0, 820.0),
    min_size: Some(Size::new(480.0, 480.0)),
    ..Default::default()
  })
  .centered()
  .theme(App::theme)
  .subscription(App::subscription)
  .run()
  .map_err(Into::into)
}

#[derive(Clone, Default)]
struct Options {
  npub: Option<String>,
  extra: Vec<String>,
  check: bool,
}

impl Options {
  fn parse(mut args: impl Iterator<Item = String>) -> Result<Self, &'static str> {
    let mut options = Self::default();
    while let Some(arg) = args.next() {
      match arg.as_str() {
        "--pubkey" => options.npub = Some(args.next().ok_or("Expected an npub")?),
        "--relay" => options
          .extra
          .push(args.next().ok_or("Expected a relay URL")?),
        "--check" => options.check = true,
        _ => return Err("Usage: outbox-iced [--pubkey NPUB] [--relay WSS_URL] [--check]"),
      }
    }
    if options.check && options.npub.is_some() {
      return Err("--check only opens the signed-out window");
    }
    model::public_relays(options.extra.clone())?;
    Ok(options)
  }
}

struct App {
  login: Login,
  reader: Option<Reader>,
  generation: u64,
  extra: Vec<String>,
  storage: Storage,
  dark: bool,
  notice: Option<&'static str>,
  notice_id: u64,
}

// Messages may contain a private pairing link. Keep them out of debug logs.
#[derive(Clone)]
enum Message {
  Npub(String),
  Open,
  Bunker(String),
  Pair(bool),
  Pairing(u64, Option<String>),
  Signed(u64, Result<String, String>),
  Snapshot(u64, Arc<model::Snapshot>),
  LoadPortrait(u64, String),
  Portrait(u64, String, Option<iced::widget::image::Handle>),
  Read(Action),
  Retry,
  SignOut,
  Theme,
  Search,
  Escape,
  Tab(bool),
  Copy(String),
  Link(String),
  Notify(&'static str),
  Hide(u64),
  Clock,
}

impl App {
  fn boot(options: Options, storage: Storage) -> (Self, Task<Message>) {
    let mut app = Self {
      dark: storage.load("dark.json"),
      storage,
      extra: options.extra,
      login: Login::default(),
      reader: None,
      generation: 0,
      notice: None,
      notice_id: 0,
    };
    if let Some(npub) = options.npub {
      app.open(&npub, false);
    }
    let task = if options.check {
      // Smoke-test native window creation without showing UI or contacting a relay.
      window::oldest().and_then(window::size).then(|size| {
        assert!(size.width > 0.0 && size.height > 0.0);
        iced::exit()
      })
    } else {
      Task::none()
    };
    (app, task)
  }

  fn open(&mut self, npub: &str, remote: bool) {
    match model::read_only_key(npub) {
      Ok(key) => {
        let relays = model::public_relays(self.extra.clone()).expect("validated --relay options");
        let source = model::Source::public(key, &relays);
        self.generation += 1;
        self.login = Login::default();
        self.reader = Some(Reader::new(self.generation, source, remote, &self.storage));
      }
      Err(error) => self.login.fail(error.into()),
    }
  }

  fn theme(&self) -> Theme {
    if self.dark { Theme::Dark } else { Theme::Light }
  }

  fn subscription(&self) -> Subscription<Message> {
    let keys = event::listen_with(shortcut);
    match &self.reader {
      Some(reader) => Subscription::batch([
        keys,
        reader.session.subscription(),
        iced::time::every(Duration::from_secs(30)).map(|_| Message::Clock),
      ]),
      None => keys,
    }
  }

  fn notify(&mut self, message: &'static str) -> Task<Message> {
    self.notice = Some(message);
    self.notice_id += 1;
    let id = self.notice_id;
    Task::perform(
      async { tokio::time::sleep(Duration::from_secs(2)).await },
      move |_| Message::Hide(id),
    )
  }

  fn update(&mut self, message: Message) -> Task<Message> {
    match message {
      Message::Npub(value) => {
        self.login.npub = value;
        self.login.error = None;
      }
      Message::Open => self.open(&self.login.npub.clone(), false),
      Message::Bunker(value) => self.login.bunker = value,
      Message::Pair(pasted) => {
        self.generation += 1;
        return self.login.start(self.generation, pasted);
      }
      // A completion can already be in Iced's event queue when a task is aborted.
      Message::Pairing(id, Some(link)) if id == self.generation && self.login.waiting() => {
        self.login.show_pairing(link);
      }
      Message::Signed(id, result) if id == self.generation && self.login.waiting() => {
        match result {
          Ok(npub) => self.open(&npub, true),
          Err(message) => self.login.fail(message),
        }
      }
      Message::Snapshot(id, frame) => {
        if let Some(reader) = &mut self.reader
          && id == reader.session.id
        {
          reader.receive(frame);
        }
      }
      Message::LoadPortrait(id, url) => {
        if let Some(reader) = &mut self.reader
          && reader.session.id == id
        {
          return reader.portraits.request(id, url);
        }
      }
      Message::Portrait(id, url, image) => {
        if let Some(reader) = &mut self.reader
          && reader.session.id == id
        {
          reader.portraits.finish(url, image);
        }
      }
      Message::Read(action) => {
        if let Some(reader) = &mut self.reader {
          return reader.update(action, &self.storage);
        }
      }
      Message::Retry => {
        if let Some(reader) = &mut self.reader {
          self.generation += 1;
          reader.restart(self.generation);
        }
      }
      Message::Escape if self.reader.is_some() => {
        return self.update(Message::Read(Action::Escape));
      }
      Message::Escape | Message::SignOut => {
        self.generation += 1;
        self.login = Login::default();
        self.notice = None;
        self.reader = None;
      }
      Message::Theme => {
        self.dark = !self.dark;
        if self.storage.save("dark.json", &self.dark).is_err() {
          return self.notify("Changes will only last for this session.");
        }
      }
      Message::Search => {
        if let Some(reader) = &mut self.reader {
          reader.panel = None;
          if reader.page == Page::Relays {
            reader.page = Page::Feed;
          }
          return operation::focus("query");
        }
      }
      Message::Tab(true) => return operation::focus_previous(),
      Message::Tab(false) => return operation::focus_next(),
      Message::Copy(value) => return Task::batch([clipboard::write(value), self.notify("Copied")]),
      Message::Link(link) => {
        if link.starts_with('#') {
          return self.update(Message::Read(Action::Find(link)));
        }
        return webbrowser::open(&link)
          .err()
          .map_or_else(Task::none, |_| self.notify("Could not open this link."));
      }
      Message::Notify(message) => return self.notify(message),
      Message::Hide(id) if id == self.notice_id => self.notice = None,
      Message::Clock => {
        if let Some(reader) = &mut self.reader {
          reader.portraits.expire();
        }
      }
      Message::Hide(_) | Message::Pairing(..) | Message::Signed(..) => {}
    }
    Task::none()
  }
}

fn shortcut(event: iced::Event, status: event::Status, _: window::Id) -> Option<Message> {
  use keyboard::{Event::KeyPressed, Key, key::Named};

  let iced::Event::Keyboard(KeyPressed { key, modifiers, .. }) = event else {
    return None;
  };
  match key.as_ref() {
    Key::Named(Named::Escape) => Some(Message::Escape),
    Key::Named(Named::Tab) => Some(Message::Tab(modifiers.shift())),
    Key::Character("f") if modifiers.command() => Some(Message::Search),
    Key::Character("/") if status == event::Status::Ignored => Some(Message::Search),
    _ => None,
  }
}
