//! Timeline state and reader interactions. Network changes go through Session.

use std::{
  collections::HashMap,
  sync::{Arc, LazyLock},
};

use iced::{Task, widget::operation};
use regex::Regex;

use crate::{
  Message,
  model::{Note, Person, Settings, Snapshot, Source},
  portraits::Portraits,
  session::Session,
  storage::{Bookmark, Storage},
};

const PAGE_SIZE: usize = 24;
const MAX_SAVED: usize = 100;
static MEDIA: LazyLock<Regex> = LazyLock::new(|| {
  Regex::new(r"(?i)https://\S+\.(png|jpe?g|gif|webp|avif)\b").expect("valid image pattern")
});

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Page {
  Feed,
  People,
  Saved,
  Relays,
}

impl Page {
  pub fn title(self) -> &'static str {
    match self {
      Self::Feed => "Following",
      Self::People => "People",
      Self::Saved => "Saved",
      Self::Relays => "Relay network",
    }
  }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Filter {
  All,
  Originals,
  Replies,
  Media,
}

impl Filter {
  fn accepts(self, note: &Note) -> bool {
    match self {
      Self::All => true,
      Self::Originals => !note.reply,
      Self::Replies => note.reply,
      Self::Media => MEDIA.is_match(&note.content),
    }
  }
}

#[derive(Clone)]
pub enum Panel {
  Account,
  About,
  Settings(Settings),
  Person(String),
  Note(String),
  Relay(String),
}

#[derive(Clone)]
pub enum Action {
  Navigate(Page),
  Filter(Filter),
  Search(String),
  Find(String),
  Show(Panel),
  Dismiss,
  Escape,
  ToggleLive,
  Change(Edit),
  More,
  Older,
  New,
  Save(String),
}

#[derive(Clone)]
pub enum Edit {
  Limit(usize),
  PerAuthor(usize),
  Fallback(String),
  Apply,
}

pub struct Reader {
  pub session: Session,
  pub remote: bool,
  pub portraits: Portraits,
  pub feed: Arc<Snapshot>,
  pub page: Page,
  pub filter: Filter,
  pub query: String,
  pub panel: Option<Panel>,
  pub visible: usize,
  pub saved: Vec<Bookmark>,
  saved_file: String,
  read_through: u64,
}

impl Reader {
  pub fn new(id: u64, source: Source, remote: bool, storage: &Storage) -> Self {
    // The shared npub decoder yields a hex public key, never a path from text input.
    let saved_file = format!("saved-{}.json", source.pubkey);
    let mut saved: Vec<Bookmark> = storage.load(&saved_file);
    saved.truncate(MAX_SAVED);
    Self {
      session: Session::new(id, source),
      remote,
      portraits: Portraits::default(),
      feed: Arc::new(Snapshot {
        loading: true,
        ..Snapshot::default()
      }),
      page: Page::Feed,
      filter: Filter::All,
      query: String::new(),
      panel: None,
      visible: PAGE_SIZE,
      saved,
      saved_file,
      read_through: 0,
    }
  }

  pub fn receive(&mut self, frame: Arc<Snapshot>) {
    self.feed = frame;
    if self.read_through == 0 && !self.feed.loading {
      self.mark_read();
    }
  }

  pub fn restart(&mut self, id: u64) {
    self.session.id = id;
    self.portraits = Portraits::default();
    self.read_through = 0;
    self.panel = None;
    self.feed = Arc::new(Snapshot {
      loading: true,
      ..Snapshot::default()
    });
  }

  fn mark_read(&mut self) {
    self.read_through = self.feed.notes.first().map_or(0, |note| note.created_at);
  }

  pub fn person(&self, key: &str) -> Option<&Person> {
    self
      .feed
      .people
      .iter()
      .find(|p| p.pubkey == key)
      .or_else(|| {
        self
          .saved
          .iter()
          .map(|b| &b.author)
          .find(|p| p.pubkey == key)
      })
  }

  pub fn note(&self, id: &str) -> Option<&Note> {
    self
      .feed
      .notes
      .iter()
      .chain(self.saved.iter().map(|b| &b.note))
      .find(|n| n.id == id)
  }

  pub fn is_saved(&self, id: &str) -> bool {
    self.saved.iter().any(|b| b.note.id == id)
  }

  fn toggle_saved(&mut self, id: &str, storage: &Storage) -> &'static str {
    let message = if let Some(index) = self.saved.iter().position(|b| b.note.id == id) {
      self.saved.remove(index);
      "Removed from saved"
    } else {
      if self.saved.len() >= MAX_SAVED {
        return "Remove a saved note to make room.";
      }
      let Some(item) = self.note(id).and_then(|note| {
        self.person(&note.pubkey).map(|p| Bookmark {
          note: note.clone(),
          author: p.clone(),
        })
      }) else {
        return "This note left the feed.";
      };
      self.saved.push(item);
      "Note saved"
    };
    if storage.save(&self.saved_file, &self.saved).is_err() {
      return "Changes will only last for this session.";
    }
    message
  }

  pub fn people(&self) -> impl Iterator<Item = &Person> {
    let term = self.query.trim().to_lowercase();
    self
      .feed
      .people
      .iter()
      .filter(move |p| matches_person(p, &term))
  }

  pub fn notes(&self) -> (Vec<(&Note, &Person)>, usize) {
    let term = self.query.trim().to_lowercase();
    let matches = |note: &Note, person: &Person| {
      self.filter.accepts(note)
        && (matches_person(person, &term) || note.content.to_lowercase().contains(&term))
    };
    if self.page == Page::Saved {
      let items = self
        .saved
        .iter()
        .rev()
        .filter(|b| matches(&b.note, &b.author))
        .map(|b| (&b.note, &b.author))
        .collect();
      return (items, 0);
    }
    let people: HashMap<_, _> = self.feed.people.iter().map(|p| (&p.pubkey, p)).collect();
    let mut incoming = 0;
    let mut items = Vec::new();
    for note in &self.feed.notes {
      if let Some(&author) = people.get(&note.pubkey)
        && matches(note, author)
      {
        // Keep the visible timeline in place until the reader asks for new arrivals.
        if self.read_through > 0 && note.created_at > self.read_through {
          incoming += 1;
        } else {
          items.push((note, author));
        }
      }
    }
    (items, incoming)
  }

  fn configure(&self, next: Settings) -> Task<Message> {
    match self.session.configure(next) {
      Ok(()) => Task::none(),
      Err(message) => Task::done(Message::Notify(message)),
    }
  }

  pub fn update(&mut self, action: Action, storage: &Storage) -> Task<Message> {
    let mut settings = self.session.settings();
    match action {
      Action::Navigate(page) => {
        self.page = page;
        self.filter = Filter::All;
        self.query.clear();
        self.panel = None;
      }
      Action::Filter(filter) => self.filter = filter,
      Action::Search(query) => {
        if self.page == Page::Relays {
          self.page = Page::Feed;
        }
        self.query = query;
      }
      Action::Find(query) => {
        self.page = Page::Feed;
        self.filter = Filter::All;
        self.panel = None;
        self.query = query;
      }
      Action::Escape if self.panel.is_none() => self.query.clear(),
      Action::Dismiss | Action::Escape => {
        self.panel = None;
        return Task::none();
      }
      Action::Show(panel) => {
        self.panel = Some(panel);
        return operation::snap_to("details", operation::RelativeOffset::START);
      }
      Action::More => {
        self.visible += PAGE_SIZE;
        return Task::none();
      }
      Action::Older => {
        settings.days = (settings.days + 1).min(7);
        return self.configure(settings);
      }
      Action::ToggleLive => {
        settings.live = !settings.live;
        return self.configure(settings);
      }
      Action::Save(id) => return Task::done(Message::Notify(self.toggle_saved(&id, storage))),
      Action::New => {}
      Action::Change(change) => {
        if let Some(Panel::Settings(draft)) = &mut self.panel {
          match change {
            Edit::Limit(max) => draft.max_connections = max,
            Edit::PerAuthor(max) => draft.max_per_author = max,
            Edit::Fallback(url) => {
              if draft.fallbacks.contains(&url) {
                draft.fallbacks.retain(|candidate| candidate != &url);
              } else {
                draft.fallbacks.push(url);
              }
            }
            Edit::Apply => {
              let next = draft.clone();
              self.panel = None;
              return self.configure(next);
            }
          }
        }
        return Task::none();
      }
    }
    self.visible = PAGE_SIZE;
    self.mark_read();
    operation::snap_to("timeline", operation::RelativeOffset::START)
  }
}

fn matches_person(person: &Person, term: &str) -> bool {
  term.is_empty()
    || person.name.to_lowercase().contains(term)
    || person.npub.contains(term)
    || person.pubkey.contains(term)
}
