use std::sync::LazyLock;

use iced::{
  Center, Fill, Size,
  widget::{column, container, rich_text, row, space, span, text},
};
use regex::Regex;
use rustic_applesauce::helpers::unix_now;

use super::{Element, icon, network, style::*};
use crate::{
  Message,
  model::{Note, Person},
  reader::{Action, Filter, Page, Panel, Reader},
};

static LINKS: LazyLock<Regex> = LazyLock::new(|| {
  Regex::new(
    r"https?://\S+|#[\p{Letter}\p{Number}_]+|nostr:(?:nevent|note|nprofile|npub|naddr)1[a-z0-9]+",
  )
  .expect("valid note link pattern")
});

fn relative(timestamp: u64) -> String {
  match unix_now().saturating_sub(timestamp) {
    0..60 => "now".into(),
    seconds @ 60..3600 => format!("{}m", seconds / 60),
    seconds @ 3600..86400 => format!("{}h", seconds / 3600),
    seconds => format!("{}d", seconds / 86400),
  }
}

fn body(content: &str, p: Palette) -> Element<'_> {
  let mut parts = Vec::new();
  let mut cursor = 0;
  for reference in LINKS.find_iter(content) {
    parts.push(span(&content[cursor..reference.start()]));
    let link = reference.as_str();
    if let Some(key) = link.strip_prefix("nostr:") {
      parts.push(
        span(short_key(key))
          .color(p.subtle)
          .font(iced::Font::MONOSPACE)
          .size(14),
      );
    } else {
      parts.push(span(short(link, 68)).color(p.accent).link(link.to_owned()));
    }
    cursor = reference.end();
  }
  parts.push(span(&content[cursor..]));
  rich_text(parts)
    .size(16)
    .color(p.ink)
    .line_height(1.48)
    .wrapping(text::Wrapping::WordOrGlyph)
    .on_link_click(Message::Link)
    .into()
}

fn card<'a>(
  reader: &'a Reader,
  note: &'a Note,
  author: &'a Person,
  p: Palette,
  compact: bool,
) -> Element<'a> {
  let details = Message::Read(Action::Show(Panel::Note(note.id.clone())));
  let saved = reader.is_saved(&note.id);
  let reply = row![
    glyph(icon::REPLY, p.subtle, 14),
    text("Reply").size(12).color(p.subtle),
  ]
  .spacing(4)
  .align_y(Center);
  let byline = row![
    p.person(reader, author),
    space::horizontal(),
    (note.reply && !compact).then_some(reply),
    text(relative(note.created_at)).size(13).color(p.subtle),
    p.tool(icon::MORE, "Note details", details.clone()),
  ]
  .spacing(9)
  .align_y(Center);
  let limit = if compact { 1 } else { 2 };
  let mut sources = row![glyph(icon::RADIO, p.subtle, 15)]
    .align_y(Center)
    .spacing(6);
  for url in note.relays.iter().take(limit) {
    let source = row![
      container(space::Space::new())
        .width(7)
        .height(7)
        .style(fill(network::tint(reader, url), 4.0)),
      text(short(network::name(url), 22)).size(12).font(MEDIUM),
    ]
    .spacing(6)
    .align_y(Center);
    sources = sources.push(
      p.button(
        source,
        Message::Read(Action::Show(Panel::Relay(url.clone()))),
        Tone::Minimal,
      )
      .padding([5, 6]),
    );
  }
  if note.relays.len() > limit {
    sources = sources.push(
      p.button(
        text(format!("+{}", note.relays.len() - limit)).size(12),
        details,
        Tone::Active,
      )
      .padding([5, 7]),
    );
  }
  let save = Message::Read(Action::Save(note.id.clone()));
  let bookmark = if saved {
    p.button(glyph(icon::BOOKMARK, p.accent, 18), save, Tone::Active)
      .padding(7)
      .into()
  } else {
    p.tool(icon::BOOKMARK, "Save note", save)
  };
  let footer = row![
    sources,
    space::horizontal(),
    p.tool(icon::COPY, "Copy note ID", Message::Copy(note.id.clone())),
    bookmark,
  ]
  .align_y(Center)
  .spacing(7);
  container(column![byline, body(&note.content, p), footer].spacing(13))
    .padding([16, 20])
    .style(p.card(17.0))
    .width(Fill)
    .into()
}

fn controls(reader: &Reader, p: Palette) -> Element<'static> {
  let mut filters = row![].spacing(4);
  for (filter, name) in [
    (Filter::All, "All notes"),
    (Filter::Originals, "Originals"),
    (Filter::Replies, "Replies"),
    (Filter::Media, "Media"),
  ] {
    let tone = if reader.filter == filter {
      Tone::Active
    } else {
      Tone::Minimal
    };
    filters = filters.push(
      p.button(
        text(name).font(MEDIUM).size(13),
        Message::Read(Action::Filter(filter)),
        tone,
      )
      .padding([8, 13]),
    );
  }
  container(filters).style(p.card(13.0)).padding(4).into()
}

fn heading(reader: &Reader, p: Palette) -> Element<'static> {
  let title = match reader.page {
    Page::Feed => "Following",
    Page::People => "People",
    Page::Saved => "Saved",
    Page::Relays => "Relay network",
  };
  let mut heading = row![
    text(title).size(29).font(STRONG).color(p.ink),
    space::horizontal()
  ]
  .align_y(Center);
  if reader.page == Page::Feed && !reader.feed.people.is_empty() {
    let (label, icon, tone, color) = if reader.session.settings().live {
      ("Live", icon::PAUSE, Tone::Running, p.success)
    } else {
      ("Paused", icon::PLAY, Tone::Outline, p.accent)
    };
    let state = row![
      container(space::Space::new())
        .width(7)
        .height(7)
        .style(fill(color, 4.0)),
      text(label).font(MEDIUM).size(13),
      glyph(icon, color, 14),
    ]
    .spacing(7)
    .align_y(Center);
    heading = heading.push(p.button(state, Message::Read(Action::ToggleLive), tone));
  }
  heading.into()
}

fn feedback(reader: &Reader, p: Palette) -> Option<Element<'_>> {
  let feed = &reader.feed;
  if let Some(error) = &feed.error {
    let message = row![
      text(error).size(14).color(p.alert),
      space::horizontal(),
      p.button(
        text("Retry").size(14).font(MEDIUM),
        Message::Retry,
        Tone::Outline
      )
    ]
    .spacing(9)
    .align_y(Center);
    return Some(container(message).padding(14).style(p.card(12.0)).into());
  }
  let mut status = Vec::new();
  if feed.loading {
    status.push("Looking up follows and write relays…".to_string());
  } else if feed.total_follows > feed.people.len() {
    status.push(format!(
      "Showing the first {} of {} follows.",
      feed.people.len(),
      feed.total_follows
    ));
  }
  if feed.failed_lookups > 0 {
    status.push(format!(
      "Some profiles could not load ({}). Using fallback relays where available.",
      feed.failed_lookups
    ));
  }
  (!status.is_empty()).then(|| text(status.join(" ")).color(p.subtle).size(13).into())
}

pub fn timeline(reader: &Reader, size: Size, p: Palette) -> Element<'_> {
  let compact = size.width < 945.0;
  let mut list = column![heading(reader, p)].spacing(15).width(Fill);
  if compact {
    list = list.push(super::query(reader, p));
  }
  if reader.page != Page::People {
    list = list.push(controls(reader, p));
  }
  if reader.page != Page::Saved {
    list = list.push(feedback(reader, p));
  }
  let count;
  if reader.page == Page::People {
    let people = reader.people().collect::<Vec<_>>();
    count = people.len();
    for person in people.into_iter().take(reader.visible) {
      let row = row![
        p.person(reader, person),
        space::horizontal(),
        text(format!("{} outboxes", person.outboxes.len()))
          .size(13)
          .color(p.subtle),
      ]
      .align_y(Center);
      list = list.push(container(row).padding(14).width(Fill).style(p.card(14.0)));
    }
  } else {
    let (notes, incoming) = reader.notes();
    count = notes.len() + incoming;
    if incoming > 0 {
      let label = if incoming == 1 {
        "1 new note".into()
      } else {
        format!("{incoming} new notes")
      };
      let item = row![
        glyph(icon::UP, p.accent, 15),
        text(label).size(14).font(MEDIUM)
      ]
      .align_y(Center)
      .spacing(6);
      list = list
        .push(container(p.button(item, Message::Read(Action::New), Tone::Active)).center_x(Fill));
    }
    for (note, author) in notes.into_iter().take(reader.visible) {
      list = list.push(card(reader, note, author, p, size.width < 580.0));
    }
  }
  if count == 0
    && (reader.page == Page::Saved || (!reader.feed.loading && reader.feed.error.is_none()))
  {
    let empty = if !reader.query.is_empty() || reader.filter != Filter::All {
      "No matches. Try another filter."
    } else if reader.page == Page::Saved {
      "Bookmark a note to read it here."
    } else if reader.page == Page::People {
      "This profile follows no one."
    } else {
      "No notes yet. Try changing the relay selection."
    };
    list = list.push(
      container(text(empty).size(15).color(p.subtle))
        .center_x(Fill)
        .padding(28)
        .style(p.card(16.0)),
    );
  }
  if count > reader.visible {
    list = list.push(
      container(p.button(
        text("Show more").size(14).font(MEDIUM),
        Message::Read(Action::More),
        Tone::Outline,
      ))
      .center_x(Fill),
    );
  } else if reader.page == Page::Feed && !reader.feed.people.is_empty() && !reader.feed.loading {
    let more: Element = if reader.feed.notes.len() >= 250 {
      text("Latest 250 notes").size(13).color(p.subtle).into()
    } else if reader.session.settings().days >= 7 {
      text("Last 7 days").size(13).color(p.subtle).into()
    } else {
      p.button(
        row![
          text("Load older notes").font(MEDIUM).size(14),
          glyph(icon::DOWN, p.accent, 14)
        ]
        .align_y(Center)
        .spacing(6),
        Message::Read(Action::Older),
        Tone::Outline,
      )
      .into()
    };
    list = list.push(container(more).center_x(Fill));
  }
  list.into()
}
