use iced::{
  Center, Fill, Font, Size, color,
  widget::{checkbox, column, container, mouse_area, opaque, row, slider, space, stack, text},
};
use time::OffsetDateTime;

use super::{Element, icon, network, style::*};
use crate::{
  Message,
  model::Settings,
  reader::{Action, Edit, Panel, Reader},
};

pub fn overlay<'a>(
  main: Element<'a>,
  reader: &'a Reader,
  panel: &'a Panel,
  size: Size,
  p: Palette,
) -> Element<'a> {
  let close = Message::Read(Action::Dismiss);
  let (title, body) = match panel {
    Panel::Account => ("Account", account(reader, p)),
    Panel::About => ("About Outbox", about(p)),
    Panel::Settings(draft) => ("Relay settings", settings(reader, draft, p)),
    Panel::Person(key) => ("Profile", profile(reader, key, p)),
    Panel::Note(id) => ("Note details", note(reader, id, p)),
    Panel::Relay(url) => ("Relay details", relay(reader, url, p)),
  };
  let title = row![
    text(title).size(22).font(STRONG),
    space::horizontal(),
    p.tool(icon::X, "Close", close.clone()),
  ]
  .align_y(Center);
  let panel = container(
    column![
      title,
      rule(p.line),
      scroller(container(body).padding([4, 10]), p).id("details"),
    ]
    .spacing(14),
  )
  .max_width(520)
  .max_height(size.height - 44.0)
  .padding(22)
  .style(p.card(20.0));
  let shade = container(space::Space::new())
    .width(Fill)
    .height(Fill)
    .style(fill(color!(0x0b1634, 0.39), 0.0));
  stack![
    main,
    opaque(mouse_area(shade).on_press(close)),
    container(opaque(panel)).padding(18).center(Fill),
  ]
  .into()
}

fn identifier(value: &str, p: Palette) -> Element<'_> {
  p.button(
    row![
      text(value)
        .size(13)
        .font(Font::MONOSPACE)
        .width(Fill)
        .wrapping(text::Wrapping::Glyph),
      glyph(icon::COPY, p.accent, 17),
    ]
    .spacing(10)
    .align_y(Center),
    Message::Copy(value.into()),
    Tone::Active,
  )
  .padding(12)
  .width(Fill)
  .into()
}

fn account(reader: &Reader, p: Palette) -> Element<'_> {
  let who = &reader.feed.owner;
  let mode = if reader.remote {
    "Remote signer"
  } else {
    "Read only"
  };
  let id = if who.npub.is_empty() {
    &reader.session.source.pubkey
  } else {
    &who.npub
  };
  column![
    row![
      avatar(reader, who, 44),
      column![
        text(&who.name).font(STRONG).size(17),
        text(mode).size(14).color(p.subtle),
      ]
      .spacing(4)
    ]
    .spacing(13)
    .align_y(Center),
    identifier(id, p),
    text("Signing out closes this feed. Saved notes stay on this device.")
      .size(14)
      .color(p.subtle),
    p.button(
      text("Sign out").size(15).font(MEDIUM),
      Message::SignOut,
      Tone::Outline
    ),
  ]
  .spacing(17)
  .into()
}

fn about(p: Palette) -> Element<'static> {
  let source = "https://github.com/hzrd149/applesauce/blob/40060f5bc374c90fc6cba60fed01029f4f24b78a/apps/examples/src/examples/outbox/social-feed.tsx";
  column![
    brand(36, true, p),
    text("Outbox reads your follow list and finds where each person publishes. The same relay selection serves history and live updates.").size(15).line_height(1.45),
    text("Choose a relay to see who it covers, or a note to see where it came from. This reader loads up to 1,000 follows and the latest 250 notes.").size(15).line_height(1.45),
    p.button(text("Read the Applesauce example").size(14).font(MEDIUM),
      Message::Link(source.into()), Tone::Outline),
  ].spacing(15).into()
}

fn routes<'a>(reader: &'a Reader, urls: &'a [String], p: Palette) -> Element<'a> {
  column(urls.iter().map(|u| {
    if let Some(route) = reader.feed.relays.iter().find(|r| r.url == *u) {
      network::route_row(reader, route, p)
    } else {
      identifier(u, p)
    }
  }))
  .spacing(5)
  .into()
}

fn profile<'a>(reader: &'a Reader, key: &str, p: Palette) -> Element<'a> {
  let Some(person) = reader.person(key) else {
    return text("This profile is no longer in the feed.").into();
  };
  let selected = reader
    .feed
    .relays
    .iter()
    .filter(|r| r.authors.contains(&person.pubkey))
    .map(|r| network::route_row(reader, r, p));
  column![
    row![
      avatar(reader, person, 56),
      text(&person.name).font(STRONG).size(19)
    ]
    .spacing(12)
    .align_y(Center),
    (!person.about.is_empty()).then_some(text(&person.about).size(15).line_height(1.4)),
    identifier(&person.npub, p),
    p.button(
      text("View notes").size(14).font(MEDIUM),
      Message::Read(Action::Find(person.npub.clone())),
      Tone::Outline
    ),
    text("Selected relays").size(15).font(STRONG),
    column(selected),
    text("Published write relays").size(15).font(STRONG),
    if person.outboxes.is_empty() {
      text("No published relays. Fallbacks can provide coverage.")
        .size(14)
        .color(p.subtle)
        .into()
    } else {
      routes(reader, &person.outboxes, p)
    },
  ]
  .spacing(14)
  .into()
}

fn note<'a>(reader: &'a Reader, id: &str, p: Palette) -> Element<'a> {
  let Some(note) = reader.note(id) else {
    return text("This note left the feed.").into();
  };
  let when = i64::try_from(note.created_at)
    .ok()
    .and_then(|seconds| OffsetDateTime::from_unix_timestamp(seconds).ok())
    .map(|t| {
      format!(
        "{} {} {} at {:02}:{:02} UTC",
        t.day(),
        t.month(),
        t.year(),
        t.hour(),
        t.minute()
      )
    });
  column![
    when.map(|date| text(date).size(14).color(p.subtle)),
    text("Event ID").size(15).font(STRONG),
    identifier(&note.id, p),
    text("Delivered by").size(15).font(STRONG),
    routes(reader, &note.relays, p),
    rule(p.line),
    text(&note.content)
      .size(15)
      .line_height(1.4)
      .wrapping(text::Wrapping::WordOrGlyph),
    p.button(
      text("Copy note text").size(14).font(MEDIUM),
      Message::Copy(note.content.clone()),
      Tone::Outline
    ),
  ]
  .spacing(13)
  .into()
}

fn relay<'a>(reader: &'a Reader, url: &'a str, p: Palette) -> Element<'a> {
  let mut body = column![identifier(url, p)].spacing(14);
  let Some(route) = reader.feed.relays.iter().find(|r| r.url == url) else {
    return body
      .push(text("Outside the current selection").size(14))
      .into();
  };
  let fallback = if reader.session.settings().fallbacks.contains(&route.url) {
    " · Fallback"
  } else {
    ""
  };
  let state = format!(
    "{} · {}{fallback}",
    network::status(route),
    count_label(route.requests, "open request", "open requests")
  );
  body = body.push(text(state).size(14).color(p.subtle));
  if route.partial {
    body = body.push(text("Some history may be missing. More notes shared a timestamp than fit in one relay response.")
      .size(14).color(p.alert));
  }
  let people = reader
    .feed
    .people
    .iter()
    .filter(|person| route.authors.contains(&person.pubkey));
  body = body
    .push(
      text(format!("Following on this relay · {}", route.authors.len()))
        .size(15)
        .font(STRONG),
    )
    .extend(
      people
        .take(reader.visible)
        .map(|person| p.person(reader, person)),
    );
  if route.authors.len() > reader.visible {
    body = body.push(p.button(
      text("Show more").size(14),
      Message::Read(Action::More),
      Tone::Outline,
    ));
  }
  body.into()
}

fn settings<'a>(reader: &'a Reader, draft: &'a Settings, p: Palette) -> Element<'a> {
  let limit = |name, value: usize, max: usize, make: fn(usize) -> Edit| {
    column![
      row![
        text(name).size(15).font(MEDIUM),
        space::horizontal(),
        text(value).font(STRONG).color(p.accent)
      ],
      slider(1..=max as u32, value as u32, move |n| Message::Read(
        Action::Change(make(n as usize))
      )),
    ]
    .spacing(7)
  };
  let allowed = &reader.session.source.allowed;
  let choices = allowed.iter().map(|url| {
    checkbox(draft.fallbacks.contains(url))
      .label(network::name(url))
      .text_size(14)
      .size(18)
      .on_toggle(move |_| Message::Read(Action::Change(Edit::Fallback(url.clone()))))
      .into()
  });
  column![
    text("More relays can improve coverage but open more connections.")
      .size(14)
      .color(p.subtle),
    limit(
      "Connection limit",
      draft.max_connections,
      allowed.len(),
      Edit::Limit
    ),
    limit(
      "Relays per person",
      draft.max_per_author,
      4,
      Edit::PerAuthor
    ),
    text("Fallback relays").size(16).font(STRONG),
    text("Use these when someone has no available write relay.")
      .size(14)
      .color(p.subtle),
    column(choices).spacing(10),
    p.button(
      text("Apply settings").font(MEDIUM).size(15),
      Message::Read(Action::Change(Edit::Apply)),
      Tone::Primary
    )
    .padding([12, 16]),
  ]
  .spacing(16)
  .into()
}
