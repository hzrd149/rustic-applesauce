//! Relay badges, delivery counts and a small interactive map of the busiest outboxes.

use std::{collections::HashSet, f32::consts::TAU, fmt::Write};

use iced::{
  Center, Color, Fill, Padding, color,
  widget::{Stack, column, container, row, space, svg, text},
};

use super::{Element, icon, style::*};
use crate::{
  Message,
  model::Route,
  reader::{Action, Page, Panel, Reader},
};

pub fn name(url: &str) -> &str {
  url
    .split_once("://")
    .map_or(url, |(_, host)| host)
    .trim_end_matches('/')
}

pub fn tint(reader: &Reader, url: &str) -> Color {
  const HUES: [Color; 12] = [
    color!(0x536fee),
    color!(0x00a385),
    color!(0xd78b31),
    color!(0x9963d8),
    color!(0xee668e),
    color!(0x358ebf),
    color!(0xb4608a),
    color!(0x7d9b40),
    color!(0xde6d43),
    color!(0x7063d0),
    color!(0x3e9a9e),
    color!(0x4775ac),
  ];
  let index = reader
    .session
    .source
    .allowed
    .iter()
    .position(|u| u == url)
    .unwrap_or_default();
  HUES[index % HUES.len()]
}

pub fn status(route: &Route) -> &'static str {
  if route.unhealthy {
    "Unavailable"
  } else if route.connected {
    "Connected"
  } else {
    "Idle"
  }
}

pub fn route_row<'a>(reader: &Reader, route: &'a Route, p: Palette) -> Element<'a> {
  let tint = tint(reader, &route.url);
  let indicator = if route.unhealthy {
    p.alert
  } else if route.connected {
    color!(0x12b988)
  } else {
    p.subtle
  };
  p.button(
    row![
      container(glyph(icon::RADIO, tint, 18))
        .center(32)
        .style(fill(tint.scale_alpha(0.13), 9.0)),
      text(short(name(&route.url), 24))
        .size(14)
        .font(MEDIUM)
        .color(p.ink),
      space::horizontal(),
      text(route.authors.len()).size(13).color(p.subtle),
      container(space::Space::new())
        .width(7)
        .height(7)
        .style(fill(indicator, 4.0)),
      glyph(icon::RIGHT, p.subtle, 14),
    ]
    .spacing(9)
    .align_y(Center),
    Message::Read(Action::Show(Panel::Relay(route.url.clone()))),
    Tone::Choice,
  )
  .padding([5, 4])
  .width(Fill)
  .into()
}

fn place<'a>(body: impl Into<Element<'a>>, x: f32, y: f32, side: f32) -> Element<'a> {
  container(body)
    .padding(Padding::ZERO.left(x - side / 2.0).top(y - side / 2.0))
    .into()
}

fn diagram<'a>(reader: &'a Reader, routes: &[&Route], p: Palette) -> Element<'a> {
  let mut edges = String::from(r#"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 300 188">"#);
  let mut nodes = Vec::new();
  let selected = routes
    .iter()
    .copied()
    .filter(|r| !r.authors.is_empty())
    .take(6)
    .collect::<Vec<_>>();
  let mut shown = HashSet::new();
  for (index, route) in selected.iter().enumerate() {
    let angle = TAU * index as f32 / selected.len() as f32;
    let x = 150.0 + angle.cos() * 82.0;
    let y = 94.0 + angle.sin() * 51.0;
    let tint = tint(reader, &route.url);
    let [r, g, b, _] = tint.into_rgba8();
    let _ = write!(
      edges,
      r##"<g stroke="rgb({r},{g},{b})" stroke-width="1.5" opacity=".55"><path d="M150 94 L{x} {y}"/>"##
    );
    let node = container(glyph(icon::RADIO, Color::WHITE, 18))
      .center(30)
      .style(fill(tint, 15.0));
    let button = p
      .button(
        node,
        Message::Read(Action::Show(Panel::Relay(route.url.clone()))),
        Tone::Choice,
      )
      .padding(0);
    nodes.push(place(button, x, y, 30.0));
    for (slot, key) in route
      .authors
      .iter()
      .filter(|k| shown.insert(*k))
      .take(2)
      .enumerate()
    {
      if let Some(person) = reader.person(key) {
        let spoke = angle + (slot as f32 - 0.5) * 0.37;
        let px = 150.0 + spoke.cos() * 132.0;
        let py = 94.0 + spoke.sin() * 81.0;
        let _ = write!(
          edges,
          r#"<path d="M{x} {y} L{px} {py}" stroke-dasharray="3 3"/>"#
        );
        let face = p
          .button(
            avatar(reader, person, 24),
            Message::Read(Action::Show(Panel::Person(person.pubkey.clone()))),
            Tone::Choice,
          )
          .padding(0);
        nodes.push(place(face, px, py, 24.0));
      }
    }
    edges.push_str("</g>");
  }
  edges.push_str("</svg>");
  let center = container(brand(28, false, p))
    .center(48)
    .style(p.card(24.0));
  let background = svg(svg::Handle::from_memory(edges.into_bytes()))
    .width(300)
    .height(188);
  container(
    Stack::new()
      .push(background)
      .extend(nodes)
      .push(place(center, 150.0, 94.0, 48.0)),
  )
  .center_x(Fill)
  .into()
}

fn metric(value: String, label: &'static str, p: Palette) -> Element<'static> {
  container(
    column![
      text(value).size(17).font(STRONG).color(p.ink),
      text(label).size(12).color(p.subtle),
    ]
    .align_x(Center)
    .spacing(3),
  )
  .center_x(Fill)
  .into()
}

pub fn network(reader: &Reader, p: Palette, full: bool) -> Element<'_> {
  let feed = &reader.feed;
  let mut routes = feed.relays.iter().collect::<Vec<_>>();
  routes.sort_by_key(|r| std::cmp::Reverse(r.authors.len()));
  let connected = routes.iter().filter(|r| r.connected).count();
  let requests: usize = routes.iter().map(|r| r.requests).sum();
  let covered = routes
    .iter()
    .flat_map(|r| &r.authors)
    .collect::<HashSet<_>>()
    .len();
  let settings = Action::Show(Panel::Settings(reader.session.settings()));
  let title = row![
    text(Page::Relays.title()).size(18).font(STRONG),
    space::horizontal(),
    p.tool(
      icon::INFO,
      "About Outbox",
      Message::Read(Action::Show(Panel::About))
    ),
    p.tool(icon::SETTINGS, "Relay settings", Message::Read(settings)),
  ]
  .align_y(Center);
  let summary = row![
    metric(connected.to_string(), "Connected", p),
    metric(requests.to_string(), "Requests", p),
    metric(format!("{covered}/{}", feed.people.len()), "Covered", p),
  ]
  .spacing(5);
  let mut list = column![title, diagram(reader, &routes, p), summary, rule(p.line)].spacing(13);
  let count = if full { routes.len() } else { 5 };
  let rows = column(
    routes
      .iter()
      .take(count)
      .map(|route| route_row(reader, route, p)),
  )
  .spacing(3);
  list = list.push(rows);
  if count < routes.len() {
    list = list.push(
      p.button(
        container(
          row![
            text(format!("View all {} relays", routes.len()))
              .font(MEDIUM)
              .size(13),
            glyph(icon::ARROW, p.accent, 15)
          ]
          .align_y(Center)
          .spacing(7),
        )
        .center_x(Fill),
        Message::Read(Action::Navigate(Page::Relays)),
        Tone::Active,
      )
      .padding(10)
      .width(Fill),
    );
  }
  container(list)
    .style(p.card(18.0))
    .padding(18)
    .width(Fill)
    .into()
}

pub fn following(reader: &Reader, p: Palette) -> Element<'_> {
  let title = row![
    text("Following").size(17).font(STRONG),
    text(reader.feed.people.len()).size(13).color(p.subtle),
    space::horizontal(),
    p.button(
      text("View all").size(13).font(MEDIUM),
      Message::Read(Action::Navigate(Page::People)),
      Tone::Active
    )
    .padding([7, 9]),
  ]
  .align_y(Center)
  .spacing(8);
  let people = reader
    .feed
    .people
    .iter()
    .take(3)
    .map(|person| p.person(reader, person));
  container(column![title].extend(people).spacing(11))
    .style(p.card(18.0))
    .padding(18)
    .width(Fill)
    .into()
}
