mod details;
mod icon;
mod login;
mod network;
mod style;
mod timeline;

use iced::{
  Center, Fill, Size,
  widget::{column, container, responsive, row, space, stack, text, text_input},
};

use crate::{
  App, Message,
  reader::{Action, Page, Panel, Reader},
};
pub use style::BODY;
use style::*;

type Element<'a> = iced::Element<'a, Message>;

pub fn view(app: &App) -> Element<'_> {
  responsive(move |size| screen(app, size)).into()
}

fn screen(app: &App, size: Size) -> Element<'_> {
  let p = Palette::new(app.dark);
  let page = if let Some(reader) = &app.reader {
    let main: Element = if reader.page == Page::Relays {
      let full = container(network::network(reader, p, true)).max_width(660);
      scroller(container(full).center_x(Fill).padding(24), p)
        .height(Fill)
        .id("timeline")
        .into()
    } else {
      let feed = scroller(
        container(timeline::timeline(reader, size, p)).padding([21, 16]),
        p,
      )
      .width(Fill)
      .height(Fill)
      .id("timeline");
      let mut panes = row![feed].spacing(0);
      if size.width >= 945.0 {
        let sidebar = column![
          network::network(reader, p, false),
          network::following(reader, p)
        ]
        .spacing(17)
        .padding([21, 16]);
        panes = panes.push(scroller(sidebar, p).height(Fill).width(385));
      }
      container(container(panes).max_width(1140))
        .center_x(Fill)
        .height(Fill)
        .into()
    };
    let layout = column![header(reader, size, app.dark, p), main].into();
    if let Some(panel) = &reader.panel {
      details::overlay(layout, reader, panel, size, p)
    } else {
      layout
    }
  } else {
    login::view(&app.login, size, p)
  };
  let base = container(page)
    .style(fill(p.canvas, 0.0))
    .width(Fill)
    .height(Fill);
  if let Some(message) = app.notice {
    let notice = container(text(message).size(14).color(p.surface))
      .padding([11, 18])
      .style(fill(p.ink, 12.0));
    stack![
      base,
      container(notice)
        .padding(25)
        .center_x(Fill)
        .align_bottom(Fill)
    ]
    .into()
  } else {
    base.into()
  }
}

fn query(reader: &Reader, p: Palette) -> Element<'static> {
  let input = text_input("Search notes or people", &reader.query)
    .id("query")
    .on_input(|value| Message::Read(Action::Search(value)))
    .padding([9, 11])
    .size(13)
    .style(p.input());
  row![glyph(icon::SEARCH, p.subtle, 16), input]
    .push((!reader.query.is_empty()).then_some(p.tool(
      icon::X,
      "Clear search",
      Message::Read(Action::Search(String::new())),
    )))
    .spacing(3)
    .align_y(Center)
    .into()
}

fn header(reader: &Reader, size: Size, dark: bool, p: Palette) -> Element<'_> {
  let compact = size.width < 945.0;
  let mut nav = row![].spacing(3);
  for (page, label, icon) in [
    (Page::Feed, "Feed", icon::HOME),
    (Page::People, "People", icon::PEOPLE),
    (Page::Saved, "Saved", icon::BOOKMARK),
    (Page::Relays, "Relays", icon::RADIO),
  ] {
    let active = reader.page == page;
    let color = if active { p.accent } else { p.subtle };
    let tone = if active { Tone::Active } else { Tone::Minimal };
    let item = row![]
      .push((!compact).then_some(glyph(icon, color, 16)))
      .push(text(label).size(14).font(MEDIUM))
      .align_y(Center)
      .spacing(7);
    nav = nav.push(
      p.button(item, Message::Read(Action::Navigate(page)), tone)
        .padding([9, 10]),
    );
  }
  let mut bar = row![brand(34, size.width >= 1030.0, p), nav, space::horizontal()]
    .align_y(Center)
    .spacing(if compact { 6 } else { 18 });
  if !compact {
    bar = bar.push(container(query(reader, p)).width(202));
  }
  let account = if reader.remote {
    "Remote signer"
  } else {
    "Read only"
  };
  let account_button = row![glyph(icon::PERSON, p.accent, 17)]
    .push((size.width > 710.0).then_some(text(account).size(13).font(MEDIUM)))
    .push((size.width > 710.0).then_some(glyph(icon::DOWN, p.accent, 13)))
    .align_y(Center)
    .spacing(7);
  bar = bar
    .push(p.tool(
      if dark { icon::SUN } else { icon::MOON },
      "Switch theme",
      Message::Theme,
    ))
    .push(
      p.button(
        account_button,
        Message::Read(Action::Show(Panel::Account)),
        Tone::Active,
      )
      .padding([9, 10]),
    );
  let bar = container(bar)
    .max_width(1160)
    .padding([14, if compact { 12 } else { 24 }]);
  container(column![container(bar).center_x(Fill), rule(p.line)])
    .style(fill(p.surface, 0.0))
    .into()
}

#[cfg(test)]
mod tests;
