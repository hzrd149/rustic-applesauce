use std::sync::LazyLock;

use iced::{
  Center, Color, ContentFit, Fill, Size, border,
  widget::{Space, column, container, image, qr_code, row, stack, svg, text, text_input},
};

use super::{Element, icon, style::*};
use crate::{Message, login::Login};

static LAKE: LazyLock<image::Handle> = LazyLock::new(|| {
  image::Handle::from_bytes(include_bytes!("../../../outbox_feed/web/images/lake.webp").as_slice())
});

fn landscape(height: f32) -> Element<'static> {
  const TRAIL: &str = r##"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 480 185">
    <path d="M-5 120C87 95 161 185 217 118C255 71 185 57 190 96S273 155 350 57"
      stroke="white" fill="none" stroke-opacity=".86" stroke-width="1.8" stroke-dasharray="5 7" stroke-linecap="round"/>
    <g transform="translate(347 12) scale(1.35)">
      <path fill="#fff" d="M1 15 38 3 19 24 6 22z"/>
      <path fill="#abbffd" d="m13 20 25-17-20 33z"/>
      <path fill="#e1eaff" d="M18 25 39 2 32 33Z"/>
      <path fill="#768fdd" d="m18 25 6 4-6 7z"/>
    </g></svg>"##;
  stack![
    image(&*LAKE)
      .width(Fill)
      .height(height)
      .content_fit(ContentFit::Fill)
      .border_radius(border::top(20)),
    svg(svg::Handle::from_memory(TRAIL.as_bytes()))
      .width(Fill)
      .height(height),
  ]
  .into()
}

fn divider(label: &'static str, p: Palette) -> Element<'static> {
  row![
    rule(p.line),
    text(label).size(12).color(p.subtle),
    rule(p.line)
  ]
  .spacing(14)
  .align_y(Center)
  .into()
}

fn start(login: &Login, p: Palette) -> Element<'static> {
  column![
    text("Your Nostr feed").size(30).font(STRONG).color(p.ink),
    text("Catch up with the people you follow, straight from the relays they publish to.")
      .size(15)
      .line_height(1.45)
      .color(p.subtle),
    Space::new().height(3),
    p.button(
      container(
        row![
          glyph(icon::KEY, Color::WHITE, 18),
          text("Connect remote signer").font(MEDIUM).size(15),
        ]
        .spacing(9)
        .align_y(Center)
      )
      .center_x(Fill),
      Message::Pair(false),
      Tone::Primary
    )
    .width(Fill)
    .padding(13),
    divider("or read only", p),
    text("Public key").font(MEDIUM).size(13),
    text_input("npub1…", &login.npub)
      .id("npub")
      .on_input(Message::Npub)
      .on_submit(Message::Open)
      .font(iced::Font::MONOSPACE)
      .size(14)
      .padding(13)
      .style(p.input()),
    p.button(
      container(
        row![
          text("Open feed").font(MEDIUM).size(15),
          glyph(icon::ARROW, p.accent, 18),
        ]
        .spacing(9)
        .align_y(Center)
      )
      .center_x(Fill),
      Message::Open,
      Tone::Outline
    )
    .width(Fill)
    .padding(12),
  ]
  .spacing(13)
  .into()
}

fn remote<'a>(login: &'a Login, p: Palette) -> Element<'a> {
  let mut form = column![
    p.button(
      row![glyph(icon::BACK, p.subtle, 16), text("Back").size(13)]
        .align_y(Center)
        .spacing(6),
      Message::Escape,
      Tone::Minimal
    )
    .padding([4, 0]),
    text("Remote signer").size(27).font(STRONG),
    text(
      "Scan with your Nostr signer and approve one sign-in request. Your key stays in the signer."
    )
    .size(15)
    .line_height(1.4)
    .color(p.subtle),
  ]
  .spacing(13);
  if let Some((link, code)) = &login.pairing {
    form = form
      .push(
        container(qr_code(code).total_size(226).style(|_| qr_code::Style {
          cell: Color::BLACK,
          background: Color::WHITE,
        }))
        .center_x(Fill),
      )
      .push(
        container(
          p.button(
            row![
              glyph(icon::COPY, p.subtle, 16),
              text("Copy pairing link").size(13),
            ]
            .align_y(Center)
            .spacing(6),
            Message::Copy(link.clone()),
            Tone::Minimal,
          ),
        )
        .center_x(Fill),
      );
  } else if login.waiting() {
    form = form.push(
      text("Connecting to signer relays…")
        .color(p.accent)
        .size(14),
    );
  } else {
    form = form.push(p.button(
      text("Try a new QR code").size(14),
      Message::Pair(false),
      Tone::Outline,
    ));
  }
  form
    .push(divider("or paste a bunker link", p))
    .push(
      text_input("bunker://…", &login.bunker)
        .secure(true)
        .id("bunker")
        .on_input(Message::Bunker)
        .on_submit(Message::Pair(true))
        .size(14)
        .padding(13)
        .style(p.input()),
    )
    .push(
      p.button(
        container(text("Connect").font(MEDIUM).size(15)).center_x(Fill),
        Message::Pair(true),
        Tone::Primary,
      )
      .width(Fill)
      .padding(12),
    )
    .into()
}

pub fn view(login: &Login, size: Size, p: Palette) -> Element<'_> {
  let mut card = column![];
  let mut body = column![brand(36, true, p)].spacing(18);
  if login.remote {
    body = body.push(remote(login, p));
  } else {
    if size.height > 710.0 {
      card = card.push(landscape((size.width - 40.0).min(480.0) / 2.0));
    }
    body = body.push(start(login, p));
  }
  if let Some(error) = &login.error {
    body = body.push(text(error).size(14).color(p.alert));
  }
  card = card.push(container(body).padding([25, 32]));
  let card = container(card).max_width(480).style(p.card(20.0));
  let content = container(card).width(Fill).center_x(Fill).padding(20);
  container(scroller(content, p).height(iced::Shrink))
    .center(Fill)
    .into()
}
