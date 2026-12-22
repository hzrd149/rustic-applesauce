use iced::{
  Center, Color, Fill, Font, Shadow, Theme, Vector, border, color,
  font::Weight,
  widget::{
    Button, button, container, image, row, scrollable, sensor, svg, text, text_input, tooltip,
  },
};

use super::Element;
use crate::{
  Message,
  model::Person,
  reader::{Action, Panel, Reader},
};

#[cfg(target_os = "macos")]
pub const BODY: Font = Font::with_name("Helvetica Neue");
#[cfg(target_os = "windows")]
pub const BODY: Font = Font::with_name("Segoe UI");
#[cfg(not(any(target_os = "macos", target_os = "windows")))]
pub const BODY: Font = Font::DEFAULT;

pub const STRONG: Font = Font {
  weight: Weight::Bold,
  ..BODY
};
pub const MEDIUM: Font = Font {
  weight: Weight::Semibold,
  ..BODY
};

#[derive(Clone, Copy)]
pub struct Palette {
  pub canvas: Color,
  pub surface: Color,
  pub ink: Color,
  pub subtle: Color,
  pub line: Color,
  pub accent: Color,
  pub wash: Color,
  pub success: Color,
  pub mint: Color,
  pub alert: Color,
}

impl Palette {
  pub fn new(dark: bool) -> Self {
    if dark {
      Self {
        canvas: color!(0x0e1320),
        surface: color!(0x181f30),
        ink: color!(0xf4f7ff),
        subtle: color!(0xacb8d2),
        line: color!(0x303b53),
        accent: color!(0x9db7ff),
        wash: color!(0x233663),
        success: color!(0x6ee5bd),
        mint: color!(0x153d39),
        alert: color!(0xffa4ac),
      }
    } else {
      Self {
        canvas: color!(0xf5f7fb),
        surface: Color::WHITE,
        ink: color!(0x171e32),
        subtle: color!(0x5f6b82),
        line: color!(0xe2e7f0),
        accent: color!(0x315ee9),
        wash: color!(0xeef3ff),
        success: color!(0x087958),
        mint: color!(0xe2f8ee),
        alert: color!(0xb03942),
      }
    }
  }

  pub fn card(self, radius: f32) -> impl Fn(&Theme) -> container::Style {
    move |_| container::Style {
      background: Some(self.surface.into()),
      text_color: Some(self.ink),
      border: border::rounded(radius).color(self.line).width(1),
      shadow: Shadow {
        color: color!(0x1c3764, 0.045),
        offset: Vector::new(0.0, 3.0),
        blur_radius: 12.0,
      },
      ..Default::default()
    }
  }

  pub fn button<'a>(
    self,
    child: impl Into<Element<'a>>,
    message: Message,
    tone: Tone,
  ) -> Button<'a, Message> {
    button(child)
      .on_press(message)
      .padding([8, 12])
      .style(move |_, status| self.button_style(tone, status))
  }

  fn button_style(self, tone: Tone, status: button::Status) -> button::Style {
    let hover = matches!(status, button::Status::Hovered | button::Status::Pressed);
    let primary = if hover {
      color!(0x234acb)
    } else {
      color!(0x315ee9)
    };
    let clear = if hover { self.wash } else { Color::TRANSPARENT };
    let (background, text_color) = match tone {
      Tone::Primary => (primary, Color::WHITE),
      Tone::Active => (self.wash, self.accent),
      Tone::Minimal => (clear, self.subtle),
      Tone::Choice => (clear, self.ink),
      Tone::Running => (self.mint, self.success),
      Tone::Outline => (clear, self.accent),
    };
    button::Style {
      background: Some(background.into()),
      text_color,
      border: if matches!(tone, Tone::Outline) {
        border::rounded(10).width(1).color(self.line)
      } else {
        border::rounded(10)
      },
      ..Default::default()
    }
  }

  pub fn tool(self, path: &'static str, label: &'static str, action: Message) -> Element<'static> {
    let control = self
      .button(glyph(path, self.subtle, 18), action, Tone::Minimal)
      .padding(7);
    tooltip(control, text(label).size(12), tooltip::Position::Bottom)
      .style(self.card(7.0))
      .padding(8)
      .into()
  }

  pub fn input(self) -> impl Fn(&Theme, text_input::Status) -> text_input::Style {
    move |theme, status| text_input::Style {
      background: self.surface.into(),
      value: self.ink,
      placeholder: self.subtle,
      border: border::rounded(10).width(1).color(
        if matches!(status, text_input::Status::Focused { .. }) {
          self.accent
        } else {
          self.line
        },
      ),
      ..text_input::default(theme, status)
    }
  }

  pub fn person(self, reader: &Reader, author: &Person) -> Element<'static> {
    self
      .button(
        row![
          avatar(reader, author, 38),
          iced::widget::column![
            text(short(&author.name, 28))
              .size(15)
              .font(STRONG)
              .color(self.ink),
            text(short_key(&author.npub))
              .size(12)
              .font(Font::MONOSPACE)
              .color(self.subtle),
          ]
          .spacing(3),
        ]
        .align_y(Center)
        .spacing(10),
        Message::Read(Action::Show(Panel::Person(author.pubkey.clone()))),
        Tone::Choice,
      )
      .padding([2, 4])
      .into()
  }
}

#[derive(Clone, Copy)]
pub enum Tone {
  Primary,
  Active,
  Minimal,
  Choice,
  Running,
  Outline,
}

pub fn fill(color: Color, radius: f32) -> impl Fn(&Theme) -> container::Style {
  move |_| container::Style {
    background: Some(color.into()),
    border: border::rounded(radius),
    ..Default::default()
  }
}

pub fn scroller<'a>(
  content: impl Into<Element<'a>>,
  p: Palette,
) -> iced::widget::Scrollable<'a, Message> {
  let track = scrollable::Scrollbar::default().width(5).scroller_width(5);
  scrollable(content)
    .direction(scrollable::Direction::Vertical(track))
    .style(move |theme, status| {
      let mut style = scrollable::default(theme, status);
      style.vertical_rail.background = None;
      style.vertical_rail.scroller.background = p.subtle.scale_alpha(0.25).into();
      style
    })
}

pub fn rule(color: Color) -> Element<'static> {
  container(iced::widget::Space::new().height(1))
    .width(Fill)
    .style(fill(color, 0.0))
    .into()
}

pub fn glyph(path: &'static str, color: Color, size: u32) -> Element<'static> {
  let image = format!(
    r#"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24"><path d="{path}" fill="none" stroke="black" stroke-width="1.85" stroke-linecap="round" stroke-linejoin="round"/></svg>"#
  );
  svg(svg::Handle::from_memory(image.into_bytes()))
    .width(size)
    .height(size)
    .style(move |_, _| svg::Style { color: Some(color) })
    .into()
}

pub const PLANE: &str = r##"<path fill="#8caafe" d="M1 15 38 3 19 24 6 22z"/>
  <path fill="#2744bd" d="m13 20 25-17-20 33z"/>
  <path fill="#4673ff" d="M18 25 39 2 32 33Z"/>
  <path fill="#142d96" d="m18 25 6 4-6 7z"/>"##;

pub fn brand(size: u32, show_title: bool, p: Palette) -> Element<'static> {
  let logo =
    format!(r#"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 42 40">{PLANE}</svg>"#);
  row![
    svg(svg::Handle::from_memory(logo.into_bytes()))
      .width(size)
      .height(size)
  ]
  .push(show_title.then_some(text("Outbox").size(23).font(STRONG).color(p.ink)))
  .align_y(Center)
  .spacing(6)
  .into()
}

pub fn short(value: &str, max: usize) -> String {
  use unicode_segmentation::UnicodeSegmentation;
  let mut parts = value.graphemes(true);
  let mut label = parts
    .by_ref()
    .take(max)
    .collect::<String>()
    .replace(['\n', '\r'], " ");
  if parts.next().is_some() {
    label.push('…');
  }
  label
}

pub fn short_key(value: &str) -> String {
  if value.chars().count() <= 14 {
    return value.to_owned();
  }
  let ending = value.chars().rev().take(5).collect::<Vec<_>>();
  short(value, 9) + &ending.into_iter().rev().collect::<String>()
}

pub fn count_label(n: usize, one: &str, many: &str) -> String {
  let noun = if n == 1 { one } else { many };
  format!("{n} {noun}")
}

pub fn avatar(reader: &Reader, person: &Person, size: u32) -> Element<'static> {
  if let Some(url) = &person.picture {
    if let Some(handle) = reader.portraits.get(url) {
      return image(handle.clone()).width(size).height(size).into();
    }
    if reader.portraits.needs_image(url) {
      let id = reader.session.id;
      let url = url.clone();
      return sensor(initials(person, size))
        .key(url.clone())
        .on_show(move |_| Message::LoadPortrait(id, url.clone()))
        .into();
    }
  }
  initials(person, size)
}

fn initials(person: &Person, size: u32) -> Element<'static> {
  use unicode_segmentation::UnicodeSegmentation;

  let colors = [
    (color!(0xe5edff), color!(0x315bd8)),
    (color!(0xf2eaff), color!(0x7837bc)),
    (color!(0xffecdf), color!(0xab4a18)),
    (color!(0xdff6ee), color!(0x087958)),
    (color!(0xffe6f1), color!(0xaf335f)),
    (color!(0xe3f4fd), color!(0x046889)),
  ];
  let seed = person
    .pubkey
    .bytes()
    .take(8)
    .map(usize::from)
    .sum::<usize>();
  let (bg, fg) = colors[seed % colors.len()];
  let initials: String = person
    .name
    .split_whitespace()
    .take(2)
    .filter_map(|word| word.graphemes(true).next())
    .collect();
  container(
    text(initials.to_uppercase())
      .size(size * 2 / 5)
      .font(STRONG)
      .color(fg),
  )
  .center(size)
  .style(fill(bg, 50.0))
  .into()
}
