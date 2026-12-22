use std::{io::Cursor, sync::Arc};

use futures_util::StreamExt;
use iced_test::runtime::task;

use super::*;
use crate::{
  App,
  storage::Storage,
  tests::{dispatch, reader_app, sample},
  view,
};

const URL: &str = "https://avatars.example.org/test.jpg";

fn visible(app: &App) -> Vec<Message> {
  let mut ui = iced_test::simulator(view::view(app));
  ui.snapshot(&app.theme()).unwrap();
  ui.into_messages().collect()
}

#[tokio::test]
async fn visible_images_share_one_request_and_use_a_circular_mask() {
  let mut data = Cursor::new(Vec::new());
  image::RgbaImage::from_pixel(128, 128, image::Rgba([18, 37, 67, 255]))
    .write_to(&mut data, image::ImageFormat::Png)
    .unwrap();
  let mut app = reader_app(Storage(None));
  let id = app.generation;
  let mut feed = sample();
  feed.people[0].picture = Some(URL.into());
  let _ = app.update(Message::Snapshot(id, Arc::new(feed)));
  app
    .reader
    .as_ref()
    .unwrap()
    .portraits
    .client
    .seed(URL, data.into_inner());

  let mut draws = visible(&app);
  assert!(draws.len() >= 2);
  let mut actions = task::into_stream(app.update(draws.remove(0))).unwrap();
  for duplicate in draws {
    assert_eq!(app.update(duplicate).units(), 0);
  }
  assert!(visible(&app).is_empty());
  dispatch(&mut app, actions.next().await.unwrap());
  let reader = app.reader.as_ref().unwrap();
  assert!(matches!(reader.portraits.get(URL),
    Some(Handle::Rgba {width:128, height:128, pixels, ..})
    if pixels[3] == 0 && pixels[(64 * 128 + 64) * 4 + 3] == 255
  ));
  assert!(visible(&app).is_empty());
  assert!(reader.portraits.pending.is_empty());

  let _ = app.update(Message::Retry);
  let _ = app.update(Message::Portrait(id, URL.into(), None));
  assert_eq!(app.update(Message::LoadPortrait(id, URL.into())).units(), 0);
  assert!(app.reader.as_ref().unwrap().portraits.needs_image(URL));
}

#[tokio::test]
async fn failures_keep_initials_and_signing_out_cancels_the_bounded_queue() {
  let mut app = reader_app(Storage(None));
  let id = app.generation;
  app
    .reader
    .as_ref()
    .unwrap()
    .portraits
    .client
    .seed(URL, b"not png".to_vec());
  let mut actions = task::into_stream(app.update(Message::LoadPortrait(id, URL.into()))).unwrap();
  dispatch(&mut app, actions.next().await.unwrap());
  let portraits = &app.reader.as_ref().unwrap().portraits;
  assert!(portraits.get(URL).is_none());
  assert!(!portraits.needs_image(URL));
  let mut tasks = Vec::new();
  for i in 0..32 {
    tasks.push(app.update(Message::LoadPortrait(id, format!("{URL}?id={i}"))));
  }
  assert_eq!(
    app.update(Message::LoadPortrait(id, "full".into())).units(),
    0
  );
  let _ = app.update(Message::SignOut);
  assert_eq!(
    task::into_stream(Task::batch(tasks)).unwrap().count().await,
    0
  );
}
