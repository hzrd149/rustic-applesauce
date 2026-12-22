use std::{io::Cursor, sync::Arc, time::Duration};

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

fn png() -> Vec<u8> {
  let mut data = Cursor::new(Vec::new());
  image::RgbaImage::from_pixel(128, 128, image::Rgba([18, 37, 67, 255]))
    .write_to(&mut data, image::ImageFormat::Png)
    .unwrap();
  data.into_inner()
}

fn with_photo() -> App {
  let mut app = reader_app(Storage(None));
  let mut feed = sample();
  feed.people[0].picture = Some(URL.into());
  let _ = app.update(Message::Snapshot(app.generation, Arc::new(feed)));
  app
}

#[tokio::test]
async fn visible_images_share_one_request_and_use_a_circular_mask() {
  let mut app = with_photo();
  let id = app.generation;
  app
    .reader
    .as_ref()
    .unwrap()
    .portraits
    .client
    .seed(URL, png());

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

#[tokio::test(start_paused = true)]
async fn visible_faces_retry_after_one_minute_and_refresh_after_fifteen() {
  let mut app = with_photo();
  let id = app.generation;
  let _ = app.update(Message::Portrait(id, URL.into(), None));
  tokio::time::advance(Duration::from_secs(59)).await;
  let _ = app.update(Message::Clock);
  assert!(visible(&app).is_empty());

  tokio::time::advance(Duration::from_secs(1)).await;
  assert_eq!(app.update(Message::Clock).units(), 0);
  let mut retry = visible(&app);
  assert!(
    !retry.is_empty(),
    "a visible fallback must request the picture again"
  );
  app
    .reader
    .as_ref()
    .unwrap()
    .portraits
    .client
    .seed(URL, png());
  let mut actions = task::into_stream(app.update(retry.remove(0))).unwrap();
  for duplicate in retry {
    assert_eq!(app.update(duplicate).units(), 0);
  }
  dispatch(&mut app, actions.next().await.unwrap());
  assert!(app.reader.as_ref().unwrap().portraits.get(URL).is_some());

  tokio::time::advance(Duration::from_secs(899)).await;
  let _ = app.update(Message::Clock);
  assert!(visible(&app).is_empty());
  tokio::time::advance(Duration::from_secs(1)).await;
  let _ = app.update(Message::Clock);
  assert!(!visible(&app).is_empty());
  let _ = app.update(Message::SignOut);
  assert_eq!(app.update(Message::Clock).units(), 0);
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
