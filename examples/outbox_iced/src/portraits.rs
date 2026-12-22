//! Fetch only the profiles brought into view, and cancel outstanding loads on sign-out.

use std::{collections::HashMap, num::NonZeroUsize};

use iced::{Task, task, widget::image::Handle};
use lru::LruCache;

use crate::{Message, shared::avatars::Avatars};

pub struct Portraits {
  client: Avatars,
  pending: HashMap<String, task::Handle>,
  cache: LruCache<String, Option<Handle>>,
}

impl Default for Portraits {
  fn default() -> Self {
    Self {
      client: Avatars::default(),
      pending: HashMap::new(),
      cache: LruCache::new(NonZeroUsize::new(128).expect("positive cache capacity")),
    }
  }
}

impl Portraits {
  pub fn get(&self, url: &str) -> Option<&Handle> {
    self.cache.peek(url).and_then(Option::as_ref)
  }

  pub fn needs_image(&self, url: &str) -> bool {
    self.pending.len() < 32 && !self.pending.contains_key(url) && !self.cache.contains(url)
  }

  pub fn request(&mut self, id: u64, url: String) -> Task<Message> {
    if !self.needs_image(&url) {
      return Task::none();
    }
    let client = self.client.clone();
    let key = url.clone();
    let (task, handle) = Task::future(async move {
      let image = client.load(&url).await.as_deref().and_then(circle);
      Message::Portrait(id, url, image)
    })
    .abortable();
    self.pending.insert(key, handle.abort_on_drop());
    task
  }

  pub fn finish(&mut self, url: String, image: Option<Handle>) {
    self.pending.remove(&url);
    self.cache.put(url, image);
  }
}

// The shared loader has already resized and sanitized the PNG. The CPU
// renderer lacks rounded image clipping, so mask once per decoded portrait.
fn circle(bytes: &[u8]) -> Option<Handle> {
  let mut pixels = image::load_from_memory_with_format(bytes, image::ImageFormat::Png)
    .ok()?
    .into_rgba8();
  let (width, height) = pixels.dimensions();
  let radius = width as f32 * 0.5;
  for (x, y, pixel) in pixels.enumerate_pixels_mut() {
    let distance = (x as f32 + 0.5 - radius).hypot(y as f32 + 0.5 - radius);
    let alpha = (radius + 0.5 - distance).clamp(0.0, 1.0);
    pixel[3] = (f32::from(pixel[3]) * alpha) as u8;
  }
  Some(Handle::from_rgba(width, height, pixels.into_raw()))
}

#[cfg(test)]
mod tests;
