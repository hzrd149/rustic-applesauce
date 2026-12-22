use ::lru::LruCache;
use std::{num::NonZeroUsize, time::Duration};
use tokio::time::Instant;

struct Entry<T> {
  value: T,
  expiry: Option<Instant>,
}

pub struct Lru<T> {
  items: LruCache<String, Entry<T>>,
  max: usize,
  ttl: Duration,
  reset_ttl: bool,
}

pub type LRU<T> = Lru<T>;

impl<T> Default for Lru<T> {
  fn default() -> Self {
    Self::new(0)
  }
}

impl<T> Lru<T> {
  pub fn new(max: usize) -> Self {
    Self::with_ttl(max, Duration::ZERO, false)
  }
  pub fn with_ttl(max: usize, ttl: Duration, reset_ttl: bool) -> Self {
    let items = NonZeroUsize::new(max).map_or_else(LruCache::unbounded, LruCache::new);
    Self {
      items,
      max,
      ttl,
      reset_ttl,
    }
  }
  pub fn max(&self) -> usize {
    self.max
  }
  pub fn ttl(&self) -> Duration {
    self.ttl
  }
  pub fn reset_ttl(&self) -> bool {
    self.reset_ttl
  }
  pub fn size(&self) -> usize {
    self.items.len()
  }
  pub fn is_empty(&self) -> bool {
    self.items.is_empty()
  }
  pub fn has(&self, key: &str) -> bool {
    self.items.contains(key)
  }
  pub fn first(&self) -> Option<(&str, &T)> {
    self.items.peek_lru().map(|(k, v)| (k.as_str(), &v.value))
  }
  pub fn last(&self) -> Option<(&str, &T)> {
    self.items.peek_mru().map(|(k, v)| (k.as_str(), &v.value))
  }
  pub fn items(&self) -> impl Iterator<Item = (&str, &T)> {
    self.items.iter().rev().map(|(k, v)| (k.as_str(), &v.value))
  }
  pub fn keys(&self) -> Vec<&str> {
    self.items().map(|(k, _)| k).collect()
  }
  pub fn expires_at(&self, key: &str) -> Option<Instant> {
    self.items.peek(key)?.expiry
  }
  pub fn clear(&mut self) -> &mut Self {
    self.items.clear();
    self
  }
  pub fn delete(&mut self, key: &str) -> &mut Self {
    self.items.pop(key);
    self
  }
  pub fn evict(&mut self) -> &mut Self {
    self.items.pop_lru();
    self
  }
  pub fn set(&mut self, key: impl Into<String>, value: T) -> &mut Self {
    self.set_with_reset(key, value, self.reset_ttl)
  }

  pub fn set_with_reset(&mut self, key: impl Into<String>, value: T, reset: bool) -> &mut Self {
    let key = key.into();
    let expiry = if self.ttl.is_zero() {
      None
    } else if !reset && let Some(expiry) = self.expires_at(&key) {
      Some(expiry)
    } else {
      Instant::now().checked_add(self.ttl)
    };
    self.items.put(key, Entry { value, expiry });
    self
  }

  pub fn get(&mut self, key: &str) -> Option<&T> {
    if self
      .expires_at(key)
      .is_some_and(|expiry| expiry <= Instant::now())
    {
      self.delete(key);
      return None;
    }
    Some(&self.items.get(key)?.value)
  }

  pub fn entries(&mut self) -> Vec<(String, Option<T>)>
  where
    T: Clone,
  {
    let keys = self
      .keys()
      .into_iter()
      .map(str::to_owned)
      .collect::<Vec<_>>();
    self.entries_for(keys)
  }
  pub fn entries_for(&mut self, keys: impl IntoIterator<Item = String>) -> Vec<(String, Option<T>)>
  where
    T: Clone,
  {
    keys
      .into_iter()
      .map(|key| {
        let value = self.get(&key).cloned();
        (key, value)
      })
      .collect()
  }
  pub fn values(&mut self) -> Vec<Option<T>>
  where
    T: Clone,
  {
    self.entries().into_iter().map(|(_, value)| value).collect()
  }
  pub fn values_for(&mut self, keys: impl IntoIterator<Item = impl AsRef<str>>) -> Vec<Option<T>>
  where
    T: Clone,
  {
    keys
      .into_iter()
      .map(|key| self.get(key.as_ref()).cloned())
      .collect()
  }
}
