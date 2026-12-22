//! One pull at a time, so a busy relay cannot queue updates inside a slow WebView.

use std::sync::{
  Arc,
  atomic::{AtomicU32, Ordering},
};

use futures_util::{Stream, StreamExt, stream::BoxStream};
use tokio::sync::{Mutex, watch};

const CLOSED: &str = "The feed window has closed.";
const BUSY: &str = "A snapshot is already pending.";

struct Active {
  token: u32,
  updates: Arc<Mutex<BoxStream<'static, String>>>,
}

#[derive(Default)]
pub struct Snapshots {
  next_token: AtomicU32,
  active: watch::Sender<Option<Active>>,
}

impl Snapshots {
  pub fn subscribe(&self, updates: impl Stream<Item = String> + Send + 'static) -> u32 {
    let token = self.next_token.fetch_add(1, Ordering::Relaxed);
    self.active.send_replace(Some(Active {
      token,
      updates: Arc::new(Mutex::new(updates.boxed())),
    }));
    token
  }

  pub async fn next(&self, token: u32) -> Result<String, &'static str> {
    let mut current = self.active.subscribe();
    let updates = current
      .borrow_and_update()
      .as_ref()
      .filter(|feed| feed.token == token)
      .map(|feed| feed.updates.clone())
      .ok_or(CLOSED)?;
    let mut updates = updates.try_lock().map_err(|_| BUSY)?;
    tokio::select! {
      biased;
      _ = current.changed() => Err(CLOSED),
      snapshot = updates.next() => snapshot.ok_or(CLOSED),
    }
  }

  // An old page can finish unloading after the next one has subscribed.
  pub fn unsubscribe(&self, token: u32) {
    self
      .active
      .send_if_modified(|active| active.take_if(|feed| feed.token == token).is_some());
  }

  pub fn close(&self) {
    self.active.send_replace(None);
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use futures_util::{poll, stream};
  use tokio_stream::wrappers::ReceiverStream;

  #[tokio::test]
  async fn a_replaced_document_cannot_read_or_close_the_new_feed() {
    let feeds = Snapshots::default();
    let first = feeds.subscribe(stream::pending());
    let mut waiting = Box::pin(feeds.next(first));
    assert!(poll!(&mut waiting).is_pending());
    assert_eq!(feeds.next(first).await, Err(BUSY));

    let next = feeds.subscribe(stream::iter(["new".to_owned()]));
    assert_eq!(waiting.await, Err(CLOSED));
    feeds.unsubscribe(first);
    assert_eq!(feeds.next(first).await, Err(CLOSED));
    assert_eq!(feeds.next(next).await.as_deref(), Ok("new"));
    assert_eq!(feeds.next(next).await, Err(CLOSED));
  }

  #[tokio::test]
  async fn closing_or_unsubscribing_releases_a_pending_stream() {
    for close in [true, false] {
      let feeds = Snapshots::default();
      let (sender, receiver) = tokio::sync::mpsc::channel(1);
      let token = feeds.subscribe(ReceiverStream::new(receiver));
      let mut waiting = Box::pin(feeds.next(token));
      assert!(poll!(&mut waiting).is_pending());
      assert!(!sender.is_closed());
      if close {
        feeds.close();
      } else {
        feeds.unsubscribe(token);
      }
      assert_eq!(waiting.await, Err(CLOSED));
      assert!(sender.is_closed());
      assert_eq!(feeds.next(token).await, Err(CLOSED));
    }
  }
}
