//! Iced owns the subscription. Rust snapshots cross the UI boundary without JSON or a server.

use std::{
  hash::{Hash, Hasher},
  sync::Arc,
};

use futures_util::{SinkExt, Stream};
use iced::{Subscription, stream};
use tokio::sync::watch;

use crate::{
  Message, feed,
  model::{Settings, Snapshot, Source},
};

#[derive(Clone)]
pub struct Session {
  pub id: u64,
  pub source: Source,
  changes: watch::Sender<Settings>,
}

// Changing relay limits or pausing must not restart discovery. Only opening a
// new reader (including Retry) changes the identity of this subscription.
impl Hash for Session {
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.id.hash(state);
  }
}

impl Session {
  pub fn new(id: u64, source: Source) -> Self {
    Self {
      id,
      changes: watch::Sender::new(Settings::new(&source)),
      source,
    }
  }

  pub fn settings(&self) -> Settings {
    self.changes.borrow().clone()
  }

  pub fn configure(&self, next: Settings) -> Result<(), &'static str> {
    next.validate(&self.source)?;
    self.changes.send_replace(next);
    Ok(())
  }

  pub fn subscription(&self) -> Subscription<Message> {
    Subscription::run_with(self.clone(), Self::events)
  }

  pub fn events(&self) -> impl Stream<Item = Message> + use<> {
    let source = self.source.clone();
    let settings = self.changes.subscribe();
    let id = self.id;
    stream::channel(1, async move |mut ui| {
      let (output, mut frames) = watch::channel(Snapshot::default());
      // The reader can keep receiving while Iced draws. Dropping this stream
      // closes the last watch receiver, so feed::run can drain its pool driver.
      tokio::spawn(async move {
        if let Err(error) = feed::run(source, settings, output.clone()).await {
          output.send_modify(|frame| {
            frame.loading = false;
            frame.error = Some(error.to_string());
          });
        }
      });
      while frames.changed().await.is_ok() {
        let frame = Arc::new(frames.borrow_and_update().clone());
        let _ = ui.send(Message::Snapshot(id, frame)).await;
      }
    })
  }
}
