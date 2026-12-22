//! One demand-driven Outbox session shared by browser tabs or a desktop window.

use std::{sync::Arc, time::Duration};

use futures_util::Stream;
use serde::Serialize;
use tokio::sync::{Notify, watch};

use crate::{
  auth::Challenges,
  avatars::Avatars,
  feed,
  fixture::Fixture,
  model::{Settings, Snapshot, Source, public_relays, read_only_key},
};

/// A rejected request. Both transports return the same safe, public message.
#[derive(Debug, thiserror::Error, Serialize)]
#[serde(untagged)]
pub enum ReaderError {
  #[error("{0}")]
  Invalid(&'static str),
  #[error("{0}")]
  Unauthorized(&'static str),
}

const SIGNED_OUT: ReaderError = ReaderError::Unauthorized("Sign in first.");

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "kebab-case")]
enum Access {
  ReadOnly,
  Remote,
}

struct Reader {
  source: Source,
  access: Access,
  avatars: Avatars,
  settings: watch::Sender<Settings>,
  snapshots: watch::Sender<Snapshot>,
}

// Serialize straight from the watch borrows, without cloning every profile,
// note and relay allocation for each open view.
#[derive(Serialize)]
struct View<'a> {
  demo: bool,
  access: Access,
  pubkey: &'a str,
  allowed: &'a [String],
  settings: &'a Settings,
  feed: &'a Snapshot,
}

impl Reader {
  fn new(source: Source, access: Access) -> Arc<Self> {
    Arc::new(Self {
      access,
      avatars: Avatars::default(),
      settings: watch::Sender::new(Settings::new(&source)),
      snapshots: watch::Sender::new(Snapshot {
        loading: true,
        ..Default::default()
      }),
      source,
    })
  }

  fn view(&self, demo: bool) -> String {
    serde_json::to_string(&View {
      demo,
      access: self.access,
      pubkey: &self.source.pubkey,
      allowed: &self.source.allowed,
      settings: &self.settings.borrow(),
      feed: &self.snapshots.borrow(),
    })
    .expect("reader state contains only JSON-compatible fields")
  }
}

/// One signed-out or active reader. The caller owns its driver and update streams.
pub struct App {
  /// Only present when tests explicitly request isolated loopback relays.
  pub fixture: Option<Fixture>,
  public_relays: Vec<String>,
  current: watch::Sender<Option<Arc<Reader>>>,
  challenges: Challenges,
  opened: Notify,
}

impl App {
  /// Configure a reader without starting a network connection.
  pub fn new(
    fixture: Option<Fixture>,
    key: Option<&str>,
    extra: Vec<String>,
  ) -> Result<Arc<Self>, &'static str> {
    let app = Arc::new(Self {
      fixture,
      public_relays: public_relays(extra)?,
      current: watch::Sender::new(None),
      challenges: Challenges::default(),
      opened: Notify::new(),
    });
    if let Some(key) = key {
      let reader = app.reader(read_only_key(key)?, Access::ReadOnly);
      app.current.send_replace(Some(reader));
    }
    Ok(app)
  }

  fn reader(&self, pubkey: String, access: Access) -> Arc<Reader> {
    let source = match &self.fixture {
      Some(fixture) => Source {
        pubkey,
        ..fixture.source.clone()
      },
      None => Source::public(pubkey, &self.public_relays),
    };
    Reader::new(source, access)
  }

  /// Whether this reader has an active identity.
  pub fn is_signed_in(&self) -> bool {
    self.current.borrow().is_some()
  }

  /// Read the current view without creating relay demand.
  pub fn state(&self) -> String {
    self.current.borrow().as_ref().map_or_else(
      || "null".to_owned(),
      |reader| reader.view(self.fixture.is_some()),
    )
  }

  /// Only metadata in this reader can name an image host. A client supplies
  /// a profile key, never a URL. Release both watch borrows before network I/O.
  pub async fn avatar(&self, key: &str) -> Option<String> {
    use base64::{Engine as _, engine::general_purpose::STANDARD};

    let current = self.current.subscribe();
    let reader = current.borrow().clone()?;
    let url = {
      let snapshot = reader.snapshots.borrow();
      std::iter::once(&snapshot.owner)
        .chain(&snapshot.people)
        .find(|person| person.pubkey == key)?
        .picture
        .clone()?
    };
    let png = reader.avatars.load(&url).await?;
    // Discard a delayed result if the reader signed out or switched profiles.
    (!current.has_changed().unwrap_or(true))
      .then(|| format!("data:image/png;base64,{}", STANDARD.encode(png)))
  }

  /// Open the feed for an explicitly encoded public key, read-only.
  pub fn profile(&self, key: &str) -> Result<(), ReaderError> {
    let pubkey = read_only_key(key).map_err(ReaderError::Invalid)?;
    self.sign_in(Access::ReadOnly, || Some(pubkey))
  }

  /// Issue a short-lived nonce for one signed login.
  pub fn challenge(&self) -> String {
    self.challenges.issue()
  }

  /// Verify the signer's proof against the login URL chosen by the host.
  pub fn login(&self, authorization: &str, url: &str) -> Result<(), ReaderError> {
    self.sign_in(Access::Remote, || {
      self.challenges.verify(authorization, url)
    })
  }

  // Serialize the proof check and session swap with logout. A late signature
  // cannot reopen a reader after another view has ended the session.
  fn sign_in(
    &self,
    access: Access,
    identify: impl FnOnce() -> Option<String>,
  ) -> Result<(), ReaderError> {
    let changed = self.current.send_if_modified(|current| {
      let Some(pubkey) = identify() else {
        return false;
      };
      self.challenges.clear();
      *current = Some(self.reader(pubkey, access));
      true
    });
    changed.then_some(()).ok_or(ReaderError::Unauthorized(
      "Invalid or expired sign-in proof.",
    ))
  }

  /// Discard this session and invalidate outstanding sign-in challenges.
  pub fn logout(&self) {
    self.current.send_modify(|current| {
      self.challenges.clear();
      *current = None;
    });
  }

  /// Update relay selection, history and live subscription preferences.
  pub fn settings(&self, value: Settings) -> Result<(), ReaderError> {
    let current = self.current.borrow();
    let reader = current.as_ref().ok_or(SIGNED_OUT)?;
    value
      .validate(&reader.source)
      .map_err(ReaderError::Invalid)?;
    reader.settings.send_replace(value);
    Ok(())
  }

  /// Reconnect using the existing identity and its validated settings.
  pub fn retry(&self) -> Result<(), ReaderError> {
    let restarted = self.current.send_if_modified(|current| {
      let Some(reader) = current else { return false };
      let next = Reader::new(reader.source.clone(), reader.access);
      next.settings.send_replace(reader.settings.borrow().clone());
      *reader = next;
      true
    });
    restarted.then_some(()).ok_or(SIGNED_OUT)
  }

  /// Emit complete JSON snapshots, including null while signed out. A slow
  /// consumer only needs the latest snapshot, so no queue of notes builds up.
  pub fn updates(self: &Arc<Self>) -> impl Stream<Item = String> + Send + 'static + use<> {
    let app = self.clone();
    async_stream::stream! {
      let mut current = app.current.subscribe();
      loop {
        let active = current.borrow_and_update().clone();
        let Some(reader) = active else {
          yield "null".to_owned();
          let _ = current.changed().await;
          continue;
        };
        let mut snapshots = reader.snapshots.subscribe();
        let mut settings = reader.settings.subscribe();
        app.opened.notify_one();
        loop {
          yield reader.view(app.fixture.is_some());
          tokio::select! {
            biased;
            _ = current.changed() => break,
            _ = snapshots.changed() => {},
            _ = settings.changed() => {},
          }
          // Coalesce backfill bursts. A profile change or sign-out must
          // interrupt the delay before another obsolete snapshot can escape.
          tokio::select! {
            biased;
            _ = current.changed() => break,
            _ = tokio::time::sleep(Duration::from_millis(100)) => {},
          }
          snapshots.mark_unchanged();
          settings.mark_unchanged();
        }
      }
    }
  }

  /// Run one driver for this app. The last update stream to leave closes the
  /// watch channel observed by feed::run, which releases the pool.
  pub async fn drive(self: Arc<Self>) {
    let mut current = self.current.subscribe();
    loop {
      self.opened.notified().await;
      let Some(reader) = current
        .borrow_and_update()
        .clone()
        .filter(|r| r.snapshots.receiver_count() > 0)
      else {
        continue;
      };
      let run = feed::run(
        reader.source.clone(),
        reader.settings.subscribe(),
        reader.snapshots.clone(),
      );
      let mut tick = tokio::time::interval(Duration::from_secs(90));
      tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
      tick.tick().await;
      tokio::pin!(run);
      loop {
        tokio::select! {
          _ = current.changed() => break,
          result = &mut run => {
            if let Err(error) = result {
              reader.snapshots.send_modify(|s| {
                s.loading = false;
                s.error = Some(error.to_string());
              });
            }
            break;
          }
          // The sample network keeps publishing while live reads are paused.
          _ = tick.tick(), if self.fixture.is_some() => {
            self.fixture.as_ref().expect("offline relay network").post().await;
          }
        }
      }
    }
  }

  #[cfg(test)]
  pub(crate) fn seed_avatar(&self, url: &str, bytes: Vec<u8>) {
    self
      .current
      .borrow()
      .as_ref()
      .unwrap()
      .avatars
      .seed(url, bytes);
  }

  #[cfg(test)]
  pub(crate) fn snapshots(&self) -> watch::Sender<Snapshot> {
    self.current.borrow().as_ref().unwrap().snapshots.clone()
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::fixture;
  use futures_util::StreamExt;
  use rustic_applesauce::helpers::npub_encode;
  use serde_json::Value;

  #[tokio::test]
  async fn a_window_can_open_and_drop_a_live_feed_without_http() {
    let network = fixture::start().await.unwrap();
    let key = npub_encode(&network.source.pubkey).unwrap();
    let app = App::new(Some(network), None, vec![]).unwrap();
    let driver = tokio::spawn(app.clone().drive());
    tokio::time::timeout(Duration::from_secs(15), async {
      let mut updates = Box::pin(app.updates());
      assert_eq!(updates.next().await.unwrap(), "null");
      app.profile(&key).unwrap();
      assert_eq!(app.snapshots().receiver_count(), 0);
      loop {
        let view: Value = serde_json::from_str(&updates.next().await.unwrap()).unwrap();
        if view["feed"]["notes"][0].is_object()
          && view["feed"]["relays"][0]["requests"]
            .as_u64()
            .is_some_and(|count| count > 0)
        {
          break;
        }
      }
      assert_eq!(app.snapshots().receiver_count(), 1);
      let author = app.snapshots().borrow().people[0].clone();
      app.seed_avatar(author.picture.as_deref().unwrap(), vec![1, 2, 3]);
      assert_eq!(
        app.avatar(&author.pubkey).await.as_deref(),
        Some("data:image/png;base64,AQID")
      );
      drop(updates);
      app.snapshots().closed().await;
      app.fixture.as_ref().unwrap().idle().await;
      assert!(app.is_signed_in());
    })
    .await
    .expect("closing an active window must release relay demand");
    driver.abort();
    assert!(driver.await.unwrap_err().is_cancelled());
  }

  #[tokio::test(start_paused = true)]
  async fn ending_a_session_during_backfill_preempts_the_pending_snapshot() {
    let npub = npub_encode(&"11".repeat(32)).unwrap();
    let app = App::new(None, Some(&npub), vec![]).unwrap();
    let mut updates = Box::pin(app.updates());
    assert_ne!(updates.next().await.unwrap(), "null");
    let reader = app.current.borrow().clone().unwrap();
    let mut settings = Settings::new(&reader.source);
    settings.live = false;
    app.settings(settings).unwrap();
    assert!(futures_util::poll!(updates.next()).is_pending());
    app.logout();
    assert_eq!(updates.next().await.unwrap(), "null");
    assert_eq!(reader.snapshots.receiver_count(), 0);
  }

  #[test]
  fn reader_errors_are_safe_to_return_as_messages() {
    let app = App::new(None, None, vec![]).unwrap();
    for (error, expected) in [
      (app.retry().unwrap_err(), "Sign in first."),
      (
        app.profile("nsec1secret").unwrap_err(),
        "Enter a valid npub public key.",
      ),
      (
        app
          .login("invalid", "https://example.test/api/login")
          .unwrap_err(),
        "Invalid or expired sign-in proof.",
      ),
    ] {
      assert_eq!(error.to_string(), expected);
      assert_eq!(serde_json::to_value(error).unwrap(), expected);
    }
  }
}
