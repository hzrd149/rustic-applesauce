//! Original event-only `nak req` stream retained for compatibility.

use crate::event::Event;
use futures_util::{Stream, StreamExt};
use std::pin::Pin;
use std::process::Stdio;
use std::task::{Context, Poll};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};
use tokio_stream::wrappers::LinesStream;

/// A pull-based stream of events produced by a child `nak req` process.
///
/// Dropping this stream drops the child process with `kill_on_drop` enabled,
/// making `drop` equivalent to closing the Nostr subscription.
/// Event-only stream produced by the original `nak req` adapter.
pub struct NakStream {
  _child: Child,
  inner: Pin<Box<dyn Stream<Item = Event> + Send>>,
}

impl Drop for NakStream {
  fn drop(&mut self) {
    println!("[relay] NakStream dropped — kill_on_drop kills nak (drop = unsubscribe)");
  }
}

impl Stream for NakStream {
  type Item = Event;

  fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Event>> {
    self.inner.as_mut().poll_next(cx)
  }
}

/// Starts `nak req` and parses each NDJSON stdout line into an [`Event`].
///
/// `args` are passed as filter arguments, such as `["-k", "1", "-l", "20"]`.
/// `relays` contains one or more WebSocket relay URLs. When `keep_open` is
/// false, `nak` exits on EOSE and this stream completes with `None`. When it is
/// true, `--stream` keeps the subscription open for live events.
///
/// Unreadable or invalid JSON lines are logged and skipped. This function
/// panics when `nak` cannot be spawned or its stdout cannot be captured.
/// Spawns the legacy `nak req` adapter and streams decoded event objects.
pub fn nak_req(args: &[&str], relays: &[&str], keep_open: bool) -> NakStream {
  let mut cmd = Command::new("nak");
  cmd.arg("req").arg("-q").args(args);
  if keep_open {
    cmd.arg("--stream");
  }
  cmd
    .args(relays)
    .kill_on_drop(true)
    .stdout(Stdio::piped())
    .stderr(Stdio::inherit());

  let mut child = match cmd.spawn() {
    Ok(child) => child,
    Err(e) => panic!("failed to spawn `nak`: {e} — is it installed and on PATH?"),
  };

  let stdout = child.stdout.take().expect("stdout was piped");
  let lines = BufReader::new(stdout).lines();

  let inner = LinesStream::new(lines).filter_map(|line| async move {
    match line {
      Ok(line) => {
        let line = line.trim();
        if line.is_empty() {
          return None;
        }
        match serde_json::from_str::<Event>(line) {
          Ok(event) => Some(event),
          Err(e) => {
            let head = &line[..line.len().min(100)];
            eprintln!("[relay] skipping unparseable line ({e}): {head}");
            None
          }
        }
      }
      Err(e) => {
        eprintln!("[relay] stdout read error: {e}");
        None
      }
    }
  });

  NakStream {
    _child: child,
    inner: Box::pin(inner),
  }
}
